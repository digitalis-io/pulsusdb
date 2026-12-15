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
//! [`sample_sql::sample_fetch_subquery`]) and handed pre-built into phase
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
    DEFAULT_LOOKBACK_MS, FetchedSeries, InstantSample, Labels, PlanParams, PromqlError, QueryValue,
    RangeSeries, Sample, SelectorId, SelectorSpec, SeriesData,
};

use super::compile;
use super::labels::{LabelledResolution, MetricSeriesGroup, MultiMetricResolution};
use super::matcher::{DataWindow, DiscoveryFilter};
use super::sample_rows::{
    HistSampleRow, LabelledPairedRow, MultiHistSampleRow, MultiSampleRow, PairedSampleRow,
    SampleRow,
};
use super::sample_sql;
use crate::compile::fold::Pred;
use crate::logql::error::{ReadError, TooBroadReason};
use crate::logql::exec::{
    HistMatrixSeries, HistOrFloat, HistVectorSample, MatrixSeries, QueryResult, VectorSample,
};
use crate::logql::explain::PlanExplain;

/// Mints a resolved fingerprint set into the only form that may enter SQL
/// (issue #498). Every `super::sample_sql` builder takes `&[FpLiteral]`, so a raw
/// identity cannot reach a statement: above `2^64` a bare decimal literal
/// is read by ClickHouse as `Float64` and silently matches the wrong row.
/// One allocation per statement built, 16 bytes per fingerprint.
fn sql_literals(fps: &[Fingerprint]) -> Vec<FpLiteral> {
    fps.iter().copied().map(Fingerprint::sql_literal).collect()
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
    /// hydration query ([`super::sql::series_labels_by_fingerprint`]) and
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
    /// Issue #549: `reader.promql_grouped_push` — compile `min`/`max`/
    /// `count`/`group` over a plain instant selector into ONE statement
    /// per fingerprint chunk ([`super::grouped`]), returning the answer
    /// already reduced as a step function; and, issue #579, `sum`/`avg`/
    /// `count`/`min`/`max` over `rate`/`irate`/`increase` into one
    /// statement per node; both at any node of the query.
    ///
    /// **Read in exactly one place**, [`super::grouped::node_verdicts`]:
    /// neither `decide` nor the statement builders re-check it, so there
    /// is one line in the tree that decides whether the push is
    /// available. `false` → every query takes today's route and nothing
    /// else in this module changes.
    pub grouped_push: bool,
    /// Issue #18 part 2c: `PULSUS_PROMQL_MAX_REPLICA_DELAY`, seconds: every
    /// PromQL read sets `max_replica_delay_for_distributed_queries` to it.
    pub max_replica_delay_secs: u64,
}

/// Issue #82 (retroactive re-review, Finding 1): the info() degraded-path
/// cardinality probe's result row
/// ([`super::sql::info_series_cardinality_probe`]'s `SELECT fingerprint`).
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
        let n = self
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.max_in_flight
            .fetch_max(n, std::sync::atomic::Ordering::SeqCst);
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
/// every sample statement, on all three fetch paths, at
/// [`MetricsEngine::fetch_rows_with`] (the one point they all pass, with a
/// sample budget). The first statement waits there until a second has
/// entered, for at most [`StatementProbe::WAIT`]; [`Self::max_in_flight`]
/// then says whether a selector's float and histogram reads were in flight
/// together. A path that sent one only after the other finished parks its
/// first for the whole wait and records one.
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
        std::sync::Arc::new(Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            max_in_flight: std::sync::atomic::AtomicUsize::new(0),
            entered,
        })
    }

    /// Counts this statement in, records the high-water mark, then waits
    /// until a second statement has entered — at most [`Self::WAIT`], the
    /// one bounded wait. The guard counts it out when the statement ends.
    pub(crate) async fn enter(&self) -> StatementGuard<'_> {
        let n = self
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.max_in_flight
            .fetch_max(n, std::sync::atomic::Ordering::SeqCst);
        self.entered.send_modify(|entered| *entered += 1);
        let mut rx = self.entered.subscribe();
        // `wait_for` reads the retained count first, so the second
        // statement passes at once; a timeout only ends the wait.
        let _ = tokio::time::timeout(Self::WAIT, rx.wait_for(|entered| *entered >= 2)).await;
        StatementGuard(self)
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

impl Drop for StatementGuard<'_> {
    fn drop(&mut self) {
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

    /// Issue #904 part 6, addendum 4: `n` rows at once, admitted or refused
    /// exactly as `n` calls to [`Self::charge_one`] would end.
    ///
    /// Review r2: past the cap it adds only up to the first refused unit,
    /// where `charge_one` would have stopped.
    pub(super) fn charge_n(&self, n: u64) -> Result<(), TooBroadReason> {
        use std::sync::atomic::Ordering::Relaxed;
        if n == 0 {
            return Ok(());
        }
        let mut prior = self.used.load(Relaxed);
        loop {
            let take = if prior.saturating_add(n) > self.cap {
                // The units still admitted, and the one refused.
                self.cap.saturating_sub(prior).saturating_add(1).min(n)
            } else {
                n
            };
            match self.used.compare_exchange_weak(
                prior,
                prior.saturating_add(take),
                Relaxed,
                Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => prior = now,
            }
        }
        if prior.saturating_add(n) > self.cap {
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
    statement_cap: u64,
    /// Issue #810 (D14): the whole request this engine's evaluations
    /// belong to. A read cache tail is routed by its span; its histogram
    /// count and raw read (D9) are the tail's own (addendum r6).
    pub(super) request: Option<MetricQueryParams>,
    /// TEST SEAM (issue #810): run after a read resolves its selectors and
    /// before it renders a statement. `None` in production.
    after_resolution: Option<AfterResolution>,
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
    #[cfg(test)]
    pub(super) fixed_now_ms: Option<i64>,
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

/// Issue #980 part 2: statement 1 of a selector the label cache cannot
/// list: its series' IDs, names and labels
/// ([`super::sql::series_labels_by_fingerprint`]) over the selector's own
/// ID statement ([`super::sql::historical_series_subquery`]), at most
/// `cap + 1` rows, so a caller sees when there are more than `cap`.
pub(crate) fn split_lookup_query(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_name: &str,
    window: DataWindow,
    matchers: &[super::matcher::LabelMatcher],
    cap: u64,
) -> String {
    let ids = super::sql::historical_series_subquery(
        tenant,
        series_table,
        labels_table,
        metric_name,
        window,
        matchers,
    );
    format!(
        "{}\nLIMIT {}",
        super::sql::series_labels_by_fingerprint(
            tenant,
            labels_table,
            &[metric_name.to_string()],
            &ids
        ),
        cap.saturating_add(1)
    )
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

/// Issue #914: the `undetermined` entry of a run that stopped before its
/// concurrent fetch.
pub const STOPPED_ENTRY: &str = "statements after these depend on their rows";

/// Issue #914: the `undetermined` entry of selector `i`, whose statement's
/// rows decide what it sends next.
fn selector_entry(i: usize) -> String {
    format!("selector {i}: what it sends after this statement depends on its rows")
}

/// Issue #914: the `undetermined` entry of pushed node `p`.
fn node_entry(p: usize) -> String {
    format!("node {p}: its selectors are read again if this statement's rows decline it")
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
            eval_gate: std::sync::Arc::new(crate::eval_gate::EvalGate::new(
                crate::eval_gate::DEFAULT_EVAL_CONCURRENCY,
            )),
            fetch_probe: None,
            statement_probe: None,
            split_probe: None,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            exemplar_answer_bytes: super::exemplars::EXEMPLAR_ANSWER_BYTES,
            rollup_levels: None,
            statement_cap: crate::querytext::MAX_QUERY_TEXT_BYTES,
            request: None,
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
            #[cfg(test)]
            fixed_now_ms: None,
            access: super::labels::Access::Serve,
            lead: std::sync::atomic::AtomicBool::new(false),
            notes: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Issue #914: the statement about to be withheld is a lead: its rows
    /// decide what this engine sends next. Nothing on an engine that sends.
    fn lead(&self) {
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

    /// Issue #914: the statements `expr` over `p` would send first, none
    /// sent, sorted by text, with the memory route's verdict when `route`
    /// is given. The run stops at the first statement it would send; what
    /// it cannot settle is in `explain.undetermined`.
    pub async fn query_explain_only(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        p: &MetricQueryParams,
        route: Option<&std::sync::Arc<super::promql_recent::RecentRoute>>,
        stats: bool,
    ) -> Result<ExplainOnly, ReadError> {
        use super::promql_recent::Memory;
        assert!(
            self.dispatch.withholding(),
            "explain-only on an engine that sends"
        );
        let memory = match route {
            None => Memory::Off,
            Some(r) => self.memory_verdict(r, tenant, expr, p, stats),
        };
        // What an earlier call left, ended by an error, is not this call's.
        let _ = self.dispatch.take_withheld();
        let mut explain = PlanExplain::new("metrics");
        match self.query_inner(tenant, expr, p, Some(&mut explain)).await {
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

    /// TEST SEAM (issue #778): this engine reports `f` as its server
    /// failure.
    #[cfg(test)]
    pub(crate) fn with_injected_failure(mut self, f: pulsus_clickhouse::ServerFailure) -> Self {
        self.injected_failure = Some(f);
        self
    }

    /// TEST SEAM (issue #989 step 2.1): this engine's compiles read `now_ms`
    /// as the clock.
    #[cfg(test)]
    pub(crate) fn with_now_ms(mut self, now_ms: i64) -> Self {
        self.fixed_now_ms = Some(now_ms);
        self
    }

    /// Issue #810 (D14): the whole request this engine's evaluations belong
    /// to; a read cache tail is routed as its request is.
    pub fn with_request(mut self, request: MetricQueryParams) -> Self {
        self.request = Some(request);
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

    /// Issue #810 (D14): the identity of the level list a request reads,
    /// a hash of each level's width, switch point and table, the counter
    /// bucket count and the shard count; `0` with no levels.
    pub fn levels_id(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let Some(lv) = self
            .rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .filter(|l| !l.levels.is_empty())
        else {
            return 0;
        };
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for l in &lv.levels {
            (l.res_ms, l.from_ms, &l.table).hash(&mut h);
        }
        (lv.counter_buckets, lv.shards).hash(&mut h);
        h.finish().max(1)
    }

    /// Issue #778: the staleness lookback this engine plans with.
    pub fn lookback_ms(&self) -> i64 {
        self.lookback_ms
    }

    /// Issue #778: the rollup resolution a range query over `p` reads at,
    /// `None` raw.
    pub fn resolution_ms(&self, p: &MetricQueryParams) -> Option<i64> {
        let levels = self
            .rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .filter(|l| !l.levels.is_empty())?;
        super::rollup::resolution(p, &levels)
    }

    /// Issue #778: the facts the read cache decides on, from planning
    /// alone; no statement is sent.
    pub fn plan_facts(&self, expr: &Expr, p: &MetricQueryParams) -> Result<PlanFacts, ReadError> {
        let plan = super::compiled::plan_query(
            expr,
            p,
            self.config.experimental_functions,
            self.lookback_ms,
        )?;
        Ok(plan_facts_of(&plan))
    }

    /// Issue #778: [`MetricsEngine::query`] plus what it charged.
    pub async fn query_with_facts(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        p: &MetricQueryParams,
    ) -> Result<(QueryResult, pulsus_promql::Annotations, QueryFacts), ReadError> {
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
        let (result, annotations) = self
            .query_inner_facts(tenant, expr, p, None, Some(&mut facts))
            .await?;
        Ok((result, annotations, facts))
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
    pub fn with_statement_cap(mut self, cap: u64) -> Self {
        self.statement_cap = cap;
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
        p: &MetricQueryParams,
    ) -> Result<(QueryResult, pulsus_promql::Annotations), ReadError> {
        self.query_inner(tenant, expr, p, None).await
    }

    /// [`MetricsEngine::query`] plus its `X-Pulsus-Explain` trace, in the
    /// same single pass (no second execution) — mirrors
    /// [`crate::logql::LogQlEngine::query_explained`]'s contract.
    pub async fn query_explained(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        p: &MetricQueryParams,
    ) -> Result<(QueryResult, pulsus_promql::Annotations, PlanExplain), ReadError> {
        let mut explain = PlanExplain::new("metrics");
        let (result, annotations) = self
            .query_inner(tenant, expr, p, Some(&mut explain))
            .await?;
        Ok((result, annotations, explain))
    }

    async fn query_inner(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        p: &MetricQueryParams,
        explain: Option<&mut PlanExplain>,
    ) -> Result<(QueryResult, pulsus_promql::Annotations), ReadError> {
        self.query_inner_facts(tenant, expr, p, explain, None).await
    }

    async fn query_inner_facts(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        p: &MetricQueryParams,
        mut explain: Option<&mut PlanExplain>,
        facts: Option<&mut QueryFacts>,
    ) -> Result<(QueryResult, pulsus_promql::Annotations), ReadError> {
        // Issue #917: an instant query or a range evaluation is answered
        // from memory when it can be, with no statement; a declined one takes
        // the path below unchanged.
        self.evaluations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if explain.is_none()
            && let Some(route) = &self.recent
            && let Some((result, annotations, plan_facts)) = self
                .recent_eval(
                    route,
                    tenant,
                    expr,
                    p,
                    self.query_text.get().map_or("", String::as_str),
                )
                .await?
        {
            if let Some(f) = facts {
                *f = QueryFacts {
                    charged_samples: 0,
                    plan: plan_facts,
                    reads: ReadMix::Unrouted,
                    raw: false,
                };
            }
            return Ok((result, annotations));
        }
        let budget = SampleBudget::new(self.config.max_samples);
        let levels = self
            .rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .filter(|l| !l.levels.is_empty());
        let has_levels = levels.is_some();
        let mut plan = super::compiled::plan_query(
            expr,
            p,
            self.config.experimental_functions,
            self.lookback_ms,
        )?;
        let plan_facts = facts.as_ref().map(|_| plan_facts_of(&plan));
        // Issue #810 (D14): a read cache tail is routed as its whole
        // request is.
        let whole = self.request.clone().unwrap_or_else(|| p.clone());
        // D9: the query planned over the evaluated grid with no routing; a
        // tail's is the tail's (addendum r6).
        let raw_plan = super::compiled::plan_query(
            expr,
            p,
            self.config.experimental_functions,
            self.lookback_ms,
        )?;
        // Issue #778: the resolution a range query is routed at, by the
        // whole request's span.
        let width = levels.as_ref().and_then(|lv| {
            super::rollup::resolution_for_span(whole.end_ms - whole.start_ms, p.step_ms, lv)
        });
        // Issue #18: a range query whose range selects a level, and whose
        // selectors that level serves at its bucket ends, is read at them
        // (`rollup::lattice`).
        let lattice = levels.as_ref().filter(|_| p.step_ms > 0).and_then(|lv| {
            super::rollup::lattice_with(&plan, p, lv, width?)
                .map(|l| (std::sync::Arc::clone(lv), l))
        });
        let (routing, read_params) = match &lattice {
            None => {
                let routing = request_grid_routing(&plan, p, levels, self.request.as_ref());
                round_on_request_grid(&mut plan, routing.as_ref());
                (routing, plan.params)
            }
            Some((lv, l)) => {
                for sel in &mut plan.selectors {
                    if let Some(r) = super::rollup::lattice_range(sel, lv, l.width) {
                        sel.range_ms = Some(r);
                    }
                }
                let params = match l.until_ms {
                    None => plan.params,
                    Some(gu) => bucket_ends(p, l.width, gu)
                        .plan_params(self.config.experimental_functions, self.lookback_ms),
                };
                (Some((std::sync::Arc::clone(lv), l.width)), params)
            }
        };
        // D14: each selector's arm, and how the reads are routed.
        let arms: Vec<super::grouped::Arm> = plan
            .selectors
            .iter()
            .map(|sel| arm_of(sel, &read_params, routing.as_ref()))
            .collect();
        let reads = read_mix(&arms);
        // Issue #914: the routing decision, from the planned reads.
        if let Some(e) = explain.as_mut() {
            e.set_routing(routing_decision(
                &arms,
                reads,
                has_levels,
                width.is_some(),
                lattice.is_some(),
            ));
        }
        let rollup_before = explain.as_ref().is_some_and(|e| e.rollup);
        // Issue #836: the width the reads are routed at.
        let route_res = match &lattice {
            None => routing.as_ref().map(|(_, r)| *r),
            Some((_, l)) => Some(l.width),
        };
        let Read { data, raw, built } = match lattice {
            None => {
                self.read_selectors(
                    tenant,
                    &plan,
                    p,
                    routing,
                    true,
                    &budget,
                    explain.as_deref_mut(),
                    &raw_plan,
                    None,
                )
                .await?
            }
            Some((lv, l)) => {
                // D9: `rollup_lattice` first, then the reads' stages.
                if let Some(e) = explain.as_mut() {
                    e.push("rollup_lattice", String::new(), Some(lattice_note(&l, p)));
                    // A filled step takes its bucket's value.
                    e.rollup |= l.until_ms.is_some();
                }
                match l.until_ms {
                    None => {
                        self.read_selectors(
                            tenant,
                            &plan,
                            p,
                            Some((lv, l.width)),
                            true,
                            &budget,
                            explain.as_deref_mut(),
                            &raw_plan,
                            None,
                        )
                        .await?
                    }
                    Some(gu) => {
                        self.read_filled(
                            tenant,
                            &mut plan,
                            p,
                            (lv, l.width, gu),
                            &budget,
                            explain.as_deref_mut(),
                            &raw_plan,
                        )
                        .await?
                    }
                }
            }
        };
        // D9: a statement counted a native-histogram sample of a routed
        // selector: every read returned, or was read again for, the raw
        // samples, and the query is evaluated as with routing off.
        let mut plan = if raw {
            if let Some(e) = explain.as_mut() {
                e.rollup = rollup_before;
            }
            raw_plan
        } else {
            plan
        };
        // Issue #836: no step after the newest bucket every shard has built
        // is answered; an instant query read at a level is evaluated as of
        // that bucket, keeping the request's time.
        let built = built.filter(|_| !raw);
        if let (Some(b), Some(res)) = (built, route_res)
            && p.step_ms == 0
            && reads == ReadMix::AllRouted
            && b < p.end_ms
        {
            let at = b.div_euclid(res.max(1)) * res.max(1);
            plan.params.start_ms = at;
            plan.params.end_ms = at;
        }

        // Issue #93 (finding 2): `pulsus_promql::evaluate` is CPU-bound and
        // multi-hundred-ms at scale — offload it off the reactor onto the
        // blocking pool so a heavy range eval cannot stall a tokio worker
        // (the sole latency win here). `plan`/`data` are owned
        // (`QueryPlan`/`SeriesData` carry no lifetimes) and `Send + 'static`,
        // and `fetch_rows` fully drained every `ChRowStream` into a `Vec`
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
        if let (Some(f), Some(pf)) = (facts, plan_facts) {
            *f = QueryFacts {
                charged_samples: budget.used(),
                plan: pf,
                reads,
                raw,
            };
        }
        let result = value_to_query_result(value);
        let result = match built {
            Some(b) if p.step_ms > 0 => answered_through(result, b),
            _ => result,
        };
        Ok((result, annotations))
    }

    /// Issue #18: a range query filled from a level's bucket ends `(g0,
    /// gu, L)`. Issue #810 (D3): one read, every selector's fetch window
    /// ending at the last step less its offset; every step takes the bucket
    /// that holds it. Sets each selector's `fill`.
    #[allow(clippy::too_many_arguments)]
    async fn read_filled(
        &self,
        tenant: &Tenant,
        plan: &mut pulsus_promql::QueryPlan,
        p: &MetricQueryParams,
        (lv, w, gu): (std::sync::Arc<super::rollup::Levels>, i64, i64),
        budget: &SampleBudget,
        explain: Option<&mut PlanExplain>,
        raw_plan: &pulsus_promql::QueryPlan,
    ) -> Result<Read, ReadError> {
        let qa = bucket_ends(p, w, gu);
        let mut first = plan.clone();
        first.params = qa.plan_params(self.config.experimental_functions, self.lookback_ms);
        let t_last = p.start_ms + (p.end_ms - p.start_ms).div_euclid(p.step_ms) * p.step_ms;
        let data = self
            .read_selectors(
                tenant,
                &first,
                &qa,
                Some((lv, w)),
                true,
                budget,
                explain,
                raw_plan,
                Some(t_last),
            )
            .await?;
        for s in plan.selectors.iter_mut() {
            s.fill = Some(pulsus_promql::SelectorFill {
                width_ms: w,
                until_ms: gu,
                tail_range_ms: None,
            });
        }
        Ok(data)
    }

    /// Every selector's statements, run, and the pushed nodes' answers: the
    /// reads of `plan` on the grid `q` (`plan.params` is `q`'s), each
    /// selector routed by `routing`. With `push` false no node is pushed and
    /// no push stage is written.
    #[allow(clippy::too_many_arguments)]
    async fn read_selectors(
        &self,
        tenant: &Tenant,
        plan: &pulsus_promql::QueryPlan,
        q: &MetricQueryParams,
        routing: Option<(std::sync::Arc<super::rollup::Levels>, i64)>,
        push: bool,
        budget: &SampleBudget,
        mut explain: Option<&mut PlanExplain>,
        raw_plan: &pulsus_promql::QueryPlan,
        read_until: Option<i64>,
    ) -> Result<Read, ReadError> {
        let plan_params = plan.params;
        // Issue #579 part 4: each selector's arm, by `routed_series`' own
        // test, after the range is rounded and before the verdicts.
        let arms: HashMap<SelectorId, super::grouped::Arm> = plan
            .selectors
            .iter()
            .map(|sel| (sel.id, arm_of(sel, &plan_params, routing.as_ref())))
            .collect();
        // Issue #836: an instant query read at a level starts its window the
        // level's build delay earlier, so it can be evaluated as of the
        // newest bucket built.
        let instant_lead = match routing.as_ref() {
            Some((levels, res)) if q.step_ms == 0 => super::rollup::build_age_ms(levels, *res),
            _ => 0,
        };
        let read_window =
            |sel: &SelectorSpec, p: &pulsus_promql::PlanParams, until: Option<i64>| {
                let (lo, hi) = read_window(sel, p, until);
                match arms.get(&sel.id) {
                    Some(super::grouped::Arm::Level(_)) => (lo - instant_lead, hi),
                    _ => (lo, hi),
                }
            };
        // Issues #549 and #579: which aggregate nodes the database can
        // answer. PURE, decided before the resolution; a node that is not
        // pushed leaves every line below exactly as it was. `node_verdicts`
        // is the sole reader of `config.grouped_push` and the sole owner of
        // the grid-overflow guard.
        let verdicts = if push {
            super::grouped::node_verdicts(plan, &plan_params, &self.config, &arms)
        } else {
            Vec::new()
        };
        // Issue #810 (addendum r6): every concrete-name selector resolved
        // once, over its read's own fetch window, before any statement is
        // rendered; the reads and every histogram count use it.
        let mut resolutions: Vec<Option<LabelledResolution>> = plan
            .selectors
            .iter()
            .map(|sel| {
                let (lo, hi) = read_window(sel, &plan_params, read_until);
                sel.metric_name.as_deref().map(|name| {
                    self.resolver.resolve_labelled_in(
                        self.access,
                        tenant,
                        name,
                        &sel.matchers,
                        DataWindow {
                            start_ms: lo,
                            end_ms: hi,
                        },
                    )
                })
            })
            .collect();
        if let Some(hook) = &self.after_resolution {
            hook().await;
        }
        // Issue #980 part 2: the histogram scope is the misses', so a
        // looked-up selector's siblings are read, charged and refused as
        // before the lookup.
        let scope = &hist_scope(tenant, plan, raw_plan, &arms, &resolutions);
        // Issue #980 part 2: a selector the cache cannot list looks up its
        // series in a statement of its own, then reads them as a cache hit
        // does. `originals` keeps the miss for the grouped decision;
        // `inside` says why a miss keeps the lookup inside its read.
        let (originals, inside) = self
            .split_lookups(
                tenant,
                plan,
                &verdicts,
                &arms,
                &mut resolutions,
                |sel| {
                    let (lo, hi) = read_window(sel, &plan_params, read_until);
                    DataWindow {
                        start_ms: lo,
                        end_ms: hi,
                    }
                },
                explain.as_deref_mut(),
            )
            .await?;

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
        // the sole reader of `config.grouped_push` and the sole owner of
        // the grid-overflow guard.
        let mut owners: HashMap<SelectorId, super::grouped::PushShape> = HashMap::new();
        // Part 4: shape-C nodes in written order, staged after the loop once
        // both sides are recorded.
        let mut joins: Vec<super::grouped::PushShape> = Vec::new();
        for (_, verdict) in verdicts {
            match verdict {
                Ok(node) => {
                    for id in node.selectors() {
                        owners.insert(id, node.clone());
                    }
                    if matches!(node.kind, super::grouped::PushKind::Join(_)) {
                        joins.push(node);
                    }
                }
                Err(reason) => {
                    if let Some(e) = explain.as_mut() {
                        e.push(
                            "pushed_aggregate",
                            format!("declined: {reason:?}"),
                            Some(
                                "issue #579: this node is evaluated over the sample fetch"
                                    .to_string(),
                            ),
                        );
                    }
                }
            }
        }
        // The pushes a resolution has confirmed: the decision and the
        // statements it renders. A selector is owned by at most one node.
        let mut pending: Vec<PendingPush> = Vec::new();
        // Part 4: each shape-C node's recorded sides, by `self_pos`.
        let mut sides: HashMap<usize, Vec<PushSide>> = HashMap::new();
        for (selector_id, sel) in plan.selectors.iter().enumerate() {
            let (lower_excl, upper_incl) = read_window(sel, &plan_params, read_until);
            let window = DataWindow {
                start_ms: lower_excl,
                end_ms: upper_incl,
            };

            // Issue #85 (M6-08c): a selector without a single concrete
            // metric name resolves through the name-keyed cache into a
            // capped per-metric fan-out and ONE flat IN-set fetch — or,
            // issue #579 part 2, into a pushed node's statements over the
            // same groups. One resolution on every path.
            let Some(metric_name) = &sel.metric_name else {
                // Issue #635 part 3: with no `__name__` matcher either, the
                // series resolve in SQL through the label index (statement
                // R, awaited here, in phase 1) and the samples are read by
                // a sub-query; with one, from the label cache.
                let by_index = resolves_through_the_label_index(sel);
                // Issue #904 part 5: unless a pushed instant or range node
                // owns it (its statement is built from statement R's rows),
                // the selector's samples and its series' names and labels
                // are one statement; statement R is not sent.
                let pushed_node = matches!(
                    owners.get(&selector_id).map(|n| &n.kind),
                    Some(super::grouped::PushKind::Instant(_) | super::grouped::PushKind::Range(_))
                );
                if by_index && !pushed_node {
                    let cap = self.config.cache_max_series;
                    let ids = super::sql::nameless_ids_query(
                        tenant,
                        self.series_tables(),
                        &sel.matchers,
                        window,
                    );
                    let labels = super::sql::nameless_series_labels(
                        tenant,
                        &self.config.labels_table,
                        &ids,
                        cap,
                    );
                    let sql = sample_sql::labelled_paired_fetch(
                        tenant,
                        &self.config.samples_table,
                        &self.config.hist_samples_table,
                        &ids,
                        &labels,
                        "concat(labels, '\\n', metric_name)",
                        None,
                        lower_excl,
                        upper_incl,
                    );
                    if let Some(e) = explain.as_mut() {
                        e.push(
                            "series_resolution",
                            format!(
                                "label index: read in the sample statement \
                                 (name-less selector, cap {cap})"
                            ),
                            None,
                        );
                        e.push("sample_fetch", sql.clone(), None);
                        reads.push(compile::SelectorRead {
                            selector: selector_id,
                            pred: compile::selector_pred(
                                None,
                                &sample_sql::window_predicate(lower_excl, upper_incl),
                                &sample_sql::subquery_predicate(&ids),
                            ),
                            shape: compile::PqlShape::Samples,
                        });
                    }
                    fetch_plans.push(SelectorFetchPlan::Nameless {
                        sql,
                        cap,
                        info_cap: sel.info_family.then_some(self.config.max_info_series),
                    });
                    continue;
                }
                // Issue #904 part 6: a pushed node over the label index is
                // one statement, statement R inside it; R is not sent.
                if by_index {
                    self.stage_mem_push(
                        tenant,
                        selector_id,
                        sel,
                        owners.get(&selector_id),
                        (lower_excl, upper_incl),
                        explain.as_deref_mut(),
                        &mut reads,
                        &mut pending,
                    );
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    continue;
                }
                let groups = self.resolve_multi(tenant, sel, window, explain.as_deref_mut())?;
                if groups.is_empty() {
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    continue;
                }
                match owners.get(&selector_id).map(|n| (n.self_pos, &n.kind)) {
                    Some((self_pos, super::grouped::PushKind::Instant(shape))) => {
                        let members = super::grouped::members_of_groups(&groups);
                        match super::grouped::decide(shape, &members, shape.grid) {
                            Ok(push) => {
                                if self.stage_instant_push(
                                    tenant,
                                    selector_id,
                                    self_pos,
                                    push,
                                    (lower_excl, upper_incl),
                                    explain.as_deref_mut(),
                                    &mut reads,
                                    &mut pending,
                                ) {
                                    fetch_plans.push(SelectorFetchPlan::Empty);
                                    continue;
                                }
                            }
                            Err(reason) => instant_push_declined(explain.as_deref_mut(), reason),
                        }
                    }
                    Some((self_pos, super::grouped::PushKind::Range(shape))) => {
                        // Issue #579 part 3: the statement reads the
                        // selector's own ID statement; the resolution says
                        // only whether a listed node has no series.
                        let series: usize = groups.iter().map(|g| g.series.len()).sum();
                        let ids_sql = super::sql::name_matcher_ids_query(
                            tenant,
                            &self.config.series_table,
                            &self.config.labels_table,
                            &sel.name_matchers,
                            &sel.matchers,
                            window,
                        );
                        // F6: today's multi-name fetch, sent only if the
                        // statement counts a histogram sample.
                        let (fallback, _) =
                            self.multi_fetch_plan(tenant, groups, lower_excl, upper_incl, None)?;
                        self.stage_range_push(
                            tenant,
                            RangeStage {
                                selector_id,
                                self_pos,
                                push: super::grouped::decide_range(shape),
                                ids_sql,
                                series: Some(series),
                                fallback,
                            },
                            explain.as_deref_mut(),
                            &mut reads,
                            &mut pending,
                        );
                        fetch_plans.push(SelectorFetchPlan::Empty);
                        continue;
                    }
                    Some((_, super::grouped::PushKind::Join(_))) | None => {}
                }
                let (fetch_plan, read) = self.multi_fetch_plan(
                    tenant,
                    groups,
                    lower_excl,
                    upper_incl,
                    explain.as_deref_mut(),
                )?;
                if let Some(pred) = read {
                    reads.push(compile::SelectorRead {
                        selector: selector_id,
                        pred,
                        shape: compile::PqlShape::Samples,
                    });
                }
                fetch_plans.push(fetch_plan);
                continue;
            };

            // A concrete-name selector may still carry non-Eq `__name__`
            // matchers (`up{__name__!~"..."}`), or a redundant/conflicting
            // duplicate Eq `__name__` matcher (issue #85,
            // `{__name__="a",__name__="b"}`) — evaluated once, here,
            // against the one concrete name.
            match super::labels::concrete_name_matches(&sel.name_matchers, metric_name) {
                Ok(true) => {}
                Ok(false) => {
                    if let Some(e) = explain.as_mut() {
                        e.push(
                            "series_resolution",
                            "name matchers exclude the selector's concrete metric name \
                             (empty result)"
                                .to_string(),
                            None,
                        );
                    }
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    continue;
                }
                Err(reason) => {
                    // Issue #316: an uncompilable `__name__` regex is a
                    // malformed request, not a degraded cache — and this
                    // site has no SQL fallback to learn that from. The
                    // ordinary label matchers below still do, so they are
                    // deliberately not screened here.
                    return Err(
                        invalid_name_matcher_error(&sel.name_matchers).unwrap_or_else(|| {
                            ReadError::NamelessSelectorUnresolvable {
                                reason: format!("{reason:?}"),
                            }
                        }),
                    );
                }
            }

            let resolution = resolutions[selector_id]
                .take()
                .expect("a concrete-name selector is resolved in the pass");

            // Issue #82 (retroactive re-review, Finding 1): the info()
            // cardinality cap on the WARM path, enforced BEFORE
            // `listed_statements` — the sample query is never issued for
            // an over-cap info-family selector. The degraded (SqlFallback)
            // path's cap is bounded further below, in its own probe.
            if sel.info_family
                && let LabelledResolution::Series(pairs) = &resolution
            {
                let cap = self.config.max_info_series;
                if pairs.len() as u64 > cap {
                    return Err(ReadError::QueryTooBroad(TooBroadReason::InfoCardinality {
                        matched: pairs.len(),
                        cap,
                    }));
                }
            }

            if let Some(e) = explain.as_mut() {
                let lookup_inside = inside
                    .get(&selector_id)
                    .map(|why| format!("; lookup inside: {why}"))
                    .unwrap_or_default();
                match &resolution {
                    // Issue #980 part 2: statement 1's stage is the lookup's.
                    LabelledResolution::Series(_) if originals.contains_key(&selector_id) => {}
                    LabelledResolution::Series(pairs) => e.push(
                        "series_resolution",
                        format!("label cache: {} matching series", pairs.len()),
                        None,
                    ),
                    LabelledResolution::SqlFallback { sql, reason } if sel.info_family => e.push(
                        "series_resolution",
                        sql.clone(),
                        Some(format!(
                            "{reason:?}; issue #904 part 5: info() cardinality cap {}, \
                             checked inside the sample statement{lookup_inside}",
                            self.config.max_info_series
                        )),
                    ),
                    LabelledResolution::SqlFallback { sql, reason } => e.push(
                        "series_resolution",
                        sql.clone(),
                        Some(format!("{reason:?}{lookup_inside}")),
                    ),
                }
            }

            // Issue #579 part 4: a selector of a shape-A or shape-C node
            // whose arm is a level reads its coverage now (S1, one a level
            // from the route's down, issue #18 part 2a); the node's
            // statements then read the levels and the raw samples. Its
            // fallback is today's route.
            let level_owned = owners
                .get(&selector_id)
                .filter(|n| !matches!(n.kind, super::grouped::PushKind::Instant(_)))
                .filter(|_| matches!(arms.get(&selector_id), Some(super::grouped::Arm::Level(_))))
                .cloned();
            let resolution = match (level_owned, routing.as_ref()) {
                (Some(node), Some((levels, res))) => {
                    match routed_series(sel, &plan_params, levels, *res, resolution) {
                        Ok((route, series)) => {
                            let count = match &series {
                                RollupSeries::Known(pairs) => Some(pairs.len()),
                                RollupSeries::Resolve(_) => None,
                            };
                            // Issue #18 part 2c: a side the label cache
                            // answered names the cache's own series and
                            // members, as the in-process route reads them.
                            let known_nodes: usize = match &series {
                                // Issue #989 step 1: a level range node
                                // above 256 names its IDs once and writes
                                // its members as literal arrays, one syntax
                                // node each whatever the count.
                                RollupSeries::Known(pairs)
                                    if matches!(node.kind, super::grouped::PushKind::Range(_))
                                        && pairs.len()
                                            > super::grouped_sql::LEVEL_IDS_KNOWN_ABOVE =>
                                {
                                    0
                                }
                                RollupSeries::Known(pairs) => pairs
                                    .iter()
                                    .map(|(_, l)| {
                                        5 + l.iter().filter(|(k, _)| *k != "__name__").count()
                                    })
                                    .sum(),
                                RollupSeries::Resolve(_) => 0,
                            };
                            let known = match &series {
                                RollupSeries::Known(pairs) => {
                                    let mut sorted: Vec<(Fingerprint, &LabelSet)> =
                                        pairs.iter().map(|(fp, l)| (*fp, l)).collect();
                                    sorted.sort_unstable_by_key(|(fp, _)| *fp);
                                    let fps: Vec<Fingerprint> =
                                        sorted.iter().map(|(fp, _)| *fp).collect();
                                    let members: Vec<(FpLiteral, &LabelSet)> = sorted
                                        .iter()
                                        .map(|(fp, l)| (fp.sql_literal(), *l))
                                        .collect();
                                    // Issue #983: above 256 series a level
                                    // node's members name the statement's ID
                                    // array, and only the labels its
                                    // grouping reads; none with no grouping.
                                    let members = match &node.kind {
                                        super::grouped::PushKind::Range(shape)
                                            if members.len()
                                                > super::grouped_sql::LEVEL_IDS_KNOWN_ABOVE =>
                                        {
                                            super::grouped_sql::level_members(
                                                &members,
                                                shape.grouping.as_ref(),
                                            )
                                        }
                                        _ => super::grouped_sql::members_known(&members),
                                    };
                                    Some((
                                        sample_sql::render_fingerprint_list(&sql_literals(&fps)),
                                        members,
                                    ))
                                }
                                RollupSeries::Resolve(_) => None,
                            };
                            let ids_sql = super::sql::historical_series_subquery(
                                tenant,
                                &self.config.series_table,
                                &self.config.labels_table,
                                metric_name,
                                window,
                                &sel.matchers,
                            );
                            let fallback = self.rollup_fetch_plan(
                                tenant,
                                sel,
                                route.clone(),
                                series,
                                (lower_excl, upper_incl),
                                &plan_params,
                                None,
                                scope,
                            );
                            if let Some(e) = explain.as_mut() {
                                push_rollup_route(e, sel, &route, &plan_params);
                            }
                            let level = LevelSide {
                                table: route.table.clone(),
                                res_ms: route.res_ms,
                                window: (lower_excl, upper_incl),
                            };
                            let side = PushSide {
                                selector: selector_id,
                                ids_sql,
                                known,
                                known_nodes,
                                series: count,
                                window: (lower_excl, upper_incl),
                                fallback,
                                level: Some(level),
                            };
                            let plan = match &node.kind {
                                super::grouped::PushKind::Range(shape) => self
                                    .stage_pushed_node(
                                        tenant,
                                        node.self_pos,
                                        NodeShape::Level(
                                            shape,
                                            super::grouped::increase_scale(shape.func, sel),
                                        ),
                                        vec![side],
                                        explain.as_deref_mut(),
                                        &mut reads,
                                        &mut pending,
                                        scope,
                                    )
                                    .await?
                                    // F13: the node takes today's route.
                                    .and_then(|back| back.into_iter().next())
                                    .map_or(SelectorFetchPlan::Empty, |s| s.fallback),
                                _ => {
                                    sides.entry(node.self_pos).or_default().push(side);
                                    SelectorFetchPlan::Empty
                                }
                            };
                            fetch_plans.push(plan);
                            continue;
                        }
                        // Unreachable: the arm is `routed_series`' own test.
                        Err(resolution) => resolution,
                    }
                }
                _ => resolution,
            };

            // Issue #18 part B: a selector a rollup level can serve reads
            // it, decided before the pushdown, so a routed selector is
            // never pushed down. However its series were found (issue #18
            // follow-up, R4). Part 4: except under a node pushed above.
            let resolution = match routing.as_ref() {
                Some((levels, res)) => {
                    match routed_series(sel, &plan_params, levels, *res, resolution) {
                        Ok(routed) => Ok((levels, routed)),
                        Err(resolution) => Err(resolution),
                    }
                }
                None => Err(resolution),
            };
            let resolution = match resolution {
                Err(resolution) => resolution,
                Ok((_, (route, series))) => {
                    fetch_plans.push(self.rollup_fetch_plan(
                        tenant,
                        sel,
                        route,
                        series,
                        (lower_excl, upper_incl),
                        &plan_params,
                        explain.as_deref_mut(),
                        scope,
                    ));
                    continue;
                }
            };

            // Issues #549 and #579: the pushed node, decided on the SAME
            // resolution the declining path then consumes — `members_of`
            // borrows it, so there is no clone and no second resolve.
            match owners.get(&selector_id).map(|n| (n.self_pos, &n.kind)) {
                Some((self_pos, super::grouped::PushKind::Instant(shape))) => {
                    // Issue #980 part 2: a split selector is judged on its
                    // miss, so the grouped read declines as before.
                    let judged = originals.get(&selector_id).unwrap_or(&resolution);
                    match super::grouped::members_of(judged, metric_name)
                        .and_then(|members| super::grouped::decide(shape, &members, shape.grid))
                    {
                        Ok(push) => {
                            if self.stage_instant_push(
                                tenant,
                                selector_id,
                                self_pos,
                                push,
                                (lower_excl, upper_incl),
                                explain.as_deref_mut(),
                                &mut reads,
                                &mut pending,
                            ) {
                                fetch_plans.push(SelectorFetchPlan::Empty);
                                continue;
                            }
                        }
                        Err(reason) => instant_push_declined(explain.as_deref_mut(), reason),
                    }
                }
                Some((self_pos, super::grouped::PushKind::Range(shape))) => {
                    // Issue #579 part 3: pushed whatever the resolution.
                    // The statement reads the selector's ID statement —
                    // matchers included, warm cache or not — and the
                    // cache's list, when it has one, says only whether a
                    // listed node has no series.
                    let series = match &resolution {
                        LabelledResolution::Series(pairs) => Some(pairs.len()),
                        LabelledResolution::SqlFallback { .. } => None,
                    };
                    let ids_sql = super::sql::historical_series_subquery(
                        tenant,
                        &self.config.series_table,
                        &self.config.labels_table,
                        metric_name,
                        window,
                        &sel.matchers,
                    );
                    // F6: today's fetch, built now and sent only if the
                    // statement counts a histogram sample.
                    let fallback = self.concrete_fetch_plan(
                        tenant,
                        selector_id,
                        sel,
                        resolution,
                        lower_excl,
                        upper_incl,
                        None,
                        None,
                    );
                    self.stage_range_push(
                        tenant,
                        RangeStage {
                            selector_id,
                            self_pos,
                            push: super::grouped::decide_range(shape),
                            ids_sql,
                            series,
                            fallback,
                        },
                        explain.as_deref_mut(),
                        &mut reads,
                        &mut pending,
                    );
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    continue;
                }
                // Part 4: a shape-C side read raw, recorded with today's
                // fetch as its fallback.
                Some((self_pos, super::grouped::PushKind::Join(_))) => {
                    let series = match &resolution {
                        LabelledResolution::Series(pairs) => Some(pairs.len()),
                        LabelledResolution::SqlFallback { .. } => None,
                    };
                    let ids_sql = super::sql::historical_series_subquery(
                        tenant,
                        &self.config.series_table,
                        &self.config.labels_table,
                        metric_name,
                        window,
                        &sel.matchers,
                    );
                    let fallback = self.concrete_fetch_plan(
                        tenant,
                        selector_id,
                        sel,
                        resolution,
                        lower_excl,
                        upper_incl,
                        None,
                        None,
                    );
                    sides.entry(self_pos).or_default().push(PushSide {
                        selector: selector_id,
                        ids_sql,
                        known: None,
                        known_nodes: 0,
                        series,
                        window: (lower_excl, upper_incl),
                        fallback,
                        level: None,
                    });
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    continue;
                }
                None => {}
            }

            let fetch_plan = self.concrete_fetch_plan(
                tenant,
                selector_id,
                sel,
                resolution,
                lower_excl,
                upper_incl,
                explain.as_deref_mut(),
                Some(&mut reads),
            );
            fetch_plans.push(fetch_plan);
        }

        // Part 4: each shape-C node with both sides recorded is staged; one
        // with a single side (F11 on the other) gives that side its
        // fallback.
        for node in &joins {
            let super::grouped::PushKind::Join(shape) = &node.kind else {
                continue;
            };
            let Some(mut recorded) = sides.remove(&node.self_pos) else {
                continue;
            };
            if recorded.len() == 2 {
                recorded.sort_by_key(|s| s.selector != shape.lhs.selector);
                // F13: the node takes today's route.
                if let Some(back) = self
                    .stage_pushed_node(
                        tenant,
                        node.self_pos,
                        NodeShape::Join(shape),
                        recorded,
                        explain.as_deref_mut(),
                        &mut reads,
                        &mut pending,
                        scope,
                    )
                    .await?
                {
                    for side in back {
                        fetch_plans[side.selector] = side.fallback;
                    }
                }
            } else {
                for side in recorded {
                    fetch_plans[side.selector] = side.fallback;
                }
            }
        }

        // Issue #548: the chain model, built once, only under the
        // explain header, and rendered as one additive key. It is
        // O(tree nodes) with no I/O and no round trip, and it drives
        // nothing: phase 2 below fetches and evaluates exactly as it did
        // before this existed.
        if let Some(e) = explain.as_mut() {
            for shape in compile::plan_shapes(plan, &reads, q)? {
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
        if let Some(e) = explain.as_mut() {
            e.fetch_started = true;
            for (i, fetch_plan) in fetch_plans.iter().enumerate() {
                if let SelectorFetchPlan::Rollup(rf) = fetch_plan {
                    e.push("rollup_piece", rf.sql.clone(), None);
                    piece_at[i] = Some(e.stages.len() - 1);
                }
            }
            for (i, fetch_plan) in fetch_plans.iter().enumerate() {
                if matches!(fetch_plan, SelectorFetchPlan::Rollup(_)) {
                    e.undetermined.push(selector_entry(i));
                }
            }
            for push in &pending {
                if let PendingPush::Range {
                    self_pos,
                    sql: Some(_),
                    ..
                } = push
                {
                    e.undetermined.push(node_entry(*self_pos));
                }
            }
        }
        // Issue #904 part 4: a request of listed reads sends them as one
        // statement first; each such read then takes its rows from it.
        let mut merged = self
            .read_listed_together(
                tenant,
                &fetch_plans,
                !pending.is_empty(),
                budget,
                explain.as_deref_mut(),
            )
            .await?;
        let fetches =
            plan.selectors
                .iter()
                .zip(fetch_plans)
                .enumerate()
                .map(|(i, (sel, fetch_plan))| {
                    self.execute_fetch_plan(sel, fetch_plan, merged[i].take(), budget, scope)
                });
        let pushes = pending.into_iter().map(|p| self.run_push(p, budget));
        let (fetched, pushed) = join(join_all(fetches), join_all(pushes)).await;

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
            if let Some(mut trace) = trace {
                if let Some(a) = trace.again.take() {
                    again.push((sel.id, *a));
                }
                // In step time: a selector read with an offset reads its
                // data that much earlier; one pinned by `@` reads the same
                // data at every step, and cuts none.
                if let Some(b) = trace.built.filter(|_| sel.at_ms.is_none()) {
                    let b = b.saturating_add(sel.offset_ms);
                    built = Some(built.map_or(b, |x: i64| x.min(b)));
                }
                if let Some(e) = explain.as_mut() {
                    let mut stages = trace.stages.into_iter();
                    // Issue #914 (D8): the stage pushed before the read
                    // takes its note.
                    if let Some(i) = piece
                        && let Some((_, note)) = stages.next()
                    {
                        e.stages[i].note = Some(note);
                    }
                    for (sql, note) in stages {
                        e.push("rollup_piece", sql, Some(note));
                    }
                    // D8: a rounded range answers a `rate` over the range
                    // read, not the range asked.
                    e.rollup |= trace.served_from_level || sel.written_range_ms != sel.range_ms;
                }
            }
            data.insert(sel.id, series);
        }

        // F6: a shape-A statement whose sentinel row counts a histogram
        // sample is discarded, and its selector is fetched as it is without
        // the push. Checked here, on the sentinel rows alone, because the
        // fallback is another round trip. It moves every selector of the
        // node to its fallback.
        let mut kept = Vec::with_capacity(pushed.len());
        let mut kept_again: Vec<(usize, Vec<(SelectorId, Again)>)> = Vec::new();
        // Addendum r6: a node kept on its level answer keeps its fallbacks,
        // its `Level` sides' re-reads.
        let mut fallbacks: Vec<(SelectorId, SelectorFetchPlan)> = Vec::new();
        for result in pushed {
            let result = result?;
            // Issue #810 (D9): the node's own histogram count, and `hist_n`,
            // its `Level` sides' and the other listed routed selectors'.
            let (own, hist_n) = match &result {
                PushResult::Range { rows, .. } => (rows.histograms(), rows.hist_n()),
                PushResult::Instant { .. } => (0.0, 0.0),
            };
            // `hist_n` counts the node's `Level` sides and the other listed
            // routed selectors; its own sentinel also counts a `Raw` side.
            if hist_n > 0.0 {
                scope.saw_histograms();
            }
            // F6: a node falls back on its own sides' histograms alone. One
            // whose statement counted only another selector's keeps its
            // answer here, and is read again raw below, one statement a side.
            let reason = match &result {
                PushResult::Range { .. } if own > 0.0 => Some((
                    "declined: HistogramSamples",
                    "issue #579: the window holds histogram samples; this selector \
                     takes the sample fetch",
                )),
                // Part 5, F12: a step of the vector match raises today's
                // matching error.
                PushResult::Range { rows, .. } if rows.matched() => Some((
                    "declined: MatchCardinality",
                    "issue #579 part 5: a step of the vector match raises today's matching \
                         error; the node's selectors take today's route",
                )),
                _ => None,
            };
            let PushResult::Range {
                self_pos,
                push,
                rows,
                fallbacks: node_fallbacks,
                drop_name,
                level_sides,
                again: node_again,
            } = result
            else {
                kept.push(result);
                continue;
            };
            let Some((declined, note)) = reason else {
                // Issue #810 (D6): a level side marks the answer `rollup`
                // whatever rows it returned.
                if let Some(e) = explain.as_mut() {
                    e.rollup |= !level_sides.is_empty();
                }
                if !level_sides.is_empty() {
                    let mut node_again = node_again;
                    for (selector, fallback) in node_fallbacks {
                        if let SelectorFetchPlan::Rollup(rf) = fallback {
                            node_again.push((selector, rf.into_again()));
                        }
                    }
                    kept_again.push((self_pos, node_again));
                }
                kept.push(PushResult::Range {
                    self_pos,
                    push,
                    rows,
                    fallbacks: Vec::new(),
                    drop_name,
                    level_sides: Vec::new(),
                    again: Vec::new(),
                });
                continue;
            };
            if let Some(e) = explain.as_mut() {
                e.push(
                    "pushed_aggregate",
                    declined.to_string(),
                    Some(note.to_string()),
                );
                for (_, fallback) in &node_fallbacks {
                    push_fallback_stages(e, fallback);
                }
            }
            fallbacks.extend(node_fallbacks);
        }
        let refetched: Vec<Result<FetchedWithTrace, ReadError>> =
            join_all(fallbacks.iter_mut().map(|(selector, fallback)| {
                let fetch_plan = std::mem::replace(fallback, SelectorFetchPlan::Empty);
                self.execute_fetch_plan(&plan.selectors[*selector], fetch_plan, None, budget, scope)
            }))
            .await;
        for ((selector, _), series) in fallbacks.into_iter().zip(refetched) {
            let (series, trace) = series?;
            // Part 4: a `Level` side's fallback is today's level route, whose
            // pieces and flag reach explain as the routed selectors' do.
            if let Some(mut trace) = trace {
                if let Some(a) = trace.again.take() {
                    again.push((selector, *a));
                }
                if let Some(b) = trace
                    .built
                    .filter(|_| plan.selectors[selector].at_ms.is_none())
                {
                    let b = b.saturating_add(plan.selectors[selector].offset_ms);
                    built = Some(built.map_or(b, |x: i64| x.min(b)));
                }
                if let Some(e) = explain.as_mut() {
                    let sel = &plan.selectors[selector];
                    for (sql, note) in trace.stages {
                        e.push("rollup_piece", sql, Some(note));
                    }
                    e.rollup |= trace.served_from_level || sel.written_range_ms != sel.range_ms;
                }
            }
            data.insert(selector, series);
        }
        // Addendum r6: a statement counted a histogram. Every read that
        // returned level rows, and every node kept on its level answer, is
        // read again raw, one statement a selector; the node is then
        // evaluated here.
        let raw = scope.seen();
        if raw {
            let reread: std::collections::HashSet<usize> =
                kept_again.iter().map(|(pos, _)| *pos).collect();
            kept.retain(|r| match r {
                PushResult::Range { self_pos, .. } => !reread.contains(self_pos),
                PushResult::Instant { .. } => true,
            });
            again.extend(kept_again.into_iter().flat_map(|(_, a)| a));
            let selectors: Vec<SelectorId> = again.iter().map(|(selector, _)| *selector).collect();
            let read: Vec<Result<FetchedWithTrace, ReadError>> =
                join_all(again.into_iter().map(|(selector, a)| {
                    self.fetch_raw_again(tenant, &plan.selectors[selector], a, budget)
                }))
                .await;
            for (selector, series) in selectors.into_iter().zip(read) {
                let (series, trace) = series?;
                if let (Some(trace), Some(e)) = (trace, explain.as_mut()) {
                    for (sql, note) in trace.stages {
                        e.push("rollup_piece", sql, Some(note));
                    }
                }
                data.insert(selector, series);
            }
        }
        if !kept.is_empty() {
            for (self_pos, node) in nodes_offloaded(&self.eval_gate, kept).await? {
                data.insert_pushed(self_pos, node);
            }
        }
        Ok(Read { data, raw, built })
    }

    /// The fetch plan of a concrete-name selector from its resolution —
    /// the statements today's route sends. With `explain` and `reads` it
    /// records what it renders; issue #579 builds a pushed shape-A node's
    /// fallback (F6) with neither, because that plan is sent only when the
    /// pushed statement counts a histogram sample.
    #[allow(clippy::too_many_arguments)]
    fn concrete_fetch_plan(
        &self,
        tenant: &Tenant,
        selector_id: SelectorId,
        sel: &SelectorSpec,
        resolution: LabelledResolution,
        lower_excl: i64,
        upper_incl: i64,
        mut explain: Option<&mut PlanExplain>,
        reads: Option<&mut compile::SelectorReads>,
    ) -> SelectorFetchPlan {
        match resolution {
            LabelledResolution::Series(pairs) => {
                let labels_by_fp: HashMap<Fingerprint, LabelSet> = pairs.iter().cloned().collect();
                let fps: Vec<Fingerprint> = pairs.into_iter().map(|(fp, _)| fp).collect();
                let total_fps = fps.len();
                // The plan leaf's list, kept only under the explain header.
                let leaf_fps = explain.is_some().then(|| fps.clone());
                // #835 addendum: one paired statement over the whole
                // list, today's chunks only past the text limit.
                let sqls = listed_statements(
                    tenant,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    fps,
                    lower_excl,
                    upper_incl,
                    self.statement_cap,
                );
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
                        sample_sql::chunk_fingerprints(&lits, sample_sql::CHUNK_THRESHOLD)[0]
                    };
                    reads.push(compile::SelectorRead {
                        selector: selector_id,
                        pred: compile::selector_pred(
                            None,
                            &sample_sql::window_predicate(lower_excl, upper_incl),
                            &sample_sql::fingerprints_predicate(first),
                        ),
                        shape: compile::PqlShape::Samples,
                    });
                }
                if let Some(e) = explain.as_mut() {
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
                        e.push("sample_fetch", first.clone(), note);
                    }
                }
                SelectorFetchPlan::Chunks {
                    sqls,
                    labels_by_fp,
                    window: (lower_excl, upper_incl),
                }
            }
            LabelledResolution::SqlFallback { sql, .. } => {
                if explain.is_some()
                    && let Some(reads) = reads
                {
                    reads.push(compile::SelectorRead {
                        selector: selector_id,
                        pred: compile::selector_pred(
                            None,
                            &sample_sql::window_predicate(lower_excl, upper_incl),
                            &sample_sql::subquery_predicate(&sql),
                        ),
                        shape: compile::PqlShape::Samples,
                    });
                }
                // Issue #904 part 5: the float and histogram parts and
                // the series' labels in one statement; for `info()`'s
                // metadata selector, its cap checked inside it.
                let name = sel.metric_name.as_deref().unwrap_or_default();
                let guard = sel.info_family.then_some(self.config.max_info_series);
                let fetch_sql = sample_sql::labelled_paired_fetch(
                    tenant,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    &sql,
                    &super::sql::series_labels_by_fingerprint(
                        tenant,
                        &self.config.labels_table,
                        &[name.to_string()],
                        &sql,
                    ),
                    "labels",
                    guard,
                    lower_excl,
                    upper_incl,
                );
                if let Some(e) = explain.as_mut() {
                    e.push("sample_fetch", fetch_sql.clone(), None);
                }
                SelectorFetchPlan::Fallback {
                    sql: fetch_sql,
                    info_cap: guard,
                }
            }
        }
    }

    /// Issues #549 and #579: a shape-B node whose decision confirmed it —
    /// its run statement, its read and its explain entry, and the pending
    /// push. Issue #904 part 2: `false` when the one statement would pass
    /// the query text cap, and the selector takes the sample fetch.
    #[allow(clippy::too_many_arguments)]
    fn stage_instant_push(
        &self,
        tenant: &Tenant,
        selector_id: SelectorId,
        self_pos: usize,
        push: super::grouped::GroupedPush,
        (lower_excl, upper_incl): (i64, i64),
        explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        pending: &mut Vec<PendingPush>,
    ) -> bool {
        let sql = grouped_statement(
            tenant,
            &self.config.samples_table,
            &self.config.hist_samples_table,
            &push,
            lower_excl,
            upper_incl,
        );
        if let Some(sql) = &sql
            && !fits_text(sql, self.statement_cap)
        {
            instant_push_declined(explain, super::grouped::DeclineReason::StatementTooLarge);
            return false;
        }
        if let Some(e) = explain {
            // The same rule the sample fetch follows: a read is recorded
            // only where a statement is sent.
            if let Some(sql) = &sql {
                reads.push(compile::SelectorRead {
                    selector: selector_id,
                    pred: compile::grouped_selector_pred(
                        &sample_sql::window_predicate(lower_excl, upper_incl),
                        &sample_sql::fingerprints_predicate(&sql_literals(&push.fingerprints)),
                    ),
                    shape: compile::PqlShape::GroupedRuns,
                });
                e.push("grouped_fetch", sql.clone(), None);
            }
        }
        pending.push(PendingPush::Instant {
            self_pos,
            push,
            sql,
        });
        true
    }

    /// Issue #904 part 6: a pushed node over a selector with no metric name
    /// and no `__name__` matcher, as one statement reading statement R
    /// inside it: shape B's reads its runs; shape A's falls back
    /// to part 5's read on F6.
    #[allow(clippy::too_many_arguments)]
    fn stage_mem_push(
        &self,
        tenant: &Tenant,
        selector_id: SelectorId,
        sel: &SelectorSpec,
        owner: Option<&super::grouped::PushShape>,
        (lower_excl, upper_incl): (i64, i64),
        mut explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        pending: &mut Vec<PendingPush>,
    ) {
        let window = DataWindow {
            start_ms: lower_excl,
            end_ms: upper_incl,
        };
        let cap = self.config.cache_max_series;
        let r_sql = super::sql::nameless_resolution_query(
            tenant,
            self.series_tables(),
            &sel.matchers,
            window,
            cap,
        );
        let ids =
            super::sql::nameless_ids_query(tenant, self.series_tables(), &sel.matchers, window);
        if let Some(e) = explain.as_mut() {
            e.push(
                "series_resolution",
                format!(
                    "label index: read in the pushed statement (name-less selector, cap {cap})"
                ),
                None,
            );
        }
        match owner.map(|n| (n.self_pos, &n.kind)) {
            Some((self_pos, super::grouped::PushKind::Instant(shape))) => {
                let name_in_key = shape
                    .grouping
                    .as_ref()
                    .is_some_and(|g| !g.without && g.labels.iter().any(|l| l == "__name__"));
                let sql = super::grouped_sql::grouped_fetch_by_mem(
                    tenant,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    &ids,
                    &r_sql,
                    shape.grouping.as_ref(),
                    name_in_key,
                    shape.grid,
                    lower_excl,
                    upper_incl,
                    shape.op,
                    cap,
                );
                if let Some(e) = explain {
                    reads.push(compile::SelectorRead {
                        selector: selector_id,
                        pred: compile::grouped_selector_pred(
                            &sample_sql::window_predicate(lower_excl, upper_incl),
                            &sample_sql::subquery_predicate(&ids),
                        ),
                        shape: compile::PqlShape::GroupedRuns,
                    });
                    e.push("grouped_fetch", sql.clone(), None);
                }
                pending.push(PendingPush::Mem {
                    self_pos,
                    shape: shape.clone(),
                    sql,
                    cap,
                });
            }
            Some((self_pos, super::grouped::PushKind::Range(shape))) => {
                let push = super::grouped::decide_range(shape);
                let sql = super::grouped_sql::range_aggregate_fetch_by_mem(
                    tenant,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    push.grouping.as_ref(),
                    push.grid,
                    push.range_ms,
                    push.op,
                    push.func,
                    &r_sql,
                    cap,
                );
                // F6: part 5's read of the selector, sent only if the
                // statement counts a histogram sample.
                let labels = super::sql::nameless_series_labels(
                    tenant,
                    &self.config.labels_table,
                    &ids,
                    cap,
                );
                let fallback = SelectorFetchPlan::Nameless {
                    sql: sample_sql::labelled_paired_fetch(
                        tenant,
                        &self.config.samples_table,
                        &self.config.hist_samples_table,
                        &ids,
                        &labels,
                        "concat(labels, '\\n', metric_name)",
                        None,
                        lower_excl,
                        upper_incl,
                    ),
                    cap,
                    info_cap: None,
                };
                if let Some(e) = explain {
                    let (lo, hi) = super::grouped_sql::range_window(push.grid, push.range_ms);
                    reads.push(compile::SelectorRead {
                        selector: selector_id,
                        pred: compile::selector_pred(
                            None,
                            &sample_sql::window_predicate(lo, hi),
                            &sample_sql::subquery_predicate(&ids),
                        ),
                        shape: compile::PqlShape::Samples,
                    });
                    e.push("pushed_aggregate", sql.clone(), None);
                }
                pending.push(PendingPush::Range {
                    self_pos,
                    push,
                    sql: Some(sql),
                    fallbacks: vec![(selector_id, fallback)],
                    drop_name: true,
                    level_sides: Vec::new(),
                    again: Vec::new(),
                    mem_cap: Some(cap),
                    rows: super::grouped_sql::RowFormat::Plain,
                });
            }
            // `pushed_node` holds only for these two kinds.
            Some((_, super::grouped::PushKind::Join(_))) | None => {}
        }
    }

    /// Issue #579: a shape-A node — its statement, its read and its
    /// explain entry, and the pending push with today's fetch as its F6
    /// fallback.
    ///
    /// Issue #904 part 3: one statement over the whole grid, reading the
    /// selector's ID statement, so it does not grow with the series count;
    /// none when the cache lists no series.
    fn stage_range_push(
        &self,
        tenant: &Tenant,
        stage: RangeStage,
        explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        pending: &mut Vec<PendingPush>,
    ) {
        let RangeStage {
            selector_id,
            self_pos,
            push,
            ids_sql,
            series,
            fallback,
        } = stage;
        let sql = (series != Some(0)).then(|| {
            super::grouped_sql::range_aggregate_fetch(
                tenant,
                &self.config.samples_table,
                &self.config.hist_samples_table,
                &self.config.labels_table,
                &ids_sql,
                push.metric_name.as_deref(),
                push.grouping.as_ref(),
                push.grid,
                push.range_ms,
                push.op,
                push.func,
            )
        });
        if let (Some(e), Some(sql)) = (explain, sql.as_ref()) {
            let (lo, hi) = super::grouped_sql::range_window(push.grid, push.range_ms);
            reads.push(compile::SelectorRead {
                selector: selector_id,
                pred: compile::selector_pred(
                    None,
                    &sample_sql::window_predicate(lo, hi),
                    &sample_sql::subquery_predicate(&ids_sql),
                ),
                shape: compile::PqlShape::Samples,
            });
            e.push("pushed_aggregate", sql.clone(), None);
        }
        pending.push(PendingPush::Range {
            self_pos,
            push,
            sql,
            fallbacks: vec![(selector_id, fallback)],
            drop_name: true,
            level_sides: Vec::new(),
            again: Vec::new(),
            mem_cap: None,
            rows: super::grouped_sql::RowFormat::Plain,
        });
    }

    /// Issue #85 (M6-08c): resolves a name-less/regex-`__name__`
    /// selector's `(metric_name → fingerprints)` groups from the name-keyed
    /// cache (capped by `max_metric_fanout`), once, for the fetch
    /// ([`Self::multi_fetch_plan`]) or a pushed node (issue #579 part 2) to
    /// consume. A degraded cache is a named error, never an unbounded
    /// scan.
    fn resolve_multi(
        &self,
        tenant: &Tenant,
        sel: &SelectorSpec,
        window: DataWindow,
        mut explain: Option<&mut PlanExplain>,
    ) -> Result<Vec<MetricSeriesGroup>, ReadError> {
        let resolution = self.resolver.resolve_multi_metric_in(
            self.access,
            tenant,
            &sel.name_matchers,
            &sel.matchers,
            window,
            self.config.max_metric_fanout,
            self.config.max_cache_scan,
        );
        let groups: Vec<MetricSeriesGroup> = match resolution {
            // Issue #316: a NON-EMPTY resolution is its own proof that
            // every regex matcher compiled — a group exists only if some
            // metric name passed every name matcher and some series passed
            // every label matcher, and both walks short-circuit on the
            // first matcher that cannot be evaluated. So the hot path
            // needs no check and pays nothing; a compile costs tens of
            // microseconds and would otherwise be duplicated per matcher
            // per query, against a resolution the memoized `RegexCache`
            // has already paid for.
            MultiMetricResolution::Groups(groups) if !groups.is_empty() => groups,
            // Every other outcome leaves at least one matcher unproven, and
            // this path has no SQL fallback to learn the verdict from
            // (#85). Upstream Prometheus compiles every matcher in its
            // parser, so an uncompilable one is a 400 `bad_data` there
            // whatever the cache is doing — including the two shapes that
            // used to answer differently: a cold/out-of-window cache
            // (`422`) and name matchers matching nothing, which left the
            // label matchers uncompiled and answered `200` with an empty
            // result.
            outcome => {
                if let Some(detail) = super::re2_authority::first_invalid_regex_detail(&[
                    &sel.name_matchers,
                    &sel.matchers,
                ]) {
                    return Err(ReadError::Promql(PromqlError::InvalidRegexMatcher {
                        detail,
                    }));
                }
                match outcome {
                    MultiMetricResolution::Groups(groups) => groups,
                    MultiMetricResolution::Unresolvable { reason } => {
                        return Err(ReadError::NamelessSelectorUnresolvable {
                            reason: format!("{reason:?}"),
                        });
                    }
                    MultiMetricResolution::FanoutExceeded { matched, cap } => {
                        return Err(ReadError::QueryTooBroad(TooBroadReason::MetricFanout {
                            matched,
                            cap,
                        }));
                    }
                    MultiMetricResolution::ScanBudgetExceeded { cap, .. } => {
                        return Err(ReadError::QueryTooBroad(TooBroadReason::CacheScan { cap }));
                    }
                }
            }
        };

        let total_series: usize = groups.iter().map(|g| g.series.len()).sum();

        // Issue #82 (retroactive re-review, Finding 1): the info()
        // cardinality cap, enforced BEFORE the flat `sample_fetch_multi`
        // SQL is ever built. This path is already fully cache-resolved
        // in-memory (`groups`, no series-selection SQL to bound with a
        // `LIMIT` probe — unlike the concrete-name `SqlFallback` path),
        // so the cap is a plain in-memory count check, mirroring the
        // warm labelled path's own `pairs.len()` check.
        if sel.info_family
            && let Some(reason) = info_cardinality_bound(total_series, self.config.max_info_series)
        {
            return Err(ReadError::QueryTooBroad(reason));
        }

        if let Some(e) = explain.as_mut() {
            e.push(
                "series_resolution",
                format!(
                    "label cache: {total_series} matching series across {} metric names \
                     (name-less selector fan-out, cap {})",
                    groups.len(),
                    self.config.max_metric_fanout
                ),
                None,
            );
        }
        Ok(groups)
    }

    /// Issue #980 part 2: for each concrete-name selector the label cache
    /// cannot list (a `SqlFallback` resolution), statement 1 — the series'
    /// IDs and labels alone — sent before its read, and its rows put in
    /// place of the miss, so the selector is read as a cache hit reads.
    /// Not for an `info()` selector, a raw side of a pushed range or join
    /// aggregate (that statement reads the ID statement whatever the cache
    /// holds), or a selector the cache holds more than
    /// [`SPLIT_LOOKUP_MAX_HELD`] series for. The statements go out
    /// together. Returns the misses replaced, by selector, and why each
    /// other miss keeps the lookup inside its read.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    async fn split_lookups(
        &self,
        tenant: &Tenant,
        plan: &pulsus_promql::QueryPlan,
        verdicts: &[(
            usize,
            Result<super::grouped::PushShape, super::grouped::NodeDecline>,
        )],
        arms: &HashMap<SelectorId, super::grouped::Arm>,
        resolutions: &mut [Option<LabelledResolution>],
        window_of: impl Fn(&SelectorSpec) -> DataWindow,
        mut explain: Option<&mut PlanExplain>,
    ) -> Result<
        (
            HashMap<SelectorId, LabelledResolution>,
            HashMap<SelectorId, &'static str>,
        ),
        ReadError,
    > {
        let mut originals = HashMap::new();
        let mut inside = HashMap::new();
        let pushed_raw: HashSet<SelectorId> = verdicts
            .iter()
            .filter_map(|(_, v)| v.as_ref().ok())
            .filter(|node| {
                matches!(
                    node.kind,
                    super::grouped::PushKind::Range(_) | super::grouped::PushKind::Join(_)
                )
            })
            .flat_map(|node| node.selectors())
            .filter(|id| matches!(arms.get(id), Some(super::grouped::Arm::Raw)))
            .collect();
        // (selector, statement 1, its stage)
        let mut lookups: Vec<(SelectorId, String, Option<usize>)> = Vec::new();
        let now = super::refresh::now_unix_ms();
        for (id, sel) in plan.selectors.iter().enumerate() {
            let Some(LabelledResolution::SqlFallback { .. }) = &resolutions[id] else {
                continue;
            };
            let Some(name) = sel.metric_name.as_deref() else {
                continue;
            };
            if super::labels::concrete_name_matches(&sel.name_matchers, name) != Ok(true) {
                continue;
            }
            if sel.info_family {
                inside.insert(id, "info()");
                continue;
            }
            if pushed_raw.contains(&id) {
                inside.insert(id, "pushed raw aggregate");
                continue;
            }
            let window = window_of(sel);
            // Issue #980 part 3: a stale miss whose window ends after now
            // is asked again at now, and a list of 1 to
            // min(`PULSUS_CACHE_MAX_SERIES`, 256) series is read as
            // statement 1's would be.
            if window.end_ms > now
                && let Some(LabelledResolution::SqlFallback {
                    reason: super::labels::FallbackReason::StaleCache { .. },
                    ..
                }) = &resolutions[id]
                && let Some(pairs) = self.resolver.resident_list_upto(
                    self.access,
                    tenant,
                    name,
                    &sel.matchers,
                    DataWindow {
                        start_ms: window.start_ms,
                        end_ms: now,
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
                let miss = resolutions[id].replace(LabelledResolution::Series(pairs));
                originals.insert(id, miss.expect("a miss was resolved"));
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
                inside.insert(id, "over 128 held");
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
                inside.insert(id, "over 256 resident in the window's hours");
                continue;
            }
            let sql = split_lookup_query(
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
            return Ok((originals, inside));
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
            let why = match (&explain, &resolutions[id]) {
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
                    let miss = resolutions[id].replace(LabelledResolution::Series(pairs));
                    originals.insert(id, miss.expect("a miss was resolved"));
                    format!("label lookup: {n} series")
                }
            };
            if let (Some(e), Some(i)) = (explain.as_mut(), stage) {
                e.stages[i].note = Some(format!("{why}{note}"));
            }
        }
        Ok((originals, inside))
    }

    /// Issue #85 (M6-08c): the fan-out's ONE flat `fingerprint IN (…)`
    /// fetch over every resolved series ID, and its histogram twin, from
    /// [`Self::resolve_multi`]'s non-empty groups. Records the explain
    /// stages and returns the read only when `explain` is given — issue
    /// #579 part 2 builds a pushed shape-A node's F6 fallback without it.
    fn multi_fetch_plan(
        &self,
        tenant: &Tenant,
        groups: Vec<MetricSeriesGroup>,
        lower_excl: i64,
        upper_incl: i64,
        mut explain: Option<&mut PlanExplain>,
    ) -> Result<(SelectorFetchPlan, Option<Pred>), ReadError> {
        // Group order is sorted-by-name (the resolver's contract) and
        // fingerprints are sorted within each group, so the rendered IN
        // lists — and therefore the explain trace — are deterministic.
        let names: Vec<String> = groups.iter().map(|g| g.metric_name.clone()).collect();
        let mut fps: Vec<Fingerprint> = groups
            .iter()
            .flat_map(|g| g.series.iter().map(|(fp, _)| *fp))
            .collect();
        fps.sort_unstable();
        fps.dedup();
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
            tenant,
            &self.config.samples_table,
            &self.config.hist_samples_table,
            &sql_literals(&fps),
            lower_excl,
            upper_incl,
            self.statement_cap,
        )
        .map_err(ReadError::QueryTooBroad)?;
        if let Some(e) = explain.as_mut() {
            push_multi_stages(e, &sql);
        }
        // Issue #548: the fan-out's own predicate, built only under the
        // explain header.
        let read = explain.is_some().then(|| {
            compile::selector_pred(
                Some(&sample_sql::names_predicate(&names)),
                &sample_sql::window_predicate(lower_excl, upper_incl),
                &sample_sql::fingerprints_predicate(&sql_literals(&fps)),
            )
        });
        Ok((
            SelectorFetchPlan::Multi {
                sql,
                labels_by,
                nested: false,
                window: (lower_excl, upper_incl),
            },
            read,
        ))
    }

    /// Issue #904 part 5: a [`sample_sql::labelled_paired_fetch`]
    /// statement read row by row: its sample rows, each charged to
    /// `budget` once, and its label rows, never charged, in arrival order.
    async fn read_labelled(
        &self,
        sql: String,
        budget: &SampleBudget,
        nameless: bool,
    ) -> Result<Labelled, ReadError> {
        let _statement = match &self.statement_probe {
            Some(p) => Some(p.enter().await),
            None => None,
        };
        let settings = series_read_settings(
            self.config.read_max_memory_bytes,
            self.config.distributed,
            self.config.skip_unavailable_shards,
            self.config.max_replica_delay_secs,
        );
        let mut got = Labelled {
            paired: Vec::new(),
            labels: Vec::new(),
            ids_seen: None,
        };
        self.dispatch
            .fetch_rows_each::<LabelledPairedRow>(sql, &settings, |row| {
                if row.arm == 4 {
                    // Neither charged nor kept: the count of series IDs.
                    got.ids_seen = Some(u64::try_from(row.t).unwrap_or(0));
                    return Ok(());
                }
                if row.arm == 2 {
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
                    return Ok(());
                }
                budget.charge_one().map_err(ReadError::QueryTooBroad)?;
                got.paired.push(PairedSampleRow {
                    arm: row.arm,
                    fingerprint: row.fingerprint,
                    t: row.t,
                    v: row.v,
                    h: row.h.into_iter().map(|x| x.hist).collect(),
                });
                Ok(())
            })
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
        tenant: &Tenant,
        plans: &[SelectorFetchPlan],
        pushed: bool,
        budget: &SampleBudget,
        explain: Option<&mut PlanExplain>,
    ) -> Result<Vec<Option<Vec<PairedSampleRow>>>, ReadError> {
        let mut out: Vec<Option<Vec<PairedSampleRow>>> = (0..plans.len()).map(|_| None).collect();
        let Some((selectors, sql)) = merged_listed_read(
            tenant,
            &self.config.samples_table,
            &self.config.hist_samples_table,
            plans,
            pushed,
            self.statement_cap,
        ) else {
            return Ok(out);
        };
        for &selector in &selectors {
            out[selector] = Some(Vec::new());
        }
        if let Some(e) = explain {
            e.push(
                "combined_read",
                sql.clone(),
                Some(format!(
                    "issue #904 part 4: {} listed reads in one statement",
                    selectors.len()
                )),
            );
        }
        let _statement = match &self.statement_probe {
            Some(p) => Some(p.enter().await),
            None => None,
        };
        let settings = metrics_read_settings(
            self.config.read_max_memory_bytes,
            self.config.skip_unavailable_shards,
            self.config.max_replica_delay_secs,
        );
        let unnamed = || ReadError::NamelessSelectorUnresolvable {
            reason: "issue #904 part 4: a merged row names no read".into(),
        };
        // Bit `k` of a series' entry for each read `k` that lists it, and
        // each read's window.
        let mut held: HashMap<Fingerprint, u64> = HashMap::new();
        let mut windows: Vec<(i64, i64)> = Vec::with_capacity(selectors.len());
        for (k, &selector) in selectors.iter().enumerate() {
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
                *held.entry(fp).or_default() |= 1u64 << k;
            }
            windows.push(window);
        }
        // A series' rows arrive together in each branch, so its entry is
        // looked up once per series.
        let mut last_fp: Option<(Fingerprint, u64)> = None;
        // Each row goes, as it is decoded, to every read that holds its
        // series and whose window holds its time, copied for all but the
        // last and charged once per copy.
        self.dispatch
            .fetch_rows_each::<PairedSampleRow>(sql, &settings, |paired| {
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
                    let k = rest.trailing_zeros() as usize;
                    rest &= rest - 1;
                    let (lo, hi) = windows[k];
                    if paired.t > lo && paired.t <= hi {
                        mask |= 1u64 << k;
                    }
                }
                if mask == 0 {
                    return Err(unnamed());
                }
                let mut push = |k: usize, row: PairedSampleRow| -> Result<(), ReadError> {
                    let read = selectors
                        .get(k)
                        .and_then(|&selector| out[selector].as_mut())
                        .ok_or_else(unnamed)?;
                    budget.charge_one().map_err(ReadError::QueryTooBroad)?;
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
            })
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
                        fetch_all_concurrently(sqls, |sql| {
                            self.fetch_sample_rows::<PairedSampleRow>(sql, budget)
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
            SelectorFetchPlan::Fallback { sql, info_cap } => {
                // Issue #904 part 5: the samples and the series' labels in
                // one statement, under `series_read_settings` (issue #136).
                let got = self.read_labelled(sql, budget, false).await?;
                // Issue #82: the cap is judged on the series IDs the
                // statement counted (addendum 2, note 5); over it no sample
                // was read.
                if let Some(cap) = info_cap {
                    let ids =
                        got.ids_seen
                            .ok_or_else(|| ReadError::NamelessSelectorUnresolvable {
                                reason: "issue #904 part 5: the info() count row is missing".into(),
                            })?;
                    if ids > cap {
                        return Err(ReadError::QueryTooBroad(TooBroadReason::InfoCardinality {
                            matched: usize::try_from(ids).unwrap_or(usize::MAX),
                            cap,
                        }));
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
            SelectorFetchPlan::Nameless { sql, cap, info_cap } => {
                // Issue #904 part 5: the samples and the series' names and
                // labels in one statement; statement R's checks on its
                // label rows.
                let got = self.read_labelled(sql, budget, true).await?;
                if got.labels.len() as u64 > cap {
                    return Err(ReadError::NamelessSelectorUnresolvable {
                        reason: format!(
                            "{:?}",
                            super::labels::FallbackReason::OverCardinality {
                                matched: got.labels.len(),
                                cap,
                            }
                        ),
                    });
                }
                if let Some(cap) = info_cap
                    && let Some(reason) = info_cardinality_bound(got.labels.len(), cap)
                {
                    return Err(ReadError::QueryTooBroad(reason));
                }
                nameless_series(got)
            }
            SelectorFetchPlan::Multi {
                sql,
                labels_by,
                nested,
                ..
            } => {
                // Issue #635 part 3: a read over statement 1 nests the
                // series tables, so it carries `series_read_settings`.
                let settings = if nested {
                    series_read_settings(
                        self.config.read_max_memory_bytes,
                        self.config.distributed,
                        self.config.skip_unavailable_shards,
                        self.config.max_replica_delay_secs,
                    )
                } else {
                    metrics_read_settings(
                        self.config.read_max_memory_bytes,
                        self.config.skip_unavailable_shards,
                        self.config.max_replica_delay_secs,
                    )
                };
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
                        let paired: Vec<PairedSampleRow> =
                            self.fetch_rows_with(sql, &settings, Some(budget)).await?;
                        split_paired_multi(paired)
                    }
                    // Past the text limit: today's two, concurrently.
                    MultiSql::Two { sql, hist_sql } => {
                        fetch_dual_concurrently(
                            self.fetch_rows_with(sql, &settings, Some(budget)),
                            self.fetch_rows_with(hist_sql, &settings, Some(budget)),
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

    /// Issue #579 part 4: a shape-A node over a rollup level, or a shape-C
    /// node, whose sides phase 1 recorded — its one statement, its explain
    /// entry, and the pending push with every side's fallback.
    #[allow(clippy::too_many_arguments)]
    async fn stage_pushed_node(
        &self,
        tenant: &Tenant,
        self_pos: usize,
        shape: NodeShape<'_>,
        sides: Vec<PushSide>,
        explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        pending: &mut Vec<PendingPush>,
        scope: &HistScope,
    ) -> Result<Option<Vec<PushSide>>, ReadError> {
        let mut explain = explain;
        let specs = shape.sides();
        let grid = shape.grid();
        let statement_cap = self.statement_cap;
        // Issue #18 part 2c, F13: a statement the dispatcher would refuse
        // (`len >= cap` over its escaped text) declines the node; every
        // selector takes today's route.
        let too_large = |sql: &str| {
            crate::logql::exec::escape_query_placeholders(sql).len() as u64 >= statement_cap
        };
        let decline = |explain: Option<&mut PlanExplain>| {
            if let Some(e) = explain {
                e.push(
                    "pushed_aggregate",
                    "declined: StatementTooLarge".to_string(),
                    Some(
                        "issue #18: a statement of this node would pass the query text cap; \
                         the node takes today's route"
                            .to_string(),
                    ),
                );
            }
        };
        let decline_split = |explain: Option<&mut PlanExplain>| {
            if let Some(e) = explain {
                e.push(
                    "pushed_aggregate",
                    "declined: SplitListedMembers".to_string(),
                    Some(
                        "issue #904: the node lists too many members to push it split into \
                         several statements; the node takes today's route"
                            .to_string(),
                    ),
                );
            }
        };
        // Addendum r6: the node's statements count its `Level` sides'
        // series as they name them, and the other routed selectors the
        // label cache lists, those dropped from a statement that would pass
        // the text cap with them.
        let own: Vec<SelectorId> = sides.iter().map(|s| s.selector).collect();
        let own_parts: Vec<String> = sides
            .iter()
            .filter(|s| s.level.is_some())
            .map(|s| {
                let names = match (&shape, &s.known) {
                    // Issue #983: a level statement names its IDs once.
                    (NodeShape::Level(..), _) if s.ids_once() => {
                        super::grouped_sql::LEVEL_IDS_SET.to_string()
                    }
                    (_, Some((list, _))) => list.clone(),
                    (_, None) => format!("\n{}\n", s.ids_sql),
                };
                super::rollup::hist_part(&names, scope.raw_window(s.selector).unwrap_or(s.window))
            })
            .collect();
        let other_parts = scope.others(&own);
        let hist_where = |with_others: bool| {
            let parts: Vec<&str> = own_parts
                .iter()
                .map(String::as_str)
                .chain(other_parts.iter().copied().filter(|_| with_others))
                .collect();
            (!parts.is_empty())
                .then(|| format!("org_id = {} AND ({})", scope.tenant, parts.join(" OR ")))
        };
        let (with, without) = (hist_where(true), hist_where(false));
        // The count with the others, and without them when there are any.
        let others = with.as_deref();
        let droppable = !other_parts.is_empty();
        let listed_large =
            sides.iter().map(|s| s.known_nodes).sum::<usize>() > super::grouped::SPLIT_LISTED_NODES;
        let listed: Option<usize> = sides.iter().map(|s| s.series).sum();
        if listed_large
            && listed.is_none_or(|n| {
                n.max(1).saturating_mul(grid.points as usize)
                    > super::grouped::LISTED_SPLIT_SERIES_STEPS
            })
        {
            decline_split(explain);
            return Ok(Some(sides));
        }
        let sql = if listed == Some(0) {
            None
        } else {
            let render = |hist_where: Option<&str>| {
                self.render_node(
                    tenant,
                    &shape,
                    &specs,
                    &sides,
                    &super::grouped_sql::Counts { hist_where },
                )
            };
            let mut rendered = render(others);
            if droppable && too_large(&rendered.sql) {
                rendered = render(without.as_deref());
            }
            if too_large(&rendered.sql) {
                decline(explain);
                return Ok(Some(sides));
            }
            if let Some(e) = explain.as_mut() {
                e.push("pushed_aggregate", rendered.sql.clone(), None);
            }
            Some(rendered)
        };
        // Issue #989 step 1: the rows are read in the form the statement
        // was written in.
        let rows = sql
            .as_ref()
            .map_or(super::grouped_sql::RowFormat::Plain, |r| r.rows);
        let sql = sql.map(|r| r.sql);
        if explain.is_some() && sql.is_some() {
            for (side, spec) in sides.iter().zip(&specs) {
                if side.level.is_some() {
                    continue;
                }
                let (lo, hi) = super::grouped_sql::range_window(grid, spec.range_ms);
                reads.push(compile::SelectorRead {
                    selector: side.selector,
                    pred: compile::selector_pred(
                        None,
                        &sample_sql::window_predicate(lo, hi),
                        &sample_sql::subquery_predicate(&side.ids_sql),
                    ),
                    shape: compile::PqlShape::Samples,
                });
            }
        }
        let (push, drop_name) = shape.push();
        let level_sides: Vec<SelectorId> = sides
            .iter()
            .filter(|s| s.level.is_some())
            .map(|s| s.selector)
            .collect();
        // Addendum r6: how each `Raw` side of a node with a `Level` side is
        // read again raw, should the node keep its level answer in a query
        // found raw; a `Level` side is read again from its fallback.
        let again = if level_sides.is_empty() {
            Vec::new()
        } else {
            sides
                .iter()
                .filter(|s| s.level.is_none())
                .map(|s| {
                    let again = Again {
                        labels: HashMap::new(),
                        known: None,
                        ids: s.ids_sql.clone(),
                        raw_window: scope.raw_window(s.selector).unwrap_or(s.window),
                    };
                    (s.selector, again)
                })
                .collect()
        };
        pending.push(PendingPush::Range {
            self_pos,
            push,
            sql,
            rows,
            fallbacks: sides
                .into_iter()
                .map(|s| (s.selector, s.fallback))
                .collect(),
            drop_name,
            level_sides,
            again,
            mem_cap: None,
        });
        Ok(None)
    }

    /// Issue #579 part 4: the node's statement. Issue #810: a `Level` side
    /// reads its level from the fetch window's start to the grid's end, cut
    /// at the window's end.
    fn render_node(
        &self,
        tenant: &Tenant,
        shape: &NodeShape<'_>,
        specs: &[SideSpec<'_>],
        sides: &[PushSide],
        counts: &super::grouped_sql::Counts<'_>,
    ) -> super::grouped_sql::Rendered {
        let grid = shape.grid();
        let grid_end = grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms;
        let sql_sides: Vec<super::grouped_sql::SideSql<'_>> = sides
            .iter()
            .zip(specs)
            .map(|(side, spec)| super::grouped_sql::SideSql {
                tenant,
                samples_table: &self.config.samples_table,
                labels_table: &self.config.labels_table,
                series: side.sql_series(),
                metric_name: spec.metric_name,
                func: spec.func,
                range_ms: spec.range_ms,
                scale: spec.scale,
                window: side.window,
                level: side.level.as_ref().map(|l| super::grouped_sql::LevelRead {
                    table: &l.table,
                    res_ms: l.res_ms,
                    served: (l.window.0, grid_end.min(l.window.1)),
                    // Issue #836: on a range grid, no step after the side's
                    // built point.
                    built: (shape.grid().points > 1).then(|| super::grouped_sql::BuiltCut {
                        shard: self.shard_expr(),
                        shards: self.level_shards(),
                    }),
                }),
            })
            .collect();
        match shape {
            NodeShape::Level(r, _) => super::grouped_sql::level_aggregate_statement(
                &sql_sides[0],
                &self.config.hist_samples_table,
                r.grouping.as_ref(),
                grid,
                r.op,
                counts,
                sides[0].ids_once(),
            ),
            NodeShape::Join(j) => super::grouped_sql::Rendered::plain(match &j.matching {
                None => super::grouped_sql::join_aggregate_fetch(
                    &sql_sides[0],
                    &sql_sides[1],
                    &self.config.hist_samples_table,
                    j.grouping.as_ref(),
                    grid,
                    j.op,
                    j.bin,
                    j.bool_modifier,
                    counts,
                ),
                // Part 5: S3c, its sides in (many, one) order.
                Some(spec) => {
                    let (many, one) = if matches!(spec.group, pulsus_promql::Group::Right(_)) {
                        (&sql_sides[1], &sql_sides[0])
                    } else {
                        (&sql_sides[0], &sql_sides[1])
                    };
                    super::grouped_sql::match_aggregate_fetch(
                        many,
                        one,
                        &self.config.hist_samples_table,
                        j.grouping.as_ref(),
                        grid,
                        j.op,
                        j.bin,
                        j.bool_modifier,
                        spec,
                        counts,
                    )
                }
            }),
        }
    }

    /// Issue #810 (D11): a routed selector's one statement, and its
    /// `rollup_route` explain stage.
    #[allow(clippy::too_many_arguments)]
    fn rollup_fetch_plan(
        &self,
        tenant: &Tenant,
        sel: &SelectorSpec,
        route: super::rollup::Route,
        series: RollupSeries,
        window: (i64, i64),
        p: &pulsus_promql::PlanParams,
        explain: Option<&mut PlanExplain>,
        scope: &HistScope,
    ) -> SelectorFetchPlan {
        let name = sel.metric_name.as_deref().unwrap_or("");
        let (pairs, ids) = match series {
            RollupSeries::Known(mut pairs) => {
                pairs.sort_unstable_by_key(|(fp, _)| *fp);
                let ids = super::sql::historical_series_subquery(
                    tenant,
                    &self.config.series_table,
                    &self.config.labels_table,
                    name,
                    DataWindow {
                        start_ms: window.0,
                        end_ms: window.1,
                    },
                    &sel.matchers,
                );
                (Some(pairs), ids)
            }
            RollupSeries::Resolve(ids_sql) => (None, ids_sql),
        };
        let known = pairs.as_ref().map(|pairs| {
            let fps: Vec<Fingerprint> = pairs.iter().map(|(fp, _)| *fp).collect();
            sample_sql::render_fingerprint_list(&sql_literals(&fps))
        });
        let raw_window = scope.raw_window(sel.id).unwrap_or(window);
        // Addendum r6: the statement counts its own series as it names them
        // and the other routed selectors the label cache lists.
        let others = scope.others(&[sel.id]);
        let (sql, by_ids) = super::rollup::routed_fetch(
            tenant,
            &self.routed_tables(&route.table),
            name,
            &super::rollup::RoutedWindow {
                level: window,
                raw: raw_window,
            },
            super::rollup::RoutedFetch::Gated { others: &others },
            known.as_deref(),
            &ids,
            self.statement_cap,
        );
        if let Some(e) = explain {
            push_rollup_route(e, sel, &route, p);
        }
        SelectorFetchPlan::Rollup(Box::new(RollupFetch {
            shards: self.level_shards(),
            route,
            pairs,
            known,
            ids,
            by_ids,
            sql,
            window,
            raw_window,
        }))
    }

    /// Issue #810 (D11): the tables a routed statement over `level` reads.
    fn routed_tables<'a>(&'a self, level: &'a str) -> super::rollup::RoutedTables<'a> {
        super::rollup::RoutedTables {
            level,
            samples: &self.config.samples_table,
            hist: &self.config.hist_samples_table,
            labels: &self.config.labels_table,
            shard: self.shard_expr(),
        }
    }

    /// Issue #836: the expression naming a level row's shard: `_shard_num`
    /// over the distributed tables, else `1`.
    fn shard_expr(&self) -> &'static str {
        if self.config.distributed {
            "_shard_num"
        } else {
            "1"
        }
    }

    /// Issue #836: the shard count a level's built point is taken over.
    fn level_shards(&self) -> u32 {
        self.rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .map_or(1, |l| l.shards.max(1))
    }

    /// Addendum r6: a selector read again raw, its floats and native
    /// histograms over its window in the routing-off plan, in one statement
    /// that names its series as `again` says.
    async fn fetch_raw_again(
        &self,
        tenant: &Tenant,
        sel: &SelectorSpec,
        again: Again,
        budget: &SampleBudget,
    ) -> Result<FetchedWithTrace, ReadError> {
        use super::rollup::RoutedRow;
        let metric_name = concrete_name(sel)?;
        let (sql, _) = super::rollup::routed_fetch(
            tenant,
            // The raw form reads no level.
            &self.routed_tables(""),
            metric_name,
            &super::rollup::RoutedWindow {
                level: again.raw_window,
                raw: again.raw_window,
            },
            super::rollup::RoutedFetch::Raw,
            again.known.as_deref(),
            &again.ids,
            self.statement_cap,
        );
        let rows: Vec<RoutedRow> = self
            .fetch_rows_charging(
                sql.clone(),
                &self.series_settings(),
                budget,
                |r: &RoutedRow| matches!(r.arm, 1 | 3),
            )
            .await?;
        let labels = routed_labels_onto(&rows, again.labels);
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
        use super::rollup::{RoutedRow, Tagged, assemble, column_of};
        let metric_name = concrete_name(sel)?;
        let rows: Vec<RoutedRow> = self
            .fetch_rows_charging(
                plan.sql.clone(),
                &self.series_settings(),
                budget,
                // Issue #836: a run row (ID 0) is not charged.
                |r: &RoutedRow| matches!(r.arm, 0 | 1 | 3) && r.fingerprint != RUN_ROW_ID,
            )
            .await?;
        let hist_n = rows.iter().find(|r| r.arm == 4).map_or(0, |r| r.t);
        if hist_n > 0 {
            scope.saw_histograms();
            let (rlo, rhi) = plan.raw_window;
            let labels = routed_labels(&rows, plan.pairs.filter(|_| !plan.by_ids));
            let series = raw_routed_series(&rows, &labels, metric_name)?;
            let trace = RollupTrace {
                stages: vec![(
                    plan.sql,
                    format!("native histograms: read raw ({rlo}, {rhi}]"),
                )],
                served_from_level: false,
                again: None,
                built: None,
            };
            return Ok((series, Some(trace)));
        }
        let labels_by_fp = routed_labels(&rows, plan.pairs.filter(|_| !plan.by_ids));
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
        for r in rows
            .iter()
            .filter(|r| r.arm == 0 && r.fingerprint != RUN_ROW_ID)
        {
            if at.is_some_and(|fp| fp != r.fingerprint) {
                flush(at.expect("a series"), &mut seq, &mut points);
            }
            at = Some(r.fingerprint);
            seq.push(Tagged::Level {
                res_ms,
                row: super::rollup::LevelRow {
                    fingerprint: r.fingerprint,
                    t_end: r.t,
                    t_last: r.t_last,
                    last: r.last,
                    min: r.min,
                    max: r.max,
                    sum: r.sum,
                    count: r.count,
                    inc: r.inc,
                    flags: r.flags,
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
            known: plan.known.filter(|_| !plan.by_ids),
            ids: plan.ids,
            raw_window: plan.raw_window,
        };
        let (lo, hi) = plan.window;
        // Issue #836: the newest bucket every shard has built.
        let runs: Vec<(u32, i64)> = rows
            .iter()
            .filter(|r| r.arm == 0 && r.fingerprint == RUN_ROW_ID)
            .map(|r| (r.shard, r.t))
            .collect();
        let built = super::rollup::built_point(&runs, plan.shards, lo);
        let trace = RollupTrace {
            stages: vec![(
                plan.sql,
                format!(
                    "{}.{} served ({lo}, {hi}], built to {built}",
                    plan.route.table,
                    column_of(use_)
                ),
            )],
            // D6: a selector read at a level marks the answer `rollup`.
            served_from_level: true,
            again: Some(Box::new(again)),
            built: Some(built),
        };
        Ok((series, Some(trace)))
    }

    /// Issues #549 and #579: runs one pushed node's statements.
    async fn run_push(
        &self,
        pending: PendingPush,
        budget: &SampleBudget,
    ) -> Result<PushResult, ReadError> {
        match pending {
            PendingPush::Instant {
                self_pos,
                push,
                sql,
            } => {
                let runs = match sql {
                    Some(sql) => self.fetch_grouped_runs(&push, sql, budget).await?,
                    None => Vec::new(),
                };
                Ok(PushResult::Instant {
                    self_pos,
                    push,
                    runs,
                })
            }
            PendingPush::Mem {
                self_pos,
                shape,
                sql,
                cap,
            } => {
                // Issue #904 part 6: each row charged as it arrives; the
                // cap and the route judged after the stream.
                let _statement = match &self.statement_probe {
                    Some(p) => Some(p.enter().await),
                    None => None,
                };
                let mut charge = MemCharge::new(cap, shape.grid.points);
                self.dispatch
                    .fetch_rows_each::<LabelledPairedRow>(sql, &self.series_settings(), |row| {
                        charge.row(budget, row)
                    })
                    .await?;
                let MemRead { keys_json, runs } = charge.finish()?;
                let (push, runs) = super::grouped::push_from_mem(&shape, &keys_json, runs)
                    .map_err(ReadError::Promql)?;
                Ok(PushResult::Instant {
                    self_pos,
                    push,
                    runs,
                })
            }
            PendingPush::Range {
                self_pos,
                push,
                sql,
                fallbacks,
                drop_name,
                level_sides,
                again,
                mem_cap,
                rows,
            } => {
                // Issue #904 part 3: the node's one statement, which nests
                // the series tables, so it carries `series_read_settings`.
                // Issue #989 step 1: every form's rows are read compactly
                // as they arrive, each key interned or taken from its key
                // row, never held per row.
                let read = match (sql, mem_cap) {
                    // Issue #904 part 6: statement R inside it; each row
                    // charged as it arrives, the cap judged after.
                    (Some(sql), Some(cap)) => {
                        let _statement = match &self.statement_probe {
                            Some(p) => Some(p.enter().await),
                            None => None,
                        };
                        let mut charge = RangeCharge::new(cap);
                        self.dispatch
                            .fetch_rows_each::<super::grouped_rows::RangeAggRow>(
                                sql,
                                &self.series_settings(),
                                |row| charge.row(budget, row),
                            )
                            .await?;
                        charge.finish()?
                    }
                    // Issue #989 step 1: the keyed form; its key rows are
                    // not charged.
                    (Some(sql), None) if rows == super::grouped_sql::RowFormat::Keyed => {
                        let mut read = super::grouped::RangeRows::default();
                        self.dispatch
                            .fetch_rows_each::<super::grouped_rows::KeyedAggRow>(
                                sql,
                                &self.series_settings(),
                                |row| {
                                    if read.push_keyed(row) {
                                        budget.charge_one().map_err(ReadError::QueryTooBroad)?;
                                    }
                                    Ok(())
                                },
                            )
                            .await?;
                        read.seal().map_err(ReadError::Promql)?
                    }
                    // Each row charged, then interned.
                    (Some(sql), None) => {
                        let _statement = match &self.statement_probe {
                            Some(p) => Some(p.enter().await),
                            None => None,
                        };
                        let mut read = super::grouped::RangeRows::default();
                        self.dispatch
                            .fetch_rows_each::<super::grouped_rows::RangeAggRow>(
                                sql,
                                &self.series_settings(),
                                |row| {
                                    budget.charge_one().map_err(ReadError::QueryTooBroad)?;
                                    read.push_plain(row);
                                    Ok(())
                                },
                            )
                            .await?;
                        read
                    }
                    (None, _) => super::grouped::RangeRows::default(),
                };
                Ok(PushResult::Range {
                    self_pos,
                    push,
                    rows: read,
                    fallbacks,
                    drop_name,
                    level_sides,
                    again,
                })
            }
        }
    }

    /// Issue #549: runs the node's one grouped statement (issue #904
    /// part 2) and returns its runs. Its rows are charged as they drain.
    async fn fetch_grouped_runs(
        &self,
        push: &super::grouped::GroupedPush,
        sql: String,
        budget: &SampleBudget,
    ) -> Result<Vec<super::grouped::Run>, ReadError> {
        use super::grouped::GroupedOp;
        use super::grouped_rows::{GroupedCountRow, GroupedRunRow};

        Ok(match push.op {
            GroupedOp::Min | GroupedOp::Max => self
                .fetch_sample_rows::<GroupedRunRow>(sql, budget)
                .await?
                .into_iter()
                .map(GroupedRunRow::into_run)
                .collect(),
            GroupedOp::Count | GroupedOp::Group => self
                .fetch_sample_rows::<GroupedCountRow>(sql, budget)
                .await?
                .into_iter()
                .map(GroupedCountRow::into_run)
                .collect(),
        })
    }

    /// [`Self::fetch_rows_with`] under the standard [`metrics_read_settings`]
    /// — every dispatch except the `SqlFallback` sample fetch (issue #136)
    /// and the series reads that nest the label table
    /// ([`Self::fetch_series_rows`]), which carry [`series_read_settings`]. Never
    /// charges the sample budget (issue #138): this is the probe/
    /// hydration/discovery dispatch — sample fetches go through
    /// [`Self::fetch_sample_rows`] (or `fetch_rows_with` with
    /// `Some(budget)` on the fallback path).
    async fn fetch_rows<R: ChRow>(&self, sql: String) -> Result<Vec<R>, ReadError> {
        self.fetch_rows_with(
            sql,
            &metrics_read_settings(
                self.config.read_max_memory_bytes,
                self.config.skip_unavailable_shards,
                self.config.max_replica_delay_secs,
            ),
            None,
        )
        .await
    }

    /// [`series_read_settings`] under this engine's configuration.
    fn series_settings(&self) -> QuerySettings {
        series_read_settings(
            self.config.read_max_memory_bytes,
            self.config.distributed,
            self.config.skip_unavailable_shards,
            self.config.max_replica_delay_secs,
        )
    }

    /// Issue #810: [`Self::fetch_rows_with`] charging `budget` only for the
    /// rows `charge` accepts.
    async fn fetch_rows_charging<R: ChRow>(
        &self,
        sql: String,
        settings: &QuerySettings,
        budget: &SampleBudget,
        charge: impl Fn(&R) -> bool,
    ) -> Result<Vec<R>, ReadError> {
        let _statement = match &self.statement_probe {
            Some(p) => Some(p.enter().await),
            None => None,
        };
        self.dispatch
            .fetch_rows_charging(sql, settings, Some(budget), charge)
            .await
    }

    /// [`Self::fetch_rows`] for a series read that nests the label table
    /// (issue #623): the discovery reads and the `info()` cardinality probe
    /// carry [`series_read_settings`]. Never charges the sample budget.
    async fn fetch_series_rows<R: ChRow>(&self, sql: String) -> Result<Vec<R>, ReadError> {
        self.fetch_rows_with(
            sql,
            &series_read_settings(
                self.config.read_max_memory_bytes,
                self.config.distributed,
                self.config.skip_unavailable_shards,
                self.config.max_replica_delay_secs,
            ),
            None,
        )
        .await
    }

    /// Issue #138: [`Self::fetch_rows_with`] under the standard
    /// [`metrics_read_settings`], charging `budget` per drained row — the
    /// Chunks and Multi sample dispatches' fetch. The `SqlFallback` sample
    /// dispatches call `fetch_rows_with` directly (they carry
    /// [`series_read_settings`]) with `Some(budget)`.
    async fn fetch_sample_rows<R: ChRow>(
        &self,
        sql: String,
        budget: &SampleBudget,
    ) -> Result<Vec<R>, ReadError> {
        self.fetch_rows_with(
            sql,
            &metrics_read_settings(
                self.config.read_max_memory_bytes,
                self.config.skip_unavailable_shards,
                self.config.max_replica_delay_secs,
            ),
            Some(budget),
        )
        .await
    }

    /// Delegates to the sealed [`MetricsDispatch::fetch_rows_with`] —
    /// the metrics path's only ClickHouse dispatch, and (issue #280) the
    /// only place a metrics `ChError` is classified. See that module's
    /// header for why the handle is sealed rather than held here.
    async fn fetch_rows_with<R: ChRow>(
        &self,
        sql: String,
        settings: &QuerySettings,
        budget: Option<&SampleBudget>,
    ) -> Result<Vec<R>, ReadError> {
        // Issue #623 TEST SEAM: every sample statement passes here with a
        // budget. `None` in production: one `Option` branch.
        let _statement = match (&self.statement_probe, budget) {
            (Some(p), Some(_)) => Some(p.enter().await),
            _ => None,
        };
        self.dispatch.fetch_rows_with(sql, settings, budget).await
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
        let mut fetch_sqls: Vec<String> = Vec::with_capacity(effective.len());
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
                let fetches = std::mem::take(&mut fetch_sqls)
                    .into_iter()
                    .map(|sql| self.fetch_series_rows::<super::rows::SeriesRow>(sql));
                let (probes, fetched) = join(join_all(probe_futs), join_all(fetches)).await;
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
        let fetches = fetch_sqls
            .into_iter()
            .map(|sql| self.fetch_series_rows::<super::rows::SeriesRow>(sql));
        let results: Vec<Result<Vec<super::rows::SeriesRow>, ReadError>> = join_all(fetches).await;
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
    fn series_tables(&self) -> super::series_where::SeriesTables<'_> {
        super::series_where::SeriesTables {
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
        let mut sqls: Vec<String> = Vec::new();
        let mut rest: Vec<DiscoveryFilter> = Vec::new();
        for filter in effective_filters(filters) {
            if filter.metric_name.is_none() && filter.name_matchers.is_empty() {
                sqls.push(match key {
                    None => super::sql::discovery_label_names_query(
                        tenant,
                        self.series_tables(),
                        &filter,
                        window,
                    ),
                    Some(k) => super::sql::discovery_label_values_query(
                        tenant,
                        self.series_tables(),
                        k,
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
                        self.fetch_series_rows::<super::rows::LabelKeyRow>(sql)
                            .await
                            .map(|rows| rows.into_iter().map(|r| r.key).collect::<Vec<_>>())
                    }))
                    .await
                }
                Some(_) => {
                    join_all(sqls.into_iter().map(|sql| async move {
                        self.fetch_series_rows::<super::rows::LabelValueRow>(sql)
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
        if !takes_plain_discovery_route(filter) {
            return self.discovery_multi_query(tenant, filter, window);
        }
        // Issue #635: a name-less filter with a positive label matcher
        // reads its IDs from the label index; every other filter renders
        // the lookup statement unchanged.
        let discovery_query = || {
            DiscoveryQuery::Sql(match projection {
                DiscoveryProjection::SeriesLabels => {
                    super::sql::discovery_series_query(tenant, self.series_tables(), filter, window)
                }
                DiscoveryProjection::MetricNamesOnly => {
                    super::sql::discovery_names_query(tenant, self.series_tables(), filter, window)
                }
            })
        };
        let Some(name) = filter.metric_name.as_deref() else {
            return Ok(Some(discovery_query()));
        };
        match super::labels::concrete_name_matches(&filter.name_matchers, name) {
            Ok(true) => Ok(Some(discovery_query())),
            Ok(false) => Ok(None),
            // Issue #316: same reading as the query path's concrete-name
            // arm — an uncompilable `__name__` regex is a 400, not a
            // degraded-cache 422.
            Err(reason) => Err(
                invalid_name_matcher_error(&filter.name_matchers).unwrap_or_else(|| {
                    ReadError::NamelessSelectorUnresolvable {
                        reason: format!("{reason:?}"),
                    }
                }),
            ),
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
            self.config.max_metric_fanout,
            self.config.max_cache_scan,
        );
        let groups: Vec<MetricSeriesGroup> = match resolution {
            MultiMetricResolution::Groups(groups) => groups,
            MultiMetricResolution::Unresolvable { reason } => {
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
            MultiMetricResolution::FanoutExceeded { matched, cap } => {
                return Err(ReadError::QueryTooBroad(TooBroadReason::MetricFanout {
                    matched,
                    cap,
                }));
            }
            MultiMetricResolution::ScanBudgetExceeded { cap, .. } => {
                // NOT `Probe`: a warm-cache scan-budget breach is a
                // genuinely too-broad query, not a degraded cache.
                return Err(ReadError::QueryTooBroad(TooBroadReason::CacheScan { cap }));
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
        let cap = self.config.max_metric_fanout;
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
        self.note(&sql, || format!("label cache cannot list: {reason:?}"));
        self.lead();
        let rows: Vec<super::rows::MetricNameRow> = self.fetch_rows(sql).await?;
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
        let mut narrow_sqls: Vec<String> = Vec::with_capacity(effective.len());
        let mut wide: Vec<DiscoveryFilter> = Vec::new();
        for filter in &effective {
            if !takes_plain_discovery_route(filter) {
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
                .map(|sql| self.fetch_series_rows::<super::rows::MetricNameRow>(sql));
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
        let t = self.exemplar_tables();
        let settings = |statement| {
            exemplar_settings(
                statement,
                self.config.read_max_memory_bytes,
                self.config.distributed,
                self.config.skip_unavailable_shards,
                self.config.max_replica_delay_secs,
            )
        };
        // Issue #914: C's count decides whether A, T and H are sent.
        self.lead();
        let counts: Vec<super::rows::ExemplarCountRow> = self
            .fetch_rows_with(
                exemplar_count_query(tenant, t, filters, window),
                &settings(ExemplarStatement::Count),
                None,
            )
            .await?;
        let Some(count) = counts.into_iter().next().filter(|c| c.n > 0) else {
            return Ok(Vec::new());
        };
        let mut budget = AnswerBudget::new(self.exemplar_answer_bytes);
        budget.charge(ENVELOPE_CHARGE)?;
        // A's outcome decides the branch (r8 §3.3): at most the cap is the
        // answer; its sentinel row, or a node's own code 158, sends the
        // request to T. The drain has released A's charge either way.
        let a = self
            .dispatch
            .fetch_rows_charged_bytes(
                exemplar_rows_query(tenant, t, filters, window, count.lo, count.hi),
                &settings(ExemplarStatement::Rows),
                &mut budget,
                exemplar_row_charge,
                keep_exemplar,
                Some(EXEMPLAR_SENTINEL_ROW),
            )
            .await;
        let rows = match a {
            Ok(Drained::Rows(rows)) => rows,
            Ok(Drained::Sentinel)
            | Err(ReadError::Clickhouse(ChError::Server {
                code: CODE_TOO_MANY_ROWS,
                ..
            })) => {
                let w = slice_width(window, count.lo, count.hi);
                match self
                    .dispatch
                    .fetch_rows_charged_bytes(
                        exemplar_thinned_query(tenant, t, filters, window, count.lo, count.hi, w),
                        &settings(ExemplarStatement::Thinned),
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
            match self
                .dispatch
                .fetch_rows_charged_bytes(
                    exemplar_series_query(tenant, t, &chunk),
                    &settings(ExemplarStatement::Series),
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
        let rows: Vec<MetricMetaRow> = self.fetch_rows(sql).await?;
        Ok(rows
            .into_iter()
            .map(|r| MetricMeta {
                name: r.metric_name,
                metric_type: r.metric_type,
                help: r.help,
                unit: r.unit,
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
/// `fetch_rows` previously sent `QuerySettings::new()` (no settings at
/// all), so a broad selector's rendered `metric_name IN (...)`/
/// `fingerprint IN (...)` lists could trip ClickHouse's 262,144-byte
/// `max_query_size` default with an opaque parse error instead of the
/// engine's own `422 query_too_broad`.
///
/// **Issue #398 narrows, but does not reverse, the standing scope
/// decision** recorded on [`MetricsEngine::fetch_rows`]: BYTE budgets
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
    max_replica_delay_secs: u64,
) -> QuerySettings {
    lag_guard(
        QuerySettings::new()
            .answer_pins(false, skip_unavailable_shards)
            .set("max_query_size", crate::querytext::MAX_QUERY_TEXT_BYTES)
            .set("max_memory_usage", read_max_memory_bytes)
            .set("max_bytes_before_external_group_by", 0u64)
            .set("max_block_size", CH_DEFAULT_MAX_BLOCK_SIZE)
            .set("empty_result_for_aggregation_by_empty_set", 0u64)
            .set("optimize_empty_string_comparisons", 0u64),
        max_replica_delay_secs,
    )
}

/// Issue #18 part 2c: ClickHouse's own lag guard on every PromQL read. A
/// Distributed-table access skips the replicas whose copy lags by
/// `max_replica_delay_secs` or more, the local one included while another
/// is within it; when every copy of a shard lags that much the read still
/// answers (`fallback_to_stale_replicas_for_distributed_queries = 1`),
/// from the local copy when the host holds one. `prefer_localhost_replica`
/// is pinned at the engine's default so a server profile cannot change
/// which copy is preferred. On one node it changes nothing.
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
    max_replica_delay_secs: u64,
) -> QuerySettings {
    // The label joins' build side is the scoped metrics' label rows; the
    // plain hash join, for `refresh::sweep_settings`' reason. The unnamed
    // names join sets its own algorithm in its text.
    let base = metrics_read_settings(
        read_max_memory_bytes,
        skip_unavailable_shards,
        max_replica_delay_secs,
    )
    .set("join_algorithm", "hash");
    if distributed {
        base.set("distributed_product_mode", "local")
    } else {
        base
    }
}

/// The four exemplar statements (issue #501 part 2), for their settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExemplarStatement {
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
    max_replica_delay_secs: u64,
) -> QuerySettings {
    use super::exemplars::{EXEMPLAR_ANSWER_BYTES, EXEMPLAR_ANSWER_CAP, EXEMPLAR_MAX_BLOCK_ROWS};
    let mut settings = series_read_settings(
        read_max_memory_bytes,
        distributed,
        skip_unavailable_shards,
        max_replica_delay_secs,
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
pub(super) fn info_cardinality_bound(total_series: usize, cap: u64) -> Option<TooBroadReason> {
    (total_series as u64 > cap).then_some(TooBroadReason::InfoCardinality {
        matched: total_series,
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

/// `true` iff [`MetricsEngine::discovery_query_for`] resolves `filter` on
/// the plain [`super::sql::discovery_query`] route — concrete-name or
/// matcher-only — rather than the name-matcher/probe routes.
///
/// **One predicate, two readers:** `discovery_query_for` branches on this
/// very function, so a caller that asks the question in advance
/// ([`MetricsEngine::discovery_metric_names`]) and the function that
/// answers it cannot disagree. Pure and cache-free on purpose — asking it
/// costs no `PULSUS_PROMQL_MAX_CACHE_SCAN` budget, so no filter is resolved
/// twice for one request.
fn takes_plain_discovery_route(filter: &DiscoveryFilter) -> bool {
    filter.metric_name.is_some() || filter.name_matchers.is_empty()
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
    Sql(String),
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
fn instant_push_declined(explain: Option<&mut PlanExplain>, reason: super::grouped::DeclineReason) {
    if let Some(e) = explain {
        e.push(
            "grouped_push",
            format!("declined: {reason:?}"),
            Some("issue #549: this selector takes the sample fetch below".to_string()),
        );
    }
}

/// Issue #18: a query read at its own steps — the request's grid. Its
/// range (issue #810: the whole request's, `request`) picks the widest
/// level a selector may read; each selector reads the widest level at most
/// that whose buckets end at its window edges (`rollup::route`). Issue
/// #810 (D5): an instant query by its smallest selector range.
pub(super) fn request_grid_routing(
    plan: &pulsus_promql::QueryPlan,
    p: &MetricQueryParams,
    levels: Option<std::sync::Arc<super::rollup::Levels>>,
    request: Option<&MetricQueryParams>,
) -> Option<(std::sync::Arc<super::rollup::Levels>, i64)> {
    levels.and_then(|levels| {
        let res = if p.step_ms == 0 {
            super::rollup::instant_resolution(plan, &levels)
        } else {
            let whole = request.unwrap_or(p);
            super::rollup::resolution_for_span(whole.end_ms - whole.start_ms, p.step_ms, &levels)
        };
        res.map(|res| (levels, res))
    })
}

/// D6: before the pushdown verdicts and the fetch windows, which read
/// `range_ms`. `written_range_ms` keeps the range asked.
fn round_on_request_grid(
    plan: &mut pulsus_promql::QueryPlan,
    routing: Option<&(std::sync::Arc<super::rollup::Levels>, i64)>,
) {
    if let Some((levels, res)) = routing {
        let params = plan.params;
        for sel in &mut plan.selectors {
            if let Some(r) = super::rollup::round_counter_range(sel, &params, levels, *res) {
                sel.range_ms = Some(r);
            }
        }
    }
}

/// Issue #18, D9: the `rollup_lattice` stage's note.
fn lattice_note(l: &super::rollup::Lattice, p: &MetricQueryParams) -> String {
    let width = super::rollup::duration_text(l.width);
    let Some(gu) = l.until_ms else {
        return format!("lattice {width} on the request's steps");
    };
    let g0 = -(-p.start_ms).div_euclid(l.width) * l.width;
    format!("lattice {width} from {g0} to {gu}, each step takes the bucket that holds it")
}

/// Issue #18: the bucket ends `(⌈start / L⌉ × L, gu, L)` a filled range
/// query is read at.
fn bucket_ends(p: &MetricQueryParams, w: i64, gu: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: -(-p.start_ms).div_euclid(w) * w,
        end_ms: gu,
        step_ms: w,
        peer_view: p.peer_view.clone(),
    }
}

/// Issue #914: the routing decision of a query, from each selector's arm
/// and how its reads are routed: the level widths the routed selectors
/// read, never the request's width.
fn routing_decision(
    arms: &[super::grouped::Arm],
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
        .iter()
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
            let k = arms
                .iter()
                .filter(|a| matches!(a, super::grouped::Arm::Level(_)))
                .count();
            rollup(format!(
                "level {ws} ms for {k} of {} selectors; the rest raw{suffix}",
                arms.len()
            ))
        }
        ReadMix::Unrouted if width => raw("no selector reads a level"),
        ReadMix::Unrouted => raw("no rollup level serves the request"),
    }
}

/// Issue #810 (D14): how a query's reads are routed, from each selector's
/// arm.
fn read_mix(arms: &[super::grouped::Arm]) -> ReadMix {
    let routed = arms
        .iter()
        .filter(|a| matches!(a, super::grouped::Arm::Level(_)))
        .count();
    match routed {
        0 => ReadMix::Unrouted,
        n if n == arms.len() => ReadMix::AllRouted,
        _ => ReadMix::Mixed,
    }
}

/// Issue #836: a range answer's points at or before `b`, a series with
/// none dropped.
fn answered_through(result: QueryResult, b: i64) -> QueryResult {
    match result {
        QueryResult::Matrix(mut m) => {
            for s in &mut m {
                s.points.retain(|(t, _)| *t <= b);
            }
            m.retain(|s| !s.points.is_empty());
            QueryResult::Matrix(m)
        }
        QueryResult::MatrixHist(mut m) => {
            for s in &mut m {
                s.points.retain(|(t, _)| *t <= b);
            }
            m.retain(|s| !s.points.is_empty());
            QueryResult::MatrixHist(m)
        }
        other => other,
    }
}

/// Issue #836: the ID a level's run rows carry.
const RUN_ROW_ID: Fingerprint = Fingerprint::from_raw(0);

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
    /// `org_id = {tenant}`'s literal.
    tenant: String,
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

    fn raw_window(&self, id: SelectorId) -> Option<(i64, i64)> {
        self.raw_windows.get(&id).copied()
    }

    fn saw_histograms(&self) {
        self.seen.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn seen(&self) -> bool {
        self.seen.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Issue #810 (addendum r6): the [`HistScope`] of one read of `plan`, from
/// the resolution pass: each routed selector (its `arms` entry `Level`)
/// whose resolution is a list, by that list over its fetch window in
/// `raw_plan`, the routing-off plan.
fn hist_scope(
    tenant: &Tenant,
    plan: &pulsus_promql::QueryPlan,
    raw_plan: &pulsus_promql::QueryPlan,
    arms: &HashMap<SelectorId, super::grouped::Arm>,
    resolutions: &[Option<LabelledResolution>],
) -> HistScope {
    use super::TenantSql;
    let raw_windows: HashMap<SelectorId, (i64, i64)> = raw_plan
        .selectors
        .iter()
        .map(|r| (r.id, r.fetch_window(&raw_plan.params)))
        .collect();
    let mut listed = Vec::new();
    for (sel, resolution) in plan.selectors.iter().zip(resolutions) {
        let (Some(super::grouped::Arm::Level(_)), Some(LabelledResolution::Series(pairs))) =
            (arms.get(&sel.id), resolution)
        else {
            continue;
        };
        let Some(window) = raw_windows.get(&sel.id) else {
            continue;
        };
        // The list as the selector's own read renders it, ascending.
        let mut fps: Vec<Fingerprint> = pairs.iter().map(|(fp, _)| *fp).collect();
        fps.sort_unstable();
        let list = sample_sql::render_fingerprint_list(&sql_literals(&fps));
        listed.push((sel.id, super::rollup::hist_part(&list, *window)));
    }
    HistScope {
        tenant: tenant.sql_literal(),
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

/// Issue #579 part 4: a selector's arm — `Level` exactly where
/// [`routed_series`] routes it, `Raw` everywhere else.
fn arm_of(
    sel: &SelectorSpec,
    p: &pulsus_promql::PlanParams,
    routing: Option<&(std::sync::Arc<super::rollup::Levels>, i64)>,
) -> super::grouped::Arm {
    match routing {
        Some((levels, res)) if super::rollup::eligible(sel) => {
            super::rollup::route(sel, p, levels, *res)
                .map_or(super::grouped::Arm::Raw, super::grouped::Arm::Level)
        }
        _ => super::grouped::Arm::Raw,
    }
}

/// Issue #18 part B: a routed selector's `rollup_route` explain stage.
fn push_rollup_route(
    e: &mut PlanExplain,
    sel: &SelectorSpec,
    route: &super::rollup::Route,
    p: &pulsus_promql::PlanParams,
) {
    let mut range = sel
        .range_ms
        .map_or_else(|| "none".to_string(), super::rollup::duration_text);
    if let Some(w) = sel.written_range_ms
        && sel.written_range_ms != sel.range_ms
    {
        range = format!("{range} (asked {})", super::rollup::promql_duration_text(w));
    }
    e.push(
        "rollup_route",
        String::new(),
        Some(format!(
            "{}, use {:?}, step {}, range {range}",
            route.table,
            route.use_,
            super::rollup::duration_text(p.step_ms)
        )),
    );
}

/// #835 addendum: the multi-name read's statements, for explain.
fn push_multi_stages(e: &mut PlanExplain, sql: &MultiSql) {
    match sql {
        MultiSql::One(sql) => e.push("sample_fetch", sql.clone(), None),
        MultiSql::Two { sql, hist_sql } => {
            e.push("sample_fetch", sql.clone(), None);
            e.push("hist_sample_fetch", hist_sql.clone(), None);
        }
    }
}

/// Issue #579: the statements a pushed node's fallback sends, for explain.
fn push_fallback_stages(e: &mut PlanExplain, fallback: &SelectorFetchPlan) {
    match fallback {
        SelectorFetchPlan::Chunks { sqls, .. } => {
            if let Some(first) = sqls.first() {
                e.push("sample_fetch", first.clone(), None);
            }
        }
        // Issue #579 part 2: a multi-name node's fallback is the fan-out's
        // fetch.
        SelectorFetchPlan::Multi { sql, .. } => push_multi_stages(e, sql),
        // Issue #579 part 3: a node pushed over the SQL route falls back to
        // that route's fetch.
        SelectorFetchPlan::Fallback { sql, .. } => {
            e.push("sample_fetch", sql.clone(), None);
        }
        // Issue #904 part 6: a name-less node's fallback is part 5's read.
        SelectorFetchPlan::Nameless { sql, .. } => {
            e.push("sample_fetch", sql.clone(), None);
        }
        // Part 4: a `Level` side's fallback is the level route, whose
        // pieces reach explain when it runs.
        _ => {}
    }
}

/// Issue #579 part 4: one side of a pushed node as phase 1 recorded it.
struct PushSide {
    selector: SelectorId,
    /// The selector's series ID statement.
    ids_sql: String,
    /// Issue #18 part 2c: for a `Level` side the label cache answered, its
    /// fingerprints as a literal list and its members, in ascending
    /// fingerprint order.
    known: Option<(String, String)>,
    /// Issue #904: Σ(5 + labels) over the listed members; 0 when not listed.
    known_nodes: usize,
    /// The series count, when the resolution carried a list.
    series: Option<usize>,
    /// The selector's fetch window `(lo, hi]`.
    window: (i64, i64),
    /// Today's fetch for the selector, sent only on F6 or F13.
    fallback: SelectorFetchPlan,
    /// `None` for a `Raw` arm.
    level: Option<LevelSide>,
}

impl PushSide {
    /// Issue #983: whether a level statement names this side's IDs once:
    /// always for the ID statement, and above
    /// [`super::grouped_sql::LEVEL_IDS_KNOWN_ABOVE`] series for a list.
    fn ids_once(&self) -> bool {
        self.known.is_none()
            || self
                .series
                .is_some_and(|n| n > super::grouped_sql::LEVEL_IDS_KNOWN_ABOVE)
    }

    /// How the side's statements name its series.
    fn sql_series(&self) -> super::grouped_sql::SideSeries<'_> {
        match &self.known {
            Some((list, members)) => super::grouped_sql::SideSeries::Known { list, members },
            None => super::grouped_sql::SideSeries::Ids { ids: &self.ids_sql },
        }
    }
}

/// Issue #579 part 4: a `Level` side's level. Issue #810 (D1): the
/// route's level alone, over the selector's fetch window.
struct LevelSide {
    table: String,
    res_ms: i64,
    window: (i64, i64),
}

/// Issue #579 part 4: the node a [`PushSide`] list is staged for: shape A
/// over a rollup level with its `increase` scale, or shape C.
enum NodeShape<'a> {
    Level(&'a super::grouped::RangeShape, Option<f64>),
    Join(&'a super::grouped::JoinShape),
}

/// One side of a [`NodeShape`], in side order.
struct SideSpec<'a> {
    func: super::grouped::PushedRangeFn,
    range_ms: i64,
    scale: Option<f64>,
    metric_name: &'a str,
}

impl NodeShape<'_> {
    fn grid(&self) -> super::grouped::Grid {
        match self {
            NodeShape::Level(r, _) => r.grid,
            NodeShape::Join(j) => j.grid,
        }
    }

    fn sides(&self) -> Vec<SideSpec<'_>> {
        match self {
            NodeShape::Level(r, scale) => vec![SideSpec {
                func: r.func,
                range_ms: r.range_ms,
                scale: *scale,
                metric_name: r.metric_name.as_deref().unwrap_or(""),
            }],
            NodeShape::Join(j) => [&j.lhs, &j.rhs]
                .into_iter()
                .map(|s| SideSpec {
                    func: s.func,
                    range_ms: s.range_ms,
                    scale: s.scale,
                    metric_name: &s.metric_name,
                })
                .collect(),
        }
    }

    /// What `range_node` reads the rows by — the grid — and the output's
    /// delayed name drop.
    fn push(&self) -> (super::grouped::RangePush, bool) {
        match self {
            NodeShape::Level(r, _) => (super::grouped::decide_range(r), true),
            NodeShape::Join(j) => (
                super::grouped::RangePush {
                    op: j.op,
                    func: j.lhs.func,
                    selector: j.lhs.selector,
                    metric_name: Some(j.lhs.metric_name.clone()),
                    grouping: j.grouping.clone(),
                    grid: j.grid,
                    range_ms: j.lhs.range_ms,
                },
                j.bool_modifier,
            ),
        }
    }
}

/// Issue #579: a shape-A node as the phase-1 loop hands it to
/// `stage_range_push`.
struct RangeStage {
    selector_id: SelectorId,
    self_pos: usize,
    push: super::grouped::RangePush,
    /// The selector's series ID statement, which every statement nests.
    ids_sql: String,
    /// The series count, when the resolution carried a list.
    series: Option<usize>,
    /// Today's fetch for the selector, sent only on F6.
    fallback: SelectorFetchPlan,
}

/// Issues #549 and #579: a pushed node whose resolution confirmed it, with
/// the statements it renders.
enum PendingPush {
    /// Shape B: one run statement; none for an empty resolution.
    Instant {
        self_pos: usize,
        push: super::grouped::GroupedPush,
        sql: Option<String>,
    },
    /// Shapes A and C: the node's one statement, and today's fetch for
    /// each selector of the node, sent only on F6.
    Range {
        self_pos: usize,
        push: super::grouped::RangePush,
        /// The node's one statement; none for a listed node with no series.
        sql: Option<String>,
        fallbacks: Vec<(SelectorId, SelectorFetchPlan)>,
        /// The output's delayed name drop: `true` over a range function,
        /// shape C's `bool` (part 4, plan section 5.3).
        drop_name: bool,
        /// The node's `Level` sides.
        level_sides: Vec<SelectorId>,
        /// Addendum r6: with a `Level` side, how each `Raw` side is read
        /// again raw.
        again: Vec<(SelectorId, Again)>,
        /// Issue #904 part 6: `sql` reads statement R inside it, under
        /// this series cap.
        mem_cap: Option<u64>,
        /// Issue #989 step 1: the form of `sql`'s rows, as its renderer
        /// wrote it.
        rows: super::grouped_sql::RowFormat,
    },
    /// Issue #904 part 6: a shape-B node over a selector with no metric
    /// name, as one statement that reads its runs.
    Mem {
        self_pos: usize,
        shape: super::grouped::GroupedShape,
        sql: String,
        cap: u64,
    },
}

/// A [`PendingPush`] whose statements have run.
enum PushResult {
    Instant {
        self_pos: usize,
        push: super::grouped::GroupedPush,
        runs: Vec<super::grouped::Run>,
    },
    Range {
        self_pos: usize,
        push: super::grouped::RangePush,
        /// The node's statement's rows, read compactly (issue #989 step
        /// 1); empty when none was sent.
        rows: super::grouped::RangeRows,
        fallbacks: Vec<(SelectorId, SelectorFetchPlan)>,
        drop_name: bool,
        /// The node's `Level` sides.
        level_sides: Vec<SelectorId>,
        again: Vec<(SelectorId, Again)>,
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
        sqls: Vec<String>,
        labels_by_fp: HashMap<Fingerprint, LabelSet>,
        /// The read's `(lower_excl, upper_incl)`; issue #904 part 4 merges
        /// reads by it.
        window: (i64, i64),
    },
    /// `SqlFallback` path: the nested-subquery read, its float and
    /// histogram parts and, issue #904 part 5, its series' labels in one
    /// statement ([`sample_sql::labelled_paired_fetch`]).
    Fallback {
        sql: String,
        /// Issue #82: `Some(max_info_series)` for an `info_family`
        /// selector, whose statement checks the cap before it reads a
        /// sample (issue #904 part 5); more label rows than the cap is
        /// `InfoCardinality`.
        info_cap: Option<u64>,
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
        nested: bool,
        /// The read's `(lower_excl, upper_incl)`; issue #904 part 4 merges
        /// reads by it.
        window: (i64, i64),
    },
    /// Issue #904 part 5: a selector with no metric name, its samples and
    /// its series' names and labels in one statement.
    Nameless {
        sql: String,
        cap: u64,
        info_cap: Option<u64>,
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

/// Issue #18 follow-up, R4: where routing is decided. A selector that is
/// eligible and fits a level of width at most `res` routes, however the
/// label cache resolved its series: from the cache's list, or by the
/// fallback's series statement. Otherwise the resolution is handed back
/// for the raw route.
fn routed_series(
    sel: &SelectorSpec,
    p: &pulsus_promql::PlanParams,
    levels: &super::rollup::Levels,
    res: i64,
    resolution: LabelledResolution,
) -> Result<(super::rollup::Route, RollupSeries), LabelledResolution> {
    if !super::rollup::eligible(sel) {
        return Err(resolution);
    }
    let Some(route) = super::rollup::route(sel, p, levels, res) else {
        return Err(resolution);
    };
    let series = match resolution {
        LabelledResolution::Series(pairs) => RollupSeries::Known(pairs),
        LabelledResolution::SqlFallback { sql, .. } => RollupSeries::Resolve(sql),
    };
    Ok((route, series))
}

/// Issue #18 follow-up, R4: how a routed selector's series are known,
/// from its resolution.
#[allow(dead_code)]
fn rollup_series(_resolution: LabelledResolution) -> RollupSeries {
    RollupSeries::Known(Vec::new())
}

/// Issue #18 follow-up, R4: how a routed selector's series are known.
#[derive(Debug, PartialEq)]
enum RollupSeries {
    /// From the label cache, ascending by series ID once planned.
    Known(Vec<(Fingerprint, LabelSet)>),
    /// The series-ID statement the cache's SQL fallback gave: the series
    /// and their labels are read by it before the levels.
    Resolve(String),
}

/// Issue #810 (D11): a routed selector's one statement, decided in phase 1.
struct RollupFetch {
    route: super::rollup::Route,
    /// The label cache's series, ascending, when it listed them.
    pairs: Option<Vec<(Fingerprint, LabelSet)>>,
    /// Their literal list.
    known: Option<String>,
    /// The selector's series ID statement.
    ids: String,
    /// The statement names its series by `ids`, and reads their labels.
    by_ids: bool,
    sql: String,
    /// The selector's fetch window `(lo, hi]`.
    window: (i64, i64),
    /// Its window in the routing-off plan, read with `hist_n > 0` (D9).
    raw_window: (i64, i64),
    /// Issue #836: the shards its built point is taken over.
    shards: u32,
}

impl RollupFetch {
    /// How the selector is read again raw, its statement unsent.
    fn into_again(self) -> Again {
        Again {
            labels: self
                .pairs
                .filter(|_| !self.by_ids)
                .unwrap_or_default()
                .into_iter()
                .collect(),
            known: self.known.filter(|_| !self.by_ids),
            ids: self.ids,
            raw_window: self.raw_window,
        }
    }
}

/// Addendum r6: how a selector whose read returned level rows, in a query
/// found raw, is read again raw: in the form its read took, by the label
/// cache's list or by its ID statement.
struct Again {
    /// The series' labels the read had.
    labels: HashMap<Fingerprint, LabelSet>,
    known: Option<String>,
    ids: String,
    /// Its window in the routing-off plan.
    raw_window: (i64, i64),
}

/// Issue #810 (D11): a routed statement's series labels: the label cache's
/// `pairs`, and the labels arm's rows.
fn routed_labels(
    rows: &[super::rollup::RoutedRow],
    pairs: Option<Vec<(Fingerprint, LabelSet)>>,
) -> HashMap<Fingerprint, LabelSet> {
    routed_labels_onto(rows, pairs.unwrap_or_default().into_iter().collect())
}

/// [`routed_labels`] onto labels already known.
fn routed_labels_onto(
    rows: &[super::rollup::RoutedRow],
    mut labels: HashMap<Fingerprint, LabelSet>,
) -> HashMap<Fingerprint, LabelSet> {
    for r in rows.iter().filter(|r| r.arm == 2) {
        labels
            .entry(r.fingerprint)
            .or_insert_with(|| crate::canonical_labels::parse_canonical_label_set(&r.labels));
    }
    labels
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
        .filter(|r| r.arm == 3)
        .map(|r| SampleRow {
            fingerprint: r.fingerprint,
            unix_milli: r.t,
            value: r.last,
        })
        .collect();
    let hists: Vec<HistSampleRow> = rows
        .iter()
        .filter(|r| r.arm == 1)
        .filter_map(|r| {
            r.h.first().map(|h| HistSampleRow {
                fingerprint: r.fingerprint,
                unix_milli: r.t,
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                zero_count: h.zero_count,
                count: h.count,
                sum: h.sum,
                pos_span_offsets: h.pos_span_offsets.clone(),
                pos_span_lengths: h.pos_span_lengths.clone(),
                pos_bucket_deltas: h.pos_bucket_deltas.clone(),
                neg_span_offsets: h.neg_span_offsets.clone(),
                neg_span_lengths: h.neg_span_lengths.clone(),
                neg_bucket_deltas: h.neg_bucket_deltas.clone(),
                custom_values: h.custom_values.clone(),
                counter_reset_hint: h.counter_reset_hint,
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

/// Issue #316: the 400 `bad_data` an uncompilable `__name__` regex earns,
/// for the two concrete-name sites that evaluate name matchers in-process
/// with nothing to delegate to. `None` when every name matcher compiles —
/// the caller then keeps its degraded-cache `422`, which is what a screened
/// (rather than invalid) pattern genuinely is.
fn invalid_name_matcher_error(name_matchers: &[super::matcher::LabelMatcher]) -> Option<ReadError> {
    super::re2_authority::first_invalid_regex_detail(&[name_matchers])
        .map(|detail| ReadError::Promql(PromqlError::InvalidRegexMatcher { detail }))
}

/// Issue #635 part 3: whether a selector resolves in SQL through the label
/// index rather than in the label cache — no concrete metric name and no
/// `__name__` matcher. A `__name__` matcher is resolved against the
/// cache's names.
fn resolves_through_the_label_index(sel: &SelectorSpec) -> bool {
    sel.metric_name.is_none() && sel.name_matchers.is_empty()
}

/// The order the fan-out answered in before issue #623, when its rows
/// arrived by name: sorted names, then ascending IDs.
fn sort_fan_out(series: &mut [FetchedSeries]) {
    series.sort_by(|a, b| {
        (a.metric_name.as_deref(), a.fingerprint).cmp(&(b.metric_name.as_deref(), b.fingerprint))
    });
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
/// The results are moved in because `spawn_blocking` needs `Send +
/// 'static`; they are owned data with no pooled connection lease.
async fn nodes_offloaded(
    gate: &crate::eval_gate::EvalGate,
    results: Vec<PushResult>,
) -> Result<Vec<(usize, pulsus_promql::PushedNode)>, ReadError> {
    let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let token = pulsus_promql::CancelToken::new(std::sync::Arc::clone(&flag));
    let _guard = CancelOnDrop(flag);
    let run = move || {
        let mut out = Vec::with_capacity(results.len());
        for result in results {
            match result {
                PushResult::Instant {
                    self_pos,
                    push,
                    runs,
                } => out.push((
                    self_pos,
                    super::grouped::instant_node(&push, vec![runs], &token)?,
                )),
                PushResult::Range {
                    self_pos,
                    push,
                    rows,
                    drop_name,
                    ..
                } => match super::grouped::range_rows_node(&push, rows, drop_name, &token)? {
                    super::grouped::RangeOutcome::Node(node) => out.push((self_pos, node)),
                    // The caller took every result whose sentinel counted
                    // a histogram sample out before this point.
                    super::grouped::RangeOutcome::Histograms(_) => {
                        return Err(pulsus_promql::PromqlError::Unsupported {
                            construct: "a pushed node over histogram samples".to_string(),
                        });
                    }
                },
            }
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
/// part's selector and [`sample_sql::paired_fetch_merged`]'s text — or
/// `None` when the request is sent as today: a pushed node is pending, a
/// read is not one listed statement (`Empty` reads and listed reads with
/// no series are left out), fewer than 2 or more than
/// [`MAX_MERGED_READS`] reads remain, or the text reaches `cap`.
fn merged_listed_read(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    plans: &[SelectorFetchPlan],
    pushed: bool,
    cap: u64,
) -> Option<(Vec<SelectorId>, String)> {
    if pushed {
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
            SelectorFetchPlan::Multi {
                sql: MultiSql::One(_),
                nested: false,
                ..
            } => {}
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
    let parts: Vec<sample_sql::PairedPart<'_>> = lists
        .iter()
        .map(
            |(fps, (lower_excl_ms, upper_incl_ms))| sample_sql::PairedPart {
                fps,
                lower_excl_ms: *lower_excl_ms,
                upper_incl_ms: *upper_incl_ms,
            },
        )
        .collect();
    let sql = sample_sql::paired_fetch_merged(tenant, samples_table, hist_table, &parts);
    fits_text(&sql, cap).then_some((selectors, sql))
}

/// #835 addendum: the statements a listed selector's read sends: one paired
/// statement over the whole sorted list, or, when that would pass
/// `text_cap` (the dispatcher's limit, measured as it measures), one paired
/// statement per [`sample_sql::CHUNK_THRESHOLD`]-fingerprint chunk.
fn listed_statements(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    mut fps: Vec<Fingerprint>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    text_cap: u64,
) -> Vec<String> {
    // No series, no statement.
    if fps.is_empty() {
        return Vec::new();
    }
    fps.sort_unstable();
    let lits = sql_literals(&fps);
    let paired = |chunk: &[FpLiteral]| {
        sample_sql::paired_fetch(
            tenant,
            samples_table,
            hist_samples_table,
            sample_sql::PairedSeries::List(chunk),
            lower_excl_ms,
            upper_incl_ms,
        )
    };
    let one = paired(&lits);
    if fits_text(&one, text_cap) {
        return vec![one];
    }
    drop(one);
    sample_sql::chunk_fingerprints(&lits, sample_sql::CHUNK_THRESHOLD)
        .into_iter()
        .map(paired)
        .collect()
}

/// Whether `sql` is under the dispatcher's text limit `cap`, measured over
/// its escaped text as the dispatcher measures it.
fn fits_text(sql: &str, cap: u64) -> bool {
    (crate::logql::exec::escape_query_placeholders(sql).len() as u64) < cap
}

/// #835 addendum: the multi-name read's statements.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MultiSql {
    /// One paired statement.
    One(String),
    /// Today's two, past the text limit.
    Two { sql: String, hist_sql: String },
}

/// #835 addendum: the multi-name read's statements: one paired statement
/// over the flat list, or today's two when that would pass `text_cap`.
fn multi_statements(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    text_cap: u64,
) -> Result<MultiSql, crate::logql::TooBroadReason> {
    crate::querytext::ensure_fingerprint_set_fits(&pulsus_model::FpSet(fps))?;
    let one = sample_sql::paired_fetch(
        tenant,
        samples_table,
        hist_samples_table,
        sample_sql::PairedSeries::List(fps),
        lower_excl_ms,
        upper_incl_ms,
    );
    if fits_text(&one, text_cap) {
        return Ok(MultiSql::One(one));
    }
    Ok(MultiSql::Two {
        sql: sample_sql::sample_fetch_multi(
            tenant,
            samples_table,
            fps,
            lower_excl_ms,
            upper_incl_ms,
        )?,
        hist_sql: sample_sql::hist_sample_fetch_multi(
            tenant,
            hist_samples_table,
            fps,
            lower_excl_ms,
            upper_incl_ms,
        )?,
    })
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

/// Issue #904 part 6: what a statement-R-fed shape-B statement
/// ([`super::grouped_sql::grouped_fetch_by_mem`]) read: the group keys,
/// `toJSONString(keys)`, and each run as `(gid, gi_start, gi_end, agg,
/// flags)`.
struct MemRead {
    keys_json: String,
    runs: Vec<(u32, u32, u32, f64, u8)>,
}

/// Today's `OverCardinality` for `matched` series past `cap`.
fn over_cardinality(matched: u64, cap: u64) -> ReadError {
    ReadError::NamelessSelectorUnresolvable {
        reason: format!(
            "{:?}",
            super::labels::FallbackReason::OverCardinality {
                matched: usize::try_from(matched).unwrap_or(usize::MAX),
                cap,
            }
        ),
    }
}

/// The error of a statement that returned no sentinel row.
fn no_sentinel() -> ReadError {
    ReadError::NamelessSelectorUnresolvable {
        reason: "issue #904 part 6: the pushed statement returned no series count".into(),
    }
}

/// Issue #904 part 6 (D3): a statement-R-fed shape-B statement's rows,
/// read and charged one at a time as they arrive, as today charged them
/// (addendum 4): a node today's threshold pushes (`series_n >= 2 *
/// groups_n`) is charged one unit a run; one it declines is charged its raw
/// samples, each group's count arriving on a row at the extra grid index
/// `grid_n`. Each run carries its node's mode (`raw` when declined), so it
/// is charged, or not, as it arrives (review r2): a refusal comes at the
/// row today's refused at. The sentinel is never charged.
struct MemCharge {
    cap: u64,
    grid_n: u32,
    /// The sentinel's `(series_n, groups_n, keys text)`.
    sentinel: Option<(u64, u64, String)>,
    /// Each run with its group index still in the `fingerprint` column.
    runs: Vec<(Fingerprint, u32, u32, f64, u8)>,
}

impl MemCharge {
    fn new(cap: u64, grid_n: u32) -> Self {
        MemCharge {
            cap,
            grid_n,
            sentinel: None,
            runs: Vec::new(),
        }
    }

    fn row(&mut self, budget: &SampleBudget, row: LabelledPairedRow) -> Result<(), ReadError> {
        match row.arm {
            6 => {
                let text = row
                    .h
                    .into_iter()
                    .next()
                    .map(|x| x.labels)
                    .unwrap_or_default();
                // Both counts are lengths, so whole and non-negative.
                self.sentinel = Some((u64::try_from(row.t).unwrap_or(0), row.v as u64, text));
            }
            // A declined node's raw sample count for one group: today's
            // charge, not a run.
            5 if row.t >> 32 == i64::from(self.grid_n) => {
                // A count, so whole and non-negative.
                budget
                    .charge_n(row.v as u64)
                    .map_err(ReadError::QueryTooBroad)?;
            }
            5 => {
                // A declined node's runs are not charged: its raw count is.
                if row.h.first().is_none_or(|x| x.labels != "raw") {
                    budget.charge_one().map_err(ReadError::QueryTooBroad)?;
                }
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

    /// After the stream: today's `OverCardinality` past the cap, else the
    /// runs.
    fn finish(self) -> Result<MemRead, ReadError> {
        let (series_n, groups_n, keys_json) = self.sentinel.ok_or_else(no_sentinel)?;
        if series_n > self.cap {
            return Err(over_cardinality(series_n, self.cap));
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
        Ok(MemRead { keys_json, runs })
    }
}

/// Issue #904 part 6 (D3): a statement-R-fed shape-A statement's rows
/// ([`super::grouped_sql::range_aggregate_fetch_by_mem`]), charged as they
/// arrive: each data row once; the histogram-count row once both sentinel
/// rows are in, and only when `0 < series_n <= cap`; the series row never.
struct RangeCharge {
    cap: u64,
    series_n: Option<u64>,
    /// The histogram-count row arrived before the series row, and is not
    /// charged yet.
    hist_waiting: bool,
    /// Issue #989 step 1: each row's key interned as it arrives.
    rows: super::grouped::RangeRows,
}

impl RangeCharge {
    fn new(cap: u64) -> Self {
        RangeCharge {
            cap,
            series_n: None,
            hist_waiting: false,
            rows: super::grouped::RangeRows::default(),
        }
    }

    fn row(
        &mut self,
        budget: &SampleBudget,
        row: super::grouped_rows::RangeAggRow,
    ) -> Result<(), ReadError> {
        if super::grouped::is_series_sentinel(&row.gid) {
            // A count, so whole and non-negative.
            self.series_n = Some(row.agg.unwrap_or(0.0) as u64);
            if std::mem::take(&mut self.hist_waiting) {
                self.charge_histograms(budget)?;
            }
        } else if super::grouped::is_histogram_sentinel(&row.gid) {
            if self.series_n.is_some() {
                self.charge_histograms(budget)?;
            } else {
                self.hist_waiting = true;
            }
        } else {
            budget.charge_one().map_err(ReadError::QueryTooBroad)?;
        }
        self.rows.push_plain(row);
        Ok(())
    }

    /// The histogram-count row, charged as today's statement charged it:
    /// only where today sent one, with some series and none past the cap.
    fn charge_histograms(&self, budget: &SampleBudget) -> Result<(), ReadError> {
        if self.series_n.is_some_and(|n| n > 0 && n <= self.cap) {
            budget.charge_one().map_err(ReadError::QueryTooBroad)?;
        }
        Ok(())
    }

    /// After the stream: today's `OverCardinality` past the cap, no rows
    /// when no series matched, else the node's rows.
    fn finish(self) -> Result<super::grouped::RangeRows, ReadError> {
        let series_n = self.series_n.ok_or_else(no_sentinel)?;
        if series_n > self.cap {
            return Err(over_cardinality(series_n, self.cap));
        }
        if series_n == 0 {
            return Ok(super::grouped::RangeRows::default());
        }
        Ok(self.rows)
    }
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
            .map(|h| MultiHistSampleRow {
                fingerprint: h.fingerprint,
                unix_milli: h.unix_milli,
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                zero_count: h.zero_count,
                count: h.count,
                sum: h.sum,
                pos_span_offsets: h.pos_span_offsets,
                pos_span_lengths: h.pos_span_lengths,
                pos_bucket_deltas: h.pos_bucket_deltas,
                neg_span_offsets: h.neg_span_offsets,
                neg_span_lengths: h.neg_span_lengths,
                neg_bucket_deltas: h.neg_bucket_deltas,
                custom_values: h.custom_values,
                counter_reset_hint: h.counter_reset_hint,
            })
            .collect(),
    )
}

/// #835 addendum: a paired read's rows split by part, each part's order
/// kept.
fn split_paired(rows: Vec<PairedSampleRow>) -> (Vec<SampleRow>, Vec<HistSampleRow>) {
    let mut floats = Vec::new();
    let mut hists = Vec::new();
    for r in rows {
        if r.arm == 1 {
            if let Some(h) = r.h.into_iter().next() {
                hists.push(HistSampleRow {
                    fingerprint: r.fingerprint,
                    unix_milli: r.t,
                    schema: h.schema,
                    zero_threshold: h.zero_threshold,
                    zero_count: h.zero_count,
                    count: h.count,
                    sum: h.sum,
                    pos_span_offsets: h.pos_span_offsets,
                    pos_span_lengths: h.pos_span_lengths,
                    pos_bucket_deltas: h.pos_bucket_deltas,
                    neg_span_offsets: h.neg_span_offsets,
                    neg_span_lengths: h.neg_span_lengths,
                    neg_bucket_deltas: h.neg_bucket_deltas,
                    custom_values: h.custom_values,
                    counter_reset_hint: h.counter_reset_hint,
                });
            }
        } else {
            floats.push(SampleRow {
                fingerprint: r.fingerprint,
                unix_milli: r.t,
                value: r.v,
            });
        }
    }
    (floats, hists)
}

/// Issue #549: the node's one run statement over all its members (issue
/// #904 part 2), or `None` when the resolution is empty and nothing is
/// sent. `gids` is parallel to `fingerprints`, both in member order.
fn grouped_statement(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    push: &super::grouped::GroupedPush,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Option<String> {
    if push.fingerprints.is_empty() {
        return None;
    }
    Some(super::grouped_sql::grouped_fetch(
        tenant,
        samples_table,
        hist_samples_table,
        &sql_literals(&push.fingerprints),
        &push.gids,
        push.grid,
        lower_excl_ms,
        upper_incl_ms,
        push.op,
    ))
}

/// Fetches every already-built SQL string concurrently via `join_all`,
/// concatenating results in **dispatch order** — `join_all` returns
/// results in **input order**, regardless of which future actually
/// completes first, so out-of-order completion never reorders the merged
/// rows. Proven by
/// `fetch_all_concurrently_merges_in_dispatch_order_despite_reversed_completion`
/// below (a mock fetch layer whose earlier-dispatched SQL deliberately
/// completes *after* its later-dispatched sibling).
async fn fetch_all_concurrently<R, F, Fut>(sqls: Vec<String>, fetch: F) -> Result<Vec<R>, ReadError>
where
    F: Fn(String) -> Fut,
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
    ($a:expr, $b:expr) => {
        $a.schema == $b.schema
            && $a.zero_threshold.to_bits() == $b.zero_threshold.to_bits()
            && $a.zero_count == $b.zero_count
            && $a.count == $b.count
            && $a.sum.to_bits() == $b.sum.to_bits()
            && $a.counter_reset_hint == $b.counter_reset_hint
            && $a.pos_span_offsets == $b.pos_span_offsets
            && $a.pos_span_lengths == $b.pos_span_lengths
            && $a.pos_bucket_deltas == $b.pos_bucket_deltas
            && $a.neg_span_offsets == $b.neg_span_offsets
            && $a.neg_span_lengths == $b.neg_span_lengths
            && $a.neg_bucket_deltas == $b.neg_bucket_deltas
            && $a.custom_values.len() == $b.custom_values.len()
            && $a
                .custom_values
                .iter()
                .zip(&$b.custom_values)
                .all(|(x, y)| x.to_bits() == y.to_bits())
    };
}

/// The 128-bit digest behind [`HistPoint::identity`], over the same
/// columns [`same_stored_histogram`] compares and in the same order.
/// Floats enter as `to_bits()`, so `0.0` and `-0.0` digest differently
/// exactly as they compare differently.
macro_rules! stored_histogram_identity {
    ($h:expr) => {{
        use xxhash_rust::xxh3::Xxh3;
        let mut d = Xxh3::new();
        d.update(&($h.schema as i64).to_le_bytes());
        d.update(&$h.zero_threshold.to_bits().to_le_bytes());
        d.update(&$h.zero_count.to_le_bytes());
        d.update(&$h.count.to_le_bytes());
        d.update(&$h.sum.to_bits().to_le_bytes());
        d.update(&[$h.counter_reset_hint]);
        for v in &$h.pos_span_offsets {
            d.update(&v.to_le_bytes());
        }
        for v in &$h.pos_span_lengths {
            d.update(&v.to_le_bytes());
        }
        for v in &$h.pos_bucket_deltas {
            d.update(&v.to_le_bytes());
        }
        for v in &$h.neg_span_offsets {
            d.update(&v.to_le_bytes());
        }
        for v in &$h.neg_span_lengths {
            d.update(&v.to_le_bytes());
        }
        for v in &$h.neg_bucket_deltas {
            d.update(&v.to_le_bytes());
        }
        for v in &$h.custom_values {
            d.update(&v.to_bits().to_le_bytes());
        }
        d.digest128()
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
        for (k, h) in hists.iter().enumerate() {
            if hists[..k].iter().any(|prev| prev.same_stored_value(h)) {
                continue;
            }
            out.push(Sample::hist(t_ms, h.decode()?));
        }
        return Ok(());
    }
    let mut by_identity: HashMap<u128, Vec<usize>> = HashMap::new();
    for (k, h) in hists.iter().enumerate() {
        let identity = h.identity();
        let seen = by_identity.entry(identity).or_default();
        if seen.iter().any(|&j| hists[j].same_stored_value(h)) {
            continue;
        }
        seen.push(k);
        out.push(Sample::hist(t_ms, h.decode()?));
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
fn count_examined(n: u64) {
    RUN_SAMPLES_EXAMINED.with(|c| c.set(c.get() + n));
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
    let runs = |starts: &[usize], n: usize| -> Vec<(usize, usize)> {
        starts
            .iter()
            .enumerate()
            .map(|(i, &s)| (s, starts.get(i + 1).copied().unwrap_or(n)))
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
            for (c, e) in runs.iter_mut() {
                let from = *c;
                while *c < *e && at(*c) == fp {
                    *c += 1;
                }
                spans.push((from, *c));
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
        .map(|s| {
            let upper_extra = if s.smoothed {
                plan.params.lookback_ms
            } else {
                0
            };
            upper_extra - s.fetch.total_offset_ms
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
        QueryValue::Vector(v) => {
            if v.iter().any(|s| s.h.is_some()) {
                QueryResult::VectorHist(
                    v.into_iter()
                        .map(|s| HistVectorSample {
                            labels: with_metric_name(s.labels, s.metric_name),
                            value: match s.h {
                                Some(h) => HistOrFloat::Hist(h),
                                None => HistOrFloat::Float(s.v),
                            },
                        })
                        .collect(),
                )
            } else {
                vector_to_query_result(v)
            }
        }
        QueryValue::Matrix(m) => {
            if m.iter().any(|s| s.points.iter().any(|p| p.h.is_some())) {
                QueryResult::MatrixHist(
                    m.into_iter()
                        .map(|s: RangeSeries| HistMatrixSeries {
                            labels: with_metric_name(s.labels, s.metric_name),
                            points: s
                                .points
                                .into_iter()
                                .map(|p| {
                                    let v = match p.h {
                                        Some(h) => HistOrFloat::Hist(h),
                                        None => HistOrFloat::Float(p.v),
                                    };
                                    (p.t_ms, v)
                                })
                                .collect(),
                        })
                        .collect(),
                )
            } else {
                QueryResult::Matrix(
                    m.into_iter()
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
    use super::*;

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    /// **U5 (issue #904 part 6): a charge that passes the budget stops the
    /// drain at the refused row**; the cap and the empty answer are judged
    /// after the stream with nothing charged.
    #[tokio::test(flavor = "current_thread")]
    async fn charges_stop_the_drain_at_the_refused_row() {
        use super::super::dispatch::drain_each;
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
        let refused = |e: &ReadError| {
            matches!(
                e,
                ReadError::QueryTooBroad(TooBroadReason::MetricSamples { cap: 2 })
            )
        };

        // Refused on the second data row, the fourth poll.
        let polls = Cell::new(0u32);
        let budget = SampleBudget::new(2);
        let mut charge = RangeCharge::new(50_000);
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
        let got = drain_each(stream, 1, |r| charge.row(&budget, r)).await;
        let err = got.expect_err("the third charge passes the budget");
        assert!(refused(&err), "{err:?}");
        assert_eq!(polls.get(), 4);
        // Two admitted, and the refused third: the counter counts each try.
        assert_eq!(budget.used(), 3);

        // Over the cap: nothing charged, today's error after the stream.
        let budget = SampleBudget::new(2);
        let mut charge = RangeCharge::new(50_000);
        let stream = futures::stream::iter(vec![Ok(series(50_001.0)), Ok(hist())]);
        drain_each(stream, 1, |r| charge.row(&budget, r))
            .await
            .expect("the drain ends normally");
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
        let mut charge = RangeCharge::new(50_000);
        let stream = futures::stream::iter(vec![Ok(hist()), Ok(series(0.0))]);
        drain_each(stream, 1, |r| charge.row(&budget, r))
            .await
            .expect("the drain ends normally");
        assert_eq!(budget.used(), 0);
        assert!(charge.finish().expect("empty").is_empty());

        // Shape B: refused on the third run row, the fourth poll.
        let labelled = |arm: u8, t: i64, v: f64, text: &str| LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(9),
            t,
            v,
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
        let mut charge = MemCharge::new(50_000, 1);
        let stream = futures::stream::iter(vec![
            Ok(labelled(6, 4, 1.0, "[[]]")),
            Ok(labelled(5, 1, 1.0, "")),
            Ok(labelled(5, 2, 1.0, "")),
            Ok(labelled(5, 3, 1.0, "")),
            Err(failure()),
        ])
        .inspect(|_| polls.set(polls.get() + 1));
        let got = drain_each(stream, 1, |r| charge.row(&budget, r)).await;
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
        let mut charge = MemCharge::new(50_000, 1);
        let row = |arm: u8, fp: u128, t: i64, v: f64, text: &str| LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(fp),
            t,
            v,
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
        for r in [
            row(6, 0, 3, 3.0, keys),
            row(5, 0, 0, 1.0, "raw"),
            row(5, 1, 0, 1.0, "raw"),
            row(5, 2, 0, 1.0, "raw"),
        ] {
            charge.row(&budget, r).expect("charged");
        }
        let MemRead { keys_json, runs } = charge.finish().expect("the runs");
        assert_eq!(keys_json, keys);
        assert_eq!(runs.iter().map(|r| r.0).collect::<Vec<_>>(), vec![0, 1, 2]);
    }

    /// One run-statement row for the addendum 4 charge tests.
    fn mem_row(arm: u8, gid: u128, t: i64, v: f64, text: &str) -> LabelledPairedRow {
        LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(gid),
            t,
            v,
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

    /// **Addendum 4 (issue #904 part 6): a node today's threshold declines
    /// is charged today's raw samples**, carried by each group's row at the
    /// extra grid index `grid_n`, and its runs are not charged.
    #[test]
    fn mem_charge_takes_todays_raw_count_on_a_decline() {
        let keys = format!(
            "[{}]",
            (0..11)
                .map(|g| format!(r#"[["s","{g}"]]"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let rows = || {
            let mut rows = Vec::new();
            // Review r2: each run carries its node's mode, `raw` for a
            // node today's threshold declines.
            for g in 0..11u128 {
                rows.push(mem_row(5, g, 0, 1.0, "raw"));
                rows.push(mem_row(5, g, (1i64 << 32) | 1, 5.0, "raw"));
            }
            rows.push(mem_row(6, 0, 11, 11.0, &keys));
            rows
        };
        let budget = SampleBudget::new(55);
        let mut charge = MemCharge::new(50_000, 1);
        for r in rows() {
            charge.row(&budget, r).expect("within the budget");
        }
        assert_eq!(budget.used(), 55);
        let MemRead { runs, .. } = charge.finish().expect("the runs");
        assert_eq!(runs.len(), 11);
        assert!(runs.iter().all(|r| r.1 == 0 && r.2 == 0), "{runs:?}");

        let budget = SampleBudget::new(54);
        let mut charge = MemCharge::new(50_000, 1);
        let got = rows().into_iter().try_for_each(|r| charge.row(&budget, r));
        assert!(
            matches!(
                got,
                Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                    cap: 54
                }))
            ),
            "{got:?}"
        );
        // 54 admitted and the refused 55th, as today's row-by-row charge.
        assert_eq!(budget.used(), 55);

        // Review r2, finding 2: a group's count stops at the first sample
        // past the cap, where today's charge stopped.
        let budget = SampleBudget::new(2);
        let mut charge = MemCharge::new(50_000, 1);
        let got = charge.row(&budget, mem_row(5, 0, (1i64 << 32) | 1, 5.0, "raw"));
        assert!(
            matches!(
                got,
                Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                    cap: 2
                }))
            ),
            "{got:?}"
        );
        assert_eq!(budget.used(), 3);
    }

    /// **Review r2, finding 2: `charge_n` stops at the first unit past the
    /// cap**, as `n` calls to `charge_one` would.
    #[test]
    fn a_batch_charge_stops_at_the_first_refused_unit() {
        let budget = SampleBudget::new(2);
        assert!(budget.charge_n(5).is_err());
        assert_eq!(budget.used(), 3);
        let budget = SampleBudget::new(10);
        budget.charge_n(4).expect("within");
        budget.charge_n(6).expect("at the cap");
        assert_eq!(budget.used(), 10);
        assert!(budget.charge_n(3).is_err());
        assert_eq!(budget.used(), 11);
    }

    /// **Review r2, findings 1 and 4 (issue #904 part 6): a pushed node's
    /// runs are charged as they arrive, before the sentinel**, so the
    /// refusal is the row today refused at, and a later read error never
    /// replaces it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_run_before_the_sentinel_is_refused_where_today_refused() {
        use super::super::dispatch::drain_each;
        use futures::StreamExt;
        use std::cell::Cell;

        let polls = Cell::new(0u32);
        let budget = SampleBudget::new(2);
        let mut charge = MemCharge::new(50_000, 1);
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
        let got = drain_each(stream, 1, |r| charge.row(&budget, r)).await;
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
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            &push,
            -300_000,
            540_000,
        )
        .expect("1,001 members send a statement");
        assert_eq!(sql.matches(" AS fps").count(), 1, "one fingerprint array");
        assert!(
            sql.contains(&sample_sql::render_fingerprint_array(&sql_literals(
                &push.fingerprints
            ))),
            "the statement carries every member"
        );
        push.fingerprints.clear();
        push.gids.clear();
        assert_eq!(
            grouped_statement(
                &no_tenant(),
                "metric_samples",
                "metric_hist_samples",
                &push,
                -300_000,
                540_000,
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
        let selector = |q: &str| {
            let expr = pulsus_promql::parser::parse(q).expect("parse");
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
        for q in [r#"{job="api", status=~"5.."}"#, r#"{status=~"5.."}"#] {
            assert!(resolves_through_the_label_index(&selector(q)), "{q}");
        }
        for q in [
            r#"{__name__=~"m_1.*", job="api"}"#,
            r#"{__name__!="up", job="api"}"#,
            r#"up{job="api"}"#,
            r#"{__name__="up", job="api"}"#,
        ] {
            assert!(!resolves_through_the_label_index(&selector(q)), "{q}");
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
            info_cardinality_bound(cap as usize + 1, cap),
            Some(TooBroadReason::InfoCardinality {
                matched: cap as usize + 1,
                cap,
            })
        );
        assert_eq!(info_cardinality_bound(cap as usize, cap), None);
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
        std::thread::scope(|s| {
            for _ in 0..2 {
                s.spawn(|| {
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
        let s = metrics_read_settings(TEST_READ_MEM, false, 5);
        assert_eq!(
            s.get("max_memory_usage"),
            Some(TEST_READ_MEM.to_string().as_str())
        );
        assert_eq!(s.get("max_bytes_before_external_group_by"), Some("0"));
        assert_eq!(
            s.get("max_bytes_to_read"),
            None,
            "byte budgets remain out of scope for the metrics path (issue #398 narrows that \
             decision, it does not reverse it)"
        );
        // Issue #913 (D8): a lookup that matches nothing stays one empty
        // row, whatever a profile says.
        assert_eq!(
            s.get("empty_result_for_aggregation_by_empty_set"),
            Some("0")
        );
        // The `SqlFallback` variant layers on top and must keep both.
        for distributed in [false, true] {
            let f = series_read_settings(TEST_READ_MEM, distributed, false, 5);
            assert_eq!(
                f.get("max_memory_usage"),
                Some(TEST_READ_MEM.to_string().as_str()),
                "series_read_settings(distributed={distributed}) must carry the ceiling"
            );
            assert_eq!(f.get("max_bytes_before_external_group_by"), Some("0"));
            assert_eq!(
                f.get("empty_result_for_aggregation_by_empty_set"),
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
        let s = crate::metrics::refresh::sweep_settings(TEST_READ_MEM);
        assert_eq!(
            s.get("max_memory_usage"),
            Some(TEST_READ_MEM.to_string().as_str())
        );
        assert_eq!(s.get("max_bytes_before_external_group_by"), Some("0"));
        // Issue #623: the label side nests the series read, and the join
        // is the plain hash join.
        assert_eq!(s.get("distributed_product_mode"), Some("local"));
        assert_eq!(s.get("join_algorithm"), Some("hash"));
        // U42 (issue #778, addendum 6): the sweep names its task.
        assert_eq!(s.get("log_comment"), Some("background:label-cache-sweep"));
        // Issue #880: every cache statement reads every shard and refuses
        // a replica 30 s or more behind, whatever the server is set to.
        assert_eq!(s.get("skip_unavailable_shards"), Some("0"));
        assert_eq!(
            s.get("max_replica_delay_for_distributed_queries"),
            Some("30")
        );
        assert_eq!(
            s.get("fallback_to_stale_replicas_for_distributed_queries"),
            Some("0")
        );
        assert_eq!(s.get("prefer_localhost_replica"), Some("1"));
    }

    #[test]
    fn metrics_read_settings_sets_the_raised_query_text_cap() {
        let s = metrics_read_settings(TEST_READ_MEM, false, 5);
        assert_eq!(
            s.get("max_query_size"),
            Some(crate::querytext::MAX_QUERY_TEXT_BYTES.to_string().as_str())
        );
    }

    /// Acceptance criterion 3: the metrics path's own default-scale
    /// envelope (50,000 fingerprints) fits under the raised cap while exceeding ClickHouse's
    /// 262,144-byte default — proving the newly-sent setting is
    /// load-bearing here too (`fetch_rows` previously sent NO settings at
    /// all).
    #[test]
    fn metrics_default_envelope_fits_the_query_text_cap_and_exceeds_the_ch_default() {
        let fps: Vec<FpLiteral> =
            std::iter::repeat_n(Fingerprint::from_raw(u128::MAX).sql_literal(), 50_000).collect();
        let sql = sample_sql::sample_fetch_multi(&no_tenant(), "metric_samples", &fps, 0, i64::MAX)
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
        match sample_sql::sample_fetch_multi(&no_tenant(), "metric_samples", &fps, 0, i64::MAX) {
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
        let unclustered = format!("{:?}", series_read_settings(TEST_READ_MEM, false, false, 5));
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
        let clustered = format!("{:?}", series_read_settings(TEST_READ_MEM, true, false, 5));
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
            exemplar_settings(st, TEST_READ_MEM, distributed, false, 5)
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
    /// Which statements keep the guard when sent is the dispatcher's choice
    /// (U8). The label cache's own guard is in
    /// `label_cache_sweep_carries_the_memory_ceiling` (issue #880).
    #[test]
    fn the_read_builders_carry_the_lag_guard() {
        use ExemplarStatement::{Count, Rows, Series, Thinned};
        for distributed in [false, true] {
            let mut builders: Vec<(String, QuerySettings)> = vec![
                (
                    "metrics_read_settings".to_string(),
                    metrics_read_settings(TEST_READ_MEM, false, 7),
                ),
                (
                    "series_read_settings".to_string(),
                    series_read_settings(TEST_READ_MEM, distributed, false, 7),
                ),
            ];
            for st in [Count, Rows, Thinned, Series] {
                builders.push((
                    format!("exemplar_settings({st:?})"),
                    exemplar_settings(st, TEST_READ_MEM, distributed, false, 7),
                ));
            }
            for (builder, s) in &builders {
                for (name, want) in [
                    ("max_replica_delay_for_distributed_queries", "7"),
                    ("fallback_to_stale_replicas_for_distributed_queries", "1"),
                    ("prefer_localhost_replica", "1"),
                ] {
                    assert_eq!(
                        s.get(name),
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
                        metrics_read_settings(TEST_READ_MEM, skip, 5),
                    ),
                    (
                        "series_read_settings".to_string(),
                        series_read_settings(TEST_READ_MEM, distributed, skip, 5),
                    ),
                ];
                for st in [Count, Rows, Thinned, Series] {
                    builders.push((
                        format!("exemplar_settings({st:?})"),
                        exemplar_settings(st, TEST_READ_MEM, distributed, skip, 5),
                    ));
                }
                for (builder, s) in &builders {
                    for name in pulsus_clickhouse::ANSWER_PIN_NAMES {
                        assert_eq!(
                            s.get(name),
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
                    metrics_read_settings(TEST_READ_MEM, false, 5),
                ),
                (
                    "series_read_settings".to_string(),
                    series_read_settings(TEST_READ_MEM, distributed, false, 5),
                ),
            ];
            for st in [Count, Rows, Thinned, Series] {
                builders.push((
                    format!("exemplar_settings({st:?})"),
                    exemplar_settings(st, TEST_READ_MEM, distributed, false, 5),
                ));
            }
            for (builder, s) in &builders {
                assert_eq!(
                    s.get("optimize_empty_string_comparisons"),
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
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            vec![
                Fingerprint::from_raw(3),
                Fingerprint::from_raw(1),
                Fingerprint::from_raw(2),
            ],
            0,
            100,
            crate::querytext::MAX_QUERY_TEXT_BYTES,
        );
        assert_eq!(sqls.len(), 1);
        assert!(sqls[0].contains("IN ('1', '2', '3')"), "got: {}", sqls[0]);
    }

    /// **R4b (#835 addendum): one paired statement while it fits the text
    /// limit, today's chunks or today's two past it.**
    #[test]
    fn a_read_is_one_statement_until_the_text_limit() {
        let t = no_tenant();
        let fps: Vec<Fingerprint> = (1..=1_200).map(Fingerprint::from_raw).collect();
        let lits = sql_literals(&fps);
        let one = sample_sql::paired_fetch(
            &t,
            "metric_samples",
            "metric_hist_samples",
            sample_sql::PairedSeries::List(&lits),
            0,
            100,
        );
        let len = crate::logql::exec::escape_query_placeholders(&one).len() as u64;
        let listed = |cap| {
            listed_statements(
                &t,
                "metric_samples",
                "metric_hist_samples",
                fps.clone(),
                0,
                100,
                cap,
            )
        };
        assert_eq!(listed(len + 1), vec![one.clone()], "listed: over, one");
        let chunks: Vec<String> =
            sample_sql::chunk_fingerprints(&lits, sample_sql::CHUNK_THRESHOLD)
                .into_iter()
                .map(|c| {
                    sample_sql::paired_fetch(
                        &t,
                        "metric_samples",
                        "metric_hist_samples",
                        sample_sql::PairedSeries::List(c),
                        0,
                        100,
                    )
                })
                .collect();
        assert_eq!(chunks.len(), 3);
        assert_eq!(listed(len), chunks, "listed: under, today's chunks paired");
        let ten = &lits[..10];
        let one = sample_sql::paired_fetch(
            &t,
            "metric_samples",
            "metric_hist_samples",
            sample_sql::PairedSeries::List(ten),
            0,
            100,
        );
        let len = crate::logql::exec::escape_query_placeholders(&one).len() as u64;
        let multi = |cap| {
            multi_statements(
                &t,
                "metric_samples",
                "metric_hist_samples",
                ten,
                0,
                100,
                cap,
            )
            .expect("fits the set limit")
        };
        assert_eq!(multi(len + 1), MultiSql::One(one), "multi: over, one");
        assert_eq!(
            multi(len),
            MultiSql::Two {
                sql: sample_sql::sample_fetch_multi(&t, "metric_samples", ten, 0, 100)
                    .expect("sql"),
                hist_sql: sample_sql::hist_sample_fetch_multi(
                    &t,
                    "metric_hist_samples",
                    ten,
                    0,
                    100
                )
                .expect("sql"),
            },
            "multi: under, today's two"
        );
    }

    #[test]
    fn listed_statements_split_at_the_chunk_threshold_past_the_text_limit() {
        let fps: Vec<Fingerprint> = (0..1_200).map(Fingerprint::from_raw).collect();
        // Past the text limit only (#835 addendum).
        let sqls = listed_statements(
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            fps,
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
                .map(|s| InstantSample {
                    labels: s.labels.clone(),
                    metric_name: None,
                    drop_name: false,
                    t_ms: 0,
                    v: s.samples[0].v,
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
                for g in 0..GROUPS {
                    series.push(FetchedSeries {
                        fingerprint: Fingerprint::from_raw(u128::from(g as u64)),
                        metric_name: Some("foo".to_string()),
                        labels: Labels::new([("g".to_string(), format!("g{g}"))]),
                        samples: samples(1.0),
                        start_ts: None,
                        raw_overlay: None,
                    });
                }
            } else {
                let mut fp = 100_000u64;
                for g in 0..GROUPS {
                    for m in 0..MANY {
                        series.push(FetchedSeries {
                            fingerprint: Fingerprint::from_raw(u128::from(fp)),
                            metric_name: Some("bar".to_string()),
                            labels: Labels::new([
                                ("g".to_string(), format!("g{g}")),
                                ("inst".to_string(), format!("i{m}")),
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
        let g = Arc::clone(&gate);
        let handle = tokio::spawn(async move {
            evaluate_offloaded(&g, plan, data, pulsus_promql::evaluate_cancellable)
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
    /// shape driven THROUGH `evaluate_offloaded`: `N + K` concurrent calls
    /// share an `EvalGate::new(N)`, and each injected eval closure counts
    /// the evals concurrently in flight *inside the offloaded blocking
    /// task* via a `fetch_max` (read only after every task joins — no race,
    /// no wall-time assert). If the permit were dropped before the spawn,
    /// all `N + K` eval closures would run at once and `max_seen` would
    /// exceed `N`. The closure ends by running the real
    /// `pulsus_promql::evaluate`, so the integration still exercises actual
    /// eval work.
    ///
    /// The round-1 version of this test had two defects, both fixed here:
    /// 1. **Vacuous-pass window:** `entered.acquire_many(N)` only proves the
    ///    first `N` closures entered — nothing forced the `K` excess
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
    /// before the second rendezvous completes — every one of the first `N`
    /// holders is still parked, so exactly `N` fast-path successes and `K`
    /// slow-path acquisitions have occurred by that point.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offloaded_evaluate_holds_its_permit_for_the_whole_eval_bounding_concurrency() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::Duration;
        use tokio::sync::Semaphore as TokioSemaphore;

        const N: usize = 2;
        const K: usize = 3;

        let gate = Arc::new(crate::eval_gate::EvalGate::new(N));
        let release = Arc::new(AtomicBool::new(false));
        // Counts eval closures that have started running (i.e. hold a permit).
        let entered = Arc::new(TokioSemaphore::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..(N + K) {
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
        let admitted = entered.acquire_many(N as u32).await.unwrap();
        assert_eq!(
            entered.available_permits(),
            0,
            "only N eval closures may run inside evaluate_offloaded while the gate is full"
        );
        assert!(
            max_seen.load(Ordering::SeqCst) <= N,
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
            if gate.snapshot().waiting == K as u64 {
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
            K as u64,
            "exactly the K excess acquisitions take the contended slow path"
        );

        // Release everyone and let all N+K run to completion.
        drop(admitted);
        release.store(true, Ordering::SeqCst);
        for h in handles {
            let out = h.await.unwrap();
            assert!(
                matches!(out.0, pulsus_promql::QueryValue::Matrix(ref m) if !m.is_empty()),
                "each offloaded eval must produce the heavy fixture's non-empty matrix"
            );
        }

        assert_eq!(
            max_seen.load(Ordering::SeqCst),
            N,
            "the bound is tight: exactly N evals ran concurrently inside evaluate_offloaded"
        );
        assert_eq!(
            gate.snapshot().available,
            N,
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
        let g = Arc::clone(&gate);
        let s = Arc::clone(&started);
        let oc = Arc::clone(&observed_cancel);
        let fu = Arc::clone(&finished_uncancelled);
        let awaiter = tokio::spawn(async move {
            evaluate_offloaded(&g, plan, data, move |plan, data, cancel| {
                // Signals the closure is running on the blocking pool
                // (holds the eval-gate permit) before the abort below.
                s.add_permits(1);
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
        let (a, b) = (Fingerprint::from_raw(7), Fingerprint::from_raw(9));
        let rows = vec![
            multi_float_row(a, 0, 1.0),
            multi_float_row(a, 1_000, 2.0),
            multi_float_row(b, 0, 9.0),
        ];
        let mut labels_by = HashMap::new();
        labels_by.insert(a, ("aaa".to_string(), ls(&[("job", "a")])));
        labels_by.insert(b, ("bbb".to_string(), ls(&[("job", "b")])));
        let series = group_multi_rows(rows.clone(), &labels_by);
        assert_eq!(series.len(), 2, "{series:?}");
        assert_eq!(series[0].fingerprint, a);
        assert_eq!(series[0].metric_name.as_deref(), Some("aaa"));
        assert_eq!(series[0].labels, to_promql_labels(&ls(&[("job", "a")])));
        assert_eq!(series[0].samples.len(), 2);
        assert_eq!(series[1].fingerprint, b);
        assert_eq!(series[1].metric_name.as_deref(), Some("bbb"));
        assert_eq!(series[1].labels, to_promql_labels(&ls(&[("job", "b")])));
        assert_eq!(series[1].samples.len(), 1);

        let hist = vec![multi_hist_row(b, 5)];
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
        let h = vec![hist_row(Fingerprint::from_raw(2), 0, &hist)];
        let mut labels = HashMap::new();
        labels.insert(Fingerprint::from_raw(1), ls(&[("job", "a")]));
        let plain = group_rows(float.clone(), &labels, "m");
        assert_eq!(plain.len(), 1, "{plain:?}");
        let merged = group_merged_rows(float, h, &labels, "m").unwrap();
        assert_eq!(merged.len(), 1, "{merged:?}");
        assert_eq!(merged[0].fingerprint, Fingerprint::from_raw(1));
    }

    /// An ID with no label entry is skipped whole, including its
    /// follow-on rows, which must not attach to the preceding series.
    #[test]
    fn group_multi_rows_skips_a_wholly_unknown_id_and_all_its_rows() {
        let (a, unknown) = (Fingerprint::from_raw(7), Fingerprint::from_raw(9));
        let rows = vec![
            multi_float_row(a, 0, 1.0),
            multi_float_row(unknown, 0, 2.0),
            multi_float_row(unknown, 1_000, 3.0),
        ];
        let mut labels_by = HashMap::new();
        labels_by.insert(a, ("aaa".to_string(), ls(&[("job", "a")])));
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
            QueryResult::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert!(
                    v[0].labels
                        .contains(&("__name__".to_string(), "up".to_string()))
                );
                assert!(
                    v[0].labels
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
            QueryResult::Matrix(m) => {
                assert_eq!(m.len(), 1);
                assert!(
                    m[0].labels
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

    fn float_row(fp: Fingerprint, t: i64, v: f64) -> SampleRow {
        SampleRow {
            fingerprint: fp,
            unix_milli: t,
            value: v,
        }
    }

    /// Fingerprint `fp`'s own label row, as the hydration would find it.
    fn labelled(fp: u128) -> HashMap<Fingerprint, LabelSet> {
        HashMap::from([(Fingerprint::from_raw(fp), ls(&[("job", "a")]))])
    }

    fn multi_float_row(fp: Fingerprint, t: i64, v: f64) -> MultiSampleRow {
        MultiSampleRow {
            fingerprint: fp,
            unix_milli: t,
            value: v,
        }
    }

    fn multi_hist_row(fp: Fingerprint, t: i64) -> MultiHistSampleRow {
        let r = hist_row(fp, t, &single_histogram());
        MultiHistSampleRow {
            fingerprint: fp,
            unix_milli: t,
            schema: r.schema,
            zero_threshold: r.zero_threshold,
            zero_count: r.zero_count,
            count: r.count,
            sum: r.sum,
            pos_span_offsets: r.pos_span_offsets,
            pos_span_lengths: r.pos_span_lengths,
            pos_bucket_deltas: r.pos_bucket_deltas,
            neg_span_offsets: r.neg_span_offsets,
            neg_span_lengths: r.neg_span_lengths,
            neg_bucket_deltas: r.neg_bucket_deltas,
            custom_values: r.custom_values,
            counter_reset_hint: r.counter_reset_hint,
        }
    }

    fn hist_row(fp: Fingerprint, t: i64, h: &NativeHistogram) -> HistSampleRow {
        let c = h.to_columns().expect("to_columns");
        HistSampleRow {
            fingerprint: fp,
            unix_milli: t,
            schema: c.schema,
            zero_threshold: c.zero_threshold,
            zero_count: c.zero_count,
            count: c.count,
            sum: c.sum,
            pos_span_offsets: c.pos_span_offsets,
            pos_span_lengths: c.pos_span_lengths,
            pos_bucket_deltas: c.pos_bucket_deltas,
            neg_span_offsets: c.neg_span_offsets,
            neg_span_lengths: c.neg_span_lengths,
            neg_bucket_deltas: c.neg_bucket_deltas,
            custom_values: c.custom_values,
            counter_reset_hint: c.counter_reset_hint,
        }
    }

    // -- AC2: merge correctness, histogram-wins, lossless decode --

    #[test]
    fn decode_hist_round_trips_a_hist_row_bit_for_bit() {
        for h in [single_histogram(), custom_buckets_histogram()] {
            let row = hist_row(Fingerprint::from_raw(1), 0, &h);
            let back = decode_hist(&row.to_columns()).expect("decode");
            assert!(
                back.bits_eq(&h.to_float()),
                "round-trip mismatch: {back:?} != {h:?}"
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
        let h = [hist_row(Fingerprint::from_raw(1), 10, &hist)];
        let merged = merge_series(&float, &h).unwrap();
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
        let h = [hist_row(Fingerprint::from_raw(1), 10, &hist)];
        let merged = merge_series(&float, &h).unwrap();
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
        let a = single_histogram();
        let mut b = single_histogram();
        b.count += 1;
        let h = [hist_row(fp, 1, &a), hist_row(fp, 1, &b)];
        let merged = merge_series::<SampleRow, _>(&[], &h).unwrap();
        assert_eq!(merged.len(), 2, "different stored columns are two samples");
    }

    /// Bits, not a decode: two rows whose `sum` carries a different NaN
    /// payload decode to histograms a value comparison would call equal.
    #[test]
    fn two_histograms_differing_only_in_a_nan_payload_are_two_samples() {
        let fp = Fingerprint::from_raw(1);
        let mut a = single_histogram();
        a.sum = f64::from_bits(0x7ff8_0000_0000_0001);
        let mut b = single_histogram();
        b.sum = f64::from_bits(0x7ff8_0000_0000_0002);
        let h = [hist_row(fp, 1, &a), hist_row(fp, 1, &b)];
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
        let h = vec![hist_row(Fingerprint::from_raw(2), 0, &hist)];
        let mut labels = HashMap::new();
        labels.insert(Fingerprint::from_raw(1), ls(&[("job", "a")]));
        labels.insert(Fingerprint::from_raw(2), ls(&[("job", "b")]));
        let series = group_merged_rows(float, h, &labels, "m").unwrap();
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
            let b = bf.clone();
            async move {
                b.wait().await;
                Ok(vec![float_row(Fingerprint::from_raw(1), 0, 1.0)])
            }
        });
        let hist_fut = fetch_all_concurrently(vec!["h".to_string()], move |_| {
            let b = bh.clone();
            async move {
                b.wait().await;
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

    /// **U2 (issue #904 part 4): only a request of listed reads merges.**
    #[test]
    fn only_listed_reads_merge() {
        const CAP: u64 = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let t = no_tenant();
        let fps = |vs: &[u128]| -> Vec<Fingerprint> {
            vs.iter().map(|&v| Fingerprint::from_raw(v)).collect()
        };
        let chunks_over =
            |vs: &[Fingerprint], window: (i64, i64), n: usize| SelectorFetchPlan::Chunks {
                sqls: vec!["SELECT 1".to_string(); n],
                labels_by_fp: vs.iter().map(|&f| (f, LabelSet::default())).collect(),
                window,
            };
        let listed = || chunks_over(&fps(&[205, 101]), (0, 300_000), 1);
        let multi = |sql: MultiSql, nested: bool| SelectorFetchPlan::Multi {
            sql,
            labels_by: fps(&[990, 7])
                .into_iter()
                .map(|f| (f, ("m".to_string(), LabelSet::default())))
                .collect(),
            nested,
            window: (0, 300_000),
        };
        let merge = |plans: &[SelectorFetchPlan], pushed: bool, cap: u64| {
            merged_listed_read(
                &t,
                "metric_samples",
                "metric_hist_samples",
                plans,
                pushed,
                cap,
            )
        };
        let lits = sql_literals(&fps(&[101, 205]));
        let part = |fps| sample_sql::PairedPart {
            fps,
            lower_excl_ms: 0,
            upper_incl_ms: 300_000,
        };

        // Two listed reads: one statement over both.
        let (sels, sql) = merge(&[listed(), listed()], false, CAP).expect("two listed reads merge");
        assert_eq!(sels, vec![0, 1]);
        assert_eq!(
            sql,
            sample_sql::paired_fetch_merged(
                &t,
                "metric_samples",
                "metric_hist_samples",
                &[part(&lits), part(&lits)]
            )
        );

        // Sent as today.
        let fallback = SelectorFetchPlan::Fallback {
            sql: "SELECT 1".to_string(),
            info_cap: None,
        };
        let rollup = SelectorFetchPlan::Rollup(Box::new(RollupFetch {
            route: super::super::rollup::Route {
                level: 0,
                res_ms: 60_000,
                table: "metric_samples_60s".to_string(),
                use_: pulsus_promql::RollupUse::Last,
            },
            pairs: None,
            known: None,
            ids: "SELECT 1".to_string(),
            by_ids: true,
            sql: "SELECT 1".to_string(),
            window: (0, 300_000),
            raw_window: (0, 300_000),
            shards: 1,
        }));
        let two = MultiSql::Two {
            sql: "SELECT 1".to_string(),
            hist_sql: "SELECT 1".to_string(),
        };
        let none_cases: Vec<(&str, Vec<SelectorFetchPlan>, bool, u64)> = vec![
            ("a pushed node pending", vec![listed(), listed()], true, CAP),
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
                vec![listed(), multi(MultiSql::One("SELECT 1".to_string()), true)],
                false,
                CAP,
            ),
            (
                "a read of two parts",
                vec![listed(), multi(two, false)],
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
                        sql: "SELECT 1".to_string(),
                        cap: 1,
                        info_cap: None,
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
            multi(MultiSql::One("SELECT 1".to_string()), false),
        ];
        let (sels, sql) =
            merge(&mixed, false, CAP).expect("a listed read and a listed fan-out merge");
        assert_eq!(sels, vec![1, 2]);
        let fan = sql_literals(&fps(&[7, 990]));
        assert_eq!(
            sql,
            sample_sql::paired_fetch_merged(
                &t,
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
        let t = no_tenant();
        let listed = || SelectorFetchPlan::Chunks {
            sqls: vec!["SELECT 1".to_string()],
            labels_by_fp: [205u128, 101]
                .into_iter()
                .map(|v| (Fingerprint::from_raw(v), LabelSet::default()))
                .collect(),
            window: (0, 300_000),
        };
        let collected = || LISTS_COLLECTED.with(std::cell::Cell::get);
        let merge = |plans: &[SelectorFetchPlan]| {
            merged_listed_read(
                &t,
                "metric_samples",
                "metric_hist_samples",
                plans,
                false,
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

    /// Samples examined while emitting one run of `n` at one millisecond,
    /// `distinct` of them carrying different values — read from the
    /// production counter, not from a stand-in.
    fn examined_for(n: usize, distinct: usize) -> (u64, usize) {
        let floats: Vec<SampleRow> = (0..n)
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

    /// The worst case: a run of `n` samples in which every one carries a
    /// different value, so the run the scan would walk grows with the
    /// input.
    ///
    /// It is a named function taking one argument rather than an entry in
    /// a list of distinctness values, because a list is what a later edit
    /// shortens. `distinct` is fixed to `n` in this one place.
    fn examined_all_distinct(n: usize) -> u64 {
        let (examined, emitted) = examined_for(n, n);
        assert_eq!(
            emitted, n,
            "this function measures the worst case, in which the emitted \
             run grows with the input; a run of {n} that emitted {emitted} \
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
        let a = examined_all_distinct(N1);
        let b = examined_all_distinct(N2);
        assert!(
            b <= a * 3,
            "all distinct: {a} samples examined for {N1} and {b} for {N2} — \
             doubling the run more than tripled the work"
        );
        let c = examined_all_distinct(N4);
        assert!(
            c <= a * 6,
            "all distinct: {a} samples examined for {N1} and {c} for {N4}"
        );

        // The low-distinctness runs are kept because they pin the rule's
        // ANSWER at the shapes a dashboard actually sends. They are not
        // the gate: none of them can fail on a quadratic build, because
        // the run they emit never grows.
        for distinct in [1usize, 2, 1_000] {
            let (a, _) = examined_for(N1, distinct);
            let (b, _) = examined_for(N2, distinct);
            assert!(
                b <= a * 3,
                "distinct={distinct}: {a} samples examined for {N1} and {b} for {N2}"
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
        let l = RUN_LINEAR_MAX as u64;
        for n in [N1, N2, N4] {
            let expected = l * (l + 1) / 2 + n as u64;
            assert_eq!(
                examined_all_distinct(n),
                expected,
                "a run of {n} all-distinct samples examines L(L+1)/2 + n with \
                 L = RUN_LINEAR_MAX = {l}; a figure that is not this one means \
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
        const fn quadratic(n: u64) -> u64 {
            n * (n - 1) / 2
        }
        let a = quadratic(N1 as u64);
        let b = quadratic(N2 as u64);
        let c = quadratic(N4 as u64);
        assert!(
            b > a * 3,
            "a quadratic build examines {a} at {N1} and {b} at {N2}: the \
             doubling bound could not fail at these sizes"
        );
        assert!(
            c > a * 6,
            "a quadratic build examines {a} at {N1} and {c} at {N4}: the \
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
        for n in [10_000usize, 20_000] {
            let floats: Vec<SampleRow> = (0..n)
                .map(|i| SampleRow {
                    fingerprint: Fingerprint::from_raw(1),
                    unix_milli: 1,
                    value: i as f64,
                })
                .collect();
            let mut out = Vec::new();
            let mut run = RunDedup::default();
            RUN_SAMPLES_EXAMINED.with(|c| c.set(0));
            let t = std::time::Instant::now();
            emit_timestamp_run::<SampleRow, HistSampleRow>(&mut out, 1, &floats, &[], &mut run)
                .expect("float-only run");
            let elapsed = t.elapsed();
            println!(
                "TIMING n={n} elapsed={elapsed:?} samples_examined={}",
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
    use crate::metrics::labels::FallbackReason;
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
        let p = pulsus_promql::PlanParams {
            start_ms: start,
            end_ms: start + 86_400_000,
            step_ms: 720_000,
            lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let mut plan =
            pulsus_promql::plan(&pulsus_promql::parse("rate(m[1h])").unwrap(), p).unwrap();
        let mut routes = super::super::route::Routes::new(&levels);
        let arm = super::super::route::select(&mut routes, &mut plan.selectors[0], &p, 720_000);
        match arm {
            super::super::grouped::Arm::Level(r) => {
                assert_eq!(r.table, "metric_samples_720s", "the level's table")
            }
            super::super::grouped::Arm::Raw => panic!("the selector is routed"),
        }
        let fallback = LabelledResolution::SqlFallback {
            sql: "SELECT fingerprint FROM metric_series".to_string(),
            reason: FallbackReason::OutOfWindow,
        };
        assert_eq!(
            rollup_series(fallback),
            RollupSeries::Resolve("SELECT fingerprint FROM metric_series".to_string()),
            "the SQL fallback's selector reads by its statement"
        );
        assert_eq!(
            rollup_series(LabelledResolution::Series(Vec::new())),
            RollupSeries::Known(Vec::new()),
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
    #[test]
    fn an_instant_query_routes_only_for_a_long_range() {
        // A UTC midnight, on every level's grid.
        let t = 1_788_825_600_000;
        let p = MetricQueryParams {
            start_ms: t,
            end_ms: t,
            step_ms: 0,
            peer_view: None,
        };
        let got = |q: &str| {
            let plan = pulsus_promql::plan(
                &pulsus_promql::parse(q).unwrap(),
                p.plan_params(true, pulsus_promql::DEFAULT_LOOKBACK_MS),
            )
            .unwrap();
            request_grid_routing(&plan, &p, Some(defaults()), None).map(|(_, res)| res)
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
        const T: i64 = 1_765_000_000_000;
        let w = DataWindow {
            start_ms: T - 30 * 3_600_000,
            end_ms: T,
        };
        let header = http::HeaderValue::from_static("t2");
        let t2 = Tenant::from_header(Some(&header), false).expect("tenant t2");
        let m = [eq("job", "x")];
        for tenant in [no_tenant(), t2.clone()] {
            let ids = super::super::sql::historical_series_subquery(
                &tenant,
                "metric_series",
                "metric_labels",
                "m",
                w,
                &m,
            );
            let labels = super::super::sql::series_labels_by_fingerprint(
                &tenant,
                "metric_labels",
                &["m".to_string()],
                &ids,
            );
            for (cap, limit) in [(256u64, "\nLIMIT 257"), (3, "\nLIMIT 4")] {
                let got =
                    split_lookup_query(&tenant, "metric_series", "metric_labels", "m", w, &m, cap);
                assert_eq!(got, format!("{labels}{limit}"), "cap {cap}");
            }
        }
        let got = split_lookup_query(&t2, "metric_series", "metric_labels", "m", w, &m, 256);
        assert_eq!(got.matches("org_id = 't2'").count(), 3, "{got}");
        assert!(!got.contains("org_id = ''"), "{got}");
    }
}
