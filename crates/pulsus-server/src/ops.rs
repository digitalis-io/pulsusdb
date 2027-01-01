//! `/ready`, `/metrics`, `/config`, `/buildinfo` (docs/api.md §7). Split
//! into a public sub-router (`/ready`, `/metrics`) and an authed sub-router
//! (`/config`, `/buildinfo`) per the architect plan amendment — see
//! `app::build_router` for how the two are composed with the rest of the
//! middleware stack.

use std::future::Future;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use pulsus_clickhouse::ChError;
use pulsus_read::LabelCache;
use pulsus_write::writer::{
    DedupMetricsSnapshot, MetricWriterMetricsSnapshot, TableMetricsSnapshot,
    TraceWriterMetricsSnapshot, WriterMetricsSnapshot,
};

use crate::app::AppState;

/// `/ready` and `/metrics` — always unauthenticated (probes/scrapers must
/// work credential-free) and never subject to the generic query timeout
/// (amendment F1/F2 — enforced by composition in `app::build_router`, not
/// here).
pub(crate) fn ops_public_router() -> Router<AppState> {
    Router::new()
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_handler))
}

/// TEST SEAM (issue #948): the public router over `state`.
#[cfg(test)]
pub(crate) fn router_for_tests(state: AppState) -> Router {
    ops_public_router().with_state(state)
}

/// `/config` and `/buildinfo` — inside auth (when configured) and the
/// generic timeout.
pub(crate) fn ops_authed_router() -> Router<AppState> {
    Router::new()
        .route("/config", get(config_handler))
        .route("/buildinfo", get(buildinfo_handler))
}

/// The hard deadline `/ready` gives ClickHouse's `ping` before mapping the
/// attempt to 503 — independent of `PULSUS_QUERY_TIMEOUT` (amendment F2): a
/// slow or hanging ClickHouse must still produce the documented 503, never
/// the generic timeout's 408/504.
const READY_PING_TIMEOUT: Duration = Duration::from_secs(2);

/// `GET /ready` (docs/api.md §7): 200 only after a live, successful
/// ClickHouse ping — and, in reader-enabled modes, a warm label cache
/// (issue #30 architect plan), and with membership on, this server accepted
/// (issue #948) — 503 (with a short reason body) for "pool not yet
/// established", "ping failed", "ping exceeded 2s", "label cache warming"
/// and each membership row alike. The pool `Option` is cloned out from behind the
/// lock with the guard dropped before the `.await` on the ping itself, so
/// the lock is never held across an await point; the label cache check is
/// a lock-free `OnceLock::get` + `LabelCache::is_warm` (itself lock-free,
/// see its own doc comment), so no lock is ever held across an `.await`
/// here either.
async fn ready(State(state): State<AppState>) -> Response {
    match readiness(&state).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(reason) => unavailable(&reason),
    }
}

/// [`ready`]'s checks in order, the reason as text when one fails:
/// `/ready` answers `503` with it, and the admin status page and API show
/// it (issue #746). The pool, the ping, the label cache, then membership
/// (issue #948).
pub(crate) async fn readiness(state: &AppState) -> Result<(), String> {
    let peers = state.recent.as_ref().and_then(|r| r.peers()).map(|p| &**p);
    #[cfg(test)]
    if PING_ANSWERED.with(std::cell::Cell::get) {
        return readiness_with(async { Ok(()) }, state.label_cache.get(), peers).await;
    }
    let pool = {
        let guard = state.pool.read().await;
        guard.clone()
    };
    let Some(pool) = pool else {
        return Err("clickhouse pool not yet established".to_string());
    };
    readiness_with(
        async move { pool.ping().await },
        state.label_cache.get(),
        peers,
    )
    .await
}

/// The label-cache half of [`ready`]'s gate, decoupled from `AppState` so
/// the "unset slot" branch is unit-testable without a `LabelCache`
/// (constructing one always needs a live `ChClient`, unlike `ChPool`'s own
/// [`ready_from_ping`] decoupling). `None` covers both "not yet constructed
/// by the reconnect loop" (a reader-enabled process still warming up) and
/// "this process never mounts the reader subsystem" (writer mode) —
/// the latter is permanent, the former resolves once the reconnect loop's
/// first pass completes; either way, a *present* cache that is not yet warm
/// is the only branch gated here (issue #30 architect plan).
/// Issue #948: `/ready`'s membership rows (§5), after the label cache's;
/// `Ok` with membership off.
pub(crate) fn membership_ready(
    peers: Option<&pulsus_recent::peer::Peers>,
    now_ms: i64,
) -> Result<(), String> {
    match peers.and_then(|p| p.ready_reason(now_ms)) {
        Some(reason) => Err(reason),
        None => Ok(()),
    }
}

/// [`readiness`] past the pool: the ping, the label cache, then
/// membership.
pub(crate) async fn readiness_with<F>(
    ping: F,
    label_cache: Option<&std::sync::Arc<LabelCache>>,
    peers: Option<&pulsus_recent::peer::Peers>,
) -> Result<(), String>
where
    F: Future<Output = Result<(), ChError>>,
{
    ready_from_ping(ping).await?;
    label_cache_ready(label_cache)?;
    membership_ready(peers, peers.map_or(0, |membership| membership.now_ms()))
}

#[cfg(test)]
thread_local! {
    /// TEST SEAM: on this thread, `/ready` takes the ping as answered and
    /// skips the pool check.
    pub(crate) static PING_ANSWERED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn label_cache_ready(cache: Option<&std::sync::Arc<LabelCache>>) -> Result<(), String> {
    match cache {
        Some(cache) if !cache.is_warm() => Err("label cache warming".to_string()),
        _ => Ok(()),
    }
}

/// The 503-mapping core of [`ready`], decoupled from `ChPool` so the
/// "ping exceeds the deadline" branch is unit-testable without a live (or
/// even fake-hanging) ClickHouse connection.
async fn ready_from_ping<F>(ping: F) -> Result<(), String>
where
    F: Future<Output = Result<(), ChError>>,
{
    match tokio::time::timeout(READY_PING_TIMEOUT, ping).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(format!("clickhouse ping failed: {err}")),
        Err(_elapsed) => Err("clickhouse ping exceeded 2s".to_string()),
    }
}

fn unavailable(reason: &str) -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, reason.to_string()).into_response()
}

/// `GET /metrics`: Prometheus exposition of PulsusDB internals. In
/// reader-enabled modes (`state.label_cache.get()` is `Some`), first
/// bridges the label cache's counters/gauges through the `metrics` facade
/// (issue #30 AC: "cache hit/size/age metrics on `/metrics`" — code-review
/// round-2 fix; not deferred the way `pulsus-write`'s `WriterMetrics` is)
/// so `state.metrics.render()` picks up freshly-set values in the very
/// same scrape, never a value from a prior request.
async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    if let Some(cache) = state.label_cache.get() {
        record_label_cache_metrics(cache);
    }
    record_eval_gate_metrics(&state.eval_gate);
    if let Some(cache) = state.read_cache.get() {
        record_read_cache_metrics(cache);
    }
    if let Some(route) = &state.recent {
        record_recent_metrics(route);
    }
    record_replica_metrics(&state.rollup_levels);
    record_ingest_metrics(&state);
    let mut body = state.metrics.render();
    state.request_metrics.render_into(&mut body);
    if let Some(route) = &state.recent {
        render_recent_histograms(route, &mut body);
    }
    // Issue #917 stage 3: each lookup of the other servers' entries.
    if let Some(cache) = state.read_cache.get() {
        render_buckets(
            &mut body,
            "pulsus_read_cache_peer_lookup_seconds",
            &cache.lookup_seconds().snapshot(),
            1e-9,
        );
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
}

/// Issue #18 part 2c: each replica's lag on each PulsusDB table, from the
/// reader's latest read: `pulsus_clickhouse_replica_delay_seconds{host,
/// table}` and `pulsus_clickhouse_replica_seen{host, table}`, `seen` 0 for
/// a pair seen before and missing from the latest read, its delay left at
/// its last value.
pub(crate) fn record_replica_metrics(slot: &pulsus_read::metrics::rollup::LevelSlot) {
    for (host, table, delay, seen) in slot.replica_gauges() {
        metrics::gauge!(
            "pulsus_clickhouse_replica_delay_seconds",
            "host" => host.clone(),
            "table" => table.clone()
        )
        .set(delay as f64);
        metrics::gauge!("pulsus_clickhouse_replica_seen", "host" => host, "table" => table)
            .set(if seen { 1.0 } else { 0.0 });
    }
}

/// The trace fetch's missing-resource counter (issue #587).
///
/// Incremented once per span whose `resource_id` had no row in the
/// resource array the fetch returned — a `200` going out without the
/// sender's resource attributes, which is reachable on a cluster whose
/// resource replica is behind and after a partial view fan-out.
///
/// **It makes no answer correct**, and it is the only one of the eight
/// consistency states §3.3 enumerates that a fetch can detect from its own
/// inputs: the others need an expected span count to compare against, and
/// there is none.
///
/// A counter rather than a gauge: the quantity is an event count over the
/// process's life, which is what the `metrics` facade's `counter!` means.
/// `.increment()` rather than the `.absolute()` the snapshot bridges below
/// use, because this surface owns the count — there is no underlying
/// atomic for it to mirror.
pub(crate) fn record_fetch_missing_resources(missing: u64) {
    if missing == 0 {
        return;
    }
    metrics::counter!("pulsus_trace_fetch_missing_resources_total").increment(missing);
}

/// The trace fetch's truncated-set counter (issue #587 §3.4), the second
/// of the two this part adds.
///
/// Incremented once per fetch that took the complete-predicate route: the
/// trace occupies 4,096 or more five-minute buckets, so the per-trace
/// table's stored set may have been cut and a second statement was issued
/// to read the trace without it. The branch that decides this lives in
/// `pulsus-read`, which holds no `metrics` dependency, so the route
/// travels out on `FetchedTrace` and `traces_api::handlers` increments
/// here (§3.4a).
///
/// **It makes no answer correct either** — the route answers the whole
/// trace. It exists so that paying for two statements is visible rather
/// than silent, and it is reachable only by a trace spanning about
/// fourteen days.
pub(crate) fn record_fetch_truncated_set() {
    metrics::counter!("pulsus_trace_fetch_truncated_set_total").increment(1);
}

/// Bridges [`pulsus_read::CacheMetricsSnapshot`] (plus the scrape-time-
/// derived [`LabelCache::age_ms`]) through the `metrics` facade. Counters
/// use `.absolute()`, not `.increment()`: this crate does not own the
/// underlying atomics, it just mirrors their current value on every
/// scrape, so setting the absolute count each time is the correct
/// operation (an `.increment()` here would double-count against the
/// exporter's own running total). `misses_total` carries one `reason`
/// label per [`pulsus_read::FallbackReason`] variant, matching Prometheus's
/// labelled-counter idiom rather than five separate metric names.
fn record_label_cache_metrics(cache: &LabelCache) {
    let snap = cache.metrics();
    metrics::gauge!("pulsus_label_cache_series_count").set(snap.series_count as f64);
    metrics::gauge!("pulsus_label_cache_oversize").set(if snap.oversize { 1.0 } else { 0.0 });
    if let Some(age_ms) = cache.age_ms() {
        metrics::gauge!("pulsus_label_cache_age_ms").set(age_ms as f64);
    }
    metrics::counter!("pulsus_label_cache_hits_total").absolute(snap.hits_total);
    metrics::counter!("pulsus_label_cache_misses_total", "reason" => "cold")
        .absolute(snap.miss_cold_total);
    metrics::counter!("pulsus_label_cache_misses_total", "reason" => "stale")
        .absolute(snap.miss_stale_total);
    metrics::counter!("pulsus_label_cache_misses_total", "reason" => "out_of_window")
        .absolute(snap.miss_out_of_window_total);
    metrics::counter!("pulsus_label_cache_misses_total", "reason" => "over_cardinality")
        .absolute(snap.miss_over_cardinality_total);
    metrics::counter!("pulsus_label_cache_misses_total", "reason" => "regex_unsupported")
        .absolute(snap.miss_regex_unsupported_total);
    metrics::counter!("pulsus_label_cache_misses_total", "reason" => "scan_budget")
        .absolute(snap.miss_scan_budget_total);
    metrics::counter!("pulsus_label_cache_refreshes_total").absolute(snap.refreshes_total);
    metrics::counter!("pulsus_label_cache_refresh_failures_total")
        .absolute(snap.refresh_failures_total);
    metrics::counter!("pulsus_label_cache_copies_total", "kind" => "full")
        .absolute(snap.copies_full_total);
    metrics::counter!("pulsus_label_cache_copies_total", "kind" => "delta")
        .absolute(snap.copies_delta_total);
}

/// Issue #778: the read cache's counters and gauges, mirrored on scrape
/// as [`record_label_cache_metrics`] does: `.absolute()` on counters this
/// crate does not own.
fn record_read_cache_metrics(cache: &pulsus_read::metrics::read_cache::ReadCache) {
    let snap = cache.snapshot();
    for (outcome, count) in [
        ("hit", snap.hits_total),
        ("miss", snap.misses_total),
        ("bypass", snap.bypasses_total),
    ] {
        metrics::counter!("pulsus_read_cache_requests_total", "outcome" => outcome).absolute(count);
    }
    for (reason, count) in snap.bypass_total {
        metrics::counter!("pulsus_read_cache_bypass_total", "reason" => reason).absolute(count);
    }
    metrics::gauge!("pulsus_read_cache_bytes").set(snap.bytes as f64);
    metrics::gauge!("pulsus_read_cache_entries").set(snap.entries as f64);
    metrics::counter!("pulsus_read_cache_evictions_total").absolute(snap.evictions_total);
    metrics::counter!("pulsus_read_cache_clears_total").absolute(snap.clears_total);
    metrics::counter!("pulsus_read_cache_poll_failures_total").absolute(snap.poll_failures_total);
    metrics::counter!("pulsus_read_cache_copies_total").absolute(snap.copies_total);
}

/// Issue #917: the memory route's outcomes, instant and range, every one
/// from the first scrape, its requests past the warning threshold, and the
/// recent store's size and evictions.
fn record_recent_metrics(route: &pulsus_read::RecentRoute) {
    for outcome in pulsus_read::Outcome::ALL {
        metrics::counter!("pulsus_recent_requests_total", "outcome" => outcome.label())
            .absolute(route.outcome_total(outcome));
        metrics::counter!("pulsus_recent_range_requests_total", "outcome" => outcome.label())
            .absolute(route.range_outcome_total(outcome));
    }
    metrics::gauge!("pulsus_recent_bytes").set(route.store.bytes() as f64);
    metrics::gauge!("pulsus_recent_series").set(route.store.series() as f64);
    metrics::counter!("pulsus_recent_evictions_total").absolute(route.store.evictions_total());
    metrics::counter!("pulsus_recent_request_warnings_total").absolute(route.warnings_total());
    if let Some(peers) = route.peers() {
        record_peer_metrics(peers);
    }
}

/// Issue #917: the peer calls this server made and answered, by member
/// name, every label set from the first scrape; issue #948: the members by
/// state and whether this server is accepted. With membership on.
fn record_peer_metrics(peers: &pulsus_recent::peer::Peers) {
    use pulsus_recent::peer::{Call, CallResult, ServedResult};
    for peer in peers.names() {
        for call in Call::ALL {
            for result in CallResult::ALL {
                metrics::counter!(
                    "pulsus_peer_calls_total",
                    "peer" => peer.clone(),
                    "call" => call.label(),
                    "result" => result.label()
                )
                .absolute(peers.calls_total(&peer, call, result));
            }
        }
    }
    for (state, count) in peers.member_counts() {
        metrics::gauge!("pulsus_cluster_members", "state" => state.label()).set(count as f64);
    }
    metrics::gauge!("pulsus_cluster_accepted").set(if peers.view().accepted { 1.0 } else { 0.0 });
    metrics::counter!("pulsus_peer_bytes_total", "direction" => "sent")
        .absolute(peers.bytes_sent());
    metrics::counter!("pulsus_peer_bytes_total", "direction" => "received")
        .absolute(peers.bytes_received());
    for result in ServedResult::ALL {
        metrics::counter!("pulsus_peer_served_total", "result" => result.label())
            .absolute(peers.served_total(result));
    }
}

/// Issue #917: the store's commit time (`pulsus_recent_commit_seconds`) and
/// the memory route's bytes per request (`pulsus_recent_request_bytes`),
/// rendered from their own buckets as the request histograms are.
fn render_recent_histograms(route: &pulsus_read::RecentRoute, out: &mut String) {
    render_buckets(
        out,
        "pulsus_recent_commit_seconds",
        &route.store.commit_seconds().snapshot(),
        1e-9,
    );
    render_buckets(
        out,
        "pulsus_recent_request_bytes",
        &route.request_bytes().snapshot(),
        1.0,
    );
    if let Some(peers) = route.peers() {
        render_buckets(
            out,
            "pulsus_peer_call_seconds",
            &peers.call_seconds().snapshot(),
            1e-9,
        );
        render_buckets(
            out,
            "pulsus_peer_serve_cpu_seconds",
            &peers.serve_cpu().snapshot(),
            1e-9,
        );
    }
}

/// One histogram in the exposition format, cumulative, every bucket from
/// the first scrape; `scale` turns the stored unit into the exported one.
fn render_buckets(
    out: &mut String,
    name: &str,
    snap: &pulsus_recent::buckets::BucketsSnapshot,
    scale: f64,
) {
    use std::fmt::Write as _;
    let _ = writeln!(out, "# TYPE {name} histogram");
    let mut cumulative = 0u64;
    for (bound, in_bucket) in snap.bounds.iter().zip(&snap.counts) {
        cumulative += in_bucket;
        let le = *bound as f64 * scale;
        let _ = writeln!(out, "{name}_bucket{{le=\"{le}\"}} {cumulative}");
    }
    let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {}", snap.count);
    let _ = writeln!(out, "{name}_sum {}", snap.sum as f64 * scale);
    let _ = writeln!(out, "{name}_count {}", snap.count);
}

/// Issue #101: bridges the read path's [`pulsus_read::EvalGateSnapshot`]
/// through the `metrics` facade on scrape (same snapshot→pull model as
/// [`record_label_cache_metrics`], so the read path never touches the
/// `metrics` facade in its hot loop). Thin wrapper over
/// [`record_eval_gate_snapshot`] — the split exists so the exposition can be
/// unit-tested with pinned `EvalGateSnapshot` values instead of driving a
/// real gate through contention.
fn record_eval_gate_metrics(gate: &pulsus_read::EvalGate) {
    record_eval_gate_snapshot(&gate.snapshot());
}

/// Issue #101 (re-review comment 5011870282): gauges use `.set()`; the
/// counters use `.absolute()` (this crate mirrors the gate's own atomics, it
/// does not own the exporter's running total). `wait_nanos_total` is
/// exported verbatim as `pulsus_query_eval_wait_nanoseconds_total` — the
/// prior `pulsus_query_eval_wait_seconds_total` divided by
/// `1_000_000_000` with integer division, so it read `0` until a full
/// cumulative *second* of contended waiting had ever accrued (eval-gate
/// waits are typically milliseconds); the `metrics` 0.24 `Counter` facade
/// is `u64`-only, so sub-second seconds are unrepresentable under that
/// name/type. The source atomic is already exact (and, since #101's
/// saturating-accumulator hardening, saturation-capped at `u64::MAX` —
/// `eval_gate.rs`'s `add_wait_nanos`), so this exports it directly with no
/// division.
fn record_eval_gate_snapshot(snap: &pulsus_read::EvalGateSnapshot) {
    metrics::gauge!("pulsus_query_eval_permits_limit").set(snap.limit as f64);
    metrics::gauge!("pulsus_query_eval_permits_available").set(snap.available as f64);
    metrics::gauge!("pulsus_query_eval_in_flight").set(snap.in_flight as f64);
    metrics::gauge!("pulsus_query_eval_waiting").set(snap.waiting as f64);
    metrics::counter!("pulsus_query_eval_contended_total").absolute(snap.contended_total);
    metrics::counter!("pulsus_query_eval_wait_nanoseconds_total").absolute(snap.wait_nanos_total);
}

/// Issue #214: bridges the writers' ingest atomics onto `/metrics` as the
/// `pulsus_ingest_*` series on scrape — the same snapshot→pull model as
/// [`record_label_cache_metrics`]/[`record_eval_gate_metrics`], so the
/// ingest hot path never touches the `metrics` facade. Each sink's
/// `metrics()` returns `Some` only when its `OnceLock` writer slot is filled
/// (a `writer`/`all` role); a reader-only process leaves every slot empty,
/// so `None` short-circuits and NO `pulsus_ingest_*` series appear. The
/// snapshot reads are read-only `load(Relaxed)` on already-maintained
/// atomics — no new per-sample work, no ClickHouse round-trip.
fn record_ingest_metrics(state: &AppState) {
    if let Some(snap) = state.writer.metrics() {
        record_log_ingest_snapshot(&snap);
    }
    if let Some(snap) = state.metric_writer.metrics() {
        record_metric_ingest_snapshot(&snap);
    }
    if let Some(snap) = state.trace_writer.metrics() {
        record_trace_ingest_snapshot(&snap);
    }
    if let Some(snap) = state.profile_writer.metrics() {
        record_profile_ingest_snapshot(&snap);
    }
}

/// Emits the per-table `pulsus_ingest_*` series (label `table`) shared by all
/// three signals. Counters use `.absolute()` — this crate mirrors the
/// writer's own atomics on every scrape, it never owns the exporter's
/// running total (an `.increment()` would double-count). `flush_latency` is
/// exported in **nanoseconds verbatim** (`pulsus_ingest_flush_latency_nanoseconds_total`),
/// not divided to seconds: the `metrics` 0.24 counter facade is `u64`-only,
/// so a `/1e9` would truncate sub-second flush sums to `0` — the same
/// reasoning as `pulsus_query_eval_wait_nanoseconds_total`.
fn record_table_metrics(table: &'static str, table_metrics: &TableMetricsSnapshot) {
    metrics::counter!("pulsus_ingest_rows_total", "table" => table)
        .absolute(table_metrics.rows_total);
    metrics::counter!("pulsus_ingest_bytes_total", "table" => table)
        .absolute(table_metrics.bytes_total);
    metrics::counter!("pulsus_ingest_flushes_total", "table" => table)
        .absolute(table_metrics.flushes_total);
    metrics::counter!("pulsus_ingest_flush_latency_nanoseconds_total", "table" => table)
        .absolute(table_metrics.flush_latency_sum_ns);
    metrics::counter!("pulsus_ingest_retries_total", "table" => table)
        .absolute(table_metrics.retries_total);
    metrics::gauge!("pulsus_ingest_inflight", "table" => table).set(table_metrics.inflight as f64);
    metrics::counter!("pulsus_ingest_spool_write_failures_total", "table" => table)
        .absolute(table_metrics.spool_write_failures_total);
}

/// Issue #494's push-suppression series, per signal. Emitted for both
/// signals from one helper so a counter cannot be wired on one and
/// forgotten on the other. `declared="1"` is a push whose client sent
/// `Retry-Attempt`; `declared="0"` is one that did not.
fn record_dedup_metrics(signal: &'static str, dedup: &DedupMetricsSnapshot) {
    metrics::counter!(
        "pulsus_ingest_duplicate_pushes_total",
        "signal" => signal,
        "declared" => "0",
    )
    .absolute(dedup.duplicate_pushes_total);
    metrics::counter!(
        "pulsus_ingest_duplicate_pushes_total",
        "signal" => signal,
        "declared" => "1",
    )
    .absolute(dedup.duplicate_pushes_declared_total);
    metrics::counter!("pulsus_ingest_duplicate_rows_suppressed_total", "signal" => signal)
        .absolute(dedup.duplicate_rows_suppressed_total);
    metrics::counter!("pulsus_ingest_dedup_key_reused_total", "signal" => signal)
        .absolute(dedup.key_reused_total);
    metrics::counter!("pulsus_ingest_dedup_mixed_outcome_total", "signal" => signal)
        .absolute(dedup.mixed_outcome_total);
    metrics::counter!("pulsus_ingest_dedup_unknown_total", "signal" => signal)
        .absolute(dedup.unknown_total);
    metrics::counter!("pulsus_ingest_dedup_shed_total", "signal" => signal)
        .absolute(dedup.shed_total);
    metrics::counter!("pulsus_ingest_dedup_wait_shed_total", "signal" => signal)
        .absolute(dedup.wait_shed_total);
    metrics::counter!("pulsus_ingest_dedup_rollbacks_total", "signal" => signal)
        .absolute(dedup.rollbacks_total);
    metrics::gauge!("pulsus_ingest_dedup_wait_bytes", "signal" => signal)
        .set(dedup.wait_bytes as f64);
    metrics::gauge!("pulsus_ingest_dedup_bytes", "signal" => signal).set(dedup.bytes as f64);
}

/// The log writer's `pulsus_ingest_*` series: per-table (`log_landing` — the
/// one table it inserts into, issue #603), per-signal (`signal="logs"`) and
/// registration-cache. No backfill series: with one insert per push there is
/// no separate registration insert to lose, so the `log_streams` registration
/// backfill is gone.
fn record_log_ingest_snapshot(ingest: &WriterMetricsSnapshot) {
    record_table_metrics("log_landing", &ingest.landing);

    metrics::gauge!("pulsus_ingest_queue_bytes", "signal" => "logs").set(ingest.queue_bytes as f64);
    metrics::counter!("pulsus_ingest_backpressure_total", "signal" => "logs")
        .absolute(ingest.backpressure_total);
    metrics::counter!("pulsus_ingest_spool_poison_total", "signal" => "logs")
        .absolute(ingest.spool_poison_total);
    metrics::counter!("pulsus_ingest_spool_uncertain_total", "signal" => "logs")
        .absolute(ingest.spool_uncertain_total);
    metrics::counter!("pulsus_ingest_rejected_total", "signal" => "logs")
        .absolute(ingest.rejected_total);

    metrics::counter!("pulsus_ingest_registrations_total", "signal" => "logs")
        .absolute(ingest.stream_registrations_total);
    metrics::counter!("pulsus_ingest_registration_cache_hits_total", "signal" => "logs")
        .absolute(ingest.lru_hits_total);
    metrics::counter!("pulsus_ingest_registration_cache_misses_total", "signal" => "logs")
        .absolute(ingest.lru_misses_total);
    metrics::counter!("pulsus_ingest_collisions_total", "signal" => "logs")
        .absolute(ingest.collisions_total);
    metrics::counter!("pulsus_ingest_patterns_dropped_total", "signal" => "logs")
        .absolute(ingest.patterns_dropped_total);
    record_dedup_metrics("logs", &ingest.dedup);
}

/// The metric writer's `pulsus_ingest_*` series: per-table
/// (`metric_landing` — the one table it inserts into, issue #603),
/// per-signal (`signal="metrics"`), registration-cache and
/// `metadata_upserts`. No backfill series: with one insert per push there is
/// no separate registration insert to lose, so the metrics registration
/// backfill is gone.
fn record_metric_ingest_snapshot(ingest: &MetricWriterMetricsSnapshot) {
    record_table_metrics("metric_landing", &ingest.landing);

    metrics::gauge!("pulsus_ingest_queue_bytes", "signal" => "metrics")
        .set(ingest.queue_bytes as f64);
    metrics::counter!("pulsus_ingest_backpressure_total", "signal" => "metrics")
        .absolute(ingest.backpressure_total);
    metrics::counter!("pulsus_ingest_spool_poison_total", "signal" => "metrics")
        .absolute(ingest.spool_poison_total);
    metrics::counter!("pulsus_ingest_spool_uncertain_total", "signal" => "metrics")
        .absolute(ingest.spool_uncertain_total);
    metrics::counter!("pulsus_ingest_rejected_total", "signal" => "metrics")
        .absolute(ingest.rejected_total);

    metrics::counter!("pulsus_ingest_registrations_total", "signal" => "metrics")
        .absolute(ingest.series_registrations_total);
    metrics::counter!("pulsus_ingest_registration_cache_hits_total", "signal" => "metrics")
        .absolute(ingest.series_lru_hits_total);
    metrics::counter!("pulsus_ingest_registration_cache_misses_total", "signal" => "metrics")
        .absolute(ingest.series_lru_misses_total);
    metrics::counter!("pulsus_ingest_collisions_total", "signal" => "metrics")
        .absolute(ingest.collisions_total);
    metrics::counter!("pulsus_ingest_metadata_upserts_total", "signal" => "metrics")
        .absolute(ingest.metadata_upserts_total);

    record_dedup_metrics("metrics", &ingest.dedup);
}

/// The trace writer's `pulsus_ingest_*` series: the landing table's
/// per-table set (`table="trace_landing"`), the per-signal set
/// (`signal="traces"`) and issue #494's push-suppression set. Traces have no
/// registration-cache or collision counters (no label sets / LRU). No
/// backfill series: with one insert per push there is no registration to
/// re-insert.
fn record_trace_ingest_snapshot(ingest: &TraceWriterMetricsSnapshot) {
    record_table_metrics("trace_landing", &ingest.landing);

    metrics::gauge!("pulsus_ingest_queue_bytes", "signal" => "traces")
        .set(ingest.queue_bytes as f64);
    metrics::counter!("pulsus_ingest_backpressure_total", "signal" => "traces")
        .absolute(ingest.backpressure_total);
    metrics::counter!("pulsus_ingest_spool_poison_total", "signal" => "traces")
        .absolute(ingest.spool_poison_total);
    metrics::counter!("pulsus_ingest_spool_uncertain_total", "signal" => "traces")
        .absolute(ingest.spool_uncertain_total);
    metrics::counter!("pulsus_ingest_rejected_total", "signal" => "traces")
        .absolute(ingest.rejected_total);

    record_dedup_metrics("traces", &ingest.dedup);
}

/// The profile writer's `pulsus_ingest_*` series (issue #817):
/// [`record_trace_ingest_snapshot`]'s set, for `table="profile_landing"`
/// and `signal="profiles"`.
fn record_profile_ingest_snapshot(ingest: &TraceWriterMetricsSnapshot) {
    record_table_metrics("profile_landing", &ingest.landing);

    metrics::gauge!("pulsus_ingest_queue_bytes", "signal" => "profiles")
        .set(ingest.queue_bytes as f64);
    metrics::counter!("pulsus_ingest_backpressure_total", "signal" => "profiles")
        .absolute(ingest.backpressure_total);
    metrics::counter!("pulsus_ingest_spool_poison_total", "signal" => "profiles")
        .absolute(ingest.spool_poison_total);
    metrics::counter!("pulsus_ingest_spool_uncertain_total", "signal" => "profiles")
        .absolute(ingest.spool_uncertain_total);
    metrics::counter!("pulsus_ingest_rejected_total", "signal" => "profiles")
        .absolute(ingest.rejected_total);

    record_dedup_metrics("profiles", &ingest.dedup);
}

/// `GET /config`: effective configuration, secrets redacted
/// (`Config::to_redacted_yaml`).
async fn config_handler(State(state): State<AppState>) -> impl IntoResponse {
    match state.config.to_redacted_yaml() {
        Ok(yaml) => (StatusCode::OK, yaml).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "failed to render redacted config");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to render configuration",
            )
                .into_response()
        }
    }
}

/// `GET /buildinfo`: `{"version","revision","builtAt","rustc"}`.
async fn buildinfo_handler(State(state): State<AppState>) -> impl IntoResponse {
    axum::Json(state.build.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use tokio::sync::RwLock;

    use crate::app::BuildInfo;
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};
    use pulsus_config::Config;

    fn test_state() -> AppState {
        AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(Config::default()),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            label_cache: Arc::new(std::sync::OnceLock::new()),
            rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
            graph_target: pulsus_read::GraphTargetCache::default(),
            read_cache: Default::default(),
            eval_gate: Arc::new(pulsus_read::EvalGate::new(
                pulsus_config::Config::default()
                    .reader
                    .query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: std::sync::Arc::new(crate::app::TailRuntime::for_tests()),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        }
    }

    #[tokio::test]
    async fn ready_is_503_when_the_pool_is_not_yet_established() {
        let res = ready(State(test_state())).await;
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// `label_cache_ready`'s only pure-testable branch (constructing a
    /// `LabelCache` at all needs a live `ChClient`): an unset slot must
    /// never gate readiness — covers both "writer mode, no reader
    /// subsystem" (permanently `None`) and "reader mode, reconnect loop
    /// hasn't constructed the cache yet" (transiently `None`).
    #[test]
    fn label_cache_ready_is_a_pass_through_when_the_slot_is_unset() {
        assert_eq!(label_cache_ready(None), Ok(()));
    }

    #[tokio::test]
    async fn ready_from_ping_is_ok_on_a_successful_ping() {
        assert_eq!(ready_from_ping(async { Ok(()) }).await, Ok(()));
    }

    #[tokio::test]
    async fn ready_from_ping_reports_a_failed_ping() {
        let res = ready_from_ping(async { Err(ChError::Connect("refused".to_string())) }).await;
        let reason = res.expect_err("a failed ping is not ready");
        assert!(reason.starts_with("clickhouse ping failed: "), "{reason}");
    }

    #[tokio::test]
    async fn ready_from_ping_reports_the_deadline_when_the_ping_hangs() {
        // A ping future that never resolves stands in for a hung ClickHouse
        // connection (amendment F2's load-bearing case): the 2s internal
        // deadline is the reason `/ready` answers `503` with.
        let hang = std::future::pending::<Result<(), ChError>>();
        let res = ready_from_ping(hang).await;
        assert_eq!(res, Err("clickhouse ping exceeded 2s".to_string()));
    }

    #[tokio::test]
    async fn metrics_handler_renders_the_prometheus_handle() {
        let res = metrics_handler(State(test_state())).await.into_response();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn config_handler_redacts_the_password() {
        let mut cfg = Config::default();
        cfg.clickhouse.auth.password = pulsus_config::Secret::new("s3cret");
        let state = AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(cfg),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            label_cache: Arc::new(std::sync::OnceLock::new()),
            rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
            graph_target: pulsus_read::GraphTargetCache::default(),
            read_cache: Default::default(),
            eval_gate: Arc::new(pulsus_read::EvalGate::new(
                pulsus_config::Config::default()
                    .reader
                    .query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: std::sync::Arc::new(crate::app::TailRuntime::for_tests()),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        };
        let res = config_handler(State(state)).await.into_response();
        assert_eq!(res.status(), StatusCode::OK);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(!text.contains("s3cret"));
    }

    /// Issue #101 (plan v1/v2): pins `record_eval_gate_snapshot`'s exact
    /// exposition — a fresh recorder per value (`Counter::absolute` is
    /// monotonic-max within one recorder, so reusing one across values would
    /// silently keep the max instead of proving each round-trips). `1`,
    /// `999_999_999` (mutation-sensitive: the old truncating `/
    /// 1_000_000_000` code rendered `0`), `1_500_000_000` (old code rendered
    /// `1`), and `u64::MAX` (the saturating-accumulator boundary, now
    /// genuinely reachable per `eval_gate.rs`'s `add_wait_nanos`) all
    /// round-trip exactly with no division. Also pins the rename: the old
    /// `pulsus_query_eval_wait_seconds_total` name must never appear.
    #[test]
    fn eval_gate_snapshot_exports_exact_wait_nanoseconds_with_no_division() {
        for wait_nanos_total in [1u64, 999_999_999, 1_500_000_000, u64::MAX] {
            let snap = pulsus_read::EvalGateSnapshot {
                limit: 256,
                available: 200,
                in_flight: 56,
                waiting: 3,
                contended_total: 7,
                wait_nanos_total,
            };
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            metrics::with_local_recorder(&recorder, || record_eval_gate_snapshot(&snap));
            let rendered = handle.render();

            let exported = rendered
                .lines()
                .find_map(|line| line.strip_prefix("pulsus_query_eval_wait_nanoseconds_total "))
                .unwrap_or_else(|| {
                    panic!(
                        "missing pulsus_query_eval_wait_nanoseconds_total sample in:\n{rendered}"
                    )
                })
                .trim()
                .parse::<u64>()
                .expect("exported sample must parse as a u64");
            assert_eq!(
                exported, wait_nanos_total,
                "exact u64 round-trip for wait_nanos_total={wait_nanos_total}"
            );
            assert!(
                !rendered.contains("pulsus_query_eval_wait_seconds_total"),
                "the stale metric name must never be emitted"
            );
        }
    }

    // --- Issue #214: pulsus_ingest_* bridge ---

    /// Finds the exact-value of a fully-qualified `name{labels}` sample in a
    /// Prometheus exposition body and asserts it. Parses as `f64` so it works
    /// for both counters (rendered as integers) and gauges.
    fn assert_sample(rendered: &str, key: &str, expected: f64) {
        let prefix = format!("{key} ");
        let value = rendered
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("missing sample {key:?} in:\n{rendered}"))
            .trim()
            .parse::<f64>()
            .unwrap_or_else(|_| panic!("sample {key:?} did not parse as a number"));
        assert_eq!(value, expected, "sample {key:?}");
    }

    /// Asserts the `# TYPE <name> <kind>` header line is present.
    fn assert_type(rendered: &str, name: &str, kind: &str) {
        let line = format!("# TYPE {name} {kind}");
        assert!(
            rendered.lines().any(|l| l == line),
            "missing TYPE line {line:?} in:\n{rendered}"
        );
    }

    fn render_local(record: impl FnOnce()) -> String {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, record);
        handle.render()
    }

    /// A `TableMetricsSnapshot` with every *exported* field set to a distinct
    /// nonzero value derived from `base` (offsets 1..=7). Distinct-per-table
    /// bases make a mis-wired `table` label (a value landing on the wrong
    /// series) fail. `flush_latency_count` is intentionally left zero: it is
    /// not exported, so it carries no series to assert.
    fn table_snap(base: u64) -> TableMetricsSnapshot {
        TableMetricsSnapshot {
            rows_total: base + 1,
            bytes_total: base + 2,
            flushes_total: base + 3,
            flush_latency_sum_ns: base + 4,
            flush_latency_count: 0,
            retries_total: base + 5,
            inflight: base + 6,
            spool_write_failures_total: base + 7,
        }
    }

    /// Issue #494: a `DedupMetricsSnapshot` with every exported field set to
    /// a distinct nonzero value derived from `base` (offsets 1..=11), so a
    /// counter wired to the wrong name or the wrong `signal`/`declared`
    /// label fails rather than passing on a coincidence.
    fn dedup_snap(base: u64) -> DedupMetricsSnapshot {
        DedupMetricsSnapshot {
            duplicate_pushes_total: base + 1,
            duplicate_pushes_declared_total: base + 2,
            duplicate_rows_suppressed_total: base + 3,
            key_reused_total: base + 4,
            mixed_outcome_total: base + 5,
            unknown_total: base + 6,
            shed_total: base + 7,
            wait_shed_total: base + 8,
            rollbacks_total: base + 9,
            wait_bytes: base + 10,
            bytes: base + 11,
        }
    }

    fn assert_dedup_types(rendered: &str) {
        for name in [
            "pulsus_ingest_duplicate_pushes_total",
            "pulsus_ingest_duplicate_rows_suppressed_total",
            "pulsus_ingest_dedup_key_reused_total",
            "pulsus_ingest_dedup_mixed_outcome_total",
            "pulsus_ingest_dedup_unknown_total",
            "pulsus_ingest_dedup_shed_total",
            "pulsus_ingest_dedup_wait_shed_total",
            "pulsus_ingest_dedup_rollbacks_total",
        ] {
            assert_type(rendered, name, "counter");
        }
        assert_type(rendered, "pulsus_ingest_dedup_wait_bytes", "gauge");
        assert_type(rendered, "pulsus_ingest_dedup_bytes", "gauge");
    }

    /// Asserts all eleven issue #494 series for `signal` carry their exact
    /// `dedup_snap(base)` values, including both `declared` label values.
    fn assert_dedup_series(rendered: &str, signal: &str, base: u64) {
        assert_sample(
            rendered,
            &format!(r#"pulsus_ingest_duplicate_pushes_total{{signal="{signal}",declared="0"}}"#),
            (base + 1) as f64,
        );
        assert_sample(
            rendered,
            &format!(r#"pulsus_ingest_duplicate_pushes_total{{signal="{signal}",declared="1"}}"#),
            (base + 2) as f64,
        );
        for (name, off) in [
            ("pulsus_ingest_duplicate_rows_suppressed_total", 3u64),
            ("pulsus_ingest_dedup_key_reused_total", 4),
            ("pulsus_ingest_dedup_mixed_outcome_total", 5),
            ("pulsus_ingest_dedup_unknown_total", 6),
            ("pulsus_ingest_dedup_shed_total", 7),
            ("pulsus_ingest_dedup_wait_shed_total", 8),
            ("pulsus_ingest_dedup_rollbacks_total", 9),
            ("pulsus_ingest_dedup_wait_bytes", 10),
            ("pulsus_ingest_dedup_bytes", 11),
        ] {
            assert_sample(
                rendered,
                &format!(r#"{name}{{signal="{signal}"}}"#),
                (base + off) as f64,
            );
        }
    }

    /// Asserts all seven `record_table_metrics` series for `table` carry their
    /// exact `table_snap(base)` values.
    fn assert_table_series(rendered: &str, table: &str, base: u64) {
        for (name, off) in [
            ("pulsus_ingest_rows_total", 1u64),
            ("pulsus_ingest_bytes_total", 2),
            ("pulsus_ingest_flushes_total", 3),
            ("pulsus_ingest_flush_latency_nanoseconds_total", 4),
            ("pulsus_ingest_retries_total", 5),
            ("pulsus_ingest_inflight", 6),
            ("pulsus_ingest_spool_write_failures_total", 7),
        ] {
            assert_sample(
                rendered,
                &format!(r#"{name}{{table="{table}"}}"#),
                (base + off) as f64,
            );
        }
    }

    /// Asserts the `# TYPE` header for every per-table metric name (one line
    /// per name regardless of the number of `table` label values).
    fn assert_table_types(rendered: &str) {
        assert_type(rendered, "pulsus_ingest_rows_total", "counter");
        assert_type(rendered, "pulsus_ingest_bytes_total", "counter");
        assert_type(rendered, "pulsus_ingest_flushes_total", "counter");
        assert_type(
            rendered,
            "pulsus_ingest_flush_latency_nanoseconds_total",
            "counter",
        );
        assert_type(rendered, "pulsus_ingest_retries_total", "counter");
        assert_type(rendered, "pulsus_ingest_inflight", "gauge");
        assert_type(
            rendered,
            "pulsus_ingest_spool_write_failures_total",
            "counter",
        );
    }

    /// Asserts the `# TYPE` header for the five per-`signal` series shared by
    /// all three writers.
    fn assert_signal_types(rendered: &str) {
        assert_type(rendered, "pulsus_ingest_queue_bytes", "gauge");
        assert_type(rendered, "pulsus_ingest_backpressure_total", "counter");
        assert_type(rendered, "pulsus_ingest_spool_poison_total", "counter");
        assert_type(rendered, "pulsus_ingest_spool_uncertain_total", "counter");
        assert_type(rendered, "pulsus_ingest_rejected_total", "counter");
    }

    /// **T43.** `record_log_ingest_snapshot` emits ONE `table="log_landing"`
    /// series set — the one table the logs writer inserts into (issue #603) —
    /// plus the per-signal and registration-cache series, and **no
    /// per-target table series and no backfill series at all**: with one
    /// insert per push there is no separate registration insert to lose, so
    /// the `log_streams` backlog is gone with the three flush loops.
    ///
    /// Exhaustive: EVERY emitted series is asserted for both its exact seeded
    /// value AND its `# TYPE` header. The struct literal is fully spelled out
    /// (no `..Default::default()`) so a newly added exported field breaks this
    /// test's compile until it is seeded and asserted. Distinct-nonzero seeds
    /// (per-table base 10, per-signal 51..=59) catch a mis-wired name,
    /// `table`/`signal` label, or counter/gauge type.
    #[test]
    fn the_log_ingest_series_carry_the_landing_table_label() {
        let snap = WriterMetricsSnapshot {
            landing: table_snap(10),
            patterns_dropped_total: 51,
            queue_bytes: 1000,
            backpressure_total: 52,
            spool_poison_total: 53,
            spool_uncertain_total: 54,
            stream_registrations_total: 55,
            lru_hits_total: 56,
            lru_misses_total: 57,
            collisions_total: 58,
            rejected_total: 59,
            dedup: dedup_snap(70),
        };
        let rendered = render_local(|| record_log_ingest_snapshot(&snap));

        // # TYPE header for every emitted metric name.
        assert_table_types(&rendered);
        assert_signal_types(&rendered);
        assert_type(&rendered, "pulsus_ingest_registrations_total", "counter");
        assert_type(
            &rendered,
            "pulsus_ingest_registration_cache_hits_total",
            "counter",
        );
        assert_type(
            &rendered,
            "pulsus_ingest_registration_cache_misses_total",
            "counter",
        );
        assert_type(&rendered, "pulsus_ingest_collisions_total", "counter");
        assert_type(&rendered, "pulsus_ingest_patterns_dropped_total", "counter");

        // Per-table values (7 series), for the ONE table the writer names.
        assert_table_series(&rendered, "log_landing", 10);
        for absent in ["log_samples", "log_streams", "log_patterns"] {
            assert!(
                !rendered.contains(&format!("table=\"{absent}\"")),
                "{absent} is maintained by materialized view and the writer \
                 never names it"
            );
        }

        // Per-signal values.
        assert_sample(
            &rendered,
            r#"pulsus_ingest_queue_bytes{signal="logs"}"#,
            1000.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_backpressure_total{signal="logs"}"#,
            52.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_poison_total{signal="logs"}"#,
            53.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_uncertain_total{signal="logs"}"#,
            54.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_rejected_total{signal="logs"}"#,
            59.0,
        );

        // Registration-cache values.
        assert_sample(
            &rendered,
            r#"pulsus_ingest_registrations_total{signal="logs"}"#,
            55.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_registration_cache_hits_total{signal="logs"}"#,
            56.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_registration_cache_misses_total{signal="logs"}"#,
            57.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_collisions_total{signal="logs"}"#,
            58.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_patterns_dropped_total{signal="logs"}"#,
            51.0,
        );

        // Issue #494's push-suppression series.
        assert_dedup_types(&rendered);
        assert_dedup_series(&rendered, "logs", 70);

        // No backfill series: a registration row rides the lines' own block,
        // so there is no separate registration insert left to heal.
        assert!(
            !rendered.contains("pulsus_ingest_backfill"),
            "the log_streams registration backfill went with the flush loops"
        );

        // Logs have no per-metrics metadata-upsert series.
        assert!(!rendered.contains("pulsus_ingest_metadata_upserts_total"));
    }

    /// AC-2 (metrics): the metric-writer snapshot emits the ONE table it
    /// inserts into and the `signal="metrics"` series (incl.
    /// `metadata_upserts`), and no backfill series at all (issue #603).
    /// Exhaustive: EVERY emitted series is asserted for its exact seeded
    /// value AND its `# TYPE`, and the four target tables and both backlogs
    /// are asserted ABSENT. Fully-spelled struct literal. Distinct-nonzero
    /// seeds (per-table base 100, per-signal 61..=69) catch a mis-wired
    /// name/label/type.
    #[test]
    fn metric_ingest_snapshot_exports_named_series() {
        let snap = MetricWriterMetricsSnapshot {
            landing: table_snap(100),
            queue_bytes: 2000,
            backpressure_total: 61,
            spool_poison_total: 62,
            spool_uncertain_total: 63,
            series_registrations_total: 64,
            series_lru_hits_total: 65,
            series_lru_misses_total: 66,
            metadata_upserts_total: 67,
            collisions_total: 68,
            rejected_total: 69,
            dedup: dedup_snap(160),
        };
        let rendered = render_local(|| record_metric_ingest_snapshot(&snap));

        // # TYPE header for every emitted metric name.
        assert_table_types(&rendered);
        assert_signal_types(&rendered);
        assert_type(&rendered, "pulsus_ingest_registrations_total", "counter");
        assert_type(
            &rendered,
            "pulsus_ingest_registration_cache_hits_total",
            "counter",
        );
        assert_type(
            &rendered,
            "pulsus_ingest_registration_cache_misses_total",
            "counter",
        );
        assert_type(&rendered, "pulsus_ingest_collisions_total", "counter");
        assert_type(&rendered, "pulsus_ingest_metadata_upserts_total", "counter");

        // Per-table values (one table × 7 series), and none for any of the
        // seven tables the views maintain: the writer does not insert into
        // them, so it has nothing to report about them.
        assert_table_series(&rendered, "metric_landing", 100);
        for absent in [
            "metric_samples",
            "metric_series",
            "metric_labels",
            "metric_metadata",
            "metric_hist_samples",
            "metric_label_index",
            "metric_label_values",
        ] {
            assert!(
                !rendered.contains(&format!("table=\"{absent}\"")),
                "the metrics writer must export no per-table series for {absent}: {rendered}"
            );
        }

        // Per-signal values.
        assert_sample(
            &rendered,
            r#"pulsus_ingest_queue_bytes{signal="metrics"}"#,
            2000.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_backpressure_total{signal="metrics"}"#,
            61.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_poison_total{signal="metrics"}"#,
            62.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_uncertain_total{signal="metrics"}"#,
            63.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_rejected_total{signal="metrics"}"#,
            69.0,
        );

        // Registration-cache + metadata-upsert values.
        assert_sample(
            &rendered,
            r#"pulsus_ingest_registrations_total{signal="metrics"}"#,
            64.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_registration_cache_hits_total{signal="metrics"}"#,
            65.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_registration_cache_misses_total{signal="metrics"}"#,
            66.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_collisions_total{signal="metrics"}"#,
            68.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_metadata_upserts_total{signal="metrics"}"#,
            67.0,
        );

        // No registration-backfill series: the mechanism has no subject
        // left on this path (issue #603).
        assert!(
            !rendered.contains("pulsus_ingest_backfill_"),
            "the metrics writer must export no registration-backfill series: {rendered}"
        );

        // Issue #494's push-suppression series, on the other signal.
        assert_dedup_types(&rendered);
        assert_dedup_series(&rendered, "metrics", 160);

        // Metrics writer has no pattern-drop series.
        assert!(!rendered.contains("pulsus_ingest_patterns_dropped_total"));
    }

    /// AC-2 (traces): the trace-writer snapshot emits ONE
    /// `table="trace_landing"` series set — the one table the trace writer
    /// inserts into (issue #602) — plus the `signal="traces"` series and
    /// issue #494's push-suppression set, and NO registration-cache,
    /// collision, metadata, pattern or backfill series. Exhaustive: EVERY
    /// emitted series is asserted for its exact seeded value AND its
    /// `# TYPE`. Distinct-nonzero seeds (table base 200, per-signal 71..=74,
    /// dedup base 230) catch a mis-wired name/label/type.
    #[test]
    fn trace_ingest_snapshot_exports_named_series() {
        let snap = TraceWriterMetricsSnapshot {
            landing: table_snap(200),
            queue_bytes: 500,
            backpressure_total: 71,
            spool_poison_total: 72,
            spool_uncertain_total: 73,
            rejected_total: 74,
            // Issue #586: the trace push joins issue #494's suppression
            // index, so this signal renders the dedup set too. 230 is free
            // beside the bases above.
            dedup: dedup_snap(230),
        };
        let rendered = render_local(|| record_trace_ingest_snapshot(&snap));

        // # TYPE header for every emitted metric name.
        assert_table_types(&rendered);
        assert_signal_types(&rendered);

        // Per-table values (1 table × 7 series).
        assert_table_series(&rendered, "trace_landing", 200);

        // Per-signal values.
        assert_sample(
            &rendered,
            r#"pulsus_ingest_queue_bytes{signal="traces"}"#,
            500.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_backpressure_total{signal="traces"}"#,
            71.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_poison_total{signal="traces"}"#,
            72.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_uncertain_total{signal="traces"}"#,
            73.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_rejected_total{signal="traces"}"#,
            74.0,
        );

        // Issue #586's push-suppression series, on this signal. The label
        // value is `traces`, which is what every other series this writer
        // renders carries.
        assert_dedup_types(&rendered);
        assert_dedup_series(&rendered, "traces", 230);

        // Traces track no registration-cache/collision/metadata/pattern series.
        assert!(!rendered.contains("pulsus_ingest_registrations_total"));
        assert!(!rendered.contains("pulsus_ingest_registration_cache_hits_total"));
        assert!(!rendered.contains("pulsus_ingest_registration_cache_misses_total"));
        assert!(!rendered.contains("pulsus_ingest_collisions_total"));
        assert!(!rendered.contains("pulsus_ingest_metadata_upserts_total"));
        assert!(!rendered.contains("pulsus_ingest_patterns_dropped_total"));
        assert!(!rendered.contains("pulsus_ingest_backfill_"));
    }

    /// The profile writer's ingest series reach `/metrics` through
    /// [`ProfileWriterSink`]: the handler renders one
    /// `table="profile_landing"` set, the `signal="profiles"` set and the
    /// push-suppression set, each at its seeded value, and none of the
    /// series profiles do not have. Seeds: table base 300, per-signal
    /// 81..=84, dedup base 330.
    #[test]
    fn profile_ingest_snapshot_reaches_metrics_through_its_sink() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let snap = TraceWriterMetricsSnapshot {
            landing: table_snap(300),
            queue_bytes: 600,
            backpressure_total: 81,
            spool_poison_total: 82,
            spool_uncertain_total: 83,
            rejected_total: 84,
            dedup: dedup_snap(330),
        };
        let mut state = test_state();
        state.metrics = handle.clone();
        state.profile_writer = Arc::new(crate::ingest::ProfileWriterSink::with_metrics_snapshot(
            snap,
        ));
        let body = metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let res = metrics_handler(State(state)).await.into_response();
                axum::body::to_bytes(res.into_body(), usize::MAX)
                    .await
                    .unwrap()
            })
        });
        let rendered = String::from_utf8(body.to_vec()).unwrap();

        assert_table_types(&rendered);
        assert_signal_types(&rendered);
        assert_table_series(&rendered, "profile_landing", 300);
        assert_sample(
            &rendered,
            r#"pulsus_ingest_queue_bytes{signal="profiles"}"#,
            600.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_backpressure_total{signal="profiles"}"#,
            81.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_poison_total{signal="profiles"}"#,
            82.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_spool_uncertain_total{signal="profiles"}"#,
            83.0,
        );
        assert_sample(
            &rendered,
            r#"pulsus_ingest_rejected_total{signal="profiles"}"#,
            84.0,
        );
        assert_dedup_types(&rendered);
        assert_dedup_series(&rendered, "profiles", 330);
        assert!(!rendered.contains("pulsus_ingest_registrations_total"));
        assert!(!rendered.contains("pulsus_ingest_collisions_total"));
        assert!(!rendered.contains("pulsus_ingest_patterns_dropped_total"));
        assert!(!rendered.contains("pulsus_ingest_backfill_"));
    }

    /// AC-3 / reader-only guard: `metrics_handler` with empty writer slots
    /// (a reader-only or not-yet-warm process) renders a body with NO line
    /// starting `pulsus_ingest_` — the `Option::None` short-circuit holds
    /// through the real handler.
    #[tokio::test]
    async fn metrics_handler_omits_ingest_series_when_no_writer() {
        let res = metrics_handler(State(test_state())).await.into_response();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            !text.lines().any(|l| l.starts_with("pulsus_ingest_")),
            "reader-only /metrics must expose no ingest series:\n{text}"
        );
    }

    /// AC-4: each sink's `metrics()` is `None` on an empty slot.
    #[test]
    fn sink_metrics_are_none_on_an_empty_slot() {
        assert!(
            WriterSink::new(Arc::new(std::sync::OnceLock::new()))
                .metrics()
                .is_none()
        );
        assert!(
            MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))
                .metrics()
                .is_none()
        );
        assert!(
            TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))
                .metrics()
                .is_none()
        );
    }

    /// AC-7 (the round-1 fix): drives the REAL `metrics_handler` end-to-end
    /// with all three writer slots populated (via the `#[cfg(test)]`
    /// snapshot seam) and asserts the rendered `/metrics` body carries the
    /// seeded `pulsus_ingest_*` values + labels for every sink. `metrics_handler`
    /// has no yield point between its `counter!`/`gauge!` emissions and
    /// `state.metrics.render()`, so `futures::executor::block_on` polls it
    /// inline and the `with_local_recorder` thread-local stays installed for
    /// both — and `state.metrics` is the SAME recorder's handle, so the
    /// emitted samples land where `render()` reads.
    #[test]
    fn metrics_handler_exports_ingest_series_for_populated_writer_slots() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();

        let log = WriterMetricsSnapshot {
            landing: TableMetricsSnapshot {
                rows_total: 7,
                bytes_total: 512,
                ..Default::default()
            },
            queue_bytes: 1024,
            backpressure_total: 2,
            ..Default::default()
        };
        let metric = MetricWriterMetricsSnapshot {
            landing: TableMetricsSnapshot {
                rows_total: 71,
                ..Default::default()
            },
            queue_bytes: 2048,
            ..Default::default()
        };
        let trace = TraceWriterMetricsSnapshot {
            landing: TableMetricsSnapshot {
                rows_total: 91,
                ..Default::default()
            },
            queue_bytes: 256,
            ..Default::default()
        };

        let mut state = test_state();
        state.metrics = handle.clone();
        state.writer = Arc::new(WriterSink::with_metrics_snapshot(log));
        state.metric_writer = Arc::new(MetricWriterSink::with_metrics_snapshot(metric));
        state.trace_writer = Arc::new(TraceWriterSink::with_metrics_snapshot(trace));

        let body = metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let res = metrics_handler(State(state)).await.into_response();
                axum::body::to_bytes(res.into_body(), usize::MAX)
                    .await
                    .unwrap()
            })
        });
        let text = String::from_utf8(body.to_vec()).unwrap();

        // All three sinks bridged through the real handler with their seeds.
        assert_sample(
            &text,
            r#"pulsus_ingest_rows_total{table="log_landing"}"#,
            7.0,
        );
        assert_sample(&text, r#"pulsus_ingest_queue_bytes{signal="logs"}"#, 1024.0);
        assert_sample(
            &text,
            r#"pulsus_ingest_backpressure_total{signal="logs"}"#,
            2.0,
        );
        assert_sample(
            &text,
            r#"pulsus_ingest_rows_total{table="metric_landing"}"#,
            71.0,
        );
        assert_sample(
            &text,
            r#"pulsus_ingest_queue_bytes{signal="metrics"}"#,
            2048.0,
        );
        assert_sample(
            &text,
            r#"pulsus_ingest_rows_total{table="trace_landing"}"#,
            91.0,
        );
        assert_sample(
            &text,
            r#"pulsus_ingest_queue_bytes{signal="traces"}"#,
            256.0,
        );
    }

    /// Issue #587 §3.4: the trace fetch adds **two** counters to this
    /// surface, and both are named and typed here so a rename or a
    /// gauge-for-counter slip is a failing case rather than a dashboard
    /// that silently stops drawing. Each is asserted at the value it was
    /// given, not just for presence — a counter wired to the wrong
    /// argument would still be present.
    ///
    /// Zero is a sub-case for the missing-resource counter on purpose: a
    /// fetch with every resource row present must emit no sample at all,
    /// because a flat zero series on every scrape is what makes the
    /// non-zero one invisible.
    #[test]
    fn the_two_trace_fetch_counters_are_named_and_typed() {
        let rendered = render_local(|| {
            record_fetch_missing_resources(3);
            record_fetch_truncated_set();
        });
        assert_sample(&rendered, "pulsus_trace_fetch_missing_resources_total", 3.0);
        assert_type(
            &rendered,
            "pulsus_trace_fetch_missing_resources_total",
            "counter",
        );
        assert_sample(&rendered, "pulsus_trace_fetch_truncated_set_total", 1.0);
        assert_type(
            &rendered,
            "pulsus_trace_fetch_truncated_set_total",
            "counter",
        );

        let quiet = render_local(|| record_fetch_missing_resources(0));
        assert!(
            !quiet.contains("pulsus_trace_fetch_missing_resources_total"),
            "a zero missing-resource count emitted a series:\n{quiet}"
        );
    }

    #[tokio::test]
    async fn buildinfo_handler_has_four_non_empty_fields() {
        let res = buildinfo_handler(State(test_state())).await.into_response();
        assert_eq!(res.status(), StatusCode::OK);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        for field in ["version", "revision", "builtAt", "rustc"] {
            assert!(
                json.get(field)
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| !s.is_empty()),
                "missing or empty field {field:?} in {json}"
            );
        }
    }

    /// Issue #838 T14: `/metrics` carries the request-metrics table.
    #[tokio::test]
    async fn metrics_handler_appends_the_request_families() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let state = test_state();
        let app = Router::new().route("/ready", get(|| async { "ok" })).layer(
            crate::request_metrics::RequestMetricsLayer::new(state.request_metrics),
        );
        let res = app
            .oneshot(Request::get("/ready").body(Body::empty()).unwrap())
            .await
            .unwrap();
        axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let res = metrics_handler(State(state)).await.into_response();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            text.contains(r#"pulsus_http_requests_total{route="/ready",status="200"} 1"#),
            "{text}"
        );
    }
}
