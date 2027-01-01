//! The only ClickHouse-touching code of the label cache (issue #880): one
//! pass per tenant, every `PULSUS_CACHE_TTL`. A cold tenant's first pass
//! builds its [`super::promql_label_index::LabelIndex`] from
//! `metric_labels` ([`super::sql::label_index_build_query`]); every pass
//! after reads the series registrations `metric_landing` received since
//! [`FEED_FRESH_MS`] before the last one, and the slice one overlap behind
//! that moved past since then ([`super::sql::label_index_feed_query`]),
//! and applies them in place. Rows are streamed and applied in batches of
//! [`APPLY_BATCH_ROWS`], so a pass never holds its whole answer.
//!
//! A pass's header — generation, recency anchor, covered-from edge and
//! watermark — moves only when the pass is accepted
//! ([`super::labels::LabelCache::commit_sweep`]). A failed pass leaves its
//! applied rows, each a registration the store holds, and the header as it
//! was, so the recency gate and the next feed's start are unchanged.
//! [`spawn_refresh_loop`] runs a pass on an interval in a self-healing
//! shape: a failed pass logs a warning and bumps `refresh_failures_total`,
//! and the next tick tries again.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChError, QuerySettings};
use pulsus_model::{LabelSet, Tenant, floor_to_activity_bucket};

use tokio::task::JoinHandle;

use super::labels::{LabelCache, LabelCacheConfig, TenantCache};
use super::rows::RegistrationRow;

/// Wall-clock now, milliseconds since the Unix epoch. `SystemTime::now()`
/// predating the Unix epoch is a broken-clock scenario, not one that
/// happens on any deployed system; it degrades to `0` rather than panicking
/// (mirrors `pulsus_write::ingest::http::now_unix_nanos`'s precedent).
/// `pub(crate)`: also used by [`super::labels::LabelCache::age_ms`] (the
/// `/metrics` age gauge, code-review round-2 fix), so the "what time is it"
/// primitive lives in exactly one place.
pub(crate) fn now_unix_ms() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// A feed whose watermark is older than this builds instead.
/// `PULSUS_METRICS_LANDING_RETENTION_HOURS` is at least 1, and a landing
/// part is dropped only once its newest row is that old
/// (`ttl_only_drop_parts = 1`), so every row received in the last hour is
/// still there.
pub(crate) const FEED_MAX_AGE_MS: i64 = 3_000_000;

/// Rows applied per write lock: bounds how long one batch holds it.
pub(crate) const APPLY_BATCH_ROWS: usize = 1_024;

/// A replica whose copy lags this much or more is not read by a cache
/// statement; a shard with no fresher replica fails the pass.
pub(crate) const CACHE_MAX_REPLICA_DELAY_SECS: u64 = 30;

/// How far before its watermark a feed's fresh range starts: the
/// receive-to-readable time a normal insert stays within.
pub(crate) const FEED_FRESH_MS: i64 = CACHE_MAX_REPLICA_DELAY_SECS as i64 * 1000;

/// Issue #946: how often a server whose label cache copies another's asks
/// for what changed.
pub const FOLLOW_EVERY: Duration = Duration::from_secs(5);

/// Issue #946: when a tenant next reads ClickHouse itself, unix
/// milliseconds. A tenant that has never committed counts from when its
/// slot opened, and one that has from its watermark; a server that is its
/// own source passes one interval later, at once when cold, and a server
/// that copies another's cache two. After a failed pass it waits one
/// interval from when that pass returned.
pub(crate) fn next_own_at(
    generation: u64,
    watermark_ms: i64,
    opened_ms: i64,
    failed_at_ms: Option<i64>,
    ttl_ms: i64,
    is_source: bool,
) -> i64 {
    let from = if generation == 0 {
        opened_ms
    } else {
        watermark_ms
    };
    let due_at = if is_source && generation == 0 {
        i64::MIN
    } else if is_source {
        from.saturating_add(ttl_ms)
    } else {
        from.saturating_add(ttl_ms.saturating_mul(2))
    };
    let retry_at = failed_at_ms.map_or(i64::MIN, |t| t.saturating_add(ttl_ms));
    due_at.max(retry_at)
}

/// Issue #946: how often a follower's refresh loop polls its source:
/// half a TTL, at most [`FOLLOW_EVERY`], at least 1 ms. A copy is then at
/// most a source period, its commit, half a TTL and the call old when the
/// next lands, under the 2 × TTL deadline.
pub(crate) fn poll_every(ttl: Duration) -> Duration {
    (ttl / 2).min(FOLLOW_EVERY).max(Duration::from_millis(1))
}

/// Issue #946: when the refresh loop next wakes, unix milliseconds: the
/// next poll, or the earliest tenant's [`next_own_at`] when that comes
/// first; a time already past (`now_ms` or before) wakes it at once.
pub(crate) fn next_wake_ms(now_ms: i64, next_poll_ms: i64, earliest_due_ms: i64) -> i64 {
    next_poll_ms.min(earliest_due_ms).max(now_ms)
}

/// Which statement a pass sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassKind {
    /// Every series registered in `[lower_bound_ms, now]`, from
    /// `metric_labels`.
    Build { lower_bound_ms: i64 },
    /// The registrations `metric_landing` received in the fresh range
    /// `[fresh_from_ms, ∞)` or the settled slice `[from_ms,
    /// settled_to_ms)`: from the watermark less [`FEED_FRESH_MS`] on, and
    /// the watermark less the overlap up to this pass's start less the
    /// overlap. `from_ms` is the lower of the two starts.
    Feed {
        from_ms: i64,
        fresh_from_ms: i64,
        settled_to_ms: i64,
    },
}

/// `floor_to_activity_bucket(now - window)`: the edge a pass covers from.
pub(crate) fn lower_bound_ms(now_ms: i64, window_ms: i64) -> i64 {
    floor_to_activity_bucket(now_ms - window_ms, pulsus_model::ACTIVITY_BUCKET_MS)
}

/// The pass's decision: a cold tenant builds, and so does one whose
/// watermark is more than [`FEED_MAX_AGE_MS`] old; any other feeds its fresh
/// range and its settled slice ([`PassKind::Feed`]).
pub(crate) fn pass_kind(
    generation: u64,
    watermark_ms: i64,
    now_ms: i64,
    overlap_ms: i64,
    window_ms: i64,
) -> PassKind {
    if generation == 0 || now_ms - watermark_ms > FEED_MAX_AGE_MS {
        PassKind::Build {
            lower_bound_ms: lower_bound_ms(now_ms, window_ms),
        }
    } else {
        PassKind::Feed {
            from_ms: watermark_ms - overlap_ms,
            fresh_from_ms: watermark_ms - FEED_FRESH_MS,
            settled_to_ms: now_ms - overlap_ms,
        }
    }
}

/// What a tenant's statement ended with, carried to the commit: the pass's
/// start and its covered-from edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PassStamp {
    pub(crate) now_ms: i64,
    pub(crate) lower_bound_ms: i64,
}

/// Applies one batch of a pass to `slot`'s index, leaving `batch` empty.
///
/// Under a read lock, each row whose series is not resident is marked;
/// those rows' labels are parsed with no lock held; then, under one write
/// lock, every row is applied. A feed row whose bucket is behind
/// `lower_bound_ms` or after `now_ms` is skipped; a build row's bucket is
/// taken as at most `now_ms` (its statement already bounds it below). One
/// pass runs at a time, so nothing else inserts between the two locks; a
/// row the read lock saw as new and an earlier row of the same batch
/// inserted is applied as a touch.
pub(crate) fn apply_batch(
    slot: &TenantCache,
    batch: &mut Vec<RegistrationRow>,
    build: bool,
    now_ms: i64,
    lower_bound_ms: i64,
) {
    let bucket = |row: &RegistrationRow| -> Option<i64> {
        if build {
            Some(row.bucket_ms.min(now_ms))
        } else if row.bucket_ms < lower_bound_ms || row.bucket_ms > now_ms {
            None
        } else {
            Some(row.bucket_ms)
        }
    };
    let unknown: Vec<bool> = {
        let index = slot.read_index();
        batch
            .iter()
            .map(|row| {
                bucket(row).is_some_and(|b| b >= lower_bound_ms)
                    && index.find(row.fingerprint).is_none()
            })
            .collect()
    };
    let mut parsed: Vec<Option<LabelSet>> = batch
        .iter()
        .zip(&unknown)
        .map(|(row, &new)| {
            new.then(|| crate::canonical_labels::parse_canonical_label_set(&row.labels))
        })
        .collect();
    {
        let mut index = slot.write_index();
        for (row, labels) in batch.iter().zip(parsed.iter_mut()) {
            let Some(bucket_ms) = bucket(row) else {
                continue;
            };
            index.apply(
                row.fingerprint,
                &row.metric_name,
                bucket_ms,
                lower_bound_ms,
                || {
                    labels.take().unwrap_or_else(|| {
                        crate::canonical_labels::parse_canonical_label_set(&row.labels)
                    })
                },
            );
        }
    }
    batch.clear();
}

/// One tenant's pass (issue #880): its statement, streamed into its index
/// in batches. `Ok` carries the stamp the commit needs; the rows applied
/// before an error stay.
pub(crate) async fn pass_tenant(
    client: &ChClient,
    config: &LabelCacheConfig,
    tenant: &Tenant,
    slot: &TenantCache,
) -> Result<PassStamp, ChError> {
    pass_tenant_at(client, config, tenant, slot, now_unix_ms()).await
}

/// [`pass_tenant`] as if the pass started at `now_ms`.
pub(crate) async fn pass_tenant_at(
    client: &ChClient,
    config: &LabelCacheConfig,
    tenant: &Tenant,
    slot: &TenantCache,
    now_ms: i64,
) -> Result<PassStamp, ChError> {
    let lb = lower_bound_ms(now_ms, config.window_ms);
    let (generation, watermark_ms) = {
        let index = slot.read_index();
        (index.generation, index.watermark_ms)
    };
    let kind = pass_kind(
        generation,
        watermark_ms,
        now_ms,
        config.feed_overlap_ms,
        config.window_ms,
    );
    let sql = match kind {
        PassKind::Build { lower_bound_ms } => super::sql::label_index_build_query(
            tenant,
            &config.labels_table,
            lower_bound_ms,
            now_ms,
        ),
        PassKind::Feed {
            from_ms,
            fresh_from_ms,
            settled_to_ms,
        } => super::sql::label_index_feed_query(
            tenant,
            &config.landing_table,
            from_ms,
            fresh_from_ms,
            settled_to_ms,
        ),
    };
    let build = matches!(kind, PassKind::Build { .. });
    let settings = sweep_settings(config.read_max_memory_bytes);
    let mut stream = client
        .query_stream::<RegistrationRow>(&sql, &settings)
        .await?;
    let mut batch = Vec::with_capacity(APPLY_BATCH_ROWS);
    while let Some(row) = stream.next().await {
        batch.push(row?);
        if batch.len() == APPLY_BATCH_ROWS {
            apply_batch(slot, &mut batch, build, now_ms, lb);
        }
    }
    apply_batch(slot, &mut batch, build, now_ms, lb);
    Ok(PassStamp {
        now_ms,
        lower_bound_ms: lb,
    })
}

/// What one label-cache pass read (issue #803): every tenant whose
/// statement ended without error, with its stamp, every tenant whose
/// statement failed, and the first such failure. Committed by
/// [`LabelCache::commit_sweep`] only once the pass is accepted.
#[derive(Debug, Default)]
pub(crate) struct SweepOutcome {
    pub(crate) swept: Vec<(Tenant, PassStamp)>,
    pub(crate) failed: Vec<Tenant>,
    pub(crate) first_error: Option<ChError>,
}

/// One attempt of a label-cache pass (issue #803): every tenant's
/// statement, in order, on `client`. A tenant whose statement fails goes
/// to `failed` and the pass goes on, so the attempt itself is `Ok`; whether
/// it met a server failure is its client's to say.
pub(crate) async fn sweep_attempt(
    client: &ChClient,
    config: &LabelCacheConfig,
    slots: &[(Tenant, Arc<TenantCache>)],
) -> Result<SweepOutcome, ChError> {
    let mut outcome = SweepOutcome::default();
    for (tenant, slot) in slots {
        match pass_tenant(client, config, tenant, slot).await {
            Ok(stamp) => outcome.swept.push((tenant.clone(), stamp)),
            Err(err) => {
                outcome.failed.push(tenant.clone());
                if outcome.first_error.is_none() {
                    outcome.first_error = Some(err);
                }
            }
        }
    }
    Ok(outcome)
}

/// The settings of every label-cache statement (issues #398, #880). A free
/// function so the decision is provable without a ClickHouse connection
/// (the `read_query_settings`/`probe_fanout_bound` precedent).
///
/// - The per-query memory ceiling from `reader.promql_read_max_memory_bytes`
///   and the throw-not-spill pair `metrics::exec::metrics_read_settings`
///   sets.
/// - The answer pins with `skip_unavailable_shards = 0`, whatever
///   `PULSUS_SKIP_UNAVAILABLE_SHARDS` says: a pass must read every shard,
///   and one that cannot fails, leaving its watermark where it was.
/// - The replica guard: a replica [`CACHE_MAX_REPLICA_DELAY_SECS`] or more
///   behind is not read, and a shard with no fresher replica fails the
///   pass (`fallback_to_stale_replicas_for_distributed_queries = 0`), with
///   the local copy preferred. Each statement reads one table, so the
///   server applies the guard to it.
/// - `distributed_product_mode = 'local'` and `join_algorithm = 'hash'`,
///   the metrics reads' choices (issue #623), so a statement that nested or
///   joined would not fall to the server's defaults.
/// - `log_comment`: the task, as every background statement names it
///   (issue #778).
pub(crate) fn sweep_settings(read_max_memory_bytes: u64) -> QuerySettings {
    QuerySettings::new()
        .answer_pins(false, false)
        .set("max_memory_usage", read_max_memory_bytes)
        .set("max_bytes_before_external_group_by", 0u64)
        .set("distributed_product_mode", "local")
        .set("join_algorithm", "hash")
        .set(
            "max_replica_delay_for_distributed_queries",
            CACHE_MAX_REPLICA_DELAY_SECS,
        )
        .set("fallback_to_stale_replicas_for_distributed_queries", 0u64)
        .set("prefer_localhost_replica", 1u64)
        .set("log_comment", "background:label-cache-sweep")
}

/// Spawns the recurring refresh task: ticks every `ttl`, running one
/// [`LabelCache::refresh`] pass per tick, in a self-healing shape: a failed
/// pass only logs and bumps a failure counter (already done inside the
/// pass), it never aborts the loop or panics — the next tick simply tries
/// again. `tokio::time::interval`'s first tick fires immediately, so the
/// cache starts warming as soon as this task is spawned, not after the
/// first full `ttl` elapses.
///
/// Issue #946: with membership on ([`LabelCache::with_peers`]), the loop
/// first waits for the first round of membership calls, then runs
/// [`LabelCache::tick`] at each poll ([`poll_every`]), and also as soon as
/// a tenant's own pass falls due
/// ([`next_wake_ms`]), so a source passes one `ttl` after its last pass
/// started at any poll interval.
pub fn spawn_refresh_loop(cache: Arc<LabelCache>, ttl: Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Some(peers) = cache.peers.as_ref().map(|link| Arc::clone(&link.peers)) {
            peers.wait_first_round().await;
            let poll_ms = poll_every(ttl).as_millis().max(1) as i64;
            let mut next_poll = now_unix_ms();
            loop {
                let now = now_unix_ms();
                let wake = next_wake_ms(now, next_poll, cache.earliest_next_own_at(peers.now_ms()));
                if wake > now {
                    tokio::time::sleep(Duration::from_millis((wake - now) as u64)).await;
                }
                let woke = now_unix_ms();
                if woke >= next_poll {
                    // A poll missed while a tick ran is not made up: the
                    // next one comes an interval after this wake.
                    next_poll += poll_ms;
                    if next_poll <= woke {
                        next_poll = woke + poll_ms;
                    }
                }
                cache.tick(peers.now_ms()).await;
            }
        }
        let mut interval = tokio::time::interval(ttl);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(err) = cache.refresh().await {
                tracing::warn!(
                    error = %err,
                    "label cache pass failed; answering from what the cache holds"
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **T4 (issue #880).** A cold tenant builds; a watermark more than
    /// 50 minutes old builds; anything newer feeds from the watermark less
    /// the overlap.
    #[test]
    fn pass_kind_builds_when_cold_or_stale_and_feeds_otherwise() {
        let now = 1_788_823_800_000;
        let window = 3_600_000;
        let lb = floor_to_activity_bucket(now - window, pulsus_model::ACTIVITY_BUCKET_MS);
        assert_eq!(
            pass_kind(0, 0, now, 300_000, window),
            PassKind::Build { lower_bound_ms: lb }
        );
        assert_eq!(
            pass_kind(0, now - 1_000, now, 300_000, window),
            PassKind::Build { lower_bound_ms: lb }
        );
        assert_eq!(
            pass_kind(1, now - 3_000_001, now, 300_000, window),
            PassKind::Build { lower_bound_ms: lb }
        );
        assert_eq!(
            pass_kind(1, now - 3_000_000, now, 300_000, window),
            PassKind::Feed {
                from_ms: now - 3_300_000,
                fresh_from_ms: now - 3_030_000,
                settled_to_ms: now - 300_000,
            }
        );
    }

    /// **U2 (issue #913 part 4).** Over a run of passes with one failure,
    /// the settled slices of the committed feeds tile the receipt line with
    /// no gap and no overlap, each feed's fresh range starts 30 s before its
    /// watermark, and no receipt instant is in more than two fresh ranges.
    #[test]
    fn feed_settled_slices_tile_and_fresh_ranges_cover() {
        let overlap = 300_000;
        let window = 86_400_000;
        // (pass start, committed)
        let passes = [
            (60_000, true),
            (120_000, true),
            (150_000, false),
            (200_000, true),
            (260_000, true),
            (330_000, true),
            (900_000, true),
            (960_000, true),
        ];
        // The build at 0 is the first committed pass.
        let mut watermark = 0;
        // (watermark, start, fresh_from_ms, settled_from, settled_to)
        let mut feeds = Vec::new();
        for (now, committed) in passes {
            let kind = pass_kind(1, watermark, now, overlap, window);
            let PassKind::Feed {
                from_ms,
                fresh_from_ms,
                settled_to_ms,
            } = kind
            else {
                panic!("the pass at {now} feeds: {kind:?}");
            };
            assert_eq!(from_ms, watermark - overlap, "the pass at {now}");
            if committed {
                feeds.push((watermark, now, fresh_from_ms, from_ms, settled_to_ms));
                watermark = now;
            }
        }
        for received in (-300_000..660_000).step_by(1_000) {
            let settled = feeds
                .iter()
                .filter(|f| f.3 <= received && received < f.4)
                .count();
            assert_eq!(
                settled, 1,
                "receipt {received} is in one settled slice: {feeds:?}"
            );
        }
        for &(mark, now, fresh_from_ms, _, _) in &feeds {
            for received in (mark - 30_000..now).step_by(1_000) {
                assert!(
                    fresh_from_ms <= received,
                    "receipt {received} is in the fresh range of the feed at {now}"
                );
            }
        }
        for received in (0..260_000).step_by(1_000) {
            let fresh = feeds
                .iter()
                .filter(|f| f.2 <= received && received < f.1)
                .count();
            assert!(
                fresh <= 2,
                "receipt {received} is in {fresh} fresh ranges: {feeds:?}"
            );
        }
    }

    /// **U5 (issue #913 part 4).** The fresh range starts the replica
    /// guard's delay before the watermark.
    #[test]
    fn the_fresh_range_starts_the_replica_guards_delay_before_the_watermark() {
        let watermark = 1_788_823_620_000;
        let PassKind::Feed { fresh_from_ms, .. } =
            pass_kind(1, watermark, watermark + 60_000, 300_000, 86_400_000)
        else {
            panic!("a feed");
        };
        assert_eq!(fresh_from_ms, watermark - 30_000);
        assert_eq!(
            fresh_from_ms,
            watermark - CACHE_MAX_REPLICA_DELAY_SECS as i64 * 1000
        );
    }

    /// **U11 (issue #946).** A source reads ClickHouse one interval after
    /// its last pass started, at once when cold; a follower two intervals
    /// after, counting a cold tenant from when its slot opened; a failed
    /// pass waits one interval from when it returned.
    #[test]
    fn next_own_at_reads_clickhouse_only_when_its_copy_is_old() {
        let ttl = 60_000;
        let due = |generation, watermark, opened, failed, is_source, now: i64| {
            now >= next_own_at(generation, watermark, opened, failed, ttl, is_source)
        };
        assert_eq!(next_own_at(0, 0, 5_000, None, ttl, true), i64::MIN);
        assert_eq!(next_own_at(0, 0, 5_000, None, ttl, false), 125_000);
        let watermark = 1_000_000;
        assert!(!due(3, watermark, 0, None, true, watermark + 59_999));
        assert!(due(3, watermark, 0, None, true, watermark + 60_000));
        assert!(!due(3, watermark, 0, None, false, watermark + 119_999));
        assert!(due(3, watermark, 0, None, false, watermark + 120_000));
        // The pass started at 0 and committed at 1,000: the watermark is its
        // start.
        assert_eq!(next_own_at(1, 0, 0, None, ttl, true), 60_000);
        assert_eq!(next_own_at(1, 0, 0, Some(70_000), ttl, true), 130_000);
        assert_eq!(next_own_at(2, 75_000, 0, None, ttl, true), 135_000);
    }

    /// The refresh loop's schedule for one tenant over 20 polls: polls at
    /// `k * tick`, a wake also at each [`next_own_at`] ([`next_wake_ms`]),
    /// and a pass at a wake when the tenant is due, whose watermark is the
    /// wake time + 3 ms. Returns each pass's start.
    fn schedule(ttl: i64, tick: i64, is_source: bool, generation: u64, watermark: i64) -> Vec<i64> {
        let (mut generation, mut watermark) = (generation, watermark);
        let last_poll = 19 * tick;
        let (mut next_poll, mut now) = (0, 0);
        let mut starts = Vec::new();
        loop {
            let due = next_own_at(generation, watermark, 0, None, ttl, is_source);
            now = next_wake_ms(now, next_poll, due);
            if now > last_poll {
                return starts;
            }
            if now >= next_poll {
                next_poll += tick;
            }
            if now >= due {
                generation += 1;
                watermark = now + 3;
                starts.push(watermark);
            }
        }
    }

    /// **U20 (issue #946, addendum 4).** The source passes every TTL + 3
    /// ms, each pass committing 100 ms after it starts. A follower polls
    /// every [`poll_every`] from any phase, and at each poll copies the
    /// newest committed pass, the copy taking 50 ms. At every poll its
    /// copy is younger than 2 × TTL, so it never falls due.
    #[test]
    fn a_follower_copies_before_its_deadline_at_any_poll_phase() {
        let (pass_ms, copy_ms) = (100, 50);
        for ttl in [2_000i64, 60_000] {
            let poll = poll_every(Duration::from_millis(ttl as u64)).as_millis() as i64;
            let period = ttl + 3;
            let end = 20 * period;
            for phase in (0..poll).step_by(10) {
                // The watermark the follower holds, and when its copy lands.
                let mut held: Option<(i64, i64)> = None;
                let mut now = phase;
                while now <= end {
                    if let Some((watermark, landed)) = held
                        && landed <= now
                    {
                        assert!(
                            now - watermark < 2 * ttl,
                            "TTL {ttl}, phase {phase}: at {now} the copy of {watermark} is {} ms old",
                            now - watermark
                        );
                    }
                    // The newest pass committed by now: started at 3 + k * period.
                    if now >= 3 + pass_ms {
                        let pass_index = (now - 3 - pass_ms) / period;
                        held = Some((3 + pass_index * period, now + copy_ms));
                    }
                    now += poll;
                }
            }
        }
    }

    /// **U16 (issue #946, addendum 2).** A source passes every TTL whatever
    /// the poll interval, and a follower whose source stopped passes two
    /// TTLs after its last copy, before the three-TTL recency gate.
    #[test]
    fn a_source_passes_on_every_ttl_tick() {
        let every = |ttl: i64, tick: i64| -> Vec<i64> {
            let mut out = vec![3];
            while out[out.len() - 1] + ttl <= 19 * tick {
                out.push(out[out.len() - 1] + ttl + 3);
            }
            out
        };
        assert_eq!(schedule(2_000, 2_000, true, 0, 0), every(2_000, 2_000));
        assert_eq!(schedule(2_000, 2_000, true, 0, 0)[..3], [3, 2_006, 4_009]);
        assert_eq!(schedule(60_000, 5_000, true, 0, 0), vec![3, 60_006]);
        assert_eq!(schedule(10_000, 5_000, true, 0, 0), every(10_000, 5_000));
        assert_eq!(schedule(7_000, 5_000, true, 0, 0), every(7_000, 5_000));
        let watermark = 1_000;
        let first = schedule(7_000, 5_000, false, 1, watermark)[0];
        assert_eq!(first, watermark + 2 * 7_000 + 3);
        assert!(first < watermark + 3 * 7_000);
    }

    #[test]
    fn now_unix_ms_is_a_plausible_recent_timestamp() {
        // Sanity bound: some time after 2024-01-01 in milliseconds.
        assert!(now_unix_ms() > 1_700_000_000_000);
    }
}
