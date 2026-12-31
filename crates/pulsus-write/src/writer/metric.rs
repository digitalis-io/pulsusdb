//! `MetricWriter`: the metrics write path. Implements issue #26's
//! [`crate::ingest::metrics::MetricSink`] seam.
//!
//! **A push is at most two `INSERT`s into `metric_landing`: its content
//! block, and its descriptor block when the descriptor cache lets any
//! descriptor through** (issues #603 and #494). Four materialized views maintain `metric_samples`,
//! `metric_series`, `metric_metadata` and `metric_hist_samples` from that
//! one source table, and the writer inserts into none of them. It replaces
//! four independently flushed table buffers, where some of a push's tables
//! could commit and others time out.
//!
//! What that gives: the engine performs the fan-out synchronously as part
//! of insert processing, with a documented retry mechanism for ambiguous
//! inserts. What it does not give: nothing makes the fan-out across the four
//! targets a transaction.
//!
//! A push's samples, histogram samples and exemplars, with their
//! registrations, are never spread over two inserts, and an insert carries
//! the samples blocks of at most two pushes; a descriptors block is inserted
//! alone (issue #913). A push over its size ceiling is refused whole
//! ([`AdmitRefusal::PushTooLarge`]), never split — two inserts of its samples
//! could commit a prefix, and a prefix is not all-or-nothing.
//!
//! **Retry safety** is the `insert_deduplication_token`, repeated on every
//! resend of an insert. A batch of one samples block is sent under that
//! block's own token, derived from the push's tenant and content
//! ([`metric_landing_token`]), so a resend — the writer's, or a client's of
//! the same content to any writer that also travels alone — stores no
//! sample, series or exemplar twice while the tables' deduplication windows
//! hold it; a resend received in another hour is held a second time only in
//! `metric_landing`, whose rows no user-facing read returns. A batch of two
//! is sent under a token minted for it, so the writer's own resend of it
//! stores nothing twice, and a client's resend of one of its pushes is
//! stored again (issue #913 part 3a). The descriptor block carries a minted
//! token, as every insert of descriptors did on `main`.
//!
//! **Registration**: `SeriesLru` promotion stays success-only — the LRU is
//! promoted when the block commits, never at admission — keyed
//! `(metric_name, fingerprint, bucket, value_type)`. A registration is a
//! kind-2 row inside the samples' own block rather than its own insert, so
//! there is no "samples committed, registration lost" orphan left to heal
//! and no registration backfill on this path. A push emits a metric's
//! descriptor as a kind-3 row only when this writer has not sent the same
//! descriptor within its hour (issue #623, [`DescriptorCache`]); that cache
//! too is promoted only when the block commits. Both caches hold what this
//! writer's commits recorded since it last forgot: every ending but a commit
//! empties both (issue #786), so a later push sends its series
//! registrations and its descriptors again unless a commit in between
//! recorded them. `metric_metadata` is a
//! `ReplacingMergeTree(updated_ns)` keyed on the whole descriptor `(org_id,
//! metric_name, metric_type, help, unit)` (issue #500), so a resend
//! collapses on merge, a name keeps every distinct descriptor, and one no
//! longer resent leaves after `retention_days`.
//!
//! **Backpressure/shutdown**: `queued_bytes` is reserved atomically at
//! admission and released exactly once, by whichever ending settles the
//! block, through [`LandingBlock::release`] — which owns when, and is the
//! only place on this path that subtracts. What is reserved is the whole
//! block's cost, not its rows' alone
//! (`writer::landing`'s `landing_block_overhead_bytes`), and a push with no
//! rows makes no block
//! and is charged for none. Every ending but a commit spools the block — it is
//! the push's only copy — reports the claim its fate, and answers a waiting
//! sync caller `500`, or `503` on the OTLP routes.
//!
//! **The shutdown boundary is `writer::drain`'s**, whole: no attempt is
//! authorized after the announced deadline, and nothing this writer spawned is
//! abandoned at it. That module owns the rule, the two residuals it leaves and
//! what the deadline does not bound, which is settling a block. This module
//! asks the boundary for an attempt, waits between attempts through it, admits
//! inside a pass it hands out, and spawns nothing it does not track. Nothing
//! here reads the deadline or reasons about it.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pulsus_clickhouse::{ChClient, QuerySettings};
use pulsus_config::WriterConfig;
use pulsus_model::{Fingerprint, Tenant, floor_to_activity_bucket};
use tokio::sync::{mpsc, oneshot};

use crate::error::LogsIngestError;
use crate::ingest::metrics::{MetricMetadata, MetricSink, ParsedMetrics, SeriesRef};
use crate::ingest::{AdmitRefusal, FlushWait, PushHeaders};
use crate::writer::config::WriterRuntime;
use crate::writer::drain::{AdmissionPass, DrainBoundary};
use crate::writer::error::WriteError;
use crate::writer::landing::{
    LandingBlock, LandingContext, LandingFate, METRICS_BATCH_CLOSE_MEMBERS,
    METRICS_BATCH_CLOSE_ROWS, METRICS_BATCH_MAX_WAIT, METRICS_BATCH_WAIT_GAP, MSG_SHUTDOWN_QUEUED,
    TerminalCause, day_span, landing_charge, mint_landing_token, settle_block,
    spawn_landing_worker,
};
use crate::writer::metrics::{MetricWriterMetrics, MetricWriterMetricsSnapshot};
use crate::writer::push_dedup::{self, Admission, ClaimTicket, PushDedup, metric_landing_token};
use crate::writer::registration::{DESCRIPTOR_RESEND_MS, DescriptorCache, SeriesKey, SeriesLru};
use crate::writer::rows::{
    MetricHistSampleRow, MetricLandingRow, MetricMetadataRow, MetricSampleRow, MetricSeriesRow,
};
use crate::writer::spool::SpoolWriter;
use crate::writer::table::{BlockInserter, ChBlockInserter, XorShift64, spawn_dedup_ticker};
use crate::writer::{AdmitMode, Admitted, Suppressed, note_target};

/// How many distinct UTC dates one metrics push's samples, histogram samples
/// and exemplars may fall on (issue #494 part 2): the server's
/// `max_partitions_per_insert_block`, which every landing insert pins. 100
/// dates is admitted, 101 is refused `413`.
pub const METRICS_LANDING_DAY_LIMIT: u64 = pulsus_clickhouse::MAX_PARTITIONS_PER_INSERT_BLOCK;

/// The one table the metrics writer inserts into (issue #603).
const LANDING_TABLE: &str = "metric_landing";

/// The `metric_series.value_type` discriminant for a float sample.
const VALUE_TYPE_FLOAT: u8 = 0;
/// The `metric_series.value_type` discriminant for a native-histogram sample.
const VALUE_TYPE_HISTOGRAM: u8 = 1;

/// The table a [`MetricWriter`] inserts into: on a cluster `metric_landing`'s
/// wrapper, keyed on `cityHash64(fingerprint)`, so every row of a series
/// reaches the shard every metrics table's wrapper names; single-node the bare
/// table.
#[derive(Debug, Clone)]
pub struct MetricWriterTables {
    pub landing: Arc<str>,
}

impl MetricWriterTables {
    /// The default: the bare local table name.
    pub fn metrics_default() -> Self {
        Self::landing_for(None)
    }

    /// The landing table for a deployment: the bare name for `None`, and
    /// `metric_landing<suffix>` for `Some(suffix)`.
    pub fn landing_for(dist_suffix: Option<&str>) -> Self {
        MetricWriterTables {
            landing: Arc::from(format!("{LANDING_TABLE}{}", dist_suffix.unwrap_or(""))),
        }
    }
}

/// The `SeriesLru` keys a committed block registers, derived from the block's
/// own kind-2 rows rather than carried beside them: such a row holds the
/// metric name, the fingerprint, the activity-bucket floor in `unix_milli` and
/// the value type, which is the whole key. Nothing is retained for a block
/// that never commits, and what a queued block holds does not grow with the
/// number of series a push registers — see
/// `writer::landing`'s `landing_block_overhead_bytes`.
fn promotion_keys(rows: &[MetricLandingRow]) -> impl Iterator<Item = SeriesKey> + '_ {
    rows.iter()
        .filter(|row| row.kind == MetricLandingRow::KIND_SERIES)
        .map(|row| {
            (
                Arc::clone(&row.org_id),
                Arc::from(row.metric_name.as_str()),
                row.fingerprint,
                row.unix_milli,
                row.value_type,
            )
        })
}

/// Issue #917: the float (kind 0) and native-histogram (kind 1) rows of
/// one landing commit's `parts` as the recent store takes them, handed to
/// `commit` once for the whole commit (plan §8: one store commit per landing
/// commit). Each histogram's columns are built once, here.
fn recent_rows(
    parts: &[&[MetricLandingRow]],
    mut commit: impl FnMut(&[pulsus_recent::promql::Committed<'_>]),
) {
    use pulsus_recent::promql::{Committed, Value};
    let rows = || parts.iter().flat_map(|rows| rows.iter());
    let hists: Vec<pulsus_model::HistogramColumns> = rows()
        .filter(|r| r.kind == MetricLandingRow::KIND_HIST)
        .map(|row| pulsus_model::HistogramColumns {
            schema: row.hist_schema,
            zero_threshold: row.hist_zero_threshold,
            zero_count: row.hist_zero_count,
            count: row.hist_count,
            sum: row.hist_sum,
            pos_span_offsets: row.hist_pos_span_offsets.clone(),
            pos_span_lengths: row.hist_pos_span_lengths.clone(),
            pos_bucket_deltas: row.hist_pos_bucket_deltas.clone(),
            neg_span_offsets: row.hist_neg_span_offsets.clone(),
            neg_span_lengths: row.hist_neg_span_lengths.clone(),
            neg_bucket_deltas: row.hist_neg_bucket_deltas.clone(),
            custom_values: row.hist_custom_values.clone(),
            counter_reset_hint: row.hist_counter_reset_hint,
        })
        .collect();
    let mut next_hist = hists.iter();
    let committed: Vec<Committed<'_>> = rows()
        .filter_map(|row| {
            let value = match row.kind {
                MetricLandingRow::KIND_FLOAT => Value::Float(row.value.to_bits()),
                MetricLandingRow::KIND_HIST => {
                    Value::Hist(next_hist.next().expect("one column set per histogram row"))
                }
                _ => return None,
            };
            Some(Committed {
                tenant: &row.org_id,
                received_ms: row.received_ms,
                fingerprint: row.fingerprint,
                name_prefix: pulsus_model::series_name_prefix(&row.metric_name),
                unix_milli: row.unix_milli,
                value,
            })
        })
        .collect();
    if !committed.is_empty() {
        commit(&committed);
    }
}

struct Shared {
    /// The landing queue's sender. Bounded by **bytes, not by length**:
    /// [`landing_charge`] runs through `reserve_queued_bytes` before a block is
    /// sent and is the only gate, so what the queue holds is bounded by
    /// `PULSUS_INGEST_QUEUE_BYTES`, whatever number of blocks that comes to.
    landing_tx: mpsc::UnboundedSender<LandingBlock<MetricLandingRow>>,
    /// Test-only: runs a case's hook from inside this struct's teardown,
    /// after the queue's sender is dropped and before the boundary is
    /// (`writer::teardown_probe`). Field order is drop order.
    #[cfg(test)]
    teardown_probe: crate::writer::teardown_probe::TeardownProbe,
    ctx: Arc<LandingContext<MetricLandingRow>>,
    /// Issue #494's per-signal push-suppression index. `None` while
    /// `PULSUS_INGEST_DEDUP` is off.
    dedup: Option<Arc<PushDedup>>,
    queued_bytes: Arc<AtomicU64>,
    runtime: Arc<WriterRuntime>,
    metrics: Arc<MetricWriterMetrics>,
    series_lru: Arc<Mutex<SeriesLru>>,
    /// The descriptors this writer last sent (issue #623).
    descriptors: Arc<Mutex<DescriptorCache>>,
    /// The token generator. One lock per admitted push: a token minted from
    /// the clock alone would repeat for two pushes inside one millisecond,
    /// and the second would be dropped as a resend of the first.
    token_rng: Mutex<XorShift64>,
    /// The activity-bucket width in milliseconds,
    /// `pulsus_model::ACTIVITY_BUCKET_MS` (issue #623), handed in by the
    /// caller — not read from `WriterConfig`.
    bucket_ms: i64,
    /// The shutdown boundary: the admission gate, the announced deadline and
    /// every task this writer spawned (`writer::drain`).
    boundary: DrainBoundary,
}

/// Cancels the drain boundary **before** any field is dropped — the landing
/// queue's sender and the boundary's own signal among them — so no insert
/// worker on another thread is authorized an attempt once the writer's
/// teardown has begun ([`DrainBoundary::cancel`]).
impl Drop for Shared {
    fn drop(&mut self) {
        self.boundary.cancel();
    }
}

/// Implements issue #26's `MetricSink` over one landing table. See the
/// module-level docs above.
pub struct MetricWriter {
    shared: Arc<Shared>,
}

impl MetricWriter {
    /// Production constructor: inserts through a real ClickHouse connection,
    /// against the default table name. `bucket_ms` is the `metric_series`
    /// activity-bucket width, the caller's job to resolve from config.
    pub fn new(client: Arc<ChClient>, cfg: &WriterConfig, bucket_ms: i64) -> Self {
        Self::new_with_tables(
            client,
            cfg,
            bucket_ms,
            MetricWriterTables::metrics_default(),
        )
    }

    /// [`Self::new`], but against `tables`.
    pub fn new_with_tables(
        client: Arc<ChClient>,
        cfg: &WriterConfig,
        bucket_ms: i64,
        tables: MetricWriterTables,
    ) -> Self {
        let inserter: Arc<ChBlockInserter> = Arc::new(ChBlockInserter::new(client));
        Self::with_landing_inserter_and_tables(inserter, cfg, bucket_ms, tables)
    }

    /// Issue #917: [`Self::new_with_tables`], and every float and
    /// native-histogram sample a landing insert commits is held in `store`.
    pub fn new_with_recent(
        client: Arc<ChClient>,
        cfg: &WriterConfig,
        bucket_ms: i64,
        tables: MetricWriterTables,
        store: Arc<pulsus_recent::promql::PromqlStore>,
    ) -> Self {
        let inserter: Arc<ChBlockInserter> = Arc::new(ChBlockInserter::new(client));
        Self::with_landing_inserter_runtime_and_recent(
            inserter,
            WriterRuntime::from_config(cfg),
            bucket_ms,
            tables,
            Some(store),
        )
    }

    /// Test/mock constructor: any [`BlockInserter`] — e.g. a scriptable mock
    /// that can fail or hang on demand — against the default table name.
    pub fn with_landing_inserter(
        landing: Arc<dyn BlockInserter<MetricLandingRow>>,
        cfg: &WriterConfig,
        bucket_ms: i64,
    ) -> Self {
        Self::with_landing_inserter_and_tables(
            landing,
            cfg,
            bucket_ms,
            MetricWriterTables::metrics_default(),
        )
    }

    /// [`Self::with_landing_inserter`], but against `tables`.
    pub fn with_landing_inserter_and_tables(
        landing: Arc<dyn BlockInserter<MetricLandingRow>>,
        cfg: &WriterConfig,
        bucket_ms: i64,
        tables: MetricWriterTables,
    ) -> Self {
        Self::with_landing_inserter_and_runtime(
            landing,
            WriterRuntime::from_config(cfg),
            bucket_ms,
            tables,
        )
    }

    /// [`Self::with_landing_inserter_and_tables`], but against a
    /// caller-supplied [`WriterRuntime`] rather than one derived from a
    /// `&WriterConfig`. The seam exists because `spool_dir` is set from a
    /// constant, so nothing outside this crate could otherwise point a spool
    /// anywhere; the two constructors above build the runtime themselves and
    /// delegate here, so no production call site and no production behaviour
    /// depends on it.
    #[doc(hidden)]
    pub fn with_landing_inserter_and_runtime(
        landing: Arc<dyn BlockInserter<MetricLandingRow>>,
        runtime: WriterRuntime,
        bucket_ms: i64,
        tables: MetricWriterTables,
    ) -> Self {
        Self::with_landing_inserter_runtime_and_recent(landing, runtime, bucket_ms, tables, None)
    }

    /// [`Self::with_landing_inserter_and_runtime`], and (issue #917) with
    /// `recent` the commit hook holds every committed float and
    /// native-histogram sample there, and an insert whose outcome is unknown
    /// raises its tenants' bounds.
    #[doc(hidden)]
    pub fn with_landing_inserter_runtime_and_recent(
        landing: Arc<dyn BlockInserter<MetricLandingRow>>,
        runtime: WriterRuntime,
        bucket_ms: i64,
        tables: MetricWriterTables,
        recent: Option<Arc<pulsus_recent::promql::PromqlStore>>,
    ) -> Self {
        // Config-validated by `pulsus_config::validate` — a non-positive
        // bucket would make `floor_to_activity_bucket`'s own
        // `debug_assert!` fire, or divide by zero in a release build.
        debug_assert!(bucket_ms >= 1, "bucket_ms must be >= 1");

        let runtime = Arc::new(runtime);
        let metrics = Arc::new(MetricWriterMetrics::default());
        let queued_bytes = Arc::new(AtomicU64::new(0));
        let spool = Arc::new(SpoolWriter::new(runtime.spool_dir.clone(), metrics.clone()));
        let boundary = DrainBoundary::new();
        let series_lru = Arc::new(Mutex::new(SeriesLru::new(runtime.lru_capacity)));
        let descriptors = Arc::new(Mutex::new(DescriptorCache::new(runtime.lru_capacity)));

        // Issue #494: one index per signal. The landing insert is the one
        // target, so it is the one thing a suppressed caller's answer waits
        // on.
        let dedup = runtime.ingest_dedup.then(|| {
            PushDedup::new(
                runtime.ingest_dedup_max_bytes,
                runtime.ingest_dedup_window,
                runtime.claim_deadline,
            )
        });

        // The commit hook: the `SeriesLru` and `DescriptorCache` promotions,
        // which are the things this signal does at its commit that
        // `writer::landing` cannot. It runs while the block is still charged —
        // `LandingBlock::release` owns the rule and says what handing the
        // allowance back earlier would cost.
        let lru_for_hook = series_lru.clone();
        let descriptors_for_hook = descriptors.clone();
        let recent_for_hook = recent.clone();
        let on_commit: crate::writer::landing::CommitHook<MetricLandingRow> =
            Arc::new(move |parts: &[&[MetricLandingRow]]| {
                // Issue #917: what ClickHouse now holds, held here too.
                if let Some(store) = &recent_for_hook {
                    recent_rows(parts, |rows| store.commit(rows));
                }
                {
                    let mut lru = lru_for_hook.lock().expect("series lru mutex poisoned");
                    for rows in parts {
                        for key in promotion_keys(rows) {
                            lru.insert(key);
                        }
                    }
                }
                let mut sent = descriptors_for_hook
                    .lock()
                    .expect("descriptor cache mutex poisoned");
                for row in parts
                    .iter()
                    .flat_map(|rows| rows.iter())
                    .filter(|row| row.kind == MetricLandingRow::KIND_METADATA)
                {
                    sent.promote(
                        &row.org_id,
                        &row.metric_name,
                        &row.metric_type,
                        &row.help,
                        &row.unit,
                        row.received_ms / DESCRIPTOR_RESEND_MS,
                        row.updated_ns,
                    );
                }
            });

        let lru_for_failure = series_lru.clone();
        let descriptors_for_failure = descriptors.clone();
        let on_failure: crate::writer::landing::FailureHook = Arc::new(move || {
            let series = lru_for_failure
                .lock()
                .expect("series lru mutex poisoned")
                .take();
            let sent = descriptors_for_failure
                .lock()
                .expect("descriptor cache mutex poisoned")
                .take();
            drop((series, sent));
        });

        // Issue #917: an insert whose outcome is unknown may or may not be in
        // ClickHouse, so the store stops vouching for its tenants' samples up
        // to its newest.
        let on_uncertain: Option<crate::writer::landing::CommitHook<MetricLandingRow>> = recent
            .map(|store| {
                let hook: crate::writer::landing::CommitHook<MetricLandingRow> =
                    Arc::new(move |parts: &[&[MetricLandingRow]]| {
                        recent_rows(parts, |rows| store.uncertain(rows));
                    });
                hook
            });

        let ctx = Arc::new(LandingContext {
            table: tables.landing,
            inserter: landing,
            runtime: runtime.clone(),
            table_metrics: metrics.landing.clone(),
            queued_bytes: queued_bytes.clone(),
            spool,
            on_commit: Some(on_commit),
            on_uncertain,
            on_failure: Some(on_failure),
            retries: runtime.metrics_landing_retries,
            max_rows: runtime.metrics_landing_max_rows,
            // Metrics blocks are batched in pairs (issue #913 part 3a). A
            // batch of one keeps its block's own token, so a samples block
            // that travels alone keeps its content token; a descriptors block
            // always travels alone.
            batch_settings: Some(QuerySettings::landing_insert),
            token_rng: Mutex::new(XorShift64::seeded()),
            close_members: METRICS_BATCH_CLOSE_MEMBERS,
            close_rows: METRICS_BATCH_CLOSE_ROWS,
            max_wait: Some(METRICS_BATCH_MAX_WAIT),
            wait_gap: Some(METRICS_BATCH_WAIT_GAP),
        });

        let (landing_tx, landing_rx) = mpsc::unbounded_channel::<LandingBlock<MetricLandingRow>>();
        // A mutex over the receiver rather than a `Notify` beside a deque,
        // which stores one permit and would leave a second queued block
        // waiting for a later push. A worker holds the lock only while
        // taking a block, so up to `metrics_landing_inserters` inserts
        // overlap.
        let landing_rx = Arc::new(tokio::sync::Mutex::new(
            crate::writer::landing::LandingQueue::new(landing_rx),
        ));
        // Every task goes into the boundary, which is what joins them: a task
        // this writer spawned and nothing awaits can be cancelled by runtime
        // teardown mid-settlement.
        boundary.track_background(
            (0..runtime.metrics_landing_inserters.max(1))
                .map(|_| spawn_landing_worker(ctx.clone(), landing_rx.clone(), boundary.watch()))
                .collect::<Vec<_>>(),
        );
        // The suppression index used to be ticked off a flush loop, and
        // there is no flush loop left here.
        boundary.track_background(
            dedup
                .clone()
                .map(|d| spawn_dedup_ticker(d, runtime.batch_age, boundary.watch())),
        );

        let shared = Arc::new(Shared {
            landing_tx,
            #[cfg(test)]
            teardown_probe: Default::default(),
            ctx,
            dedup,
            queued_bytes,
            runtime,
            metrics,
            series_lru,
            descriptors,
            token_rng: Mutex::new(XorShift64::seeded()),
            bucket_ms,
            boundary,
        });

        MetricWriter { shared }
    }

    /// Admits `batch` as one sealed landing block under one atomic byte
    /// reservation. `mode` selects sync- versus async-mode admission.
    fn admit_batch(
        &self,
        tenant: &Tenant,
        batch: ParsedMetrics,
        mode: AdmitMode,
        push: PushHeaders,
    ) -> Result<Admitted, AdmitRefusal> {
        // The admission gate. The pass is held for the whole of this body,
        // which never awaits, and `shutdown` waits for every outstanding pass
        // before it announces the deadline — so a block admitted here is in
        // the queue before the drain can close it (issue #603 code review
        // round 5, finding 3).
        let Some(pass) = self.shared.boundary.enter() else {
            return Err(AdmitRefusal::Backpressure);
        };

        // Every row of a push carries the same stamp, so the block lies in
        // one partition.
        let received_ms = now_unix_millis();
        let org_id = tenant.as_arc();
        // The landing budget's anchor, taken before the claim and before any
        // admission work, because the claim deadline it must settle inside of
        // starts here too (issue #603 code review, finding 7). A budget
        // measured from the enqueue instead would believe it had its full
        // allowance after admission had already spent part of the deadline.
        let admitted_at = tokio::time::Instant::now();

        // Issue #494: the claim, taken before the byte reservation so a
        // request refused by backpressure leaves no claim behind. What this
        // change leaves exactly as it shipped is everything about a
        // CLIENT's re-push: its suppression, its responses and its index.
        //
        // Suppression applies to the rows where duplication is harmful and
        // not to the one where omission is: a suppressed push stores no
        // sample, series, histogram or exemplar row, and still lands its
        // descriptors.
        let mut suppressed: Option<Suppressed> = None;
        let mut guard = match &self.shared.dedup {
            Some(dedup) => {
                let id = push_dedup::metric_identity(&batch, &push, tenant);
                let rows = (batch.samples.len() + batch.hist_samples.len()) as u64;
                match dedup.admit(id, mode.wait_mode()) {
                    Admission::Admit(guard) => Some(guard),
                    Admission::SuppressedSettled(outcome) => {
                        dedup.count_suppressed(id.declared_retry, rows);
                        suppressed = Some(Suppressed::Settled(outcome));
                        None
                    }
                    Admission::SuppressedPending { guard, rx } => {
                        dedup.count_suppressed(id.declared_retry, rows);
                        suppressed = Some(Suppressed::Pending(guard, rx));
                        None
                    }
                    Admission::KeyReused => return Err(AdmitRefusal::KeyReused),
                    Admission::Shed => return Err(AdmitRefusal::DedupShed),
                    Admission::WaitShed => return Err(AdmitRefusal::DedupWaitShed),
                }
            }
            None => None,
        };

        // A push's descriptors are its parser's metadata entries — one per
        // distinct descriptor per request already — locally deduped by the
        // whole descriptor (issue #500), then gated by what this writer has
        // sent (issue #623): a descriptor is emitted unless this writer sent
        // the same `(name, type, help, unit)` within its hour. The hourly
        // resend keeps a descriptor still pushed inside the table's
        // retention, which counts from its latest resend.
        let mut seen: HashSet<(&str, &str, &str, &str)> = HashSet::new();
        let mut distinct: Vec<&MetricMetadata> = Vec::new();
        for meta in &batch.metadata {
            if seen.insert((
                &meta.metric_name,
                meta.metric_type.as_str(),
                meta.help.as_str(),
                meta.unit.as_str(),
            )) {
                distinct.push(meta);
            }
        }
        let hour = received_ms / DESCRIPTOR_RESEND_MS;
        let descriptors: Vec<&MetricMetadata> = {
            let sent = self
                .shared
                .descriptors
                .lock()
                .expect("descriptor cache mutex poisoned");
            distinct
                .into_iter()
                .filter(|descriptor| {
                    !sent.is_current(
                        tenant.as_str(),
                        &descriptor.metric_name,
                        &descriptor.metric_type,
                        &descriptor.help,
                        &descriptor.unit,
                        hour,
                    )
                })
                .collect()
        };
        let metadata_bytes: u64 = descriptors
            .iter()
            .map(|m| MetricLandingRow::est_landing_bytes(MetricMetadataRow::est_source_bytes(m)))
            .sum();

        // Reserve-before-materialize: estimate bytes and decide which
        // series are cache misses BEFORE cloning anything into a row shape.
        // Each landing row is charged the row the QUEUE holds — the union of
        // every kind's columns — plus the buffers that kind's target
        // estimator prices; [`landing_charge`] adds what the block holds
        // besides its rows.
        let sample_bytes: u64 = batch
            .samples
            .iter()
            .map(|s| MetricLandingRow::est_landing_bytes(MetricSampleRow::est_source_bytes(s)))
            .sum();
        let hist_sample_bytes: u64 = batch
            .hist_samples
            .iter()
            .map(|h| MetricLandingRow::est_landing_bytes(MetricHistSampleRow::est_source_bytes(h)))
            .sum();
        // Issue #501: each exemplar is one kind-4 landing row.
        let exemplar_bytes: u64 = batch
            .exemplars
            .iter()
            .map(|e| {
                MetricLandingRow::est_landing_bytes(MetricLandingRow::exemplar_source_bytes(e))
            })
            .sum();

        // Which kind-2 rows the push has to register, and what they cost.
        // This runs for a suppressed push too, because the push-size decision
        // below is over the whole push and has to be complete before any
        // branch can queue anything; its counters do not move for one, so
        // issue #494's suppression path is observably unchanged.
        let new_series = self.series_to_register(tenant, &batch, suppressed.is_none());
        let series_bytes: u64 = new_series
            .iter()
            .map(|(s, _, _)| {
                MetricLandingRow::est_landing_bytes(MetricSeriesRow::est_source_bytes(s))
            })
            .sum();

        let content_rows = (batch.samples.len()
            + batch.hist_samples.len()
            + batch.exemplars.len()
            + new_series.len()) as u64;
        let total_rows = content_rows + descriptors.len() as u64;

        // **A valid push with no rows of any kind is answered here**, before
        // the charge, the two ceilings and the reservation (issue #603 code
        // review round 5, finding 1). It makes no block and no insert, so it
        // is charged for none: one block's fixed overhead exceeds the smallest
        // accepted value of either byte limit, and charging an empty push for
        // a block that is never created refused it `413` or `429`.
        //
        // Its claim seals with no targets, so it completes at admission.
        // Issue #494 part 2: the 100-date ceiling, decided before the zero-row,
        // suppressed and descriptor branches, so a refused push queues nothing
        // — no descriptor either. A sample's, histogram sample's or
        // exemplar's date feeds a table partitioned by UTC day, and the server
        // refuses an insert above `max_partitions_per_insert_block`
        // partitions. A registration's activity day comes from a sample's, so
        // it adds none. Returning here drops the un-sealed guard, which
        // removes the claim.
        let days: HashSet<i64> = batch
            .samples
            .iter()
            .map(|p| p.unix_milli)
            .chain(batch.hist_samples.iter().map(|h| h.unix_milli))
            .chain(batch.exemplars.iter().map(|e| e.unix_milli))
            .map(|ms| ms.div_euclid(86_400_000))
            .collect();
        if days.len() as u64 > METRICS_LANDING_DAY_LIMIT {
            return Err(AdmitRefusal::PushTooManyDays {
                days: days.len() as u64,
                day_limit: METRICS_LANDING_DAY_LIMIT,
            });
        }

        if total_rows == 0 {
            if let Some(suppressed) = suppressed {
                return Ok(Admitted::Suppressed(suppressed));
            }
            self.count_parse_outcomes(&batch);
            if let Some(guard) = guard {
                guard.seal();
            }
            return Ok(Admitted::Stored(Vec::new()));
        }

        // Issue #635 part 4: every row shares the push's one tenant string,
        // whose bytes are charged beside the slot each row's `Arc` already
        // occupies. Issue #494 part 1b: a push is up to two blocks, its
        // content block and its descriptor block, and each is charged its
        // own rows, one block's overhead and the tenant string, as though it
        // held the string alone, so either releases its whole charge when it
        // settles, in either order.
        let tenant_bytes = tenant.as_str().len() as u64;
        let content_bytes = if content_rows > 0 {
            landing_charge::<MetricLandingRow>(
                sample_bytes + series_bytes + hist_sample_bytes + exemplar_bytes,
            ) + tenant_bytes
        } else {
            0
        };
        let descriptor_bytes = if descriptors.is_empty() {
            0
        } else {
            landing_charge::<MetricLandingRow>(metadata_bytes) + tenant_bytes
        };
        let total_bytes = content_bytes + descriptor_bytes;

        // The two per-push ceilings, counted over every kind, and decided
        // **before** either branch below queues anything (issue #603 code
        // review, finding 5). At or above the row limit the block would not be
        // strictly under the count both pinned row limits carry
        // (`QuerySettings::landing_insert`), and the server would end a block
        // at it. Returning here drops the un-sealed guard,
        // which removes the claim, so the client's retry of an unstored push is
        // stored rather than suppressed — and no bytes have been reserved yet.
        //
        // A push the index recognises as a repeat is refused the same way, and
        // for the same reason: it does not fit one block, so storing any part
        // of it — its descriptors included — would leave a `413` that stored
        // something. Its size is its own, over every kind, so one push
        // gets one answer whether or not it raced a copy of itself.
        if total_rows >= self.shared.runtime.metrics_landing_max_rows
            || total_bytes > self.shared.runtime.batch_bytes
        {
            return Err(AdmitRefusal::PushTooLarge {
                rows: total_rows,
                row_limit: self.shared.runtime.metrics_landing_max_rows,
                bytes: total_bytes,
                byte_limit: self.shared.runtime.batch_bytes,
            });
        }

        // The suppressed push stops here: its samples are already stored by
        // the push it repeats, and the only thing it still owes is its
        // descriptors. That block takes a reservation of its own below, and a
        // queue with no room for it answers this push backpressure instead of
        // the ORIGINAL push's outcome, with no descriptor row built or queued.
        // With the reservation granted the insert carries no claim and no
        // waiter, the caller is answered with the ORIGINAL push's outcome, and
        // the block runs `run_block` like any other: a failure before the send
        // stored nothing, one from the send onward leaves whether the
        // descriptors landed unknown. Only a commit records a descriptor as
        // sent, so after any other ending the next push carrying the same ones
        // emits them again.
        if let Some(suppressed) = suppressed {
            if !descriptors.is_empty() {
                super::reserve_queued_bytes(
                    &self.shared.queued_bytes,
                    &self.shared.metrics.backpressure_total,
                    descriptor_bytes,
                    self.shared.runtime.queue_bytes_limit,
                )
                .map_err(AdmitRefusal::from)?;
                let rows: Vec<MetricLandingRow> = descriptors
                    .iter()
                    .map(|m| MetricLandingRow::metadata(org_id, received_ms, m))
                    .collect();
                self.shared
                    .metrics
                    .metadata_upserts_total
                    .fetch_add(rows.len() as u64, Ordering::Relaxed);
                let token = self.mint_token();
                self.queue_block(
                    &pass,
                    rows,
                    descriptor_bytes,
                    token,
                    ClaimTicket::inert(),
                    None,
                    admitted_at,
                    None,
                    true,
                );
            }
            return Ok(Admitted::Suppressed(suppressed));
        }

        self.count_parse_outcomes(&batch);

        // Atomic reservation of both blocks' charges at once: a queue without
        // room for both refuses the push with nothing queued.
        super::reserve_queued_bytes(
            &self.shared.queued_bytes,
            &self.shared.metrics.backpressure_total,
            total_bytes,
            self.shared.runtime.queue_bytes_limit,
        )
        .map_err(AdmitRefusal::from)?;

        // Reservation secured: only now materialize the rows — the content
        // block's samples, histogram samples, exemplars and registrations,
        // and the descriptor block's descriptors.
        let mut rows: Vec<MetricLandingRow> = Vec::with_capacity(content_rows as usize);
        rows.extend(
            batch
                .samples
                .iter()
                .map(|s| MetricLandingRow::float_sample(org_id, received_ms, s)),
        );
        rows.extend(
            batch
                .hist_samples
                .iter()
                .map(|h| MetricLandingRow::hist_sample(org_id, received_ms, h)),
        );
        rows.extend(
            batch
                .exemplars
                .iter()
                .map(|e| MetricLandingRow::exemplar(org_id, received_ms, e)),
        );
        for (series, bucket, value_type) in &new_series {
            rows.push(MetricLandingRow::series(
                org_id,
                received_ms,
                series,
                *bucket,
                *value_type,
            ));
        }
        let descriptor_rows: Vec<MetricLandingRow> = descriptors
            .iter()
            .map(|m| MetricLandingRow::metadata(org_id, received_ms, m))
            .collect();

        if !new_series.is_empty() {
            self.shared
                .metrics
                .series_registrations_total
                .fetch_add(new_series.len() as u64, Ordering::Relaxed);
        }
        if !descriptors.is_empty() {
            self.shared
                .metrics
                .metadata_upserts_total
                .fetch_add(descriptors.len() as u64, Ordering::Relaxed);
        }

        debug_assert_eq!(
            (rows.len() + descriptor_rows.len()) as u64,
            total_rows,
            "the rows materialized are the rows the push was charged and \
             measured for"
        );

        // The push's claim rides the block that answers it: the content
        // block, or the descriptor block of a push with nothing else. It is
        // replay-safe: a retry after an uncertain ending stores at most a
        // second copy of samples, which a read drops, and a descriptors-only
        // retry stores at most one more descriptor row, which no answer
        // counts.
        let mut claim = ClaimTicket::new(self.shared.dedup.clone(), true).replay_safe();
        if let Some(held) = guard.as_ref() {
            claim.push(held.key());
        }
        note_target(&mut guard, true);

        let mut receivers = Vec::new();
        let waiter = if mode == AdmitMode::Sync {
            let (tx, rx) = oneshot::channel();
            receivers.push(rx);
            Some(tx)
        } else {
            None
        };

        if rows.is_empty() {
            let token = self.mint_token();
            self.queue_block(
                &pass,
                descriptor_rows,
                descriptor_bytes,
                token,
                claim,
                waiter,
                admitted_at,
                None,
                true,
            );
        } else {
            let token = metric_landing_token(tenant, &rows);
            self.queue_block(
                &pass,
                rows,
                content_bytes,
                token,
                claim,
                waiter,
                admitted_at,
                day_span(days.iter().copied()),
                false,
            );
            if !descriptor_rows.is_empty() {
                let token = self.mint_token();
                self.queue_block(
                    &pass,
                    descriptor_rows,
                    descriptor_bytes,
                    token,
                    ClaimTicket::inert(),
                    None,
                    admitted_at,
                    None,
                    true,
                );
            }
        }

        // Arms the claim: from here a drop no longer removes it, and the
        // target set is closed.
        if let Some(guard) = guard {
            guard.seal();
        }
        Ok(Admitted::Stored(receivers))
    }

    /// The parser's own per-push accounting, counted once per admitted push
    /// that is not a suppressed repeat — including one whose rows all came to
    /// nothing, which is exactly the push whose points were all rejected.
    fn count_parse_outcomes(&self, batch: &ParsedMetrics) {
        self.shared
            .metrics
            .collisions_total
            .fetch_add(batch.collisions, Ordering::Relaxed);
        self.shared
            .metrics
            .rejected_total
            .fetch_add(batch.rejected, Ordering::Relaxed);
    }

    /// The `(series, bucket, value_type)` triples a push has to register,
    /// derived read-only from the registration LRU.
    ///
    /// Buckets are derived per-*sample*, not per-series, so a
    /// backfilled/straddling request emits one kind-2 row per touched
    /// `(metric_name, fingerprint, bucket, value_type)`. Both float samples
    /// (`value_type = 0`) and native-histogram samples (`value_type = 1`)
    /// drive registration, so a series carrying both in one bucket registers
    /// BOTH rows.
    ///
    /// `count` is false for a suppressed push, which stores no registration
    /// row: it is asked only so the push-size decision is over the whole push,
    /// and the LRU hit/miss counters must not move for it.
    fn series_to_register<'a>(
        &self,
        tenant: &Tenant,
        batch: &'a ParsedMetrics,
        count: bool,
    ) -> Vec<(&'a SeriesRef, i64, u8)> {
        // An exact `(metric_name, fingerprint) -> &SeriesRef` index, built
        // once per admission and consulted per touched bucket. One
        // `SeriesRef` serves whichever of the float and histogram samples
        // reference that `(metric_name, fingerprint)`.
        let series_by_key: HashMap<(&str, Fingerprint), &SeriesRef> = batch
            .series
            .iter()
            .map(|s| ((s.metric_name.as_ref(), s.fingerprint), s))
            .collect();

        let mut seen_in_request: HashSet<SeriesKey> = HashSet::new();
        let mut new_series: Vec<(&'a SeriesRef, i64, u8)> = Vec::new();
        let mut lru = self
            .shared
            .series_lru
            .lock()
            .expect("series lru mutex poisoned");
        let float_keys = batch.samples.iter().map(|sample| {
            (
                &sample.metric_name,
                sample.fingerprint,
                sample.unix_milli,
                VALUE_TYPE_FLOAT,
            )
        });
        let hist_keys = batch.hist_samples.iter().map(|hist| {
            (
                &hist.metric_name,
                hist.fingerprint,
                hist.unix_milli,
                VALUE_TYPE_HISTOGRAM,
            )
        });
        // Issue #501: an exemplar registers its series in its own bucket, so
        // a read resolving series through the activity mask finds it there.
        let exemplar_keys = batch.exemplars.iter().map(|exemplar| {
            (
                &exemplar.metric_name,
                exemplar.fingerprint,
                exemplar.unix_milli,
                if exemplar.histogram {
                    VALUE_TYPE_HISTOGRAM
                } else {
                    VALUE_TYPE_FLOAT
                },
            )
        });
        for (metric_name, fingerprint, unix_milli, value_type) in
            float_keys.chain(hist_keys).chain(exemplar_keys)
        {
            let bucket = floor_to_activity_bucket(unix_milli, self.shared.bucket_ms);
            let key: SeriesKey = (
                Arc::clone(tenant.as_arc()),
                metric_name.clone(),
                fingerprint,
                bucket,
                value_type,
            );
            if !seen_in_request.insert(key.clone()) {
                continue; // already queued by an earlier sample this request
            }
            if lru.contains(&key) {
                if count {
                    self.shared
                        .metrics
                        .series_lru_hits_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                continue;
            }
            if count {
                self.shared
                    .metrics
                    .series_lru_misses_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            let Some(series_ref) = series_by_key
                .get(&(metric_name.as_ref(), fingerprint))
                .copied()
            else {
                // The receiver's contract requires a `SeriesRef` for every
                // distinct series a request's samples touch — the writer never
                // panics on a caller-side contract violation, it just cannot
                // register a series it was never told the labels of. The
                // sample is still admitted.
                continue;
            };
            new_series.push((series_ref, bucket, value_type));
        }
        new_series
    }

    /// A freshly minted landing token, for a descriptor block: two inserts of
    /// one descriptor are two rows, which `/api/v1/metadata` reports once.
    fn mint_token(&self) -> String {
        let mut rng = self
            .shared
            .token_rng
            .lock()
            .expect("token rng mutex poisoned");
        mint_landing_token(&mut rng)
    }

    /// Seals one block under `token` — the content token, or a minted one for
    /// a descriptor block — and hands it to the queue. A samples block carries
    /// its UTC-date `span`, so a batch stays within [`METRICS_LANDING_DAY_LIMIT`]
    /// dates; a descriptor block carries none and travels `alone` (issue #913
    /// part 3a).
    ///
    /// **A block that reaches here after the queue closed is settled by a task
    /// of this admission's own**, through the same ending a worker gives a
    /// block whose attempt the passed shutdown deadline refuses. Settling
    /// needs the spool, which is asynchronous, and admission is not; the task
    /// holds an `Arc` of the context and owns the block, so it needs nothing
    /// that could go away underneath it, and it resolves the waiter last — a
    /// caller awaiting its answer has by then seen the bytes released and the
    /// claim reported.
    ///
    /// **Nothing reaches that branch from outside**: the pass this takes is
    /// held for the whole admission, and the drain waits for every pass before
    /// the deadline that closes the queue is announced. It is reachable only
    /// through [`Self::reopen_admission_for_test`], which puts admission back
    /// past a gate the drain has already closed. The settlement is registered
    /// with the boundary either way, so it is a task the drain awaits rather
    /// than one runtime teardown can cancel mid-spool.
    #[allow(clippy::too_many_arguments)]
    fn queue_block(
        &self,
        pass: &AdmissionPass<'_>,
        rows: Vec<MetricLandingRow>,
        bytes: u64,
        token: String,
        claim: ClaimTicket,
        waiter: Option<oneshot::Sender<Result<(), WriteError>>>,
        admitted_at: tokio::time::Instant,
        span: Option<(i64, i64)>,
        alone: bool,
    ) {
        let block = LandingBlock::seal(
            rows,
            bytes,
            QuerySettings::landing_insert(&token, self.shared.ctx.max_rows),
            claim,
            waiter,
            admitted_at,
            span,
            alone,
        );
        if let Err(closed) = self.shared.landing_tx.send(block) {
            let ctx = self.shared.ctx.clone();
            let block = closed.0;
            let mut fate = LandingFate::NeverSent(String::new());
            fate.saw_pre_send(MSG_SHUTDOWN_QUEUED.to_string());
            self.shared.boundary.spawn_settlement(pass, async move {
                settle_block(&ctx, block, fate, TerminalCause::ShuttingDown).await;
            });
        }
    }

    /// Test-only (issue #913 part 3a): a writer over `inserter` with
    /// `workers` landing workers, the landing context it built, and its
    /// queue's sender, so a worker case runs the context and workers the
    /// writer runs.
    #[cfg(test)]
    #[allow(clippy::type_complexity)] // the writer, its context and its sender
    pub(crate) fn landing_for_test(
        inserter: Arc<dyn BlockInserter<MetricLandingRow>>,
        mut runtime: WriterRuntime,
        workers: u32,
    ) -> (
        Self,
        Arc<LandingContext<MetricLandingRow>>,
        mpsc::UnboundedSender<LandingBlock<MetricLandingRow>>,
    ) {
        runtime.metrics_landing_inserters = workers;
        let writer = Self::with_landing_inserter_and_runtime(
            inserter,
            runtime,
            pulsus_model::ACTIVITY_BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );
        let ctx = writer.shared.ctx.clone();
        let tx = writer.shared.landing_tx.clone();
        (writer, ctx, tx)
    }

    /// Re-opens the admission gate after [`Self::shutdown`] has returned, so
    /// the next admission takes a pass and meets the closed queue.
    ///
    /// That race is otherwise unreachable from outside: the drain closes the
    /// gate and waits for every pass before it announces the deadline a worker
    /// closes the queue on. Nothing in the server calls this.
    #[doc(hidden)]
    pub fn reopen_admission_for_test(&self) {
        self.shared.boundary.reopen_for_test();
    }

    /// Forgets every descriptor this writer has recorded as sent, as the
    /// hour turning does, so the next push carrying one sends it again.
    /// Lets a case outside this crate reach the resend without waiting an
    /// hour. Nothing in the server calls this.
    #[doc(hidden)]
    pub fn forget_sent_descriptors_for_test(&self) {
        let capacity = self.shared.runtime.lru_capacity;
        *self
            .shared
            .descriptors
            .lock()
            .expect("descriptor cache mutex poisoned") = DescriptorCache::new(capacity);
    }

    /// This writer's push-suppression index (issue #494), or `None` while
    /// `PULSUS_INGEST_DEDUP` is off.
    pub fn dedup(&self) -> Option<&Arc<PushDedup>> {
        self.shared.dedup.as_ref()
    }

    /// Issue #948: the bytes admitted and not yet settled, read with no
    /// lock; `0` when the writer holds no admitted block. Pairs with the
    /// release in the settle path.
    pub fn queued_bytes(&self) -> u64 {
        self.shared.queued_bytes.load(Ordering::Acquire)
    }

    /// A point-in-time metrics snapshot.
    pub fn metrics(&self) -> MetricWriterMetricsSnapshot {
        self.shared.metrics.snapshot(
            self.shared.queued_bytes.load(Ordering::Relaxed),
            self.shared
                .dedup
                .as_ref()
                .map(|d| d.snapshot())
                .unwrap_or_default(),
        )
    }

    /// Graceful shutdown, which is the boundary's whole job
    /// (`writer::drain`): admission closes and the admissions inside it
    /// finish, the deadline is announced, and every task this writer spawned
    /// is awaited — the insert workers, the suppression ticker and any
    /// settlement an admission spawned. Each worker closes the queue and runs
    /// every block still in it to an ending through `run_block` — the endings
    /// of any block, the shutdown deadline among them — which is what makes
    /// the drain terminate. Idempotent.
    pub async fn shutdown(&self, deadline: Duration) {
        self.shared.boundary.shutdown(deadline).await;
    }
}

impl MetricSink for MetricWriter {
    fn admit(
        &self,
        tenant: &Tenant,
        batch: ParsedMetrics,
        push: PushHeaders,
    ) -> Result<(), AdmitRefusal> {
        self.admit_batch(tenant, batch, AdmitMode::Async, push)
            .map(|_| ())
    }

    fn admit_flush(
        &self,
        tenant: &Tenant,
        batch: ParsedMetrics,
        push: PushHeaders,
    ) -> Result<FlushWait, AdmitRefusal> {
        match self.admit_batch(tenant, batch, AdmitMode::Sync, push)? {
            Admitted::Stored(receivers) => Ok(FlushWait::new(async move {
                super::join_generations(receivers)
                    .await
                    .map_err(|e| LogsIngestError::FlushFailed(e.to_string()))
            })),
            Admitted::Suppressed(suppressed) => Ok(FlushWait::new(suppressed.into_answer())),
        }
    }
}

/// The writer's UTC epoch-millisecond stamp for one push. A clock before the
/// epoch is a broken-clock scenario, not one that happens on a deployed
/// system; it degrades to `0` rather than panicking, the same way the
/// receivers' own stamp does.
fn now_unix_millis() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    /// **2-U5 (issue #494 part 1b).** The bare name without a suffix, the
    /// suffixed wrapper with one.
    #[test]
    fn landing_for_names_the_wrapper_only_when_given_a_suffix() {
        assert_eq!(
            &*super::MetricWriterTables::landing_for(None).landing,
            "metric_landing"
        );
        assert_eq!(
            &*super::MetricWriterTables::landing_for(Some("_d")).landing,
            "metric_landing_d"
        );
    }

    use pulsus_model::LabelSet;

    use pulsus_clickhouse::ChError;

    use super::*;
    use crate::ingest::metrics::{ExemplarPoint, HistogramPoint, MetricPoint};
    use crate::writer::push_dedup::PushDigest;

    /// A metric name long enough that a per-series owned copy of it is visible
    /// beside the rows' own charge.
    const LONG_NAME: &str = "http_request_duration_seconds_bucket_by_upstream_cluster";

    /// What a [`ClaimTicket`]'s first `push` allocates: a `Vec` of
    /// [`PushDigest`], whose first allocation is four slots. The one claim a
    /// landing block carries fills one of them.
    const CLAIM_FIRST_ALLOCATION_BYTES: u64 = 4 * std::mem::size_of::<PushDigest>() as u64;

    /// What a sync caller's `oneshot` channel allocates: a state word, two
    /// waker slots and one `Result<(), WriteError>` come to
    /// 8 + 2 × 16 + 32 = 72. Stated at 128 because `oneshot`'s `Inner` is
    /// private to another crate and cannot be measured from here; a channel
    /// larger than this is the one thing below that neither this figure nor
    /// the charge would catch.
    const WAITER_CHANNEL_BYTES: u64 = 128;

    /// The activity-bucket width the cases below build a writer with. One hour
    /// in milliseconds, the shipped default.
    const BUCKET_MS: i64 = 3_600_000;

    /// A landing inserter that reports the call and then parks until the case
    /// releases it. That gap is where the block is admitted, charged, out of
    /// the queue and not yet committed — the one point from which a case can
    /// take the registration mutex knowing the commit has not reached it.
    struct ParkingInserter {
        /// One permit per call, added as the insert begins.
        entered: tokio::sync::Semaphore,
        /// The case adds the permit that lets the insert return `Ok`.
        release: tokio::sync::Semaphore,
    }

    impl ParkingInserter {
        fn new() -> Self {
            ParkingInserter {
                entered: tokio::sync::Semaphore::new(0),
                release: tokio::sync::Semaphore::new(0),
            }
        }
    }

    impl BlockInserter<MetricLandingRow> for ParkingInserter {
        fn insert<'a>(
            &'a self,
            _table: &'a str,
            _rows: &'a [MetricLandingRow],
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ChError>> + Send + 'a>>
        {
            Box::pin(async move {
                self.entered.add_permits(1);
                self.release
                    .acquire()
                    .await
                    .expect("the release semaphore is never closed")
                    .forget();
                Ok(())
            })
        }
    }

    /// A landing inserter whose every insert ends with an unknown outcome.
    struct UncertainInserter;

    impl BlockInserter<MetricLandingRow> for UncertainInserter {
        fn insert<'a>(
            &'a self,
            _table: &'a str,
            _rows: &'a [MetricLandingRow],
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ChError>> + Send + 'a>>
        {
            Box::pin(async { Err(ChError::InsertUncertain("in flight".to_string())) })
        }
    }

    /// **S9a (issue #917): an insert with an unknown outcome raises its
    /// tenant's bound in the recent store past its newest sample, holds
    /// nothing, and leaves every other tenant's bound alone.** The store
    /// started at -100 s, so its own floor is -40 s.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_uncertain_insert_raises_its_tenants_bound_in_the_recent_store() {
        use pulsus_recent::promql::{PromqlStore, StoreConfig};
        let store = Arc::new(PromqlStore::new(StoreConfig {
            budget_bytes: 1 << 30,
            started_ms: -100_000,
        }));
        let root = std::env::temp_dir().join(format!("pulsus-recent-s9a-{}", std::process::id()));
        let mut runtime = WriterRuntime::from_config(&pulsus_config::WriterConfig::default());
        runtime.spool_dir = root.clone();
        runtime.metrics_landing_retries = 0;
        let writer = MetricWriter::with_landing_inserter_runtime_and_recent(
            Arc::new(UncertainInserter),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
            Some(Arc::clone(&store)),
        );
        let header = axum::http::HeaderValue::from_static("t");
        let tenant = Tenant::from_header(Some(&header), false).expect("tenant t");
        let batch = ParsedMetrics {
            samples: vec![sample(7, 1_000), sample(7, 2_000)],
            series: vec![series_ref(7)],
            ..Default::default()
        };
        let wait = writer
            .admit_flush(&tenant, batch, PushHeaders::default())
            .expect("the push is admitted");
        let settled = tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("the insert settles");
        assert!(settled.is_err(), "the insert's outcome is unknown");
        assert_eq!(store.complete_since("t", 10_000), 2_001);
        assert_eq!(store.complete_since("u", 10_000), -40_000);
        assert_eq!(store.series(), 0, "nothing is held");
        writer.shutdown(Duration::from_secs(5)).await;
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Plan §8: one `pulsus_recent_commit_seconds` observation per landing
    /// commit, however many members the committed batch holds.
    #[test]
    fn one_landing_commit_of_two_members_is_one_store_commit() {
        use pulsus_recent::promql::{PromqlStore, StoreConfig};
        let store = PromqlStore::new(StoreConfig {
            budget_bytes: 1 << 20,
            started_ms: 0,
        });
        let tenant: Arc<str> = Arc::from("t");
        let first = [MetricLandingRow::float_sample(
            &tenant,
            100_000,
            &sample(1, 100_000),
        )];
        let second = [MetricLandingRow::float_sample(
            &tenant,
            100_000,
            &sample(2, 100_000),
        )];
        recent_rows(&[&first, &second], |rows| store.commit(rows));
        assert_eq!(store.commit_seconds().snapshot().count, 1);
        assert_eq!(store.series(), 2);
    }

    /// **3a-U6 (issue #913 part 3a): pushes of tenants A, B and A admitted
    /// together, one worker: the first insert is the pair [A, B] and is one
    /// recent-store commit, made once it has committed, holding each push's
    /// sample under its own tenant; the second is [A] alone, the next
    /// commit.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_landing_batch_of_two_pushes_is_one_store_commit() {
        use pulsus_recent::promql::{Gathered, PromqlStore, Read, StoreConfig};
        let now = now_unix_millis();
        let store = Arc::new(PromqlStore::new(StoreConfig {
            budget_bytes: 1 << 30,
            started_ms: now - 100_000,
        }));
        let inserter = Arc::new(ParkingInserter::new());
        let root = std::env::temp_dir().join(format!("pulsus-recent-3a-u6-{}", std::process::id()));
        let mut runtime = WriterRuntime::from_config(&pulsus_config::WriterConfig::default());
        runtime.spool_dir = root.clone();
        runtime.landing_batch = Duration::from_millis(1_000);
        runtime.metrics_landing_inserters = 1;
        let writer = MetricWriter::with_landing_inserter_runtime_and_recent(
            inserter.clone(),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
            Some(Arc::clone(&store)),
        );
        let tenant = |name: &'static str| {
            let header = axum::http::HeaderValue::from_static(name);
            Tenant::from_header(Some(&header), false).expect("a tenant")
        };
        let at = now - 1_000;
        let mut waits = Vec::new();
        for (name, fingerprint) in [("a", 1), ("b", 2), ("a", 3)] {
            let batch = ParsedMetrics {
                samples: vec![sample(fingerprint, at)],
                series: vec![series_ref(fingerprint)],
                ..Default::default()
            };
            waits.push(
                writer
                    .admit_flush(&tenant(name), batch, PushHeaders::default())
                    .expect("the push is admitted"),
            );
        }
        let ids = [1u128, 2, 3].map(Fingerprint::from_raw);
        let held = |name: &str| {
            let mut out = Vec::new();
            let read = Read {
                ids: &ids,
                name_prefix: pulsus_model::series_name_prefix(LONG_NAME),
                lo: store.complete_since(name, now),
                hi: now + 10_000,
            };
            let gathered = store.gather(
                name,
                now,
                &[read],
                |_| true,
                |_, _| std::ops::ControlFlow::Continue(()),
                |_, fingerprint, _, _| {
                    out.push(fingerprint);
                    std::ops::ControlFlow::Continue(())
                },
            );
            assert!(matches!(gathered, Gathered::Done), "{name}: {gathered:?}");
            out
        };
        let commits = || store.commit_seconds().snapshot().count;
        let entered = || async {
            tokio::time::timeout(Duration::from_secs(30), inserter.entered.acquire())
                .await
                .expect("the insert is called")
                .expect("the entered semaphore is never closed")
                .forget();
        };

        // Call 1.
        entered().await;
        assert_eq!(commits(), 0, "nothing is held while call 1 is in flight");
        inserter.release.add_permits(1);
        wait_for("call 1's store commit", || commits() >= 1).await;
        // Call 2.
        entered().await;
        assert_eq!(commits(), 1, "call 1 is one store commit");
        assert_eq!(held("a"), vec![ids[0]], "call 1 holds A's first push");
        assert_eq!(held("b"), vec![ids[1]], "call 1 holds B's push");
        inserter.release.add_permits(1);
        for wait in waits {
            tokio::time::timeout(Duration::from_secs(30), wait)
                .await
                .expect("the push is answered")
                .expect("the push commits");
        }
        assert_eq!(commits(), 2, "call 2 is the next store commit");
        assert_eq!(
            held("a"),
            vec![ids[0], ids[2]],
            "tenant a holds its two pushes' samples"
        );
        assert_eq!(held("b"), vec![ids[1]], "tenant b holds its own");
        writer.shutdown(Duration::from_secs(5)).await;
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Waits for `done` in real time, naming what never happened. The worker
    /// runs on a task of its own, so a case cannot yield to it.
    async fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !done() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// **A committed block keeps its reservation until the rows it was charged
    /// for are gone** (issue #603 code review round 10, finding 1). The commit
    /// exit promotes the push's new series into the registration LRU behind a
    /// mutex that every admission and every other worker's commit also takes,
    /// so a worker can wait there while holding a whole block. Handing the
    /// allowance back before that point gives it to a new admission while this
    /// block's rows — and the rows of every worker queued behind the same mutex
    /// — are all still live, and `PULSUS_INGEST_QUEUE_BYTES` permits more than
    /// it names.
    ///
    /// **The contention is genuine**: the case holds the writer's own
    /// registration mutex while a successful insert runs to its commit.
    /// `flushes_total` is the rendezvous — [`commit_block`] records the flush
    /// before it asks for the mutex — so the assertion is made at a point the
    /// worker has provably reached rather than after a sleep, and it is the
    /// release that has to have waited.
    /// What a writer whose one insert never finishes is charged for one push
    /// of `tenant`'s.
    async fn charge_of_one_push(tenant: &Tenant) -> u64 {
        let inserter = Arc::new(ParkingInserter::new());
        let mut runtime = WriterRuntime::from_config(&pulsus_config::WriterConfig::default());
        runtime.spool_dir =
            std::env::temp_dir().join(format!("pulsus-tenant-charge-{}", std::process::id()));
        runtime.metrics_landing_inserters = 1;
        let writer = MetricWriter::with_landing_inserter_and_runtime(
            inserter.clone(),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );
        let batch = ParsedMetrics {
            samples: vec![sample(7, 1_000), sample(7, 2_000)],
            series: vec![series_ref(7)],
            metadata: vec![descriptor()],
            ..Default::default()
        };
        writer
            .admit(tenant, batch, PushHeaders::default())
            .expect("the push is admitted");
        let charged = writer.shared.queued_bytes.load(Ordering::SeqCst);
        inserter.release.add_permits(1);
        charged
    }

    /// **T9 (issue #635 part 4): a block is charged its tenant's bytes,
    /// once.** The same push from the empty tenant and from a 150-byte
    /// tenant: the second is charged exactly 150 bytes more per block,
    /// whatever its row count. The push carries a descriptor, so it is two
    /// blocks, each charged as though it held the string alone (issue #494
    /// part 1b).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_push_is_charged_its_tenants_bytes_once_per_block() {
        let none = Tenant::from_header(None, false).expect("the empty tenant");
        let long = "t".repeat(150);
        let header = axum::http::HeaderValue::from_str(&long).expect("a header value");
        let tenant = Tenant::from_header(Some(&header), false).expect("a 150-byte tenant");
        let base = charge_of_one_push(&none).await;
        let with_tenant = charge_of_one_push(&tenant).await;
        assert_eq!(
            with_tenant,
            base + 2 * 150,
            "the tenant's 150 bytes, charged once per block"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_committing_block_stays_charged_until_its_rows_are_released() {
        let inserter = Arc::new(ParkingInserter::new());
        let mut runtime = WriterRuntime::from_config(&pulsus_config::WriterConfig::default());
        // A committed block spools nothing. The root is this case's own
        // anyway, so a spool write it did not expect would not land in the
        // process working directory.
        runtime.spool_dir =
            std::env::temp_dir().join(format!("pulsus-landing-charge-{}", std::process::id()));
        runtime.metrics_landing_inserters = 1;
        let writer = MetricWriter::with_landing_inserter_and_runtime(
            inserter.clone(),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );

        let batch = ParsedMetrics {
            samples: vec![sample(7, 1_000)],
            series: vec![series_ref(7)],
            ..Default::default()
        };
        writer
            .admit(
                &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
                batch,
                PushHeaders::default(),
            )
            .expect("the push is admitted");
        let charged = writer.shared.queued_bytes.load(Ordering::SeqCst);
        assert!(charged > 0, "an admitted push holds a reservation");

        // The insert has begun, so the block has left the queue and admission
        // has finished with the registration mutex.
        inserter
            .entered
            .acquire()
            .await
            .expect("the entered semaphore is never closed")
            .forget();

        // A blocking thread of its own holds the mutex the commit has to take,
        // so nothing in this case holds a guard across an await.
        let (held_tx, held_rx) = oneshot::channel::<()>();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let lru = writer.shared.series_lru.clone();
        let holder = tokio::task::spawn_blocking(move || {
            let guard = lru.lock().expect("series lru mutex poisoned");
            held_tx.send(()).expect("the case waits for the mutex");
            release_rx.blocking_recv().ok();
            drop(guard);
        });
        held_rx.await.expect("the mutex is held");

        // Let the insert succeed. Once the flush is recorded the worker is
        // inside the commit and blocked on the promotion this case is holding.
        inserter.release.add_permits(1);
        wait_for("the commit to record its flush", || {
            writer.metrics().landing.flushes_total == 1
        })
        .await;

        assert_eq!(
            writer.shared.queued_bytes.load(Ordering::SeqCst),
            charged,
            "the reservation was handed back while the block's rows were still \
             live: the worker is blocked on the registration mutex this case \
             holds, so it has released nothing yet"
        );

        release_tx.send(()).expect("the holder waits for this");
        holder.await.expect("the holding thread finishes");

        wait_for("the reservation to be released", || {
            writer.shared.queued_bytes.load(Ordering::SeqCst) == 0
        })
        .await;
        let registered = {
            let mut lru = writer
                .shared
                .series_lru
                .lock()
                .expect("series lru mutex poisoned");
            lru.contains(&(
                Arc::from(""),
                Arc::from(LONG_NAME),
                Fingerprint::from_raw(7),
                floor_to_activity_bucket(1_000, BUCKET_MS),
                VALUE_TYPE_FLOAT,
            ))
        };
        assert!(
            registered,
            "the commit promoted the push's new series while the block was \
             still charged"
        );

        writer.shutdown(Duration::from_secs(5)).await;
    }

    /// The `SeriesLru` keys a committed block registers come from the block's
    /// own kind-2 rows: such a row holds the metric name, the fingerprint, the
    /// activity-bucket floor in `unix_milli` and the value type, which is the
    /// whole key. Deriving them is what keeps a block from retaining one owned
    /// key per new series beside its rows (issue #603 code review round 4,
    /// finding 2) — a push of 10,000 new series would otherwise hold 10,000 of
    /// them, charged for none.
    #[test]
    fn the_promotion_keys_are_derived_from_the_blocks_kind_2_rows() {
        let series = series_ref(7);
        let rows = vec![
            MetricLandingRow::float_sample(&std::sync::Arc::<str>::from(""), 5, &sample(7, 1_000)),
            MetricLandingRow::series(
                &std::sync::Arc::<str>::from(""),
                5,
                &series,
                3_600_000,
                VALUE_TYPE_FLOAT,
            ),
            MetricLandingRow::metadata(&std::sync::Arc::<str>::from(""), 5, &descriptor()),
            MetricLandingRow::series(
                &std::sync::Arc::<str>::from(""),
                5,
                &series,
                7_200_000,
                VALUE_TYPE_HISTOGRAM,
            ),
        ];

        let keys: Vec<SeriesKey> = promotion_keys(&rows).collect();

        let expected: Vec<SeriesKey> = vec![
            (
                Arc::from(""),
                Arc::from(LONG_NAME),
                Fingerprint::from_raw(7),
                3_600_000,
                VALUE_TYPE_FLOAT,
            ),
            (
                Arc::from(""),
                Arc::from(LONG_NAME),
                Fingerprint::from_raw(7),
                7_200_000,
                VALUE_TYPE_HISTOGRAM,
            ),
        ];
        assert_eq!(
            keys, expected,
            "one key per kind-2 row and none for any other kind, each carrying that \
             row's own bucket floor and value type"
        );
    }

    /// Issue #603 code review round 4, finding 2: what a push is charged must
    /// cover everything the queue holds for it, not its rows alone. This
    /// prices a sealed block by walking it — every field, and every `String`
    /// and `Vec` reached through one, **by capacity rather than by length**,
    /// since the capacity is what the allocator is holding.
    ///
    /// **Three shapes, because a block's charge and what it holds do not scale
    /// together.** A one-row push is where the per-block half bites: every row
    /// carries the whole block's fixed cost in one row's charge. A
    /// series-heavy push is where a per-series retained key does: 60
    /// registrations of a 56-byte metric name held one owned copy each, and
    /// the charge covered none of them. The descriptor-only shape is the
    /// suppressed push's branch, which reserves and queues on its own.
    ///
    /// Two of the walk's terms are stated rather than measured —
    /// [`CLAIM_FIRST_ALLOCATION_BYTES`] and [`WAITER_CHANNEL_BYTES`], both
    /// inside types whose fields are private to another module. Everything
    /// else is read off the block, and no figure here comes from the constant
    /// the charge is built with.
    #[tokio::test]
    async fn the_charge_covers_everything_a_queued_block_holds() {
        struct Shape {
            name: &'static str,
            samples: Vec<MetricPoint>,
            hist_samples: Vec<HistogramPoint>,
            series: Vec<SeriesRef>,
            descriptors: Vec<MetricMetadata>,
            exemplars: Vec<ExemplarPoint>,
        }

        let shapes = vec![
            Shape {
                name: "one sample",
                samples: vec![sample(1, 1_000)],
                hist_samples: Vec::new(),
                series: Vec::new(),
                descriptors: Vec::new(),
                exemplars: Vec::new(),
            },
            Shape {
                name: "one descriptor",
                samples: Vec::new(),
                hist_samples: Vec::new(),
                series: Vec::new(),
                descriptors: vec![descriptor()],
                exemplars: Vec::new(),
            },
            Shape {
                name: "sixty new series",
                samples: (0..60u128).map(|i| sample(i, 1_000)).collect(),
                hist_samples: vec![hist_sample(61, 1_000)],
                series: (0..60u128).map(series_ref).collect(),
                descriptors: vec![descriptor()],
                exemplars: Vec::new(),
            },
            // Issue #501: the exemplar rows' label buffers are held until the
            // block is encoded, so they are charged.
            Shape {
                name: "sixty exemplars",
                samples: vec![sample(1, 1_000)],
                hist_samples: Vec::new(),
                series: Vec::new(),
                descriptors: Vec::new(),
                exemplars: (0..60u128).map(|i| exemplar(i, 1_000)).collect(),
            },
        ];

        for shape in shapes {
            // The four expressions `admit_batch` prices a push with.
            let row_bytes: u64 = shape
                .samples
                .iter()
                .map(|s| MetricLandingRow::est_landing_bytes(MetricSampleRow::est_source_bytes(s)))
                .sum::<u64>()
                + shape
                    .hist_samples
                    .iter()
                    .map(|h| {
                        MetricLandingRow::est_landing_bytes(MetricHistSampleRow::est_source_bytes(
                            h,
                        ))
                    })
                    .sum::<u64>()
                + shape
                    .series
                    .iter()
                    .map(|s| {
                        MetricLandingRow::est_landing_bytes(MetricSeriesRow::est_source_bytes(s))
                    })
                    .sum::<u64>()
                + shape
                    .descriptors
                    .iter()
                    .map(|m| {
                        MetricLandingRow::est_landing_bytes(MetricMetadataRow::est_source_bytes(m))
                    })
                    .sum::<u64>()
                + shape
                    .exemplars
                    .iter()
                    .map(|e| {
                        MetricLandingRow::est_landing_bytes(
                            MetricLandingRow::exemplar_source_bytes(e),
                        )
                    })
                    .sum::<u64>();

            // The rows `admit_batch` materializes for it, in its order.
            let total_rows = shape.samples.len()
                + shape.hist_samples.len()
                + shape.exemplars.len()
                + shape.series.len()
                + shape.descriptors.len();
            let mut rows: Vec<MetricLandingRow> = Vec::with_capacity(total_rows);
            rows.extend(
                shape.samples.iter().map(|s| {
                    MetricLandingRow::float_sample(&std::sync::Arc::<str>::from(""), 5, s)
                }),
            );
            rows.extend(
                shape
                    .hist_samples
                    .iter()
                    .map(|h| MetricLandingRow::hist_sample(&std::sync::Arc::<str>::from(""), 5, h)),
            );
            rows.extend(
                shape
                    .exemplars
                    .iter()
                    .map(|e| MetricLandingRow::exemplar(&std::sync::Arc::<str>::from(""), 5, e)),
            );
            rows.extend(shape.series.iter().map(|series| {
                MetricLandingRow::series(
                    &std::sync::Arc::<str>::from(""),
                    5,
                    series,
                    3_600_000,
                    VALUE_TYPE_FLOAT,
                )
            }));
            rows.extend(
                shape
                    .descriptors
                    .iter()
                    .map(|m| MetricLandingRow::metadata(&std::sync::Arc::<str>::from(""), 5, m)),
            );
            assert_eq!(rows.len(), total_rows, "{}", shape.name);

            let (tx, _rx) = oneshot::channel();
            let block = LandingBlock::seal(
                rows,
                landing_charge::<MetricLandingRow>(row_bytes),
                QuerySettings::landing_insert(
                    &mint_landing_token(&mut XorShift64::seeded()),
                    1_048_576,
                ),
                ClaimTicket::inert(),
                Some(tx),
                tokio::time::Instant::now(),
                None,
                false,
            );

            let held = held_bytes(&block);
            assert!(
                block.bytes >= held,
                "{}: the charge ({}) must cover the {held} bytes this block holds",
                shape.name,
                block.bytes
            );
        }
    }

    /// What one queued block holds, walked field by field. `bytes` and
    /// `admitted_at` are inline in the struct the first term prices; `rows`,
    /// `settings`, `claim` and `waiter` each own heap beyond their slots.
    fn held_bytes(block: &LandingBlock<MetricLandingRow>) -> u64 {
        // The block, and the queue slot the channel moves it into.
        let mut held = 2 * std::mem::size_of::<LandingBlock<MetricLandingRow>>() as u64;

        held += block.rows.capacity() as u64 * std::mem::size_of::<MetricLandingRow>() as u64;
        for row in &block.rows {
            held += (row.metric_name.capacity()
                + row.labels.capacity()
                + row.metric_type.capacity()
                + row.help.capacity()
                + row.unit.capacity()) as u64;
            held += (row.hist_pos_span_offsets.capacity() * std::mem::size_of::<i32>()
                + row.hist_pos_span_lengths.capacity() * std::mem::size_of::<u32>()
                + row.hist_pos_bucket_deltas.capacity() * std::mem::size_of::<i64>()
                + row.hist_neg_span_offsets.capacity() * std::mem::size_of::<i32>()
                + row.hist_neg_span_lengths.capacity() * std::mem::size_of::<u32>()
                + row.hist_neg_bucket_deltas.capacity() * std::mem::size_of::<i64>()
                + row.hist_custom_values.capacity() * std::mem::size_of::<f64>())
                as u64;
        }

        // By capacity, through the accessor: a `String` holds its capacity and
        // a `Vec` grows by doubling, so a figure over the entries' lengths
        // would understate the settings' retained allocation and this walk
        // would clear a charge that does not cover it (issue #603 code review
        // round 5, finding 4).
        held += block.settings.allocated_bytes();

        // Stated, not measured: see each constant.
        held += CLAIM_FIRST_ALLOCATION_BYTES;
        held += WAITER_CHANNEL_BYTES;
        held
    }

    fn label_set() -> LabelSet {
        LabelSet::from_normalized([
            ("job".to_string(), "checkout".to_string()),
            ("instance".to_string(), "10.0.0.7:9100".to_string()),
        ])
        .0
    }

    fn series_ref(fingerprint: u128) -> SeriesRef {
        SeriesRef {
            metric_name: Arc::from(LONG_NAME),
            fingerprint: Fingerprint::from_raw(fingerprint),
            labels: label_set(),
        }
    }

    fn sample(fingerprint: u128, unix_milli: i64) -> MetricPoint {
        MetricPoint {
            metric_name: Arc::from(LONG_NAME),
            fingerprint: Fingerprint::from_raw(fingerprint),
            unix_milli,
            value: 1.5,
        }
    }

    fn hist_sample(fingerprint: u128, unix_milli: i64) -> HistogramPoint {
        HistogramPoint {
            metric_name: Arc::from(LONG_NAME),
            fingerprint: Fingerprint::from_raw(fingerprint),
            unix_milli,
            histogram: pulsus_model::NativeHistogram {
                counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0,
                count: 1,
                sum: 5.0,
                positive_spans: vec![pulsus_model::Span {
                    offset: 1,
                    length: 1,
                }],
                negative_spans: vec![],
                positive_buckets: vec![1],
                negative_buckets: vec![],
                custom_values: vec![],
            },
        }
    }

    /// An exemplar on series `fingerprint` carrying one label whose value is
    /// 1,000 bytes long.
    fn exemplar(fingerprint: u128, unix_milli: i64) -> ExemplarPoint {
        ExemplarPoint {
            metric_name: Arc::from(LONG_NAME),
            fingerprint: Fingerprint::from_raw(fingerprint),
            unix_milli,
            value: 0.5,
            trace_id: [1; 16],
            span_id: [2; 8],
            labels: LabelSet::from_normalized([("user".to_string(), "u".repeat(1_000))]).0,
            histogram: false,
        }
    }

    fn descriptor() -> MetricMetadata {
        MetricMetadata {
            metric_name: Arc::from(LONG_NAME),
            metric_type: "histogram".to_string(),
            help: "the request duration".to_string(),
            unit: "seconds".to_string(),
            updated_ns: 7,
        }
    }

    /// [`crate::writer::log`]'s case of the same name, for the metric
    /// writer: B is refused between the sender's teardown and the
    /// boundary's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_metric_block_is_refused_between_the_senders_and_the_boundarys_teardown() {
        use crate::writer::teardown_probe::{
            ParkingInserter, assert_b_filed_never_sent, release_then_wait_for_b, spool_root,
        };
        let inserter = ParkingInserter::new();
        let root = spool_root("metric");
        let mut runtime = WriterRuntime::from_config(&pulsus_config::WriterConfig::default());
        runtime.spool_dir = root.clone();
        runtime.metrics_landing_inserters = 1;
        let writer = MetricWriter::with_landing_inserter_and_runtime(
            inserter.clone(),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        for fp in [7, 8] {
            writer
                .admit(
                    &tenant,
                    ParsedMetrics {
                        samples: vec![sample(fp, 1_000)],
                        series: vec![series_ref(fp)],
                        ..Default::default()
                    },
                    PushHeaders::default(),
                )
                .expect("the push is admitted");
            if fp == 7 {
                // A is in flight before B is queued.
                inserter
                    .entered
                    .acquire()
                    .await
                    .expect("the entered semaphore is never closed")
                    .forget();
            }
        }
        writer.shared.teardown_probe.set(release_then_wait_for_b(
            inserter.clone(),
            root.clone(),
            LANDING_TABLE,
        ));
        drop(writer);

        assert_b_filed_never_sent(&inserter, &root, LANDING_TABLE).await;
        std::fs::remove_dir_all(&root).ok();
    }
}
