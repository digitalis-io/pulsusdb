//! `WriterRuntime`: resolves `pulsus_config::WriterConfig` plus the
//! constants this issue's task-manager resolution documents in code rather
//! than as new `PULSUS_*` variables (retry budget, `StreamLru` capacity,
//! spool root) — see each constant's doc comment. Promote any of these to
//! a documented env var if a deployment needs to tune it; this crate's own
//! wiring (issue #9, "out of scope": env/mode wiring) is not the place to
//! add one speculatively.

use std::path::PathBuf;
use std::time::Duration;

use pulsus_config::WriterConfig;

use crate::writer::registration::STREAM_RESEND_INTERVAL;

/// Base delay for the landing workers' exponential-backoff-with-full-jitter
/// retry policy (`writer::table`'s hand-rolled xorshift jitter — no `rand`
/// dependency).
const RETRY_BASE_DELAY: Duration = Duration::from_millis(100);
/// Upper bound on any single retry delay, regardless of attempt count.
const RETRY_MAX_DELAY: Duration = Duration::from_secs(10);

/// Hand-rolled `StreamLru` capacity (task-manager resolution, issue #9:
/// "documented constants now"; promote to a `PULSUS_*` var if a deployment
/// needs to tune it). 1,000,000 `(fingerprint, month)` entries. Also reused
/// as-is for `MetricWriter`'s `SeriesLru` (issue #26 architect plan: "reuse
/// existing `LRU_CAPACITY` for the series LRU").
const LRU_CAPACITY: usize = 1_000_000;

/// Spool root, relative to the process working directory (task-manager
/// resolution, issue #9 — mirrors issue #8's `MAX_DECOMPRESSED_BYTES`
/// documented-constant precedent). Holds `poison/{table}/` and
/// `uncertain/{table}/` subdirectories, created on first use.
const SPOOL_DIR: &str = "./spool";

/// How long past `PULSUS_BATCH_MS` a claim may stay open before the
/// suppression index gives up on it and writes a tombstone (issue #494): the
/// bound on the insert the claim waits for. At the defaults a claim ages at
/// `120.2 s`.
///
/// This is `PULSUS_QUERY_TIMEOUT`'s documented default (`2m`,
/// docs/configuration.md §1) written as a constant rather than read from
/// the knob, because the writer's construction seam takes a
/// [`WriterConfig`] and that knob is not in it. Same documented-constant
/// precedent as [`LRU_CAPACITY`]; promote both together if a deployment
/// needs to tune it.
pub const CLAIM_INSERT_BOUND: Duration = Duration::from_secs(120);

/// The resolved set of tunables the three writers and their landing workers
/// read from — computed once at construction, never re-read from the
/// environment afterward.
#[derive(Debug, Clone)]
pub struct WriterRuntime {
    /// `PULSUS_BATCH_BYTES`: the per-push byte ceiling; a push above it is
    /// refused `413` whole.
    pub batch_bytes: u64,
    /// `PULSUS_BATCH_MS`: the cadence at which the suppression index ages an
    /// unsettled claim.
    pub batch_age: Duration,
    /// `PULSUS_INGEST_QUEUE_BYTES`: the per-writer bound on the bytes its
    /// queued and in-flight landing blocks hold (the backpressure gate).
    pub queue_bytes_limit: u64,
    pub retry_base_delay: Duration,
    pub retry_max_delay: Duration,
    /// A fixed seed for the metrics landing worker's retry-jitter generator.
    /// `None` in production — [`Self::from_config`] never sets it and no
    /// configuration key reaches it — so what ships is the clock-seeded
    /// full-jitter draw.
    ///
    /// The seam exists for the same reason [`Self::spool_dir`]'s does: a case
    /// that has to hold a block in the retry sleep cannot pin a delay drawn at
    /// random, and full jitter permits a zero delay — a legal draw that a case
    /// pinned to "exactly one retry" fails on.
    #[doc(hidden)]
    pub retry_jitter_seed: Option<u64>,
    pub lru_capacity: usize,
    /// How long the log writer's stream cache is kept before it is emptied
    /// whole: [`STREAM_RESEND_INTERVAL`] (issue #786). Read by `LogWriter`
    /// alone. A field rather than the constant read in place, so a live case
    /// can set seconds instead of waiting an hour.
    #[doc(hidden)]
    pub stream_resend_interval: Duration,
    /// The clock the log writer stamps each push's `received_ms` with: the
    /// system clock, in UTC epoch milliseconds. Read by `LogWriter` alone. A
    /// field rather than the clock read in place, so a live case can give two
    /// pushes the receive stamps it chose.
    #[doc(hidden)]
    pub log_receive_clock: fn() -> i64,
    pub spool_dir: PathBuf,
    /// `PULSUS_LOG_PATTERNS` (M7-C3, issue #171): the ingest-time log-pattern
    /// extraction kill-switch. `false` ⇒ zero extraction work and zero
    /// `log_patterns` appends; the read endpoint stays mounted and serves
    /// empty data.
    pub log_patterns: bool,
    /// `PULSUS_INGEST_DEDUP` (issue #494): retried-push suppression.
    /// `false` ⇒ no index is built at all and every push is admitted, which
    /// is the pre-#494 behaviour.
    pub ingest_dedup: bool,
    /// `PULSUS_INGEST_DEDUP_WINDOW`: how long a writer remembers an
    /// accepted push.
    pub ingest_dedup_window: Duration,
    /// `PULSUS_INGEST_DEDUP_MAX_BYTES`: the whole per-signal index's byte
    /// bound.
    pub ingest_dedup_max_bytes: u64,
    /// How long a claim may stay open before it becomes a tombstone —
    /// derived, not a knob (see [`CLAIM_INSERT_BOUND`]).
    pub claim_deadline: Duration,
    /// `PULSUS_METRICS_LANDING_RETRIES` (issue #603): resends of a failed
    /// metrics landing insert. [`Self::landing_budget`] is the wall-clock
    /// bound on the whole loop; whichever binds first ends it.
    pub metrics_landing_retries: u32,
    /// `PULSUS_METRICS_LANDING_INSERTERS` (issue #603): insert workers on
    /// the metrics landing queue, so the landing inserts in flight at once.
    pub metrics_landing_inserters: u32,
    /// `PULSUS_METRICS_LANDING_MAX_ROWS` (issue #603): the per-push landing
    /// row ceiling, and the value **both** row limits every landing insert
    /// pins carry (`max_insert_block_size` and `min_insert_block_size_rows`
    /// — `QuerySettings::landing_insert` owns the set and says why), so an
    /// admitted push is strictly under the count the server would end a
    /// block at.
    pub metrics_landing_max_rows: u64,
    /// The wall-clock bound on one metrics landing block: the queue wait,
    /// every attempt and every sleep, measured from the push's admission
    /// (issue #603). Derived rather than configured, from
    /// [`CLAIM_INSERT_BOUND`] — the shipped claim deadline
    /// (`batch_ms + CLAIM_INSERT_BOUND`) already reserves it, so the loop
    /// settles strictly before the claim could age into a tombstone. It is a
    /// field because the constant is private to this module and the loop
    /// that reads it lives in another.
    pub landing_budget: Duration,
    /// `PULSUS_LOG_LANDING_RETRIES` (issue #603): resends of a failed logs
    /// landing insert. [`Self::landing_budget`] is the wall-clock bound on the
    /// whole loop; whichever binds first ends it.
    pub log_landing_retries: u32,
    /// `PULSUS_LOG_LANDING_INSERTERS` (issue #603): insert workers on the logs
    /// landing queue, so the landing inserts in flight at once.
    pub log_landing_inserters: u32,
    /// `PULSUS_LOG_LANDING_MAX_ROWS` (issue #603): the per-push logs landing
    /// row ceiling, and the value **both** row limits every logs landing
    /// insert pins carry, so an admitted push is strictly under the count the
    /// server would end a block at.
    pub log_landing_max_rows: u64,
    /// `PULSUS_TRACE_LANDING_RETRIES` (issue #586): resends of a failed
    /// traces landing insert. [`Self::landing_budget`] is the wall-clock
    /// bound on the whole loop; whichever binds first ends it.
    pub trace_landing_retries: u32,
    /// `PULSUS_TRACE_LANDING_INSERTERS` (issue #586): insert workers on the
    /// traces landing queue, so the landing inserts in flight at once.
    pub trace_landing_inserters: u32,
    /// `PULSUS_TRACE_LANDING_MAX_ROWS` (issue #586): the per-push traces
    /// landing row ceiling, counted over **all four landed kinds**, and the
    /// value both row limits every traces landing insert pins carry, so an
    /// admitted push is strictly under the count the server would end a
    /// block at.
    pub trace_landing_max_rows: u64,
    /// `PULSUS_PROFILE_LANDING_RETRIES`: resends of a failed profiles
    /// landing insert. [`Self::landing_budget`] is the wall-clock bound on
    /// the whole loop; whichever binds first ends it.
    pub profile_landing_retries: u32,
    /// `PULSUS_PROFILE_LANDING_INSERTERS`: insert workers on the profiles
    /// landing queue, so the landing inserts in flight at once.
    pub profile_landing_inserters: u32,
    /// `PULSUS_PROFILE_LANDING_MAX_ROWS`: the per-push profiles landing row
    /// ceiling, counted over **all five landed kinds**, and the value both
    /// row limits every profiles landing insert pins carry.
    pub profile_landing_max_rows: u64,
    /// `PULSUS_LANDING_BATCH_MS` (issue #494 part 2): how long a landing
    /// worker keeps adding queued log or trace blocks to the batch it is
    /// forming, counted from its take of the batch's first block. Zero sends
    /// every block alone; metrics blocks are never batched.
    pub landing_batch: Duration,
    /// Test seam: a lapse before each attempt is authorized, bounded by the
    /// batch's deadline. Zero in production.
    #[cfg(test)]
    pub(crate) test_lapse: Duration,
    /// Test seam: a fixed backoff between attempts, in place of the jittered
    /// one, bounded by the batch's deadline.
    #[cfg(test)]
    pub(crate) test_backoff: Option<Duration>,
}

impl WriterRuntime {
    pub fn from_config(cfg: &WriterConfig) -> Self {
        WriterRuntime {
            batch_bytes: cfg.batch_bytes.0,
            batch_age: Duration::from_millis(cfg.batch_ms),
            queue_bytes_limit: cfg.ingest_queue_bytes.0,
            retry_base_delay: RETRY_BASE_DELAY,
            retry_max_delay: RETRY_MAX_DELAY,
            retry_jitter_seed: None,
            lru_capacity: LRU_CAPACITY,
            stream_resend_interval: STREAM_RESEND_INTERVAL,
            log_receive_clock: crate::writer::log::now_unix_millis,
            spool_dir: PathBuf::from(SPOOL_DIR),
            log_patterns: cfg.log_patterns,
            ingest_dedup: cfg.ingest_dedup,
            ingest_dedup_window: cfg.ingest_dedup_window.0,
            ingest_dedup_max_bytes: cfg.ingest_dedup_max_bytes.0,
            claim_deadline: Duration::from_millis(cfg.batch_ms) + CLAIM_INSERT_BOUND,
            metrics_landing_retries: cfg.metrics_landing_retries,
            metrics_landing_inserters: cfg.metrics_landing_inserters,
            metrics_landing_max_rows: cfg.metrics_landing_max_rows,
            landing_budget: CLAIM_INSERT_BOUND,
            log_landing_retries: cfg.log_landing_retries,
            log_landing_inserters: cfg.log_landing_inserters,
            log_landing_max_rows: cfg.log_landing_max_rows,
            trace_landing_retries: cfg.trace_landing_retries,
            trace_landing_inserters: cfg.trace_landing_inserters,
            trace_landing_max_rows: cfg.trace_landing_max_rows,
            profile_landing_retries: cfg.profile_landing_retries,
            profile_landing_inserters: cfg.profile_landing_inserters,
            profile_landing_max_rows: cfg.profile_landing_max_rows,
            landing_batch: Duration::from_millis(cfg.landing_batch_ms),
            #[cfg(test)]
            test_lapse: Duration::ZERO,
            #[cfg(test)]
            test_backoff: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_config_maps_batch_ms_to_a_duration() {
        let cfg = WriterConfig {
            batch_ms: 250,
            ..Default::default()
        };
        let runtime = WriterRuntime::from_config(&cfg);
        assert_eq!(runtime.batch_age, Duration::from_millis(250));
    }

    #[test]
    fn from_config_carries_the_configured_byte_limits() {
        let cfg = WriterConfig::default();
        let runtime = WriterRuntime::from_config(&cfg);
        assert_eq!(runtime.batch_bytes, cfg.batch_bytes.0);
        assert_eq!(runtime.queue_bytes_limit, cfg.ingest_queue_bytes.0);
    }

    /// Issue #494: the claim deadline is `PULSUS_BATCH_MS` plus the bound on
    /// the insert the claim waits for — `120.2 s` at the defaults.
    #[test]
    fn claim_deadline_is_the_flush_trigger_plus_the_insert_bound() {
        let runtime = WriterRuntime::from_config(&WriterConfig::default());
        assert_eq!(runtime.claim_deadline, Duration::from_millis(120_200));
        let slow = WriterConfig {
            batch_ms: 5_000,
            ..Default::default()
        };
        assert_eq!(
            WriterRuntime::from_config(&slow).claim_deadline,
            Duration::from_secs(125)
        );
    }

    /// Issue #494: a claim must never outlive the window that decides
    /// whether a retry is still suppressible, or an open claim would age
    /// into a tombstone only after the entry it belongs to was already
    /// forgotten. At the smallest accepted window the deadline is longer,
    /// which is why the index treats whichever comes first as the end of
    /// the claim — the window sweep runs before the age sweep in `tick`.
    #[test]
    fn the_accepted_window_range_brackets_the_derived_deadline() {
        let runtime = WriterRuntime::from_config(&WriterConfig::default());
        assert!(runtime.claim_deadline < runtime.ingest_dedup_window);
        assert_eq!(runtime.ingest_dedup_window, Duration::from_secs(300));
        assert_eq!(runtime.ingest_dedup_max_bytes, 16 * 1024 * 1024);
        assert!(runtime.ingest_dedup);
    }

    /// The jitter seed is a test seam and nothing configures it: what ships
    /// draws its retry delays from the clock-seeded generator.
    #[test]
    fn from_config_leaves_the_retry_jitter_seed_unset() {
        assert_eq!(
            WriterRuntime::from_config(&WriterConfig::default()).retry_jitter_seed,
            None
        );
    }

    #[test]
    fn from_config_carries_the_log_patterns_kill_switch_both_states() {
        // Default ON (M7-C3, issue #171).
        assert!(WriterRuntime::from_config(&WriterConfig::default()).log_patterns);
        let off = WriterConfig {
            log_patterns: false,
            ..Default::default()
        };
        assert!(!WriterRuntime::from_config(&off).log_patterns);
    }
}
