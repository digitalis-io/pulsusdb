//! `MetricWriter` tests: one push is one insert of one block into
//! `metric_landing` (issue #603), the block's contents and its per-kind
//! columns, the two per-push ceilings, the insert loop's endings and the
//! wall-clock budget that bounds it, and the activity-bucket registration
//! LRU. All against a mock `BlockInserter` — no real ClickHouse (see
//! `tests/live_metric_writer.rs` for the `PULSUS_TEST_CLICKHOUSE=1`-gated
//! live counterparts).
//!
//! **Nothing here reads a target table.** The four derived metric tables are
//! maintained by materialized view; what this file pins is the block the
//! writer hands over.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pulsus_clickhouse::{ChError, ChRow, QuerySettings};
use pulsus_config::{ByteSize, WriterConfig};
use pulsus_model::{ACTIVITY_BUCKET_MS, Fingerprint, LabelSet, NativeHistogram, Span};
use pulsus_write::writer::{
    BlockInserter, LANDING_ROW_SLOT_BYTES, MetricLandingRow, MetricWriter, MetricWriterTables,
    WriterRuntime, landing_block_overhead_bytes,
};
use pulsus_write::{
    AdmitRefusal, ExemplarPoint, HistogramPoint, MetricMetadata, MetricPoint, MetricSink,
    ParsedMetrics, PushHeaders, SeriesRef, push_too_large_message,
};
use tokio::time::Instant;

const BUCKET_MS: i64 = ACTIVITY_BUCKET_MS;
const LANDING: &str = "metric_landing";

// -- the mock inserter ------------------------------------------------

/// What one insert call does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Ok,
    /// A non-retryable error: provably not committed.
    Poison,
    /// A pre-send retryable error.
    Retryable,
    /// `ChError::InsertUncertain`: the fate is unknown.
    Uncertain,
    /// Never returns.
    Hang,
    /// Parks until the test releases one permit, then returns `Ok`.
    Gate,
}

/// One scripted call: how long it takes before it acts, then what it does.
#[derive(Clone, Copy, Debug)]
struct Step {
    delay: Duration,
    act: Act,
}

impl Step {
    fn now(act: Act) -> Self {
        Step {
            delay: Duration::ZERO,
            act,
        }
    }

    fn after(delay: Duration, act: Act) -> Self {
        Step { delay, act }
    }
}

/// A scriptable mock [`BlockInserter`]: the script is consumed front to back
/// and its **last step repeats** for every later call, so a one-step script
/// is a constant behaviour. Records every call's table, rows and settings.
struct MockInserter {
    script: Vec<Step>,
    /// Whether a call's table, rows and settings are kept. A case pushing
    /// millions of rows past this mock would otherwise hold a JSON copy of
    /// every one; it still counts its calls.
    record: bool,
    calls: AtomicUsize,
    rows: Mutex<Vec<Vec<serde_json::Value>>>,
    settings: Mutex<Vec<Vec<(String, String)>>>,
    tables: Mutex<Vec<String>>,
    gate: Arc<tokio::sync::Semaphore>,
    /// An owned empty settings set, so [`BlockInserter::insert`] can
    /// delegate to `insert_with` without handing it a temporary.
    empty: QuerySettings,
}

impl MockInserter {
    fn new(script: Vec<Step>) -> Arc<Self> {
        Self::built(script, true)
    }

    fn always(act: Act) -> Arc<Self> {
        Self::new(vec![Step::now(act)])
    }

    /// [`Self::always`], keeping no copy of what it was handed.
    fn always_unrecorded(act: Act) -> Arc<Self> {
        Self::built(vec![Step::now(act)], false)
    }

    fn built(script: Vec<Step>, record: bool) -> Arc<Self> {
        Arc::new(MockInserter {
            script,
            record,
            calls: AtomicUsize::new(0),
            rows: Mutex::new(Vec::new()),
            settings: Mutex::new(Vec::new()),
            tables: Mutex::new(Vec::new()),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            empty: QuerySettings::new(),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// One call's rows, by call index.
    fn rows_of(&self, call: usize) -> Vec<serde_json::Value> {
        self.rows
            .lock()
            .expect("mock mutex poisoned")
            .get(call)
            .cloned()
            .unwrap_or_else(|| panic!("no insert call at index {call}"))
    }

    fn settings_of(&self, call: usize) -> Vec<(String, String)> {
        self.settings
            .lock()
            .expect("mock mutex poisoned")
            .get(call)
            .cloned()
            .unwrap_or_else(|| panic!("no insert call at index {call}"))
    }

    fn tables(&self) -> Vec<String> {
        self.tables.lock().expect("mock mutex poisoned").clone()
    }

    fn release_one(&self) {
        self.gate.add_permits(1);
    }
}

impl<R: ChRow> BlockInserter<R> for MockInserter {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [R],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.insert_with(table, rows, &self.empty)
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [R],
        extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.record {
            self.tables
                .lock()
                .expect("mock mutex poisoned")
                .push(table.to_string());
            self.rows.lock().expect("mock mutex poisoned").push(
                rows.iter()
                    .map(|r| serde_json::to_value(r).unwrap_or(serde_json::Value::Null))
                    .collect(),
            );
            self.settings.lock().expect("mock mutex poisoned").push(
                extra
                    .entries()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            );
        }
        let step = *self
            .script
            .get(call)
            .or_else(|| self.script.last())
            .expect("a script has at least one step");
        let gate = self.gate.clone();
        Box::pin(async move {
            if !step.delay.is_zero() {
                tokio::time::sleep(step.delay).await;
            }
            match step.act {
                Act::Ok => Ok(()),
                Act::Poison => Err(ChError::Decode("mock poison".to_string())),
                Act::Retryable => Err(ChError::Timeout("mock pre-send retryable".to_string())),
                Act::Uncertain => Err(ChError::InsertUncertain("mock uncertain".to_string())),
                Act::Hang => std::future::pending::<Result<(), ChError>>().await,
                Act::Gate => {
                    gate.acquire()
                        .await
                        .expect("the gate semaphore is never closed")
                        .forget();
                    Ok(())
                }
            }
        })
    }
}

// -- writer construction ----------------------------------------------

/// A spool root of this test's own, so a spool assertion sees only this
/// test's files and nothing lands in the process working directory.
fn spool_root(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "pulsus-metric-writer-{name}-{}-{}",
        std::process::id(),
        unique()
    ));
    std::fs::create_dir_all(&dir).expect("create the spool root");
    dir
}

fn unique() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

/// `WriterConfig::default()` with the landing batch window off, so a case
/// about one block's own insert keeps meaning one push per insert (issue #913
/// part 3a batches metrics pushes).
fn unbatched() -> WriterConfig {
    WriterConfig {
        landing_batch_ms: 0,
        ..WriterConfig::default()
    }
}

fn runtime_at(cfg: &WriterConfig, spool: &Path) -> WriterRuntime {
    let mut runtime = WriterRuntime::from_config(cfg);
    runtime.spool_dir = spool.to_path_buf();
    runtime
}

fn writer_at(runtime: WriterRuntime, inserter: Arc<MockInserter>) -> MetricWriter {
    MetricWriter::with_landing_inserter_and_runtime(
        inserter,
        runtime,
        BUCKET_MS,
        MetricWriterTables::metrics_default(),
    )
}

/// A writer over `cfg` whose spool is `spool`.
fn writer_with(cfg: &WriterConfig, spool: &Path, inserter: Arc<MockInserter>) -> MetricWriter {
    writer_at(runtime_at(cfg, spool), inserter)
}

/// Every spool record this run wrote under `kind`, parsed.
fn spool_records(root: &Path, kind: &str) -> Vec<serde_json::Value> {
    let dir = root.join(kind).join(LANDING);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let text = std::fs::read_to_string(&path).expect("read a spool file");
        out.push(serde_json::from_str(&text).expect("a spool file is JSON"));
    }
    out
}

/// Waits until `done` holds, up to a bounded number of turns, so a test can
/// let the insert workers make progress.
///
/// It yields rather than sleeping: every case that calls it runs on a paused
/// or a single-threaded clock, where a sleep would either advance the paused
/// clock — changing what the case measures — or wait in real time for a
/// worker that only runs when this task yields.
async fn settle_until(mut done: impl FnMut() -> bool) {
    for _ in 0..1024 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
}

// -- fixtures ---------------------------------------------------------

/// A series whose only wire label was `__name__`, which the parsers remove,
/// so its label set is empty and its canonical JSON is `{}`.
fn bare_series(metric_name: &str, fingerprint: u128) -> SeriesRef {
    let (labels, _) = LabelSet::from_normalized(Vec::<(String, String)>::new());
    SeriesRef {
        metric_name: Arc::from(metric_name),
        fingerprint: Fingerprint::from_raw(fingerprint),
        labels,
    }
}

fn series_ref(metric_name: &str, fingerprint: u128) -> SeriesRef {
    let (labels, _) = LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]);
    SeriesRef {
        metric_name: Arc::from(metric_name),
        fingerprint: Fingerprint::from_raw(fingerprint),
        labels,
    }
}

/// One float sample plus, if `new_series` is set, its `SeriesRef` — a real
/// request's first point for a series the writer has never registered.
fn batch_for(
    metric_name: &str,
    fingerprint: u128,
    unix_milli: i64,
    new_series: bool,
) -> ParsedMetrics {
    let mut out = ParsedMetrics {
        samples: vec![MetricPoint {
            metric_name: Arc::from(metric_name),
            fingerprint: Fingerprint::from_raw(fingerprint),
            unix_milli,
            value: 1.0,
        }],
        ..Default::default()
    };
    if new_series {
        out.series.push(series_ref(metric_name, fingerprint));
    }
    out
}

/// A one-span, one-bucket histogram with no custom bounds: the smallest
/// valid native histogram, and the one the byte figures below are computed
/// from.
fn one_bucket_hist(sum: f64) -> NativeHistogram {
    NativeHistogram {
        counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: 0,
        count: 1,
        sum,
        positive_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        negative_spans: vec![],
        positive_buckets: vec![1],
        negative_buckets: vec![],
        custom_values: vec![],
    }
}

/// **Five landing rows.** The mixed push every byte figure in this file is
/// derived from: 1 float sample and 1 one-bucket histogram sample on one
/// unregistered series `m` whose label set is empty, both in one activity
/// bucket, plus a `gauge` descriptor with empty help and unit.
///
/// Each landing row's **owned buffers** are priced by the target row it
/// becomes:
///
/// | kind | rows | buffer bytes each |
/// |---|---|---|
/// | 0 | 1 | 33 = 1 name + 16 fingerprint + 8 unix_milli + 8 value |
/// | 1 | 1 | 75 = 1 + 16 + 8 + 1 schema + 8 zero_threshold + 8 zero_count + 8 count + 8 sum + 1 hint + 1×(4+4) span + 1×8 delta |
/// | 2 | 2 | 28 = 1 + 2 labels (`{}`) + 16 + 8 + 1 value_type |
/// | 3 | 1 | 14 = 1 name + 5 `gauge` + 0 help + 0 unit + 8 updated_ns |
///
/// 33 + 75 + 28 + 28 + 14 = 178 bytes of buffers. The queue also holds each
/// row itself, which is the union of all four kinds' columns
/// (`LANDING_ROW_SLOT_BYTES`), and the block those rows are sealed into
/// (`landing_block_overhead_bytes`). Since issue #494 part 1b the descriptor
/// is a block of its own, so the push is charged those 178 plus five rows'
/// slots plus two blocks' ([`mixed_push_block_charges`]) — see
/// `a_landing_row_is_charged_the_row_the_queue_holds` and
/// `the_charge_covers_everything_a_queued_block_holds`.
const MIXED_PUSH_ROWS: u64 = 5;
const MIXED_PUSH_BUFFER_BYTES: u64 = 178;

fn mixed_push(unix_milli: i64, updated_ns: i64, with_descriptor: bool) -> ParsedMetrics {
    let mut out = ParsedMetrics {
        samples: vec![MetricPoint {
            metric_name: Arc::from("m"),
            fingerprint: Fingerprint::from_raw(1),
            unix_milli,
            value: 1.0,
        }],
        hist_samples: vec![HistogramPoint {
            metric_name: Arc::from("m"),
            fingerprint: Fingerprint::from_raw(1),
            unix_milli,
            histogram: one_bucket_hist(5.0),
        }],
        series: vec![bare_series("m", 1)],
        ..Default::default()
    };
    if with_descriptor {
        out.metadata.push(MetricMetadata {
            metric_name: Arc::from("m"),
            metric_type: "gauge".to_string(),
            help: String::new(),
            unit: String::new(),
            updated_ns,
        });
    }
    out
}

fn kinds(rows: &[serde_json::Value]) -> Vec<u64> {
    let mut out: Vec<u64> = rows
        .iter()
        .map(|r| r["kind"].as_u64().expect("every row carries a kind"))
        .collect();
    out.sort_unstable();
    out
}

fn rows_of_kind(rows: &[serde_json::Value], kind: u64) -> Vec<&serde_json::Value> {
    rows.iter()
        .filter(|r| r["kind"].as_u64() == Some(kind))
        .collect()
}

fn token_of(settings: &[(String, String)]) -> String {
    settings
        .iter()
        .find(|(k, _)| k == "insert_deduplication_token")
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

fn epoch_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// -- the cross-crate bucket-floor identity ----------------------------

/// The activity bucket is fixed at one hour (issue #623): the activity
/// table's hour mask has one bit per hour, so the writer registers a series
/// once per hour and the reader's window is exact to the hour. The writer
/// is handed this constant (`serve.rs`); nothing configures it.
#[test]
fn the_activity_bucket_is_one_hour() {
    assert_eq!(ACTIVITY_BUCKET_MS, 3_600_000);
}

// -- one push, one block ----------------------------------------------

/// A push of 2 float samples and 1 histogram sample on one unregistered
/// series in one activity bucket is **exactly one** insert of 5 rows into
/// `metric_landing`: 2 kind-0, 1 kind-1 and 2 kind-2 (the series registers
/// at both value types), every row carrying one `received_ms` taken inside
/// the push.
///
/// Then an empty push makes no block and no insert at all and is answered a
/// success.
#[tokio::test]
async fn one_push_is_one_insert_into_the_landing_table() {
    let cfg = WriterConfig::default();
    let root = spool_root("one-push");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let batch = ParsedMetrics {
        samples: vec![
            MetricPoint {
                metric_name: Arc::from("m"),
                fingerprint: Fingerprint::from_raw(1),
                unix_milli: 1_000,
                value: 1.0,
            },
            MetricPoint {
                metric_name: Arc::from("m"),
                fingerprint: Fingerprint::from_raw(1),
                unix_milli: 1_001,
                value: 2.0,
            },
        ],
        hist_samples: vec![HistogramPoint {
            metric_name: Arc::from("m"),
            fingerprint: Fingerprint::from_raw(1),
            unix_milli: 1_002,
            histogram: one_bucket_hist(5.0),
        }],
        series: vec![series_ref("m", 1)],
        ..Default::default()
    };

    let t0 = epoch_millis();
    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("the landing insert settles")
        .expect("it commits");
    let t1 = epoch_millis();

    assert_eq!(inserter.call_count(), 1, "one push is one insert");
    assert_eq!(inserter.tables(), vec![LANDING.to_string()]);
    let rows = inserter.rows_of(0);
    assert_eq!(rows.len(), 5, "2 kind-0 + 1 kind-1 + 2 kind-2");
    assert_eq!(kinds(&rows), vec![0, 0, 1, 2, 2]);
    let stamps: Vec<i64> = rows
        .iter()
        .map(|r| {
            r["received_ms"]
                .as_i64()
                .expect("an epoch-millisecond stamp")
        })
        .collect();
    assert!(
        stamps.windows(2).all(|w| w[0] == w[1]),
        "every row of a push carries the SAME stamp, so the block lies in one \
         partition: {stamps:?}"
    );
    assert!(
        stamps[0] >= t0 && stamps[0] <= t1,
        "the stamp is epoch milliseconds taken inside the push: {} not in [{t0}, {t1}]",
        stamps[0]
    );

    // A valid push with no rows of any kind: no block, no insert, a success.
    let before = writer.metrics().dedup.rollbacks_total;
    let wait = writer
        .admit_flush(
            &no_tenant(),
            ParsedMetrics::default(),
            PushHeaders::default(),
        )
        .expect("an empty push is admitted");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("it settles at admission")
        .expect("an empty push is a success");
    assert_eq!(inserter.call_count(), 1, "an empty push inserts nothing");
    assert_eq!(writer.metrics().dedup.rollbacks_total, before);
    assert_eq!(writer.metrics().queue_bytes, 0);

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// An insert never carries two pushes: two pushes differing in `unix_milli`
/// give two calls, each carrying its own push's rows and its own token —
/// the tokens differ because the contents differ (issue #494 part 1b).
#[tokio::test]
async fn two_pushes_are_two_inserts() {
    let cfg = WriterConfig {
        metrics_landing_inserters: 2,
        ..Default::default()
    };
    let root = spool_root("two-pushes");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    for unix_milli in [1_000, 1_001] {
        let wait = writer
            .admit_flush(
                &no_tenant(),
                batch_for("m", 1, unix_milli, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("settles")
            .expect("commits");
    }

    assert_eq!(inserter.call_count(), 2);
    for (call, unix_milli) in [(0usize, 1_000i64), (1, 1_001)] {
        let rows = inserter.rows_of(call);
        let samples = rows_of_kind(&rows, 0);
        assert_eq!(samples.len(), 1, "one push's rows only, call {call}");
        assert_eq!(samples[0]["unix_milli"].as_i64(), Some(unix_milli));
    }
    assert_ne!(
        token_of(&inserter.settings_of(0)),
        token_of(&inserter.settings_of(1)),
        "two sealed blocks never share a deduplication token: the second would be \
         dropped as a resend of the first"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// The token is minted per sealed block and repeated byte-identically on
/// every resend, with the rows and the whole settings set identical too —
/// that is what makes a resend of a block the server may already have
/// accepted store nothing twice.
#[tokio::test]
async fn a_token_is_minted_per_sealed_block_and_repeated_on_resend() {
    let cfg = WriterConfig {
        metrics_landing_retries: 2,
        ..Default::default()
    };
    let root = spool_root("token-resend");
    let inserter = MockInserter::always(Act::Uncertain);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let answer = tokio::time::timeout(Duration::from_secs(30), wait)
        .await
        .expect("settles");
    assert!(answer.is_err(), "an uncertain block never answers success");

    assert_eq!(inserter.call_count(), 3, "one attempt plus two resends");
    let first = inserter.settings_of(0);
    for call in 1..3 {
        assert_eq!(
            inserter.settings_of(call),
            first,
            "every resend carries the identical settings, token included"
        );
        assert_eq!(
            inserter.rows_of(call),
            inserter.rows_of(0),
            "every resend carries the identical rows"
        );
    }
    assert!(
        !token_of(&first).is_empty(),
        "a landing insert carries a deduplication token: {first:?}"
    );
    assert_eq!(
        first
            .iter()
            .find(|(k, _)| k == "max_insert_block_size")
            .map(|(_, v)| v.as_str()),
        Some("1048576"),
        "the block-size ceiling admission refused against is pinned on the insert: {first:?}"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A fate classified from the **last** outcome rather than carried would file
/// both of these as provably-not-committed although an earlier attempt may
/// have committed. Each run's first attempt is uncertain, so both must end in
/// `uncertain/` whatever came after.
#[tokio::test(start_paused = true)]
async fn the_fate_never_walks_back_from_uncertain() {
    for (name, script, attempts) in [
        (
            "then-poison",
            vec![Step::now(Act::Uncertain), Step::now(Act::Poison)],
            2usize,
        ),
        (
            "then-retryable",
            vec![Step::now(Act::Uncertain), Step::now(Act::Retryable)],
            3,
        ),
    ] {
        let cfg = WriterConfig {
            metrics_landing_retries: 2,
            ..Default::default()
        };
        let root = spool_root(name);
        let inserter = MockInserter::new(script);
        let writer = writer_with(&cfg, &root, inserter.clone());

        let wait = writer
            .admit_flush(
                &no_tenant(),
                batch_for("m", 1, 1_000, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
        let answer = tokio::time::timeout(Duration::from_secs(600), wait)
            .await
            .expect("settles");
        let err = answer.expect_err("never a success").to_string();

        assert_eq!(inserter.call_count(), attempts, "{name}: attempts");
        assert_eq!(
            spool_records(&root, "uncertain").len(),
            1,
            "{name}: the block is filed uncertain, because an attempt may have committed"
        );
        assert!(
            spool_records(&root, "poison").is_empty(),
            "{name}: nothing may claim this block was provably not stored"
        );
        assert!(
            err.contains("commit fate is unknown"),
            "{name}: the caller is told unknown, never not-stored: {err}"
        );

        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    }
}

/// The endings of the insert loop, one run each: how many attempts, which
/// spool directory, what the caller is told, and whether the series LRU was
/// promoted. A second loop or a wrong retry class changes one of them.
#[tokio::test(start_paused = true)]
async fn the_insert_loop_endings() {
    struct Run {
        name: &'static str,
        retries: u32,
        script: Vec<Step>,
        attempts: usize,
        uncertain: usize,
        poison: usize,
        ok: bool,
    }

    let runs = vec![
        Run {
            name: "a-no-retries-uncertain",
            retries: 0,
            script: vec![Step::now(Act::Uncertain)],
            attempts: 1,
            uncertain: 1,
            poison: 0,
            ok: false,
        },
        Run {
            name: "b-uncertain-every-time",
            retries: 2,
            script: vec![Step::now(Act::Uncertain)],
            attempts: 3,
            uncertain: 1,
            poison: 0,
            ok: false,
        },
        Run {
            name: "c-retryable-then-ok",
            retries: 2,
            script: vec![Step::now(Act::Retryable), Step::now(Act::Ok)],
            attempts: 2,
            uncertain: 0,
            poison: 0,
            ok: true,
        },
        Run {
            name: "d-non-retryable",
            retries: 2,
            script: vec![Step::now(Act::Poison)],
            attempts: 1,
            uncertain: 0,
            poison: 1,
            ok: false,
        },
        Run {
            name: "e-retryable-every-time",
            retries: 2,
            script: vec![Step::now(Act::Retryable)],
            attempts: 3,
            uncertain: 0,
            poison: 1,
            ok: false,
        },
        Run {
            name: "j-uncertain-then-ok",
            retries: 2,
            script: vec![Step::now(Act::Uncertain), Step::now(Act::Ok)],
            attempts: 2,
            uncertain: 0,
            poison: 0,
            ok: true,
        },
    ];

    for run in runs {
        let cfg = WriterConfig {
            metrics_landing_retries: run.retries,
            ..Default::default()
        };
        let root = spool_root(run.name);
        let inserter = MockInserter::new(run.script.clone());
        let writer = writer_with(&cfg, &root, inserter.clone());

        let wait = writer
            .admit_flush(
                &no_tenant(),
                batch_for("m", 1, 1_000, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
        let answer = tokio::time::timeout(Duration::from_secs(600), wait)
            .await
            .unwrap_or_else(|_| panic!("{}: the loop settles", run.name));

        assert_eq!(
            inserter.call_count(),
            run.attempts,
            "{}: attempts",
            run.name
        );
        assert_eq!(
            spool_records(&root, "uncertain").len(),
            run.uncertain,
            "{}: uncertain records",
            run.name
        );
        assert_eq!(
            spool_records(&root, "poison").len(),
            run.poison,
            "{}: poison records",
            run.name
        );
        assert_eq!(answer.is_ok(), run.ok, "{}: the caller's answer", run.name);
        let snap = writer.metrics();
        assert_eq!(
            snap.spool_uncertain_total, run.uncertain as u64,
            "{}",
            run.name
        );
        assert_eq!(snap.spool_poison_total, run.poison as u64, "{}", run.name);
        assert_eq!(
            snap.queue_bytes, 0,
            "{}: every ending releases the push's bytes",
            run.name
        );

        // The series LRU is promoted only by a commit, so an uncommitted
        // block's series key emits its kind-2 row again next push.
        let before = inserter.call_count();
        let wait = writer
            .admit_flush(
                &no_tenant(),
                batch_for("m", 1, 1_500, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
        let _ = tokio::time::timeout(Duration::from_secs(600), wait)
            .await
            .unwrap_or_else(|_| panic!("{}: the second push settles", run.name));
        let registrations = rows_of_kind(&inserter.rows_of(before), 2).len();
        let expected = usize::from(!run.ok);
        assert_eq!(
            registrations, expected,
            "{}: the LRU is promoted iff the block committed",
            run.name
        );

        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    }
}

/// The landing budget bounds the whole loop — the queue wait, every attempt
/// and every sleep — and it is measured from the push's admission.
///
/// A budget measured per attempt fails this: the fourth attempt would get a
/// full 30 s, a fifth would start, and the answer would come after 120 s.
#[tokio::test(start_paused = true)]
async fn the_landing_budget_bounds_the_loop() {
    let cfg = WriterConfig {
        metrics_landing_retries: 10,
        ..Default::default()
    };
    let root = spool_root("budget-bounds");
    // A retryable pre-send error returned 30 s into every attempt: three
    // attempts and their sleeps reach 90 s plus at most 0.7 s of jitter (the
    // shipped backoff caps the first three resends at 100, 200 and 400 ms),
    // so the fourth attempt's own timeout is what ends the block.
    let inserter = MockInserter::new(vec![Step::after(Duration::from_secs(30), Act::Retryable)]);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let started = Instant::now();
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let answer = wait.await;
    let elapsed = started.elapsed();

    assert_eq!(
        inserter.call_count(),
        4,
        "exactly four attempts fit inside the budget"
    );
    assert_eq!(
        elapsed,
        Duration::from_secs(120),
        "the waiter resolves at the budget, not after it"
    );
    assert_eq!(spool_records(&root, "uncertain").len(), 1);
    assert!(spool_records(&root, "poison").is_empty());
    let err = answer.expect_err("never a success").to_string();
    assert!(err.contains("commit fate is unknown"), "{err}");

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A retryable failure arriving just before expiry must not sleep past the
/// budget: the remainder is recomputed **after** the attempt, so the sleep is
/// the lesser of the backoff and what is left.
///
/// The budget is 1 s, the attempt returns a retryable failure 990 ms in, and
/// the backoff is drawn from `[0, 10 s]` — the shipped full-jitter policy, so
/// the draw itself is not a figure a test can fix. **What is fixed is where
/// the block settles: exactly at the budget, for every draw.** With the
/// remainder recomputed, either the sleep is capped at the 10 ms left and the
/// check at the top of the loop settles the block at 1.000 s, or the sleep is
/// shorter and the next attempt's own timeout is the remainder and ends it at
/// 1.000 s. A loop that sleeps its backoff instead settles at 990 ms plus the
/// draw, which is 1.000 s for one value out of 10,001.
#[tokio::test(start_paused = true)]
async fn a_retry_sleep_never_carries_a_block_past_the_budget() {
    let cfg = WriterConfig {
        metrics_landing_retries: 5,
        ..Default::default()
    };
    let root = spool_root("retry-sleep");
    let mut runtime = runtime_at(&cfg, &root);
    runtime.landing_budget = Duration::from_secs(1);
    runtime.retry_base_delay = Duration::from_secs(10);
    runtime.retry_max_delay = Duration::from_secs(10);
    let inserter = MockInserter::new(vec![Step::after(
        Duration::from_millis(990),
        Act::Retryable,
    )]);
    let writer = writer_at(runtime, inserter.clone());

    let started = Instant::now();
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let answer = wait.await;
    let elapsed = started.elapsed();

    assert_eq!(
        elapsed,
        Duration::from_secs(1),
        "the block settles AT the budget, whatever the jitter draw was"
    );
    assert!(
        inserter.call_count() <= 2,
        "a 1 s budget admits at most two 990 ms attempts, got {}",
        inserter.call_count()
    );
    assert_eq!(
        spool_records(&root, "poison").len() + spool_records(&root, "uncertain").len(),
        1,
        "one block, one spool record"
    );
    assert!(answer.is_err());

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// The budget expiring inside an attempt ends the block without a further
/// attempt, and reports the fate as unknown: the timeout encloses the
/// connection checkout and the health ping as well as the send, so it cannot
/// tell which of the three it interrupted, and over-reporting is the
/// direction a claim has to err in.
#[tokio::test(start_paused = true)]
async fn the_budget_expiring_inside_an_attempt_reports_an_unknown_fate() {
    let cfg = WriterConfig {
        metrics_landing_retries: 9,
        ..Default::default()
    };
    let root = spool_root("budget-in-attempt");
    let inserter = MockInserter::new(vec![Step::now(Act::Uncertain), Step::now(Act::Hang)]);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let answer = wait.await;

    assert_eq!(
        inserter.call_count(),
        2,
        "no attempt starts once the budget is spent"
    );
    assert_eq!(spool_records(&root, "uncertain").len(), 1);
    assert!(spool_records(&root, "poison").is_empty());
    assert!(answer.is_err());

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// Issue #603 code review round 4, finding 1: a block in the retry sleep when
/// the drain deadline passes settles by that deadline and starts no further
/// attempt.
///
/// Two things have to hold for that, and each run here would fail on a
/// different one. The sleep must be bounded by the announced deadline, or it
/// runs on to its own draw and the drain waits for it. And an attempt must not
/// be created once the deadline has passed: a timeout polls its inner future
/// before its own timer, so a zero-length bound around a fresh attempt starts
/// an insert. `DrainWatch` owns both.
///
/// **The jitter is seeded, so each run draws the same delays**
/// (`WriterRuntime::retry_jitter_seed`, the values pinned by
/// `a_seeded_jitter_draw_is_the_same_every_run`). Full jitter draws from
/// `[0, 10 s]` with zero included, and a case pinned to a delay it happened to
/// draw fails on the zero one (issue #603 code review round 5, finding 5) — so
/// one run here is seeded to draw exactly that zero first delay, and it takes
/// its second attempt before the deadline rather than its first.
///
/// The fate the attempts left is what settles: a retryable pre-send failure is
/// provably not sent, and an uncertain attempt keeps its own message.
#[tokio::test(start_paused = true)]
async fn a_retry_sleep_never_starts_an_attempt_after_the_drain_deadline() {
    for (name, act, dir, message, seed, retries) in [
        (
            "retryable",
            Act::Retryable,
            "poison",
            "the writer shut down before the block was sent",
            1u64,
            1usize,
        ),
        (
            "uncertain",
            Act::Uncertain,
            "uncertain",
            "mock uncertain",
            1,
            1,
        ),
        // The permitted zero first delay: the block is not held by the first
        // sleep at all, takes its second attempt, and is held by the second
        // sleep. Two attempts and two retries, both before the deadline.
        (
            "a zero first delay",
            Act::Retryable,
            "poison",
            "the writer shut down before the block was sent",
            10_658,
            2,
        ),
    ] {
        let cfg = WriterConfig {
            metrics_landing_retries: 5,
            metrics_landing_inserters: 1,
            ..unbatched()
        };
        let root = spool_root(&format!("drain-in-sleep-{name}"));
        let mut runtime = runtime_at(&cfg, &root);
        runtime.retry_base_delay = Duration::from_secs(10);
        runtime.retry_max_delay = Duration::from_secs(10);
        runtime.retry_jitter_seed = Some(seed);
        // No suppression index, so the insert worker's own sleep is the only
        // timer on this runtime: nothing else can advance the paused clock
        // while the case measures what the drain costs.
        runtime.ingest_dedup = false;
        let inserter = MockInserter::always(act);
        let writer = Arc::new(writer_at(runtime, inserter.clone()));

        let wait = writer
            .admit_flush(
                &no_tenant(),
                batch_for("m", 1, 1_000, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
        settle_until(|| writer.metrics().landing.retries_total as usize >= retries).await;
        // The counter is bumped immediately before the sleep; the yields let
        // the worker reach it.
        settle_until(|| false).await;
        assert_eq!(
            writer.metrics().landing.retries_total as usize,
            retries,
            "{name}: the case needs a block held in the retry sleep after \
             exactly {retries} of them"
        );
        let attempts = inserter.call_count();
        assert_eq!(
            attempts, retries,
            "{name}: one attempt per retry so far, and no more"
        );

        let started = Instant::now();
        let shutdown = {
            let writer = writer.clone();
            tokio::spawn(async move { writer.shutdown(Duration::ZERO).await })
        };
        let answer = wait.await;
        shutdown.await.expect("shutdown completes");
        let elapsed = started.elapsed();

        assert_eq!(
            inserter.call_count(),
            attempts,
            "{name}: no insert attempt starts once the drain deadline has passed"
        );
        assert_eq!(
            elapsed,
            Duration::ZERO,
            "{name}: the block settles AT the deadline, which has already passed; a \
             sleep the deadline does not bound carries the drain to its own draw"
        );
        let records = spool_records(&root, dir);
        assert_eq!(records.len(), 1, "{name}: one block, filed under {dir}/");
        assert_eq!(
            records[0]["error"].as_str(),
            Some(message),
            "{name}: the ending settles with the fate the attempts left"
        );
        let err = answer.expect_err("never a success").to_string();
        assert!(
            err.contains("shutting down"),
            "{name}: the caller is told the writer is shutting down: {err}"
        );
        assert_eq!(
            writer.metrics().queue_bytes,
            0,
            "{name}: the ending released the push's bytes"
        );

        std::fs::remove_dir_all(&root).ok();
    }
}

/// The two shutdown endings are separate fates: a block abandoned mid-attempt
/// may have committed and is filed `uncertain/`; a block that was never sent
/// is filed `poison/`. Both callers are told the writer is shutting down.
///
/// Spooling nothing at the shutdown deadline — the shipped flush task's
/// behaviour — would lose the push's only copy.
#[tokio::test(start_paused = true)]
async fn shutdown_files_an_inflight_block_and_a_queued_block_differently() {
    let cfg = WriterConfig {
        metrics_landing_retries: 0,
        metrics_landing_inserters: 1,
        ..unbatched()
    };
    let root = spool_root("shutdown-two");
    let inserter = MockInserter::always(Act::Hang);
    let writer = Arc::new(writer_with(&cfg, &root, inserter.clone()));

    let a = writer
        .admit_flush(
            &no_tenant(),
            batch_for("a", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    settle_until(|| inserter.call_count() == 1).await;
    assert_eq!(inserter.call_count(), 1, "A is in flight");
    let b = writer
        .admit_flush(
            &no_tenant(),
            batch_for("b", 2, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");

    let shutdown = {
        let writer = writer.clone();
        tokio::spawn(async move { writer.shutdown(Duration::ZERO).await })
    };
    let a_answer = a.await;
    let b_answer = b.await;
    shutdown.await.expect("shutdown completes");

    assert_eq!(inserter.call_count(), 1, "B is never sent");
    let uncertain = spool_records(&root, "uncertain");
    let poison = spool_records(&root, "poison");
    assert_eq!(uncertain.len(), 1, "the in-flight block may have committed");
    assert_eq!(
        uncertain[0]["error"].as_str(),
        Some("the writer shut down with an attempt in flight")
    );
    assert_eq!(poison.len(), 1, "the queued block provably did not");
    assert_eq!(
        poison[0]["error"].as_str(),
        Some("the writer shut down before the block was sent")
    );
    for (name, answer) in [("A", a_answer), ("B", b_answer)] {
        let err = answer.expect_err("never a success").to_string();
        assert!(
            err.contains("shutting down"),
            "{name} is answered the shutdown error: {err}"
        );
    }
    assert_eq!(writer.metrics().queue_bytes, 0);
    std::fs::remove_dir_all(&root).ok();
}

/// A push that passed the shutting-down check and then found the queue closed
/// is settled by the admitting task, through the same ending a still-queued
/// block gets: its bytes are released, its claim is reported
/// provably-not-committed, the block is spooled, and its caller is answered
/// the shutdown error rather than left waiting for a worker that has gone.
#[tokio::test]
async fn a_block_sent_after_the_queue_closed_is_settled_by_the_admitting_task() {
    let cfg = WriterConfig {
        metrics_landing_inserters: 1,
        ..Default::default()
    };
    let root = spool_root("send-after-close");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    // Drive the drain to completion: every worker has closed the queue and
    // returned, so nothing can take a block off it any more. Clearing the
    // flag is what puts admission back past its own refusal, which is the
    // only way into this race from outside.
    writer.shutdown(Duration::from_millis(10)).await;
    writer.reopen_admission_for_test();

    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("admission accepts: the flag is clear");
    let answer = tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("the admitting task settles it rather than leaving the caller waiting");
    let err = answer.expect_err("never a success").to_string();
    assert!(err.contains("shutting down"), "{err}");
    assert_eq!(inserter.call_count(), 0, "nothing was ever sent");
    let poison = spool_records(&root, "poison");
    assert_eq!(poison.len(), 1);
    assert_eq!(
        poison[0]["error"].as_str(),
        Some("the writer shut down before the block was sent")
    );
    assert_eq!(writer.metrics().queue_bytes, 0, "the bytes were released");
    assert_eq!(writer.metrics().spool_poison_total, 1);

    // The claim was reported provably-not-committed, so it was released: the
    // identical body sent again is admitted rather than suppressed.
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let _ = tokio::time::timeout(Duration::from_secs(5), wait).await;
    assert_eq!(
        writer.metrics().dedup.duplicate_pushes_total,
        0,
        "a settled-not-committed claim never suppresses the retry of an unstored push"
    );

    std::fs::remove_dir_all(&root).ok();
}

/// What one push in [`the_drain_accounts_for_every_push_it_admitted`] carries:
/// descriptors whose help text is [`RACE_HELP_BYTES`] long.
///
/// **Bulk the writer must copy, and nothing else.** A push is charged, refused
/// and materialized by this text and by no per-series work, so a pusher spends
/// its time between admission's look at the gate and its hand-off to the queue
/// — which is the stretch the drain has to be raced against — and the block's
/// spool copy, if the drain files one, is a write of the same bulk.
const RACE_DESCRIPTORS: usize = 8;
/// One descriptor's help text. Eight of these are inside `PULSUS_BATCH_BYTES`
/// at its default of 16 MiB.
const RACE_HELP_BYTES: usize = 512 * 1024;

/// Built once per pusher and re-stamped per push rather than built each time,
/// so the copying a pusher does inside admission is not swamped by the copying
/// it does to prepare one.
fn wide_template() -> ParsedMetrics {
    let help = "h".repeat(RACE_HELP_BYTES);
    ParsedMetrics {
        metadata: (0..RACE_DESCRIPTORS)
            .map(|i| MetricMetadata {
                metric_name: Arc::from(format!("m{i}").as_str()),
                metric_type: "counter".to_string(),
                help: help.clone(),
                unit: "s".to_string(),
                updated_ns: 1,
            })
            .collect(),
        ..Default::default()
    }
}

/// [`wide_template`] with its descriptors' versions and units moved on, so no
/// two pushes are the same body and every push's descriptors differ from the
/// ones last sent — an unchanged descriptor is not sent again (issue #623),
/// and a push with nothing to send makes no block.
fn restamped(template: &ParsedMetrics, push: u128) -> ParsedMetrics {
    let mut batch = template.clone();
    for descriptor in &mut batch.metadata {
        descriptor.updated_ns = push as i64;
        descriptor.unit = push.to_string();
    }
    batch
}

/// A push the drain raced is either refused or accounted for: the instant
/// `shutdown` returns, not one byte of any admitted push is still reserved.
///
/// Issue #603 code review round 5, finding 3. Admission and the drain are
/// raced naturally here — no seam reaches inside either — across several
/// threads, because on one thread admission cannot be interleaved with
/// anything: its body never awaits. What makes the assertion exact rather
/// than probable is that `queue_bytes` is reserved inside admission and
/// released by whichever ending settles the block, so a non-zero reading the
/// moment the drain returns means either a push was still being admitted or a
/// block was still settling.
///
/// **The pushes are wide on purpose** ([`RACE_HELP_BYTES`]): a one-sample push
/// spends well under a microsecond between admission's look at the gate and its
/// hand-off to the queue, which is a window a drain would have to hit exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_drain_accounts_for_every_push_it_admitted() {
    // A pusher stops at its first refusal, which is how it learns the drain
    // has begun; the cap is only there so nothing runs forever.
    const PUSHERS: u128 = 8;
    const CAP: u128 = 400;
    // Far above the time a loaded machine takes to schedule eight pushers.
    const PUSHERS_START_DEADLINE: Duration = Duration::from_secs(30);

    let cfg = WriterConfig {
        // One worker per pusher, so a block's send does not wait behind
        // another block's insert and the queue is empty when the drain begins.
        metrics_landing_inserters: PUSHERS as u32,
        // No suppression index: every push here is its own body, and a claim
        // would add a settle path this case is not about.
        ingest_dedup: false,
        ..Default::default()
    };
    let root = spool_root("drain-accounting");
    let inserter = MockInserter::always_unrecorded(Act::Ok);
    let writer = Arc::new(writer_with(&cfg, &root, inserter.clone()));

    let accepted = Arc::new(AtomicUsize::new(0));
    let refused = Arc::new(AtomicUsize::new(0));
    let answered = Arc::new(AtomicUsize::new(0));
    // How many pushers have made their first admission. The drain begins only
    // once every pusher has, so it always races pushers that are mid-stream,
    // however slowly a loaded machine schedules them.
    let (pushing_tx, mut pushing_rx) = tokio::sync::watch::channel(0u128);

    let mut pushers = Vec::new();
    for p in 0..PUSHERS {
        let writer = writer.clone();
        let accepted = accepted.clone();
        let refused = refused.clone();
        let answered = answered.clone();
        let pushing_tx = pushing_tx.clone();
        pushers.push(tokio::spawn(async move {
            let template = wide_template();
            // Staggered, so the pushers are spread over the phases of one
            // admission rather than stepping through it in lockstep.
            tokio::time::sleep(Duration::from_micros(120 * p as u64)).await;
            for i in 0..CAP {
                let admission = writer.admit_flush(
                    &no_tenant(),
                    restamped(&template, p * CAP + i + 1),
                    PushHeaders::default(),
                );
                if i == 0 {
                    pushing_tx.send_modify(|n| *n += 1);
                }
                match admission {
                    Ok(wait) => {
                        accepted.fetch_add(1, Ordering::SeqCst);
                        // Every admitted push is answered — `Ok` or an error.
                        // A settlement the drain abandoned would drop the
                        // waiter instead, which `join_generations` turns into
                        // a panic in a debug build.
                        let _ = wait.await;
                        answered.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(_refusal) => {
                        refused.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    // The reading that matters is taken inside the drain's own task, the
    // instant it returns.
    let drain = {
        let writer = writer.clone();
        tokio::spawn(async move {
            // Bounded, so a pusher that fails before it signals fails the
            // test instead of leaving the drain waiting for ever: the test
            // itself holds a sender, so the channel never closes.
            tokio::time::timeout(
                PUSHERS_START_DEADLINE,
                pushing_rx.wait_for(|n| *n == PUSHERS),
            )
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "not every pusher made its first admission within \
                     {PUSHERS_START_DEADLINE:?}: one failed or is stuck"
                )
            })
            .expect("the test holds a sender");
            writer.shutdown(Duration::from_secs(5)).await;
            writer.metrics().queue_bytes
        })
    };

    let queued_at_return = drain.await.expect("the drain completes");
    for pusher in pushers {
        pusher.await.expect("a pusher completes");
    }

    assert_eq!(
        queued_at_return, 0,
        "the drain returned with bytes still reserved: a push it admitted had \
         not settled"
    );
    let accepted = accepted.load(Ordering::SeqCst);
    let refused = refused.load(Ordering::SeqCst);
    assert!(accepted > 0, "the case needs pushes the drain raced");
    assert!(
        refused > 0,
        "and pushes arriving after it began, which are refused"
    );
    assert_eq!(
        answered.load(Ordering::SeqCst),
        accepted,
        "every admitted push was answered rather than left waiting"
    );
    let metrics = writer.metrics();
    assert_eq!(
        metrics.landing.flushes_total + metrics.spool_poison_total + metrics.spool_uncertain_total,
        accepted as u64,
        "each admitted push ends exactly once: committed, or spooled by the drain"
    );
    assert_eq!(metrics.queue_bytes, 0);

    std::fs::remove_dir_all(&root).ok();
}

// -- the two per-push ceilings ----------------------------------------

/// A valid push with no rows of any kind makes no block, so it is charged for
/// none: it is answered a success at every accepted value of both byte limits
/// (issue #603 code review round 5, finding 1).
///
/// The smallest either accepts is one byte (`pulsus_config::validate`'s
/// `positive_bytes`), and one block's fixed overhead is larger than that on its
/// own — so a charge taken before the no-row decision refuses an empty push
/// `413` at the per-push ceiling and `429` at the queue allowance.
#[tokio::test]
async fn an_empty_push_is_a_success_at_the_smallest_accepted_byte_limits() {
    // The case only bites while one block's own overhead exceeds the smallest
    // accepted limit.
    assert!(landing_block_overhead_bytes::<MetricLandingRow>() > 1);
    for (name, cfg) in [
        (
            "one-byte per-push ceiling",
            WriterConfig {
                batch_bytes: ByteSize(1),
                ..Default::default()
            },
        ),
        (
            "one-byte queue allowance",
            WriterConfig {
                ingest_queue_bytes: ByteSize(1),
                ..Default::default()
            },
        ),
    ] {
        let root = spool_root("empty-push-limits");
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_with(&cfg, &root, inserter.clone());

        let wait = writer
            .admit_flush(
                &no_tenant(),
                ParsedMetrics::default(),
                PushHeaders::default(),
            )
            .unwrap_or_else(|e| panic!("{name}: an empty push is admitted: {e:?}"));
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .unwrap_or_else(|_| panic!("{name}: it settles at admission"))
            .unwrap_or_else(|e| panic!("{name}: an empty push is a success: {e}"));
        writer
            .admit(
                &no_tenant(),
                ParsedMetrics::default(),
                PushHeaders::default(),
            )
            .unwrap_or_else(|e| panic!("{name}: and so is the async-mode one: {e:?}"));

        assert_eq!(inserter.call_count(), 0, "{name}: nothing is inserted");
        assert_eq!(writer.metrics().queue_bytes, 0, "{name}: nothing reserved");
        assert_eq!(
            writer.metrics().backpressure_total,
            0,
            "{name}: the queue allowance was never even consulted"
        );
        assert!(
            spool_records(&root, "poison").is_empty(),
            "{name}: nothing was spooled"
        );

        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    }
}

/// A push that does not fit one block is refused **whole**, naming its own
/// size and both limits, with nothing stored, no bytes reserved and the claim
/// rolled back — so the client's retry of an unstored push is stored rather
/// than answered with the refused push's outcome.
#[tokio::test]
async fn a_push_at_a_ceiling_is_refused_whole() {
    let root = spool_root("ceiling");

    // The push makes two blocks, its content and its descriptor (issue #494
    // part 1b), and the byte ceiling is over both.
    let two_blocks = {
        let (content, descriptor) = mixed_push_block_charges(0);
        content + descriptor
    };
    // The row ceiling. A row count over kind-0 only would be 1, under any
    // ceiling, and the push would be admitted.
    let cfg = WriterConfig {
        metrics_landing_max_rows: MIXED_PUSH_ROWS,
        ..Default::default()
    };
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());
    let before = writer.metrics().dedup.rollbacks_total;
    let err = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, true),
            PushHeaders::default(),
        )
        .expect_err("a push at the row ceiling is refused");
    assert_eq!(
        err,
        AdmitRefusal::PushTooLarge {
            rows: MIXED_PUSH_ROWS,
            row_limit: MIXED_PUSH_ROWS,
            bytes: two_blocks,
            byte_limit: 16 * 1024 * 1024,
        }
    );
    assert_eq!(inserter.call_count(), 0, "a refusal stores nothing");
    assert_eq!(
        writer.metrics().dedup.rollbacks_total,
        before + 1,
        "the claim is rolled back, not left standing"
    );
    assert_eq!(writer.metrics().queue_bytes, 0, "no bytes stay reserved");

    // An immediately following identical push is refused the same way rather
    // than suppressed as a repeat.
    let again = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, true),
            PushHeaders::default(),
        )
        .expect_err("still refused");
    assert_eq!(again, err);
    assert_eq!(writer.metrics().dedup.duplicate_pushes_total, 0);

    // The same push without its descriptor is 4 rows, under the ceiling, and
    // is inserted once.
    let wait = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, false),
            PushHeaders::default(),
        )
        .expect("4 rows fit");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    assert_eq!(inserter.call_count(), 1);
    writer.shutdown(Duration::from_secs(2)).await;

    // The byte ceiling, at the push's own estimate and one below it. A byte
    // total omitting any one of the four estimators lands under the limit and is
    // admitted where it must be refused.
    for (limit, refused) in [(two_blocks, false), (two_blocks - 1, true)] {
        let cfg = WriterConfig {
            batch_bytes: ByteSize(limit),
            ..Default::default()
        };
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_with(&cfg, &root, inserter.clone());
        let before = writer.metrics().dedup.rollbacks_total;
        let result = writer.admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, true),
            PushHeaders::default(),
        );
        if refused {
            let err = result.expect_err("refused at one byte under the estimate");
            assert_eq!(
                err,
                AdmitRefusal::PushTooLarge {
                    rows: MIXED_PUSH_ROWS,
                    row_limit: 1_048_576,
                    bytes: two_blocks,
                    byte_limit: limit,
                }
            );
            assert_eq!(writer.metrics().dedup.rollbacks_total, before + 1);
            assert_eq!(writer.metrics().queue_bytes, 0);
            assert_eq!(inserter.call_count(), 0);
        } else {
            let wait = result.expect("byte equality is admitted, not refused");
            tokio::time::timeout(Duration::from_secs(5), wait)
                .await
                .expect("settles")
                .expect("commits");
            wait_for(|| inserter.call_count() == 2).await;
            assert_eq!(inserter.call_count(), 2, "its two blocks");
        }
        writer.shutdown(Duration::from_secs(2)).await;
    }

    std::fs::remove_dir_all(&root).ok();
}

/// The exemplar W5 adds to the mixed push: on `m`/1 at 1,000 ms, no ids, no
/// labels. Its kind-4 row owns 59 bytes of buffers: 1 name + 16 fingerprint
/// + 8 unix_milli + 8 value + 16 trace id + 8 span id + 2 labels (`{}`).
fn bare_exemplar(unix_milli: i64) -> ExemplarPoint {
    let (labels, _) = LabelSet::from_normalized(Vec::<(String, String)>::new());
    ExemplarPoint {
        metric_name: Arc::from("m"),
        fingerprint: Fingerprint::from_raw(1),
        unix_milli,
        value: 0.5,
        trace_id: [0; 16],
        span_id: [0; 8],
        labels,
        histogram: false,
    }
}

/// **W5 (issue #501): an exemplar is a landing row, so it counts toward both
/// push ceilings.** The mixed push without its descriptor is 4 rows and 164
/// bytes of buffers; one exemplar makes it 5 rows and 164 + 59.
#[tokio::test]
async fn an_exemplar_counts_toward_both_push_ceilings() {
    const EX_ROWS: u64 = 5;
    let ex_bytes: u64 = 164
        + 59
        + EX_ROWS * LANDING_ROW_SLOT_BYTES
        + landing_block_overhead_bytes::<MetricLandingRow>();
    let root = spool_root("exemplar-ceiling");
    let push = || {
        let mut batch = mixed_push(1_000, 1, false);
        batch.exemplars.push(bare_exemplar(1_000));
        batch
    };

    let cfg = WriterConfig {
        metrics_landing_max_rows: EX_ROWS,
        ..Default::default()
    };
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());
    let err = writer
        .admit_flush(&no_tenant(), push(), PushHeaders::default())
        .expect_err("five rows at a five-row ceiling are refused");
    assert_eq!(
        err,
        AdmitRefusal::PushTooLarge {
            rows: EX_ROWS,
            row_limit: EX_ROWS,
            bytes: ex_bytes,
            byte_limit: 16 * 1024 * 1024,
        }
    );
    assert_eq!(inserter.call_count(), 0);
    writer.shutdown(Duration::from_secs(2)).await;

    for (limit, refused) in [(ex_bytes, false), (ex_bytes - 1, true)] {
        let cfg = WriterConfig {
            batch_bytes: ByteSize(limit),
            ..Default::default()
        };
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_with(&cfg, &root, inserter.clone());
        let result = writer.admit_flush(&no_tenant(), push(), PushHeaders::default());
        if refused {
            assert_eq!(
                result.expect_err("refused one byte under the estimate"),
                AdmitRefusal::PushTooLarge {
                    rows: EX_ROWS,
                    row_limit: 1_048_576,
                    bytes: ex_bytes,
                    byte_limit: limit,
                }
            );
            assert_eq!(inserter.call_count(), 0);
        } else {
            let wait = result.expect("byte equality is admitted");
            tokio::time::timeout(Duration::from_secs(5), wait)
                .await
                .expect("settles")
                .expect("commits");
            assert_eq!(inserter.call_count(), 1);
            assert_eq!(kinds(&inserter.rows_of(0)), vec![0, 1, 2, 2, 4]);
        }
        writer.shutdown(Duration::from_secs(2)).await;
    }
    std::fs::remove_dir_all(&root).ok();
}

/// **W7 (issue #501): an exemplar registers its series in its own activity
/// bucket.** A sample just after a bucket boundary and an exemplar just
/// before it: two kind-2 rows, one per bucket. A third exemplar, attached
/// to a native-histogram series, registers that series as one.
#[tokio::test]
async fn an_exemplar_registers_its_series_in_its_own_bucket() {
    let cfg = WriterConfig::default();
    let root = spool_root("exemplar-bucket");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());
    let b = 10 * BUCKET_MS;
    let mut batch = batch_for("m", 1, b + 1, true);
    batch.exemplars.push(bare_exemplar(b - 1));
    batch.exemplars.push(ExemplarPoint {
        histogram: true,
        ..bare_exemplar(b + 1)
    });
    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    let rows = inserter.rows_of(0);
    let mut registered: Vec<(i64, u64)> = rows_of_kind(&rows, 2)
        .iter()
        .map(|r| {
            (
                r["unix_milli"].as_i64().expect("a bucket"),
                r["value_type"].as_u64().expect("a value type"),
            )
        })
        .collect();
    registered.sort_unstable();
    assert_eq!(registered, vec![(b - BUCKET_MS, 0), (b, 0), (b, 1)]);
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// Issue #603 code review, finding 3: the figure the queue reserves and the
/// refusal names must cover the rows the **queue** holds. A landing row is
/// held as a whole `MetricLandingRow` from admission until its block is
/// encoded, so a charge over the target rows' buffers alone leaves
/// `PULSUS_INGEST_QUEUE_BYTES` bounding less than is buffered, by one row's
/// slots per row.
#[tokio::test]
async fn the_queue_charge_covers_the_landing_rows_it_holds() {
    let root = spool_root("queue-charge");
    // The push is two blocks, its content and its descriptor (issue #494 part
    // 1b): each is charged its own rows and one block's overhead.
    let two_blocks = {
        let (content, descriptor) = mixed_push_block_charges(0);
        content + descriptor
    };
    // One byte under the push's own charge, so the refusal reports it.
    let cfg = WriterConfig {
        batch_bytes: ByteSize(two_blocks - 1),
        ..Default::default()
    };
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());
    let err = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, true),
            PushHeaders::default(),
        )
        .err();
    assert!(err.is_some(), "refused one byte under its own charge");
    let Some(err) = err else { unreachable!() };
    let AdmitRefusal::PushTooLarge { rows, bytes, .. } = err else {
        panic!("expected PushTooLarge, got {err:?}");
    };
    assert_eq!(rows, MIXED_PUSH_ROWS);
    let held = rows * std::mem::size_of::<MetricLandingRow>() as u64;
    assert!(
        bytes >= held,
        "the charge ({bytes}) must cover the {rows} landing rows the queue \
         holds ({held} bytes of slots), not only the target rows' buffers"
    );
    assert_eq!(
        bytes,
        MIXED_PUSH_BUFFER_BYTES + held + 2 * landing_block_overhead_bytes::<MetricLandingRow>(),
        "the charge is the buffers, the rows that hold them, and the two blocks they \
         are sealed into"
    );

    // The held figure is also what a successful push releases, so the two
    // halves of the accounting cannot drift apart.
    let cfg = WriterConfig::default();
    let writer = writer_with(&cfg, &root, inserter.clone());
    let wait = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, true),
            PushHeaders::default(),
        )
        .expect("the default ceiling has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    assert_eq!(writer.metrics().landing.bytes_total, two_blocks);
    assert_eq!(writer.metrics().queue_bytes, 0);
    writer.shutdown(Duration::from_secs(2)).await;

    std::fs::remove_dir_all(&root).ok();
}

/// The metric name the case below pushes. Plain: only its label values
/// escape.
const ESCAPING_METRIC: &str = "http_requests_total";

/// A series whose label values carry every class of JSON escaping: a quote and
/// a backslash, a newline, and a run of 30 control characters with no shorthand
/// — six bytes each once encoded, where the raw value counts one.
fn escaping_series(fingerprint: u128) -> SeriesRef {
    let (labels, _) = LabelSet::from_normalized([
        ("path".to_string(), "/a\"b\\c\nd".to_string()),
        ("note".to_string(), "\u{1}".repeat(30)),
    ]);
    SeriesRef {
        metric_name: Arc::from(ESCAPING_METRIC),
        fingerprint: Fingerprint::from_raw(fingerprint),
        labels,
    }
}

/// **A push whose every point was rejected is the same answer, and it still
/// counts what it rejected.** It reaches the writer with no rows of any kind
/// and a non-zero `rejected`, so it makes no block and is charged for none —
/// but the parser's own tally must still land, or a caller sending nothing but
/// bad points sees `pulsus_metric_rejected_total` stay at zero while its
/// samples are dropped.
///
/// The empty-push case above sends `ParsedMetrics::default()`, where zero
/// rejected and zero counted are the same number and nothing distinguishes
/// counting from not counting.
#[tokio::test]
async fn a_push_whose_points_were_all_rejected_succeeds_and_counts_them() {
    let root = spool_root("all-rejected");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&WriterConfig::default(), &root, inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            ParsedMetrics {
                rejected: 3,
                collisions: 2,
                ..Default::default()
            },
            PushHeaders::default(),
        )
        .expect("a push with nothing storable in it is still admitted");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("it settles at admission, with no block to wait for")
        .expect("a push with no storable rows is a success");

    assert_eq!(inserter.call_count(), 0, "no block, so no insert");
    assert_eq!(writer.metrics().queue_bytes, 0, "and nothing reserved");
    let metrics = writer.metrics();
    assert_eq!(
        metrics.rejected_total, 3,
        "the parser's rejected points are counted for a push that stores nothing"
    );
    assert_eq!(metrics.collisions_total, 2, "and so are its collisions");
    assert_eq!(
        metrics.landing.flushes_total, 0,
        "nothing was flushed: there was no block"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// Issue #603 code review round 3, finding 2: the charge must cover the
/// **encoded** labels the queued row holds, not the raw label bytes. The
/// kind-2 row the queue holds owns `labels` as canonical JSON, and JSON
/// escaping expands a quote or a backslash to two bytes and a control
/// character with no shorthand to six, so a charge taken from the raw lengths
/// bounds less memory than is buffered.
///
/// The ceiling is one byte, so the push is refused and the refusal reports
/// the charge the queue would have taken.
#[tokio::test]
async fn the_queue_charge_covers_the_escaped_labels_it_holds() {
    let root = spool_root("escaped-labels");
    let cfg = WriterConfig {
        batch_bytes: ByteSize(1),
        ..Default::default()
    };
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());
    let series = escaping_series(11);
    let push = ParsedMetrics {
        samples: vec![MetricPoint {
            metric_name: Arc::from(ESCAPING_METRIC),
            fingerprint: Fingerprint::from_raw(11),
            unix_milli: 1_000,
            value: 1.0,
        }],
        series: vec![series.clone()],
        ..Default::default()
    };

    let err = writer
        .admit_flush(&no_tenant(), push, PushHeaders::default())
        .expect_err("one byte of ceiling refuses every push");
    let AdmitRefusal::PushTooLarge { rows, bytes, .. } = err else {
        panic!("expected PushTooLarge, got {err:?}");
    };
    assert_eq!(rows, 2, "one kind-0 sample row and one kind-2 series row");

    // A lower bound on what the queue holds for this push: the two rows'
    // slots, the metric name each row owns, and the canonical JSON the kind-2
    // row owns. Only `labels` is read off the row below, and it does not
    // depend on the bucket, so any bucket argument gives the same string.
    let held = rows * LANDING_ROW_SLOT_BYTES
        + 2 * ESCAPING_METRIC.len() as u64
        + MetricLandingRow::series(&std::sync::Arc::<str>::from(""), 0, &series, 0, 0)
            .labels
            .len() as u64;
    assert!(
        bytes >= held,
        "the charge ({bytes}) must cover the {held} bytes the queue holds, \
         which includes the escaped labels the row owns"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// Issue #603 code review, finding 4: a failed block's queue reservation must
/// stay charged until its spool copy has been **written**. The rows are what
/// that write reads, so releasing first lets a new admission take the
/// allowance while they are still live — the bound would then permit more than
/// it names, by the size of whatever is being spooled. What the write holds on
/// top of the rows is bounded, and `spool_stream_alloc.rs` is where that is
/// measured.
///
/// The seam is tokio's blocking pool: `tokio::fs` runs on it, this runtime has
/// exactly one blocking thread, and the case holds that thread while it reads
/// the reservation. Deterministic, with no sleeping and no wall-clock
/// dependency.
#[test]
fn a_failed_blocks_reservation_is_held_until_its_spool_copy_is_written() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .expect("build a runtime with one blocking thread");

    runtime.block_on(async {
        let root = spool_root("spool-reservation");
        let cfg = WriterConfig::default();
        let inserter = MockInserter::always(Act::Poison);
        let writer = writer_with(&cfg, &root, inserter.clone());

        // Occupy the single blocking thread, so the settling worker's first
        // `tokio::fs` call queues behind it rather than running.
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (occupied_tx, occupied_rx) = std::sync::mpsc::channel::<()>();
        let held = tokio::task::spawn_blocking(move || {
            occupied_tx.send(()).expect("the case is still waiting");
            release_rx.recv().expect("the case releases the thread");
        });
        occupied_rx
            .recv()
            .expect("the blocking thread is now occupied");

        let wait = writer
            .admit_flush(
                &no_tenant(),
                mixed_push(1_000, 1, false),
                PushHeaders::default(),
            )
            .expect("queue has room");
        // The worker reaches its ending and then parks on the spool write.
        settle_until(|| inserter.call_count() == 1).await;
        settle_until(|| false).await;
        assert_eq!(
            writer.metrics().queue_bytes,
            mixed_push_block_charges(0).0,
            "the reservation must still be charged while the spool copy is \
             being built and written"
        );
        assert_eq!(
            spool_records(&root, "poison").len(),
            0,
            "nothing is written yet, which is what makes the charge above the \
             ordering claim"
        );

        release_tx.send(()).expect("the held task is still parked");
        held.await.expect("the held task finishes");
        let answer = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("settles")
            .expect_err("never a success");
        assert!(answer.to_string().contains("poison"), "{answer}");
        assert_eq!(spool_records(&root, "poison").len(), 1);
        assert_eq!(
            writer.metrics().queue_bytes,
            0,
            "released once, after the write"
        );

        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    });
}

/// Issue #603 code review, finding 5: the exact push-size decision must be
/// complete before a suppressed push can queue anything. A suppressed push
/// takes the descriptor-only branch and enqueues its metadata rows, and today
/// that branch is reached before either ceiling is evaluated — so a push that
/// does not fit one block stores part of itself whenever it races a copy of
/// itself, which is precisely what a client's retry of a `413` is.
///
/// The interleaving is built deterministically rather than raced. Push A is
/// admitted while its series is resident in the registration LRU, so it is
/// three rows; its insert is then held, which keeps its claim open. A push for
/// a second series commits on the other worker and evicts A's key from the
/// one-entry LRU. A's identical copy now computes a fourth row — the
/// registration it has to emit again — and is at the row ceiling, so it must
/// be refused whole even though the index recognises it as a repeat.
#[tokio::test]
async fn a_suppressed_copy_of_an_oversized_push_stores_nothing() {
    let root = spool_root("suppressed-oversized");
    let cfg = WriterConfig {
        metrics_landing_inserters: 2,
        metrics_landing_max_rows: 3,
        ..unbatched()
    };
    let mut runtime = runtime_at(&cfg, &root);
    // One resident registration, so the eviction below is the only thing that
    // changes what the identical copy computes.
    runtime.lru_capacity = 1;
    // Answers by the block it is handed (issue #494 part 1b: a push's
    // descriptors are a block of their own): A's content block hangs, a block
    // of descriptors alone is refused, so `D` stays due, and any other block
    // commits.
    let inserter = Arc::new(ByRows {
        calls: AtomicUsize::new(0),
    });
    let writer = MetricWriter::with_landing_inserter_and_runtime(
        inserter.clone(),
        runtime,
        BUCKET_MS,
        MetricWriterTables::metrics_default(),
    );

    // Register `m` in the LRU: 1 sample + 1 registration = 2 rows.
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("2 rows fit");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");

    // Push A: the same series in the same bucket, so no registration row —
    // 1 sample + 1 descriptor = 2 rows, under the ceiling of 3. Its content
    // block hangs, so its claim stays open; its descriptor block is refused
    // and filed in `poison/`, which frees the other worker.
    let mut a = batch_for("m", 1, 1_001, true);
    a.metadata.push(MetricMetadata {
        metric_name: Arc::from("m"),
        metric_type: "gauge".to_string(),
        help: String::new(),
        unit: String::new(),
        updated_ns: 1,
    });
    writer
        .admit(&no_tenant(), a.clone(), PushHeaders::default())
        .expect("2 rows fit");
    wait_for(|| spool_records(&root, "poison").len() == 1).await;
    assert_eq!(
        spool_records(&root, "poison").len(),
        1,
        "A's descriptor block"
    );

    // A second series commits on the freed worker and evicts `m`'s key.
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("e", 2, 1_000, true),
            PushHeaders::default(),
        )
        .expect("2 rows fit");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    assert_eq!(
        inserter.calls.load(Ordering::SeqCst),
        4,
        "the register, A's two blocks, and the evictor"
    );

    // A's identical copy: the index recognises it as a repeat, and it now
    // needs its registration row again — 1 sample + 1 registration + 1
    // descriptor = 3 rows, which is AT the ceiling of 3, so it must be refused
    // whole rather than landing its descriptor.
    let before_queue = writer.metrics().queue_bytes;
    let result = writer.admit(&no_tenant(), a, PushHeaders::default());
    let err = result.expect_err("the copy is over the row ceiling");
    match err {
        AdmitRefusal::PushTooLarge {
            rows,
            row_limit,
            byte_limit,
            ..
        } => {
            assert_eq!(rows, 3, "one sample, one registration, one descriptor");
            assert_eq!(row_limit, 3);
            assert_eq!(byte_limit, 16 * 1024 * 1024);
        }
        other => panic!("expected PushTooLarge, got {other:?}"),
    }
    assert_eq!(
        inserter.calls.load(Ordering::SeqCst),
        4,
        "the suppressed copy queued no descriptor block of its own"
    );
    assert_eq!(
        writer.metrics().queue_bytes,
        before_queue,
        "a refused push leaves no bytes reserved"
    );

    writer.shutdown(Duration::from_millis(10)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A `BlockInserter` that answers by the rows it is handed: a block holding
/// a kind-0 row at `unix_milli` 1,001 hangs, a block of kind-3 rows alone is
/// refused as not stored, and any other block commits.
struct ByRows {
    calls: AtomicUsize,
}

impl BlockInserter<MetricLandingRow> for ByRows {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [MetricLandingRow],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.insert_with(table, rows, &QUERY_SETTINGS_NONE)
    }

    fn insert_with<'a>(
        &'a self,
        _table: &'a str,
        rows: &'a [MetricLandingRow],
        _extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let hang = rows
            .iter()
            .any(|r| r.kind == MetricLandingRow::KIND_FLOAT && r.unix_milli == 1_001);
        let poison = rows
            .iter()
            .all(|r| r.kind == MetricLandingRow::KIND_METADATA);
        Box::pin(async move {
            if hang {
                std::future::pending::<()>().await;
            }
            if poison {
                return Err(ChError::Decode("mock poison".to_string()));
            }
            Ok(())
        })
    }
}

/// The refusal's message is rendered from the push's own four numbers.
#[test]
fn the_push_too_large_message_names_the_size_and_both_limits() {
    assert_eq!(
        push_too_large_message(5, 5, 178, 16_777_216),
        "push does not fit one block: 5 rows (limit 5), 178 estimated bytes (limit 16777216)"
    );
}

// -- descriptors ------------------------------------------------------

/// One synchronous push, settled and committed.
async fn push_and_commit(writer: &MetricWriter, batch: ParsedMetrics) {
    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    // The answer waits for the content block only; a descriptor block may
    // still be in flight (issue #494 part 1b).
    wait_for(|| writer.metrics().queue_bytes == 0).await;
}

/// The hour a descriptor's resend is keyed on, from the wall clock.
fn descriptor_hour() -> i64 {
    epoch_millis() / 3_600_000
}

/// **Issue #623: a descriptor is sent when it changes, not on every push.**
/// Three pushes carrying the same descriptor in one hour land one kind-3 row.
/// A changed type lands one; going back to the first lands none within the
/// hour, since the writer has sent it and the table keeps both (issue #500).
/// A push with no metadata lands none.
///
/// The writer keys the hourly resend on the wall clock, so a run that
/// crosses an hour boundary is repeated rather than read.
#[tokio::test]
async fn a_descriptor_is_sent_only_when_it_changes() {
    for _attempt in 0..2 {
        let hour = descriptor_hour();
        let cfg = WriterConfig::default();
        let root = spool_root("descriptors");
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_with(&cfg, &root, inserter.clone());

        for call in 0usize..3 {
            push_and_commit(
                &writer,
                mixed_push(1_000 + call as i64, (call as i64) + 1, true),
            )
            .await;
        }
        let mut changed = mixed_push(1_003, 4, true);
        changed.metadata[0].metric_type = "counter".to_string();
        push_and_commit(&writer, changed).await;
        push_and_commit(&writer, mixed_push(1_004, 5, true)).await;
        push_and_commit(&writer, batch_for("other", 9, 1_000, true)).await;
        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
        if descriptor_hour() != hour {
            continue;
        }

        // A push with a descriptor due is two inserts, its content block and
        // its descriptor block; one with none due is one (issue #494 part 1b).
        assert_eq!(
            inserter.call_count(),
            8,
            "two pushes of two inserts, four of one"
        );
        let sent: Vec<(String, i64)> = (0..inserter.call_count())
            .flat_map(|call| {
                rows_of_kind(&inserter.rows_of(call), 3)
                    .into_iter()
                    .map(|d| {
                        (
                            d["metric_type"].as_str().expect("a type").to_string(),
                            d["updated_ns"].as_i64().expect("a version"),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            sent,
            vec![("gauge".to_string(), 1), ("counter".to_string(), 4)],
            "only a changed descriptor is sent again within the hour"
        );
        assert_eq!(writer.metrics().metadata_upserts_total, 2);
        return;
    }
    panic!("two attempts in a row crossed an hour boundary");
}

/// **A descriptor whose block did not commit is sent again.** The cache is
/// promoted at the commit, as the series cache is: a refused insert records
/// nothing, so the next push carrying the same descriptor lands it. Each push
/// is two inserts, its content block then its descriptor block (issue #494
/// part 1b); the first push's descriptor block is refused, and the push is
/// answered by its content block's success.
#[tokio::test]
async fn a_descriptor_whose_block_failed_is_sent_again() {
    for _attempt in 0..2 {
        let hour = descriptor_hour();
        let cfg = WriterConfig {
            metrics_landing_inserters: 1,
            ..Default::default()
        };
        let root = spool_root("descriptors-failed");
        let inserter = MockInserter::new(vec![
            Step::now(Act::Ok),
            Step::now(Act::Poison),
            Step::now(Act::Ok),
        ]);
        let writer = writer_with(&cfg, &root, inserter.clone());

        push_and_commit(&writer, mixed_push(1_000, 1, true)).await;
        assert_eq!(inserter.call_count(), 2, "the push's two blocks");
        assert_eq!(
            kinds(&inserter.rows_of(1)),
            vec![3],
            "the refused insert is the descriptor block"
        );
        push_and_commit(&writer, mixed_push(1_001, 2, true)).await;
        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
        if descriptor_hour() != hour {
            continue;
        }

        assert_eq!(inserter.call_count(), 4, "two pushes of two inserts");
        let fourth = inserter.rows_of(3);
        let descriptors = rows_of_kind(&fourth, 3);
        assert_eq!(
            descriptors.len(),
            1,
            "the refused block's descriptor was recorded as sent"
        );
        assert_eq!(descriptors[0]["updated_ns"].as_i64(), Some(2));
        return;
    }
    panic!("two attempts in a row crossed an hour boundary");
}

/// **Issue #786, R3.** A metrics block that ends without a commit forgets
/// every series registration and every descriptor the writer holds,
/// including those an earlier commit recorded, so the next push carries its
/// kind-2 rows and its descriptor again. Both endings: an unknown fate and a
/// refused insert.
///
/// The writer keys the hourly resend on the wall clock, so a run that
/// crosses an hour boundary is repeated rather than read.
#[tokio::test]
async fn a_failed_metrics_block_forgets_the_series_and_descriptors_an_earlier_commit_recorded() {
    for failure in [Act::Uncertain, Act::Poison] {
        let mut checked = false;
        for _attempt in 0..2 {
            let hour = descriptor_hour();
            let cfg = WriterConfig {
                metrics_landing_inserters: 1,
                metrics_landing_retries: 0,
                ingest_dedup: false,
                ..Default::default()
            };
            let root = spool_root("forget-on-failure");
            let inserter = MockInserter::new(vec![
                Step::now(Act::Ok),
                Step::now(Act::Ok),
                Step::now(failure),
                Step::now(Act::Ok),
                Step::now(Act::Ok),
            ]);
            let writer = writer_with(&cfg, &root, inserter.clone());

            push_and_commit(&writer, mixed_push(1_000, 1, true)).await;
            answer_of(
                &writer,
                &no_tenant(),
                mixed_push(1_001, 2, false),
                PushHeaders::default(),
            )
            .await
            .expect_err("the second push's insert fails");
            wait_for(|| writer.metrics().queue_bytes == 0).await;
            push_and_commit(&writer, mixed_push(1_002, 3, true)).await;
            writer.shutdown(Duration::from_secs(2)).await;
            std::fs::remove_dir_all(&root).ok();
            if descriptor_hour() != hour {
                continue;
            }

            let n = rows_of_kind(&inserter.rows_of(0), 2).len();
            assert!(n > 0, "{failure:?}: the first push registered its series");
            assert_eq!(
                rows_of_kind(&inserter.rows_of(2), 2).len(),
                0,
                "{failure:?}: so the second push carried no registration"
            );
            assert_eq!(
                rows_of_kind(&inserter.rows_of(3), 2).len(),
                n,
                "{failure:?}: the failure forgot the series, so the third push \
                 registers them again"
            );
            assert_eq!(
                inserter.call_count(),
                5,
                "{failure:?}: the third push's descriptor was due again, so it \
                 is two inserts"
            );
            assert_eq!(
                kinds(&inserter.rows_of(4)),
                vec![3],
                "{failure:?}: and the fifth insert is its descriptor block"
            );
            checked = true;
            break;
        }
        assert!(checked, "two attempts in a row crossed an hour boundary");
    }
}

// -- the block's columns ----------------------------------------------

/// Every landing column carries the value its kind was built from, in the
/// column the schema names for it. A row count or a key-set assertion cannot
/// see two columns swapped between kinds or within a kind.
#[tokio::test]
async fn every_landing_column_is_the_value_its_kind_was_built_from() {
    let cfg = WriterConfig::default();
    let root = spool_root("columns");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let (labels, _) = LabelSet::from_normalized([("a".to_string(), "b".to_string())]);
    let batch = ParsedMetrics {
        samples: vec![MetricPoint {
            metric_name: Arc::from("m0"),
            fingerprint: Fingerprint::from_raw(10),
            unix_milli: 1_000,
            value: 1.5,
        }],
        hist_samples: vec![HistogramPoint {
            metric_name: Arc::from("m1"),
            fingerprint: Fingerprint::from_raw(11),
            unix_milli: 1_001,
            histogram: NativeHistogram {
                counter_reset_hint: pulsus_model::CounterResetHint::CounterReset,
                schema: 2,
                zero_threshold: 0.25,
                zero_count: 3,
                count: 7,
                sum: 9.5,
                positive_spans: vec![Span {
                    offset: 1,
                    length: 2,
                }],
                negative_spans: vec![],
                positive_buckets: vec![3, -1],
                negative_buckets: vec![],
                custom_values: vec![],
            },
        }],
        series: vec![
            SeriesRef {
                metric_name: Arc::from("m0"),
                fingerprint: Fingerprint::from_raw(10),
                labels: labels.clone(),
            },
            SeriesRef {
                metric_name: Arc::from("m1"),
                fingerprint: Fingerprint::from_raw(11),
                labels: labels.clone(),
            },
        ],
        metadata: vec![MetricMetadata {
            metric_name: Arc::from("m3"),
            metric_type: "counter".to_string(),
            help: "h".to_string(),
            unit: "s".to_string(),
            updated_ns: 4_000,
        }],
        // Issue #501: an exemplar on the float sample's series, in its
        // bucket, so it adds no registration.
        exemplars: vec![ExemplarPoint {
            metric_name: Arc::from("m0"),
            fingerprint: Fingerprint::from_raw(10),
            unix_milli: 1_000,
            value: 0.25,
            trace_id: std::array::from_fn(|i| i as u8 + 1),
            span_id: std::array::from_fn(|i| i as u8 + 17),
            labels: labels.clone(),
            histogram: false,
        }],
        ..Default::default()
    };

    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    // Two inserts: the content block and the descriptor block (issue #494
    // part 1b).
    wait_for(|| inserter.call_count() == 2 && writer.metrics().queue_bytes == 0).await;
    let rows = inserter.rows_of(calls_holding(&inserter, 0)[0]);
    assert_eq!(kinds(&rows), vec![0, 1, 2, 2, 4]);
    let descriptor_rows = inserter.rows_of(calls_holding(&inserter, 3)[0]);
    assert_eq!(kinds(&descriptor_rows), vec![3]);

    let float = rows_of_kind(&rows, 0)[0];
    assert_eq!(float["metric_name"].as_str(), Some("m0"));
    assert_eq!(float["unix_milli"].as_i64(), Some(1_000));
    assert_eq!(float["value"].as_f64(), Some(1.5));
    assert_eq!(float["labels"].as_str(), Some(""), "not a kind-2 column");
    assert_eq!(float["updated_ns"].as_i64(), Some(0));
    assert_eq!(
        float["ex_trace_id"],
        serde_json::json!(vec![0u8; 16]),
        "not a kind-4 column"
    );
    assert_eq!(float["ex_span_id"], serde_json::json!(vec![0u8; 8]));

    let exemplars = rows_of_kind(&rows, 4);
    assert_eq!(exemplars.len(), 1, "one kind-4 row");
    let exemplar = exemplars[0];
    assert_eq!(exemplar["metric_name"].as_str(), Some("m0"));
    assert_eq!(exemplar["fingerprint"].as_u64(), Some(10));
    assert_eq!(exemplar["unix_milli"].as_i64(), Some(1_000));
    assert_eq!(exemplar["value"].as_f64(), Some(0.25));
    assert_eq!(
        exemplar["ex_trace_id"],
        serde_json::json!([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16])
    );
    assert_eq!(
        exemplar["ex_span_id"],
        serde_json::json!([17, 18, 19, 20, 21, 22, 23, 24])
    );
    assert_eq!(exemplar["labels"].as_str(), Some(r#"{"a":"b"}"#));
    assert_eq!(exemplar["value_type"].as_u64(), Some(0));
    assert_eq!(
        exemplar["hist_count"].as_u64(),
        Some(0),
        "not a kind-1 column"
    );

    let hist = rows_of_kind(&rows, 1)[0];
    assert_eq!(hist["metric_name"].as_str(), Some("m1"));
    assert_eq!(hist["unix_milli"].as_i64(), Some(1_001));
    assert_eq!(hist["hist_schema"].as_i64(), Some(2));
    assert_eq!(hist["hist_zero_threshold"].as_f64(), Some(0.25));
    assert_eq!(hist["hist_zero_count"].as_u64(), Some(3));
    assert_eq!(hist["hist_count"].as_u64(), Some(7));
    assert_eq!(hist["hist_sum"].as_f64(), Some(9.5));
    assert_eq!(
        hist["hist_pos_span_offsets"],
        serde_json::json!([1]),
        "a positive array must never land in a negative column"
    );
    assert_eq!(hist["hist_pos_span_lengths"], serde_json::json!([2]));
    assert_eq!(hist["hist_pos_bucket_deltas"], serde_json::json!([3, -1]));
    assert_eq!(hist["hist_neg_span_offsets"], serde_json::json!([]));
    assert_eq!(hist["hist_neg_span_lengths"], serde_json::json!([]));
    assert_eq!(hist["hist_neg_bucket_deltas"], serde_json::json!([]));
    assert_eq!(hist["hist_custom_values"], serde_json::json!([]));
    assert_eq!(hist["hist_counter_reset_hint"].as_u64(), Some(1));
    assert_eq!(hist["value"].as_f64(), Some(0.0), "not a kind-0 column");

    let registrations = rows_of_kind(&rows, 2);
    let mut value_types: Vec<u64> = registrations
        .iter()
        .map(|r| r["value_type"].as_u64().expect("a value type"))
        .collect();
    value_types.sort_unstable();
    assert_eq!(value_types, vec![0, 1], "one row per value type");
    for row in &registrations {
        assert_eq!(row["labels"].as_str(), Some(r#"{"a":"b"}"#));
        assert_eq!(
            row["unix_milli"].as_i64(),
            Some(0),
            "a kind-2 row's unix_milli is the activity-bucket floor, not a sample time"
        );
        assert_eq!(row["value"].as_f64(), Some(0.0));
    }

    let descriptor = rows_of_kind(&descriptor_rows, 3)[0];
    assert_eq!(descriptor["metric_name"].as_str(), Some("m3"));
    assert_eq!(descriptor["metric_type"].as_str(), Some("counter"));
    assert_eq!(descriptor["help"].as_str(), Some("h"), "help is not unit");
    assert_eq!(descriptor["unit"].as_str(), Some("s"));
    assert_eq!(descriptor["updated_ns"].as_i64(), Some(4_000));
    assert_eq!(descriptor["fingerprint"].as_u64(), Some(0));

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

// -- concurrency and the queue's byte allowance -----------------------

/// The inserter count bounds how many landing inserts overlap: with two
/// workers and both held, a third push waits in the queue.
#[tokio::test]
async fn the_inserter_count_bounds_concurrent_inserts() {
    let cfg = WriterConfig {
        metrics_landing_inserters: 2,
        ..unbatched()
    };
    let root = spool_root("inserters");
    let inserter = MockInserter::always(Act::Gate);
    let writer = writer_with(&cfg, &root, inserter.clone());

    for unix_milli in [1_000, 1_001, 1_002] {
        writer
            .admit(
                &no_tenant(),
                batch_for("m", 1, unix_milli, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
    }
    settle_until(|| inserter.call_count() >= 2).await;
    settle_until(|| false).await;
    assert_eq!(
        inserter.call_count(),
        2,
        "two workers, so two inserts in flight and the third queued"
    );

    inserter.release_one();
    settle_until(|| inserter.call_count() >= 3).await;
    assert_eq!(inserter.call_count(), 3, "releasing one starts the third");

    inserter.release_one();
    inserter.release_one();
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// The queue's byte allowance is aggregate across pushes, not per push: with
/// room for exactly three of the mixed push, a fourth is refused and
/// nothing of it stays reserved. Releasing the held inserts returns exactly
/// what was reserved.
#[tokio::test]
async fn the_queue_byte_allowance_is_aggregate_across_pushes() {
    // Each push is two blocks, its content and its descriptor (issue #494
    // part 1b).
    let two_blocks = {
        let (content, descriptor) = mixed_push_block_charges(0);
        content + descriptor
    };
    let cfg = WriterConfig {
        metrics_landing_inserters: 1,
        // Exactly three of the mixed push.
        ingest_queue_bytes: ByteSize(two_blocks * 3),
        ..unbatched()
    };
    let root = spool_root("aggregate-bytes");
    let inserter = MockInserter::always(Act::Gate);
    let writer = writer_with(&cfg, &root, inserter.clone());

    // Each push costs two_blocks: the held insert never promotes the series LRU,
    // so all three emit their two kind-2 rows.
    for unix_milli in [1_000, 1_001, 1_002] {
        writer
            .admit(
                &no_tenant(),
                mixed_push(unix_milli, 1, true),
                PushHeaders::default(),
            )
            .expect("queue has room for three");
    }
    settle_until(|| inserter.call_count() >= 1).await;
    assert_eq!(writer.metrics().queue_bytes, two_blocks * 3);

    let before = writer.metrics();
    let err = writer
        .admit(
            &no_tenant(),
            mixed_push(1_003, 1, true),
            PushHeaders::default(),
        )
        .expect_err("the fourth push does not fit the aggregate allowance");
    assert_eq!(err, AdmitRefusal::Backpressure);
    let after = writer.metrics();
    assert_eq!(after.backpressure_total, before.backpressure_total + 1);
    assert_eq!(
        after.dedup.rollbacks_total,
        before.dedup.rollbacks_total + 1,
        "the refused push's claim is rolled back"
    );
    assert_eq!(
        after.queue_bytes,
        two_blocks * 3,
        "the refusal reserved nothing: a reading of four pushes' worth would be the \
         roll-back not happening"
    );

    for _ in 0..6 {
        inserter.release_one();
    }
    settle_until(|| writer.metrics().queue_bytes == 0).await;
    assert_eq!(
        writer.metrics().queue_bytes,
        0,
        "exactly what was reserved is released"
    );
    assert_eq!(inserter.call_count(), 6, "three pushes of two inserts");

    // The fourth body again: admitted, and the fourth insert call.
    writer
        .admit(
            &no_tenant(),
            mixed_push(1_003, 1, true),
            PushHeaders::default(),
        )
        .expect("queue has room now");
    // Its descriptor was sent by the three pushes before it, so it is its
    // content block alone (issue #494 part 1b).
    inserter.release_one();
    wait_for(|| inserter.call_count() >= 7).await;
    assert_eq!(
        inserter.call_count(),
        7,
        "a refusal that sealed the claim would make this a suppressed duplicate"
    );
    assert_eq!(writer.metrics().dedup.duplicate_pushes_total, 0);

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A block whose budget expired while it waited in the queue starts no insert
/// at all, and is filed as provably not sent — never `uncertain/`, which
/// would claim a block nobody sent may have committed.
///
/// The same 121 s on the same clock ends the two blocks differently: A's own
/// attempt was interrupted by the budget, which is the unknown fate; B was
/// still queued, which is not.
#[tokio::test(start_paused = true)]
async fn a_block_whose_budget_expired_while_queued_never_starts_an_insert() {
    let cfg = WriterConfig {
        metrics_landing_inserters: 1,
        metrics_landing_retries: 0,
        batch_ms: 5_000,
        ..unbatched()
    };
    let root = spool_root("queued-budget");
    // The first call never returns; a later one would return Ok, so a loop
    // that starts an attempt for every block whatever the elapsed budget
    // settles B `Ok` and makes the call count 2.
    let inserter = MockInserter::new(vec![Step::now(Act::Hang), Step::now(Act::Ok)]);
    let writer = writer_with(&cfg, &root, inserter.clone());

    writer
        .admit(
            &no_tenant(),
            batch_for("a", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    settle_until(|| inserter.call_count() == 1).await;
    assert_eq!(inserter.call_count(), 1, "A is in flight");
    let b = writer
        .admit_flush(
            &no_tenant(),
            batch_for("b", 2, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");

    let answer = tokio::time::timeout(Duration::from_secs(600), b)
        .await
        .expect("B settles");

    assert_eq!(
        inserter.call_count(),
        1,
        "the worker found B's budget spent and started no insert for it"
    );
    let poison = spool_records(&root, "poison");
    assert_eq!(poison.len(), 1, "B is filed provably not sent");
    assert_eq!(
        poison[0]["error"].as_str(),
        Some("the landing budget was spent before the block was sent")
    );
    let err = answer.expect_err("never a success").to_string();
    assert!(
        err.contains("spooled to poison"),
        "B's caller is told the block was not stored: {err}"
    );
    assert_eq!(
        spool_records(&root, "uncertain").len(),
        1,
        "A's own attempt was interrupted by the budget, which is the unknown fate"
    );
    let snap = writer.metrics();
    assert_eq!(snap.spool_poison_total, 1);
    assert_eq!(snap.spool_uncertain_total, 1);
    assert_eq!(snap.queue_bytes, 0);

    // The budget settled both claims strictly inside the claim deadline
    // (`batch_ms` + 120 s = 125 s), so nothing aged into a tombstone.
    assert_eq!(
        writer.dedup().expect("an index").snapshot().unknown_total,
        0
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_until(|| false).await;
    assert_eq!(
        writer.dedup().expect("an index").snapshot().unknown_total,
        0,
        "past the claim deadline both claims are already terminal"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

// -- counters ---------------------------------------------------------

/// The landing loop counts what it did: rows, bytes, one flush per push, its
/// latency, its resends, the in-flight gauge and spool-write failures.
#[tokio::test]
async fn the_landing_loop_counts_what_it_did() {
    let cfg = unbatched();
    let root = spool_root("counters");
    let inserter = MockInserter::new(vec![Step::after(Duration::from_millis(5), Act::Ok)]);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    // The push is its content block and its descriptor block (issue #494
    // part 1b).
    wait_for(|| writer.metrics().queue_bytes == 0).await;

    let landing = writer.metrics().landing;
    assert_eq!(landing.rows_total, MIXED_PUSH_ROWS);
    let (content, descriptor) = mixed_push_block_charges(0);
    assert_eq!(landing.bytes_total, content + descriptor);
    assert_eq!(
        landing.flushes_total, 2,
        "one insert per block, not one per row"
    );
    assert_eq!(landing.flush_latency_count, 2);
    assert!(
        landing.flush_latency_sum_ns >= 5_000_000,
        "the latency covers the insert: {}",
        landing.flush_latency_sum_ns
    );
    assert_eq!(landing.retries_total, 0);
    assert_eq!(landing.inflight, 0);
    assert_eq!(landing.spool_write_failures_total, 0);
    writer.shutdown(Duration::from_secs(2)).await;

    // The in-flight gauge is 1 while the insert is held.
    let held = MockInserter::always(Act::Gate);
    let writer = writer_with(&cfg, &root, held.clone());
    writer
        .admit(
            &no_tenant(),
            mixed_push(1_000, 1, false),
            PushHeaders::default(),
        )
        .expect("queue has room");
    settle_until(|| held.call_count() == 1).await;
    assert_eq!(writer.metrics().landing.inflight, 1);
    held.release_one();
    writer.shutdown(Duration::from_secs(2)).await;

    // One retryable pre-send error then Ok counts one resend.
    let retried = MockInserter::new(vec![Step::now(Act::Retryable), Step::now(Act::Ok)]);
    let writer = writer_with(&cfg, &root, retried.clone());
    let wait = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, false),
            PushHeaders::default(),
        )
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(30), wait)
        .await
        .expect("settles")
        .expect("commits");
    assert_eq!(writer.metrics().landing.retries_total, 1);
    writer.shutdown(Duration::from_secs(2)).await;

    std::fs::remove_dir_all(&root).ok();
}

/// A spool write that itself fails is counted and changes no outcome: the
/// claim is still reported from the fate, the caller is still answered, and
/// the reservation is still released.
#[tokio::test]
async fn a_failed_spool_write_is_counted_and_changes_no_outcome() {
    let cfg = WriterConfig::default();
    // A spool root that is a plain FILE, so `create_dir_all` fails
    // deterministically — the shipped `plain_file_spool_root` setup.
    let root = std::env::temp_dir().join(format!(
        "pulsus-metric-writer-plain-file-{}-{}",
        std::process::id(),
        unique()
    ));
    std::fs::write(&root, b"not a directory").expect("create the plain-file spool root");

    let inserter = MockInserter::always(Act::Poison);
    let writer = writer_at(runtime_at(&cfg, &root), inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            mixed_push(1_000, 1, false),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let answer = tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles");
    let err = answer.expect_err("never a success").to_string();
    assert!(
        err.contains("spooled to poison"),
        "the outcome comes from the fate, not from the spool write: {err}"
    );
    assert_eq!(writer.metrics().landing.spool_write_failures_total, 1);
    assert_eq!(
        writer.metrics().queue_bytes,
        0,
        "an ending that returned from the spool error without releasing would leave the push's bytes charged"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_file(&root).ok();
}

// -- the registration LRU (unchanged rules, new shape) ----------------

/// A series' second sample in the SAME activity bucket must not re-register:
/// the LRU suppresses it before it reaches a block, so the second push
/// inserts a block carrying no kind-2 row rather than not inserting at all.
#[tokio::test]
async fn same_bucket_second_sample_is_suppressed_by_the_series_lru() {
    let cfg = WriterConfig::default();
    let root = spool_root("lru-same-bucket");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("http_requests_total", 1, 0, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("the first registration commits");
    assert_eq!(inserter.call_count(), 1);
    assert_eq!(writer.metrics().series_registrations_total, 1);
    assert_eq!(rows_of_kind(&inserter.rows_of(0), 2).len(), 1);

    // Same series, same activity bucket (60_000 floors to the same bucket as
    // 0 under the default 1h bucket).
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("http_requests_total", 1, 60_000, false),
            PushHeaders::default(),
        )
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");

    let metrics = writer.metrics();
    assert_eq!(metrics.series_lru_hits_total, 1);
    assert_eq!(
        metrics.series_registrations_total, 1,
        "the same-bucket sample must not register a second row"
    );
    assert_eq!(inserter.call_count(), 2, "the samples still land");
    assert!(
        rows_of_kind(&inserter.rows_of(1), 2).is_empty(),
        "the second block carries no registration row"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A sample in a NEW activity bucket for an already-registered series
/// registers again: the LRU key is `(metric_name, fingerprint, bucket,
/// value_type)`, so crossing a bucket boundary is a fresh miss.
#[tokio::test]
async fn new_bucket_for_an_already_registered_series_emits_a_new_registration() {
    let cfg = WriterConfig::default();
    let root = spool_root("lru-new-bucket");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    for unix_milli in [0, BUCKET_MS] {
        let wait = writer
            .admit_flush(
                &no_tenant(),
                batch_for("http_requests_total", 1, unix_milli, true),
                PushHeaders::default(),
            )
            .expect("queue has room");
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("settles")
            .expect("commits");
    }

    assert_eq!(
        writer.metrics().series_registrations_total,
        2,
        "crossing a bucket boundary registers a new row"
    );
    assert_eq!(inserter.call_count(), 2);
    assert_eq!(
        rows_of_kind(&inserter.rows_of(1), 2).len(),
        1,
        "the second block carries the new bucket's registration"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A kind-2 row's `unix_milli` is the activity-bucket floor, not the raw
/// sample timestamp — read off the block the inserter received.
#[tokio::test]
async fn registered_series_row_carries_the_bucket_floored_timestamp_not_the_raw_sample() {
    let cfg = WriterConfig::default();
    let root = spool_root("lru-floor");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let raw_unix_milli = BUCKET_MS + 12_345; // mid-bucket, not on a boundary
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("http_requests_total", 1, raw_unix_milli, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");

    let rows = inserter.rows_of(0);
    let registration = rows_of_kind(&rows, 2);
    assert_eq!(registration.len(), 1);
    assert_eq!(registration[0]["unix_milli"].as_i64(), Some(BUCKET_MS));
    assert_eq!(
        rows_of_kind(&rows, 0)[0]["unix_milli"].as_i64(),
        Some(raw_unix_milli),
        "the sample keeps its own timestamp"
    );

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A native-histogram batch lands one kind-1 row and one kind-2 row stamped
/// `value_type = 1`, in one insert.
#[tokio::test]
async fn native_histogram_batch_writes_hist_row_and_registers_value_type_one() {
    let cfg = WriterConfig::default();
    let root = spool_root("hist-one");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let batch = ParsedMetrics {
        hist_samples: vec![HistogramPoint {
            metric_name: Arc::from("http_request_duration_seconds"),
            fingerprint: Fingerprint::from_raw(7),
            unix_milli: 0,
            histogram: one_bucket_hist(5.0),
        }],
        series: vec![series_ref("http_request_duration_seconds", 7)],
        ..Default::default()
    };
    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");

    assert_eq!(inserter.call_count(), 1, "one insert");
    let rows = inserter.rows_of(0);
    assert_eq!(kinds(&rows), vec![1, 2]);
    assert_eq!(rows_of_kind(&rows, 2)[0]["value_type"].as_u64(), Some(1));
    assert_eq!(writer.metrics().landing.rows_total, 2);

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A transition bucket — a float sample then a histogram sample at the SAME
/// `(metric_name, fingerprint, bucket)` — registers BOTH rows. If
/// `value_type` were absent from the LRU key the second would be a false hit
/// and the second block would carry no registration.
#[tokio::test]
async fn transition_bucket_registers_both_float_and_histogram_series_rows() {
    let cfg = WriterConfig::default();
    let root = spool_root("hist-transition");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("m", 1, 0, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");
    let first = inserter.rows_of(0);
    assert_eq!(rows_of_kind(&first, 2)[0]["value_type"].as_u64(), Some(0));

    let batch = ParsedMetrics {
        hist_samples: vec![HistogramPoint {
            metric_name: Arc::from("m"),
            fingerprint: Fingerprint::from_raw(1),
            unix_milli: 0,
            histogram: one_bucket_hist(5.0),
        }],
        series: vec![series_ref("m", 1)],
        ..Default::default()
    };
    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("settles")
        .expect("commits");

    assert_eq!(inserter.call_count(), 2);
    let second_call = inserter.rows_of(1);
    let second = rows_of_kind(&second_call, 2);
    assert_eq!(
        second.len(),
        1,
        "the histogram registration is not suppressed by the float's LRU entry"
    );
    assert_eq!(second[0]["value_type"].as_u64(), Some(1));

    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

/// A block still queued when the drain begins is sent while the grace lasts.
/// On this single-threaded runtime no worker runs between the admissions and
/// the announcement, so both blocks are provably queued at it.
#[tokio::test]
async fn a_metric_block_queued_when_the_drain_begins_is_sent_inside_the_grace() {
    let root = spool_root("queued-at-drain");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&unbatched(), &root, inserter.clone());

    writer
        .admit(
            &no_tenant(),
            batch_for("a", 1, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    let wait = writer
        .admit_flush(
            &no_tenant(),
            batch_for("b", 2, 1_000, true),
            PushHeaders::default(),
        )
        .expect("queue has room");
    writer.shutdown(Duration::from_secs(10)).await;

    assert_eq!(inserter.call_count(), 2, "both queued blocks are sent");
    wait.await.expect("the sync caller is answered success");
    assert_eq!(spool_records(&root, "poison").len(), 0);
    assert_eq!(spool_records(&root, "uncertain").len(), 0);
    assert_eq!(writer.metrics().queue_bytes, 0);
    std::fs::remove_dir_all(&root).ok();
}

// -- issue #494 part 1b: the content token, two blocks, the claim ------

/// A tenant named `name`, as `X-Scope-OrgID: name` gives it.
fn tenant_named(name: &str) -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(
        Some(&axum::http::HeaderValue::from_str(name).expect("a header value")),
        false,
    )
    .expect("a valid tenant")
}

/// `P`: one float sample at `unix_milli` of series `m` (fingerprint 1,
/// unregistered) and one `gauge` descriptor with help `help`.
fn p_push(unix_milli: i64, value: f64, help: &str) -> ParsedMetrics {
    let mut out = batch_for("m", 1, unix_milli, true);
    out.samples[0].value = value;
    out.metadata.push(MetricMetadata {
        metric_name: Arc::from("m"),
        metric_type: "gauge".to_string(),
        help: help.to_string(),
        unit: String::new(),
        updated_ns: 7,
    });
    out
}

/// Whether a recorded call's rows hold a row of `kind`.
fn holds_kind(rows: &[serde_json::Value], kind: u64) -> bool {
    rows.iter().any(|r| r["kind"].as_u64() == Some(kind))
}

/// The indices of `inserter`'s calls whose rows hold a row of `kind`.
fn calls_holding(inserter: &MockInserter, kind: u64) -> Vec<usize> {
    (0..inserter.call_count())
        .filter(|&c| holds_kind(&inserter.rows_of(c), kind))
        .collect()
}

/// The token of `inserter`'s content block: the one call whose rows hold a
/// kind-0 row.
fn content_token(inserter: &MockInserter) -> String {
    let calls = calls_holding(inserter, 0);
    assert_eq!(calls.len(), 1, "one content block: {calls:?}");
    token_of(&inserter.settings_of(calls[0]))
}

/// `m` followed by 32 lowercase hex digits: the content token's form.
fn is_content_token(token: &str) -> bool {
    token.len() == 33
        && token.starts_with('m')
        && token[1..]
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
}

/// The minted token's form: 36 characters, `-` at 8, 13, 18 and 23.
fn is_minted_token(token: &str) -> bool {
    let b = token.as_bytes();
    b.len() == 36 && [8, 13, 18, 23].iter().all(|&i| b[i] == b'-')
}

/// Waits, in wall-clock time, until `done` holds or five seconds pass.
async fn wait_for(mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !done() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Admits `batch` synchronously and returns its answer.
async fn answer_of(
    writer: &MetricWriter,
    tenant: &pulsus_model::Tenant,
    batch: ParsedMetrics,
    headers: PushHeaders,
) -> Result<(), String> {
    let wait = writer
        .admit_flush(tenant, batch, headers)
        .map_err(|e| format!("refused: {e:?}"))?;
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("the push is answered")
        .map_err(|e| e.to_string())
}

/// **2-U6 (issue #494 part 1b): a metrics push's content block carries a
/// token derived from its tenant and content.** Seven writers, one push
/// each: the same content gives one token whatever its `Idempotency-Key` or
/// its descriptor's help; a changed value or another tenant gives another.
/// No content block holds a descriptor.
#[tokio::test]
async fn the_content_token_follows_the_tenant_and_the_content() {
    let keyed = |k: &str| PushHeaders {
        idempotency_key: Some(k.to_string()),
        declared_retry: false,
    };
    let cases: Vec<(pulsus_model::Tenant, ParsedMetrics, PushHeaders)> = vec![
        (no_tenant(), p_push(1_000, 1.0, "h"), PushHeaders::default()),
        (no_tenant(), p_push(1_000, 1.0, "h"), PushHeaders::default()),
        (no_tenant(), p_push(1_000, 2.0, "h"), PushHeaders::default()),
        (
            tenant_named("t2"),
            p_push(1_000, 1.0, "h"),
            PushHeaders::default(),
        ),
        (no_tenant(), p_push(1_000, 1.0, "h"), keyed("a")),
        (no_tenant(), p_push(1_000, 1.0, "h"), keyed("b")),
        (
            no_tenant(),
            p_push(1_000, 1.0, "another help"),
            PushHeaders::default(),
        ),
    ];
    let mut tokens = Vec::new();
    for (i, (tenant, batch, headers)) in cases.into_iter().enumerate() {
        let root = spool_root(&format!("content-token-{i}"));
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_with(&WriterConfig::default(), &root, inserter.clone());
        answer_of(&writer, &tenant, batch, headers)
            .await
            .expect("the push commits");
        writer.shutdown(Duration::from_secs(2)).await;
        for call in calls_holding(&inserter, 0) {
            assert!(
                !holds_kind(&inserter.rows_of(call), 3),
                "writer {i}: no content block holds a descriptor"
            );
        }
        tokens.push(content_token(&inserter));
        std::fs::remove_dir_all(&root).ok();
    }
    let same = &tokens[0];
    assert!(is_content_token(same), "the content token's form: {same}");
    for i in [1usize, 4, 5, 6] {
        assert_eq!(&tokens[i], same, "writer {i} sent the same content");
    }
    assert_ne!(&tokens[2], same, "a changed value is other content");
    assert_ne!(&tokens[3], same, "another tenant is another push");
    assert_ne!(tokens[2], tokens[3]);
}

/// **2-U7 (issue #494 part 1b): an uncertain metrics claim is released, and
/// the client's retry is sent under the same token.** Every attempt is
/// uncertain; the repeat of `P` is admitted, not answered the cached
/// failure, and its content block carries the first push's token.
#[tokio::test]
async fn an_uncertain_metrics_push_is_admitted_again_under_its_token() {
    let cfg = WriterConfig {
        metrics_landing_retries: 2,
        metrics_landing_inserters: 1,
        ..Default::default()
    };
    let root = spool_root("uncertain-again");
    let inserter = MockInserter::always(Act::Uncertain);
    let writer = writer_with(&cfg, &root, inserter.clone());

    let first = answer_of(
        &writer,
        &no_tenant(),
        p_push(1_000, 1.0, "h"),
        PushHeaders::default(),
    )
    .await;
    assert!(first.is_err(), "every attempt was uncertain: {first:?}");
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    assert_eq!(
        calls_holding(&inserter, 0).len(),
        3,
        "the content block: three attempts"
    );
    assert_eq!(
        calls_holding(&inserter, 3).len(),
        3,
        "the descriptor block: three attempts"
    );
    let token = token_of(&inserter.settings_of(calls_holding(&inserter, 0)[0]));
    let duplicates = writer.metrics().dedup.duplicate_pushes_total;

    let second = answer_of(
        &writer,
        &no_tenant(),
        p_push(1_000, 1.0, "h"),
        PushHeaders::default(),
    )
    .await;
    assert!(
        second.is_err(),
        "the retry's attempts were uncertain too: {second:?}"
    );
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    let content = calls_holding(&inserter, 0);
    assert_eq!(content.len(), 6, "the retry was admitted and sent");
    assert_eq!(calls_holding(&inserter, 3).len(), 6);
    for call in &content[3..] {
        assert_eq!(
            token_of(&inserter.settings_of(*call)),
            token,
            "the retry carries the first push's token"
        );
    }
    assert_eq!(
        writer.metrics().dedup.duplicate_pushes_total,
        duplicates,
        "the retry was not suppressed"
    );
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// One gauge point at `ts_ns`, as an OTLP export request.
fn otlp_one_gauge(
    ts_ns: u64,
) -> opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("api".to_string())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "temperature".to_string(),
                    description: "how warm".to_string(),
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: ts_ns,
                            value: Some(number_data_point::Value::AsDouble(21.5)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// **2-U8 (issue #494 part 1b): one OTLP request carries one token, whichever
/// encoding arrived.** The protobuf and the JSON form of one request, each
/// decoded and parsed as the route does and admitted to its own writer.
#[tokio::test]
async fn one_request_in_either_encoding_carries_one_token() {
    use prost::Message;
    use pulsus_write::protocols::otlp_metrics::{self, MetricIngestSettings};
    let now_ns = epoch_millis() * 1_000_000;
    let req = otlp_one_gauge((now_ns - 60_000_000_000) as u64);
    let via_pb = otlp_metrics::decode(&req.encode_to_vec()).expect("protobuf decodes");
    let via_json = otlp_metrics::decode_json(&serde_json::to_vec(&req).expect("serialize"))
        .expect("JSON decodes");
    let mut tokens = Vec::new();
    for (i, decoded) in [via_pb, via_json].into_iter().enumerate() {
        let batch = otlp_metrics::parse(&decoded, now_ns, MetricIngestSettings::default())
            .expect("within the expansion budget");
        assert_eq!(batch.samples.len(), 1, "encoding {i}: one sample");
        let root = spool_root(&format!("encodings-{i}"));
        // A recorder of the rows' kinds and the token: a parsed request's
        // fingerprints are full 128-bit values, which `MockInserter`'s JSON
        // copy of a row cannot hold.
        let inserter = Arc::new(TokenRecorder::default());
        let writer = MetricWriter::with_landing_inserter_and_runtime(
            inserter.clone(),
            runtime_at(&WriterConfig::default(), &root),
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );
        answer_of(&writer, &no_tenant(), batch, PushHeaders::default())
            .await
            .expect("commits");
        writer.shutdown(Duration::from_secs(2)).await;
        let content: Vec<String> = inserter
            .calls
            .lock()
            .expect("mutex")
            .iter()
            .filter(|(kinds, _)| kinds.contains(&MetricLandingRow::KIND_FLOAT))
            .map(|(_, token)| token.clone())
            .collect();
        assert_eq!(content.len(), 1, "encoding {i}: one content block");
        tokens.push(content[0].clone());
        std::fs::remove_dir_all(&root).ok();
    }
    assert_eq!(tokens[0], tokens[1], "protobuf and JSON carry one token");
}

/// A `BlockInserter` that records each call's row kinds and token, then
/// answers `Ok`.
#[derive(Default)]
struct TokenRecorder {
    calls: Mutex<Vec<(Vec<u8>, String)>>,
}

impl BlockInserter<MetricLandingRow> for TokenRecorder {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [MetricLandingRow],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.insert_with(table, rows, &QUERY_SETTINGS_NONE)
    }

    fn insert_with<'a>(
        &'a self,
        _table: &'a str,
        rows: &'a [MetricLandingRow],
        extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        let token = extra
            .get("insert_deduplication_token")
            .unwrap_or_default()
            .to_string();
        self.calls
            .lock()
            .expect("mutex")
            .push((rows.iter().map(|r| r.kind).collect(), token));
        Box::pin(async { Ok(()) })
    }
}

/// **2-U9 (issue #494 part 1b): a push's descriptors go in a block of their
/// own, under a minted token.** `P` is two inserts: its content block, under
/// the content token and with no descriptor, and its descriptor block, `D`
/// alone, under a minted token. The suppressed repeat, after the cache is
/// forgotten, sends `D` alone under another minted token. A push of
/// descriptors alone is one insert and is answered by it.
#[tokio::test]
async fn a_pushs_descriptors_go_in_a_block_of_their_own() {
    let root = spool_root("descriptor-block");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&WriterConfig::default(), &root, inserter.clone());
    answer_of(
        &writer,
        &no_tenant(),
        p_push(1_000, 1.0, "h"),
        PushHeaders::default(),
    )
    .await
    .expect("commits");
    wait_for(|| inserter.call_count() == 2 && writer.metrics().queue_bytes == 0).await;
    assert_eq!(inserter.call_count(), 2, "P is two inserts");
    let content = calls_holding(&inserter, 0);
    let descriptor = calls_holding(&inserter, 3);
    assert_eq!(content.len(), 1);
    assert_eq!(descriptor.len(), 1);
    assert_ne!(
        content, descriptor,
        "the descriptor rides a block of its own"
    );
    assert!(is_content_token(&token_of(
        &inserter.settings_of(content[0])
    )));
    assert_eq!(kinds(&inserter.rows_of(descriptor[0])), vec![3], "D alone");
    let d_token = token_of(&inserter.settings_of(descriptor[0]));
    assert!(is_minted_token(&d_token), "a minted token: {d_token}");

    writer.forget_sent_descriptors_for_test();
    answer_of(
        &writer,
        &no_tenant(),
        p_push(1_000, 1.0, "h"),
        PushHeaders::default(),
    )
    .await
    .expect("the repeat is answered the original's success");
    wait_for(|| inserter.call_count() == 3 && writer.metrics().queue_bytes == 0).await;
    assert_eq!(
        inserter.call_count(),
        3,
        "the suppressed repeat sends D alone"
    );
    assert_eq!(kinds(&inserter.rows_of(2)), vec![3]);
    let again = token_of(&inserter.settings_of(2));
    assert!(
        is_minted_token(&again) && again != d_token,
        "another minted token: {again}"
    );
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();

    let root = spool_root("descriptors-alone");
    let poisoned = MockInserter::always(Act::Poison);
    let cold = writer_with(&WriterConfig::default(), &root, poisoned.clone());
    let mut alone = p_push(1_000, 1.0, "h");
    alone.samples.clear();
    alone.series.clear();
    let answer = answer_of(&cold, &no_tenant(), alone, PushHeaders::default()).await;
    assert_eq!(poisoned.call_count(), 1, "one insert");
    assert!(
        answer.is_err(),
        "answered by its own insert's failure: {answer:?}"
    );
    cold.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// **2-U12 (issue #494 part 1b): with the suppression index off, the same
/// content still carries one token**, so ClickHouse drops the repeat.
#[tokio::test]
async fn with_the_index_off_the_same_content_carries_one_token() {
    let root = spool_root("dedup-off-token");
    let mut runtime = runtime_at(&WriterConfig::default(), &root);
    runtime.ingest_dedup = false;
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_at(runtime, inserter.clone());
    for _ in 0..2 {
        answer_of(
            &writer,
            &no_tenant(),
            batch_for("m", 1, 1_000, true),
            PushHeaders::default(),
        )
        .await
        .expect("commits");
    }
    assert_eq!(inserter.call_count(), 2, "two inserts");
    let first = token_of(&inserter.settings_of(0));
    assert!(
        is_content_token(&first),
        "the content token's form: {first}"
    );
    assert_eq!(token_of(&inserter.settings_of(1)), first, "one token");
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// **2-U14 (iii), the writer's half (issue #494 part 1b): what is not a row
/// is not the content.** Two writers admitting pushes that differ only in
/// their rejected points, rejection message and collisions send one token.
#[tokio::test]
async fn rejections_and_collisions_are_not_the_content() {
    let mut tokens = Vec::new();
    for (i, (rejected, message, collisions)) in [
        (0u64, None, 0u64),
        (3, Some("three dropped".to_string()), 2),
    ]
    .into_iter()
    .enumerate()
    {
        let mut batch = batch_for("m", 1, 1_000, true);
        batch.rejected = rejected;
        batch.rejected_message = message;
        batch.collisions = collisions;
        let root = spool_root(&format!("not-content-{i}"));
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_with(&WriterConfig::default(), &root, inserter.clone());
        answer_of(&writer, &no_tenant(), batch, PushHeaders::default())
            .await
            .expect("commits");
        writer.shutdown(Duration::from_secs(2)).await;
        tokens.push(content_token(&inserter));
        std::fs::remove_dir_all(&root).ok();
    }
    assert_eq!(tokens[0], tokens[1]);
}

/// A `BlockInserter` that parks each call on the gate its rows choose — the
/// descriptor gate for a block holding a kind-3 row, the content gate for any
/// other — then answers the next step of its script (the last repeating).
struct KindGated {
    content: tokio::sync::Semaphore,
    descriptor: tokio::sync::Semaphore,
    script: Vec<Act>,
    calls: AtomicUsize,
    kinds: Mutex<Vec<Vec<u8>>>,
}

impl KindGated {
    fn new(script: Vec<Act>) -> Arc<Self> {
        Arc::new(KindGated {
            content: tokio::sync::Semaphore::new(0),
            descriptor: tokio::sync::Semaphore::new(0),
            script,
            calls: AtomicUsize::new(0),
            kinds: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn kinds_of(&self, call: usize) -> Vec<u8> {
        self.kinds.lock().expect("mutex")[call].clone()
    }
}

impl BlockInserter<MetricLandingRow> for KindGated {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [MetricLandingRow],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.insert_with(table, rows, &QUERY_SETTINGS_NONE)
    }

    fn insert_with<'a>(
        &'a self,
        _table: &'a str,
        rows: &'a [MetricLandingRow],
        _extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let mut k: Vec<u8> = rows.iter().map(|r| r.kind).collect();
        k.sort_unstable();
        let descriptor = k.contains(&MetricLandingRow::KIND_METADATA);
        self.kinds.lock().expect("mutex").push(k);
        let act = *self
            .script
            .get(call)
            .or_else(|| self.script.last())
            .expect("a script");
        Box::pin(async move {
            let gate = if descriptor {
                &self.descriptor
            } else {
                &self.content
            };
            gate.acquire().await.expect("never closed").forget();
            match act {
                Act::Ok => Ok(()),
                Act::Uncertain => Err(ChError::InsertUncertain("mock uncertain".to_string())),
                Act::Poison => Err(ChError::Decode("mock poison".to_string())),
                other => panic!("KindGated does not script {other:?}"),
            }
        })
    }
}

static QUERY_SETTINGS_NONE: std::sync::LazyLock<QuerySettings> =
    std::sync::LazyLock::new(QuerySettings::new);

/// What [`mixed_push`]'s two blocks are charged under a two-byte tenant: its
/// content block holds four rows (164 bytes of buffers), its descriptor
/// block one (the descriptor's 14), each with one block's overhead and the
/// tenant's bytes: the buffers, the rows that hold them, and the block.
fn mixed_push_block_charges(tenant_bytes: u64) -> (u64, u64) {
    let overhead = landing_block_overhead_bytes::<MetricLandingRow>();
    (
        164 + 4 * LANDING_ROW_SLOT_BYTES + overhead + tenant_bytes,
        14 + LANDING_ROW_SLOT_BYTES + overhead + tenant_bytes,
    )
}

/// **2-U15 (issue #494 part 1b): each block is charged its own rows and the
/// tenant string, and releases its own charge when it settles**, in either
/// order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_block_releases_its_own_charge() {
    let (content, descriptor) = mixed_push_block_charges(2);
    for content_first in [true, false] {
        let root = spool_root("own-charge");
        let mut runtime = runtime_at(&unbatched(), &root);
        runtime.metrics_landing_inserters = 2;
        let inserter = KindGated::new(vec![Act::Ok]);
        let writer = MetricWriter::with_landing_inserter_and_runtime(
            inserter.clone(),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );
        writer
            .admit(
                &tenant_named("t1"),
                mixed_push(1_000, 7, true),
                PushHeaders::default(),
            )
            .expect("admitted");
        wait_for(|| inserter.call_count() == 2).await;
        let (first, left) = if content_first {
            inserter.content.add_permits(1);
            (content, descriptor)
        } else {
            inserter.descriptor.add_permits(1);
            (descriptor, content)
        };
        let full = writer.metrics().queue_bytes;
        wait_for(|| writer.metrics().queue_bytes != full).await;
        assert_eq!(
            writer.metrics().queue_bytes,
            left,
            "content first {content_first}: the parked block's charge alone is held \
             (the settled one released {first})"
        );
        inserter.content.add_permits(1);
        inserter.descriptor.add_permits(1);
        wait_for(|| writer.metrics().queue_bytes == 0).await;
        assert_eq!(writer.metrics().queue_bytes, 0);
        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    }
}

/// **2-U16 (issue #494 part 1b): a push is admitted only if both its blocks
/// fit, and a refused push reserves nothing.** It cannot tell one reservation
/// of the sum from two with a rollback; the code review checks the single
/// reservation.
#[tokio::test]
async fn a_push_is_admitted_only_if_both_blocks_fit() {
    let (content, descriptor) = mixed_push_block_charges(2);
    for (limit, admitted) in [
        (content + descriptor - 1, false),
        (content + descriptor, true),
    ] {
        let root = spool_root("both-fit");
        let mut runtime = runtime_at(&WriterConfig::default(), &root);
        runtime.queue_bytes_limit = limit;
        let inserter = MockInserter::always(Act::Ok);
        let writer = writer_at(runtime, inserter.clone());
        let result = writer.admit(
            &tenant_named("t1"),
            mixed_push(1_000, 7, true),
            PushHeaders::default(),
        );
        if admitted {
            result.expect("both blocks fit");
            wait_for(|| inserter.call_count() == 2 && writer.metrics().queue_bytes == 0).await;
            assert_eq!(inserter.call_count(), 2, "two inserts");
        } else {
            assert!(
                matches!(result, Err(AdmitRefusal::Backpressure)),
                "refused as backpressure at {limit}: {result:?}"
            );
            assert_eq!(inserter.call_count(), 0);
            assert_eq!(writer.metrics().queue_bytes, 0);
        }
        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    }
}

/// **2-U17 (issue #494 part 1b): a descriptor whose own block failed is sent
/// again**, though the push it came with was answered success.
#[tokio::test]
async fn a_descriptor_whose_own_block_failed_goes_with_the_next_push() {
    let cfg = WriterConfig {
        metrics_landing_inserters: 1,
        ..Default::default()
    };
    let root = spool_root("descriptor-poison");
    let inserter = MockInserter::new(vec![
        Step::now(Act::Ok),
        Step::now(Act::Poison),
        Step::now(Act::Ok),
        Step::now(Act::Ok),
    ]);
    let writer = writer_with(&cfg, &root, inserter.clone());
    answer_of(
        &writer,
        &no_tenant(),
        mixed_push(1_000, 7, true),
        PushHeaders::default(),
    )
    .await
    .expect("P is answered by its samples insert");
    wait_for(|| spool_records(&root, "poison").len() == 1).await;
    assert_eq!(
        spool_records(&root, "poison").len(),
        1,
        "the descriptor block was filed"
    );
    let before = inserter.call_count();
    answer_of(
        &writer,
        &no_tenant(),
        mixed_push(1_001, 7, true),
        PushHeaders::default(),
    )
    .await
    .expect("P2 commits");
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    assert!(
        (before..inserter.call_count()).any(|c| holds_kind(&inserter.rows_of(c), 3)),
        "P2's inserts include the descriptor again"
    );
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

// -- issue #913 part 3a: metrics pushes are batched -------------------------

/// Records every insert's rows, and refuses (a non-retryable error) every
/// insert that holds a descriptor row.
struct DescriptorRefuser {
    calls: Mutex<Vec<Vec<MetricLandingRow>>>,
}

impl DescriptorRefuser {
    fn new() -> Arc<Self> {
        Arc::new(DescriptorRefuser {
            calls: Mutex::new(Vec::new()),
        })
    }

    /// Each insert as its members in row order: `S<name>` for a push's
    /// samples and registrations, `D<name>` for a descriptor.
    fn members(&self) -> Vec<Vec<String>> {
        self.calls
            .lock()
            .expect("mutex")
            .iter()
            .map(|rows| {
                let mut out: Vec<String> = Vec::new();
                for row in rows {
                    let tag = if row.kind == MetricLandingRow::KIND_METADATA {
                        format!("D{}", row.metric_name)
                    } else {
                        format!("S{}", row.metric_name)
                    };
                    if out.last() != Some(&tag) {
                        out.push(tag);
                    }
                }
                out
            })
            .collect()
    }
}

impl BlockInserter<MetricLandingRow> for DescriptorRefuser {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [MetricLandingRow],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.insert_with(table, rows, &QUERY_SETTINGS_NONE)
    }

    fn insert_with<'a>(
        &'a self,
        _table: &'a str,
        rows: &'a [MetricLandingRow],
        _extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        let refused = rows
            .iter()
            .any(|r| r.kind == MetricLandingRow::KIND_METADATA);
        self.calls.lock().expect("mutex").push(rows.to_vec());
        Box::pin(async move {
            if refused {
                Err(ChError::Decode("a descriptor refused".to_string()))
            } else {
                Ok(())
            }
        })
    }
}

/// One float sample of a new series `name` at `unix_milli`, and its
/// descriptor when `descriptor` is set.
fn named_push(name: &str, fingerprint: u128, unix_milli: i64, descriptor: bool) -> ParsedMetrics {
    let mut out = batch_for(name, fingerprint, unix_milli, true);
    if descriptor {
        out.metadata.push(MetricMetadata {
            metric_name: Arc::from(name),
            metric_type: "gauge".to_string(),
            help: String::new(),
            unit: String::new(),
            updated_ns: 1,
        });
    }
    out
}

/// **3a-U3.** A descriptors insert travels alone. One worker; queued before
/// it takes one: a descriptors-only push `d0`, then two sync pushes `s1` and
/// `s2`, each with a sample and a due descriptor, so the queue is D0, S1,
/// D1, S2, D2. Every insert holding a descriptor is refused. D0 is a batch
/// of one; S1 and S2 share one insert while D1 waits beside it and is then
/// sent alone; D2 is the next batch of one; and the two pushes are answered
/// by their samples.
#[tokio::test]
async fn a_descriptor_failure_leaves_the_samples_answer() {
    let root = spool_root("3a-descriptor-alone");
    let mut runtime = runtime_at(&WriterConfig::default(), &root);
    runtime.landing_batch = Duration::from_millis(1_000);
    runtime.metrics_landing_retries = 0;
    runtime.metrics_landing_inserters = 1;
    let inserter = DescriptorRefuser::new();
    let writer = MetricWriter::with_landing_inserter_and_runtime(
        inserter.clone(),
        runtime,
        BUCKET_MS,
        MetricWriterTables::metrics_default(),
    );
    let ms = epoch_millis();
    let d0 = ParsedMetrics {
        metadata: named_push("d0", 10, ms, true).metadata,
        ..Default::default()
    };
    let d0 = writer
        .admit_flush(&no_tenant(), d0, PushHeaders::default())
        .expect("d0 admitted");
    let s1 = writer
        .admit_flush(
            &no_tenant(),
            named_push("s1", 11, ms, true),
            PushHeaders::default(),
        )
        .expect("s1 admitted");
    let s2 = writer
        .admit_flush(
            &no_tenant(),
            named_push("s2", 12, ms, true),
            PushHeaders::default(),
        )
        .expect("s2 admitted");
    let answers = tokio::time::timeout(Duration::from_secs(30), async {
        (d0.await, s1.await, s2.await)
    })
    .await
    .expect("every push is answered");
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    let members = inserter.members();
    assert_eq!(
        members,
        vec![
            vec!["Dd0".to_string()],
            vec!["Ss1".to_string(), "Ss2".to_string()],
            vec!["Ds1".to_string()],
            vec!["Ds2".to_string()],
        ],
        "the inserts, in order"
    );
    for insert in &members {
        assert!(
            insert.iter().all(|m| m.starts_with('D')) || insert.iter().all(|m| m.starts_with('S')),
            "an insert mixes a descriptor with other rows: {insert:?}"
        );
    }
    assert!(answers.0.is_err(), "d0 is answered by its own insert");
    assert!(
        answers.1.is_ok(),
        "s1 is answered by its samples: {:?}",
        answers.1
    );
    assert!(
        answers.2.is_ok(),
        "s2 is answered by its samples: {:?}",
        answers.2
    );
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A push named `name` of one series with one float sample on each UTC day
/// from `first` to `last`, days counted from 2024-10-04 (day 20,000).
fn push_over_days(name: &str, fingerprint: u128, first: i64, last: i64) -> ParsedMetrics {
    let mut out = batch_for(name, fingerprint, 0, true);
    out.samples = (first..=last)
        .map(|d| MetricPoint {
            metric_name: Arc::from(name),
            fingerprint: Fingerprint::from_raw(fingerprint),
            unix_milli: (20_000 + d) * 86_400_000,
            value: 1.0,
        })
        .collect();
    out
}

/// The metric names of `rows`' sample rows (kind 0), in row order, one entry
/// per run.
fn sample_names(rows: &[serde_json::Value]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for row in rows_of_kind(rows, 0) {
        let name = row["metric_name"].as_str().expect("a name").to_string();
        if out.last() != Some(&name) {
            out.push(name);
        }
    }
    out
}

/// One 3a-U4 run on a fresh writer with one worker and a 1 s window: two
/// pushes admitted together, on days `a` and `b`. Returns each insert's
/// sample metric names.
async fn hundred_days_case(tag: &str, a: (i64, i64), b: (i64, i64)) -> Vec<Vec<String>> {
    let root = spool_root(&format!("3a-hundred-days-{tag}"));
    let mut runtime = runtime_at(&WriterConfig::default(), &root);
    runtime.landing_batch = Duration::from_millis(1_000);
    runtime.metrics_landing_inserters = 1;
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_at(runtime, inserter.clone());
    let mut waits = Vec::new();
    for (name, fingerprint, (first, last)) in [("u4_a", 21, a), ("u4_b", 22, b)] {
        waits.push(
            writer
                .admit_flush(
                    &no_tenant(),
                    push_over_days(name, fingerprint, first, last),
                    PushHeaders::default(),
                )
                .expect("admitted"),
        );
    }
    for wait in waits {
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("answered")
            .expect("committed");
    }
    let inserts = (0..inserter.call_count())
        .map(|c| sample_names(&inserter.rows_of(c)))
        .collect();
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
    inserts
}

/// **3a-U4.** A metrics batch closes before its UTC-date span would pass
/// 100 days: pushes on days 0–59 and 40–100, admitted together, are two
/// inserts; on days 0–59 and 40–99, one.
#[tokio::test]
async fn a_metrics_batch_spans_at_most_one_hundred_days() {
    let names = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        hundred_days_case("over", (0, 59), (40, 100)).await,
        vec![names(&["u4_a"]), names(&["u4_b"])],
        "days 0-100: two inserts, one push each"
    );
    assert_eq!(
        hundred_days_case("within", (0, 59), (40, 99)).await,
        vec![names(&["u4_a", "u4_b"])],
        "days 0-99: one insert"
    );
}

/// **3a-U5.** Eight sync pushes `p0`-`p7` of ten samples each, on distinct
/// series, admitted before any worker takes one, with the default four
/// workers: four inserts, pairs `[p0, p1]`, `[p2, p3]`, `[p4, p5]` and
/// `[p6, p7]` in some order, each 20 sample rows and 20 registrations and
/// nothing else, and every push answered `Ok`.
#[tokio::test]
async fn eight_pushes_admitted_together_are_four_pairs() {
    let root = spool_root("3a-eight-pushes");
    let mut runtime = runtime_at(&WriterConfig::default(), &root);
    runtime.landing_batch = Duration::from_millis(1_000);
    assert_eq!(runtime.metrics_landing_inserters, 4, "the default workers");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_at(runtime, inserter.clone());
    let ms = epoch_millis();
    let names: Vec<String> = (0..8).map(|p| format!("u5_{p}")).collect();
    let mut waits = Vec::new();
    for (p, name) in names.iter().enumerate() {
        let mut batch = ParsedMetrics::default();
        for j in 0..10u128 {
            let fingerprint = 1_000 + 10 * p as u128 + j;
            let one = batch_for(name, fingerprint, ms, true);
            batch.samples.extend(one.samples);
            batch.series.extend(one.series);
        }
        waits.push(
            writer
                .admit_flush(&no_tenant(), batch, PushHeaders::default())
                .expect("admitted"),
        );
    }
    for wait in waits {
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("answered")
            .expect("every push is answered Ok");
    }
    let calls = inserter.call_count();
    assert_eq!(calls, 4, "four inserts");
    let mut pairs = Vec::new();
    for c in 0..calls {
        let rows = inserter.rows_of(c);
        assert_eq!(
            rows_of_kind(&rows, 0).len(),
            20,
            "insert {c}: 20 sample rows"
        );
        assert_eq!(
            rows_of_kind(&rows, 2).len(),
            20,
            "insert {c}: 20 registrations"
        );
        assert_eq!(rows.len(), 40, "insert {c}: nothing else");
        pairs.push(sample_names(&rows));
    }
    pairs.sort();
    assert_eq!(
        pairs,
        names.chunks(2).map(<[String]>::to_vec).collect::<Vec<_>>(),
        "four inserts, each a pair of consecutive pushes"
    );
    assert_eq!(inserter.tables(), vec![LANDING.to_string(); calls]);
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

/// `Pr`: one OTLP metric, a delta `Sum` of two points, which the parser
/// rejects whole while keeping its descriptor.
fn rejected_delta_sum() -> ParsedMetrics {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
        metric, number_data_point,
    };
    use pulsus_write::protocols::otlp_metrics::{self, MetricIngestSettings};
    let now_ns = epoch_millis() * 1_000_000;
    let point = |offset: i64, v: f64| NumberDataPoint {
        time_unix_nano: (now_ns - offset) as u64,
        value: Some(number_data_point::Value::AsDouble(v)),
        ..Default::default()
    };
    let req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "requests_total".to_string(),
                    data: Some(metric::Data::Sum(Sum {
                        data_points: vec![point(2_000_000_000, 1.0), point(1_000_000_000, 2.0)],
                        aggregation_temporality: AggregationTemporality::Delta as i32,
                        is_monotonic: true,
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let parsed = otlp_metrics::parse(&req, now_ns, MetricIngestSettings::default())
        .expect("within the expansion budget");
    assert_eq!(parsed.rejected, 2, "both points rejected");
    assert_eq!(parsed.metadata.len(), 1, "the descriptor kept");
    assert!(parsed.samples.is_empty());
    parsed
}

/// **2-U18 (issue #494 part 1b): a push of descriptors alone is answered by
/// its own insert, and an uncertain one is admitted again.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_descriptors_only_push_waits_for_its_insert_and_is_replay_safe() {
    for (run, script) in [
        ("ok", vec![Act::Ok]),
        ("uncertain", vec![Act::Uncertain, Act::Ok]),
    ] {
        let root = spool_root(&format!("descriptors-only-{run}"));
        let mut runtime = runtime_at(&WriterConfig::default(), &root);
        runtime.metrics_landing_retries = 0;
        let inserter = KindGated::new(script);
        let writer = MetricWriter::with_landing_inserter_and_runtime(
            inserter.clone(),
            runtime,
            BUCKET_MS,
            MetricWriterTables::metrics_default(),
        );
        let mut wait = Box::pin(
            writer
                .admit_flush(&no_tenant(), rejected_delta_sum(), PushHeaders::default())
                .expect("admitted"),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut wait)
                .await
                .is_err(),
            "{run}: the answer waits for the parked insert"
        );
        inserter.descriptor.add_permits(1);
        let answer = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("answered");
        assert_eq!(inserter.call_count(), 1);
        assert_eq!(inserter.kinds_of(0), vec![MetricLandingRow::KIND_METADATA]);
        if run == "ok" {
            answer.expect("answered by its insert's success");
        } else {
            assert!(answer.is_err(), "answered by its insert's failure");
            inserter.descriptor.add_permits(1);
            let retry = answer_of(
                &writer,
                &no_tenant(),
                rejected_delta_sum(),
                PushHeaders::default(),
            )
            .await;
            assert!(
                retry.is_ok(),
                "the retry is admitted and answered by its own insert: {retry:?}"
            );
            assert_eq!(inserter.call_count(), 2, "the retry made an insert");
        }
        writer.shutdown(Duration::from_secs(2)).await;
        std::fs::remove_dir_all(&root).ok();
    }
}

/// A `BlockInserter` that parks every call whose rows name `metric`, then
/// answers `Ok`; any other call answers `Ok` at once.
struct ParksMetric {
    metric: &'static str,
    gate: tokio::sync::Semaphore,
    calls: AtomicUsize,
    kinds: Mutex<Vec<Vec<u8>>>,
}

impl BlockInserter<MetricLandingRow> for ParksMetric {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [MetricLandingRow],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.insert_with(table, rows, &QUERY_SETTINGS_NONE)
    }

    fn insert_with<'a>(
        &'a self,
        _table: &'a str,
        rows: &'a [MetricLandingRow],
        _extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut k: Vec<u8> = rows.iter().map(|r| r.kind).collect();
        k.sort_unstable();
        self.kinds.lock().expect("mutex").push(k);
        let park = rows.iter().any(|r| r.metric_name == self.metric);
        Box::pin(async move {
            if park {
                self.gate.acquire().await.expect("never closed").forget();
            }
            Ok(())
        })
    }
}

/// [`mixed_push`] for metric `n`, fingerprint 2: the same byte figures.
fn mixed_push_n() -> ParsedMetrics {
    let mut out = mixed_push(1_000, 7, true);
    let name: Arc<str> = Arc::from("n");
    out.samples[0].metric_name = name.clone();
    out.samples[0].fingerprint = Fingerprint::from_raw(2);
    out.hist_samples[0].metric_name = name.clone();
    out.hist_samples[0].fingerprint = Fingerprint::from_raw(2);
    out.series = vec![bare_series("n", 2)];
    out.metadata[0].metric_name = name;
    out
}

/// **2-U19 (issue #494 part 1b): a suppressed repeat's descriptor block takes
/// a reservation of its own** (§3.1 rows 6 and 7): with no room it is refused
/// `429` and inserts nothing; with room it inserts the descriptor and is
/// answered the original's success.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suppressed_repeats_descriptors_need_room_of_their_own() {
    let (content, descriptor) = mixed_push_block_charges(0);
    let root = spool_root("suppressed-room");
    let mut runtime = runtime_at(&WriterConfig::default(), &root);
    runtime.metrics_landing_inserters = 2;
    runtime.queue_bytes_limit = content + descriptor + descriptor - 1;
    let inserter = Arc::new(ParksMetric {
        metric: "n",
        gate: tokio::sync::Semaphore::new(0),
        calls: AtomicUsize::new(0),
        kinds: Mutex::new(Vec::new()),
    });
    let writer = MetricWriter::with_landing_inserter_and_runtime(
        inserter.clone(),
        runtime,
        BUCKET_MS,
        MetricWriterTables::metrics_default(),
    );
    answer_of(
        &writer,
        &no_tenant(),
        mixed_push(1_000, 7, true),
        PushHeaders::default(),
    )
    .await
    .expect("P commits");
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    writer.forget_sent_descriptors_for_test();
    writer
        .admit(&no_tenant(), mixed_push_n(), PushHeaders::default())
        .expect("G is admitted");
    wait_for(|| inserter.calls.load(Ordering::SeqCst) == 4).await;
    assert_eq!(
        writer.metrics().queue_bytes,
        content + descriptor,
        "G's two blocks are held"
    );
    let calls = inserter.calls.load(Ordering::SeqCst);

    let refused = writer.admit_flush(
        &no_tenant(),
        mixed_push(1_000, 7, true),
        PushHeaders::default(),
    );
    assert!(
        matches!(refused, Err(AdmitRefusal::Backpressure)),
        "no room for the repeat's descriptor block: {:?}",
        refused.err()
    );
    assert_eq!(inserter.calls.load(Ordering::SeqCst), calls, "no insert");

    inserter.gate.add_permits(2);
    wait_for(|| writer.metrics().queue_bytes == 0).await;
    let before = inserter.calls.load(Ordering::SeqCst);
    answer_of(
        &writer,
        &no_tenant(),
        mixed_push(1_000, 7, true),
        PushHeaders::default(),
    )
    .await
    .expect("the repeat is answered the original's success");
    wait_for(|| inserter.calls.load(Ordering::SeqCst) == before + 1).await;
    assert_eq!(
        inserter.calls.load(Ordering::SeqCst),
        before + 1,
        "one insert"
    );
    assert_eq!(
        inserter.kinds.lock().expect("mutex")[before],
        vec![MetricLandingRow::KIND_METADATA],
        "of kind-3 rows"
    );
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}

// -- issue #494 part 2: the 100-date ceiling --------------------------

/// One UTC day in milliseconds.
const MS_PER_DAY: i64 = 86_400_000;

/// An hour into UTC day `day` after a fixed one.
fn ms_on_day(day: i64) -> i64 {
    (1_700_000_000_000 / MS_PER_DAY + day) * MS_PER_DAY + 3_600_000
}

/// A metrics push of one shape on `days` UTC dates: float samples alone,
/// histogram samples alone, or float samples on the first 100 dates and
/// exemplars on the rest.
fn push_on_dates(shape: &str, days: i64, descriptor: Option<i64>) -> ParsedMetrics {
    let mut out = ParsedMetrics {
        series: vec![bare_series("m", 1)],
        ..Default::default()
    };
    for day in 0..days {
        let unix_milli = ms_on_day(day);
        match shape {
            "float" => out.samples.push(MetricPoint {
                metric_name: Arc::from("m"),
                fingerprint: Fingerprint::from_raw(1),
                unix_milli,
                value: 1.0,
            }),
            "histogram" => out.hist_samples.push(HistogramPoint {
                metric_name: Arc::from("m"),
                fingerprint: Fingerprint::from_raw(1),
                unix_milli,
                histogram: one_bucket_hist(5.0),
            }),
            "exemplar" => {
                // The float samples stop at 100 dates; one exemplar sits on
                // the first date and one on each date past the samples.
                if day < 100 {
                    out.samples.push(MetricPoint {
                        metric_name: Arc::from("m"),
                        fingerprint: Fingerprint::from_raw(1),
                        unix_milli,
                        value: 1.0,
                    });
                }
                if day == 0 || day >= 100 {
                    out.exemplars.push(ExemplarPoint {
                        metric_name: Arc::from("m"),
                        fingerprint: Fingerprint::from_raw(1),
                        unix_milli,
                        value: 1.0,
                        trace_id: [7; 16],
                        span_id: [7; 8],
                        labels: LabelSet::from_normalized(Vec::<(String, String)>::new()).0,
                        histogram: false,
                    });
                }
            }
            other => panic!("no shape {other}"),
        }
    }
    if let Some(updated_ns) = descriptor {
        out.metadata.push(MetricMetadata {
            metric_name: Arc::from("m"),
            metric_type: "gauge".to_string(),
            help: "help".to_string(),
            unit: String::new(),
            updated_ns,
        });
    }
    out
}

/// **2-U15 (metrics).** A metrics push whose samples, histogram samples or
/// exemplars fall on 100 UTC dates is admitted; on 101 it is refused whole,
/// with no claim left behind and nothing reserved or queued.
#[tokio::test]
async fn a_metrics_push_over_one_hundred_dates_is_refused_whole() {
    for shape in ["float", "histogram", "exemplar"] {
        for (days, admitted) in [(100i64, true), (101, false)] {
            let name = format!("{shape} on {days} dates");
            let root = spool_root(&format!("dates-{shape}-{days}"));
            let inserter = MockInserter::always(Act::Ok);
            let writer = writer_with(&WriterConfig::default(), &root, inserter.clone());
            let outcome = writer.admit_flush(
                &no_tenant(),
                push_on_dates(shape, days, None),
                PushHeaders::default(),
            );
            if admitted {
                outcome
                    .unwrap_or_else(|e| panic!("{name}: admitted: {e:?}"))
                    .await
                    .unwrap_or_else(|e| panic!("{name}: stored: {e:?}"));
                assert!(inserter.call_count() >= 1, "{name}");
            } else {
                let err = outcome.expect_err("101 dates are refused");
                assert!(
                    matches!(
                        err,
                        AdmitRefusal::PushTooManyDays {
                            days: 101,
                            day_limit: 100
                        }
                    ),
                    "{name}: refused PushTooManyDays {{ days: 101, day_limit: 100 }}: {err:?}"
                );
                assert_eq!(
                    writer.metrics().queue_bytes,
                    0,
                    "{name}: nothing is reserved"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert_eq!(inserter.call_count(), 0, "{name}: nothing is queued");
                let identity = pulsus_write::metric_identity(
                    &push_on_dates(shape, days, None),
                    &PushHeaders::default(),
                    &no_tenant(),
                );
                assert!(
                    matches!(
                        writer
                            .dedup()
                            .expect("suppression is on")
                            .admit(identity, pulsus_write::WaitMode::None),
                        pulsus_write::Admission::Admit(_)
                    ),
                    "{name}: no claim is left"
                );
            }
            writer.shutdown(Duration::from_secs(2)).await;
            std::fs::remove_dir_all(&root).ok();
        }
    }
}

/// **2-U15 (descriptors).** A metrics push on 101 dates carrying a due
/// descriptor is refused, and the descriptor stays due: the next push
/// carrying it sends it.
#[tokio::test]
async fn a_refused_push_leaves_its_descriptor_due() {
    let root = spool_root("dates-descriptor");
    let inserter = MockInserter::always(Act::Ok);
    let writer = writer_with(&WriterConfig::default(), &root, inserter.clone());
    let err = writer
        .admit_flush(
            &no_tenant(),
            push_on_dates("float", 101, Some(1)),
            PushHeaders::default(),
        )
        .expect_err("101 dates are refused");
    assert!(
        matches!(
            err,
            AdmitRefusal::PushTooManyDays {
                days: 101,
                day_limit: 100
            }
        ),
        "{err:?}"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        inserter.call_count(),
        0,
        "the descriptor is not queued either"
    );
    writer
        .admit_flush(
            &no_tenant(),
            push_on_dates("float", 1, Some(1)),
            PushHeaders::default(),
        )
        .expect("one date is admitted")
        .await
        .expect("and stored");
    let descriptors: usize = (0..inserter.call_count())
        .map(|call| rows_of_kind(&inserter.rows_of(call), 3).len())
        .sum();
    assert_eq!(descriptors, 1, "the next push still sends the descriptor");
    writer.shutdown(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&root).ok();
}
