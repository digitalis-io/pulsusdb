//! Issue #917: the memory route for PromQL instant requests and range
//! evaluations.
//!
//! An instant request or range evaluation whose every selector names one
//! metric the label cache lists, that no rollup level serves, and whose
//! whole window lies in what every member's recent store vouches for, is
//! answered from those stores: its
//! series resolve in the label cache, their samples come from this server's
//! store and from every other member (issue #948) instead of a
//! statement, they merge by the read path's per-millisecond rule, and the
//! evaluation runs in process. No statement is sent. Anything else
//! declines, and today's path answers.

use std::collections::HashMap;
use std::mem::size_of;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::StreamExt;
use pulsus_clickhouse::request_memory;
use pulsus_clickhouse::request_record::{self, Decision, PeerCalls};
use pulsus_model::{Fingerprint, HistogramColumns, LabelSet, Tenant};
use pulsus_promql::{
    Annotations, ByteBound, FetchedSeries, InstantSample, Labels, Point, PromqlError, QueryValue,
    RangeSeries, Sample, SelectorId, SeriesData,
};
use pulsus_recent::members::View;
use pulsus_recent::peer::{Bytes, CallResult, PeerClock, PeerFailure, Peers, TokioClock};
use pulsus_recent::promql::{GatherCounts, Gathered, PromqlStore, Read, Value};
use pulsus_recent::wire::{self, AnswerSink, AnswerStatus, ReadCounts};

use super::exec::{EvalPhase, MetricQueryParams, MetricsEngine, PeerEvent, PlanFacts};
use super::labels::{Access, CompiledMatchers, FallbackReason, LabelledResolution, ListingMark};
use super::matcher::{DataWindow, MatchOp};
use super::sample_rows::{HistSampleRow, SampleRow};
use crate::logql::error::ReadError;
use crate::logql::exec::QueryResult;

/// What one instant request or range evaluation on a server with a route
/// came to: the `outcome` label of `pulsus_recent_requests_total` and
/// `pulsus_recent_range_requests_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Answered from memory.
    Served,
    /// The request asked for explain or `stats`.
    Request,
    /// Membership could not be used: this server is not accepted, another
    /// member is not ready, or its samples call failed or passed the
    /// deadline.
    Peers,
    /// Rule H: a native histogram for a range evaluation's narrowed read
    /// under a histogram accessor.
    Shape,
    /// A rollup level serves the query.
    Rollup,
    /// A selector the label cache does not list as series.
    Resolution,
    /// A read reaches below what the store vouches for.
    Incomplete,
    /// The memory-route slots are closed; never counted while the
    /// process runs.
    Busy,
    /// The request passed `PULSUS_RECENT_REQUEST_LIMIT_BYTES`, or a listed
    /// server refused its answer for the size, and was answered `422`.
    OverLimit,
    /// Planning, the merge or the evaluation failed, or the read path's
    /// own refusal applies; the error is returned with no statement.
    Error,
}

impl Outcome {
    /// Issue #956: the request's memory-route outcome, for the slow query
    /// log: `served`, or `declined` with this outcome as its reason.
    fn note(self) {
        let decision = match self {
            Outcome::Served => Decision {
                outcome: "served",
                reason: None,
            },
            other => Decision {
                outcome: "declined",
                reason: Some(other.label()),
            },
        };
        request_record::note(|n| n.memory = Some(decision));
    }

    /// Every outcome, in the order of [`Outcome::label`].
    pub const ALL: [Outcome; 10] = [
        Outcome::Served,
        Outcome::Request,
        Outcome::Peers,
        Outcome::Shape,
        Outcome::Rollup,
        Outcome::Resolution,
        Outcome::Incomplete,
        Outcome::Busy,
        Outcome::OverLimit,
        Outcome::Error,
    ];

    /// The number of outcomes.
    pub const COUNT: usize = 10;

    /// The `outcome` label.
    pub fn label(self) -> &'static str {
        match self {
            Outcome::Served => "served",
            Outcome::Request => "request",
            Outcome::Peers => "peers",
            Outcome::Shape => "shape",
            Outcome::Rollup => "rollup",
            Outcome::Resolution => "resolution",
            Outcome::Incomplete => "incomplete",
            Outcome::Busy => "busy",
            Outcome::OverLimit => "over_limit",
            Outcome::Error => "error",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Issue #989 step 2.1: how the memory route ended an evaluation the
/// compile found a candidate.
pub(super) enum Recent {
    /// Answered from memory: the result, its annotations and plan facts.
    Served(QueryResult, Annotations, PlanFacts),
    /// Declined: the plan goes on to storage.
    Declined(super::compiled::Planned),
}

/// Issue #914: what the memory route would do with an explain-only request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Memory {
    /// The server has no memory route.
    Off,
    /// Nothing is evaluated, or the plan reads no selector.
    NoSelector,
    /// Every check passes: the route runs, and its own run decides.
    Candidate,
    /// A check sends the request to ClickHouse.
    Declined(Outcome),
}

impl Memory {
    /// The `memory` value of an explain-only answer.
    pub fn label(self) -> String {
        match self {
            Memory::Off => "off".to_string(),
            Memory::NoSelector => "none".to_string(),
            Memory::Candidate => "candidate".to_string(),
            Memory::Declined(o) => format!("declined:{}", o.label()),
        }
    }
}

/// The memory route: the store, its slots and its limit, and the outcome
/// counts. One per process.
pub struct RecentRoute {
    pub store: Arc<PromqlStore>,
    /// `PULSUS_RECENT_MAX_CONCURRENT`.
    slots: Arc<tokio::sync::Semaphore>,
    /// `PULSUS_RECENT_REQUEST_WARN_BYTES`.
    warn_bytes: u64,
    /// `PULSUS_RECENT_REQUEST_LIMIT_BYTES`.
    limit_bytes: u64,
    /// `pulsus_recent_request_warnings_total`.
    warnings: AtomicU64,
    /// The other servers `PULSUS_PEERS` lists; `None` on a single server.
    peers: Option<Arc<Peers>>,
    /// The clock the peer deadline is measured on.
    clock: Arc<dyn PeerClock>,
    outcomes: [AtomicU64; Outcome::COUNT],
    /// `pulsus_recent_range_requests_total`: one per range evaluation.
    range_outcomes: [AtomicU64; Outcome::COUNT],
    /// `pulsus_recent_request_bytes`: per request that reached the gather,
    /// the largest of its predicted and counted bytes.
    request_bytes: pulsus_recent::buckets::Buckets,
    /// TEST SEAM: the most bytes of rows a request held at once before
    /// evaluation.
    held_peak: Arc<AtomicU64>,
    /// TEST SEAM: the last evaluation's byte bound, `(held, charges)`.
    last_bound: std::sync::Mutex<(u64, u64)>,
    /// TEST SEAM: the label-cache resolutions run.
    resolutions: AtomicU64,
}

impl RecentRoute {
    pub fn new(
        store: Arc<PromqlStore>,
        max_concurrent: usize,
        warn_bytes: u64,
        limit_bytes: u64,
        peers: Option<Arc<Peers>>,
    ) -> Self {
        RecentRoute {
            store,
            slots: Arc::new(tokio::sync::Semaphore::new(max_concurrent)),
            warn_bytes,
            limit_bytes,
            warnings: AtomicU64::new(0),
            peers,
            clock: Arc::new(TokioClock),
            outcomes: Default::default(),
            range_outcomes: Default::default(),
            request_bytes: pulsus_recent::buckets::Buckets::new(
                &pulsus_recent::buckets::REQUEST_BYTES_BOUNDS,
            ),
            held_peak: Arc::new(AtomicU64::new(0)),
            last_bound: std::sync::Mutex::new((0, 0)),
            resolutions: AtomicU64::new(0),
        }
    }

    /// `pulsus_recent_request_bytes`.
    pub fn request_bytes(&self) -> &pulsus_recent::buckets::Buckets {
        &self.request_bytes
    }

    /// TEST SEAM: the most bytes of rows any request held at once before
    /// evaluation.
    #[doc(hidden)]
    pub fn held_peak(&self) -> u64 {
        self.held_peak.load(Ordering::Relaxed)
    }

    fn note_held(&self, bytes: u64) {
        self.held_peak.fetch_max(bytes, Ordering::Relaxed);
    }

    /// The slots free now.
    pub fn free_slots(&self) -> usize {
        self.slots.available_permits()
    }

    /// Counts one instant request with `outcome`.
    pub fn count(&self, outcome: Outcome) {
        self.outcomes[outcome.index()].fetch_add(1, Ordering::Relaxed);
        outcome.note();
    }

    /// The instant requests counted with `outcome`.
    pub fn outcome_total(&self, outcome: Outcome) -> u64 {
        self.outcomes[outcome.index()].load(Ordering::Relaxed)
    }

    /// Counts one range evaluation with `outcome`.
    pub fn count_range(&self, outcome: Outcome) {
        self.range_outcomes[outcome.index()].fetch_add(1, Ordering::Relaxed);
        outcome.note();
    }

    /// The range evaluations counted with `outcome`.
    pub fn range_outcome_total(&self, outcome: Outcome) -> u64 {
        self.range_outcomes[outcome.index()].load(Ordering::Relaxed)
    }

    /// Counts one request of `kind` with `outcome`.
    fn count_kind(&self, kind: Kind, outcome: Outcome) {
        match kind {
            Kind::Instant => self.count(outcome),
            Kind::Range => self.count_range(outcome),
        }
    }

    /// TEST SEAM: the last evaluation's byte bound, `(held, charges)`.
    #[doc(hidden)]
    pub fn last_bound(&self) -> (u64, u64) {
        *self.last_bound.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn note_bound(&self, bound: &ByteBound) {
        *self.last_bound.lock().unwrap_or_else(|p| p.into_inner()) =
            (bound.held(), bound.charges());
    }

    /// `PULSUS_RECENT_REQUEST_WARN_BYTES`.
    pub fn warn_bytes(&self) -> u64 {
        self.warn_bytes
    }

    /// `PULSUS_RECENT_REQUEST_LIMIT_BYTES`.
    pub fn limit_bytes(&self) -> u64 {
        self.limit_bytes
    }

    /// `pulsus_recent_request_warnings_total`: requests that passed the
    /// warning threshold.
    pub fn warnings_total(&self) -> u64 {
        self.warnings.load(Ordering::Relaxed)
    }

    /// TEST SEAM: the peer deadline is measured on `clock`.
    #[doc(hidden)]
    pub fn with_clock(mut self, clock: Arc<dyn PeerClock>) -> Self {
        self.clock = clock;
        self
    }

    /// TEST SEAM (issue #948): the label-cache resolutions this route ran.
    #[doc(hidden)]
    pub fn resolutions(&self) -> u64 {
        self.resolutions.load(Ordering::Relaxed)
    }

    /// This server's membership, when it runs.
    pub fn peers(&self) -> Option<&Arc<Peers>> {
        self.peers.as_ref()
    }

    pub(crate) fn clock(&self) -> &Arc<dyn PeerClock> {
        &self.clock
    }

    pub(crate) fn slots(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.slots
    }
}

/// How long the route waits for every other server's samples, from the
/// send.
pub const PEER_DEADLINE: std::time::Duration = std::time::Duration::from_millis(200);

/// The bytes a peer's answer to `counts` makes its caller hold: the rows, their
/// histograms' heap and the unrequested ids.
pub fn gather_bytes(counts: &GatherCounts) -> u64 {
    let nu: usize = counts.unrequested.iter().sum();
    rows_bytes(counts) + (nu * size_of::<Fingerprint>()) as u64
}

/// The bytes this server's own gather of `counts` copies: its rows and their
/// histograms' heap. Its unrequested ids are checked where they lie and
/// copied nowhere.
fn rows_bytes(counts: &GatherCounts) -> u64 {
    let nf: usize = counts.floats.iter().sum();
    let nh: usize = counts.hists.iter().sum();
    (nf * size_of::<SampleRow>() + nh * size_of::<HistSampleRow>()) as u64 + counts.hist_heap_bytes
}

// -- the route (§6) ---------------------------------------------------------

/// One selector the route reads: its id, name, matchers, series ids
/// (ascending), their labels, and the window `(lo, hi]` its samples are
/// read over: a range evaluation's required window, an instant request's
/// fetch window.
struct Selected<'p> {
    id: SelectorId,
    name: String,
    /// The selector's matchers, each regex compiled once for the request;
    /// `None` when the selector reads no series.
    compiled: Option<CompiledMatchers<'p>>,
    ids: Vec<Fingerprint>,
    labels: HashMap<Fingerprint, LabelSet>,
    lo: i64,
    hi: i64,
    /// Rule H: a range evaluation's read that starts later than its fetch
    /// window, under a histogram accessor; it declines (`shape`) when a
    /// source holds a native histogram for it.
    hist_rule: bool,
    /// The metric's name prefix; `None` when the selector reads no series,
    /// and is left out of the reads.
    name_prefix: Option<u32>,
}

/// The rows every source adds, per selector, and what they hold beside
/// the rows: per source and read its unrequested ids.
struct Rows {
    /// Per selector, its float and histogram rows.
    rows: Vec<(Vec<SampleRow>, Vec<HistSampleRow>)>,
    /// Per selector, per source that added a row, where its float and
    /// histogram rows start: each source's rows are one run in order.
    sources: Vec<Vec<(usize, usize)>>,
    /// Per source, per read, the ids it holds under the read's name prefix
    /// that were not asked for.
    unrequested: Vec<Vec<Vec<Fingerprint>>>,
    /// The decoded histograms' heap.
    hist_heap: u64,
    /// Rows from every source, for the merged prediction.
    floats_total: usize,
    hists_total: usize,
    /// The route's held-bytes peak: what the rows hold when they are
    /// dropped, on any path, is recorded there.
    peak: Arc<AtomicU64>,
}

impl Drop for Rows {
    fn drop(&mut self) {
        self.peak.fetch_max(self.counted(), Ordering::Relaxed);
    }
}

impl Rows {
    /// What the rows and unrequested lists hold now, by capacity.
    fn counted(&self) -> u64 {
        let rows: usize = self
            .rows
            .iter()
            .map(|(f, h)| {
                f.capacity() * size_of::<SampleRow>() + h.capacity() * size_of::<HistSampleRow>()
            })
            .sum();
        let ids: usize = self
            .unrequested
            .iter()
            .flatten()
            .map(|v| v.capacity() * size_of::<Fingerprint>())
            .sum();
        (rows + ids) as u64 + self.hist_heap
    }

    /// One sample of this server's store, for selector `of.0`. Before each
    /// next series: past the limit, or told to stop (issue #990), no more.
    fn copy_in(
        &mut self,
        last: &mut Option<(usize, Fingerprint)>,
        limit: u64,
        of: (usize, Fingerprint),
        unix_milli: i64,
        value: Value<'_>,
    ) -> ControlFlow<()> {
        if *last != Some(of) {
            if self.counted() > limit || request_memory::stopped() {
                return ControlFlow::Break(());
            }
            *last = Some(of);
        }
        let (selector, fingerprint) = of;
        let (floats, hists) = &mut self.rows[selector];
        match value {
            Value::Float(bits) => floats.push(SampleRow {
                fingerprint,
                unix_milli,
                value: f64::from_bits(bits),
            }),
            Value::Hist(columns) => {
                let row = hist_row(fingerprint, unix_milli, columns);
                self.hist_heap += hist_row_heap(&row);
                hists.push(row);
            }
        }
        ControlFlow::Continue(())
    }
}

/// One peer's answer, decoded into [`Rows`]: read `i` is selector
/// `of_read[i]`. Admitted by its counts before any row is copied.
struct PeerSink<'a> {
    rows: &'a mut Rows,
    of_read: &'a [usize],
    /// Per read, rule H.
    hist_rule: &'a [bool],
    unrequested: Vec<Vec<Fingerprint>>,
    limit: u64,
    /// The answer was refused by rule H.
    hist_refused: bool,
    /// What the caller would have held with this answer, when that passed
    /// the limit and the answer was refused for it.
    over: Option<u64>,
}

impl AnswerSink for PeerSink<'_> {
    fn counts(&mut self, counts: &[ReadCounts]) -> bool {
        // Rule H: a native histogram for a narrowed read under a histogram
        // accessor.
        if counts
            .iter()
            .zip(self.hist_rule)
            .any(|(c, rule)| *rule && c.hists > 0)
        {
            self.hist_refused = true;
            return false;
        }
        // What the caller will hold once this answer is copied: the rows
        // and ids it holds, and this answer's rows and ids. Its histograms'
        // heap is counted once they are decoded.
        let adds: usize = counts
            .iter()
            .map(|count| {
                count.floats * size_of::<SampleRow>()
                    + count.hists * size_of::<HistSampleRow>()
                    + count.unrequested * size_of::<Fingerprint>()
            })
            .sum();
        let would_hold = self.rows.counted() + adds as u64;
        if !admitted(would_hold, self.limit, adds as u64) {
            self.over = Some(would_hold);
            return false;
        }
        self.unrequested = counts
            .iter()
            .map(|c| Vec::with_capacity(c.unrequested))
            .collect();
        for (i, count) in counts.iter().enumerate() {
            let sel = self.of_read[i];
            let (floats, hists) = &mut self.rows.rows[sel];
            floats.reserve_exact(count.floats);
            hists.reserve_exact(count.hists);
            if count.floats + count.hists > 0 {
                self.rows.sources[sel].push((floats.len(), hists.len()));
            }
            self.rows.floats_total += count.floats;
            self.rows.hists_total += count.hists;
        }
        true
    }

    fn unrequested(&mut self, read: usize, id: Fingerprint) {
        self.unrequested[read].push(id);
    }

    fn float(&mut self, read: usize, id: Fingerprint, at_ms: i64, bits: u64) {
        self.rows.rows[self.of_read[read]].0.push(SampleRow {
            fingerprint: id,
            unix_milli: at_ms,
            value: f64::from_bits(bits),
        });
    }

    fn hist(&mut self, read: usize, id: Fingerprint, at_ms: i64, columns: HistogramColumns) {
        let row = HistSampleRow {
            fingerprint: id,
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
        };
        self.rows.hist_heap += hist_row_heap(&row);
        self.rows.rows[self.of_read[read]].1.push(row);
    }
}

/// Whether a request that would hold `would_hold` bytes, `adds` of them
/// new, may take them: within its own limit, and within what is left of the
/// process's memory (issue #990). Asked before anything is copied.
fn admitted(would_hold: u64, limit: u64, adds: u64) -> bool {
    would_hold <= limit && request_memory::fits(adds)
}

/// The capacity of a vector that `count` items were pushed to: it doubles
/// from four.
fn grown(count: usize) -> usize {
    match count {
        0 => 0,
        _ => count.next_power_of_two().max(4),
    }
}

/// The labels and names a selector's merged series will carry, counted as
/// after the merge, and the slots their vector will take: it holds at most
/// one series per resolved id.
fn label_and_slot_bytes(sel: &Selected<'_>) -> u64 {
    let named = |labels| resolved_label_bytes(labels) + sel.name.len() as u64;
    (grown(sel.labels.len()) * size_of::<FetchedSeries>()) as u64
        + sel.labels.values().map(named).sum::<u64>()
}

/// Every selector's rows as its series, and the series' bytes. Asked of
/// `fits` one selector at a time: a selector's rows are gone when the next
/// one is merged. A merge that does not fit in what is left of the process's
/// memory, or is told to stop, goes no further than its next pause (issue
/// #990).
async fn merge_all(
    mut rows: Rows,
    selected: &[Selected<'_>],
    fits: impl Fn(u64) -> bool,
) -> Result<(SeriesData, u64), ReadError> {
    let per_selector = std::mem::take(&mut rows.rows);
    let sources = std::mem::take(&mut rows.sources);
    drop(rows);
    let mut data = SeriesData::new();
    let mut merged: u64 = 0;
    for ((sel, rows), sources) in selected.iter().zip(per_selector).zip(sources) {
        let (floats, hists) = rows;
        // An estimate, to refuse early: never below what was held in the
        // shapes tried, usually up to about twice that. `n` floats alone leave
        // a vector of at most `2n + 2`; with histograms, room is made for just
        // as many as there are. It is further off, with no bound, where few
        // series have samples, as the labels of all are counted, or where rows
        // were stored twice. So a query may be refused early when memory is
        // nearly used up.
        let samples = if hists.is_empty() {
            2 * (floats.len() + sel.labels.len().min(floats.len()))
        } else {
            floats.len() + hists.len()
        };
        let decoded = hists.len() * size_of::<pulsus_model::FloatHistogram>();
        let will_hold = (samples * size_of::<Sample>() + decoded) as u64
            + hists.iter().map(hist_row_heap).sum::<u64>()
            + label_and_slot_bytes(sel);
        fits(will_hold);
        request_memory::pause().await;
        let series = merge_selector(floats, hists, &sources, &sel.labels, &sel.name)?;
        merged += sized(&series).await;
        data.insert(sel.id, series);
    }
    Ok((data, merged))
}

/// The merged series' bytes (§6.3): the vector's own slots, by its
/// capacity, and each series' samples, histograms, labels and name. A merge
/// told to stop ends before the next series: its part is not used (issue
/// #990).
#[allow(clippy::ptr_arg)] // the vector's capacity is part of the charge
async fn sized(series: &Vec<FetchedSeries>) -> u64 {
    let mut bytes = (series.capacity() * size_of::<FetchedSeries>()) as u64;
    for one in series {
        request_memory::pause().await;
        bytes += series_bytes(one);
    }
    bytes
}

/// Step 11 for one selector: its rows from every source, each source's
/// rows one ordered run starting at its `(float, histogram)` offsets in
/// `sources`, grouped into series by the read path's rule. Several
/// sources' runs are merged as they are read (issue #917, D6): the rows are
/// never copied or sorted, and the series are the ones sorting them gave.
fn merge_selector(
    floats: Vec<SampleRow>,
    hists: Vec<HistSampleRow>,
    sources: &[(usize, usize)],
    labels: &HashMap<Fingerprint, LabelSet>,
    name: &str,
) -> Result<Vec<FetchedSeries>, ReadError> {
    if sources.len() <= 1 {
        return super::exec::group_merged_rows(floats, hists, labels, name);
    }
    let float_starts: Vec<usize> = sources.iter().map(|s| s.0).collect();
    if hists.is_empty() {
        let merged = MergedRuns::new(&floats, &float_starts);
        return Ok(super::exec::group_rows(merged, labels, name));
    }
    let hist_starts: Vec<usize> = sources.iter().map(|s| s.1).collect();
    super::exec::group_merged_runs(&floats, &float_starts, &hists, &hist_starts, labels, name)
}

/// Float rows of several ordered runs, in `(fingerprint, unix_milli, value
/// bits)` order, the earliest run's first on a tie.
struct MergedRuns<'a> {
    rows: &'a [SampleRow],
    /// Per run with rows left, its next row and its end.
    runs: Vec<(usize, usize)>,
}

impl<'a> MergedRuns<'a> {
    fn new(rows: &'a [SampleRow], starts: &[usize]) -> Self {
        let runs = starts
            .iter()
            .enumerate()
            .map(|(i, &s)| (s, starts.get(i + 1).copied().unwrap_or(rows.len())))
            .filter(|(a, b)| a < b)
            .collect();
        MergedRuns { rows, runs }
    }
}

impl Iterator for MergedRuns<'_> {
    type Item = SampleRow;

    fn next(&mut self) -> Option<SampleRow> {
        let key = |row: &SampleRow| (row.fingerprint, row.unix_milli, row.value.to_bits());
        let mut best = 0;
        for j in 1..self.runs.len() {
            if key(&self.rows[self.runs[j].0]) < key(&self.rows[self.runs[best].0]) {
                best = j;
            }
        }
        let (at, end) = self.runs.get_mut(best)?;
        let row = self.rows[*at];
        *at += 1;
        if at == end {
            self.runs.remove(best);
        }
        Some(row)
    }
}

/// Issue #917 (gate E3): the environment variable naming a file to which
/// this process appends, for each evaluation from memory that reaches step
/// 12, one line of its phases' milliseconds, tab separated: resolution and
/// this server's read, the other servers' answers and their check, the
/// merge, and the evaluation. A seam for the tail gate; unset, no clock is
/// read and nothing is written.
#[doc(hidden)]
pub const PHASES_ENV: &str = "PULSUS_TEST_RECENT_PHASES";

/// The open [`PHASES_ENV`] file, when set.
fn phases_file() -> Option<&'static std::sync::Mutex<std::fs::File>> {
    static FILE: std::sync::OnceLock<Option<std::sync::Mutex<std::fs::File>>> =
        std::sync::OnceLock::new();
    FILE.get_or_init(|| {
        let path = std::env::var_os(PHASES_ENV)?;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .ok()
            .map(std::sync::Mutex::new)
    })
    .as_ref()
}

/// The ends of an evaluation's phases, from its start: `None`, and no
/// clock read, unless [`PHASES_ENV`] is set.
struct PhaseClock(Option<(std::time::Instant, [f64; 4])>);

impl PhaseClock {
    fn new() -> Self {
        PhaseClock(phases_file().map(|_| (std::time::Instant::now(), [0.0; 4])))
    }

    /// Phase `i` ends now.
    fn end(&mut self, i: usize) {
        if let Some((start, ends)) = &mut self.0 {
            ends[i] = start.elapsed().as_secs_f64() * 1000.0;
        }
    }

    /// Appends the phases' lengths to the [`PHASES_ENV`] file.
    fn write(&self) {
        use std::io::Write as _;
        if let (Some((_, ends)), Some(file)) = (&self.0, phases_file()) {
            let line = format!(
                "{:.3}\t{:.3}\t{:.3}\t{:.3}\n",
                ends[0],
                ends[1] - ends[0],
                ends[2] - ends[1],
                ends[3] - ends[2]
            );
            if let Ok(mut appended) = file.lock() {
                let _ = appended.write_all(line.as_bytes());
            }
        }
    }
}

/// A matcher pattern past the regex compile ceiling, refused to the client.
fn too_large(detail: String) -> ReadError {
    ReadError::Promql(PromqlError::InvalidRegexMatcher { detail })
}

/// A peer's failed call, as the request's outcome.
fn failure_outcome(failure: PeerFailure) -> Outcome {
    match failure {
        PeerFailure::OverLimit { .. } => Outcome::OverLimit,
        _ => Outcome::Peers,
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn label_bytes(labels: &Labels) -> u64 {
    labels.held_bytes() as u64
}

fn name_bytes(name: &Option<String>) -> u64 {
    name.as_ref().map_or(0, |n| n.capacity() as u64)
}

fn hist_opt_bytes(held: &Option<Box<pulsus_model::FloatHistogram>>) -> u64 {
    held.as_deref()
        .map_or(0, |h| super::read_cache::histogram_bytes(h) as u64)
}

/// What one histogram row's vectors hold beyond the row itself.
fn hist_row_heap(row: &HistSampleRow) -> u64 {
    (row.pos_span_offsets.capacity() * size_of::<i32>()
        + row.pos_span_lengths.capacity() * size_of::<u32>()
        + row.pos_bucket_deltas.capacity() * size_of::<i64>()
        + row.neg_span_offsets.capacity() * size_of::<i32>()
        + row.neg_span_lengths.capacity() * size_of::<u32>()
        + row.neg_bucket_deltas.capacity() * size_of::<i64>()
        + row.custom_values.capacity() * size_of::<f64>()) as u64
}

fn hist_row(
    fingerprint: Fingerprint,
    unix_milli: i64,
    columns: &HistogramColumns,
) -> HistSampleRow {
    HistSampleRow {
        fingerprint,
        unix_milli,
        schema: columns.schema,
        zero_threshold: columns.zero_threshold,
        zero_count: columns.zero_count,
        count: columns.count,
        sum: columns.sum,
        pos_span_offsets: columns.pos_span_offsets.clone(),
        pos_span_lengths: columns.pos_span_lengths.clone(),
        pos_bucket_deltas: columns.pos_bucket_deltas.clone(),
        neg_span_offsets: columns.neg_span_offsets.clone(),
        neg_span_lengths: columns.neg_span_lengths.clone(),
        neg_bucket_deltas: columns.neg_bucket_deltas.clone(),
        custom_values: columns.custom_values.clone(),
        counter_reset_hint: columns.counter_reset_hint,
    }
}

/// One merged series' bytes, its slot aside.
fn series_bytes(one: &FetchedSeries) -> u64 {
    let histograms = one.samples.iter().map(|sample| hist_opt_bytes(&sample.h));
    (one.samples.capacity() * size_of::<Sample>()) as u64
        + histograms.sum::<u64>()
        + label_bytes(&one.labels)
        + name_bytes(&one.metric_name)
}

/// The evaluated result's bytes (§6.3).
fn result_bytes(value: &QueryValue) -> u64 {
    match value {
        QueryValue::Vector(samples) => {
            (samples.capacity() * size_of::<InstantSample>()) as u64
                + samples
                    .iter()
                    .map(|s| {
                        label_bytes(&s.labels) + name_bytes(&s.metric_name) + hist_opt_bytes(&s.h)
                    })
                    .sum::<u64>()
        }
        QueryValue::Matrix(matrix) => {
            (matrix.capacity() * size_of::<RangeSeries>()) as u64
                + matrix
                    .iter()
                    .map(|one| {
                        label_bytes(&one.labels)
                            + name_bytes(&one.metric_name)
                            + (one.points.capacity() * size_of::<Point>()) as u64
                            + one.points.iter().map(|p| hist_opt_bytes(&p.h)).sum::<u64>()
                    })
                    .sum::<u64>()
        }
        QueryValue::Scalar(_) => 0,
        QueryValue::String(s) => s.capacity() as u64,
    }
}

/// The labels and name one resolved series carries once merged: the pair
/// slots and their text.
fn resolved_label_bytes(ls: &LabelSet) -> u64 {
    ls.iter()
        .filter(|(k, _)| *k != "__name__")
        .map(|(k, v)| (size_of::<(String, String)>() + k.len() + v.len()) as u64)
        .sum()
}

/// One `pulsus_recent_request_bytes` observation per request that reached
/// the gather's prediction: the largest bytes it predicted or counted,
/// recorded however the request ends. A request that counted more than
/// `PULSUS_RECENT_REQUEST_WARN_BYTES` at any check is logged once, as a
/// warning, and counted in `pulsus_recent_request_warnings_total`.
struct RequestBytes<'a> {
    route: &'a RecentRoute,
    bytes: Option<u64>,
    /// The first count past the warning threshold.
    crossed: Option<u64>,
    tenant: &'a Tenant,
    query: &'a str,
    step_ms: i64,
    /// How the request ended, once it has.
    ended: &'a std::sync::OnceLock<Outcome>,
}

impl RequestBytes<'_> {
    fn saw(&mut self, bytes: u64) {
        self.bytes = Some(self.bytes.map_or(bytes, |b| b.max(bytes)));
        if self.crossed.is_none() && bytes > self.route.warn_bytes {
            self.crossed = Some(bytes);
        }
    }
}

impl Drop for RequestBytes<'_> {
    fn drop(&mut self) {
        if let Some(peak) = self.bytes {
            self.route.request_bytes.observe(peak);
        }
        if let Some(crossed) = self.crossed {
            self.route.warnings.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                tenant = self.tenant.as_str(),
                query = self.query,
                step_ms = self.step_ms,
                held_at_crossing = crossed,
                peak_bytes = self.bytes.unwrap_or(crossed),
                outcome = self.ended.get().map_or("unfinished", |o| o.label()),
                "memory request past the warning threshold"
            );
        }
    }
}

/// How one attempt's check ended short of the answer.
enum Step {
    /// The attempt's listing is stale: resolve and read once more.
    Again,
    /// Decline with the outcome.
    Decline(Outcome),
}

/// Issue #956: the other servers' answers to one samples call, noted for
/// the slow query log when the call ends, however it ends.
struct PeerNote {
    calls: PeerCalls,
    sent: std::time::Instant,
}

impl PeerNote {
    fn new(asked: usize) -> Self {
        PeerNote {
            calls: PeerCalls {
                asked: u32::try_from(asked).unwrap_or(u32::MAX),
                ..PeerCalls::default()
            },
            sent: std::time::Instant::now(),
        }
    }
}

impl Drop for PeerNote {
    fn drop(&mut self) {
        let mut calls = self.calls;
        calls.wait = self.sent.elapsed();
        if calls.ending.is_empty() {
            calls.ending = if calls.answered == calls.asked {
                "ok"
            } else {
                "failed"
            };
        }
        request_record::note(|n| n.peers = Some(calls));
    }
}

/// What the route asks of: an instant request, or one range evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Instant,
    Range,
}

impl Kind {
    /// Issue #989 step 2.1: the kind of a grid of step `step_ms`, decided
    /// here only; the compile keeps it and every routing site reads it.
    pub(crate) fn of(step_ms: i64) -> Self {
        if step_ms == 0 {
            Kind::Instant
        } else {
            Kind::Range
        }
    }
}

/// How an evaluation from memory ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    Served,
    /// The evaluation failed: its error is the answer.
    Failed,
    /// It passed `PULSUS_RECENT_REQUEST_LIMIT_BYTES` before it finished.
    Refused,
    /// The client is gone.
    Gone,
}

/// The verdict on an evaluation: its result, and whether its byte bound
/// tripped.
/// A result that exists is served, its bound tripped or not.
pub(crate) fn eval_verdict<T>(result: &Result<T, ReadError>, tripped: bool) -> Verdict {
    match result {
        Err(ReadError::Promql(PromqlError::Cancelled)) if tripped => Verdict::Refused,
        Err(ReadError::Promql(PromqlError::Cancelled)) => Verdict::Gone,
        Err(_) => Verdict::Failed,
        Ok(_) => Verdict::Served,
    }
}

/// Why the memory route's checks send a request elsewhere: a decline with
/// its outcome, or a refusal answered to the client.
pub(super) enum Decline {
    Out(Outcome),
    Refused(ReadError),
}

/// What the checks before the slot (steps 3 to 5a) hand the rest of the
/// route: each selector's name-matcher verdict, the membership view, the
/// removal floor, and whether no other member is asked.
pub(super) struct Prechecked {
    pub(super) name_match: NameMatch,
    view: Option<Arc<View>>,
    pub(super) floor: i64,
    alone: bool,
}

/// What the memory route's resolution (steps 5 and 6) hands the rest of
/// the route: the selectors, the ones that read a series, where the
/// resolving snapshot is, and the time step 6 checked.
pub(super) struct Checked<'p> {
    selected: Vec<Selected<'p>>,
    of_read: Vec<usize>,
    mark: ListingMark,
    now: i64,
}

/// Each selector's verdict on its own name matchers, `None` with no single
/// metric name.
type NameMatch = Vec<Option<Result<bool, FallbackReason>>>;

impl MetricsEngine {
    /// Issue #914: what the memory route would do with the request on this
    /// server now, from its compile's verdict: its checks ran through the
    /// label cache's `Preview` access, with no slot taken, nothing counted
    /// and nothing read.
    pub(super) fn memory_verdict(front: &super::compiled::Front<'_>) -> Memory {
        use super::compiled::MemoryGate;
        match &front.memory {
            MemoryGate::Off => Memory::Off,
            MemoryGate::NoSelector => Memory::NoSelector,
            MemoryGate::Declined(outcome) => Memory::Declined(*outcome),
            MemoryGate::Refused(_) => Memory::Declined(Outcome::Error),
            MemoryGate::Candidate(_) => Memory::Candidate,
        }
    }

    /// Issue #989 step 2.1: a request the memory route declined before its
    /// slot, counted under its kind as a decline there always was.
    pub(super) fn count_pre_slot(&self, route: &RecentRoute, kind: Kind, outcome: Outcome) {
        route.count_kind(kind, outcome);
        let _ = self.recent_outcome.set(outcome);
    }

    /// Steps 3b to 5a of the route, before a slot (the rollup check, step
    /// 3, is the compile's): the membership view, this server's bound, the other members' readiness,
    /// and the selectors only the database can resolve. Counts nothing
    /// itself.
    pub(super) fn recent_prechecks(
        &self,
        route: &Arc<RecentRoute>,
        tenant: &Tenant,
        plan: &pulsus_promql::QueryPlan,
        params: &MetricQueryParams,
        kind: Kind,
        access: Access,
    ) -> Result<Prechecked, Decline> {
        // Per selector, whether its own name matchers keep its metric name:
        // decided once, here, for the checks below and for resolution.
        let name_match: Vec<Option<Result<bool, FallbackReason>>> = plan
            .selectors
            .iter()
            .map(|sel| {
                sel.metric_name
                    .as_deref()
                    .map(|name| super::labels::concrete_name_matches(&sel.name_matchers, name))
            })
            .collect();
        // The membership view: the request's, taken once by its handler, or
        // the current one (issue #948).
        let view: Option<Arc<View>> = route
            .peers()
            .map(|peers| params.peer_view.clone().unwrap_or_else(|| peers.view()));
        // Rows a removed member held are stamped before its floor.
        let floor = view.as_ref().map_or(i64::MIN, |v| v.floor_ms);
        // No other member is asked.
        let alone = view.as_ref().is_none_or(|v| v.asked.is_empty());
        // 3b (Q3): this server's bound, before any label cache read and
        // before a slot, so a cold request resolves its selectors once and
        // never waits for a slot it cannot use.
        let bound = route
            .store
            .complete_since(tenant.as_str(), now_ms())
            .max(floor);
        let below = plan
            .selectors
            .iter()
            .zip(&name_match)
            .any(|(sel, matched)| {
                let lo = match kind {
                    Kind::Instant => super::exec::read_window(sel, &plan.params, None).0,
                    Kind::Range => sel.memory_window(&plan.params).0,
                };
                matched.as_ref().is_some_and(|m| !matches!(m, Ok(false))) && lo < bound
            });
        if below {
            return Err(Decline::Out(Outcome::Incomplete));
        }
        // 4 (Q4): this server is accepted, and every other member answered
        // within the last 5 s with this build.
        if let (Some(view), Some(peers)) = (&view, route.peers())
            && !view.fresh(peers.now_ms())
        {
            // Issue #956: for the slow query log.
            request_record::note(|record| {
                record.peers = Some(PeerCalls {
                    ending: "not_ready",
                    ..PeerCalls::default()
                })
            });
            return Err(Decline::Out(Outcome::Peers));
        }
        // 5a (Q1), before the slot and with no label read: a selector with
        // no single metric name, whose name matchers only the database can
        // decide, or that reads its metric with a regex only the database
        // can decide, declines (`resolution`), so a query ClickHouse answers
        // never waits for a slot.
        // Resolution reads the selectors in order, and refuses a pattern past
        // the compile ceiling it meets before any of these declines: the
        // first selector that declines here is checked against the patterns
        // resolution compiles before it.
        let mut declines: Option<(usize, usize)> = None;
        for (i, (sel, matched)) in plan.selectors.iter().zip(&name_match).enumerate() {
            let cut = match matched {
                Some(Err(FallbackReason::RegexTooLarge { .. })) => break,
                Some(Ok(false)) => None,
                None | Some(Err(_)) => Some(0),
                Some(Ok(true)) => sel.matchers.iter().position(|matcher| {
                    matches!(matcher.op, MatchOp::Re | MatchOp::Nre)
                        && super::re2_authority::pattern_requires_re2_authority(&matcher.value)
                }),
            };
            if let Some(cut) = cut {
                declines = Some((i, cut));
                break;
            }
        }
        if let Some((i, cut)) = declines {
            let earlier: Vec<&[super::matcher::LabelMatcher]> = plan.selectors[..i]
                .iter()
                .zip(&name_match)
                .filter(|(_, matched)| matches!(matched, Some(Ok(true))))
                .map(|(sel, _)| sel.matchers.as_slice())
                .chain(std::iter::once(&plan.selectors[i].matchers[..cut]))
                .collect();
            let has_regex = earlier
                .iter()
                .flat_map(|ms| ms.iter())
                .any(|m| matches!(m.op, MatchOp::Re | MatchOp::Nre));
            let past_ceiling = if has_regex {
                self.resolver.with_snapshot_in(access, tenant, |snap| {
                    earlier.iter().find_map(|ms| match snap.compile(ms) {
                        Err(FallbackReason::RegexTooLarge { detail, .. }) => {
                            snap.count_regex_unsupported();
                            Some(detail)
                        }
                        _ => None,
                    })
                })
            } else {
                None
            };
            if let Some(detail) = past_ceiling {
                return Err(Decline::Refused(too_large(detail)));
            }
            return Err(Decline::Out(Outcome::Resolution));
        }
        Ok(Prechecked {
            name_match,
            view,
            floor,
            alone,
        })
    }

    /// Steps 5 and 6 of the route, after the slot: every selector resolved
    /// from one label snapshot, then this server's bound and the removal
    /// floor for every read. Counts nothing itself.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn recent_resolve<'p>(
        &self,
        route: &Arc<RecentRoute>,
        tenant: &Tenant,
        plan: &'p pulsus_promql::QueryPlan,
        name_match: &[Option<Result<bool, FallbackReason>>],
        floor: i64,
        kind: Kind,
        access: Access,
    ) -> Result<Checked<'p>, Decline> {
        // 5 (Q1), guard 1: every selector names one metric and the label
        // cache lists its series. The guard ends with this call.
        // A matcher pattern past the regex compile ceiling: no server can
        // evaluate it in memory, and it is refused to the client.
        let mut refused: Option<ReadError> = None;
        let resolved = self.resolver.with_snapshot_in(access, tenant, |snap| {
            let mut selected = Vec::with_capacity(plan.selectors.len());
            for (sel, matched) in plan.selectors.iter().zip(name_match) {
                let (Some(name), Some(matched)) = (sel.metric_name.as_deref(), matched) else {
                    return Err(Outcome::Resolution);
                };
                let (lo, hi) = super::exec::read_window(sel, &plan.params, None);
                // A range evaluation reads each selector's required window.
                let (read_lo, read_hi, hist_rule) = match kind {
                    Kind::Instant => (lo, hi, false),
                    Kind::Range => {
                        let (w_lo, w_hi) = sel.memory_window(&plan.params);
                        (w_lo, w_hi, sel.histogram_stats && w_lo > lo)
                    }
                };
                // Each regex compiled once for the request, before
                // resolution: resolution and the check of the other
                // servers' ids below both use it, and a pattern past the
                // compile ceiling is refused though no series reaches it.
                let (pairs, name_prefix, compiled) = match matched.clone() {
                    Ok(true) => {
                        let compiled = match snap.compile(&sel.matchers) {
                            Ok(c) => c,
                            Err(FallbackReason::RegexTooLarge { detail, .. }) => {
                                // Refused here, so the label cache's
                                // own resolution never counts it.
                                snap.count_regex_unsupported();
                                refused = Some(too_large(detail));
                                return Err(Outcome::Error);
                            }
                            Err(_) => return Err(Outcome::Resolution),
                        };
                        match snap.resolve_compiled(
                            name,
                            &compiled,
                            DataWindow {
                                start_ms: lo,
                                end_ms: hi,
                            },
                        ) {
                            LabelledResolution::Series { pairs, .. } => {
                                // The read path's `info()` cap, refused
                                // as it refuses it, before any read.
                                if sel.info_family
                                    && let Some(reason) =
                                        self.limits().info_bound(pairs.len() as u64)
                                {
                                    refused = Some(ReadError::QueryTooBroad(reason));
                                    return Err(Outcome::Error);
                                }
                                (
                                    pairs,
                                    Some(pulsus_model::series_name_prefix(name)),
                                    Some(compiled),
                                )
                            }
                            LabelledResolution::SqlFallback { .. } => {
                                return Err(Outcome::Resolution);
                            }
                        }
                    }
                    // The selector reads no series.
                    Ok(false) => (Vec::new(), None, None),
                    Err(FallbackReason::RegexTooLarge { detail, .. }) => {
                        snap.count_regex_unsupported();
                        refused = Some(too_large(detail));
                        return Err(Outcome::Error);
                    }
                    Err(_) => return Err(Outcome::Resolution),
                };
                let mut ids: Vec<Fingerprint> = pairs.iter().map(|(fp, _)| *fp).collect();
                ids.sort_unstable();
                selected.push(Selected {
                    id: sel.id,
                    name: name.to_string(),
                    compiled,
                    ids,
                    labels: pairs.into_iter().collect(),
                    lo: read_lo,
                    hi: read_hi,
                    hist_rule,
                    name_prefix,
                });
            }
            // Where the resolving snapshot is, so guard 2 can tell the
            // series it listed from the ones listed since.
            let mark = snap.mark();
            if let Some(hook) = &self.recent_resolution_hook {
                hook();
            }
            Ok((selected, mark))
        });
        if let Some(refusal) = refused {
            return Err(Decline::Refused(refusal));
        }
        let (selected, mark) = match resolved {
            Ok(resolved) => resolved,
            Err(outcome) => return Err(Decline::Out(outcome)),
        };
        // The reads: every selector that reads a series.
        let of_read: Vec<usize> = (0..selected.len())
            .filter(|&i| selected[i].name_prefix.is_some())
            .collect();
        let now = now_ms();
        // 6 (Q3): this server's bound, and the removal floor.
        let bound = route.store.complete_since(tenant.as_str(), now).max(floor);
        if of_read.iter().any(|&i| selected[i].lo < bound) {
            return Err(Decline::Out(Outcome::Incomplete));
        }
        Ok(Checked {
            selected,
            of_read,
            mark,
            now,
        })
    }
}

impl MetricsEngine {
    /// An instant request or range evaluation the compile found a
    /// candidate, answered from memory — this server's and every other
    /// listed server's — or declined. `Served` is the answer and its plan
    /// facts, and no statement was sent; `Declined` hands the plan back,
    /// counted with its outcome under its kind; `Err` is the answer too, with
    /// no statement sent: a refusal, a merge or evaluation error, or the
    /// client gone.
    pub(super) async fn recent_eval(
        &self,
        route: &Arc<RecentRoute>,
        tenant: &Tenant,
        planned: super::compiled::Planned,
        kind: Kind,
        pre: Prechecked,
        query: &str,
    ) -> Result<Recent, ReadError> {
        let mut held = Some(planned);
        match self
            .recent_eval_in(route, tenant, &mut held, kind, pre, query)
            .await?
        {
            Some((result, annotations, facts)) => Ok(Recent::Served(result, annotations, facts)),
            // Every decline is before step 12, which takes the plan.
            None => Ok(Recent::Declined(
                held.take().expect("a decline gives the plan back"),
            )),
        }
    }

    /// [`MetricsEngine::recent_eval`]'s steps 7 to 12 over the plan `held`
    /// holds; step 12 takes it. `Ok(None)` declines.
    async fn recent_eval_in(
        &self,
        route: &Arc<RecentRoute>,
        tenant: &Tenant,
        held: &mut Option<super::compiled::Planned>,
        kind: Kind,
        pre: Prechecked,
        query: &str,
    ) -> Result<Option<(QueryResult, Annotations, PlanFacts)>, ReadError> {
        let mut phases = PhaseClock::new();
        let limit = route.limit_bytes();
        let ended = std::sync::OnceLock::new();
        // An outcome other than `over_limit` declines, and today's path
        // answers; `over_limit` is answered `422`, never by ClickHouse.
        let decline = |outcome: Outcome| {
            route.count_kind(kind, outcome);
            let _ = self.recent_outcome.set(outcome);
            let _ = ended.set(outcome);
            if outcome == Outcome::OverLimit {
                Err(ReadError::RecentMemoryLimit { limit })
            } else {
                Ok(None)
            }
        };
        // A merge or evaluation error, or a refusal the read path makes too:
        // returned as ClickHouse would return it, with no statement.
        let fail = |error: ReadError| {
            route.count_kind(kind, Outcome::Error);
            let _ = self.recent_outcome.set(Outcome::Error);
            let _ = ended.set(Outcome::Error);
            Err(error)
        };
        let plan = &held.as_ref().expect("the compiled plan").plan;
        // 3b to 5a ran in the compile.
        let Prechecked {
            name_match,
            view,
            floor,
            alone,
        } = pre;
        // 7 (Q6): a slot, waited for, before the selectors are resolved: at
        // most `PULSUS_RECENT_MAX_CONCURRENT` requests hold resolved label
        // sets at once. The request deadline ends the wait.
        // Issue #956: the wait, for the slow query log, noted also when the
        // request deadline ends it.
        let noted = request_record::wait(request_record::Slot::Memory);
        let Ok(slot) = Arc::clone(route.slots()).acquire_owned().await else {
            return decline(Outcome::Busy);
        };
        drop(noted);
        let mut observed = RequestBytes {
            route,
            bytes: None,
            crossed: None,
            tenant,
            query,
            step_ms: plan.params.step_ms,
            ended: &ended,
        };
        // Resolution through step 10 runs at most twice: a label pass or an
        // age-out that leaves the first attempt's listing stale resolves and
        // reads once more, under the first send's deadline. Nothing from the
        // first attempt is reused.
        let mut first_send: Option<std::time::Instant> = None;
        let mut again = false;
        let (selected, rows) = 'attempt: loop {
            // 5 and 6: the selectors resolved, and this server's bound.
            route.resolutions.fetch_add(1, Ordering::Relaxed);
            let Checked {
                selected,
                of_read,
                mark,
                now,
            } = match self.recent_resolve(
                route,
                tenant,
                plan,
                &name_match,
                floor,
                kind,
                self.access,
            ) {
                Ok(c) => c,
                Err(Decline::Out(outcome)) => return decline(outcome),
                Err(Decline::Refused(e)) => return fail(e),
            };
            // A list cut short is read nowhere, here or on another server.
            request_memory::pause().await;
            let reads: Vec<Read<'_>> = of_read
                .iter()
                .map(|&i| {
                    let selector = &selected[i];
                    Read {
                        ids: &selector.ids,
                        name_prefix: selector.name_prefix.unwrap_or(0),
                        lo: selector.lo,
                        hi: selector.hi,
                    }
                })
                .collect();
            let hist_rule: Vec<bool> = of_read.iter().map(|&i| selected[i].hist_rule).collect();
            let label_and_slot_bytes: u64 = selected.iter().map(label_and_slot_bytes).sum();
            let mut rows = Rows {
                rows: selected.iter().map(|_| (Vec::new(), Vec::new())).collect(),
                sources: vec![Vec::new(); selected.len()],
                unrequested: Vec::new(),
                hist_heap: 0,
                floats_total: 0,
                hists_total: 0,
                peak: Arc::clone(&route.held_peak),
            };
            // On a server listing only itself, the test seam runs between the
            // resolution and this server's read; with other servers, after their
            // answers.
            if alone && let Some(hook) = &self.recent_check_hook {
                hook();
            }
            // 9, this server's own samples, read now, as the peer calls go out:
            // one label snapshot right after resolution, no await between. Every
            // series it holds under a selector's name prefix must be one the
            // resolving snapshot listed. The rows are held, and charged, while
            // the peers answer.
            if !reads.is_empty() {
                let section = self.resolver.with_snapshot_in(self.access, tenant, |snap| {
                    // The listing below stays the one that resolved the selectors
                    // until an age-out renumbers the series: other passes only
                    // append, and the walk counts what they appended as unlisted.
                    if snap.mark().age_outs != mark.age_outs {
                        return Err(Step::Again);
                    }
                    let walks: Vec<_> = of_read
                        .iter()
                        .map(|&i| {
                            let name = selected[i].name.as_str();
                            move |f: &mut dyn FnMut(Fingerprint)| {
                                snap.for_each_listed_at(name, mark, f)
                            }
                        })
                        .collect();
                    let listed: Vec<&pulsus_recent::promql::Walk<'_>> = walks
                        .iter()
                        .map(|w| w as &pulsus_recent::promql::Walk<'_>)
                        .collect();
                    let cell = std::cell::RefCell::new(&mut rows);
                    let mut predicted: Option<u64> = None;
                    let mut last: Option<(usize, Fingerprint)> = None;
                    let mut uncovered = false;
                    let mut hist_refused = false;
                    let gathered = route.store.gather_listed(
                        tenant.as_str(),
                        now,
                        &reads,
                        &listed,
                        // 9: the bytes predicted from the counts; over the limit,
                        // nothing is copied. Otherwise the vectors are sized once.
                        // The unrequested ids are never copied, so not charged.
                        |counts: &GatherCounts| {
                            // 10, this server: every series it holds under a
                            // selector's name prefix is one the resolving
                            // snapshot listed (part 1's coverage walk, a lookup
                            // per listed series); listed and not resolved means
                            // not selected.
                            if counts.unlisted.iter().any(|&n| n > 0) {
                                uncovered = true;
                                return false;
                            }
                            // Rule H: a native histogram for a narrowed read under
                            // a histogram accessor.
                            if counts
                                .hists
                                .iter()
                                .zip(&hist_rule)
                                .any(|(&n, &rule)| rule && n > 0)
                            {
                                hist_refused = true;
                                return false;
                            }
                            let mut guard = cell.borrow_mut();
                            let rows: &mut Rows = &mut guard;
                            let nf: usize = counts.floats.iter().sum();
                            let nh: usize = counts.hists.iter().sum();
                            // The merged series of this server's rows; the
                            // peers' rows join the prediction once they arrive.
                            let merged_pred = ((nf + nh) * size_of::<Sample>()) as u64
                                + counts.hist_heap_bytes
                                + label_and_slot_bytes;
                            let would_hold = (rows.counted() + rows_bytes(counts)).max(merged_pred);
                            predicted = Some(would_hold);
                            if !admitted(would_hold, limit, rows_bytes(counts)) {
                                return false;
                            }
                            rows.floats_total += nf;
                            rows.hists_total += nh;
                            for (i, &sel) in of_read.iter().enumerate() {
                                let (floats, hists) = &mut rows.rows[sel];
                                floats.reserve_exact(counts.floats[i]);
                                hists.reserve_exact(counts.hists[i]);
                                if counts.floats[i] + counts.hists[i] > 0 {
                                    rows.sources[sel].push((floats.len(), hists.len()));
                                }
                            }
                            true
                        },
                        |i, fp, at_ms, value| {
                            let mut rows = cell.borrow_mut();
                            rows.copy_in(&mut last, limit, (of_read[i], fp), at_ms, value)
                        },
                    );
                    let counted = rows.counted();
                    route.note_held(counted);
                    if let Some(bound) = predicted {
                        observed.saw(bound.max(counted));
                    }
                    match gathered {
                        Gathered::Incomplete => return Err(Step::Decline(Outcome::Incomplete)),
                        // A series the resolving snapshot did not list: stale
                        // when a pass has committed since, and the second
                        // attempt's listing holds it; otherwise not listed yet
                        // (a8).
                        Gathered::Declined if uncovered => {
                            return Err(if snap.mark().passes != mark.passes {
                                Step::Again
                            } else {
                                Step::Decline(Outcome::Resolution)
                            });
                        }
                        Gathered::Declined if hist_refused => {
                            return Err(Step::Decline(Outcome::Shape));
                        }
                        Gathered::Declined | Gathered::Stopped => {
                            return Err(Step::Decline(Outcome::OverLimit));
                        }
                        Gathered::Done if counted > limit => {
                            return Err(Step::Decline(Outcome::OverLimit));
                        }
                        Gathered::Done => {}
                    }
                    Ok(())
                });
                match section {
                    Ok(()) => {}
                    Err(Step::Decline(outcome)) => return decline(outcome),
                    Err(Step::Again) if again => return decline(Outcome::Resolution),
                    Err(Step::Again) => {
                        again = true;
                        continue 'attempt;
                    }
                }
            }
            phases.end(0);
            // 8: every other member's samples, under one deadline from the
            // send; the first failure declines, and the rest are dropped.
            if let (Some(peers), Some(view)) = (route.peers(), &view)
                && !alone
                && !reads.is_empty()
            {
                // Told to stop while this server's store was read: none is asked.
                request_memory::pause().await;
                let body = Bytes::from(wire::gzip(&wire::encode_request(
                    tenant.as_str(),
                    limit,
                    &reads,
                )));
                let prefixes: Vec<u32> = reads.iter().map(|r| r.name_prefix).collect();
                let clock = route.clock();
                let sent = *first_send.get_or_insert_with(|| clock.now());
                // Each call carries when the route stops waiting for it: the
                // time left before the shared deadline, or the request's own
                // expiry when that comes first.
                let left = (sent + PEER_DEADLINE).saturating_duration_since(clock.now());
                let expiry = now_ms().saturating_add(left.as_millis() as i64);
                let expiry = self.request_expiry_ms.map_or(expiry, |r| expiry.min(r));
                let mut calls = peers.samples(view, body, limit, expiry);
                let mut pending = vec![true; calls.len()];
                let mut peer_note = PeerNote::new(calls.len());
                if let Some(hook) = &self.recent_peer_hook {
                    hook(PeerEvent::Sent);
                }
                let mut deadline = clock.sleep_until(sent + PEER_DEADLINE);
                loop {
                    tokio::select! {
                        biased;
                        next = calls.next() => {
                            let Some((peer, answer)) = next else {
                                break;
                            };
                            pending[peer] = false;
                            let raw = match answer {
                                Ok(raw) => {
                                    peer_note.calls.answered += 1;
                                    raw
                                }
                                Err(failure) => {
                                    peers.record(view, peer, CallResult::of_failure(failure));
                                    // A refusal that counted what this server would
                                    // hold with the answer: that count, as a check.
                                    if let PeerFailure::OverLimit {
                                        would_hold: Some(would_hold),
                                    } = failure
                                    {
                                        observed.saw(rows.counted().saturating_add(would_hold));
                                    }
                                    return decline(failure_outcome(failure));
                                }
                            };
                            let mut sink = PeerSink {
                                rows: &mut rows,
                                of_read: &of_read,
                                hist_rule: &hist_rule,
                                unrequested: Vec::new(),
                                limit,
                                hist_refused: false,
                                over: None,
                            };
                            match wire::decode_answer(&raw, &prefixes, &mut sink) {
                                Ok(AnswerStatus::Complete) => {
                                    let unrequested = sink.unrequested;
                                    rows.unrequested.push(unrequested);
                                    peers.record(view, peer, CallResult::Ok);
                                }
                                Ok(AnswerStatus::Incomplete) => {
                                    peers.record(view, peer, CallResult::Incomplete);
                                    return decline(Outcome::Incomplete);
                                }
                                Ok(AnswerStatus::Declined) => {
                                    peers.record(view, peer, CallResult::Ok);
                                    if let Some(would_hold) = sink.over {
                                        observed.saw(would_hold);
                                    }
                                    return decline(if sink.hist_refused {
                                        Outcome::Shape
                                    } else {
                                        Outcome::OverLimit
                                    });
                                }
                                Err(_) => {
                                    peers.record(view, peer, CallResult::Error);
                                    return decline(Outcome::Peers);
                                }
                            }
                            // After each answer, what the caller holds.
                            let counted = rows.counted();
                            route.note_held(counted);
                            observed.saw(counted);
                            if counted > limit {
                                return decline(Outcome::OverLimit);
                            }
                        }
                        () = &mut deadline => {
                            peer_note.calls.ending = "timeout";
                            for (peer, waiting) in pending.iter().enumerate() {
                                if *waiting {
                                    peers.record(view, peer, CallResult::Timeout);
                                }
                            }
                            if let Some(hook) = &self.recent_peer_hook {
                                hook(PeerEvent::Abandoned);
                            }
                            return decline(Outcome::Peers);
                        }
                    }
                }
            }
            if !alone && let Some(hook) = &self.recent_check_hook {
                hook();
            }
            // 10, after every peer answered: when other servers answered, any
            // label pass committed since resolution declines, since a server
            // that replied before the pass may have committed what the pass
            // listed and its reply cannot show it; and every id a peer holds
            // under a selector's prefix and was not asked for is listed and not
            // selected.
            if !alone && !reads.is_empty() {
                // The merged series of every source's rows.
                let merged_pred = ((rows.floats_total + rows.hists_total) * size_of::<Sample>())
                    as u64
                    + rows.hist_heap
                    + label_and_slot_bytes;
                observed.saw(merged_pred);
                if merged_pred > limit {
                    return decline(Outcome::OverLimit);
                }
                let section = self.resolver.with_snapshot_in(self.access, tenant, |snap| {
                    if snap.mark().passes != mark.passes {
                        return Err(Step::Again);
                    }
                    // 10, every peer: the same check over the ids each sent.
                    for source in &rows.unrequested {
                        for (i, ids) in source.iter().enumerate() {
                            let sel = &selected[of_read[i]];
                            let Some(compiled) = &sel.compiled else {
                                return Err(Step::Decline(Outcome::Resolution));
                            };
                            if !snap.excluded(&sel.name, compiled, ids) {
                                return Err(Step::Decline(Outcome::Resolution));
                            }
                        }
                    }
                    Ok(())
                });
                match section {
                    Ok(()) => {}
                    Err(Step::Decline(outcome)) => return decline(outcome),
                    Err(Step::Again) if again => return decline(Outcome::Resolution),
                    Err(Step::Again) => {
                        again = true;
                        continue 'attempt;
                    }
                }
            }
            drop(reads);
            break 'attempt (selected, rows);
        };
        phases.end(1);
        // 11: merged per selector by the read path's own rule; rows from
        // more than one source are put in order first, by merging each
        // source's ordered run (issue #917, D6).
        route.note_held(rows.counted());
        let (data, merged) = match merge_all(rows, &selected, request_memory::fits).await {
            Ok(merged) => merged,
            Err(e) => return fail(e),
        };
        drop(selected);
        observed.saw(merged);
        if merged > limit {
            return decline(Outcome::OverLimit);
        }
        phases.end(2);
        // 12: evaluated as today's path evaluates, the slot held until the
        // evaluation returns. Each range step adds what it allocated to the
        // merged series' bytes, and the evaluation stops at the next step
        // once they pass the limit.
        let plan_facts = held.as_ref().expect("the compiled plan").facts();
        let plan = held.take().expect("the compiled plan").plan;
        let bound = ByteBound::new(merged, route.warn_bytes(), limit);
        let hook = self.recent_eval_hook.clone();
        let evaluated = {
            let bound = Arc::clone(&bound);
            super::exec::evaluate_offloaded(
                &self.eval_gate,
                plan,
                data,
                move |plan, data, token| {
                    let _slot = slot;
                    if let Some(before) = &hook {
                        before(EvalPhase::Before);
                    }
                    let result =
                        pulsus_promql::evaluate_cancellable(plan, data, token.with_bound(bound));
                    if let Some(after) = &hook {
                        after(EvalPhase::After {
                            cancelled: matches!(result, Err(PromqlError::Cancelled)),
                        });
                    }
                    result
                },
            )
            .await
        };
        phases.end(3);
        phases.write();
        if let Some(crossed) = bound.crossed_at() {
            observed.saw(crossed);
        }
        observed.saw(bound.held());
        route.note_bound(&bound);
        // The merged series and the result.
        let evaluated_bytes = match &evaluated {
            Ok((value, _)) => merged + result_bytes(value),
            Err(_) => 0,
        };
        observed.saw(evaluated_bytes);
        match eval_verdict(&evaluated, bound.tripped()) {
            Verdict::Served => {}
            Verdict::Failed => return fail(evaluated.unwrap_err()),
            Verdict::Refused => return decline(Outcome::OverLimit),
            Verdict::Gone => return Err(ReadError::Promql(PromqlError::Cancelled)),
        }
        let (value, annotations) = evaluated?;
        route.count_kind(kind, Outcome::Served);
        let _ = self.recent_outcome.set(Outcome::Served);
        let _ = ended.set(Outcome::Served);
        Ok(Some((
            super::exec::value_to_query_result(value),
            annotations,
            plan_facts,
        )))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// **V1** (addendum r2): an evaluation stopped by the bound is
    /// refused; one that finished is served, its bound tripped or not; a
    /// cancel without the bound is the client gone.
    #[test]
    fn the_verdict_reads_the_bound() {
        let ok: Result<(), ReadError> = Ok(());
        let cancelled: Result<(), ReadError> = Err(ReadError::Promql(PromqlError::Cancelled));
        let failed: Result<(), ReadError> = Err(ReadError::Promql(PromqlError::Unsupported {
            construct: "x".into(),
        }));
        assert_eq!(eval_verdict(&cancelled, true), Verdict::Refused);
        assert_eq!(eval_verdict(&cancelled, false), Verdict::Gone);
        assert_eq!(eval_verdict(&failed, false), Verdict::Failed);
        assert_eq!(
            eval_verdict(&ok, true),
            Verdict::Served,
            "a result that exists"
        );
        assert_eq!(eval_verdict(&ok, false), Verdict::Served);
    }

    /// **B-T1c** (issue #917, b13): a histogram row that does not decode is
    /// the same error from the memory route's merge as from the read path's,
    /// so the route returns it as ClickHouse would.
    #[test]
    fn a_merge_error_is_the_read_paths() {
        let fp = Fingerprint::from_raw(7);
        let row = || HistSampleRow {
            fingerprint: fp,
            unix_milli: 1_000,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 1,
            sum: 1.0,
            // Arrays of different lengths, as the model's decoder test
            // damages them.
            pos_span_offsets: vec![0, 1],
            pos_span_lengths: vec![1],
            pos_bucket_deltas: vec![1],
            neg_span_offsets: Vec::new(),
            neg_span_lengths: Vec::new(),
            neg_bucket_deltas: Vec::new(),
            custom_values: Vec::new(),
            counter_reset_hint: 0,
        };
        let mut labels = HashMap::new();
        labels.insert(
            fp,
            LabelSet::from_verbatim(vec![("job".to_string(), "a".to_string())]),
        );
        let route = merge_selector(Vec::new(), vec![row()], &[(0, 0)], &labels, "h");
        let read = super::super::exec::group_merged_rows(Vec::new(), vec![row()], &labels, "h");
        let (Err(route), Err(read)) = (route, read) else {
            panic!("both merges fail");
        };
        assert_eq!(format!("{route:?}"), format!("{read:?}"));
    }

    /// The merged series' charge holds the vector's own slots: one-sample
    /// series with seven labels each, 46,000 for every 32 MiB of the
    /// default `PULSUS_RECENT_REQUEST_WARN_BYTES`, hold more than it.
    #[test]
    fn the_merge_charge_holds_the_vectors_slots() {
        let warn = pulsus_config::ReaderConfig::default()
            .recent_request_warn_bytes
            .0;
        let series_count = 46_000 * warn / (32 << 20);
        let name = "workload_load";
        let mut rows = Vec::new();
        let mut labels = HashMap::new();
        for i in 0..series_count {
            let pod = format!("worker-{i}");
            let set = LabelSet::from_verbatim(
                [
                    ("pod", pod.as_str()),
                    ("namespace", "production"),
                    ("cluster", "payments"),
                    ("job", "exporter"),
                    ("region", "west"),
                    ("app", "worker"),
                    ("tier", "ingest"),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect::<Vec<_>>(),
            );
            let fp = pulsus_model::series_fingerprint(name, &set);
            rows.push(SampleRow {
                fingerprint: fp,
                unix_milli: 600_000,
                value: 3.0,
            });
            labels.insert(fp, set);
        }
        rows.sort_by_key(|r| r.fingerprint);
        let series =
            super::super::exec::group_merged_rows(rows, vec![], &labels, name).expect("merge");
        let slots = (series.capacity() * size_of::<FetchedSeries>()) as u64;
        let inner: u64 = series
            .iter()
            .map(|one_series| {
                (one_series.samples.capacity() * size_of::<Sample>()) as u64
                    + label_bytes(&one_series.labels)
                    + name_bytes(&one_series.metric_name)
            })
            .sum();
        assert_eq!(merged_bytes(&series), inner + slots);
        assert!(
            merged_bytes(&series) > warn,
            "{} within {warn}",
            merged_bytes(&series)
        );
    }

    /// **T2.5 (issue #964)**: the merged series' charge for 50 series of
    /// 13 labels is at most the figure recorded before label sets were
    /// shared.
    #[test]
    fn the_merge_charge_does_not_rise_with_shared_label_sets() {
        const BASE: u64 = 70_370;
        let name = "container_memory_working_set_bytes";
        let mut rows = Vec::new();
        let mut labels = HashMap::new();
        for i in 0..50 {
            let pod = format!("svc-{i:03}-5d8f7c9b4-x2k9p");
            let container = format!("ctr-{i}");
            let id = format!("/kubepods.slice/kubepods-burstable.slice/pod{i:032}.slice");
            let node = format!("node-{}", i % 6);
            let set = LabelSet::from_verbatim(
                [
                    ("cluster", "dev"),
                    ("container", container.as_str()),
                    ("endpoint", "https-metrics"),
                    ("id", id.as_str()),
                    ("image", "registry.example.com/team/app:v1.2.3"),
                    ("instance", node.as_str()),
                    ("job", "kubelet"),
                    ("metrics_path", "/metrics/cadvisor"),
                    ("name", container.as_str()),
                    ("namespace", "team-07-apps"),
                    ("node", node.as_str()),
                    ("pod", pod.as_str()),
                    ("service", "kubelet"),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect::<Vec<_>>(),
            );
            let fp = pulsus_model::series_fingerprint(name, &set);
            rows.push(SampleRow {
                fingerprint: fp,
                unix_milli: 600_000,
                value: 3.0,
            });
            labels.insert(fp, set);
        }
        rows.sort_by_key(|r| r.fingerprint);
        let series =
            super::super::exec::group_merged_rows(rows, vec![], &labels, name).expect("merge");
        assert_eq!(series.len(), 50);
        assert!(series.iter().all(|s| s.labels.0.len() == 13));
        let merged = merged_bytes(&series);
        assert!(merged <= BASE, "{merged} B against {BASE} B");
    }

    /// A float row.
    fn q5_float(fp: u128, unix_milli: i64, value: f64) -> SampleRow {
        SampleRow {
            fingerprint: Fingerprint::from_raw(fp),
            unix_milli,
            value,
        }
    }

    /// A histogram row whose `count` tells sources apart.
    fn q5_hist(fp: u128, at_ms: i64, count: u64) -> HistSampleRow {
        HistSampleRow {
            fingerprint: Fingerprint::from_raw(fp),
            unix_milli: at_ms,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count,
            sum: count as f64,
            pos_span_offsets: vec![],
            pos_span_lengths: vec![],
            pos_bucket_deltas: vec![],
            neg_span_offsets: vec![],
            neg_span_lengths: vec![],
            neg_bucket_deltas: vec![],
            custom_values: vec![],
            counter_reset_hint: 0,
        }
    }

    /// **Q5 (issue #917, D6)**: three sources whose rows interleave in time
    /// for one id, with equal `(t, bits)` repeats and equal histogram
    /// stamps, group into the series today's sort gives.
    #[test]
    fn the_k_way_merge_equals_the_sort() {
        // Each source's run is ordered, as each source sends it.
        let runs: [(Vec<SampleRow>, Vec<HistSampleRow>); 3] = [
            (
                vec![
                    q5_float(1, 10, 1.0),
                    q5_float(1, 40, 4.0),
                    q5_float(1, 70, 7.0),
                    q5_float(3, 10, 0.5),
                ],
                vec![q5_hist(2, 10, 1), q5_hist(2, 40, 4)],
            ),
            (
                vec![
                    q5_float(1, 20, 2.0),
                    q5_float(1, 40, 4.0),
                    q5_float(1, 40, -4.0),
                    q5_float(1, 80, 8.0),
                    q5_float(2, 5, 9.0),
                ],
                vec![q5_hist(2, 20, 2), q5_hist(2, 40, 40)],
            ),
            (
                vec![
                    q5_float(1, 30, 3.0),
                    q5_float(1, 70, 7.0),
                    q5_float(3, 5, 0.25),
                ],
                vec![q5_hist(2, 30, 3), q5_hist(2, 40, 400), q5_hist(4, 1, 1)],
            ),
        ];
        let mut floats = Vec::new();
        let mut hists = Vec::new();
        let mut starts = Vec::new();
        for (run_floats, run_hists) in &runs {
            starts.push((floats.len(), hists.len()));
            floats.extend(run_floats.iter().copied());
            hists.extend(run_hists.iter().cloned());
        }
        // Every id has labels, so every id is a series.
        let labels: HashMap<Fingerprint, LabelSet> = (1..=4u128)
            .map(|fp| {
                let set = LabelSet::from_verbatim(vec![("id".to_string(), fp.to_string())]);
                (Fingerprint::from_raw(fp), set)
            })
            .collect();
        // Today's answer: the rows sorted, then grouped.
        let mut want_f = floats.clone();
        want_f.sort_unstable_by_key(|r| (r.fingerprint, r.unix_milli, r.value.to_bits()));
        let mut want_h = hists.clone();
        want_h.sort_by_key(|r| (r.fingerprint, r.unix_milli));
        let want =
            super::super::exec::group_merged_rows(want_f, want_h, &labels, "m").expect("group");
        let got =
            merge_selector(floats.clone(), hists.clone(), &starts, &labels, "m").expect("merge");
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "with histograms");
        // Floats alone take the float-only grouping.
        let mut want_f = floats.clone();
        want_f.sort_unstable_by_key(|r| (r.fingerprint, r.unix_milli, r.value.to_bits()));
        let want =
            super::super::exec::group_merged_rows(want_f, vec![], &labels, "m").expect("group");
        let float_starts: Vec<(usize, usize)> = starts.iter().map(|s| (s.0, 0)).collect();
        let got = merge_selector(floats, vec![], &float_starts, &labels, "m").expect("merge");
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "floats alone");
    }

    /// **R1 (issue #917, review round 1)**: merging three sources' rows
    /// holds no second copy of them, float or histogram. 600,000 float rows,
    /// as three peers send `sum(rate(m[5m]))` over 10,000 series of 60
    /// samples, and 30,000 histogram rows. Only every 1,000th id has labels,
    /// so the series returned are few and a copy of the rows cannot hide
    /// inside them: beyond its input, the merge may hold the series it
    /// returns, one series' scratch and a few bookkeeping entries per
    /// source.
    #[test]
    fn the_merge_holds_one_copy_of_the_rows() {
        let n_series = 10_000u128;
        for with_hists in [false, true] {
            let mut labels = HashMap::new();
            let mut floats = Vec::new();
            let mut hists = Vec::new();
            let mut starts = Vec::new();
            for source in 0..3u128 {
                starts.push((floats.len(), hists.len()));
                for i in (source..n_series).step_by(3) {
                    if i % 1_000 == 0 {
                        labels.insert(
                            Fingerprint::from_raw(i),
                            LabelSet::from_verbatim(vec![("instance".to_string(), i.to_string())]),
                        );
                    }
                    for step in 0..60i64 {
                        floats.push(q5_float(i, step * 10_000, step as f64));
                    }
                    if with_hists {
                        for step in 0..3i64 {
                            hists.push(q5_hist(i, step * 10_000 + 5_000, step as u64));
                        }
                    }
                }
            }
            let rows = floats.capacity() * size_of::<SampleRow>()
                + hists.capacity() * size_of::<HistSampleRow>();
            alloc_meter::watch();
            let series = merge_selector(floats, hists, &starts, &labels, "m").expect("merge");
            let peak = alloc_meter::stop();
            assert_eq!(series.len(), 10, "the labelled ids");
            let output = merged_bytes(&series) as i64;
            // One series' scratch: its rows, and 1 KiB for the runs' and
            // offsets' bookkeeping, a few entries per source.
            let scratch =
                (60 * size_of::<SampleRow>() + 3 * size_of::<HistSampleRow>()) as i64 + 1_024;
            // Issue #964: what each label set holds beyond its charge, which
            // the charge leaves out: the shared block's two counts and
            // vector header, and the spare capacity of its pairs and text.
            let uncharged: i64 = series
                .iter()
                .map(|one_series| {
                    let labels = &one_series.labels.0;
                    (2 * size_of::<usize>()
                        + size_of::<Vec<(String, String)>>()
                        + (labels.capacity() - labels.len()) * size_of::<(String, String)>()
                        + labels
                            .iter()
                            .map(|(k, v)| k.capacity() - k.len() + v.capacity() - v.len())
                            .sum::<usize>()) as i64
                })
                .sum();
            assert!(
                peak <= output + uncharged + scratch,
                "histograms {with_hists}: the merge's peak {peak} B beyond its input, \
                 against its output {output} B, its labels' uncharged {uncharged} B and \
                 one series' scratch {scratch} B (the rows are {rows} B)"
            );
        }
    }

    fn merged_bytes(series: &Vec<FetchedSeries>) -> u64 {
        use futures::FutureExt;
        sized(series).now_or_never().expect("nobody stops it")
    }

    /// Issue #990: the sizes of merged series are taken no further than the
    /// next series, one after the stop.
    #[tokio::test]
    async fn a_stopped_merge_sizes_no_more_series() {
        let request = request_memory::Requests::default().enter("/q", "id");
        let series = Vec::new();
        let none = request_memory::scope(Arc::clone(&request), sized(&series));
        request.stop();
        assert_eq!(none.await, 0, "no series, nothing to ask before");
        let labels = HashMap::from([(Fingerprint::from_raw(1), LabelSet::default())]);
        let rows = vec![q5_float(1, 10, 1.0)];
        let series = merge_selector(rows, Vec::new(), &[(0, 0)], &labels, "m").expect("a merge");
        let one = request_memory::scope(Arc::clone(&request), sized(&series));
        assert!(futures::poll!(std::pin::pin!(one)).is_pending());
    }

    /// Issue #990: a copy out of this server's store that was let in ends at
    /// the next series when the request is told to stop, or is past its
    /// own limit.
    #[tokio::test]
    async fn a_stopped_copy_takes_no_next_series() {
        for (limit, stop) in [(u64::MAX, true), (0, false)] {
            let request = request_memory::Requests::default().enter("/q", "id");
            let copied = request_memory::scope(Arc::clone(&request), async {
                let mut rows = Rows {
                    rows: vec![Default::default()],
                    sources: vec![Vec::new()],
                    unrequested: Vec::new(),
                    hist_heap: 0,
                    floats_total: 0,
                    hists_total: 0,
                    peak: Arc::default(),
                };
                let mut last = None;
                let mut copy = |series, at| {
                    let of = (0, Fingerprint::from_raw(series));
                    rows.copy_in(&mut last, limit, of, at, Value::Float(0))
                };
                assert!(copy(1, 10).is_continue());
                if stop {
                    request.stop();
                }
                assert!(copy(1, 20).is_continue(), "the series it is at");
                assert!(copy(2, 10).is_break());
                rows.rows[0].0.len()
            });
            assert_eq!(copied.await, 2);
        }
    }

    /// Issue #990: rows are not copied, and not merged, when what is left of
    /// the process's memory is less; the request is told that it needs more.
    /// Its own limit is asked first.
    #[tokio::test]
    async fn a_copy_that_does_not_fit_is_refused_before_it_starts() {
        assert!(admitted(10, 10, 5) && !admitted(11, 10, 5), "its own limit");
        let selected = || Selected {
            id: 0,
            name: "m".to_string(),
            compiled: None,
            ids: vec![Fingerprint::from_raw(1)],
            labels: HashMap::from([(Fingerprint::from_raw(1), LabelSet::default())]),
            lo: 0,
            hi: 100,
            hist_rule: false,
            name_prefix: None,
        };
        let rows = || Rows {
            rows: vec![(vec![q5_float(1, 10, 1.0)], Vec::new())],
            sources: vec![vec![(0, 0)]],
            unrequested: Vec::new(),
            hist_heap: 0,
            floats_total: 1,
            hists_total: 0,
            peak: Arc::default(),
        };
        let request = request_memory::Requests::default().enter("/q", "id");
        let merge = |request: &Arc<request_memory::RequestMemory>| {
            let request = Arc::clone(request);
            request_memory::scope(request, async move {
                merge_all(rows(), &[selected()], request_memory::fits)
                    .await
                    .map(|merged| merged.1)
            })
        };
        let held = merge(&request).await.expect("a merge");
        assert!(held > 0);
        // Two selectors: each is asked for alone.
        let request = request_memory::Requests::default().enter("/q", "id");
        let asked = std::cell::RefCell::new(Vec::new());
        let fits = |bytes| {
            asked.borrow_mut().push(bytes);
            true
        };
        let merged = request_memory::scope(Arc::clone(&request), async {
            let mut both = rows();
            both.rows.push(both.rows[0].clone());
            both.sources.push(both.sources[0].clone());
            let two = [
                selected(),
                Selected {
                    id: 1,
                    ..selected()
                },
            ];
            merge_all(both, &two, fits).await
        });
        assert_eq!(merged.await.expect("a merge").0.get(1).len(), 1);
        assert_eq!(*asked.borrow(), [held, held]);
        request_memory::set_last(1);
        let admits = async { admitted(5, 10, 5) };
        let admitted = request_memory::scope(Arc::clone(&request), admits).await;
        assert!(!admitted && request.is_stopped() && request.needs_more());
        // The same before another server's rows are copied.
        let request = request_memory::Requests::default().enter("/q", "id");
        let mut taken = rows();
        let refused = request_memory::scope(Arc::clone(&request), async {
            let mut sink = PeerSink {
                rows: &mut taken,
                of_read: &[0],
                hist_rule: &[false],
                unrequested: Vec::new(),
                limit: u64::MAX,
                hist_refused: false,
                over: None,
            };
            let counts = wire::ReadCounts {
                floats: 1,
                hists: 0,
                series: 1,
                unrequested: 0,
            };
            !sink.counts(&[counts])
        });
        assert!(refused.await && request.needs_more());
        let request = request_memory::Requests::default().enter("/q", "id");
        let mut merging = std::pin::pin!(merge(&request));
        assert!(futures::poll!(&mut merging).is_pending(), "it merged");
        assert!(request.needs_more());
        request_memory::set_last(u64::MAX);
    }

    /// Issue #990: in these shapes a selector's merge asks for no less than
    /// its series hold afterwards, and no more than the times stated. Other
    /// labels, or rows stored twice, can take it further: no guarantee.
    #[tokio::test]
    async fn a_merge_asks_for_what_it_will_hold_within_a_factor() {
        const SERIES: u128 = 8_000;
        // A series' floats and histograms, by its number.
        type Shape = fn(u128) -> (i64, i64);
        let shapes: [(&str, Shape, u64); 11] = [
            ("one sample", |_| (1, 0), 2),
            ("five", |_| (5, 0), 2),
            ("full vectors", |_| (64, 0), 2),
            ("just past full", |_| (65, 0), 2),
            ("a panel", |_| (240, 0), 2),
            ("63 and 65", |id| (63 + (id % 2) as i64 * 2, 0), 2),
            ("64 and 65", |id| (64 + (id % 2) as i64, 0), 2),
            ("1 and 240", |id| (1 + (id % 2) as i64 * 239, 0), 2),
            ("one in eight", |id| (i64::from(id % 8 == 0) * 64, 0), 4),
            ("histograms", |_| (0, 8), 2),
            ("both", |_| (8, 8), 2),
        ];
        for (shape, samples, most) in shapes {
            let labels = (1..=SERIES).map(|id| {
                let pairs = [
                    ("instance".to_string(), format!("10.0.0.{id}:9100")),
                    ("job".to_string(), "node".to_string()),
                ];
                let labels = LabelSet::from_normalized(pairs).0;
                (Fingerprint::from_raw(id), labels)
            });
            let selected = Selected {
                id: 0,
                name: "node_load1".to_string(),
                compiled: None,
                ids: (1..=SERIES).map(Fingerprint::from_raw).collect(),
                labels: labels.collect(),
                lo: 0,
                hi: 1_000,
                hist_rule: false,
                name_prefix: None,
            };
            let floats: Vec<_> = (1..=SERIES)
                .flat_map(|id| (0..samples(id).0).map(move |at| q5_float(id, at, 1.0)))
                .collect();
            let one_bucket = |id, at| HistSampleRow {
                pos_span_offsets: vec![0],
                pos_span_lengths: vec![1],
                pos_bucket_deltas: vec![1],
                ..q5_hist(id, at, 1)
            };
            let hists: Vec<_> = (1..=SERIES)
                .flat_map(|id| (0..samples(id).1).map(move |at| one_bucket(id, 1_000 + at)))
                .collect();
            let rows = Rows {
                floats_total: floats.len(),
                hists_total: hists.len(),
                hist_heap: hists.iter().map(hist_row_heap).sum(),
                rows: vec![(floats, hists)],
                sources: vec![vec![(0, 0)]],
                unrequested: Vec::new(),
                peak: Arc::default(),
            };
            let asked = std::cell::Cell::new(0);
            let fits = |bytes| {
                asked.set(bytes);
                true
            };
            let (_, held) = merge_all(rows, &[selected], fits).await.expect("a merge");
            let asked = asked.get();
            println!("{shape}: asked for {asked} bytes, holds {held}");
            assert!(
                (held..=held * most).contains(&asked),
                "{shape}: asked for {asked} bytes, holds {held}"
            );
        }
    }

    /// Issue #990: a merge told to stop makes no more series, from one
    /// source or several, with histograms or without.
    #[tokio::test]
    async fn a_stopped_merge_makes_no_more_series() {
        let labels: HashMap<_, _> = (1..=2u128)
            .map(|raw| (Fingerprint::from_raw(raw), LabelSet::default()))
            .collect();
        for sources in [vec![(0, 0)], vec![(0, 0), (1, 1)]] {
            for with_hists in [false, true] {
                let merge = || {
                    let floats = vec![q5_float(1, 10, 1.0), q5_float(2, 10, 2.0)];
                    let hists = if with_hists {
                        vec![q5_hist(1, 20, 1), q5_hist(2, 20, 1)]
                    } else {
                        Vec::new()
                    };
                    merge_selector(floats, hists, &sources, &labels, "m").expect("merge")
                };
                assert_eq!(merge().len(), 2);
                let request = request_memory::Requests::default().enter("/q", "id");
                request.stop();
                let stopped = request_memory::scope(request, async { merge() }).await;
                assert!(stopped.is_empty(), "{sources:?} histograms {with_hists}");
            }
        }
    }

    /// Issue #917: the bytes this thread holds beyond what it held when
    /// watching began, at their most. Per thread: the allocator serves every
    /// thread of the test binary, and the merge measured runs on the test's
    /// own.
    pub(crate) mod alloc_meter {
        use std::alloc::{GlobalAlloc, Layout};
        use std::cell::Cell;
        use std::sync::atomic::Ordering::Relaxed;
        use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize};

        struct Meter;

        thread_local! {
            static LIVE: Cell<i64> = const { Cell::new(0) };
            static BASE: Cell<Option<i64>> = const { Cell::new(None) };
            static PEAK: Cell<i64> = const { Cell::new(0) };
            static COUNT: Cell<u64> = const { Cell::new(0) };
            static PHASE: Cell<usize> = const { Cell::new(0) };
            static PHASE_PEAKS: Cell<[i64; PHASES]> = const { Cell::new([0; PHASES]) };
        }

        /// The phases a watched run is split into (issue #989 step 3.2).
        pub const PHASES: usize = 3;

        /// One allocation counted while watching.
        fn counted() {
            if let Ok(Some(_)) = BASE.try_with(Cell::get) {
                let _ = COUNT.try_with(|c| c.set(c.get() + 1));
            }
        }

        fn add(bytes: i64) {
            let _ = LIVE.try_with(|live_cell| {
                let live = live_cell.get() + bytes;
                live_cell.set(live);
                if let Ok(Some(base)) = BASE.try_with(Cell::get) {
                    let _ = PEAK.try_with(|p| p.set(p.get().max(live - base)));
                    if let Ok(phase) = PHASE.try_with(Cell::get) {
                        let _ = PHASE_PEAKS.try_with(|peaks_cell| {
                            let mut peaks = peaks_cell.get();
                            peaks[phase] = peaks[phase].max(live - base);
                            peaks_cell.set(peaks);
                        });
                    }
                }
            });
        }

        // SAFETY: delegates to the system allocator; the only side effect is
        // thread-local counters, which allocate nothing.
        unsafe impl GlobalAlloc for Meter {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                let block = unsafe { pulsus_meter::Counting.alloc(layout) };
                if !block.is_null() {
                    counted();
                    add(layout.size() as i64);
                    joined(|s| s.add(layout.size() as i64, true, task_key(), layout.size()));
                }
                block
            }
            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                let block = unsafe { pulsus_meter::Counting.alloc_zeroed(layout) };
                if !block.is_null() {
                    counted();
                    add(layout.size() as i64);
                    joined(|s| s.add(layout.size() as i64, true, task_key(), layout.size()));
                }
                block
            }
            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                add(-(layout.size() as i64));
                joined(|s| s.add(-(layout.size() as i64), false, task_key(), 0));
                unsafe { pulsus_meter::Counting.dealloc(ptr, layout) }
            }
            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                let moved = unsafe { pulsus_meter::Counting.realloc(ptr, layout, new_size) };
                if !moved.is_null() {
                    counted();
                    add(new_size as i64 - layout.size() as i64);
                    joined(|shared| {
                        shared.add(
                            new_size as i64 - layout.size() as i64,
                            true,
                            task_key(),
                            new_size,
                        )
                    });
                }
                moved
            }
        }

        #[global_allocator]
        static METER: Meter = Meter;

        pub fn watch() {
            BASE.set(Some(LIVE.get()));
            PEAK.set(0);
            COUNT.set(0);
            PHASE.set(0);
            PHASE_PEAKS.set([0; PHASES]);
        }

        /// From now on, peaks count towards `phase` (0 from [`watch`]).
        pub fn phase(phase: usize) {
            PHASE.set(phase.min(PHASES - 1));
        }

        /// Each phase's peak since [`watch`], relative to it.
        pub fn phase_peaks() -> [i64; PHASES] {
            PHASE_PEAKS.get()
        }

        /// The bytes this thread holds now beyond what it held at [`watch`].
        pub fn live() -> i64 {
            LIVE.get() - BASE.get().unwrap_or(0)
        }

        /// The allocations (and reallocations) since [`watch`].
        pub fn count() -> u64 {
            COUNT.get()
        }

        pub fn stop() -> i64 {
            BASE.set(None);
            PEAK.get()
        }

        /// T-P4a-15: one meter every joined thread counts into: the
        /// test's thread and its runtime's blocking threads, where pushed
        /// nodes are built and the query is evaluated.
        pub struct Shared {
            live: AtomicI64,
            base: AtomicI64,
            on: AtomicBool,
            peak: AtomicI64,
            count: AtomicU64,
            phase: AtomicUsize,
            phase_peaks: [AtomicI64; PHASES],
            learning: AtomicBool,
            background: [AtomicU64; 4],
            bytes: AtomicU64,
        }

        /// The running tokio task, as a nonzero key; 0 outside a task.
        fn task_key() -> u64 {
            struct Fnv(u64);
            impl std::hash::Hasher for Fnv {
                fn finish(&self) -> u64 {
                    self.0
                }
                fn write(&mut self, bytes: &[u8]) {
                    for byte in bytes {
                        self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
                    }
                }
            }
            match tokio::task::try_id() {
                Some(id) => {
                    let mut hasher = Fnv(0xcbf2_9ce4_8422_2325);
                    std::hash::Hash::hash(&id, &mut hasher);
                    hasher.0 | 1
                }
                None => 0,
            }
        }

        thread_local! {
            static JOINED: Cell<Option<&'static Shared>> = const { Cell::new(None) };
        }

        fn joined(change: impl FnOnce(&'static Shared)) {
            if let Ok(Some(shared)) = JOINED.try_with(Cell::get) {
                change(shared);
            }
        }

        impl Shared {
            /// A new meter, held for the test binary's life.
            pub fn leak() -> &'static Shared {
                Box::leak(Box::new(Shared {
                    live: AtomicI64::new(0),
                    base: AtomicI64::new(0),
                    on: AtomicBool::new(false),
                    peak: AtomicI64::new(0),
                    count: AtomicU64::new(0),
                    phase: AtomicUsize::new(0),
                    phase_peaks: [const { AtomicI64::new(0) }; PHASES],
                    learning: AtomicBool::new(false),
                    background: [const { AtomicU64::new(0) }; 4],
                    bytes: AtomicU64::new(0),
                }))
            }

            /// This thread counts into `self` from now on.
            pub fn join(&'static self) {
                JOINED.set(Some(self));
            }

            fn add(&self, bytes: i64, counted: bool, task: u64, size: usize) {
                if task != 0 {
                    if self.learning.load(Relaxed) {
                        if counted && !self.background.iter().any(|b| b.load(Relaxed) == task) {
                            for slot in &self.background {
                                if slot.compare_exchange(0, task, Relaxed, Relaxed).is_ok() {
                                    break;
                                }
                            }
                        }
                        return;
                    }
                    if self.background.iter().any(|b| b.load(Relaxed) == task) {
                        return;
                    }
                }
                let live = self.live.fetch_add(bytes, Relaxed) + bytes;
                if self.on.load(Relaxed) {
                    if counted {
                        self.count.fetch_add(1, Relaxed);
                        self.bytes.fetch_add(size as u64, Relaxed);
                    }
                    let above_base = live - self.base.load(Relaxed);
                    self.peak.fetch_max(above_base, Relaxed);
                    self.phase_peaks[self.phase.load(Relaxed)].fetch_max(above_base, Relaxed);
                }
            }

            /// While on, every task that allocates is learned as a
            /// background task, and its allocations are never counted.
            pub fn learn(&self, on: bool) {
                self.learning.store(on, Relaxed);
            }

            /// How many background tasks were learned.
            pub fn background(&self) -> usize {
                self.background
                    .iter()
                    .filter(|b| b.load(Relaxed) != 0)
                    .count()
            }

            pub fn watch(&self) {
                self.base.store(self.live.load(Relaxed), Relaxed);
                self.peak.store(0, Relaxed);
                self.count.store(0, Relaxed);
                self.bytes.store(0, Relaxed);
                self.phase.store(0, Relaxed);
                for peak in &self.phase_peaks {
                    peak.store(0, Relaxed);
                }
                self.on.store(true, Relaxed);
            }

            pub fn phase(&self, phase: usize) {
                self.phase.store(phase.min(PHASES - 1), Relaxed);
            }

            pub fn phase_peaks(&self) -> [i64; PHASES] {
                std::array::from_fn(|i| self.phase_peaks[i].load(Relaxed))
            }

            pub fn live(&self) -> i64 {
                self.live.load(Relaxed) - self.base.load(Relaxed)
            }

            pub fn count(&self) -> u64 {
                self.count.load(Relaxed)
            }

            /// The bytes of every counted allocation (a reallocation's new
            /// size), summed.
            pub fn bytes(&self) -> u64 {
                self.bytes.load(Relaxed)
            }

            pub fn stop(&self) -> i64 {
                self.on.store(false, Relaxed);
                self.peak.load(Relaxed)
            }
        }
    }

    /// Gate E1's fixture, read from its program.
    #[allow(dead_code)]
    mod e1 {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../pulsus-promql/examples/series_first_bench.rs"
        ));
    }

    /// G3 over E1's fixture: its plan, its data and the merged input's
    /// bytes.
    fn mb1c_input() -> (pulsus_promql::QueryPlan, SeriesData, u64) {
        mb1c_input_of(e1::QUERIES[0].1)
    }

    /// `q` over E1's fixture: its plan, its data and the merged input's
    /// bytes.
    fn mb1c_input_of(query: &str) -> (pulsus_promql::QueryPlan, SeriesData, u64) {
        let series = e1::fixture();
        let merged = merged_bytes(&series);
        let planned = pulsus_promql::plan(
            &pulsus_promql::parse(query).expect("parse"),
            e1::range_params(),
        )
        .expect("plan");
        let mut data = SeriesData::new();
        data.insert(0, series);
        (planned, data, merged)
    }

    /// The result of one evaluation as the memory route holds it, whether
    /// its bound tripped, the bytes the verdict reads, the bound's held
    /// bytes and its charges.
    type Mb1cRun = (
        Result<(QueryValue, Annotations), ReadError>,
        bool,
        u64,
        u64,
        u64,
    );

    /// [`mb1c_input`] evaluated with a bound of `limit` over the merged
    /// input.
    fn mb1c_run(input: &(pulsus_promql::QueryPlan, SeriesData, u64), limit: u64) -> Mb1cRun {
        let (planned, data, merged) = input;
        let bound = ByteBound::new(*merged, limit, limit);
        let result = pulsus_promql::evaluate_cancellable(
            planned,
            data,
            pulsus_promql::CancelToken::never().with_bound(Arc::clone(&bound)),
        )
        .map_err(ReadError::Promql);
        let post = match &result {
            Ok((value, _)) => merged + result_bytes(value),
            Err(_) => 0,
        };
        (result, bound.tripped(), post, bound.held(), bound.charges())
    }

    /// **T-P4a-14 (c)**: the memory route's series-first node charges and
    /// holds what main's did, and refuses at the same byte.
    #[test]
    fn t_p4a_14_c_the_series_first_node_charges_as_main() {
        let input = mb1c_input_of(e1::QUERIES[1].1);
        let (_, tripped, _, held, charges) = mb1c_run(&input, u64::MAX);
        assert!(!tripped);
        let (evaluated, tripped, _, _, _) = mb1c_run(&input, held - 1);
        let got = (held, charges, eval_verdict(&evaluated, tripped));
        println!(
            "T-P4a-14c {} held={} charges={} verdict={:?}",
            e1::QUERIES[1].1,
            got.0,
            got.1,
            got.2
        );
        assert_eq!(got, (T_P4A_14C.0, T_P4A_14C.1, T_P4A_14C.2));
    }

    const T_P4A_14C: (u64, u64, Verdict) = (24_680_308, 14_004, Verdict::Refused);

    /// **MB1 (c)** (addendum r2): a root `rate` whose last charge, the
    /// finalizer's matrix, passes a limit one byte below what it holds has
    /// its answer and is served; G3 at the same margin is stopped mid-run,
    /// since its last steps add no bytes and a check follows the trip, and
    /// is refused. Both through E1's fixture.
    #[test]
    fn a_finished_answer_is_served_and_a_stopped_one_refused() {
        let input = mb1c_input_of(e1::QUERIES[2].1);
        let (want, tripped, _, held, _) = mb1c_run(&input, u64::MAX);
        assert!(!tripped);
        let (result, tripped, _, _, _) = mb1c_run(&input, held - 1);
        assert!(tripped, "root rate: tripped");
        assert_eq!(eval_verdict(&result, tripped), Verdict::Served, "root rate");
        assert_eq!(
            format!("{:?}", result.map(|(v, _)| v)),
            format!("{:?}", want.map(|(v, _)| v)),
            "root rate: the unbounded answer"
        );

        let input = mb1c_input();
        let (_, tripped, _, held, _) = mb1c_run(&input, u64::MAX);
        assert!(!tripped);
        let (evaluated, tripped, _, _, _) = mb1c_run(&input, held - 1);
        assert_eq!(
            eval_verdict(&evaluated, tripped),
            Verdict::Refused,
            "G3, a mid-run trip"
        );
    }
}
