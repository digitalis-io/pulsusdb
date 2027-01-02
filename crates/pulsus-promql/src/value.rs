//! Evaluator I/O data types: what the fetch layer (issue #31's
//! `pulsus-read::metrics::exec`) hands the pure evaluator, and what the
//! evaluator hands back. No ClickHouse/network types leak in here — this
//! module is as pure as the rest of the crate.

use std::collections::HashMap;
use std::sync::Arc;

use pulsus_model::{Fingerprint, FloatHistogram, STALE_NAN_BITS};

use crate::plan::{KeptLabels, SelectorId};

/// One `(timestamp_ms, value)` point. `t_ms` is milliseconds since the
/// Unix epoch (`metric_samples.unix_milli`, docs/schemas.md §2.3) —
/// verbatim, never rounded.
///
/// **Native-histogram channel (M7-A5a; M7-A5b-i migrated the type from the
/// integer [`pulsus_model::NativeHistogram`] to [`FloatHistogram`]):** `h`
/// carries a decoded, float-bucket histogram for a histogram sample (from
/// `metric_hist_samples`, merged into the sample stream by the read path,
/// `NativeHistogram::to_float`'d once at `decode_hist` — no integer
/// histogram survives past the read boundary). It is `Some` only for a
/// histogram value; a float sample leaves it `None` and reads `v`. The two
/// are mutually exclusive by construction — `metric_samples` and
/// `metric_hist_samples` never carry the same `(name, fp, unix_milli)`.
/// `Box`ed so the float `Sample` stays small (a null pointer, no heap
/// alloc for the `None` case). `Copy` is dropped for `Clone` because
/// `FloatHistogram` owns `Vec`s. `FloatHistogram` (not the integer form) is
/// also THE eval-result type: `rate`/`sum`/binop-derived histogram outputs
/// carry fractional bucket counts the integer form cannot represent
/// (M7-A5b plan v3 finding 1).
#[derive(Debug, Clone)]
pub struct Sample {
    pub t_ms: i64,
    pub v: f64,
    pub h: Option<Box<FloatHistogram>>,
}

impl Sample {
    /// A float sample (`h: None`).
    pub fn float(t_ms: i64, value: f64) -> Self {
        Self {
            t_ms,
            v: value,
            h: None,
        }
    }

    /// A native-histogram sample. `v` is unused for a histogram value and
    /// set to `0.0` so the hand-written `PartialEq` float arm (`v == v`)
    /// holds and `h` disambiguates.
    pub fn hist(t_ms: i64, histogram: FloatHistogram) -> Self {
        Self {
            t_ms,
            v: 0.0,
            h: Some(Box::new(histogram)),
        }
    }

    /// Whether this sample is Prometheus's stale marker: the float
    /// `STALE_NAN` bit pattern, or (for a histogram) a `sum` carrying that
    /// same pattern (A4 encodes histogram staleness as an empty histogram
    /// with `sum = STALE_NAN_BITS`). An ordinary NaN is never stale — only
    /// this exact bit pattern is (`value.IsStaleNaN`).
    pub fn is_stale(&self) -> bool {
        match &self.h {
            Some(histogram) => histogram.sum.to_bits() == STALE_NAN_BITS,
            None => self.v.to_bits() == STALE_NAN_BITS,
        }
    }
}

/// Bit-exact equality preserving the pre-M7 derived float semantics: the
/// float value compares with native `f64::eq` (`self.v == o.v`, so
/// `NaN != NaN`, exactly the old `#[derive(PartialEq)]`), and the
/// histogram channel compares by [`FloatHistogram::bits_eq`]. A float
/// sample (`h: None`) and a histogram sample (`h: Some`) are never equal.
impl PartialEq for Sample {
    fn eq(&self, other: &Self) -> bool {
        self.t_ms == other.t_ms && self.v == other.v && hist_opt_eq(&self.h, &other.h)
    }
}

/// One range-vector (matrix) point: a float or histogram value at `t_ms`.
/// The histogram channel mirrors [`Sample::h`]. `PartialEq` is hand-written
/// (same contract as [`Sample`]) because [`FloatHistogram`] lacks a derive
/// (NaN-bearing `sum`/`zero_threshold`/`custom_values`).
#[derive(Debug, Clone)]
pub struct Point {
    pub t_ms: i64,
    pub v: f64,
    pub h: Option<Box<FloatHistogram>>,
}

impl Point {
    /// A float point (`h: None`).
    pub fn float(t_ms: i64, value: f64) -> Self {
        Self {
            t_ms,
            v: value,
            h: None,
        }
    }

    /// A native-histogram point (`v` set to `0.0`, see [`Sample::hist`]).
    pub fn hist(t_ms: i64, histogram: FloatHistogram) -> Self {
        Self {
            t_ms,
            v: 0.0,
            h: Some(Box::new(histogram)),
        }
    }
}

impl PartialEq for Point {
    fn eq(&self, other: &Self) -> bool {
        self.t_ms == other.t_ms && self.v == other.v && hist_opt_eq(&self.h, &other.h)
    }
}

/// A float point compares equal to a `(t_ms, value)` tuple with the exact
/// pre-M7 semantics (`v` via native `f64::eq`), so the `RangeSeries.points:
/// Vec<(i64, f64)>` → `Vec<Point>` migration leaves every existing
/// float-matrix `assert_eq!(series.points, vec![(t, v), …])` verdict
/// unchanged (AC5, diff-gated). A histogram point (`h: Some`) is never
/// equal to a bare float tuple — the tuple carries no histogram — so this
/// can never mask a histogram-valued point as a float.
impl PartialEq<(i64, f64)> for Point {
    fn eq(&self, other: &(i64, f64)) -> bool {
        self.h.is_none() && self.t_ms == other.0 && self.v == other.1
    }
}

/// Shared histogram-channel equality for the hand-written `PartialEq`s
/// ([`Sample`], [`Point`], [`InstantSample`], [`RangeSeries`]): both absent
/// is equal, both present compares by bits, presence-mismatch is unequal.
fn hist_opt_eq(left: &Option<Box<FloatHistogram>>, right: &Option<Box<FloatHistogram>>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(x), Some(y)) => x.bits_eq(y),
        _ => false,
    }
}

/// A thin, sorted `(key, value)` label vector — deliberately not
/// `pulsus_model::LabelSet` (which canonicalizes keys and is tuned for the
/// ingest path): the evaluator only ever needs sort + equality + grouping,
/// and `__name__` is dropped per Prometheus's output-label rule (a query
/// result's series labels never carry the metric name as a plain label —
/// docs/architecture.md §2.3's canonical label model, mirrored here for
/// query output).
///
/// Issue #964: the pairs sit behind an [`Arc`], so a clone shares them and
/// a write copies them first ([`Labels::make_mut`]). Equality, hashing,
/// ordering and `Debug` work on the pairs.
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash, PartialOrd, Ord)]
pub struct Labels(pub Arc<Vec<(String, String)>>);

impl Labels {
    /// Builds a [`Labels`] from `pairs`, sorting by key and dropping any
    /// `__name__` entry (Prometheus's output-label rule).
    pub fn new(pairs: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut pairs: Vec<(String, String)> =
            pairs.into_iter().filter(|(k, _)| k != "__name__").collect();
        pairs.sort();
        Labels(Arc::new(pairs))
    }

    /// Wraps pairs already sorted and without `__name__`.
    pub fn from_vec(pairs: Vec<(String, String)>) -> Self {
        Labels(Arc::new(pairs))
    }

    /// The pairs to write to, copied first when another clone shares them.
    pub fn make_mut(&mut self) -> &mut Vec<(String, String)> {
        Arc::make_mut(&mut self.0)
    }

    /// The pairs, copied only when another clone shares them.
    pub fn into_vec(self) -> Vec<(String, String)> {
        Arc::unwrap_or_clone(self.0)
    }

    /// The address of the shared pairs: equal for two clones of one set.
    pub fn ptr(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }

    /// What a memory charge counts for the pairs: a slot per pair and each
    /// key's and value's length.
    pub fn held_bytes(&self) -> usize {
        self.0.len() * std::mem::size_of::<(String, String)>()
            + self.0.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// The label set of a series' group.
    pub fn kept(&self, kept: KeptLabels<'_>) -> Labels {
        if kept == KeptLabels::Nothing {
            return Labels::default();
        }
        let pairs = self.0.iter().filter(|(label, _)| kept.keeps(label));
        Labels::from_vec(pairs.cloned().collect())
    }

    /// The label set retaining only `keys` — the `by (...)` matching set.
    pub fn only(&self, keys: &[String]) -> Labels {
        Labels::from_vec(
            self.0
                .iter()
                .filter(|(k, _)| keys.contains(k))
                .cloned()
                .collect(),
        )
    }

    /// The label set dropping `keys` — the `without (...)`/`ignoring (...)`
    /// matching set.
    pub fn without(&self, keys: &[String]) -> Labels {
        Labels::from_vec(
            self.0
                .iter()
                .filter(|(k, _)| !keys.contains(k))
                .cloned()
                .collect(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Sets `key` to `val`, overwriting an existing entry (issue #69,
    /// M6-06: `count_values`' value-label injection — the vendored
    /// `aggregators.test:467-479` "Overwrite label with output" cases).
    /// Preserves the sorted-by-key invariant. `__name__` must never be
    /// passed here — it is carried outside `Labels` by construction (see
    /// the type doc); callers route it to `InstantSample::metric_name`
    /// instead (the `eval::labels::set_or_delete` precedent).
    pub fn set(&mut self, key: String, val: String) {
        debug_assert!(
            key != "__name__",
            "__name__ is carried outside Labels — write metric_name instead"
        );
        let pairs = self.make_mut();
        match pairs.iter().position(|(k, _)| *k == key) {
            Some(i) => pairs[i].1 = val,
            None => {
                // Keys are unique, so key-sorted insertion preserves the
                // full `(key, value)` sort invariant.
                let pos = pairs.partition_point(|(k, _)| *k < key);
                pairs.insert(pos, (key, val));
            }
        }
    }
}

/// One resolved series' fetched samples, pre-sorted ascending by `t_ms`
/// (the fetch `ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)`
/// — docs/schemas.md §2.3), floats at one millisecond in value-bits order.
///
/// **`metric_name` (issue #85, M6-08c):** each fetched series' own metric
/// name, carried by the fetch layer alongside the `__name__`-free
/// [`Labels`] — the same split-name channel [`InstantSample::metric_name`]
/// documents, now starting at the fetch boundary. A concrete-name
/// selector's fetch sets every series to that one name; a matcher-only or
/// regex-`__name__` selector (`SelectorSpec::metric_name: None`) resolves
/// per-series names from its name-keyed source (the live label cache /
/// the test store's stored `__name__`), so the evaluator's bare-selector
/// arm emits **per-series** names instead of synthesizing one from the
/// spec. `None` only when the fetch source itself has no name for the
/// series (never the case for `metric_samples`-backed fetches).
#[derive(Debug, Clone, PartialEq)]
pub struct FetchedSeries {
    pub fingerprint: Fingerprint,
    pub metric_name: Option<String>,
    pub labels: Labels,
    pub samples: Vec<Sample>,
    /// Start timestamps aligned 1:1 with `samples`; `0` = unset (the
    /// upstream sentinel — `isStartTimestampReset`'s "value is 0" arm,
    /// `promql/functions.go:705-708` @ v3.13.0 `40af9c2`). Production
    /// fetches always construct `None` (the ClickHouse `metric_samples`
    /// schema has no ST column); only the promqltest store populates it.
    /// Consumed exclusively by `rate`/`irate`/`increase`/`resets`
    /// (`engine.go:2243-2246`'s four-function gate).
    pub start_ts: Option<Vec<i64>>,
    /// Issue #18 part B (plan Q12): for a `rate`/`increase` source routed
    /// to a rollup level under 720 s, the intervals no level covers and
    /// the raw samples read around them. A window reaching into one of
    /// those intervals is evaluated over these samples instead of
    /// `samples`. `None` everywhere else.
    pub raw_overlay: Option<RawOverlay>,
}

/// Issue #18 part B (plan Q12): the raw read of a routed counter series
/// around the time no rollup level covers.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RawOverlay {
    /// The uncovered intervals `(a, b]`, sorted and disjoint.
    pub pieces: Vec<(i64, i64)>,
    /// The series' samples as the raw route reads them over each piece
    /// widened by the range on both sides, histogram samples included.
    pub samples: Vec<Sample>,
}

impl RawOverlay {
    /// Whether the window `(lo, hi]` reaches into a piece: `lo < b` and
    /// `hi > a` for some piece `(a, b]`.
    pub(crate) fn touches(&self, lo: i64, hi: i64) -> bool {
        self.pieces.iter().any(|&(a, b)| lo < b && hi > a)
    }
}

/// Every selector's fetched series, keyed by [`SelectorId`] — populated by
/// the fetch layer, consumed by [`crate::eval::evaluate`]. A selector
/// matching zero fingerprints is present with an empty `Vec`, never a
/// missing key (edge case 8: absent series is an empty result, not an
/// error).
#[derive(Debug, Clone, Default)]
pub struct SeriesData {
    by_selector: HashMap<SelectorId, Vec<FetchedSeries>>,
    /// Issue #579: aggregate nodes the database already answered, keyed by
    /// the `Aggregate` node's `self_pos`. The evaluator returns a node's
    /// vector from here and evaluates nothing below it.
    pushed: HashMap<usize, PushedNode>,
    /// Issue #18: the second read of a range query read at a level's
    /// bucket ends — each selector's series over the steps after the last
    /// bucket end, keyed by [`SelectorId`].
    tail: HashMap<SelectorId, Vec<FetchedSeries>>,
    /// Issue #18 part 2b: the second read's pushed nodes, by `self_pos`.
    tail_pushed: HashMap<usize, PushedNode>,
    /// Issue #18 part 2b: the time the second read's steps start.
    tail_from_ms: Option<i64>,
    /// Issue #1171: the points of the plan's charts
    /// ([`crate::plan::QueryPlan::charts`]), in their order.
    charts: Box<[MaterializedSubquery]>,
}

/// A chart's series as the windows over them look at them, in the order of
/// their names and labels.
fn chart_points(series: Vec<RangeSeries>) -> MaterializedSubquery {
    let mut series: Vec<MaterializedSeries> = series
        .into_iter()
        .map(|one_series| MaterializedSeries {
            labels: one_series.labels,
            metric_name: one_series.metric_name,
            drop_name: one_series.drop_name,
            samples: one_series.points.into_iter().map(inner_sample).collect(),
        })
        .collect();
    series.sort_by(|one, other| {
        (&one.metric_name, &one.labels).cmp(&(&other.metric_name, &other.labels))
    });
    MaterializedSubquery { series }
}

/// A chart's point as a sample that a window looks at.
fn inner_sample(point: Point) -> Sample {
    let Point { t_ms, v, mut h } = point;
    forget_reset(&mut h);
    Sample { t_ms, v, h }
}

/// Issue #125 — the pin's `evalSubquery` hint rule (`engine.go:2036-2043`):
/// NotCounterReset AND CounterReset hints on subquery output samples are
/// reset to Unknown, "because we might otherwise miss a counter reset
/// happening in samples not returned by the subquery, or we might
/// over-detect counter resets if the sample with a counter reset is returned
/// multiple times". Gauge and Unknown pass through.
pub(crate) fn forget_reset(histogram: &mut Option<Box<FloatHistogram>>) {
    use pulsus_model::CounterResetHint::{CounterReset, NotCounterReset, Unknown};
    if let Some(histogram) = histogram
        && matches!(histogram.counter_reset_hint, NotCounterReset | CounterReset)
    {
        histogram.counter_reset_hint = Unknown;
    }
}

/// One materialized subquery: its inner expression at every moment of its
/// grid, worked out here once for the query or read as a chart, grouped per
/// series. Samples are ascending; series are in the order of their names,
/// then of their labels.
#[derive(Debug, Clone)]
pub(crate) struct MaterializedSubquery {
    pub(crate) series: Vec<MaterializedSeries>,
}

#[derive(Debug, Clone)]
pub(crate) struct MaterializedSeries {
    pub(crate) labels: Labels,
    pub(crate) metric_name: Option<String>,
    /// The inner expression's delayed name-removal verdict, latched at
    /// the identity's first inner-grid step exactly like the outer range
    /// accumulator (issue #86 plan v2 Δ1) — upstream materializes a
    /// subquery through the same `rangeEval` seriess accumulation, and
    /// the consuming range function ORs it in
    /// (`seriesDropName = dropName || inputDropName`, engine.go:2281):
    /// `last_over_time(abs(m)[10m:])` must drop the name the inner `abs`
    /// marked.
    pub(crate) drop_name: bool,
    pub(crate) samples: Vec<Sample>,
}

impl SeriesData {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, id: SelectorId, series: Vec<FetchedSeries>) {
        self.by_selector.insert(id, series);
    }

    /// Issue #579: the answer of the `Aggregate` node at `self_pos`, read
    /// from the database rather than evaluated here.
    pub fn insert_pushed(&mut self, self_pos: usize, node: PushedNode) {
        self.pushed.insert(self_pos, node);
    }

    /// Issue #1171: the points of each of the plan's charts, in their order.
    pub fn set_charts(&mut self, charts: Vec<Vec<RangeSeries>>) {
        self.charts = charts.into_iter().map(chart_points).collect();
    }

    /// Issue #1171: the points of the plan's chart `index`. Who evaluates a
    /// plan with charts has read each of them.
    pub(crate) fn chart(&self, index: usize) -> &MaterializedSubquery {
        &self.charts[index]
    }

    /// Whether the database answered any `Aggregate` node: its answer stands
    /// at the request's own steps alone.
    pub fn has_pushed(&self) -> bool {
        !self.pushed.is_empty()
    }

    /// The pushed answer of the `Aggregate` node at `self_pos` for the step
    /// at `t_ms`, if any: the second read's from the time its steps start
    /// (issue #18 part 2b), the first read's before it.
    pub fn pushed(&self, self_pos: usize, t_ms: i64) -> Option<&PushedNode> {
        match self.tail_from_ms {
            Some(from) if t_ms >= from => self.tail_pushed.get(&self_pos),
            _ => self.pushed.get(&self_pos),
        }
    }

    /// The selector's fetched series, or an empty slice if the selector
    /// was never populated (treated identically to "matched zero
    /// fingerprints" — never an error).
    pub fn get(&self, id: SelectorId) -> &[FetchedSeries] {
        self.by_selector.get(&id).map(Vec::as_slice).unwrap_or(&[])
    }

    /// Issue #18: the selector's series from the second read, or an empty
    /// slice when it has none.
    pub fn get_tail(&self, id: SelectorId) -> &[FetchedSeries] {
        self.tail.get(&id).map(Vec::as_slice).unwrap_or(&[])
    }

    /// Issue #18: makes `other`'s selector series this data's second read,
    /// whose steps start at `from_ms` (issue #18 part 2b).
    pub fn take_as_tail(&mut self, other: SeriesData, from_ms: i64) {
        self.tail = other.by_selector;
        self.tail_pushed = other.pushed;
        self.tail_from_ms = Some(from_ms);
    }
}

/// Issue #579: one aggregate node's answer at every point of the query's
/// evaluation grid, as the database computed it.
///
/// `steps[i]` is the node's vector at `start_ms + i * step_ms`, in
/// `aggregate_reduce`'s output order (sorted by labels, then name). An
/// instant query is a one-point grid with `step_ms = 1`. Issue #989 step
/// P7b: `step_ms = 0` is an answer that holds at every time, a selector's
/// pinned by `@`: one vector, whatever the time it is read at.
///
/// `annotations` are the ones the node raises over the whole grid; the
/// evaluator merges them when it reads the node.
#[derive(Debug, Clone, Default)]
pub struct PushedNode {
    pub start_ms: i64,
    pub step_ms: i64,
    pub answer: NodeAnswer,
    pub annotations: crate::annotations::Annotations,
}

/// A pushed node's answer over its grid.
#[derive(Debug, Clone)]
pub enum NodeAnswer {
    /// Every step's vector, as its producer built it.
    Steps(Vec<Vec<InstantSample>>),
    /// Each output series once, with the grid spans it holds a value over.
    /// Boxed, so a `PushedNode` holding `Steps` is the size it was.
    Spans(Box<SpanSeries>),
}

impl Default for NodeAnswer {
    fn default() -> Self {
        NodeAnswer::Steps(Vec::new())
    }
}

/// One span: grid indices `start..=end`, one value.
#[derive(Debug, Clone, Copy)]
pub struct Span {
    pub start: u32,
    pub end: u32,
    pub value: f64,
}

#[derive(Debug, Clone)]
pub struct SpanKey {
    pub labels: Labels,
    pub metric_name: Option<String>,
    pub drop_name: bool,
    /// This series' first span in `spans`, and one past its last.
    first: u32,
    end: u32,
}

/// Series in output order, each with its spans in grid order.
#[derive(Debug, Clone, Default)]
pub struct SpanSeries {
    series: Vec<SpanKey>,
    spans: Vec<Span>,
    open: Option<(Labels, Option<String>, bool, u32)>,
    /// The grid's points.
    points: u32,
    /// How many members of a group the database kept, where it did.
    kept: Option<f64>,
}

impl SpanSeries {
    /// Starts the next series; a series that receives no point is dropped.
    pub fn series(&mut self, labels: Labels, metric_name: Option<String>, drop_name: bool) {
        self.close();
        self.open = Some((labels, metric_name, drop_name, self.spans.len() as u32));
    }

    /// The open series' value at grid index `i`, in ascending `i`. Extends
    /// the last span when `i` follows it with the same bits.
    pub fn point(&mut self, i: u32, value: f64) {
        let first = self.open.as_ref().map_or(0, |o| o.3) as usize;
        if self.spans.len() > first
            && let Some(last) = self.spans.last_mut()
            && last.end + 1 == i
            && last.value.to_bits() == value.to_bits()
        {
            last.end = i;
            return;
        }
        self.spans.push(Span {
            start: i,
            end: i,
            value,
        });
    }

    fn close(&mut self) {
        if let Some((labels, metric_name, drop_name, first)) = self.open.take()
            && self.spans.len() as u32 > first
        {
            self.series.push(SpanKey {
                labels,
                metric_name,
                drop_name,
                first,
                end: self.spans.len() as u32,
            });
        }
    }

    /// The answer of `points` steps whose `spans` arrived in any order of
    /// series: each of `series`, in output order, with the place of its spans.
    pub fn of_runs(
        points: u32,
        spans: Vec<Span>,
        series: impl Iterator<Item = (Labels, Option<String>, bool, std::ops::Range<u32>)>,
    ) -> Self {
        let series = series
            .filter(|(.., place)| !place.is_empty())
            .map(|(labels, metric_name, drop_name, place)| SpanKey {
                labels,
                metric_name,
                drop_name,
                first: place.start,
                end: place.end,
            })
            .collect();
        SpanSeries {
            series,
            spans,
            open: None,
            points,
            kept: None,
        }
    }

    /// The members of the groups, `kept` of each at a step where given, and
    /// not the groups' own values (issue #989 step P6b).
    pub fn keeping(self, kept: Option<f64>) -> Self {
        SpanSeries { kept, ..self }
    }

    pub fn finish(mut self, points: u32) -> Self {
        self.close();
        self.points = points;
        self.series.shrink_to_fit();
        self.spans.shrink_to_fit();
        self
    }

    /// The vector at grid index `i`. `cursor` holds, per series, the
    /// first span that may cover `i`; it moves forward with `i` and is
    /// found again by binary search when `i` moves back.
    fn at(&self, i: u32, t_ms: i64, cursor: &mut NodeCursor) -> Vec<InstantSample> {
        if cursor.next.len() != self.series.len() || cursor.last.is_some_and(|l| i < l) {
            cursor.next.clear();
            for key in &self.series {
                let from = key.first as usize;
                let spans = &self.spans[from..key.end as usize];
                cursor
                    .next
                    .push((from + spans.partition_point(|s| s.end < i)) as u32);
            }
        }
        cursor.last = Some(i);
        let mut out = Vec::new();
        for (key, next) in self.series.iter().zip(cursor.next.iter_mut()) {
            let mut span_index = *next as usize;
            while span_index < key.end as usize && self.spans[span_index].end < i {
                span_index += 1;
            }
            *next = span_index as u32;
            if let Some(span) = self
                .spans
                .get(span_index)
                .filter(|_| span_index < key.end as usize)
                && span.start <= i
            {
                out.push(InstantSample {
                    labels: key.labels.clone(),
                    metric_name: key.metric_name.clone(),
                    drop_name: key.drop_name,
                    t_ms,
                    v: span.value,
                    h: None,
                });
            }
        }
        out
    }
}

impl SpanSeries {
    /// Each kept series' labels and name, in output order.
    pub fn keys(&self) -> impl Iterator<Item = (&Labels, Option<&str>)> {
        self.series
            .iter()
            .map(|k| (&k.labels, k.metric_name.as_deref()))
    }

    /// How many spans the answer holds.
    pub fn spans_len(&self) -> usize {
        self.spans.len()
    }
}

impl NodeCursors {
    /// How many nodes have a reading place.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A reader's place in one node's spans (see [`PushedNode::vector_at`]).
#[derive(Debug, Default)]
pub struct NodeCursor {
    next: Vec<u32>,
    last: Option<u32>,
}

/// Every pushed node's reading place, by node address. Only a node
/// holding spans gets an entry; a `Steps` node is read by index.
#[derive(Debug, Default)]
pub struct NodeCursors(std::collections::HashMap<*const PushedNode, NodeCursor>);

const _: () = assert!(size_of::<NodeAnswer>() == size_of::<Vec<Vec<InstantSample>>>());

impl PushedNode {
    /// How many members of a group the database kept, where it did: the
    /// evaluator puts them in its own order.
    pub fn kept(&self) -> Option<f64> {
        match &self.answer {
            NodeAnswer::Spans(answer) => answer.kept,
            NodeAnswer::Steps(_) => None,
        }
    }

    /// Every step's vector (a5 scratch: the tests' reader).
    pub fn vectors(&self) -> Vec<Vec<InstantSample>> {
        let mut cursors = NodeCursors::default();
        let points = if self.holds() { 1 } else { i64::MAX };
        (0..points)
            .map(|i| self.vector_at(self.start_ms + i * self.step_ms, &mut cursors))
            .take_while(Option::is_some)
            .flatten()
            .collect()
    }

    /// Whether the one answer holds at every time.
    fn holds(&self) -> bool {
        self.step_ms == 0
    }

    /// The index of the vector that answers `t_ms`, or `None` when it is
    /// not a point of this node's grid.
    fn index_at(&self, t_ms: i64) -> Option<usize> {
        if self.holds() {
            return Some(0);
        }
        let past_start = t_ms.checked_sub(self.start_ms)?;
        if past_start < 0 || self.step_ms < 0 || past_start % self.step_ms != 0 {
            return None;
        }
        usize::try_from(past_start / self.step_ms).ok()
    }

    /// The node's vector at `t_ms`, or `None` when `t_ms` is not a point
    /// of this node's grid.
    pub fn vector_at(&self, t_ms: i64, cursors: &mut NodeCursors) -> Option<Vec<InstantSample>> {
        let i = self.index_at(t_ms)?;
        match &self.answer {
            NodeAnswer::Steps(steps) => {
                let mut vector = steps.get(i)?.to_vec();
                if self.holds() {
                    for sample in &mut vector {
                        sample.t_ms = t_ms;
                    }
                }
                Some(vector)
            }
            NodeAnswer::Spans(spans) => {
                let i = u32::try_from(i).ok()?;
                let cursor = cursors.0.entry(self as *const _).or_default();
                (i < spans.points).then(|| spans.at(i, t_ms, cursor))
            }
        }
    }
}

/// One instant-vector series: labels plus a single `(t_ms, value)`.
///
/// **`metric_name` (issue #37; retargeted by issue #86, M6-08d):**
/// `__name__` is deliberately carried *outside* [`Labels`] (which never
/// contains it, see that type's own doc) rather than special-cased back
/// into the label vector/grouping-key machinery every `Labels`-keyed
/// `HashMap` in `eval/{aggregation,binop}.rs` already relies on.
/// `metric_name` is the series' **retained** name — `Some` whenever the
/// series has (or still had) one — and the keep/drop **verdict** lives in
/// [`InstantSample::drop_name`], mirroring upstream's delayed-name-removal
/// model (`promql/value.go` `Sample.DropName` at the pinned v3.13.0 SHA;
/// the corpus oracle runs with `EnableDelayedNameRemoval: true`,
/// `promql/promqltest/test.go:111`). Mid-tree, a name-dropping construct
/// (`rate`, arithmetic, `bool` comparisons, most aggregations, …) RETAINS
/// the input's name and sets `drop_name: true`, so downstream name readers
/// (`label_replace`/`label_join` on `__name__`, `by(__name__)` grouping)
/// still see it — the vendored `name_label_dropping.test` cases. The one
/// deliberate exception is vector-vector **arithmetic**, whose upstream
/// `resultMetric` deletes the name immediately (`changesMetricSchema`,
/// engine.go) — there `metric_name` really is `None` mid-tree. The
/// terminal `eval::finalize_metadata_labels` cleanup then nulls
/// `metric_name` (and strips `__type__`/`__unit__`) for every
/// `drop_name == true` element, so `evaluate()`'s **final** output still
/// carries `None` for dropped series — the contract
/// `pulsus-read::metrics::exec::with_metric_name` and the corpus judge
/// consume (they read `metric_name` only, never `drop_name`).
#[derive(Debug, Clone)]
pub struct InstantSample {
    pub labels: Labels,
    pub metric_name: Option<String>,
    /// The delayed name-removal verdict: `true` means the terminal cleanup
    /// drops `__name__` + `__type__` + `__unit__` for this element (see
    /// [`InstantSample::metric_name`]). Invariants:
    /// - name-dropping op: `out.metric_name = in.metric_name`,
    ///   `out.drop_name = true`;
    /// - name-keeping op: `out.metric_name = in.metric_name`,
    ///   `out.drop_name = in.drop_name`;
    /// - genuinely nameless output (scalar-derived, `absent`/`vector()`,
    ///   vector-vector arithmetic via `resultMetric`):
    ///   `metric_name = None`, `drop_name = false`;
    /// - explicit `__name__` write (`label_replace`/`label_join` dst):
    ///   sets `metric_name` and CLEARS `drop_name` (upstream
    ///   `funcLabelReplace`/`evalLabelJoin`: `DropName = false` when
    ///   `dst == __name__` — an empty value is an explicit delete, not a
    ///   drop).
    pub drop_name: bool,
    pub t_ms: i64,
    pub v: f64,
    /// The native-histogram channel (M7-A5a) — mirrors [`Sample::h`].
    /// `Some` only for a histogram-valued instant sample carried through
    /// the evaluator's **selection** path; float samples leave it `None`.
    pub h: Option<Box<FloatHistogram>>,
}

/// Bit-exact equality with the pre-M7 derived float semantics preserved
/// (`v` via native `f64::eq`); the histogram channel compares by
/// [`FloatHistogram::bits_eq`]. See [`Sample`]'s `PartialEq`.
impl PartialEq for InstantSample {
    fn eq(&self, other: &Self) -> bool {
        self.labels == other.labels
            && self.metric_name == other.metric_name
            && self.drop_name == other.drop_name
            && self.t_ms == other.t_ms
            && self.v == other.v
            && hist_opt_eq(&self.h, &other.h)
    }
}

/// One range-vector (matrix) series: labels plus its ascending points. See
/// [`InstantSample::metric_name`]'s doc for the retained-name/`drop_name`
/// contract. `drop_name` here is the **first-step latch** (issue #86 plan
/// v2 Δ1): upstream keys range accumulation on the full metric identity
/// (retained `__name__` included) and sets `DropName` once, when the
/// series is first created at a step (`engine.go` `rangeEval`
/// `seriess[h]` else-branch); later steps of the same identity never
/// touch it — so `(m > 0) or (m + 1)`, whose per-step verdict alternates,
/// is decided by whichever branch produced the identity's first step.
#[derive(Debug, Clone)]
pub struct RangeSeries {
    pub labels: Labels,
    pub metric_name: Option<String>,
    /// See [`InstantSample::drop_name`] — latched at the series' first
    /// evaluated step.
    pub drop_name: bool,
    /// Ascending by `t_ms` — one [`Point`] per evaluated step. Each point
    /// is float or (M7-A5a, selection path) native-histogram valued.
    pub points: Vec<Point>,
}

/// Field-wise equality; `points` compares element-wise through [`Point`]'s
/// hand-written `PartialEq` (bit-exact float arm + `bits_eq` histogram
/// arm), preserving the pre-M7 derived verdict for float-only series.
impl PartialEq for RangeSeries {
    fn eq(&self, other: &Self) -> bool {
        self.labels == other.labels
            && self.metric_name == other.metric_name
            && self.drop_name == other.drop_name
            && self.points == other.points
    }
}

/// The evaluator's result. An instant query ([`crate::plan::PlanParams`]
/// with `start_ms == end_ms`) yields [`QueryValue::Vector`],
/// [`QueryValue::Scalar`], or — for a top-level string-literal query
/// (issue #86, M6-08d) — [`QueryValue::String`]; a range query yields
/// [`QueryValue::Matrix`]. `String` carries the literal's value only: the
/// wire timestamp is stamped externally by the response encoder from the
/// request's evaluation time (the `Scalar`/`at_ms` precedent).
#[derive(Debug, Clone, PartialEq)]
pub enum QueryValue {
    Vector(Vec<InstantSample>),
    Matrix(Vec<RangeSeries>),
    Scalar(f64),
    String(String),
}

#[cfg(test)]
mod tests {
    use pulsus_model::{NativeHistogram, STALE_NAN_BITS, Span};

    use super::*;

    /// `single_histogram` (`native_histograms.test:34`), the A3 corpus
    /// fixture: `schema:0 sum:5 count:4 buckets:[1 2 1]` (deltas `[1 1 -1]`).
    /// Returned already `to_float`'d (M7-A5b-i): the value-model histogram
    /// channel is `FloatHistogram`, never the integer form.
    fn single_histogram() -> FloatHistogram {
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
        .to_float()
    }

    // -- M7-A5a/A5b-i: value-model equality (AC9) — float arm byte-identical,
    //    histogram arm via FloatHistogram::bits_eq --

    #[test]
    fn two_equal_float_samples_are_eq_unchanged() {
        assert_eq!(Sample::float(1000, 3.5), Sample::float(1000, 3.5));
        assert_ne!(Sample::float(1000, 3.5), Sample::float(1000, 4.0));
        // NaN != NaN preserved (native f64::eq), exactly the old derive.
        assert_ne!(Sample::float(1000, f64::NAN), Sample::float(1000, f64::NAN));
    }

    #[test]
    fn a_float_sample_and_a_histogram_sample_are_never_equal() {
        assert_ne!(
            Sample::float(1000, 0.0),
            Sample::hist(1000, single_histogram())
        );
    }

    #[test]
    fn two_equal_histogram_samples_are_eq_by_bits() {
        assert_eq!(
            Sample::hist(1000, single_histogram()),
            Sample::hist(1000, single_histogram())
        );
        let mut other = single_histogram();
        other.count = 5.0;
        assert_ne!(
            Sample::hist(1000, single_histogram()),
            Sample::hist(1000, other)
        );
    }

    #[test]
    fn stale_nan_sum_histogram_samples_are_eq_by_bits() {
        let mut first = single_histogram();
        first.sum = f64::from_bits(STALE_NAN_BITS);
        let mut second = single_histogram();
        second.sum = f64::from_bits(STALE_NAN_BITS);
        assert_eq!(Sample::hist(1000, first), Sample::hist(1000, second));
    }

    #[test]
    fn is_stale_covers_float_and_histogram_channels() {
        assert!(Sample::float(0, f64::from_bits(STALE_NAN_BITS)).is_stale());
        assert!(!Sample::float(0, 1.0).is_stale());
        // An ordinary NaN is never stale (only the exact bit pattern is).
        assert!(!Sample::float(0, f64::from_bits(0x7FF8_0000_0000_0001)).is_stale());
        let mut stale = single_histogram();
        stale.sum = f64::from_bits(STALE_NAN_BITS);
        assert!(Sample::hist(0, stale).is_stale());
        assert!(!Sample::hist(0, single_histogram()).is_stale());
    }

    #[test]
    fn point_float_equals_the_tuple_form_for_the_migration() {
        assert_eq!(Point::float(1000, 3.5), (1000i64, 3.5f64));
        assert_ne!(Point::float(1000, 3.5), (1000i64, 4.0f64));
        // A histogram point is never equal to a bare float tuple.
        assert_ne!(Point::hist(1000, single_histogram()), (1000i64, 0.0f64));
        // Vec<Point> == Vec<(i64, f64)> (the assertion-preserving path).
        assert_eq!(
            vec![Point::float(0, 1.0), Point::float(10, 2.0)],
            vec![(0i64, 1.0f64), (10i64, 2.0f64)]
        );
    }

    #[test]
    fn instant_and_range_equality_thread_the_histogram_channel() {
        let original = InstantSample {
            labels: Labels::default(),
            metric_name: None,
            drop_name: false,
            t_ms: 0,
            v: 0.0,
            h: Some(Box::new(single_histogram())),
        };
        let copy = original.clone();
        assert_eq!(original, copy);
        let mut without_histogram = original.clone();
        without_histogram.h = None;
        assert_ne!(original, without_histogram); // presence mismatch
        let r1 = RangeSeries {
            labels: Labels::default(),
            metric_name: None,
            drop_name: false,
            points: vec![Point::hist(0, single_histogram())],
        };
        let r2 = r1.clone();
        assert_eq!(r1, r2);
    }

    #[test]
    fn labels_new_sorts_by_key_and_drops_dunder_name() {
        let labels = Labels::new(vec![
            ("job".to_string(), "api".to_string()),
            ("__name__".to_string(), "up".to_string()),
            ("env".to_string(), "prod".to_string()),
        ]);
        assert_eq!(
            *labels.0,
            vec![
                ("env".to_string(), "prod".to_string()),
                ("job".to_string(), "api".to_string()),
            ]
        );
    }

    #[test]
    fn labels_get_finds_an_existing_key() {
        let labels = Labels::new(vec![("job".to_string(), "api".to_string())]);
        assert_eq!(labels.get("job"), Some("api"));
        assert_eq!(labels.get("missing"), None);
    }

    #[test]
    fn labels_only_retains_the_named_keys() {
        let labels = Labels::new(vec![
            ("job".to_string(), "api".to_string()),
            ("env".to_string(), "prod".to_string()),
        ]);
        let only = labels.only(&["job".to_string()]);
        assert_eq!(*only.0, vec![("job".to_string(), "api".to_string())]);
    }

    #[test]
    fn labels_without_drops_the_named_keys() {
        let labels = Labels::new(vec![
            ("job".to_string(), "api".to_string()),
            ("env".to_string(), "prod".to_string()),
        ]);
        let rest = labels.without(&["job".to_string()]);
        assert_eq!(*rest.0, vec![("env".to_string(), "prod".to_string())]);
    }

    #[test]
    fn series_data_get_of_an_unpopulated_selector_is_an_empty_slice_not_a_panic() {
        let data = SeriesData::new();
        assert!(data.get(0).is_empty());
    }

    #[test]
    fn series_data_insert_then_get_round_trips() {
        let mut data = SeriesData::new();
        let series = vec![FetchedSeries {
            fingerprint: Fingerprint::from_raw(1),
            metric_name: Some("up".to_string()),
            labels: Labels::new(vec![("job".to_string(), "api".to_string())]),
            samples: vec![Sample::float(0, 1.0)],
            start_ts: None,
            raw_overlay: None,
        }];
        data.insert(0, series.clone());
        assert_eq!(data.get(0), series.as_slice());
    }
}

#[cfg(test)]
mod t_p4a_11 {
    use super::*;

    fn sample(i: usize, t_ms: i64, value: f64) -> InstantSample {
        InstantSample {
            labels: Labels::new([("s".to_string(), i.to_string())]),
            metric_name: None,
            drop_name: false,
            t_ms,
            v: value,
            h: None,
        }
    }

    /// Series 0 dense (values 1,1,2,2,2,3,3,3,3,3), series 1 with a gap
    /// (points 0-2 and 6-9), series 2 absent before point 4.
    fn steps() -> Vec<Vec<InstantSample>> {
        let v0 = [1.0, 1.0, 2.0, 2.0, 2.0, 3.0, 3.0, 3.0, 3.0, 3.0];
        (0..10usize)
            .map(|i| {
                let t_ms = 100 + 10 * i as i64;
                let mut out = vec![sample(0, t_ms, v0[i])];
                if i <= 2 || i >= 6 {
                    out.push(sample(1, t_ms, 5.0));
                }
                if i >= 4 {
                    out.push(sample(2, t_ms, if i % 2 == 0 { f64::NAN } else { -0.0 }));
                }
                out
            })
            .collect()
    }

    fn spans_of(steps: &[Vec<InstantSample>]) -> SpanSeries {
        let mut spans = SpanSeries::default();
        for series in 0..3 {
            spans.series(
                Labels::new([("s".to_string(), series.to_string())]),
                None,
                false,
            );
            for (i, step) in steps.iter().enumerate() {
                if let Some(sample) = step
                    .iter()
                    .find(|x| x.labels.get("s") == Some(&series.to_string()))
                {
                    spans.point(i as u32, sample.v);
                }
            }
        }
        spans.finish(10)
    }

    fn node(answer: NodeAnswer) -> PushedNode {
        PushedNode {
            start_ms: 100,
            step_ms: 10,
            answer,
            annotations: crate::annotations::Annotations::new(),
        }
    }

    fn bits(vector: Option<Vec<InstantSample>>) -> Option<Vec<(String, i64, u64)>> {
        vector.map(|samples| {
            samples
                .into_iter()
                .map(|sample| {
                    (
                        sample.labels.get("s").unwrap_or("").to_string(),
                        sample.t_ms,
                        sample.v.to_bits(),
                    )
                })
                .collect()
        })
    }

    /// **T-P7b-6** (issue #989 step P7b): a node whose step is 0 holds one
    /// vector, which answers every time, stamped with it, by either answer.
    #[test]
    fn t_p7b_6_an_answer_that_holds_is_read_at_any_time() {
        let step: Vec<Vec<InstantSample>> = steps().into_iter().take(1).collect();
        let want: Vec<u64> = step[0].iter().map(|sample| sample.v.to_bits()).collect();
        for answer in [
            NodeAnswer::Spans(Box::new(spans_of(&step))),
            NodeAnswer::Steps(step.clone()),
        ] {
            let node = PushedNode {
                step_ms: 0,
                ..node(answer)
            };
            assert_eq!(node.vectors().len(), 1);
            let mut cursors = NodeCursors::default();
            for t_ms in [500, -20, 0, 100, i64::MAX] {
                let got = bits(node.vector_at(t_ms, &mut cursors)).expect("an answer");
                assert!(got.iter().all(|(_, stamp, _)| *stamp == t_ms), "{t_ms}");
                let values: Vec<u64> = got.iter().map(|(_, _, value)| *value).collect();
                assert_eq!(values, want, "{t_ms}");
            }
        }
    }

    /// **T-P4a-11**: the spans answer equals the steps answer at every
    /// index, read forward, backward and out of order through one cursor;
    /// off-grid and past-the-grid reads are `None`.
    #[test]
    fn t_p4a_11_spans_read_as_steps_in_any_order() {
        let st = steps();
        let spans = spans_of(&st);
        assert_eq!(
            spans.spans_len(),
            3 + 2 + 6,
            "series 2's NaN and -0 never merge"
        );
        let by_steps = node(NodeAnswer::Steps(st));
        let by_spans = node(NodeAnswer::Spans(Box::new(spans)));
        let (mut ca, mut cb) = (NodeCursors::default(), NodeCursors::default());
        let order: Vec<usize> = (0..10).chain((0..10).rev()).chain([0, 5, 2, 9]).collect();
        for i in order {
            let t_ms = 100 + 10 * i as i64;
            assert_eq!(
                bits(by_spans.vector_at(t_ms, &mut cb)),
                bits(by_steps.vector_at(t_ms, &mut ca)),
                "index {i}"
            );
        }
        for t_ms in [95, 105, 200, 1_000] {
            assert!(by_spans.vector_at(t_ms, &mut cb).is_none(), "t {t_ms}");
        }
        assert_eq!((ca.len(), cb.len()), (0, 1));
    }
}
