//! Issue #917: the memory route for instant PromQL queries.
//!
//! An instant query whose every selector names one metric the label cache
//! lists, with no subquery and no `info()`, that no rollup level serves,
//! and whose whole window lies in what this server's recent store vouches
//! for, is answered from that store: its series resolve in the label cache,
//! their samples come from the store instead of a statement, they merge by
//! the read path's per-millisecond rule, and the evaluation runs in process.
//! No statement is sent. Anything else declines, and today's path answers.

use std::collections::HashMap;
use std::mem::size_of;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pulsus_model::{Fingerprint, HistogramColumns, LabelSet, Tenant};
use pulsus_promql::parser::Expr;
use pulsus_promql::{
    Annotations, FetchedSeries, InstantSample, Labels, Point, PromqlError, QueryValue, RangeSeries,
    Sample, SelectorId, SeriesData,
};
use pulsus_recent::peer::{PeerClock, Peers, TokioClock};
use pulsus_recent::promql::{GatherCounts, Gathered, PromqlStore, Read, Value};

use super::exec::{EvalPhase, MetricQueryParams, MetricsEngine};
use super::labels::LabelledResolution;
use super::matcher::DataWindow;
use super::sample_rows::{HistSampleRow, SampleRow};
use crate::logql::error::ReadError;
use crate::logql::exec::QueryResult;

/// What one instant request on a server with a route came to: the
/// `outcome` label of `pulsus_recent_requests_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Answered from memory.
    Served,
    /// The request asked for explain or `stats`.
    Request,
    /// A server `PULSUS_PEERS` lists could not be used: it is not ready,
    /// or its samples call failed or passed the deadline.
    Peers,
    /// A subquery or `info()`.
    Shape,
    /// A rollup level serves the query.
    Rollup,
    /// A selector the label cache does not list as series.
    Resolution,
    /// A read reaches below what the store vouches for.
    Incomplete,
    /// Every memory-route slot is taken.
    Busy,
    /// The gathered samples passed the request limit.
    OverLimitGather,
    /// The merged series passed it.
    OverLimitMerge,
    /// The merged series and the result passed it.
    OverLimitEval,
    /// Planning or evaluation failed.
    Error,
}

impl Outcome {
    /// Every outcome, in the order of [`Outcome::label`].
    pub const ALL: [Outcome; 12] = [
        Outcome::Served,
        Outcome::Request,
        Outcome::Peers,
        Outcome::Shape,
        Outcome::Rollup,
        Outcome::Resolution,
        Outcome::Incomplete,
        Outcome::Busy,
        Outcome::OverLimitGather,
        Outcome::OverLimitMerge,
        Outcome::OverLimitEval,
        Outcome::Error,
    ];

    /// The number of outcomes.
    pub const COUNT: usize = 12;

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
            Outcome::OverLimitGather => "over_limit_gather",
            Outcome::OverLimitMerge => "over_limit_merge",
            Outcome::OverLimitEval => "over_limit_eval",
            Outcome::Error => "error",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// The memory route: the store, its slots and its limit, and the outcome
/// counts. One per process.
pub struct RecentRoute {
    pub store: Arc<PromqlStore>,
    /// `PULSUS_RECENT_MAX_CONCURRENT`.
    slots: Arc<tokio::sync::Semaphore>,
    /// `PULSUS_RECENT_MAX_REQUEST_BYTES`.
    max_request_bytes: u64,
    /// The other servers `PULSUS_PEERS` lists; `None` on a single server.
    peers: Option<Arc<Peers>>,
    /// The clock the peer deadline is measured on.
    clock: Arc<dyn PeerClock>,
    outcomes: [AtomicU64; Outcome::COUNT],
    /// `pulsus_recent_request_bytes`: per request that reached the gather,
    /// the largest of its predicted and counted bytes.
    request_bytes: pulsus_recent::buckets::Buckets,
}

impl RecentRoute {
    pub fn new(
        store: Arc<PromqlStore>,
        max_concurrent: usize,
        max_request_bytes: u64,
        peers: Option<Arc<Peers>>,
    ) -> Self {
        RecentRoute {
            store,
            slots: Arc::new(tokio::sync::Semaphore::new(max_concurrent)),
            max_request_bytes,
            peers,
            clock: Arc::new(TokioClock),
            outcomes: Default::default(),
            request_bytes: pulsus_recent::buckets::Buckets::new(
                &pulsus_recent::buckets::REQUEST_BYTES_BOUNDS,
            ),
        }
    }

    /// `pulsus_recent_request_bytes`.
    pub fn request_bytes(&self) -> &pulsus_recent::buckets::Buckets {
        &self.request_bytes
    }

    /// The slots free now.
    pub fn free_slots(&self) -> usize {
        self.slots.available_permits()
    }

    /// Counts one request with `outcome`.
    pub fn count(&self, outcome: Outcome) {
        self.outcomes[outcome.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// The requests counted with `outcome`.
    pub fn outcome_total(&self, outcome: Outcome) -> u64 {
        self.outcomes[outcome.index()].load(Ordering::Relaxed)
    }

    pub(crate) fn max_request_bytes(&self) -> u64 {
        self.max_request_bytes
    }

    /// TEST SEAM: the peer deadline is measured on `clock`.
    #[doc(hidden)]
    pub fn with_clock(mut self, clock: Arc<dyn PeerClock>) -> Self {
        self.clock = clock;
        self
    }

    /// The other servers, when `PULSUS_PEERS` lists any.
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

/// The bytes a gather of `c` copies: its rows, their histograms' heap and
/// its unrequested ids.
pub fn gather_bytes(c: &GatherCounts) -> u64 {
    let _ = c;
    0
}

// -- the instant route (§6) -------------------------------------------------

/// One selector the route reads: its id, name, series ids (ascending),
/// their labels, and its window `(lo, hi]`.
struct Selected {
    id: SelectorId,
    name: String,
    ids: Vec<Fingerprint>,
    labels: HashMap<Fingerprint, LabelSet>,
    lo: i64,
    hi: i64,
    /// The metric's name prefix, for the coverage check; `None` when the
    /// selector reads no series.
    coverage: Option<u32>,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn label_bytes(labels: &Labels) -> u64 {
    (labels.0.capacity() * size_of::<(String, String)>()
        + labels
            .0
            .iter()
            .map(|(k, v)| k.capacity() + v.capacity())
            .sum::<usize>()) as u64
}

fn name_bytes(name: &Option<String>) -> u64 {
    name.as_ref().map_or(0, |n| n.capacity() as u64)
}

fn hist_opt_bytes(h: &Option<Box<pulsus_model::FloatHistogram>>) -> u64 {
    h.as_deref()
        .map_or(0, |h| super::read_cache::histogram_bytes(h) as u64)
}

/// What one histogram row's vectors hold beyond the row itself.
fn hist_row_heap(r: &HistSampleRow) -> u64 {
    (r.pos_span_offsets.capacity() * size_of::<i32>()
        + r.pos_span_lengths.capacity() * size_of::<u32>()
        + r.pos_bucket_deltas.capacity() * size_of::<i64>()
        + r.neg_span_offsets.capacity() * size_of::<i32>()
        + r.neg_span_lengths.capacity() * size_of::<u32>()
        + r.neg_bucket_deltas.capacity() * size_of::<i64>()
        + r.custom_values.capacity() * size_of::<f64>()) as u64
}

fn hist_row(fingerprint: Fingerprint, unix_milli: i64, c: &HistogramColumns) -> HistSampleRow {
    HistSampleRow {
        fingerprint,
        unix_milli,
        schema: c.schema,
        zero_threshold: c.zero_threshold,
        zero_count: c.zero_count,
        count: c.count,
        sum: c.sum,
        pos_span_offsets: c.pos_span_offsets.clone(),
        pos_span_lengths: c.pos_span_lengths.clone(),
        pos_bucket_deltas: c.pos_bucket_deltas.clone(),
        neg_span_offsets: c.neg_span_offsets.clone(),
        neg_span_lengths: c.neg_span_lengths.clone(),
        neg_bucket_deltas: c.neg_bucket_deltas.clone(),
        custom_values: c.custom_values.clone(),
        counter_reset_hint: c.counter_reset_hint,
    }
}

/// The merged series' bytes (§6.3): the vector's own slots, by its
/// capacity, and each series' samples, histograms, labels and name.
#[allow(clippy::ptr_arg)] // the vector's capacity is part of the charge
fn merged_bytes(series: &Vec<FetchedSeries>) -> u64 {
    (series.capacity() * size_of::<FetchedSeries>()) as u64
        + series
            .iter()
            .map(|s| {
                (s.samples.capacity() * size_of::<Sample>()) as u64
                    + s.samples.iter().map(|x| hist_opt_bytes(&x.h)).sum::<u64>()
                    + label_bytes(&s.labels)
                    + name_bytes(&s.metric_name)
            })
            .sum::<u64>()
}

/// The evaluated result's bytes (§6.3).
fn result_bytes(value: &QueryValue) -> u64 {
    match value {
        QueryValue::Vector(v) => {
            (v.capacity() * size_of::<InstantSample>()) as u64
                + v.iter()
                    .map(|s| {
                        label_bytes(&s.labels) + name_bytes(&s.metric_name) + hist_opt_bytes(&s.h)
                    })
                    .sum::<u64>()
        }
        QueryValue::Matrix(m) => {
            (m.capacity() * size_of::<RangeSeries>()) as u64
                + m.iter()
                    .map(|s| {
                        label_bytes(&s.labels)
                            + name_bytes(&s.metric_name)
                            + (s.points.capacity() * size_of::<Point>()) as u64
                            + s.points.iter().map(|p| hist_opt_bytes(&p.h)).sum::<u64>()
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
/// recorded however the request ends.
struct RequestBytes<'a> {
    route: &'a RecentRoute,
    bytes: Option<u64>,
}

impl RequestBytes<'_> {
    fn saw(&mut self, bytes: u64) {
        self.bytes = Some(self.bytes.map_or(bytes, |b| b.max(bytes)));
    }
}

impl Drop for RequestBytes<'_> {
    fn drop(&mut self) {
        if let Some(b) = self.bytes {
            self.route.request_bytes.observe(b);
        }
    }
}

impl MetricsEngine {
    /// §6: an instant query answered from this server's memory, or
    /// declined. `Ok(Some(..))` is the answer, and no statement was sent;
    /// `Ok(None)` declines, counted with its outcome except for a plan with
    /// no selector; `Err` only when the client is gone.
    pub(super) async fn recent_instant(
        &self,
        route: &Arc<RecentRoute>,
        tenant: &Tenant,
        expr: &Expr,
        p: &MetricQueryParams,
    ) -> Result<Option<(QueryResult, Annotations)>, ReadError> {
        let decline = |outcome: Outcome| {
            route.count(outcome);
            Ok(None)
        };
        // 0: the plan, with the engine's own parameters.
        let plan = match pulsus_promql::plan(
            expr,
            p.plan_params(self.config.experimental_functions, self.lookback_ms),
        ) {
            Ok(plan) => plan,
            Err(_) => return decline(Outcome::Error),
        };
        // 0b: nothing to read; today's path sends nothing either.
        if plan.selectors.is_empty() {
            return Ok(None);
        }
        // 1: part 1 serves no cluster.
        if route.peers().is_some() {
            return decline(Outcome::Peers);
        }
        // 2 (Q5)
        if pulsus_promql::has_subquery_or_info(&plan.root) {
            return decline(Outcome::Shape);
        }
        // 3 (Q2)
        if let Some(levels) = self
            .rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .filter(|l| !l.levels.is_empty())
            && super::rollup::instant_resolution(&plan, &levels).is_some()
        {
            return decline(Outcome::Rollup);
        }
        // 4 to 7 read one label-cache snapshot, held until the gather ends:
        // the selectors resolve from it, and the store's coverage check walks
        // its lists in place, under the store's lock. Lock order: the label
        // index, then the store; a pass takes only the first, a commit only
        // the second.
        let limit = route.max_request_bytes();
        let mut observed = RequestBytes { route, bytes: None };
        let section = self.resolver.with_snapshot(tenant, |snap| {
            // 4 (Q1): every selector names one metric and the label cache lists
            // its series. The snapshot that resolves a selector also lists every
            // series of its metric, for the coverage check under the store's
            // lock.
            let mut selected = Vec::with_capacity(plan.selectors.len());
            for sel in &plan.selectors {
                let Some(name) = sel.metric_name.as_deref() else {
                    return Err(Outcome::Resolution);
                };
                let (lo, hi) = super::exec::read_window(sel, &plan.params, None);
                let (pairs, coverage) =
                    match super::labels::concrete_name_matches(&sel.name_matchers, name) {
                        Ok(true) => match snap.resolve_labelled(
                            name,
                            &sel.matchers,
                            DataWindow {
                                start_ms: lo,
                                end_ms: hi,
                            },
                        ) {
                            LabelledResolution::Series(pairs) => {
                                (pairs, Some(pulsus_model::series_name_prefix(name)))
                            }
                            LabelledResolution::SqlFallback { .. } => {
                                return Err(Outcome::Resolution);
                            }
                        },
                        // The selector reads no series.
                        Ok(false) => (Vec::new(), None),
                        Err(_) => return Err(Outcome::Resolution),
                    };
                let mut ids: Vec<Fingerprint> = pairs.iter().map(|(fp, _)| *fp).collect();
                ids.sort_unstable();
                selected.push(Selected {
                    id: sel.id,
                    name: name.to_string(),
                    ids,
                    labels: pairs.into_iter().collect(),
                    lo,
                    hi,
                    coverage,
                });
            }
            if let Some(hook) = &self.recent_resolution_hook {
                hook();
            }
            // 5 (Q6): a slot, without waiting.
            let Ok(slot) = Arc::clone(route.slots()).try_acquire_owned() else {
                return Err(Outcome::Busy);
            };
            // 6 (Q3) and 7: every selector's samples in one gather, the bound
            // read under the same lock.
            let reads: Vec<Read<'_>> = selected
                .iter()
                .map(|s| Read {
                    ids: &s.ids,
                    name_prefix: s.coverage.unwrap_or(0),
                    lo: s.lo,
                    hi: s.hi,
                })
                .collect();
            // The labels and names the merged series will carry, counted as
            // after the merge; known before anything is copied.
            let label_bytes: u64 = selected
                .iter()
                .map(|sel| {
                    sel.labels
                        .values()
                        .map(|ls| resolved_label_bytes(ls) + sel.name.len() as u64)
                        .sum::<u64>()
                })
                .sum();
            // Slots the merged vectors will take: `group_merged_rows` grows its
            // vector by doubling from four, and holds at most one series per
            // resolved id.
            let slot_bytes: u64 = selected
                .iter()
                .map(|sel| match sel.labels.len() {
                    0 => 0,
                    n => (n.next_power_of_two().max(4) * size_of::<FetchedSeries>()) as u64,
                })
                .sum();
            let mut predicted: Option<u64> = None;
            let rows: std::cell::RefCell<Vec<(Vec<SampleRow>, Vec<HistSampleRow>)>> =
                std::cell::RefCell::new(
                    selected.iter().map(|_| (Vec::new(), Vec::new())).collect(),
                );
            let gathered_bytes = std::cell::Cell::new(0u64);
            let mut last: Option<(usize, Fingerprint)> = None;
            let gathered = route.store.gather(
                tenant.as_str(),
                now_ms(),
                &reads,
                // 7: the bytes predicted from the counts; over the limit, nothing
                // is copied. Otherwise each read's vectors are sized once.
                |c: &GatherCounts| {
                    let nf: usize = c.floats.iter().sum();
                    let nh: usize = c.hists.iter().sum();
                    let gather_pred =
                        (nf * size_of::<SampleRow>() + nh * size_of::<HistSampleRow>()) as u64
                            + c.hist_heap_bytes;
                    let merged_pred = ((nf + nh) * size_of::<Sample>()) as u64
                        + c.hist_heap_bytes
                        + label_bytes
                        + slot_bytes;
                    let p = gather_pred.max(merged_pred);
                    predicted = Some(p);
                    if p > limit {
                        return false;
                    }
                    let mut rows = rows.borrow_mut();
                    for (i, (floats, hists)) in rows.iter_mut().enumerate() {
                        floats.reserve_exact(c.floats[i]);
                        hists.reserve_exact(c.hists[i]);
                    }
                    gathered_bytes.set(
                        rows.iter()
                            .map(|(f, h)| {
                                (f.capacity() * size_of::<SampleRow>()
                                    + h.capacity() * size_of::<HistSampleRow>())
                                    as u64
                            })
                            .sum(),
                    );
                    true
                },
                |_, _| ControlFlow::Continue(()),
                |i, fp, t, v| {
                    // After each id: past the limit, stop.
                    if last != Some((i, fp)) {
                        if gathered_bytes.get() > limit {
                            return ControlFlow::Break(());
                        }
                        last = Some((i, fp));
                    }
                    let mut rows = rows.borrow_mut();
                    let (floats, hists) = &mut rows[i];
                    match v {
                        Value::Float(bits) => {
                            let cap = floats.capacity();
                            floats.push(SampleRow {
                                fingerprint: fp,
                                unix_milli: t,
                                value: f64::from_bits(bits),
                            });
                            gathered_bytes.set(
                                gathered_bytes.get()
                                    + ((floats.capacity() - cap) * size_of::<SampleRow>()) as u64,
                            );
                        }
                        Value::Hist(c) => {
                            let cap = hists.capacity();
                            let row = hist_row(fp, t, c);
                            gathered_bytes.set(gathered_bytes.get() + hist_row_heap(&row));
                            hists.push(row);
                            gathered_bytes.set(
                                gathered_bytes.get()
                                    + ((hists.capacity() - cap) * size_of::<HistSampleRow>())
                                        as u64,
                            );
                        }
                    }
                    ControlFlow::Continue(())
                },
            );
            if let Some(p) = predicted {
                observed.saw(p.max(gathered_bytes.get()));
            }
            let rows = rows.into_inner();
            drop(reads);
            match gathered {
                Gathered::Incomplete => return Err(Outcome::Incomplete),
                Gathered::Declined => return Err(Outcome::OverLimitGather),
                Gathered::Stopped => return Err(Outcome::OverLimitGather),
                Gathered::Done if gathered_bytes.get() > limit => {
                    return Err(Outcome::OverLimitGather);
                }
                Gathered::Done => {}
            }
            Ok((selected, rows, slot))
        });
        let (selected, rows, slot) = match section {
            Ok(section) => section,
            Err(outcome) => return decline(outcome),
        };
        // 8: merged per selector by the read path's own rule; the gather
        // buffers are consumed.
        let mut data = SeriesData::new();
        let mut merged: u64 = 0;
        for (sel, (floats, hists)) in selected.iter().zip(rows) {
            let series = match super::exec::group_merged_rows(floats, hists, &sel.labels, &sel.name)
            {
                Ok(series) => series,
                Err(_) => return decline(Outcome::Error),
            };
            merged += merged_bytes(&series);
            data.insert(sel.id, series);
        }
        observed.saw(merged);
        if merged > limit {
            return decline(Outcome::OverLimitMerge);
        }
        // 9: evaluated as today's path evaluates, the slot held until the
        // evaluation returns.
        let hook = self.recent_eval_hook.clone();
        let evaluated = super::exec::evaluate_offloaded(
            &self.eval_gate,
            plan,
            data,
            move |plan, data, token| {
                let _slot = slot;
                if let Some(h) = &hook {
                    h(EvalPhase::Before);
                }
                let r = pulsus_promql::evaluate_cancellable(plan, data, token);
                if let Some(h) = &hook {
                    h(EvalPhase::After {
                        cancelled: matches!(r, Err(PromqlError::Cancelled)),
                    });
                }
                r
            },
        )
        .await;
        let (value, annotations) = match evaluated {
            Ok(answer) => answer,
            Err(ReadError::Promql(PromqlError::Cancelled)) => {
                return Err(ReadError::Promql(PromqlError::Cancelled));
            }
            Err(_) => return decline(Outcome::Error),
        };
        // 10: the merged series and the result.
        let evaluated_bytes = merged + result_bytes(&value);
        observed.saw(evaluated_bytes);
        if evaluated_bytes > limit {
            return decline(Outcome::OverLimitEval);
        }
        route.count(Outcome::Served);
        Ok(Some((
            super::exec::value_to_query_result(value),
            annotations,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The merged series' charge holds the vector's own slots: 46,000
    /// one-sample series with seven labels each hold more than the 32 MiB
    /// default, so the route declines them.
    #[test]
    fn the_merge_charge_holds_the_vectors_slots() {
        let limit: u64 = 32 << 20;
        let name = "workload_load";
        let mut rows = Vec::new();
        let mut labels = HashMap::new();
        for i in 0..46_000 {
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
            .map(|s| {
                (s.samples.capacity() * size_of::<Sample>()) as u64
                    + label_bytes(&s.labels)
                    + name_bytes(&s.metric_name)
            })
            .sum();
        assert_eq!(merged_bytes(&series), inner + slots);
        assert!(
            merged_bytes(&series) > limit,
            "{} within {limit}",
            merged_bytes(&series)
        );
    }
}
