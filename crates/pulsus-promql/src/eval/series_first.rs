//! Issue #917: range evaluations computed series by series instead of at
//! each step.
//!
//! Two shapes of a range query, over a plain selector:
//!
//! - an `Aggregate` by `sum`, `avg`, `min`, `max`, `count` or `group`, with
//!   no parameter, over `rate`, `irate`, `increase`, `delta` or a
//!   parameterless `*_over_time` function. Its vector at every step is
//!   computed before stepping, one series at a time over all steps, each
//!   series' group found once, and handed to the step loop as a pushed node
//!   ([`EvalData::pushed`] reads it when the database pushed none);
//! - such a range function at the root, answered one series at a time.
//!
//! Each value comes from the step arm's own function over the step arm's
//! own window, and each group's members fold in fetch order through the
//! operator's own fold ([`super::aggregation::Fold`]), each the arithmetic
//! of [`super::aggregation::FloatAcc`], the fold `aggregate_reduce` uses,
//! for that operator, so the answer is the step loop's bit for bit.
//! Anything outside these shapes, and any input that raises an
//! annotation, is left to the step loop.
//!
//! Memory is charged as the step loop charges it: what is held after each
//! series and after each output step, by capacity, with the cancellation
//! check after each charge. A series' stale-filtered copy is scratch,
//! dropped before the next series, and not charged.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::mem::size_of;

use super::aggregation::{
    AvgFold, CountFold, Fold, GroupFold, MaxFold, MinFold, SumFold, group_key_of,
};
use super::hist_range_fns::{self, OverTimeValue, RangeValue, RangeWindow};
use super::{
    CancelToken, EvalCaches, EvalData, METADATA_LABEL_KEYS, SeriesIdentity, held_label_bytes,
    map_table_bytes, window_end,
};
use crate::annotations::Annotations;
use crate::error::PromqlError;
use crate::plan::{
    AggOp, Grouping, OverTimeFn, PlanExpr, PlanParams, RangeFn, RangeSource, SelectorSpec,
    for_each_child,
};
use crate::value::{FetchedSeries, InstantSample, Labels, Point, PushedNode, RangeSeries, Sample};

/// The range function of a series-first node or root.
#[derive(Debug, Clone, Copy)]
enum Func {
    Range(RangeFn),
    OverTime(OverTimeFn),
}

impl Func {
    /// The function, source and annotation position of a `RangeFn` or a
    /// parameterless `OverTime` node.
    fn of(e: &PlanExpr) -> Option<(Func, &RangeSource, usize)> {
        match e {
            PlanExpr::RangeFn {
                func,
                source,
                arg0_start,
            } => Some((Func::Range(*func), source, *arg0_start)),
            PlanExpr::OverTime {
                func,
                source,
                arg0_start,
            } => Some((Func::OverTime(*func), source, *arg0_start)),
            _ => None,
        }
    }

    /// The step arm's name verdict: `rate` and its family always drop the
    /// name; `last_over_time` and `first_over_time` keep it.
    fn drops_name(self) -> bool {
        match self {
            Func::Range(_) => true,
            Func::OverTime(f) => !matches!(f, OverTimeFn::Last | OverTimeFn::First),
        }
    }
}

/// The selector of `source` when it is plain (§3.1): not anchored or
/// smoothed, not read at a level's bucket ends, no `@`, not reduced to
/// histogram statistics, and read over the range written.
fn plain_selector<'s>(
    source: &RangeSource,
    selectors: &'s [SelectorSpec],
) -> Option<&'s SelectorSpec> {
    let RangeSource::Selector(id) = source else {
        return None;
    };
    let sel = &selectors[*id];
    (!sel.anchored
        && !sel.smoothed
        && sel.fill.is_none()
        && sel.at_ms.is_none()
        && !sel.histogram_stats
        && sel
            .range_ms
            .is_some_and(|read_ms| sel.written_from(read_ms).is_none()))
    .then_some(sel)
}

/// Whether every fetched series is plain floats: no start timestamps, no
/// rollup overlay, no histogram sample.
fn all_floats(read: &[FetchedSeries]) -> bool {
    read.iter().all(|s| {
        s.start_ts.is_none() && s.raw_overlay.is_none() && s.samples.iter().all(|x| x.h.is_none())
    })
}

/// A series' samples with the stale markers removed: what
/// `windowed_non_stale` leaves of every window.
fn non_stale(samples: &[Sample]) -> Cow<'_, [Sample]> {
    if samples.iter().any(Sample::is_stale) {
        Cow::Owned(samples.iter().filter(|s| !s.is_stale()).cloned().collect())
    } else {
        Cow::Borrowed(samples)
    }
}

/// Calls `f(k, t, v)` for each step `k` at time `t` where `func` has a
/// value over the series' window `(eff_t − range, eff_t]`. `None` when a
/// call raises an annotation or answers a histogram: the caller leaves the
/// node or root to the step loop. Cancellation is checked before each
/// window, as the step loop checks before each step.
#[allow(clippy::too_many_arguments)]
fn series_values(
    func: Func,
    sel: &SelectorSpec,
    samples: &[Sample],
    name: &str,
    pos: usize,
    p: &PlanParams,
    cancel: &CancelToken,
    mut f: impl FnMut(usize, i64, f64),
) -> Result<Option<()>, PromqlError> {
    let mut annos = Annotations::new();
    let (mut lo, mut hi) = (0usize, 0usize);
    // Issue #964: `rate` and `increase` find the series' counter drops
    // once; `d` is the first position in `drops` holding a `j > lo`.
    let drops = if matches!(func, Func::Range(RangeFn::Rate | RangeFn::Increase)) {
        super::window::drops(samples)
    } else {
        Vec::new()
    };
    let mut d = 0usize;
    let mut k = 0usize;
    let mut t = p.start_ms;
    while t <= p.end_ms {
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        let (eff_t, range, _) = window_end(sel, t);
        let Some(range) = range else {
            return Ok(None);
        };
        let lower = eff_t - range;
        // Both edges only move forward.
        while lo < samples.len() && samples[lo].t_ms <= lower {
            lo += 1;
        }
        while hi < samples.len() && samples[hi].t_ms <= eff_t {
            hi += 1;
        }
        let window = &samples[lo..hi];
        #[cfg(test)]
        super::tests::sf_probe::window();
        let value = match func {
            Func::Range(r @ (RangeFn::Rate | RangeFn::Increase | RangeFn::Delta)) => {
                // `summarize_counter` then `finish_extrapolated`, the step
                // arm's float branch, with the corrections taken from the
                // drops found once.
                while d < drops.len() && drops[d] <= lo {
                    d += 1;
                }
                match (window.first(), window.last()) {
                    (Some(first), Some(last)) => {
                        let is_counter = r != RangeFn::Delta;
                        let mut w = super::window::WindowSummary::empty(
                            hi - lo,
                            (first.t_ms, first.v),
                            (last.t_ms, last.v),
                        );
                        if is_counter {
                            w.corrections =
                                super::window::corrections(samples, &drops[d..], lo, hi);
                        }
                        super::window::finish_extrapolated(
                            &w,
                            range,
                            lower,
                            eff_t,
                            is_counter,
                            r == RangeFn::Rate,
                        )
                        .map(Some)
                    }
                    _ => None,
                }
            }
            Func::Range(r) => hist_range_fns::eval_range_fn_hist(
                r,
                window,
                RangeWindow {
                    range_ms: range,
                    start_ms: lower,
                    end_ms: eff_t,
                },
                None,
                name,
                pos,
                &mut annos,
            )
            .map(|v| match v {
                RangeValue::Float(v) => Some(v),
                RangeValue::Histogram(_) => None,
            }),
            Func::OverTime(o) => hist_range_fns::eval_over_time_hist(
                o, window, None, name, pos, &mut annos,
            )
            .map(|v| match v {
                OverTimeValue::Float(v) => Some(v),
                OverTimeValue::Histogram(_) => None,
            }),
        };
        if !annos.is_empty() {
            return Ok(None);
        }
        match value {
            Some(Some(v)) => f(k, t, v),
            Some(None) => return Ok(None),
            None => {}
        }
        t += p.step_ms;
        k += 1;
    }
    Ok(Some(()))
}

/// The steps of the query's grid.
fn step_count(p: &PlanParams) -> usize {
    usize::try_from((p.end_ms - p.start_ms) / p.step_ms + 1).unwrap_or(0)
}

/// The bound's held bytes, for the tests' probe.
#[cfg(test)]
fn held(cancel: &CancelToken) -> u64 {
    cancel.bound.as_deref().map_or(0, super::ByteBound::held)
}

// ---------------------------------------------------------------------------
// D1: aggregate nodes
// ---------------------------------------------------------------------------

/// Whether `op` is one the series-first route folds.
fn folds(op: AggOp) -> bool {
    matches!(
        op,
        AggOp::Sum | AggOp::Avg | AggOp::Min | AggOp::Max | AggOp::Count | AggOp::Group
    )
}

/// The in-process pushed nodes of a range query, by `self_pos`: every
/// eligible `Aggregate` node outside a subquery, `info()` and the
/// step-invariant parts, with no pushed answer of its own.
pub(super) fn prepare_nodes(
    root: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    p: &PlanParams,
    caches: &EvalCaches,
) -> Result<HashMap<usize, PushedNode>, PromqlError> {
    let mut out = HashMap::new();
    if p.step_ms > 0 {
        if caches.cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        walk(root, selectors, data, p, caches, &mut out)?;
    }
    Ok(out)
}

fn walk(
    e: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    p: &PlanParams,
    caches: &EvalCaches,
    out: &mut HashMap<usize, PushedNode>,
) -> Result<(), PromqlError> {
    // A step-invariant part is evaluated once, before stepping.
    if !caches.step_invariant_marked.is_empty()
        && caches
            .step_invariant_marked
            .contains(&(e as *const PlanExpr))
    {
        return Ok(());
    }
    if let PlanExpr::Aggregate {
        op,
        expr,
        param: None,
        grouping,
        self_pos,
        ..
    } = e
        && folds(*op)
        && let Some((func, source, pos)) = Func::of(expr)
        && let Some(sel) = plain_selector(source, selectors)
        && data.base.pushed(*self_pos, p.start_ms).is_none()
        && data.base.pushed(*self_pos, p.end_ms).is_none()
    {
        if let Some(node) = aggregate(
            *op,
            func,
            sel,
            grouping.as_ref(),
            pos,
            data,
            p,
            &caches.cancel,
        )? {
            // The map that holds the prepared nodes, by its growth.
            let cap = out.capacity();
            out.insert(*self_pos, node);
            let entry = size_of::<(usize, PushedNode)>();
            caches.cancel.charge(
                (map_table_bytes(out.capacity(), entry) - map_table_bytes(cap, entry)) as u64,
            );
            #[cfg(test)]
            super::tests::sf_probe::on_node_map(held(&caches.cancel), out);
            if caches.cancel.is_cancelled() {
                return Err(PromqlError::Cancelled);
            }
        }
        return Ok(());
    }
    match e {
        // An `info()` base is evaluated at every step before stepping.
        PlanExpr::Info { .. } => Ok(()),
        // Below these there is only a selector or a subquery.
        PlanExpr::RangeVector { .. }
        | PlanExpr::RangeFn { .. }
        | PlanExpr::OverTime { .. }
        | PlanExpr::AbsentOverTime { .. } => Ok(()),
        PlanExpr::OverTimeParam { args, .. } => {
            for a in args {
                walk(a, selectors, data, p, caches, out)?;
            }
            Ok(())
        }
        _ => {
            let mut r = Ok(());
            for_each_child(e, &mut |c| {
                if r.is_ok() {
                    r = walk(c, selectors, data, p, caches, out);
                }
            });
            r
        }
    }
}

/// One group of a prepared node: its key and one slot per step.
pub(super) struct Group<A> {
    pub(super) labels: Labels,
    pub(super) name: Option<String>,
    pub(super) slots: Vec<Option<A>>,
    /// The steps this group has a value at.
    pub(super) filled: usize,
}

/// The group map's entry.
type GroupEntry = ((Labels, Option<String>), usize);

/// One `Aggregate` node over the whole grid, series by series. `Ok(None)`
/// leaves it to the step loop.
#[allow(clippy::too_many_arguments)]
fn aggregate(
    op: AggOp,
    func: Func,
    sel: &SelectorSpec,
    grouping: Option<&Grouping>,
    pos: usize,
    data: &EvalData<'_>,
    p: &PlanParams,
    cancel: &CancelToken,
) -> Result<Option<PushedNode>, PromqlError> {
    // Issue #964 part 3b: each op folds into a slot holding only its fields.
    let a = (func, sel, grouping, pos, data, p, cancel);
    match op {
        AggOp::Sum => aggregate_with::<SumFold>(a),
        AggOp::Avg => aggregate_with::<AvgFold>(a),
        AggOp::Min => aggregate_with::<MinFold>(a),
        AggOp::Max => aggregate_with::<MaxFold>(a),
        AggOp::Count => aggregate_with::<CountFold>(a),
        AggOp::Group => aggregate_with::<GroupFold>(a),
        // `folds` admits only the six operators above.
        _ => Ok(None),
    }
}

type AggArgs<'a, 'b> = (
    Func,
    &'a SelectorSpec,
    Option<&'a Grouping>,
    usize,
    &'a EvalData<'b>,
    &'a PlanParams,
    &'a CancelToken,
);

/// [`aggregate`] for one operator's fold `A`.
fn aggregate_with<A: Fold>(
    (func, sel, grouping, pos, data, p, cancel): AggArgs<'_, '_>,
) -> Result<Option<PushedNode>, PromqlError> {
    #[cfg(test)]
    super::tests::sf_probe::prepared();
    let read = data.get_read(sel.id, false);
    if !all_floats(read) {
        return Ok(None);
    }
    let steps = step_count(p);
    let mut index: HashMap<(Labels, Option<String>), usize> = HashMap::new();
    let mut groups: Vec<Group<A>> = Vec::new();
    for s in read {
        let samples = non_stale(&s.samples);
        let name = s.metric_name.as_deref().or(sel.metric_name.as_deref());
        let key = group_key_of(&s.labels, name, grouping);
        let mut bytes = 0usize;
        let g = match index.get(&key) {
            Some(&g) => g,
            None => {
                let (map_cap, list_cap) = (index.capacity(), groups.capacity());
                let g = groups.len();
                groups.push(Group {
                    labels: key.0.clone(),
                    name: key.1.clone(),
                    slots: vec![None; steps],
                    filled: 0,
                });
                bytes += held_label_bytes(&key.0, key.1.as_ref())
                    + held_label_bytes(&groups[g].labels, groups[g].name.as_ref())
                    + groups[g].slots.capacity() * size_of::<Option<A>>();
                index.insert(key, g);
                bytes += map_table_bytes(index.capacity(), size_of::<GroupEntry>())
                    - map_table_bytes(map_cap, size_of::<GroupEntry>())
                    + (groups.capacity() - list_cap) * size_of::<Group<A>>();
                g
            }
        };
        let Group { slots, filled, .. } = &mut groups[g];
        let folded = series_values(
            func,
            sel,
            &samples,
            name.unwrap_or(""),
            pos,
            p,
            cancel,
            |k, _, v| match &mut slots[k] {
                Some(acc) => acc.fold(v, false),
                slot @ None => {
                    let mut acc = A::fresh();
                    acc.fold(v, true);
                    *slot = Some(acc);
                    *filled += 1;
                }
            },
        )?;
        if folded.is_none() {
            return Ok(None);
        }
        drop(samples);
        cancel.charge(bytes as u64);
        #[cfg(test)]
        super::tests::sf_probe::on_node_series(
            held(cancel),
            std::ptr::eq(s, read.last().unwrap()),
            || prepared_bytes(Some(&index), &groups, &Vec::new()),
            &index,
            &groups,
        );
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
    }
    drop(index);
    // Group keys are distinct, so one sort puts every step's vector in
    // `aggregate_reduce`'s `(labels, metric_name)` order.
    groups.sort_unstable_by(|a, b| (&a.labels, &a.name).cmp(&(&b.labels, &b.name)));
    let drop_name = func.drops_name();
    let mut outer: Vec<Vec<InstantSample>> = Vec::with_capacity(steps);
    let mut outer_charged = 0usize;
    // When every group has every step, each step's vector holds them all;
    // otherwise each is sized to the groups with a value at its step.
    let full = groups.iter().all(|g| g.filled == steps);
    for k in 0..steps {
        let t_ms = p.start_ms + k as i64 * p.step_ms;
        let n = if full {
            groups.len()
        } else {
            groups.iter().filter(|g| g.slots[k].is_some()).count()
        };
        let mut v = Vec::with_capacity(n);
        let mut bytes = 0usize;
        for g in &groups {
            if let Some(acc) = &g.slots[k] {
                let s = InstantSample {
                    labels: g.labels.clone(),
                    metric_name: g.name.clone(),
                    drop_name,
                    t_ms,
                    v: acc.value(),
                    h: None,
                };
                bytes += held_label_bytes(&s.labels, s.metric_name.as_ref());
                v.push(s);
            }
        }
        bytes += v.capacity() * size_of::<InstantSample>();
        outer.push(v);
        bytes += (outer.capacity() - outer_charged) * size_of::<Vec<InstantSample>>();
        outer_charged = outer.capacity();
        cancel.charge(bytes as u64);
        #[cfg(test)]
        super::tests::sf_probe::on_step(
            held(cancel),
            prepared_bytes(None, &groups, &outer),
            &outer,
        );
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
    }
    #[cfg(test)]
    super::tests::sf_probe::slots(
        groups
            .iter()
            .map(|g| (g.slots.capacity() * size_of::<Option<A>>()) as u64)
            .sum(),
        outer.iter().map(|v| (v.capacity() - v.len()) as u64).sum(),
    );
    Ok(Some(PushedNode {
        start_ms: p.start_ms,
        step_ms: p.step_ms,
        answer: crate::value::NodeAnswer::Steps(outer),
        annotations: Annotations::new(),
    }))
}

/// What a prepared node's structures live now hold, recounted from them:
/// the group map and its keys, the group list, each group's key and slots,
/// the outer vector of step vectors and every step vector.
#[cfg(test)]
fn prepared_bytes<A>(
    index: Option<&HashMap<(Labels, Option<String>), usize>>,
    groups: &Vec<Group<A>>,
    outer: &Vec<Vec<InstantSample>>,
) -> u64 {
    let map = index.map_or(0, |m| {
        map_table_bytes(m.capacity(), size_of::<GroupEntry>())
            + m.keys()
                .map(|(l, n)| held_label_bytes(l, n.as_ref()))
                .sum::<usize>()
    });
    let list = groups.capacity() * size_of::<Group<A>>()
        + groups
            .iter()
            .map(|g| {
                held_label_bytes(&g.labels, g.name.as_ref())
                    + g.slots.capacity() * size_of::<Option<A>>()
            })
            .sum::<usize>();
    let steps = outer.capacity() * size_of::<Vec<InstantSample>>()
        + outer
            .iter()
            .map(|v| {
                v.capacity() * size_of::<InstantSample>()
                    + v.iter()
                        .map(|s| held_label_bytes(&s.labels, s.metric_name.as_ref()))
                        .sum::<usize>()
            })
            .sum::<usize>();
    (map + list + steps) as u64
}

// ---------------------------------------------------------------------------
// D2: a root range function
// ---------------------------------------------------------------------------

/// The identity set's entry: the name the finalizer leaves and the labels.
type IdentityEntry<'a> = (Option<&'a str>, Cow<'a, Labels>);

/// A series' labels without `__type__` and `__unit__`.
fn without_metadata(labels: &Labels) -> Cow<'_, Labels> {
    if labels
        .0
        .iter()
        .any(|(k, _)| METADATA_LABEL_KEYS.contains(&k.as_str()))
    {
        Cow::Owned(Labels::from_vec(
            labels
                .0
                .iter()
                .filter(|(k, _)| !METADATA_LABEL_KEYS.contains(&k.as_str()))
                .cloned()
                .collect(),
        ))
    } else {
        Cow::Borrowed(labels)
    }
}

/// A range query whose root is an eligible range function over a plain
/// selector, answered one series at a time: `Ok(None)` leaves it to the
/// step loop. The matrix is sorted as the step loop sorts it; the caller
/// finalizes it.
pub(super) fn root_range(
    root: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    p: &PlanParams,
    cancel: &CancelToken,
) -> Result<Option<Vec<RangeSeries>>, PromqlError> {
    if p.step_ms <= 0 {
        return Ok(None);
    }
    // As the step loop's first step, with or without series.
    if cancel.is_cancelled() {
        return Err(PromqlError::Cancelled);
    }
    let Some((func, source, pos)) = Func::of(root) else {
        return Ok(None);
    };
    let Some(sel) = plain_selector(source, selectors) else {
        return Ok(None);
    };
    #[cfg(test)]
    super::tests::sf_probe::prepared();
    let read = data.get_read(sel.id, false);
    if !all_floats(read) {
        return Ok(None);
    }
    let steps = step_count(p);
    let drop_name = func.drops_name();
    let mut seen: HashSet<IdentityEntry<'_>> = HashSet::new();
    let mut out: Vec<RangeSeries> = Vec::new();
    for s in read {
        let name = s.metric_name.as_deref().or(sel.metric_name.as_deref());
        // The identity the finalizer leaves the series: two that share it
        // would be merged there.
        let identity: IdentityEntry<'_> = if drop_name {
            (None, without_metadata(&s.labels))
        } else {
            (name, Cow::Borrowed(&s.labels))
        };
        let owned = match &identity.1 {
            Cow::Owned(l) => held_label_bytes(l, None),
            Cow::Borrowed(_) => 0,
        };
        #[cfg(test)]
        let owned_probe = match &identity.1 {
            Cow::Owned(l) => Some(super::tests::p1_label_bytes(l, None)),
            Cow::Borrowed(_) => None,
        };
        let (seen_cap, out_cap) = (seen.capacity(), out.capacity());
        if !seen.insert(identity) {
            return Ok(None);
        }
        let samples = non_stale(&s.samples);
        let mut points = Vec::with_capacity(steps);
        let valued = series_values(
            func,
            sel,
            &samples,
            name.unwrap_or(""),
            pos,
            p,
            cancel,
            |_, t, v| points.push(Point::float(t, v)),
        )?;
        if valued.is_none() {
            return Ok(None);
        }
        drop(samples);
        let mut bytes = map_table_bytes(seen.capacity(), size_of::<IdentityEntry<'_>>())
            - map_table_bytes(seen_cap, size_of::<IdentityEntry<'_>>())
            + owned;
        if !points.is_empty() {
            let r = RangeSeries {
                labels: s.labels.clone(),
                metric_name: name.map(str::to_owned),
                drop_name,
                points,
            };
            bytes += r.points.capacity() * size_of::<Point>()
                + held_label_bytes(&r.labels, r.metric_name.as_ref());
            out.push(r);
        }
        bytes += (out.capacity() - out_cap) * size_of::<RangeSeries>();
        cancel.charge(bytes as u64);
        #[cfg(test)]
        super::tests::sf_probe::on_root_series(
            held(cancel),
            std::ptr::eq(s, read.last().unwrap()),
            || root_bytes(&seen, &out),
            &seen,
            owned_probe,
            &out,
        );
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
    }
    out.sort_by(|a, b| (&a.labels, &a.metric_name).cmp(&(&b.labels, &b.metric_name)));
    // `finalize_metadata_labels` builds a second matrix and an identity
    // map when a series drops its name. A trip here is read from the
    // bound by the caller's verdict.
    if out.iter().any(|s| s.drop_name) {
        let n = out.len();
        let bytes = n * size_of::<RangeSeries>()
            + out
                .iter()
                .map(|s| held_label_bytes(&s.labels, s.metric_name.as_ref()))
                .sum::<usize>()
            + n * (size_of::<(SeriesIdentity, usize)>() + 1);
        cancel.charge(bytes as u64);
        #[cfg(test)]
        super::tests::sf_probe::on_finalize(
            held(cancel),
            root_bytes(&seen, &out) + bytes as u64,
            &out,
        );
    }
    Ok(Some(out))
}

/// What the root route's structures live now hold, recounted from them:
/// the identity set and its owned labels, the matrix's row vector and every
/// row.
#[cfg(test)]
fn root_bytes(seen: &HashSet<IdentityEntry<'_>>, out: &Vec<RangeSeries>) -> u64 {
    let set = map_table_bytes(seen.capacity(), size_of::<IdentityEntry<'_>>())
        + seen
            .iter()
            .map(|(_, l)| match l {
                Cow::Owned(l) => held_label_bytes(l, None),
                Cow::Borrowed(_) => 0,
            })
            .sum::<usize>();
    let rows = out.capacity() * size_of::<RangeSeries>()
        + out
            .iter()
            .map(|r| {
                r.points.capacity() * size_of::<Point>()
                    + held_label_bytes(&r.labels, r.metric_name.as_ref())
            })
            .sum::<usize>();
    (set + rows) as u64
}
