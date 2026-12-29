//! Issue #964 part 2: what an `Aggregate` node keeps from one step to the
//! next — its groups, and, over a plain selector, each series' group and
//! read position.

use std::collections::HashMap;
use std::sync::Weak;

use super::aggregation::{FloatAcc, group_key_of, group_order};
use crate::plan::{AggOp, Grouping, SelectorSpec};
use crate::value::{FetchedSeries, InstantSample, Labels};

/// A group's key: `group_key_of`'s `(labels, name)`.
type Key = (Labels, Option<String>);
/// A label set's pairs.
type Pairs = Vec<(String, String)>;
const NONE: u32 = u32::MAX;

/// The ops whose float members fold through `FloatAcc` alone.
pub(super) fn folds(op: AggOp) -> bool {
    matches!(
        op,
        AggOp::Sum
            | AggOp::Avg
            | AggOp::Min
            | AggOp::Max
            | AggOp::Count
            | AggOp::Group
            | AggOp::Stddev
            | AggOp::Stdvar
    )
}

/// `by (…)` naming `__name__`: the key then depends on the name too.
fn by_name(grouping: Option<&Grouping>) -> bool {
    grouping.is_some_and(Grouping::keeps_name)
}

/// The groups kept: one ordinal per key; each ordinal's rank in
/// `(labels, name)` order.
#[derive(Debug, Default)]
struct Groups {
    index: HashMap<Key, u32>,
    keys: Vec<Key>,
    rank: Vec<u32>,
    unranked: bool,
}

impl Groups {
    fn intern(&mut self, key: Key) -> u32 {
        if let Some(&o) = self.index.get(&key) {
            return o;
        }
        let o = self.keys.len() as u32;
        self.keys.push(key.clone());
        self.index.insert(key, o);
        self.unranked = true;
        o
    }

    /// Ranks the kept keys; only in a step that added one.
    fn rerank(&mut self) {
        if !self.unranked {
            return;
        }
        let mut order: Vec<u32> = (0..self.keys.len() as u32).collect();
        order.sort_unstable_by(|&a, &b| {
            let (one, other) = (&self.keys[a as usize], &self.keys[b as usize]);
            group_order(one.0.cmp(&other.0), || one.1.cmp(&other.1))
        });
        self.rank.resize(self.keys.len(), 0);
        for (r, &o) in order.iter().enumerate() {
            self.rank[o as usize] = r as u32;
        }
        self.unranked = false;
    }
}

/// Label-set address to ordinal. An entry holds a `Weak` to the set: the
/// block cannot be freed, so the address cannot be reused, while the pairs
/// are freed with the last sample holding them.
#[derive(Debug, Default)]
struct Addresses {
    map: HashMap<usize, (Weak<Pairs>, u32)>,
    misses: usize,
    longest: usize,
    off: bool,
}

/// Over a plain selector: per fetched series, its ordinal (`NONE` until its
/// first value, or after its group was dropped; none kept for the
/// ungrouped aggregate) and how many of its samples are at or before
/// `last_t`.
#[derive(Debug, Default)]
struct Selected {
    read: (usize, usize),
    group: Vec<u32>,
    upto: Vec<u32>,
    last_t: i64,
}

#[derive(Debug, Default)]
pub(super) struct AggNode {
    groups: Groups,
    addresses: Addresses,
    selected: Option<Selected>,
    /// Ordinal to position in `members`; `NONE` when absent this step.
    slot: Vec<u32>,
    /// This step's groups in first-member order: ordinal, fold, name
    /// verdict, first member's time. Reused across steps.
    members: Vec<(u32, FloatAcc, bool, i64)>,
    evals: u64,
    /// The ungrouped aggregate's key, made at its first member.
    anon: Option<Labels>,
    /// A histogram member was seen: today's code from then on.
    pub(super) declined: bool,
    pub(super) selected_steps: u64,
    pub(super) cached_steps: u64,
}

impl AggNode {
    pub(super) fn addresses_off(&self) -> bool {
        self.addresses.off
    }

    /// Group keys kept.
    pub(super) fn groups_kept(&self) -> usize {
        self.groups.keys.len()
    }

    /// The largest capacity among the group structures, the ranks and the
    /// per-series group numbers included.
    pub(super) fn group_capacity(&self) -> usize {
        self.groups
            .keys
            .capacity()
            .max(self.groups.index.capacity())
            .max(self.groups.rank.capacity())
            .max(self.slot.capacity())
            .max(self.members.capacity())
            .max(self.selected.as_ref().map_or(0, |st| st.group.capacity()))
    }

    /// Address-map slots still allocated.
    pub(super) fn address_capacity(&self) -> usize {
        self.addresses.map.capacity()
    }

    fn fold(
        slot: &mut Vec<u32>,
        members: &mut Vec<(u32, FloatAcc, bool, i64)>,
        o: u32,
        op: AggOp,
        v: f64,
        drop_name: bool,
        t_ms: i64,
    ) {
        let i = o as usize;
        if slot.len() <= i {
            slot.resize(i + 1, NONE);
        }
        match slot[i] {
            NONE => {
                let mut f = FloatAcc::fresh();
                f.fold(op, v, true);
                slot[i] = members.len() as u32;
                members.push((o, f, drop_name, t_ms));
            }
            m => {
                let m = &mut members[m as usize];
                m.1.fold(op, v, false);
                m.2 |= drop_name;
            }
        }
    }

    /// Drops a partly folded step and hands the node back for good.
    fn decline(&mut self) {
        for (o, ..) in self.members.drain(..) {
            self.slot[o as usize] = NONE;
        }
        self.declined = true;
    }

    /// The step's output in `(labels, name)` order; clears the step, then
    /// keeps only this step's groups once more than twice as many are kept.
    fn output(&mut self, op: AggOp) -> Vec<InstantSample> {
        self.groups.rerank();
        let rank = &self.groups.rank;
        self.members.sort_unstable_by_key(|m| rank[m.0 as usize]);
        let mut out = Vec::with_capacity(self.members.len());
        for &(o, f, drop_name, t_ms) in &self.members {
            self.slot[o as usize] = NONE;
            let (labels, name) = &self.groups.keys[o as usize];
            out.push(InstantSample {
                labels: labels.clone(),
                metric_name: name.clone(),
                drop_name,
                t_ms,
                v: f.value(op),
                h: None,
            });
        }
        if self.groups.keys.len() > 2 * self.members.len() {
            self.compact();
        }
        self.members.clear();
        out
    }

    /// Keeps the groups of this step's `members` (in rank order), renumbered
    /// by rank; every reference to a dropped group is removed.
    fn compact(&mut self) {
        let mut remap = vec![NONE; self.groups.keys.len()];
        let mut keys = Vec::with_capacity(self.members.len());
        for (n, m) in self.members.iter().enumerate() {
            remap[m.0 as usize] = n as u32;
            keys.push(self.groups.keys[m.0 as usize].clone());
        }
        self.groups.index = keys.iter().cloned().zip(0..).collect();
        self.groups.rank = (0..keys.len() as u32).collect();
        self.groups.keys = keys;
        self.groups.unranked = false;
        self.slot = vec![NONE; self.groups.keys.len()];
        if let Some(st) = &mut self.selected {
            for g in &mut st.group {
                if *g != NONE {
                    *g = remap[*g as usize];
                }
            }
        }
        self.addresses.map.retain(|_, (_, o)| {
            *o = remap[*o as usize];
            *o != NONE
        });
    }

    /// P3a: `aggregate_reduce` over `vector`. `None`, and declined for good,
    /// when a member is a histogram.
    pub(super) fn reduce(
        &mut self,
        op: AggOp,
        vector: &[InstantSample],
        grouping: Option<&Grouping>,
    ) -> Option<Vec<InstantSample>> {
        self.evals += 1;
        if grouping.is_none() {
            let mut acc: Option<(FloatAcc, bool, i64)> = None;
            for s in vector {
                if s.h.is_some() {
                    self.declined = true;
                    return None;
                }
                match &mut acc {
                    None => {
                        let mut f = FloatAcc::fresh();
                        f.fold(op, s.v, true);
                        acc = Some((f, s.drop_name, s.t_ms));
                    }
                    Some((f, d, _)) => {
                        f.fold(op, s.v, false);
                        *d |= s.drop_name;
                    }
                }
            }
            self.cached_steps += 1;
            return Some(self.anon_output(op, acc));
        }
        let by_address =
            self.evals > 1 && !self.addresses.off && grouping.is_some() && !by_name(grouping);
        for s in vector {
            if s.h.is_some() {
                self.decline();
                return None;
            }
            let o = if by_address {
                let at = s.labels.ptr();
                match self.addresses.map.get(&at) {
                    Some(&(_, o)) => o,
                    None => {
                        self.addresses.misses += 1;
                        let key = group_key_of(&s.labels, s.metric_name.as_deref(), grouping);
                        let o = self.groups.intern(key);
                        let weak = std::sync::Arc::downgrade(&s.labels.0);
                        self.addresses.map.insert(at, (weak, o));
                        o
                    }
                }
            } else {
                self.groups
                    .intern(group_key_of(&s.labels, s.metric_name.as_deref(), grouping))
            };
            Self::fold(
                &mut self.slot,
                &mut self.members,
                o,
                op,
                s.v,
                s.drop_name,
                s.t_ms,
            );
        }
        if by_address {
            self.addresses.longest = self.addresses.longest.max(vector.len());
            if self.addresses.misses > 2 * self.addresses.longest {
                self.addresses.off = true;
                self.addresses.map = HashMap::new();
            }
        }
        self.cached_steps += 1;
        Some(self.output(op))
    }

    /// The ungrouped aggregate's output: one sample, or none on an empty step.
    fn anon_output(&mut self, op: AggOp, acc: Option<(FloatAcc, bool, i64)>) -> Vec<InstantSample> {
        let Some((f, drop_name, t_ms)) = acc else {
            return Vec::new();
        };
        let labels = self.anon.get_or_insert_with(Labels::default).clone();
        vec![InstantSample {
            labels,
            metric_name: None,
            drop_name,
            t_ms,
            v: f.value(op),
            h: None,
        }]
    }

    /// P1: the selector arm and `aggregate_reduce` over `read` at `eff_t`,
    /// without the selector's vector. `None`, and declined for good, when a
    /// selected sample is a histogram.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn reduce_selected(
        &mut self,
        op: AggOp,
        sel: &SelectorSpec,
        read: &[FetchedSeries],
        grouping: Option<&Grouping>,
        eff_t: i64,
        lookback_ms: i64,
        t_ms: i64,
    ) -> Option<Vec<InstantSample>> {
        let at = (read.as_ptr() as usize, read.len());
        let AggNode {
            groups,
            selected,
            slot,
            members,
            ..
        } = self;
        let st = match selected {
            Some(st) if st.read == at => st,
            other => other.insert(Selected {
                read: at,
                // The ungrouped aggregate reads no group number.
                group: if grouping.is_some() {
                    vec![NONE; read.len()]
                } else {
                    Vec::new()
                },
                upto: vec![0; read.len()],
                last_t: i64::MIN,
            }),
        };
        let back = eff_t < st.last_t;
        st.last_t = eff_t;
        let lower_excl = eff_t - lookback_ms;
        let mut histogram = false;
        let mut anon_acc: Option<(FloatAcc, bool, i64)> = None;
        for (i, s) in read.iter().enumerate() {
            let from = if back { 0 } else { st.upto[i] as usize };
            let hi = from + s.samples[from..].partition_point(|x| x.t_ms <= eff_t);
            st.upto[i] = hi as u32;
            if hi == 0 {
                continue;
            }
            let c = &s.samples[hi - 1];
            if c.t_ms <= lower_excl || c.is_stale() {
                continue;
            }
            if c.h.is_some() {
                histogram = true;
                break;
            }
            if grouping.is_none() {
                match &mut anon_acc {
                    None => {
                        let mut f = FloatAcc::fresh();
                        f.fold(op, c.v, true);
                        anon_acc = Some((f, false, t_ms));
                    }
                    Some((f, ..)) => f.fold(op, c.v, false),
                }
                continue;
            }
            if st.group[i] == NONE {
                let name = s.metric_name.as_deref().or(sel.metric_name.as_deref());
                st.group[i] = groups.intern(group_key_of(&s.labels, name, grouping));
            }
            let o = st.group[i];
            Self::fold(slot, members, o, op, c.v, false, t_ms);
        }
        if histogram {
            self.decline();
            return None;
        }
        self.selected_steps += 1;
        if grouping.is_none() {
            return Some(self.anon_output(op, anon_acc));
        }
        Some(self.output(op))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::PlanParams;
    use crate::value::{Labels, Sample};

    /// **T10 (issue #964 part 2)**: a time earlier than the last one reads
    /// from the start of the series again.
    #[test]
    fn p2_t10_an_earlier_time_reads_back() {
        let p = PlanParams {
            start_ms: 0,
            end_ms: 0,
            step_ms: 0,
            lookback_ms: 300_000,
            experimental_functions: false,
        };
        let planned = crate::plan::plan(&crate::parser::parse("m").unwrap(), p).unwrap();
        let sel = &planned.selectors[0];
        let read = vec![FetchedSeries {
            fingerprint: pulsus_model::Fingerprint::from_raw(1),
            metric_name: None,
            labels: Labels::new([("job".to_string(), "a".to_string())]),
            samples: vec![
                Sample::float(0, 1.0),
                Sample::float(30_000, 2.0),
                Sample::float(60_000, 3.0),
            ],
            start_ts: None,
            raw_overlay: None,
        }];
        let mut node = AggNode::default();
        let mut at = |t: i64| {
            node.reduce_selected(AggOp::Sum, sel, &read, None, t, 300_000, t)
                .map(|out| out.iter().map(|s| s.v).collect::<Vec<_>>())
        };
        let got = [at(60_000), at(30_000), at(45_000), at(0)];
        assert_eq!(
            got,
            [
                Some(vec![3.0]),
                Some(vec![2.0]),
                Some(vec![2.0]),
                Some(vec![1.0])
            ]
        );
    }
}
