//! Issue #964 part 3a: what a vector-matching node keeps from one step to
//! the next — its set side's signatures as ordinals, found without building
//! a signature; each one-to-one signature's output labels; and each
//! many-side set's `group_*` output.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Weak;

use pulsus_model::FloatHistogram;

use super::binop::{
    MatchKey, duplicate_one_side, group_error, keep_own, name_kept, one_to_one_error,
    reference_identity_key, vector_elem_binop_hist,
};
use super::ordinals::{AddressMap, NONE, Pairs, weak};
use crate::annotations::Annotations;
use crate::error::PromqlError;
use crate::plan::{BinOp, Group, KeptLabels, Matching, SetOp};
use crate::value::{InstantSample, Labels};

/// Whether a node's signature depends only on its label sets: not
/// `on (__name__, …)`.
pub(super) fn by_labels(matching: &Matching) -> bool {
    let (_, by_name) = KeptLabels::matched_by(matching.on, &matching.labels);
    !by_name
}

/// The set's pairs that `binop::matching_key` keeps.
fn kept<'a>(
    matching: &'a Matching,
    labels: &'a Labels,
) -> impl Iterator<Item = &'a (String, String)> + 'a {
    let (kept, _) = KeptLabels::matched_by(matching.on, &matching.labels);
    labels.0.iter().filter(move |(label, _)| kept.keeps(label))
}

/// The kept pairs' hash; nothing is built.
fn sig_hash(matching: &Matching, labels: &Labels) -> u64 {
    #[cfg(test)]
    if super::tests::collide::on() {
        return 0;
    }
    let mut hasher = DefaultHasher::new();
    for (name, value) in kept(matching, labels) {
        name.hash(&mut hasher);
        value.hash(&mut hasher);
    }
    hasher.finish()
}

/// `binop::matching_key`'s labels; the set itself when it keeps them all.
fn signature(matching: &Matching, labels: &Labels) -> Labels {
    if kept(matching, labels).count() == labels.0.len() {
        labels.clone()
    } else {
        Labels::from_vec(kept(matching, labels).cloned().collect())
    }
}

/// The set side's signatures: ordinal per content, found by the kept
/// pairs' hash and compared pair by pair.
#[derive(Debug, Default)]
struct Sigs {
    by_hash: HashMap<u64, u32>,
    /// The next ordinal with the same hash, or `NONE`.
    next: Vec<u32>,
    /// Per ordinal: the first input set seen with that signature; its kept
    /// pairs are the signature.
    keys: Vec<Labels>,
    used: Vec<u32>,
    used_now: usize,
    step: u32,
}

impl Sigs {
    fn begin(&mut self) -> u32 {
        self.step += 1;
        self.used_now = 0;
        self.step
    }

    fn find(&self, matching: &Matching, labels: &Labels, hash: u64) -> Option<usize> {
        let mut ordinal = *self.by_hash.get(&hash)?;
        while ordinal != NONE {
            if kept(matching, labels).eq(kept(matching, &self.keys[ordinal as usize])) {
                return Some(ordinal as usize);
            }
            ordinal = self.next[ordinal as usize];
        }
        None
    }

    fn mark(&mut self, ordinal: usize) {
        if self.used[ordinal] != self.step {
            self.used[ordinal] = self.step;
            self.used_now += 1;
        }
    }

    /// The probe side: the ordinal of `labels`'s signature if it is a key. Marks
    /// nothing: only the set side keeps a signature alive.
    fn probe(&self, matching: &Matching, labels: &Labels) -> Option<usize> {
        self.find(matching, labels, sig_hash(matching, labels))
    }

    /// The set side: the ordinal of `labels`'s signature, added if new.
    fn of(&mut self, matching: &Matching, labels: &Labels) -> usize {
        let hash = sig_hash(matching, labels);
        let ordinal = match self.find(matching, labels, hash) {
            Some(ordinal) => ordinal,
            None => {
                let ordinal = self.keys.len();
                self.keys.push(labels.clone());
                self.used.push(0);
                self.next
                    .push(self.by_hash.insert(hash, ordinal as u32).unwrap_or(NONE));
                ordinal
            }
        };
        self.mark(ordinal);
        ordinal
    }

    /// When more than twice this step's ordinals are kept, keeps only this
    /// step's, renumbered in their old order. Returns whether it did.
    fn end(&mut self, matching: &Matching) -> bool {
        if self.keys.len() <= 2 * self.used_now {
            return false;
        }
        let keys: Vec<Labels> = (0..self.keys.len())
            .filter(|&ordinal| self.used[ordinal] == self.step)
            .map(|ordinal| self.keys[ordinal].clone())
            .collect();
        self.by_hash = HashMap::with_capacity(keys.len());
        self.next = Vec::with_capacity(keys.len());
        for (ordinal, key) in keys.iter().enumerate() {
            let hash = sig_hash(matching, key);
            self.next
                .push(self.by_hash.insert(hash, ordinal as u32).unwrap_or(NONE));
        }
        self.used = vec![self.step; keys.len()];
        self.keys = keys;
        true
    }
}

/// A many-side set's `group_*` output, valid while the one side's set is at
/// `one_at`.
#[derive(Debug)]
struct PairOut {
    one_at: usize,
    _one: Weak<Pairs>,
    labels: Labels,
    /// `reference_identity_key(labels, None)`.
    hash: Option<u64>,
}

/// The fixed parts of one `vector_vector` node.
struct Ctx<'a> {
    op: BinOp,
    bool_modifier: bool,
    matching: &'a Matching,
    include: Option<&'a [String]>,
    swapped: bool,
}

#[derive(Debug, Default)]
pub(super) struct MatchNode {
    sigs: Sigs,
    /// Per ordinal: (step stamp, this step's one-side position).
    one: Vec<(u32, u32)>,
    /// Per ordinal, one-to-one: the step stamp that matched it.
    matched: Vec<u32>,
    /// Per ordinal, one-to-one: the output labels.
    outs: Vec<Option<Labels>>,
    pairs: AddressMap<PairOut>,
    seen: HashSet<(u32, u64)>,
    pub(super) steps: u64,
}

impl MatchNode {
    #[cfg(test)]
    pub(super) fn ordinals_kept(&self) -> usize {
        self.sigs.keys.len()
    }

    #[cfg(test)]
    pub(super) fn pair_off(&self) -> bool {
        self.pairs.off()
    }

    #[cfg(test)]
    pub(super) fn pair_capacity(&self) -> usize {
        self.pairs.capacity()
    }

    #[cfg(test)]
    pub(super) fn pair_hits(&self) -> u64 {
        self.pairs.hits
    }

    fn mark(&mut self, ordinal: usize, step: u32, pos: usize) -> Option<usize> {
        if self.one.len() <= ordinal {
            self.one.resize(ordinal + 1, (0, 0));
        }
        let (stamp, at) = self.one[ordinal];
        if stamp == step {
            return Some(at as usize);
        }
        self.one[ordinal] = (step, pos as u32);
        None
    }

    fn present(&self, ordinal: usize, step: u32) -> Option<usize> {
        self.one
            .get(ordinal)
            .filter(|(stamp, _)| *stamp == step)
            .map(|&(_, at)| at as usize)
    }

    /// Ends a step; after a compaction the per-ordinal tables start again.
    fn finish(&mut self, matching: &Matching) {
        if self.sigs.end(matching) {
            self.one.clear();
            self.matched.clear();
            self.outs.clear();
        }
        self.steps += 1;
    }

    /// `binop::vector_vector` without fill values, for a node whose
    /// signature depends only on its label sets.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn vector_vector(
        &mut self,
        op: BinOp,
        bool_modifier: bool,
        matching: &Matching,
        group: &Group,
        lhs: &[InstantSample],
        rhs: &[InstantSample],
        pos: usize,
        annos: &mut Annotations,
    ) -> Result<Vec<InstantSample>, PromqlError> {
        if lhs.is_empty() || rhs.is_empty() {
            return Ok(Vec::new());
        }
        let (many, one, include, swapped) = match group {
            Group::OneToOne => (lhs, rhs, None, false),
            Group::Left(inc) => (lhs, rhs, Some(inc.as_slice()), false),
            Group::Right(inc) => (rhs, lhs, Some(inc.as_slice()), true),
        };
        let ctx = Ctx {
            op,
            bool_modifier,
            matching,
            include,
            swapped,
        };
        let step = self.sigs.begin();
        self.pairs.begin();
        self.seen.clear();
        for (i, sample) in one.iter().enumerate() {
            let ordinal = self.sigs.of(matching, &sample.labels);
            if let Some(duplicate) = self.mark(ordinal, step, i) {
                let key: MatchKey = (signature(matching, &self.sigs.keys[ordinal]), None);
                return Err(duplicate_one_side(&key, swapped, sample, &one[duplicate]));
            }
        }
        let mut out = Vec::new();
        for ls in many {
            let Some(ordinal) = self.sigs.probe(matching, &ls.labels) else {
                continue;
            };
            let Some(place) = self.present(ordinal, step) else {
                continue;
            };
            let rs = &one[place];
            let Some((value, hist, keep)) = pair_value(&ctx, ls, rs, pos, annos) else {
                continue;
            };
            let metric_name = pair_name(&ctx, ls, rs);
            let labels = if include.is_none() {
                if self.outs.len() <= ordinal {
                    self.outs.resize(ordinal + 1, None);
                }
                let keys = &self.sigs.keys;
                self.outs[ordinal]
                    .get_or_insert_with(|| {
                        one_to_one_labels(&ctx, signature(matching, &keys[ordinal]))
                    })
                    .clone()
            } else {
                let (labels, hash) = self.group_out(&ctx, ls, rs, metric_name.is_none());
                let hash =
                    hash.unwrap_or_else(|| reference_identity_key(&labels, metric_name.as_deref()));
                if !self.seen.insert((ordinal as u32, hash)) {
                    return Err(group_error());
                }
                labels
            };
            if include.is_none() {
                if self.matched.len() <= ordinal {
                    self.matched.resize(ordinal + 1, 0);
                }
                if self.matched[ordinal] == step {
                    return Err(one_to_one_error());
                }
                self.matched[ordinal] = step;
            }
            if keep {
                out.push(InstantSample {
                    labels,
                    metric_name,
                    drop_name: bool_modifier,
                    t_ms: ls.t_ms,
                    v: value,
                    h: hist.map(Box::new),
                });
            }
        }
        self.pairs.end(many.len());
        self.finish(matching);
        Ok(out)
    }

    /// A `group_*` pair's labels and, when its name is `None`, its identity
    /// hash: kept per many-side set while the one side's set is the same.
    fn group_out(
        &mut self,
        ctx: &Ctx<'_>,
        ls: &InstantSample,
        rs: &InstantSample,
        nameless: bool,
    ) -> (Labels, Option<u64>) {
        if let Some(p) = self.pairs.get(&ls.labels)
            && p.one_at == rs.labels.ptr()
        {
            if nameless && p.hash.is_none() {
                p.hash = Some(reference_identity_key(&p.labels, None));
            }
            return (p.labels.clone(), p.hash.filter(|_| nameless));
        }
        let labels = group_labels(ctx, ls, rs);
        let hash = nameless.then(|| reference_identity_key(&labels, None));
        if self.pairs.on() {
            let out = PairOut {
                one_at: rs.labels.ptr(),
                _one: weak(&rs.labels),
                labels: labels.clone(),
                hash,
            };
            self.pairs.insert(&ls.labels, out);
        }
        (labels, hash)
    }

    /// `binop::set_op`, for a node whose signature depends only on its
    /// label sets.
    pub(super) fn set_op(
        &mut self,
        op: SetOp,
        matching: &Matching,
        lhs: &[InstantSample],
        rhs: &[InstantSample],
    ) -> Vec<InstantSample> {
        let (set, probe) = match op {
            SetOp::And | SetOp::Unless => (rhs, lhs),
            SetOp::Or => (lhs, rhs),
        };
        if set.is_empty() || probe.is_empty() {
            return match op {
                SetOp::And => Vec::new(),
                SetOp::Unless => lhs.to_vec(),
                SetOp::Or => lhs.iter().chain(rhs).cloned().collect(),
            };
        }
        let step = self.sigs.begin();
        for sample in set {
            let ordinal = self.sigs.of(matching, &sample.labels);
            self.mark(ordinal, step, 0);
        }
        // `or` appends the right side's survivors to one vector.
        let mut out = match op {
            SetOp::Or => lhs.to_vec(),
            _ => Vec::new(),
        };
        for sample in probe {
            let present = self
                .sigs
                .probe(matching, &sample.labels)
                .is_some_and(|ordinal| self.present(ordinal, step).is_some());
            if present == (op == SetOp::And) {
                out.push(sample.clone());
            }
        }
        self.finish(matching);
        out
    }
}

// `binop::emit_pair`'s parts (`binop.rs:667-771`), copied so that today's
// `emit_pair` stays as it is; T1–T4 compare every result with it.

/// A pair's value: `None` for an incompatible pair, which is dropped.
fn pair_value(
    ctx: &Ctx<'_>,
    ls: &InstantSample,
    rs: &InstantSample,
    pos: usize,
    annos: &mut Annotations,
) -> Option<(f64, Option<FloatHistogram>, bool)> {
    let (vl, vr) = if ctx.swapped {
        (rs.v, ls.v)
    } else {
        (ls.v, rs.v)
    };
    let (hl, hr): (Option<&FloatHistogram>, Option<&FloatHistogram>) = if ctx.swapped {
        (rs.h.as_deref(), ls.h.as_deref())
    } else {
        (ls.h.as_deref(), rs.h.as_deref())
    };
    let elem = vector_elem_binop_hist(ctx.op, vl, hl, vr, hr, pos, annos);
    if elem.incompatible {
        return None;
    }
    Some(if ctx.op.is_comparison() && ctx.bool_modifier {
        (f64::from(elem.keep), None, true)
    } else {
        (elem.value, elem.histogram, elem.keep)
    })
}

/// A pair's name (`binop.rs:713-733`, `:751-755`).
fn pair_name(ctx: &Ctx<'_>, ls: &InstantSample, rs: &InstantSample) -> Option<String> {
    let immediate_drop = ctx.op.changes_metric_schema();
    let mut name = match ctx.include {
        None if immediate_drop || !name_kept(ctx.matching) => None,
        Some(_) if immediate_drop => None,
        _ => ls.metric_name.clone(),
    };
    if let Some(include) = ctx.include
        && include.iter().any(|l| l == "__name__")
    {
        name = rs.metric_name.clone().filter(|n| !n.is_empty());
    }
    name
}

/// A one-to-one pair's labels from its signature's (`binop.rs:725`,
/// `:734-748`, `:769-771`).
fn one_to_one_labels(ctx: &Ctx<'_>, mut labels: Labels) -> Labels {
    keep_own(&mut labels, &[], ctx.op.changes_metric_schema());
    drop_empty(&mut labels);
    labels
}

/// A `group_*` pair's labels (`binop.rs:732`, `:734-748`, `:756-763`,
/// `:769-771`).
fn group_labels(ctx: &Ctx<'_>, ls: &InstantSample, rs: &InstantSample) -> Labels {
    let mut labels = ls.labels.clone();
    let copied = ctx.include.unwrap_or(&[]);
    keep_own(&mut labels, copied, ctx.op.changes_metric_schema());
    for ln in copied {
        if ln == "__name__" {
            continue;
        }
        if let Some(v) = rs.labels.get(ln)
            && !v.is_empty()
        {
            labels.set(ln.clone(), v.to_string());
        }
    }
    drop_empty(&mut labels);
    labels
}

fn drop_empty(labels: &mut Labels) {
    if labels.0.iter().any(|(_, v)| v.is_empty()) {
        labels.make_mut().retain(|(_, v)| !v.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eval::tests::alloc_meter;

    fn samples(pods: std::ops::Range<u32>) -> Vec<InstantSample> {
        pods.map(|j| InstantSample {
            labels: Labels::new([("pod".to_string(), format!("p{j}"))]),
            metric_name: None,
            drop_name: false,
            t_ms: 0,
            v: 1.0,
            h: None,
        })
        .collect()
    }

    /// **P3a-T14**: `or` builds its answer in one vector: the left side's
    /// copy and one growth, 2 allocations, once the signatures are kept.
    #[test]
    fn p3a_t14_or_builds_one_vector() {
        let (lhs, rhs) = (samples(0..1_000), samples(1_000..2_000));
        let on_pod = Matching {
            on: true,
            labels: vec!["pod".to_string()],
        };
        let mut node = MatchNode::default();
        node.set_op(SetOp::Or, &on_pod, &lhs, &rhs);
        let before = alloc_meter::allocs();
        let out = node.set_op(SetOp::Or, &on_pod, &lhs, &rhs);
        let made = alloc_meter::allocs() - before;
        assert_eq!(out.len(), 2_000);
        assert_eq!(made, 2, "{made} allocations");
    }
}
