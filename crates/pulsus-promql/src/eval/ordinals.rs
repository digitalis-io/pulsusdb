//! Issue #964 part 3a: what a `label_replace` node and a `group_*` pair cache
//! keep from one step to the next. A label set's address finds
//! its entry from the node's second evaluation, under part 2's miss rule
//! (`agg_state.rs`).

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use crate::value::Labels;

pub(super) type Pairs = Vec<(String, String)>;
pub(super) const NONE: u32 = u32::MAX;

/// A `Weak` to `labels`'s pairs; the only place one is made.
pub(super) fn weak(labels: &Labels) -> Weak<Pairs> {
    #[cfg(test)]
    super::tests::weak_probe::made();
    Arc::downgrade(&labels.0)
}

/// Label-set address to `V`. An entry holds a `Weak` to the set: its block
/// cannot be freed, so the address cannot be reused, while the pairs are
/// freed with the last sample holding them.
#[derive(Debug)]
pub(super) struct AddressMap<V> {
    map: HashMap<usize, (Weak<Pairs>, V)>,
    evals: u64,
    misses: usize,
    longest: usize,
    off: bool,
    pub(super) hits: u64,
}

impl<V> Default for AddressMap<V> {
    fn default() -> Self {
        AddressMap {
            map: HashMap::new(),
            evals: 0,
            misses: 0,
            longest: 0,
            off: false,
            hits: 0,
        }
    }
}

impl<V> AddressMap<V> {
    pub(super) fn begin(&mut self) {
        self.evals += 1;
    }

    /// Used from the second evaluation until the miss rule frees it.
    pub(super) fn on(&self) -> bool {
        self.evals > 1 && !self.off
    }

    #[cfg(test)]
    pub(super) fn off(&self) -> bool {
        self.off
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.map.capacity()
    }

    pub(super) fn get(&mut self, labels: &Labels) -> Option<&mut V> {
        if !self.on() {
            return None;
        }
        let e = self.map.get_mut(&labels.ptr())?;
        self.hits += 1;
        Some(&mut e.1)
    }

    /// Records a miss and its entry, when the map is on.
    pub(super) fn insert(&mut self, labels: &Labels, v: V) {
        if self.on() {
            self.insert_at(labels.ptr(), weak(labels), v);
        }
    }

    /// [`AddressMap::insert`] with the address and `Weak` taken earlier;
    /// the caller has checked [`AddressMap::on`].
    pub(super) fn insert_at(&mut self, at: usize, weak: Weak<Pairs>, v: V) {
        self.misses += 1;
        self.map.insert(at, (weak, v));
    }

    /// After an evaluation over `len` label sets: frees the map for good
    /// once its misses exceed twice the longest evaluation.
    pub(super) fn end(&mut self, len: usize) {
        if self.on() {
            self.longest = self.longest.max(len);
            if self.misses > 2 * self.longest {
                self.off = true;
                self.map = HashMap::new();
            }
        }
    }

    pub(super) fn retain(&mut self, mut f: impl FnMut(&mut V) -> bool) {
        self.map.retain(|_, (_, v)| f(v));
    }
}

/// Label sets interned to ordinals: equal content, one ordinal. An input
/// set's ordinal is that of its image under the node's function, found by
/// the input set's address once the map is on.
#[derive(Debug, Default)]
pub(super) struct Ordinals {
    index: HashMap<Labels, u32>,
    pub(super) keys: Vec<Labels>,
    /// The last step that used each ordinal.
    used: Vec<u32>,
    used_now: usize,
    step: u32,
    pub(super) addresses: AddressMap<u32>,
}

impl Ordinals {
    /// Starts a step; returns its stamp, never 0.
    pub(super) fn begin(&mut self) -> u32 {
        self.addresses.begin();
        self.step += 1;
        self.used_now = 0;
        self.step
    }

    /// The ordinal the address map holds for `labels`.
    pub(super) fn hit(&mut self, labels: &Labels) -> Option<usize> {
        let o = *self.addresses.get(labels)? as usize;
        self.mark(o);
        Some(o)
    }

    /// A miss: `key`'s ordinal, recorded for `labels`'s address.
    pub(super) fn add(&mut self, labels: &Labels, key: Labels) -> usize {
        let o = self.intern(key);
        self.addresses.insert(labels, o as u32);
        o
    }

    /// The ordinal of `key`, by content.
    pub(super) fn intern(&mut self, key: Labels) -> usize {
        let o = match self.index.get(&key) {
            Some(&o) => o as usize,
            None => {
                let o = self.keys.len();
                self.keys.push(key.clone());
                self.index.insert(key, o as u32);
                self.used.push(0);
                o
            }
        };
        self.mark(o);
        o
    }

    fn mark(&mut self, o: usize) {
        if self.used[o] != self.step {
            self.used[o] = self.step;
            self.used_now += 1;
        }
    }

    /// Ends a step over `len` sets: the miss rule; then, when more than
    /// twice this step's ordinals are kept, only this step's are kept,
    /// renumbered in their old order, and every address entry is renumbered
    /// or removed. Returns whether it compacted.
    pub(super) fn end(&mut self, len: usize) -> bool {
        self.addresses.end(len);
        if self.keys.len() <= 2 * self.used_now {
            return false;
        }
        let mut remap = vec![NONE; self.keys.len()];
        let mut keys = Vec::with_capacity(self.used_now);
        for (o, k) in self.keys.iter().enumerate() {
            if self.used[o] == self.step {
                remap[o] = keys.len() as u32;
                keys.push(k.clone());
            }
        }
        self.index = keys.iter().cloned().zip(0..).collect();
        self.used = vec![self.step; keys.len()];
        self.keys = keys;
        self.addresses.retain(|o| {
            *o = remap[*o as usize];
            *o != NONE
        });
        true
    }
}
