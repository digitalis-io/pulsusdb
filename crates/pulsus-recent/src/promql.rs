//! Issue #917: the metric samples this server's own landing inserts
//! committed in the last [`WINDOW_MS`], per tenant and series id.
//!
//! A sample is held exactly as ClickHouse stores it: a float as its value
//! bits, a native histogram as its stored columns. A series' floats are
//! one compressed stream ([`FloatStream`]), which returns every value bit
//! for bit. Nothing else is held, so a series costs its samples and one map
//! slot.
//!
//! **What the store vouches for.** For a tenant, every sample this server
//! committed with a stamp from [`PromqlStore::complete_since`] onwards is
//! here. The bound is the latest of: the store's start plus [`FUTURE_MS`];
//! now less [`WINDOW_MS`]; one millisecond past a sample stamped more than
//! [`FUTURE_MS`] after it was received (not kept); one millisecond past the
//! newest sample of an insert whose outcome is unknown; and the end of a
//! minute dropped for the budget. A read reaching below the bound is
//! answered [`Gathered::Incomplete`] and goes to ClickHouse.

use std::collections::{HashMap, HashSet, VecDeque};
use std::mem::size_of;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use pulsus_model::{Fingerprint, HistogramColumns};

use crate::stream::FloatStream;

/// How far back the store holds samples (design D3).
pub const WINDOW_MS: i64 = 900_000;

/// How far past its receipt a sample may be stamped and still be held
/// (design §4). The store's start plus this is also the earliest stamp it
/// vouches for: a push received just before the start can land a sample up
/// to this far ahead of it.
pub const FUTURE_MS: i64 = 60_000;

/// How often the server drops what has left the window.
pub const EXPIRY_EVERY: Duration = Duration::from_secs(10);

/// The store's settings.
#[derive(Debug, Clone, Copy)]
pub struct StoreConfig {
    /// `PULSUS_RECENT_METRICS_BYTES`.
    pub budget_bytes: u64,
    /// When the store was built, wall-clock milliseconds.
    pub started_ms: i64,
}

/// One sample's value, as the landing row carries it.
#[derive(Debug, Clone, Copy)]
pub enum Value<'a> {
    /// A float sample's `f64::to_bits`.
    Float(u64),
    /// A native-histogram sample's stored columns.
    Hist(&'a HistogramColumns),
}

/// One committed (or uncertain) sample.
#[derive(Debug, Clone, Copy)]
pub struct Committed<'a> {
    pub tenant: &'a str,
    pub received_ms: i64,
    pub fingerprint: Fingerprint,
    /// The top 32 bits of `fingerprint`, its metric name's hash
    /// (`pulsus_model::series_name_prefix`), which the writer knows from
    /// the row's name.
    pub name_prefix: u32,
    pub unix_milli: i64,
    pub value: Value<'a>,
}

/// One selector's read: its series ids, ascending and all under
/// `name_prefix`, and its window `(lo, hi]`.
#[derive(Debug, Clone, Copy)]
pub struct Read<'a> {
    pub ids: &'a [Fingerprint],
    /// The selector's metric name prefix: the top 32 bits of every id.
    pub name_prefix: u32,
    pub lo: i64,
    pub hi: i64,
}

/// How a [`PromqlStore::gather`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gathered {
    /// Every sample of every read was visited.
    Done,
    /// The callback ended the call.
    Stopped,
    /// A read reaches below the tenant's bound; nothing was visited.
    Incomplete,
    /// `admit` refused the counts; nothing was copied.
    Declined,
}

/// What a gather would visit, counted before anything is copied: per read,
/// the floats and the histograms in its window, and the heap bytes of
/// those histograms' vectors once copied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatherCounts {
    pub floats: Vec<usize>,
    pub hists: Vec<usize>,
    pub hist_heap_bytes: u64,
    /// Per read: the requested ids held with at least one sample in its
    /// window.
    pub series: Vec<usize>,
    /// Per read: the ids held under its name prefix that it did not ask
    /// for (with no listing; see [`PromqlStore::gather_listed`]).
    pub unrequested: Vec<usize>,
    /// Per read with a listing: the ids held under its name prefix that the
    /// listing does not name.
    pub unlisted: Vec<usize>,
}

/// TEST SEAM (issue #917): every lookup the coverage walk of
/// [`PromqlStore::gather_listed`] makes in the store, under its lock.
#[doc(hidden)]
pub static COVERAGE_LOOKUPS: AtomicU64 = AtomicU64::new(0);

/// TEST SEAM (issue #917): the longest hold of the write lock by one chunk
/// of [`PromqlStore::expire`], in nanoseconds, over the process.
#[doc(hidden)]
pub static EXPIRE_HOLD_MAX_NS: AtomicU64 = AtomicU64::new(0);

/// A walk over listed series: calls its argument with each.
pub type Walk<'a> = dyn Fn(&mut dyn FnMut(Fingerprint)) + Sync + 'a;

/// Series a sweep of [`PromqlStore::expire`] handles per hold of the write
/// lock, released between chunks.
pub const EXPIRE_CHUNK: usize = 1_000;

/// How far past the window a series' oldest float may lie before the sweep
/// re-encodes the series without it.
pub const SLACK_MS: i64 = 300_000;

/// The store. One lock: a read holds it shared for its whole gather, a
/// commit, expiry or eviction holds it exclusively.
pub struct PromqlStore {
    cfg: StoreConfig,
    inner: RwLock<Inner>,
    evictions_total: AtomicU64,
    /// Issue #948: the newest stamp of every row given to [`Self::commit`]
    /// (held or refused for its stamp) or [`Self::uncertain`]; `i64::MIN`
    /// before the first.
    newest_ms: std::sync::atomic::AtomicI64,
    /// `pulsus_recent_commit_seconds`, in nanoseconds: each `commit` call,
    /// its wait for the lock included.
    commit_ns: crate::buckets::Buckets,
    /// Test only: write-lock holds taken by `expire`.
    #[cfg(test)]
    expire_holds: AtomicU64,
    /// Test only: walks of a name prefix's set for unrequested ids.
    #[cfg(test)]
    set_walks: AtomicU64,
}

#[derive(Default)]
struct Inner {
    tenants: HashMap<Arc<str>, TenantStore>,
    /// [`charge_of_store`], kept current by the delta of each re-charge.
    bytes: u64,
}

struct TenantStore {
    series: HashMap<Fingerprint, SeriesBuf>,
    complete_since_ms: i64,
    /// Per metric name prefix, the series held under it.
    by_prefix: HashMap<u32, HashSet<Fingerprint>>,
    /// The sets' own slots: `Σ set.capacity() × (size_of::<Fingerprint>()
    /// + 1)`, kept current as each set changes.
    prefix_sets_bytes: u64,
    /// This tenant's overhead plus every series' charge.
    bytes: u64,
}

/// A series' native histograms, `(unix_milli, columns)` ascending by stamp.
type Hists = VecDeque<(i64, Box<HistogramColumns>)>;

#[derive(Default)]
struct SeriesBuf {
    /// `(unix_milli, value bits)`, ascending.
    floats: FloatStream,
    /// `None` when the series holds no histogram.
    hists: Option<Box<Hists>>,
    /// The series' metric name prefix, its key in `by_prefix`.
    name_prefix: u32,
}

impl PromqlStore {
    pub fn new(cfg: StoreConfig) -> Self {
        PromqlStore {
            cfg,
            inner: RwLock::new(Inner::default()),
            evictions_total: AtomicU64::new(0),
            newest_ms: std::sync::atomic::AtomicI64::new(i64::MIN),
            commit_ns: crate::buckets::Buckets::new(&crate::buckets::COMMIT_SECONDS_BOUNDS_NS),
            #[cfg(test)]
            expire_holds: AtomicU64::new(0),
            #[cfg(test)]
            set_walks: AtomicU64::new(0),
        }
    }

    /// `pulsus_recent_commit_seconds`, in nanoseconds.
    pub fn commit_seconds(&self) -> &crate::buckets::Buckets {
        &self.commit_ns
    }

    /// Issue #948: the newest stamp of every row this store was given:
    /// committed, refused for its future stamp, or uncertain. `None`
    /// before the first.
    pub fn newest_ms(&self) -> Option<i64> {
        Some(self.newest_ms.load(Ordering::Acquire)).filter(|n| *n != i64::MIN)
    }

    fn note_newest(&self, rows: &[Committed<'_>]) {
        if let Some(n) = rows.iter().map(|r| r.unix_milli).max() {
            self.newest_ms.fetch_max(n, Ordering::AcqRel);
        }
    }

    /// Issue #948: the store's start bound: its start plus [`FUTURE_MS`].
    pub fn store_from_ms(&self) -> i64 {
        self.cfg.started_ms.saturating_add(FUTURE_MS)
    }

    /// Holds `rows`, which the landing table has committed. A row stamped
    /// more than [`FUTURE_MS`] after it was received is not held; its
    /// tenant's bound moves one millisecond past it. Past the budget, whole
    /// minutes are dropped, oldest first.
    pub fn commit(&self, rows: &[Committed<'_>]) {
        if rows.is_empty() {
            return;
        }
        self.note_newest(rows);
        let started = std::time::Instant::now();
        self.commit_locked(rows);
        self.commit_ns
            .observe(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
    }

    /// [`PromqlStore::commit`] once timed. A float is appended to its
    /// series' stream, which is rebuilt only for a float older than the
    /// newest it holds; floats are trimmed by the sweep alone. A
    /// histogram's series is first trimmed of histograms older than the
    /// row's receipt less the window.
    fn commit_locked(&self, rows: &[Committed<'_>]) {
        let mut guard = self.inner.write().expect("recent store lock");
        let inner = &mut *guard;
        let map_before = map_charge(&inner.tenants);
        for run in rows.chunk_by(|a, b| a.tenant == b.tenant) {
            let name = run[0].tenant;
            let fresh = !inner.tenants.contains_key(name);
            let tenant = tenant_mut(&mut inner.tenants, name);
            if fresh {
                let charge = tenant_charge(name, tenant);
                tenant.bytes = charge;
                inner.bytes += charge;
            }
            let overhead_before = tenant_charge(name, tenant);
            let mut series_delta: i64 = 0;
            for row in run {
                if row.unix_milli > row.received_ms.saturating_add(FUTURE_MS) {
                    tenant.complete_since_ms = tenant
                        .complete_since_ms
                        .max(row.unix_milli.saturating_add(1));
                    continue;
                }
                let buf = match tenant.series.entry(row.fingerprint) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(vacant) => {
                        let set = tenant.by_prefix.entry(row.name_prefix).or_default();
                        let cap = set.capacity();
                        set.insert(row.fingerprint);
                        tenant.prefix_sets_bytes =
                            tenant.prefix_sets_bytes + set_charge(set.capacity()) - set_charge(cap);
                        vacant.insert(SeriesBuf {
                            name_prefix: row.name_prefix,
                            ..SeriesBuf::default()
                        })
                    }
                };
                let before = series_charge(buf);
                match row.value {
                    Value::Float(bits) => {
                        let item = (row.unix_milli, bits);
                        if buf.floats.last().is_none_or(|last| last <= item) {
                            buf.floats.append(item.0, item.1);
                        } else {
                            let mut held: Vec<(i64, u64)> = buf.floats.iter().collect();
                            let at = held.partition_point(|e| *e <= item);
                            held.insert(at, item);
                            buf.floats.refill(&held);
                        }
                    }
                    Value::Hist(hist) => {
                        let hists = buf.hists.get_or_insert_with(Box::default);
                        let cutoff = row.received_ms.saturating_sub(WINDOW_MS);
                        while hists.front().is_some_and(|e| e.0 < cutoff) {
                            hists.pop_front();
                        }
                        let unix_milli = row.unix_milli;
                        let item = (unix_milli, Box::new(hist.clone()));
                        if hists.back().is_none_or(|last| last.0 <= unix_milli) {
                            hists.push_back(item);
                        } else {
                            let at = hists.partition_point(|e| e.0 <= unix_milli);
                            hists.insert(at, item);
                        }
                    }
                }
                series_delta += series_charge(buf) as i64 - before as i64;
            }
            let overhead_after = tenant_charge(name, tenant);
            let delta = series_delta + overhead_after as i64 - overhead_before as i64;
            tenant.bytes = add(tenant.bytes, delta);
            inner.bytes = add(inner.bytes, delta);
        }
        let map_after = map_charge(&inner.tenants);
        inner.bytes = add(inner.bytes, map_after as i64 - map_before as i64);
        if inner.bytes > self.cfg.budget_bytes {
            self.evict_for_budget(inner);
        }
    }

    /// Raises each tenant's bound past the newest of its `rows`, whose
    /// insert ended with an unknown outcome. Holds nothing.
    pub fn uncertain(&self, rows: &[Committed<'_>]) {
        if rows.is_empty() {
            return;
        }
        self.note_newest(rows);
        let mut guard = self.inner.write().expect("recent store lock");
        let inner = &mut *guard;
        let map_before = map_charge(&inner.tenants);
        for run in rows.chunk_by(|a, b| a.tenant == b.tenant) {
            let name = run[0].tenant;
            let newest = run.iter().map(|r| r.unix_milli).max().unwrap_or(i64::MIN);
            let fresh = !inner.tenants.contains_key(name);
            let tenant = tenant_mut(&mut inner.tenants, name);
            if fresh {
                let charge = tenant_charge(name, tenant);
                tenant.bytes = charge;
                inner.bytes += charge;
            }
            tenant.complete_since_ms = tenant.complete_since_ms.max(newest.saturating_add(1));
        }
        let map_after = map_charge(&inner.tenants);
        inner.bytes = add(inner.bytes, map_after as i64 - map_before as i64);
    }

    /// The sweep: drops the histograms stamped before `now_ms - WINDOW_MS`,
    /// empties a series whose newest float is before it, and re-encodes a
    /// series without its floats before it once its oldest float is more
    /// than [`SLACK_MS`] before it. It walks the series [`EXPIRE_CHUNK`] at
    /// a time and takes the write lock once per chunk, so no commit waits
    /// for a pass over the whole store. A buffer left under a quarter of its
    /// capacity is shrunk and an empty series dropped.
    /// After the last chunk: a series map left under a quarter is shrunk, a
    /// tenant with no series whose bound is no later than the cutoff is
    /// dropped (so dropping it never lowers its bound), and the tenant map
    /// is shrunk likewise. Correct between chunks: a gather holds the read
    /// lock across its bound check and its read, and every sample a chunk
    /// removes is older than `now_ms - WINDOW_MS`, below any bound a later
    /// gather computes.
    pub fn expire(&self, now_ms: i64) {
        let cutoff = now_ms.saturating_sub(WINDOW_MS);
        // The keys, read under the shared lock: commits wait for this copy
        // only, and gathers not at all.
        let keys: Vec<(Arc<str>, Fingerprint)> = {
            let guard = self.inner.read().expect("recent store lock");
            guard
                .tenants
                .iter()
                .flat_map(|(name, t)| t.series.keys().map(move |fp| (Arc::clone(name), *fp)))
                .collect()
        };
        let mut chunks = keys.chunks(EXPIRE_CHUNK).peekable();
        let mut scratch: Vec<(i64, u64)> = Vec::new();
        if chunks.peek().is_none() {
            let mut guard = self.inner.write().expect("recent store lock");
            self.note_expire_hold();
            finish_expiry(&mut guard, cutoff);
            return;
        }
        while let Some(chunk) = chunks.next() {
            let mut guard = self.inner.write().expect("recent store lock");
            let held = std::time::Instant::now();
            self.note_expire_hold();
            let inner = &mut *guard;
            let mut delta: i64 = 0;
            for run in chunk.chunk_by(|a, b| a.0 == b.0) {
                let name = &run[0].0;
                let Some(tenant) = inner.tenants.get_mut(name) else {
                    continue;
                };
                // A removal can leave a tombstone, which lowers the map's
                // capacity, so its slots are re-charged around the run.
                let overhead_before = tenant_charge(name, tenant);
                let mut tenant_delta: i64 = 0;
                for (_, fp) in run {
                    tenant_delta += sweep_series(tenant, fp, cutoff, &mut scratch);
                }
                tenant_delta += tenant_charge(name, tenant) as i64 - overhead_before as i64;
                tenant.bytes = add(tenant.bytes, tenant_delta);
                delta += tenant_delta;
            }
            inner.bytes = add(inner.bytes, delta);
            if chunks.peek().is_none() {
                finish_expiry(inner, cutoff);
            }
            EXPIRE_HOLD_MAX_NS.fetch_max(
                u64::try_from(held.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
    }

    #[cfg(test)]
    fn note_expire_hold(&self) {
        self.expire_holds.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(not(test))]
    fn note_expire_hold(&self) {}

    #[cfg(test)]
    fn note_set_walk(&self) {
        self.set_walks.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(not(test))]
    fn note_set_walk(&self) {}

    /// Until the store is within its budget: the tenants considered are the
    /// one holding more than half of the budget if there is one, else all;
    /// the oldest minute any of them holds is dropped from each of them, and
    /// each that lost a sample has its bound raised to that minute's end.
    fn evict_for_budget(&self, inner: &mut Inner) {
        let budget = self.cfg.budget_bytes;
        while inner.bytes > budget {
            let big: Option<Arc<str>> = inner
                .tenants
                .iter()
                .find(|(_, t)| t.bytes > budget / 2)
                .map(|(name, _)| Arc::clone(name));
            let oldest = |t: &TenantStore| {
                t.series
                    .values()
                    .filter_map(|s| {
                        let f = s.floats.first_t();
                        let h = s.hists.as_ref().and_then(|h| h.front()).map(|e| e.0);
                        match (f, h) {
                            (Some(a), Some(b)) => Some(a.min(b)),
                            (a, b) => a.or(b),
                        }
                    })
                    .min()
            };
            let mut targets: Vec<Arc<str>> = match &big {
                Some(name) if inner.tenants.get(name).and_then(oldest).is_some() => {
                    vec![Arc::clone(name)]
                }
                _ => inner.tenants.keys().cloned().collect(),
            };
            let Some(first) = targets
                .iter()
                .filter_map(|name| inner.tenants.get(name).and_then(oldest))
                .min()
            else {
                // Nothing left to drop: what remains is the maps' own slots.
                return;
            };
            let minute_end = first.div_euclid(60_000) * 60_000 + 60_000;
            let mut freed: u64 = 0;
            for name in targets.drain(..) {
                let Some(tenant) = inner.tenants.get_mut(&name) else {
                    continue;
                };
                let before = tenant.bytes;
                if drop_before(&name, tenant, minute_end, true) {
                    tenant.complete_since_ms = tenant.complete_since_ms.max(minute_end);
                }
                freed += before - tenant.bytes;
            }
            inner.bytes -= freed;
            self.evictions_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The earliest stamp the store vouches for, for `tenant` at `now_ms`:
    /// the latest of its start plus [`FUTURE_MS`], `now_ms - WINDOW_MS` and
    /// the tenant's own bound.
    pub fn complete_since(&self, tenant: &str, now_ms: i64) -> i64 {
        let guard = self.inner.read().expect("recent store lock");
        self.complete_since_locked(&guard, tenant, now_ms)
    }

    fn complete_since_locked(&self, inner: &Inner, tenant: &str, now_ms: i64) -> i64 {
        let own = inner
            .tenants
            .get(tenant)
            .map_or(i64::MIN, |t| t.complete_since_ms);
        self.cfg
            .started_ms
            .saturating_add(FUTURE_MS)
            .max(now_ms.saturating_sub(WINDOW_MS))
            .max(own)
    }

    /// Visits, under one shared lock, every sample of every read: per read
    /// and per id in order, its floats with `lo < t <= hi` in `(t, bits)`
    /// order, then its histograms in that window in `t` order. When any
    /// read's `lo` is below the tenant's bound, read under the same lock,
    /// nothing is visited. Before the samples, `unrequested` is called with
    /// each id held under a read's name prefix that the read did not ask
    /// for. `unrequested` or `f` returning `Break` ends the call.
    pub fn gather<A, U, F>(
        &self,
        tenant: &str,
        now_ms: i64,
        reads: &[Read<'_>],
        admit: A,
        unrequested: U,
        take: F,
    ) -> Gathered
    where
        A: FnOnce(&GatherCounts) -> bool,
        U: FnMut(usize, Fingerprint) -> ControlFlow<()>,
        F: FnMut(usize, Fingerprint, i64, Value<'_>) -> ControlFlow<()>,
    {
        self.gather_impl(tenant, now_ms, reads, None, admit, unrequested, take)
    }

    /// [`PromqlStore::gather`] with, per read, a walk over the series a
    /// label cache lists under its metric: instead of handing over the ids
    /// a read did not ask for, the store counts in
    /// [`GatherCounts::unlisted`] the held ids under its prefix the walk
    /// does not name. A lookup per listed series, under the lock: the
    /// coverage check of a server that reads its own memory.
    pub fn gather_listed<A, F>(
        &self,
        tenant: &str,
        now_ms: i64,
        reads: &[Read<'_>],
        listed: &[&Walk<'_>],
        admit: A,
        take: F,
    ) -> Gathered
    where
        A: FnOnce(&GatherCounts) -> bool,
        F: FnMut(usize, Fingerprint, i64, Value<'_>) -> ControlFlow<()>,
    {
        assert_eq!(listed.len(), reads.len(), "one walk per read");
        self.gather_impl(
            tenant,
            now_ms,
            reads,
            Some(listed),
            admit,
            |_, _| ControlFlow::Continue(()),
            take,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn gather_impl<A, U, F>(
        &self,
        tenant: &str,
        now_ms: i64,
        reads: &[Read<'_>],
        listed: Option<&[&Walk<'_>]>,
        admit: A,
        mut unrequested: U,
        mut take: F,
    ) -> Gathered
    where
        A: FnOnce(&GatherCounts) -> bool,
        U: FnMut(usize, Fingerprint) -> ControlFlow<()>,
        F: FnMut(usize, Fingerprint, i64, Value<'_>) -> ControlFlow<()>,
    {
        let guard = self.inner.read().expect("recent store lock");
        let bound = self.complete_since_locked(&guard, tenant, now_ms);
        if reads.iter().any(|r| r.lo < bound) {
            return Gathered::Incomplete;
        }
        let found = guard.tenants.get(tenant);
        let mut counts = GatherCounts {
            floats: vec![0; reads.len()],
            hists: vec![0; reads.len()],
            hist_heap_bytes: 0,
            series: vec![0; reads.len()],
            unrequested: vec![0; reads.len()],
            unlisted: vec![0; reads.len()],
        };
        if let Some(store) = found {
            for (i, read) in reads.iter().enumerate() {
                let mut held = 0;
                for id in read.ids {
                    let Some(series) = store.series.get(id) else {
                        continue;
                    };
                    held += 1;
                    let nf = series.floats.count_in(read.lo, read.hi);
                    counts.floats[i] += nf;
                    let mut nh = 0;
                    if let Some(hists) = series.hists.as_deref() {
                        let (first, end) = (
                            hists.partition_point(|e| e.0 <= read.lo),
                            hists.partition_point(|e| e.0 <= read.hi),
                        );
                        nh = end - first;
                        counts.hist_heap_bytes += hists
                            .range(first..end)
                            .map(|(_, h)| hist_heap(h))
                            .sum::<u64>();
                    }
                    counts.hists[i] += nh;
                    if nf > 0 || nh > 0 {
                        counts.series[i] += 1;
                    }
                }
                let in_prefix = store
                    .by_prefix
                    .get(&read.name_prefix)
                    .map_or(0, |set| set.len());
                match listed {
                    // Every held series of the prefix was asked for, or
                    // none is held: nothing to check.
                    Some(_) if in_prefix <= held => {}
                    // The held series the listing names, each found by one
                    // lookup; every other held series of the prefix is
                    // unlisted.
                    Some(walks) => {
                        let mut named = 0;
                        (walks[i])(&mut |fp| {
                            COVERAGE_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                            if store
                                .series
                                .get(&fp)
                                .is_some_and(|s| s.name_prefix == read.name_prefix)
                            {
                                named += 1;
                            }
                        });
                        counts.unlisted[i] = in_prefix.saturating_sub(named);
                    }
                    None => counts.unrequested[i] = in_prefix.saturating_sub(held),
                }
            }
        }
        if !admit(&counts) {
            return Gathered::Declined;
        }
        let Some(store) = found else {
            return Gathered::Done;
        };
        // 4: the held ids each read did not ask for; a read with none does
        // not walk its prefix's set.
        for (i, read) in reads.iter().enumerate() {
            if counts.unrequested[i] == 0 {
                continue;
            }
            let Some(set) = store.by_prefix.get(&read.name_prefix) else {
                continue;
            };
            self.note_set_walk();
            for id in set {
                if read.ids.binary_search(id).is_err() && unrequested(i, *id).is_break() {
                    return Gathered::Stopped;
                }
            }
        }
        for (i, read) in reads.iter().enumerate() {
            for id in read.ids {
                let Some(series) = store.series.get(id) else {
                    continue;
                };
                for (ts, bits) in series.floats.iter_after(read.lo) {
                    if ts > read.hi {
                        break;
                    }
                    if take(i, *id, ts, Value::Float(bits)).is_break() {
                        return Gathered::Stopped;
                    }
                }
                let Some(hists) = series.hists.as_deref() else {
                    continue;
                };
                let from = hists.partition_point(|e| e.0 <= read.lo);
                for (ts, hist) in hists.range(from..) {
                    if *ts > read.hi {
                        break;
                    }
                    if take(i, *id, *ts, Value::Hist(hist)).is_break() {
                        return Gathered::Stopped;
                    }
                }
            }
        }
        Gathered::Done
    }

    /// What the store holds, by §5.4 of the plan: every allocation it keeps.
    pub fn bytes(&self) -> u64 {
        self.inner.read().expect("recent store lock").bytes
    }

    /// TEST SEAM: what the store holds, counted again from scratch, which
    /// [`PromqlStore::bytes`] keeps by deltas. Every allocation is measured
    /// here on its own, not through the charge functions the running count
    /// uses: map and set slots from their capacities, a float buffer by
    /// asking the allocator for its block, histograms from their vectors.
    #[doc(hidden)]
    pub fn recount_bytes(&self) -> u64 {
        let g = self.inner.read().expect("recent store lock");
        let slots = |capacity: usize, entry: usize| capacity as u64 * (entry as u64 + 1);
        let mut total = slots(g.tenants.capacity(), size_of::<(Arc<str>, TenantStore)>());
        for (name, store) in &g.tenants {
            total += slots(
                store.series.capacity(),
                size_of::<(Fingerprint, SeriesBuf)>(),
            ) + slots(
                store.by_prefix.capacity(),
                size_of::<(u32, HashSet<Fingerprint>)>(),
            ) + store
                .by_prefix
                .values()
                .map(|set| slots(set.capacity(), size_of::<Fingerprint>()))
                .sum::<u64>()
                + size_of::<TenantStore>() as u64
                + name.len() as u64
                + 64;
            for sb in store.series.values() {
                if sb.floats.capacity() > 0 {
                    // SAFETY: the address of a live `malloc` block.
                    let usable = unsafe {
                        libc::malloc_usable_size(sb.floats.buffer_ptr() as *mut libc::c_void)
                    };
                    // The allocator's own header beside the block.
                    total += usable as u64 + 8;
                }
                let Some(hists) = sb.hists.as_deref() else {
                    continue;
                };
                total += (size_of::<VecDeque<(i64, Box<HistogramColumns>)>>()
                    + hists.capacity() * size_of::<(i64, Box<HistogramColumns>)>())
                    as u64;
                for (_, hist) in hists {
                    total += size_of::<HistogramColumns>() as u64
                        + (hist.pos_span_offsets.capacity() * 4
                            + hist.pos_span_lengths.capacity() * 4
                            + hist.pos_bucket_deltas.capacity() * 8
                            + hist.neg_span_offsets.capacity() * 4
                            + hist.neg_span_lengths.capacity() * 4
                            + hist.neg_bucket_deltas.capacity() * 8
                            + hist.custom_values.capacity() * 8) as u64;
                }
            }
        }
        total
    }

    /// The series held, over every tenant.
    pub fn series(&self) -> u64 {
        let guard = self.inner.read().expect("recent store lock");
        guard.tenants.values().map(|t| t.series.len() as u64).sum()
    }

    /// Times a minute was dropped for the budget.
    pub fn evictions_total(&self) -> u64 {
        self.evictions_total.load(Ordering::Relaxed)
    }
}

/// Test only: a series' floats as the tests read them.
#[cfg(test)]
struct FloatsView {
    samples: Vec<(i64, u64)>,
    inline: bool,
    capacity: usize,
    hists: usize,
}

#[cfg(test)]
impl SeriesBuf {
    fn floats_view(&self) -> FloatsView {
        FloatsView {
            samples: self.floats.iter().collect(),
            inline: self.floats.is_inline(),
            capacity: self.floats.capacity(),
            hists: self.hists.as_ref().map_or(0, |h| h.len()),
        }
    }
}

/// `x + delta`, `delta` signed; the count never goes below zero by
/// construction (it holds every charge a delta takes back).
fn add(x: u64, delta: i64) -> u64 {
    (x as i64 + delta) as u64
}

/// The tenant `name`, made empty with no bound when it is not there.
fn tenant_mut<'a>(
    tenants: &'a mut HashMap<Arc<str>, TenantStore>,
    name: &str,
) -> &'a mut TenantStore {
    if !tenants.contains_key(name) {
        tenants.insert(
            Arc::from(name),
            TenantStore {
                series: HashMap::new(),
                complete_since_ms: i64::MIN,
                by_prefix: HashMap::new(),
                prefix_sets_bytes: 0,
                bytes: 0,
            },
        );
    }
    tenants.get_mut(name).expect("just inserted")
}

/// The tenant map's own slots, occupied or not.
fn map_charge(tenants: &HashMap<Arc<str>, TenantStore>) -> u64 {
    tenants.capacity() as u64 * (size_of::<(Arc<str>, TenantStore)>() as u64 + 1)
}

/// A tenant's own allocations beside its series: its maps' slots and
/// control bytes, the prefix sets' slots, its struct, its name.
fn tenant_charge(name: &str, t: &TenantStore) -> u64 {
    t.series.capacity() as u64 * (size_of::<(Fingerprint, SeriesBuf)>() as u64 + 1)
        + t.by_prefix.capacity() as u64 * (size_of::<(u32, HashSet<Fingerprint>)>() as u64 + 1)
        + t.prefix_sets_bytes
        + size_of::<TenantStore>() as u64
        + name.len() as u64
        + 64
}

/// A series' allocations: its float stream's block, and with histograms
/// their deque's box and slots and each histogram's box and vectors.
fn series_charge(s: &SeriesBuf) -> u64 {
    s.floats.block()
        + s.hists.as_deref().map_or(0, |h| {
            (size_of::<Hists>() + h.capacity() * size_of::<(i64, Box<HistogramColumns>)>()) as u64
                + h.iter().map(|(_, x)| hist_charge(x)).sum::<u64>()
        })
}

/// The heap bytes of a histogram's vectors once copied (a copy's capacity
/// is its length).
fn hist_heap(hist: &HistogramColumns) -> u64 {
    (hist.pos_span_offsets.len() * size_of::<i32>()
        + hist.pos_span_lengths.len() * size_of::<u32>()
        + hist.pos_bucket_deltas.len() * size_of::<i64>()
        + hist.neg_span_offsets.len() * size_of::<i32>()
        + hist.neg_span_lengths.len() * size_of::<u32>()
        + hist.neg_bucket_deltas.len() * size_of::<i64>()
        + hist.custom_values.len() * size_of::<f64>()) as u64
}

fn hist_charge(hist: &HistogramColumns) -> u64 {
    (size_of::<HistogramColumns>()
        + hist.pos_span_offsets.capacity() * size_of::<i32>()
        + hist.pos_span_lengths.capacity() * size_of::<u32>()
        + hist.pos_bucket_deltas.capacity() * size_of::<i64>()
        + hist.neg_span_offsets.capacity() * size_of::<i32>()
        + hist.neg_span_lengths.capacity() * size_of::<u32>()
        + hist.neg_bucket_deltas.capacity() * size_of::<i64>()
        + hist.custom_values.capacity() * size_of::<f64>()) as u64
}

/// One series of the sweep, by `cutoff`: drops older histograms;
/// empties the floats when the newest is older, re-encodes them from the
/// cutoff when the oldest is more than [`SLACK_MS`] older; removes the
/// series when nothing is left. Shrinks a buffer left under a quarter of
/// its capacity. The change in the tenant's bytes.
fn sweep_series(
    tenant: &mut TenantStore,
    fp: &Fingerprint,
    cutoff: i64,
    scratch: &mut Vec<(i64, u64)>,
) -> i64 {
    let Some(series) = tenant.series.get_mut(fp) else {
        return 0;
    };
    let before = series_charge(series) as i64;
    if let Some(hists) = series.hists.as_deref_mut() {
        while hists.front().is_some_and(|e| e.0 < cutoff) {
            hists.pop_front();
        }
        if hists.is_empty() {
            series.hists = None;
        } else if hists.len() < hists.capacity() / 4 {
            hists.shrink_to_fit();
        }
    }
    if series.floats.last().is_some_and(|l| l.0 < cutoff) {
        series.floats = FloatStream::default();
    } else if series
        .floats
        .first_t()
        .is_some_and(|f| f < cutoff.saturating_sub(SLACK_MS))
    {
        series.floats.trim_before(cutoff, scratch);
        series.floats.shrink_when_sparse();
    }
    if series.floats.is_empty() && series.hists.is_none() {
        let prefix = series.name_prefix;
        tenant.series.remove(fp);
        forget_prefix(
            &mut tenant.by_prefix,
            &mut tenant.prefix_sets_bytes,
            prefix,
            *fp,
        );
        return -before;
    }
    series_charge(series) as i64 - before
}

/// One prefix set's slots, by capacity.
fn set_charge(capacity: usize) -> u64 {
    capacity as u64 * (size_of::<Fingerprint>() as u64 + 1)
}

/// The series `fp` of `prefix` is gone; an emptied set is dropped.
fn forget_prefix(
    by_prefix: &mut HashMap<u32, HashSet<Fingerprint>>,
    sets_bytes: &mut u64,
    prefix: u32,
    fp: Fingerprint,
) {
    if let std::collections::hash_map::Entry::Occupied(mut occupied) = by_prefix.entry(prefix) {
        // A removal can leave a tombstone, which lowers the set's capacity.
        let cap = occupied.get().capacity();
        occupied.get_mut().remove(&fp);
        *sets_bytes = *sets_bytes + set_charge(occupied.get().capacity()) - set_charge(cap);
        if occupied.get().is_empty() {
            *sets_bytes -= set_charge(occupied.get().capacity());
            occupied.remove();
        }
    }
}

/// Shrinks a tenant's maps, and its prefix sets, left under a quarter of
/// their capacity.
fn shrink_maps(store: &mut TenantStore) {
    if store.series.len() < store.series.capacity() / 4 {
        store.series.shrink_to_fit();
    }
    for set in store.by_prefix.values_mut() {
        if set.len() < set.capacity() / 4 {
            let cap = set.capacity();
            set.shrink_to_fit();
            store.prefix_sets_bytes =
                store.prefix_sets_bytes + set_charge(set.capacity()) - set_charge(cap);
        }
    }
    if store.by_prefix.len() < store.by_prefix.capacity() / 4 {
        store.by_prefix.shrink_to_fit();
    }
}

/// The sweep's last step, under its last hold: shrinks series maps left
/// under a quarter of their capacity, drops tenants with no series whose
/// bound is no later than `cutoff`, shrinks the tenant map likewise.
fn finish_expiry(inner: &mut Inner, cutoff: i64) {
    let map_before = map_charge(&inner.tenants);
    let mut delta: i64 = 0;
    for (name, store) in inner.tenants.iter_mut() {
        if store.series.len() < store.series.capacity() / 4
            || store.by_prefix.len() < store.by_prefix.capacity() / 4
            || store
                .by_prefix
                .values()
                .any(|set| set.len() < set.capacity() / 4)
        {
            let before = tenant_charge(name, store);
            shrink_maps(store);
            let d = tenant_charge(name, store) as i64 - before as i64;
            store.bytes = add(store.bytes, d);
            delta += d;
        }
    }
    let mut dropped: u64 = 0;
    inner.tenants.retain(|_, t| {
        let keep = !t.series.is_empty() || t.complete_since_ms > cutoff;
        if !keep {
            dropped += t.bytes;
        }
        keep
    });
    inner.bytes = add(inner.bytes, delta) - dropped;
    if inner.tenants.len() < inner.tenants.capacity() / 4 {
        inner.tenants.shrink_to_fit();
    }
    let map_after = map_charge(&inner.tenants);
    inner.bytes = add(inner.bytes, map_after as i64 - map_before as i64);
}

/// Drops `tenant`'s samples stamped before `before`, its series left
/// empty, and shrinks what is left at under a quarter of its capacity —
/// or, with `fit`, every buffer that lost a sample, so an eviction always
/// frees what it dropped. Keeps `tenant.bytes` current. Whether a sample
/// was dropped.
fn drop_before(name: &str, tenant: &mut TenantStore, before: i64, fit: bool) -> bool {
    let overhead_before = tenant_charge(name, tenant);
    let mut delta: i64 = 0;
    let mut lost = false;
    let mut emptied: u64 = 0;
    let mut scratch: Vec<(i64, u64)> = Vec::new();
    let by_prefix = &mut tenant.by_prefix;
    let sets_bytes = &mut tenant.prefix_sets_bytes;
    tenant.series.retain(|fp, series| {
        let charge = series_charge(series);
        let f_lost = series.floats.first_t().is_some_and(|f| f < before);
        if f_lost {
            series.floats.trim_before(before, &mut scratch);
        }
        if fit && f_lost {
            series.floats.shrink_to_fit();
        } else {
            series.floats.shrink_when_sparse();
        }
        let mut h_lost = false;
        if let Some(hists) = series.hists.as_deref_mut() {
            let h0 = hists.len();
            while hists.front().is_some_and(|e| e.0 < before) {
                hists.pop_front();
            }
            h_lost = hists.len() < h0;
            if hists.is_empty() {
                series.hists = None;
            } else if (fit && h_lost) || hists.len() < hists.capacity() / 4 {
                hists.shrink_to_fit();
            }
        }
        lost |= f_lost || h_lost;
        if series.floats.is_empty() && series.hists.is_none() {
            emptied += charge;
            forget_prefix(by_prefix, sets_bytes, series.name_prefix, *fp);
            return false;
        }
        delta += series_charge(series) as i64 - charge as i64;
        true
    });
    shrink_maps(tenant);
    let overhead_after = tenant_charge(name, tenant);
    tenant.bytes = add(
        tenant.bytes,
        delta - emptied as i64 + overhead_after as i64 - overhead_before as i64,
    );
    lost
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    const MIN: i64 = 60_000;

    fn fp(n: u128) -> Fingerprint {
        Fingerprint::from_raw(n)
    }

    fn float(tenant: &str, id: u128, unix_milli: i64, value: f64) -> Committed<'_> {
        Committed {
            tenant,
            received_ms: unix_milli,
            fingerprint: fp(id),
            name_prefix: 0,
            unix_milli,
            value: Value::Float(value.to_bits()),
        }
    }

    /// **P1** (issue #948): the newest stamp counts every source: a
    /// committed row, a row refused for its future stamp, and an uncertain
    /// row.
    #[test]
    fn p1_newest_counts_every_source() {
        let s0: i64 = 1_700_000_000_000;
        // (i) a commit at s − 10 min.
        let a = store(1 << 20);
        a.commit(&[float("t", 1, s0 - 10 * MIN, 1.0)]);
        assert_eq!(a.newest_ms(), Some(s0 - 10 * MIN), "(i) committed");
        // (ii) only a row refused for its stamp, s + 2 h, received at s.
        let bounded = store(1 << 20);
        let mut refused = float("t", 1, s0 + 120 * MIN, 1.0);
        refused.received_ms = s0;
        bounded.commit(&[refused]);
        assert_eq!(bounded.newest_ms(), Some(s0 + 120 * MIN), "(ii) refused");
        // (iii) only an uncertain row at s − 1 min.
        let c = store(1 << 20);
        c.uncertain(&[float("t", 1, s0 - MIN, 1.0)]);
        assert_eq!(c.newest_ms(), Some(s0 - MIN), "(iii) uncertain");
        assert_eq!(store(1 << 20).newest_ms(), None, "nothing given");
        assert_eq!(
            store(1 << 20).store_from_ms(),
            FUTURE_MS,
            "start plus FUTURE_MS"
        );
    }

    fn store(budget_bytes: u64) -> PromqlStore {
        PromqlStore::new(StoreConfig {
            budget_bytes,
            started_ms: 0,
        })
    }

    fn hist(count: u64) -> HistogramColumns {
        HistogramColumns {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count,
            sum: 5.0,
            pos_span_offsets: vec![0],
            pos_span_lengths: vec![3],
            pos_bucket_deltas: vec![1, 1, -1],
            neg_span_offsets: vec![],
            neg_span_lengths: vec![],
            neg_bucket_deltas: vec![],
            custom_values: vec![],
            counter_reset_hint: 0,
        }
    }

    /// Every sample one gather visits, as `(read, id, t, value)`, a
    /// histogram by its count.
    fn visit(
        store: &PromqlStore,
        tenant: &str,
        now: i64,
        reads: &[Read<'_>],
    ) -> Vec<(usize, Fingerprint, i64, String)> {
        let mut out = Vec::new();
        let gathered = store.gather(
            tenant,
            now,
            reads,
            |_| true,
            |_, _| ControlFlow::Continue(()),
            |i, id, unix_milli, value| {
                let value = match value {
                    Value::Float(bits) => format!("f{:016x}", bits),
                    Value::Hist(h) => format!("h{}", h.count),
                };
                out.push((i, id, unix_milli, value));
                ControlFlow::Continue(())
            },
        );
        assert_eq!(gathered, Gathered::Done);
        out
    }

    fn f(v: f64) -> String {
        format!("f{:016x}", v.to_bits())
    }

    /// Everything the store holds, counted again from scratch by §5.4.
    fn recount(s: &PromqlStore) -> u64 {
        s.recount_bytes()
    }

    /// **U1**: commits out of order read back in `(t, bits)` order, a
    /// float before the same stamp's histogram, and the window is `(lo, hi]`.
    #[test]
    fn out_of_order_commits_read_back_in_order_over_an_open_closed_window() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        let columns = hist(9);
        held.commit(&[float("t", 1, base + 30_000, 5.0)]);
        held.commit(&[float("t", 1, base, 2.0), float("t", 1, base + 30_000, 1.0)]);
        held.commit(&[float("t", 1, base + 15_000, 3.0)]);
        held.commit(&[Committed {
            tenant: "t",
            received_ms: base,
            fingerprint: fp(1),
            name_prefix: 0,
            unix_milli: base + 20_000,
            value: Value::Hist(&columns),
        }]);
        held.commit(&[float("t", 2, base + 10_000, 7.0)]);
        let now = base + 2 * MIN;
        let ids = [fp(1), fp(2)];
        let got = visit(
            &held,
            "t",
            now,
            &[Read {
                ids: &ids,
                lo: base,
                hi: base + 30_000,
                name_prefix: 0,
            }],
        );
        assert_eq!(
            got,
            vec![
                (0, fp(1), base + 15_000, f(3.0)),
                (0, fp(1), base + 30_000, f(1.0)),
                (0, fp(1), base + 30_000, f(5.0)),
                (0, fp(1), base + 20_000, "h9".to_string()),
                (0, fp(2), base + 10_000, f(7.0)),
            ],
            "the sample at lo is out, the two at hi are in, in value-bits order"
        );
        let only_two = [fp(2)];
        let got = visit(
            &held,
            "t",
            now,
            &[
                Read {
                    ids: &only_two,
                    lo: base + 10_000,
                    hi: base + 20_000,
                    name_prefix: 0,
                },
                Read {
                    ids: &only_two,
                    lo: base + 9_999,
                    hi: base + 10_000,
                    name_prefix: 0,
                },
            ],
        );
        assert_eq!(got, vec![(1, fp(2), base + 10_000, f(7.0))]);
    }

    /// **U2**: expiry drops what is older than the window, and the bound
    /// never falls below `now - W`.
    #[test]
    fn expiry_drops_what_left_the_window() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        held.commit(&[
            float("t", 1, base, 1.0),
            float("t", 1, base + MIN, 2.0),
            float("t", 2, base, 3.0),
        ]);
        assert_eq!(held.series(), 2);
        let now = base + WINDOW_MS + 1;
        held.expire(now);
        assert_eq!(held.series(), 1, "series 2 held nothing in the window");
        assert!(held.complete_since("t", now) >= now - WINDOW_MS);
        let ids = [fp(1), fp(2)];
        assert_eq!(
            visit(
                &held,
                "t",
                now,
                &[Read {
                    ids: &ids,
                    lo: now - WINDOW_MS,
                    hi: now,
                    name_prefix: 0
                }]
            ),
            vec![(0, fp(1), base + MIN, f(2.0))]
        );
        assert_eq!(held.bytes(), recount(&held));
    }

    /// **U3**: a sample stamped more than 60 s after it was received is
    /// not held and raises the bound past it; 60 s exactly is held.
    #[test]
    fn a_sample_too_far_ahead_is_not_held_and_raises_the_bound() {
        let held = store(1 << 30);
        let received = 100 * MIN;
        held.commit(&[Committed {
            tenant: "t",
            received_ms: received,
            fingerprint: fp(1),
            name_prefix: 0,
            unix_milli: received + 60_000,
            value: Value::Float(1.0f64.to_bits()),
        }]);
        assert_eq!(held.series(), 1, "60 s ahead is held");
        let floor = held.complete_since("t", received);
        assert!(floor < received, "nothing raised the bound yet: {floor}");
        held.commit(&[Committed {
            tenant: "t",
            received_ms: received,
            fingerprint: fp(2),
            name_prefix: 0,
            unix_milli: received + 60_001,
            value: Value::Float(1.0f64.to_bits()),
        }]);
        assert_eq!(held.series(), 1, "60.001 s ahead is not held");
        assert_eq!(held.complete_since("t", received), received + 60_002);
    }

    /// **U4**: an uncertain insert raises only its own tenants' bounds.
    #[test]
    fn an_uncertain_insert_raises_only_its_tenants() {
        let held = store(1 << 30);
        let now = 100 * MIN;
        let before_u = held.complete_since("u", now);
        held.uncertain(&[
            float("t", 1, now - 30_000, 1.0),
            float("t", 1, now - 20_000, 1.0),
            float("v", 3, now - 40_000, 1.0),
        ]);
        assert_eq!(held.complete_since("t", now), now - 20_000 + 1);
        assert_eq!(held.complete_since("v", now), now - 40_000 + 1);
        assert_eq!(held.complete_since("u", now), before_u);
        assert_eq!(held.series(), 0, "an uncertain insert holds nothing");
    }

    /// One minute of one series: 20 floats, 3 s apart, from `start`,
    /// valued `j / 10`.
    fn minute(tenant: &str, id: u128, start: i64) -> Vec<Committed<'_>> {
        (0..20)
            .map(|j| float(tenant, id, start + j * 3_000, j as f64 / 10.0))
            .collect()
    }

    /// One minute of `x`'s eight series (ids 1–8).
    fn x_minute(start: i64) -> Vec<Committed<'static>> {
        (1..=8u128).flat_map(|id| minute("x", id, start)).collect()
    }

    /// **U5**: past the budget the oldest minute is dropped, its end
    /// becomes the bound, and a tenant holding more than half loses its own
    /// minute first.
    #[test]
    fn past_the_budget_the_oldest_minute_goes() {
        let base = 100 * MIN;
        let three: Vec<Committed<'_>> = (0..3)
            .flat_map(|k| minute("t", 1, base + k * MIN))
            .collect();
        // The budget: what three minutes cost. The allocator may hand out up to
        // 16 bytes more than asked for a series' block, by what else ran.
        let probe = store(1 << 30);
        probe.commit(&three);
        let budget = probe.bytes() + 16;
        let held = store(budget);
        held.commit(&three);
        assert_eq!(held.evictions_total(), 0, "three minutes fit");
        held.commit(&minute("t", 1, base + 3 * MIN));
        assert_eq!(held.evictions_total(), 1, "a fourth minute drops one");
        assert!(held.bytes() <= budget, "{} > {budget}", held.bytes());
        let now = base + 4 * MIN;
        assert_eq!(held.complete_since("t", now), base + MIN);
        let ids = [fp(1)];
        let left = visit(
            &held,
            "t",
            now,
            &[Read {
                ids: &ids,
                lo: base + MIN,
                hi: now,
                name_prefix: 0,
            }],
        );
        assert_eq!(
            left.len(),
            59,
            "minutes 2, 3 and 4 remain; the read opens after the first"
        );
        assert_eq!(left[0].2, base + MIN + 3_000);
        assert_eq!(held.bytes(), recount(&held));

        // Tenants: x holds most of the store, y a little.
        let x_three: Vec<Committed<'_>> = (0..3).flat_map(|k| x_minute(base + k * MIN)).collect();
        let y_rows = vec![float("y", 9, base, 1.0), float("y", 9, base + MIN, 2.0)];
        let probe = store(1 << 30);
        probe.commit(&x_three);
        probe.commit(&y_rows);
        let budget = probe.bytes() + 9 * 16;
        // What the store would hold with x's fourth minute and no budget:
        // x is past half the budget and holds at least 70 % of it all.
        let over = store(1 << 30);
        over.commit(&x_three);
        over.commit(&y_rows);
        over.commit(&x_minute(base + 3 * MIN));
        {
            let inner = over.inner.read().expect("lock");
            let x_bytes = inner.tenants.get("x").expect("x").bytes;
            assert!(
                x_bytes > budget / 2,
                "x past half the budget: {x_bytes} of {budget}"
            );
            assert!(
                x_bytes * 10 >= inner.bytes * 7,
                "x holds at least 70 %: {x_bytes} of {}",
                inner.bytes
            );
        }
        let held = store(budget);
        held.commit(&x_three);
        held.commit(&y_rows);
        held.commit(&x_minute(base + 3 * MIN));
        assert_eq!(held.evictions_total(), 1);
        assert_eq!(
            held.complete_since("x", now),
            base + MIN,
            "x lost its minute"
        );
        assert!(held.complete_since("y", now) < base, "y lost nothing");
        let y_ids = [fp(9)];
        assert_eq!(
            visit(
                &held,
                "y",
                now,
                &[Read {
                    ids: &y_ids,
                    lo: base - 1,
                    hi: now,
                    name_prefix: 0
                }]
            )
            .len(),
            2,
            "y keeps its rows"
        );
        assert_eq!(held.bytes(), recount(&held));
    }

    /// **U6**: after any sequence of operations, the running count is a
    /// recount over everything held.
    #[test]
    fn the_running_count_is_a_recount() {
        let base = 100 * MIN;
        let held = store(4_000);
        let columns = hist(3);
        for k in 0..30i64 {
            let mut rows = Vec::new();
            for id in 0..(1 + k % 7) as u128 {
                let tenant = ["a", "b", "c"][(id % 3) as usize];
                rows.push(float(tenant, id, base + k * 10_000, k as f64));
                if k % 5 == 0 {
                    rows.push(Committed {
                        tenant,
                        received_ms: base + k * 10_000,
                        fingerprint: fp(id + 100),
                        name_prefix: 0,
                        unix_milli: base + k * 10_000 - 7,
                        value: Value::Hist(&columns),
                    });
                }
            }
            held.commit(&rows);
            assert_eq!(held.bytes(), recount(&held), "after commit {k}");
            if k % 4 == 3 {
                held.uncertain(&rows[..1]);
                held.expire(base + k * 10_000 + WINDOW_MS - 120_000);
                assert_eq!(held.bytes(), recount(&held), "after expiry {k}");
            }
        }
        assert!(held.series() > 0);
        assert!(held.evictions_total() > 0, "the budget was reached");
        held.expire(base + 10 * WINDOW_MS);
        assert_eq!(held.series(), 0);
        assert_eq!(held.bytes(), recount(&held), "after everything expired");
    }

    /// The gather checks the bound and reads under one lock: a read below
    /// it visits nothing.
    #[test]
    fn a_read_below_the_bound_is_incomplete() {
        let held = store(1 << 30);
        let now = 100 * MIN;
        held.commit(&[float("t", 1, now - 10_000, 1.0)]);
        held.uncertain(&[float("t", 1, now - 5_000, 1.0)]);
        let ids = [fp(1)];
        let mut visited = 0;
        let gathered = held.gather(
            "t",
            now,
            &[Read {
                ids: &ids,
                lo: now - 15_000,
                hi: now,
                name_prefix: 0,
            }],
            |_| true,
            |_, _| ControlFlow::Continue(()),
            |_, _, _, _| {
                visited += 1;
                ControlFlow::Continue(())
            },
        );
        assert_eq!(gathered, Gathered::Incomplete);
        assert_eq!(visited, 0);
    }

    /// **U2 (chunks)**: the sweep walks 25,000 series in 25 holds of the
    /// write lock; a commit trims nothing, and the sweep drops a series'
    /// floats older than the window once its oldest is past the slack.
    #[test]
    fn the_sweep_runs_in_chunks_and_a_commit_trims_its_own_series() {
        let filled = store(1 << 30);
        let base = 100 * MIN;
        let rows: Vec<Committed<'_>> = (0..25_000u128)
            .map(|id| float("t", id, base, 1.0))
            .collect();
        filled.commit(&rows);
        assert_eq!(filled.series(), 25_000);
        filled.expire_holds.store(0, Ordering::Relaxed);
        filled.expire(base + WINDOW_MS + 1);
        assert_eq!(filled.series(), 0);
        assert_eq!(
            filled.expire_holds.load(Ordering::Relaxed),
            25,
            "1,000 series a hold"
        );
        assert_eq!(filled.bytes(), recount(&filled));

        let recent = store(1 << 30);
        recent.commit(&[float("t", 1, base, 1.0), float("t", 1, base + MIN, 2.0)]);
        let later = base + WINDOW_MS + 30_000;
        recent.commit(&[float("t", 1, later, 3.0)]);
        let held = |s: &PromqlStore| -> Vec<i64> {
            view(s, "t", fp(1))
                .expect("held")
                .samples
                .iter()
                .map(|e| e.0)
                .collect()
        };
        assert_eq!(
            held(&recent),
            vec![base, base + MIN, later],
            "a commit trims nothing"
        );
        assert_eq!(recent.bytes(), recount(&recent));
        recent.expire(base + WINDOW_MS + SLACK_MS + 1);
        assert_eq!(
            held(&recent),
            vec![later],
            "the sweep drops what left the window"
        );
        assert_eq!(recent.bytes(), recount(&recent));
    }

    /// **U7**: `admit` sees the counts before anything is copied; refusing
    /// returns `Declined` and never calls `f`; the counts are the rows a
    /// full gather visits.
    #[test]
    fn admit_sees_the_counts_and_a_refusal_copies_nothing() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        let columns = hist(5);
        let mut rows: Vec<Committed<'_>> = (0..10)
            .flat_map(|k| (1..=3u128).map(move |id| float("t", id, base + k * 5_000, k as f64)))
            .collect();
        rows.push(Committed {
            tenant: "t",
            received_ms: base,
            fingerprint: fp(2),
            name_prefix: 0,
            unix_milli: base + 12_000,
            value: Value::Hist(&columns),
        });
        held.commit(&rows);
        let now = base + 2 * MIN;
        let of_first = [fp(1), fp(2)];
        let of_second = [fp(3), fp(9)];
        let reads = [
            Read {
                ids: &of_first,
                lo: base,
                hi: base + 20_000,
                name_prefix: 0,
            },
            Read {
                ids: &of_second,
                lo: base + 10_000,
                hi: base + 45_000,
                name_prefix: 0,
            },
        ];
        let mut called = 0;
        let gathered = held.gather(
            "t",
            now,
            &reads,
            |_| false,
            |_, _| ControlFlow::Continue(()),
            |_, _, _, _| {
                called += 1;
                ControlFlow::Continue(())
            },
        );
        assert_eq!(gathered, Gathered::Declined);
        assert_eq!(called, 0);

        let mut counted = GatherCounts::default();
        let mut seen = [[0usize; 2]; 2];
        let gathered = held.gather(
            "t",
            now,
            &reads,
            |c| {
                counted = c.clone();
                true
            },
            |_, _| ControlFlow::Continue(()),
            |i, _, _, v| {
                seen[i][usize::from(matches!(v, Value::Hist(_)))] += 1;
                ControlFlow::Continue(())
            },
        );
        assert_eq!(gathered, Gathered::Done);
        assert_eq!(counted.floats, vec![seen[0][0], seen[1][0]]);
        assert_eq!(counted.hists, vec![seen[0][1], seen[1][1]]);
        assert_eq!(
            counted.floats,
            vec![8, 7],
            "(base, base+20 s] over two series; (10 s, 45 s] over one"
        );
        assert_eq!(counted.hists, vec![1, 0]);
        assert_eq!(
            counted.hist_heap_bytes,
            (4 + 4 + 3 * 8) as u64,
            "one span offset, one length, three deltas"
        );
    }

    /// **U8**: a series map of 1,000 entries emptied by expiry is shrunk,
    /// and the store's bytes fall with it.
    #[test]
    fn an_emptied_series_map_is_shrunk() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        let mut rows: Vec<Committed<'_>> =
            (0..1_000u128).map(|id| float("t", id, base, 1.0)).collect();
        rows.push(float("t", 5_000, base + WINDOW_MS, 1.0));
        held.commit(&rows);
        let (cap_before, bytes_before) = {
            let g = held.inner.read().expect("lock");
            (g.tenants["t"].series.capacity(), g.bytes)
        };
        held.expire(base + WINDOW_MS + 1);
        assert_eq!(held.series(), 1);
        let cap_after = held.inner.read().expect("lock").tenants["t"]
            .series
            .capacity();
        assert!(cap_after < cap_before, "{cap_after} not below {cap_before}");
        // The capacity a map holding one entry has once shrunk: removing
        // entries alone can lower the reported capacity, but not to this.
        let mut one: HashMap<Fingerprint, SeriesBuf> = HashMap::new();
        one.insert(fp(5_000), SeriesBuf::default());
        one.shrink_to_fit();
        assert_eq!(
            cap_after,
            one.capacity(),
            "shrunk to fit the one series left"
        );
        assert!(held.bytes() < bytes_before);
        assert_eq!(held.bytes(), recount(&held));
    }

    /// Each `commit` call is one `pulsus_recent_commit_seconds` observation.
    #[test]
    fn each_commit_is_one_timed_observation() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        held.commit(&[float("t", 1, base, 1.0)]);
        held.commit(&[float("t", 1, base + 1, 1.0), float("t", 2, base, 1.0)]);
        assert_eq!(held.commit_seconds().snapshot().count, 2);
    }

    fn pfp(prefix: u32, k: u128) -> Fingerprint {
        Fingerprint::from_raw((u128::from(prefix) << 96) | k)
    }

    fn named(id: Fingerprint, prefix: u32, unix_milli: i64) -> Committed<'static> {
        Committed {
            tenant: "t",
            received_ms: unix_milli,
            fingerprint: id,
            name_prefix: prefix,
            unix_milli,
            value: Value::Float(1.0f64.to_bits()),
        }
    }

    /// **U10**: a read's unrequested ids are the ids held under its name
    /// prefix it did not ask for, walked only when there are some; a
    /// series swept out leaves them.
    #[test]
    fn unrequested_ids_are_the_held_ids_a_read_did_not_ask_for() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        let (asked, other) = (7u32, 9u32);
        let (one, two, three, stranger) =
            (pfp(asked, 1), pfp(asked, 2), pfp(asked, 3), pfp(other, 1));
        held.commit(&[
            named(one, asked, base + 10 * MIN),
            named(two, asked, base),
            named(three, asked, base + 10 * MIN),
            named(stranger, other, base + 10 * MIN),
        ]);
        let run = |s: &PromqlStore, ids: &[Fingerprint], now: i64| {
            let mut counts = GatherCounts::default();
            let mut got: Vec<(usize, Fingerprint)> = Vec::new();
            let gathered = s.gather(
                "t",
                now,
                &[Read {
                    ids,
                    name_prefix: asked,
                    lo: now - MIN,
                    hi: now,
                }],
                |c| {
                    counts = c.clone();
                    true
                },
                |i, id| {
                    got.push((i, id));
                    ControlFlow::Continue(())
                },
                |_, _, _, _| ControlFlow::Continue(()),
            );
            assert_eq!(gathered, Gathered::Done);
            got.sort();
            (counts.unrequested, got)
        };
        let now = base + 10 * MIN + 1;
        assert_eq!(
            run(&held, &[one], now),
            (vec![2], vec![(0, two), (0, three)])
        );
        held.set_walks.store(0, Ordering::Relaxed);
        assert_eq!(run(&held, &[one, two, three], now), (vec![0], vec![]));
        assert_eq!(
            held.set_walks.load(Ordering::Relaxed),
            0,
            "a read with nothing unrequested does not walk the set"
        );
        held.expire(base + WINDOW_MS + 1);
        let now = base + WINDOW_MS + 1;
        assert_eq!(run(&held, &[one], now), (vec![1], vec![(0, three)]));
        assert_eq!(held.bytes(), recount(&held));
    }

    /// With a listing, a read counts the held ids under its prefix the
    /// listing does not name, and hands over no unrequested id.
    #[test]
    fn a_listing_counts_the_held_ids_it_does_not_name() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        let (asked, other) = (7u32, 9u32);
        let (one, two, three, stranger) =
            (pfp(asked, 1), pfp(asked, 2), pfp(asked, 3), pfp(other, 1));
        held.commit(&[
            named(one, asked, base),
            named(two, asked, base),
            named(three, asked, base),
            named(stranger, other, base),
        ]);
        let now = base + MIN;
        let run = |listing: &[Fingerprint]| {
            let walk = |f: &mut dyn FnMut(Fingerprint)| listing.iter().for_each(|&fp| f(fp));
            let mut counts = GatherCounts::default();
            let gathered = held.gather_listed(
                "t",
                now,
                &[Read {
                    ids: &[one],
                    name_prefix: asked,
                    lo: now - 2 * MIN,
                    hi: now,
                }],
                &[&walk],
                |c| {
                    counts = c.clone();
                    true
                },
                |_, _, _, _| ControlFlow::Continue(()),
            );
            assert_eq!(gathered, Gathered::Done);
            (counts.unlisted, counts.unrequested)
        };
        assert_eq!(
            run(&[one, two, three]),
            (vec![0], vec![0]),
            "every held id listed"
        );
        assert_eq!(
            run(&[one, two, stranger]),
            (vec![1], vec![0]),
            "c is held and not listed"
        );
        assert_eq!(
            run(&[one, two, three, pfp(asked, 9)]),
            (vec![0], vec![0]),
            "a listed id not held counts nothing"
        );
    }

    /// **U11**: the listing is not walked when the read's own ids are every
    /// id held under its prefix, nor when nothing is held under it.
    #[test]
    fn the_listing_is_walked_only_when_a_held_id_was_not_asked_for() {
        let held = store(1 << 30);
        let base = 100 * MIN;
        let (asked, other) = (7u32, 9u32);
        let (one, two) = (pfp(asked, 1), pfp(asked, 2));
        held.commit(&[named(one, asked, base), named(two, asked, base)]);
        let now = base + MIN;
        let walks = |ids: &[Fingerprint], prefix: u32| {
            let calls = std::sync::atomic::AtomicU32::new(0);
            let walk = |f: &mut dyn FnMut(Fingerprint)| {
                calls.fetch_add(1, Ordering::Relaxed);
                [one, two].iter().for_each(|&fp| f(fp));
            };
            let mut counts = GatherCounts::default();
            let gathered = held.gather_listed(
                "t",
                now,
                &[Read {
                    ids,
                    name_prefix: prefix,
                    lo: now - 2 * MIN,
                    hi: now,
                }],
                &[&walk],
                |c| {
                    counts = c.clone();
                    true
                },
                |_, _, _, _| ControlFlow::Continue(()),
            );
            assert_eq!(gathered, Gathered::Done);
            (calls.load(Ordering::Relaxed), counts.unlisted)
        };
        assert_eq!(
            walks(&[one, two], asked),
            (0, vec![0]),
            "every held id was asked for"
        );
        assert_eq!(
            walks(&[], other),
            (0, vec![0]),
            "nothing held under the prefix"
        );
        assert_eq!(
            walks(&[one], asked),
            (1, vec![0]),
            "b was not asked for: walked"
        );
        assert_eq!(
            walks(&[one, two, pfp(asked, 3)], asked),
            (0, vec![0]),
            "every held id asked for, with one held elsewhere"
        );
    }

    /// A series' floats as held, with whether they are inline and the
    /// buffer's capacity.
    fn view(s: &PromqlStore, tenant: &str, id: Fingerprint) -> Option<FloatsView> {
        let g = s.inner.read().expect("lock");
        g.tenants
            .get(tenant)?
            .series
            .get(&id)
            .map(|b| b.floats_view())
    }

    /// Float streams re-encoded on this thread (`FloatStream::refill`
    /// calls), whoever called it.
    fn rebuilds(_s: &PromqlStore) -> u64 {
        FloatStream::refills()
    }

    fn xorshift(seed: u64) -> impl FnMut() -> u64 {
        let mut state = seed;
        move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        }
    }

    /// What one gather did with floats.
    struct Floats {
        /// `(read, id, t, bits)` in visit order.
        visits: Vec<(usize, Fingerprint, i64, u64)>,
        /// Per read, the float count handed to `admit`.
        counted: Vec<usize>,
        admits: usize,
        ended: Gathered,
    }

    fn floats_of(s: &PromqlStore, tenant: &str, now: i64, reads: &[Read<'_>]) -> Floats {
        let (mut admits, mut counted) = (0, Vec::new());
        let mut visits = Vec::new();
        let ended = s.gather(
            tenant,
            now,
            reads,
            |c| {
                admits += 1;
                counted = c.floats.clone();
                true
            },
            |_, _| ControlFlow::Continue(()),
            |i, id, t, v| {
                if let Value::Float(bits) = v {
                    visits.push((i, id, t, bits));
                }
                ControlFlow::Continue(())
            },
        );
        Floats {
            visits,
            counted,
            admits,
            ended,
        }
    }

    /// **U11**: after every round of commits, sweeps and uncertain inserts,
    /// a read answers exactly what a model of the committed rows holds in
    /// its window, its counts equal its visits, and a read below the bound
    /// visits nothing.
    #[test]
    fn u11_the_store_answers_what_a_model_holds() {
        let recent = store(1 << 30);
        let prefixes = [7u32, 9u32];
        let ids: Vec<Vec<Fingerprint>> = prefixes
            .iter()
            .map(|&p| (1..=10u128).map(|k| pfp(p, k)).collect())
            .collect();
        // The first three ids of the second prefix scrape a 15 s grid with
        // one value, so they stay inline; the rest take every other kind
        // of row.
        let grid: Vec<(u32, Fingerprint)> =
            ids[1][..3].iter().map(|&id| (prefixes[1], id)).collect();
        let others: Vec<(u32, Fingerprint)> = prefixes
            .iter()
            .zip(&ids)
            .flat_map(|(&p, v)| v.iter().map(move |&id| (p, id)))
            .filter(|e| !grid.contains(e))
            .collect();
        let mut model: BTreeMap<Fingerprint, Vec<(i64, u64)>> = BTreeMap::new();
        // The tenant's own bound: uncertain inserts and samples stamped too
        // far ahead.
        let mut own = i64::MIN;
        let mut now = 100 * MIN;

        let commit = |store: &PromqlStore,
                      model: &mut BTreeMap<Fingerprint, Vec<(i64, u64)>>,
                      own: &mut i64,
                      now: i64,
                      rows: &[(u32, Fingerprint, i64, u64)]| {
            let committed: Vec<Committed<'_>> = rows
                .iter()
                .map(|&(prefix, id, unix_milli, bits)| Committed {
                    tenant: "t",
                    received_ms: now,
                    fingerprint: id,
                    name_prefix: prefix,
                    unix_milli,
                    value: Value::Float(bits),
                })
                .collect();
            store.commit(&committed);
            for &(_, id, unix_milli, bits) in rows {
                if unix_milli > now + FUTURE_MS {
                    *own = (*own).max(unix_milli + 1);
                    continue;
                }
                let held = model.entry(id).or_default();
                let at = held.partition_point(|e| *e <= (unix_milli, bits));
                held.insert(at, (unix_milli, bits));
            }
        };
        let check = |store: &PromqlStore,
                     model: &BTreeMap<Fingerprint, Vec<(i64, u64)>>,
                     own: i64,
                     now: i64,
                     round: &str| {
            let bound = FUTURE_MS.max(now - WINDOW_MS).max(own);
            let mut served = 0;
            for lo in [bound - 1, bound, now - 60_000] {
                let reads: Vec<Read<'_>> = prefixes
                    .iter()
                    .zip(&ids)
                    .map(|(&p, v)| Read {
                        ids: v,
                        name_prefix: p,
                        lo,
                        hi: now,
                    })
                    .collect();
                let got = floats_of(store, "t", now, &reads);
                if lo < bound {
                    assert_eq!(got.ended, Gathered::Incomplete, "{round}, lo {lo}");
                    assert_eq!(got.admits, 0, "{round}, lo {lo}");
                    assert!(got.visits.is_empty(), "{round}, lo {lo}");
                    continue;
                }
                assert_eq!(got.ended, Gathered::Done, "{round}, lo {lo}");
                let mut want: Vec<(usize, Fingerprint, i64, u64)> = Vec::new();
                for (i, v) in ids.iter().enumerate() {
                    for id in v {
                        for &(t, bits) in model.get(id).into_iter().flatten() {
                            if lo < t && t <= now {
                                want.push((i, *id, t, bits));
                            }
                        }
                    }
                }
                assert_eq!(got.visits, want, "{round}, lo {lo}");
                let per_read: Vec<usize> = (0..reads.len())
                    .map(|i| got.visits.iter().filter(|v| v.0 == i).count())
                    .collect();
                assert_eq!(got.counted, per_read, "{round}, lo {lo}: counts");
                served += 1;
            }
            assert_eq!(store.bytes(), recount(store), "{round}");
            served
        };

        // Fixed rounds: an in-order commit; a sample of id 2 stamped
        // between two it holds; a read from the bound that visits it in
        // its place.
        let (prefix, one, two, three) = (prefixes[0], ids[0][0], ids[0][1], ids[0][2]);
        let rows: Vec<(u32, Fingerprint, i64, u64)> = [one, two, three]
            .iter()
            .flat_map(|&id| {
                [
                    (prefix, id, now - 40_000, 1.0f64.to_bits()),
                    (prefix, id, now - 20_000, 2.0f64.to_bits()),
                ]
            })
            .collect();
        commit(&recent, &mut model, &mut own, now, &rows);
        check(&recent, &model, own, now, "fixed 1");
        now += 1_000;
        commit(
            &recent,
            &mut model,
            &mut own,
            now,
            &[(prefix, two, now - 31_000, 3.0f64.to_bits())],
        );
        check(&recent, &model, own, now, "fixed 2");
        let bound = recent.complete_since("t", now);
        let got = floats_of(
            &recent,
            "t",
            now,
            &[Read {
                ids: &[two],
                name_prefix: prefix,
                lo: bound,
                hi: now,
            }],
        );
        assert_eq!(got.ended, Gathered::Done);
        assert_eq!(
            got.visits,
            vec![
                (0, two, now - 41_000, 1.0f64.to_bits()),
                (0, two, now - 31_000, 3.0f64.to_bits()),
                (0, two, now - 21_000, 2.0f64.to_bits()),
            ],
            "the late sample in its place"
        );

        let specials = [
            0x7FF8_0000_0000_0001u64,
            0x7FF0_0000_0000_0002,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            (-0.0f64).to_bits(),
            0,
            u64::MAX,
        ];
        let mut next = xorshift(0x0917_0003);
        let mut grid_next = now - now % 15_000 + 15_000;
        let (mut served, mut inline_seen) = (0, 0);
        for round in 0..300 {
            let kind = next() % 7;
            let label = format!("round {round}, kind {kind}");
            match kind {
                5 => {
                    now += (next() % 180_001) as i64;
                    recent.expire(now);
                }
                6 => {
                    let rows: Vec<Committed<'_>> = (0..1 + next() % 5)
                        .map(|_| {
                            let (prefix, id) = others[(next() % others.len() as u64) as usize];
                            Committed {
                                tenant: "t",
                                received_ms: now,
                                fingerprint: id,
                                name_prefix: prefix,
                                unix_milli: now - (next() % 60_000) as i64,
                                value: Value::Float(1.0f64.to_bits()),
                            }
                        })
                        .collect();
                    own = own.max(rows.iter().map(|r| r.unix_milli).max().unwrap_or(i64::MIN) + 1);
                    recent.uncertain(&rows);
                }
                _ => {
                    now += 1_000 + (next() % 4_000) as i64;
                    let count = 1 + next() % 50;
                    let mut rows = Vec::new();
                    while grid_next <= now {
                        for &(p, id) in &grid {
                            rows.push((p, id, grid_next, 1.0f64.to_bits()));
                        }
                        grid_next += 15_000;
                    }
                    if kind == 0 && next().is_multiple_of(10) {
                        let (p, id) = others[(next() % others.len() as u64) as usize];
                        rows.push((p, id, now + FUTURE_MS + 1 + (next() % 1_000) as i64, next()));
                    }
                    for _ in 0..count {
                        let (prefix, id) = others[(next() % others.len() as u64) as usize];
                        let held = model.get(&id).filter(|v| !v.is_empty());
                        let sample = match (kind, held) {
                            // In order.
                            (0, _) => Some((now - (next() % 5_000) as i64, next())),
                            // Out of order, behind what earlier commits held.
                            (1, _) => Some((now - (next() % 600_000) as i64, next())),
                            // A repeat of a held sample.
                            (2, Some(v)) => Some(v[(next() % v.len() as u64) as usize]),
                            // New bits at a held stamp.
                            (3, Some(v)) => Some((v[(next() % v.len() as u64) as usize].0, next())),
                            (4, _) => Some((
                                now - (next() % 30_000) as i64,
                                specials[(next() % specials.len() as u64) as usize],
                            )),
                            _ => None,
                        };
                        if let Some((t, bits)) = sample {
                            rows.push((prefix, id, t, bits));
                        }
                    }
                    commit(&recent, &mut model, &mut own, now, &rows);
                }
            }
            served += check(&recent, &model, own, now, &label);
            let grid_inline = grid
                .iter()
                .filter(|&&(_, id)| {
                    view(&recent, "t", id).is_some_and(|v| v.inline && v.samples.len() > 1)
                })
                .count();
            if grid_inline == grid.len() {
                inline_seen += 1;
            }
        }
        assert!(served >= 300, "{served} of 900 reads served");
        assert!(
            inline_seen >= 250,
            "the grid series inline after {inline_seen} rounds"
        );
        assert!(rebuilds(&recent) > 0);
    }

    /// **U12**: the sweep leaves a series' floats until its oldest is past
    /// the slack, then re-encodes it from the cutoff; a series whose newest
    /// float left the window is removed.
    #[test]
    fn u12_the_sweep_trims_a_series_once_past_the_slack() {
        let recent = store(1 << 30);
        let base = 100 * MIN;
        let mut rows: Vec<Committed<'_>> = (0..30)
            .map(|k| float("t", 1, base + 30_000 * k, k as f64))
            .collect();
        rows.extend((0..3).map(|k| float("t", 2, base + 30_000 * k, 1.5 * k as f64)));
        recent.commit(&rows);
        let r0 = rebuilds(&recent);
        recent.expire(base + WINDOW_MS + 240_000);
        assert_eq!(rebuilds(&recent), r0, "no re-encode before the slack");
        assert_eq!(view(&recent, "t", fp(1)).expect("held").samples.len(), 30);
        assert!(
            view(&recent, "t", fp(2)).is_none(),
            "series 2 left the window"
        );
        let got = recent.gather(
            "t",
            base + WINDOW_MS + 240_000,
            &[Read {
                ids: &[fp(1)],
                name_prefix: 0,
                lo: base + 240_000,
                hi: base + WINDOW_MS,
            }],
            |c| {
                assert_eq!(c.unrequested, vec![0], "series 2 left its prefix set");
                true
            },
            |_, _| ControlFlow::Continue(()),
            |_, _, _, _| ControlFlow::Continue(()),
        );
        assert_eq!(got, Gathered::Done);
        recent.expire(base + WINDOW_MS + 330_001);
        assert_eq!(rebuilds(&recent), r0 + 1, "one re-encode past the slack");
        let held = view(&recent, "t", fp(1)).expect("held").samples;
        assert_eq!(held[0], (base + 360_000, 12.0f64.to_bits()));
        assert_eq!(held.len(), 18);
        assert_eq!(recent.bytes(), recount(&recent));
    }

    /// **U13**: eviction drops exactly the floats before the minute's end,
    /// which becomes the bound.
    #[test]
    fn u13_eviction_drops_exactly_the_minute() {
        let base = 100 * MIN;
        let probe = store(1 << 30);
        for m in 1..4 {
            probe.commit(&minute("t", 1, base + m * MIN));
        }
        let budget = probe.bytes();
        let recent = store(budget);
        for m in 0..4 {
            recent.commit(&minute("t", 1, base + m * MIN));
        }
        let now = base + 4 * MIN;
        let minute_end = base + MIN;
        assert_eq!(recent.evictions_total(), 1);
        assert_eq!(recent.complete_since("t", now), minute_end);
        let held = view(&recent, "t", fp(1)).expect("held").samples;
        assert_eq!(held[0], (minute_end, 0.0f64.to_bits()));
        let read = |lo: i64| {
            floats_of(
                &recent,
                "t",
                now,
                &[Read {
                    ids: &[fp(1)],
                    name_prefix: 0,
                    lo,
                    hi: now,
                }],
            )
        };
        assert_eq!(read(minute_end - 1).ended, Gathered::Incomplete);
        let got = read(minute_end);
        assert_eq!(got.ended, Gathered::Done);
        let want: Vec<(usize, Fingerprint, i64, u64)> = (1..4)
            .flat_map(|m| (0..20).map(move |j| (m, j)))
            .map(|(minute_at, sample_at)| {
                (
                    0,
                    fp(1),
                    base + minute_at * MIN + sample_at * 3_000,
                    (sample_at as f64 / 10.0).to_bits(),
                )
            })
            .filter(|e| e.2 > minute_end)
            .collect();
        assert_eq!(got.visits, want);
        assert!(recent.bytes() <= budget, "{} > {budget}", recent.bytes());
        assert_eq!(recent.bytes(), recount(&recent));
    }

    /// **U14**: the sweep and eviction trim an inline series by
    /// arithmetic: no re-encode, no buffer.
    #[test]
    fn u14_an_inline_series_is_trimmed_without_a_rebuild() {
        let base = 100 * MIN;
        let floats: Vec<Committed<'_>> = (0..30)
            .map(|k| float("t", 1, base + 30_000 * k, 5.0))
            .collect();

        // (a) the sweep.
        let recent = store(1 << 30);
        recent.commit(&floats);
        let r0 = rebuilds(&recent);
        recent.expire(base + WINDOW_MS + 330_001);
        assert_eq!(rebuilds(&recent), r0, "the sweep re-encoded");
        let viewed = view(&recent, "t", fp(1)).expect("held");
        assert!(viewed.inline);
        assert_eq!(viewed.capacity, 0);
        assert_eq!(viewed.samples[0].0, base + 360_000);
        assert_eq!(recent.bytes(), recount(&recent));
        // A gather starts the inline series at its first sample after `lo`:
        // it produces only the samples it returns.
        let steps = FloatStream::inline_steps();
        let got = floats_of(
            &recent,
            "t",
            base + WINDOW_MS + 330_001,
            &[Read {
                ids: &[fp(1)],
                name_prefix: 0,
                lo: base + 600_000,
                hi: base + WINDOW_MS,
            }],
        );
        assert_eq!(got.ended, Gathered::Done);
        assert_eq!(got.visits.len(), 9, "(base + 600 s, base + 870 s]");
        assert_eq!(
            FloatStream::inline_steps() - steps,
            9,
            "inline samples produced by the gather"
        );

        // (b) eviction: one histogram in the first minute takes the store
        // past what the floats alone cost.
        let probe = store(1 << 30);
        probe.commit(&floats);
        let budget = probe.bytes();
        let recent = store(budget);
        recent.commit(&floats);
        let r0 = rebuilds(&recent);
        let columns = hist(4);
        recent.commit(&[Committed {
            tenant: "t",
            received_ms: base + 10_000,
            fingerprint: fp(1),
            name_prefix: 0,
            unix_milli: base + 10_000,
            value: Value::Hist(&columns),
        }]);
        assert_eq!(recent.evictions_total(), 1);
        assert_eq!(rebuilds(&recent), r0, "eviction re-encoded");
        let viewed = view(&recent, "t", fp(1)).expect("held");
        assert!(viewed.inline);
        assert_eq!(viewed.samples.len(), 28);
        assert_eq!(viewed.samples[0].0, base + 60_000);
        assert_eq!(viewed.capacity, 0);
        assert_eq!(viewed.hists, 0, "the histogram went with its minute");
        assert!(recent.bytes() <= budget, "{} > {budget}", recent.bytes());
        assert_eq!(recent.bytes(), recount(&recent));
    }
}
