//! Issue #778 part 1: the per-process read cache of PromQL range answers.
//!
//! A range answer's points that can no longer change are kept, keyed by the
//! request's tenant, query text, grid and rollup level. A later request on
//! the same key is answered from the kept points plus an evaluation of the
//! points after them (the tail), routed as the whole request is. Only plans built from an
//! allow-list ([`shape_allowed`]) use the cache; every other request is
//! evaluated in full and nothing is kept.
//!
//! **What is kept.** A point is kept once it is [`SETTLE_MS`] older than
//! `V` (the request time, or the label cache's last sweep when that is
//! older), its rollup buckets are built, and, clustered, only while every
//! `metric_*` replica has lagged under [`LAG_FILL_LIMIT_S`] since
//! `V − 10 s`. A kept point is what an uncached read of it returned when it
//! was kept. A sample pushed more than [`ON_TIME_MS`] after its own
//! timestamp can be missing from it until it is evaluated again, at the
//! latest [`ENTRY_MAX_AGE_MS`] after the entry was first filled.
//!
//! **Memory.** Every retained allocation is charged by capacity
//! ([`charge`]); past the budget the least recently used entries go, a
//! tenant past its share losing its own first. A float answer's points are
//! one allocation, so with the allocator's mapping threshold fixed
//! (`pulsus_server::allocator`) an evicted answer that was its own mapping
//! goes back to the system; one served from heap space stays unless glibc trims it.
//!
//! A plain in-memory, byte-weighted LRU: no new crate, nothing on disk; an
//! entry can be copied from another server (issue #917).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use futures::future::BoxFuture;
use pulsus_clickhouse::{
    Attempt, ChClient, ChError, QuerySettings, Row, replica_connect_timeout_clause, request_memory,
};
use pulsus_meter::Unowned;
use pulsus_model::{FloatHistogram, Tenant};
use pulsus_promql::plan::RangeSource;
use pulsus_promql::{AggOp, Annotations, FillValues, PlanExpr, QueryPlan, SelectorSpec, SetOp};
use pulsus_recent::buckets::Buckets;
use pulsus_recent::peer::{CALL_SECONDS_BOUNDS_NS, Hold};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use super::compiled::WholeRequest;
use super::exec::{MetricQueryParams, MetricsEngine, PlanFacts, ReadMix};
use super::rollup::{LevelSlot, Levels};
use crate::ReadError;
use crate::logql::escape::ch_string;
use crate::logql::{HistMatrixSeries, HistOrFloat, MatrixSeries, QueryResult};
use pulsus_promql::parser::Expr;

/// A sample whose push reaches PulsusDB within this of its timestamp is in
/// every kept point it affects (`L`).
pub const ON_TIME_MS: i64 = 60_000;
/// Receive to visible on every replica a read can use (`D`): the landing
/// bound 120 s, the lag gate 15 s, clock skew 5 s, spare 40 s.
pub const RECEIVE_TO_VISIBLE_MS: i64 = 180_000;
/// The freshness window `S = L + D`: no point newer than `V − S` is kept.
pub const SETTLE_MS: i64 = ON_TIME_MS + RECEIVE_TO_VISIBLE_MS;
/// How often [`spawn_poll_loop`] reads replica lag, watermarks and identity.
pub const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
/// A `metric_*` replica lagging this many seconds or more stops fills.
pub const LAG_FILL_LIMIT_S: u64 = 5;
/// The longest gap between two lag reads a fill accepts.
pub const LAG_READ_MAX_AGE_MS: i64 = 10_000;
/// An entry first filled longer ago than this is evaluated again in full
/// (`T_max`).
pub const ENTRY_MAX_AGE_MS: i64 = 3_600_000;
/// Map bucket, LRU links and the `Arc` header, per entry.
pub const ENTRY_OVERHEAD_BYTES: u64 = 256;
/// How far back the lag history reaches.
const LAG_HISTORY_MS: i64 = 300_000;
/// How long a successful identity read stays fresh.
const IDENTITY_FRESH_MS: i64 = 10_000;
/// The span `V − 10 s` of the lag gate.
const LAG_GATE_SPAN_MS: i64 = 10_000;

/// The cache's size and tenant share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadCacheConfig {
    pub budget_bytes: u64,
    pub tenant_share_pct: u8,
    /// Clustered: fills need the replica-lag gate.
    pub clustered: bool,
}

/// What one request is looked up by.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub tenant: Tenant,
    /// The raw query text: annotation positions index into it.
    pub query: Arc<str>,
    pub step_ms: i64,
    /// `start mod step`.
    pub phase_ms: i64,
    pub lookback_ms: i64,
    /// The rollup resolution the whole request reads at, `0` raw.
    pub resolution_ms: i64,
    /// Issue #810 (D14): the identity of the level list the request reads
    /// (`MetricsEngine::levels_id`), `0` with no levels.
    pub levels_id: u64,
}

impl CacheKey {
    /// The key of a range request.
    pub fn new(
        tenant: Tenant,
        query: &str,
        params: &MetricQueryParams,
        lookback_ms: i64,
        resolution_ms: Option<i64>,
    ) -> Self {
        CacheKey {
            tenant,
            query: Arc::from(query),
            step_ms: params.step_ms,
            phase_ms: params.start_ms.rem_euclid(params.step_ms.max(1)),
            lookback_ms,
            resolution_ms: resolution_ms.unwrap_or(0),
            levels_id: 0,
        }
    }

    /// Issue #810 (D14): the key under the level list `id`.
    pub fn with_levels_id(mut self, id: u64) -> Self {
        self.levels_id = id;
        self
    }
}

/// One series' kept points.
#[derive(Debug, Clone, PartialEq)]
pub enum Points {
    Float(Vec<(i64, f64)>),
    Mixed(Vec<(i64, HistOrFloat)>),
    /// A float series' points: its range of the one allocation every
    /// series of the entry shares.
    Flat(Arc<[(i64, f64)]>, Range<usize>),
}

/// Another server's copy of an entry, with the hold of its bytes.
pub type PeerCopy = Result<Option<(Unowned<Entry>, Hold)>, CopyPastLimit>;

/// An entry as the cache keeps it and gives it out: no request's memory,
/// whoever drops it last (issue #990).
pub type Kept = Arc<Unowned<Entry>>;

/// A kept answer: its series' points in `[c0, c1]` and when it was first
/// filled. A kept answer has no annotation (#835).
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub series: Vec<(Vec<(String, String)>, Points)>,
    pub c0_ms: i64,
    pub c1_ms: i64,
    pub first_fill_ms: i64,
    /// What [`charge`] counted when the entry was stored.
    pub bytes: u64,
    /// Issue #810 (D14): how the kept answer's reads were routed.
    pub reads: ReadMix,
}

/// What [`ReadCache::store`] did, decided in one hold of the store's lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOutcome {
    /// The entry is stored; `through` is its `c1`.
    Published { through: Option<i64> },
    /// Nothing was stored; `through` is the `c1` of what is stored under
    /// the key, if anything.
    NotPublished { through: Option<i64> },
    /// A clear moved the generation: nothing was stored.
    Stale,
}

/// What the cache decided for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Hit,
    Miss,
    Bypass(BypassReason),
}

/// Why a request did not use the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BypassReason {
    Instant,
    Explain,
    Shape,
    Retention,
    NoFill,
}

impl BypassReason {
    pub const ALL: [BypassReason; 5] = [
        BypassReason::Instant,
        BypassReason::Explain,
        BypassReason::Shape,
        BypassReason::Retention,
        BypassReason::NoFill,
    ];

    /// The `reason` label of `pulsus_read_cache_bypass_total`.
    pub fn as_str(self) -> &'static str {
        match self {
            BypassReason::Instant => "instant",
            BypassReason::Explain => "explain",
            BypassReason::Shape => "shape",
            BypassReason::Retention => "retention",
            BypassReason::NoFill => "no_fill",
        }
    }

    fn index(self) -> usize {
        BypassReason::ALL
            .iter()
            .position(|r| *r == self)
            .expect("listed")
    }
}

/// The value of `X-Pulsus-Read-Cache`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Header {
    Hit,
    Miss,
    Bypass,
}

impl Header {
    pub fn as_str(self) -> &'static str {
        match self {
            Header::Hit => "hit",
            Header::Miss => "miss",
            Header::Bypass => "bypass",
        }
    }
}

/// The cache's counters, read by `/metrics`.
#[derive(Debug)]
pub struct ReadCacheMetrics {
    hits: AtomicU64,
    misses: AtomicU64,
    bypasses: AtomicU64,
    bypass_reasons: [AtomicU64; 5],
    evictions: AtomicU64,
    clears: AtomicU64,
    poll_failures: AtomicU64,
    /// Issue #917 stage 3: entries copied from another server.
    copies: AtomicU64,
    /// Issue #917 stage 3: each lookup attempt on the other servers, in
    /// nanoseconds.
    lookup_seconds: Buckets,
}

impl Default for ReadCacheMetrics {
    fn default() -> Self {
        ReadCacheMetrics {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            bypasses: AtomicU64::new(0),
            bypass_reasons: Default::default(),
            evictions: AtomicU64::new(0),
            clears: AtomicU64::new(0),
            poll_failures: AtomicU64::new(0),
            copies: AtomicU64::new(0),
            lookup_seconds: Buckets::new(&CALL_SECONDS_BOUNDS_NS),
        }
    }
}

/// Issue #917 stage 3: asks the other servers for an entry this cache
/// does not hold.
pub trait PeerLookup: Send + Sync {
    /// The entry and the [`Hold`] of its charge, dropped once the cache
    /// stores or rejects it.
    fn ask<'a>(&'a self, ask: PeerAsk<'a>) -> BoxFuture<'a, PeerCopy>;

    /// Issue #914: whether [`Self::ask`] would ask any other member now,
    /// for a request carrying `view` (`None` takes the current one): the
    /// test the ask itself makes before it sends.
    fn may_ask(&self, view: Option<&Arc<pulsus_recent::members::View>>) -> bool;
}

/// A copied entry this server could not hold within
/// `PULSUS_RECENT_REQUEST_LIMIT_BYTES`: the request is refused, `422`, and
/// not evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyPastLimit {
    pub limit: u64,
}

impl From<CopyPastLimit> for ReadError {
    fn from(past: CopyPastLimit) -> Self {
        ReadError::RecentMemoryLimit { limit: past.limit }
    }
}

/// The tests' evaluations fail with `()`.
#[cfg(test)]
impl From<CopyPastLimit> for () {
    fn from(_: CopyPastLimit) -> Self {}
}

/// What a [`PeerLookup`] asks for.
pub struct PeerAsk<'a> {
    pub key: &'a CacheKey,
    /// The request's `start`.
    pub start_ms: i64,
    /// This cache's database identity, as [`ReadCache::fresh_identity`]
    /// returned it.
    pub identity: &'a [String],
    /// The most bytes the asker accepts.
    pub allowance: u64,
    /// Whether the asker can use a decoded entry.
    pub accept: &'a (dyn Fn(&Entry) -> bool + Send + Sync),
    /// Issue #948: the request's membership view; `None` takes the current
    /// one.
    pub view: Option<Arc<pulsus_recent::members::View>>,
}

/// A copy of the counters and gauges, for `/metrics`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadCacheSnapshot {
    pub hits_total: u64,
    pub misses_total: u64,
    pub bypasses_total: u64,
    /// `(reason, count)` for every [`BypassReason`].
    pub bypass_total: Vec<(&'static str, u64)>,
    pub bytes: u64,
    pub entries: u64,
    pub evictions_total: u64,
    pub clears_total: u64,
    pub poll_failures_total: u64,
    /// Issue #917 stage 3: entries copied from another server.
    pub copies_total: u64,
}

/// What one successful poll read, saved together by
/// [`ReadCache::commit_poll`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollRead {
    /// P1, with a cluster: (read at, max delay s).
    pub lag: Option<(i64, u64)>,
    /// P2, with levels: (read at, [(level width, watermark)]).
    pub watermarks: Option<(i64, Vec<(i64, i64)>)>,
    /// P2: `(level table, shard, newest run-row end)` for every level and
    /// shard that returned one; the next poll reads from them.
    pub shard_watermarks: Vec<(String, u32, i64)>,
    /// P3: (statement start, ids).
    pub identity: (i64, Vec<String>),
}

/// A copy of the poll state, for tests.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PollView {
    pub lag: Vec<(i64, u64)>,
    pub watermarks: Option<(i64, Vec<(i64, i64)>)>,
    pub identity: Option<Vec<String>>,
    pub identity_ok_at: Option<i64>,
}

/// What the 5 s poll last read.
#[derive(Debug, Default)]
struct PollState {
    /// `(read at, max delay s)`, the last five minutes.
    lag_history: VecDeque<(i64, u64)>,
    /// `(read at, [(level width, watermark)])`.
    watermarks: Option<(i64, Vec<(i64, i64)>)>,
    /// `(level table, shard, newest run-row end)` from the last read of the
    /// levels; emptied when the database identity changes.
    shard_watermarks: Vec<(String, u32, i64)>,
    identity: Option<Arc<[String]>>,
    /// The start of the last successful identity read.
    identity_ok_at: Option<i64>,
}

impl PollState {
    /// One lag read: appended, entries older than five minutes dropped.
    fn push_lag(&mut self, at_ms: i64, max_delay_s: u64) {
        self.lag_history.push_back((at_ms, max_delay_s));
        while self
            .lag_history
            .front()
            .is_some_and(|(t, _)| *t < at_ms - LAG_HISTORY_MS)
        {
            self.lag_history.pop_front();
        }
    }
}

#[derive(Debug, Default)]
struct Store {
    map: HashMap<CacheKey, (Kept, u64)>,
    /// LRU order: tick to key.
    lru: BTreeMap<u64, CacheKey>,
    tick: u64,
    total: u64,
    per_tenant: HashMap<Tenant, u64>,
}

impl Store {
    fn remove(&mut self, key: &CacheKey) -> Option<Kept> {
        let (entry, tick) = self.map.remove(key)?;
        self.lru.remove(&tick);
        self.total = self.total.saturating_sub(entry.bytes);
        if let Some(held) = self.per_tenant.get_mut(&key.tenant) {
            *held = held.saturating_sub(entry.bytes);
            if *held == 0 {
                self.per_tenant.remove(&key.tenant);
            }
        }
        Some(entry)
    }

    fn clear(&mut self) {
        *self = Store {
            tick: self.tick,
            ..Store::default()
        };
    }
}

type Clock = Box<dyn Fn() -> i64 + Send + Sync>;

/// TEST SEAM (issue #917 stage 3): run once by this thread's next
/// [`ReadCache::fresh_identity`], as its snapshot returns, after the poll
/// lock is released.
#[cfg(test)]
pub(crate) type IdentityHook = Box<dyn FnOnce(&ReadCache)>;

#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_IDENTITY_SNAPSHOT: std::cell::Cell<Option<IdentityHook>> =
        const { std::cell::Cell::new(None) };
}
#[cfg(test)]
type Hook = Box<dyn Fn(&ReadCache) + Send + Sync>;

/// The per-process read cache.
pub struct ReadCache {
    store: Mutex<Store>,
    generation: AtomicU64,
    config: ReadCacheConfig,
    metrics: ReadCacheMetrics,
    poll: RwLock<PollState>,
    clock: Clock,
    /// Issue #917 stage 3: the other servers asked on a miss.
    peers: Option<Arc<dyn PeerLookup>>,
    /// TEST SEAM: run between a hit's merge and its store or final
    /// generation read.
    #[cfg(test)]
    after_merge: Option<Hook>,
    /// TEST SEAM (issue #810): run on a hit right after its lookup.
    #[cfg(test)]
    after_lookup: Option<Hook>,
    /// TEST SEAM (#835): run on a hit right after its generation check.
    #[cfg(test)]
    after_check: Option<Hook>,
    /// TEST SEAM: run by `clear_for_new_identity` immediately before its
    /// clear.
    #[cfg(test)]
    before_identity_clear: Option<Hook>,
}

fn wall_clock_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    }
}

impl ReadCache {
    pub fn new(config: ReadCacheConfig) -> Self {
        ReadCache {
            store: Mutex::new(Store::default()),
            generation: AtomicU64::new(0),
            config,
            metrics: ReadCacheMetrics::default(),
            poll: RwLock::new(PollState::default()),
            clock: Box::new(wall_clock_ms),
            peers: None,
            #[cfg(test)]
            after_merge: None,
            #[cfg(test)]
            after_lookup: None,
            #[cfg(test)]
            after_check: None,
            #[cfg(test)]
            before_identity_clear: None,
        }
    }

    #[cfg(test)]
    fn with_before_identity_clear(
        mut self,
        hook: impl Fn(&ReadCache) + Send + Sync + 'static,
    ) -> Self {
        self.before_identity_clear = Some(Box::new(hook));
        self
    }

    /// A copy of the poll state.
    #[cfg(test)]
    pub(crate) fn poll_view(&self) -> PollView {
        let poll = self.poll_read();
        PollView {
            lag: poll.lag_history.iter().copied().collect(),
            watermarks: poll.watermarks.clone(),
            identity: poll.identity.as_ref().map(|ids| ids.to_vec()),
            identity_ok_at: poll.identity_ok_at,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_after_lookup(
        mut self,
        hook: impl Fn(&ReadCache) + Send + Sync + 'static,
    ) -> Self {
        self.after_lookup = Some(Box::new(hook));
        self
    }

    #[cfg(test)]
    fn with_after_check(mut self, hook: impl Fn(&ReadCache) + Send + Sync + 'static) -> Self {
        self.after_check = Some(Box::new(hook));
        self
    }

    #[cfg(test)]
    fn with_after_merge(mut self, hook: impl Fn(&ReadCache) + Send + Sync + 'static) -> Self {
        self.after_merge = Some(Box::new(hook));
        self
    }

    /// TEST SEAM: a clock other than the wall clock.
    #[doc(hidden)]
    pub fn with_clock(mut self, clock: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        self.clock = Box::new(clock);
        self
    }

    /// Issue #914: whether a local miss on `p` asks another member for
    /// its entry now, by the tests [`answer_range`] and the ask make: other
    /// members are listed, this server's identity read is fresh, and `p`'s
    /// view has a member ready.
    pub fn may_ask_peers(&self, params: &MetricQueryParams) -> bool {
        self.peers.as_deref().is_some_and(|peers| {
            self.fresh_identity().is_some() && peers.may_ask(params.peer_view.as_ref())
        })
    }

    /// Issue #917 stage 3: on a miss, `peers` is asked for the entry.
    pub fn with_peers(mut self, peers: Arc<dyn PeerLookup>) -> Self {
        self.peers = Some(peers);
        self
    }

    pub fn config(&self) -> ReadCacheConfig {
        self.config
    }

    /// The tenant share of the budget: `min(budget × share / 100, budget)`.
    pub fn share_bytes(&self) -> u64 {
        let budget = self.config.budget_bytes;
        (budget.saturating_mul(u64::from(self.config.tenant_share_pct)) / 100).min(budget)
    }

    pub fn now_ms(&self) -> i64 {
        (self.clock)()
    }

    /// The fence a clear moves.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// The one way to change the table. It grows for whoever stores next and
    /// is freed by whoever clears, so it and the keys in it are no request's
    /// (issue #990).
    fn change<T>(&self, work: impl FnOnce(&mut Store) -> T) -> T {
        pulsus_meter::outside(|| work(&mut lock(&self.store)))
    }

    /// Empties the store and moves the generation, so a request that
    /// started before neither serves nor stores.
    pub fn clear(&self) {
        self.change(|store| {
            self.generation.fetch_add(1, Ordering::SeqCst);
            store.clear();
        });
        self.metrics.clears.fetch_add(1, Ordering::Relaxed);
    }

    /// The entry under `key`, made most recently used.
    pub fn lookup(&self, key: &CacheKey) -> Option<Kept> {
        self.lookup_at(key).map(|(e, _)| e)
    }

    /// Issue #810 (D14): [`Self::lookup`] and the generation read under the
    /// store's lock, which [`Self::clear`] holds while it moves it.
    pub fn lookup_at(&self, key: &CacheKey) -> Option<(Kept, u64)> {
        self.change(|store| {
            let generation = self.generation();
            store.tick += 1;
            let tick = store.tick;
            let (entry, old) = store.map.get_mut(key)?;
            let entry = Arc::clone(entry);
            let old_tick = std::mem::replace(old, tick);
            store.lru.remove(&old_tick);
            store.lru.insert(tick, key.clone());
            Some((entry, generation))
        })
    }

    /// Issue #914: [`Self::lookup_at`] without making the entry recent: the
    /// entry and the generation read under the store's lock.
    pub fn peek_at(&self, key: &CacheKey) -> Option<(Kept, u64)> {
        let store = lock(&self.store);
        let generation = self.generation();
        let (entry, _) = store.map.get(key)?;
        Some((Arc::clone(entry), generation))
    }

    /// Stores `entry` under `key`, deciding in one hold of the store's lock
    /// (addendum 5 §2.3), in this order:
    ///
    /// 1. a clear moved the generation past `generation`: [`StoreOutcome::Stale`];
    /// 2. the entry's charge is above the tenant share or the budget: counted
    ///    as an eviction, and whatever is stored under `key` stays;
    /// 3. least recently used entries other than `key`'s are evicted, a
    ///    tenant past its share losing its own first, until the stored total
    ///    with the entry fits the budget; then `key`'s own if still needed;
    /// 4. the entry replaces whatever is stored under `key`.
    ///
    /// `through` is the `c1` of the entry stored under `key` when the lock is
    /// released. The entry is built and charged before the lock. Inside it
    /// the step allocates only for its own bookkeeping, the map and LRU
    /// order growing and copies of the key; an allocation failure there
    /// aborts the process, as anywhere in it, and nothing in the step
    /// panics, so no hold ends with the store half changed.
    pub fn store(&self, key: CacheKey, entry: Entry, generation: u64) -> StoreOutcome {
        self.keep_copy(key, Unowned::new(|| entry), generation).1
    }

    /// [`Self::store`] of an entry already charged.
    fn store_shared(&self, key: &CacheKey, entry: Kept, generation: u64) -> StoreOutcome {
        self.change(|store| self.store_in(store, key, entry, generation))
    }

    fn store_in(
        &self,
        store: &mut Store,
        key: &CacheKey,
        entry: Kept,
        generation: u64,
    ) -> StoreOutcome {
        if self.generation() != generation {
            return StoreOutcome::Stale;
        }
        let budget = self.config.budget_bytes;
        let stored_through = |store: &Store| store.map.get(key).map(|(e, _)| e.c1_ms);
        if !self.fits_share(entry.bytes) {
            return self.too_large(store, key);
        }
        let share = self.share_bytes();
        // What `key`'s tenant would hold with the entry in place of `key`'s.
        let tenant_with_entry = |store: &Store| {
            let own = store.map.get(key).map_or(0, |(e, _)| e.bytes);
            store
                .per_tenant
                .get(&key.tenant)
                .copied()
                .unwrap_or(0)
                .saturating_sub(own)
                + entry.bytes
        };
        while store.total + entry.bytes > budget {
            let held = |store: &Store, tenant: &Tenant| {
                if *tenant == key.tenant {
                    tenant_with_entry(store)
                } else {
                    store.per_tenant.get(tenant).copied().unwrap_or(0)
                }
            };
            let over = store
                .lru
                .values()
                .find(|k| *k != key && held(store, &k.tenant) > share)
                .cloned();
            let victim = over
                .or_else(|| store.lru.values().find(|k| *k != key).cloned())
                .or_else(|| store.map.contains_key(key).then(|| key.clone()));
            let Some(victim) = victim else {
                break;
            };
            store.remove(&victim);
            self.metrics.evictions.fetch_add(1, Ordering::Relaxed);
        }
        if store.total + entry.bytes > budget {
            return StoreOutcome::NotPublished {
                through: stored_through(store),
            };
        }
        store.remove(key);
        let through = entry.c1_ms;
        store.tick += 1;
        let tick = store.tick;
        store.total += entry.bytes;
        *store.per_tenant.entry(key.tenant.clone()).or_insert(0) += entry.bytes;
        store.lru.insert(tick, key.clone());
        store.map.insert(key.clone(), (entry, tick));
        StoreOutcome::Published {
            through: Some(through),
        }
    }

    /// Issue #917 stage 3: stores a copied `entry` as [`Self::store`] does,
    /// and returns it to answer the request: one entry, stored and served,
    /// never copied, so the copy stays within the ask's allowance.
    pub fn keep_copy(
        &self,
        key: CacheKey,
        mut entry: Unowned<Entry>,
        generation: u64,
    ) -> (Kept, StoreOutcome) {
        entry.bytes = charge(&key, &entry);
        let entry = pulsus_meter::outside(|| Arc::new(entry));
        let out = self.store_shared(&key, Arc::clone(&entry), generation);
        (entry, out)
    }

    /// Whether an entry of `bytes` may be kept.
    fn fits_share(&self, bytes: u64) -> bool {
        bytes <= self.share_bytes()
    }

    /// [`Self::store`]'s step 2: an entry past the share is counted as an
    /// eviction, and whatever is stored under `key` stays.
    fn too_large(&self, store: &Store, key: &CacheKey) -> StoreOutcome {
        self.metrics.evictions.fetch_add(1, Ordering::Relaxed);
        StoreOutcome::NotPublished {
            through: store.map.get(key).map(|(entry, _)| entry.c1_ms),
        }
    }

    /// Issue #990: the copy of `uncopied`, made only when it will be within
    /// the tenant's share. A request told to stop goes no further, so a part
    /// of a copy is never kept.
    async fn copy(&self, key: &CacheKey, uncopied: &Uncopied<'_>) -> Copied {
        if !self.fits_share(uncopied.bytes(key)) {
            return Copied::TooLarge;
        }
        let entry = Unowned::new(|| uncopied.entry());
        request_memory::pause().await;
        Copied::Entry(entry)
    }

    /// [`Self::store`] of what [`Self::copy`] made.
    fn store_copied(
        &self,
        key: CacheKey,
        copied: Copied,
        reads: ReadMix,
        generation: u64,
    ) -> StoreOutcome {
        match copied {
            Copied::Entry(mut entry) => {
                entry.reads = reads;
                self.keep_copy(key, entry, generation).1
            }
            Copied::TooLarge => {
                let store = lock(&self.store);
                if self.generation() != generation {
                    return StoreOutcome::Stale;
                }
                self.too_large(&store, &key)
            }
        }
    }

    /// The `c1` of the entry stored under `key`, without making it recently
    /// used.
    pub fn kept_through(&self, key: &CacheKey) -> Option<i64> {
        lock(&self.store).map.get(key).map(|(e, _)| e.c1_ms)
    }

    /// The charged bytes and entry count.
    pub fn usage(&self) -> (u64, u64) {
        let store = lock(&self.store);
        (store.total, store.map.len() as u64)
    }

    fn count(&self, header: Header, reason: Option<BypassReason>) {
        match header {
            Header::Hit => self.metrics.hits.fetch_add(1, Ordering::Relaxed),
            Header::Miss => self.metrics.misses.fetch_add(1, Ordering::Relaxed),
            Header::Bypass => self.metrics.bypasses.fetch_add(1, Ordering::Relaxed),
        };
        if let Some(reason) = reason {
            self.metrics.bypass_reasons[reason.index()].fetch_add(1, Ordering::Relaxed);
        }
        // Issue #956: the request's outcome, for the slow query log.
        let decision = pulsus_clickhouse::request_record::Decision {
            outcome: header.as_str(),
            reason: reason.map(BypassReason::as_str),
        };
        pulsus_clickhouse::request_record::note(|n| n.read_cache = Some(decision));
    }

    /// Counts a request that bypassed the cache before reaching it.
    pub fn record_bypass(&self, reason: BypassReason) {
        self.count(Header::Bypass, Some(reason));
    }

    pub fn snapshot(&self) -> ReadCacheSnapshot {
        let (bytes, entries) = self.usage();
        let metrics = &self.metrics;
        ReadCacheSnapshot {
            hits_total: metrics.hits.load(Ordering::Relaxed),
            misses_total: metrics.misses.load(Ordering::Relaxed),
            bypasses_total: metrics.bypasses.load(Ordering::Relaxed),
            bypass_total: BypassReason::ALL
                .iter()
                .map(|reason| {
                    (
                        reason.as_str(),
                        metrics.bypass_reasons[reason.index()].load(Ordering::Relaxed),
                    )
                })
                .collect(),
            bytes,
            entries,
            evictions_total: metrics.evictions.load(Ordering::Relaxed),
            clears_total: metrics.clears.load(Ordering::Relaxed),
            poll_failures_total: metrics.poll_failures.load(Ordering::Relaxed),
            copies_total: metrics.copies.load(Ordering::Relaxed),
        }
    }

    /// `pulsus_read_cache_peer_lookup_seconds`, in nanoseconds.
    pub fn lookup_seconds(&self) -> &Buckets {
        &self.metrics.lookup_seconds
    }

    // -- the poll's state ---------------------------------------------------

    fn poll_read(&self) -> std::sync::RwLockReadGuard<'_, PollState> {
        match self.poll.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn poll_write(&self) -> std::sync::RwLockWriteGuard<'_, PollState> {
        match self.poll.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// P1 seam for tests: one lag read, saved alone.
    #[cfg(test)]
    pub(crate) fn record_lag(&self, at_ms: i64, max_delay_s: u64) {
        self.poll_write().push_lag(at_ms, max_delay_s);
    }

    /// P3 seam for tests: one identity read, saved alone.
    #[cfg(test)]
    pub(crate) fn record_identity(&self, started_ms: i64, ids: Vec<String>) {
        self.commit_poll(PollRead {
            lag: None,
            watermarks: None,
            shard_watermarks: Vec::new(),
            identity: (started_ms, ids),
        });
    }

    /// Saves `read` in one hold of the poll lock. A set of ids other than
    /// the last clears the cache inside that hold, so no request sees the
    /// new identity beside the old store. Lock order: poll, then store.
    pub fn commit_poll(&self, read: PollRead) {
        let mut poll = self.poll_write();
        if let Some((at, lag)) = read.lag {
            poll.push_lag(at, lag);
        }
        if let Some(watermarks) = read.watermarks {
            poll.watermarks = Some(watermarks);
            poll.shard_watermarks = read.shard_watermarks;
        }
        let (started, ids) = read.identity;
        let ids: Arc<[String]> = ids.into();
        let changed = poll.identity.as_ref().is_some_and(|last| **last != *ids);
        poll.identity = Some(ids);
        poll.identity_ok_at = Some(started);
        if changed {
            // The next poll reads every level whole.
            poll.shard_watermarks.clear();
            // `poll` is still held.
            self.clear_for_new_identity();
        }
    }

    /// The clear a new database identity triggers.
    fn clear_for_new_identity(&self) {
        #[cfg(test)]
        if let Some(hook) = &self.before_identity_clear {
            hook(self);
        }
        self.clear();
    }

    /// A poll statement failed.
    pub fn record_poll_failure(&self) {
        self.metrics.poll_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// The last successful identity read started under 10 s ago.
    pub fn identity_fresh(&self) -> bool {
        let now = self.now_ms();
        self.poll_read()
            .identity_ok_at
            .is_some_and(|t| now - t < IDENTITY_FRESH_MS)
    }

    /// The database identity, when the last successful identity read
    /// started under 10 s ago.
    pub fn fresh_identity(&self) -> Option<Arc<[String]>> {
        let now = self.now_ms();
        let ids = {
            let poll = self.poll_read();
            poll.identity_ok_at
                .filter(|t| now - t < IDENTITY_FRESH_MS)
                .and(poll.identity.clone())
        };
        #[cfg(test)]
        AFTER_IDENTITY_SNAPSHOT.with(|hook| {
            if let Some(run) = hook.take() {
                run(self);
            }
        });
        ids
    }

    /// Alone: true. Clustered: the lag history covers `[V − 10 s, now]` with
    /// no gap above [`LAG_READ_MAX_AGE_MS`], every read under
    /// [`LAG_FILL_LIMIT_S`].
    pub fn fills_allowed(&self, v_ms: i64) -> bool {
        if !self.config.clustered {
            return true;
        }
        let now = self.now_ms();
        let from = v_ms - LAG_GATE_SPAN_MS;
        let poll = self.poll_read();
        let reads: Vec<(i64, u64)> = poll
            .lag_history
            .iter()
            .copied()
            .filter(|(t, _)| *t <= now)
            .collect();
        let before = reads.iter().rev().find(|(t, _)| *t < from).copied();
        let mut covered: Vec<(i64, u64)> = before.into_iter().collect();
        covered.extend(reads.iter().copied().filter(|(t, _)| *t >= from));
        if covered.is_empty() {
            return false;
        }
        // Gaps are between consecutive reads, the read before `V − 10 s`
        // included; with none before it, the first gap is from `V − 10 s`.
        let mut edge = covered[0].0.min(from);
        for (at_ms, lag) in &covered {
            if *lag >= LAG_FILL_LIMIT_S || *at_ms - edge > LAG_READ_MAX_AGE_MS {
                return false;
            }
            edge = edge.max(*at_ms);
        }
        now - edge <= LAG_READ_MAX_AGE_MS
    }

    /// `(level table, shard, newest run-row end)` from the last poll.
    fn shard_watermarks(&self) -> Vec<(String, u32, i64)> {
        self.poll_read().shard_watermarks.clone()
    }

    /// What the last poll recorded: `(level width, watermark)` per level,
    /// `None` before a poll read any level.
    pub fn level_watermarks(&self) -> Option<Vec<(i64, i64)>> {
        self.poll_read().watermarks.as_ref().map(|(_, w)| w.clone())
    }

    /// `W`: the least latest watermark over the levels of width at most
    /// `res_ms`, `None` when none was read.
    pub fn watermark(&self, res_ms: i64) -> Option<i64> {
        let poll = self.poll_read();
        let (_, wms) = poll.watermarks.as_ref()?;
        wms.iter()
            .filter(|(w, _)| *w > 0 && *w <= res_ms)
            .map(|(_, wm)| *wm)
            .min()
    }
}

// -- what is kept, and its charge -------------------------------------------

/// The last grid point kept (`c1`), or `None` when nothing is kept (§5.4).
/// `res_ms` is `0` raw; at a level, `watermark` is `W`.
pub fn keep_through(
    v_ms: i64,
    reach_ms: i64,
    params: &MetricQueryParams,
    res_ms: i64,
    watermark: Option<i64>,
) -> Option<i64> {
    if params.step_ms <= 0 || params.end_ms < params.start_ms {
        return None;
    }
    let reach = reach_ms.max(0);
    let t_last = params.start_ms
        + (params.end_ms - params.start_ms).div_euclid(params.step_ms) * params.step_ms;
    let kept_through = if res_ms == 0 {
        v_ms - SETTLE_MS - reach
    } else {
        let watermark_ms = watermark?;
        let gl = t_last.div_euclid(res_ms) * res_ms;
        (v_ms - SETTLE_MS).min(watermark_ms).min(gl) - reach - res_ms
    };
    let kept_through = kept_through.min(t_last);
    if kept_through < params.start_ms {
        return None;
    }
    Some(
        params.start_ms
            + (kept_through - params.start_ms).div_euclid(params.step_ms) * params.step_ms,
    )
}

/// Issue #836: the last step a matrix answer answers, `None` with no point.
fn last_answered(result: &QueryResult) -> Option<i64> {
    match result {
        QueryResult::Matrix(m) => m.iter().filter_map(|s| s.points.last().map(|p| p.0)).max(),
        QueryResult::MatrixHist(m) => m.iter().filter_map(|s| s.points.last().map(|p| p.0)).max(),
        _ => None,
    }
}

/// The indices of `points` with a timestamp in `[start, c1]`; the points
/// are in time order, as an evaluation returns them.
fn kept_range<P>(points: &[(i64, P)], start_ms: i64, c1_ms: i64) -> Range<usize> {
    let lo = points.partition_point(|(t, _)| *t < start_ms);
    let hi = points.partition_point(|(t, _)| *t <= c1_ms).max(lo);
    lo..hi
}

/// What [`ReadCache::copy`] made.
enum Copied {
    Entry(Unowned<Entry>),
    /// Past the tenant's share: nothing was copied.
    TooLarge,
}

/// One series' labels, its kept points and its new points.
type UncopiedSeries<'a> = (&'a Vec<(String, String)>, [Run<'a>; 2]);

/// Issue #990: an entry not copied yet: each series' labels and points where
/// they lie, the kept points and then the new ones.
struct Uncopied<'a> {
    series: Vec<UncopiedSeries<'a>>,
    /// A histogram point is among them: each series' points go in a vector
    /// of its own, and otherwise all in one shared allocation.
    mixed: bool,
    c0_ms: i64,
    c1_ms: i64,
    first_fill_ms: i64,
}

impl<'a> Uncopied<'a> {
    /// The points of `result` in `[start, c1]`; `None` when it has none
    /// there or is not a matrix.
    fn of_answer(
        result: &'a QueryResult,
        start_ms: i64,
        c1_ms: i64,
        first_fill_ms: i64,
    ) -> Option<Self> {
        let series = answer_runs(result, start_ms, c1_ms)?
            .into_iter()
            .filter(|(_, run)| run.len() > 0)
            .map(|(labels, run)| (labels, [run, Run::Float(&[])]))
            .collect();
        Self::if_any(series, start_ms, c1_ms, first_fill_ms)
    }

    /// The entry's points, then the tail's in `(e.c1, c1]`, from `e.c0`
    /// (#835); `None` when no point is added or the tail is not a matrix.
    fn grown(entry: &'a Entry, tail: &'a QueryResult, c1_ms: i64) -> Option<Self> {
        if c1_ms <= entry.c1_ms {
            return None;
        }
        let kept = entry_runs(entry, entry.c0_ms, entry.c1_ms);
        let new = answer_runs(tail, entry.c1_ms.saturating_add(1), c1_ms)?;
        let none = Run::Float(&[]);
        let series = joined(&kept, &new)
            .into_iter()
            .filter_map(|one| {
                let kept = one.kept.map(|at| kept[at]);
                let new = one.new.map(|at| new[at]);
                let (labels, _) = kept.or(new)?;
                Some((
                    labels,
                    [kept.map_or(none, |of| of.1), new.map_or(none, |of| of.1)],
                ))
            })
            .collect();
        Self::if_any(series, entry.c0_ms, c1_ms, entry.first_fill_ms)
    }

    /// An entry with no kept point stores nothing (§5.4): an answer with no
    /// series in `[start, c1]` is evaluated in full again next time.
    fn if_any(
        series: Vec<UncopiedSeries<'a>>,
        c0_ms: i64,
        c1_ms: i64,
        first_fill_ms: i64,
    ) -> Option<Self> {
        let mut runs = series.iter().flat_map(|(_, runs)| runs);
        let mixed = runs.any(Run::any_hist);
        (!series.is_empty()).then_some(Uncopied {
            series,
            mixed,
            c0_ms,
            c1_ms,
            first_fill_ms,
        })
    }

    fn runs(&self) -> impl Iterator<Item = &Run<'a>> {
        self.series.iter().flat_map(|(_, runs)| runs)
    }

    /// What [`charge`] will say of the copy.
    fn bytes(&self, key: &CacheKey) -> u64 {
        let points: usize = self.runs().map(Run::len).sum();
        let points = if self.mixed {
            mixed_bytes(points, self.runs().map(Run::hist_bytes).sum())
        } else {
            shared_bytes(points)
        };
        let labels: usize = self
            .series
            .iter()
            .map(|(labels, _)| {
                labels_bytes(
                    labels.len(),
                    labels.iter().map(|(k, v)| k.len() + v.len()).sum(),
                )
            })
            .sum();
        entry_bytes(key, self.series.len()) + (labels + points) as u64
    }

    /// The copy. Float points go in one allocation every series holds a
    /// range of; with a histogram point each series' points are in a vector
    /// of its own, at its length. Cut short when the request was told to
    /// stop.
    fn entry(&self) -> Entry {
        let series = if request_memory::stopped() {
            Vec::new()
        } else if self.mixed {
            self.mixed_series()
        } else {
            self.float_series()
        };
        Entry {
            series,
            c0_ms: self.c0_ms,
            c1_ms: self.c1_ms,
            first_fill_ms: self.first_fill_ms,
            bytes: 0,
            reads: ReadMix::Unrouted,
        }
    }

    /// Every series' points in a vector of its own, at its length.
    fn mixed_series(&self) -> Vec<(Vec<(String, String)>, Points)> {
        let mut series = Vec::with_capacity(self.series.len());
        for (labels, runs) in &self.series {
            if request_memory::stopped() {
                return Vec::new();
            }
            let mut points = Vec::with_capacity(runs.iter().map(Run::len).sum());
            for run in runs {
                match run {
                    Run::Float(run) => {
                        points.extend(run.iter().map(|&(t, v)| (t, HistOrFloat::Float(v))))
                    }
                    Run::Mixed(run) => points.extend(run.iter().cloned()),
                }
            }
            series.push(((*labels).clone(), Points::Mixed(points)));
        }
        series
    }

    /// Every series' float points in one allocation, filled in place.
    fn float_series(&self) -> Vec<(Vec<(String, String)>, Points)> {
        let total: usize = self.runs().map(Run::len).sum();
        let mut all = Arc::<[(i64, f64)]>::new_uninit_slice(total);
        let slots = Arc::get_mut(&mut all).expect("a new allocation");
        let mut at = 0;
        let mut ranges = Vec::with_capacity(self.series.len());
        for (_, runs) in &self.series {
            if request_memory::stopped() {
                return Vec::new();
            }
            let from = at;
            for run in runs {
                let into = &mut slots[at..at + run.len()];
                match run {
                    Run::Float(run) => {
                        into.write_copy_of_slice(run);
                    }
                    Run::Mixed(run) => {
                        for (slot, (at_ms, point)) in into.iter_mut().zip(*run) {
                            let value = match point {
                                HistOrFloat::Float(value) => *value,
                                // There is none: such points are not copied here.
                                HistOrFloat::Hist(_) => f64::NAN,
                            };
                            slot.write((*at_ms, value));
                        }
                    }
                }
                at += run.len();
            }
            ranges.push(from..at);
        }
        // SAFETY: `total` is the sum of every run's points, and the loop, not
        // left early here, wrote a slot for each of them, in order.
        let all: Arc<[(i64, f64)]> = unsafe { all.assume_init() };
        let mut series = Vec::with_capacity(self.series.len());
        for ((labels, _), range) in self.series.iter().zip(ranges) {
            if request_memory::stopped() {
                break;
            }
            series.push(((*labels).clone(), Points::Flat(Arc::clone(&all), range)));
        }
        series
    }
}

/// The points of `result` in `[start, c1]`, as an entry.
#[cfg(test)]
pub(crate) fn keep(
    result: &QueryResult,
    start_ms: i64,
    c1_ms: i64,
    first_fill_ms: i64,
) -> Option<Entry> {
    Uncopied::of_answer(result, start_ms, c1_ms, first_fill_ms).map(|uncopied| uncopied.entry())
}

/// An entry's bytes but for its labels and points: `slots` series.
pub(super) fn entry_bytes(key: &CacheKey, slots: usize) -> u64 {
    use std::mem::size_of;
    (size_of::<CacheKey>()
        + key.query.len()
        + key.tenant.as_str().len()
        + size_of::<Entry>()
        + ENTRY_OVERHEAD_BYTES as usize
        + slots * size_of::<(Vec<(String, String)>, Points)>()) as u64
}

/// One series' labels: room for `slots` pairs, and `text` bytes in them.
pub(super) fn labels_bytes(slots: usize, text: usize) -> usize {
    slots * std::mem::size_of::<(String, String)>() + text
}

/// One series' own points: room for `slots` of them, and `histograms` bytes.
pub(super) fn mixed_bytes(slots: usize, histograms: usize) -> usize {
    slots * std::mem::size_of::<(i64, HistOrFloat)>() + histograms
}

/// The one allocation every float series shares, and its `Arc` counts.
pub(super) fn shared_bytes(points: usize) -> usize {
    points * std::mem::size_of::<(i64, f64)>() + 16
}

/// Every retained allocation of `key` and `entry`, by capacity (§5.6).
pub fn charge(key: &CacheKey, entry: &Entry) -> u64 {
    use std::mem::size_of;
    let mut bytes = 0;
    for (labels, points) in &entry.series {
        bytes += labels_bytes(
            labels.capacity(),
            labels
                .iter()
                .map(|(k, v)| k.capacity() + v.capacity())
                .sum(),
        );
        bytes += match points {
            Points::Float(v) => v.capacity() * size_of::<(i64, f64)>(),
            // Counted on the series whose range starts the allocation.
            Points::Flat(all, r) if r.start == 0 => shared_bytes(all.len()),
            Points::Flat(..) => 0,
            Points::Mixed(points) => {
                let histograms = points.iter().map(|(_, point)| match point {
                    HistOrFloat::Hist(hist) => histogram_bytes(hist),
                    HistOrFloat::Float(_) => 0,
                });
                mixed_bytes(points.capacity(), histograms.sum())
            }
        };
    }
    entry_bytes(key, entry.series.capacity()) + bytes as u64
}

pub(crate) fn histogram_bytes(hist: &FloatHistogram) -> usize {
    hist.bytes()
}

/// One series' points in a window, where they lie.
#[derive(Clone, Copy)]
enum Run<'a> {
    Float(&'a [(i64, f64)]),
    Mixed(&'a [(i64, HistOrFloat)]),
}

impl Run<'_> {
    fn len(&self) -> usize {
        match self {
            Run::Float(run) => run.len(),
            Run::Mixed(run) => run.len(),
        }
    }

    fn hists(&self) -> impl Iterator<Item = &FloatHistogram> {
        let mixed = match self {
            Run::Float(_) => &[][..],
            Run::Mixed(run) => run,
        };
        mixed.iter().filter_map(|(_, point)| match point {
            HistOrFloat::Hist(hist) => Some(&**hist),
            HistOrFloat::Float(_) => None,
        })
    }

    fn any_hist(&self) -> bool {
        self.hists().next().is_some()
    }

    /// The bytes a copy of its histograms holds.
    fn hist_bytes(&self) -> usize {
        self.hists().map(FloatHistogram::clone_bytes).sum()
    }
}

type LabelledRun<'a> = (&'a Vec<(String, String)>, Run<'a>);

fn float_run(points: &[(i64, f64)], from_ms: i64, to_ms: i64) -> Run<'_> {
    Run::Float(&points[kept_range(points, from_ms, to_ms)])
}

fn mixed_run(points: &[(i64, HistOrFloat)], from_ms: i64, to_ms: i64) -> Run<'_> {
    Run::Mixed(&points[kept_range(points, from_ms, to_ms)])
}

/// Every series of `entry` and its points in `[from, to]`.
fn entry_runs(entry: &Entry, from_ms: i64, to_ms: i64) -> Vec<LabelledRun<'_>> {
    entry
        .series
        .iter()
        .map(|(labels, points)| {
            let run = match points {
                Points::Float(points) => float_run(points, from_ms, to_ms),
                Points::Flat(all, range) => float_run(&all[range.clone()], from_ms, to_ms),
                Points::Mixed(points) => mixed_run(points, from_ms, to_ms),
            };
            (labels, run)
        })
        .collect()
}

/// Every series of `result` and its points in `[from, to]`; `None` when it
/// is not a matrix.
fn answer_runs(result: &QueryResult, from_ms: i64, to_ms: i64) -> Option<Vec<LabelledRun<'_>>> {
    match result {
        QueryResult::Matrix(items) => Some(
            items
                .iter()
                .map(|one| (&one.labels, float_run(&one.points, from_ms, to_ms)))
                .collect(),
        ),
        QueryResult::MatrixHist(items) => Some(
            items
                .iter()
                .map(|one| (&one.labels, mixed_run(&one.points, from_ms, to_ms)))
                .collect(),
        ),
        _ => None,
    }
}

/// One series of a merge: where its kept and its new points are.
struct Joined {
    kept: Option<usize>,
    new: Option<usize>,
}

/// The series of a merge, in order (§5.3): each kept series with a point,
/// with the new series of the same labels, then each other new series with
/// a point. A kept series with no point leaves its new points to be placed
/// in the new series' order.
fn joined(kept: &[LabelledRun<'_>], new: &[LabelledRun<'_>]) -> Vec<Joined> {
    let mut used = vec![false; new.len()];
    let index: HashMap<&Vec<(String, String)>, usize> = new
        .iter()
        .enumerate()
        .rev()
        .map(|(at, (labels, _))| (*labels, at))
        .collect();
    let mut out: Vec<Joined> = Vec::with_capacity(kept.len().max(new.len()));
    for (at_kept, (labels, run)) in kept.iter().enumerate() {
        if run.len() == 0 {
            continue;
        }
        let at_new = index.get(*labels).copied().filter(|&at| !used[at]);
        if let Some(at) = at_new {
            used[at] = true;
        }
        out.push(Joined {
            kept: Some(at_kept),
            new: at_new,
        });
    }
    let alone = (0..new.len()).filter(|&at| !used[at] && new[at].1.len() > 0);
    out.extend(alone.map(|at| Joined {
        kept: None,
        new: Some(at),
    }));
    out
}

/// The kept points in `[start, c1]`, then the tail's (§5.3), in the order of
/// [`joined`]. The answer is `MatrixHist` when a histogram point remains.
/// `None` when the tail is not a matrix. Each output series is built once, at
/// its length, its labels cloned once, and the tail's freed as it is read.
pub fn merge(
    entry: &Entry,
    mut tail: QueryResult,
    start_ms: i64,
    end_ms: i64,
) -> Option<QueryResult> {
    let kept = entry_runs(entry, start_ms, end_ms.min(entry.c1_ms));
    let from_ms = start_ms.max(entry.c1_ms.saturating_add(1));
    let new = answer_runs(&tail, from_ms, end_ms)?;
    let any_hist = kept.iter().chain(&new).any(|(_, run)| run.any_hist());
    let order = joined(&kept, &new);
    let new_lengths: Vec<usize> = new.iter().map(|(_, run)| run.len()).collect();
    let mut out = Output::new(any_hist, order.len());
    for one in order {
        if request_memory::stopped() {
            break;
        }
        let kept = one.kept.map(|at| kept[at]);
        let length = kept.map_or(0, |(_, run)| run.len()) + one.new.map_or(0, |at| new_lengths[at]);
        let mut series = out.series(length);
        match kept {
            Some((_, Run::Float(run))) => series.floats(run.iter().copied()),
            Some((_, Run::Mixed(run))) => series.mixed(run.iter().cloned()),
            None => {}
        }
        let mut labels = Vec::new();
        if let Some(at) = one.new {
            match &mut tail {
                QueryResult::Matrix(items) => {
                    let added = &mut items[at];
                    labels = std::mem::take(&mut added.labels);
                    let points = std::mem::take(&mut added.points);
                    let range = kept_range(&points, from_ms, end_ms);
                    series.floats(points[range].iter().copied());
                }
                QueryResult::MatrixHist(items) => {
                    let added = &mut items[at];
                    labels = std::mem::take(&mut added.labels);
                    let mut points = std::mem::take(&mut added.points);
                    let range = kept_range(&points, from_ms, end_ms);
                    series.mixed(points.drain(range));
                }
                _ => {}
            }
        }
        if let Some((kept_labels, _)) = kept {
            labels = kept_labels.clone();
        }
        out.push(labels, series);
    }
    Some(out.finish())
}

/// The merge's answer, float or histogram, built series by series.
enum Output {
    Float(Vec<MatrixSeries>),
    Mixed(Vec<HistMatrixSeries>),
}

/// One output series' points, at the capacity it was counted to need.
enum OutSeries {
    Float(Vec<(i64, f64)>),
    Mixed(Vec<(i64, HistOrFloat)>),
}

impl Output {
    fn new(any_hist: bool, series: usize) -> Self {
        if any_hist {
            Output::Mixed(Vec::with_capacity(series))
        } else {
            Output::Float(Vec::with_capacity(series))
        }
    }

    fn series(&self, length: usize) -> OutSeries {
        match self {
            Output::Float(_) => OutSeries::Float(Vec::with_capacity(length)),
            Output::Mixed(_) => OutSeries::Mixed(Vec::with_capacity(length)),
        }
    }

    fn push(&mut self, labels: Vec<(String, String)>, series: OutSeries) {
        match (self, series) {
            (Output::Float(out), OutSeries::Float(points)) => {
                out.push(MatrixSeries { labels, points })
            }
            (Output::Mixed(out), OutSeries::Mixed(points)) => {
                out.push(HistMatrixSeries { labels, points })
            }
            _ => unreachable!("a series is built for its answer"),
        }
    }

    fn finish(self) -> QueryResult {
        match self {
            Output::Float(s) => QueryResult::Matrix(s),
            Output::Mixed(s) => QueryResult::MatrixHist(s),
        }
    }
}

impl OutSeries {
    fn floats(&mut self, points: impl Iterator<Item = (i64, f64)>) {
        match self {
            OutSeries::Float(v) => v.extend(points),
            OutSeries::Mixed(v) => v.extend(points.map(|(t, f)| (t, HistOrFloat::Float(f)))),
        }
    }

    fn mixed(&mut self, points: impl Iterator<Item = (i64, HistOrFloat)>) {
        match self {
            OutSeries::Float(v) => v.extend(points.map(|(t, x)| match x {
                HistOrFloat::Float(f) => (t, f),
                HistOrFloat::Hist(_) => unreachable!("no histogram point"),
            })),
            OutSeries::Mixed(v) => v.extend(points),
        }
    }
}

// -- the plan-shape gate (§5.9) ---------------------------------------------

/// `true` only when the plan uses no duration expression and every node and
/// selector is on the allow-list: a point at `t` depends only on samples in
/// a fixed-width window ending at `t − offset`, and its labels are decided
/// by that step alone.
pub fn shape_allowed(plan: &QueryPlan) -> bool {
    #[cfg(any(test, feature = "test-support"))]
    shape_probe::CALLS.with(|c| c.set(c.get() + 1));
    !plan.uses_duration_expr
        && plan.selectors.iter().all(selector_allowed)
        && node_allowed(&plan.root)
}

/// TEST SEAM (issue #989 step 2.2): the [`shape_allowed`] calls on this
/// thread. Test builds only.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod shape_probe {
    thread_local! {
        pub(super) static CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    /// The calls on this thread since the last [`reset`].
    pub fn calls() -> u64 {
        CALLS.with(|c| c.get())
    }

    /// Sets this thread's count to 0.
    pub fn reset() {
        CALLS.with(|c| c.set(0));
    }
}

fn selector_allowed(selector: &SelectorSpec) -> bool {
    selector.fetch.at_ms.is_none()
        && selector.at_ms.is_none()
        && !selector.anchored
        && !selector.smoothed
        && !selector.in_subquery
}

fn is_scalar(expr: &PlanExpr) -> bool {
    matches!(expr, PlanExpr::Scalar(_))
}

fn operand_allowed(expr: &PlanExpr) -> bool {
    is_scalar(expr) || node_allowed(expr)
}

fn node_allowed(expr: &PlanExpr) -> bool {
    match expr {
        PlanExpr::Selector(_) | PlanExpr::Scalar(_) => true,
        PlanExpr::RangeFn { source, .. } | PlanExpr::OverTime { source, .. } => {
            matches!(source, RangeSource::Selector(_))
        }
        PlanExpr::OverTimeParam { source, args, .. } => {
            matches!(source, RangeSource::Selector(_)) && args.iter().all(|a| is_scalar(a))
        }
        PlanExpr::Aggregate {
            op, expr, param, ..
        } => {
            matches!(
                op,
                AggOp::Sum
                    | AggOp::Avg
                    | AggOp::Min
                    | AggOp::Max
                    | AggOp::Count
                    | AggOp::Topk
                    | AggOp::Bottomk
            ) && param.as_deref().is_none_or(is_scalar)
                && node_allowed(expr)
        }
        PlanExpr::Binary { lhs, rhs, fill, .. } => {
            *fill == FillValues::default() && operand_allowed(lhs) && operand_allowed(rhs)
        }
        PlanExpr::SetOp { op, lhs, rhs, .. } => {
            matches!(op, SetOp::And | SetOp::Unless) && node_allowed(lhs) && node_allowed(rhs)
        }
        PlanExpr::HistogramQuantile { quantile, expr, .. } => {
            is_scalar(quantile) && node_allowed(expr)
        }
        _ => false,
    }
}

// -- the hit and miss paths (§5.2) ------------------------------------------

/// One range request, as the cache sees it.
pub struct RangeRequest<'a> {
    pub key: CacheKey,
    /// The raw query text the annotations render against.
    pub query: &'a str,
    pub params: MetricQueryParams,
    pub facts: PlanFacts,
    /// `now − retention_days·1 d + 1 d`; `None` when the retention is not
    /// known yet.
    pub retention_floor_ms: Option<i64>,
    /// The label cache's last sweep for the tenant, `None` when cold.
    pub sweep_time_ms: Option<i64>,
}

/// What an evaluation charged and how it read (issue #810).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvalFacts {
    /// The sample rows it materialised.
    pub charged: u64,
    pub reads: ReadMix,
    /// Read and evaluated raw for native histograms (D9).
    pub raw: bool,
}

impl EvalFacts {
    /// An evaluation with no routed read.
    pub fn unrouted(charged: u64) -> Self {
        EvalFacts {
            charged,
            reads: ReadMix::Unrouted,
            raw: false,
        }
    }
}

/// An evaluation's answer: the result, its annotations, and its facts.
pub type Evaluated = (QueryResult, Annotations, EvalFacts);

/// What a request is answered with.
pub struct Answer {
    pub result: QueryResult,
    pub annotations: Annotations,
    pub outcome: Outcome,
    /// `X-Pulsus-Read-Cache`.
    pub header: Header,
    /// `X-Pulsus-Read-Cache-Through`: the last point kept, on `hit` and
    /// `miss` when anything is kept.
    pub through_ms: Option<i64>,
}

/// Answers `req` from the cache when it can, else from `full`. `tail` is
/// evaluated over the points after an entry's last kept one. The caller's
/// error, if any, is the answer, as it is without the cache.
pub async fn answer_range<E, F, FF, T, TF>(
    cache: &ReadCache,
    req: RangeRequest<'_>,
    full: F,
    tail: T,
    attempt_ok: &(dyn Fn() -> bool + Send + Sync),
) -> Result<Answer, E>
where
    F: FnOnce(MetricQueryParams) -> FF,
    FF: Future<Output = Result<Evaluated, E>>,
    T: FnOnce(MetricQueryParams) -> TF,
    TF: Future<Output = Result<Evaluated, E>>,
    E: From<CopyPastLimit>,
{
    let g0 = cache.generation();
    // The generation the miss path stores under: `g0`, or the one read
    // after a hit found a clear had run.
    let mut generation = g0;
    let params = req.params.clone();
    let refuse = |reason: BypassReason| {
        cache.count(Header::Bypass, Some(reason));
    };
    if let Some(reason) = refusal(&req) {
        refuse(reason);
        return bypass_full(full, params, reason).await;
    }
    let now = cache.now_ms();
    let view_ms = now.min(req.sweep_time_ms.unwrap_or(now));
    let res = req.key.resolution_ms;
    // `W`, read before the evaluation.
    let watermark = if res > 0 { cache.watermark(res) } else { None };
    // Issue #836: no point past the answer's last answered step is kept.
    let through = |answer: &QueryResult| {
        keep_through(view_ms, req.facts.reach_ms, &params, res, watermark)
            .filter(|_| matches!(answer, QueryResult::Matrix(_) | QueryResult::MatrixHist(_)))
            .and_then(|c1| last_answered(answer).map(|t| c1.min(t)))
    };

    if let Some((entry, eg, tail_p)) = hit_candidate(cache.lookup_at(&req.key), cache, &params, now)
    {
        #[cfg(test)]
        if let Some(hook) = &cache.after_lookup {
            hook(cache);
        }
        // A hit is served only while no clear has run since the lookup,
        // checked with no await between (#835: routed or not).
        if cache.identity_fresh() && cache.generation() == eg {
            #[cfg(test)]
            if let Some(hook) = &cache.after_check {
                hook(cache);
            }
            return hit(cache, &req, &entry, eg, tail_p, tail, attempt_ok, view_ms).await;
        }
        generation = cache.generation();
    }

    // Issue #917 stage 3: no usable entry here; another server's, copied.
    if let Some(peers) = cache.peers.as_deref()
        && let Some(ids) = cache.fresh_identity()
    {
        let started = std::time::Instant::now();
        let gp = cache.generation();
        let accept = |e: &Entry| {
            e.c0_ms <= params.start_ms
                && params.start_ms <= e.c1_ms
                && cache.now_ms() - e.first_fill_ms < ENTRY_MAX_AGE_MS
        };
        let ask = PeerAsk {
            key: &req.key,
            start_ms: params.start_ms,
            identity: &ids[..],
            allowance: cache.share_bytes(),
            accept: &accept,
            view: params.peer_view.clone(),
        };
        let asked = peers.ask(ask).await;
        let asked = match asked {
            Ok(asked) => asked,
            Err(past) => {
                cache
                    .metrics
                    .lookup_seconds
                    .observe(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
                return Err(E::from(past));
            }
        };
        let copied = match asked {
            Some((entry, _hold))
                if cache.fresh_identity().as_deref() == Some(&*ids) && cache.generation() == gp =>
            {
                match cache.keep_copy(req.key.clone(), entry, gp) {
                    (_, StoreOutcome::Stale) => None,
                    (entry, _) => Some(entry),
                }
            }
            // No copy, or one refused here after the ask counted it `ok`.
            _ => None,
        };
        cache
            .metrics
            .lookup_seconds
            .observe(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
        if let Some(entry) = copied {
            cache.metrics.copies.fetch_add(1, Ordering::Relaxed);
            let tail_p = MetricQueryParams {
                start_ms: entry.c1_ms + params.step_ms,
                end_ms: params.end_ms,
                step_ms: params.step_ms,
                peer_view: params.peer_view.clone(),
            };
            return hit(cache, &req, &entry, gp, tail_p, tail, attempt_ok, view_ms).await;
        }
    }

    let (result, annotations, full_facts) = full(params.clone()).await?;
    // #835: an answer is kept only with no annotation, when it was not read
    // raw, and when its reads are not mixed.
    let keepable = annotations.is_empty() && !full_facts.raw && full_facts.reads != ReadMix::Mixed;
    let mut stored_through = None;
    if attempt_ok()
        && keepable
        && cache.fills_allowed(view_ms)
        && cache.identity_fresh()
        && let Some(c1) = through(&result)
        && let Some(uncopied) = Uncopied::of_answer(&result, params.start_ms, c1, now)
        && let StoreOutcome::Published { through } = cache.store_copied(
            req.key.clone(),
            cache.copy(&req.key, &uncopied).await,
            full_facts.reads,
            generation,
        )
    {
        stored_through = through;
    }
    let header = if stored_through.is_some() {
        cache.count(Header::Miss, None);
        Header::Miss
    } else {
        cache.count(Header::Bypass, Some(BypassReason::NoFill));
        Header::Bypass
    };
    Ok(Answer {
        result,
        annotations,
        outcome: Outcome::Miss,
        header,
        through_ms: stored_through,
    })
}

/// A hit (#835): the tail's one read merged with the kept points, refused
/// only by the tail's own error. Stored when the tail has no annotation,
/// was not read raw, and adds kept points: the entry's points then the
/// tail's, or the request's own range when that is over the tenant share.
#[allow(clippy::too_many_arguments)]
async fn hit<E, T, TF>(
    cache: &ReadCache,
    req: &RangeRequest<'_>,
    entry: &Entry,
    eg: u64,
    tail_p: MetricQueryParams,
    tail: T,
    attempt_ok: &(dyn Fn() -> bool + Send + Sync),
    view_ms: i64,
) -> Result<Answer, E>
where
    T: FnOnce(MetricQueryParams) -> TF,
    TF: Future<Output = Result<Evaluated, E>>,
{
    let params = &req.params;
    // The generation read with the entry under the store's lock: a clear at
    // any moment after the lookup makes the store `Stale`.
    let g0 = eg;
    let (tail_result, tail_ann, tail_facts) = if tail_p.start_ms > tail_p.end_ms {
        (
            QueryResult::Matrix(Vec::new()),
            Annotations::new(),
            EvalFacts::unrouted(0),
        )
    } else {
        tail(tail_p).await?
    };
    let res = req.key.resolution_ms;
    let watermark = if res > 0 { cache.watermark(res) } else { None };
    let matrix = matches!(
        tail_result,
        QueryResult::Matrix(_) | QueryResult::MatrixHist(_)
    );
    // Issue #836: no point past the request's last answered step, the
    // tail's last or, with none, the kept points' end.
    let answered = last_answered(&tail_result).map_or(entry.c1_ms, |t| t.max(entry.c1_ms));
    let through = keep_through(view_ms, req.facts.reach_ms, params, res, watermark)
        .filter(|_| matrix)
        .map(|c1| c1.min(answered));
    let keepable = tail_ann.is_empty() && !tail_facts.raw;
    // Copied before the merge takes the tail's points.
    let grown = through
        .filter(|_| keepable)
        .and_then(|c1| Uncopied::grown(entry, &tail_result, c1));
    let grown = match grown {
        Some(uncopied) => Some(cache.copy(&req.key, &uncopied).await),
        None => None,
    }
    .filter(|copied| matches!(copied, Copied::Entry(_)));
    let answer = if matrix {
        merge(entry, tail_result, params.start_ms, params.end_ms)
            .unwrap_or(QueryResult::Matrix(Vec::new()))
    } else {
        tail_result
    };
    // Issue #990: a merge told to stop is not used.
    request_memory::pause().await;
    #[cfg(test)]
    if let Some(hook) = &cache.after_merge {
        hook(cache);
    }
    let stored = if keepable
        && attempt_ok()
        && cache.fills_allowed(view_ms)
        && cache.identity_fresh()
        && let Some(c1) = through
        && c1 > entry.c1_ms
    {
        let copied = match grown {
            Some(copied) => Some(copied),
            None => match Uncopied::of_answer(&answer, params.start_ms, c1, entry.first_fill_ms) {
                Some(uncopied) => Some(cache.copy(&req.key, &uncopied).await),
                None => None,
            },
        };
        copied.map(|copied| cache.store_copied(req.key.clone(), copied, entry.reads, g0))
    } else {
        None
    };
    let through_ms = match stored {
        Some(StoreOutcome::Published { through })
        | Some(StoreOutcome::NotPublished { through }) => through,
        // A clear after the lookup: the merge is answered, not stored.
        Some(StoreOutcome::Stale) => None,
        None if cache.generation() == g0 => cache.kept_through(&req.key),
        None => None,
    };
    cache.count(Header::Hit, None);
    Ok(Answer {
        result: answer,
        annotations: tail_ann,
        outcome: Outcome::Hit,
        header: Header::Hit,
        through_ms,
    })
}

/// Issue #914: the `undetermined` entry of a `miss` on a server with other
/// servers listed: a local miss can copy another server's entry, and then
/// evaluates only the steps after it.
pub const PEER_ENTRY: &str =
    "read cache: another server may hold these points; then only the steps after them are read";

/// Issue #914: what the cache would do with a range request now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangePreview {
    /// Refused for the reason; the whole range is evaluated.
    Bypass(BypassReason),
    /// No usable entry; the whole range is evaluated.
    Miss,
    /// An entry's kept points serve the range's start; `tail` is evaluated.
    Hit { tail: MetricQueryParams },
    /// An entry's kept points serve the whole range; nothing is evaluated.
    Covered,
}

impl RangePreview {
    /// The `read_cache` value of an explain-only answer.
    pub fn label(&self) -> String {
        match self {
            RangePreview::Bypass(r) => format!("bypass:{}", r.as_str()),
            RangePreview::Miss => "miss".to_string(),
            RangePreview::Hit { .. } => "hit".to_string(),
            RangePreview::Covered => "covered".to_string(),
        }
    }
}

/// Issue #914: [`answer_range`]'s decision for `req`, with nothing counted,
/// stored, evicted or made recent. No other server is asked for its entry.
pub fn preview_range(cache: &ReadCache, req: &RangeRequest<'_>) -> RangePreview {
    if let Some(reason) = refusal(req) {
        return RangePreview::Bypass(reason);
    }
    let params = &req.params;
    let now = cache.now_ms();
    match hit_candidate(cache.peek_at(&req.key), cache, params, now) {
        Some((_, eg, tail)) if cache.identity_fresh() && cache.generation() == eg => {
            if tail.start_ms > params.end_ms {
                RangePreview::Covered
            } else {
                RangePreview::Hit { tail }
            }
        }
        _ => RangePreview::Miss,
    }
}

/// Why [`answer_range`] does not use the cache for `req`: its shape, or a
/// read below the retention floor; `None` when it may.
fn refusal(req: &RangeRequest<'_>) -> Option<BypassReason> {
    if !req.facts.shape_allowed {
        return Some(BypassReason::Shape);
    }
    let retention_ok = req
        .retention_floor_ms
        .is_some_and(|floor| req.facts.oldest_input_ms >= floor);
    if !retention_ok {
        return Some(BypassReason::Retention);
    }
    None
}

/// The entry `found` under a request's key, when its kept points serve the
/// request's start, with the generation read under the lookup's lock and
/// the tail evaluated after the kept points.
fn hit_candidate(
    found: Option<(Kept, u64)>,
    cache: &ReadCache,
    params: &MetricQueryParams,
    now: i64,
) -> Option<(Kept, u64, MetricQueryParams)> {
    let (entry, eg) = found?;
    let usable = entry.c0_ms <= params.start_ms
        && params.start_ms <= entry.c1_ms + params.step_ms
        && now - entry.first_fill_ms < ENTRY_MAX_AGE_MS
        && cache.identity_fresh();
    if !usable {
        return None;
    }
    let tail = MetricQueryParams {
        start_ms: entry.c1_ms + params.step_ms,
        end_ms: params.end_ms,
        step_ms: params.step_ms,
        peer_view: params.peer_view.clone(),
    };
    Some((entry, eg, tail))
}

/// A range request through the cache, evaluated by `engine`. Nothing is
/// stored once `engine` has a server failure, read after each evaluation
/// (issue #803).
pub async fn answer_range_on(
    cache: &ReadCache,
    engine: &MetricsEngine,
    tenant: &Tenant,
    expr: &Expr,
    whole: &WholeRequest,
    req: RangeRequest<'_>,
) -> Result<Answer, ReadError> {
    let eval = |asked: MetricQueryParams| async move {
        let (result, annotations, facts) = engine.query_whole(tenant, expr, whole, &asked).await?;
        let facts = EvalFacts {
            charged: facts.charged_samples,
            reads: facts.reads,
            raw: facts.raw,
        };
        Ok::<_, ReadError>((result, annotations, facts))
    };
    answer_range(cache, req, eval, eval, &|| {
        engine.server_failure().is_none()
    })
    .await
}

async fn bypass_full<E, F, FF>(
    full: F,
    params: MetricQueryParams,
    reason: BypassReason,
) -> Result<Answer, E>
where
    F: FnOnce(MetricQueryParams) -> FF,
    FF: Future<Output = Result<Evaluated, E>>,
{
    let (result, annotations, _facts) = full(params).await?;
    Ok(Answer {
        result,
        annotations,
        outcome: Outcome::Bypass(reason),
        header: Header::Bypass,
        through_ms: None,
    })
}

// -- the poll (§5.5) ---------------------------------------------------------

#[derive(Debug, Row, Serialize, Deserialize)]
struct LagRow {
    lag_s: u64,
}

#[derive(Debug, Row, Serialize, Deserialize)]
struct WatermarkRow {
    level: u32,
    shard: u32,
    watermark_ms: i64,
}

#[derive(Debug, Row, Serialize, Deserialize)]
struct IdentityRow {
    ids: Vec<String>,
}

/// P1: the worst replica lag of the metrics tables.
pub fn lag_sql(cluster: &str, db: &str) -> String {
    format!(
        "SELECT max(absolute_delay) AS lag_s FROM clusterAllReplicas({}, system.replicas) \
         WHERE database = {} AND startsWith(table, 'metric_') SETTINGS skip_unavailable_shards = 1, {}",
        ch_string(cluster),
        ch_string(db),
        replica_connect_timeout_clause()
    )
}

/// P2: every level's run-row watermark, per shard; `None` with no level.
/// Each arm is `(level, table, from)`: the level's position in the level
/// list, its table, and the watermark its read starts from (issue #917
/// stage 0), `None` to read it whole.
pub fn watermark_sql(
    db: &str,
    arms: &[(usize, &str, Option<i64>)],
    clustered: bool,
) -> Option<String> {
    if arms.is_empty() {
        return None;
    }
    let shard = if clustered {
        "_shard_num"
    } else {
        "toUInt32(1)"
    };
    Some(
        arms.iter()
            .map(|&(i, t, from)| marker_arm(db, i, t, from, shard))
            .collect::<Vec<_>>()
            .join(" UNION ALL "),
    )
}

/// Issue #989 step 6.1: one level's watermark arm of [`watermark_sql`].
fn marker_arm(db: &str, i: usize, table: &str, from: Option<i64>, shard: &str) -> String {
    let from = std::fmt::from_fn(move |f| match from {
        Some(w) => write!(f, " AND t_end >= {w}"),
        None => Ok(()),
    });
    super::render::tenancy::sql_text(format_args!(
        "SELECT toUInt32({i}) AS level, toUInt32({shard}) AS shard, max(t_end) AS watermark_ms \
         FROM {db}.{table} WHERE {}{from} GROUP BY level, shard",
        super::render::tenancy::SHARED_MARKERS
    ))
}

/// P3: the database identity set.
pub fn identity_sql(cluster: Option<&str>, db: &str) -> String {
    match cluster {
        Some(cluster) => format!(
            "SELECT arraySort(groupUniqArray(toString(uuid))) AS ids \
             FROM clusterAllReplicas({}, system.databases) WHERE name = {} \
             SETTINGS skip_unavailable_shards = 1, {}",
            ch_string(cluster),
            ch_string(db),
            replica_connect_timeout_clause()
        ),
        None => format!(
            "SELECT arraySort(groupUniqArray(toString(uuid))) AS ids \
             FROM system.databases WHERE name = {}",
            ch_string(db)
        ),
    }
}

/// The settings of every statement the poll sends: a `log_comment` naming
/// the task, which no request id (32 hex characters) can be taken for.
pub fn poll_settings() -> QuerySettings {
    QuerySettings::new().set("log_comment", "background:read-cache-poll")
}

async fn fetch<R: pulsus_clickhouse::ChRow>(
    client: &ChClient,
    sql: &str,
) -> Result<Vec<R>, pulsus_clickhouse::ChError> {
    use futures::StreamExt;
    let mut stream = client.query_stream::<R>(sql, &poll_settings()).await?;
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row?);
    }
    Ok(out)
}

/// Where a level's read starts (issue #917 stage 0): the least of its
/// shards' last watermarks, `None` (read whole) while any shard has none.
fn level_from(last: &[(String, u32, i64)], table: &str, shards: u32) -> Option<i64> {
    (1..=shards)
        .map(|s| {
            last.iter()
                .find(|(t, sh, _)| t == table && *sh == s)
                .map(|(_, _, w)| *w)
        })
        .collect::<Option<Vec<i64>>>()?
        .into_iter()
        .min()
}

/// One poll attempt on `client`'s binding: P1, P2, P3. Saves nothing; the
/// first error ends it. P2 reads each level from `last`, the watermarks the
/// last poll read; a level with a shard that returns no row from there is
/// read whole again before the attempt ends.
async fn poll_attempt(
    now: &(dyn Fn() -> i64 + Send + Sync),
    client: &ChClient,
    db: &str,
    cluster: Option<&str>,
    levels: Option<Arc<Levels>>,
    last: &[(String, u32, i64)],
) -> Result<PollRead, ChError> {
    let lag = match cluster {
        Some(c) => {
            let at = now();
            let rows = fetch::<LagRow>(client, &lag_sql(c, db)).await?;
            Some((at, rows.first().map_or(0, |r| r.lag_s)))
        }
        None => None,
    };
    let mut watermarks = None;
    let mut shard_watermarks = Vec::new();
    if let Some(lv) = levels.filter(|l| !l.levels.is_empty()) {
        let shards = lv.shards.max(1);
        let arms: Vec<(usize, &str, Option<i64>)> = lv
            .levels
            .iter()
            .enumerate()
            .map(|(i, l)| (i, l.table.as_str(), level_from(last, &l.table, shards)))
            .collect();
        if let Some(sql) = watermark_sql(db, &arms, cluster.is_some()) {
            let at = now();
            let mut rows = fetch::<WatermarkRow>(client, &sql).await?;
            // A bounded level with a shard that returned no row was
            // truncated or rebuilt, or its newest run row left by TTL.
            let again: Vec<(usize, &str, Option<i64>)> = arms
                .iter()
                .filter(|(i, _, from)| {
                    from.is_some()
                        && (1..=shards)
                            .any(|s| !rows.iter().any(|r| r.level as usize == *i && r.shard == s))
                })
                .map(|&(i, t, _)| (i, t, None))
                .collect();
            if let Some(sql) = watermark_sql(db, &again, cluster.is_some()) {
                let whole = fetch::<WatermarkRow>(client, &sql).await?;
                rows.retain(|r| !again.iter().any(|(i, _, _)| r.level as usize == *i));
                rows.extend(whole);
            }
            shard_watermarks = rows
                .iter()
                .filter_map(|r| {
                    lv.levels
                        .get(r.level as usize)
                        .map(|l| (l.table.clone(), r.shard, r.watermark_ms))
                })
                .collect();
            let wms = lv
                .levels
                .iter()
                .enumerate()
                .map(|(i, level)| {
                    let wm = (1..=shards)
                        .map(|s| {
                            rows.iter()
                                .find(|r| r.level as usize == i && r.shard == s)
                                .map_or(0, |r| r.watermark_ms)
                        })
                        .min()
                        .unwrap_or(0);
                    (level.res_ms, wm)
                })
                .collect();
            watermarks = Some((at, wms));
        }
    }
    let started = now();
    let rows = fetch::<IdentityRow>(client, &identity_sql(cluster, db)).await?;
    Ok(PollRead {
        lag,
        watermarks,
        shard_watermarks,
        identity: (
            started,
            rows.into_iter().next().map_or_else(Vec::new, |r| r.ids),
        ),
    })
}

/// One poll: P1 (clustered), P2, P3, as one read request. Only an attempt
/// that succeeds saves anything, and it saves all three together.
pub async fn poll_once(
    cache: &ReadCache,
    client: &ChClient,
    db: &str,
    cluster: Option<&str>,
    levels: &LevelSlot,
) {
    let now = || cache.now_ms();
    let now = &now;
    let last = cache.shard_watermarks();
    let last = &last;
    let read = client
        .run_read_request(
            |avoid| async move {
                client.rebind_avoiding(avoid);
                let result = poll_attempt(now, client, db, cluster, levels.get(), last).await;
                Attempt {
                    result,
                    failure: client.server_failure(),
                }
            },
            ChError::from,
        )
        .await;
    match read {
        Ok(read) => cache.commit_poll(read),
        Err(err) => {
            cache.record_poll_failure();
            tracing::warn!(error = %err, "read cache: poll failed; nothing it read is saved");
        }
    }
}

/// The poll loop: every [`POLL_INTERVAL`], the first at once.
pub fn spawn_poll_loop(
    cache: Arc<ReadCache>,
    client: ChClient,
    db: String,
    cluster: Option<String>,
    levels: Arc<LevelSlot>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(POLL_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            poll_once(&cache, &client, &db, cluster.as_deref(), &levels).await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, AtomicUsize};

    const VIEW_MS: i64 = 10_000_000_000;

    struct Rig {
        cache: ReadCache,
        clock: Arc<AtomicI64>,
    }

    fn rig_with(budget: u64, share: u8, clustered: bool) -> Rig {
        let clock = Arc::new(AtomicI64::new(VIEW_MS));
        let clock_read = Arc::clone(&clock);
        let cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: budget,
            tenant_share_pct: share,
            clustered,
        })
        .with_clock(move || clock_read.load(Ordering::SeqCst));
        Rig { cache, clock }
    }

    /// A single-node cache with a fresh identity read.
    fn rig() -> Rig {
        let rig = rig_with(64 * 1024 * 1024, 50, false);
        rig.cache.record_identity(VIEW_MS, vec!["db".to_string()]);
        rig
    }

    impl Rig {
        fn now(&self) -> i64 {
            self.clock.load(Ordering::SeqCst)
        }
        fn advance(&self, ms: i64) {
            self.clock.fetch_add(ms, Ordering::SeqCst);
        }
        fn refresh_identity(&self) {
            self.cache
                .record_identity(self.now(), vec!["db".to_string()]);
        }
    }

    fn tenant(name: &str) -> Tenant {
        if name.is_empty() {
            Tenant::from_header(None, false).expect("the empty tenant")
        } else {
            let header = axum_header(name);
            Tenant::from_header(Some(&header), false).expect("a tenant")
        }
    }

    fn axum_header(name: &str) -> http::HeaderValue {
        http::HeaderValue::from_str(name).expect("a header value")
    }

    fn params(start: i64, end: i64, step: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: start,
            end_ms: end,
            step_ms: step,
            peer_view: None,
        }
    }

    fn key_for(query: &str, params: &MetricQueryParams) -> CacheKey {
        CacheKey::new(tenant(""), query, params, 300_000, None)
    }

    fn allowed() -> PlanFacts {
        PlanFacts {
            shape_allowed: true,
            oldest_input_ms: 0,
            reach_ms: 0,
        }
    }

    fn request<'a>(query: &'a str, params: MetricQueryParams) -> RangeRequest<'a> {
        RangeRequest {
            key: key_for(query, &params),
            query,
            params,
            facts: allowed(),
            retention_floor_ms: Some(i64::MIN),
            sweep_time_ms: None,
        }
    }

    /// A one-series matrix over the grid of `p`, value `base + t / 1000`.
    fn grid_matrix(params: &MetricQueryParams, base: f64) -> QueryResult {
        let mut points = Vec::new();
        let mut at_ms = params.start_ms;
        while at_ms <= params.end_ms {
            points.push((at_ms, base + (at_ms / 1000) as f64));
            at_ms += params.step_ms;
        }
        QueryResult::Matrix(vec![MatrixSeries {
            labels: vec![("job".to_string(), "x".to_string())],
            points,
        }])
    }

    /// Counts and answers the full and tail evaluations.
    #[derive(Default)]
    struct Calls {
        full: AtomicUsize,
        tail: AtomicUsize,
        /// Issue #917 stage 3: each tail evaluation's `start`.
        tail_starts: Mutex<Vec<i64>>,
    }

    type R = Result<Evaluated, ()>;

    /// `run_with`, returning the result. A full or tail evaluation whose
    /// charge passes `cap` is refused with `Err`, as the engine's budget
    /// refuses it.
    #[allow(clippy::too_many_arguments)]
    async fn try_run_with(
        rig: &Rig,
        calls: &Calls,
        req: RangeRequest<'_>,
        full_ann: Annotations,
        full_charge: u64,
        tail_ann: Annotations,
        tail_charge: u64,
        cap: u64,
        during_tail: impl FnOnce(),
    ) -> Result<Answer, ()> {
        let full = |asked: MetricQueryParams| {
            calls.full.fetch_add(1, Ordering::SeqCst);
            async move {
                if full_charge > cap {
                    return Err(());
                }
                R::Ok((
                    grid_matrix(&asked, 0.0),
                    full_ann,
                    EvalFacts::unrouted(full_charge),
                ))
            }
        };
        let tail = |asked: MetricQueryParams| {
            calls.tail.fetch_add(1, Ordering::SeqCst);
            lock(&calls.tail_starts).push(asked.start_ms);
            during_tail();
            async move {
                if tail_charge > cap {
                    return Err(());
                }
                R::Ok((
                    grid_matrix(&asked, 0.0),
                    tail_ann,
                    EvalFacts::unrouted(tail_charge),
                ))
            }
        };
        answer_range(&rig.cache, req, full, tail, &always).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_with(
        rig: &Rig,
        calls: &Calls,
        req: RangeRequest<'_>,
        full_ann: Annotations,
        full_charge: u64,
        tail_ann: Annotations,
        tail_charge: u64,
        during_tail: impl FnOnce(),
    ) -> Answer {
        try_run_with(
            rig,
            calls,
            req,
            full_ann,
            full_charge,
            tail_ann,
            tail_charge,
            u64::MAX,
            during_tail,
        )
        .await
        .expect("answered")
    }

    fn counts(calls: &Calls) -> (usize, usize) {
        (
            calls.tail.load(Ordering::SeqCst),
            calls.full.load(Ordering::SeqCst),
        )
    }

    fn info(text: &str) -> Annotations {
        let mut annotations = Annotations::new();
        annotations.info_at(0, text);
        annotations
    }

    async fn run(rig: &Rig, calls: &Calls, req: RangeRequest<'_>) -> Answer {
        run_with(
            rig,
            calls,
            req,
            Annotations::new(),
            10,
            Annotations::new(),
            10,
            || {},
        )
        .await
    }

    /// A two-hour range at 15 s, ending `ago` before the rig's clock.
    fn window(rig: &Rig, ago: i64) -> MetricQueryParams {
        let end = (rig.now() - ago).div_euclid(15_000) * 15_000;
        params(end - 7_200_000, end, 15_000)
    }

    fn shifted(range: &MetricQueryParams, by: i64) -> MetricQueryParams {
        params(range.start_ms + by, range.end_ms + by, range.step_ms)
    }

    /// The attempt guard of a request whose server never failed.
    fn always() -> bool {
        true
    }

    fn published(outcome: StoreOutcome) -> bool {
        matches!(outcome, StoreOutcome::Published { .. })
    }

    // --- §5.4: what is kept --------------------------------------------------

    #[test]
    fn u1_raw_keeps_to_the_last_grid_point_four_minutes_old() {
        let range = params(0, VIEW_MS, 15_000);
        let want = (VIEW_MS - 240_000).div_euclid(15_000) * 15_000;
        assert_eq!(keep_through(VIEW_MS, 0, &range, 0, None), Some(want));
    }

    #[test]
    fn u2_a_level_keeps_to_its_watermark_less_reach_and_width() {
        let range = params(0, VIEW_MS, 15_000);
        let watermark_ms = VIEW_MS - 400_000;
        let want = (watermark_ms - 300_000 - 60_000).div_euclid(15_000) * 15_000;
        assert_eq!(
            keep_through(VIEW_MS, 300_000, &range, 60_000, Some(watermark_ms)),
            Some(want)
        );
    }

    #[test]
    fn u3_a_level_keeps_nothing_past_the_last_bucket_before_t_last() {
        let range = params(0, VIEW_MS - 500_000, 600_000);
        let t_last = (VIEW_MS - 500_000).div_euclid(600_000) * 600_000;
        let gl = t_last.div_euclid(60_000) * 60_000;
        assert!(VIEW_MS - SETTLE_MS > gl, "V − S and W both exceed gl");
        let want = (gl - 60_000).div_euclid(600_000) * 600_000;
        assert_eq!(
            keep_through(VIEW_MS, 0, &range, 60_000, Some(VIEW_MS - 100_000)),
            Some(want)
        );
    }

    // --- §5.3: the merge -----------------------------------------------------

    fn labels(name: &str) -> Vec<(String, String)> {
        vec![("s".to_string(), name.to_string())]
    }

    #[test]
    fn u4_merge_keeps_continuing_series_and_drops_series_out_of_range() {
        let entry = Entry {
            series: vec![
                (
                    labels("a"),
                    Points::Float(vec![(0, 1.0), (10, 2.0), (20, 3.0)]),
                ),
                (labels("b"), Points::Float(vec![(0, 9.0)])),
            ],
            c0_ms: 0,
            c1_ms: 20,
            first_fill_ms: 0,
            bytes: 0,
            reads: ReadMix::Unrouted,
        };
        let tail = QueryResult::Matrix(vec![
            MatrixSeries {
                labels: labels("a"),
                points: vec![(30, 4.0)],
            },
            MatrixSeries {
                labels: labels("c"),
                points: vec![(30, 7.0)],
            },
        ]);
        let merged = merge(&entry, tail, 10, 30);
        assert!(
            matches!(merged, Some(QueryResult::Matrix(_))),
            "a float matrix: {merged:?}"
        );
        let Some(QueryResult::Matrix(mut items)) = merged else {
            unreachable!()
        };
        items.sort_by(|a, b| a.labels.cmp(&b.labels));
        assert_eq!(
            items,
            vec![
                MatrixSeries {
                    labels: labels("a"),
                    points: vec![(10, 2.0), (20, 3.0), (30, 4.0)],
                },
                MatrixSeries {
                    labels: labels("c"),
                    points: vec![(30, 7.0)],
                },
            ]
        );
    }

    fn hist() -> Box<FloatHistogram> {
        Box::new(
            pulsus_model::NativeHistogram {
                counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0,
                count: 1,
                sum: 1.0,
                positive_spans: vec![pulsus_model::Span {
                    offset: 0,
                    length: 1,
                }],
                negative_spans: vec![],
                positive_buckets: vec![1],
                negative_buckets: vec![],
                custom_values: vec![],
            }
            .to_float(),
        )
    }

    #[test]
    fn u5_a_histogram_point_makes_the_answer_matrix_hist_only_while_in_range() {
        let entry = Entry {
            series: vec![(labels("a"), Points::Float(vec![(0, 1.0), (10, 2.0)]))],
            c0_ms: 0,
            c1_ms: 10,
            first_fill_ms: 0,
            bytes: 0,
            reads: ReadMix::Unrouted,
        };
        let tail = || {
            QueryResult::MatrixHist(vec![HistMatrixSeries {
                labels: labels("a"),
                points: vec![(20, HistOrFloat::Hist(hist()))],
            }])
        };
        let merged = merge(&entry, tail(), 0, 20);
        assert!(
            matches!(merged, Some(QueryResult::MatrixHist(_))),
            "MatrixHist, got {merged:?}"
        );
        if let Some(QueryResult::MatrixHist(items)) = merged {
            assert_eq!(items.len(), 1);
            assert_eq!(
                items[0].points[..2],
                [(0, HistOrFloat::Float(1.0)), (10, HistOrFloat::Float(2.0))]
            );
            assert!(matches!(items[0].points[2], (20, HistOrFloat::Hist(_))));
        }
        let mixed = Entry {
            series: vec![(
                labels("a"),
                Points::Mixed(vec![
                    (0, HistOrFloat::Hist(hist())),
                    (10, HistOrFloat::Float(2.0)),
                ]),
            )],
            ..entry
        };
        let float_tail = QueryResult::Matrix(vec![MatrixSeries {
            labels: labels("a"),
            points: vec![(20, 3.0)],
        }]);
        assert_eq!(
            merge(&mixed, float_tail, 10, 20),
            Some(QueryResult::Matrix(vec![MatrixSeries {
                labels: labels("a"),
                points: vec![(10, 2.0), (20, 3.0)],
            }]))
        );
    }

    // --- §5.6: limits ----------------------------------------------------------

    fn small_entry() -> Entry {
        Entry {
            series: vec![(labels("a"), Points::Float(vec![(0, 1.0)]))],
            c0_ms: 0,
            c1_ms: 0,
            first_fill_ms: 0,
            bytes: 0,
            reads: ReadMix::Unrouted,
        }
    }

    #[test]
    fn u8_a_tenant_past_its_share_loses_its_own_oldest_first() {
        let range = params(0, 0, 15_000);
        let key = |tenant_name: &str, query: &str| {
            CacheKey::new(tenant(tenant_name), query, &range, 300_000, None)
        };
        let entry = small_entry();
        let unit = charge(&key("a", "q1"), &entry);
        assert!(unit > 0, "an entry is charged");
        // Budget 1,000 for entries of 300, share 50 %, in the same ratio.
        let rig = rig_with(unit * 10 / 3, 50, false);
        let generation = rig.cache.generation();
        assert!(published(rig.cache.store(
            key("b", "q1"),
            entry.clone(),
            generation
        )));
        assert!(published(rig.cache.store(
            key("a", "q1"),
            entry.clone(),
            generation
        )));
        assert!(published(rig.cache.store(
            key("a", "q2"),
            entry.clone(),
            generation
        )));
        assert_eq!(rig.cache.snapshot().evictions_total, 0);
        assert!(published(rig.cache.store(
            key("a", "q3"),
            entry.clone(),
            generation
        )));
        assert!(
            rig.cache.lookup(&key("a", "q1")).is_none(),
            "a's oldest evicted"
        );
        assert!(rig.cache.lookup(&key("b", "q1")).is_some(), "b kept");
        assert!(rig.cache.lookup(&key("a", "q3")).is_some());
        let (total, _) = rig.cache.usage();
        assert!(total <= unit * 10 / 3, "total {total}");
        assert_eq!(rig.cache.snapshot().evictions_total, 1);
    }

    #[tokio::test]
    async fn u9_an_entry_first_filled_t_max_ago_is_evaluated_in_full() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 1_800_000);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        rig.advance(ENTRY_MAX_AGE_MS - 1);
        rig.refresh_identity();
        // Control: a millisecond inside T_max the entry still serves.
        let answer = run(&rig, &calls, request(query, range.clone())).await;
        assert_eq!(answer.outcome, Outcome::Hit, "control");
        rig.advance(1);
        rig.refresh_identity();
        assert_eq!(
            run(&rig, &calls, request(query, range)).await.outcome,
            Outcome::Miss
        );
    }

    fn warned(text: &str) -> Annotations {
        let mut annotations = Annotations::new();
        annotations.plain_warning(text);
        annotations
    }

    /// T8 (#835): a tail with annotations is answered from it, and the
    /// merge is not kept.
    #[tokio::test]
    async fn u10_a_tail_with_annotations_is_answered_from_it_and_not_kept() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let key = key_for(query, &range);
        let before = rig.cache.lookup(&key).expect("kept");
        rig.advance(60_000);
        rig.refresh_identity();
        let p2 = shifted(&range, 60_000);
        let answer = run_with(
            &rig,
            &calls,
            request(query, p2),
            Annotations::new(),
            10,
            warned("y"),
            10,
            || {},
        )
        .await;
        assert_eq!(answer.outcome, Outcome::Hit);
        assert_eq!(
            answer.annotations.base_messages(),
            warned("y").base_messages(),
            "the tail's annotations"
        );
        assert_eq!(counts(&calls), (1, 1), "(tail, full)");
        assert_eq!(*rig.cache.lookup(&key).expect("kept"), *before, "unchanged");
    }

    /// T1 (#835): tenant and phase part the key; the range length does not.
    #[test]
    fn u11_tenant_and_phase_part_the_key_and_length_does_not() {
        let key = |t: &str, phase: i64, span: i64| {
            let range = params(1_000_000 + phase, 1_000_000 + phase + span, 15_000);
            CacheKey::new(tenant(t), "up", &range, 300_000, None)
        };
        let keys: std::collections::HashSet<CacheKey> = [
            key("a", 0, 7_200_000),
            key("b", 0, 7_200_000),
            key("a", 5_000, 7_200_000),
            key("a", 0, 10_800_000),
            key("b", 5_000, 10_800_000),
            key("b", 0, 10_800_000),
        ]
        .into_iter()
        .collect();
        assert_eq!(keys.len(), 4);
        assert_eq!(key("a", 0, 7_200_000), key("a", 0, 10_800_000));
        // Guard: the resolution still parts the key.
        let range = params(1_000_000, 8_200_000, 15_000);
        assert_ne!(
            CacheKey::new(tenant("a"), "up", &range, 300_000, Some(60_000)),
            CacheKey::new(tenant("a"), "up", &range, 300_000, None)
        );
    }

    /// T9 (#835): a clear during the tail serves the merge and stores
    /// nothing.
    #[tokio::test]
    async fn u12_a_clear_during_the_tail_serves_the_merge_and_stores_nothing() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        // Control: a hit.
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .outcome,
            Outcome::Hit,
            "control"
        );
        let answer = run_with(
            &rig,
            &calls,
            request(query, range.clone()),
            Annotations::new(),
            10,
            Annotations::new(),
            10,
            || rig.cache.clear(),
        )
        .await;
        assert_eq!(answer.outcome, Outcome::Hit);
        assert_eq!(answer.result, grid_matrix(&range, 0.0), "the merge");
        assert_eq!(calls.full.load(Ordering::SeqCst), 1, "the fill alone");
        assert!(
            rig.cache.lookup(&key_for(query, &range)).is_none(),
            "nothing stored"
        );
        assert_eq!(rig.cache.usage().1, 0);
    }

    /// The charge of an entry, summed here from the key, the entry and
    /// every allocation it keeps (§5.6, addendum 5 §2.2).
    fn independent_charge(key: &CacheKey, entry: &Entry) -> usize {
        use std::mem::size_of;
        let mut bytes = size_of::<CacheKey>() + key.query.len() + key.tenant.as_str().len();
        bytes += size_of::<Entry>() + ENTRY_OVERHEAD_BYTES as usize;
        bytes += entry.series.capacity() * size_of::<(Vec<(String, String)>, Points)>();
        let mut flat_counted = 0;
        for (labels, points) in &entry.series {
            bytes += labels.capacity() * size_of::<(String, String)>();
            bytes += labels
                .iter()
                .map(|(k, v)| k.capacity() + v.capacity())
                .sum::<usize>();
            match points {
                Points::Flat(all, range) => {
                    if range.start == 0 {
                        flat_counted += 1;
                        bytes += all.len() * size_of::<(i64, f64)>() + 16;
                    }
                }
                Points::Float(v) => bytes += v.capacity() * size_of::<(i64, f64)>(),
                Points::Mixed(points) => {
                    bytes += points.capacity() * size_of::<(i64, HistOrFloat)>();
                    for (_, point) in points {
                        if let HistOrFloat::Hist(hist) = point {
                            bytes += size_of::<FloatHistogram>()
                                + hist.positive_buckets.capacity() * 8
                                + hist.negative_buckets.capacity() * 8
                                + hist.custom_values.capacity() * 8
                                + hist.positive_spans.capacity() * size_of::<pulsus_model::Span>()
                                + hist.negative_spans.capacity() * size_of::<pulsus_model::Span>();
                        }
                    }
                }
            }
        }
        assert!(flat_counted <= 1, "one flat term per entry");
        bytes
    }

    #[test]
    fn u13_keep_makes_one_float_allocation_and_charges_it_once() {
        let range = params(0, 1_440 * 15_000, 15_000);
        let key = CacheKey::new(tenant(""), "f", &range, 300_000, None);
        // Float: three series of 1,441 points.
        let floats = QueryResult::Matrix(
            ["a", "b", "c"]
                .iter()
                .map(|n| MatrixSeries {
                    labels: labels(n),
                    points: (0..1_441).map(|i| (i * 15_000, i as f64)).collect(),
                })
                .collect(),
        );
        let entry = keep(&floats, range.start_ms, range.end_ms, 0).expect("a matrix");
        assert_eq!(entry.series.len(), 3);
        let flats: Vec<&Arc<[(i64, f64)]>> = entry
            .series
            .iter()
            .filter_map(|(_, pts)| match pts {
                Points::Flat(all, r) => {
                    assert_eq!(r.len(), 1_441);
                    Some(all)
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            flats.len(),
            3,
            "every float series is Flat: {:?}",
            entry.series[0].1
        );
        assert!(
            flats.iter().all(|a| Arc::ptr_eq(a, flats[0])),
            "one allocation"
        );
        assert_eq!(flats[0].len(), 3 * 1_441);
        assert_eq!(
            charge(&key, &entry) as usize,
            independent_charge(&key, &entry)
        );
        // Histogram: 100 points with 50-element bucket vectors, built with
        // spare capacity.
        let hist_points: Vec<(i64, HistOrFloat)> = (0..100)
            .map(|i| {
                let mut hist = *hist();
                let mut buckets = Vec::with_capacity(200);
                buckets.extend(std::iter::repeat_n(1.0, 50));
                hist.positive_buckets = buckets;
                (i * 15_000, HistOrFloat::Hist(Box::new(hist)))
            })
            .collect();
        let mut spare = Vec::with_capacity(400);
        spare.extend(hist_points);
        let hists = QueryResult::MatrixHist(vec![HistMatrixSeries {
            labels: labels("h"),
            points: spare,
        }]);
        let entry = keep(&hists, range.start_ms, range.end_ms, 0).expect("a matrix");
        let Points::Mixed(points) = &entry.series[0].1 else {
            panic!("a histogram series stays Mixed: {:?}", entry.series[0].1)
        };
        assert_eq!(points.len(), 100);
        assert_eq!(points.capacity(), points.len());
        for (_, point) in points {
            let HistOrFloat::Hist(hist) = point else {
                unreachable!()
            };
            assert_eq!(hist.positive_buckets.len(), 50);
            assert_eq!(
                hist.positive_buckets.capacity(),
                hist.positive_buckets.len()
            );
            assert_eq!(hist.positive_spans.capacity(), hist.positive_spans.len());
        }
        assert_eq!(
            charge(&key, &entry) as usize,
            independent_charge(&key, &entry)
        );
    }

    /// 200 series of a point each 15 s over the range of `params`.
    fn wide_matrix(params: &MetricQueryParams) -> QueryResult {
        let steps = (params.end_ms - params.start_ms) / params.step_ms + 1;
        QueryResult::Matrix(
            (0..200)
                .map(|at| MatrixSeries {
                    labels: labels(&at.to_string()),
                    points: (0..steps)
                        .map(|step| (params.start_ms + step * params.step_ms, step as f64))
                        .collect(),
                })
                .collect(),
        )
    }

    /// One request over [`wide_matrix`], and the most memory held during
    /// it, in bytes of its answer's points.
    async fn wide_request(rig: &Rig, params: MetricQueryParams) -> (Answer, f64) {
        use crate::metrics::promql_recent::tests::alloc_meter;
        let points = ((params.end_ms - params.start_ms) / params.step_ms + 1) * 200;
        let eval = |params: MetricQueryParams| async move {
            Ok::<_, ()>((
                wide_matrix(&params),
                Annotations::new(),
                EvalFacts::unrouted(1),
            ))
        };
        let request = request("rate(x[5m])", params);
        alloc_meter::watch();
        let answer = answer_range(&rig.cache, request, eval, eval, &always).await;
        let peak = alloc_meter::stop();
        (
            answer.expect("answered"),
            peak as f64 / (points * 16) as f64,
        )
    }

    /// Issue #990: what a request holds beside its answer is the entry,
    /// once; an entry past the share is not copied at all.
    #[tokio::test]
    async fn a_request_holds_its_answer_and_one_copy_to_keep() {
        const HOUR_MS: i64 = 3_600_000;
        let sized = |budget: u64| async move {
            let rig = rig_with(budget, 50, false);
            rig.refresh_identity();
            let end = rig.now().div_euclid(15_000) * 15_000;
            let first = params(end - 6 * HOUR_MS, end - HOUR_MS, 15_000);
            let longer = params(first.start_ms, end, 15_000);
            let (miss, miss_peak) = wide_request(&rig, first.clone()).await;
            let kept = rig.cache.usage().0;
            let (hit, hit_peak) = wide_request(&rig, longer).await;
            let after = rig.cache.usage().0;
            let evictions = rig.cache.snapshot().evictions_total;
            (
                (miss.header, miss_peak),
                (hit.outcome, hit_peak),
                (kept, after, evictions),
            )
        };
        // Room for both: the answer, and the one copy.
        let (miss, hit, (kept, after, evictions)) = sized(256 << 20).await;
        assert_eq!((miss.0, hit.0, evictions), (Header::Miss, Outcome::Hit, 0));
        assert!(kept > 0 && after > kept, "the longer entry is kept");
        assert!((2.0..2.1).contains(&miss.1), "a miss holds {}", miss.1);
        assert!((2.0..2.1).contains(&hit.1), "a hit holds {}", hit.1);
        // Room for the first only: the second's is refused uncopied.
        let (_, hit, (same, after, evictions)) = sized(2 * kept + 1_024).await;
        assert_eq!((hit.0, same, after), (Outcome::Hit, kept, kept));
        assert_eq!(evictions, 1, "one refusal");
        assert!(hit.1 < 1.1, "a refused entry was copied: {}", hit.1);
        // Exactly the first's size is room for it.
        let (miss, ..) = sized(2 * kept).await;
        assert_eq!(miss.0, Header::Miss);
        // Room for neither.
        let (miss, _, (none, after, evictions)) = sized(2 * kept - 1_024).await;
        assert_eq!((miss.0, none, after, evictions), (Header::Bypass, 0, 0, 2));
        assert!(miss.1 < 1.1, "a refused entry was copied: {}", miss.1);
    }

    /// Issue #990: a merge's series are the kept ones in their order, then
    /// the new ones in theirs; a series kept with no point in range takes
    /// its place among the new.
    #[test]
    fn a_merge_places_kept_series_first_and_new_ones_after() {
        let one = |name: &str, points: Vec<(i64, f64)>| (labels(name), Points::Float(points));
        let entry = Entry {
            series: vec![
                one("b", vec![(10, 1.0)]),
                one("a", vec![(0, 2.0)]),
                one("c", vec![(10, 3.0)]),
            ],
            c1_ms: 10,
            ..small_entry()
        };
        let new = |name: &str, points| MatrixSeries {
            labels: labels(name),
            points,
        };
        let tail = QueryResult::Matrix(vec![
            new("e", vec![]),
            new("a", vec![(20, 4.0)]),
            new("d", vec![(20, 5.0)]),
            new("b", vec![(20, 6.0)]),
        ]);
        assert_eq!(
            merge(&entry, tail, 10, 20),
            Some(QueryResult::Matrix(vec![
                new("b", vec![(10, 1.0), (20, 6.0)]),
                new("c", vec![(10, 3.0)]),
                new("a", vec![(20, 4.0)]),
                new("d", vec![(20, 5.0)]),
            ]))
        );
    }

    /// Issue #990: the size told before a copy is what the copy is charged,
    /// for float and histogram points, from an answer and grown by a tail.
    #[test]
    fn the_size_told_before_a_copy_is_the_copy_s_charge() {
        let key = key_for("rate(x[5m])", &params(0, 30, 10));
        // Moved, not cloned: a clone has no spare capacity.
        let spare = |points: Vec<(i64, HistOrFloat)>| {
            let mut all = Vec::with_capacity(100);
            all.extend(points);
            all
        };
        let wide = || {
            let mut wide = hist();
            wide.positive_buckets = Vec::with_capacity(64);
            wide.positive_buckets.extend([1.0, 2.0, 3.0]);
            HistOrFloat::Hist(wide)
        };
        let mixed = |points: Vec<(i64, HistOrFloat)>| {
            QueryResult::MatrixHist(vec![
                HistMatrixSeries {
                    labels: labels("a"),
                    points: spare(points),
                },
                HistMatrixSeries {
                    labels: labels("bb"),
                    points: spare(vec![
                        (10, HistOrFloat::Float(1.0)),
                        (20, HistOrFloat::Float(2.0)),
                    ]),
                },
            ])
        };
        let floats = QueryResult::Matrix(vec![MatrixSeries {
            labels: labels("a"),
            points: vec![(10, 1.0), (20, 2.0), (30, 3.0)],
        }]);
        let hists = mixed(vec![
            (10, wide()),
            (20, HistOrFloat::Float(5.0)),
            (30, wide()),
        ]);
        let no_hists = mixed(vec![
            (10, HistOrFloat::Float(4.0)),
            (30, HistOrFloat::Float(5.0)),
        ]);
        for (what, first) in [("floats", &floats), ("hists", &hists), ("none", &no_hists)] {
            let uncopied = Uncopied::of_answer(first, 0, 10, 0).expect("points");
            let entry = uncopied.entry();
            assert_eq!(uncopied.bytes(&key), charge(&key, &entry), "{what}");
            let flat = matches!(entry.series[0].1, Points::Flat(..));
            assert_eq!(flat, what != "hists", "{what}");
            for (tail_is, tail) in [("floats", &floats), ("hists", &hists), ("none", &no_hists)] {
                let uncopied = Uncopied::grown(&entry, tail, 30).expect("points");
                let grown = uncopied.entry();
                assert_eq!(
                    uncopied.bytes(&key),
                    charge(&key, &grown),
                    "{what} then {tail_is}"
                );
                assert_eq!(
                    independent_charge(&key, &grown) as u64,
                    charge(&key, &grown),
                    "{what} then {tail_is}"
                );
                let merged = merge(&entry, tail.clone(), 0, 30).expect("a matrix");
                assert_eq!(
                    Some(grown),
                    keep(&merged, 0, 30, 0),
                    "{what} then {tail_is}: what the merge answers"
                );
            }
        }
    }

    /// Issue #990: a refused copy after a clear is stale, and not counted.
    #[test]
    fn a_refused_copy_after_a_clear_is_stale() {
        let rig = rig();
        let key = key_for("rate(x[5m])", &params(0, 30, 10));
        let before = rig.cache.generation();
        let refused = |generation| {
            rig.cache
                .store_copied(key.clone(), Copied::TooLarge, ReadMix::Unrouted, generation)
        };
        assert_eq!(
            refused(before),
            StoreOutcome::NotPublished { through: None }
        );
        assert_eq!(rig.cache.snapshot().evictions_total, 1);
        rig.cache.clear();
        assert_eq!(refused(before), StoreOutcome::Stale);
        assert_eq!(rig.cache.snapshot().evictions_total, 1);
    }

    /// Issue #990: a request told to stop makes no copy to keep, no merge,
    /// and goes no further; nothing is kept of it.
    #[tokio::test]
    async fn a_stopped_request_keeps_no_part_of_an_entry() {
        let rig = rig();
        let query = "rate(x[5m])";
        let params = window(&rig, 0);
        let request = request_memory::Requests::default().enter("/q", "id");
        let eval = |params: MetricQueryParams| {
            request.stop();
            async move {
                let facts = EvalFacts::unrouted(1);
                Ok::<_, ()>((wide_matrix(&params), Annotations::new(), facts))
            }
        };
        let ask = |params: MetricQueryParams| {
            let answer = answer_range(
                &rig.cache,
                self::request(query, params),
                eval,
                eval,
                &always,
            );
            request_memory::scope(Arc::clone(&request), answer)
        };
        {
            let mut miss = std::pin::pin!(ask(params.clone()));
            assert!(futures::poll!(&mut miss).is_pending());
        }
        assert_eq!(rig.cache.usage().0, 0, "a part was kept");
        let kept = wide_request(&rig, params.clone()).await.0;
        assert_eq!(kept.header, Header::Miss);
        let key = key_for(query, &params);
        let before = rig.cache.lookup(&key).expect("kept");
        rig.advance(60_000);
        rig.refresh_identity();
        {
            let mut hit = std::pin::pin!(ask(shifted(&params, 60_000)));
            assert!(futures::poll!(&mut hit).is_pending());
        }
        assert_eq!(*rig.cache.lookup(&key).expect("kept"), *before);
        // Each loop alone.
        let answer = wide_matrix(&params);
        let mixed = QueryResult::MatrixHist(vec![HistMatrixSeries {
            labels: labels("h"),
            points: vec![(params.start_ms, HistOrFloat::Hist(hist()))],
        }]);
        request_memory::scope(Arc::clone(&request), async {
            for one in [&answer, &mixed] {
                let uncopied = Uncopied::of_answer(one, params.start_ms, params.end_ms, 0);
                let uncopied = uncopied.expect("points");
                assert!(uncopied.float_series().is_empty());
                assert!(uncopied.mixed_series().is_empty());
                // Nor is the room for the copy made.
                use crate::metrics::promql_recent::tests::alloc_meter;
                alloc_meter::watch();
                assert!(uncopied.entry().series.is_empty());
                assert_eq!(alloc_meter::stop(), 0, "bytes made for a copy");
            }
            let merged = merge(&before, answer.clone(), params.start_ms, params.end_ms);
            assert_eq!(merged, Some(QueryResult::Matrix(Vec::new())));
        })
        .await;
        // The points of all 200 series are copied, then the labels of 3.
        let request = request_memory::Requests::default().enter("/q", "id");
        request.stop_after(203);
        let labelled = async {
            let uncopied = Uncopied::of_answer(&answer, params.start_ms, params.end_ms, 0);
            uncopied.expect("points").float_series().len()
        };
        assert_eq!(request_memory::scope(request, labelled).await, 3);
    }

    /// Issue #990: a request that fills the cache, and one that makes an
    /// entry longer, leave nothing on their counts, and what is kept is on
    /// none of them.
    #[tokio::test]
    async fn a_filled_and_a_longer_entry_leave_nothing_on_a_count() {
        let rig = rig();
        for minutes in [0, 1, 2] {
            let meter = pulsus_meter::Meter::default();
            let ask = wide_request(&rig, shifted(&window(&rig, 0), 0));
            let answer = pulsus_meter::Metered::new(Arc::clone(&meter), ask).await;
            assert!(meter.signed() > 1 << 20, "the answer itself");
            let kept = matches!(answer.0.outcome, Outcome::Hit);
            assert_eq!(kept, minutes > 0, "{minutes}");
            pulsus_meter::within(&meter, || drop(answer));
            let left = meter.signed();
            assert!(left.unsigned_abs() < 64 << 10, "{minutes}: {left}");
            rig.advance(60_000);
            rig.refresh_identity();
        }
    }

    /// Issue #990: an answer that is kept is the cache's, not the request's;
    /// what it takes the place of is not freed for the request; and one that
    /// is refused leaves nothing.
    #[test]
    fn what_the_cache_keeps_is_no_requests() {
        const POINTS: i64 = 50_000;
        let range = params(0, 0, 15_000);
        let key = |query: &str| CacheKey::new(tenant("a"), query, &range, 300_000, None);
        let wide = |points: i64| Entry {
            series: vec![(
                labels("a"),
                Points::Float((0..points).map(|at| (at, 1.0)).collect()),
            )],
            ..small_entry()
        };
        // Room for one of them, and none for one of twice the size.
        let unit = charge(&key("q1"), &wide(POINTS));
        let rig = rig_with(unit * 3 / 2, 100, false);
        rig.cache.record_identity(VIEW_MS, vec!["db".to_string()]);
        for (query, points, kept) in [
            ("q1", POINTS, true),
            ("q2", POINTS, true),
            ("q3", 2 * POINTS, false),
        ] {
            let meter = pulsus_meter::Meter::default();
            let stored = pulsus_meter::within(&meter, || {
                let (entry, generation) = (|| wide(points), rig.cache.generation());
                let entry = Unowned::new(entry);
                rig.cache.keep_copy(key(query), entry, generation).1
            });
            let published = matches!(stored, StoreOutcome::Published { .. });
            assert_eq!(published, kept, "{query}");
            let left = meter.signed();
            assert!(left.unsigned_abs() < 4_096, "{query}: {left}");
        }
    }

    /// Issue #990: the table of the cache grows for the request that stores
    /// next, and is freed by the one that clears or evicts: on none of their
    /// counts. Its keys are the cache's own copies.
    #[test]
    fn the_table_of_the_cache_is_no_requests() {
        const ENTRIES: usize = 8_000;
        let range = params(0, 0, 15_000);
        let rig = rig_with(1 << 30, 100, false);
        rig.cache.record_identity(VIEW_MS, vec!["db".to_string()]);
        let left_by = |work: &dyn Fn()| {
            let meter = pulsus_meter::Meter::default();
            pulsus_meter::within(&meter, work);
            meter.signed()
        };
        let key = |at: usize| CacheKey::new(tenant("a"), &format!("q{at}"), &range, 300_000, None);
        for at in 0..ENTRIES {
            let left = left_by(&|| {
                let generation = rig.cache.generation();
                assert!(published(rig.cache.store(
                    key(at),
                    small_entry(),
                    generation
                )));
            });
            // The entry itself was made for the request and is the cache's
            // now: `small_entry` is not made as a query makes its copy.
            assert!(left.unsigned_abs() < 1_024, "entry {at}: {left}");
        }
        let hit = left_by(&|| drop(rig.cache.lookup(&key(1)).expect("kept")));
        assert!(hit.unsigned_abs() < 1_024, "a hit: {hit}");
        let cleared = left_by(&|| rig.cache.clear());
        assert!(cleared.unsigned_abs() < 1_024, "cleared: {cleared}");
    }

    /// T4 (#835): an hour of refreshes stays answerable: each hit is
    /// judged by its own tail alone.
    #[tokio::test]
    async fn u14_an_hour_of_refreshes_stays_answerable() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let mut range = window(&rig, 0);
        let first = try_run_with(
            &rig,
            &calls,
            request(query, range.clone()),
            Annotations::new(),
            900,
            Annotations::new(),
            100,
            1_000,
            || {},
        )
        .await
        .expect("answered");
        assert_eq!(first.header, Header::Miss);
        let mut hits = 0;
        loop {
            rig.advance(15_000);
            rig.refresh_identity();
            range = shifted(&range, 15_000);
            let answer = try_run_with(
                &rig,
                &calls,
                request(query, range.clone()),
                Annotations::new(),
                900,
                Annotations::new(),
                100,
                1_000,
                || {},
            )
            .await
            .expect("answered");
            if rig.now() - VIEW_MS >= ENTRY_MAX_AGE_MS {
                assert_eq!(answer.outcome, Outcome::Miss, "at first_fill + 1 h");
                break;
            }
            assert_eq!(answer.outcome, Outcome::Hit, "refresh {}", hits + 1);
            hits += 1;
        }
        assert_eq!(hits, 239);
        assert_eq!(
            calls.full.load(Ordering::SeqCst),
            2,
            "the fill and the miss"
        );
    }

    /// T2 (#835): a growing range is one entry, and every request hits.
    #[tokio::test]
    async fn u23_a_growing_range_is_one_entry_and_hits() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let p0 = window(&rig, 0);
        let (start_ms, end_ms) = (p0.start_ms, p0.end_ms);
        assert_eq!(
            run(&rig, &calls, request(query, p0.clone())).await.header,
            Header::Miss
        );
        for turn in 1..=2 {
            rig.advance(60_000);
            rig.refresh_identity();
            let pn = params(start_ms, end_ms + turn * 60_000, 15_000);
            let answer = run(&rig, &calls, request(query, pn.clone())).await;
            assert_eq!(answer.outcome, Outcome::Hit, "request {turn}");
            assert_eq!(answer.result, grid_matrix(&pn, 0.0), "answer {turn}");
        }
        assert_eq!(counts(&calls), (2, 1), "(tail, full)");
        assert_eq!(rig.cache.usage().1, 1, "one entry");
        let kept = rig.cache.lookup(&key_for(query, &p0)).expect("kept");
        assert_eq!(kept.c0_ms, start_ms);
        let QueryResult::Matrix(items) =
            &merge(&kept, QueryResult::Matrix(Vec::new()), start_ms, kept.c1_ms).expect("a matrix")
        else {
            panic!("a matrix")
        };
        assert_eq!(
            items[0].points.len() as i64,
            (kept.c1_ms - start_ms) / 15_000 + 1,
            "every kept point"
        );
    }

    /// T3 (#835): a grown entry past the tenant share keeps the request's
    /// range instead, with no eviction counted.
    #[tokio::test]
    async fn u24_a_grown_entry_past_the_share_keeps_the_request_s_range() {
        let query = "rate(x[5m])";
        let six = |r: &Rig| {
            let end = r.now().div_euclid(15_000) * 15_000;
            params(end - 21_600_000, end, 15_000)
        };
        // The bytes of a 6 h fill.
        let probe = rig();
        run(&probe, &Calls::default(), request(query, six(&probe))).await;
        let b6 = probe.cache.usage().0;
        assert!(b6 > 0, "a 6 h fill is stored");
        let rig = rig_with(2 * b6, 50, false);
        rig.refresh_identity();
        let calls = Calls::default();
        let p6 = six(&rig);
        assert_eq!(
            run(&rig, &calls, request(query, p6.clone())).await.header,
            Header::Miss
        );
        let evictions = rig.cache.snapshot().evictions_total;
        rig.advance(60_000);
        rig.refresh_identity();
        let end = p6.end_ms + 60_000;
        let p3 = params(end - 10_800_000, end, 15_000);
        let answer = run(&rig, &calls, request(query, p3.clone())).await;
        assert_eq!(answer.outcome, Outcome::Hit);
        let key = key_for(query, &p3);
        let kept = rig.cache.lookup(&key).expect("kept");
        assert_eq!(kept.c0_ms, p3.start_ms, "the request's range");
        assert_eq!(
            rig.cache.snapshot().evictions_total,
            evictions,
            "no eviction"
        );
        assert_eq!(kept.bytes, charge(&key, &kept));
    }

    /// The 6 h fill and the 3 h request one minute later of T5 and T6.
    async fn shorter_after_longer(tail_charge: u64) -> (Result<Answer, ()>, Calls) {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let end = rig.now().div_euclid(15_000) * 15_000;
        let p6 = params(end - 21_600_000, end, 15_000);
        let fill = try_run_with(
            &rig,
            &calls,
            request(query, p6),
            Annotations::new(),
            900,
            Annotations::new(),
            0,
            1_000,
            || {},
        )
        .await
        .expect("the fill");
        assert_eq!(fill.header, Header::Miss);
        rig.advance(60_000);
        rig.refresh_identity();
        let p3 = params(end + 60_000 - 10_800_000, end + 60_000, 15_000);
        let answer = try_run_with(
            &rig,
            &calls,
            request(query, p3),
            Annotations::new(),
            900,
            Annotations::new(),
            tail_charge,
            1_000,
            || {},
        )
        .await;
        (answer, calls)
    }

    /// T5 (#835): a shorter unrouted request on a longer entry is judged
    /// by its tail.
    #[tokio::test]
    async fn u25_a_shorter_unrouted_request_on_a_longer_entry_is_judged_by_its_tail() {
        let (answer, calls) = shorter_after_longer(200).await;
        assert_eq!(answer.expect("answered").outcome, Outcome::Hit);
        assert_eq!(counts(&calls), (1, 1), "(tail, full)");
    }

    /// T6 (#835): a tail past the cap is refused, in one statement.
    #[tokio::test]
    async fn u27_a_tail_past_the_cap_is_refused_in_one_statement() {
        let (answer, calls) = shorter_after_longer(1_001).await;
        assert!(answer.is_err(), "refused");
        assert_eq!(counts(&calls), (1, 1), "(tail, full): the fill alone");
    }

    /// T7 (#835): an answer with a warning or an info is not kept.
    #[tokio::test]
    async fn u26_an_answer_with_a_warning_or_info_is_not_kept() {
        let query = "rate(x[5m])";
        for (what, ann) in [("warning", warned("w")), ("info", info("i"))] {
            let rig = rig();
            let range = window(&rig, 0);
            let calls = Calls::default();
            let answer = run_with(
                &rig,
                &calls,
                request(query, range.clone()),
                ann.clone(),
                10,
                ann.clone(),
                10,
                || {},
            )
            .await;
            assert_eq!(answer.header, Header::Bypass, "{what}");
            assert!(
                rig.cache.lookup(&key_for(query, &range)).is_none(),
                "{what}: not kept"
            );
            let calls = Calls::default();
            run_with(
                &rig,
                &calls,
                request(query, range),
                ann.clone(),
                10,
                ann,
                10,
                || {},
            )
            .await;
            assert_eq!(counts(&calls), (0, 1), "{what}: the repeat is a full read");
        }
    }

    #[test]
    fn u15_fills_need_a_whole_lag_history_under_five_seconds() {
        let rig = rig_with(1 << 20, 50, true);
        let now = rig.now();
        let view_ms = now;
        // A 12 s gap inside [V − 10 s, now].
        rig.cache.record_lag(now - 20_000, 0);
        rig.cache.record_lag(now - 15_000, 0);
        rig.cache.record_lag(now - 3_000, 0);
        assert!(!rig.cache.fills_allowed(view_ms), "a 12 s gap");
        let rig = rig_with(1 << 20, 50, true);
        for ago_ms in [20_000, 15_000, 10_000, 5_000, 0] {
            rig.cache
                .record_lag(now - ago_ms, if ago_ms == 5_000 { 5 } else { 0 });
        }
        assert!(!rig.cache.fills_allowed(view_ms), "one read of 5");
        let rig = rig_with(1 << 20, 50, true);
        for ago_ms in [20_000, 15_000, 10_000, 5_000, 0] {
            rig.cache.record_lag(now - ago_ms, 4);
        }
        assert!(
            rig.cache.fills_allowed(view_ms),
            "reads 5 s apart, all under 5"
        );
    }

    #[test]
    fn u16_a_new_database_identity_clears_the_cache() {
        let rig = rig();
        let range = params(0, 0, 15_000);
        let generation = rig.cache.generation();
        assert!(published(rig.cache.store(
            key_for("up", &range),
            small_entry(),
            generation
        )));
        rig.cache
            .record_identity(rig.now(), vec!["other".to_string()]);
        assert_eq!(rig.cache.generation(), generation + 1);
        assert_eq!(rig.cache.usage().1, 0);
        assert_eq!(rig.cache.snapshot().clears_total, 1);
    }

    #[tokio::test]
    async fn u17_a_hit_without_the_lag_gate_serves_but_keeps_no_more() {
        let rig = rig_with(64 * 1024 * 1024, 50, true);
        rig.refresh_identity();
        let lag = |r: &Rig, v: u64| {
            for ago_ms in [20_000, 15_000, 10_000, 5_000, 0] {
                r.cache.record_lag(r.now() - ago_ms, v);
            }
        };
        lag(&rig, 0);
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let before = rig.cache.lookup(&key_for(query, &range)).expect("kept");
        rig.advance(60_000);
        rig.refresh_identity();
        lag(&rig, 9);
        let p2 = shifted(&range, 60_000);
        let answer = run(&rig, &calls, request(query, p2.clone())).await;
        assert_eq!(answer.outcome, Outcome::Hit);
        assert_eq!(answer.through_ms, Some(before.c1_ms));
        let after = rig.cache.lookup(&key_for(query, &p2)).expect("still kept");
        assert_eq!(*after, *before, "the entry is unchanged");
    }

    #[tokio::test]
    async fn u18_identity_unread_for_ten_seconds_bypasses_until_read_again() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 1_800_000);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        rig.advance(11_000);
        let answer = run(&rig, &calls, request(query, range.clone())).await;
        assert_eq!(answer.header, Header::Bypass, "no hit and nothing stored");
        assert_eq!(answer.outcome, Outcome::Miss);
        rig.refresh_identity();
        assert_eq!(
            run(&rig, &calls, request(query, range)).await.outcome,
            Outcome::Hit
        );
    }

    #[tokio::test]
    async fn u19_a_replacement_keeps_the_first_fill_time() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let mut range = window(&rig, 0);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let first = rig
            .cache
            .lookup(&key_for(query, &range))
            .expect("kept")
            .first_fill_ms;
        let mut hits = 0;
        loop {
            rig.advance(60_000);
            rig.refresh_identity();
            range = shifted(&range, 60_000);
            let answer = run(&rig, &calls, request(query, range.clone())).await;
            if rig.now() - first >= ENTRY_MAX_AGE_MS {
                assert_eq!(answer.outcome, Outcome::Miss, "at first_fill + T_max");
                break;
            }
            assert_eq!(answer.outcome, Outcome::Hit);
            hits += 1;
            let entry = rig.cache.lookup(&key_for(query, &range)).expect("replaced");
            assert_eq!(entry.first_fill_ms, first);
        }
        assert_eq!(hits, 59);
    }

    fn planned(query: &str, step: i64) -> QueryPlan {
        let expr = pulsus_promql::parse(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let params = pulsus_promql::PlanParams {
            start_ms: 3_600_000,
            end_ms: if step == 0 { 3_600_000 } else { 10_800_000 },
            step_ms: step,
            lookback_ms: 300_000,
            experimental_functions: true,
        };
        pulsus_promql::plan(&expr, params).unwrap_or_else(|e| panic!("{query}: {e}"))
    }

    #[test]
    fn u20_the_gate_admits_the_listed_shapes_only() {
        // One query per §5.9 row; the instant-only rows are planned instant.
        let allowed = [
            ("Selector, offset", "x offset 5m", 60_000),
            ("Selector, negative offset", "x offset -5m", 60_000),
            ("RangeFn", "rate(x[5m])", 60_000),
            ("OverTime", "max_over_time(x[5m])", 60_000),
            ("OverTimeParam", "quantile_over_time(0.9, x[5m])", 60_000),
            ("Aggregate", "sum by (i) (rate(x[5m]))", 60_000),
            ("Aggregate topk", "topk(3, x)", 60_000),
            ("Binary", "x * on(i) group_left(j) y", 60_000),
            ("Binary bool", "x > bool 1", 60_000),
            ("Unary minus", "-x", 60_000),
            ("SetOp and", "x and y", 60_000),
            ("SetOp unless", "x unless y", 60_000),
            (
                "HistogramQuantile",
                "histogram_quantile(0.9, rate(h[5m]))",
                60_000,
            ),
            ("Scalar", "1 + 2", 60_000),
        ];
        let refused = [
            ("duration expression", "rate(x[range() / 24])", 60_000),
            ("@", "rate(x[5m] @ end())", 60_000),
            ("subquery", "rate(x[5m:1m])", 60_000),
            ("SetOp or", "(x > 50) or (x + 1)", 60_000),
            ("anchored", "rate(x[5m] anchored)", 60_000),
            ("smoothed", "rate(x[5m] smoothed)", 60_000),
            ("Binary fill", "x + fill(0) y", 60_000),
            ("Aggregate group", "group(x)", 60_000),
            ("Aggregate stddev", "stddev(x)", 60_000),
            ("Aggregate stdvar", "stdvar(x)", 60_000),
            ("Aggregate quantile", "quantile(0.9, x)", 60_000),
            ("Aggregate limitk", "limitk(2, x)", 60_000),
            ("Aggregate limit_ratio", "limit_ratio(0.5, x)", 60_000),
            ("CountValues", "count_values(\"v\", x)", 60_000),
            ("Absent", "absent(x)", 60_000),
            ("AbsentOverTime", "absent_over_time(x[5m])", 60_000),
            (
                "LabelReplace",
                "label_replace(x, \"a\", \"$1\", \"i\", \"(.*)\")",
                60_000,
            ),
            ("LabelJoin", "label_join(x, \"a\", \",\", \"i\")", 60_000),
            (
                "HistogramQuantiles",
                "histogram_quantiles(h, \"q\", 0.5, 0.9)",
                60_000,
            ),
            ("HistogramAccessor", "histogram_count(h)", 60_000),
            ("HistogramFraction", "histogram_fraction(0, 1, h)", 60_000),
            ("MathFn", "abs(x)", 60_000),
            ("ScalarFn", "clamp_min(x, 0)", 60_000),
            ("Time", "time()", 60_000),
            ("DateFn", "hour()", 60_000),
            ("Timestamp", "timestamp(x)", 60_000),
            ("ScalarOf", "scalar(x)", 60_000),
            ("VectorOf", "vector(1)", 60_000),
            ("Info", "info(x)", 60_000),
            ("Compare", "compare(x, x > 5)", 60_000),
            ("Compare, in an aggregate", "sum(compare(x, x > 5))", 60_000),
            ("Sort", "sort(x)", 0),
            ("SortByLabel", "sort_by_label(x, \"i\")", 0),
            ("RangeVector", "x[5m]", 0),
            ("StringLiteral", "\"s\"", 0),
        ];
        for (row, query, step) in allowed {
            assert!(
                shape_allowed(&planned(query, step)),
                "allowed row {row}: {query}"
            );
        }
        for (row, query, step) in refused {
            assert!(
                !shape_allowed(&planned(query, step)),
                "refused row {row}: {query}"
            );
        }
    }

    /// T10 (#835): identity lapsing during the tail serves the merge.
    #[tokio::test]
    async fn u21_identity_lapsing_during_the_tail_serves_the_merge() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let key = key_for(query, &range);
        let before = rig.cache.lookup(&key).expect("kept");
        let calls = Calls::default();
        let answer = run_with(
            &rig,
            &calls,
            request(query, range),
            Annotations::new(),
            10,
            Annotations::new(),
            10,
            || rig.advance(11_000),
        )
        .await;
        assert_eq!(counts(&calls), (1, 0), "(tail, full)");
        assert_eq!(answer.outcome, Outcome::Hit);
        assert_eq!(*rig.cache.lookup(&key).expect("kept"), *before, "unchanged");
    }

    fn forced() -> Annotations {
        let mut annotations = Annotations::new();
        annotations.forced_monotonicity_info_at(
            0,
            "PromQL info: input to histogram_quantile needed to be fixed for monotonicity",
            pulsus_promql::ForcedMonotonicityDetail::single(1_000, 0.5, 1.0, 1.0),
        );
        annotations
    }

    /// T11 (#835): a mergeable annotation is never kept, and a tail with
    /// one is answered from it.
    #[tokio::test]
    async fn u22_a_mergeable_annotation_is_never_kept_and_a_tail_with_one_is_answered() {
        let query = "histogram_quantile(0.9, rate(h_bucket[5m]))";
        // (a) control: a clean entry and tail: a hit.
        let filled = rig();
        let range = window(&filled, 0);
        let calls = Calls::default();
        assert_eq!(
            run(&filled, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let calls = Calls::default();
        let answer = run(&filled, &calls, request(query, range.clone())).await;
        assert_eq!(counts(&calls), (1, 0), "(a) (tail, full)");
        assert_eq!(answer.outcome, Outcome::Hit, "(a)");
        // (b) the clean entry; the tail carries a forced-monotonicity info.
        let key = key_for(query, &range);
        let before = filled.cache.lookup(&key).expect("kept");
        let calls = Calls::default();
        let answer = run_with(
            &filled,
            &calls,
            request(query, range.clone()),
            Annotations::new(),
            10,
            forced(),
            10,
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (1, 0), "(b) (tail, full)");
        assert_eq!(answer.outcome, Outcome::Hit, "(b)");
        assert!(
            answer.annotations.has_mergeable(),
            "(b) the tail's annotation"
        );
        assert_eq!(
            *filled.cache.lookup(&key).expect("kept"),
            *before,
            "(b) unchanged"
        );
        // (c) a miss whose answer carries one is not stored.
        let rig = rig();
        let calls = Calls::default();
        let answer = run_with(
            &rig,
            &calls,
            request(query, range.clone()),
            forced(),
            10,
            forced(),
            10,
            || {},
        )
        .await;
        assert_eq!(answer.header, Header::Bypass, "(c) not stored");
        let calls = Calls::default();
        run_with(
            &rig,
            &calls,
            request(query, range),
            forced(),
            10,
            forced(),
            10,
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (0, 1), "(c) (tail, full)");
    }

    /// T15 (#835): a clear after the hit's generation check stores
    /// nothing; the merge is served.
    #[tokio::test]
    async fn u28_a_clear_after_the_check_stores_nothing() {
        let rig = rig();
        let calls = Calls::default();
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let Rig { cache, clock } = rig;
        let rig = Rig {
            cache: cache.with_after_check(|c| c.clear()),
            clock,
        };
        rig.advance(60_000);
        rig.refresh_identity();
        let p2 = shifted(&range, 60_000);
        let answer = run(&rig, &calls, request(query, p2.clone())).await;
        assert_eq!(answer.outcome, Outcome::Hit);
        assert_eq!(answer.result, grid_matrix(&p2, 0.0), "the merge");
        assert!(
            rig.cache.lookup(&key_for(query, &p2)).is_none(),
            "nothing stored"
        );
        assert_eq!(rig.cache.usage().1, 0);
    }

    /// A request with the cache off never reaches a cache, so no bypass
    /// reason names that case.
    #[test]
    fn the_bypass_reasons_are_the_ones_a_cache_records() {
        let labels: Vec<&str> = BypassReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(
            labels,
            ["instant", "explain", "shape", "retention", "no_fill"]
        );
    }

    // --- addendum 5 §4 ---------------------------------------------------------

    #[test]
    fn u23_keep_then_merge_returns_every_kept_float_bit_for_bit() {
        let specials = [f64::NAN, f64::INFINITY, -0.0, f64::NEG_INFINITY, 0.0, 1.5];
        let series: Vec<MatrixSeries> = ["a", "b"]
            .iter()
            .enumerate()
            .map(|(j, name)| MatrixSeries {
                labels: labels(name),
                points: (0..40)
                    .map(|i| (i * 10, specials[(i as usize + j) % specials.len()]))
                    .collect(),
            })
            .collect();
        let (start, c1) = (50, 300);
        let entry = keep(&QueryResult::Matrix(series.clone()), start, c1, 0).expect("a matrix");
        assert!(
            entry
                .series
                .iter()
                .all(|(_, p)| matches!(p, Points::Flat(..))),
            "keep made the float series Flat: {:?}",
            entry.series[0].1
        );
        let merged = merge(&entry, QueryResult::Matrix(Vec::new()), start, 390);
        let Some(QueryResult::Matrix(items)) = merged else {
            panic!("a float matrix: {merged:?}")
        };
        assert_eq!(items.len(), 2);
        for (got, want) in items.iter().zip(&series) {
            assert_eq!(got.labels, want.labels);
            let want: Vec<(i64, u64)> = want
                .points
                .iter()
                .filter(|(t, _)| *t >= start && *t <= c1)
                .map(|(t, x)| (*t, x.to_bits()))
                .collect();
            let got: Vec<(i64, u64)> = got.points.iter().map(|(t, x)| (*t, x.to_bits())).collect();
            assert_eq!(got, want);
        }
    }

    #[test]
    fn u25_merge_builds_each_series_once_at_its_exact_length() {
        let step = 15_000;
        let c1 = 1_440 * step;
        let entry_series: Vec<MatrixSeries> = (0..10)
            .map(|j| MatrixSeries {
                labels: labels(&format!("s{j}")),
                points: (0..1_441).map(|i| (i * step, (i + j) as f64)).collect(),
            })
            .collect();
        let entry = keep(&QueryResult::Matrix(entry_series.clone()), 0, c1, 0).expect("a matrix");
        let tail: Vec<MatrixSeries> = (0..10)
            .map(|j| MatrixSeries {
                labels: labels(&format!("s{j}")),
                points: (1_441..1_461).map(|i| (i * step, (i * j) as f64)).collect(),
            })
            .collect();
        let end = 1_460 * step;
        let merged = merge(&entry, QueryResult::Matrix(tail.clone()), 0, end);
        let Some(QueryResult::Matrix(items)) = merged else {
            panic!("a float matrix: {merged:?}")
        };
        assert_eq!(items.len(), 10);
        for (j, one) in items.iter().enumerate() {
            assert_eq!(one.points.len(), 1_461);
            assert_eq!(one.points.capacity(), one.points.len(), "series {j}");
            let mut want = entry_series[j].points.clone();
            want.extend(tail[j].points.iter().copied());
            assert_eq!(one.labels, entry_series[j].labels);
            assert_eq!(one.points, want, "series {j}");
        }
    }

    /// An entry of one series whose last kept point is `c1`.
    fn entry_through(c1: i64, points: usize) -> Entry {
        Entry {
            series: vec![(
                labels("a"),
                Points::Float((0..points as i64).map(|i| (i, 1.0)).collect()),
            )],
            c1_ms: c1,
            ..small_entry()
        }
    }

    #[test]
    fn u34_store_decides_publication_and_through_in_one_step() {
        let rig = rig_with(200_000, 50, false);
        let range = params(0, 0, 15_000);
        let key = key_for("up", &range);
        let generation = rig.cache.generation();
        // Control.
        assert_eq!(
            rig.cache
                .store(key.clone(), entry_through(100, 1), generation),
            StoreOutcome::Published { through: Some(100) },
            "control"
        );
        assert_eq!(
            rig.cache
                .store(key.clone(), entry_through(200, 1), generation),
            StoreOutcome::Published { through: Some(200) }
        );
        assert_eq!(rig.cache.lookup(&key).expect("stored").c1_ms, 200);
        rig.cache.clear();
        assert_eq!(
            rig.cache
                .store(key.clone(), entry_through(250, 1), generation),
            StoreOutcome::Stale
        );
        assert!(rig.cache.lookup(&key).is_none(), "nothing stored");
        let generation = rig.cache.generation();
        assert_eq!(
            rig.cache
                .store(key.clone(), entry_through(300, 1), generation),
            StoreOutcome::Published { through: Some(300) }
        );
        // 10,000 points: 160,000 bytes, above the 100,000-byte share.
        let before = rig.cache.snapshot().evictions_total;
        assert_eq!(
            rig.cache
                .store(key.clone(), entry_through(400, 10_000), generation),
            StoreOutcome::NotPublished { through: Some(300) }
        );
        assert_eq!(rig.cache.snapshot().evictions_total, before + 1);
        assert_eq!(
            rig.cache.lookup(&key).expect("the 300 entry stays").c1_ms,
            300
        );
    }

    /// U37: a fill made, then a request whose hook runs after the merge.
    async fn u37_case(
        clustered: bool,
        fills: bool,
        clear: bool,
    ) -> (Answer, MetricQueryParams, usize) {
        let rig = rig_with(64 * 1024 * 1024, 50, clustered);
        rig.refresh_identity();
        let lag = |r: &Rig, v: u64| {
            for ago_ms in [20_000, 15_000, 10_000, 5_000, 0] {
                r.cache.record_lag(r.now() - ago_ms, v);
            }
        };
        if clustered {
            lag(&rig, 0);
        }
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        let calls = Calls::default();
        assert_eq!(
            run(&rig, &calls, request(query, range.clone()))
                .await
                .header,
            Header::Miss
        );
        let Rig { cache, clock } = rig;
        let cache = if clear {
            cache.with_after_merge(|c| c.clear())
        } else {
            cache.with_after_merge(|_| {})
        };
        let rig = Rig { cache, clock };
        if clustered && !fills {
            lag(&rig, 9);
        }
        let full_calls = AtomicUsize::new(0);
        let full = |asked: MetricQueryParams| {
            full_calls.fetch_add(1, Ordering::SeqCst);
            async move {
                R::Ok((
                    grid_matrix(&asked, 1_000.0),
                    Annotations::new(),
                    EvalFacts::unrouted(10),
                ))
            }
        };
        let tail = |asked: MetricQueryParams| async move {
            R::Ok((
                grid_matrix(&asked, 0.0),
                Annotations::new(),
                EvalFacts::unrouted(10),
            ))
        };
        let answer = answer_range(
            &rig.cache,
            request(query, range.clone()),
            full,
            tail,
            &always,
        )
        .await
        .expect("answered");
        (answer, range, full_calls.load(Ordering::SeqCst))
    }

    /// U37, after #835: a clear after the merge serves the merge and
    /// stores nothing; no full evaluation follows.
    #[tokio::test]
    async fn u37_a_clear_after_the_merge_serves_the_merge_and_stores_nothing() {
        // Control: no clear, a hit, the full closure not called.
        let (answer, _, full) = u37_case(false, true, false).await;
        assert_eq!(answer.header, Header::Hit, "control");
        assert_eq!(full, 0, "control");
        let (answer, _, full) = u37_case(true, false, false).await;
        assert_eq!(answer.header, Header::Hit, "control, no fill");
        assert_eq!(full, 0, "control, no fill");
        // (a) fills allowed: the store finds the generation moved.
        let (answer, _, full) = u37_case(false, true, true).await;
        assert_eq!(full, 0, "(a) full");
        assert_eq!(answer.header, Header::Hit, "(a)");
        assert_eq!(answer.through_ms, None, "(a) nothing stored");
        // (b) fills not allowed: the final generation read finds it moved.
        let (answer, _, full) = u37_case(true, false, true).await;
        assert_eq!(full, 0, "(b) full");
        assert_eq!(answer.header, Header::Hit, "(b)");
        assert_eq!(answer.through_ms, None, "(b) nothing kept");
    }

    // --- addendum 6 -------------------------------------------------------------

    #[test]
    fn u41_the_poll_s_statements_name_their_task() {
        assert_eq!(
            poll_settings().get("log_comment"),
            Some("background:read-cache-poll")
        );
    }

    #[tokio::test]
    async fn u40_an_answer_with_no_kept_series_is_not_stored() {
        // (a) empty answers, float and histogram.
        assert_eq!(keep(&QueryResult::Matrix(vec![]), 0, 100, 0), None, "(a)");
        assert_eq!(
            keep(&QueryResult::MatrixHist(vec![]), 0, 100, 0),
            None,
            "(a) histogram"
        );
        // (b) a series with points only after c1, float and histogram.
        let after = QueryResult::Matrix(vec![MatrixSeries {
            labels: labels("a"),
            points: vec![(110, 1.0), (120, 2.0)],
        }]);
        assert_eq!(keep(&after, 0, 100, 0), None, "(b)");
        let after_hist = QueryResult::MatrixHist(vec![HistMatrixSeries {
            labels: labels("a"),
            points: vec![(110, HistOrFloat::Hist(hist()))],
        }]);
        assert_eq!(keep(&after_hist, 0, 100, 0), None, "(b) histogram");
        // Control: a kept point makes an entry.
        let kept = QueryResult::Matrix(vec![MatrixSeries {
            labels: labels("a"),
            points: vec![(100, 1.0)],
        }]);
        assert!(keep(&kept, 0, 100, 0).is_some(), "control");
        // (c) through `answer_range`: an empty answer, then 41 points.
        let rig = rig();
        let end = rig.now().div_euclid(15_000) * 15_000;
        let range = params(end - 600_000, end, 15_000);
        let query = "rate(x[1m])";
        let full_calls = AtomicUsize::new(0);
        let tail_calls = AtomicUsize::new(0);
        let go = |answer: QueryResult| {
            let full = |_: MetricQueryParams| {
                full_calls.fetch_add(1, Ordering::SeqCst);
                async move { R::Ok((answer, Annotations::new(), EvalFacts::unrouted(0))) }
            };
            let tail = |asked: MetricQueryParams| {
                tail_calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    R::Ok((
                        grid_matrix(&asked, 0.0),
                        Annotations::new(),
                        EvalFacts::unrouted(0),
                    ))
                }
            };
            answer_range(
                &rig.cache,
                request(query, range.clone()),
                full,
                tail,
                &always,
            )
        };
        let first = go(QueryResult::Matrix(vec![])).await.expect("answered");
        assert_eq!(first.header, Header::Bypass, "(c) first header");
        assert_eq!(
            rig.cache.snapshot().bypass_total[4],
            ("no_fill", 1),
            "(c) no_fill"
        );
        assert_eq!(rig.cache.usage().1, 0, "(c) nothing stored");
        let second = go(grid_matrix(&range, 0.0)).await.expect("answered");
        assert_eq!(full_calls.load(Ordering::SeqCst), 2, "(c) full twice");
        assert_eq!(tail_calls.load(Ordering::SeqCst), 0, "(c) no tail");
        assert_eq!(second.header, Header::Miss, "(c) second header");
        let QueryResult::Matrix(items) = &second.result else {
            panic!("(c) a matrix")
        };
        assert_eq!(items[0].points.len(), 41, "(c) 41 points");
    }

    // --- the poll commit (#803) ---------------------------------------------------

    /// Runs `req` with full and tail closures that answer as `run_with`
    /// does and, when `flagging`, set `failed` when called; the guard reads
    /// `failed`.
    async fn run_guarded(
        rig: &Rig,
        calls: &Calls,
        req: RangeRequest<'_>,
        failed: &std::sync::atomic::AtomicBool,
        flagging: bool,
    ) -> Answer {
        let full = |asked: MetricQueryParams| {
            calls.full.fetch_add(1, Ordering::SeqCst);
            if flagging {
                failed.store(true, Ordering::SeqCst);
            }
            async move {
                R::Ok((
                    grid_matrix(&asked, 0.0),
                    Annotations::new(),
                    EvalFacts::unrouted(10),
                ))
            }
        };
        let tail = |asked: MetricQueryParams| {
            calls.tail.fetch_add(1, Ordering::SeqCst);
            if flagging {
                failed.store(true, Ordering::SeqCst);
            }
            async move {
                R::Ok((
                    grid_matrix(&asked, 0.0),
                    Annotations::new(),
                    EvalFacts::unrouted(10),
                ))
            }
        };
        let guard = || !failed.load(Ordering::SeqCst);
        answer_range(&rig.cache, req, full, tail, &guard)
            .await
            .expect("answered")
    }

    #[tokio::test]
    async fn u44_a_server_failure_during_the_evaluation_stores_no_fill() {
        let rig = rig();
        let query = "rate(x[5m])";
        let range = window(&rig, 0);
        let failed = std::sync::atomic::AtomicBool::new(false);
        // (a) a miss.
        let calls = Calls::default();
        let answer = run_guarded(&rig, &calls, request(query, range.clone()), &failed, true).await;
        assert_eq!(answer.header, Header::Bypass, "(a) flagged: header");
        assert_eq!(answer.outcome, Outcome::Miss, "(a) flagged: outcome");
        assert_eq!(rig.cache.usage().1, 0, "(a) flagged: nothing stored");
        failed.store(false, Ordering::SeqCst);
        let answer = run_guarded(&rig, &calls, request(query, range.clone()), &failed, false).await;
        assert_eq!(answer.header, Header::Miss, "(a) control");
        assert_eq!(rig.cache.usage().1, 1, "(a) control: stored");
        // (b) a hit.
        let before = rig.cache.lookup(&key_for(query, &range)).expect("kept");
        rig.advance(60_000);
        rig.refresh_identity();
        let p2 = shifted(&range, 60_000);
        let calls = Calls::default();
        let answer = run_guarded(&rig, &calls, request(query, p2.clone()), &failed, true).await;
        assert_eq!(answer.outcome, Outcome::Hit, "(b) flagged: outcome");
        assert_eq!(calls.tail.load(Ordering::SeqCst), 1, "(b) flagged: tail");
        assert_eq!(
            *rig.cache.lookup(&key_for(query, &p2)).expect("kept"),
            *before,
            "(b) flagged: the entry is unchanged"
        );
        failed.store(false, Ordering::SeqCst);
        let answer = run_guarded(&rig, &calls, request(query, p2.clone()), &failed, false).await;
        assert_eq!(answer.outcome, Outcome::Hit, "(b) control");
        assert!(
            rig.cache.lookup(&key_for(query, &p2)).expect("kept").c1_ms > before.c1_ms,
            "(b) control: replaced"
        );
    }

    #[test]
    fn u45_commit_poll_saves_each_read_and_clears_on_new_ids() {
        let rig = rig_with(1 << 20, 50, true);
        let read =
            |lag: Option<(i64, u64)>, wm: Option<(i64, Vec<(i64, i64)>)>, at: i64, ids: &str| {
                PollRead {
                    lag,
                    watermarks: wm,
                    shard_watermarks: Vec::new(),
                    identity: (at, vec![ids.to_string()]),
                }
            };
        rig.cache.commit_poll(read(
            Some((VIEW_MS - 5_000, 3)),
            Some((VIEW_MS - 5_000, vec![(60_000, 777)])),
            VIEW_MS - 5_000,
            "db",
        ));
        let generation = rig.cache.generation();
        let range = params(0, 0, 15_000);
        assert!(published(rig.cache.store(
            key_for("up", &range),
            small_entry(),
            generation
        )));
        rig.cache
            .commit_poll(read(Some((VIEW_MS, 0)), None, VIEW_MS, "db"));
        let view = rig.cache.poll_view();
        assert_eq!(
            view.lag,
            vec![(VIEW_MS - 5_000, 3), (VIEW_MS, 0)],
            "after 2: lag"
        );
        assert_eq!(
            view.watermarks,
            Some((VIEW_MS - 5_000, vec![(60_000, 777)])),
            "after 2: watermarks"
        );
        assert_eq!(
            view.identity_ok_at,
            Some(VIEW_MS),
            "after 2: identity_ok_at"
        );
        assert_eq!(rig.cache.generation(), generation, "after 2: generation");
        assert_eq!(rig.cache.usage().1, 1, "after 2: kept");
        rig.cache.commit_poll(read(
            None,
            Some((VIEW_MS, vec![(60_000, 5)])),
            VIEW_MS,
            "other",
        ));
        let view = rig.cache.poll_view();
        assert_eq!(
            view.lag,
            vec![(VIEW_MS - 5_000, 3), (VIEW_MS, 0)],
            "after 3: lag"
        );
        assert_eq!(
            view.watermarks,
            Some((VIEW_MS, vec![(60_000, 5)])),
            "after 3: watermarks"
        );
        assert_eq!(
            view.identity,
            Some(vec!["other".to_string()]),
            "after 3: identity"
        );
        assert_eq!(
            rig.cache.generation(),
            generation + 1,
            "after 3: generation"
        );
        assert_eq!(rig.cache.usage().1, 0, "after 3: emptied");
        assert_eq!(rig.cache.snapshot().clears_total, 1, "after 3: one clear");
    }

    #[tokio::test]
    async fn u46_a_new_identity_is_never_seen_beside_the_old_store() {
        use std::sync::atomic::AtomicBool;
        use std::sync::{Mutex as StdMutex, OnceLock, mpsc};
        let clock = Arc::new(AtomicI64::new(VIEW_MS));
        let clock_read = Arc::clone(&clock);
        let slot: Arc<OnceLock<Arc<ReadCache>>> = Arc::new(OnceLock::new());
        let held = Arc::new(AtomicBool::new(false));
        let early = Arc::new(AtomicBool::new(false));
        let ran = Arc::new(AtomicBool::new(false));
        type Pending = (std::thread::JoinHandle<()>, mpsc::Receiver<(Answer, usize)>);
        let pending: Arc<StdMutex<Option<Pending>>> = Arc::new(StdMutex::new(None));
        let query = "rate(x[5m])";
        let range = {
            let end = VIEW_MS.div_euclid(15_000) * 15_000;
            params(end - 7_200_000, end, 15_000)
        };
        let p2 = shifted(&range, 60_000);
        let hook = {
            let (slot, held, early, ran, pending, p2) = (
                Arc::clone(&slot),
                Arc::clone(&held),
                Arc::clone(&early),
                Arc::clone(&ran),
                Arc::clone(&pending),
                p2.clone(),
            );
            move |cache: &ReadCache| {
                if ran.swap(true, Ordering::SeqCst) {
                    return;
                }
                held.store(cache.poll.try_read().is_err(), Ordering::SeqCst);
                let shared = Arc::clone(slot.get().expect("the cache"));
                let p2 = p2.clone();
                let (tx, rx) = mpsc::channel();
                let thread = std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .expect("a runtime");
                    let full_calls = AtomicUsize::new(0);
                    let answer = rt.block_on(async {
                        let full = |asked: MetricQueryParams| {
                            full_calls.fetch_add(1, Ordering::SeqCst);
                            async move {
                                R::Ok((
                                    grid_matrix(&asked, 1_000.0),
                                    Annotations::new(),
                                    EvalFacts::unrouted(10),
                                ))
                            }
                        };
                        let tail = |asked: MetricQueryParams| async move {
                            R::Ok((
                                grid_matrix(&asked, 1_000.0),
                                Annotations::new(),
                                EvalFacts::unrouted(10),
                            ))
                        };
                        answer_range(&shared, request(query, p2), full, tail, &always)
                            .await
                            .expect("answered")
                    });
                    let _ = tx.send((answer, full_calls.load(Ordering::SeqCst)));
                });
                let got = rx.recv_timeout(std::time::Duration::from_secs(2));
                early.store(got.is_ok(), Ordering::SeqCst);
                let (tx2, rx2) = mpsc::channel();
                if let Ok(answer) = got {
                    let _ = tx2.send(answer);
                    *pending.lock().expect("pending") = Some((thread, rx2));
                } else {
                    *pending.lock().expect("pending") = Some((thread, rx));
                }
            }
        };
        let cache = Arc::new(
            ReadCache::new(ReadCacheConfig {
                budget_bytes: 64 * 1024 * 1024,
                tenant_share_pct: 50,
                clustered: false,
            })
            .with_clock(move || clock_read.load(Ordering::SeqCst))
            .with_before_identity_clear(hook),
        );
        let _ = slot.set(Arc::clone(&cache));
        let now = || clock.load(Ordering::SeqCst);
        cache.record_identity(now(), vec!["db".to_string()]);
        let full = |asked: MetricQueryParams| async move {
            R::Ok((
                grid_matrix(&asked, 0.0),
                Annotations::new(),
                EvalFacts::unrouted(10),
            ))
        };
        let tail = |asked: MetricQueryParams| async move {
            R::Ok((
                grid_matrix(&asked, 0.0),
                Annotations::new(),
                EvalFacts::unrouted(10),
            ))
        };
        let answer = answer_range(&cache, request(query, range), full, tail, &always)
            .await
            .expect("answered");
        assert_eq!(answer.header, Header::Miss, "the fill");
        clock.fetch_add(60_000, Ordering::SeqCst);
        cache.record_identity(now(), vec!["db".to_string()]);
        assert!(!ran.load(Ordering::SeqCst), "no clear for the same ids");
        cache.commit_poll(PollRead {
            lag: None,
            watermarks: None,
            shard_watermarks: Vec::new(),
            identity: (now(), vec!["new".to_string()]),
        });
        let (thread, rx) = pending
            .lock()
            .expect("pending")
            .take()
            .expect("the hook ran");
        let (answer, full_calls) = rx.recv().expect("the thread's answer");
        thread.join().expect("the thread");
        assert!(
            held.load(Ordering::SeqCst),
            "the poll lock is held at the clear"
        );
        assert!(!early.load(Ordering::SeqCst), "no answer before the clear");
        assert_eq!(answer.outcome, Outcome::Miss, "evaluated in full");
        assert_eq!(full_calls, 1, "the full closure once");
        assert_eq!(
            answer.result,
            grid_matrix(&p2, 1_000.0),
            "no kept point served"
        );
    }

    /// **W1 (issue #917 stage 0): each level's arm reads from its own last
    /// watermark.** With none, the text is the statement every poll sent
    /// before; with one, the arm carries `t_end >= ` that value and keeps its
    /// level's position.
    #[test]
    fn w1_each_level_arm_reads_from_its_own_watermark() {
        let none = [
            (0, "metric_samples_60s", None),
            (1, "metric_samples_720s", None),
        ];
        assert_eq!(
            watermark_sql("d", &none, false).as_deref(),
            Some(
                "SELECT toUInt32(0) AS level, toUInt32(toUInt32(1)) AS shard, max(t_end) AS watermark_ms \
                 FROM d.metric_samples_60s WHERE kind = 1 AND org_id = '' AND fingerprint = 0 GROUP BY level, shard \
                 UNION ALL \
                 SELECT toUInt32(1) AS level, toUInt32(toUInt32(1)) AS shard, max(t_end) AS watermark_ms \
                 FROM d.metric_samples_720s WHERE kind = 1 AND org_id = '' AND fingerprint = 0 GROUP BY level, shard"
            ),
            "no watermarks: today's text"
        );
        let both = [
            (0, "metric_samples_60s_dist", Some(1_800_000)),
            (1, "metric_samples_720s_dist", Some(1_440_000)),
        ];
        assert_eq!(
            watermark_sql("d", &both, true).as_deref(),
            Some(
                "SELECT toUInt32(0) AS level, toUInt32(_shard_num) AS shard, max(t_end) AS watermark_ms \
                 FROM d.metric_samples_60s_dist WHERE kind = 1 AND org_id = '' AND fingerprint = 0 \
                 AND t_end >= 1800000 GROUP BY level, shard \
                 UNION ALL \
                 SELECT toUInt32(1) AS level, toUInt32(_shard_num) AS shard, max(t_end) AS watermark_ms \
                 FROM d.metric_samples_720s_dist WHERE kind = 1 AND org_id = '' AND fingerprint = 0 \
                 AND t_end >= 1440000 GROUP BY level, shard"
            ),
            "one watermark per level: each arm its own"
        );
        let mixed = [
            (0, "metric_samples_60s", Some(1_800_000)),
            (2, "metric_samples_7200s", None),
        ];
        assert_eq!(
            watermark_sql("d", &mixed, false).as_deref(),
            Some(
                "SELECT toUInt32(0) AS level, toUInt32(toUInt32(1)) AS shard, max(t_end) AS watermark_ms \
                 FROM d.metric_samples_60s WHERE kind = 1 AND org_id = '' AND fingerprint = 0 \
                 AND t_end >= 1800000 GROUP BY level, shard \
                 UNION ALL \
                 SELECT toUInt32(2) AS level, toUInt32(toUInt32(1)) AS shard, max(t_end) AS watermark_ms \
                 FROM d.metric_samples_7200s WHERE kind = 1 AND org_id = '' AND fingerprint = 0 GROUP BY level, shard"
            ),
            "a level with no watermark reads whole; positions kept"
        );
    }

    /// **T6 (issue #888): the poll statements that read every replica cap a
    /// connect to one.** A replica whose address drops packets costs each
    /// 0.3 s, not 3 s; the single-node identity statement names no replica
    /// and carries no setting.
    #[test]
    fn the_every_replica_poll_statements_cap_a_replica_connect() {
        assert_eq!(
            lag_sql("c", "db"),
            "SELECT max(absolute_delay) AS lag_s FROM clusterAllReplicas('c', system.replicas) WHERE database = 'db' AND startsWith(table, 'metric_') SETTINGS skip_unavailable_shards = 1, connect_timeout_with_failover_ms = 100, connect_timeout_with_failover_secure_ms = 100"
        );
        assert_eq!(
            identity_sql(Some("c"), "db"),
            "SELECT arraySort(groupUniqArray(toString(uuid))) AS ids FROM clusterAllReplicas('c', system.databases) WHERE name = 'db' SETTINGS skip_unavailable_shards = 1, connect_timeout_with_failover_ms = 100, connect_timeout_with_failover_secure_ms = 100"
        );
        assert!(
            identity_sql(None, "db").ends_with("WHERE name = 'db'"),
            "{}",
            identity_sql(None, "db")
        );
    }

    // --- issue #917 stage 3: an entry copied from another server ------------

    /// A [`PeerLookup`] that counts its asks and returns `entry` when the
    /// asker accepts it; with `gate`, it signals the first `Notify` when
    /// asked and waits on the second before it answers.
    #[derive(Default)]
    struct StubPeers {
        /// Refuses every ask as past the limit.
        refuse: bool,
        entry: Option<Entry>,
        asks: AtomicUsize,
        gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    }

    impl PeerLookup for StubPeers {
        fn ask<'a>(&'a self, ask: PeerAsk<'a>) -> BoxFuture<'a, PeerCopy> {
            Box::pin(async move {
                if self.refuse {
                    self.asks.fetch_add(1, Ordering::SeqCst);
                    return Err(CopyPastLimit { limit: 7 });
                }
                Ok(self.answer(ask).await)
            })
        }

        fn may_ask(&self, _view: Option<&Arc<pulsus_recent::members::View>>) -> bool {
            true
        }
    }

    impl StubPeers {
        async fn answer(&self, ask: PeerAsk<'_>) -> Option<(Unowned<Entry>, Hold)> {
            {
                self.asks.fetch_add(1, Ordering::SeqCst);
                if let Some((asked, release)) = &self.gate {
                    asked.notify_one();
                    release.notified().await;
                }
                let entry = self.entry.clone()?;
                if !(ask.accept)(&entry) {
                    return None;
                }
                let hold = pulsus_recent::peer::Reserve::new(
                    Arc::new(AtomicU64::new(0)),
                    u64::MAX,
                    u64::MAX,
                )
                .take(0)?;
                Some((Unowned::new(|| entry), hold))
            }
        }
    }

    /// `rig()` asking `peers` on a miss.
    fn rig_asking(peers: &Arc<StubPeers>) -> Rig {
        let Rig { cache, clock } = rig();
        Rig {
            cache: cache.with_peers(Arc::clone(peers) as Arc<dyn PeerLookup>),
            clock,
        }
    }

    /// Server F's entry for `q` over `p`, filled by a miss.
    async fn filled_elsewhere(query: &str, params: MetricQueryParams) -> Entry {
        let filler = rig();
        let calls = Calls::default();
        let answer = run(&filler, &calls, request(query, params.clone())).await;
        assert_eq!(answer.outcome, Outcome::Miss, "F fills");
        (**filler
            .cache
            .lookup(&key_for(query, &params))
            .expect("F keeps it"))
        .clone()
    }

    /// **C1**: a miss with another server's usable entry is a hit on the
    /// copy: only the tail is evaluated, and the copy keeps its first fill.
    #[tokio::test]
    async fn c1_a_miss_copies_another_servers_entry_and_evaluates_its_tail() {
        let query = "sum(rate(m[1m]))";
        let probe = rig();
        let p_f = window(&probe, 1_800_000);
        let entry = filled_elsewhere(query, p_f.clone()).await;
        assert_eq!(entry.c1_ms, p_f.end_ms, "c1");
        let peers = Arc::new(StubPeers {
            entry: Some(entry.clone()),
            ..StubPeers::default()
        });
        let asking = rig_asking(&peers);
        asking.advance(60_000);
        asking.refresh_identity();
        let p_a = params(p_f.start_ms, p_f.end_ms + 15_000, 15_000);
        let calls = Calls::default();
        let first = run(&asking, &calls, request(query, p_a.clone())).await;
        assert_eq!(first.outcome, Outcome::Hit, "a hit on the copy");
        assert_eq!(counts(&calls), (1, 0), "(tail, full)");
        assert_eq!(
            *lock(&calls.tail_starts),
            vec![entry.c1_ms + 15_000],
            "the tail starts one step past the copy"
        );
        assert_eq!(peers.asks.load(Ordering::SeqCst), 1, "one ask");
        let kept = asking
            .cache
            .lookup(&key_for(query, &p_a))
            .expect("A keeps it");
        assert_eq!(
            kept.first_fill_ms, entry.first_fill_ms,
            "the first fill travels"
        );
        assert_eq!(asking.cache.snapshot().copies_total, 1, "one copy");

        asking
            .clock
            .store(entry.first_fill_ms + ENTRY_MAX_AGE_MS, Ordering::SeqCst);
        asking.refresh_identity();
        let second = run(&asking, &calls, request(query, p_a)).await;
        assert_eq!(second.outcome, Outcome::Miss, "the copy's hour is over");
        assert_eq!(counts(&calls), (1, 1), "(tail, full)");
    }

    /// **C2**: no ask before the local lookup, and none on a bypass.
    #[tokio::test]
    async fn c2_a_local_hit_and_a_bypass_send_no_ask() {
        let query = "sum(rate(m[1m]))";
        let peers = Arc::new(StubPeers::default());
        let rig = rig_asking(&peers);
        let range = window(&rig, 1_800_000);
        let calls = Calls::default();
        let answer = run(&rig, &calls, request(query, range.clone())).await;
        assert_eq!(answer.outcome, Outcome::Miss);
        assert_eq!(
            (peers.asks.load(Ordering::SeqCst), counts(&calls).1),
            (1, 1),
            "(asks, full)"
        );
        let answer = run(&rig, &calls, request(query, range.clone())).await;
        assert_eq!(answer.outcome, Outcome::Hit);
        assert_eq!(
            peers.asks.load(Ordering::SeqCst),
            1,
            "a local hit asks no one"
        );
        let mut req = request(query, range);
        req.facts.shape_allowed = false;
        let answer = run(&rig, &calls, req).await;
        assert_eq!(answer.outcome, Outcome::Bypass(BypassReason::Shape));
        assert_eq!(peers.asks.load(Ordering::SeqCst), 1, "a bypass asks no one");
    }

    /// **C3 (a)**: an entry past its hour on the asker is not copied.
    #[tokio::test]
    async fn c3a_an_entry_past_its_hour_is_not_copied() {
        let query = "sum(rate(m[1m]))";
        let probe = rig();
        let range = window(&probe, 1_800_000);
        let entry = filled_elsewhere(query, range.clone()).await;
        let peers = Arc::new(StubPeers {
            entry: Some(Entry {
                first_fill_ms: probe.now() - ENTRY_MAX_AGE_MS,
                ..entry
            }),
            ..StubPeers::default()
        });
        let rig = rig_asking(&peers);
        let calls = Calls::default();
        let answer = run(&rig, &calls, request(query, range)).await;
        assert_eq!(answer.outcome, Outcome::Miss);
        assert_eq!(counts(&calls).1, 1, "full");
        assert_eq!(peers.asks.load(Ordering::SeqCst), 1, "asked");
        assert_eq!(rig.cache.snapshot().copies_total, 0, "no copy");
    }

    /// **C3 (b)**: a clear during the ask: the copy is neither stored nor
    /// served.
    #[tokio::test]
    async fn c3b_a_clear_during_the_ask_drops_the_copy() {
        let query = "sum(rate(m[1m]))";
        let probe = rig();
        let range = window(&probe, 1_800_000);
        let entry = filled_elsewhere(query, range.clone()).await;
        let (asked, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let peers = Arc::new(StubPeers {
            entry: Some(entry),
            gate: Some((Arc::clone(&asked), Arc::clone(&release))),
            ..StubPeers::default()
        });
        let rig = rig_asking(&peers);
        let calls = Calls::default();
        let (answer, ()) = tokio::join!(run(&rig, &calls, request(query, range.clone())), async {
            tokio::time::timeout(std::time::Duration::from_secs(5), asked.notified())
                .await
                .expect("the ask was sent");
            rig.cache.clear();
            release.notify_one();
        });
        assert_eq!(answer.outcome, Outcome::Miss);
        assert_eq!(counts(&calls).1, 1, "full");
        assert_eq!(rig.cache.snapshot().copies_total, 0, "no copy");
        assert_eq!(
            rig.cache.kept_through(&key_for(query, &range)),
            None,
            "nothing kept"
        );
    }

    /// **C4**: a copy past `PULSUS_RECENT_REQUEST_LIMIT_BYTES` refuses the
    /// request with that error; it is not evaluated.
    #[tokio::test]
    async fn c4_a_copy_past_the_limit_refuses_the_request() {
        let query = "sum(rate(m[1m]))";
        let peers = Arc::new(StubPeers {
            refuse: true,
            ..StubPeers::default()
        });
        let rig = rig_asking(&peers);
        let range = window(&rig, 1_800_000);
        let calls = Calls::default();
        let full = |asked: MetricQueryParams| {
            calls.full.fetch_add(1, Ordering::SeqCst);
            async move {
                Ok::<Evaluated, ReadError>((
                    grid_matrix(&asked, 0.0),
                    Annotations::new(),
                    EvalFacts::unrouted(10),
                ))
            }
        };
        let tail = |asked: MetricQueryParams| {
            calls.tail.fetch_add(1, Ordering::SeqCst);
            async move {
                Ok::<Evaluated, ReadError>((
                    grid_matrix(&asked, 0.0),
                    Annotations::new(),
                    EvalFacts::unrouted(10),
                ))
            }
        };
        let got = answer_range(&rig.cache, request(query, range), full, tail, &always).await;
        assert!(
            matches!(got, Err(ReadError::RecentMemoryLimit { limit: 7 })),
            "the request's error carries the limit: {:?}",
            got.err()
        );
        assert_eq!(counts(&calls), (0, 0), "(tail, full): nothing evaluated");
        assert_eq!(peers.asks.load(Ordering::SeqCst), 1, "asked once");
    }

    // ---- issue #914: the preview ----

    /// U7: a preview answers the cache's own decision and touches nothing:
    /// no counter moves, and the entry it read is not made recent, so the
    /// next eviction still takes it.
    #[test]
    fn a_preview_decides_as_the_cache_and_changes_nothing() {
        let step = 15_000;
        let c1 = 40 * step;
        let range = params(0, c1 + 2 * step, step);
        let key = |query: &str| key_for(query, &range);
        let entry = Entry {
            c0_ms: 0,
            c1_ms: c1,
            first_fill_ms: VIEW_MS,
            ..small_entry()
        };
        let unit = charge(&key("qa"), &entry);
        // Room for two entries and not three.
        let rig = rig_with(unit * 5 / 2, 100, false);
        rig.cache.record_identity(VIEW_MS, vec!["db".to_string()]);
        let generation = rig.cache.generation();
        assert!(published(rig.cache.store(
            key("qa"),
            entry.clone(),
            generation
        )));
        assert!(published(rig.cache.store(
            key("qb"),
            entry.clone(),
            generation
        )));
        let counters = rig.cache.snapshot();

        match preview_range(&rig.cache, &request("qa", range.clone())) {
            RangePreview::Hit { tail } => {
                assert_eq!(tail.start_ms, c1 + step, "the tail starts after c1");
                assert_eq!(tail.end_ms, range.end_ms);
            }
            other => panic!("a hit: {other:?}"),
        }
        assert_eq!(
            preview_range(&rig.cache, &request("qa", params(0, c1, step))),
            RangePreview::Covered,
            "a range ending at c1 is covered"
        );
        assert_eq!(rig.cache.snapshot(), counters, "no counter moved");

        assert!(published(rig.cache.store(
            key("qc"),
            entry.clone(),
            generation
        )));
        assert!(
            rig.cache.lookup(&key("qa")).is_none(),
            "A, the oldest, evicted"
        );
        assert!(rig.cache.lookup(&key("qb")).is_some(), "B kept");
    }

    /// **T6-4** (issue #989 step 6.1), read_cache.rs's site S33: one level's
    /// watermark arm, whole and from a watermark.
    #[test]
    fn t6_4_read_cache_rs_site_is_exact() {
        use crate::metrics::t6_4::check;
        check(
            &[
                (
                    "S33 whole",
                    marker_arm("d", 0, "metric_samples_60s", None, "_shard_num"),
                ),
                (
                    "S33 from",
                    marker_arm("d", 1, "metric_samples_720s", Some(5), "toUInt32(1)"),
                ),
            ],
            T6_4_READ_CACHE,
        );
    }

    /// T6-4: read_cache.rs's texts on the base (ddc06311).
    const T6_4_READ_CACHE: &[(&str, &str)] = &[
        (
            "S33 whole",
            "SELECT toUInt32(0) AS level, toUInt32(_shard_num) AS shard, max(t_end) AS watermark_ms FROM d.metric_samples_60s WHERE kind = 1 AND org_id = '' AND fingerprint = 0 GROUP BY level, shard",
        ),
        (
            "S33 from",
            "SELECT toUInt32(1) AS level, toUInt32(toUInt32(1)) AS shard, max(t_end) AS watermark_ms FROM d.metric_samples_720s WHERE kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end >= 5 GROUP BY level, shard",
        ),
    ];
}
