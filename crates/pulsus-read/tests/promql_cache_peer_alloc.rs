//! Issue #917 stage 3 (M1): an entry copied from another server is held
//! within its ask's allowance. The zipped reply, the gzip decoder, the
//! unzipped reply and the decoded entry are each reserved before they are
//! allocated, and each is allocated once at its size: an intermediate copy,
//! an unreserved decoder or an allocation before its reservation passes
//! the bounds below.
//!
//! Own binary: the counting allocator serves the whole process. It counts
//! only the test's own thread, while counting is on.

#![cfg(target_os = "linux")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use pulsus_model::Tenant;
use pulsus_read::metrics::exec::ReadMix;
use pulsus_read::metrics::promql_cache_peer::{
    answer_ask, decode_ask, decode_entry, encode_ask, encode_entry,
};
use pulsus_read::metrics::read_cache::{
    CacheKey, Entry, Points, PollRead, ReadCache, ReadCacheConfig, StoreOutcome, charge,
};
use pulsus_recent::peer::{Reserve, pool_held};
use pulsus_recent::wire::{DECODER_BYTES, gunzip_reserved, gzip};

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    let _ = COUNTING.try_with(|c| {
        if c.get() {
            let live = LIVE.with(|l| {
                l.set(l.get() + bytes);
                l.get()
            });
            PEAK.with(|p| p.set(p.get().max(live)));
        }
    });
}

struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { System.alloc(layout) };
        if !block.is_null() {
            count(layout.size() as isize);
        }
        block
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { System.alloc_zeroed(layout) };
        if !block.is_null() {
            count(layout.size() as isize);
        }
        block
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            count(new_size as isize - layout.size() as isize);
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

/// Starts counting from zero: the peak is above this moment.
fn reset() {
    LIVE.with(|l| l.set(0));
    PEAK.with(|p| p.set(0));
    COUNTING.with(|c| c.set(true));
}

/// The peak live bytes above the last [`reset`].
fn peak() -> u64 {
    PEAK.with(|p| p.get()).max(0) as u64
}

const SERIES: usize = 3_072;
const POINTS: usize = 241;

fn key() -> CacheKey {
    CacheKey {
        tenant: Tenant::from_header(None, false).expect("the empty tenant"),
        query: Arc::from("sum by (instance) (rate(node_cpu_seconds_total[1m]))"),
        step_ms: 15_000,
        phase_ms: 0,
        lookback_ms: 300_000,
        resolution_ms: 0,
        levels_id: 0,
    }
}

/// 3,072 series of `points` points, their points in one allocation, as
/// the cache keeps them.
fn entry_of(points: usize) -> Entry {
    let start = 1_700_000_000_000i64;
    let mut all = Vec::with_capacity(SERIES * POINTS);
    let mut series = Vec::with_capacity(SERIES);
    for i in 0..SERIES {
        let from = all.len();
        for k in 0..points {
            all.push((start + 15_000 * k as i64, (i * points + k) as f64 * 0.25));
        }
        series.push((
            vec![
                ("instance".to_string(), format!("node-{i:04}:9100")),
                ("job".to_string(), format!("node-exporter-{}", i % 7)),
            ],
            from..all.len(),
        ));
    }
    let all: Arc<[(i64, f64)]> = Arc::from(all);
    let entry = Entry {
        series: series
            .into_iter()
            .map(|(l, r)| (l, Points::Flat(Arc::clone(&all), r)))
            .collect(),
        c0_ms: start,
        c1_ms: start + 15_000 * (points as i64 - 1),
        first_fill_ms: start + 3_600_000,
        bytes: 0,
        reads: ReadMix::Unrouted,
    };
    // As the cache keeps it: a clone's strings and vectors are at their length.
    entry.clone()
}

fn entry() -> Entry {
    entry_of(POINTS)
}

fn reserve(a: u64) -> (Arc<AtomicU64>, Reserve) {
    let pool = Arc::new(AtomicU64::new(0));
    let r = Reserve::new(Arc::clone(&pool), a, a);
    (pool, r)
}

#[test]
fn a_copied_entry_is_held_within_its_allowance() {
    let cache_key = key();
    let held = entry();
    let charged = charge(&cache_key, &held);
    let raw = encode_entry(&held);
    let zipped_src = gzip(&raw);
    drop(held);
    let (zipped, unzipped) = (zipped_src.len() as u64, raw.len() as u64);
    eprintln!("charge {charged} B, raw {unzipped} B, zipped {zipped} B");

    // The whole receive: the zipped reply, inflation, then the decode.
    let allowance = 2 * charged + 131_072;
    let (pool, room) = reserve(allowance);
    reset();
    let hz = room.take(zipped).expect("the zipped reply fits");
    let buf = zipped_src.clone();
    let (out, hu) = gunzip_reserved(&buf, &room).expect("inflates");
    let inflation_peak = peak();
    drop((buf, hz));
    let (decoded, he) = decode_entry(&out, &cache_key, &room).expect("decodes");
    drop((out, hu));
    let whole_peak = peak();
    COUNTING.with(|c| c.set(false));
    assert!(
        whole_peak <= allowance,
        "peak {whole_peak} B above the allowance {allowance} B"
    );
    assert!(
        inflation_peak <= zipped + unzipped + DECODER_BYTES,
        "inflation peak {inflation_peak} B above zipped + unzipped + decoder {} B",
        zipped + unzipped + DECODER_BYTES
    );
    assert_eq!(
        charge(&cache_key, &decoded),
        charged,
        "the decoded entry's charge"
    );
    assert_eq!(
        pool_held(&pool),
        charged,
        "the pool holds the decoded charge"
    );
    drop((decoded, he));
    assert_eq!(pool_held(&pool), 0, "released");

    // A refused decode allocates nothing first.
    let allowance = unzipped + charged - 1;
    let (pool, room) = reserve(allowance);
    let (out, hu) = gunzip_reserved(&zipped_src, &room).expect("inflation fits");
    reset();
    let refused = decode_entry(&out, &cache_key, &room);
    let after = peak();
    COUNTING.with(|c| c.set(false));
    assert!(refused.is_err(), "the decode is refused at {allowance} B");
    assert!(after < 64 * 1024, "{after} B allocated by a refused decode");
    drop((refused, out, hu));
    assert_eq!(pool_held(&pool), 0, "released");

    // The inflation's own boundary, the zipped reply held.
    let bound = zipped + unzipped + DECODER_BYTES;
    eprintln!("inflation bound {bound} B");
    let (_pool, room) = reserve(bound - 1);
    let hz = room.take(zipped).expect("the zipped reply fits");
    assert!(
        gunzip_reserved(&zipped_src, &room).is_err(),
        "refused one byte under {bound} B"
    );
    drop(hz);
    let (_pool, room) = reserve(bound);
    let hz = room.take(zipped).expect("the zipped reply fits");
    assert!(
        gunzip_reserved(&zipped_src, &room).is_ok(),
        "completes at {bound} B"
    );
    drop(hz);

    // Trailing bytes: the member's last four bytes again, the stated size
    // unchanged.
    let mut longer = zipped_src.clone();
    longer.extend_from_slice(&zipped_src[zipped_src.len() - 4..]);
    let (_pool, r) = reserve(u64::MAX);
    let got = gunzip_reserved(&longer, &r);
    assert!(
        matches!(&got, Err(e) if *e != pulsus_recent::wire::PAST_LIMIT),
        "malformed: {:?}",
        got.as_ref().map(|(o, _)| o.len())
    );
}

/// The copy kept in the cache for the request it answers: the decoded entry
/// is stored and served as one, never copied, so the whole receive through
/// the store stays within the ask's allowance. 3,072 series of six points:
/// their labels are most of the entry.
#[test]
fn a_copied_entry_is_stored_within_its_allowance() {
    let cache_key = key();
    let held = entry_of(6);
    let charged = charge(&cache_key, &held);
    let raw = encode_entry(&held);
    let zipped_src = gzip(&raw);
    drop(held);
    let (zipped, unzipped) = (zipped_src.len() as u64, raw.len() as u64);
    drop(raw);
    let allowance = (charged + unzipped).max(zipped + unzipped + DECODER_BYTES);
    let cache = ReadCache::new(ReadCacheConfig {
        budget_bytes: 1 << 30,
        tenant_share_pct: 100,
        clustered: false,
    });
    let generation = cache.generation();
    let (_pool, room) = reserve(allowance);
    reset();
    let hz = room.take(zipped).expect("the zipped reply fits");
    let buf = zipped_src.clone();
    let (out, hu) = gunzip_reserved(&buf, &room).expect("inflates");
    drop((buf, hz));
    let (d, hold) = decode_entry(&out, &cache_key, &room).expect("decodes");
    drop((out, hu));
    let (kept, outcome) = cache.keep_copy(cache_key.clone(), d, generation);
    let high = peak();
    COUNTING.with(|c| c.set(false));
    eprintln!(
        "charge {charged} B; allowance {allowance} B, reserved peak {} B, allocated peak {high} B",
        room.peak()
    );
    assert!(
        matches!(outcome, StoreOutcome::Published { .. }),
        "stored: {outcome:?}"
    );
    assert_eq!(charge(&cache_key, &kept), charged, "the entry served");
    assert!(
        high <= allowance,
        "peak {high} B above the allowance {allowance} B"
    );
    drop((kept, hold));
}

/// An answer past the answering server's limit is refused before it is
/// encoded: nothing of its size is allocated.
#[test]
fn an_answer_past_the_limit_allocates_nothing_of_its_size() {
    let cache_key = key();
    let held = entry();
    let length = encode_entry(&held).len() as u64;
    let cache = ReadCache::new(ReadCacheConfig {
        budget_bytes: 1 << 30,
        tenant_share_pct: 100,
        clustered: false,
    });
    let now = cache.now_ms();
    let ids = vec!["db".to_string()];
    cache.commit_poll(PollRead {
        lag: None,
        watermarks: None,
        shard_watermarks: Vec::new(),
        identity: (now, ids.clone()),
    });
    let mut e = held;
    e.first_fill_ms = now;
    let start = e.c0_ms;
    cache.store(cache_key.clone(), e, cache.generation());
    let ask = decode_ask(&encode_ask(&cache_key, start, &ids, u64::MAX)).expect("an ask");
    reset();
    let refused = answer_ask(&cache, &ask, length - 1);
    let after = peak();
    COUNTING.with(|c| c.set(false));
    assert!(refused.is_err(), "{length} B refused at {} B", length - 1);
    assert!(
        after < 64 * 1024,
        "{after} B allocated by a refused answer of {length} B"
    );
    let sent = answer_ask(&cache, &ask, length).expect("at the limit");
    assert_eq!(
        sent.map(|r| r.len() as u64),
        Some(length),
        "sent at the limit"
    );
}
