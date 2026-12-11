//! Issue #989 step 1 (the OOM fix): the bytes a pushed range node's rows
//! hold from the moment they arrive until the decoder has them all, at the
//! size that ended dev's reader: 4,000 groups × 600 steps.
//!
//! A counting global allocator, scoped to this one test binary and counting
//! per thread, as `exemplar_charge_alloc.rs` does. It counts **allocated
//! capacity**: every allocation's requested size, live until freed, so a
//! vector's spare capacity counts. The measured window starts before the
//! first row is built and ends after `RangeRows::seal`; each row is built
//! inside it, handed to the decoder and dropped as the reader's stream
//! does, so a decoder that keeps any row's own labels is charged for them.
//!
//! The bound: the cells, 16 bytes each, at twice their count (a growing
//! vector's capacity is at most double its length), plus 4 KiB per group
//! for its one shared key, its interned copy and the tables over them.
//!
//! Everything runs in the single `#[test]` below so no parallel test thread
//! can share the counter.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use pulsus_read::metrics::grouped::{RangeCell, RangeRows};
use pulsus_read::metrics::grouped_rows::{KeyedAggRow, RangeAggRow};

struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<i64> = const { Cell::new(0) };
    static PEAK: Cell<i64> = const { Cell::new(0) };
}

fn add_live(bytes: i64) {
    let on = COUNTING.try_with(Cell::get).unwrap_or(false);
    if on {
        let _ = LIVE.try_with(|c| {
            let now = c.get() + bytes;
            c.set(now);
            let _ = PEAK.try_with(|p| p.set(p.get().max(now)));
        });
    }
}

// SAFETY: delegates verbatim to the system allocator; the only side effect
// is a thread-local integer update, which allocates nothing and cannot
// re-enter the allocator.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add_live(layout.size() as i64);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        add_live(-(layout.size() as i64));
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        add_live(layout.size() as i64);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        add_live(new_size as i64 - layout.size() as i64);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

const GROUPS: u32 = 4_000;
const STEPS: u32 = 600;

/// The peak bytes allocated while `f` runs.
fn peak_of<T>(f: impl FnOnce() -> T) -> (T, i64) {
    LIVE.with(|c| c.set(0));
    PEAK.with(|c| c.set(0));
    COUNTING.with(|c| c.set(true));
    let out = black_box(f());
    COUNTING.with(|c| c.set(false));
    (out, PEAK.with(Cell::get))
}

/// Group `g`'s key: `w904_land`'s labels less `instance`, nine pairs.
fn key(g: u32) -> Vec<(String, String)> {
    let mut out = vec![("job".to_string(), "api".to_string())];
    for (k, m) in [3u32, 5, 7, 11, 13, 17, 19, 23].into_iter().enumerate() {
        let letter = (b'a' + k as u8) as char;
        out.push((format!("k{}", k + 1), format!("{letter}{}", g % m)));
    }
    out
}

fn sentinels() -> [RangeAggRow; 2] {
    [
        RangeAggRow {
            gid: vec![(String::new(), String::new())],
            gi: 0,
            agg: Some(0.0),
        },
        RangeAggRow {
            gid: vec![(String::new(), "hist_n".to_string())],
            gi: 0,
            agg: Some(0.0),
        },
    ]
}

fn bound() -> i64 {
    let cells = i64::from(GROUPS) * i64::from(STEPS);
    2 * cells * std::mem::size_of::<RangeCell>() as i64 + i64::from(GROUPS) * 4_096
}

/// Plain rows: each carries its group's key, built as it arrives.
fn plain() -> RangeRows {
    let mut rows = RangeRows::default();
    for gi in 0..STEPS {
        for g in 0..GROUPS {
            rows.push_plain(RangeAggRow {
                gid: key(g),
                gi,
                agg: Some(f64::from(g)),
            });
        }
    }
    for s in sentinels() {
        rows.push_plain(s);
    }
    rows.seal().expect("sealed")
}

/// Keyed rows: the data rows by group number, the sentinels, then each key
/// once, in the statement's order.
fn keyed() -> RangeRows {
    let mut rows = RangeRows::default();
    for gi in 0..STEPS {
        for g in 0..GROUPS {
            rows.push_keyed(KeyedAggRow {
                arm: 0,
                gx: g + 1,
                gid: Vec::new(),
                gi,
                agg: Some(f64::from(g)),
            });
        }
    }
    for s in sentinels() {
        rows.push_keyed(KeyedAggRow {
            arm: 1,
            gx: 0,
            gid: s.gid,
            gi: 0,
            agg: s.agg,
        });
    }
    for g in 0..GROUPS {
        rows.push_keyed(KeyedAggRow {
            arm: 2,
            gx: g + 1,
            gid: key(g),
            gi: 0,
            agg: None,
        });
    }
    rows.seal().expect("sealed")
}

#[test]
fn a_large_node_holds_its_cells_and_one_key_a_group() {
    assert_eq!(std::mem::size_of::<RangeCell>(), 16, "a cell");
    let bound = bound();
    let mut failures = Vec::new();
    for (form, build) in [("plain", plain as fn() -> RangeRows), ("keyed", keyed)] {
        let (rows, peak) = peak_of(build);
        drop(rows);
        eprintln!("{form}: peak {peak} bytes, bound {bound}");
        if peak > bound {
            failures.push(format!(
                "{form}: {peak} bytes allocated at the peak, over {bound} ({} B a cell)",
                peak / (i64::from(GROUPS) * i64::from(STEPS))
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
