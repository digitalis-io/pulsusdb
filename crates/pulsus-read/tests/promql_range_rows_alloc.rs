//! Issue #989 step 1 (the OOM fix): the bytes a pushed range node's rows
//! hold from the moment they arrive until the decoder has them all, at the
//! size that ended dev's reader: 4,000 groups × 600 steps.
//!
//! A counting global allocator, scoped to this one test binary and counting
//! per thread, as `exemplar_charge_alloc.rs` does. It counts **allocated
//! capacity**: every allocation's requested size, live until freed, so a
//! vector's spare capacity counts. The measured window starts before the
//! first row is built and ends with the last; each row is built
//! inside it, handed to the decoder and dropped as the reader's stream
//! does, so a decoder that keeps any row's own labels is charged for them.
//!
//! The bound: the runs, 16 bytes each, at twice their count (a growing
//! vector's capacity is at most double its length), plus 4 KiB per group
//! for its one shared key, its interned copy and the tables over them.
//!
//! Everything runs in the single `#[test]` below so no parallel test thread
//! can share the counter.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use pulsus_read::metrics::grouped::{RangeRows, runs_class};
use pulsus_read::metrics::grouped_rows::RunsRow;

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

/// The peak bytes allocated while `run` runs.
fn peak_of<T>(run: impl FnOnce() -> T) -> (T, i64) {
    LIVE.with(|c| c.set(0));
    PEAK.with(|c| c.set(0));
    COUNTING.with(|c| c.set(true));
    let out = black_box(run());
    COUNTING.with(|c| c.set(false));
    (out, PEAK.with(Cell::get))
}

fn bound() -> i64 {
    let cells = i64::from(GROUPS) * i64::from(STEPS);
    2 * cells * 16 + i64::from(GROUPS) * 4_096
}

/// Runs: each series' points in one row, under its number, each a run of its own.
fn runs() -> RangeRows {
    let mut rows = RangeRows::default();
    for sn in 1..=GROUPS {
        let row = RunsRow {
            sn,
            points: (0..STEPS).map(|gi| (gi, f64::from(gi))).collect(),
        };
        let class = runs_class(&row);
        rows.push_runs_as(row, class, STEPS);
    }
    rows
}

#[test]
fn a_large_node_holds_its_cells_and_one_key_a_group() {
    let bound = bound();
    let (rows, peak) = peak_of(runs);
    drop(rows);
    eprintln!("runs: peak {peak} bytes, bound {bound}");
    assert!(
        peak <= bound,
        "{peak} bytes allocated at the peak, over {bound} ({} B a run)",
        peak / (i64::from(GROUPS) * i64::from(STEPS))
    );
}
