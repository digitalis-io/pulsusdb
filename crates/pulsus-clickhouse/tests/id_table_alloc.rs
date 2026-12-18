//! Issue #989 step P3a, T-P3a-9: sizing an ID table allocates nothing, and
//! encoding it allocates once, exactly its size, and never reallocates.
//!
//! A binary of its own: a counting `#[global_allocator]`, as
//! `pulsus-read`'s `promql_range_rows_alloc.rs`. Counts are per thread, so
//! the test harness's other threads do not reach them.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use pulsus_clickhouse::id_table;

struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static REALLOCS: Cell<u64> = const { Cell::new(0) };
    static LAST_SIZE: Cell<usize> = const { Cell::new(0) };
}

fn note(size: usize, realloc: bool) {
    let _ = COUNTING.try_with(|c| {
        if !c.get() {
            return;
        }
        if realloc {
            let _ = REALLOCS.try_with(|n| n.set(n.get() + 1));
        } else {
            let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
            let _ = LAST_SIZE.try_with(|n| n.set(size));
        }
    });
}

// SAFETY: delegates verbatim to the system allocator; the only side effect
// is a thread-local integer update, which allocates nothing and cannot
// re-enter the allocator.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size(), false);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size(), false);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size, true);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

/// `(allocations, reallocations, the last allocation's size)` while `f`
/// runs.
fn counted<T>(f: impl FnOnce() -> T) -> (T, u64, u64, usize) {
    ALLOCS.with(|c| c.set(0));
    REALLOCS.with(|c| c.set(0));
    LAST_SIZE.with(|c| c.set(0));
    COUNTING.with(|c| c.set(true));
    let out = black_box(f());
    COUNTING.with(|c| c.set(false));
    (
        out,
        ALLOCS.with(Cell::get),
        REALLOCS.with(Cell::get),
        LAST_SIZE.with(Cell::get),
    )
}

#[test]
fn sizing_allocates_nothing_and_encoding_allocates_once() {
    // 1,000 rows, labels of 0 to 300 bytes, built before counting.
    let rows: Vec<(u128, u64, String)> = (0..1_000u64)
        .map(|i| {
            (
                u128::from(i) << 70 | u128::from(i),
                i,
                "l".repeat((i as usize * 7) % 301),
            )
        })
        .collect();
    let source = || rows.iter().map(|(fp, rank, l)| (*fp, *rank, l.as_str()));

    let (size, allocs, reallocs, _) = counted(|| id_table::size(source()));
    assert_eq!((allocs, reallocs), (0, 0), "sizing allocates nothing");

    let (encoded, allocs, reallocs, last) = counted(|| id_table::encode(source));
    assert_eq!(allocs, 1, "encoding allocates once");
    assert_eq!(last as u64, size, "exactly the size");
    assert_eq!(reallocs, 0, "and never grows");
    assert_eq!(encoded.len() as u64, size);
}
