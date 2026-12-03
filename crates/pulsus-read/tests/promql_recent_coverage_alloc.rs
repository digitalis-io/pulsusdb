//! Issue #917: the memory route's coverage check, for one series of a metric
//! the label cache lists 18,000 of, allocates no more than the route's
//! default test limit of 256 KiB. The check walks the metric's listed
//! series under the snapshot it resolved from; a copy of that list would
//! be 288,000 bytes the route does not charge.
//!
//! Own binary: the counting allocator serves the whole process, and this
//! file has one test.

#![cfg(target_os = "linux")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicIsize, Ordering};

use pulsus_model::{Fingerprint, LabelSet, series_fingerprint, series_name_prefix};
use pulsus_read::metrics::{
    DataWindow, LabelMatcher, LabelPassProbe, LabelledResolution, MatchOp, RegistrationRow,
};
use pulsus_recent::promql::{
    Committed, Coverage, GatherCounts, Gathered, PromqlStore, Read, StoreConfig, Value,
};

struct CountingAlloc;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

fn charge(n: isize) {
    let v = LIVE.fetch_add(n, Ordering::Relaxed) + n;
    PEAK.fetch_max(v, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            charge(layout.size() as isize);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            charge(layout.size() as isize);
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let q = unsafe { System.realloc(ptr, layout, new_size) };
        if !q.is_null() {
            LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
            charge(new_size as isize);
        }
        q
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

const SERIES: usize = 18_000;
const LIMIT: isize = 256 * 1024;
const NAME: &str = "service_requests";

fn labels(i: usize) -> LabelSet {
    LabelSet::from_verbatim(vec![("instance".to_string(), format!("worker-{i}"))])
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64
}

#[test]
fn one_series_of_an_18000_series_metric_is_checked_within_the_limit() {
    let now = now_ms();
    let hour = 3_600_000;
    let probe = LabelPassProbe::new_for_test();
    let mut rows: Vec<RegistrationRow> = (0..SERIES)
        .map(|i| RegistrationRow {
            fingerprint: series_fingerprint(NAME, &labels(i)),
            metric_name: NAME.to_string(),
            bucket_ms: now - now % hour,
            labels: labels(i).to_canonical_json(),
        })
        .collect();
    probe.apply_batch_for_test(&mut rows, true, now, now - 24 * hour);
    probe.commit_for_test(now, now - 24 * hour);
    assert_eq!(probe.series_count_for_test(), SERIES);

    let store = PromqlStore::new(StoreConfig {
        budget_bytes: 1 << 30,
        started_ms: now - hour,
    });
    let held = series_fingerprint(NAME, &labels(1));
    let prefix = series_name_prefix(NAME);
    store.commit(&[Committed {
        tenant: "",
        received_ms: now,
        fingerprint: held,
        name_prefix: prefix,
        unix_milli: now - 1_000,
        value: Value::Float(1.0f64.to_bits()),
    }]);
    let matchers = [LabelMatcher {
        key: "instance".to_string(),
        op: MatchOp::Eq,
        value: "worker-1".to_string(),
    }];

    let (ids, counts, peak) = probe.with_snapshot_for_test(|snap| {
        let base = LIVE.load(Ordering::Relaxed);
        PEAK.store(base, Ordering::Relaxed);
        let resolved = snap.resolve_labelled(
            NAME,
            &matchers,
            DataWindow {
                start_ms: now - 60_000,
                end_ms: now,
            },
        );
        let LabelledResolution::Series(pairs) = resolved else {
            panic!("the snapshot resolves the selector");
        };
        let ids: Vec<Fingerprint> = pairs.iter().map(|(fp, _)| *fp).collect();
        let listed = |f: &mut dyn FnMut(Fingerprint)| snap.for_each_listed(NAME, f);
        let mut counts = GatherCounts::default();
        let gathered = store.gather(
            "",
            now,
            &[Read {
                ids: &ids,
                lo: now - 60_000,
                hi: now,
                coverage: Some(Coverage {
                    name_prefix: prefix,
                    listed: &listed,
                }),
            }],
            |c| {
                counts = c.clone();
                true
            },
            |_, _, _, _| ControlFlow::Continue(()),
        );
        assert_eq!(gathered, Gathered::Done);
        let peak = PEAK.load(Ordering::Relaxed) - base;
        (ids, counts, peak)
    });
    assert_eq!(ids, vec![held]);
    assert_eq!((counts.held, counts.held_listed), (vec![1], vec![1]));
    assert!(
        peak < LIMIT,
        "resolving and checking one series of {SERIES} allocated {peak} bytes at peak, \
         over the {LIMIT}-byte limit"
    );
}
