//! The counts with the allocator in place: a binary of its own, because the
//! allocator serves the whole process.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use pulsus_meter::{
    Counting, Meter, Metered, Unowned, arrived, current, lent, off, outside, within,
};

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const MIB: usize = 1 << 20;

fn count(meter: &Meter) -> i64 {
    meter.signed()
}

fn block(size: usize) -> i64 {
    ((size + 23) & !15).max(32) as i64
}

/// Waits once, holding a mebibyte.
async fn holds() -> usize {
    let held = vec![1u8; MIB];
    let mut asked = false;
    std::future::poll_fn(|_| {
        if std::mem::replace(&mut asked, true) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    held.len()
}

fn poll<W: Future + Unpin>(work: &mut W) -> Poll<W::Output> {
    pin!(work).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn every_way_to_allocate_is_counted_and_taken_off() {
    let meter = Meter::default();
    within(&meter, || {
        let plain: Vec<u8> = Vec::with_capacity(1_000);
        let zeroed = vec![0u8; 1_000];
        let mut grown: Vec<u8> = Vec::with_capacity(1);
        grown.reserve_exact(1_000);
        std::mem::forget((plain, zeroed, grown));
    });
    assert_eq!(count(&meter), 3 * block(1_000));
    let kept = within(&meter, || vec![0u8; MIB]);
    within(&meter, || drop(kept));
    assert_eq!(count(&meter), 3 * block(1_000));
}

#[test]
fn an_allocation_the_system_refuses_is_not_counted() {
    let meter = Meter::default();
    within(&meter, || {
        let refused = Vec::<u8>::new().try_reserve_exact(isize::MAX as usize - 64);
        assert!(refused.is_err());
        let mut some = vec![1u8; 100];
        assert!(some.try_reserve_exact(isize::MAX as usize - 200).is_err());
    });
    assert_eq!(count(&meter), 0);
}

#[test]
fn a_long_piece_of_work_tells_before_it_ends() {
    let meter = Meter::default();
    within(&meter, || {
        let mut kept = Vec::new();
        for size in 1..=100 {
            kept.push(vec![0u8; 10_000]);
            let short = size * block(10_000) - count(&meter);
            assert!(short < 80_000, "{short}");
        }
    });
}

#[test]
fn work_inside_work_goes_to_the_inner_and_then_to_the_outer_again() {
    let (outer, inner) = (Meter::default(), Meter::default());
    let sizes = within(&outer, || {
        let first = vec![0u8; 1_000];
        let second = within(&inner, || vec![0u8; 2_000]);
        let nobody = outside(|| vec![0u8; 4_000]);
        (first, second, nobody, vec![0u8; 8_000])
    });
    assert_eq!(count(&outer), block(1_000) + block(8_000));
    assert_eq!(count(&inner), block(2_000));
    let more = vec![0u8; MIB];
    assert_eq!(count(&outer), block(1_000) + block(8_000), "nobody's again");
    drop((sizes, more));
    assert_eq!(
        count(&outer),
        block(1_000) + block(8_000),
        "freed for nobody"
    );
}

#[test]
fn work_dropped_half_way_leaves_nothing() {
    let (meter, next) = (Meter::default(), Meter::default());
    let mut work = Metered::new(Arc::clone(&meter), holds());
    assert!(poll(&mut work).is_pending());
    assert!(count(&meter) >= MIB as i64);
    drop(work);
    assert_eq!(count(&meter), 0);
    assert!(current().is_none());
    within(&next, || ());
    assert_eq!(count(&next), 0, "nothing on the thread for the next");
}

#[test]
fn work_that_ends_leaves_nothing() {
    let meter = Meter::default();
    let mut work = Metered::new(Arc::clone(&meter), holds());
    assert!(poll(&mut work).is_pending());
    assert_eq!(poll(&mut work), Poll::Ready(MIB));
    drop(work);
    assert_eq!(count(&meter), 0);
}

#[test]
fn a_panic_leaves_nothing_but_its_message() {
    let (meter, next) = (Meter::default(), Meter::default());
    let mut work = Metered::new(Arc::clone(&meter), async {
        holds().await;
        let _held = vec![1u8; MIB];
        panic!("in the middle")
    });
    assert!(poll(&mut work).is_pending());
    assert!(catch_unwind(AssertUnwindSafe(|| poll::<_>(&mut work))).is_err());
    assert!(current().is_none(), "the thread works for nobody");
    drop(work);
    let left = count(&meter);
    assert!((0..4_096).contains(&left), "{left}");
    within(&next, || ());
    assert_eq!(count(&next), 0);
}

#[test]
fn a_panic_inside_work_goes_back_to_the_outer() {
    let (outer, inner) = (Meter::default(), Meter::default());
    within(&outer, || {
        let caught = catch_unwind(|| within(&inner, || panic!("inside")));
        assert!(caught.is_err());
        assert!(Arc::ptr_eq(&current().expect("the outer"), &outer));
    });
}

#[test]
fn a_thread_counts_from_its_start_to_its_end() {
    /// Allocates and frees while its thread ends, after or before the
    /// thread's other values.
    struct AtTheEnd(Vec<u8>, Option<Meter>);
    impl Drop for AtTheEnd {
        fn drop(&mut self) {
            assert!(current().is_none());
            let work = || drop(vec![self.0.clone(); 1_000]);
            match &self.1 {
                Some(meter) => within(meter, work),
                None => work(),
            }
        }
    }
    thread_local! {
        static LAST: std::cell::RefCell<Option<AtTheEnd>> = const { std::cell::RefCell::new(None) };
    }
    let meter = Meter::default();
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let meter = Arc::clone(&meter);
            std::thread::spawn(move || {
                LAST.with(|last| {
                    let at_the_end = AtTheEnd(vec![0; 1_000], Some(Arc::clone(&meter)));
                    last.replace(Some(at_the_end));
                });
                within(&meter, || std::mem::forget(vec![0u8; 1_000]));
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("a thread that ends");
    }
    assert_eq!(count(&meter), 8 * block(1_000));
    assert_eq!(Arc::strong_count(&meter), 1, "no count is left behind");
}

#[test]
fn bytes_lent_are_freed_for_their_request_by_whoever_drops_them() {
    let (meter, other) = (Meter::default(), Meter::default());
    let sent = within(&meter, || lent(Bytes::from(vec![0u8; MIB])));
    let part = sent.slice(10..20);
    drop(sent);
    assert!(count(&meter) >= MIB as i64, "a part holds all of it");
    std::thread::spawn(move || within(&other, || drop(part)))
        .join()
        .expect("dropped");
    assert_eq!(count(&meter), 0);
}

#[test]
fn bytes_that_arrive_are_nobody_s() {
    let meter = Meter::default();
    let frame = Bytes::from(vec![0u8; MIB]);
    within(&meter, || drop(arrived(frame)));
    assert_eq!(count(&meter), 0);
}

#[test]
fn what_is_unowned_is_freed_for_nobody_by_whoever_is_last() {
    let (meter, last) = (Meter::default(), Meter::default());
    let kept = within(&meter, || Unowned::new(|| Arc::new(vec![0u8; MIB])));
    assert_eq!(count(&meter), 0);
    assert_eq!(kept.len(), MIB);
    within(&last, || drop(kept));
    assert_eq!(count(&last), 0);
}

#[test]
fn a_count_below_zero_reads_as_none() {
    let meter = Meter::default();
    let kept = vec![0u8; 1_000];
    within(&meter, || drop(kept));
    assert_eq!((count(&meter), meter.bytes()), (-block(1_000), 0));
}

/// Both ways, and not at the tolerance: the only test here that leaves more.
#[test]
fn a_count_that_is_off_at_the_end_is_told() {
    let ends_with = |bytes: i64| {
        let before = off().0;
        Meter::default().add(bytes);
        off().0 - before
    };
    assert_eq!(ends_with(MIB as i64), 0);
    assert_eq!(ends_with(MIB as i64 + 1), 1);
    assert_eq!(ends_with(-(MIB as i64) - 1), 1);
    assert!(off().1 > MIB as u64);
}
