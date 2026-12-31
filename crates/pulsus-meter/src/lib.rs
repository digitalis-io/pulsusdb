//! What each request's own work allocates and frees, counted where it runs.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};

use bytes::Bytes;

/// What one request has allocated and not freed yet, and the signal that
/// ends it.
#[derive(Debug, Default)]
pub struct Count {
    bytes: AtomicI64,
    stopped: Arc<AtomicBool>,
}

/// Whoever holds one works for the request, or holds memory of it.
pub type Meter = Arc<Count>;

/// How much may be left on a count when its last holder has gone, either way.
pub const LEFT_AT_MOST: u64 = 1 << 20;

/// The most a count was off by, and how many were off by more than
/// [`LEFT_AT_MOST`].
static MOST_OFF: AtomicU64 = AtomicU64::new(0);
static OFF: AtomicU64 = AtomicU64::new(0);

impl Count {
    /// Never below zero: the thread that frees may tell before the one that
    /// allocated.
    pub fn bytes(&self) -> u64 {
        self.signed().max(0) as u64
    }

    /// Below zero when more was freed for it than it allocated.
    pub fn signed(&self) -> i64 {
        self.bytes.load(Relaxed)
    }

    /// Allocated, or freed when below zero.
    pub fn add(&self, bytes: i64) {
        self.bytes.fetch_add(bytes, Relaxed);
    }

    /// Tells the request to stop; whether this was the first time.
    pub fn stop(&self) -> bool {
        !self.stopped.swap(true, Relaxed)
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Relaxed)
    }

    /// The stop signal, for work that runs on another thread.
    pub fn stop_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopped)
    }
}

impl Drop for Count {
    /// Everything it allocated is freed by now. What is left was freed for
    /// another, or belongs to one: an owner's mark is missing somewhere.
    fn drop(&mut self) {
        let off = self.bytes.get_mut().unsigned_abs();
        MOST_OFF.fetch_max(off, Relaxed);
        if off > LEFT_AT_MOST {
            OFF.fetch_add(1, Relaxed);
        }
    }
}

/// How many counts were off since the start, and by how much at the most.
pub fn off() -> (u64, u64) {
    (OFF.load(Relaxed), MOST_OFF.load(Relaxed))
}

thread_local! {
    /// The handle of the request this thread works for now, or null.
    static OWNER: Cell<*const Meter> = const { Cell::new(std::ptr::null()) };
    /// Allocated less freed, not told yet.
    static PENDING: Cell<i64> = const { Cell::new(0) };
}

/// How far a thread's own sum may go before it tells the request's count.
const TELL: i64 = 1 << 16;

/// What the block of `size` bytes takes from the system's allocator.
#[inline]
fn block(size: usize) -> i64 {
    ((size + 23) & !15).max(32) as i64
}

/// Adds to what this thread has not told yet, if it works for a request.
/// Nothing here allocates, panics or waits: it runs inside the allocator.
#[inline]
fn moved(bytes: i64) {
    let owner = OWNER.try_with(Cell::get).unwrap_or(std::ptr::null());
    if owner.is_null() {
        return;
    }
    let _ = PENDING.try_with(|pending| {
        let sum = pending.get().wrapping_add(bytes);
        pending.set(sum);
        if !(-TELL..=TELL).contains(&sum) {
            tell();
        }
    });
}

#[cold]
#[inline(never)]
fn tell() {
    let sum = PENDING.try_with(|pending| pending.replace(0)).unwrap_or(0);
    owner(|count| count.add(sum));
}

/// Asks the count of the request this thread works for now, if any.
fn owner<T>(ask: impl FnOnce(&Meter) -> T) -> Option<T> {
    let owner = OWNER.try_with(Cell::get).unwrap_or(std::ptr::null());
    // SAFETY: only `Within` sets a pointer that is not null. It is that of a
    // `Meter` it borrows, and it is taken back before the borrow ends.
    (!owner.is_null()).then(|| ask(unsafe { &*owner }))
}

/// Whether the request this thread works for now was told to stop.
pub fn stopped() -> bool {
    owner(|count| count.is_stopped()).unwrap_or(false)
}

/// The system's allocator, which also counts.
#[derive(Debug)]
pub struct Counting;

// SAFETY: every call goes to the system's allocator with the caller's own
// arguments, and its answer is returned as it is. `moved` runs beside it: it
// neither allocates nor unwinds.
unsafe impl GlobalAlloc for Counting {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller keeps the contract of `alloc`.
        let at = unsafe { System.alloc(layout) };
        if !at.is_null() {
            moved(block(layout.size()));
        }
        at
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller keeps the contract of `alloc_zeroed`.
        let at = unsafe { System.alloc_zeroed(layout) };
        if !at.is_null() {
            moved(block(layout.size()));
        }
        at
    }

    #[inline]
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        moved(-block(layout.size()));
        // SAFETY: `at` came from `System`, through this type, with `layout`.
        unsafe { System.dealloc(at, layout) }
    }

    #[inline]
    unsafe fn realloc(&self, at: *mut u8, layout: Layout, new: usize) -> *mut u8 {
        // SAFETY: `at` came from `System`, through this type, with `layout`;
        // the caller keeps the contract for `new`.
        let to = unsafe { System.realloc(at, layout, new) };
        if !to.is_null() {
            moved(block(new) - block(layout.size()));
        }
        to
    }
}

/// While this lives the thread works for one request, or for none. It
/// borrows the count, and is dropped on the way out of a panic too.
struct Within<'meter> {
    before: *const Meter,
    _meter: PhantomData<&'meter Meter>,
}

impl<'meter> Within<'meter> {
    fn enter(meter: Option<&'meter Meter>) -> Self {
        tell();
        let owner = meter.map_or(std::ptr::null(), std::ptr::from_ref);
        Within {
            before: OWNER.with(|now| now.replace(owner)),
            _meter: PhantomData,
        }
    }
}

impl Drop for Within<'_> {
    fn drop(&mut self) {
        tell();
        OWNER.with(|now| now.set(self.before));
    }
}

/// Does `work` for the request `meter` counts.
pub fn within<T>(meter: &Meter, work: impl FnOnce() -> T) -> T {
    let _within = Within::enter(Some(meter));
    work()
}

/// Does `work` for nobody: it allocates or frees what no request holds.
pub fn outside<T>(work: impl FnOnce() -> T) -> T {
    let _within = Within::enter(None);
    work()
}

/// The count of the request this thread works for now.
pub fn current() -> Option<Meter> {
    owner(Arc::clone)
}

/// Something of no request's, whoever drops it last.
#[derive(Debug, Clone, PartialEq)]
pub struct Unowned<T>(Option<T>);

impl<T> Unowned<T> {
    /// Makes it, for no request.
    pub fn new(make: impl FnOnce() -> T) -> Self {
        Unowned(Some(outside(make)))
    }
}

impl<T> std::ops::Deref for Unowned<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.0.as_ref().expect("only its drop takes it")
    }
}

impl<T> std::ops::DerefMut for Unowned<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.0.as_mut().expect("only its drop takes it")
    }
}

impl<T> Drop for Unowned<T> {
    fn drop(&mut self) {
        let one = self.0.take();
        outside(|| drop(one));
    }
}

/// Work all of which, its end too, is one request's.
pub struct Metered<W> {
    meter: Meter,
    work: Option<Pin<Box<W>>>,
}

impl<W> Metered<W> {
    pub fn new(meter: Meter, work: W) -> Self {
        let work = Some(within(&meter, || Box::pin(work)));
        Metered { meter, work }
    }

    /// Goes on with it, for its request.
    pub fn with<T>(&mut self, go_on: impl FnOnce(Pin<&mut W>) -> T) -> T {
        let work = self.work.as_mut().expect("only its drop takes it");
        within(&self.meter, || go_on(work.as_mut()))
    }

    pub fn get(&self) -> &W {
        self.work.as_deref().expect("only its drop takes it")
    }
}

impl<W: Future> Future for Metered<W> {
    type Output = W::Output;
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<W::Output> {
        self.with(|work| work.poll(context))
    }
}

impl<W> Drop for Metered<W> {
    fn drop(&mut self) {
        let work = self.work.take();
        within(&self.meter, || drop(work));
    }
}

/// A value that is freed for whom it was allocated, by whoever drops it.
#[derive(Debug)]
pub struct Handed<T> {
    // Dropped before the handle: the owner has not let go until it is free.
    value: Option<T>,
    owner: Option<Meter>,
}

impl<T> Handed<T> {
    /// What `make` returns, made for `owner`, or for nobody.
    pub fn new(owner: Option<Meter>, make: impl FnOnce() -> T) -> Self {
        let value = {
            let _within = Within::enter(owner.as_ref());
            Some(make())
        };
        Handed { value, owner }
    }

    /// Takes the value, for its owner to go on with.
    pub fn take(mut self) -> T {
        self.value.take().expect("only its drop takes it too")
    }
}

impl AsRef<[u8]> for Handed<Bytes> {
    fn as_ref(&self) -> &[u8] {
        self.value.as_ref().expect("only its drop takes it")
    }
}

impl<T> Drop for Handed<T> {
    fn drop(&mut self) {
        let value = self.value.take();
        let _within = Within::enter(self.owner.as_ref());
        drop(value);
    }
}

/// `bytes` of the request in scope, for a task that frees them.
pub fn lent(bytes: Bytes) -> Bytes {
    match current() {
        // The wrapping is freed by that task as well.
        Some(owner) => outside(|| {
            Bytes::from_owner(Handed {
                value: Some(bytes),
                owner: Some(owner),
            })
        }),
        None => bytes,
    }
}

/// `bytes` that another task allocated for nobody, for a request to drop.
pub fn arrived(bytes: Bytes) -> Bytes {
    if OWNER.with(Cell::get).is_null() {
        return bytes;
    }
    Bytes::from_owner(Handed {
        value: Some(bytes),
        owner: None,
    })
}
