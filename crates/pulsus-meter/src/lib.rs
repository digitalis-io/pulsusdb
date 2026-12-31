//! What each request's own work allocates and frees, counted where it runs.
//! Not built yet: nothing is counted, and every mark only calls.

use std::alloc::{GlobalAlloc, Layout, System};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Poll};

use bytes::Bytes;

/// What one request has allocated and not freed yet, and the signal that
/// ends it.
#[derive(Debug, Default)]
pub struct Count {
    stopped: Arc<AtomicBool>,
}

/// Whoever holds one works for the request, or holds memory of it.
pub type Meter = Arc<Count>;

/// How much may be left on a count when its last holder has gone, either way.
pub const LEFT_AT_MOST: u64 = 1 << 20;

impl Count {
    pub fn bytes(&self) -> u64 {
        0
    }

    pub fn signed(&self) -> i64 {
        0
    }

    pub fn add(&self, _bytes: i64) {}

    pub fn stop(&self) -> bool {
        false
    }

    pub fn is_stopped(&self) -> bool {
        false
    }

    pub fn stop_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopped)
    }
}

/// How many counts were off since the start, and by how much at the most.
pub fn off() -> (u64, u64) {
    (0, 0)
}

/// Whether the request this thread works for now was told to stop.
pub fn stopped() -> bool {
    false
}

/// The system's allocator.
#[derive(Debug)]
pub struct Counting;

// SAFETY: every call goes to the system's allocator with the caller's own
// arguments, and its answer is returned as it is.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller keeps the contract of `alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        // SAFETY: `at` came from `System`, through this type, with `layout`.
        unsafe { System.dealloc(at, layout) }
    }
}

/// Does `work` for the request `meter` counts.
pub fn within<T>(_meter: &Meter, work: impl FnOnce() -> T) -> T {
    work()
}

/// Does `work` for nobody.
pub fn outside<T>(work: impl FnOnce() -> T) -> T {
    work()
}

/// The count of the request this thread works for now.
pub fn current() -> Option<Meter> {
    None
}

/// Something of no request's, whoever drops it last.
#[derive(Debug, Clone, PartialEq)]
pub struct Unowned<T>(T);

impl<T> Unowned<T> {
    pub fn new(make: impl FnOnce() -> T) -> Self {
        Unowned(make())
    }
}

impl<T> std::ops::Deref for Unowned<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for Unowned<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// Work all of which, its end too, is one request's.
pub struct Metered<W>(Pin<Box<W>>);

impl<W> Metered<W> {
    pub fn new(_meter: Meter, work: W) -> Self {
        Metered(Box::pin(work))
    }

    pub fn with<T>(&mut self, go_on: impl FnOnce(Pin<&mut W>) -> T) -> T {
        go_on(self.0.as_mut())
    }

    pub fn get(&self) -> &W {
        &self.0
    }
}

impl<W: Future> Future for Metered<W> {
    type Output = W::Output;
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<W::Output> {
        self.with(|work| work.poll(context))
    }
}

/// A value that is freed for whom it was allocated, by whoever drops it.
#[derive(Debug)]
pub struct Handed<T>(T);

impl<T> Handed<T> {
    pub fn new(_owner: Option<Meter>, make: impl FnOnce() -> T) -> Self {
        Handed(make())
    }

    pub fn take(self) -> T {
        self.0
    }
}

/// `bytes` of the request in scope, for a task that frees them.
pub fn lent(bytes: Bytes) -> Bytes {
    bytes
}

/// `bytes` that another task allocated for nobody, for a request to drop.
pub fn arrived(bytes: Bytes) -> Bytes {
    bytes
}
