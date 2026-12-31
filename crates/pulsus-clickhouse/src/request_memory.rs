//! What one read request holds, told by the allocator, and the signal that
//! ends it (issue #990). The counts only rank requests: whether the process
//! is short of memory is read from the process itself.
//! Not built yet: nobody is on the list or stopped, and everything fits.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pulsus_meter::Meter;

tokio::task_local! {
    static MEMORY: Arc<RequestMemory>;
}

/// Which request: its path, and the request id its client was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Name {
    pub path: String,
    pub request_id: String,
}

/// One read request.
#[derive(Debug)]
pub struct RequestMemory {
    name: Name,
    /// What it holds. Whoever holds memory for the request after its handler
    /// has gone keeps a handle to this count: while one is left, the request
    /// has not let go.
    held: Meter,
    /// Stopped by [`fits`]: it needs more than is left.
    needs_more: AtomicBool,
    wake: tokio::sync::Notify,
}

impl RequestMemory {
    pub fn held(&self) -> u64 {
        self.held.bytes()
    }

    /// A handle to the count.
    pub fn handle(&self) -> Meter {
        Arc::clone(&self.held)
    }

    pub fn name(&self) -> &Name {
        &self.name
    }

    pub fn stop_signal(&self) -> Arc<AtomicBool> {
        self.held.stop_signal()
    }

    /// Tells the request to stop; whether this was the first time.
    pub fn stop(&self) -> bool {
        let first = self.held.stop();
        self.wake.notify_one();
        first
    }

    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.held.is_stopped()
    }

    pub fn needs_more(&self) -> bool {
        self.needs_more.load(Ordering::Relaxed)
    }

    /// Returns once the request is told to stop.
    pub async fn stopped(&self) {
        std::future::pending().await
    }
}

/// How long a stopped request may take to let go before it is reported.
pub const LATE: Duration = Duration::from_millis(500);

/// A request that is stopped, or whose handler has gone, and whose memory is
/// not free yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LettingGo {
    pub since: Instant,
    pub held: u64,
    pub stopped: bool,
}

/// What [`Requests::look`] found.
#[derive(Debug, Default)]
pub struct Look {
    pub running: Vec<Arc<RequestMemory>>,
    pub letting_go: Vec<LettingGo>,
    /// A request has let go since the last look, whether one saw it or not.
    pub let_go: bool,
    /// The names of requests stopped [`LATE`] ago that still hold memory;
    /// each is told once.
    pub late: Vec<Name>,
}

/// Every read request that runs or still holds memory.
#[derive(Debug, Default)]
pub struct Requests(Mutex<List>);

#[derive(Debug, Default)]
struct List {
    known: Vec<Name>,
}

impl Requests {
    fn list(&self) -> std::sync::MutexGuard<'_, List> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn enter(&self, path: &str, request_id: &str) -> Arc<RequestMemory> {
        let name = Name {
            path: path.to_string(),
            request_id: request_id.to_string(),
        };
        let request = Arc::new(RequestMemory {
            name: name.clone(),
            held: Arc::default(),
            needs_more: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
        });
        self.list().known.push(name);
        request
    }

    /// Sorts the requests at `now`: running, letting go, gone.
    pub fn look(&self, _now: Instant) -> Look {
        Look::default()
    }
}

/// Runs `work` for `request`: what it allocates is counted for it.
pub fn scope<W: Future>(request: Arc<RequestMemory>, work: W) -> impl Future<Output = W::Output> {
    MEMORY.scope(request, work)
}

/// The request in scope, if any.
pub fn current() -> Option<Arc<RequestMemory>> {
    MEMORY.try_with(Arc::clone).ok()
}

/// Whether the request in scope was told to stop. Asked once for each
/// series by the loops that fill memory without waiting for anything.
pub fn stopped() -> bool {
    false
}

/// Lets the request in scope end here if it was told to stop: this never
/// returns then, and the layer drops the request.
pub async fn pause() {}

/// The most the process may use before the largest request is ended
/// whatever it holds; none until the check has started.
static LAST: AtomicU64 = AtomicU64::new(u64::MAX);

pub fn set_last(bytes: u64) {
    LAST.store(bytes, Ordering::Relaxed);
}

/// The process's own memory: resident pages that no file backs. `None` when
/// the system does not say, which is not zero.
pub fn used() -> Option<u64> {
    None
}

#[cfg(test)]
fn used_in(_statm: &str, _page: u64) -> Option<u64> {
    None
}

/// Whether `bytes` more fit. If not, the request in scope is stopped, and
/// says that it needs more than is left. Memory that cannot be read refuses
/// nobody.
pub fn fits(_bytes: u64) -> bool {
    true
}

#[cfg(test)]
fn fits_in(_bytes: u64, _used: impl FnOnce() -> Option<u64>, _last: u64) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_stopped_request_goes_no_further_than_its_next_pause() {
        pause().await;
        assert!(!stopped());
        let request = Requests::default().enter("/q", "id");
        scope(Arc::clone(&request), pause()).await;
        request.stop();
        let mut paused = std::pin::pin!(scope(Arc::clone(&request), pause()));
        assert!(futures::poll!(&mut paused).is_pending());
        scope(request, async { assert!(stopped()) }).await;
    }

    /// The check looks every few milliseconds; a request may come and go
    /// between two looks, and others enter.
    #[test]
    fn one_that_has_let_go_is_told_once_seen_or_not() {
        let requests = Requests::default();
        let seen = requests.enter("/a", "id");
        assert!(!requests.look(Instant::now()).let_go);
        drop(seen);
        let unseen = requests.enter("/b", "id");
        assert!(requests.look(Instant::now()).let_go, "seen before");
        assert!(!requests.look(Instant::now()).let_go, "once");
        drop(unseen);
        drop(requests.enter("/c", "id"));
        let _next = requests.enter("/d", "id");
        assert_eq!(requests.list().known.len(), 1);
        assert!(requests.look(Instant::now()).let_go, "never seen");
        assert!(!requests.look(Instant::now()).let_go, "once");
    }

    #[test]
    fn a_request_runs_then_lets_go_then_is_gone() {
        let requests = Requests::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let states = |now| {
            let look = requests.look(now);
            (look.running.len(), look.letting_go, look.let_go)
        };
        let first = requests.enter("/a", "id");
        let abandoned = requests.enter("/b", "id");
        first.handle().add(9);
        abandoned.handle().add(4);
        assert_eq!(states(at(0)), (2, vec![], false));
        // Stopped, its handler still there; the other's handler gone, its
        // worker not.
        let (worker, other) = (first.handle(), abandoned.handle());
        first.stop();
        let first_name = first.name().clone();
        assert_eq!((&*first_name.path, &*first_name.request_id), ("/a", "id"));
        drop(abandoned);
        let going = |held, stopped| LettingGo {
            since: at(10),
            held,
            stopped,
        };
        assert_eq!(
            states(at(10)),
            (0, vec![going(9, true), going(4, false)], false)
        );
        drop(first);
        assert_eq!(
            states(at(20)),
            (0, vec![going(9, true), going(4, false)], false),
            "since stays"
        );
        assert_eq!(requests.look(at(509)).late, []);
        assert_eq!(requests.look(at(510)).late, [first_name]);
        assert_eq!(requests.look(at(520)).late, [], "told once");
        drop(other);
        assert_eq!(states(at(30)), (0, vec![going(9, true)], true));
        drop(worker);
        // A new request does not lose the news.
        let _new = requests.enter("/c", "id");
        assert_eq!(states(at(40)), (1, vec![], true));
        assert_eq!(states(at(50)), (1, vec![], false), "told once");
    }

    #[test]
    fn used_memory_is_in_pages_of_the_system() {
        let statm = "90000 1000 200 5 0 300 0\n";
        assert_eq!(used_in(statm, 4096), Some(800 * 4096));
        assert_eq!(used_in(statm, 65536), Some(800 * 65536));
        assert!(used().is_some_and(|used| used > 0));
        // Not zero: not known.
        for statm in [
            "",
            "90000",
            "90000 1000",
            "90000 x 200",
            "90000 1000 x",
            "0 0 0",
        ] {
            assert_eq!(used_in(statm, 4096), None, "{statm:?}");
        }
    }

    #[tokio::test]
    async fn a_request_that_does_not_fit_is_stopped() {
        assert!(fits_in(100, || Some(1), 50), "outside a request");
        let request = Requests::default().enter("/q", "id");
        scope(Arc::clone(&request), async {
            assert!(fits_in(40, || Some(10), 50));
            assert!(fits_in(40, || Some(11), u64::MAX), "no limit known");
            assert!(fits_in(40, || None, 50), "memory not known");
            assert!(!request.is_stopped());
            assert!(!fits_in(40, || Some(11), 50));
        })
        .await;
        assert!(request.is_stopped() && request.needs_more());
    }
}
