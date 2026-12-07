//! What one read request spent its time on (issue #956), for the slow
//! query log.
//!
//! The server puts a [`RequestRecord`] in scope around a query request
//! ([`scope`]) when its slow query log is on. Each place that already
//! measures something writes it here: this crate each statement it sends,
//! the read path its slot waits ([`wait`]), evaluation time and the read
//! cache's and memory route's outcomes, and the server the request's form
//! body, range and step, and, as the encoder writes the answer, its size
//! and the time it took. Outside a scope [`note`] does nothing, and costs
//! one failed task-local lookup.
//!
//! A statement sent inside a scope with no `query_id` of its own gets
//! `<request id>-s<n>`, numbered from 1 in the order the statements are
//! sent, so each statement on the log line can be found in
//! `system.query_log`.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;

tokio::task_local! {
    static RECORD: Arc<RequestRecord>;
}

/// One statement the request sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    pub query_id: String,
    /// The time spent waiting on ClickHouse: for the lease and the send,
    /// then for each response read that was not already buffered. Local
    /// work between reads is not in it.
    pub elapsed: Duration,
    /// Rows decoded from the response.
    pub rows: u64,
    /// Response bytes received, as sent (compressed when compressed).
    pub bytes: u64,
}

/// How a cache or route decided: the outcome, and its reason when it has
/// one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub outcome: &'static str,
    pub reason: Option<&'static str>,
}

/// The other servers' answers to the memory route's samples call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PeerCalls {
    pub asked: u32,
    pub answered: u32,
    /// `ok`, `timeout`, `failed`, or `not_ready` when nothing was asked.
    pub ending: &'static str,
    /// From the send to the last answer.
    pub wait: Duration,
}

/// Everything noted for one request under the record's lock.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Notes {
    /// A form POST's body, shared rather than copied: the query text is
    /// read from it only when the request is logged.
    pub form: Option<Bytes>,
    /// `(end - start, step)` in milliseconds; a step of 0 is an instant
    /// request.
    pub range_ms: Option<(i64, i64)>,
    pub read_cache: Option<Decision>,
    pub memory: Option<Decision>,
    pub peers: Option<PeerCalls>,
    pub eval_slot_wait: Duration,
    pub memory_slot_wait: Duration,
    pub eval: Duration,
    pub statements: Vec<Statement>,
}

/// One request's notes, the prefix of its statements' `query_id`s, and
/// what the encoder counts as it writes the answer.
#[derive(Debug)]
pub struct RequestRecord {
    id: String,
    seq: AtomicU32,
    notes: Mutex<Notes>,
    answered: AtomicBool,
    series: AtomicU64,
    points: AtomicU64,
    encode_ns: AtomicU64,
    /// Time inside the response body's polls: the layer's own body, and
    /// the outermost body, around compression.
    inner_poll_ns: AtomicU64,
    outer_poll_ns: AtomicU64,
    outer_polled: AtomicBool,
}

impl RequestRecord {
    /// A record for the request `id`.
    pub fn new(id: String) -> Self {
        RequestRecord {
            id,
            seq: AtomicU32::new(0),
            notes: Mutex::new(Notes::default()),
            answered: AtomicBool::new(false),
            series: AtomicU64::new(0),
            points: AtomicU64::new(0),
            encode_ns: AtomicU64::new(0),
            inner_poll_ns: AtomicU64::new(0),
            outer_poll_ns: AtomicU64::new(0),
            outer_polled: AtomicBool::new(false),
        }
    }

    /// The request's id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The next statement's `query_id`: `<id>-s<n>`, `n` from 1.
    pub fn next_query_id(&self) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        format!("{}-s{n}", self.id)
    }

    /// Applies `f` to the notes.
    pub fn note(&self, f: impl FnOnce(&mut Notes)) {
        f(&mut self.notes.lock().unwrap_or_else(|p| p.into_inner()));
    }

    /// The notes so far.
    pub fn notes(&self) -> Notes {
        self.notes.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Adds `series` and `points` to the answer, as the encoder writes them.
    pub fn add_answer(&self, series: u64, points: u64) {
        self.answered.store(true, Ordering::Relaxed);
        self.series.fetch_add(series, Ordering::Relaxed);
        self.points.fetch_add(points, Ordering::Relaxed);
    }

    /// The answer's series and points, `None` before the encoder counted.
    pub fn answer(&self) -> Option<(u64, u64)> {
        self.answered.load(Ordering::Relaxed).then(|| {
            (
                self.series.load(Ordering::Relaxed),
                self.points.load(Ordering::Relaxed),
            )
        })
    }

    /// Adds time spent writing the answer.
    pub fn add_encode(&self, d: Duration) {
        let ns = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        self.encode_ns.fetch_add(ns, Ordering::Relaxed);
    }

    /// The time spent writing the answer so far.
    pub fn encode(&self) -> Duration {
        Duration::from_nanos(self.encode_ns.load(Ordering::Relaxed))
    }

    /// Adds the time of one poll of the response body: the slow query
    /// layer's own (`outer` false), or the outermost, around compression.
    pub fn add_poll(&self, outer: bool, d: Duration) {
        let ns = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        if outer {
            self.outer_polled.store(true, Ordering::Relaxed);
            self.outer_poll_ns.fetch_add(ns, Ordering::Relaxed);
        } else {
            self.inner_poll_ns.fetch_add(ns, Ordering::Relaxed);
        }
    }

    /// The time inside the layer's own body polls, and inside the
    /// outermost body's polls when that body was timed.
    pub fn polls(&self) -> (Duration, Option<Duration>) {
        let inner = Duration::from_nanos(self.inner_poll_ns.load(Ordering::Relaxed));
        let outer = self
            .outer_polled
            .load(Ordering::Relaxed)
            .then(|| Duration::from_nanos(self.outer_poll_ns.load(Ordering::Relaxed)));
        (inner, outer)
    }
}

/// Runs `fut` with `record` in scope.
pub fn scope<F: Future>(record: Arc<RequestRecord>, fut: F) -> impl Future<Output = F::Output> {
    RECORD.scope(record, fut)
}

/// The record in scope, if any.
pub fn current() -> Option<Arc<RequestRecord>> {
    RECORD.try_with(Arc::clone).ok()
}

/// Whether a record is in scope.
pub fn active() -> bool {
    RECORD.try_with(|_| ()).is_ok()
}

/// Applies `f` to the notes of the record in scope; nothing outside one.
pub fn note(f: impl FnOnce(&mut Notes)) {
    let _ = RECORD.try_with(|r| r.note(f));
}

/// The slot a request waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Eval,
    Memory,
}

/// A wait for a slot, noted when it is dropped: when the slot is taken,
/// and also when the request ends during the wait.
#[derive(Debug)]
pub struct Wait {
    on: Option<(Arc<RequestRecord>, Instant)>,
    slot: Slot,
}

/// Starts timing a wait for `slot`; nothing outside a record.
pub fn wait(slot: Slot) -> Wait {
    Wait {
        on: current().map(|r| (r, Instant::now())),
        slot,
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        if let Some((record, started)) = self.on.take() {
            let waited = started.elapsed();
            record.note(|n| match self.slot {
                Slot::Eval => n.eval_slot_wait += waited,
                Slot::Memory => n.memory_slot_wait += waited,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_ids_count_from_one_under_the_request_id() {
        let r = RequestRecord::new("abc".to_string());
        assert_eq!(r.next_query_id(), "abc-s1");
        assert_eq!(r.next_query_id(), "abc-s2");
    }

    #[tokio::test]
    async fn a_note_lands_only_inside_a_scope() {
        note(|n| n.range_ms = Some((1, 1)));
        let r = Arc::new(RequestRecord::new("abc".to_string()));
        scope(Arc::clone(&r), async {
            note(|n| n.range_ms = Some((2, 2)));
            assert!(current().is_some());
        })
        .await;
        assert!(current().is_none());
        assert_eq!(r.notes().range_ms, Some((2, 2)));
    }

    /// Issue #956 review: a wait the request deadline ends is noted too,
    /// so the line's cause is the slot.
    #[tokio::test]
    async fn a_wait_ended_by_the_deadline_is_noted() {
        let r = Arc::new(RequestRecord::new("abc".to_string()));
        let sem = Arc::new(tokio::sync::Semaphore::new(0));
        let ended = scope(Arc::clone(&r), async {
            tokio::time::timeout(Duration::from_millis(80), async {
                let _wait = wait(Slot::Memory);
                let _ = Arc::clone(&sem).acquire_owned().await;
            })
            .await
        })
        .await;
        assert!(ended.is_err(), "the deadline ended the wait");
        let n = r.notes();
        // A timer may fire up to a millisecond early: a looser bound.
        assert!(n.memory_slot_wait >= Duration::from_millis(50), "{n:?}");
        assert_eq!(n.eval_slot_wait, Duration::ZERO);
    }
}
