//! What one read request spent its time on (issue #956), for the slow
//! query log.
//!
//! The server puts a [`RequestRecord`] in scope around a query request
//! ([`scope`]) when its slow query log is on. Each place that already
//! measures something writes it here through [`note`]: this crate each
//! statement it sends, the read path its slot waits, evaluation time, the
//! read cache's and the memory route's outcomes, and the server the
//! request's text and answer size. Outside a scope [`note`] does nothing,
//! and costs one failed task-local lookup.
//!
//! A statement sent inside a scope with no `query_id` of its own gets
//! `<request id>-s<n>`, numbered from 1 in the order the statements are
//! sent, so each statement on the log line can be found in
//! `system.query_log`.

use std::future::Future;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

tokio::task_local! {
    static RECORD: Arc<RequestRecord>;
}

/// One statement the request sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    pub query_id: String,
    /// From the statement's lease request to its last row.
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

/// Everything noted for one request.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Notes {
    pub query: Option<String>,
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
    pub series: Option<u64>,
    pub points: Option<u64>,
}

/// One request's notes, and the prefix of its statements' `query_id`s.
#[derive(Debug)]
pub struct RequestRecord {
    id: String,
    seq: AtomicU32,
    notes: Mutex<Notes>,
}

impl RequestRecord {
    /// A record for the request `id`.
    pub fn new(id: String) -> Self {
        RequestRecord {
            id,
            seq: AtomicU32::new(0),
            notes: Mutex::new(Notes::default()),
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
        note(|n| n.series = Some(1));
        let r = Arc::new(RequestRecord::new("abc".to_string()));
        scope(Arc::clone(&r), async {
            note(|n| n.series = Some(2));
            assert!(current().is_some());
        })
        .await;
        assert!(current().is_none());
        assert_eq!(r.notes().series, Some(2));
    }
}
