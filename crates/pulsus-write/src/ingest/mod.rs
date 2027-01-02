//! The seam between the OTLP logs parser (`crate::protocols::otlp_logs`)
//! and the writer core (issue #9, not built here): [`LogSink`] plus the
//! types an admitted batch's caller needs. `pulsus-write` stops at
//! admission — no batching, flush scheduling, or ClickHouse writes live on
//! this side (architect plan, "out of scope").

#[path = "delivery/mod.rs"]
pub mod costql;
pub mod decompress;
pub mod http;
pub mod metrics;
pub mod profiles;
pub mod profiles_http;
pub mod traces;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use pulsus_model::Tenant;

use crate::error::LogsIngestError;
use crate::protocols::otlp_logs::ParsedLogs;

/// Returned by [`LogSink::admit`]/[`LogSink::admit_flush`] when the sink's
/// buffers are full: the writer core is applying backpressure rather than
/// growing an unbounded queue (docs/architecture.md §4). Maps to HTTP 429
/// / `google.rpc.Status.code = 8` (`RESOURCE_EXHAUSTED`) at the handler
/// (architect plan amendment 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backpressure;

/// The two request headers a client may set, read by the four log/metric
/// handlers and handed to the sink verbatim. Traces read neither.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PushHeaders {
    /// `Idempotency-Key`: when present, its bytes **namespace** the
    /// identity — they do not override the content. Two requests with
    /// different keys are two pushes whatever they carry; the same key with
    /// different content is a client error.
    pub idempotency_key: Option<String>,
    /// `Retry-Attempt: n` with `n >= 1`. Never a suppression key — there is
    /// nothing stored to match a bare marker against, and suppressing on one
    /// would drop a push we have no record of accepting. It sets the
    /// `declared` label on the duplicate counter and nothing else.
    pub declared_retry: bool,
}

impl PushHeaders {
    /// `true` when `Retry-Attempt` named an attempt number of 1 or more.
    fn parse_retry_attempt(value: &str) -> bool {
        value.trim().parse::<u64>().is_ok_and(|n| n >= 1)
    }

    /// Builds the pair from raw header values, accepting only the forms a
    /// client actually sends. Used by the handlers; kept here so the two
    /// header names have one definition.
    pub fn from_values(idempotency_key: Option<&str>, retry_attempt: Option<&str>) -> Self {
        PushHeaders {
            idempotency_key: idempotency_key
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned),
            declared_retry: retry_attempt.is_some_and(Self::parse_retry_attempt),
        }
    }
}

/// Issue #494: why an admission stored nothing. Widens the log and metric
/// sinks' `Err` from the bare [`Backpressure`] they used to return, because
/// suppression adds two refusals a handler must answer differently: the
/// index's own byte bound (a `429` with its own counter, not the queue's)
/// and a reused `Idempotency-Key` (a client error, `400`). The trace sink
/// is untouched and still returns [`Backpressure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitRefusal {
    /// The sink's buffers are full, or it is shutting down. `429`.
    Backpressure,
    /// The suppression index's claim table is at its byte bound with
    /// nothing evictable. `429`, nothing stored, and the client's retry is
    /// answered normally once the table drains.
    DedupShed,
    /// The suppression index's waiter registry is at its byte bound, so a
    /// suppressed sync caller cannot be registered. `429`, nothing stored;
    /// the retry finds the claim terminal and gets the original's outcome.
    DedupWaitShed,
    /// The same `Idempotency-Key` arrived carrying different content. A
    /// client error (`400`), never a silent suppression.
    KeyReused,
    /// Issue #603: the push does not fit one block, so storing it would
    /// take two inserts and two blocks can commit a prefix. It is refused
    /// whole (`413`), naming both limits and the push's own size; nothing
    /// is stored and no bytes stay reserved.
    PushTooLarge {
        rows: u64,
        row_limit: u64,
        bytes: u64,
        byte_limit: u64,
    },
    /// Issues #586 and #494: the push's rows fall on more distinct UTC dates
    /// than one block may touch partitions of — a log line's timestamp, a
    /// metric sample's, histogram sample's or exemplar's, a span's start, each
    /// feeding a table partitioned by UTC day, so a view's insert produces one
    /// part per date and the server throws above
    /// `max_partitions_per_insert_block`. Refused whole (`413`) at admission
    /// rather than sent and refused by the server.
    PushTooManyDays { days: u64, day_limit: u64 },
}

impl From<Backpressure> for AdmitRefusal {
    fn from(_: Backpressure) -> Self {
        AdmitRefusal::Backpressure
    }
}

/// The message a reused `Idempotency-Key` is answered with, on every
/// log/metric transport.
pub const KEY_REUSED_MESSAGE: &str =
    "Idempotency-Key was already used by this writer for different request content";

/// The message [`AdmitRefusal::PushTooLarge`] is answered with, on every
/// transport that can reach it (issue #603). It names the push's own size
/// and both limits, so a client can tell which one it crossed and by how
/// much.
pub fn push_too_large_message(rows: u64, row_limit: u64, bytes: u64, byte_limit: u64) -> String {
    format!(
        "push does not fit one block: {rows} rows (limit {row_limit}), \
         {bytes} estimated bytes (limit {byte_limit})"
    )
}

/// The message [`AdmitRefusal::PushTooManyDays`] is answered with, on
/// every transport (issues #586 and #494). It names the push's own
/// date count and the limit, the shape [`push_too_large_message`] has.
pub fn push_too_many_days_message(days: u64, day_limit: u64) -> String {
    format!("push covers too many UTC dates for one block: {days} dates (limit {day_limit})")
}

/// A push the receiver stored only part of (issue #901, docs/api.md §1.4).
///
/// A receiver attaches it to its answer's extensions when it admitted the
/// push but refused some of its items; the server's refused-push layer takes
/// it off the answer and writes the log line. It never reaches the client.
/// A push with nothing refused carries none, so that path does no work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedPush {
    /// The signal, as the `signal` label of `pulsus_ingest_rejected_total`
    /// has it: `logs`, `metrics` or `traces`.
    pub signal: &'static str,
    /// What was counted: `log records`, `streams`, `data points`, `samples`
    /// or `spans`.
    pub unit: &'static str,
    /// How many of them were refused.
    pub refused: u64,
    /// How many of them the push carried.
    pub total: u64,
    /// The first refusal's message: the text the answer carries.
    pub reason: String,
    /// The request's `User-Agent`, when it has one.
    pub user_agent: Option<String>,
    /// The request's `X-Forwarded-For`, when it has one.
    pub forwarded_for: Option<String>,
}

/// A handle a sync-mode request (`X-Pulsus-Async` absent or `0`,
/// docs/api.md "Request headers") `.await`s until its admitted batch has
/// been durably flushed by the writer core. A boxed, type-erased future —
/// not a concrete channel type — because *how* the (issue #9) writer core
/// signals completion (channel, polling a queue position, ...) is not this
/// issue's design surface; this crate defines only the seam the handler
/// awaits.
pub struct FlushWait(Pin<Box<dyn Future<Output = Result<(), LogsIngestError>> + Send>>);

impl FlushWait {
    /// Wraps any `Send` future that resolves once the admitted batch is
    /// confirmed durable (`Ok`) or has failed (`Err`) as a `FlushWait`.
    pub fn new(fut: impl Future<Output = Result<(), LogsIngestError>> + Send + 'static) -> Self {
        FlushWait(Box::pin(fut))
    }
}

// `Future` trait objects cannot derive `Debug`; hand-implemented per the
// project's "derive Debug on all types, implement manually when it can't
// be derived" convention.
impl fmt::Debug for FlushWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushWait").finish_non_exhaustive()
    }
}

impl Future for FlushWait {
    type Output = Result<(), LogsIngestError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

/// The boundary the OTLP logs handler (`crate::ingest::http::logs`) hands
/// parsed batches across: admission only, no batching/flush/ClickHouse-
/// write logic lives on this side (issue #9's domain). `Send + Sync`
/// because the axum handler holds an implementor behind
/// `axum::extract::State`, shared across concurrently-handled requests.
pub trait LogSink: Send + Sync {
    /// Admits `batch` for async-mode requests (`X-Pulsus-Async: 1`,
    /// docs/api.md): the handler responds `202` as soon as this returns
    /// `Ok`, without waiting for the batch to be flushed.
    ///
    /// `push` carries the request's `Idempotency-Key`/`Retry-Attempt`
    /// headers (issue #494). `Ok(())` does not promise rows were buffered:
    /// a content-identical push inside the suppression window stores
    /// nothing and is answered exactly as the original was.
    ///
    /// `tenant` is the request's `X-Scope-OrgID` (issue #653), validated by
    /// the handler before anything else it does.
    fn admit(
        &self,
        tenant: &Tenant,
        batch: ParsedLogs,
        push: PushHeaders,
    ) -> Result<(), AdmitRefusal>;

    /// Admits `batch` for sync-mode requests (`X-Pulsus-Async` absent or
    /// `0`, the default): the handler `.await`s the returned
    /// [`FlushWait`] and only then responds `200`. For a suppressed push
    /// the returned wait resolves to **the original push's** outcome.
    fn admit_flush(
        &self,
        tenant: &Tenant,
        batch: ParsedLogs,
        push: PushHeaders,
    ) -> Result<FlushWait, AdmitRefusal>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn flush_wait_resolves_to_the_wrapped_futures_output() {
        let wait = FlushWait::new(async { Ok(()) });
        assert!(wait.await.is_ok());

        let wait = FlushWait::new(async { Err(LogsIngestError::FlushFailed("boom".to_string())) });
        assert!(matches!(wait.await, Err(LogsIngestError::FlushFailed(_))));
    }

    #[test]
    fn flush_wait_debug_does_not_panic() {
        let wait = FlushWait::new(async { Ok(()) });
        assert!(format!("{wait:?}").contains("FlushWait"));
    }
}
