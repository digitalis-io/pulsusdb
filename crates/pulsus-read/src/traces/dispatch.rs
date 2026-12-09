//! The traces read path's single route to ClickHouse (issue #509).
//!
//! # The invariant
//!
//! **[`TraceDispatch`] owns the only [`ChClient`] the traces read path
//! can reach, and its field is private to this module.** Every query the
//! engine executes goes through [`TraceDispatch::query_stream`], which
//! doubles the query text's `?` bytes and applies the query-text
//! admission guard before the driver sees anything. `traces::exec` cannot
//! name the client, so a read added there tomorrow cannot skip either
//! step: `self.dispatch.client.query_stream(...)` is an `E0616`.
//!
//! # Why the boundary exists rather than one more escape call
//!
//! The driver we vendor reads a bare `?` in query TEXT as an unbound bind
//! placeholder (`vendor/clickhouse/src/sql/mod.rs:47-70` — `SqlBuilder::new`
//! scans with `rest.find('?')`; `??` collapses back to one literal `?`, a
//! lone `?` becomes `Part::Arg`, and `?fields` becomes `Part::Fields`, and
//! `finish()` at `:107-131` fails an unbound `Part::Arg` with "invalid
//! SQL: unbound query argument"). Our SQL is always fully rendered text
//! with no bind arguments, so every `?` in it is literal and must be
//! doubled.
//!
//! LogQL and the metrics dispatch each have one function every read
//! passes through, which is why neither was affected. The traces engine
//! had no such function: 27 execution sites kept the rule by hand and 3
//! did not, and one of those three — the unnarrowed tag-values catalog
//! read — carries a user-supplied attribute key. An OTLP attribute named
//! `http.target?raw` is an ordinary thing to record; our own tag-names
//! route advertised it, and the values request built from that answer was
//! a `500`. Two further shapes were WORSE than an error: an even run of
//! `?` collapsed in the driver so ClickHouse was asked for a different
//! key, and `?fields` was substituted with the row's column list — both
//! answered `200` with an empty list.
//!
//! A rule kept by 27 call sites is broken by the 28th. This module is the
//! place the rule now lives.

use pulsus_clickhouse::{ChClient, ChError, ChRow, ChRowStream, QuerySettings};

use crate::logql::error::ReadError;
use crate::logql::exec::escape_query_placeholders;

use super::tenant_scope::TenantTerm;

/// Issue #914: a statement's failure, telling one the dispatcher's own
/// checks refused before it was sent from one met once it was.
#[derive(Debug)]
pub(super) enum StatementError {
    /// Refused by the checks made before a statement is sent: its text
    /// size or its tenant scope. Nothing was sent.
    Unsent(ReadError),
    /// Met once the statement was sent.
    Sent(ReadError),
}

impl StatementError {
    /// The failure as the read path reports it.
    pub(super) fn into_read_error(self) -> ReadError {
        match self {
            Self::Unsent(e) | Self::Sent(e) => e,
        }
    }
}

/// An error met once a statement is sent: its rows, their charge.
impl From<ReadError> for StatementError {
    fn from(e: ReadError) -> Self {
        Self::Sent(e)
    }
}

impl From<StatementError> for ReadError {
    fn from(e: StatementError) -> Self {
        e.into_read_error()
    }
}

/// The traces read path's ClickHouse handle. Construct one per
/// [`super::exec::TraceEngine`]; the wrapped client is never handed out.
///
/// No `Debug`: [`ChClient`] has none, and `TraceEngine` — the only thing
/// that holds one of these — has none either.
pub(super) struct TraceDispatch {
    client: ChClient,
    /// Issue #587: when set, every statement this dispatcher issues
    /// carries `query_id = "<prefix>-<n>"` with `n` counting from 1 in
    /// issue order.
    ///
    /// **Here and nowhere else, for the same reason the `?`-doubling is
    /// here**: a statement added to the fetch tomorrow cannot miss the
    /// stamp, because `exec.rs` cannot reach the client another way. A
    /// per-call-site stamp is a rule kept by n call sites and broken by
    /// the n+1st.
    statement_prefix: Option<String>,
    /// The counter the stamp's suffix comes from. Shared, so two
    /// concurrent reads through one engine cannot be given one id.
    statement_seq: std::sync::atomic::AtomicU32,
    /// Issue #738: the request's tenant term, which every read of a trace
    /// table in a statement this dispatcher sends must carry.
    term: TenantTerm,
    /// Issue #914: a withheld statement's rows decide what is sent next.
    lead: std::sync::atomic::AtomicBool,
    /// TEST SEAM (issue #914): see [`Self::checks`].
    #[cfg(test)]
    checks: std::sync::atomic::AtomicUsize,
    /// TEST SEAM (issue #914): see [`Self::calls`].
    #[cfg(test)]
    calls: std::sync::atomic::AtomicUsize,
    /// TEST SEAM (issue #914): the tenant-scope check refuses every
    /// statement ([`Self::refuse_tenant_scope`]).
    #[cfg(test)]
    refuse_tenant: std::sync::atomic::AtomicBool,
    /// The trace tables [`Self::term`] is checked on: the ten trace tables
    /// and each configured routed name.
    tables: Vec<String>,
}

impl TraceDispatch {
    pub(super) fn new(client: ChClient, term: TenantTerm, tables: Vec<String>) -> Self {
        Self {
            client,
            statement_prefix: None,
            statement_seq: std::sync::atomic::AtomicU32::new(0),
            term,
            lead: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            checks: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            calls: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            refuse_tenant: std::sync::atomic::AtomicBool::new(false),
            tables,
        }
    }

    /// Stamps every statement this dispatcher issues with
    /// `<prefix>-<n>`, counting from 1.
    pub(super) fn with_statement_prefix(mut self, prefix: &str) -> Self {
        self.statement_prefix = Some(prefix.to_string());
        self
    }

    /// Issue #914: whether this dispatcher's client withholds.
    pub(super) fn withholding(&self) -> bool {
        #[cfg(test)]
        self.called();
        self.client.withholding()
    }

    /// Issue #914: the statement about to be read is a lead: its rows
    /// decide what is sent next. Nothing on a client that sends.
    pub(super) fn lead(&self) {
        #[cfg(test)]
        self.called();
        if self.client.withholding() {
            self.lead.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Issue #914: whether a lead was marked since the last take, cleared.
    pub(super) fn take_lead(&self) -> bool {
        #[cfg(test)]
        self.called();
        self.lead.swap(false, std::sync::atomic::Ordering::Relaxed)
    }

    /// Issue #914: the statements this dispatcher's client withheld since
    /// the last take, emptied.
    pub(super) fn take_withheld(&self) -> Vec<pulsus_clickhouse::WithheldStatement> {
        #[cfg(test)]
        self.called();
        self.client.take_withheld()
    }

    /// Issue #803: the first server failure this dispatcher's reads met.
    pub(super) fn server_failure(&self) -> Option<pulsus_clickhouse::ServerFailure> {
        self.client.server_failure()
    }

    /// Executes one already-rendered SQL statement and returns its row
    /// stream.
    ///
    /// Four things happen here and nowhere else on this path:
    ///
    /// 1. every literal `?` is doubled, so the driver's placeholder
    ///    scanner puts the byte back verbatim;
    /// 2. [`crate::querytext::ensure_query_text_fits`] runs against the
    ///    FINAL text — the escaped form is never shorter than the input,
    ///    so the guard can only be tighter here than it was at the old
    ///    per-site positions;
    /// 3. [`super::tenant_scope::check`] refuses a statement that reads a
    ///    trace table without the request's tenant term (issue #738);
    /// 4. the caller's own `map_err` classifies the `ChError`, so the
    ///    generator/metrics/read error taxonomies stay distinct (issue
    ///    #57 re-audit) despite the single choke point.
    ///
    /// The escaped buffer is local and that is sound:
    /// [`ChRowStream`] holds the pooled connection
    /// (`crates/pulsus-clickhouse/src/client.rs:343-349`), never the SQL
    /// text, so the returned stream borrows `self` and not `sql`.
    pub(super) async fn query_stream<'a, R, F>(
        &'a self,
        sql: &str,
        settings: &QuerySettings,
        map_err: F,
    ) -> Result<ChRowStream<'a, R>, ReadError>
    where
        R: ChRow,
        F: FnOnce(ChError) -> ReadError,
    {
        self.statement_stream(sql, settings, map_err)
            .await
            .map_err(StatementError::into_read_error)
    }

    /// [`Self::query_stream`], its error telling a statement the checks
    /// refused before it was sent from one that failed once sent (issue
    /// #914: a refused statement is not listed).
    pub(super) async fn statement_stream<'a, R, F>(
        &'a self,
        sql: &str,
        settings: &QuerySettings,
        map_err: F,
    ) -> Result<ChRowStream<'a, R>, StatementError>
    where
        R: ChRow,
        F: FnOnce(ChError) -> ReadError,
    {
        #[cfg(test)]
        self.called();
        let sql = self.checked(sql).map_err(StatementError::Unsent)?;
        let settings = self.stamped(settings);
        self.client
            .query_stream::<R>(&sql, &settings)
            .await
            .map_err(|e| StatementError::Sent(map_err(e)))
    }

    /// `sql` as it would be sent, or the refusal it meets before it is
    /// sent: the doubled `?`, the query-text guard on the final text, and
    /// (issue #738) the request's tenant term on every trace table read.
    fn checked<'s>(&self, sql: &'s str) -> Result<std::borrow::Cow<'s, str>, ReadError> {
        #[cfg(test)]
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let sql = escape_query_placeholders(sql);
        crate::querytext::ensure_query_text_fits(&sql).map_err(ReadError::QueryTooBroad)?;
        #[cfg(test)]
        if self
            .refuse_tenant
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(ReadError::Clickhouse(ChError::Decode(
                "statement not tenant-scoped: the test's refusal".to_string(),
            )));
        }
        // Issue #738: a statement that reads a trace table without the
        // request's tenant term is refused here, and never sent.
        super::tenant_scope::check(&sql, &self.term, &self.tables)
            .map_err(|m| ReadError::Clickhouse(ChError::Decode(m)))?;
        Ok(sql)
    }

    /// TEST SEAM (issue #914): from now on the tenant-scope check refuses
    /// every statement, as it refuses one without the request's term.
    #[cfg(test)]
    pub(super) fn refuse_tenant_scope(&self) {
        self.refuse_tenant
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// TEST SEAM (issue #914): how many calls the engine made into this
    /// dispatcher's per-statement methods.
    #[cfg(test)]
    pub(super) fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    fn called(&self) {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// TEST SEAM (issue #914): how many statements [`Self::checked`]
    /// checked.
    #[cfg(test)]
    pub(super) fn checks(&self) -> usize {
        self.checks.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The caller's settings with this statement's own `query_id`, and
    /// the prefix as `log_comment` (issue #614: the one rule every route
    /// that returns `X-Pulsus-Query-Id` keeps), added when a prefix is
    /// set, and untouched when none is.
    ///
    /// The counter is read with `fetch_add`, so two concurrent reads
    /// through one engine get two ids; the suffix counts from 1, which is
    /// what makes a request's first statement `<prefix>-1`.
    fn stamped(&self, settings: &QuerySettings) -> QuerySettings {
        let Some(prefix) = &self.statement_prefix else {
            return settings.clone();
        };
        let n = self
            .statement_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        settings
            .clone()
            .set("query_id", format!("{prefix}-{n}"))
            .set("log_comment", prefix.as_str())
    }
}

#[cfg(test)]
mod tests {
    /// Issue #509 criterion 5: the escaping happens HERE and only here.
    ///
    /// The choke point itself is enforced by the compiler — `client` is
    /// private to this module, so a read in `exec.rs` cannot reach the
    /// driver another way. What the compiler cannot see is a site that
    /// escapes a SECOND time before handing its text over: the text is
    /// then doubled twice, the driver collapses `????` to `??`, and the
    /// query matches nothing with no error at all. This test is that
    /// check, as a source-text property of the two files.
    ///
    /// **Its scope is literally these two files.** It says nothing about
    /// a module added to `traces/` later; module privacy is what covers
    /// that, and module privacy is an argument about the compiler rather
    /// than a test.
    #[test]
    fn no_hand_escaping_left_in_exec() {
        let exec = include_str!("exec.rs");
        assert_eq!(
            exec.matches("escape_query_placeholders").count(),
            0,
            "traces/exec.rs must not escape query text by hand — the dispatcher does it once, \
             and a second application silently matches nothing"
        );
        // The needle is assembled from two pieces so that THIS line does
        // not itself contain the sequence it searches for — written out
        // whole, the literal below would be a second occurrence and the
        // count would be 2 no matter what the code did.
        let dispatch = include_str!("dispatch.rs");
        assert_eq!(
            dispatch
                .matches(concat!("escape_query_placeholders", "("))
                .count(),
            1,
            "traces/dispatch.rs must apply the escape exactly once"
        );
    }
}
