//! The metrics read path's **only** ClickHouse dispatch (issue #280).
//!
//! # Why the handle lives in a leaf module
//!
//! A PromQL label-matcher regex reaches ClickHouse uncompiled *on
//! purpose*: `super::render::series_where` renders `match(<target>,
//! '(?-s)^(?:pat)$')` with the
//! user's pattern verbatim, because RE2 — ClickHouse's engine, and Go's,
//! and therefore upstream Prometheus's — is the authority for what a
//! matcher may contain, not the Rust `regex` crate this process links
//! (`super::labels`' `FallbackReason::RegexUnsupported`, and the issue
//! #240 `PromqlRe2Fallback` capability token that seals it). The
//! consequence is that a pattern RE2 rejects is *only* diagnosable here,
//! from ClickHouse's reply — and Prometheus answers that input with **400
//! `bad_data`**, so a raw [`ChError::Server`] passthrough (500 `internal`)
//! is a status divergence on a surface clients branch on.
//!
//! The fix has to be an invariant, not a patched site: **every** metrics
//! ClickHouse reply must pass through [`map_metrics_read_error`].
//!
//! **Private is a scope, not a restriction** (issue #280 review, finding
//! 1). A private field on a struct declared *here* would still be
//! reachable from every other function, method and `impl` written
//! anywhere in this file — so a second raw dispatch added below would
//! compile and skip the mapper. The handle therefore lives in the [`leaf`]
//! submodule, whose ENTIRE contents are the field, its constructor and
//! its one legitimate accessor. Everything else in this file — the
//! mapper, the detail extractor, the `Debug` impl, the tests — is outside
//! `leaf` and cannot name `client` at all. Measured, in this file: a
//! second `fn` doing `d.client.query_stream(..)` fails with `E0616`
//! (`ChRowStream` likewise never escapes `leaf`, so the row-drain seam
//! cannot be reached unmapped either); moving that same `fn` inside
//! `leaf` compiles it. Keeping the accessor's return type `Vec<R>` rather
//! than a stream is what makes the second half hold.
//!
//! The label cache's passes (`super::refresh`) hold their own client and
//! are deliberately outside this seal: each issues one fixed, matcher-free
//! statement — the build over `metric_labels` or the feed over
//! `metric_landing` (issue #880) — never user text, and their errors are
//! counted in `refresh_failures_total` rather than surfaced to a client.
//! Issue #398 gives them the same `max_memory_usage` ceiling this path
//! carries (`super::refresh::sweep_settings`) — being outside the
//! ERROR-MAPPING seal is not a reason to be outside the BUDGET, and an
//! unbounded pass would be the one metrics read competing for server
//! memory with no ceiling at all.

use futures::StreamExt;
use pulsus_clickhouse::ChError;
use pulsus_promql::PromqlError;

use crate::logql::error::{ReadError, TooBroadReason};
#[cfg(test)]
use crate::metrics::exec::SampleBudget;
use crate::metrics::exemplars::{AnswerBudget, EXEMPLAR_ANSWER_BYTES};

pub(super) use leaf::{MetricsDispatch, Outgoing};

/// ClickHouse's `CANNOT_COMPILE_REGEXP`. Raised on the metrics read path
/// only by a `match()` predicate, and every `match()` this path renders
/// takes its pattern from a user label matcher (`super::sql`'s
/// `matcher_predicate`/`metric_name_predicate` — the module's four
/// `match(` sites, none of them a server-authored constant), so the code
/// is an unambiguous "the client's regex is invalid".
const CODE_CANNOT_COMPILE_REGEXP: i32 = 427;

/// ClickHouse's `MEMORY_LIMIT_EXCEEDED` (issue #398). Raised on the
/// metrics read path only by the `max_memory_usage` ceiling
/// `super::exec::metrics_read_settings` sets from
/// `reader.promql_read_max_memory_bytes` — before #398 no metrics read set
/// a memory limit at all, so this code fell through to
/// [`ReadError::Clickhouse`] and a client saw `500 internal` carrying the
/// raw server exception.
const CODE_MEMORY_LIMIT_EXCEEDED: i32 = 241;

/// ClickHouse frames the RE2 rejection as
/// `Code: 427. DB::Exception: OptimizedRegularExpression: cannot compile
/// re2: <anchored pattern>, error: <re2's reason>. Look at <url> ...
/// while executing 'FUNCTION match(JSONExtractString(__table1.labels,
/// ...)' ... (CANNOT_COMPILE_REGEXP) (version 24.8...)`.
const RE2_REJECT_PREFIX: &str = "cannot compile re2: ";
/// The start of ClickHouse's own trailing advice — the cut point for
/// [`re2_reject_detail`], which keeps only the pattern and RE2's reason.
const RE2_REJECT_SUFFIX: &str = ". Look at ";

/// What a `CANNOT_COMPILE_REGEXP` body renders as when it does not carry
/// the shape [`re2_reject_detail`] recognises (issue #280 review, finding
/// 2). Deliberately says nothing about the input: the tail of a real 427
/// body carries the rendered SQL fragment and ClickHouse's internal table
/// aliases (`while executing 'FUNCTION match(JSONExtractString(
/// __table1.labels, 'job'_String) ...`), so echoing an *unparsed* body to
/// a 400 would disclose query internals. The status is unaffected — the
/// classification is by numeric code alone.
const RE2_REJECT_OPAQUE_DETAIL: &str =
    "the storage engine could not compile a label-matcher regex (RE2 syntax)";

/// Issue #324: `super::sql` prefixes every pattern it renders with RE2's
/// `(?-s)` flag group, because ClickHouse's `match()` otherwise lets `.`
/// match a newline. ClickHouse echoes the pattern it was handed, so the
/// flag would reach the client body — and the in-process route
/// (`super::re2_authority::first_invalid_regex_detail`) quotes the user's
/// pattern without it. Stripping it here keeps the two routes rendering
/// ONE `invalid regexp: ^(?:…)$, error: …` body, and keeps the quoted
/// pattern the one the client actually sent.
const RE2_SQL_FLAG_PREFIX: &str = "(?-s)";

/// Extracts the client-facing core — the pattern RE2 was handed plus
/// RE2's own reason — from a `CANNOT_COMPILE_REGEXP` body, dropping
/// ClickHouse's `Code:`/`DB::Exception:` framing, its documentation
/// pointer, the executed-SQL tail and its version banner.
///
/// **Fail-closed on shape.** BOTH delimiters must be present, in order,
/// with a non-empty core between them; anything else — a future
/// ClickHouse rewording, a truncated or proxy-mangled body — renders
/// [`RE2_REJECT_OPAQUE_DETAIL`] and discloses nothing. Requiring the
/// SUFFIX is the load-bearing half: without it a truncated body would
/// hand back everything after `cannot compile re2: `, which is exactly
/// the executed-SQL tail.
fn re2_reject_detail(message: &str) -> String {
    let Some(start) = message.find(RE2_REJECT_PREFIX) else {
        return RE2_REJECT_OPAQUE_DETAIL.to_string();
    };
    let rest = &message[start + RE2_REJECT_PREFIX.len()..];
    let Some(end) = rest.find(RE2_REJECT_SUFFIX) else {
        return RE2_REJECT_OPAQUE_DETAIL.to_string();
    };
    let core = rest[..end].trim();
    if core.is_empty() {
        return RE2_REJECT_OPAQUE_DETAIL.to_string();
    }
    // Only the flag WE render is stripped, and only where we render it —
    // at the very start. A `(?-s)` the user wrote inside their own pattern
    // sits after the `^(?:` anchor and is untouched.
    core.strip_prefix(RE2_SQL_FLAG_PREFIX)
        .unwrap_or(core)
        .to_string()
}

/// The metrics path's `ChError` mapper, mirroring
/// `logql::exec::map_read_error` and `traces::exec::map_trace_read_error`:
/// two server codes are translated to structured, client-facing
/// [`ReadError`]s, and **every** other error passes through as
/// [`ReadError::Clickhouse`] unmapped — never reinterpreted as a timeout
/// or vice versa.
///
/// Issue #398 adds code 241 `MEMORY_LIMIT_EXCEEDED`, raised by the
/// `max_memory_usage` ceiling `super::exec::metrics_read_settings` now
/// carries, mapped to
/// [`crate::logql::error::TooBroadReason::PromqlReadMemory`] → `422
/// execution`. Checked FIRST because 241 is a budget refusal and 427 is a
/// client-regex rejection; the two codes are disjoint, so the order is
/// documentation rather than precedence.
///
/// **The #412 rule** (see `logql::exec::map_read_error`'s doc for the full
/// argument): `ChError::Server.code` used to be parsed out of the exception
/// text on the streaming path and was therefore spoofable by tenant bytes.
/// Issue #412 closed that on any server declaring
/// `X-ClickHouse-Exception-Tag` — 26.3, our floor — leaving the search only
/// for an untagged, out-of-support server. The reasoning that made this
/// mapper safe meanwhile is unchanged and still correct: the BOUND is
/// enforced by ClickHouse regardless of the parse; a missed 241 falls open to
/// the pre-#398 `500`; a false 241 only relabels an already-failing query;
/// and this mapper is a pure function of the already-parsed `code` for the
/// memory arm, so it inherited #412's fix with no edit here.
fn map_metrics_read_error(error: ChError, read_max_memory_bytes: u64) -> ReadError {
    if let ChError::Server {
        code: CODE_MEMORY_LIMIT_EXCEEDED,
        ..
    } = &error
    {
        return ReadError::QueryTooBroad(TooBroadReason::PromqlReadMemory {
            budget_bytes: read_max_memory_bytes,
        });
    }
    if let Some(detail) = regex_rejection_detail(&error) {
        return ReadError::Promql(PromqlError::InvalidRegexMatcher { detail });
    }
    ReadError::Clickhouse(error)
}

/// The client-facing detail of a statement refused with code 427 — a label
/// matcher's regex RE2 cannot compile — and `None` for every other error.
/// The one 427 rule of the metrics and profiles paths (issue #820).
pub(crate) fn regex_rejection_detail(error: &ChError) -> Option<String> {
    match error {
        ChError::Server {
            code: CODE_CANNOT_COMPILE_REGEXP,
            message,
        } => Some(re2_reject_detail(message)),
        _ => None,
    }
}

/// `ChClient` is not `Debug` (it owns a connection pool), so the seal is
/// given a hand-written one rather than dropping the trait. Written
/// OUTSIDE [`leaf`] on purpose: it therefore cannot name `client`, which
/// is also the only rendering that cannot leak connection credentials
/// into a log line.
impl std::fmt::Debug for MetricsDispatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsDispatch").finish_non_exhaustive()
    }
}

/// Issue #18 part 2c r20: whether every `IN (` and `NOT IN (` of `sql`,
/// `GLOBAL` or not, opens a list of literals or a subquery naming no
/// table (no `FROM` inside it), so each table access in it is checked for
/// replica lag on its own. The server checks a replica's lag for the
/// outer table of a Distributed read only, so a subquery over another
/// table would follow the outer table's choice of host.
///
/// It fails closed: `false` also for an `IN` not followed by `(`, an
/// unbalanced parenthesis or a quote left open. Text inside quotes is not
/// read as keywords.
pub(crate) fn one_table_per_access(sql: &str, supplied: &[Option<&str>]) -> bool {
    let bytes = sql.as_bytes();
    // How many parentheses are open, and at which depth the outermost one
    // opened by an `IN` is. Nothing is allocated: the check runs this as it
    // marks a statement (issue #989 step 9c).
    let mut depth = 0usize;
    let mut in_at: Option<usize> = None;
    let mut after_in = false;
    let mut at = 0;
    while at < bytes.len() {
        let byte = bytes[at];
        if byte == b'\'' || byte == b'"' || byte == b'`' {
            // A quoted literal or identifier: `\x` and a doubled quote
            // stay inside it.
            at += 1;
            loop {
                match bytes.get(at) {
                    None => return false,
                    Some(b'\\') => at += 2,
                    Some(&q) if q == byte && bytes.get(at + 1) == Some(&byte) => at += 2,
                    Some(&q) if q == byte => break,
                    Some(_) => at += 1,
                }
            }
            at += 1;
            continue;
        }
        if byte.is_ascii_whitespace() {
            at += 1;
            continue;
        }
        if after_in && byte != b'(' {
            return false;
        }
        if byte == b'(' {
            depth += 1;
            if after_in && in_at.is_none() {
                in_at = Some(depth);
            }
            after_in = false;
        } else if byte == b')' {
            if depth == 0 {
                return false;
            }
            if in_at == Some(depth) {
                in_at = None;
            }
            depth -= 1;
        } else if byte.is_ascii_alphanumeric() || byte == b'_' {
            let start = at;
            while at < bytes.len() && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_') {
                at += 1;
            }
            let word = &sql[start..at];
            if word.eq_ignore_ascii_case("IN") {
                after_in = true;
            } else if word.eq_ignore_ascii_case("FROM") && in_at.is_some() {
                // P3b: `FROM` a table sent with the request is no table
                // access.
                let mut end = at;
                while end < bytes.len() && bytes[end].is_ascii_whitespace() {
                    end += 1;
                }
                let mut name_end = end;
                while name_end < bytes.len()
                    && (bytes[name_end].is_ascii_alphanumeric() || bytes[name_end] == b'_')
                {
                    name_end += 1;
                }
                if !supplied.contains(&Some(&sql[end..name_end])) {
                    return false;
                }
                at = name_end;
            }
            continue;
        }
        at += 1;
    }
    !after_in && depth == 0
}

/// **Leaf module — its entire contents are the ClickHouse handle, its
/// constructor and its two legitimate accessors, `fetch_rows_with` and the
/// exemplar read's `fetch_rows_charged_bytes` (issue #501 part 2), each
/// mapping both seams. Nothing else may be added
/// here** (issue #280 review, finding 1): every item inside this module
/// can reach `client` and could dispatch around
/// [`map_metrics_read_error`], and every item outside it provably cannot.
/// New helpers belong in the parent module.
///
/// [`drain_charged`] lives in the parent module for that reason, and the
/// seal is intact: it cannot CREATE a stream — only `client` can, and
/// only this module holds `client` — it maps both `ChError` seams, and
/// `fetch_rows_with` still hands out `Vec<R>`, so no caller ever obtains
/// a `ChRowStream` to drain unmapped.
mod leaf {
    use pulsus_clickhouse::{ChClient, ChRow, ChRowStream, QuerySettings};

    use crate::logql::error::ReadError;
    use crate::logql::exec::escape_query_placeholders;
    use crate::metrics::charge::{InFlight, Meter, Metered};
    use crate::metrics::exec::{ReadSettings, Sendable, StatementProbe};
    use crate::metrics::render::Statement;

    use super::{
        Drained, drain_charged, drain_charged_bytes, drain_each, map_exemplar_read_error,
        map_metrics_read_error,
    };
    use crate::metrics::exemplars::AnswerBudget;

    /// Issue #989 step 9c: a read and the settings it is sent with. Its
    /// fields are private and [`Self::of`] asks the read for its settings,
    /// so no send carries another read's.
    pub(crate) struct Outgoing<T> {
        read: T,
        settings: QuerySettings,
    }

    impl<T: Sendable> Outgoing<T> {
        /// `list` gives the settings' list (`MetricsEngine::sent_settings`).
        pub(in crate::metrics) fn of(
            read: T,
            list: impl FnOnce(ReadSettings) -> QuerySettings,
        ) -> Self {
            let settings = list(read.settings());
            Outgoing { read, settings }
        }
    }

    /// The sealed owner of the metrics engine's ClickHouse handle.
    pub(crate) struct MetricsDispatch {
        client: ChClient,
        /// Issue #398: `reader.promql_read_max_memory_bytes`, carried here
        /// only so [`super::map_metrics_read_error`] can name the budget a
        /// code-241 breach broke. A constructor-set `u64` cannot dispatch,
        /// so the leaf module's "nothing else may be added here" rule
        /// (issue #280 review, finding 1) still holds: the field, its
        /// constructor argument and its single read inside
        /// `fetch_rows_with`'s error mapping are all it can ever do.
        read_max_memory_bytes: u64,
        /// Issue #614: the `log_comment` every statement carries — the
        /// request's id on the server, `None` otherwise. Like the budget
        /// above, a constructor-set value that cannot dispatch.
        log_comment: Option<String>,
    }

    impl MetricsDispatch {
        pub(crate) fn new(client: ChClient, read_max_memory_bytes: u64) -> Self {
            MetricsDispatch {
                client,
                read_max_memory_bytes,
                log_comment: None,
            }
        }

        /// Issue #614: every statement this dispatch sends carries
        /// `log_comment = comment`.
        pub(crate) fn with_log_comment(mut self, comment: String) -> Self {
            self.log_comment = Some(comment);
            self
        }

        /// Issue #989 step 9c: the comment, for the one function that makes
        /// a statement's settings. A read, like [`Self::server_failure`].
        pub(crate) fn log_comment(&self) -> Option<&str> {
            self.log_comment.as_deref()
        }

        /// Issue #803: the first server failure this dispatch's reads met.
        /// A read of the client's own record, which cannot dispatch, so the
        /// leaf module's rule above still holds.
        pub(crate) fn server_failure(&self) -> Option<pulsus_clickhouse::ServerFailure> {
            self.client.server_failure()
        }

        /// Issue #914: this dispatch's client withholds every statement
        /// (`ChClient::withhold`). A constructor-like transform of the
        /// client, which sends nothing, so the leaf module's rule holds.
        pub(crate) fn withhold(mut self) -> Self {
            self.client = self.client.withhold();
            self
        }

        /// Issue #914: whether this dispatch's client withholds. A read of
        /// the client, like [`Self::server_failure`].
        pub(crate) fn withholding(&self) -> bool {
            self.client.withholding()
        }

        /// Issue #914: the statements this dispatch's client withheld
        /// since the last take, the record emptied. It changes only the
        /// client's record, which cannot dispatch, like
        /// [`Self::server_failure`].
        pub(crate) fn take_withheld(&self) -> Vec<pulsus_clickhouse::WithheldStatement> {
            self.client.take_withheld()
        }

        /// Wraps [`ChClient::query_stream`] with the placeholder-escaping
        /// fix [`escape_query_placeholders`] applies — the `SqlFallback`
        /// sub-query's `^(?:...)$` regex predicates always carry a literal
        /// `?`, and the `clickhouse` crate's `SqlBuilder` treats a bare
        /// `?` as an unbound bind placeholder unless doubled. Still no
        /// scan-budget concept in M2's metrics scope (unlike
        /// `logql::exec`'s own `query_stream` wrapper) — that stays a
        /// standing out-of-scope decision. Issue #35 closes a live gap:
        /// this path previously sent NO settings at all, so a broad
        /// selector's rendered `IN` lists could trip ClickHouse's
        /// 262,144-byte `max_query_size` default with an opaque parse
        /// error — now every dispatch carries a settings object AND is
        /// guarded pre-dispatch by
        /// [`crate::querytext::ensure_query_text_fits`] (checked against
        /// the FINAL escaped text, same ordering `logql::exec` uses).
        /// Issue #136 threads the settings in explicitly (rather than
        /// always computing `metrics_read_settings` internally) so the
        /// `SqlFallback` fetches can carry the extra
        /// `distributed_product_mode` setting without a second,
        /// near-duplicate dispatch method.
        ///
        /// Issue #138: `budget` is `Some` on the six sample dispatches
        /// only (the same `Option` seam precedent as `FetchProbe`) and is
        /// charged per row INSIDE the drain loop, before the push — the
        /// guard bounds actual materialization, aborting (and dropping the
        /// `ChRowStream`, releasing its pooled-connection lease) on the
        /// first over-cap row, never a post-hoc total. Cost when charged:
        /// one relaxed `fetch_add` and compare per row, dwarfed by the
        /// poll, RowBinary decode, and `Vec` push already on this loop;
        /// when `None`, one predictable branch.
        ///
        /// Issue #280: BOTH `ChError` seams — the dispatch and each
        /// drained row — go through [`map_metrics_read_error`]. A
        /// ClickHouse HTTP exception can surface at either (the response
        /// head, or mid-body once rows have begun streaming), so mapping
        /// only the first would leave the 500 reachable. Returning `Vec<R>`
        /// rather than the stream keeps the second seam inside the seal:
        /// no caller can obtain a `ChRowStream` to drain unmapped.
        pub(crate) async fn fetch_rows_with<R: ChRow>(
            &self,
            sent: Outgoing<impl Sendable>,
        ) -> Result<Vec<R>, ReadError> {
            let Outgoing { read, settings } = sent;
            let stream = self
                .stream::<R, _>(read.into_sql(), settings, clickhouse::query::NoTables)
                .await?;
            let mut out = Vec::new();
            drain_each(stream, self.read_max_memory_bytes, |row| {
                out.push(row);
                Ok(())
            })
            .await?;
            Ok(out)
        }

        /// Issue #989 step 5.1: one charged statement, each row handed to
        /// `each` with its class as it is decoded (issue #904 part 4), with
        /// no `Vec` of the rows. `meter`, whose rule must be the
        /// statement's, charges each row by it as it arrives
        /// ([`drain_charged`]). `probe` is the in-flight statement probe
        /// (issue #623 TEST SEAM), entered until the drain ends; `None` in
        /// production.
        pub(crate) async fn fetch_each_charged<R: ChRow + Metered, C: clickhouse::query::Tables>(
            &self,
            sent: Outgoing<Statement>,
            probe: Option<&StatementProbe>,
            meter: &mut Meter<'_>,
            tables: C,
            each: impl FnMut(R, R::Class) -> Result<(), ReadError>,
        ) -> Result<(), ReadError> {
            let Outgoing { read, settings } = sent;
            let sql = meter.sendable(read)?;
            // Held, not read, until the drain ends: it drops with this
            // future, in place.
            #[cfg_attr(not(test), allow(unused_variables))]
            let in_flight = InFlight::enter(probe).await;
            let stream = self.stream::<R, C>(sql, settings, tables).await?;
            // Tests only: the drain's rows count for the statement's probe
            // until `in_flight` drops, here at the end, or with this future
            // if it is cancelled. It is not moved after this.
            #[cfg(test)]
            crate::metrics::charge::taken::register_drain(
                &in_flight,
                std::ptr::from_ref(meter.budget()) as usize,
            );
            drain_charged(stream, meter, self.read_max_memory_bytes, each).await
        }

        /// The statement's text checked and its stream opened, the
        /// dispatch's error mapped. Issue #989 step 9c: `settings` are sent
        /// as they are given (`MetricsEngine::sent_settings`), and dropped
        /// when the stream opens.
        async fn stream<R: ChRow, C: clickhouse::query::Tables>(
            &self,
            sql: String,
            settings: QuerySettings,
            tables: C,
        ) -> Result<ChRowStream<'_, R>, ReadError> {
            let sql = escape_query_placeholders(&sql);
            if let Err(reason) = crate::querytext::ensure_query_text_fits(&sql) {
                return Err(ReadError::QueryTooBroad(reason));
            }
            let stream = if tables.as_slice().is_empty() {
                self.client.query_stream::<R>(&sql, &settings).await
            } else {
                self.client
                    .query_stream_with_tables::<R>(&sql, &settings, tables.into_vec())
                    .await
            };
            stream.map_err(|e| map_metrics_read_error(e, self.read_max_memory_bytes))
        }

        /// [`Self::fetch_rows_with`] for an exemplar statement (issue #501
        /// part 2): the same text checks and `log_comment`, every error
        /// through [`super::map_exemplar_read_error`], and each row charged
        /// to `budget` and converted as it is accepted
        /// ([`super::drain_charged_bytes`], with A's `sentinel`). The second
        /// accessor; like the first it hands out the converted rows, never
        /// the stream.
        pub(crate) async fn fetch_rows_charged_bytes<R: ChRow, T>(
            &self,
            sent: Outgoing<impl Sendable>,
            budget: &mut AnswerBudget,
            cost: impl Fn(&R) -> usize,
            convert: impl FnMut(R) -> T,
            sentinel: Option<usize>,
        ) -> Result<Drained<T>, ReadError> {
            let Outgoing { read, settings } = sent;
            let sql = read.into_sql();
            let sql = escape_query_placeholders(&sql);
            if let Err(reason) = crate::querytext::ensure_query_text_fits(&sql) {
                return Err(ReadError::QueryTooBroad(reason));
            }
            let stream: ChRowStream<'_, R> =
                self.client
                    .query_stream::<R>(&sql, &settings)
                    .await
                    .map_err(|e| map_exemplar_read_error(e, self.read_max_memory_bytes))?;
            drain_charged_bytes(
                stream,
                budget,
                cost,
                convert,
                sentinel,
                self.read_max_memory_bytes,
            )
            .await
        }
    }
}

/// Drains one statement's row stream, charging the budget **per row as
/// rows arrive**.
///
/// # Why this is a named function and not four lines inside the dispatch
///
/// The ordering inside this loop is the whole of issue #138's guarantee,
/// and it is not observable from outside: a caller sees only
/// `Result<Vec<R>, ReadError>` and cannot tell a per-row charge from a
/// total taken after the stream finished. Both answer the same thing on
/// every stream that ends cleanly. They differ on exactly one input — a
/// stream that yields rows and then fails — and the only way to present
/// that input is to hand the loop a stream directly.
///
/// So the loop takes any stream of the right item type, production hands
/// it a `ChRowStream`, and `dispatch::tests` hands it a stand-in:
///
/// ```text
///   stream:  Ok(row) Ok(row) Ok(row) Err(server exception)
///
///   cap 2, charging per row       -> QueryTooBroad at row 3    <- the guarantee
///   cap 3, charging per row       -> the server exception
///   cap 2, charging after drain   -> the server exception      <- the defect
/// ```
///
/// The third line is why the previous regression test was not one: it
/// used two statements, and a completed first statement is charged the
/// same either way.
///
/// # The two seams are mapped, and the row error is mapped BEFORE its charge
///
/// Both `ChError` seams go through [`map_metrics_read_error`] (issue
/// #280). A failing row returns before it is charged, which is correct —
/// a row that did not arrive did not cost us memory — and is what makes
/// the cap-at-charge and one-below readings differ rather than both
/// answering the budget.
///
/// Issue #989 step 5.1: the one charged drain. Per row, in issue #138's
/// order: the row's error is mapped first, so a row that did not arrive is
/// not charged; then the row's class is taken from `meter`, which charges
/// where the statement's rule says; then `each` stores it. The caller owns
/// `meter` and reads it after the drain.
pub(crate) async fn drain_charged<R, S>(
    mut stream: S,
    meter: &mut super::charge::Meter<'_>,
    read_max_memory_bytes: u64,
    mut each: impl FnMut(R, R::Class) -> Result<(), ReadError>,
) -> Result<(), ReadError>
where
    R: super::charge::Metered,
    S: futures::Stream<Item = Result<R, ChError>> + Unpin,
{
    while let Some(row) = stream.next().await {
        let row = row.map_err(|e| map_metrics_read_error(e, read_max_memory_bytes))?;
        let class = row.take(meter)?;
        #[cfg(test)]
        super::charge::taken::row(std::ptr::from_ref(meter.budget()) as usize);
        each(row, class)?;
    }
    Ok(())
}

/// Issue #904 part 6: hands each row of `stream` to `each` as it is
/// decoded, and stops polling at the first `Err`, from `each` or from the
/// stream (through [`map_metrics_read_error`]): no later row or error is
/// read, so none replaces it.
pub(crate) async fn drain_each<R, S>(
    mut stream: S,
    read_max_memory_bytes: u64,
    mut each: impl FnMut(R) -> Result<(), ReadError>,
) -> Result<(), ReadError>
where
    S: futures::Stream<Item = Result<R, ChError>> + Unpin,
{
    while let Some(row) = stream.next().await {
        each(row.map_err(|e| map_metrics_read_error(e, read_max_memory_bytes))?)?;
    }
    Ok(())
}

/// ClickHouse's `TOO_MANY_ROWS_OR_BYTES` and `TOO_MANY_BYTES` (issue #501
/// part 2): a statement's result passed its `max_result_bytes`. Only the
/// exemplar statements set that ceiling on the metrics path.
const CODE_TOO_MANY_ROWS_OR_BYTES: i32 = 396;
const CODE_TOO_MANY_BYTES: i32 = 307;

/// The exemplar read's `ChError` mapper (issue #501 part 2): the two
/// result-byte codes are the answer's byte refusal, and every other error
/// is [`map_metrics_read_error`]'s, which is unchanged — so no other
/// metrics read can produce the refusal.
pub(crate) fn map_exemplar_read_error(error: ChError, read_max_memory_bytes: u64) -> ReadError {
    if let ChError::Server {
        code: CODE_TOO_MANY_ROWS_OR_BYTES | CODE_TOO_MANY_BYTES,
        ..
    } = &error
    {
        return ReadError::QueryTooBroad(TooBroadReason::ExemplarAnswerBytes {
            budget_bytes: EXEMPLAR_ANSWER_BYTES as u64,
        });
    }
    map_metrics_read_error(error, read_max_memory_bytes)
}

/// What one exemplar statement's drain ends with (issue #501 part 2).
#[derive(Debug)]
pub(crate) enum Drained<T> {
    /// Every row, each kept as `convert` made it.
    Rows(Vec<T>),
    /// The sentinel row arrived: the statement holds more rows than the
    /// answer may; nothing is kept and nothing stays charged.
    Sentinel,
}

/// Drains one exemplar statement's row stream against `budget` (issue #501
/// part 2): each row is priced, charged, then converted into what the
/// answer keeps, so no row is held twice and a row whose charge would pass
/// the cap is refused before it is kept. Both `ChError` seams go through
/// [`map_exemplar_read_error`]. A parent-module function for
/// [`drain_charged`]'s reason: it cannot create a stream.
///
/// With a `sentinel` (statement A, r8 §3.3), the drain counts rows: the
/// `sentinel`th row ends it as [`Drained::Sentinel`]. A charge that does
/// not fit before then drops every kept row and releases its charge, and
/// the drain goes on counting without keeping; if the stream then ends
/// short of the sentinel, the answer does not fit and the budget's refusal
/// is returned. Without one, the first charge that does not fit is the
/// refusal. On every way out but [`Drained::Rows`], what the drain charged
/// is released.
pub(crate) async fn drain_charged_bytes<R, T, S>(
    mut stream: S,
    budget: &mut AnswerBudget,
    cost: impl Fn(&R) -> usize,
    mut convert: impl FnMut(R) -> T,
    sentinel: Option<usize>,
    read_max_memory_bytes: u64,
) -> Result<Drained<T>, ReadError>
where
    S: futures::Stream<Item = Result<R, ChError>> + Unpin,
{
    let mut out = Vec::new();
    let mut charged = 0usize;
    let mut seen = 0usize;
    let mut overflow: Option<ReadError> = None;
    while let Some(row) = stream.next().await {
        let row = match row {
            Ok(row) => row,
            Err(e) => {
                budget.release(charged);
                return Err(map_exemplar_read_error(e, read_max_memory_bytes));
            }
        };
        seen += 1;
        if sentinel.is_some_and(|s| seen >= s) {
            budget.release(charged);
            return Ok(Drained::Sentinel);
        }
        if overflow.is_some() {
            continue;
        }
        let bytes = cost(&row);
        match budget.charge(bytes) {
            Ok(()) => {
                charged += bytes;
                out.push(convert(row));
            }
            Err(refusal) => {
                budget.release(charged);
                if sentinel.is_none() {
                    return Err(refusal);
                }
                charged = 0;
                out = Vec::new();
                overflow = Some(refusal);
            }
        }
    }
    match overflow {
        Some(refusal) => Err(refusal),
        None => Ok(Drained::Rows(out)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stream that yields `rows` rows and then fails — the one input on
    /// which charging per row and charging after the drain answer
    /// differently, and the reason [`drain_charged`] takes a stream.
    fn rows_then_error(rows: usize) -> impl futures::Stream<Item = Result<u32, ChError>> + Unpin {
        let mut items: Vec<Result<u32, ChError>> = (0..rows as u32).map(Ok).collect();
        items.push(Err(ChError::Server {
            code: 241,
            message: "DB::Exception: Memory limit (for query) exceeded".to_string(),
        }));
        futures::stream::iter(items)
    }

    /// **Issue #138's guarantee, and issue #549's criterion 10: the budget
    /// is charged per row AS ROWS ARRIVE, within ONE statement.**
    ///
    /// Three readings over the same three-row-then-error stream:
    ///
    /// ```text
    ///   cap 2   -> QueryTooBroad(MetricSamples { cap: 2 })   the budget wins
    ///   cap 3   -> the server exception                      every row admitted
    ///   cap 3, one row fewer in the stream -> the exception   (control)
    /// ```
    ///
    /// The first reading is the discriminating one. **Measured against the
    /// mutation the review named**: moving `charge_one` out of the loop and
    /// charging `out.len()` after the stream finishes makes cap 2 answer
    /// the server exception, because the loop never consults the budget
    /// before the stream fails. The previous two-statement test stayed
    /// green under that mutation, which is why this one exists.
    /// **T5-3** (issue #989 step 5.1): a row type the tests charge under
    /// `Every`, once a row.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct TestRow(u32);

    impl super::super::charge::Metered for TestRow {
        type Class = ();
        fn take(&self, meter: &mut super::super::charge::Meter<'_>) -> Result<(), ReadError> {
            match meter.rule() {
                super::super::charge::ChargeRule::Every => meter
                    .budget()
                    .charge_one()
                    .map_err(ReadError::QueryTooBroad),
                rule => panic!("TestRow takes `Every`, not {rule:?}"),
            }
        }
    }

    /// [`rows_then_error`] as [`TestRow`]s.
    fn test_rows_then_error(
        rows: usize,
    ) -> impl futures::Stream<Item = Result<TestRow, ChError>> + Unpin {
        futures::stream::StreamExt::map(rows_then_error(rows), |r| r.map(TestRow))
    }

    /// Drains `stream` under `Every` against a budget of `cap`.
    async fn drain_every(
        stream: impl futures::Stream<Item = Result<TestRow, ChError>> + Unpin,
        budget: &SampleBudget,
    ) -> Result<Vec<TestRow>, ReadError> {
        let mut meter =
            super::super::charge::Meter::new(super::super::charge::ChargeRule::Every, budget);
        let mut out = Vec::new();
        drain_charged(stream, &mut meter, TEST_READ_MEM, |row, ()| {
            out.push(row);
            Ok(())
        })
        .await?;
        Ok(out)
    }

    #[tokio::test]
    async fn the_budget_refuses_mid_statement_before_a_later_row_fails() {
        let budget = SampleBudget::new(2);
        let err = drain_every(test_rows_then_error(3), &budget)
            .await
            .expect_err("a cap below the rows must refuse");
        match err {
            ReadError::QueryTooBroad(TooBroadReason::MetricSamples { cap }) => {
                assert_eq!(cap, 2, "the refusal names the cap it breached");
            }
            other => panic!(
                "expected the sample budget to refuse the third row before the fourth failed,                  got {other:?}"
            ),
        }
    }

    /// The other side of the pair: a cap EQUAL to the rows admits them
    /// all, so the stream's own failure is what surfaces. Without this,
    /// the reading above would also pass on a loop that refused
    /// everything.
    #[tokio::test]
    async fn a_cap_equal_to_the_rows_admits_them_and_the_streams_error_surfaces() {
        let budget = SampleBudget::new(3);
        let err = drain_every(test_rows_then_error(3), &budget)
            .await
            .expect_err("the stream ends in an error");
        // Both refusals are `QueryTooBroad`; the REASON is what separates
        // them, and here it must be the stream's mapped server exception
        // rather than the budget.
        match err {
            ReadError::QueryTooBroad(TooBroadReason::PromqlReadMemory { budget_bytes }) => {
                assert_eq!(budget_bytes, TEST_READ_MEM);
            }
            other => panic!("expected the stream's own mapped error, got {other:?}"),
        }
    }

    /// And the row that FAILED is not charged: a stream of `cap` good rows
    /// followed by an error leaves exactly `cap` charges, so the next
    /// statement of the same query still has none left and one more row
    /// would refuse. A loop that charged before mapping would have spent
    /// `cap + 1`.
    #[tokio::test]
    async fn a_failed_row_is_not_charged() {
        let budget = SampleBudget::new(3);
        let _ = drain_every(test_rows_then_error(3), &budget).await;
        // Three admitted, none spent on the failure: the fourth charge is
        // the first to breach.
        assert!(
            budget.charge_one().is_err(),
            "three rows admitted must exhaust a cap of three"
        );
    }

    /// The uncharged loop returns every row and charges nothing — the
    /// probe/hydration/discovery dispatches' shape.
    #[tokio::test]
    async fn an_uncharged_drain_returns_every_row() {
        let rows: Vec<Result<u32, ChError>> = (0..5u32).map(Ok).collect();
        let mut got = Vec::new();
        drain_each(futures::stream::iter(rows), TEST_READ_MEM, |r| {
            got.push(r);
            Ok(())
        })
        .await
        .expect("a clean stream");
        assert_eq!(got, vec![0, 1, 2, 3, 4]);
    }

    /// A range row for T5-6: a value, or a sentinel by its key.
    fn range_row(key: &str, agg: f64) -> super::super::grouped_rows::RangeAggRow {
        super::super::grouped_rows::RangeAggRow {
            gid: if key.is_empty() {
                vec![("job".to_string(), "x".to_string())]
            } else {
                vec![(String::new(), key.to_string())]
            },
            gi: 0,
            agg: Some(agg),
        }
    }

    /// **T5-6** (issue #989 step 5.1): statement R's range rows drained
    /// through the one charged drain, as the range completion uses it: the
    /// caller's meter holds the series count after the drain, and `finish`
    /// judges from it.
    #[tokio::test]
    async fn t5_6_the_range_completion_reads_the_drains_meter() {
        use super::super::charge::{ChargeRule, Meter};
        use super::super::grouped::RangeRows;
        // A histogram sentinel's key is empty; the series sentinel's
        // `series`.
        let hist = || {
            let mut sentinel = range_row("", 2.0);
            sentinel.gid = vec![(String::new(), String::new())];
            sentinel
        };
        let cases: [(&str, Vec<super::super::grouped_rows::RangeAggRow>); 3] = [
            (
                "a",
                vec![range_row("", 7.0), range_row("series", 3.0), hist()],
            ),
            ("b", vec![range_row("", 7.0), hist()]),
            ("c", vec![range_row("series", 6.0), range_row("", 7.0)]),
        ];
        for (case, rows) in cases {
            let budget = SampleBudget::new(100);
            let mut meter = Meter::with_cap(ChargeRule::RangeSentinels, &budget, 5);
            let mut read = RangeRows::default();
            let stream = futures::stream::iter(rows.into_iter().map(Ok::<_, ChError>));
            drain_charged(stream, &mut meter, TEST_READ_MEM, |row, class| {
                read.push_plain_as(row, class);
                Ok(())
            })
            .await
            .expect("a clean stream");
            let series_n = meter.series_n();
            let histograms = read.histograms();
            let finished = super::super::exec::range_finish(series_n, 5, read);
            match case {
                "a" => {
                    assert_eq!(series_n, Some(3), "(a)");
                    assert_eq!(histograms, 2.0, "(a)");
                    assert_eq!(budget.used(), 2, "(a): the value, then the histogram");
                    assert!(finished.is_ok_and(|r| !r.is_empty()), "(a)");
                }
                "b" => {
                    assert_eq!(series_n, None, "(b)");
                    assert!(
                        matches!(&finished, Err(ReadError::NamelessSelectorUnresolvable { reason }) if reason.contains("no series count")),
                        "(b): {finished:?}"
                    );
                }
                _ => {
                    assert_eq!(series_n, Some(6), "(c)");
                    assert!(
                        matches!(
                            &finished,
                            Err(ReadError::NamelessSelectorUnresolvable { reason })
                                if reason.contains("OverCardinality { matched: 6, cap: 5 }")
                        ),
                        "(c): {finished:?}"
                    );
                }
            }
        }
    }

    /// Issue #398: a distinctive, non-default
    /// `reader.promql_read_max_memory_bytes` for these tests.
    const TEST_READ_MEM: u64 = 7_654_321;

    /// The body ClickHouse 24.8.14.39 actually returned for the metrics
    /// discovery query in
    /// `live_metrics_engine::an_re2_rejected_matcher_regex_is_a_client_
    /// rejection_not_a_server_error`, captured verbatim — including the
    /// `while executing 'FUNCTION match(...)'` tail, which is what makes
    /// the "keep only the pattern and RE2's reason" cut load-bearing
    /// rather than cosmetic (the tail names internal table aliases).
    ///
    /// **Archived capture (issue #376).** 24.8.14.39 is no longer a version
    /// we run. These bytes stay as captured — rewriting them to say `26.3`
    /// would falsify a measurement — and the version-leak assertion below
    /// derives its forbidden string FROM this fixture, so it follows
    /// whatever server a future re-capture came from.
    const LIVE_427_BODY: &str = "Code: 427. DB::Exception: OptimizedRegularExpression: \
        cannot compile re2: ^(?:\\p{Alphabetic})$, error: invalid character class range: \
        \\p{Alphabetic}. Look at https://github.com/google/re2/wiki/Syntax for reference. \
        Please note that if you specify regex as an SQL string literal, the slashes have to \
        be additionally escaped. For example, to match an opening brace, write '\\(' -- the \
        first slash is for SQL and the second one is for regex: while executing 'FUNCTION \
        match(JSONExtractString(__table1.labels, 'job'_String) :: 5, \
        '^(?:\\\\p{Alphabetic})$'_String :: 2) -> \
        match(JSONExtractString(__table1.labels, 'job'_String), \
        '^(?:\\\\p{Alphabetic})$'_String) UInt8 : 1': While executing \
        MergeTreeSelect(pool: ReadPoolInOrder, algorithm: InOrder). \
        (CANNOT_COMPILE_REGEXP) (version 24.8.14.39 (official build))";

    /// Fragments of a real 427 body that must never reach a client.
    ///
    /// **No version spelling appears here (issue #376).** It used to carry
    /// `"version 24.8"`, which made the claim "no server version string
    /// leaks" true only of one server's spelling: on 26.3 that substring
    /// never appears in any body, so the entry would have passed while
    /// testing nothing. The version half of the claim is checked by
    /// [`version_banner_of`] instead, which derives the forbidden string
    /// from the fixture the test is actually rendering.
    const MUST_NOT_LEAK: &[&str] = &[
        "DB::Exception",
        "Code: 427",
        "wiki/Syntax",
        "OptimizedRegularExpression",
        "__table1",
        "MergeTreeSelect",
        "JSONExtractString",
        "while executing",
    ];

    /// The `(version <x.y.z.w> (official build))` banner a server body
    /// carries, extracted FROM that body rather than spelled out — so the
    /// leak assertion's forbidden string follows whatever server produced
    /// the fixture and can never go vacuous on a version bump.
    ///
    /// Returns both the whole banner and the bare version number, because
    /// a partial leak (the number without its parentheses) is still a
    /// leak.
    fn version_banner_of(body: &str) -> (String, String) {
        let start = body
            .rfind("(version ")
            .unwrap_or_else(|| panic!("fixture carries no `(version ...)` banner: {body:?}"));
        let banner = body[start..].to_string();
        let number = banner
            .trim_start_matches("(version ")
            .split_whitespace()
            .next()
            .expect("a version number after `(version `")
            .to_string();
        assert!(
            number.chars().next().is_some_and(|c| c.is_ascii_digit()),
            "extracted {number:?} from {banner:?}, which is not a version number"
        );
        (banner, number)
    }

    fn rejection_detail(message: &str) -> String {
        let mapped = map_metrics_read_error(
            ChError::Server {
                code: 427,
                message: message.to_string(),
            },
            TEST_READ_MEM,
        );
        match mapped {
            ReadError::Promql(PromqlError::InvalidRegexMatcher { detail }) => detail,
            other => panic!("expected InvalidRegexMatcher, got {other:?}"),
        }
    }

    #[test]
    fn cannot_compile_regexp_maps_to_the_promql_invalid_regex_rejection() {
        assert_eq!(
            rejection_detail(LIVE_427_BODY),
            "^(?:\\p{Alphabetic})$, error: invalid character class range: \\p{Alphabetic}"
        );
    }

    /// The rendered client message: no `Code:`/`DB::Exception:` framing,
    /// no RE2 wiki pointer, no ClickHouse version banner, no internal
    /// table aliases, no executed-SQL fragment. Rendered from the INNER
    /// `PromqlError` — that is what reaches the wire, since
    /// `prom_api::error::read_error_parts` delegates
    /// `ReadError::Promql(inner)` to `promql_error_parts(inner)` and never
    /// renders the `ReadError` wrapper's own `promql: ` prefix.
    #[test]
    fn rendered_rejection_drops_clickhouse_framing_pointer_and_version() {
        let rendered = PromqlError::InvalidRegexMatcher {
            detail: rejection_detail(LIVE_427_BODY),
        }
        .to_string();
        // The leak assertions run FIRST, so a leak is reported as a leak
        // rather than as a diff against the expected rendering. The
        // equality below is the stronger statement and closes the test.
        for leak in MUST_NOT_LEAK {
            assert!(
                !rendered.contains(leak),
                "{leak:?} leaked into {rendered:?}"
            );
        }

        // The version half of the claim, derived from the fixture rather
        // than spelled (issue #376): whatever server produced
        // `LIVE_427_BODY`, neither its banner nor its bare version number
        // may survive the cut. A version bump moves the fixture and this
        // assertion follows it; it cannot go vacuous.
        let (banner, number) = version_banner_of(LIVE_427_BODY);
        assert!(
            !rendered.contains(&banner),
            "the server version banner {banner:?} leaked into {rendered:?}"
        );
        assert!(
            !rendered.contains(&number),
            "the server version {number:?} leaked into {rendered:?}"
        );

        assert_eq!(
            rendered,
            "invalid regexp: ^(?:\\p{Alphabetic})$, error: invalid character class range: \
             \\p{Alphabetic}"
        );
    }

    /// Issue #324: the SQL renderer's `(?-s)` prefix is ClickHouse-facing
    /// only — the client sees the pattern it sent, in the same shape the
    /// in-process route (`re2_authority::first_invalid_regex_detail`)
    /// produces, so one input cannot render two different bodies depending
    /// on which path answered it.
    #[test]
    fn the_sql_paths_dot_semantics_flag_never_reaches_the_client() {
        let body = LIVE_427_BODY.replace("cannot compile re2: ^", "cannot compile re2: (?-s)^");
        assert!(body.contains("(?-s)"), "premise: the flag is in the body");
        assert_eq!(
            rejection_detail(&body),
            "^(?:\\p{Alphabetic})$, error: invalid character class range: \\p{Alphabetic}"
        );

        // A `(?-s)` the USER wrote is inside their own pattern, after the
        // anchor, and must survive verbatim.
        let user_flag = LIVE_427_BODY.replace(
            "cannot compile re2: ^(?:\\p{Alphabetic})$",
            "cannot compile re2: (?-s)^(?:(?-s)\\p{Alphabetic})$",
        );
        assert_eq!(
            rejection_detail(&user_flag),
            "^(?:(?-s)\\p{Alphabetic})$, error: invalid character class range: \\p{Alphabetic}"
        );
    }

    /// **Issue #412 AC6** (the folded #410): a tenant who plants the
    /// delimiters *inside their own pattern* cannot move the extracted core.
    ///
    /// [`re2_reject_detail`] `find`s the FIRST `cannot compile re2: `, and
    /// ClickHouse echoes the rejected pattern **after** that marker, so a
    /// planted copy is always a LATER occurrence than the real one and
    /// first-occurrence still wins. The exposure #410 recorded was the other
    /// direction — result bytes preceding the exception, which put the real
    /// occurrence after tenant text — and that shape is what #412 removes from
    /// the streaming path: on a tagged response the exception arrives in its
    /// own frame, sliced by declared length, with no result bytes in it.
    ///
    /// This pins the property that makes the remaining search safe. It is
    /// cheap and it fails loudly if the rule is ever changed to last-occurrence
    /// or to a search over a wider region.
    #[test]
    fn a_planted_re2_prefix_in_the_pattern_does_not_move_the_extracted_core() {
        // The tenant's pattern carries a whole second prefix+suffix pair.
        let planted = LIVE_427_BODY.replace(
            "cannot compile re2: ^(?:\\p{Alphabetic})$",
            "cannot compile re2: ^(?:cannot compile re2: EVIL. Look at )$",
        );
        assert_eq!(
            planted.matches(RE2_REJECT_PREFIX).count(),
            2,
            "premise: the body now contains the marker twice"
        );

        // Both delimiters are first-occurrence, so a planted pair can only
        // truncate the tenant's OWN echoed pattern. It cannot move where the
        // core starts, and it cannot make the planted core the answer.
        let detail = rejection_detail(&planted);
        assert_eq!(
            detail, "^(?:cannot compile re2: EVIL",
            "the core still starts at the REAL marker; the planted suffix only \
             cut the tenant's own pattern short"
        );
        assert_ne!(detail, "EVIL");
        assert!(
            !detail.starts_with("EVIL"),
            "a last-occurrence rule would return the planted core: {detail:?}"
        );
        assert!(
            detail.starts_with("^(?:"),
            "the extraction is anchored at the first marker, which is the \
             server's own: {detail:?}"
        );
    }

    /// Issue #280 review, finding 2: an unrecognised body is NOT echoed.
    /// Classification is still by code alone — it rejects as a client
    /// error — but the detail discloses nothing about the input.
    #[test]
    fn an_unrecognised_427_body_is_never_echoed_to_the_client() {
        for message in [
            // A future rewording with no recognised delimiters at all.
            "Code: 427. DB::Exception: regex rejected while executing 'FUNCTION \
             match(JSONExtractString(__table1.labels, 'job'_String))'",
            // The dangerous shape: prefix present, advice suffix absent
            // (truncated/proxy-mangled body). Echoing "everything after
            // the prefix" here would hand back the executed-SQL tail.
            "Code: 427. cannot compile re2: ^(?:x)$, error: bad: while executing 'FUNCTION \
             match(JSONExtractString(__table1.labels, 'job'_String))'",
            // Recognised delimiters, empty core.
            "Code: 427. cannot compile re2: . Look at https://example/ for reference.",
        ] {
            let detail = rejection_detail(message);
            assert_eq!(detail, RE2_REJECT_OPAQUE_DETAIL);
            for leak in MUST_NOT_LEAK {
                assert!(!detail.contains(leak), "{leak:?} leaked into {detail:?}");
            }
            assert!(
                !message.contains(&detail),
                "the opaque detail must not be a slice of the server body"
            );
        }
    }

    /// Every other server code passes through unmapped — including the
    /// neighbouring codes, so the classification cannot widen by accident.
    ///
    /// Issue #398 removed 241 from this list: it is now the PromQL read
    /// memory ceiling's breach code and is asserted by
    /// `map_metrics_read_error_maps_241_to_the_promql_read_memory_reason`.
    /// 240 and 242 stay here, so the new arm cannot widen either.
    #[test]
    fn other_server_codes_pass_through_as_clickhouse_errors() {
        for code in [0, 62, 159, 240, 242, 307, 426, 428] {
            let mapped = map_metrics_read_error(
                ChError::Server {
                    code,
                    message: "cannot compile re2: x, error: y. Look at z".to_string(),
                },
                TEST_READ_MEM,
            );
            match mapped {
                ReadError::Clickhouse(ChError::Server { code: got, .. }) => assert_eq!(got, code),
                other => panic!("code {code} must pass through, got {other:?}"),
            }
        }
    }

    /// Issue #398 AC M1: the PromQL surface's half of the memory-ceiling
    /// classification. `map_metrics_read_error` is the metrics path's ONE
    /// classification point (issue #280's seal), so this arm reaches every
    /// metrics dispatch — request path and both `ChError` seams.
    #[test]
    fn map_metrics_read_error_maps_241_to_the_promql_read_memory_reason() {
        let mapped = map_metrics_read_error(
            ChError::Server {
                code: 241,
                message: "Memory limit (for query) exceeded: would use 9.51 MiB".to_string(),
            },
            TEST_READ_MEM,
        );
        match mapped {
            ReadError::QueryTooBroad(TooBroadReason::PromqlReadMemory { budget_bytes }) => {
                assert_eq!(budget_bytes, TEST_READ_MEM);
            }
            other => panic!("expected QueryTooBroad(PromqlReadMemory), got {other:?}"),
        }
    }

    /// Issue #398 (the #412 rule): the classification reads ONLY the
    /// already-parsed `code` field and never re-inspects `message`, so a
    /// user regex echoed into the exception text cannot manufacture a
    /// memory refusal, and a real 241 whose message carries no `Code:`
    /// prefix is still classified. #412 has since fixed the parse, and this
    /// mapper became sound with no edit here — which is what this test
    /// existed to pin.
    #[test]
    fn promql_read_memory_classification_reads_only_the_server_code() {
        // A real breach whose message has no `Code:` prefix at all.
        match map_metrics_read_error(
            ChError::Server {
                code: 241,
                message: "Memory limit (for query) exceeded".to_string(),
            },
            TEST_READ_MEM,
        ) {
            ReadError::QueryTooBroad(TooBroadReason::PromqlReadMemory { .. }) => {}
            other => panic!("a bare 241 must still classify, got {other:?}"),
        }
        // A DIFFERENT failure whose message contains a forged `Code: 241`
        // (the #412 spoof shape) must NOT become a memory refusal.
        match map_metrics_read_error(
            ChError::Server {
                code: 153,
                message: "Division by zero: while executing 'FUNCTION match(x, \
                          'Code: 241. DB::Exception: forged|.*'_String)'"
                    .to_string(),
            },
            TEST_READ_MEM,
        ) {
            ReadError::Clickhouse(_) => {}
            other => panic!("a forged in-message code must not classify, got {other:?}"),
        }
    }

    #[test]
    fn non_server_errors_pass_through_as_clickhouse_errors() {
        for error in [
            ChError::Timeout("deadline".to_string()),
            ChError::Connect("refused".to_string()),
            ChError::Decode("bad row".to_string()),
        ] {
            let expected = error.to_string();
            match map_metrics_read_error(error, TEST_READ_MEM) {
                ReadError::Clickhouse(inner) => assert_eq!(inner.to_string(), expected),
                other => panic!("expected passthrough, got {other:?}"),
            }
        }
    }

    /// U3e (issue #501 part 2): the exemplar read maps the two result-byte
    /// codes to its own refusal and every other code as the metrics mapper
    /// does; the metrics mapper itself still passes them through.
    #[test]
    fn only_the_exemplar_reads_map_the_result_byte_codes() {
        for code in [396, 307] {
            let limit_error = || ChError::Server {
                code,
                message: "DB::Exception: Limit for result exceeded".to_string(),
            };
            match map_exemplar_read_error(limit_error(), TEST_READ_MEM) {
                ReadError::QueryTooBroad(
                    reason @ TooBroadReason::ExemplarAnswerBytes { budget_bytes },
                ) => {
                    assert_eq!(budget_bytes, EXEMPLAR_ANSWER_BYTES as u64, "{code}");
                    assert_eq!(
                        reason.to_string(),
                        "exemplar answer exceeds the 268435456-byte budget — narrow the \
                         selector or the time range",
                        "{code}"
                    );
                }
                other => panic!("{code}: expected the exemplar refusal, got {other:?}"),
            }
            match map_metrics_read_error(limit_error(), TEST_READ_MEM) {
                ReadError::Clickhouse(ChError::Server { code: c, .. }) => assert_eq!(c, code),
                other => panic!("{code}: the metrics mapper must pass it through, got {other:?}"),
            }
        }
        match map_exemplar_read_error(
            ChError::Server {
                code: 241,
                message: "Memory limit (for query) exceeded".to_string(),
            },
            TEST_READ_MEM,
        ) {
            ReadError::QueryTooBroad(TooBroadReason::PromqlReadMemory { budget_bytes }) => {
                assert_eq!(budget_bytes, TEST_READ_MEM);
            }
            other => panic!("241 must stay the memory refusal, got {other:?}"),
        }
    }

    /// Issue #501 part 2, r8 §3.3: A's drain keeps counting past a byte
    /// overflow. At a budget of 250 and 100 a row, the third row does not
    /// fit: with a sentinel of 5, five rows still reach the sentinel and
    /// nothing stays charged; four rows end short of it and are the byte
    /// refusal, with nothing charged either. Reaching the sentinel with
    /// every row kept leaves nothing charged as well.
    #[tokio::test]
    async fn the_drain_counts_on_past_a_byte_overflow_to_its_sentinel() {
        let rows = |n: u32| futures::stream::iter((0..n).map(Ok::<u32, ChError>));
        let mut budget = AnswerBudget::new(250);
        match drain_charged_bytes(rows(5), &mut budget, |_| 100, |r| r, Some(5), TEST_READ_MEM)
            .await
        {
            Ok(Drained::Sentinel) => {}
            other => panic!("expected the sentinel, got {other:?}"),
        }
        assert!(
            budget.charge(250).is_ok(),
            "the sentinel leaves nothing charged"
        );
        let mut budget = AnswerBudget::new(250);
        match drain_charged_bytes(rows(4), &mut budget, |_| 100, |r| r, Some(5), TEST_READ_MEM)
            .await
        {
            Err(ReadError::QueryTooBroad(TooBroadReason::ExemplarAnswerBytes { budget_bytes })) => {
                assert_eq!(budget_bytes, 250)
            }
            other => panic!("expected the byte refusal, got {other:?}"),
        }
        assert!(
            budget.charge(250).is_ok(),
            "the refusal leaves nothing charged"
        );
        // Reaching the sentinel with every row kept releases them too.
        let mut budget = AnswerBudget::new(1_000);
        match drain_charged_bytes(rows(5), &mut budget, |_| 100, |r| r, Some(5), TEST_READ_MEM)
            .await
        {
            Ok(Drained::Sentinel) => {}
            other => panic!("expected the sentinel, got {other:?}"),
        }
        assert!(budget.charge(1_000).is_ok(), "the kept rows were released");
        let mut budget = AnswerBudget::new(250);
        match drain_charged_bytes(rows(2), &mut budget, |_| 100, |r| r, Some(5), TEST_READ_MEM)
            .await
        {
            Ok(Drained::Rows(kept)) => assert_eq!(kept, vec![0, 1]),
            other => panic!("expected both rows, got {other:?}"),
        }
    }

    /// Issue #501 part 2 (code review r1): A's rows accepted and then a
    /// node's code 158 — the error reaches the engine, which runs T next on
    /// the same budget, so everything the drain charged must be given back
    /// first.
    #[tokio::test]
    async fn a_stream_error_after_accepted_rows_releases_their_charge() {
        let mut items: Vec<Result<u32, ChError>> = (0..3u32).map(Ok).collect();
        items.push(Err(ChError::Server {
            code: 158,
            message: "DB::Exception: Limit for rows to GROUP BY exceeded".to_string(),
        }));
        let mut budget = AnswerBudget::new(1_000);
        match drain_charged_bytes(
            futures::stream::iter(items),
            &mut budget,
            |_| 300,
            |r| r,
            Some(100_001),
            TEST_READ_MEM,
        )
        .await
        {
            Err(ReadError::Clickhouse(ChError::Server { code: 158, .. })) => {}
            other => panic!("expected code 158, got {other:?}"),
        }
        assert!(
            budget.charge(1_000).is_ok(),
            "the three accepted rows' 900 bytes were not given back before T"
        );
    }

    /// **U8 (issue #18 part 2c r20): only a statement that reads one table
    /// per access carries the lag guard.** Each case through the
    /// classifier and the one function that makes what is sent: a recognised
    /// statement keeps the three settings, every other one is sent with
    /// none of them, as before this part.
    #[tokio::test]
    async fn only_a_one_table_statement_carries_the_lag_guard() {
        use crate::metrics::exec::{ReadSettings, ReadShape};
        use crate::metrics::grouped::{Grid, GroupedOp, ScalarSteps};
        use pulsus_model::{Fingerprint, Tenant};
        const KEYS: [(&str, &str); 3] = [
            ("max_replica_delay_for_distributed_queries", "30"),
            ("fallback_to_stale_replicas_for_distributed_queries", "1"),
            ("prefer_localhost_replica", "1"),
        ];
        // (f): the grouped instant statement as the code renders it, with
        // `the_max_template_renders_this_statement`'s arguments.
        let grouped = crate::metrics::render::grouped::grouped_fetch(
            &Tenant::from_header(None, false).expect("the empty tenant"),
            "metric_samples_dist",
            "metric_hist_samples_dist",
            &[
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
                Fingerprint::from_raw(990).sql_literal(),
            ],
            &[0, 1, 0],
            Grid {
                start_ms: 1_782_907_200_000,
                step_ms: 15_000,
                points: 241,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            1_782_906_900_000,
            1_782_910_800_000,
            GroupedOp::Max,
            &ScalarSteps::NONE,
            crate::metrics::render::grouped::RunShape::PerPoint,
        );
        assert!(grouped.contains("fingerprint IN (fps)"), "{grouped}");
        let cases: [(&str, &str, bool); 11] = [
            (
                "a",
                "SELECT fingerprint, unix_milli, value FROM metric_samples_dist \
                 WHERE fingerprint IN ('1', '2')",
                true,
            ),
            (
                "b",
                "SELECT fingerprint, unix_milli, value FROM metric_samples_dist \
                 WHERE fingerprint IN (SELECT fingerprint FROM metric_series_dist WHERE metric_name = 'm')",
                false,
            ),
            (
                "c",
                "SELECT value FROM metric_label_index_dist \
                 WHERE key = 'k' AND value IN (SELECT value FROM metric_label_values WHERE key = 'k')",
                false,
            ),
            (
                "d",
                "SELECT metric_name FROM metric_metadata_dist \
                 WHERE metric_name GLOBAL IN (SELECT DISTINCT metric_name FROM metric_series_dist WHERE org_id = '')",
                false,
            ),
            (
                "e",
                "SELECT fingerprint, unix_milli, value FROM metric_samples_dist \
                 WHERE fingerprint IN (SELECT toUInt128(arrayJoin(splitByChar(',', '1,2'))))",
                true,
            ),
            ("f", grouped.as_str(), true),
            (
                "g",
                "SELECT fingerprint FROM metric_samples_dist WHERE fingerprint IN (SELECT fingerprint",
                false,
            ),
            (
                "h",
                "SELECT fingerprint FROM metric_samples_dist WHERE fingerprint IN metric_series_dist",
                false,
            ),
            // Issue #989 step 9c: an `IN` inside another ends before the
            // outer one does; a `FROM` after both have ended is in neither;
            // a `)` that closes nothing.
            (
                "i",
                "SELECT value FROM metric_samples_dist \
                 WHERE fingerprint IN (SELECT if(type IN ('1'), fingerprint, 0) FROM metric_series_dist)",
                false,
            ),
            (
                "j",
                "SELECT fingerprint IN ('1', '2') FROM metric_samples_dist",
                true,
            ),
            (
                "k",
                "SELECT value) FROM metric_samples_dist WHERE fingerprint IN ('1', '2')",
                false,
            ),
        ];
        let engine = crate::metrics::exec::read_settings_tests::engine(true)
            .await
            .with_query_log_comment("c");
        for (case, sql, one_table) in cases {
            assert_eq!(
                one_table_per_access(sql, &[]),
                one_table,
                "({case}) the classifier"
            );
            let sent = engine.sent_settings(ReadSettings::of(ReadShape::Samples, sql, &[]));
            assert_eq!(sent.get("log_comment"), Some("c"), "({case})");
            for (key, value) in KEYS {
                let want = if one_table { Some(value) } else { None };
                assert_eq!(sent.get(key), want, "({case}) {key}");
            }
        }
    }

    /// **U9c-3** (issue #989 step 9c): a statement's text is judged as it is
    /// written, and is sent with each `?` doubled: the two are judged alike,
    /// over every statement C1 and P4a record and over texts whose `?` stand
    /// beside what the judge reads.
    #[test]
    fn u9c_3_a_text_is_judged_as_its_sent_text() {
        use crate::logql::exec::escape_query_placeholders;
        let c1 = include_str!("../../tests/golden/promql_compiler/c1.txt");
        // Each statement ends in `-- end`, and starts after its case's count
        // of statements or the one before it.
        let mut texts: Vec<&str> = Vec::new();
        let mut from = 0;
        for (at, _) in c1.match_indices("\n-- end\n") {
            let sql = &c1[from..at];
            let head = sql.rfind("-- statements ");
            let head = head.map_or(0, |h| h + sql[h..].find('\n').expect("a line") + 1);
            texts.push(&sql[head..]);
            from = at + "\n-- end\n".len();
        }
        for sql in &texts {
            assert!(
                ["SELECT", "WITH", "("].iter().any(|s| sql.starts_with(s)) && !sql.contains("\n--"),
                "U9c-3: not a statement: {sql}"
            );
        }
        let recorded = texts.len();
        texts.extend([
            "SELECT a FROM t WHERE m(b, '^(?:x|y)$') AND f IN ('1')",
            "SELECT a FROM t WHERE f IN (SELECT f FROM u WHERE m(b, '^(?:x)$'))",
            r"SELECT a FROM t WHERE b = '\\?' AND f IN (SELECT f FROM u)",
            r"SELECT a FROM t WHERE b = '\'?' AND f IN ('1')",
            "SELECT a FROM t WHERE b = '''?' AND f IN ('?', '??')",
            "SELECT a FROM t WHERE f IN ?",
            "SELECT a FROM t WHERE f IN ? (SELECT 1)",
            "SELECT a FROM t WHERE f IN (SELECT 1 FROM ids_lhs?)",
            "SELECT a FROM t WHERE `?` IN (? FROM u)",
        ]);
        let mut guarded = [0, 0];
        let mut marked = 0;
        for sql in texts {
            let sent = escape_query_placeholders(sql);
            for supplied in [&[][..], &[Some("ids_lhs"), None]] {
                let written = one_table_per_access(sql, supplied);
                assert_eq!(
                    written,
                    one_table_per_access(&sent, supplied),
                    "U9c-3: {sql}"
                );
                guarded[usize::from(written)] += 1;
            }
            marked += usize::from(sent != sql);
        }
        assert!(
            recorded > 20 && marked > 8 && guarded.iter().all(|n| *n > 8),
            "U9c-3: {recorded} recorded, {marked} with a `?`, {guarded:?}"
        );
    }

    /// **U3 (issue #904 part 4): a merged read keeps the lag guard.** Its
    /// series filter is `has(ids{w}, fingerprint)`, which reads one table
    /// per access, so [`one_table_per_access`] keeps the guard settings on.
    #[test]
    fn a_merged_read_keeps_the_lag_guard() {
        use super::super::render::sample::{PairedPart, paired_fetch_merged};
        let fp = |v: u128| pulsus_model::Fingerprint::from_raw(v).sql_literal();
        let (first, second, third) = ([fp(101), fp(205)], [fp(205), fp(990)], [fp(101)]);
        let part = |fps, upper_incl_ms| PairedPart {
            fps,
            lower_excl_ms: 1000,
            upper_incl_ms,
        };
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        let sql = paired_fetch_merged(
            &tenant,
            "metric_samples",
            "metric_hist_samples",
            &[
                part(&first, 301000),
                part(&second, 301000),
                part(&third, 601000),
            ],
        );
        assert!(
            sql.contains("FROM metric_samples") && sql.contains("FROM metric_hist_samples AS hs"),
            "the merged read reads both tables:\n{sql}"
        );
        assert!(one_table_per_access(&sql, &[]), "{sql}");
    }

    /// **T-P3b-6** (plan-P3b §2.5): a `FROM` reading a table sent with the
    /// request is no table access, so the lag guard stays on a table
    /// statement; a name not supplied, or a side read by a metric lookup,
    /// is one.
    #[test]
    fn t_p3b_6_a_supplied_table_is_no_table_access() {
        let table = include_str!("../../tests/golden/promql_compiler/p3b_12j_table.txt");
        let supplied = [Some("ids_lhs"), Some("ids_rhs")];
        let lookup = table.replacen(
            "(SELECT fp FROM ids_rhs)",
            "(SELECT fingerprint FROM metric_series_dist WHERE org_id = 't2' AND metric_name = 'n_total')",
            1,
        );
        assert_ne!(lookup, table, "the lookup replaced one table read");
        let mut failures = Vec::new();
        for (what, sql, names, want) in [
            ("tables supplied", table, &supplied[..], true),
            ("no table supplied", table, &[][..], false),
            ("one side a lookup", lookup.as_str(), &supplied[..], false),
        ] {
            if one_table_per_access(sql, names) != want {
                failures.push(format!("{what}: want {want}"));
            }
        }
        assert!(failures.is_empty(), "T-P3b-6:\n{}", failures.join("\n"));
    }

    /// **T-P3b-6** (plan-P3b §2.4–§2.5): 12j's explain-only statement at
    /// its node's length is sent with the default cap's parameters, lag
    /// settings included, then the four table pairs.
    #[tokio::test]
    async fn t_p3b_6_a_table_statement_keeps_its_settings() {
        use crate::metrics::exec::statement_tests::p3b_join_explain_only as run;
        let at_default = run(None).await;
        let node = at_default
            .explain
            .stages
            .iter()
            .find(|s| s.name == "pushed_aggregate" && !s.sql.starts_with("declined"))
            .unwrap_or_else(|| panic!("no pushed node: {:#?}", at_default.explain.stages));
        let len = node.sql.replace('?', "??").len() as u64;
        assert_eq!(
            at_default.statements.len(),
            1,
            "{:#?}",
            at_default.statements
        );
        let at_len = run(Some(len)).await;
        assert_eq!(at_len.statements.len(), 1, "{:#?}", at_len.statements);
        let (base, sent) = (&at_default.statements[0], &at_len.statements[0]);
        assert!(
            sent.sql.contains("IN (SELECT fp FROM ids_lhs)"),
            "{}",
            sent.sql
        );
        let mut want: Vec<(String, String)> = base.params.clone();
        let mut got: Vec<(String, String)> = sent.params.clone();
        let tables: Vec<(String, String)> = got.split_off(got.len().min(base.params.len()));
        want.sort();
        got.sort();
        let mut failures = Vec::new();
        if got != want {
            failures.push(format!("params: {got:?}, want {want:?}"));
        }
        for key in [
            "max_replica_delay_for_distributed_queries",
            "fallback_to_stale_replicas_for_distributed_queries",
            "prefer_localhost_replica",
        ] {
            if !got.iter().any(|(k, _)| k == key) {
                failures.push(format!("the lag setting {key} is missing"));
            }
        }
        let names: Vec<&str> = tables.iter().map(|(k, _)| k.as_str()).collect();
        if names
            != [
                "ids_lhs_structure",
                "ids_lhs_format",
                "ids_rhs_structure",
                "ids_rhs_format",
            ]
        {
            failures.push(format!("the table pairs: {tables:?}"));
        }
        assert!(failures.is_empty(), "T-P3b-6:\n{}", failures.join("\n"));
    }
}
