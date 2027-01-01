//! **LEAF MODULE — the only place LogQL can render a ClickHouse `match(…)`
//! predicate, a ClickHouse string literal for a `logql::sql` builder, or a
//! month partition literal** (issue #286).
//!
//! # The guarantee
//!
//! > For any [`CheckedFragment`] value, every `match(<column>, <literal>)`
//! > occurrence in its text was rendered inside `logql::predicate`, from a
//! > literal produced by [`super::escape::ch_regex_anchored_checked`] or
//! > [`super::escape::ch_regex_unanchored_checked`] — i.e. the pattern was
//! > compiled, in the exact form emitted (modulo #331's proven
//! > compilability- and semantics-preserving transform,
//! > `escape.rs:146-158`), before the fragment existed — or from
//! > [`UUID_RE`], a module constant no caller can influence.
//!
//! That is the whole claim. It is deliberately narrower than "this fragment
//! is safe":
//!
//! - it says **nothing** about injection — that is `ch_string`'s property,
//!   separately gated by `tests/injection.rs`;
//! - it says **nothing** about the fragment being well-formed SQL or
//!   semantically right;
//! - it says **nothing** about values that never become a
//!   [`CheckedFragment`] (table names — see "Residual: table names" below);
//! - it is a property of the **value**, not of the query: a fragment minted
//!   for one request and cached could be reused for another. Nothing in
//!   scope does that.
//!
//! The consequence the guarantee buys is exactly #240's: an uncompilable
//! user regex is a `400` at plan time, never a ClickHouse `500` mid-query
//! (`escape.rs:150-155`).
//!
//! [`CheckedLiteral`] carries a second, deliberately different property:
//!
//! > Every value that reaches a `services` or `key_literal` parameter of
//! > `logql::sql` was produced by [`super::escape::ch_string`]. This is
//! > enforced by rustc — the field carries no visibility modifier, the leaf
//! > is the only module that can build one, and the single mint *is* the
//! > escaper — not observed by searching for producers.
//!
//! A **literal is a value**, a **fragment is a boolean expression**; they
//! are not interchangeable and the type system says so. The `CheckedLiteral`
//! property likewise says nothing about the value being safe, well-formed or
//! sensible in the position it lands in — only where the text came from.
//! (Issue #286 plan v4 §D6 **withdrew**, rather than narrowed, the earlier
//! producer-table argument for these two parameters: its subject was a set
//! and its evidence a subset.)
//!
//! [`MonthLiteral`] carries the strongest of the three, and by the cheapest
//! mechanism: [`month_literal`] takes **integers**, so there is no path from
//! a `String` to a `MonthLiteral` at all.
//!
//! # Why a leaf module
//!
//! **Private is a scope, not a restriction, and the scope must be a leaf.**
//! A private item is visible throughout the defining module's subtree, so a
//! private constructor in a parent module is reachable from every
//! descendant. This file is therefore flat — it declares no `mod` item other
//! than its trailing `#[cfg(test)] mod tests` — and each newtype's `sql`
//! field carries **no visibility modifier at all**. That is the
//! `metrics/render/series_where.rs` posture (`series_where.rs:19-31`) and its
//! reason.
//!
//! Because every mint here validates (a mint that emits `match(` takes its
//! pattern only through the `_checked` escapers; the one constant-pattern
//! mint takes no argument, and [`month_literal`] takes no string), this
//! design needs **no `_for_test` escape hatch** — unlike `series_where.rs`,
//! whose `anchored_re2_literal_for_test` is its one documented unsealed
//! crossing (`series_where.rs:116-122`).
//!
//! # What rustc enforces — and what it does not
//!
//! Measured by compiling each bypass spelling from another module in turn
//! (issue #286; the transcript is on the issue):
//!
//! | attempted spelling | rustc |
//! |---|---|
//! | `CheckedFragment { sql: … }` (struct literal, another module) | `E0451` field `sql` of struct `CheckedFragment` is private |
//! | `CheckedLiteral { sql: … }` (struct literal, another module) | `E0451` field `sql` of struct `CheckedLiteral` is private |
//! | `MonthLiteral { sql: … }` (struct literal, another module) | `E0451` field `sql` of struct `MonthLiteral` is private |
//! | `f.sql` (field access, another module) | `E0616` field `sql` of struct `CheckedLiteral` is private |
//! | a bare `String` passed to a retyped `logql::sql` parameter | `E0308` mismatched types: expected `CheckedFragment`, found `String` |
//! | `MetricSource { table: …, shape: … }` (another module) | `E0451` field `table` of struct `MetricSource` is private |
//! | `MetricSource { table: …, bucket_col: …, agg_expr: … }` — the pre-#286 bypass | `E0560` struct `MetricSource<'_>` has no field named `bucket_col` (and `agg_expr`); rustc aborts on these BEFORE the privacy check on `table`, so the code here is **not** `E0451` |
//!
//! ## What a `compile_fail` fence does and does not establish
//!
//! **It does not check its error code** (measured on this toolchain, issue
//! #286): rustdoc requires the snippet to fail, but `compile_fail,E0999` — a
//! code that does not exist — passes. Every code above and on the doctests
//! below is documentation of a measurement, not a gate.
//!
//! **So a fence is only worth what its REMOVAL TEST is worth**, and the
//! removal test is the one this issue's review round 1 caught being skipped:
//! `CheckedFragment`'s only fence used to call `sql::stage3` with a bare
//! `String`, which fails on the parameter TYPE and stays red with the seal
//! deleted. It was a real check of a real property — but not of the seal,
//! which is this module's entire mechanism. Every fence here now names ONE
//! property and has been watched go green when exactly that property is
//! removed:
//!
//! | fence | property it gates | removal that turns it GREEN — every row RUN, not reasoned |
//! |---|---|---|
//! | [`CheckedFragment`] #1 | the seal on `CheckedFragment::sql` | `pub sql: String` |
//! | [`CheckedFragment`] #2 | the builder parameter's TYPE | **none in isolation** — see below |
//! | [`CheckedLiteral`] | the seal on `CheckedLiteral::sql` | `pub sql: String` |
//! | [`MonthLiteral`] | the seal on `MonthLiteral::sql` | `pub sql: String` |
//! | [`super::sql::MetricSource::new`] #1 | the pre-#286 three-string `MetricSource` is gone | restoring that WHOLE struct shape — see below |
//! | [`super::sql::MetricSource::new`] #2 | the privacy of `MetricSource`'s fields | `pub table` + `pub shape` |
//!
//! Two rows are honest about being **over-determined**, because measuring
//! them is how that was discovered rather than assumed:
//!
//! - [`CheckedFragment`] #2 fails on the parameter type and would keep
//!   failing with the seal deleted. It is entailed by #1 — no seal, no
//!   distinct type, no `E0308` — so it documents the user-visible
//!   consequence and #1 is the gate. This is the exact shape review round 1
//!   caught: a fence whose failure had nothing to do with the property it
//!   was cited for.
//! - [`super::sql::MetricSource::new`] #1 does **not** go green when just
//!   `bucket_col`/`agg_expr` are re-added as `pub` fields (measured: it then
//!   fails on the missing/private `shape` instead). Only restoring the
//!   entire pre-#286 `{ pub table, pub bucket_col, pub agg_expr }` shape
//!   turns it green, so that — and not "either field" — is what it gates.
//!
//! Each failing fence is also paired with a **compiling twin** on the same
//! skeleton, differing only in the line that exercises the property, so a
//! typo cannot make the pair pass for the wrong reason.
//!
//! **What the mechanism does NOT close** — stated plainly, because "the
//! compiler closes this" is always true of a narrower set than it sounds:
//!
//! 1. **Adding a mint inside this file.** The file is the trust base; rustc
//!    cannot police additions to it. `tests/logqltest_provenance.rs`' check H
//!    converts that into a failing test — a review event, not a compile
//!    error.
//! 2. **A macro invoked inside this file expanding to a mint.**
//!    **Residual 1 — a sibling macro invoked here.** The census bans
//!    `macro_rules!` and `include!` *declared in this file*. It does **not**
//!    cover `foo!()`, an invocation of a macro defined elsewhere that
//!    expands to a mint inside this module: Rust's privacy is per-module and
//!    a macro invoked here expands here, so the expansion reaches the
//!    private field. **Compiled and confirmed** (issue #286 plan review
//!    round 2). This is a known limit of a text census, not an oversight,
//!    and it is the same residual `metrics/render/series_where.rs:34-42` records
//!    from #315's round 9.
//! 3. **`unsafe`.** `std::mem::transmute::<String, CheckedFragment>(s)`
//!    compiles anywhere in the crate. A workspace `forbid(unsafe_code)` is
//!    unavailable for the reasons recorded at `series_where.rs:103-114`
//!    (allocation-ceiling suites install `GlobalAlloc`; `pulsus-config` test
//!    support mutates the environment).
//! 4. **The unwrap points.** There is one per type: `as_sql(&self) -> &str`.
//!    They are read-only and confer no minting power, but their text can be
//!    spliced into a hand-built `String` and passed through any `logql::sql`
//!    parameter still typed `&str`. **After this change that set is,
//!    exhaustively:** the table names — `streams_idx_table`,
//!    `streams_table`, `samples_table`, `rollup_table`, `patterns_table`,
//!    `MetricSource::table`. `services`/`key_literal` (now
//!    [`CheckedLiteral`]), `months` (now [`MonthLiteral`]) and
//!    `MetricSource::{bucket_col, agg_expr}` (now
//!    [`super::sql::MetricShape`]) **were** on this list and have left it. A
//!    type-enforced dataflow property is closed at the type boundary and
//!    open wherever it is unwrapped, and this is the list.
//! 5. **Any SQL path that does not go through `logql::sql`.** `traces/` and
//!    `metrics/` build and issue their own statements; a future module that
//!    formats a whole `SELECT` itself is outside this type's reach entirely.
//!    Check G's inventory is the only instrument that spans them, and an
//!    inventory is a drift detector, not a proof.
//!
//! Two further limits of check H's census, recorded beside its domain: a
//! mint whose signature spells none of the three newtype names and no `Self`
//! still fails the **table** (the entry is new) but not the count, so only
//! the table half is load-bearing for that shape; and the scanner is
//! line/brace-oriented rather than a Rust parser, so a signature it
//! mis-joins produces a mismatch — a loud failure, never a silent pass.
//!
//! # Who can reach this module at all
//!
//! Established by `cargo metadata --no-deps`' kind-tagged reverse lookup
//! (issue #286 plan v6 §D14), not by reading manifests by eye: the complete
//! set of packages that can name `pulsus_read::logql::sql` is **`pulsus-read`,
//! `pulsus-server`, `xtask`, `pulsus-e2e`**. `pulsus-e2e` reaches it through
//! a **`[dev-dependencies]`** entry, so only its *test* targets can — a
//! `cargo check` without `--all-targets` prints zero for it and means
//! nothing.
//!
//! # The sibling languages — measured, with no mechanism behind it
//!
//! TraceQL's production `match(` renderings all route through
//! `anchored_regex_sql` → `ch_regex_anchored_checked`
//! (`traces/sql_text.rs`'s `anchored_regex_sql`); PromQL's sit inside #315's
//! sealed leaf (`metrics/render/series_where.rs:382-404`). That is a **measurement
//! taken today, with no mechanism keeping it true** — `ch_string` is `pub`,
//! so either file could acquire the same unanchored bypass this issue exists
//! to close for LogQL. Check G's inventory detects the drift for spellings
//! it can see; that is the whole of the claim, and the inventory is
//! explicitly **not** a gate.
//!
//! # Residual: table names
//!
//! `logql::sql`'s six table-name parameters (`streams_idx_table`,
//! `streams_table`, `samples_table`, `rollup_table`, `patterns_table`,
//! [`super::sql::MetricSource`]'s `table`) stay `&str`. **No enforced
//! property covers them.** Their production producers are `PlanCtx`/config
//! fields (`params.rs:61-81`) — which is *an observation of the same kind
//! issue #286's review round 2 refused for `services`*, and it is recorded
//! here as an observation, not as a ground.
//!
//! Both mechanisms that would produce an enforced property were measured and
//! declined (ruling v6), and are recorded so the next reader does not
//! re-derive them:
//!
//! - [`super::escape::ch_ident`] — backtick-quoting **changes the emitted
//!   bytes** (`FROM log_samples` becomes ``FROM `log_samples` ``), so it
//!   breaks every SQL snapshot, `explain_indexes.rs`' `index_usage`
//!   expectations and `query_log_gates.rs`' granule expectations. A wire
//!   change bought to gain a type-system property is the wrong direction.
//! - Sealing `PlanCtx`'s `pub` fields so a `TableRef` could only be minted
//!   from its accessors — genuinely the right long-term shape, and a
//!   separate change with its own census.
//!
//! A `table_ref(&str)` newtype was compiled and rejected: it accepts any
//! `&str` and therefore **enforces nothing**. It is a label, not a property,
//! and a `Checked`-shaped name on an unchecked value is worse than an honest
//! `&str`, because the next reader would trust it.

use pulsus_logql::{CompareOp, LineFilter, LineFilterOp, LineMatch, MatchOp, ParserStage};
use pulsus_model::FpLiteral;

use super::escape::ch_like_contains;
use super::escape::ch_regex_capture_checked;
use super::escape::{ch_regex_anchored_checked, ch_regex_unanchored_checked, ch_string};
use super::ip::IpMatcher;
use super::pipeline::{JsonPathSeg, PipelineError};

/// The four textual forms Go's `uuid.Parse` accepts (issue #170,
/// `/detected_labels`' ID-likeness reference, grafana/loki:3.4.2
/// `containsAllIDTypes`): plain hyphenated 8-4-4-4-12 (optionally
/// `urn:uuid:`-prefixed), `{hyphenated}` (both braces required), and bare
/// 32-hex. Case-insensitive (`(?i)`), fully anchored — rendered through
/// [`super::escape::ch_string`] into [`non_id_values_expr`]'s `match(val,
/// ...)` predicate, the single implementation (SQL only, no Rust twin to
/// drift). A module constant: no caller can influence it, which is why
/// [`non_id_values_expr`] takes no argument.
const UUID_RE: &str = r"(?i)^(?:(?:urn:uuid:)?[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|\{[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\}|[0-9a-f]{32})$";

/// A ClickHouse SQL boolean fragment (or aggregate expression) rendered from
/// user-supplied values through the validated escapers. See the module doc
/// for the guarantee this carries and the five things it does not close.
///
/// # THE SEAL — this fence is the gate, and it is sensitive to the seal
///
/// The bypass this type exists to make impossible: an unvalidated,
/// uncompilable pattern wrapped **by a struct literal**. Deleting the seal —
/// putting `pub` on the `sql` field below — makes this snippet compile and
/// this doctest FAIL, which is the only reason to believe it tests anything
/// (measured, issue #286 review round 1; the annotated error code pins
/// nothing, see the module doc).
///
/// ```compile_fail,E0451
/// use pulsus_read::logql::{escape, predicate};
///
/// let sql = format!("match(body, {})", escape::ch_string("("));
/// let forged = predicate::CheckedFragment { sql };
/// assert!(forged.as_sql().starts_with("match(body, "));
/// ```
///
/// The compiling twin shares that skeleton — same imports, same
/// `format!`-built `sql`, same read-back assertion — and differs in the one
/// line that matters: the value comes from the sanctioned mint instead of
/// from a struct literal. So a typo that made the snippet above fail for
/// some unrelated reason breaks this one.
///
/// ```
/// use pulsus_logql::{CompareOp, LineFilter, LineFilterOp, LineMatch, MatchOp, ParserStage};
/// use pulsus_read::logql::{escape, predicate};
///
/// let sql = format!("match(body, {})", escape::ch_string("boom"));
/// let forged = predicate::line_filter(&LineFilter {
///     op: LineFilterOp::Regex,
///     head: LineMatch::Text("boom".into()),
///     or_matches: Vec::new(),
/// })
/// .expect("`boom` compiles");
/// assert!(forged.as_sql().contains(&sql));
/// ```
///
/// # The consequence at the builder — an illustration, not the gate
///
/// The seal is why a bare `String` cannot reach a `logql::sql` parameter.
/// This fence shows that consequence; it is **entailed by** the fence above
/// rather than independent of it, and on its own it would stay red with the
/// seal removed (it fails on the parameter TYPE — the diagnostic is
/// `expected `CheckedFragment`, found `String``, captured verbatim in the
/// issue's notes). Read it as documentation of the user-visible effect.
///
/// ```compile_fail,E0308
/// use pulsus_read::logql::{escape, params::Direction, sql};
///
/// let bypass = format!("match(body, {})", escape::ch_string("("));
/// let _ = sql::stage3(
///     "log_samples",
///     &[pulsus_read::logql::predicate::literal("checkout")],
///     &[1u64],
///     sql::TimeWindow { start_ns: 0, end_ns: 1 },
///     &[bypass],
///     Direction::Backward,
///     10,
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedFragment {
    /// NO visibility modifier — this is the seal. See the module doc.
    sql: String,
}

impl CheckedFragment {
    /// The rendered text. Read-only; confers no minting power.
    pub fn as_sql(&self) -> &str {
        &self.sql
    }
}

/// A ClickHouse string LITERAL — `'…'`, quotes included — produced by
/// [`super::escape::ch_string`]. Distinct from [`CheckedFragment`]: this is
/// a VALUE that lands in an equality/`IN` position, not a boolean
/// expression.
///
/// # THE SEAL — sensitive to it, and demonstrated
///
/// Putting `pub` on the `sql` field below makes this snippet compile and
/// this doctest FAIL (measured, issue #286 review round 1).
///
/// ```compile_fail,E0451
/// use pulsus_read::logql::predicate;
///
/// let sql = "'x'".to_string();
/// let forged = predicate::CheckedLiteral { sql };
/// assert_eq!(forged.as_sql(), "'x'");
/// ```
///
/// The compiling twin, same skeleton, minted instead of forged:
///
/// ```
/// use pulsus_read::logql::predicate;
///
/// let sql = "'x'".to_string();
/// let forged = predicate::literal("x");
/// assert_eq!(forged.as_sql(), sql);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedLiteral {
    /// NO visibility modifier — the same seal, the same leaf.
    sql: String,
}

impl CheckedLiteral {
    /// The rendered literal, quotes included. Read-only.
    pub fn as_sql(&self) -> &str {
        &self.sql
    }
}

/// A `log_streams_idx` month partition literal — `'YYYY-MM-01'`, quotes
/// included. Its only mint, [`month_literal`], takes **integers**: there is
/// no path from a `String` to a `MonthLiteral`, so "no caller text enters
/// the month predicate" is a property rustc holds up rather than an
/// observation about callers.
///
/// # THE SEAL — sensitive to it, and demonstrated
///
/// Putting `pub` on the `sql` field below makes this snippet compile and
/// this doctest FAIL (measured, issue #286 review round 1).
///
/// ```compile_fail,E0451
/// use pulsus_read::logql::predicate;
///
/// let sql = "'2026-07-01'".to_string();
/// let forged = predicate::MonthLiteral { sql };
/// assert_eq!(forged.as_sql(), "'2026-07-01'");
/// ```
///
/// The compiling twin, same skeleton, minted instead of forged:
///
/// ```
/// use pulsus_read::logql::predicate;
///
/// let sql = "'2026-07-01'".to_string();
/// let forged = predicate::month_literal(2026, 7);
/// assert_eq!(forged.as_sql(), sql);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MonthLiteral {
    /// NO visibility modifier — the same seal, the same leaf.
    sql: String,
}

impl MonthLiteral {
    /// The rendered date literal, quotes included. Read-only.
    pub fn as_sql(&self) -> &str {
        &self.sql
    }
}

/// THE ONLY [`CheckedLiteral`] mint. Escaping IS the constructor: there is
/// no path from a `String` to a `CheckedLiteral` that does not run
/// [`super::escape::ch_string`].
pub fn literal(value: &str) -> CheckedLiteral {
    CheckedLiteral {
        sql: ch_string(value),
    }
}

/// THE ONLY [`MonthLiteral`] mint — `'{year:04}-{month:02}-01'`, the exact
/// rendering [`super::plan::months_overlapping`] has always emitted. Takes
/// integers, so no caller text can enter it.
pub fn month_literal(year: i64, month: u32) -> MonthLiteral {
    MonthLiteral {
        sql: format!("'{year:04}-{month:02}-01'"),
    }
}

/// `(key = 'k'[ AND val = 'v'][ AND match(val, '^(?:p)$')]…)` — one positive
/// `log_streams_idx` OR-branch, conditions in exactly the order
/// [`super::plan::normalize_matchers`] has always built them: the key
/// equality, then the optional value equality, then one anchored regex
/// condition per pattern in order.
pub fn index_positive_branch(
    key: &str,
    eq_value: Option<&str>,
    anchored_regexes: &[String],
) -> Result<CheckedFragment, PipelineError> {
    let mut conds = vec![format!("key = {}", ch_string(key))];
    if let Some(v) = eq_value {
        conds.push(format!("val = {}", ch_string(v)));
    }
    for pat in anchored_regexes {
        conds.push(format!("match(val, {})", ch_regex_anchored_checked(pat)?));
    }
    Ok(CheckedFragment {
        sql: format!("({})", conds.join(" AND ")),
    })
}

/// `(key = 'k' AND val = 'v')` — one `!=` negative branch. Renders no
/// `match(`, and takes no regex, so it is infallible.
pub fn index_neq_branch(key: &str, value: &str) -> CheckedFragment {
    CheckedFragment {
        sql: format!("(key = {} AND val = {})", ch_string(key), ch_string(value)),
    }
}

/// `(key = 'k' AND match(val, '^(?:p)$'))` — one `!~` negative branch.
pub fn index_nre_branch(key: &str, pattern: &str) -> Result<CheckedFragment, PipelineError> {
    Ok(CheckedFragment {
        sql: format!(
            "(key = {} AND match(val, {}))",
            ch_string(key),
            ch_regex_anchored_checked(pattern)?
        ),
    })
}

/// Compiles one pushed-down `LineFilter` stage (`1` or `0` when it cannot
/// exclude a line, issue #624 part 7). Positive ops render one predicate over
/// `body` — `body LIKE '%needle%'` or `match(body, …)` — negative ops `NOT (...)`,
/// which is the exclusion semantic directly because `body` is a non-NULL
/// `String` column and the positive predicate is total over it.
///
/// **No token prefilter is minted, in any form (issue #450).** The old
/// rendering ANDed `hasToken(body, <token>)` onto the exact predicate on
/// the claim that a bloom filter has no false negatives. That is true of
/// a token bloom-filter *skip index* and false of the `hasToken()` *function*,
/// which is an exact whole-token membership test: a needle that is a
/// fragment of a longer token gives `hasToken = 0` while the text is
/// plainly present, so `|=` dropped matching lines, `!=` kept lines it
/// should have excluded, and a needle containing `_` failed the query
/// outright (`BAD_ARGUMENTS`). There is no safe subset for us to write —
/// a token prefilter is equivalence-preserving only when the needle is
/// token-aligned *in the data*, which the query cannot know. The body's two
/// indexes: `idx_body_ngrams`, `ngrambf_v1` on `lowerUTF8(body)`, serves the
/// lowered-literal check a positive filter carries ([`lowered_prefilter`],
/// issue #839), and no exact predicate; `idx_body_words`, `tokenbf_v1` on
/// `upperUTF8(lowerUTF8(body))`, serves a `word(…)` `hasToken` conjunction.
///
/// An `or` group (M8-LQ2 `linefilter.or`) is a disjunction of the same
/// per-alternative predicate: `((a) OR (b) …)` for positive ops,
/// `NOT ((a) OR (b) …)` for negative ops. A
/// single-value filter is left un-wrapped so its pushed-down SQL is
/// byte-identical to the pre-`or` output. An `ip(…)` alternative holds
/// where an address of its range stands in the line ([`address_in_line`]).
/// Only `compare(…)` (issue #873) sends one here: every other caller gates on
/// [`super::plan::is_pushable_line_filter`], which stays in `plan.rs`, and
/// serves the filter client-side.
pub fn line_filter(lf: &LineFilter) -> Result<CheckedFragment, PipelineError> {
    let mut check_budget = LINE_FILTER_CHECK_BUDGET_BYTES;
    line_filter_within(lf, &mut check_budget)
}

/// A comparison of a line's label or field with a number, as SQL writes it.
pub(crate) fn comparison_sql(op: CompareOp) -> &'static str {
    match op {
        CompareOp::Eq => "=",
        CompareOp::Neq => "!=",
        CompareOp::Gt => ">",
        CompareOp::Gte => ">=",
        CompareOp::Lt => "<",
        CompareOp::Lte => "<=",
    }
}

/// `<text> = 'v'`, `<text> != 'v'`, `match(<text>, '^(?:v)$')` or its
/// opposite: a label matcher over `text`, an expression the caller wrote
/// (issue #873). A pattern that does not compile is refused, as in
/// [`index_nre_branch`].
pub(crate) fn label_test(
    text: &str,
    op: MatchOp,
    value: &str,
) -> Result<CheckedFragment, PipelineError> {
    Ok(CheckedFragment {
        sql: match op {
            MatchOp::Eq => format!("{text} = {}", ch_string(value)),
            MatchOp::Neq => format!("{text} != {}", ch_string(value)),
            MatchOp::Re => format!("match({text}, {})", ch_regex_anchored_checked(value)?),
            MatchOp::Nre => format!("NOT match({text}, {})", ch_regex_anchored_checked(value)?),
        },
    })
}

/// Whether `text`, an expression the caller wrote, is an address in the
/// matcher's range (issue #873). A text that is no address of the range's
/// family is not, and is never read as one.
pub(crate) fn address_test(text: &str, matcher: &IpMatcher) -> CheckedFragment {
    let (family, start, end) = matcher.family_and_ends();
    CheckedFragment {
        sql: format!(
            "(isIPv{family}String({text}) AND toIPv{family}OrDefault({text}) \
             BETWEEN toIPv{family}('{start}') AND toIPv{family}('{end}'))"
        ),
    }
}

/// Whether an address of the matcher's range stands anywhere in the line, as
/// [`super::ip::line_has_ip_in`] looks for one.
fn address_in_line(matcher: &IpMatcher) -> String {
    format!(
        "arrayExists(found -> {}, extractAll(body, {}))",
        address_test("found", matcher).as_sql(),
        ch_string(matcher.candidates())
    )
}

/// The bytes of lowered-literal check text one query's line filters may
/// carry, together (issue #839 addendum F3). A filter whose checks do not
/// fit what is left is rendered with none.
pub const LINE_FILTER_CHECK_BUDGET_BYTES: usize = 65_536;

/// [`line_filter`], drawing its checks from `check_budget`, which the
/// query's other filters share.
pub(crate) fn line_filter_within(
    lf: &LineFilter,
    check_budget: &mut usize,
) -> Result<CheckedFragment, PipelineError> {
    if let Some(classified) = classified_line_filter(lf, check_budget)? {
        return Ok(classified);
    }
    let positive = matches!(lf.op, LineFilterOp::Contains | LineFilterOp::Regex);
    let checks = if positive {
        alternative_checks(lf, check_budget)
    } else {
        vec![None; lf.alternatives().count()]
    };
    let mut disjuncts: Vec<String> = Vec::new();
    for (alt, check) in lf.alternatives().zip(checks) {
        let exact = match alt {
            LineMatch::Words(ws) => words_predicate(ws),
            LineMatch::Ip(spec) => address_in_line(
                &IpMatcher::parse(spec)
                    .map_err(|error| PipelineError::BadIpFilter(error.to_string()))?,
            ),
            LineMatch::Text(value) => match lf.op {
                LineFilterOp::Contains | LineFilterOp::NotContains => contains_predicate(value),
                LineFilterOp::Regex | LineFilterOp::NotRegex => regex_predicate(value)?,
            },
        };
        disjuncts.push(match check {
            Some(check) => format!("({check} AND {exact})"),
            None => exact,
        });
    }
    let core = if lf.or_matches.is_empty() {
        disjuncts
            .into_iter()
            .next()
            .expect("a line filter always has a head alternative")
    } else {
        disjuncts
            .iter()
            .map(|p| format!("({p})"))
            .collect::<Vec<_>>()
            .join(" OR ")
    };
    Ok(CheckedFragment {
        sql: match lf.op {
            LineFilterOp::Contains | LineFilterOp::Regex => {
                if lf.or_matches.is_empty() {
                    core
                } else {
                    format!("({core})")
                }
            }
            LineFilterOp::NotContains | LineFilterOp::NotRegex => format!("NOT ({core})"),
        },
    })
}

/// The lowered-literal check each alternative of a positive line filter
/// carries in front of its exact predicate (issue #839, addendum F1), which
/// `idx_body_ngrams`, built on `lowerUTF8(body)`, reads: a needle's runs, or
/// a pattern's ([`pulsus_re2::lowered_regex_literals`]). `None` for an
/// alternative that derives none, and for a `word(…)` one, whose `hasToken`
/// `idx_body_words` reads. Every alternative is `None` when the filter's
/// strings pass [`pulsus_re2::LOWERED_MAX_OR_SETS`] sets or
/// [`pulsus_re2::LOWERED_MAX_STRINGS`] strings, or its check text does not fit
/// `check_budget`.
///
/// | strings | SQL |
/// |---|---|
/// | every AND set has one | `multiSearchAny(lowerUTF8(body), ['a', 'b'])` |
/// | one AND set | `multiSearchAny(lowerUTF8(body), ['a']) AND multiSearchAny(lowerUTF8(body), ['b'])` |
/// | otherwise | `((… AND …) OR …)`, each string as in the row above |
///
/// A string that is not ASCII is written `lowerUTF8('<run>')`, for the
/// database to lower (addendum F2).
fn alternative_checks(lf: &LineFilter, check_budget: &mut usize) -> Vec<Option<String>> {
    let sets: Vec<Option<Vec<Vec<String>>>> = lf
        .alternatives()
        .map(|alt| match (alt, lf.op) {
            (LineMatch::Text(needle), LineFilterOp::Contains) => {
                let set = pulsus_re2::lowered_needle_literals(needle);
                (!set.is_empty()).then(|| vec![set])
            }
            (LineMatch::Text(pattern), LineFilterOp::Regex) => {
                pulsus_re2::lowered_regex_literals(pattern)
            }
            _ => None,
        })
        .collect();
    let none = || vec![None; sets.len()];
    let or_sets: usize = sets.iter().flatten().map(Vec::len).sum();
    let strings: usize = sets.iter().flatten().flatten().map(Vec::len).sum();
    if or_sets > pulsus_re2::LOWERED_MAX_OR_SETS || strings > pulsus_re2::LOWERED_MAX_STRINGS {
        return none();
    }
    let checks: Vec<Option<String>> = sets
        .iter()
        .map(|s| s.as_ref().map(|s| render_check(s)))
        .collect();
    let bytes: usize = checks.iter().flatten().map(String::len).sum();
    if bytes > *check_budget {
        return none();
    }
    *check_budget -= bytes;
    checks
}

fn render_check(sets: &[Vec<String>]) -> String {
    fn lit(text: &str) -> String {
        if text.is_ascii() {
            ch_string(text)
        } else {
            format!("lowerUTF8({})", ch_string(text))
        }
    }
    fn any(lits: &[String]) -> String {
        format!("multiSearchAny(lowerUTF8(body), [{}])", lits.join(", "))
    }
    if sets.iter().all(|set| set.len() == 1) {
        let lits: Vec<String> = sets.iter().map(|set| lit(&set[0])).collect();
        return any(&lits);
    }
    let and = |set: &Vec<String>| -> String {
        set.iter()
            .map(|s| any(&[lit(s)]))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    match sets {
        [one] => and(one),
        _ => format!(
            "({})",
            sets.iter()
                .map(|set| match set.as_slice() {
                    [one] => any(&[lit(one)]),
                    _ => format!("({})", and(set)),
                })
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
    }
}

/// The `rx` column of a raw read (issue #624, part 3a, D6): one
/// `extractGroups(body, <p>)` per pattern, in the order given, each pattern
/// rendered as a pushed `|~` line filter renders it and validated as the
/// database reads it (`ch_regex_capture_checked`).
///
/// `[extractGroups(body, '<p1>'), extractGroups(body, '<p2>')]`
pub fn regexp_captures_column(
    patterns: &[super::pipeline::RxSource],
) -> Result<CheckedFragment, PipelineError> {
    regexp_captures_column_skipping(patterns, &[])
}

/// [`regexp_captures_column`] with the `pattern` elements whose index is
/// `true` in `skipped` rendered `CAST([], 'Array(String)')` (issue #624,
/// part 3c, D7): every stage that reads such an element runs under the
/// no-label hints and extracts nothing, so the database runs no pattern for
/// it and sends one empty array per row. The element keeps its index, so
/// the other stages' slots are unchanged.
pub fn regexp_captures_column_skipping(
    patterns: &[super::pipeline::RxSource],
    skipped: &[bool],
) -> Result<CheckedFragment, PipelineError> {
    let mut parts: Vec<String> = Vec::with_capacity(patterns.len());
    for (i, pattern) in patterns.iter().enumerate() {
        if matches!(pattern, super::pipeline::RxSource::Pattern(_))
            && skipped.get(i).copied().unwrap_or(false)
        {
            parts.push("CAST([], 'Array(String)')".to_string());
            continue;
        }
        parts.push(match pattern {
            super::pipeline::RxSource::Regexp(p) => {
                format!("extractGroups(body, {})", ch_regex_capture_checked(p)?)
            }
            super::pipeline::RxSource::Pattern(p) => pattern_captures(p)?.sql,
        });
    }
    Ok(CheckedFragment {
        sql: format!("[{}]", parts.join(", ")),
    })
}

/// The named captures the reference's pattern matcher sets over `body`
/// (issue #624, part 3c, D2), as `Array(String)`, in order: one
/// `arrayFold` over the steps after the leading literal, its accumulator
/// `(offset, captures)`, offset 0 once the walk has ended. A step is
/// `(literal, kind)`: kind 0 an unnamed capture before the literal, 1 a
/// named one, 2 a named trailing capture, 3 an unnamed trailing one. Each
/// literal is found from the offset with `position`; a missing literal ends
/// the walk, a named capture before it taking the rest of the line
/// (`pkg/logql/log/pattern/pattern.go`, `Matcher.Matches`).
///
/// ```text
/// arrayFold((acc, l, k) -> if(acc.1 = 0, acc, multiIf(
///     k >= 2, (0, if(k = 2, arrayPushBack(acc.2, substring(body, acc.1)), acc.2)),
///     position(body, l, acc.1) > 0, (position(body, l, acc.1) + length(l),
///         if(k = 1, arrayPushBack(acc.2, substring(body, acc.1, position(body, l, acc.1) - acc.1)), acc.2)),
///     (0, if(k = 1, arrayPushBack(acc.2, substring(body, acc.1)), acc.2)))),
///   [<literals>], [<kinds>], (toUInt64(<start>), CAST([], 'Array(String)'))).2
/// ```
///
/// `<start>` is `if(length(body) > 0, 1, 0)`, or with a leading literal
/// `if(length(body) > 0 AND startsWith(body, '<lit>'), <1 + its bytes>, 0)`.
/// A chain of `position()` aliases is not used: the analyzer expands each
/// alias where it is read, and a pattern of eight captures exceeds its
/// 500,000-node query tree.
pub fn pattern_captures(pattern: &str) -> Result<CheckedFragment, PipelineError> {
    use super::pipeline::PatternTok;
    let tokens = super::pattern_expr::parse_pattern(pattern).map_err(|err| {
        PipelineError::BadParserExpr(format!("pattern {pattern:?}: {}", err.message()))
    })?;
    let mut rest: &[PatternTok] = &tokens;
    let start = match rest.first() {
        Some(PatternTok::Literal(lit)) => {
            rest = &rest[1..];
            format!(
                "if(length(body) > 0 AND startsWith(body, {}), {}, 0)",
                ch_string(lit),
                1 + lit.len()
            )
        }
        _ => "if(length(body) > 0, 1, 0)".to_string(),
    };
    let mut lits: Vec<String> = Vec::new();
    let mut kinds: Vec<&str> = Vec::new();
    while let Some(capture) = rest.first() {
        let named = matches!(capture, PatternTok::Capture(_));
        match rest.get(1) {
            Some(PatternTok::Literal(lit)) => {
                lits.push(ch_string(lit));
                kinds.push(if named { "1" } else { "0" });
                rest = &rest[2..];
            }
            _ => {
                lits.push(ch_string(""));
                kinds.push(if named { "2" } else { "3" });
                rest = &[];
            }
        }
    }
    Ok(CheckedFragment {
        sql: format!(
            "arrayFold((acc, l, k) -> if(acc.1 = 0, acc, multiIf(\
             k >= 2, (0, if(k = 2, arrayPushBack(acc.2, substring(body, acc.1)), acc.2)), \
             position(body, l, acc.1) > 0, (position(body, l, acc.1) + length(l), \
             if(k = 1, arrayPushBack(acc.2, substring(body, acc.1, position(body, l, acc.1) - acc.1)), acc.2)), \
             (0, if(k = 1, arrayPushBack(acc.2, substring(body, acc.1)), acc.2)))), \
             [{}], [{}], (toUInt64({start}), CAST([], 'Array(String)'))).2",
            lits.join(", "),
            kinds.join(", ")
        ),
    })
}

/// [`RegexpGroupColumns`] for a `pattern` stage (issue #624, part 3c, D2):
/// `extract` is [`pattern_captures`]; `caps` the sent captures among those
/// the line set, in order — a prefix, since a line sets a prefix.
pub fn pattern_group_columns(
    pattern: &str,
    indexes: &[usize],
) -> Result<RegexpGroupColumns, PipelineError> {
    let extract = pattern_captures(pattern)?;
    let caps = if indexes.is_empty() {
        "CAST([], 'Array(String)')".to_string()
    } else {
        let picks: Vec<String> = indexes.iter().map(|i| format!("g[{i}]")).collect();
        let at: Vec<String> = indexes.iter().map(|i| i.to_string()).collect();
        format!(
            "if(matched = 1, arraySlice([{}], 1, arrayCount(i -> i <= length(g), [{}])), CAST([], 'Array(String)'))",
            picks.join(", "),
            at.join(", ")
        )
    };
    Ok(RegexpGroupColumns {
        extract,
        caps: CheckedFragment { sql: caps },
    })
}

/// The two expressions a lowered `regexp` count groups by (issue #624, part
/// 3a, D2): the stage's `extractGroups` over the stored line, and the
/// captures the plan sends from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegexpGroupColumns {
    /// `extractGroups(body, '<p>')`.
    pub extract: CheckedFragment,
    /// `if(matched = 1, [g[i1], …], CAST([], 'Array(String)'))` over the
    /// 1-based group indexes, in the order given; `CAST([], 'Array(String)')`
    /// when none is sent.
    pub caps: CheckedFragment,
}

/// [`RegexpGroupColumns`] for `pattern` and the sent groups' 1-based
/// indexes. The indexes are integers, so they carry no text into the
/// statement.
pub fn regexp_group_columns(
    pattern: &str,
    indexes: &[usize],
) -> Result<RegexpGroupColumns, PipelineError> {
    let extract = CheckedFragment {
        sql: format!(
            "extractGroups(body, {})",
            ch_regex_capture_checked(pattern)?
        ),
    };
    let caps = if indexes.is_empty() {
        "CAST([], 'Array(String)')".to_string()
    } else {
        let picks: Vec<String> = indexes.iter().map(|i| format!("g[{i}]")).collect();
        format!(
            "if(matched = 1, [{}], CAST([], 'Array(String)'))",
            picks.join(", ")
        )
    };
    Ok(RegexpGroupColumns {
        extract,
        caps: CheckedFragment { sql: caps },
    })
}

/// The ONLY two ways an emitted statement may NAME the
/// structured-metadata column (issue #507, condition 6).
///
/// The column name is not reachable as a string from this module's public
/// API: it lives in [`METADATA_COLUMN`], which is private, and every
/// renderer that mentions the column takes one of these variants or calls
/// the private guard mint below. An alias or a subquery cannot get around
/// that, because no function renders an extraction over the column in the
/// first place.
///
/// **No SQL this module emits reads INSIDE the column.** It may be
/// projected, grouped by, and compared whole against a literal — nothing
/// else. Two readers of a stored value disagree; one reader cannot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataTerm {
    /// `structured_metadata` in a `SELECT` list.
    Project,
    /// `structured_metadata` in a `GROUP BY`.
    Group,
}

/// The one place the column's name is written.
const METADATA_COLUMN: &str = "structured_metadata";

impl MetadataTerm {
    /// The column reference this term renders. Both variants render the
    /// bare name; they differ in where the caller puts it, which is why
    /// they are two variants and not one.
    pub fn as_sql(self) -> &'static str {
        match self {
            MetadataTerm::Project | MetadataTerm::Group => METADATA_COLUMN,
        }
    }
}

/// `structured_metadata != ''` — the whole-value guard.
///
/// **Private, and takes no argument.** A key-specific guard would be a
/// second reader of the column, and a second reader disagrees with the
/// first: our flat scanner accepts shapes a JSON parser rejects and
/// decodes escapes differently, measured in both directions. This term
/// reads no key. It is true on every row carrying any metadata at all,
/// which is a superset of every row where the two readers could differ.
///
/// **Rows it drops: none the evaluator keeps.** It only ever adds a
/// disjunct, so it can only widen the predicate it sits in.
///
/// Its cost is stated rather than hidden: on a corpus where every row
/// carries metadata the term is true everywhere, so the predicate it
/// guards keeps every row and buys nothing.
fn metadata_non_empty_guard() -> CheckedFragment {
    CheckedFragment {
        sql: format!("{METADATA_COLUMN} != ''"),
    }
}

/// Why a parsed-name label filter is not pushed down (issue #507, W3).
///
/// **Not a [`PipelineError`].** Every one of these means the query is
/// valid and the filter is evaluated after the read, exactly as it is
/// today.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedFilterRefusal {
    /// The operator has no specified fragment. Only `=` on the string
    /// form is served; `!=`, `=~` and `!~` are not.
    OperatorNotServed,
    /// The label name can be produced by more than one raw key of this
    /// parser's input, and no key-precise expression reads the one the
    /// evaluator resolved. See [`name_is_unambiguous`].
    AmbiguousName,
    /// This parser has no key-precise expression at all — a capture's
    /// value comes from running a regular expression over the line, which
    /// the database cannot reproduce — and the value probe does not serve
    /// this operator.
    NoKeyExpression,
    /// A non-finite threshold. `| k > 1e400` parses to an infinity here,
    /// and the database refuses the literal with a syntax error.
    ThresholdNotFinite,
    /// The label name is not one a fragment may name.
    NameNotRenderable,
    /// `__error__` or `__error_details__`: the evaluator reads them from
    /// the error slot, not from a label (issue #624, part 3d-3).
    ReservedName,
    /// A targeted `| logfmt` whose source for this name is not one key
    /// the stage alone decides: a source declared for two destinations, or
    /// a destination that is another's source (issue #624, part 3d-3).
    UndecidableSource,
}

/// The lines a targeted `| logfmt` filter keeps whatever the value (issue
/// #624, part 3d-3): `extractKeyValuePairs` does not read them as our
/// parser does. A byte in `\x00`–`\x08`, `\x0b`, `\x0c`, `\x0e`–`\x1f`
/// separates fields for our decoder and not for it.
fn logfmt_other_separators() -> String {
    format!(
        "match(body, {})",
        ch_string(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
    )
}

/// The keys a targeted `| logfmt` reads `name` from (issue #624, part
/// 3d-3): the name's source as the pipeline compiles it, and the name
/// itself, since a line key equal to a destination also sets it. Empty
/// when `name` is no destination.
fn logfmt_target_keys(
    name: &str,
    extractions: &[pulsus_logql::LabelExtraction],
) -> Result<Vec<String>, ParsedFilterRefusal> {
    let targets = super::pipeline::logfmt_targets(extractions)
        .map_err(|_| ParsedFilterRefusal::UndecidableSource)?;
    let Some((_, source)) = targets.iter().find(|(id, _)| id == name) else {
        return Ok(Vec::new());
    };
    // Which destination a key sets would depend on declaration order.
    if targets
        .iter()
        .any(|(id, s)| id != name && (s == source || s == name))
    {
        return Err(ParsedFilterRefusal::UndecidableSource);
    }
    let mut keys = vec![source.clone()];
    if source != name {
        keys.push(name.to_string());
    }
    Ok(keys)
}

/// Every path a targeted `| json` reads `name` from, rendered as
/// `JSONExtract*` path arguments, an index one-based (issue #624, part
/// 3d-3). Empty when `name` is no destination.
fn json_target_paths(
    name: &str,
    extractions: &[pulsus_logql::LabelExtraction],
) -> Result<Vec<String>, ParsedFilterRefusal> {
    extractions
        .iter()
        .filter(|e| e.label == name)
        .map(|extraction| {
            let segs = super::json_expr::parse_json_expr(&extraction.expression)
                .map_err(|_| ParsedFilterRefusal::UndecidableSource)?;
            Ok(segs
                .iter()
                .map(|step| match step {
                    JsonPathSeg::Field(f) => ch_string(f),
                    JsonPathSeg::Index(i) => (i + 1).to_string(),
                })
                .collect::<Vec<_>>()
                .join(", "))
        })
        .collect()
}

/// The `(fingerprint IN (...) OR <fragment>)` that keeps every row of the
/// streams carrying a name's stem label (issue #624, part 3d-3).
pub(crate) fn guard_streams(fps: &[FpLiteral], fragment: &CheckedFragment) -> CheckedFragment {
    CheckedFragment {
        sql: format!("({} OR {})", fingerprint_test(fps, false), fragment.sql),
    }
}

/// Can this label name have been produced by more than one raw key?
///
/// **No, exactly when it contains no `_`.** `sanitize_label_key`
/// (`pipeline.rs:4212-4225`) does three things and no more: it prepends
/// `_` when the first character is an ASCII digit, keeps ASCII
/// alphanumerics and `_`, and replaces every other character with `_`. It
/// never deletes and never shortens. A bare `| json` additionally flattens
/// nested objects, inserting `_` between levels (`pipeline.rs:27`).
///
/// So **every transformation either preserves the string or introduces a
/// `_`.** A name with no `_` had nothing introduced, so it was not
/// transformed, so its only preimage is that same key at the top level.
///
/// The bound is tight in that direction only. A name containing `_` is
/// merely *capable* of ambiguity — it is actually ambiguous only when one
/// document carries two of its preimages, which no plan-time predicate can
/// know. Measured: `{"a":{"b":"nested"},"a_b":"top"}` gives the label
/// `a_b = nested`, because extraction skips an already-extracted name and
/// the first raw key in document order wins, while
/// `JSONExtractString(body,'a_b')` reads `top` — the one the evaluator
/// discarded.
pub(in crate::logql) fn name_is_unambiguous(name: &str) -> bool {
    !name.contains('_')
}

/// A label name a fragment may render. The parser cannot produce anything
/// else, and a fragment builder does not take the word of a caller that
/// did not come through it.
fn name_is_renderable(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The keys and values of a `logfmt` line, as the database splits it.
pub(in crate::logql) const LOGFMT_PAIRS: &str =
    "extractKeyValuePairs(body, '=', ' \\t\\r\\n', '\"')";

/// The expression a parser makes a name resolve to, for the two parsers
/// that have one.
fn parsed_name_expr(name: &str, parser: &ParserStage) -> Option<String> {
    let key = ch_string(name);
    match parser {
        ParserStage::Json { .. } => Some(format!("JSONExtractString(body, {key})")),
        ParserStage::Logfmt { .. } => Some(format!("{LOGFMT_PAIRS}[{key}]")),
        // A capture's value is produced by running a regular expression
        // over the line. There is no key-precise expression to write.
        ParserStage::Regexp(_) | ParserStage::Pattern(_) => None,
    }
}

/// `| <parser> | NAME = "VALUE"`, pushed down (issue #507, W3).
///
/// # The rule every cell here is built to
///
/// A `Fidelity::Wider` predicate **may emit rows the evaluator discards,
/// and may never discard a row the evaluator keeps.** Each route below
/// states which it does.
///
/// # Route A — a key-precise comparison, for a name with no `_`
///
/// ```text
/// | json    (JSONType(body,'k') != 'String' OR JSONExtractString(body,'k') = 'v' OR structured_metadata != '')
/// | logfmt  (extractKeyValuePairs(body,'=',' \t\r\n','"')['k'] IN ('', 'v') OR position(body, '\\') > 0 OR structured_metadata != '')
/// ```
///
/// **Rows it drops: none the evaluator keeps.** The name has exactly one
/// preimage ([`name_is_unambiguous`]), so the expression reads the key the
/// evaluator resolved. Every other kind of stored value reaches the type
/// guard or the empty alternative: a key that is absent, a line that is not
/// JSON at all, a line with trailing bytes after the object, a number, an
/// object, an array. Both sides decode `\uXXXX` the same way — measured,
/// `{"k":"A"}` gives the label `A` here and `JSONExtractString` gives `A`
/// there — so an escaped value is compared, not missed.
///
/// # Route B — a value probe, for a parser with no key expression
///
/// ```text
/// | regexp, | pattern    body LIKE '%v%'
/// ```
///
/// **Rows it drops: none the evaluator keeps.** A capture is a literal
/// byte slice of the line, so if the evaluator kept the row its capture
/// equalled `v` and those bytes are in the body. Rows without `v` anywhere
/// are dropped, and the evaluator drops them too.
///
/// No index serves it (issue #757); it reads what the selector and time
/// range select, as a key-precise comparison would.
///
/// **Route B is NOT offered for `| json` or `| logfmt`**, and the reason is
/// measured rather than assumed: those two decode their values, so a body
/// may hold `A` where the label is `A` and the probe would miss a row
/// the evaluator keeps. No test on the value alone can exclude that, since
/// JSON permits any character to be written as an escape.
pub fn parsed_string_filter(
    name: &str,
    op: MatchOp,
    value: &str,
    parser: &ParserStage,
) -> Result<CheckedFragment, ParsedFilterRefusal> {
    let cmp = match op {
        MatchOp::Eq => "=",
        MatchOp::Neq => "!=",
        // The two regular-expression operators are not served, and the
        // reason is not the SQL. Our label-filter regex semantics already
        // differ from the reference at a width this plan records and has
        // not repaired; pushing them down would bind that difference into
        // a statement before anyone has decided about it.
        MatchOp::Re | MatchOp::Nre => return Err(ParsedFilterRefusal::OperatorNotServed),
    };
    if !name_is_renderable(name) {
        return Err(ParsedFilterRefusal::NameNotRenderable);
    }
    if name == "__error__" || name == "__error_details__" {
        return Err(ParsedFilterRefusal::ReservedName);
    }
    let guard = metadata_non_empty_guard();
    let guard = guard.as_sql();
    let value_sql = ch_string(value);
    // Issue #624, part 3d-3: a targeted parser sets the name from the field
    // it maps it from, so the filter reads that field. A `Wider` fragment:
    // it may keep a line the evaluator drops, never the reverse.
    match parser {
        ParserStage::Logfmt { extractions, .. } if !extractions.is_empty() => {
            let keys = logfmt_target_keys(name, extractions)?;
            if keys.is_empty() {
                return Ok(CheckedFragment {
                    sql: format!("('' {cmp} {value_sql} OR {guard})"),
                });
            }
            let set = format!(
                "[{}]",
                keys.iter()
                    .map(|k| ch_string(k))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let underscores = "_".repeat(super::sql::LOGFMT_KEY_PUNCTUATION.len());
            // A key, sanitised as the parser sanitises it, that feeds the name.
            let feeds = format!(
                "has({set}, concat(if(substring(k, 1, 1) BETWEEN '0' AND '9', '_', ''), \
                 translate(k, {}, {})))",
                ch_string(super::sql::LOGFMT_KEY_PUNCTUATION),
                ch_string(&underscores)
            );
            let pairs = LOGFMT_PAIRS;
            // A key with no `=` sets `''` for our parser, and the database
            // drops it: under `!=` a line holding one is kept.
            let bare = if matches!(op, MatchOp::Neq) {
                format!(
                    " OR match(body, {})",
                    ch_string("(^|[\\x00-\\x20])[^\\x00-\\x20=\"]+([\\x00-\\x20]|$)")
                )
            } else {
                String::new()
            };
            return Ok(CheckedFragment {
                sql: format!(
                    "(arrayExists((k, x) -> {feeds} AND x {cmp} {value_sql}, mapKeys({pairs}), mapValues({pairs})) \
                     OR (NOT arrayExists(k -> {feeds}, mapKeys({pairs})) AND '' {cmp} {value_sql}) \
                     OR position(body, '\\\\') > 0 OR {} OR lengthUTF8(body) != length(body){bare} \
                     OR {guard})",
                    logfmt_other_separators()
                ),
            });
        }
        ParserStage::Json { extractions } if !extractions.is_empty() => {
            let paths = json_target_paths(name, extractions)?;
            if paths.is_empty() {
                return Ok(CheckedFragment {
                    sql: format!("('' {cmp} {value_sql} OR {guard})"),
                });
            }
            let terms: Vec<String> = paths
                .iter()
                .map(|part| {
                    format!(
                        "JSONType(body, {part}) != 'String' OR JSONExtractString(body, {part}) {cmp} {value_sql}"
                    )
                })
                .collect();
            return Ok(CheckedFragment {
                sql: format!("({} OR {guard})", terms.join(" OR ")),
            });
        }
        _ => {}
    }
    let Some(expr) = parsed_name_expr(name, parser) else {
        // Route B, and it serves `=` alone.
        //
        // **Rows `=` drops: none the evaluator keeps.** A capture is a
        // literal slice of the line, so a kept row's bytes are in the
        // body.
        //
        // **`!=` has no probe form and is refused.** The evaluator keeps a
        // row whose capture differs from the value; `NOT (body LIKE
        // '%v%')` drops every row holding the value ANYWHERE, including a
        // row where it sits outside the capture and the capture differs.
        // That is the forbidden direction, and no test on the value
        // repairs it — a substring probe cannot say where in the line the
        // bytes sat.
        if matches!(op, MatchOp::Neq) {
            return Err(ParsedFilterRefusal::OperatorNotServed);
        }
        return Ok(CheckedFragment {
            sql: checked_contains_predicate(value),
        });
    };
    if !name_is_unambiguous(name) {
        return Err(ParsedFilterRefusal::AmbiguousName);
    }
    let key = ch_string(name);
    Ok(CheckedFragment {
        sql: match parser {
            ParserStage::Json { .. } => {
                format!(
                    "(JSONType(body, {key}) != 'String' OR {expr} {cmp} {value_sql} OR {guard})"
                )
            }
            // Two extra alternatives, each for a case the comparison
            // alone would get wrong. The empty one is the sanitising
            // case: a raw key the database reads under a different
            // spelling renders `''` here, and the evaluator decides. The
            // backslash one is the escaping case: a quoted logfmt value
            // may carry an escape that the two decoders resolve
            // differently, so any line holding one is kept whole.
            //
            // **The empty alternative belongs to `=` and must NOT be
            // carried over to `!=`.** For `!=` it would keep a row whose
            // value EQUALS the filter's — harmless — and drop one whose
            // value is neither empty nor equal, which the evaluator
            // keeps. Checked rather than mirrored: with the label
            // `other`, `!= "error"`, the evaluator keeps and the reused
            // form drops.
            _ if matches!(op, MatchOp::Neq) => {
                format!("({expr} != {value_sql} OR position(body, '\\\\') > 0 OR {guard})")
            }
            _ => format!("({expr} IN ('', {value_sql}) OR position(body, '\\\\') > 0 OR {guard})"),
        },
    })
}

/// `| json | NAME <op> <number>`, pushed down (issue #507, W3).
///
/// ```text
/// (JSONType(body,'k') NOT IN ('Int64','UInt64','Double') OR JSONExtractFloat(body,'k') >= 500.0 OR structured_metadata != '')
/// ```
///
/// **Rows it drops: none the evaluator keeps.** It drops only a row whose
/// key holds a JSON number failing the comparison, and the evaluator drops
/// that row too. Every other type reaches the guard, including a
/// numeric-looking STRING — which matters, because `JSONExtractFloat` of
/// `"12abc"` is `0` while our conversion of the label text is not a number
/// at all.
///
/// # The threshold is rendered as a float literal, and that is not cosmetic
///
/// `threshold` is rendered with `{:?}` — Rust's shortest round-tripping
/// decimal, which always carries a `.` or an exponent, so the database
/// lexes it as `Float64` and both sides have taken the same rounding.
/// Written bare it would lex as `UInt64` and be compared against a
/// `Float64` **exactly**: measured, `toTypeName(9007199254740993)` is
/// `UInt64`, `toTypeName(9007199254740993.0)` is `Float64`, and
/// `9007199254740992.0 = 9007199254740993` is false — so a bare literal at
/// that magnitude returns no rows where the answer is two.
///
/// **`threshold` must be the `f64` OUR unit parser produced**, never a
/// re-parse of the source text: a duration or size literal is interpreted
/// by that parser and the database has no equivalent.
///
/// A non-finite threshold is refused. `| k > 1e400` parses to an infinity
/// here and the database refuses the literal outright, so there is no
/// fragment to emit and the filter is evaluated after the read.
pub fn parsed_numeric_filter(
    name: &str,
    op: CompareOp,
    threshold: f64,
    parser: &ParserStage,
) -> Result<CheckedFragment, ParsedFilterRefusal> {
    if !name_is_renderable(name) {
        return Err(ParsedFilterRefusal::NameNotRenderable);
    }
    if !threshold.is_finite() {
        return Err(ParsedFilterRefusal::ThresholdNotFinite);
    }
    if name == "__error__" || name == "__error_details__" {
        return Err(ParsedFilterRefusal::ReservedName);
    }
    // Issue #624, part 3d-3: a targeted `| json` sets the name from the
    // paths it maps it from, so the comparison reads those.
    if let ParserStage::Json { extractions } = parser
        && !extractions.is_empty()
    {
        let cmp = comparison_sql(op);
        let guard = metadata_non_empty_guard();
        let guard = guard.as_sql();
        let paths = json_target_paths(name, extractions)?;
        if paths.is_empty() {
            // An absent label fails every comparison.
            return Ok(CheckedFragment {
                sql: format!("(0 OR {guard})"),
            });
        }
        let terms: Vec<String> = paths
            .iter()
            .map(|part| {
                format!(
                    "JSONType(body, {part}) NOT IN ('Int64','UInt64','Double') OR \
                     JSONExtractFloat(body, {part}) {cmp} {threshold:?}"
                )
            })
            .collect();
        return Ok(CheckedFragment {
            sql: format!("({} OR {guard})", terms.join(" OR ")),
        });
    }
    if !matches!(parser, ParserStage::Json { .. }) {
        // The specified numeric cell reads `JSONExtractFloat`, which is a
        // JSON reader. No other parser has one, and the value probe is a
        // substring test that cannot serve an inequality.
        return Err(ParsedFilterRefusal::NoKeyExpression);
    }
    if !name_is_unambiguous(name) {
        return Err(ParsedFilterRefusal::AmbiguousName);
    }
    let key = ch_string(name);
    let guard = metadata_non_empty_guard();
    let guard = guard.as_sql();
    let cmp = comparison_sql(op);
    Ok(CheckedFragment {
        sql: format!(
            "(JSONType(body, {key}) NOT IN ('Int64','UInt64','Double') OR \
             JSONExtractFloat(body, {key}) {cmp} {threshold:?} OR {guard})"
        ),
    })
}

/// Why an anchored bucket grid cannot be rendered (issue #507, W2).
///
/// **Not a [`PipelineError`].** Every one of these means the query is
/// valid and the range aggregation does not lower here, so the link stays
/// residual and the evaluator answers exactly as it does today. A
/// `PipelineError` would surface as a 400 for a query nothing is wrong
/// with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketGridRefusal {
    /// `step_ns` is zero or negative, so the grid has no points.
    StepNotPositive,
    /// The anchor does not sit at or below the first row the statement can
    /// admit. `intDiv` truncates toward zero, which is a floor only for a
    /// non-negative numerator, so an anchor above the scan start would
    /// bucket the early rows upward instead of downward.
    AnchorAboveScanStart,
    /// The worst-case arithmetic is not representable in `Int64`.
    WouldOverflow,
    /// The selector's range is zero or negative, so no window holds a row
    /// (issue #624).
    RangeNotPositive,
    /// The shape's grid column is not `timestamp_ns` (issue #624).
    RollupSource,
    /// The rollup cannot answer this grid exactly (issue #614).
    OffTheRollupGrid,
}

/// The anchored bucket expression: the grid point a row belongs to under a
/// window that is **open below and closed above**.
///
/// ```text
/// <lo> + intDiv(<col> - <lo> + <step> - 1, <step>) * <step>
/// ```
///
/// **`lo` is `grid_start_ns - step_ns` and never the scan's own start.**
/// The scan start is widened backwards by the range selector's duration
/// (`plan.rs`'s `widen_scan_start`) so the first grid point's window is
/// complete; using it as the anchor would shift the whole grid by one
/// range. The two coincide exactly when the range equals the step, which
/// is the case that would make a wrong implementation look right.
///
/// **Why a ceiling and not the floor the shipped range renderer uses.**
/// The window for grid point `g` is `(g - range, g]`, on a grid anchored
/// at the query's start. A floor onto a grid anchored at the epoch is a
/// different function: it is closed below rather than above, and its
/// output is a multiple of the step rather than a point of the query's
/// grid. The two agree only when the grid start happens to be a multiple
/// of the step, and then only at the grid points themselves.
///
/// `bucket_col` is a `&'static str` and its only callers pass
/// [`super::sql::MetricShape::bucket_col`], which returns one of two
/// literals — no caller text can reach it.
///
/// # Refusals
///
/// Three, each with its own reason and none of them a client error. The
/// overflow bound is taken over the newest row the statement can admit,
/// which is the same `scan_end_ns` the statement's own `WHERE` enforces —
/// so "this statement's arithmetic cannot wrap" is a property of the pair,
/// not of the expression alone.
pub fn bucket_expr(
    bucket_col: &'static str,
    lo_ns: i64,
    step_ns: i64,
    scan_start_ns: i64,
    scan_end_ns: i64,
) -> Result<CheckedFragment, BucketGridRefusal> {
    if step_ns <= 0 {
        return Err(BucketGridRefusal::StepNotPositive);
    }
    if lo_ns > scan_start_ns {
        return Err(BucketGridRefusal::AnchorAboveScanStart);
    }
    // The widest numerator the statement can evaluate, and the grid point
    // it produces. Both checked: a wrapped bucket is a silently wrong
    // answer, where a refusal is today's behaviour.
    let numerator = scan_end_ns
        .checked_sub(lo_ns)
        .and_then(|d| d.checked_add(step_ns))
        .and_then(|d| d.checked_sub(1))
        .ok_or(BucketGridRefusal::WouldOverflow)?;
    (numerator / step_ns)
        .checked_mul(step_ns)
        .and_then(|t| lo_ns.checked_add(t))
        .ok_or(BucketGridRefusal::WouldOverflow)?;
    Ok(CheckedFragment {
        sql: format!(
            "{lo_ns} + intDiv({bucket_col} - {lo_ns} + {step_ns} - 1, {step_ns}) * {step_ns}"
        ),
    })
}

/// The grid indexes one line covers under the sliding statement (issue
/// #624), and the grid's last index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlidingCover {
    /// `lo`: the first grid index whose window holds the line, clipped to 0.
    pub lo: CheckedFragment,
    /// `hi`: the last grid index whose window holds the line, clipped to
    /// `kmax`.
    pub hi: CheckedFragment,
    /// The last grid index, `floor((end - grid_start) / step)`: `-1` when the
    /// end is before the start, so the grid has no point.
    pub kmax: i64,
    /// `kmax + 1`, the end of the grid's index range.
    pub kend: i64,
}

/// The sliding statement's per-line grid cover (issue #624): for a line at
/// `ts`, the grid indexes `k` whose window `(g - range, g]`, `g = grid_start
/// + k * step`, holds it.
///
/// ```text
/// ts in (g - range, g]   <=>   g in [ts, ts + range)   <=>   k in [lo, hi]
/// lo = ceil((ts - grid_start) / step)
/// hi = ceil((ts + range - grid_start) / step) - 1
/// ```
///
/// Both are rendered as `intDiv` over a numerator shifted by an anchor
/// `a = grid_start - q * step`, `q = ceil(range / step)`, which sits at or
/// below `grid_start - range` and so below every line the scan admits:
/// `intDiv` truncates toward zero, which is a floor only for a non-negative
/// numerator. `hi` uses `a - range` the same way. Every symbol is computed in
/// `i128` and rendered as `i64`.
///
/// The column is always `timestamp_ns`: a line's, or the rollup statement's
/// point of that name (issue #614).
///
/// # Refusals
///
/// - `StepNotPositive`: the grid has no points.
/// - `RangeNotPositive`: no window holds a line.
/// - `AnchorAboveScanStart`: the scan admits a line below `a`, whose
///   numerator would be negative.
/// - `WouldOverflow`: `a`, `a - range`, the widest `hi` numerator or the
///   last grid point is not representable in `Int64`. This covers the
///   saturated inclusive scan, where `grid_start - range` underflowed and so
///   does `a`.
pub fn sliding_cover(
    scan_start_ns: i64,
    grid_start_ns: i64,
    end_ns: i64,
    step_ns: i64,
    range_ns: i64,
) -> Result<SlidingCover, BucketGridRefusal> {
    if step_ns <= 0 {
        return Err(BucketGridRefusal::StepNotPositive);
    }
    if range_ns <= 0 {
        return Err(BucketGridRefusal::RangeNotPositive);
    }
    let (start, end, step, range) = (
        i128::from(grid_start_ns),
        i128::from(end_ns),
        i128::from(step_ns),
        i128::from(range_ns),
    );
    let steps = (range + step - 1) / step;
    let anchor = start - steps * step;
    let a_r = anchor - range;
    let kmax = (end - start).div_euclid(step);
    let kend = kmax + 1;
    if i128::from(scan_start_ns) < anchor {
        return Err(BucketGridRefusal::AnchorAboveScanStart);
    }
    let fits = |v: i128| i64::try_from(v).map_err(|_| BucketGridRefusal::WouldOverflow);
    fits(end - a_r + step - 1)?;
    fits(start + kend * step)?;
    let (anchor, a_r, steps, q1, kmax, kend) = (
        fits(anchor)?,
        fits(a_r)?,
        fits(steps)?,
        fits(steps + 1)?,
        fits(kmax)?,
        fits(kend)?,
    );
    let step_m1 = step_ns - 1;
    Ok(SlidingCover {
        lo: CheckedFragment {
            sql: format!(
                "greatest(intDiv(timestamp_ns - {anchor} + {step_m1}, {step_ns}) - {steps}, 0)"
            ),
        },
        hi: CheckedFragment {
            sql: format!(
                "least(intDiv(timestamp_ns - {a_r} + {step_m1}, {step_ns}) - {q1}, {kmax})"
            ),
        },
        kmax,
        kend,
    })
}

/// `countIf(toFloat64OrNull(val) IS NULL AND NOT match(val, '<UUID_RE>'))` —
/// `/detected_labels`' non-ID-value aggregate. **Takes no argument**, so no
/// user string can enter it; [`UUID_RE`] is a module constant.
pub(super) fn non_id_values_expr() -> CheckedFragment {
    CheckedFragment {
        sql: format!(
            "countIf(toFloat64OrNull(val) IS NULL AND NOT match(val, {}))",
            ch_string(UUID_RE)
        ),
    }
}

/// `upperUTF8(lowerUTF8(<expr>))`, the case key of a `word(…)` filter
/// (issue #757): lowered, then upper-cased, so every case form of a word
/// keys the same, the final sigma included. The one place the key's SQL is
/// written; `schema/schema.sql`'s index expression is `case_key_sql("body")`.
pub fn case_key_sql(expr: &str) -> String {
    format!("upperUTF8(lowerUTF8({expr}))")
}

/// [`contains_predicate`] behind the lowered-literal check a `|=` of the
/// same needle carries (issue #839, code review r1), so a parsed-label
/// filter's substring probe reaches `idx_body_ngrams` on `lowerUTF8(body)`.
/// The same derivation and limits as [`alternative_checks`]; the probe has
/// a check budget of its own.
fn checked_contains_predicate(phrase: &str) -> String {
    let probe = LineFilter {
        op: LineFilterOp::Contains,
        head: LineMatch::Text(phrase.to_string()),
        or_matches: Vec::new(),
    };
    let mut check_budget = LINE_FILTER_CHECK_BUDGET_BYTES;
    let exact = contains_predicate(phrase);
    match alternative_checks(&probe, &mut check_budget)
        .into_iter()
        .next()
        .flatten()
    {
        Some(check) => format!("({check} AND {exact})"),
        None => exact,
    }
}

fn contains_predicate(phrase: &str) -> String {
    format!("body LIKE {}", ch_like_contains(phrase))
}

/// The pushed `word(…)` predicate (issue #757): one
/// `hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('<w>')))` per
/// word, in the order written, ANDed and parenthesised at two or more.
/// `idx_body_words` serves `hasToken`; it does not serve `hasAllTokens`.
/// No words renders `0`; the parser admits none.
fn words_predicate(words: &[String]) -> String {
    let parts: Vec<String> = words
        .iter()
        .map(|word| {
            format!(
                "hasToken({}, {})",
                case_key_sql("body"),
                case_key_sql(&ch_string(word))
            )
        })
        .collect();
    match parts.as_slice() {
        [] => "0".to_string(),
        [one] => one.clone(),
        _ => format!("({})", parts.join(" AND ")),
    }
}

/// `match(body, <p>)`, the pushed `|~`/`!~` predicate; no index reads it
/// since issue #839. A pattern that turns case-insensitivity on renders
/// `match(identity(body), <p>)`, which no index reads either: over a row
/// `audit DENIED open`, `match(s, '(?i)(denied|refused)')` counts 0 with an
/// n-gram index on `s` and 1 without it.
fn regex_predicate(pattern: &str) -> Result<String, PipelineError> {
    let column = if pulsus_re2::sets_case_insensitive(pattern) {
        "identity(body)"
    } else {
        "body"
    };
    Ok(format!(
        "match({column}, {})",
        ch_regex_unanchored_checked(pattern)?
    ))
}

// ---------------------------------------------------------------------
// Issue #507: the per-row JSON readers; since issue #624 the readers of
// the lowered `| json` count and of the reduced `| unwrap` statement.
// ---------------------------------------------------------------------
//
// Every `match(` and `countMatches(` below is the database deciding
// whether a body holds a spelling of a name that OUR flatten maps to that
// name and `JSONExtractRaw` does not read. A row where one does is
// UNDECIDED: the statement throws on it and our parser reads the line
// (docs/query-to-sql.md, `| json`). The spellings
// over-approximate; a wrong guess costs the throw, never an answer.

/// JSON whitespace, and every whitespace escape and character our flatten
/// trims from a key.
const KEY_TRIM_CLASS: &str = r"(?:[ \t\n\r]|\\[tnrf]|\\u(?:00(?:0[9a-dA-D]|20|85|[aA]0)|1680|200[0-9aA]|202[89fF]|205[fF]|3000)|\x{00A0}|\x{0085}|\x{1680}|[\x{2000}-\x{200A}]|\x{2028}|\x{2029}|\x{202F}|\x{205F}|\x{3000})";

/// JSON whitespace between a key's closing quote and its colon.
const JSON_WS: &str = r"[ \t\n\r]*";

/// One or more key bytes that are not a quote, or an escaped byte: what
/// a flatten join or a sanitised separator can stand for.
const KEY_SEP: &str = r#"(?:[^"\\]|\\.)+"#;

/// A key label's raw text is an integer our parser renders identically.
const INTEGER_TEXT: &str = "^-?[1-9][0-9]{0,18}$";

/// The deepest nesting our parser reads (`serde_json`'s limit, unchanged).
const MAX_JSON_NESTING: u32 = 127;

/// The bare flatten's per-line key budget (`pipeline.rs`'s
/// `MAX_JSON_FLATTEN_KEY_BYTES`).
const JSON_FLATTEN_KEY_BUDGET: u64 = 64 * 1024 * 1024;

/// Which reader columns a fragment names: the `i`-th key label's
/// (`l<i>_`), or a lowered `| unwrap`'s `x` after a `| json` (`lx_`, issue
/// #624, part 4b).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderColumns {
    Key(usize),
    X,
}

impl ReaderColumns {
    pub(crate) fn prefix(self) -> String {
        match self {
            ReaderColumns::Key(i) => format!("l{i}"),
            ReaderColumns::X => "lx".to_string(),
        }
    }
}

/// Why a name cannot be read by the group key statement. A refusal sends
/// the query to today's route; it is never a client error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyReaderRefusal {
    /// The name is not a label name, so no spelling guard is written for it.
    NameNotRenderable,
    /// A spelling guard does not compile as a pattern. Unreachable for a
    /// label name; kept so the mint has no panic path.
    PatternNotCompilable,
}

fn key_regex(pattern: &str) -> Result<String, KeyReaderRefusal> {
    ch_regex_unanchored_checked(pattern).map_err(|_| KeyReaderRefusal::PatternNotCompilable)
}

/// `a_b`: every `_`-separated part is non-empty.
fn parts_joined(name: &str) -> bool {
    name.contains('_') && name.split('_').all(|p| !p.is_empty())
}

/// `_`, `__`: nothing but underscores.
fn only_underscores(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c == '_')
}

fn parts_with_sep(parts: &[&str]) -> String {
    parts.join(KEY_SEP)
}

/// A quoted key our flatten maps to `name`, spelled with any trimmed
/// whitespace and, for a joined name, any separator between its parts.
fn spelled_pattern(name: &str) -> String {
    let body = if parts_joined(name) {
        parts_with_sep(&name.split('_').collect::<Vec<_>>())
    } else {
        name.to_string()
    };
    format!("\"{KEY_TRIM_CLASS}*{body}{KEY_TRIM_CLASS}*\"{JSON_WS}:")
}

/// A key naming a PREFIX of a joined name that holds an object: our
/// flatten joins its members onto the prefix.
fn prefix_parent_pattern(name: &str) -> String {
    let parts: Vec<&str> = name.split('_').collect();
    let alts: Vec<String> = (1..parts.len())
        .map(|j| parts_with_sep(&parts[..j]))
        .collect();
    format!(
        "\"{KEY_TRIM_CLASS}*(?:{}){KEY_TRIM_CLASS}*\"{JSON_WS}:{JSON_WS}\\{{",
        alts.join("|")
    )
}

/// A key that is not exactly `"name"` and still maps to it.
fn spelled_otherwise_pattern(name: &str) -> String {
    if !parts_joined(name) {
        return format!(
            "\"(?:{KEY_TRIM_CLASS}+{name}{KEY_TRIM_CLASS}*|{name}{KEY_TRIM_CLASS}+)\"{JSON_WS}:"
        );
    }
    let parts: Vec<&str> = name.split('_').collect();
    let any_sep = parts_with_sep(&parts);
    let odd_sep = r#"(?:(?:[^"\\_]|\\.)(?:[^"\\]|\\.)*|_(?:[^"\\]|\\.)+)"#;
    let odd: Vec<String> = (1..parts.len())
        .map(|i| {
            format!(
                "{}{odd_sep}{}",
                parts_with_sep(&parts[..i]),
                parts_with_sep(&parts[i..])
            )
        })
        .collect();
    format!(
        "\"(?:{KEY_TRIM_CLASS}+{any_sep}{KEY_TRIM_CLASS}*|{any_sep}{KEY_TRIM_CLASS}+|{})\"{JSON_WS}:",
        odd.join("|")
    )
}

/// `(position(body, '\u') > 0 AND match(body, '\\u00(?i:..)'))`: an
/// escaped byte of the name.
fn unwrap_name_escaped(name: &str) -> Result<String, KeyReaderRefusal> {
    let esc = ch_string("\\u");
    if !name.is_ascii() {
        return Ok(format!("position(body, {esc}) > 0"));
    }
    let hex: std::collections::BTreeSet<String> =
        name.bytes().map(|b| format!("{b:02x}")).collect();
    let pattern = format!(
        "\\\\u00(?i:{})",
        hex.into_iter().collect::<Vec<_>>().join("|")
    );
    Ok(format!(
        "(position(body, {esc}) > 0 AND match(body, {}))",
        key_regex(&pattern)?
    ))
}

/// A spelling our flatten maps to `name` that is not the exact key.
fn unwrap_name_spelled_otherwise(name: &str) -> Result<String, KeyReaderRefusal> {
    let exact = format!("\"{name}\"");
    if name.contains('_') && !parts_joined(name) {
        let parts: Vec<&str> = name.split('_').filter(|p| !p.is_empty()).collect();
        let counts: Vec<String> = parts
            .iter()
            .map(|p| format!("countSubstrings(body, {}) > 1", ch_string(p)))
            .collect();
        let any_named = format!("\"[^\"]*(?:{})[^\"]*\"{JSON_WS}:", parts.join("|"));
        return Ok(format!(
            "(({}) AND countMatches(body, {}) > countMatches(body, {}))",
            counts.join(" OR "),
            key_regex(&any_named)?,
            key_regex(&format!("{exact}{JSON_WS}:"))?
        ));
    }
    let first = name.split('_').next().unwrap_or("");
    let mut spelled = format!(
        "match(body, {})",
        key_regex(&spelled_otherwise_pattern(name))?
    );
    if parts_joined(name) {
        spelled = format!(
            "({spelled} OR match(body, {}))",
            key_regex(&prefix_parent_pattern(name))?
        );
    }
    Ok(format!(
        "(countSubstrings(body, {}) > countSubstrings(body, {}) AND {spelled})",
        ch_string(first),
        ch_string(&exact)
    ))
}

/// A whitespace-only key holding an object: our flatten joins its members
/// onto the empty prefix, so they reach the top level.
fn unwrap_transparent_parent() -> Result<String, KeyReaderRefusal> {
    let pattern = format!("\"{KEY_TRIM_CLASS}*\"{JSON_WS}:{JSON_WS}\\{{");
    Ok(format!(
        "(countSubstrings(body, '{{') > 1 AND match(body, {}))",
        key_regex(&pattern)?
    ))
}

/// `toUInt8(…)`: whether a bare `| json` over this body can read `name`
/// from a spelling `JSONExtractRaw(body, 'name')` does not read (issue
/// #507). `_`-only names are always ambiguous.
pub fn unwrap_name_ambiguity(name: &str) -> Result<CheckedFragment, KeyReaderRefusal> {
    if !name_is_renderable(name) {
        return Err(KeyReaderRefusal::NameNotRenderable);
    }
    if only_underscores(name) {
        return Ok(CheckedFragment {
            sql: "toUInt8(1)".to_string(),
        });
    }
    Ok(CheckedFragment {
        sql: format!(
            "toUInt8({} OR {} OR {})",
            unwrap_name_escaped(name)?,
            unwrap_name_spelled_otherwise(name)?,
            unwrap_transparent_parent()?
        ),
    })
}

/// `countSubstrings(body, '{') + countSubstrings(body, '[') <= 127` — a
/// body that passes nests at most 127 levels, so our parser reads it
/// (issue #507). Brackets inside strings are counted too, which only
/// moves such a row to our parser.
pub fn json_depth_bound() -> CheckedFragment {
    CheckedFragment {
        sql: format!(
            "countSubstrings(body, '{{') + countSubstrings(body, '[') <= {MAX_JSON_NESTING}"
        ),
    }
}

/// An upper bound on the bare flatten's key-budget charge for this body,
/// within the budget (issue #507). A body of at most 4,050 bytes has at
/// most 4,050 colons, so its bound is at most 66,031,200 bytes and the
/// counts are not computed.
pub fn json_flatten_key_budget_bound() -> CheckedFragment {
    CheckedFragment {
        sql: format!(
            "(length(body) <= 4050 OR if(countSubstrings(body, '{{') <= 1, 88 * \
             countSubstrings(body, ':') + 4 * length(body), countSubstrings(body, ':') * (4 * \
             length(body) + 104)) <= {JSON_FLATTEN_KEY_BUDGET})"
        ),
    }
}

/// `toUInt8(…)`: no value at `name`, no spelling of it, a valid document
/// within the nesting bound and, on the bare form, within the key budget
/// (issue #507). `bare` is the bare `| json` flatten; otherwise the path is
/// exact and only validity and depth are asked.
pub fn unwrap_name_absence(
    columns: ReaderColumns,
    name: &str,
    form: super::sql::UnwrapForm,
) -> Result<CheckedFragment, KeyReaderRefusal> {
    let prefix = columns.prefix();
    let depth = json_depth_bound();
    let depth = depth.as_sql();
    match form {
        super::sql::UnwrapForm::Targeted => Ok(CheckedFragment {
            sql: format!(
                "toUInt8({prefix}_r = '' AND {prefix}_amb = 0 AND isValidJSON(body) AND {depth})"
            ),
        }),
        super::sql::UnwrapForm::Bare => {
            if !name_is_renderable(name) {
                return Err(KeyReaderRefusal::NameNotRenderable);
            }
            let budget = json_flatten_key_budget_bound();
            let mut spelled = format!("NOT match(body, {})", key_regex(&spelled_pattern(name))?);
            if parts_joined(name) {
                spelled = format!(
                    "{spelled} AND NOT (countSubstrings(body, '{{') > 1 AND match(body, {}))",
                    key_regex(&prefix_parent_pattern(name))?
                );
            }
            let first = name.split('_').next().unwrap_or("");
            Ok(CheckedFragment {
                sql: format!(
                    "toUInt8({prefix}_r = '' AND {prefix}_amb = 0 AND isValidJSON(body) AND {depth} AND \
                     {} AND (position(body, {}) = 0 OR ({spelled})))",
                    budget.as_sql(),
                    ch_string(first)
                ),
            })
        }
    }
}

/// `match(l<i>_r, '^-?[1-9][0-9]{0,18}$')` — the raw text of a key label
/// is an integer our parser renders the same way (issue #507).
pub fn unwrap_label_integer_text(columns: ReaderColumns) -> CheckedFragment {
    // A constant pattern; the escaper cannot refuse it.
    let pattern =
        ch_regex_unanchored_checked(INTEGER_TEXT).unwrap_or_else(|_| ch_string(INTEGER_TEXT));
    CheckedFragment {
        sql: format!("match({}_r, {pattern})", columns.prefix()),
    }
}

/// Whether a row's structured metadata holds an entry named `name`
/// (issue #507): the substring test first, and the key list only on a row
/// that passes it.
pub fn metadata_holds_name(name: &str) -> CheckedFragment {
    CheckedFragment {
        sql: format!(
            "(position({METADATA_COLUMN}, {}) > 0 AND has(JSONExtractKeys({METADATA_COLUMN}), {}))",
            ch_string(&format!("\"{name}\":")),
            ch_string(name)
        ),
    }
}

/// The structured metadata a group needs (issue #507): the entries named
/// in `values`, with their values, and the entries named in `presence`
/// with the value `'1'` — only their presence changes an answer. A row
/// holding none of the names projects nothing and parses nothing.
pub fn metadata_names_projection(values: &[String], presence: &[String]) -> CheckedFragment {
    let mut names: Vec<&str> = values
        .iter()
        .chain(presence.iter())
        .map(String::as_str)
        .collect();
    names.sort_unstable();
    names.dedup();
    let needles: Vec<String> = names
        .iter()
        .map(|n| ch_string(&format!("\"{n}\":")))
        .collect();
    let in_list: Vec<String> = names.iter().map(|n| ch_string(n)).collect();
    let mut kept = format!(
        "arrayFilter(x -> x.1 IN ({}), JSONExtractKeysAndValues({METADATA_COLUMN}, 'String'))",
        in_list.join(", ")
    );
    if !presence.is_empty() {
        let mut pres: Vec<&str> = presence.iter().map(String::as_str).collect();
        pres.sort_unstable();
        pres.dedup();
        let pres: Vec<String> = pres.iter().map(|n| ch_string(n)).collect();
        kept = format!(
            "arrayMap(x -> (x.1, if(x.1 IN ({}), '1', x.2)), {kept})",
            pres.join(", ")
        );
    }
    CheckedFragment {
        sql: format!(
            "if(multiSearchAny({METADATA_COLUMN}, [{}]), {kept}, CAST([], 'Array(Tuple(String, \
             String))'))",
            needles.join(", ")
        ),
    }
}

// ---------------------------------------------------------------------
// The structured-metadata label filter (issue #544)
// ---------------------------------------------------------------------

/// The total rendered length of every structured-metadata fragment in ONE
/// statement (issue #544).
///
/// Chosen from the headroom under
/// [`crate::querytext::MAX_QUERY_TEXT_BYTES`] once the shipped envelope is
/// paid for. The envelope that constant was sized against — 100,000
/// worst-case fingerprint literals, 10,000 service literals, 1 MiB of
/// line-filter text and the template — is 3,908,974 bytes, leaving
/// 4,479,634. This takes under half of it, so
/// `3,908,974 + 2,097,152 = 6,006,126` still leaves 2,382,482 bytes
/// unspent against the 8,388,608 cap, whatever the class partition.
///
/// **What can approach it.** The two collapsed forms cost 87 bytes (the
/// ordinary extraction) and 1 byte (a uniform stream-label verdict)
/// whatever the stream count, so only a name that IS a stream label on
/// some selected streams and metadata on others renders a fingerprint
/// list at all. The largest leaf the partition space admits was searched
/// and rendered at 4,400,299 bytes, at `A = 99,998`, `B = 1`, `C = 1`,
/// `A_true = 99,997`, which one filter would fit under the query-text cap
/// and two would not.
///
/// **Past it the filter does not lower and the query takes the route it
/// takes today** — never a rejection: a request that is legal today stays
/// legal.
pub const MAX_METADATA_FRAGMENT_BYTES: usize = 2 * 1024 * 1024;

/// Which name-resolution class each selected fingerprint falls in, for one
/// filter name (issue #544). Built once per name, after stage 2, by
/// `super::exec`'s `classify_metadata_name`.
///
/// # The rule these three encode
///
/// Derived from `merge_metadata_pairs`
/// (`crates/pulsus-read/src/logql/labels.rs:362-399`), which is the
/// reference's `LabelsBuilder.Add` routing
/// (`pkg/logql/log/labels.go:392-412 @ v3.7.4`). `S(fp)` is the stream's
/// exposed label set, `sm` the row's stored metadata:
///
/// ```text
/// value_of(k, fp) =
///    k in S(fp)                          ->  S(fp)[k]   (stream_label) the label always wins
///    else k in keys(sm)                  ->  sm[k]      (direct)       the ordinary case
///    else k = m ++ "_extracted"
///         and m in S(fp)                 ->  sm[m]      (unsuffixed)   the renamed one
///    else                                ->  ""         absent
/// ```
///
/// A metadata pair whose name collides with a stream label is renamed
/// `<name>_extracted`, so a filter on `k_extracted` reads the renamed pair
/// — **unless** the metadata carries a literal `k_extracted`, which is
/// written to the same slot afterwards and wins. That is why the
/// `unsuffixed` arm is guarded by `JSONHas`.
///
/// # They MUST partition the selected set
///
/// The renderer makes one class the `NOT IN` complement, so a fingerprint
/// in none of them would be decided by the wrong expression — a wrong row,
/// in either direction depending on which class it truly belonged to.
/// [`metadata_string_filter`] checks the partition and refuses with
/// [`MetadataFilterRefusal::ClassesDoNotPartition`] rather than rendering
/// on trust.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataNameClasses<'a> {
    /// Every selected fingerprint, in the statement's own order.
    pub selected: &'a [FpLiteral],
    /// The name is a label of this stream; the verdict is constant over
    /// every row of the fingerprint.
    pub stream_label: &'a [FpLiteral],
    /// …of those, the ones whose constant verdict is `true`.
    pub stream_label_true: &'a [FpLiteral],
    /// The name un-suffixes onto a stream label of this stream.
    pub unsuffixed: &'a [FpLiteral],
    /// The ordinary case: the metadata key answers directly.
    pub direct: &'a [FpLiteral],
    /// The name minus its `_extracted` suffix, for the `unsuffixed` arm.
    /// `Some` exactly when `unsuffixed` is non-empty.
    pub base_name: Option<&'a str>,
}

/// Which class the renderer made the `NOT IN` complement — the encoding
/// choice, returned so it is inspectable rather than implicit in a length
/// comparison (issue #544).
///
/// **Declaration order is the tie rule.** Ties are broken by this order,
/// so the choice is a function of the class sizes alone and two builds
/// cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComplementClass {
    StreamLabel,
    Unsuffixed,
    Direct,
}

/// Why a structured-metadata label filter is not pushed down (issue #544).
///
/// **Not a [`PipelineError`].** Every one of these means the query is
/// valid and the filter is evaluated after the read, exactly as it is
/// today.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataFilterRefusal {
    /// A regular-expression operator, a numeric comparison or an `ip()`
    /// form.
    ///
    /// The two regular-expression operators are refused on the ground the
    /// merged parsed-name cell already refuses them on: the reference's
    /// own regex label matcher disagrees with the pattern it says it
    /// compiles — measured, a pattern of the form `a.b` does not match a
    /// value holding a line break while `.*` does — so lowering either
    /// binds an unsettled reading into a statement.
    ///
    /// A numeric comparison is not a comparison at all: a value that does
    /// not convert **keeps the line and sets the error label**
    /// (`pkg/logql/log/label_filter.go` @ v3.7.4, the float-parse failure
    /// arm). No `Equivalent` predicate expresses that.
    OperatorNotServed,
    /// A reserved error name, or its `_extracted` spelling: an
    /// out-of-band slot the merge routes away from the label set, not an
    /// ordinary label.
    ReservedName,
    /// Not a name a fragment may quote.
    NameNotRenderable,
    /// The render would not fit the statement's metadata budget.
    FragmentTooLarge,
    /// The three classes are not a partition of the selected set. The
    /// complement arm would then decide a fingerprint by the wrong
    /// expression, so nothing is rendered.
    ClassesDoNotPartition,
}

/// Is this leaf one the metadata cell serves at all — operator, name
/// shape and reserved-name rule (issue #544)?
///
/// **One function, two callers**, because the answer is needed twice with
/// different inputs: `super::plan::compile_metadata_label_filters` asks it
/// at plan time, from the pipeline alone and before any stream is
/// resolved, and [`metadata_string_filter`] asks it again at render time.
/// Two spellings of the rule would be free to drift, and the plan-time
/// answer is what decides whether the request `LIMIT` compiles.
pub fn metadata_leaf_is_servable(name: &str, op: MatchOp) -> Result<(), MetadataFilterRefusal> {
    match op {
        MatchOp::Eq | MatchOp::Neq => {}
        MatchOp::Re | MatchOp::Nre => return Err(MetadataFilterRefusal::OperatorNotServed),
    }
    if !name_is_renderable(name) {
        return Err(MetadataFilterRefusal::NameNotRenderable);
    }
    if super::plan::is_reserved_key_name(name) {
        return Err(MetadataFilterRefusal::ReservedName);
    }
    Ok(())
}

/// `k <op> 'v'` over the metadata column, for the two per-row classes.
fn class_expression(
    class: ComplementClass,
    name: &str,
    cmp: &str,
    value: &str,
    base_name: Option<&str>,
) -> Option<String> {
    let key = ch_string(name);
    let value_sql = ch_string(value);
    match class {
        // The verdict is constant per fingerprint, so there is no
        // expression to render: membership IS the verdict.
        ComplementClass::StreamLabel => None,
        ComplementClass::Unsuffixed => {
            let base = ch_string(base_name?);
            Some(format!(
                "if(JSONHas({METADATA_COLUMN}, {key}), JSONExtractString({METADATA_COLUMN}, \
                 {key}), JSONExtractString({METADATA_COLUMN}, {base})) {cmp} {value_sql}"
            ))
        }
        ComplementClass::Direct => Some(format!(
            "JSONExtractString({METADATA_COLUMN}, {key}) {cmp} {value_sql}"
        )),
    }
}

/// `fingerprint IN ('a', …)` / `fingerprint NOT IN (…)`.
///
/// The set form ([`pulsus_model::FpSet`], issue #399): the server converts
/// each element to the `UInt128` column exactly, and the list folds into one
/// parse-tree node, so a class of any size costs the statement four nodes.
///
/// A bare decimal is not an option above `2^64`, where ClickHouse reads it
/// as `Float64` (issue #498); the parameter is a minted literal, so the form
/// is the type's rather than this function's.
///
/// The capacity is the set's rendered length plus room for the frame.
fn fingerprint_test(fps: &[FpLiteral], negated: bool) -> String {
    let set = pulsus_model::FpSet(fps);
    let mut out = String::with_capacity(set.rendered_len() + 24);
    out.push_str(if negated {
        "fingerprint NOT IN ("
    } else {
        "fingerprint IN ("
    });
    out.push_str(&set.to_string());
    out.push(')');
    out
}

/// An equality or inequality filter over a structured-metadata name,
/// rendered for the selected fingerprints (issue #544).
///
/// # The encoding
///
/// Partition the selected fingerprints by which name-resolution rule the
/// name takes on each stream ([`MetadataNameClasses`]), render every
/// admissible encoding — one per choice of which class is the `else`, plus
/// the one with no `else` at all — and take the **shortest**. Ties are
/// broken by [`ComplementClass`] declaration order, with the no-`else`
/// form last, so the choice is a function of the class sizes alone and two
/// builds cannot disagree.
///
/// ```text
///    fingerprint IN (<stream_label_true>)
/// OR (fingerprint IN (<unsuffixed>) AND if(JSONHas(sm,'k'),
///                                          JSONExtractString(sm,'k'),
///                                          JSONExtractString(sm,'m')) <op> 'v')
/// OR (fingerprint IN (<direct>) AND JSONExtractString(sm,'k') <op> 'v')
/// OR (fingerprint NOT IN (<every other class, IN FULL>) AND <the else class's expression>)
/// ```
///
/// **The `NOT IN` list is every other class in full, never the
/// fingerprints the other arms happened to render.** With no passing
/// stream-label fingerprint the stream-label arm vanishes, and a list
/// built from the rendered arms would be `NOT IN ()` — which admits the
/// stream-label fingerprints into the metadata arm, where the key is read
/// directly and the stream label that should have won is ignored.
/// Measured on `{app="mix"} | env="fromSM2"`: the rule's render returns
/// the one row the evaluator keeps, the arms-only render returns two.
///
/// **An arm covering an empty class is dropped**, and when exactly one
/// class is non-empty the fragment carries no fingerprint test at all —
/// **except** a non-uniform stream-label class, which emits the passing
/// list, because `NOT IN` cannot express a per-fingerprint constant that
/// differs within the class. That is what makes the two common shapes
/// cheap whatever the stream count:
///
/// ```text
/// no selected stream carries the name      JSONExtractString(structured_metadata, 'trace_id') = '<32 hex>'   87 bytes
/// every stream carries it, one verdict     1                                                                  1 byte
/// ```
///
/// # Rows it drops
///
/// **None the evaluator keeps, and none it drops is kept** — the
/// predicate is `Fidelity::Equivalent`, which is what lets the request
/// `LIMIT` compile. The three arms reproduce the merge's own routing
/// exactly, and our decoder and the database read the same value out of
/// every byte string a field source can write
/// (`crates/pulsus-read/src/canonical_labels.rs`, issue #539).
///
/// # Errors
///
/// Every variant of [`MetadataFilterRefusal`] means the query is valid and
/// the filter is evaluated after the read, exactly as it is today.
pub fn metadata_string_filter(
    name: &str,
    op: MatchOp,
    value: &str,
    classes: MetadataNameClasses<'_>,
    budget_remaining: usize,
) -> Result<(CheckedFragment, Option<ComplementClass>), MetadataFilterRefusal> {
    metadata_leaf_is_servable(name, op)?;
    check_partition(&classes)?;
    let cmp = match op {
        MatchOp::Eq => "=",
        MatchOp::Neq => "!=",
        MatchOp::Re | MatchOp::Nre => return Err(MetadataFilterRefusal::OperatorNotServed),
    };

    // The stream-label class may be the `else` only when its verdict is
    // uniform: `NOT IN` cannot express a per-fingerprint constant that
    // differs within the class.
    let a_all = classes.stream_label_true.len() == classes.stream_label.len();
    let a_none = classes.stream_label_true.is_empty();
    let a_uniform = a_all || a_none;

    let mut best: Option<(String, Option<ComplementClass>)> = None;
    let mut consider = |sql: String, which: Option<ComplementClass>| {
        let shorter = match &best {
            None => true,
            Some((have, _)) => sql.len() < have.len(),
        };
        if shorter {
            best = Some((sql, which));
        }
    };
    for which in [
        ComplementClass::StreamLabel,
        ComplementClass::Unsuffixed,
        ComplementClass::Direct,
    ] {
        let list = class_list(&classes, which);
        if list.is_empty() {
            continue;
        }
        if matches!(which, ComplementClass::StreamLabel) && !a_uniform {
            continue;
        }
        consider(
            render_encoding(name, cmp, value, &classes, Some(which), a_all),
            Some(which),
        );
    }
    consider(
        render_encoding(name, cmp, value, &classes, None, a_all),
        None,
    );

    let (sql, which) = best.expect("the no-complement encoding is always rendered");
    if sql.len() > budget_remaining {
        return Err(MetadataFilterRefusal::FragmentTooLarge);
    }
    Ok((CheckedFragment { sql }, which))
}

/// The fingerprints of one class.
fn class_list<'a>(classes: &MetadataNameClasses<'a>, which: ComplementClass) -> &'a [FpLiteral] {
    match which {
        ComplementClass::StreamLabel => classes.stream_label,
        ComplementClass::Unsuffixed => classes.unsuffixed,
        ComplementClass::Direct => classes.direct,
    }
}

/// One encoding: `complement` names the class that becomes the `else`, or
/// `None` for the form where every non-empty class is listed explicitly.
fn render_encoding(
    name: &str,
    cmp: &str,
    value: &str,
    classes: &MetadataNameClasses<'_>,
    complement: Option<ComplementClass>,
    a_all: bool,
) -> String {
    let order = [
        ComplementClass::StreamLabel,
        ComplementClass::Unsuffixed,
        ComplementClass::Direct,
    ];
    let mut arms: Vec<String> = Vec::with_capacity(3);
    // The explicit arms, in the fixed class order.
    for which in order {
        if Some(which) == complement {
            continue;
        }
        let list = class_list(classes, which);
        if list.is_empty() {
            continue;
        }
        match which {
            ComplementClass::StreamLabel => {
                // Membership IS the verdict, so the arm lists the passing
                // fingerprints and nothing else. None passing, no arm.
                if !classes.stream_label_true.is_empty() {
                    arms.push(fingerprint_test(classes.stream_label_true, false));
                }
            }
            _ => {
                let expr = class_expression(which, name, cmp, value, classes.base_name)
                    .expect("a non-empty unsuffixed class carries its base name");
                arms.push(format!("({} AND {expr})", fingerprint_test(list, false)));
            }
        }
    }
    // The complement arm, whose `NOT IN` list is every OTHER class in
    // full — never the fingerprints the arms above happened to render.
    if let Some(which) = complement {
        let mut others: Vec<FpLiteral> = Vec::new();
        for other in order {
            if other == which {
                continue;
            }
            others.extend_from_slice(class_list(classes, other));
        }
        match which {
            ComplementClass::StreamLabel => {
                // Uniform, by construction: this arm is only offered when
                // it is. `a_all` is its constant verdict.
                if a_all {
                    if others.is_empty() {
                        arms.push("1".to_string());
                    } else {
                        arms.push(fingerprint_test(&others, true));
                    }
                }
            }
            _ => {
                let expr = class_expression(which, name, cmp, value, classes.base_name)
                    .expect("a non-empty unsuffixed class carries its base name");
                if others.is_empty() {
                    arms.push(expr);
                } else {
                    arms.push(format!("({} AND {expr})", fingerprint_test(&others, true)));
                }
            }
        }
    }
    match arms.len() {
        // Nothing passes: the constant, which is one byte and is what the
        // uniformly-false stream-label case renders.
        0 => "0".to_string(),
        1 => arms.pop().unwrap_or_default(),
        _ => format!("({})", arms.join(" OR ")),
    }
}

/// Conjoins two structured-metadata fragments — one `and` node of a
/// label-filter stage's tree (issue #544).
///
/// **Here rather than at the caller** because a [`CheckedFragment`] can
/// only be minted in this module (the seal), and a stage's tree is
/// rendered leaf by leaf: each leaf has its own name and therefore its own
/// class partition.
pub fn metadata_filter_and(left: &CheckedFragment, right: &CheckedFragment) -> CheckedFragment {
    CheckedFragment {
        sql: format!("({} AND {})", left.sql, right.sql),
    }
}

/// Disjoins two structured-metadata fragments — one `or` node. See
/// [`metadata_filter_and`].
pub fn metadata_filter_or(left: &CheckedFragment, right: &CheckedFragment) -> CheckedFragment {
    CheckedFragment {
        sql: format!("({} OR {})", left.sql, right.sql),
    }
}

/// The three classes must partition the selected set, and the passing
/// stream-label fingerprints must be a subset of the stream-label class.
fn check_partition(classes: &MetadataNameClasses<'_>) -> Result<(), MetadataFilterRefusal> {
    let mut union: Vec<FpLiteral> = Vec::with_capacity(
        classes.stream_label.len() + classes.unsuffixed.len() + classes.direct.len(),
    );
    union.extend_from_slice(classes.stream_label);
    union.extend_from_slice(classes.unsuffixed);
    union.extend_from_slice(classes.direct);
    if union.len() != classes.selected.len() {
        return Err(MetadataFilterRefusal::ClassesDoNotPartition);
    }
    union.sort_unstable();
    let mut want: Vec<FpLiteral> = classes.selected.to_vec();
    want.sort_unstable();
    if union != want {
        return Err(MetadataFilterRefusal::ClassesDoNotPartition);
    }
    let mut streams: Vec<FpLiteral> = classes.stream_label.to_vec();
    streams.sort_unstable();
    if !classes
        .stream_label_true
        .iter()
        .all(|fp| streams.binary_search(fp).is_ok())
    {
        return Err(MetadataFilterRefusal::ClassesDoNotPartition);
    }
    if classes.unsuffixed.is_empty() != classes.base_name.is_none() {
        return Err(MetadataFilterRefusal::ClassesDoNotPartition);
    }
    Ok(())
}

/// [`line_filter`] of a filter the rule classifies (issue #624, part 7):
/// every regex alternative is validated as today, then the filter is
/// classified (D7.9). A filter that keeps every line renders `1`, one that
/// drops every line `0`, which reads no part, and a pruned `or` group
/// renders as written. `None` when the filter is to be rendered as written.
fn classified_line_filter(
    lf: &LineFilter,
    check_budget: &mut usize,
) -> Result<Option<CheckedFragment>, PipelineError> {
    if matches!(lf.op, LineFilterOp::Regex | LineFilterOp::NotRegex) {
        for alt in lf.alternatives() {
            if let LineMatch::Text(value) = alt {
                ch_regex_unanchored_checked(value)?;
            }
        }
    }
    Ok(match super::plan::line_filter_effect(lf) {
        super::plan::LineFilterEffect::KeepsAll => Some(CheckedFragment {
            sql: "1".to_string(),
        }),
        super::plan::LineFilterEffect::DropsAll => Some(CheckedFragment {
            sql: "0".to_string(),
        }),
        super::plan::LineFilterEffect::Filters(std::borrow::Cow::Owned(pruned)) => {
            Some(line_filter_within(&pruned, check_budget)?)
        }
        super::plan::LineFilterEffect::Filters(std::borrow::Cow::Borrowed(_)) => None,
    })
}

/// `(key = 'k' AND val != '')` — the failure branch of `k=""` for a key no
/// matcher requires (issue #793): a stream carrying `k` fails it on any
/// value. The counterpart of [`index_nre_branch`]; infallible, as it takes
/// no regex.
pub fn index_eq_empty_failure_branch(key: &str) -> CheckedFragment {
    CheckedFragment {
        sql: format!("(key = {} AND val != '')", ch_string(key)),
    }
}

/// `(key = 'k' AND NOT match(val, '^(?:p)$'))` — the failure branch of a
/// `k=~"p"` whose pattern matches `""`, for a key no matcher requires
/// (issue #793). Validated as [`index_nre_branch`] is.
pub fn index_re_failure_branch(key: &str, pattern: &str) -> Result<CheckedFragment, PipelineError> {
    Ok(CheckedFragment {
        sql: format!(
            "(key = {} AND NOT match(val, {}))",
            ch_string(key),
            ch_regex_anchored_checked(pattern)?
        ),
    })
}

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;

    use super::*;

    fn regex_filter(value: &str) -> LineFilter {
        LineFilter {
            op: LineFilterOp::Regex,
            head: LineMatch::Text(value.to_string()),
            or_matches: Vec::new(),
        }
    }

    /// Issue #757: a `word(…)` alternative renders one `hasToken` per word
    /// over the case key `upperUTF8(lowerUTF8(body))`, each word keyed in SQL,
    /// kept in the order written and ANDed, which `idx_body_words` serves; a
    /// `|~` that turns case-insensitivity on renders `match(identity(body), …)`,
    /// which keeps the database's own literal extraction out, and any other
    /// `|~` renders `match(body, …)`. A positive `|~` carries the lowered-literal
    /// check in front (issue #839).
    #[test]
    fn a_word_alternative_renders_has_token_and_a_case_insensitive_regex_keeps_the_index_out() {
        fn words(ws: &[&str]) -> LineMatch {
            LineMatch::Words(ws.iter().map(|w| w.to_string()).collect())
        }
        let cases = [
            (
                LineFilter {
                    op: LineFilterOp::Contains,
                    head: words(&["Memcached"]),
                    or_matches: Vec::new(),
                },
                "hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('Memcached')))",
            ),
            (
                LineFilter {
                    op: LineFilterOp::NotContains,
                    head: words(&["connection", "refused"]),
                    or_matches: Vec::new(),
                },
                "NOT ((hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('connection'))) AND hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('refused')))))",
            ),
            (
                LineFilter {
                    op: LineFilterOp::Contains,
                    head: words(&["a"]),
                    or_matches: vec![LineMatch::Text("b".to_string())],
                },
                "((hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('a')))) OR (body LIKE '%b%'))",
            ),
            (
                regex_filter("(?i)(denied|refused)"),
                "(multiSearchAny(lowerUTF8(body), ['denied', 'refu']) AND match(identity(body), '(?i)(denied|refused)'))",
            ),
            (
                LineFilter {
                    op: LineFilterOp::NotRegex,
                    head: LineMatch::Text("(?i)(denied|refused)".to_string()),
                    or_matches: Vec::new(),
                },
                "NOT (match(identity(body), '(?i)(denied|refused)'))",
            ),
            (
                regex_filter("connection refused"),
                "(multiSearchAny(lowerUTF8(body), ['connection refused']) AND match(body, 'connection refused'))",
            ),
        ];
        for (lf, want) in cases {
            let got = line_filter(&lf).expect("every case mints");
            assert_eq!(got.as_sql(), want, "{lf}");
        }
    }

    /// The mint VALIDATES rather than merely wrapping: `(` is an
    /// uncompilable pattern, so it is refused at the mint instead of
    /// reaching ClickHouse.
    #[test]
    fn an_uncompilable_pattern_is_refused_at_the_line_filter_mint() {
        let err = line_filter(&regex_filter("(")).expect_err("`(` cannot compile");
        assert!(
            matches!(err, PipelineError::BadRegex(_)),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn an_uncompilable_pattern_is_refused_at_the_index_regex_mints() {
        assert!(matches!(
            index_nre_branch("k", "(").expect_err("`(` cannot compile"),
            PipelineError::BadRegex(_)
        ));
        assert!(matches!(
            index_positive_branch("k", None, &["(".to_string()]).expect_err("`(` cannot compile"),
            PipelineError::BadRegex(_)
        ));
    }

    #[test]
    fn the_literal_mint_is_exactly_the_escaper() {
        for value in ["a'b", "a\\b", "a\nb", "a\tb", "a\rb", "a\0b", "plain"] {
            assert_eq!(literal(value).as_sql(), ch_string(value));
        }
    }

    #[test]
    fn the_month_mint_renders_the_committed_date_literal_shape() {
        assert_eq!(month_literal(2026, 7).as_sql(), "'2026-07-01'");
        assert_eq!(month_literal(999, 12).as_sql(), "'0999-12-01'");
    }

    /// AC9: the newtypes are a compile-time wrapper, not a runtime cost.
    #[test]
    fn the_newtypes_are_the_size_and_alignment_of_the_string_they_wrap() {
        use std::mem::{align_of, size_of};
        assert_eq!(size_of::<CheckedFragment>(), size_of::<String>());
        assert_eq!(align_of::<CheckedFragment>(), align_of::<String>());
        assert_eq!(size_of::<CheckedLiteral>(), size_of::<String>());
        assert_eq!(align_of::<CheckedLiteral>(), align_of::<String>());
        assert_eq!(size_of::<MonthLiteral>(), size_of::<String>());
        assert_eq!(align_of::<MonthLiteral>(), align_of::<String>());
    }

    #[test]
    fn the_positive_branch_renders_key_then_value_then_regexes_in_order() {
        let fragment = index_positive_branch("app", Some("api"), &["a.*".to_string()])
            .expect("`a.*` compiles");
        assert_eq!(
            fragment.as_sql(),
            "(key = 'app' AND val = 'api' AND match(val, '^(?:a.*)$'))"
        );
    }

    #[test]
    fn the_negative_branches_render_the_committed_shapes() {
        assert_eq!(
            index_neq_branch("app", "api").as_sql(),
            "(key = 'app' AND val = 'api')"
        );
        assert_eq!(
            index_nre_branch("app", "a.*")
                .expect("`a.*` compiles")
                .as_sql(),
            "(key = 'app' AND match(val, '^(?:a.*)$'))"
        );
    }

    #[test]
    fn the_non_id_values_aggregate_takes_no_caller_input() {
        let fragment = non_id_values_expr();
        assert_eq!(
            fragment.as_sql(),
            format!(
                "countIf(toFloat64OrNull(val) IS NULL AND NOT match(val, {}))",
                ch_string(UUID_RE)
            )
        );
    }

    /// Issue #839 addendum F1, F2: each alternative carries its own check,
    /// a `word(…)` alternative none, and a run that is not ASCII is lowered
    /// by the database.
    #[test]
    fn each_alternative_carries_its_own_lowered_check() {
        let cases = [
            (
                LineFilter {
                    op: LineFilterOp::Contains,
                    head: LineMatch::Words(vec!["refused".to_string()]),
                    or_matches: vec![LineMatch::Text("nomatchzzzz".to_string())],
                },
                "((hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('refused')))) OR ((multiSearchAny(lowerUTF8(body), ['nomatchzzzz']) AND body LIKE '%nomatchzzzz%')))",
            ),
            (
                LineFilter {
                    op: LineFilterOp::Contains,
                    head: LineMatch::Text("Größe".to_string()),
                    or_matches: Vec::new(),
                },
                "(multiSearchAny(lowerUTF8(body), [lowerUTF8('größe')]) AND body LIKE '%Größe%')",
            ),
            (
                regex_filter("(?i)connection.*refused"),
                "(multiSearchAny(lowerUTF8(body), ['connection']) AND multiSearchAny(lowerUTF8(body), ['refu']) AND match(identity(body), '(?i)connection.*refused'))",
            ),
        ];
        for (lf, want) in cases {
            let got = line_filter(&lf).expect("every case mints");
            assert_eq!(got.as_sql(), want, "{lf}");
        }
    }

    #[test]
    fn a_regex_line_filter_renders_the_bare_unanchored_match() {
        assert_eq!(
            line_filter(&regex_filter("boom"))
                .expect("`boom` compiles")
                .as_sql(),
            "(multiSearchAny(lowerUTF8(body), ['boom']) AND match(body, 'boom'))"
        );
    }

    /// AC4 (issue #450): the correctness condition is not a comment and not
    /// a predicate we maintain — **we mint no token prefilter at all**. A
    /// `hasToken(body, …)` conjunct is only equivalence-preserving when the
    /// needle happens to be token-aligned in the data, which the query
    /// cannot know; re-introducing one in any form fails this test.
    ///
    /// Every needle here is a valid RE2 pattern as well as a literal, so
    /// all four ops can be minted from the same list.
    #[test]
    fn no_line_filter_op_mints_a_token_prefilter_for_any_shaped_needle() {
        const SHAPED: &[&str] = &[
            "connection refused",
            "user_id",
            "06Q924X3qTas",
            "a-b.c/d:e",
            "100%",
            "a_b",
            "a\\\\b",
            "café",
            "a—b",
            "🙂",
            "",
        ];
        for op in [
            LineFilterOp::Contains,
            LineFilterOp::NotContains,
            LineFilterOp::Regex,
            LineFilterOp::NotRegex,
        ] {
            for needle in SHAPED {
                let sql = line_filter(&LineFilter {
                    op,
                    head: LineMatch::Text((*needle).to_string()),
                    or_matches: Vec::new(),
                })
                .unwrap_or_else(|e| panic!("{op:?} {needle:?} must mint: {e:?}"))
                .as_sql()
                .to_string();
                assert!(
                    !sql.contains("hasToken("),
                    "{op:?} {needle:?} minted a token prefilter: {sql}"
                );
            }
        }
    }

    /// The `|=` mint is the LIKE escaper, and `%`/`_`/`\` in the needle are
    /// escaped so they match literally rather than as LIKE wildcards
    /// (issue #450: the previous rendering failed the query outright on a
    /// needle containing `_`).
    #[test]
    fn a_contains_line_filter_renders_an_escaped_like_pattern() {
        for (needle, expected) in [
            (
                "connection refused",
                "(multiSearchAny(lowerUTF8(body), ['connection refused']) AND body LIKE '%connection refused%')",
            ),
            (
                "user_id",
                "(multiSearchAny(lowerUTF8(body), ['user_id']) AND body LIKE '%user\\\\_id%')",
            ),
            (
                "100%",
                "(multiSearchAny(lowerUTF8(body), ['100%']) AND body LIKE '%100\\\\%%')",
            ),
            ("a\\b", "body LIKE '%a\\\\\\\\b%'"),
            ("", "1"),
        ] {
            let filter = LineFilter {
                op: LineFilterOp::Contains,
                head: LineMatch::Text(needle.to_string()),
                or_matches: Vec::new(),
            };
            assert_eq!(
                line_filter(&filter)
                    .expect("a literal always mints")
                    .as_sql(),
                expected
            );
        }
    }

    // -----------------------------------------------------------------
    // W3 (issue #507): the parsed-name filter's fragments, its refusals,
    // and the rule every cell is built to.
    // -----------------------------------------------------------------

    /// One row of `tests/logql_parsed_filter_witnesses.tsv`.
    pub(crate) struct Witness {
        pub(crate) form: String,
        pub(crate) parser: String,
        pub(crate) arg: String,
        pub(crate) name: String,
        pub(crate) value: String,
        pub(crate) body: String,
        pub(crate) keeps: bool,
    }

    /// The witness table, read from the file both halves of the rule read.
    pub(crate) fn witnesses() -> Vec<Witness> {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/logql_parsed_filter_witnesses.tsv"
        );
        let text = std::fs::read_to_string(path).expect("the witness table is readable");
        let mut out = Vec::new();
        for line in text.lines() {
            if line.starts_with('#') || line.trim().is_empty() || line.starts_with("form\t") {
                continue;
            }
            let fields: Vec<&str> = line.split('\t').collect();
            assert_eq!(fields.len(), 7, "seven columns: {line:?}");
            out.push(Witness {
                form: fields[0].to_string(),
                parser: fields[1].to_string(),
                arg: fields[2].to_string(),
                name: fields[3].to_string(),
                value: fields[4].to_string(),
                body: fields[5].to_string(),
                keeps: fields[6] == "1",
            });
        }
        assert!(!out.is_empty(), "the witness table is not empty");
        out
    }

    /// The LogQL query one witness row describes.
    pub(crate) fn witness_query(witness: &Witness) -> String {
        let stage = match witness.parser.as_str() {
            "json" => "| json".to_string(),
            "logfmt" => "| logfmt".to_string(),
            "regexp" => format!(r#"| regexp "{}""#, witness.arg),
            "pattern" => format!(r#"| pattern "{}""#, witness.arg),
            other => panic!("unknown parser {other}"),
        };
        let filter = match witness.form.as_str() {
            "numeric" => format!("| {} >= {}", witness.name, witness.value),
            "neq" => format!(r#"| {}!="{}""#, witness.name, witness.value),
            _ => format!(r#"| {}="{}""#, witness.name, witness.value),
        };
        format!(r#"{{s="m"}} {stage} {filter}"#)
    }

    /// W3 (issue #507) — **the `keeps` column is the answer the shipped
    /// pipeline gives**, not a value someone typed and nobody ran.
    ///
    /// The column is hand-written, because it is the claim the live half
    /// checks the database against; this test is what stops a typo in it
    /// becoming a false expectation there.
    #[test]
    fn every_witness_row_states_the_answer_the_pipeline_gives() {
        for witness in witnesses() {
            let query = witness_query(&witness);
            let expr = pulsus_logql::parse(&query).unwrap_or_else(|e| panic!("{query}: {e}"));
            let pulsus_logql::Expr::Log(log) = expr else {
                panic!("{query} is not a log expression")
            };
            let compiled = super::super::pipeline::CompiledPipeline::compile(&log.pipeline)
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            let mut out = Vec::new();
            let kept = compiled
                .run_into(&witness.body, &[], 0, &mut out)
                .expect("within budget")
                .is_some();
            assert_eq!(
                kept, witness.keeps,
                "`{query}` over `{}`: the table says keeps={}, the pipeline says {kept}",
                witness.body, witness.keeps
            );
        }
    }

    fn json_parser() -> ParserStage {
        ParserStage::Json {
            extractions: Vec::new(),
        }
    }

    fn logfmt_parser() -> ParserStage {
        ParserStage::Logfmt {
            strict: false,
            keep_empty: false,
            extractions: Vec::new(),
        }
    }

    fn targeted_logfmt(pairs: &[(&str, &str)]) -> ParserStage {
        ParserStage::Logfmt {
            strict: false,
            keep_empty: false,
            extractions: pairs
                .iter()
                .map(|(label, expression)| pulsus_logql::LabelExtraction {
                    label: label.to_string(),
                    expression: expression.to_string(),
                })
                .collect(),
        }
    }

    /// **T2 (issue #624, part 3d-3): a filter after a targeted parser reads
    /// the field the stage maps the name from.**
    #[test]
    fn a_targeted_filter_reads_the_mapped_field() {
        let feeds = concat!(
            r"has(['code', 'status'], concat(if(substring(k, 1, 1) BETWEEN '0' AND '9', '_', ''), ",
            r"translate(k, '!#$%&\'()*+,-./:;<>?@[\\]^`{|}~', '_____________________________')))"
        );
        let pairs = "extractKeyValuePairs(body, '=', ' \\t\\r\\n', '\"')";
        // One literal per line: `check_h_predicate_rs_surface_is_allowlisted`
        // reads this file a line at a time.
        let want = [
            format!("(arrayExists((k, x) -> {feeds} AND x = '200', mapKeys({pairs}), mapValues({pairs}))"),
            format!(" OR (NOT arrayExists(k -> {feeds}, mapKeys({pairs})) AND '' = '200')"),
            r" OR position(body, '\\') > 0".to_string(),
            r" OR match(body, '[\\x00-\\x08\\x0b\\x0c\\x0e-\\x1f]')".to_string(),
            " OR lengthUTF8(body) != length(body) OR structured_metadata != '')".to_string(),
        ]
        .concat();
        assert_eq!(
            parsed_string_filter(
                "status",
                MatchOp::Eq,
                "200",
                &targeted_logfmt(&[("status", "code")])
            )
            .expect("served")
            .as_sql(),
            want
        );
        let json = ParserStage::Json {
            extractions: vec![pulsus_logql::LabelExtraction {
                label: "status".to_string(),
                expression: "a[1].b".to_string(),
            }],
        };
        assert_eq!(
            parsed_string_filter("status", MatchOp::Eq, "200", &json)
                .expect("served")
                .as_sql(),
            "(JSONType(body, 'a', 2, 'b') != 'String' OR JSONExtractString(body, 'a', 2, 'b') = '200' OR structured_metadata != '')"
        );
        assert_eq!(
            parsed_string_filter("__error__", MatchOp::Eq, "", &json_parser()),
            Err(ParsedFilterRefusal::ReservedName)
        );
        assert_eq!(
            parsed_string_filter(
                "a",
                MatchOp::Eq,
                "200",
                &targeted_logfmt(&[("a", "code"), ("b", "code")])
            ),
            Err(ParsedFilterRefusal::UndecidableSource)
        );
    }

    /// W3 (issue #507) — the three served fragments, byte for byte.
    #[test]
    fn a_parsed_name_filter_renders_the_specified_fragment() {
        assert_eq!(
            parsed_string_filter("level", MatchOp::Eq, "error", &json_parser())
                .expect("served")
                .as_sql(),
            r"(JSONType(body, 'level') != 'String' OR JSONExtractString(body, 'level') = 'error' OR structured_metadata != '')"
        );
        assert_eq!(
            parsed_string_filter("level", MatchOp::Neq, "error", &json_parser())
                .expect("served")
                .as_sql(),
            r"(JSONType(body, 'level') != 'String' OR JSONExtractString(body, 'level') != 'error' OR structured_metadata != '')"
        );
        // The logfmt form BRANCHES on the operator: the empty alternative
        // belongs to `=` and would drop a kept row under `!=`.
        assert_eq!(
            parsed_string_filter("level", MatchOp::Neq, "error", &logfmt_parser())
                .expect("served")
                .as_sql(),
            concat!(
                r#"(extractKeyValuePairs(body, '=', ' \t\r\n', "#,
                r#"'"'"#,
                r#")['level'] != 'error' OR position(body, '\\') > 0 "#,
                r#"OR structured_metadata != '')"#,
            )
        );
        assert_eq!(
            parsed_string_filter(
                "a",
                MatchOp::Eq,
                "err",
                &ParserStage::Regexp("(?P<a>[a-z]+)".to_string())
            )
            .expect("served")
            .as_sql(),
            "body LIKE '%err%'"
        );
        assert_eq!(
            parsed_numeric_filter("status", CompareOp::Gte, 500.0, &json_parser())
                .expect("served")
                .as_sql(),
            r"(JSONType(body, 'status') NOT IN ('Int64','UInt64','Double') OR JSONExtractFloat(body, 'status') >= 500.0 OR structured_metadata != '')"
        );
    }

    /// W3 (issue #507) — **a numeric threshold is a float literal, and
    /// that is not cosmetic.**
    ///
    /// Written bare, `9007199254740993` lexes as `UInt64` and is compared
    /// against a `Float64` exactly. Measured on 26.3.29.7:
    /// `toTypeName(9007199254740993)` is `UInt64`,
    /// `toTypeName(9007199254740993.0)` is `Float64`, and
    /// `9007199254740992.0 = 9007199254740993` is false — so the bare form
    /// returns no rows at that magnitude where the answer is two.
    ///
    /// The four values are chosen where the two readings differ by the
    /// least, on both sides of the point where they start to differ.
    #[test]
    fn a_numeric_threshold_renders_as_a_float_literal() {
        for (threshold, want) in [
            (500.0f64, "500.0"),
            (0.25, "0.25"),
            (9007199254740992.0, "9007199254740992.0"),
            (9007199254740993.0, "9007199254740992.0"),
            (9007199254740994.0, "9007199254740994.0"),
            // The smallest positive subnormal, written as its bits so no
            // decimal spelling is involved: `{:?}` renders it `5e-324`,
            // and the database reads `5e-324` back as the same double.
            // A string cast does not — `toFloat64('4.9406564584124654e-324')`
            // is `0` on 26.3.29.7 — which is why the literal is a decimal
            // and not a cast.
            (f64::from_bits(1), "5e-324"),
        ] {
            let sql = parsed_numeric_filter("status", CompareOp::Gte, threshold, &json_parser())
                .expect("served");
            assert!(
                sql.as_sql()
                    .contains(&format!("JSONExtractFloat(body, 'status') >= {want} OR")),
                "threshold {threshold} must render as `{want}`: {}",
                sql.as_sql()
            );
        }
    }

    /// W3 (issue #507) — every refusal, each with the input that reaches
    /// it and no other.
    #[test]
    fn a_parsed_name_filter_refuses_with_the_stated_reason() {
        let json = json_parser();
        let re = ParserStage::Regexp("(?P<a>.*)".to_string());
        // The two regular-expression operators are not served, because
        // our regex label-filter semantics already differ from the
        // reference and pushing them down would bind that difference into
        // a statement.
        for op in [MatchOp::Re, MatchOp::Nre] {
            assert_eq!(
                parsed_string_filter("level", op, "error", &json),
                Err(ParsedFilterRefusal::OperatorNotServed),
                "{op:?}"
            );
        }
        // A name with `_` can be produced by more than one raw key.
        assert_eq!(
            parsed_string_filter("trace_id", MatchOp::Eq, "x", &json),
            Err(ParsedFilterRefusal::AmbiguousName)
        );
        assert_eq!(
            parsed_numeric_filter("status_code", CompareOp::Gte, 500.0, &json),
            Err(ParsedFilterRefusal::AmbiguousName)
        );
        // The value probe serves `=` alone: for `!=` it would drop every
        // row holding the value anywhere, including a row where it sits
        // outside the capture and the capture differs.
        assert_eq!(
            parsed_string_filter("a", MatchOp::Neq, "v", &re),
            Err(ParsedFilterRefusal::OperatorNotServed)
        );
        assert!(
            parsed_string_filter("a", MatchOp::Eq, "v", &re).is_ok(),
            "the control: the probe serves `=` on the same input"
        );
        // A capture has no key-precise expression, so the numeric form has
        // nothing to compare.
        assert_eq!(
            parsed_numeric_filter("a", CompareOp::Gte, 500.0, &re),
            Err(ParsedFilterRefusal::NoKeyExpression)
        );
        assert_eq!(
            parsed_numeric_filter("status", CompareOp::Gte, 500.0, &logfmt_parser()),
            Err(ParsedFilterRefusal::NoKeyExpression)
        );
        // A non-finite threshold has no literal the database accepts.
        for threshold in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert_eq!(
                parsed_numeric_filter("status", CompareOp::Gt, threshold, &json),
                Err(ParsedFilterRefusal::ThresholdNotFinite)
            );
        }
        // A name a fragment may not render.
        for bad in ["1abc", "a-b", "", "a b"] {
            assert_eq!(
                parsed_string_filter(bad, MatchOp::Eq, "x", &json),
                Err(ParsedFilterRefusal::NameNotRenderable),
                "{bad:?}"
            );
        }
        // The controls: the refusals must not be reachable from an
        // ordinary filter.
        assert!(parsed_string_filter("level", MatchOp::Eq, "error", &json).is_ok());
        assert!(parsed_numeric_filter("status", CompareOp::Gte, 500.0, &json).is_ok());
    }

    /// W3 (issue #507), condition 6 — the metadata column is named in one
    /// private constant, and the two public ways to name it both render
    /// the bare column.
    #[test]
    fn the_metadata_column_is_named_in_one_place() {
        assert_eq!(MetadataTerm::Project.as_sql(), "structured_metadata");
        assert_eq!(MetadataTerm::Group.as_sql(), "structured_metadata");
        assert_eq!(
            metadata_non_empty_guard().as_sql(),
            "structured_metadata != ''"
        );
    }
    // -----------------------------------------------------------------
    // Issue #544 — the structured-metadata label filter
    // -----------------------------------------------------------------

    /// A selection of `n` fingerprints, spread so no two are adjacent.
    fn fps(count: usize) -> Vec<FpLiteral> {
        (0..count as u128)
            .map(|i| Fingerprint::from_raw(18_000_000_000_000_000_000 + i * 7_919).sql_literal())
            .collect()
    }

    fn classes<'a>(
        selected: &'a [FpLiteral],
        stream_label: &'a [FpLiteral],
        stream_label_true: &'a [FpLiteral],
        unsuffixed: &'a [FpLiteral],
        direct: &'a [FpLiteral],
        base_name: Option<&'a str>,
    ) -> MetadataNameClasses<'a> {
        MetadataNameClasses {
            selected,
            stream_label,
            stream_label_true,
            unsuffixed,
            direct,
            base_name,
        }
    }

    const TRACE_ID: &str = "740e2a1b9c3d4f5061728394a5b6c7d8";

    /// Issue #544 AC1 — **the two collapsed forms are exactly 87 and 1
    /// bytes, at any stream count.**
    ///
    /// The ordinary shape (no selected stream carries the name) and the
    /// uniform stream-label shape are the two every query in the design
    /// record's corpus takes, and neither may carry a fingerprint list:
    /// a list would put up to 100,000 literals into the statement text for
    /// a predicate that does not need one.
    #[test]
    fn the_collapsed_metadata_fragments_are_87_and_1_bytes() {
        for count in [3usize, 100_000] {
            let sel = fps(count);
            let (ordinary, complement) = metadata_string_filter(
                "trace_id",
                MatchOp::Eq,
                TRACE_ID,
                classes(&sel, &[], &[], &[], &sel, None),
                MAX_METADATA_FRAGMENT_BYTES,
            )
            .expect("the ordinary shape renders");
            assert_eq!(
                ordinary.as_sql(),
                "JSONExtractString(structured_metadata, 'trace_id') = \
                 '740e2a1b9c3d4f5061728394a5b6c7d8'",
                "the ordinary shape at {count} fingerprints"
            );
            assert_eq!(
                ordinary.as_sql().len(),
                87,
                "ordinary, {count} fingerprints"
            );
            assert_eq!(complement, Some(ComplementClass::Direct));

            let (uniform, complement) = metadata_string_filter(
                "env",
                MatchOp::Eq,
                "prod",
                classes(&sel, &sel, &sel, &[], &[], None),
                MAX_METADATA_FRAGMENT_BYTES,
            )
            .expect("the uniform stream-label shape renders");
            assert_eq!(
                uniform.as_sql(),
                "1",
                "uniform verdict at {count} fingerprints"
            );
            assert_eq!(uniform.as_sql().len(), 1, "uniform, {count} fingerprints");
            assert_eq!(complement, Some(ComplementClass::StreamLabel));

            // …and the uniformly-FALSE verdict is the other constant.
            let (none_pass, _) = metadata_string_filter(
                "env",
                MatchOp::Eq,
                "prod",
                classes(&sel, &sel, &[], &[], &[], None),
                MAX_METADATA_FRAGMENT_BYTES,
            )
            .expect("renders");
            assert_eq!(
                none_pass.as_sql(),
                "0",
                "uniformly false, {count} fingerprints"
            );
        }
    }

    /// Issue #544 AC2 — **the three classes partition the selected set**,
    /// and a render over a partition that is not one is refused rather
    /// than emitted.
    ///
    /// The complement arm's `NOT IN` list is every other class in full, so
    /// a fingerprint in none of the three would be decided by the wrong
    /// expression — a wrong row, in either direction.
    #[test]
    fn the_three_classes_partition_the_selected_fingerprints() {
        let sel = fps(9);
        let (streams, unsuffixed, direct) = (&sel[0..3], &sel[3..6], &sel[6..9]);
        let ok = metadata_string_filter(
            "env_extracted",
            MatchOp::Eq,
            "x",
            classes(
                &sel,
                streams,
                &streams[0..1],
                unsuffixed,
                direct,
                Some("env"),
            ),
            MAX_METADATA_FRAGMENT_BYTES,
        );
        assert!(ok.is_ok(), "a true partition renders: {ok:?}");

        // One fingerprint missing from every class.
        let short: Vec<FpLiteral> = direct[..2].to_vec();
        assert_eq!(
            metadata_string_filter(
                "env_extracted",
                MatchOp::Eq,
                "x",
                classes(
                    &sel,
                    streams,
                    &streams[0..1],
                    unsuffixed,
                    &short,
                    Some("env")
                ),
                MAX_METADATA_FRAGMENT_BYTES,
            ),
            Err(MetadataFilterRefusal::ClassesDoNotPartition),
            "a fingerprint in no class"
        );
        // One fingerprint in two classes at once.
        let both: Vec<FpLiteral> = direct
            .iter()
            .chain(streams.iter().take(1))
            .copied()
            .collect();
        assert_eq!(
            metadata_string_filter(
                "env_extracted",
                MatchOp::Eq,
                "x",
                classes(
                    &sel,
                    streams,
                    &streams[0..1],
                    unsuffixed,
                    &both,
                    Some("env")
                ),
                MAX_METADATA_FRAGMENT_BYTES,
            )
            .map(|_| ()),
            Err(MetadataFilterRefusal::ClassesDoNotPartition),
            "a fingerprint in two classes"
        );
        // A passing fingerprint that is not in the stream-label class.
        assert_eq!(
            metadata_string_filter(
                "env_extracted",
                MatchOp::Eq,
                "x",
                classes(
                    &sel,
                    streams,
                    &direct[0..1],
                    unsuffixed,
                    direct,
                    Some("env")
                ),
                MAX_METADATA_FRAGMENT_BYTES,
            )
            .map(|_| ()),
            Err(MetadataFilterRefusal::ClassesDoNotPartition),
            "a passing fingerprint outside its class"
        );
    }

    /// Issue #544 AC3 — **the encoding chosen is the shortest admissible
    /// render**, a non-uniform stream-label class is never offered as the
    /// complement, and a tie goes to the class earliest in the fixed
    /// order.
    #[test]
    fn the_encoding_is_the_shortest_admissible_render() {
        let sel = fps(12);
        // Every admissible complement, rendered independently here, so the
        // expectation is not the renderer's own answer echoed back.
        /// `(name, stream_label, stream_label_true, unsuffixed, direct,
        /// the complement the renderer must choose)`, by index into
        /// `sel`.
        type Case = (
            &'static str,
            &'static [usize],
            &'static [usize],
            &'static [usize],
            &'static [usize],
            Option<ComplementClass>,
        );
        let cases: &[Case] = &[
            // a non-uniform stream-label class with a larger direct class:
            // the stream-label class cannot be the `else`, so `Direct` is.
            (
                "env",
                &[0, 1],
                &[0],
                &[],
                &[2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
                Some(ComplementClass::Direct),
            ),
            // the same shape with the classes swapped: the stream-label
            // class is the largest and still cannot be the `else`, and
            // with only two fingerprints in the direct class the form
            // with NO complement at all is shorter than making that class
            // the `else` — the `NOT IN` would have to list all ten.
            (
                "env",
                &[2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
                &[2],
                &[],
                &[0, 1],
                None,
            ),
            // a UNIFORM stream-label class may be the `else`.
            (
                "env",
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
                &[],
                &[10, 11],
                Some(ComplementClass::StreamLabel),
            ),
            // one non-empty class: no fingerprint test at all.
            (
                "trace_id",
                &[],
                &[],
                &[],
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
                Some(ComplementClass::Direct),
            ),
        ];
        for (name, streams, a_true, unsuffixed, direct, want) in cases {
            let pick = |ix: &[usize]| -> Vec<FpLiteral> { ix.iter().map(|i| sel[*i]).collect() };
            let (streams, a_true, unsuffixed, direct) =
                (pick(streams), pick(a_true), pick(unsuffixed), pick(direct));
            let base = if unsuffixed.is_empty() {
                None
            } else {
                Some("env")
            };
            let (fragment, complement) = metadata_string_filter(
                name,
                MatchOp::Eq,
                "prod",
                classes(&sel, &streams, &a_true, &unsuffixed, &direct, base),
                MAX_METADATA_FRAGMENT_BYTES,
            )
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
            assert_eq!(
                complement,
                *want,
                "{name}: complement, rendered {}",
                fragment.as_sql()
            );
            // …and it really is the shortest of the admissible ones.
            let a_uniform = a_true.len() == streams.len() || a_true.is_empty();
            let mut shortest = fragment.as_sql().len();
            for which in [
                ComplementClass::StreamLabel,
                ComplementClass::Unsuffixed,
                ComplementClass::Direct,
            ] {
                let list = match which {
                    ComplementClass::StreamLabel => &streams,
                    ComplementClass::Unsuffixed => &unsuffixed,
                    ComplementClass::Direct => &direct,
                };
                if list.is_empty() {
                    continue;
                }
                if matches!(which, ComplementClass::StreamLabel) && !a_uniform {
                    assert_ne!(
                        complement,
                        Some(ComplementClass::StreamLabel),
                        "{name}: a NON-UNIFORM stream-label class was offered as the complement"
                    );
                    continue;
                }
                let rendered = render_encoding(
                    name,
                    "=",
                    "prod",
                    &classes(&sel, &streams, &a_true, &unsuffixed, &direct, base),
                    Some(which),
                    a_true.len() == streams.len(),
                );
                shortest = shortest.min(rendered.len());
            }
            shortest = shortest.min(
                render_encoding(
                    name,
                    "=",
                    "prod",
                    &classes(&sel, &streams, &a_true, &unsuffixed, &direct, base),
                    None,
                    a_true.len() == streams.len(),
                )
                .len(),
            );
            assert_eq!(
                fragment.as_sql().len(),
                shortest,
                "{name}: the chosen encoding is not the shortest admissible one"
            );
        }
    }

    /// Issue #544 AC17 — **the complement's `NOT IN` list is every other
    /// class in full**, never the fingerprints the other arms happened to
    /// render.
    ///
    /// With no passing stream-label fingerprint the stream-label arm
    /// vanishes. A list built from the rendered arms is then `NOT IN ()`,
    /// which admits the stream-label fingerprints into the metadata arm —
    /// where the key is read directly and the stream label that should
    /// have won is ignored. Measured on `{app="mix"} | env="fromSM2"`:
    /// the rule's render returns the one row the evaluator keeps, the
    /// arms-only render returns two.
    ///
    /// **This has to be asserted on the SQL, and the live suite cannot do
    /// it.** The client pipeline re-runs the label filter over whatever
    /// comes back, so a predicate that is too WIDE is invisible in the
    /// response — measured: with the arms-only list applied, the live
    /// answers are unchanged on all 32 lowered queries. That is the
    /// mitigation working, and it is why the rule needs a check that
    /// reads the rendered text.
    #[test]
    fn the_complement_excludes_every_other_class_not_only_the_rendered_arms() {
        let sel = fps(3);
        let (fragment, complement) = metadata_string_filter(
            "env",
            MatchOp::Eq,
            "fromSM2",
            // fp0 carries `env` as a stream label whose value is not
            // `fromSM2`, so nothing in the stream-label class passes.
            classes(&sel, &sel[0..1], &[], &[], &sel[1..3], None),
            MAX_METADATA_FRAGMENT_BYTES,
        )
        .expect("renders");
        assert_eq!(complement, Some(ComplementClass::Direct));
        let (sql, excluded) = (fragment.as_sql(), pulsus_model::FpSet(&sel[0..1]));
        assert!(
            sql.contains(&format!("fingerprint NOT IN ({excluded})")),
            "the complement must exclude the stream-label class in full: {sql}"
        );
        assert!(
            !sql.contains("NOT IN ()"),
            "an empty exclusion admits the stream-label class: {sql}"
        );
    }

    /// Issue #544 AC11 — **the documented statement is the emitted
    /// statement.** The bare fragment for the single-`trace_id` query with
    /// no colliding stream is character for character what
    /// `docs/query-to-sql.md` prints.
    #[test]
    fn the_bare_metadata_fragment_matches_the_design_record() {
        let sel = fps(4);
        let (fragment, _) = metadata_string_filter(
            "trace_id",
            MatchOp::Eq,
            TRACE_ID,
            classes(&sel, &[], &[], &[], &sel, None),
            MAX_METADATA_FRAGMENT_BYTES,
        )
        .expect("renders");
        let sql = fragment.as_sql();
        let doc = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/query-to-sql.md"),
        )
        .expect("docs/query-to-sql.md");
        assert!(
            doc.contains(sql),
            "docs/query-to-sql.md does not print the emitted fragment.\n  emitted: {sql}"
        );
    }

    /// Issue #544 — the budget is a refusal, and the caller falls back.
    #[test]
    fn a_render_past_the_budget_is_refused_rather_than_truncated() {
        let sel = fps(1_000);
        let first_half: Vec<FpLiteral> = sel[..500].to_vec();
        let second_half: Vec<FpLiteral> = sel[500..].to_vec();
        let full = metadata_string_filter(
            "env",
            MatchOp::Eq,
            "prod",
            classes(
                &sel,
                &first_half,
                &first_half[..250],
                &[],
                &second_half,
                None,
            ),
            MAX_METADATA_FRAGMENT_BYTES,
        )
        .expect("renders inside the budget");
        let len = full.0.as_sql().len();
        assert_eq!(
            metadata_string_filter(
                "env",
                MatchOp::Eq,
                "prod",
                classes(
                    &sel,
                    &first_half,
                    &first_half[..250],
                    &[],
                    &second_half,
                    None
                ),
                len - 1,
            )
            .map(|_| ()),
            Err(MetadataFilterRefusal::FragmentTooLarge),
            "one byte under the render's own length"
        );
    }

    /// Issue #544 — every refusal the metadata cell states, by operator
    /// and by name.
    #[test]
    fn the_metadata_cell_refuses_what_it_says_it_refuses() {
        for (name, op) in [("trace_id", MatchOp::Re), ("trace_id", MatchOp::Nre)] {
            assert_eq!(
                metadata_leaf_is_servable(name, op),
                Err(MetadataFilterRefusal::OperatorNotServed),
                "{name} {op:?}"
            );
        }
        for name in ["__error__", "__error_details__", "__error___extracted"] {
            assert_eq!(
                metadata_leaf_is_servable(name, MatchOp::Eq),
                Err(MetadataFilterRefusal::ReservedName),
                "{name}"
            );
        }
        for name in ["9lives", "a.b", "a-b", ""] {
            assert_eq!(
                metadata_leaf_is_servable(name, MatchOp::Eq),
                Err(MetadataFilterRefusal::NameNotRenderable),
                "{name}"
            );
        }
        assert_eq!(metadata_leaf_is_servable("trace_id", MatchOp::Eq), Ok(()));
        assert_eq!(metadata_leaf_is_servable("trace_id", MatchOp::Neq), Ok(()));
    }

    /// N2 (issue #624): the sliding statement's per-line grid cover, and
    /// each way it refuses.
    #[test]
    fn the_sliding_cover_is_its_symbols_and_refuses_what_it_cannot_render() {
        const START: i64 = 1_700_000_000_000_000_000;
        const STEP: i64 = 60_000_000_000;
        const RANGE: i64 = 150_000_000_000;
        const END: i64 = START + 3_600_000_000_000;
        // (a) N1's inputs: a = s - 3 * step, a_r = a - range, q = 3, kmax 60.
        let cover = sliding_cover(START - RANGE, START, END, STEP, RANGE).expect("renderable");
        assert_eq!(
            cover.lo.as_sql(),
            "greatest(intDiv(timestamp_ns - 1699999820000000000 + 59999999999, 60000000000) - 3, 0)"
        );
        assert_eq!(
            cover.hi.as_sql(),
            "least(intDiv(timestamp_ns - 1699999670000000000 + 59999999999, 60000000000) - 4, 60)"
        );
        assert_eq!((cover.kmax, cover.kend), (60, 61));
        // (b) a step that is not positive.
        assert_eq!(
            sliding_cover(START - RANGE, START, END, 0, RANGE),
            Err(BucketGridRefusal::StepNotPositive)
        );
        // (c) a range that is not positive.
        assert_eq!(
            sliding_cover(START, START, END, STEP, 0),
            Err(BucketGridRefusal::RangeNotPositive)
        );
        // (d) the saturated inclusive scan: `s - r` underflowed, so `a` does.
        let low = i64::MIN + 100_000_000_000;
        assert_eq!(
            sliding_cover(i64::MIN, low, low + 3_600_000_000_000, STEP, RANGE),
            Err(BucketGridRefusal::WouldOverflow)
        );
        // (e) `a` is exactly `i64::MIN`, so `a_r` is below it.
        let big = 1i64 << 62;
        assert_eq!(
            sliding_cover(-(big + 1), 0, 0, big, big + 1),
            Err(BucketGridRefusal::WouldOverflow)
        );
        // (f) an end before the start: floor, not truncation, so no point.
        let empty = sliding_cover(-STEP, 0, -1, STEP, STEP).expect("an empty grid renders");
        assert_eq!((empty.kmax, empty.kend), (-1, 0));
        // (g) a scan start below the anchor.
        let anchor = START - 3 * STEP;
        assert_eq!(
            sliding_cover(anchor - 1, START, END, STEP, RANGE),
            Err(BucketGridRefusal::AnchorAboveScanStart)
        );
    }

    /// T7.0 (issue #624, part 7): the mint classifies the filter it is
    /// given. A filter that keeps every line renders `1`, one that drops
    /// every line renders `0`, and a positive `or` group loses the
    /// alternatives that keep every line. A pattern that does not compile is
    /// refused before it is classified, as today.
    #[test]
    fn the_line_filter_mint_classifies_filters_that_cannot_exclude_a_line() {
        let lf = |op: LineFilterOp, alts: &[&str]| LineFilter {
            op,
            head: LineMatch::Text(alts[0].to_string()),
            or_matches: alts[1..]
                .iter()
                .map(|a| LineMatch::Text(a.to_string()))
                .collect(),
        };
        let mut failures = Vec::new();
        for (filter, want) in [
            (lf(LineFilterOp::Contains, &[""]), "1"),
            (lf(LineFilterOp::NotContains, &[""]), "0"),
            (lf(LineFilterOp::Regex, &["(?i)"]), "1"),
            (lf(LineFilterOp::NotRegex, &[".*|.*"]), "0"),
            (lf(LineFilterOp::Contains, &["", "x"]), "body LIKE '%x%'"),
            (
                lf(LineFilterOp::Regex, &[".*||||", "x"]),
                "match(body, 'x')",
            ),
            (lf(LineFilterOp::NotContains, &["", "x"]), "0"),
        ] {
            match line_filter(&filter) {
                Ok(got) if got.as_sql() == want => {}
                other => failures.push(format!("{filter}: {other:?}, expected {want}")),
            }
        }
        // Guard: refused as today, before any classification.
        let refused = line_filter(&lf(LineFilterOp::Regex, &["(?x)"]));
        if !matches!(refused, Err(PipelineError::BadRegex(_))) {
            failures.push(format!("|~ \"(?x)\": {refused:?}, expected the refusal"));
        }
        assert!(
            failures.is_empty(),
            "{} row(s) differ:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }

    /// Issue #873, T10: an `ip(…)` alternative renders the test
    /// `ip::line_has_ip_in` makes: an address found in the line, of the
    /// range's family, between its two ends.
    #[test]
    fn an_ip_line_filter_renders_the_addresses_found_in_the_line() {
        let ip = |spec: &str| LineMatch::Ip(spec.to_string());
        let filter = |op, head, or_matches| LineFilter {
            op,
            head,
            or_matches,
        };
        let four = "arrayExists(found -> (isIPv4String(found) AND toIPv4OrDefault(found) BETWEEN \
                    toIPv4('10.0.0.0') AND toIPv4('10.255.255.255')), \
                    extractAll(body, '[0-9]{1,3}(?:[.][0-9]{1,3}){3}'))";
        let six = "arrayExists(found -> (isIPv6String(found) AND toIPv6OrDefault(found) BETWEEN \
                   toIPv6('2001:db8::') AND toIPv6('2001:db8:ffff:ffff:ffff:ffff:ffff:ffff')), \
                   extractAll(body, '[A-Fa-f0-9]{0,4}(?::[A-Fa-f0-9]{0,4}){2,}'))";
        let word = "hasToken(upperUTF8(lowerUTF8(body)), upperUTF8(lowerUTF8('bank')))";
        for (line, want) in [
            (
                filter(LineFilterOp::Contains, ip("10.0.0.0/8"), vec![]),
                four.to_string(),
            ),
            (
                filter(LineFilterOp::Contains, ip("2001:db8::/32"), vec![]),
                six.to_string(),
            ),
            (
                filter(LineFilterOp::NotContains, ip("10.0.0.0/8"), vec![]),
                format!("NOT ({four})"),
            ),
            (
                filter(
                    LineFilterOp::Contains,
                    LineMatch::Words(vec!["bank".to_string()]),
                    vec![ip("10.0.0.0/8")],
                ),
                format!("(({word}) OR ({four}))"),
            ),
        ] {
            assert_eq!(
                line_filter(&line).expect("a well-formed range").as_sql(),
                want,
                "{line}"
            );
        }
        let refused = line_filter(&filter(LineFilterOp::Contains, ip("nope"), vec![]));
        assert!(
            matches!(refused, Err(PipelineError::BadIpFilter(_))),
            "{refused:?}"
        );
    }
}
