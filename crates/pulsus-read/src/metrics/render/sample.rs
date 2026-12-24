//! Pure fetch SQL builders for the issue #31 sample fetch — the §2.3 fetch
//! shape. Every function here is `data -> String`: no `ChClient`, no I/O,
//! snapshot-testable without a database (mirrors [`super::super::sql`]'s own
//! contract for the label-cache fallback subquery).
//!
//! **Left-open right-closed window, always:** `unix_milli > lower_excl_ms
//! AND unix_milli <= upper_incl_ms` — edge case 1 (AC), asserted directly
//! in this module's tests and again end-to-end in
//! `tests/query_log_gates.rs`… no, in the SQL-plan snapshot tests
//! (`tests/metrics_sql_snapshots.rs`).
//!
//! **No metric name reaches a sample statement** (issue #623): the sample
//! tables are keyed `(org_id, fingerprint, unix_milli)`, no name in it,
//! so every read is an exact ID list (or the fallback's ID sub-query) and
//! a time range. The one string literal here is [`names_predicate`]'s, for
//! the explained read. Fingerprints enter as [`FpLiteral`]s and render as
//! `'<decimal>'` set elements (issue #399; no escaping surface — they come from
//! [`super::super::labels::Resolution::Fingerprints`] or a resolved
//! `SqlFallback`, never from unescaped user text). No function in this
//! module takes a `Fingerprint`: the mint is upstream, which is what makes
//! "every fingerprint in this module's SQL is exact" a property of the
//! signatures rather than of the bodies (issue #498). The `SqlFallback`
//! variant ([`sample_fetch_subquery`]) inlines #30's already-injection-safe
//! sub-query verbatim as `fingerprint IN ( <subquery> )` — the sub-query's
//! own escaping (including the `?`→`??` placeholder-doubling contract for
//! its `match(...)` regex predicates) is [`super::super::sql`]'s concern, not
//! re-applied here; issue #31's `MetricsEngine` applies the doubling once,
//! at the execution boundary, exactly as `logql::exec` does for its own
//! regex SQL.

use pulsus_model::{FpLiteral, Tenant};

use super::super::compiled::CompiledQuery;
use super::Statement;
use super::names::{Col, Set, has, has_decl, member};
use super::tenancy::{TenantLit, sql_text, table_read};
use crate::logql::escape::ch_string;

// ---------------------------------------------------------------------
// The predicate fragments (issue #548)
// ---------------------------------------------------------------------
//
// One producer per fragment, used by the statement builders below AND by
// `super::super::compile::selector_pred`, which expresses the same read in the
// compile core's predicate lattice. Two producers for one predicate is
// how a plan comes to describe a statement the engine does not send.
//
// **No fragment carries statement layout.** Each renders one clause's
// text and nothing else: the newlines, the `WHERE` keyword
// and the two-space continuation are the builders' business, which is
// what keeps the rendered statements byte-identical to the ones this
// module rendered before the fragments existed (issue #548 criterion 1).

/// `metric_name IN ('a', 'b')` — the fan-out's metric names, which its
/// explained read states beside the sample predicates (issue #548); no
/// sample statement carries it (issue #623).
pub fn names_predicate(metric_names: &[String]) -> String {
    let name_list = metric_names
        .iter()
        .map(|n| ch_string(n))
        .collect::<Vec<_>>()
        .join(", ");
    format!("metric_name IN ({name_list})")
}

/// `unix_milli > A AND unix_milli <= B` — left-open right-closed, always.
/// At its exact length.
pub fn window_predicate(lower_excl_ms: i64, upper_incl_ms: i64) -> String {
    super::tenancy::sql_text(format_args!(
        "{}",
        sample_window((lower_excl_ms, upper_incl_ms))
    ))
}

/// Issue #989 step 6.1: the one writer of the raw sample window,
/// `unix_milli > {lo} AND unix_milli <= {hi}`.
pub fn sample_window(window: (i64, i64)) -> impl std::fmt::Display {
    window_over("unix_milli", window)
}

/// [`sample_window`] over the time column as a statement names it.
pub fn window_over(col: &'static str, (lo, hi): (i64, i64)) -> impl std::fmt::Display {
    std::fmt::from_fn(move |f| write!(f, "{col} > {lo} AND {col} <= {hi}"))
}

/// The window for one interval; for more, `((w1) OR (w2) …)`; `0` for none
/// (issue #18). At its exact length.
pub fn intervals_predicate(within: &[(i64, i64)]) -> String {
    match within {
        [] => "0".to_string(),
        [one] => super::tenancy::sql_text(format_args!("{}", sample_window(*one))),
        many => super::tenancy::sql_text(format_args!(
            "({})",
            std::fmt::from_fn(|f| {
                for (k, w) in many.iter().enumerate() {
                    if k > 0 {
                        f.write_str(" OR ")?;
                    }
                    write!(f, "({})", sample_window(*w))?;
                }
                Ok(())
            })
        )),
    }
}

/// `fingerprint IN ('101', '205')` — the resolved fingerprint set, in the
/// set form (issue #399).
pub fn fingerprints_predicate(fps: &[FpLiteral]) -> String {
    member(Col::Fp, Set::Literals(fps)).text()
}

/// `fingerprint IN (\n<subquery>\n  )` — the degraded-cache path's
/// inlined series selection, layout included because the sub-query is
/// rendered on its own lines.
pub fn subquery_predicate(subquery: &str) -> String {
    member(Col::Fp, Set::Lookup(subquery)).close("  ").text()
}

/// The row order of a float read: floats of one millisecond by their value
/// bits.
const FLOAT_ORDER: &str = "ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)";
/// The row order of a histogram read.
const HIST_ORDER: &str = "ORDER BY fingerprint, unix_milli";

/// The one text of a read of one sample table: `columns` of the rows in
/// `window` whose series `series` tests.
fn sample_text(
    tenant: &Tenant,
    table: &str,
    columns: &str,
    window: &str,
    series: &str,
    order: &str,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(table, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, unix_milli, {columns}\nFROM {}\nWHERE {} AND {window}\n  AND {series}\n{order}",
        r.from(),
        r.org()
    ))
}

/// The §2.3 fast-path fetch: an explicit, sorted `fingerprint IN (...)`
/// list. Callers pre-sort/dedup `fps` (the resolver's own contract); this
/// function renders whatever order it is given, unmodified — snapshot
/// stability is the caller's responsibility, not re-derived here.
pub fn sample_fetch(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let fps = fingerprints_predicate(fps);
    sample_text(tenant, table, "value", &window, &fps, FLOAT_ORDER)
}

/// [`sample_fetch`] over each interval of `within`: with one interval its
/// text is `sample_fetch`'s exactly.
pub fn sample_fetch_within(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    within: &[(i64, i64)],
) -> String {
    let window = intervals_predicate(within);
    let fps = fingerprints_predicate(fps);
    sample_text(tenant, table, "value", &window, &fps, FLOAT_ORDER)
}

/// The over-cap / `SqlFallback` variant: `subquery` (#30's
/// `historical_series_subquery` output, already injection-safe) inlined
/// verbatim as `fingerprint IN ( <subquery> )` — never a materialized
/// giant `IN` list (edge case 6, AC).
pub fn sample_fetch_subquery(
    tenant: &Tenant,
    table: &str,
    subquery: &str,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let sub = subquery_predicate(subquery);
    sample_text(tenant, table, "value", &window, &sub, FLOAT_ORDER)
}

/// The issue #85 (M6-08c) multi-metric fan-out fetch: ONE query for a
/// name-less/regex-`__name__` selector's whole resolved ID set,
/// `fingerprint IN (<matched IDs>)` — the key column after the tenant,
/// never a global unfiltered sample scan. An ID names one series (issue
/// #623), so rows group by ID ([`super::super::sample_rows::MultiSampleRow`]) and
/// take their names from the resolution.
pub fn sample_fetch_multi(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Result<String, crate::logql::TooBroadReason> {
    let fps = FittedSet::of(fps.to_vec())?;
    Ok(multi_float_text(
        tenant,
        table,
        &fps,
        lower_excl_ms,
        upper_incl_ms,
    ))
}

/// Issue #989 step 9b-2: a multi-name read's resolved IDs, under the 8 MiB
/// preflight: the one place a fan-out is refused for its set, when the set
/// is made; its builders take the set as checked.
#[derive(Debug)]
pub(in crate::metrics) struct FittedSet(Vec<FpLiteral>);

impl FittedSet {
    pub(in crate::metrics) fn of(
        fps: Vec<FpLiteral>,
    ) -> Result<FittedSet, crate::logql::TooBroadReason> {
        crate::querytext::ensure_fingerprint_set_fits(&pulsus_model::FpSet(&fps))?;
        Ok(FittedSet(fps))
    }

    pub(in crate::metrics) fn literals(&self) -> &[FpLiteral] {
        &self.0
    }
}

/// [`sample_fetch_multi`]'s text over a checked set.
pub(in crate::metrics) fn multi_float_text(
    tenant: &Tenant,
    table: &str,
    fps: &FittedSet,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let fps = fingerprints_predicate(fps.literals());
    sample_text(tenant, table, "value", &window, &fps, FLOAT_ORDER)
}

/// How a paired read names its series (#835 addendum): a literal list, or
/// an ID statement inlined as a sub-query.
#[derive(Debug, Clone, Copy)]
pub enum PairedSeries<'a> {
    List(&'a [FpLiteral]),
    Ids(&'a str),
}

/// #835 addendum: one statement holding a read's float part (`arm` 3) and
/// its histogram part (`arm` 1), each with today's predicate (the float
/// part's text is [`sample_fetch`]'s, the histogram part's
/// [`hist_sample_fetch`]'s with every column `hs.`) and its own order.
pub fn paired_fetch(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    series: PairedSeries<'_>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    paired_fetch_as(
        tenant,
        samples_table,
        hist_table,
        series,
        lower_excl_ms,
        upper_incl_ms,
        super::routed::HIST_TUPLE,
        "",
        "",
    )
}

/// [`paired_fetch`]'s text with `tuple` as the histogram tuple type,
/// `hist_tail` after the histogram columns, and `guard`, when not empty,
/// as a line before each branch's `ORDER BY` (issue #904 part 5).
#[allow(clippy::too_many_arguments)]
fn paired_fetch_as(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    series: PairedSeries<'_>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    tuple: &str,
    hist_tail: &str,
    guard: &str,
) -> String {
    let lit = TenantLit::of(tenant);
    let samples = table_read(samples_table, None, &lit);
    let hist = table_read(hist_table, Some("hs"), &lit);
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let hist_window = window_over("hs.unix_milli", (lower_excl_ms, upper_incl_ms));
    let (float_series, hist_series) = match series {
        PairedSeries::List(fps) => (
            fingerprints_predicate(fps),
            member(Col::Hs, Set::Literals(fps)),
        ),
        PairedSeries::Ids(ids) => (
            subquery_predicate(ids),
            member(Col::Hs, Set::Lookup(ids)).close("  "),
        ),
    };
    let hist_columns = HIST_VALUE_COLUMNS
        .split(", ")
        .map(|c| format!("hs.{}", c.trim()))
        .collect::<Vec<_>>()
        .join(", ");
    let guard = if guard.is_empty() {
        String::new()
    } else {
        format!("\n{guard}")
    };
    sql_text(format_args!(
        "(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array({tuple})') AS h\n\
FROM {samples_from}\n\
WHERE {samples_org} AND {window}\n  AND {float_series}{guard}\n\
{FLOAT_ORDER})\n\
UNION ALL\n\
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST(({hist_columns}{hist_tail}), '{tuple}')]\n\
FROM {hist_from}\n\
WHERE {hist_org} AND {hist_window}\n  AND {hist_series}{guard}\n\
ORDER BY hs.fingerprint, hs.unix_milli)",
        samples_from = samples.from(),
        samples_org = samples.org(),
        hist_from = hist.from(),
        hist_org = hist.org(),
    ))
}

/// Issue #904 part 5: a read naming its series by the ID statement `ids`,
/// and its series' labels, as one statement: [`paired_fetch`]'s two
/// branches with [`super::routed::HIST_TUPLE_L`] for the tuple type and
/// `''` as the added element, then a branch tagged `arm` 2 reading
/// `labels_sql` with `label_text` as each series' added element. With
/// `guard = Some(cap)` (`info()`'s metadata selector) both sample branches
/// read nothing over `cap` series, and the labels are capped at `cap + 1`.
#[allow(clippy::too_many_arguments)]
pub fn labelled_paired_fetch(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    ids: &str,
    labels_sql: &str,
    label_text: &str,
    guard: Option<u64>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    use super::routed::HIST_TUPLE_L;
    // `info()`'s cap, checked inside both sample branches before they read
    // (D5): over it the filter is the constant `0`.
    // The count also comes back on its own row, `arm` 4: the reader judges
    // the cap on the series IDs, not the label rows (addendum 2, note 5).
    // A scalar sub-query is `Nullable`; `ifNull` keeps the column `Int64`.
    let (guard_line, labels_limit, count_branch) = match guard {
        Some(cap) => {
            let probe = super::series::info_series_cardinality_probe(ids, cap);
            (
                format!("  AND (SELECT count() FROM (\n{probe}\n)) <= {cap}"),
                format!("\nLIMIT {}", super::series::one_past(cap)),
                format!(
                    "\nUNION ALL\n(SELECT toUInt8(4), toUInt128(0), toInt64(ifNull((SELECT count() FROM (\n{probe}\n)), 0)), 0., CAST([], 'Array({HIST_TUPLE_L})'))"
                ),
            )
        }
        None => (String::new(), String::new(), String::new()),
    };
    let paired = paired_fetch_as(
        tenant,
        samples_table,
        hist_table,
        PairedSeries::Ids(ids),
        lower_excl_ms,
        upper_incl_ms,
        HIST_TUPLE_L,
        ", ''",
        &guard_line,
    );
    sql_text(format_args!(
        "{paired}\n\
UNION ALL\n\
(SELECT toUInt8(2), fingerprint, toInt64(0), 0., [CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], 0, {label_text}), '{HIST_TUPLE_L}')]\n\
FROM (\n\
{labels_sql}{labels_limit}\n\
)){count_branch}"
    ))
}

/// Issue #904 part 4: one listed read of a request — its sorted series and
/// its `(lower_excl, upper_incl]` window.
pub struct PairedPart<'a> {
    pub fps: &'a [FpLiteral],
    pub lower_excl_ms: i64,
    pub upper_incl_ms: i64,
}

/// Issue #904 part 4: a request's listed reads as one statement — one
/// float branch and one histogram branch, each with [`paired_fetch`]'s
/// columns and order, each scanning every window's series over that window
/// once. Every row is returned once; the reader assigns it to each read
/// that holds its series and whose window holds its time.
///
/// The windows are numbered `w` in first-appearance order; `ids{w}` is the
/// ascending union of its reads' series. The lists are rendered once, in
/// one `WITH` in front of the float branch; `enable_global_with_statement`
/// (on by default) carries it into the histogram branch.
pub fn paired_fetch_merged(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    parts: &[PairedPart<'_>],
) -> String {
    use std::collections::BTreeMap;

    use super::routed::HIST_TUPLE;
    let lit = TenantLit::of(tenant);
    let samples = table_read(samples_table, None, &lit);
    let hist = table_read(hist_table, Some("hs"), &lit);
    let hist_columns = HIST_VALUE_COLUMNS
        .split(", ")
        .map(|c| format!("hs.{}", c.trim()))
        .collect::<Vec<_>>()
        .join(", ");
    // Each window and the reads of it, by series: bit `k` for read `k`;
    // only the keys, each window's series, reach the statement.
    let mut windows: Vec<((i64, i64), BTreeMap<FpLiteral, u64>)> = Vec::new();
    for (k, part) in parts.iter().enumerate() {
        let window = (part.lower_excl_ms, part.upper_incl_ms);
        let at = match windows.iter().position(|(w, _)| *w == window) {
            Some(at) => at,
            None => {
                windows.push((window, BTreeMap::new()));
                windows.len() - 1
            }
        };
        for lit in part.fps {
            *windows[at].1.entry(*lit).or_default() |= 1u64 << k;
        }
    }
    let ids = |series: &BTreeMap<FpLiteral, u64>| {
        render_fingerprint_array(&series.keys().copied().collect::<Vec<_>>())
    };

    let with = format!(
        "WITH {}",
        windows
            .iter()
            .enumerate()
            .map(|(w, (_, series))| sql_text(format_args!("{}", has_decl(w, &ids(series)))))
            .collect::<Vec<_>>()
            .join(", ")
    );
    // The filter, the `OR` over the windows on `col` and its time column,
    // bracketed once when there is more than one window.
    let filter = |col: Col, time: &'static str| {
        let or = windows
            .iter()
            .enumerate()
            .map(|(w, (window, _))| {
                sql_text(format_args!(
                    "({} AND {})",
                    window_over(time, *window),
                    has(w, col)
                ))
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        if windows.len() == 1 {
            or
        } else {
            sql_text(format_args!("({or})"))
        }
    };
    let (float_filter, hist_filter) = (
        filter(Col::Fp, "unix_milli"),
        filter(Col::Hs, "hs.unix_milli"),
    );
    sql_text(format_args!(
        "{with}\n\
SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array({HIST_TUPLE})') AS h\n\
FROM {samples_from}\n\
WHERE {samples_org} AND {float_filter}\n\
{FLOAT_ORDER}\n\
UNION ALL\n\
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST(({hist_columns}), '{HIST_TUPLE}')]\n\
FROM {hist_from}\n\
WHERE {hist_org} AND {hist_filter}\n\
ORDER BY hs.fingerprint, hs.unix_milli)",
        samples_from = samples.from(),
        samples_org = samples.org(),
        hist_from = hist.from(),
        hist_org = hist.org(),
    ))
}

/// The 13 `metric_hist_samples` value columns, order-locked to the catalog
/// `CREATE` (id-23, plus the id-27 additive `counter_reset_hint` — LAST,
/// issue #125) and [`super::super::sample_rows::HistSampleRow`]. Appended
/// after the identity columns in every histogram fetch's SELECT list; the
/// **only** difference from the float builders is this column list and the
/// table name (M7-A5a AC1/AC5 — the window/IN/ORDER-BY shape is
/// byte-for-byte the float shape). The extra fixed-width `UInt8` column
/// changes no WHERE/ORDER-BY shape and adds no per-row bucket work.
const HIST_VALUE_COLUMNS: &str = "schema, zero_threshold, zero_count, count, sum, \
     pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
     neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values, \
     counter_reset_hint";

/// The histogram half of [`sample_fetch`]: the complementary
/// `metric_hist_samples` read for the same ID set and window. Byte-for-byte
/// [`sample_fetch`]'s window/`IN`/ORDER-BY
/// shape — only the SELECT column list and table name differ (M7-A5a).
pub fn hist_sample_fetch(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let fps = fingerprints_predicate(fps);
    sample_text(tenant, table, HIST_VALUE_COLUMNS, &window, &fps, HIST_ORDER)
}

/// The histogram half of [`sample_fetch_subquery`] — the `SqlFallback`
/// path's complementary read. Byte-for-byte its shape (the injection-safe
/// sub-query inlined verbatim as `fingerprint IN ( <subquery> )`), only the
/// SELECT column list and table name differ (M7-A5a).
pub fn hist_sample_fetch_subquery(
    tenant: &Tenant,
    table: &str,
    subquery: &str,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let sub = subquery_predicate(subquery);
    sample_text(tenant, table, HIST_VALUE_COLUMNS, &window, &sub, HIST_ORDER)
}

/// The histogram half of [`sample_fetch_multi`] — the name-less/regex-
/// `__name__` fan-out's complementary read. Byte-for-byte its
/// `fingerprint IN (…)` shape, only the SELECT column list (the 13 value
/// columns) and table name differ (M7-A5a).
pub fn hist_sample_fetch_multi(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Result<String, crate::logql::TooBroadReason> {
    let fps = FittedSet::of(fps.to_vec())?;
    Ok(multi_hist_text(
        tenant,
        table,
        &fps,
        lower_excl_ms,
        upper_incl_ms,
    ))
}

/// [`hist_sample_fetch_multi`]'s text over a checked set.
pub(in crate::metrics) fn multi_hist_text(
    tenant: &Tenant,
    table: &str,
    fps: &FittedSet,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> String {
    let window = window_predicate(lower_excl_ms, upper_incl_ms);
    let fps = fingerprints_predicate(fps.literals());
    sample_text(tenant, table, HIST_VALUE_COLUMNS, &window, &fps, HIST_ORDER)
}

/// The comma-separated `'<decimal>'` set an `IN (...)` carries
/// ([`pulsus_model::FpSet`]). `pub` because `super::super::compile`'s
/// `handoff_cost` bound is asserted against what this renders (issue #548
/// criterion 7), and a bound asserted against a second renderer would bound
/// the wrong text.
///
/// A bare decimal is not an option above `2^64`: ClickHouse reads one there
/// as `Float64`, exact only to `2^53` (issue #498). A quoted decimal is
/// converted to the `UInt128` column type exactly, and a list of them folds
/// into one parse-tree node where a list of `toUInt128(…)` calls costs three
/// per element (issue #399).
pub fn render_fingerprint_list(fps: &[FpLiteral]) -> String {
    // Sized first: grown by doubling, a list would be copied every time.
    let set = pulsus_model::FpSet(fps);
    let mut list = String::with_capacity(set.rendered_len());
    let _ = std::fmt::Write::write_fmt(&mut list, format_args!("{set}"));
    list
}

/// A typed fingerprint array, `CAST(['<d>', …], 'Array(UInt128)')`, for
/// the grouped fetch's `fps` (issue #399).
pub fn render_fingerprint_array(fps: &[FpLiteral]) -> String {
    pulsus_model::FpArray(fps).to_string()
}

/// The fingerprint-chunking threshold (architect plan, edge case 7):
/// fingerprint sets at or above this size split into parallel chunk
/// fetches.
pub const CHUNK_THRESHOLD: usize = 500;

/// Splits `fps` into chunks of at most [`CHUNK_THRESHOLD`] fingerprints,
/// preserving order (never dropping or reordering — edge case 7: chunk-
/// completion order must not affect the evaluator's own fingerprint-order
/// invariant, which the caller re-establishes by merging chunk results
/// back into `SeriesData` keyed by fingerprint, not by chunk-arrival
/// order). A non-empty set smaller than the threshold yields exactly one
/// chunk; an empty set yields zero chunks (`[FpLiteral]::chunks`'s own
/// contract).
///
/// Chunks minted literals rather than fingerprints: this module's
/// signatures may not mention `Fingerprint` (issue #498 criterion 4b), so
/// callers mint before chunking. The cost is one `Vec<FpLiteral>` per
/// query, 16 bytes per resolved fingerprint — 800 KB at the
/// `PULSUS_CACHE_MAX_SERIES` default of 50,000 and 800 MB at the accepted
/// ceiling of 50,000,000 (`crates/pulsus-config/src/validate.rs`,
/// `CACHE_MAX_SERIES_CEILING`).
pub fn chunk_fingerprints(fps: &[FpLiteral], chunk_size: usize) -> Vec<&[FpLiteral]> {
    if chunk_size == 0 {
        return vec![fps];
    }
    fps.chunks(chunk_size).collect()
}

/// #835 addendum: the statements a listed selector's read sends: one paired
/// statement over the whole sorted list, or, when that would pass
/// `text_cap` (the dispatcher's limit, measured as it measures), one paired
/// statement per [`CHUNK_THRESHOLD`]-fingerprint chunk.
pub(in crate::metrics) fn listed_statements(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    mut lits: Vec<FpLiteral>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    text_cap: u64,
) -> Vec<Statement> {
    // No series, no statement.
    if lits.is_empty() {
        return Vec::new();
    }
    lits.sort_unstable();
    let paired = |chunk: &[FpLiteral]| {
        super::paired(
            cq,
            samples_table,
            hist_samples_table,
            chunk,
            lower_excl_ms,
            upper_incl_ms,
        )
    };
    let one = paired(&lits);
    if super::super::exec::fits_text(one.sql(), text_cap) {
        return vec![one];
    }
    drop(one);
    chunk_fingerprints(&lits, CHUNK_THRESHOLD)
        .into_iter()
        .map(paired)
        .collect()
}

/// #835 addendum: the multi-name read's statements.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::metrics) enum MultiSql {
    /// One paired statement.
    One(Statement),
    /// Today's two, past the text limit.
    Two { sql: Statement, hist_sql: Statement },
}

/// #835 addendum: the multi-name read's statements: one paired statement
/// over the flat list, or today's two when that would pass `text_cap`.
pub(in crate::metrics) fn multi_statements(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    fps: &FittedSet,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    text_cap: u64,
) -> MultiSql {
    let one = super::paired_multi(
        cq,
        samples_table,
        hist_samples_table,
        PairedSeries::List(fps.literals()),
        lower_excl_ms,
        upper_incl_ms,
    );
    if super::super::exec::fits_text(one.sql(), text_cap) {
        return MultiSql::One(one);
    }
    MultiSql::Two {
        sql: super::multi_floats(cq, samples_table, fps, lower_excl_ms, upper_incl_ms),
        hist_sql: super::multi_hists(cq, hist_samples_table, fps, lower_excl_ms, upper_incl_ms),
    }
}

/// The four fingerprint sets the preflight tests (issue #399, T11 and T12)
/// drive, by rendered length: A 8,388,610 bytes, B exactly 8,388,608,
/// C 8,388,607, D 8,384,998.
#[cfg(test)]
pub(crate) fn preflight_sets() -> [Vec<FpLiteral>; 4] {
    use pulsus_model::Fingerprint;
    let max = Fingerprint::from_raw(u128::MAX).sql_literal();
    let d38 = Fingerprint::from_raw(10u128.pow(37)).sql_literal();
    let d37 = Fingerprint::from_raw(10u128.pow(36)).sql_literal();
    let a = vec![max; 195_084];
    let mut b = vec![max; 195_082];
    b.extend([d38, d38]);
    let mut c = vec![max; 195_082];
    c.extend([d38, d37]);
    let d = vec![max; 195_000];
    [a, b, c, d]
}

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;

    use super::*;

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    /// A minted literal from a small decimal, so these tests keep reading
    /// as `&[fp(101), fp(205)]` after the identity widened (issue #498).
    fn fp(v: u128) -> FpLiteral {
        Fingerprint::from_raw(v).sql_literal()
    }

    /// The four values where a bare decimal and the exact call form first
    /// disagree: `2^64-1` (the last value a bare literal reads exactly),
    /// `2^64` (the first `Float64`, and what `2^64+1` rounds onto),
    /// `2^64+1` (the value a bare literal loses) and its neighbour.
    const BOUNDARY: [u128; 4] = [
        18_446_744_073_709_551_615,
        18_446_744_073_709_551_616,
        18_446_744_073_709_551_617,
        18_446_744_073_709_551_618,
    ];

    /// The set form at the four values where a bare decimal and an exact
    /// form first disagree (issue #498; the set form is issue #399's).
    #[test]
    fn render_fingerprint_list_renders_the_set_form_at_the_2_64_boundary() {
        let fps: Vec<FpLiteral> = BOUNDARY.iter().copied().map(fp).collect();
        assert_eq!(
            render_fingerprint_list(&fps),
            "'18446744073709551615', '18446744073709551616', \
             '18446744073709551617', '18446744073709551618'"
        );
    }

    #[test]
    fn sample_fetch_renders_the_schemas_md_2_3_shape() {
        let sql = sample_fetch(
            &no_tenant(),
            "metric_samples",
            &[
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
                Fingerprint::from_raw(990).sql_literal(),
            ],
            1_000,
            2_000,
        );
        assert_eq!(
            sql,
            "SELECT fingerprint, unix_milli, value\n\
             FROM metric_samples\n\
             WHERE org_id = '' AND unix_milli > 1000 AND unix_milli <= 2000\n\
             \x20 AND fingerprint IN ('101', '205', '990')\n\
             ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)"
        );
    }

    /// **U3 (issue #18): the raw read names each interval.** One interval
    /// is `sample_fetch`'s text; two are `OR`ed.
    #[test]
    fn sample_fetch_within_names_each_interval() {
        let fps = [
            Fingerprint::from_raw(101).sql_literal(),
            Fingerprint::from_raw(205).sql_literal(),
        ];
        assert_eq!(
            sample_fetch_within(&no_tenant(), "metric_samples", &fps, &[(1000, 9000)]),
            sample_fetch(&no_tenant(), "metric_samples", &fps, 1000, 9000)
        );
        assert_eq!(
            sample_fetch_within(
                &no_tenant(),
                "metric_samples",
                &fps,
                &[(1000, 2000), (8000, 9000)]
            ),
            "SELECT fingerprint, unix_milli, value\n\
             FROM metric_samples\n\
             WHERE org_id = '' AND ((unix_milli > 1000 AND unix_milli <= 2000) OR (unix_milli > 8000 AND unix_milli <= 9000))\n\
             \x20 AND fingerprint IN ('101', '205')\n\
             ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)"
        );
    }

    #[test]
    fn sample_fetch_window_is_left_open_right_closed() {
        let sql = sample_fetch(
            &no_tenant(),
            "metric_samples",
            &[Fingerprint::from_raw(1).sql_literal()],
            0,
            100,
        );
        assert!(sql.contains("unix_milli > 0 AND unix_milli <= 100"));
        // Never `>=` on the lower bound — that would include the excluded
        // edge sample (AC: left-open right-closed window boundaries).
        assert!(!sql.contains("unix_milli >= 0"));
    }

    #[test]
    fn sample_fetch_of_an_empty_fingerprint_list_renders_empty_parens() {
        let sql = sample_fetch(&no_tenant(), "metric_samples", &[], 0, 100);
        assert!(sql.contains("fingerprint IN ()"));
    }

    #[test]
    fn sample_fetch_subquery_inlines_the_subquery_verbatim() {
        let subquery = "SELECT fingerprint FROM metric_series WHERE metric_name = 'up'";
        let sql = sample_fetch_subquery(&no_tenant(), "metric_samples", subquery, 0, 100);
        assert!(sql.contains(&format!("fingerprint IN (\n{subquery}\n  )")));
        assert!(!sql.contains("IN (SELECT fingerprint FROM metric_series"));
    }

    #[test]
    fn sample_fetch_subquery_never_materializes_a_giant_in_list() {
        let subquery = "SELECT fingerprint FROM metric_series WHERE metric_name = 'up'";
        let sql = sample_fetch_subquery(&no_tenant(), "metric_samples", subquery, 0, 100);
        // No comma-separated numeric literal list anywhere in this SQL.
        assert!(!sql.contains("IN (1,"));
    }

    #[test]
    fn chunk_fingerprints_splits_at_the_threshold() {
        let fps: Vec<FpLiteral> = (0..1_200).map(fp).collect();
        let chunks = chunk_fingerprints(&fps, 500);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].len(), 500);
        assert_eq!(chunks[1].len(), 500);
        assert_eq!(chunks[2].len(), 200);
    }

    #[test]
    fn chunk_fingerprints_preserves_order() {
        let fps: Vec<FpLiteral> = (0..1_000).map(fp).collect();
        let chunks = chunk_fingerprints(&fps, 500);
        let flattened: Vec<FpLiteral> = chunks.into_iter().flatten().copied().collect();
        assert_eq!(flattened, fps);
    }

    #[test]
    fn chunk_fingerprints_of_a_set_under_the_threshold_is_one_chunk() {
        let fps: Vec<FpLiteral> = (0..10).map(fp).collect();
        let chunks = chunk_fingerprints(&fps, 500);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 10);
    }

    #[test]
    fn chunk_fingerprints_of_an_empty_set_is_zero_chunks() {
        let chunks = chunk_fingerprints(&[], 500);
        assert!(chunks.is_empty());
    }

    #[test]
    fn chunk_threshold_matches_the_documented_500_cap() {
        assert_eq!(CHUNK_THRESHOLD, 500);
    }

    // --- sample_fetch_multi (issue #85, M6-08c) ---

    #[test]
    fn sample_fetch_multi_renders_the_flat_in_in_shape() {
        let sql = sample_fetch_multi(
            &no_tenant(),
            "metric_samples",
            &[
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
            ],
            1_000,
            2_000,
        )
        .expect("fits");
        assert_eq!(
            sql,
            "SELECT fingerprint, unix_milli, value\n\
             FROM metric_samples\n\
             WHERE org_id = '' AND unix_milli > 1000 AND unix_milli <= 2000\n\
             \x20 AND fingerprint IN ('101', '205')\n\
             ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)"
        );
    }

    #[test]
    fn sample_fetch_multi_window_is_left_open_right_closed() {
        let sql = sample_fetch_multi(
            &no_tenant(),
            "metric_samples",
            &[Fingerprint::from_raw(1).sql_literal()],
            0,
            100,
        )
        .expect("fits");
        assert!(sql.contains("unix_milli > 0 AND unix_milli <= 100"));
        assert!(!sql.contains("unix_milli >= 0"));
    }

    // --- M7-A5a: histogram fetch builders (dual-read complementary half) ---

    const HIST_COLS: &str = "schema, zero_threshold, zero_count, count, sum, \
         pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
         neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values, \
         counter_reset_hint";

    /// AC1: the Chunks-path histogram builder renders the float builder's
    /// exact PREWHERE/window/`IN`/ORDER-BY shape with the 13 histogram
    /// value columns and the `metric_hist_samples` table.
    #[test]
    fn hist_sample_fetch_renders_the_12_column_shape() {
        let sql = hist_sample_fetch(
            &no_tenant(),
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
                Fingerprint::from_raw(990).sql_literal(),
            ],
            1_000,
            2_000,
        );
        assert_eq!(
            sql,
            format!(
                "SELECT fingerprint, unix_milli, {HIST_COLS}\n\
                 FROM metric_hist_samples\n\
                 WHERE org_id = '' AND unix_milli > 1000 AND unix_milli <= 2000\n\
                 \x20 AND fingerprint IN ('101', '205', '990')\n\
                 ORDER BY fingerprint, unix_milli"
            )
        );
    }

    #[test]
    fn hist_sample_fetch_window_is_left_open_right_closed() {
        let sql = hist_sample_fetch(
            &no_tenant(),
            "metric_hist_samples",
            &[Fingerprint::from_raw(1).sql_literal()],
            0,
            100,
        );
        assert!(sql.contains("unix_milli > 0 AND unix_milli <= 100"));
        assert!(!sql.contains("unix_milli >= 0"));
    }

    #[test]
    fn hist_sample_fetch_subquery_inlines_the_subquery_verbatim() {
        let subquery = "SELECT fingerprint FROM metric_series WHERE metric_name = 'up'";
        let sql = hist_sample_fetch_subquery(&no_tenant(), "metric_hist_samples", subquery, 0, 100);
        assert!(sql.contains(&format!("fingerprint IN (\n{subquery}\n  )")));
        assert!(sql.starts_with(&format!("SELECT fingerprint, unix_milli, {HIST_COLS}")));
    }

    #[test]
    fn hist_sample_fetch_multi_renders_the_flat_in_in_shape() {
        let sql = hist_sample_fetch_multi(
            &no_tenant(),
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
            ],
            1_000,
            2_000,
        )
        .expect("fits");
        assert_eq!(
            sql,
            format!(
                "SELECT fingerprint, unix_milli, {HIST_COLS}\n\
                 FROM metric_hist_samples\n\
                 WHERE org_id = '' AND unix_milli > 1000 AND unix_milli <= 2000\n\
                 \x20 AND fingerprint IN ('101', '205')\n\
                 ORDER BY fingerprint, unix_milli"
            )
        );
    }

    /// Extracts the PREWHERE+WHERE+ORDER-BY tail — everything after the
    /// `FROM <table>` line — so a float/hist pair can be compared for
    /// predicate/window overlap independent of the SELECT list and table.
    fn predicate_tail(sql: &str) -> &str {
        let from = sql.find("\nFROM ").expect("has FROM");
        let after_table = sql[from + 1..].find('\n').expect("table line") + from + 1;
        &sql[after_table..]
    }

    /// The float read's tail and the histogram read's tail are the same
    /// up to the sort key's last column: the float read orders the floats
    /// of one millisecond by their value bits, and the histogram read
    /// keeps `fingerprint, unix_milli` (issue #18 part 3).
    fn assert_same_but_the_float_sort_key(float: &str, hist: &str) {
        const HIST_ORDER: &str = "ORDER BY fingerprint, unix_milli";
        const FLOAT_KEY: &str = ", reinterpretAsUInt64(value)";
        let float_tail = predicate_tail(float);
        let hist_tail = predicate_tail(hist);
        let cut = |tail: &str| tail.rfind("ORDER BY").map(|at| tail[..at].to_string());
        assert_eq!(
            cut(float_tail),
            cut(hist_tail),
            "the predicates up to ORDER BY"
        );
        assert!(cut(float_tail).is_some(), "{float}");
        assert!(hist_tail.ends_with(HIST_ORDER), "{hist}");
        assert!(
            float_tail.ends_with(&format!("{HIST_ORDER}{FLOAT_KEY}")),
            "{float}"
        );
    }

    /// AC7a (Chunks): the float read and its complementary histogram read
    /// share the identical PREWHERE metric-name, window literal, fingerprint
    /// predicate, and ORDER BY — only the SELECT list and table differ.
    #[test]
    fn ac7a_chunks_float_and_hist_predicates_are_identical() {
        let float = sample_fetch(
            &no_tenant(),
            "metric_samples",
            &[
                Fingerprint::from_raw(7).sql_literal(),
                Fingerprint::from_raw(9).sql_literal(),
            ],
            1_000,
            2_000,
        );
        let hist = hist_sample_fetch(
            &no_tenant(),
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(7).sql_literal(),
                Fingerprint::from_raw(9).sql_literal(),
            ],
            1_000,
            2_000,
        );
        assert_same_but_the_float_sort_key(&float, &hist);
        assert!(predicate_tail(&float).contains("unix_milli > 1000 AND unix_milli <= 2000"));
        assert!(predicate_tail(&float).contains("fingerprint IN ('7', '9')"));
        assert!(!predicate_tail(&float).contains("PREWHERE"));
    }

    /// AC7a (Fallback): identical inlined `fingerprint IN ( <subquery> )`,
    /// window and metric-name predicate.
    #[test]
    fn ac7a_fallback_float_and_hist_predicates_are_identical() {
        let subquery = "SELECT fingerprint FROM metric_series WHERE metric_name = 'up'";
        let float = sample_fetch_subquery(&no_tenant(), "metric_samples", subquery, 1_000, 2_000);
        let hist =
            hist_sample_fetch_subquery(&no_tenant(), "metric_hist_samples", subquery, 1_000, 2_000);
        assert_same_but_the_float_sort_key(&float, &hist);
    }

    /// AC7a (Multi): identical window and `fingerprint IN (…)`.
    #[test]
    fn ac7a_multi_float_and_hist_predicates_are_identical() {
        let float = sample_fetch_multi(
            &no_tenant(),
            "metric_samples",
            &[
                Fingerprint::from_raw(7).sql_literal(),
                Fingerprint::from_raw(9).sql_literal(),
            ],
            1_000,
            2_000,
        )
        .expect("fits");
        let hist = hist_sample_fetch_multi(
            &no_tenant(),
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(7).sql_literal(),
                Fingerprint::from_raw(9).sql_literal(),
            ],
            1_000,
            2_000,
        )
        .expect("fits");
        assert_same_but_the_float_sort_key(&float, &hist);
    }

    /// **F9 (issue #623): no sample statement names a metric.** The sample
    /// tables are keyed by the tenant and series ID, so every builder
    /// reads an exact ID list (or the fallback's ID sub-query) and a time
    /// range, and never mentions `metric_name`.
    #[test]
    fn no_sample_statement_names_a_metric() {
        let ids = [fp(101), fp(205)];
        let sub = "SELECT fingerprint FROM metric_series";
        // Issue #18 part 3: the float reads order one millisecond's floats
        // by their value bits; the histogram reads keep their order.
        for sql in [
            sample_fetch(&no_tenant(), "metric_samples", &ids, 0, 100),
            sample_fetch_subquery(&no_tenant(), "metric_samples", sub, 0, 100),
            sample_fetch_multi(&no_tenant(), "metric_samples", &ids, 0, 100).expect("fits"),
        ] {
            assert!(!sql.contains("metric_name"), "{sql}");
            assert!(
                sql.ends_with("ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)"),
                "{sql}"
            );
        }
        for sql in [
            hist_sample_fetch(&no_tenant(), "metric_hist_samples", &ids, 0, 100),
            hist_sample_fetch_subquery(&no_tenant(), "metric_hist_samples", sub, 0, 100),
            hist_sample_fetch_multi(&no_tenant(), "metric_hist_samples", &ids, 0, 100)
                .expect("fits"),
        ] {
            assert!(!sql.contains("metric_name"), "{sql}");
            assert!(sql.ends_with("ORDER BY fingerprint, unix_milli"), "{sql}");
            assert!(!sql.contains("reinterpretAsUInt64"), "{sql}");
        }
    }

    /// **T11 (issue #399): a multi fetch whose list would reach the 8 MiB
    /// text limit is refused from the list's exact rendered length.** B
    /// renders exactly 8,388,608 bytes and is refused; C, one byte under,
    /// is built — the `>=` rule of `ensure_query_text_fits`.
    #[test]
    fn a_multi_fetch_list_at_the_text_limit_is_refused_before_it_is_built() {
        use crate::logql::TooBroadReason;
        let [a, b, c, d] = preflight_sets();
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES;
        assert_eq!(
            sample_fetch_multi(&no_tenant(), "metric_samples", &a, 0, 100).err(),
            Some(TooBroadReason::QueryTextBytes {
                rendered_bytes: 8_388_610,
                cap
            })
        );
        assert_eq!(
            sample_fetch_multi(&no_tenant(), "metric_samples", &b, 0, 100).err(),
            Some(TooBroadReason::QueryTextBytes {
                rendered_bytes: 8_388_608,
                cap
            })
        );
        assert!(sample_fetch_multi(&no_tenant(), "metric_samples", &c, 0, 100).is_ok());
        assert!(sample_fetch_multi(&no_tenant(), "metric_samples", &d, 0, 100).is_ok());
        for (set, want) in [(&b, 8_388_608usize), (&c, 8_388_607)] {
            let s = pulsus_model::FpSet(set);
            assert_eq!(s.rendered_len(), want);
            assert_eq!(s.rendered_len(), s.to_string().len());
        }
        let two = [
            pulsus_model::Fingerprint::from_raw(u128::MAX).sql_literal(),
            pulsus_model::Fingerprint::from_raw(7).sql_literal(),
        ];
        assert_eq!(pulsus_model::FpSet(&two).rendered_len(), 46);
    }

    /// The `metric_hist_samples` columns of a paired read's histogram
    /// branch, written out.
    const HS_COLUMNS: &str = "hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, \
        hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, \
        hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint";

    /// **U1 (issue #904 part 4): a request's listed reads render as one
    /// statement.** Each window's series once, in one `WITH`, and the
    /// paired columns, each row returned once.
    #[test]
    fn listed_reads_render_one_statement() {
        use super::super::routed::HIST_TUPLE;
        let t = no_tenant();
        let (a, b, c) = ([fp(205), fp(101)], [fp(205), fp(990)], [fp(101)]);
        let parts = [
            PairedPart {
                fps: &a,
                lower_excl_ms: 1000,
                upper_incl_ms: 301000,
            },
            PairedPart {
                fps: &b,
                lower_excl_ms: 1000,
                upper_incl_ms: 301000,
            },
            PairedPart {
                fps: &c,
                lower_excl_ms: 1000,
                upper_incl_ms: 601000,
            },
        ];
        let with = "WITH CAST(['101', '205', '990'], 'Array(UInt128)') AS ids0, \
            CAST(['101'], 'Array(UInt128)') AS ids1";
        let want = format!(
            "{with}\n\
SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array({HIST_TUPLE})') AS h\n\
FROM metric_samples\n\
WHERE org_id = '' AND ((unix_milli > 1000 AND unix_milli <= 301000 AND has(ids0, fingerprint)) OR (unix_milli > 1000 AND unix_milli <= 601000 AND has(ids1, fingerprint)))\n\
ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\n\
UNION ALL\n\
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST(({HS_COLUMNS}), '{HIST_TUPLE}')]\n\
FROM metric_hist_samples AS hs\n\
WHERE hs.org_id = '' AND ((hs.unix_milli > 1000 AND hs.unix_milli <= 301000 AND has(ids0, hs.fingerprint)) OR (hs.unix_milli > 1000 AND hs.unix_milli <= 601000 AND has(ids1, hs.fingerprint)))\n\
ORDER BY hs.fingerprint, hs.unix_milli)"
        );
        assert_eq!(
            paired_fetch_merged(&t, "metric_samples", "metric_hist_samples", &parts),
            want,
            "two windows"
        );

        let (d, e) = ([fp(101), fp(205)], [fp(990)]);
        let parts = [
            PairedPart {
                fps: &d,
                lower_excl_ms: 1000,
                upper_incl_ms: 301000,
            },
            PairedPart {
                fps: &e,
                lower_excl_ms: 1000,
                upper_incl_ms: 301000,
            },
        ];
        let with = "WITH CAST(['101', '205', '990'], 'Array(UInt128)') AS ids0";
        let want = format!(
            "{with}\n\
SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array({HIST_TUPLE})') AS h\n\
FROM metric_samples\n\
WHERE org_id = '' AND (unix_milli > 1000 AND unix_milli <= 301000 AND has(ids0, fingerprint))\n\
ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\n\
UNION ALL\n\
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST(({HS_COLUMNS}), '{HIST_TUPLE}')]\n\
FROM metric_hist_samples AS hs\n\
WHERE hs.org_id = '' AND (hs.unix_milli > 1000 AND hs.unix_milli <= 301000 AND has(ids0, hs.fingerprint))\n\
ORDER BY hs.fingerprint, hs.unix_milli)"
        );
        assert_eq!(
            paired_fetch_merged(&t, "metric_samples", "metric_hist_samples", &parts),
            want,
            "one window"
        );
    }

    /// **U1 (issue #904 part 5): a read and its labels render one
    /// statement**: the paired read over the ID statement with the
    /// labelled tuple type, then the labels branch; with the name-less
    /// label text; and with `info()`'s cap checked inside both sample
    /// branches. `paired_fetch`'s text is unchanged (the tests above).
    #[test]
    fn a_read_and_its_labels_render_one_statement() {
        use super::super::routed::HIST_TUPLE;
        let tl = format!("{}, String)", &HIST_TUPLE[..HIST_TUPLE.len() - 1]);
        let t = no_tenant();
        let render = |label_text: &str, guard: Option<u64>| {
            labelled_paired_fetch(
                &t,
                "metric_samples",
                "metric_hist_samples",
                "SELECT fingerprint FROM i",
                "SELECT fingerprint, labels FROM l",
                label_text,
                guard,
                1000,
                301000,
            )
        };
        let want = format!(
            "(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array({tl})') AS h\n\
FROM metric_samples\n\
WHERE org_id = '' AND unix_milli > 1000 AND unix_milli <= 301000\n\
\x20 AND fingerprint IN (\n\
SELECT fingerprint FROM i\n\
\x20 )\n\
ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value))\n\
UNION ALL\n\
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST(({HS_COLUMNS}, ''), '{tl}')]\n\
FROM metric_hist_samples AS hs\n\
WHERE hs.org_id = '' AND hs.unix_milli > 1000 AND hs.unix_milli <= 301000\n\
\x20 AND hs.fingerprint IN (\n\
SELECT fingerprint FROM i\n\
\x20 )\n\
ORDER BY hs.fingerprint, hs.unix_milli)\n\
UNION ALL\n\
(SELECT toUInt8(2), fingerprint, toInt64(0), 0., [CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], 0, labels), '{tl}')]\n\
FROM (\n\
SELECT fingerprint, labels FROM l\n\
))"
        );
        assert_eq!(render("labels", None), want, "a listed name's read");

        let nameless = render("concat(labels, '\\n', metric_name)", None);
        assert!(
            nameless.ends_with(&format!(
                ", 0, concat(labels, '\\n', metric_name)), '{tl}')]\nFROM (\nSELECT fingerprint, labels FROM l\n))"
            )),
            "the name-less label text, a backslash and an `n` in the SQL:\n{nameless}"
        );

        let guarded = render("labels", Some(2));
        let guard = "\n  AND (SELECT count() FROM (\nSELECT DISTINCT fingerprint\nFROM (\nSELECT fingerprint FROM i\n)\nORDER BY fingerprint\nLIMIT 3\n)) <= 2\nORDER BY";
        assert_eq!(
            guarded.matches(guard).count(),
            2,
            "both sample branches:\n{guarded}"
        );
        assert!(
            guarded.ends_with(&format!(
                "SELECT fingerprint, labels FROM l\nLIMIT 3\n))\n\
UNION ALL\n\
(SELECT toUInt8(4), toUInt128(0), toInt64(ifNull((SELECT count() FROM (\n\
SELECT DISTINCT fingerprint\nFROM (\nSELECT fingerprint FROM i\n)\nORDER BY fingerprint\nLIMIT 3\n\
)), 0)), 0., CAST([], 'Array({tl})'))"
            )),
            "the labels capped at cap + 1, then the series-ID count:\n{guarded}"
        );
    }

    /// **T62-5** (issue #989 step 6.2a): the merged read with one window
    /// and with two, tenant `t2`, as the base writes it; the bracket over
    /// the windows' `OR` is written once, for two or more.
    #[test]
    fn t62_5_the_merged_read_brackets_as_the_base() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let (a, b) = (
            [Fingerprint::from_raw(101).sql_literal()],
            [
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
            ],
        );
        let one = [PairedPart {
            fps: &b,
            lower_excl_ms: 1,
            upper_incl_ms: 2,
        }];
        let two = [
            PairedPart {
                fps: &a,
                lower_excl_ms: 1,
                upper_incl_ms: 2,
            },
            PairedPart {
                fps: &b,
                lower_excl_ms: 3,
                upper_incl_ms: 4,
            },
        ];
        check(
            &[
                (
                    "one window",
                    paired_fetch_merged(&t2, "metric_samples", "metric_hist_samples", &one),
                ),
                (
                    "two windows",
                    paired_fetch_merged(&t2, "metric_samples", "metric_hist_samples", &two),
                ),
            ],
            T62_5,
        );
    }

    /// T62-5: the merged read's texts on the base (6.1's head, 42a3b989).
    const T62_5: &[(&str, &str)] = &[
        (
            "one window",
            "WITH CAST(['101', '205'], 'Array(UInt128)') AS ids0\nSELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h\nFROM metric_samples\nWHERE org_id = 't2' AND (unix_milli > 1 AND unix_milli <= 2 AND has(ids0, fingerprint))\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\nUNION ALL\n(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]\nFROM metric_hist_samples AS hs\nWHERE hs.org_id = 't2' AND (hs.unix_milli > 1 AND hs.unix_milli <= 2 AND has(ids0, hs.fingerprint))\nORDER BY hs.fingerprint, hs.unix_milli)",
        ),
        (
            "two windows",
            "WITH CAST(['101'], 'Array(UInt128)') AS ids0, CAST(['101', '205'], 'Array(UInt128)') AS ids1\nSELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h\nFROM metric_samples\nWHERE org_id = 't2' AND ((unix_milli > 1 AND unix_milli <= 2 AND has(ids0, fingerprint)) OR (unix_milli > 3 AND unix_milli <= 4 AND has(ids1, fingerprint)))\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\nUNION ALL\n(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]\nFROM metric_hist_samples AS hs\nWHERE hs.org_id = 't2' AND ((hs.unix_milli > 1 AND hs.unix_milli <= 2 AND has(ids0, hs.fingerprint)) OR (hs.unix_milli > 3 AND hs.unix_milli <= 4 AND has(ids1, hs.fingerprint)))\nORDER BY hs.fingerprint, hs.unix_milli)",
        ),
    ];

    /// **T62-6** (issue #989 step 6.2a): `fingerprints_predicate` over 2,000
    /// literals is one allocation of its exact length, with no list string
    /// built first, and the base's text.
    #[test]
    fn t62_6_fingerprints_predicate_is_one_exact_allocation() {
        use crate::metrics::promql_recent::tests::alloc_meter;
        use crate::metrics::render::names::{Col, Set, member};
        let lits: Vec<FpLiteral> = (0..2000u128)
            .map(|v| Fingerprint::from_raw(v * 7_919 + 1).sql_literal())
            .collect();
        let want = format!("fingerprint IN ({})", pulsus_model::FpSet(&lits));
        let len = member(Col::Fp, Set::Literals(&lits)).len();
        alloc_meter::watch();
        let text = fingerprints_predicate(&lits);
        let count = alloc_meter::count();
        let peak = alloc_meter::stop();
        assert_eq!(text, want, "the base's text");
        assert_eq!(
            (count, peak, len),
            (1, want.len() as i64, want.len()),
            "(allocations, peak bytes, Member::len)"
        );
    }

    /// **T6-4** (issue #989 step 6.1), render/sample.rs's sites S10–S18 for
    /// tenant `t2`: each text equals the base's, at its exact length.
    #[test]
    fn t6_4_sample_sql_rs_sites_are_exact() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let fp = |v: u128| pulsus_model::Fingerprint::from_raw(v).sql_literal();
        let fps = [fp(101), fp(205)];
        check(
            &[
                ("S10", sample_fetch(&t2, "metric_samples", &fps, 1, 2)),
                (
                    "S11",
                    sample_fetch_within(&t2, "metric_samples", &fps, &[(1, 2), (3, 4)]),
                ),
                (
                    "S12",
                    sample_fetch_subquery(&t2, "metric_samples", "SUB", 1, 2),
                ),
                (
                    "S13",
                    sample_fetch_multi(&t2, "metric_samples", &fps, 1, 2).expect("fits"),
                ),
                (
                    "S14",
                    paired_fetch(
                        &t2,
                        "metric_samples",
                        "metric_hist_samples",
                        PairedSeries::List(&fps),
                        1,
                        2,
                    ),
                ),
                (
                    "S15",
                    paired_fetch_merged(
                        &t2,
                        "metric_samples",
                        "metric_hist_samples",
                        &[PairedPart {
                            fps: &fps,
                            lower_excl_ms: 1,
                            upper_incl_ms: 2,
                        }],
                    ),
                ),
                (
                    "S16",
                    hist_sample_fetch(&t2, "metric_hist_samples", &fps, 1, 2),
                ),
                (
                    "S17",
                    hist_sample_fetch_subquery(&t2, "metric_hist_samples", "SUB", 1, 2),
                ),
                (
                    "S18",
                    hist_sample_fetch_multi(&t2, "metric_hist_samples", &fps, 1, 2).expect("fits"),
                ),
            ],
            T6_4_SAMPLE_SQL,
        );
    }

    /// T6-4: sample_sql.rs's texts on the base (ddc06311).
    const T6_4_SAMPLE_SQL: &[(&str, &str)] = &[
        (
            "S10",
            "SELECT fingerprint, unix_milli, value\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN ('101', '205')\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)",
        ),
        (
            "S11",
            "SELECT fingerprint, unix_milli, value\nFROM metric_samples\nWHERE org_id = 't2' AND ((unix_milli > 1 AND unix_milli <= 2) OR (unix_milli > 3 AND unix_milli <= 4))\n  AND fingerprint IN ('101', '205')\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)",
        ),
        (
            "S12",
            "SELECT fingerprint, unix_milli, value\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN (\nSUB\n  )\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)",
        ),
        (
            "S13",
            "SELECT fingerprint, unix_milli, value\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN ('101', '205')\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)",
        ),
        (
            "S14",
            "(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN ('101', '205')\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value))\nUNION ALL\n(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]\nFROM metric_hist_samples AS hs\nWHERE hs.org_id = 't2' AND hs.unix_milli > 1 AND hs.unix_milli <= 2\n  AND hs.fingerprint IN ('101', '205')\nORDER BY hs.fingerprint, hs.unix_milli)",
        ),
        (
            "S15",
            "WITH CAST(['101', '205'], 'Array(UInt128)') AS ids0\nSELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h\nFROM metric_samples\nWHERE org_id = 't2' AND (unix_milli > 1 AND unix_milli <= 2 AND has(ids0, fingerprint))\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\nUNION ALL\n(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]\nFROM metric_hist_samples AS hs\nWHERE hs.org_id = 't2' AND (hs.unix_milli > 1 AND hs.unix_milli <= 2 AND has(ids0, hs.fingerprint))\nORDER BY hs.fingerprint, hs.unix_milli)",
        ),
        (
            "S16",
            "SELECT fingerprint, unix_milli, schema, zero_threshold, zero_count, count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values, counter_reset_hint\nFROM metric_hist_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN ('101', '205')\nORDER BY fingerprint, unix_milli",
        ),
        (
            "S17",
            "SELECT fingerprint, unix_milli, schema, zero_threshold, zero_count, count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values, counter_reset_hint\nFROM metric_hist_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN (\nSUB\n  )\nORDER BY fingerprint, unix_milli",
        ),
        (
            "S18",
            "SELECT fingerprint, unix_milli, schema, zero_threshold, zero_count, count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values, counter_reset_hint\nFROM metric_hist_samples\nWHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2\n  AND fingerprint IN ('101', '205')\nORDER BY fingerprint, unix_milli",
        ),
    ];
}
