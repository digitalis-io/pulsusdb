//! Issue #989 step 6.3b: a routed read's statement, moved from
//! `rollup.rs`, which keeps the routing and the decoders.

use pulsus_model::Tenant;

use super::names::{Col, LabelSource, Named, NamedRef, Set, member};
use super::tenancy::{TenantLit, level_markers, level_rows, sql_text, table_read};

/// Issue #810 (D11): the tables one routed statement reads.
#[derive(Debug, Clone, Copy)]
pub struct RoutedTables<'a> {
    /// The route's level table.
    pub level: &'a str,
    pub samples: &'a str,
    pub hist: &'a str,
    pub labels: &'a str,
    /// Issue #836: the expression naming the shard a level row was read
    /// from, `_shard_num` over a distributed table, else `1`.
    pub shard: &'a str,
}

/// Issue #810 (D11): the windows one routed statement reads.
#[derive(Debug, Clone, Copy)]
pub struct RoutedWindow {
    /// `(lo, hi]`, the selector's fetch window, `hi` at `t_last` less the
    /// offset (D3).
    pub level: (i64, i64),
    /// `(rlo, rhi]`, the selector's window in the routing-off plan.
    pub raw: (i64, i64),
}

/// Issue #810 (D9, addendum r6): what a routed statement reads.
#[derive(Debug, Clone, Copy)]
enum RoutedFetch {
    /// The level arm, and the raw arms gated on `hist_n`: the statement's
    /// own series' native-histogram samples, named as it reads them, and
    /// the other routed selectors' listed conditions `routed_fetch` keeps.
    Gated,
    /// The raw arms alone, ungated: a selector read again raw.
    Raw,
}

/// Issue #810 (addendum r6): one routed selector's native-histogram
/// samples over its raw window, its series named by `series` (a literal
/// list, or an ID statement on lines of its own).
/// Issue #989 step 6.1: `hist_n`, the statement's native-histogram count:
/// the one writer of its tenant grouping.
pub(crate) struct HistN<'a> {
    read: super::tenancy::TableRead<'a>,
    parts: &'a str,
}

/// [`HistN`] over `read` and the count's alternatives `parts`.
pub(crate) fn hist_n<'a>(read: super::tenancy::TableRead<'a>, parts: &'a str) -> HistN<'a> {
    HistN { read, parts }
}

impl std::fmt::Display for HistN<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ifNull((SELECT count() FROM {} WHERE {} AND ({})), 0) AS hist_n",
            self.read.from(),
            self.read.org(),
            self.parts
        )
    }
}

/// The count's alternatives: `own` then `others`, joined by ` OR `; `None`
/// when both are empty. At its exact length (`join`).
pub(crate) fn hist_alternatives(own: &[&str], others: &[&str]) -> Option<String> {
    if own.is_empty() && others.is_empty() {
        return None;
    }
    let parts: Vec<&str> = own.iter().chain(others).copied().collect();
    Some(parts.join(" OR "))
}

/// P3b: a node's own histogram parts, one [`hist_part`] a level side.
pub fn hist_parts<'a>(sides: impl Iterator<Item = (Set<'a>, (i64, i64))>) -> Vec<String> {
    sides.map(|(set, window)| hist_part(set, window)).collect()
}

pub fn hist_part(set: Set<'_>, (rlo, rhi): (i64, i64)) -> String {
    sql_text(format_args!(
        "({} AND unix_milli > {rlo} AND unix_milli <= {rhi})",
        member(Col::Fp, set)
    ))
}

/// Issue #810 (D11): `metric_hist_samples`' value columns as one tuple.
pub const HIST_TUPLE: &str = "Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), \
Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)";

/// Issue #904 part 5: [`HIST_TUPLE`] with one more element, a `String`
/// that carries a series' label text on the labels branch of a raw read.
pub const HIST_TUPLE_L: &str = "Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), \
Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8, String)";

/// Issue #989 step 6.2b: a routed statement and the form it named its
/// series in.
#[derive(Debug)]
pub struct Routed {
    pub sql: String,
    pub named: Named,
    /// P3b: whether the form is the first offered: the list with the
    /// others' parts, or the list alone when no other was offered.
    pub first_form: bool,
}

/// Issue #989 step 6.2b: the routed statement, its form chosen by text fit,
/// the one choice: the list with the others' parts, the list alone, the
/// lookup with the others, the lookup alone, the first whose escaped text
/// passes `text_cap` (the last whatever its length). It keeps the text the
/// statement used and drops the other. P3b: it records whether the form
/// taken is the first offered.
#[allow(clippy::too_many_arguments)]
pub fn routed_fetch(
    tenant: &Tenant,
    tables: &RoutedTables<'_>,
    name: &str,
    window: &RoutedWindow,
    others: &[&str],
    known: Option<String>,
    ids: String,
    text_cap: u64,
) -> Routed {
    let fits = |sql: &str| super::super::exec::fits_text(sql, text_cap);
    let fetch = RoutedFetch::Gated;
    // Each form is built once, rendered from its borrowed view, and
    // returned as it was rendered.
    let fitting = |named: &Named, with: &[&str]| {
        let sql = routed_statement(tenant, tables, name, window, fetch, named.as_ref(), with);
        fits(&sql).then_some(sql)
    };
    if let Some(list) = known {
        let named = Named::Inline { list };
        if !others.is_empty()
            && let Some(sql) = fitting(&named, others)
        {
            return Routed {
                sql,
                named,
                first_form: true,
            };
        }
        if let Some(sql) = fitting(&named, &[]) {
            return Routed {
                sql,
                named,
                first_form: others.is_empty(),
            };
        }
    }
    let named = Named::Lookup { ids };
    if !others.is_empty()
        && let Some(sql) = fitting(&named, others)
    {
        return Routed {
            sql,
            named,
            first_form: false,
        };
    }
    let sql = routed_statement(tenant, tables, name, window, fetch, named.as_ref(), &[]);
    Routed {
        sql,
        named,
        first_form: false,
    }
}

/// Issue #989 step 6.2b: the raw re-read in the recorded form: the raw arms
/// alone, ungated, over `raw_window`, and the labels arm when the form
/// reads its labels from its rows. No fit test: the raw text is shorter
/// than the gated text that fitted with the same set.
pub fn routed_again(
    tenant: &Tenant,
    tables: &RoutedTables<'_>,
    name: &str,
    raw_window: (i64, i64),
    named: &Named,
) -> String {
    let window = RoutedWindow {
        level: raw_window,
        raw: raw_window,
    };
    routed_statement(
        tenant,
        tables,
        name,
        &window,
        RoutedFetch::Raw,
        named.as_ref(),
        &[],
    )
}

/// Plan section 2.3: the level arm, the raw arms (read only with
/// `hist_n > 0`), with no list the labels arm, and `hist_n`'s own row.
/// Read again raw (addendum r6): the raw arms alone, ungated, and with no
/// list the labels arm. Issue #836: the level arm's scan also returns the
/// level's run rows overlapping the window (ID `0`, with their shard), so
/// the replica that answers a shard's data rows answers its built point.
#[allow(clippy::too_many_arguments)]
fn routed_statement(
    tenant: &Tenant,
    tables: &RoutedTables<'_>,
    name: &str,
    window: &RoutedWindow,
    fetch: RoutedFetch,
    named: NamedRef<'_>,
    others: &[&str],
) -> String {
    let lit = TenantLit::of(tenant);
    let samples = table_read(tables.samples, None, &lit);
    let hs = table_read(tables.hist, Some("hs"), &lit);
    let (lo, hi) = window.level;
    let (rlo, rhi) = window.raw;
    let hist = format!("Array({HIST_TUPLE})");
    let (level_filter, raw_filter) = (
        member(Col::Fp, named.set()).global(),
        member(Col::Fp, named.set()),
    );
    // The labels arm is written exactly when the labels come from the
    // statement's rows: the lookup's own text names its series.
    let labels_arm = match named.labels_from() {
        LabelSource::Rows => format!(
            "  UNION ALL
  SELECT toUInt8(2) AS arm, fingerprint, toInt64(0) AS t, toInt64(0) AS t_last, 0. AS last, 0. AS min,
         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], '{hist}') AS h, labels, toUInt32(0) AS shard
  FROM (
{}
  )
",
            super::series::one_name_labels(tenant, tables.labels, name, named.text())
        ),
        LabelSource::List | LabelSource::Groups | LabelSource::PerRead => String::new(),
    };
    let raw_arms = |gate: &str| {
        sql_text(format_args!(
            "  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,
         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], '{hist}') AS h, '' AS labels, toUInt32(0) AS shard
  FROM {samples_from}
  WHERE {samples_org} AND unix_milli > {rlo} AND unix_milli <= {rhi} AND {raw_filter}{gate}
  UNION ALL
  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,
         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,
         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,
                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,
                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), '{HIST_TUPLE}')] AS h, '' AS labels, toUInt32(0) AS shard
  FROM {hs_from}
  WHERE {hs_org} AND hs.unix_milli > {rlo} AND hs.unix_milli <= {rhi} AND {raw_filter}{gate}
",
            samples_from = samples.from(),
            samples_org = samples.org(),
            hs_from = hs.from(),
            hs_org = hs.org(),
        ))
    };
    if let RoutedFetch::Raw = fetch {
        return sql_text(format_args!(
            "SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (
{}{labels_arm})
ORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
            raw_arms("")
        ));
    }
    // The statement's own series as it names them, then the others'.
    let own = hist_part(named.set(), (rlo, rhi));
    let hist_parts = hist_alternatives(&[&own], others).unwrap_or_default();
    let h = table_read(tables.hist, None, &lit);
    let level = table_read(tables.level, None, &lit);
    sql_text(format_args!(
        "WITH {hist_n}
SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (
  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,
         CAST([], '{hist}') AS h, '' AS labels, toUInt32({shard}) AS shard
  FROM {level_from}
  WHERE {rows}
     OR {markers}
  UNION ALL
{}{labels_arm}  UNION ALL
  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,
         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], '{hist}') AS h, '' AS labels,
         toUInt32(0) AS shard
)
ORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
        raw_arms(" AND hist_n > 0"),
        hist_n = hist_n(h, &hist_parts),
        level_from = level.from(),
        rows = level_rows(level.org(), (lo, hi), level_filter),
        markers = level_markers(lo, hi),
        shard = tables.shard,
    ))
}

/// P4b: a level data row's `Last` events as one array of `(time, value,
/// stale, shard)`, one element an event of [`super::super::rollup::LAST_EVENTS`]
/// that the row holds: its condition and time column are the event's own
/// (`LastEvent::when`, `LastEvent::time`), as the routed decoder reads them.
pub fn last_events() -> String {
    use super::super::rollup::{LAST_EVENTS, LastEvent};
    let stale = pulsus_model::STALE_NAN_BITS;
    let parts: Vec<String> = LAST_EVENTS
        .iter()
        .map(|e| {
            let when = level_when(e.when());
            let time = level_time(e.time());
            let is_stale = match e {
                LastEvent::Reading => {
                    format!("toUInt8(reinterpretAsUInt64(last) = {stale})")
                }
                LastEvent::StaleEnd => "toUInt8(1)".to_string(),
            };
            format!("if({when}, [({time}, last, {is_stale}, toUInt32(0))], [])")
        })
        .collect();
    format!("arrayConcat({})", parts.join(", "))
}

/// P4b: a level row's time column, by name.
pub fn level_time(t: super::super::rollup::LevelTime) -> &'static str {
    use super::super::rollup::LevelTime;
    match t {
        LevelTime::Last => "t_last",
        LevelTime::End => "t_end",
    }
}

/// P4b: the text of when a level row holds an event.
pub fn level_when(w: super::super::rollup::LevelWhen) -> String {
    use super::super::rollup::LevelWhen;
    match w {
        LevelWhen::Set(t) => format!("{} > 0", level_time(t)),
        LevelWhen::Flag(bit) => format!("bitAnd(flags, {bit}) != 0"),
    }
}

/// Issue #836: the expression naming a level row's shard: `_shard_num`
/// over the distributed tables, else `1`.
pub(in crate::metrics) fn shard_expr(distributed: bool) -> &'static str {
    if distributed { "_shard_num" } else { "1" }
}
