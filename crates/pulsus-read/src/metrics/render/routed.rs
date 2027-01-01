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
    /// the other routed selectors' listed conditions its form keeps.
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
    /// Counts of its own, as a tuple, in place of the one count.
    counts: Option<&'a str>,
}

/// What a read whose native histograms are counted first is read under: that
/// [`HistN`] counted none. The one text of it.
pub(crate) const NONE_COUNTED: &str = "hist_n = 0";

/// [`HistN`] over `read` and the count's alternatives `parts`.
pub(crate) fn hist_n<'a>(read: super::tenancy::TableRead<'a>, parts: &'a str) -> HistN<'a> {
    HistN {
        read,
        parts,
        counts: None,
    }
}

/// The `counts` over the same rows, as one tuple without a name (issue #873).
pub(crate) fn hist_counts<'a>(
    read: super::tenancy::TableRead<'a>,
    counts: &'a str,
    parts: &'a str,
) -> HistN<'a> {
    HistN {
        read,
        parts,
        counts: Some(counts),
    }
}

impl std::fmt::Display for HistN<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.counts {
            None => f.write_str("ifNull((SELECT count()")?,
            Some(counts) => write!(f, "(SELECT ({counts})")?,
        }
        write!(
            f,
            " FROM {} WHERE {} AND ({}))",
            self.read.from(),
            self.read.org(),
            self.parts
        )?;
        match self.counts {
            None => f.write_str(", 0) AS hist_n"),
            Some(_) => Ok(()),
        }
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

/// P3b: a level side's part of the count: its series' histograms.
pub fn hist_part(set: Set<'_>, window: (i64, i64)) -> String {
    hist_part_read(set, window, None)
}

/// The same of those alone that `read` tells, where it is given.
pub(crate) fn hist_part_read(set: Set<'_>, window: (i64, i64), read: Option<&str>) -> String {
    let and = if read.is_some() { " AND " } else { "" };
    sql_text(format_args!(
        "({} AND {}{and}{})",
        member(Col::Fp, set),
        super::sample::sample_window(window),
        read.unwrap_or_default()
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
}

/// Issue #989 step 9b-2: the form a routed statement takes, chosen by
/// [`GatedRead::choose`].
#[derive(Debug)]
pub struct RoutedForm {
    pub named: Named,
    /// Whether it counts the other routed selectors' parts too.
    pub others: bool,
    /// P3b: whether it is the first offered: the list with the others'
    /// parts, or the list alone when no other was offered.
    pub first_form: bool,
}

/// Issue #989 step 9b-2: a gated routed read before its form is chosen: what
/// its statement reads, prepared once for the choice and for the writing.
#[derive(Debug)]
pub struct GatedRead<'a> {
    pub tables: RoutedTables<'a>,
    pub name: &'a str,
    pub window: RoutedWindow,
    /// The other listed routed selectors' histogram conditions.
    pub others: Vec<&'a str>,
}

impl GatedRead<'_> {
    /// Issue #989 steps 6.2b and 9b-2: the one choice of the statement's
    /// form, by text fit: the list with the others' parts, the list alone,
    /// the lookup with the others, the lookup alone, the first under
    /// `text_cap` (the last whatever its length). Each form is counted, not
    /// written. It keeps the naming the form uses and drops the other.
    pub fn choose(
        &self,
        tenant: &Tenant,
        listed: Option<Named>,
        lookup: Named,
        text_cap: u64,
    ) -> RoutedForm {
        use super::super::exec::text_len;
        use crate::querytext::fits_len;
        let fits = |named: &Named, others| {
            fits_len(
                self.text(tenant, others, named.as_ref(), text_len),
                text_cap,
            )
        };
        let form = |named, others, first_form| RoutedForm {
            named,
            others,
            first_form,
        };
        let offered = !self.others.is_empty();
        if let Some(named) = listed {
            if offered && fits(&named, true) {
                return form(named, true, true);
            }
            if fits(&named, false) {
                return form(named, false, !offered);
            }
        }
        let others = offered && fits(&lookup, true);
        form(lookup, others, false)
    }

    /// The statement in the form chosen.
    pub fn write(&self, tenant: &Tenant, others: bool, named: NamedRef<'_>) -> String {
        self.text(tenant, others, named, sql_text)
    }

    /// The one text of a form, which the choice counts and
    /// [`GatedRead::write`] writes.
    fn text<R>(
        &self,
        tenant: &Tenant,
        others: bool,
        named: NamedRef<'_>,
        text: fn(std::fmt::Arguments<'_>) -> R,
    ) -> R {
        let with: &[&str] = if others { &self.others } else { &[] };
        routed_statement(
            tenant,
            &self.tables,
            self.name,
            &self.window,
            RoutedFetch::Gated,
            named,
            with,
            text,
        )
    }
}

/// Issue #989 step 6.2b: the routed statement in the form
/// [`GatedRead::choose`] takes under `text_cap`: the two halves in one call,
/// for tests; the engine chooses and writes in its own steps.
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
    let read = GatedRead {
        tables: *tables,
        name,
        window: *window,
        others: others.to_vec(),
    };
    let form = read.choose(
        tenant,
        known.map(Named::by_list),
        Named::by_lookup(ids),
        text_cap,
    );
    Routed {
        sql: read.write(tenant, form.others, form.named.as_ref()),
        named: form.named,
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
        sql_text,
    )
}

/// A routed read's columns and row order, gated or raw.
const ROUTED_COLUMNS: &str =
    "SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard";
const ROUTED_ORDER: &str = "ORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)";

/// Plan section 2.3: the level arm, the raw arms (read only with
/// `hist_n > 0`), with no list the labels arm, and `hist_n`'s own row.
/// Read again raw (addendum r6): the raw arms alone, ungated, and with no
/// list the labels arm. Issue #836: the level arm's scan also returns the
/// level's run rows overlapping the window (ID `0`, with their shard), so
/// the replica that answers a shard's data rows answers its built point.
/// `text` takes the whole text: [`sql_text`] writes it, `exec::text_len`
/// counts it (issue #989 step 9b-2).
#[allow(clippy::too_many_arguments)]
fn routed_statement<R>(
    tenant: &Tenant,
    tables: &RoutedTables<'_>,
    name: &str,
    window: &RoutedWindow,
    fetch: RoutedFetch,
    named: NamedRef<'_>,
    others: &[&str],
    text: fn(std::fmt::Arguments<'_>) -> R,
) -> R {
    let lit = TenantLit::of(tenant);
    let samples = table_read(tables.samples, None, &lit);
    let hs = table_read(tables.hist, Some("hs"), &lit);
    let (lo, hi) = window.level;
    // The histogram column of an arm that reads none.
    let no_hist = std::fmt::from_fn(|f| write!(f, "CAST([], 'Array({HIST_TUPLE})')"));
    let (level_filter, raw_filter) = (
        member(Col::Fp, named.set()).global(),
        member(Col::Fp, named.set()),
    );
    // The labels arm is written exactly when the labels come from the
    // statement's rows: the lookup's own text names its series.
    let labels = match named.labels_from() {
        LabelSource::Rows => Some(super::series::one_name_labels(
            tenant,
            tables.labels,
            name,
            named.text(),
        )),
        LabelSource::List | LabelSource::Groups | LabelSource::PerRead => None,
    };
    let labels_arm = std::fmt::from_fn(|formatter| {
        let Some(labels) = &labels else {
            return Ok(());
        };
        write!(
            formatter,
            "  UNION ALL
  SELECT toUInt8(2) AS arm, fingerprint, toInt64(0) AS t, toInt64(0) AS t_last, 0. AS last, 0. AS min,
         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, {no_hist} AS h, labels, toUInt32(0) AS shard
  FROM (
{labels}
  )
"
        )
    });
    // Issue #989 step 9b-2: both written into the statement as it is
    // written or counted, so neither is a text of its own.
    let raw_arms = |gate: &'static str| {
        let (samples, hs, raw_filter, no_hist) = (&samples, &hs, &raw_filter, &no_hist);
        std::fmt::from_fn(move |f| {
            f.write_fmt(format_args!(
                "  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,
         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, {no_hist} AS h, '' AS labels, toUInt32(0) AS shard
  FROM {samples_from}
  WHERE {samples_org} AND {samples_window} AND {raw_filter}{gate}
  UNION ALL
  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,
         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,
         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,
                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,
                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), '{HIST_TUPLE}')] AS h, '' AS labels, toUInt32(0) AS shard
  FROM {hs_from}
  WHERE {hs_org} AND {hs_window} AND {raw_filter}{gate}
",
                samples_from = samples.from(),
                samples_org = samples.org(),
                samples_window = super::sample::sample_window(window.raw),
                hs_window = super::sample::window_over("hs.unix_milli", window.raw),
                hs_from = hs.from(),
                hs_org = hs.org(),
            ))
        })
    };
    if let RoutedFetch::Raw = fetch {
        return text(format_args!(
            "{ROUTED_COLUMNS} FROM (
{}{labels_arm})
{ROUTED_ORDER}",
            raw_arms("")
        ));
    }
    // The statement's own series as it names them, then the others'.
    let own = hist_part(named.set(), window.raw);
    let hist_parts = hist_alternatives(&[&own], others).unwrap_or_default();
    let hist_read = table_read(tables.hist, None, &lit);
    let level = table_read(tables.level, None, &lit);
    text(format_args!(
        "WITH {hist_n}
{ROUTED_COLUMNS} FROM (
  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,
         {no_hist} AS h, '' AS labels, toUInt32({shard}) AS shard
  FROM {level_from}
  WHERE {rows}
     OR {markers}
  UNION ALL
{}{labels_arm}  UNION ALL
  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,
         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, {no_hist} AS h, '' AS labels,
         toUInt32(0) AS shard
)
{ROUTED_ORDER}",
        raw_arms(" AND hist_n > 0"),
        hist_n = hist_n(hist_read, &hist_parts),
        level_from = level.from(),
        rows = level_rows(level.org(), (lo, hi), level_filter),
        markers = level_markers(lo, hi),
        shard = tables.shard,
    ))
}

/// P4b: a level data row's `Last` events as one array of `(time, value,
/// stale, shard)`, one element an event of [`super::super::rollup::LAST_EVENTS`]
/// that the row holds: its condition, time column and value are the event's
/// own (`LastEvent::when`, `time`, `value`), as the routed decoder reads them.
pub fn last_events() -> String {
    use super::super::rollup::{LAST_EVENTS, LastEvent};
    let stale = pulsus_model::STALE_NAN_BITS;
    let parts: Vec<String> = LAST_EVENTS
        .iter()
        .map(|event| {
            let when = level_when(event.when());
            let time = level_time(event.time());
            // The marker's element is told by its flag; its value is not read.
            let reading = level_value(LastEvent::Reading.value().expect("a reading's"));
            let (value, is_stale) = match event.value().map(level_value) {
                Some(value) => (
                    value,
                    format!("toUInt8(reinterpretAsUInt64({value}) = {stale})"),
                ),
                None => (reading, "toUInt8(1)".to_string()),
            };
            format!("if({when}, [({time}, {value}, {is_stale}, toUInt32(0))], [])")
        })
        .collect();
    format!("arrayConcat({})", parts.join(", "))
}

/// P4b: a level row's time column, by name.
pub fn level_time(time: super::super::rollup::LevelTime) -> &'static str {
    use super::super::rollup::LevelTime;
    match time {
        LevelTime::Last => "t_last",
        LevelTime::End => "t_end",
    }
}

/// P4b: the text of when a level row holds an event.
pub fn level_when(when: super::super::rollup::LevelWhen) -> String {
    use super::super::rollup::LevelWhen;
    match when {
        LevelWhen::Set(t) => format!("{} > 0", level_time(t)),
        LevelWhen::Flag(bit) => format!("bitAnd(flags, {bit}) != 0"),
        LevelWhen::Counted => "count > 0".to_string(),
    }
}

/// Issue #989 step P7a: the text of what a level row's point is worth.
pub fn level_value(value: super::super::rollup::LevelValue) -> &'static str {
    use super::super::rollup::LevelValue;
    match value {
        LevelValue::Last => "last",
        LevelValue::Max => "max",
        LevelValue::Min => "min",
        LevelValue::Sum => "sum",
        LevelValue::Mean => "sum / count",
        LevelValue::Nan => "nan",
    }
}

/// Issue #836: the expression naming a level row's shard: `_shard_num`
/// over the distributed tables, else `1`.
pub(in crate::metrics) fn shard_expr(distributed: bool) -> &'static str {
    if distributed { "_shard_num" } else { "1" }
}
