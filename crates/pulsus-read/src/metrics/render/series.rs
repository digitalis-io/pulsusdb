//! Issue #989 step 6.3b: the PromQL series lookups and label reads, and
//! the helpers the discovery builders share with them.

use pulsus_model::{FpLiteral, Tenant};

use super::super::exec::BareText;
use super::super::matcher::{DataWindow, DiscoveryFilter, LabelMatcher, MatchOp};
use super::names::{Col, Set, member};
use super::series_where::{Lookup, SeriesTables, SeriesWhere};
use super::tenancy::{TenantLit, sql_text, table_read};
use crate::logql::escape::ch_string;

/// `metric_name = '<name>'`: one metric's scope on the lookup (issue #623).
pub(in crate::metrics) fn name_scope(metric_name: &str) -> String {
    format!("metric_name = {}", ch_string(metric_name))
}

/// Where in its key the lookup finds every name `matcher` can match, so it
/// reads that and not every name of the tenant: the names, where the pattern
/// spells them out, else the plain letters each begins with. `None` where the
/// pattern gives neither.
fn name_range(matcher: &LabelMatcher) -> Option<String> {
    if matcher.op != MatchOp::Re {
        return None;
    }
    let is_plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == ':';
    let pattern = matcher.value.strip_prefix('^').unwrap_or(&matcher.value);
    let names: Vec<String> = pattern.split('|').map(str::to_string).collect();
    if names
        .iter()
        .all(|name| !name.is_empty() && name.chars().all(is_plain))
    {
        return Some(names_scope(&names));
    }
    if has_other_starts(pattern) || has_silent_parts(pattern) {
        return None;
    }
    let plain = pattern.find(|c| !is_plain(c))?;
    // The letter before one of these need not be there.
    let optional = pattern[plain..].starts_with(|c| "?*{".contains(c));
    let start = &pattern[..plain.saturating_sub(usize::from(optional))];
    (!start.is_empty()).then(|| format!("startsWith(metric_name, {})", ch_string(start)))
}

/// Whether `pattern` may have alternatives of its own, outside any group, so
/// its names need not begin alike. `true` too where a `[` or `\` before the
/// last `|` leaves the groups untold.
fn has_other_starts(pattern: &str) -> bool {
    let mut depth = 0;
    let upto = pattern.rfind('|').map_or(0, |last| last + 1);
    pattern[..upto].chars().any(|letter| {
        depth += i32::from(letter == '(') - i32::from(letter == ')');
        letter == '[' || letter == '\\' || (letter == '|' && depth < 1)
    })
}

/// Whether `pattern` has a quoted span or sets a flag. Either may match
/// nothing and still stand between a letter and its repeat, so that `ac`
/// matches `ab\Q\E?c` and `ab(?i)?c`.
fn has_silent_parts(pattern: &str) -> bool {
    pattern.contains(r"\Q") || pattern.replace("(?:", "(").contains("(?")
}

/// `metric_name IN ('<a>', '<b>')`: several metrics' scope.
pub(in crate::metrics) fn names_scope(metric_names: &[String]) -> String {
    let name_list = metric_names
        .iter()
        .map(|n| ch_string(n))
        .collect::<Vec<_>>()
        .join(", ");
    format!("metric_name IN ({name_list})")
}

/// `fingerprint IN ('<id>', …)`: a set of series IDs already resolved, in
/// the set form ([`pulsus_model::FpSet`], issue #399).
///
/// The server converts each element to the `UInt128` column exactly, and
/// the list folds into one parse-tree node, so its length is bounded by the
/// text limit alone, which [`discovery_fetch_multi`] checks first.
pub(in crate::metrics) fn ids_scope(fps: &[FpLiteral]) -> String {
    member(Col::Fp, Set::Literals(fps)).text()
}

/// One series read (issue #623): the window on the activity table and every
/// matcher on the lookup, rendered by [`SeriesWhere`] — so "a user regex
/// rendered without its probe" is not expressible here from the sanctioned
/// components (see `super::series_where`'s module doc, which also states
/// the one unsealed crossing rustc does not police).
pub(in crate::metrics) fn series_read(
    tenant: &Tenant,
    window: DataWindow,
    scope: &[String],
    name_matchers: &[LabelMatcher],
    matchers: &[LabelMatcher],
) -> SeriesWhere {
    SeriesWhere::activity(
        tenant,
        window,
        Lookup {
            scope,
            name_matchers,
            matchers,
        },
    )
}

/// The lookup route's tables (issue #635): no label index, so every read
/// renders today's lookup statement.
pub(in crate::metrics) fn lookup_tables<'a>(
    series_table: &'a str,
    labels_table: &'a str,
) -> SeriesTables<'a> {
    SeriesTables {
        series: series_table,
        labels: labels_table,
        label_index: None,
        label_values: None,
    }
}

/// Statement 1 (issue #623): the IDs of `metric_name`'s series that
/// `matchers` select on the lookup and the activity table finds in
/// `window`. Inlined verbatim by issue #31's fallback as `fingerprint IN (
/// <this> )` against the sample tables, and bounded by the `info()`
/// cardinality probe. No `ORDER BY`: the caller needs a *set*, and `IN
/// (...)` ignores the repeats unmerged activity rows give. Issue #913: its
/// lookup is one scalar set, so a statement that nests it several times
/// matches labels once.
pub fn historical_series_subquery(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_name: &str,
    window: DataWindow,
    matchers: &[LabelMatcher],
) -> String {
    series_read(tenant, window, &[name_scope(metric_name)], &[], matchers)
        .ids(lookup_tables(series_table, labels_table))
}

/// Issue #82 (retroactive re-review, Finding 1): bounds an `info()`
/// node's DEGRADED-path (cache-miss) series-selection subquery — the
/// exact [`historical_series_subquery`] text
/// `super::super::labels::LabelledResolution::SqlFallback` already returns —
/// with a `LIMIT cap+1` (the group-B `distinct_metric_names_probe`
/// shape below), so the caller can COUNT the returned rows and reject
/// `> cap` BEFORE the unbounded subquery is ever inlined into the real
/// sample fetch (`sample_fetch_subquery`) — the info-family fetch is
/// bounded before materialization, never a post-fetch backstop.
///
/// **`DISTINCT` (#82 code-review round: the [high] over-count fix):**
/// the activity table holds one row per series per day, and more than one
/// until its parts merge, so one series active across a wide window yields
/// several rows sharing a fingerprint. The inner
/// [`historical_series_subquery`] deliberately does NOT dedup (safe for
/// the sample fetch's `IN (...)` SET semantics — do not change it), so
/// the probe deduplicates HERE: it must count DISTINCT series. The `LIMIT
/// cap+1` applies over the deduplicated set; `ORDER BY fingerprint` makes
/// the probe's own row set deterministic (only the COUNT matters).
pub fn info_series_cardinality_probe(series_subquery_sql: &str, cap: u64) -> String {
    format!(
        "SELECT DISTINCT fingerprint\nFROM (\n{series_subquery_sql}\n)\nORDER BY fingerprint\nLIMIT {}",
        one_past(cap)
    )
}

/// Statement 2 for one metric (issue #623): `fingerprint, metric_name,
/// labels`, one row per series of `metric_name` that `matchers` select and
/// the activity table finds in `window`. Used by the live differential
/// tests (a materialized comparison set against the in-process resolution)
/// and by any caller wanting the historical labels themselves rather than
/// an `IN (...)` sub-query.
pub fn historical_resolution_query(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_name: &str,
    window: DataWindow,
    matchers: &[LabelMatcher],
) -> String {
    series_read(tenant, window, &[name_scope(metric_name)], &[], matchers)
        .with_labels(lookup_tables(series_table, labels_table))
}

/// Issue #989 step 9b-2: how many rows a read under a cap of `cap` series
/// asks for: one more than it may have, so that a set over the cap shows as
/// one. A node's own series read and its fallback's take it from here.
pub(super) fn one_past(cap: u64) -> u64 {
    cap.saturating_add(1)
}

/// Issue #989 step P4a2: statement R of one concrete name: the labels of
/// the series `ids_sql` returns, scoped by `name`. The plain labelled read
/// and the pushed lookup read their members by this one text.
pub fn one_name_labels(tenant: &Tenant, labels_table: &str, name: &str, ids_sql: &str) -> String {
    series_labels_by_fingerprint(tenant, labels_table, &[name.to_string()], ids_sql)
}

/// Statement 4 (issue #623): `fingerprint, metric_name, labels` for the
/// series an ID statement selects (mirrors `logql::exec`'s stage-2
/// hydration precedent). Used only to hydrate the `SqlFallback` sample
/// fetch ([`super::sample::sample_fetch_subquery`]), with that fetch's
/// own ID statement ([`historical_series_subquery`]) — the statement the
/// samples were read by, so every ID a sample came back for is in it.
/// Issue #579 part 3: the ID statement rather than the IDs the samples
/// returned, which past a few thousand IDs is a statement the server
/// refuses as too big. `metric_names` scopes the lookup to a key range;
/// `any` collapses the copies the table holds until it merges.
pub fn series_labels_by_fingerprint(
    tenant: &Tenant,
    labels_table: &str,
    metric_names: &[String],
    ids_sql: &str,
) -> String {
    let lit = TenantLit::of(tenant);
    let labels_read = table_read(labels_table, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
         FROM (\n\
         \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
         \x20 FROM {}\n\
         \x20 WHERE {}\n\
         \x20   AND {}\n\
         \x20   AND {}\n\
         )\n\
         GROUP BY fingerprint\n\
         ORDER BY metric_name, fingerprint",
        labels_read.from(),
        labels_read.org(),
        names_scope(metric_names),
        member(Col::Fp, Set::Lookup(ids_sql)).close("    "),
    ))
}

/// [`discovery_query`] over `tables` (issue #635): a name-less filter with a
/// positive label matcher reads its IDs from the label index when `tables`
/// names it; every other filter renders [`discovery_query`]'s text.
pub(in crate::metrics) fn discovery_series_query(
    tenant: &Tenant,
    tables: SeriesTables<'_>,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> BareText {
    discovery_read(tenant, filter, window).labelled(tables)
}

/// Issue #635 part 3, statement R: the names and label sets of the series a
/// selector with no metric name and no `__name__` matcher selects in
/// `window`, through the label index when `tables` names it, in `(metric_name,
/// fingerprint)` order and capped at `cap + 1` rows, so a caller can tell
/// a result past `cap` from one at it.
pub(in crate::metrics) fn nameless_resolution_query(
    tenant: &Tenant,
    tables: SeriesTables<'_>,
    name_matchers: &[LabelMatcher],
    matchers: &[LabelMatcher],
    window: DataWindow,
    cap: u64,
) -> String {
    format!(
        "{}\nLIMIT {}",
        nameless_read(tenant, name_matchers, matchers, window).with_labels(tables),
        one_past(cap)
    )
}

/// Issue #635 part 3, statement 1: the IDs [`nameless_resolution_query`]
/// selects, as the sub-query the sample statements nest.
pub(in crate::metrics) fn nameless_ids_query(
    tenant: &Tenant,
    tables: SeriesTables<'_>,
    name_matchers: &[LabelMatcher],
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> String {
    nameless_read(tenant, name_matchers, matchers, window).ids(tables)
}

/// Issue #904 part 5: the names and label sets of the series statement 1
/// (`ids_sql`) selects, capped at `cap + 1` rows: the labels branch of a
/// name-less selector's one statement.
pub(in crate::metrics) fn nameless_series_labels(
    tenant: &Tenant,
    labels_table: &str,
    ids_sql: &str,
    cap: u64,
) -> String {
    let lit = TenantLit::of(tenant);
    let labels_read = table_read(labels_table, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
         FROM (\n\
         \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
         \x20 FROM {}\n\
         \x20 WHERE {}\n\
         \x20   AND {}\n\
         )\n\
         GROUP BY fingerprint\n\
         LIMIT {}",
        labels_read.from(),
        labels_read.org(),
        member(Col::Fp, Set::Lookup(ids_sql)).close("    "),
        one_past(cap)
    ))
}

/// The series read of a selector with no metric name.
fn nameless_read(
    tenant: &Tenant,
    name_matchers: &[LabelMatcher],
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> SeriesWhere {
    let scope: Vec<String> = name_matchers.iter().filter_map(name_range).collect();
    series_read(tenant, window, &scope, name_matchers, matchers)
}

/// The one series read [`discovery_query`] and
/// [`discovery_distinct_names_query`] share: the same window and the same
/// lookup predicates, so the two cannot disagree about which series
/// `filter` selects. `the_two_discovery_builders_share_one_where_byte_for_byte`
/// below is what would catch a hand-derived second form.
pub(in crate::metrics) fn discovery_read(
    tenant: &Tenant,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> SeriesWhere {
    let scope: Vec<String> = filter.metric_name.iter().map(|n| name_scope(n)).collect();
    series_read(
        tenant,
        window,
        &scope,
        &filter.name_matchers,
        &filter.matchers,
    )
}

/// Issue #980 part 2: statement 1 of a selector the label cache cannot
/// list: its series' IDs, names and labels
/// ([`super::series::series_labels_by_fingerprint`]) over the selector's own
/// ID statement ([`super::series::historical_series_subquery`]), at most
/// `cap + 1` rows, so a caller sees when there are more than `cap`.
pub(crate) fn split_lookup_query(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_name: &str,
    window: DataWindow,
    matchers: &[super::super::matcher::LabelMatcher],
    cap: u64,
) -> String {
    let ids = super::series::historical_series_subquery(
        tenant,
        series_table,
        labels_table,
        metric_name,
        window,
        matchers,
    );
    format!(
        "{}\nLIMIT {}",
        one_name_labels(tenant, labels_table, metric_name, &ids),
        one_past(cap)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **#988**: where every name of a pattern is in the key, or nothing.
    #[test]
    fn t_988_4_where_the_names_of_a_pattern_are() {
        for (op, pattern, want) in [
            (
                MatchOp::Re,
                "node_cpu_seconds_total",
                Some("metric_name IN ('node_cpu_seconds_total')"),
            ),
            (
                MatchOp::Re,
                "node_.*",
                Some("startsWith(metric_name, 'node_')"),
            ),
            (
                MatchOp::Re,
                "^node_.+",
                Some("startsWith(metric_name, 'node_')"),
            ),
            (
                MatchOp::Re,
                "job:up:sum[0-9]",
                Some("startsWith(metric_name, 'job:up:sum')"),
            ),
            (MatchOp::Re, "ab+", Some("startsWith(metric_name, 'ab')")),
            (MatchOp::Re, "ab?c", Some("startsWith(metric_name, 'a')")),
            (MatchOp::Re, "ab*", Some("startsWith(metric_name, 'a')")),
            (MatchOp::Re, "ab{0,2}", Some("startsWith(metric_name, 'a')")),
            (MatchOp::Re, "a?", None),
            (
                MatchOp::Re,
                "node_a|up",
                Some("metric_name IN ('node_a', 'up')"),
            ),
            (
                MatchOp::Re,
                "^node_a|up",
                Some("metric_name IN ('node_a', 'up')"),
            ),
            (MatchOp::Re, "node_a|up.*", None),
            (
                MatchOp::Re,
                "node_m(1|2)[0-9]",
                Some("startsWith(metric_name, 'node_m')"),
            ),
            (
                MatchOp::Re,
                "node_(a|b(c|d))_total",
                Some("startsWith(metric_name, 'node_')"),
            ),
            (
                MatchOp::Re,
                "node_(?:a|b).*",
                Some("startsWith(metric_name, 'node_')"),
            ),
            // `ac` matches each of these.
            (MatchOp::Re, r"ab\Q\E?c", None),
            (MatchOp::Re, r"ab+\Q\E?c", None),
            (MatchOp::Re, "ab(?i)?c", None),
            (MatchOp::Re, "node_(a|b)|up", None),
            (MatchOp::Re, "node_a)|(up", None),
            (MatchOp::Re, "node_[(]|up", None),
            (MatchOp::Re, r"node_\(|up", None),
            (MatchOp::Re, "node_a|", None),
            (MatchOp::Re, "(node|up)_.*", None),
            (MatchOp::Re, "(?i)node_.*", None),
            (MatchOp::Re, ".*_total", None),
            (MatchOp::Re, "", None),
            (MatchOp::Nre, "node_.*", None),
            (MatchOp::Neq, "node_a", None),
        ] {
            let matcher = LabelMatcher {
                key: "__name__".to_string(),
                op,
                value: pattern.to_string(),
            };
            assert_eq!(name_range(&matcher).as_deref(), want, "{pattern}");
        }
    }
}
