//! Pure series-read SQL builders — the snapshot-testing surface for the
//! lookup and activity reads (issue #623; docs/schemas.md §2.1): every
//! matcher on `metric_labels`, the window on `metric_series`.
//! Every function here is `data -> String`: no `ChClient`, no I/O. Callers
//! ([`super::labels`]) pre-escape every user-controlled fragment before it
//! reaches these builders, via the single injection boundary this crate
//! already has ([`crate::logql::escape`]) — reused rather than duplicated,
//! per the position->primitive table below (architect plan amendment §2).
//!
//! **Escaping position -> primitive** (pinned, unit-tested in this file
//! rather than assumed from `logql`'s own coverage):
//!
//! | SQL position | Rendered as | Primitive |
//! |---|---|---|
//! | `metric_name = '<name>'` | ClickHouse string literal | [`ch_string`] |
//! | label key in `JSONExtractString(labels, '<key>')` | string literal (a *value argument*, never an identifier) | [`ch_string`] |
//! | Eq/Neq value `... = '<val>'` / `!= '<val>'` | string literal | [`ch_string`] |
//! | Re/Nre pattern `match(JSONExtractString(labels,'<key>'), '<pat>')` | fully-anchored `'(?-s)^(?:pat)$'` literal | the issue #240 PromQL RE2-authority exemption, callable ONLY from [`super::series_where`]'s sealed renderer — this file can name the escaper but cannot present the token its signature demands (`E0624`, measured) |
//!
//! The `(?-s)` prefix is issue #324: ClickHouse's `match()` sets RE2's
//! `dot_nl` option, so `.` matches a newline there and does not in RE2
//! itself — the escaper's own doc carries the measurement. Issue #315 adds
//! a constant, analysis-time compile probe alongside every regex
//! predicate, so a pattern RE2 rejects is rejected even when the query
//! window holds no rows for `match()` to run on.
//!
//! Absent-label semantics are unchanged from the in-process path:
//! `JSONExtractString` returns `''` for a missing key, matching
//! [`super::labels`]'s `""` rule for a missing [`pulsus_model::LabelSet`]
//! entry (load-bearing for the cache-vs-SQL differential test).
//!
//! **Placeholder-doubling is NOT this module's concern.** The anchored
//! literal always carries a literal `?` (the `(?-s)^(?:...)$` template) — the `clickhouse`
//! crate's `SqlBuilder` treats a bare `?` as an unbound bind placeholder
//! unless doubled. The canonical SQL text this module returns is
//! deliberately un-doubled (snapshot-testable, matches `logql::sql`'s own
//! contract); the doubling is applied once, at the execution boundary
//! (`logql::exec::escape_query_placeholders`'s pattern) — issue #31's
//! engine must apply it before this text reaches `ChClient::query_stream`,
//! exactly as `logql::exec` already does for its own regex SQL.

use pulsus_model::{FpLiteral, Tenant};

use crate::logql::escape::ch_string;

use super::matcher::{DataWindow, DiscoveryFilter, LabelMatcher};
use super::names::{Col, Set, member};
use super::series_where::{Lookup, SeriesTables, SeriesWhere};
use super::{TenantLit, sql_text, table_read};

/// `metric_name = '<name>'`: one metric's scope on the lookup (issue #623).
fn name_scope(metric_name: &str) -> String {
    format!("metric_name = {}", ch_string(metric_name))
}

/// `metric_name IN ('<a>', '<b>')`: several metrics' scope.
fn names_scope(metric_names: &[String]) -> String {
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
fn ids_scope(fps: &[FpLiteral]) -> String {
    member(Col::Fp, Set::Literals(fps)).text()
}

/// One series read (issue #623): the window on the activity table and every
/// matcher on the lookup, rendered by [`SeriesWhere`] — so "a user regex
/// rendered without its probe" is not expressible here from the sanctioned
/// components (see `super::series_where`'s module doc, which also states
/// the one unsealed crossing rustc does not police).
fn series_read(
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
fn lookup_tables<'a>(series_table: &'a str, labels_table: &'a str) -> SeriesTables<'a> {
    SeriesTables {
        series: series_table,
        labels: labels_table,
        label_index: None,
        label_values: None,
    }
}

/// The label cache's build (issue #880, `super::refresh`): every series
/// with a registration in `[lower_bound_ms, now_ms]`, from the lookup
/// table's own first and last registration. No `GROUP BY` and no `FINAL`:
/// a series appears once per unmerged part, and the index keeps the
/// newest bucket.
pub fn label_index_build_query(
    tenant: &Tenant,
    labels_table: &str,
    lower_bound_ms: i64,
    now_ms: i64,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(labels_table, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, metric_name, last_seen AS bucket_ms, labels\n\
         FROM {}\n\
         WHERE {}\n\
         \x20 AND last_seen >= {lower_bound_ms}\n\
         \x20 AND first_seen <= {now_ms}",
        r.from(),
        r.org()
    ))
}

/// The label cache's feed (issue #880, `super::refresh`): the series
/// registrations — `metric_landing`'s kind-2 rows — received in the fresh
/// range `[fresh_from_ms, ∞)` or the settled slice `[from_ms,
/// settled_to_ms)` (issue #913). The landing table is partitioned by
/// `received_ms`'s hour, so `received_ms >= from_ms` prunes every older
/// part. Each range is named by minute on the key's element (`/` truncates, as `intDiv` does), and exactly.
#[rustfmt::skip] // keeps the argument list on one line
pub fn label_index_feed_query(
    tenant: &Tenant,
    landing_table: &str,
    from_ms: i64,
    fresh_from_ms: i64,
    settled_to_ms: i64,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(landing_table, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, metric_name, unix_milli AS bucket_ms, labels\n\
         FROM {}\n\
         WHERE kind = 2\n\
         \x20 AND {}\n\
         \x20 AND received_ms >= {from_ms}\n\
         \x20 AND (if(kind = 2, intDiv(received_ms, 60000), 0) >= {}\n\
         \x20   OR (if(kind = 2, intDiv(received_ms, 60000), 0) >= {} AND if(kind = 2, intDiv(received_ms, 60000), 0) <= {}))\n\x20 AND (received_ms >= {fresh_from_ms} OR received_ms < {settled_to_ms})",
        r.from(), r.org(), fresh_from_ms / 60_000, from_ms / 60_000, (settled_to_ms - 1) / 60_000
    ))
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
/// `super::labels::LabelledResolution::SqlFallback` already returns —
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
        cap.saturating_add(1)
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

/// Statement 4 (issue #623): `fingerprint, metric_name, labels` for the
/// series an ID statement selects (mirrors `logql::exec`'s stage-2
/// hydration precedent). Used only to hydrate the `SqlFallback` sample
/// fetch ([`super::sample_sql::sample_fetch_subquery`]), with that fetch's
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
    let r = table_read(labels_table, None, &lit);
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
        r.from(),
        r.org(),
        names_scope(metric_names),
        member(Col::Fp, Set::Lookup(ids_sql)).close("    "),
    ))
}

/// Issue #32's discovery query, statement 2 (issue #623): `fingerprint,
/// metric_name, labels` for **all** series matching `filter` in `window` —
/// used by `MetricsEngine::{label_names,label_values,series}`, which apply
/// their **own** window here rather than trusting the label cache's wider
/// (whole-`PULSUS_CACHE_WINDOW`) resident superset (#30 handoff AC: the
/// cache's superset must not leak into a discovery response for a narrower
/// request window). `filter.metric_name == None` renders no name scope —
/// "every metric", the reference's own `/labels`/`/label/{name}/values`
/// semantics when `match[]` is omitted (docs/api.md §3.3). Each row
/// carries its own `metric_name`, which a name-less filter's caller needs
/// for `__name__`.
pub fn discovery_query(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> String {
    discovery_read(tenant, filter, window).with_labels(lookup_tables(series_table, labels_table))
}

/// [`discovery_query`] over `t` (issue #635): a name-less filter with a
/// positive label matcher reads its IDs from the label index when `t`
/// names it; every other filter renders [`discovery_query`]'s text.
pub(super) fn discovery_series_query(
    tenant: &Tenant,
    t: SeriesTables<'_>,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> String {
    discovery_read(tenant, filter, window).with_labels(t)
}

/// [`discovery_distinct_names_query`] over `t` (issue #635).
pub(super) fn discovery_names_query(
    tenant: &Tenant,
    t: SeriesTables<'_>,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> String {
    format!(
        "SELECT DISTINCT metric_name\n{}\nORDER BY metric_name",
        discovery_read(tenant, filter, window).ids_from_where(t)
    )
}

/// Issue #635: `/labels` for one name-less filter, answered from the label
/// index — the distinct keys of the series `filter` selects in `window`.
pub(super) fn discovery_label_names_query(
    tenant: &Tenant,
    t: SeriesTables<'_>,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> String {
    discovery_read(tenant, filter, window).label_keys(t)
}

/// Issue #635: `/label/{key}/values` for one name-less filter, answered
/// from the label index.
pub(super) fn discovery_label_values_query(
    tenant: &Tenant,
    t: SeriesTables<'_>,
    key: &str,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> String {
    discovery_read(tenant, filter, window).label_values(key, t)
}

/// Issue #635 part 3, statement R: the names and label sets of the series a
/// selector with no metric name and no `__name__` matcher selects in
/// `window`, through the label index when `t` names it, in `(metric_name,
/// fingerprint)` order and capped at `cap + 1` rows, so a caller can tell
/// a result past `cap` from one at it.
pub(super) fn nameless_resolution_query(
    tenant: &Tenant,
    t: SeriesTables<'_>,
    matchers: &[LabelMatcher],
    window: DataWindow,
    cap: u64,
) -> String {
    format!(
        "{}\nLIMIT {}",
        discovery_series_query(tenant, t, &nameless_filter(matchers), window),
        cap.saturating_add(1)
    )
}

/// Issue #635 part 3, statement 1: the IDs [`nameless_resolution_query`]
/// selects, as the sub-query the sample statements nest.
pub(super) fn nameless_ids_query(
    tenant: &Tenant,
    t: SeriesTables<'_>,
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> String {
    discovery_read(tenant, &nameless_filter(matchers), window).ids(t)
}

/// Issue #904 part 5: the names and label sets of the series statement 1
/// (`ids_sql`) selects, capped at `cap + 1` rows: the labels branch of a
/// name-less selector's one statement.
pub(super) fn nameless_series_labels(
    tenant: &Tenant,
    labels_table: &str,
    ids_sql: &str,
    cap: u64,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(labels_table, None, &lit);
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
        r.from(),
        r.org(),
        member(Col::Fp, Set::Lookup(ids_sql)).close("    "),
        cap.saturating_add(1)
    ))
}

/// Issue #579 part 3: the IDs of the series a selector with no concrete
/// metric name and at least one `__name__` matcher selects in `window`, as
/// the sub-query a pushed shape-A statement nests.
pub fn name_matcher_ids_query(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    name_matchers: &[LabelMatcher],
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> String {
    series_read(tenant, window, &[], name_matchers, matchers)
        .ids(lookup_tables(series_table, labels_table))
}

/// The filter of a selector with no metric name and no `__name__` matcher.
fn nameless_filter(matchers: &[LabelMatcher]) -> DiscoveryFilter {
    DiscoveryFilter {
        metric_name: None,
        name_matchers: Vec::new(),
        matchers: matchers.to_vec(),
    }
}

/// The one series read [`discovery_query`] and
/// [`discovery_distinct_names_query`] share: the same window and the same
/// lookup predicates, so the two cannot disagree about which series
/// `filter` selects. `the_two_discovery_builders_share_one_where_byte_for_byte`
/// below is what would catch a hand-derived second form.
fn discovery_read(tenant: &Tenant, filter: &DiscoveryFilter, window: DataWindow) -> SeriesWhere {
    let scope: Vec<String> = filter.metric_name.iter().map(|n| name_scope(n)).collect();
    series_read(
        tenant,
        window,
        &scope,
        &filter.name_matchers,
        &filter.matchers,
    )
}

/// Issue #472's narrow discovery projection, statement 3 (issue #623): the
/// distinct metric names of exactly the series [`discovery_query`] would
/// have returned, for the SAME `filter` and `window`.
///
/// **Why the answer is unchanged.** Both read the activity rows in the
/// window whose IDs the lookup predicates select (one [`discovery_read`]);
/// the activity row carries the series' name, so the distinct names of
/// that set are the names of [`discovery_query`]'s rows.
///
/// **The lookup is dropped from the statement, which is not the same as
/// never being read.** With no `match[]` — the discovery client's actual
/// first call — there is no lookup predicate, so `metric_labels` is not
/// referenced at all and the statement reads the activity table alone
/// (#472). With matchers it reads the lookup to evaluate them; the win
/// there is transport and parse count (rows collapse from one-per-series to
/// one-per-metric-name, and `parse_canonical_label_set` is not called at
/// all), not bytes read.
///
/// **NO `LIMIT`.** The discovery `limit` stays a response-size cap applied
/// last, in the handler (docs/api.md §3.3).
pub fn discovery_distinct_names_query(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    filter: &DiscoveryFilter,
    window: DataWindow,
) -> String {
    format!(
        "SELECT DISTINCT metric_name\n{}\nORDER BY metric_name",
        discovery_read(tenant, filter, window)
            .ids_from_where(lookup_tables(series_table, labels_table))
    )
}

/// Issue #89's discovery analog of [`super::sample_sql::sample_fetch_multi`],
/// statement 2 (issue #623): ONE query for a regex/negated-`__name__` selector's
/// whole resolved candidate set, scoped on the lookup to `metric_name IN
/// (<resolved names>) AND fingerprint IN (<resolved IDs>)`. The IDs come from
/// the label cache, which holds every series active in its whole window, so the
/// request window is applied here by the activity read — the cache's wider
/// superset never leaks into a narrower response (`discovery_series`).
pub fn discovery_fetch_multi(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_names: &[String],
    fps: &[FpLiteral],
    window: DataWindow,
) -> Result<String, crate::logql::TooBroadReason> {
    crate::querytext::ensure_fingerprint_set_fits(&pulsus_model::FpSet(fps))?;
    let scope = [names_scope(metric_names), ids_scope(fps)];
    Ok(series_read(tenant, window, &scope, &[], &[])
        .with_labels(lookup_tables(series_table, labels_table)))
}

/// Issue #96's degraded-cache discovery **probe**, statement 3 with the
/// selector's **name matchers** on the lookup (issue #623): the bounded
/// `SELECT DISTINCT metric_name` that resolves the candidate metric-name
/// set when the resident label cache cannot (cold / stale /
/// out-of-window / regex-cache-full — [`MultiMetricResolution::
/// Unresolvable`](super::labels::MultiMetricResolution::Unresolvable)). The
/// ordinary label matchers apply later, in the [`discovery_fetch_by_names`]
/// fetch — a deliberately cheap names-only probe with a fail-safe superset
/// cap (the #96 adjudication).
///
/// `LIMIT {fanout_cap + 1}` bounds the **returned** row count: the caller
/// aborts to `QueryTooBroad(MetricFanout)` when it sees more than
/// `fanout_cap` rows, never an unbounded `IN` set. The `+1` is computed
/// with [`u64::saturating_add`] as inert defense-in-depth for builder
/// totality; config load caps `fanout_cap` at
/// `pulsus_config::PROMQL_MAX_METRIC_FANOUT_CEILING` (issue #96
/// retroactive re-review), so at runtime `cap + 1` never saturates.
pub fn distinct_metric_names_probe(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    name_matchers: &[LabelMatcher],
    window: DataWindow,
    fanout_cap: u64,
) -> String {
    format!(
        "SELECT DISTINCT metric_name\n{}\nORDER BY metric_name\nLIMIT {}",
        series_read(tenant, window, &[], name_matchers, &[])
            .ids_from_where(lookup_tables(series_table, labels_table)),
        fanout_cap.saturating_add(1)
    )
}

/// Issue #96's degraded-cache discovery **fetch**, statement 2 (issue
/// #623): the names-only analog of [`discovery_fetch_multi`], scoped on the
/// lookup to `metric_name IN (<probed names>)` with the ordinary **label
/// matchers** applied there and the request window applied by the activity
/// read, so the below-cap result set is the warm
/// [`discovery_fetch_multi`] path's. `metric_names` is the probe's sorted,
/// deduped, non-empty output (caller guarantees non-empty — an empty probe
/// result skips the fetch entirely).
pub fn discovery_fetch_by_names(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_names: &[String],
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> String {
    series_read(tenant, window, &[names_scope(metric_names)], &[], matchers)
        .with_labels(lookup_tables(series_table, labels_table))
}

/// `GET /api/v1/metadata` (issues #32 and #500): every distinct
/// `(metric_type, help, unit)` of each name in `tenant`. `metric_metadata`
/// is a `ReplacingMergeTree(updated_ns)` keyed by the whole descriptor
/// (docs/schemas.md §2.1), so a resend collapses on merge; merges are not
/// guaranteed, so the read groups by the descriptor. The name is the base
/// family name as the writer stored it, never stripped here.
///
/// `metric` selects one name. `limit` counts names after `metric` has
/// selected them, as a sub-query of the first `limit` names; `limit = 0`
/// returns nothing. `limit_per_metric` above 0 keeps each name's first that
/// many entries, in `type`, `help`, `unit` order; 0 or a negative value is
/// no limit.
pub fn metadata_query(
    tenant: &Tenant,
    metadata_table: &str,
    metric: Option<&str>,
    limit: Option<usize>,
    limit_per_metric: Option<i64>,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(metadata_table, None, &lit);
    let name = metric.map(ch_string);
    let name = name.as_deref();
    let scope = std::fmt::from_fn(|f| match name {
        Some(name) => write!(f, " AND metric_name = {name}"),
        None => Ok(()),
    });
    let named = std::fmt::from_fn(|f| match name {
        Some(_) => write!(f, "\n {scope}"),
        None => Ok(()),
    });
    let per_metric = std::fmt::from_fn(|f| match limit_per_metric.filter(|k| *k > 0) {
        Some(k) => write!(f, "\nLIMIT {k} BY metric_name"),
        None => Ok(()),
    });
    sql_text(format_args!(
        "SELECT metric_name, metric_type, help, unit\nFROM {}\nWHERE {}{named}{limited}\n\
         GROUP BY metric_name, metric_type, help, unit\n\
         ORDER BY metric_name, metric_type, help, unit{per_metric}",
        r.from(),
        r.org(),
        limited = std::fmt::from_fn(|f| match limit {
            Some(n) => write!(
                f,
                "\n  AND metric_name IN (SELECT metric_name FROM {} WHERE {}{scope} \
                 GROUP BY metric_name ORDER BY metric_name LIMIT {n})",
                r.from(),
                r.org()
            ),
            None => Ok(()),
        }),
    ))
}

/// Issue #501 part 2: the tables the four exemplar statements name —
/// `metric_exemplars`, the activity and lookup tables the ID statement
/// reads, and whether they are the distributed wrappers, which decides
/// `IN` or `GLOBAL IN` for the sets computed once on the initiator.
#[derive(Debug, Clone, Copy)]
pub(super) struct ExemplarTables<'a> {
    pub(super) exemplars: &'a str,
    pub(super) ids: SeriesTables<'a>,
    pub(super) distributed: bool,
}

impl ExemplarTables<'_> {
    /// `GLOBAL IN` when clustered: the set is computed once on the
    /// initiator over every shard and sent to each, because a series'
    /// registration and its exemplar can sit on different nodes.
    fn global_in(&self) -> &'static str {
        if self.distributed { "GLOBAL IN" } else { "IN" }
    }
}

/// The exemplar statements' series condition: per filter, `fingerprint
/// {IN}` the ID statement `/api/v1/series` renders for it, joined by
/// `OR`.
fn exemplar_selection(
    tenant: &Tenant,
    t: ExemplarTables<'_>,
    filters: &[DiscoveryFilter],
    window: DataWindow,
) -> String {
    filters
        .iter()
        .map(|f| {
            format!(
                "fingerprint {} (\nSELECT fingerprint\n{}\n)",
                t.global_in(),
                discovery_read(tenant, f, window).ids_from_where(t.ids)
            )
        })
        .collect::<Vec<_>>()
        .join("\n    OR ")
}

/// Statement C (issue #501 part 2): the stored exemplars of the selected
/// series in the request window, counted, and the window they span.
pub(super) fn exemplar_count_query(
    tenant: &Tenant,
    t: ExemplarTables<'_>,
    filters: &[DiscoveryFilter],
    window: DataWindow,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(t.exemplars, None, &lit);
    sql_text(format_args!(
        "SELECT count() AS n, min(unix_milli) AS lo, max(unix_milli) AS hi\n\
         FROM {}\n\
         WHERE {}\n\
         \x20 AND unix_milli >= {} AND unix_milli <= {}\n\
         \x20 AND ({})",
        r.from(),
        r.org(),
        window.start_ms,
        window.end_ms,
        exemplar_selection(tenant, t, filters, window)
    ))
}

/// Statement A (issue #501 part 2): every distinct exemplar of the selected
/// series in C's `[lo, hi]`, at most 100,001 rows: a 100,001st row, or a
/// node's code 158 past its own `max_rows_to_group_by`, shows more than
/// the 100,000 an answer carries (shards under it can merge to more).
pub(super) fn exemplar_rows_query(
    tenant: &Tenant,
    t: ExemplarTables<'_>,
    filters: &[DiscoveryFilter],
    window: DataWindow,
    lo: i64,
    hi: i64,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(t.exemplars, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, unix_milli, value, trace_id, span_id, labels\n\
         FROM {}\n\
         WHERE {}\n\
         \x20 AND unix_milli >= {lo} AND unix_milli <= {hi}\n\
         \x20 AND ({})\n\
         GROUP BY fingerprint, unix_milli, value, trace_id, span_id, labels\n\
         ORDER BY fingerprint, unix_milli, value, trace_id, span_id, labels\n\
         LIMIT {}",
        r.from(),
        r.org(),
        exemplar_selection(tenant, t, filters, window),
        super::exemplars::EXEMPLAR_SENTINEL_ROW
    ))
}

/// Statement T (issue #501 part 2): per epoch-aligned slice of `w` ms in
/// C's `[lo, hi]`, the one exemplar with the highest value, the earliest
/// of equal values, then the lowest series ID, trace, span and labels.
#[allow(clippy::too_many_arguments)]
pub(super) fn exemplar_thinned_query(
    tenant: &Tenant,
    t: ExemplarTables<'_>,
    filters: &[DiscoveryFilter],
    window: DataWindow,
    lo: i64,
    hi: i64,
    w: i64,
) -> String {
    let lit = TenantLit::of(tenant);
    let r = table_read(t.exemplars, None, &lit);
    sql_text(format_args!(
        "SELECT e.1 AS fingerprint, e.2 AS unix_milli, e.3 AS value, e.4 AS trace_id, e.5 AS span_id, e.6 AS labels\n\
         FROM (\n\
         \x20 SELECT intDiv(unix_milli, {w}) AS slice,\n\
         \x20        argMin(tuple(fingerprint, unix_milli, value, trace_id, span_id, labels),\n\
         \x20               tuple(-value, unix_milli, fingerprint, trace_id, span_id, labels)) AS e\n\
         \x20 FROM {}\n\
         \x20 WHERE {}\n\
         \x20   AND unix_milli >= {lo} AND unix_milli <= {hi}\n\
         \x20   AND ({})\n\
         \x20 GROUP BY slice\n\
         \x20 ORDER BY slice\n\
         \x20 LIMIT {}\n\
         )",
        r.from(),
        r.org(),
        exemplar_selection(tenant, t, filters, window),
        super::exemplars::EXEMPLAR_ANSWER_CAP
    ))
}

/// Statement H (issue #501 part 2): the name and label set of each series
/// whose ID is in `fps`, the decimal IDs comma-joined, one row per series.
/// The ID set is a table-less sub-query over one string literal, so every
/// shard computes the same set; the name set lets the read use the
/// lookup's whole key.
pub(super) fn exemplar_series_query(tenant: &Tenant, t: ExemplarTables<'_>, fps: &str) -> String {
    let ids = format!(
        "SELECT toUInt128(arrayJoin(splitByChar(',', {})))",
        ch_string(fps)
    );
    let lit = TenantLit::of(tenant);
    let labels = table_read(t.ids.labels, None, &lit);
    let series = table_read(t.ids.series, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, any(metric_name) AS series_name, any(labels) AS series_labels\n\
         FROM {labels_from}\n\
         WHERE {labels_org}\n\
         \x20 AND metric_name {in_} (\n\
         \x20   SELECT DISTINCT metric_name\n\
         \x20   FROM {series_from}\n\
         \x20   WHERE {series_org}\n\
         \x20     AND fingerprint IN ({ids})\n\
         \x20 )\n\
         \x20 AND fingerprint IN ({ids})\n\
         GROUP BY fingerprint",
        labels_from = labels.from(),
        labels_org = labels.org(),
        series_from = series.from(),
        series_org = series.org(),
        in_ = t.global_in(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **T62-6** (issue #989 step 6.2a): `ids_scope` over 2,000 literals is
    /// one allocation of its exact length, streamed, and the base's text.
    #[test]
    fn t62_6_ids_scope_is_one_exact_allocation() {
        use crate::metrics::names::{Col, Set, member};
        use crate::metrics::promql_recent::tests::alloc_meter;
        let lits: Vec<FpLiteral> = (0..2000u128)
            .map(|v| pulsus_model::Fingerprint::from_raw(v * 7_919 + 1).sql_literal())
            .collect();
        let want = format!("fingerprint IN ({})", pulsus_model::FpSet(&lits));
        let len = member(Col::Fp, Set::Literals(&lits)).len();
        alloc_meter::watch();
        let text = ids_scope(&lits);
        let count = alloc_meter::count();
        let peak = alloc_meter::stop();
        assert_eq!(text, want, "the base's text");
        assert_eq!(
            (count, peak, len),
            (1, want.len() as i64, want.len()),
            "(allocations, peak bytes, Member::len)"
        );
    }

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }
    use crate::metrics::anchored_re2_literal_for_test;
    use crate::metrics::matcher::MatchOp;
    use pulsus_model::Fingerprint;

    fn window() -> DataWindow {
        DataWindow {
            start_ms: 1_000,
            end_ms: 3_600_001,
        }
    }

    fn eq(key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op: MatchOp::Eq,
            value: value.to_string(),
        }
    }

    #[test]
    fn historical_series_subquery_renders_the_day_window() {
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "http_requests_total",
            window(),
            &[],
        );
        assert!(sql.contains("metric_name = 'http_requests_total'"));
        assert!(sql.contains("\n  AND day BETWEEN '1970-01-01' AND '1970-01-01'\n"));
        assert!(sql.starts_with("SELECT fingerprint\nFROM metric_series"));
    }

    #[test]
    fn historical_series_subquery_has_no_order_by_or_limit_1_by() {
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[eq("job", "api")],
        );
        assert!(!sql.contains("ORDER BY"));
        assert!(!sql.contains("LIMIT"));
    }

    /// #82 code-review round ([high] over-count fix): the probe wraps the
    /// non-deduplicated inner subquery (verbatim, unchanged) in a
    /// `SELECT DISTINCT fingerprint` so one series spanning many activity
    /// buckets consumes exactly ONE cardinality slot, with the
    /// `LIMIT cap+1` applied over the deduplicated set.
    #[test]
    fn info_series_cardinality_probe_dedups_fingerprints_before_the_cap_plus_one_limit() {
        let base = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "target_info",
            window(),
            &[],
        );
        let sql = info_series_cardinality_probe(&base, 999);
        assert_eq!(
            sql,
            format!(
                "SELECT DISTINCT fingerprint\nFROM (\n{base}\n)\nORDER BY fingerprint\nLIMIT 1000"
            )
        );
    }

    /// Boundary value (the `distinct_metric_names_probe` precedent): at
    /// the maximum accepted cap (`u64::MAX`) the `cap + 1` limit must NOT
    /// overflow or panic — `saturating_add(1)` clamps to `u64::MAX`.
    #[test]
    fn info_series_cardinality_probe_does_not_overflow_at_max_cap() {
        let base = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "target_info",
            window(),
            &[],
        );
        let sql = info_series_cardinality_probe(&base, u64::MAX);
        assert!(sql.ends_with(&format!("LIMIT {}", u64::MAX)), "got: {sql}");
    }

    #[test]
    fn series_labels_by_fingerprint_has_no_window_or_matcher_predicates() {
        let sql = series_labels_by_fingerprint(
            &no_tenant(),
            "metric_labels",
            &["up".to_string()],
            "SELECT fingerprint FROM ids",
        );
        assert!(!sql.contains("day BETWEEN"));
        assert!(!sql.contains("JSONExtractString"));
    }

    #[test]
    fn eq_matcher_renders_json_extract_equality() {
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[eq("job", "api")],
        );
        assert!(sql.contains("JSONExtractString(labels, 'job') = 'api'"));
    }

    #[test]
    fn neq_matcher_renders_json_extract_inequality() {
        let m = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Neq,
            value: "api".to_string(),
        };
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[m],
        );
        assert!(sql.contains("JSONExtractString(labels, 'job') != 'api'"));
    }

    #[test]
    fn re_matcher_renders_anchored_match() {
        let m = LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Re,
            value: "5..".to_string(),
        };
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[m],
        );
        assert!(sql.contains("match(JSONExtractString(labels, 'status'), '(?-s)^(?:5..)$')"));
    }

    #[test]
    fn nre_matcher_renders_negated_anchored_match() {
        let m = LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Nre,
            value: "5..".to_string(),
        };
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[m],
        );
        assert!(sql.contains("NOT match(JSONExtractString(labels, 'status'), '(?-s)^(?:5..)$')"));
    }

    fn re(key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op: MatchOp::Re,
            value: value.to_string(),
        }
    }

    /// Issue #324: every pattern this module hands ClickHouse carries RE2's
    /// `(?-s)` flag ahead of the anchor, so `match()`'s `dot_nl` default
    /// cannot make `.` match a newline. Pinned on the rendered SQL, not on
    /// the escaper, because the escaper demands a token only
    /// `series_where` can construct.
    #[test]
    fn every_rendered_pattern_carries_re2s_dot_excludes_newline_flag() {
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[re("status", "5..")],
        );
        assert_eq!(sql.matches("'(?-s)^(?:5..)$'").count(), 2, "got: {sql}");
        assert!(
            !sql.contains("'^(?:"),
            "an unprefixed anchored literal survived: {sql}"
        );
        assert_eq!(anchored_re2_literal_for_test("5.."), "'(?-s)^(?:5..)$'");
    }

    /// Issue #331: a matcher whose pattern carries a no-`i` flag-group
    /// head would silently select no rows (ClickHouse's analyzer leaks
    /// the head into its required substring), so the escaper appends
    /// `-i` to the head — a no-op the analyzer handles — and the
    /// `(?-s)` prefix composes in front unchanged. A head coexisting
    /// with an `i`-carrying one instead gets the never-matching `|$.`
    /// arm. Everything else must render exactly as issue #324 left it
    /// (previous test).
    #[test]
    fn issue_331_affected_matchers_render_the_analyzer_workaround() {
        assert_eq!(
            anchored_re2_literal_for_test("(?s:a.b)"),
            "'(?-s)^(?:(?s-i:a.b))$'"
        );
        assert_eq!(
            anchored_re2_literal_for_test("(?m)up$"),
            "'(?-s)^(?:(?m-i)up$)$'"
        );
        assert_eq!(
            anchored_re2_literal_for_test("(?i)(?s:ab)"),
            "'(?-s)^(?:(?i)(?s:ab))$|$.'"
        );
        // Fix round 3: not literal-leading -> the arm, by measurement.
        assert_eq!(
            anchored_re2_literal_for_test("(?s:.*5..)"),
            "'(?-s)^(?:(?s:.*5..))$|$.'"
        );
        // The workaround changes the row predicate and the issue #315
        // compile probe identically — they share the renderer.
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[re("status", "(?s:5..)")],
        );
        assert_eq!(
            sql.matches("'(?-s)^(?:(?s-i:5..))$'").count(),
            2,
            "got: {sql}"
        );
    }

    /// Issue #315: the compile probe is a **constant** `match()` folded at
    /// analysis time; since issue #623 it is its own line of the activity
    /// read, one per regex.
    #[test]
    fn a_regex_matcher_adds_a_constant_compile_probe_to_the_lower_bound() {
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[re("status", "5..")],
        );
        assert!(
            sql.contains("\n  AND 0 * match('', '(?-s)^(?:5..)$') = 0\n"),
            "got: {sql}"
        );
    }

    /// The probe names EVERY regex matcher, in matcher order — ClickHouse
    /// folds the sum left to right, so the first invalid pattern is the one
    /// reported, matching upstream's own order.
    #[test]
    fn the_compile_probe_names_every_regex_matcher_in_order() {
        let nre = LabelMatcher {
            key: "env".to_string(),
            op: MatchOp::Nre,
            value: "dev".to_string(),
        };
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[re("status", "5.."), eq("job", "api"), nre],
        );
        assert!(
            sql.contains(
                "\n  AND 0 * match('', '(?-s)^(?:5..)$') = 0\n  AND 0 * match('', \
                 '(?-s)^(?:dev)$') = 0\n"
            ),
            "got: {sql}"
        );
    }

    /// The other half, and the one that keeps the probe free: a matcher set
    /// with no regex renders byte-identically to before issue #315, so no
    /// EXPLAIN plan or snapshot moves for the common case.
    #[test]
    fn a_matcher_set_without_a_regex_renders_no_probe_at_all() {
        for matchers in [
            vec![],
            vec![eq("job", "api")],
            vec![LabelMatcher {
                key: "job".to_string(),
                op: MatchOp::Neq,
                value: "api".to_string(),
            }],
        ] {
            let sql = historical_series_subquery(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                window(),
                &matchers,
            );
            assert!(!sql.contains("0 * "), "got: {sql}");
            assert!(!sql.contains("match("), "got: {sql}");
        }
    }

    /// End-to-end shape check over today's builders. **Not** the guarantee
    /// that probe coverage is complete — this is a hand-maintained list,
    /// and review round 1 correctly rejected it as the primary defence: a
    /// seventh builder could be added without extending it. The guarantee
    /// is structural and lives in `super::series_where`, whose renderer is
    /// the only source of a bound or a `match()` predicate *from the
    /// sanctioned components* — the `_for_test` literal seam stays
    /// splicable by hand, per that module doc's "what rustc does not
    /// enforce" (`a_rendered_regex_and_its_compile_probe_are_inseparable`
    /// states the property; the module doc records the compile errors a
    /// builder gets for recombining the components). What this test still
    /// earns is that each
    /// builder actually *routes through* that renderer and splices the tail
    /// into the right place in its own statement.
    #[test]
    fn every_builder_that_renders_a_user_regex_also_renders_the_probe() {
        let filter = DiscoveryFilter {
            metric_name: Some("up".to_string()),
            name_matchers: vec![],
            matchers: vec![re("status", "5..")],
        };
        let nameless = DiscoveryFilter {
            metric_name: None,
            name_matchers: vec![],
            matchers: vec![re("status", "5..")],
        };
        let name_matcher = LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Re,
            value: "up.*".to_string(),
        };
        let built = [
            historical_series_subquery(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                window(),
                &[re("status", "5..")],
            ),
            historical_resolution_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                window(),
                &[re("status", "5..")],
            ),
            discovery_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &filter,
                window(),
            ),
            discovery_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &nameless,
                window(),
            ),
            // Issue #472's narrow projection shares `discovery_from_where`
            // with `discovery_query`, so it inherits the same sealed tail —
            // listed here anyway, because the list is what says a builder
            // was considered.
            discovery_distinct_names_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &filter,
                window(),
            ),
            discovery_distinct_names_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &nameless,
                window(),
            ),
            discovery_fetch_by_names(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &["up".to_string()],
                &[re("status", "5..")],
                window(),
            ),
            distinct_metric_names_probe(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &[name_matcher],
                window(),
                10,
            ),
        ];
        for sql in built {
            assert!(sql.contains("match("), "no user regex rendered: {sql}");
            assert!(
                sql.contains("0 * match('', "),
                "a user regex reached SQL with no compile probe: {sql}"
            );
        }
    }

    #[test]
    fn multiple_matchers_are_all_anded_together() {
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "http_requests_total",
            window(),
            &[eq("job", "api"), eq("env", "prod")],
        );
        assert!(sql.contains("JSONExtractString(labels, 'job') = 'api'"));
        assert!(sql.contains("JSONExtractString(labels, 'env') = 'prod'"));
        assert_eq!(sql.matches("JSONExtractString(labels,").count(), 2);
    }

    // --- injection tests (architect plan amendment §3) ---

    /// Label-KEY injection: a key containing `'`, `\`, and control chars
    /// renders as a single closed `ch_string` literal inside
    /// `JSONExtractString(labels, '...')` — no bare quote escapes the
    /// argument.
    #[test]
    fn label_key_injection_stays_inside_one_literal() {
        let payload = "job'; DROP TABLE metric_series; --\n\t\0";
        let m = eq(payload, "api");
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[m],
        );
        assert!(sql.contains(&format!(
            "JSONExtractString(labels, {})",
            ch_string(payload)
        )));
        assert_no_unescaped_quote(&ch_string(payload));
    }

    /// Regex-literal injection: an `=~` pattern carrying `'`, `\`, and a
    /// metacharacter renders inside one anchored `'^(?:...)$'` literal, and
    /// the whole literal survives the `?`-doubling round trip (only `?`
    /// characters are doubled; the escaped payload contains none extra).
    #[test]
    fn regex_literal_injection_stays_inside_one_anchored_literal() {
        let payload = r#"a'.*)$OR(1=1\b"#;
        let m = LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Re,
            value: payload.to_string(),
        };
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            "up",
            window(),
            &[m],
        );
        let expected = anchored_re2_literal_for_test(payload);
        assert_no_unescaped_quote(&expected);
        assert!(sql.contains(&format!(
            "match(JSONExtractString(labels, 'status'), {expected})"
        )));
        // The `^(?:...)$` template always carries a literal `?` — doubling
        // it must still round-trip to the same count of literal `?`s once
        // unbound (`??` -> `?`), i.e. the doubled form has exactly twice as
        // many `?` characters as the original.
        let doubled = expected.replace('?', "??");
        assert_eq!(
            doubled.matches('?').count(),
            2 * expected.matches('?').count()
        );
    }

    /// `metric_name` and Eq/Neq value injection: same single-literal
    /// neutralization.
    #[test]
    fn metric_name_and_value_injection_stay_inside_one_literal_each() {
        let name_payload = "up'; DROP TABLE metric_series; --";
        let value_payload = "api' OR '1'='1";
        let m = eq("job", value_payload);
        let sql = historical_series_subquery(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            name_payload,
            window(),
            &[m],
        );
        assert!(sql.contains(&format!("metric_name = {}", ch_string(name_payload))));
        assert!(sql.contains(&format!(
            "JSONExtractString(labels, 'job') = {}",
            ch_string(value_payload)
        )));
        assert_no_unescaped_quote(&ch_string(name_payload));
        assert_no_unescaped_quote(&ch_string(value_payload));
    }

    fn assert_no_unescaped_quote(literal: &str) {
        assert!(literal.starts_with('\'') && literal.ends_with('\''));
        let inner = &literal[1..literal.len() - 1];
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\' {
                chars.next();
                continue;
            }
            assert_ne!(c, '\'', "bare unescaped quote in {literal:?}");
        }
    }

    // --- discovery_query (issue #32) ---

    #[test]
    fn discovery_query_with_a_metric_name_filters_on_it() {
        let filter = DiscoveryFilter {
            metric_name: Some("up".to_string()),
            name_matchers: vec![],
            matchers: vec![eq("job", "api")],
        };
        let sql = discovery_query(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &filter,
            window(),
        );
        assert!(sql.contains("metric_name = 'up'"));
        assert!(sql.contains("JSONExtractString(labels, 'job') = 'api'"));
        assert!(sql.starts_with(
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM ("
        ));
        assert!(sql.ends_with("ORDER BY metric_name, fingerprint"));
    }

    #[test]
    fn discovery_query_without_a_metric_name_has_no_metric_name_predicate() {
        let filter = DiscoveryFilter::default();
        let sql = discovery_query(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &filter,
            window(),
        );
        assert!(!sql.contains("metric_name ="));
        assert!(sql.contains(" AND day BETWEEN '1970-01-01' AND '1970-01-01'\n"));
    }

    #[test]
    fn discovery_query_without_a_metric_name_still_applies_matchers() {
        let filter = DiscoveryFilter {
            metric_name: None,
            name_matchers: vec![],
            matchers: vec![eq("job", "api")],
        };
        let sql = discovery_query(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &filter,
            window(),
        );
        assert!(sql.contains("JSONExtractString(labels, 'job') = 'api'"));
    }

    #[test]
    fn discovery_query_metric_name_injection_stays_inside_one_literal() {
        let payload = "up'; DROP TABLE metric_series; --";
        let filter = DiscoveryFilter {
            metric_name: Some(payload.to_string()),
            name_matchers: vec![],
            matchers: vec![],
        };
        let sql = discovery_query(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &filter,
            window(),
        );
        assert!(sql.contains(&format!("metric_name = {}", ch_string(payload))));
        assert_no_unescaped_quote(&ch_string(payload));
    }

    // --- discovery_distinct_names_query (issue #472) ---

    /// The filter table AC1 and AC3 both range over: no name, a concrete
    /// name, one `Eq` matcher, one `Re` matcher, and a name carrying a
    /// hostile quote. Both statements are rendered from each element, so a
    /// head that drifts in only one of the five shapes is still caught.
    fn discovery_filter_table() -> Vec<(&'static str, DiscoveryFilter)> {
        vec![
            ("unfiltered", DiscoveryFilter::default()),
            (
                "concrete name",
                DiscoveryFilter {
                    metric_name: Some("up".to_string()),
                    name_matchers: vec![],
                    matchers: vec![],
                },
            ),
            (
                "one Eq matcher",
                DiscoveryFilter {
                    metric_name: None,
                    name_matchers: vec![],
                    matchers: vec![eq("job", "api")],
                },
            ),
            (
                "one Re matcher",
                DiscoveryFilter {
                    metric_name: None,
                    name_matchers: vec![],
                    matchers: vec![re("status", "5..")],
                },
            ),
            (
                "hostile-quote name",
                DiscoveryFilter {
                    metric_name: Some("up'; DROP TABLE metric_series; --".to_string()),
                    name_matchers: vec![],
                    matchers: vec![eq("job", "api")],
                },
            ),
        ]
    }

    /// Issue #472 AC3 (issue #623) — the two builders read the same series:
    /// the wide statement nests the narrow one's activity read, line for
    /// line, as the set its lookup rows are drawn from.
    ///
    /// **What it does not prove:** that the read is *shared* rather than
    /// duplicated-and-currently-equal. That is what [`discovery_read`]
    /// gives by construction, and construction is all it gives.
    #[test]
    fn the_two_discovery_builders_share_one_where_byte_for_byte() {
        for (what, filter) in discovery_filter_table() {
            let wide = discovery_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &filter,
                window(),
            );
            let narrow = discovery_distinct_names_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &filter,
                window(),
            );
            let body = narrow
                .strip_prefix("SELECT DISTINCT metric_name\n")
                .and_then(|rest| rest.strip_suffix("\nORDER BY metric_name"))
                .expect("the narrow statement is its projection around the series read");
            let nested: Vec<String> = body.lines().map(|l| format!("      {l}")).collect();
            assert!(
                wide.contains(&nested.join("\n")),
                "{what}: the wide statement nests the narrow one's read\n{wide}\n{narrow}"
            );
        }
    }

    // --- discovery_fetch_multi (issue #89) ---

    /// **T12 (issue #399): the discovery multi read refuses a list at the
    /// 8 MiB text limit**, with T11's sets and figures.
    #[test]
    fn discovery_fetch_multi_refuses_a_list_at_the_text_limit() {
        use crate::logql::TooBroadReason;
        let [a, b, c, d] = crate::metrics::sample_sql::preflight_sets();
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let window = DataWindow {
            start_ms: 3_600_001,
            end_ms: 7_300_000,
        };
        let run = |set: &[pulsus_model::FpLiteral]| {
            discovery_fetch_multi(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &["up".to_string()],
                set,
                window,
            )
        };
        assert_eq!(
            run(&a).err(),
            Some(TooBroadReason::QueryTextBytes {
                rendered_bytes: 8_388_610,
                cap
            })
        );
        assert_eq!(
            run(&b).err(),
            Some(TooBroadReason::QueryTextBytes {
                rendered_bytes: 8_388_608,
                cap
            })
        );
        assert!(run(&c).is_ok());
        assert!(run(&d).is_ok());
    }

    #[test]
    fn discovery_fetch_multi_masks_the_windows_hours() {
        let sql = discovery_fetch_multi(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &["up".to_string()],
            &[Fingerprint::from_raw(7).sql_literal()],
            DataWindow {
                start_ms: 3_600_001,
                end_ms: 7_300_000,
            },
        )
        .expect("fits");
        assert!(sql.contains(
            "AND bitAnd(hours, multiIf(day = '1970-01-01' AND day = '1970-01-01', 6, \
             day = '1970-01-01', 16777214, day = '1970-01-01', 7, 16777215)) != 0\n"
        ));
    }

    /// The window is re-applied in SQL (not inherited from the label
    /// cache's wider resident superset) — the `discovery_series`
    /// no-residency-leak invariant.
    #[test]
    fn discovery_fetch_multi_always_constrains_the_request_window() {
        let sql = discovery_fetch_multi(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &["up".to_string()],
            &[Fingerprint::from_raw(1).sql_literal()],
            window(),
        )
        .expect("fits");
        assert!(sql.contains("AND day BETWEEN "));
        assert!(sql.contains("AND bitAnd(hours, "));
    }

    #[test]
    fn discovery_fetch_multi_metric_name_injection_stays_inside_one_literal() {
        let payload = "up'; DROP TABLE metric_series; --";
        let sql = discovery_fetch_multi(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[payload.to_string()],
            &[Fingerprint::from_raw(1).sql_literal()],
            window(),
        )
        .expect("fits");
        assert!(sql.contains(&format!("metric_name IN ({})", ch_string(payload))));
        assert_no_unescaped_quote(&ch_string(payload));
    }

    // --- distinct_metric_names_probe / discovery_fetch_by_names (issue #96) ---

    fn name_re(value: &str) -> LabelMatcher {
        LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Re,
            value: value.to_string(),
        }
    }

    /// The fan-out's names probe is statement 3 with the name matchers on
    /// the lookup (every name matcher runs there), capped at `cap + 1`.
    #[test]
    fn distinct_metric_names_probe_renders_the_capped_name_predicate_shape() {
        let sql = distinct_metric_names_probe(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[name_re("up.*")],
            window(),
            2,
        );
        assert_eq!(
            sql,
            "SELECT DISTINCT metric_name\n\
             FROM metric_series\n\
             WHERE org_id = ''\n\
             \x20 AND day BETWEEN '1970-01-01' AND '1970-01-01'\n\
             \x20 AND 0 * match('', '(?-s)^(?:up.*)$') = 0\n\
             \x20 AND bitAnd(hours, multiIf(day = '1970-01-01' AND day = '1970-01-01', 3, \
             day = '1970-01-01', 16777215, day = '1970-01-01', 3, 16777215)) != 0\n\
             \x20 AND fingerprint IN (\n\
             \x20   SELECT fingerprint\n\
             \x20   FROM metric_labels\n\
             \x20   WHERE org_id = ''\n\
             \x20     AND match(metric_name, '(?-s)^(?:up.*)$')\n\
             \x20 )\n\
             ORDER BY metric_name\n\
             LIMIT 3"
        );
    }

    #[test]
    fn distinct_metric_names_probe_renders_neq_and_nre_against_the_metric_name_column() {
        let neq = LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Neq,
            value: "up".to_string(),
        };
        let nre = LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Nre,
            value: "down.*".to_string(),
        };
        let sql = distinct_metric_names_probe(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[neq, nre],
            window(),
            5,
        );
        assert!(sql.contains("      AND metric_name != 'up'\n"), "{sql}");
        assert!(
            sql.contains("      AND NOT match(metric_name, '(?-s)^(?:down.*)$')\n"),
            "{sql}"
        );
        assert!(!sql.contains("JSONExtractString"));
    }

    /// The limit is `cap + 1` (one extra row detects "more than cap distinct
    /// names matched" without an unbounded set).
    #[test]
    fn distinct_metric_names_probe_limits_to_cap_plus_one() {
        let sql = distinct_metric_names_probe(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[name_re("x")],
            window(),
            999,
        );
        assert!(sql.ends_with("LIMIT 1000"), "got: {sql}");
    }

    /// Boundary value (issue #96 retroactive re-review): at the maximum
    /// config-accepted `promql_max_metric_fanout`
    /// (`pulsus_config::PROMQL_MAX_METRIC_FANOUT_CEILING`) the `cap + 1`
    /// limit is finite — config load now rejects anything above the
    /// ceiling, so `u64::MAX` is no longer a reachable `fanout_cap`.
    #[test]
    fn distinct_metric_names_probe_does_not_overflow_at_max_fanout() {
        let cap = pulsus_config::PROMQL_MAX_METRIC_FANOUT_CEILING;
        let sql = distinct_metric_names_probe(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[name_re("x")],
            window(),
            cap,
        );
        assert!(sql.ends_with("LIMIT 1000001"), "got: {sql}");
    }

    /// The probe reads the window's hours, 01:00:00.001 to 02:01:40: hours
    /// 1 and 2 of one day.
    #[test]
    fn distinct_metric_names_probe_masks_the_windows_hours() {
        let sql = distinct_metric_names_probe(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[name_re("x")],
            DataWindow {
                start_ms: 3_600_001,
                end_ms: 7_300_000,
            },
            10,
        );
        assert!(
            sql.contains(
                "  AND bitAnd(hours, multiIf(day = '1970-01-01' AND day = '1970-01-01', 6, \
                 day = '1970-01-01', 16777214, day = '1970-01-01', 7, 16777215)) != 0\n"
            ),
            "{sql}"
        );
        assert!(!sql.contains("unix_milli"), "{sql}");
    }

    #[test]
    fn distinct_metric_names_probe_name_injection_stays_inside_one_anchored_literal() {
        let payload = r#"up'; DROP TABLE metric_series; --"#;
        let sql = distinct_metric_names_probe(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[name_re(payload)],
            window(),
            2,
        );
        let expected = anchored_re2_literal_for_test(payload);
        assert_no_unescaped_quote(&expected);
        assert!(sql.contains(&format!("match(metric_name, {expected})")));
    }

    #[test]
    fn discovery_fetch_by_names_has_no_fingerprint_in_component() {
        let sql = discovery_fetch_by_names(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &["up".to_string()],
            &[],
            window(),
        );
        assert!(!sql.contains("fingerprint IN (toUInt128"));
        assert!(sql.contains("metric_name IN ('up')"));
        assert!(sql.contains("AND bitAnd(hours, "));
        assert!(sql.ends_with("ORDER BY metric_name, fingerprint"));
    }

    #[test]
    fn discovery_fetch_by_names_metric_name_injection_stays_inside_one_literal() {
        let payload = "up'; DROP TABLE metric_series; --";
        let sql = discovery_fetch_by_names(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &[payload.to_string()],
            &[],
            window(),
        );
        assert!(sql.contains(&format!("metric_name IN ({})", ch_string(payload))));
        assert_no_unescaped_quote(&ch_string(payload));
    }

    // --- metadata_query (issue #32) ---

    /// Issue #603: one aggregate over the whole descriptor tuple. Three
    /// independent `argMax` calls can resolve column by column on an
    /// `updated_ns` tie and answer a descriptor assembled from two rows; the
    /// substring count is what catches that, and the whole statement is
    /// written out so the shape cannot drift silently.
    /// Issue #500: the statement of the design's section 3 for
    /// `metric=m&limit=1&limit_per_metric=2`, byte for byte, and the whole
    /// endpoint's.
    #[test]
    fn metadata_query_reads_every_distinct_descriptor() {
        assert_eq!(
            metadata_query(&no_tenant(), "metric_metadata", Some("m"), Some(1), Some(2)),
            "SELECT metric_name, metric_type, help, unit\n\
             FROM metric_metadata\n\
             WHERE org_id = ''\n\
             \x20 AND metric_name = 'm'\n\
             \x20 AND metric_name IN (SELECT metric_name FROM metric_metadata WHERE org_id = '' \
             AND metric_name = 'm' GROUP BY metric_name ORDER BY metric_name LIMIT 1)\n\
             GROUP BY metric_name, metric_type, help, unit\n\
             ORDER BY metric_name, metric_type, help, unit\n\
             LIMIT 2 BY metric_name"
        );
        assert_eq!(
            metadata_query(&no_tenant(), "metric_metadata", None, None, None),
            "SELECT metric_name, metric_type, help, unit\n\
             FROM metric_metadata\n\
             WHERE org_id = ''\n\
             GROUP BY metric_name, metric_type, help, unit\n\
             ORDER BY metric_name, metric_type, help, unit"
        );
        for no_limit in [Some(0), Some(-1)] {
            assert!(
                !metadata_query(&no_tenant(), "metric_metadata", None, None, no_limit)
                    .contains("LIMIT"),
                "{no_limit:?} is no limit"
            );
        }
    }

    #[test]
    fn metadata_query_filters_on_the_given_metric_name() {
        let sql = metadata_query(&no_tenant(), "metric_metadata", Some("up"), None, None);
        assert!(sql.contains("\n  AND metric_name = 'up'"));
    }

    #[test]
    fn metadata_query_applies_the_given_limit() {
        let sql = metadata_query(&no_tenant(), "metric_metadata", None, Some(10), None);
        assert!(sql.contains("ORDER BY metric_name LIMIT 10)"));
    }

    #[test]
    fn metadata_query_metric_name_injection_stays_inside_one_literal() {
        let payload = "up'; DROP TABLE metric_metadata; --";
        let sql = metadata_query(&no_tenant(), "metric_metadata", Some(payload), None, None);
        assert!(sql.contains(&format!("AND metric_name = {}", ch_string(payload))));
        assert_no_unescaped_quote(&ch_string(payload));
    }

    // -- issue #623: labels come from the label table --------------------

    /// U7 (issue #623): every builder that takes a metric name reads only
    /// that metric's label rows — the line after each `FROM metric_labels`
    /// names `metric_name`.
    #[test]
    fn every_label_reading_builder_names_the_label_table() {
        let filter = DiscoveryFilter {
            metric_name: Some("up".to_string()),
            name_matchers: Vec::new(),
            matchers: vec![eq("job", "api")],
        };
        let fps = [Fingerprint::from_raw(7).sql_literal()];
        for sql in [
            historical_series_subquery(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                window(),
                &[eq("job", "api")],
            ),
            historical_resolution_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                window(),
                &[eq("job", "api")],
            ),
            discovery_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &filter,
                window(),
            ),
            discovery_distinct_names_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &filter,
                window(),
            ),
            discovery_fetch_multi(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &["up".to_string()],
                &fps,
                window(),
            )
            .expect("fits"),
            discovery_fetch_by_names(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &["up".to_string()],
                &[eq("job", "api")],
                window(),
            ),
            series_labels_by_fingerprint(
                &no_tenant(),
                "metric_labels",
                &["up".to_string()],
                "SELECT fingerprint FROM ids",
            ),
        ] {
            let mut lines = sql.lines();
            let mut reads = 0;
            while let Some(line) = lines.next() {
                if line.trim() == "FROM metric_labels" {
                    reads += 1;
                    // Issue #635 part 4: the tenant, then the name, as the
                    // key orders them.
                    let tenant = lines.next().unwrap_or_default();
                    assert!(tenant.contains("org_id = ''"), "{tenant:?} in {sql}");
                    let next = lines.next().unwrap_or_default();
                    assert!(next.contains("metric_name"), "{next:?} in {sql}");
                }
            }
            assert!(reads > 0, "no label read in {sql}");
        }
    }

    /// The design's §4 window: 2026-09-07 22:30 to 23:30 UTC.
    fn evening() -> DataWindow {
        DataWindow {
            start_ms: 1_788_820_200_000,
            end_ms: 1_788_823_800_000,
        }
    }

    const MASK: &str = "multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, \
                        day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)";

    fn ids() -> [FpLiteral; 2] {
        [
            Fingerprint::from_raw(101).sql_literal(),
            Fingerprint::from_raw(205).sql_literal(),
        ]
    }

    /// **K2 (issue #623): the four statements, byte for byte.** The
    /// design's selector `up{job="api", status=~"5.."}` over its window:
    /// statement 1 (series IDs, its lookup one scalar set, issue #913),
    /// statement 2 (series with labels) through
    /// both builders that render it for one name, statement 3 (names) with
    /// matchers and without, statement 4 (labels for IDs the window already
    /// bounds), and the two `IN`-scoped forms of statement 2. No statement
    /// joins.
    #[test]
    fn the_four_statements_are_byte_exact() {
        let matchers = [eq("job", "api"), re("status", "5..")];
        let s1 = format!(
            "SELECT fingerprint\n\
             FROM metric_series\n\
             WHERE org_id = ''\n\
             \x20 AND day BETWEEN '2026-09-07' AND '2026-09-07'\n\
             \x20 AND 0 * match('', '(?-s)^(?:5..)$') = 0\n\
             \x20 AND bitAnd(hours, {MASK}) != 0\n\
             \x20 AND fingerprint IN (\n\
             \x20   SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n\
             \x20     SELECT fingerprint\n\
             \x20     FROM metric_labels\n\
             \x20     WHERE org_id = ''\n\
             \x20       AND metric_name = 'up'\n\
             \x20       AND JSONExtractString(labels, 'job') = 'api'\n\
             \x20       AND match(JSONExtractString(labels, 'status'), '(?-s)^(?:5..)$')\n\
             \x20   ))) AS fingerprint\n\
             \x20 )"
        );
        assert_eq!(
            historical_series_subquery(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                evening(),
                &matchers
            ),
            s1,
            "statement 1"
        );
        let s2 = format!(
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
             FROM (\n\
             \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
             \x20 FROM metric_labels\n\
             \x20 WHERE org_id = ''\n\
             \x20   AND metric_name = 'up'\n\
             \x20   AND JSONExtractString(labels, 'job') = 'api'\n\
             \x20   AND match(JSONExtractString(labels, 'status'), '(?-s)^(?:5..)$')\n\
             \x20   AND fingerprint IN (\n\
             \x20     SELECT fingerprint\n\
             \x20     FROM metric_series\n\
             \x20     WHERE org_id = ''\n\
             \x20       AND day BETWEEN '2026-09-07' AND '2026-09-07'\n\
             \x20       AND 0 * match('', '(?-s)^(?:5..)$') = 0\n\
             \x20       AND bitAnd(hours, {MASK}) != 0\n\
             \x20       AND fingerprint IN (\n\
             \x20         SELECT fingerprint\n\
             \x20         FROM metric_labels\n\
             \x20         WHERE org_id = ''\n\
             \x20           AND metric_name = 'up'\n\
             \x20           AND JSONExtractString(labels, 'job') = 'api'\n\
             \x20           AND match(JSONExtractString(labels, 'status'), '(?-s)^(?:5..)$')\n\
             \x20       )\n\
             \x20   )\n\
             )\n\
             GROUP BY fingerprint\n\
             ORDER BY metric_name, fingerprint"
        );
        assert_eq!(
            historical_resolution_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                "up",
                evening(),
                &matchers
            ),
            s2,
            "statement 2, the resolution query"
        );
        let named = DiscoveryFilter {
            metric_name: Some("up".to_string()),
            name_matchers: vec![],
            matchers: matchers.to_vec(),
        };
        assert_eq!(
            discovery_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &named,
                evening()
            ),
            s2,
            "statement 2, named discovery"
        );
        let unnamed = DiscoveryFilter {
            metric_name: None,
            name_matchers: vec![],
            matchers: matchers.to_vec(),
        };
        assert_eq!(
            discovery_distinct_names_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &unnamed,
                evening()
            ),
            format!(
                "SELECT DISTINCT metric_name\n\
                 FROM metric_series\n\
                 WHERE org_id = ''\n\
                 \x20 AND day BETWEEN '2026-09-07' AND '2026-09-07'\n\
                 \x20 AND 0 * match('', '(?-s)^(?:5..)$') = 0\n\
                 \x20 AND bitAnd(hours, {MASK}) != 0\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT fingerprint\n\
                 \x20   FROM metric_labels\n\
                 \x20   WHERE org_id = ''\n\
                 \x20     AND JSONExtractString(labels, 'job') = 'api'\n\
                 \x20     AND match(JSONExtractString(labels, 'status'), '(?-s)^(?:5..)$')\n\
                 \x20 )\n\
                 ORDER BY metric_name"
            ),
            "statement 3 with matchers"
        );
        assert_eq!(
            discovery_distinct_names_query(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &DiscoveryFilter::default(),
                evening()
            ),
            format!(
                "SELECT DISTINCT metric_name\n\
                 FROM metric_series\n\
                 WHERE org_id = ''\n\
                 \x20 AND day BETWEEN '2026-09-07' AND '2026-09-07'\n\
                 \x20 AND bitAnd(hours, {MASK}) != 0\n\
                 ORDER BY metric_name"
            ),
            "statement 3 with no matcher"
        );
        let two_names = ["up".to_string(), "down".to_string()];
        // Issue #579 part 3 (D2): statement 4 reads by an ID statement.
        assert_eq!(
            series_labels_by_fingerprint(
                &no_tenant(),
                "metric_labels",
                &two_names,
                "SELECT fingerprint\nFROM metric_series"
            ),
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
             FROM (\n\
             \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
             \x20 FROM metric_labels\n\
             \x20 WHERE org_id = ''\n\
             \x20   AND metric_name IN ('up', 'down')\n\
             \x20   AND fingerprint IN (\n\
             SELECT fingerprint\n\
             FROM metric_series\n\
             \x20   )\n\
             )\n\
             GROUP BY fingerprint\n\
             ORDER BY metric_name, fingerprint",
            "statement 4"
        );
        assert_eq!(
            discovery_fetch_multi(
                &no_tenant(),
                "metric_series",
                "metric_labels",
                &two_names,
                &ids(),
                evening()
            )
            .expect("fits"),
            format!(
                "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
                 FROM (\n\
                 \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
                 \x20 FROM metric_labels\n\
                 \x20 WHERE org_id = ''\n\
                 \x20   AND metric_name IN ('up', 'down')\n\
                 \x20   AND fingerprint IN ('101', '205')\n\
                 \x20   AND fingerprint IN (\n\
                 \x20     SELECT fingerprint\n\
                 \x20     FROM metric_series\n\
                 \x20     WHERE org_id = ''\n\
                 \x20       AND day BETWEEN '2026-09-07' AND '2026-09-07'\n\
                 \x20       AND bitAnd(hours, {MASK}) != 0\n\
                 \x20       AND fingerprint IN (\n\
                 \x20         SELECT fingerprint\n\
                 \x20         FROM metric_labels\n\
                 \x20         WHERE org_id = ''\n\
                 \x20           AND metric_name IN ('up', 'down')\n\
                 \x20           AND fingerprint IN ('101', '205')\n\
                 \x20       )\n\
                 \x20   )\n\
                 )\n\
                 GROUP BY fingerprint\n\
                 ORDER BY metric_name, fingerprint"
            ),
            "the fan-out: statement 2, scoped to the cache's names and IDs"
        );
        let by_names = discovery_fetch_by_names(
            &no_tenant(),
            "metric_series",
            "metric_labels",
            &two_names,
            &[eq("job", "api")],
            evening(),
        );
        assert!(
            by_names.contains(
                "\n  WHERE org_id = ''\n    AND metric_name IN ('up', 'down')\n    AND JSONExtractString(labels, 'job') = 'api'\n"
            ),
            "{by_names}"
        );
        for sql in [
            s1,
            s2,
            by_names,
            label_index_build_query(&no_tenant(), "metric_labels", 0, 1),
            label_index_feed_query(&no_tenant(), "metric_landing", 0, 0, 0),
        ] {
            assert!(!sql.contains("JOIN"), "{sql}");
        }
    }

    /// Issue #635 part 3, U2: the design's statement R and statement 1 for
    /// `{job="api", status=~"5.."}` over a 15-minute range at 60 s ending
    /// at 1791409260000, lookback 5 minutes.
    #[test]
    fn the_nameless_builders_render_statement_r_and_statement_1() {
        let t = SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: Some("metric_label_index"),
            label_values: Some("metric_label_values"),
        };
        let matchers = [
            eq("job", "api"),
            LabelMatcher {
                key: "status".to_string(),
                op: MatchOp::Re,
                value: "5..".to_string(),
            },
        ];
        // Issue #635 part 4: the design's scoped statements, as tenant-q.
        let header = http::HeaderValue::from_static("tenant-q");
        let tenant_q = Tenant::from_header(Some(&header), false).expect("a tenant");
        let window = DataWindow {
            start_ms: 1_791_408_060_000,
            end_ms: 1_791_409_260_000,
        };
        assert_eq!(
            nameless_resolution_query(&tenant_q, t, &matchers, window, 50_000),
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels
FROM (
  SELECT fingerprint, metric_name AS name, labels AS label_text
  FROM metric_labels
  WHERE org_id = 'tenant-q'
    AND fingerprint IN (
      SELECT fingerprint
      FROM metric_series
      WHERE org_id = 'tenant-q'
        AND day BETWEEN '2026-10-07' AND '2026-10-07'
        AND 0 * match('', '(?-s)^(?:5..)$') = 0
        AND bitAnd(hours, multiIf(day = '2026-10-07' AND day = '2026-10-07', 2097152, day = '2026-10-07', 14680064, day = '2026-10-07', 4194303, 16777215)) != 0
        AND fingerprint IN (
          SELECT fingerprint FROM metric_label_index WHERE org_id = 'tenant-q' AND key = 'job' AND value = 'api'
          INTERSECT
          SELECT fingerprint FROM metric_label_index WHERE org_id = 'tenant-q' AND key = 'status' AND value IN (SELECT value FROM metric_label_values WHERE org_id = 'tenant-q' AND key = 'status' AND match(value, '(?-s)^(?:5..)$'))
        )
    )
)
GROUP BY fingerprint
ORDER BY metric_name, fingerprint
LIMIT 50001",
            "statement R"
        );
        assert_eq!(
            nameless_ids_query(&tenant_q, t, &matchers, window),
            "SELECT fingerprint
FROM metric_series
WHERE org_id = 'tenant-q'
  AND day BETWEEN '2026-10-07' AND '2026-10-07'
  AND 0 * match('', '(?-s)^(?:5..)$') = 0
  AND bitAnd(hours, multiIf(day = '2026-10-07' AND day = '2026-10-07', 2097152, day = '2026-10-07', 14680064, day = '2026-10-07', 4194303, 16777215)) != 0
  AND fingerprint IN (
    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (
      SELECT fingerprint FROM metric_label_index WHERE org_id = 'tenant-q' AND key = 'job' AND value = 'api'
      INTERSECT
      SELECT fingerprint FROM metric_label_index WHERE org_id = 'tenant-q' AND key = 'status' AND value IN (SELECT value FROM metric_label_values WHERE org_id = 'tenant-q' AND key = 'status' AND match(value, '(?-s)^(?:5..)$'))
    ))) AS fingerprint
  )",
            "statement 1"
        );
    }

    /// **U2 (issue #904 part 5): the name-less label read nests statement
    /// 1**, capped at `cap + 1`, with no `ORDER BY`.
    #[test]
    fn the_nameless_label_read_nests_statement_1() {
        let t = SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: Some("metric_label_index"),
            label_values: Some("metric_label_values"),
        };
        let matchers = [
            eq("job", "api"),
            LabelMatcher {
                key: "status".to_string(),
                op: MatchOp::Re,
                value: "5..".to_string(),
            },
        ];
        let header = http::HeaderValue::from_static("tenant-q");
        let tenant_q = Tenant::from_header(Some(&header), false).expect("a tenant");
        let window = DataWindow {
            start_ms: 1_791_408_060_000,
            end_ms: 1_791_409_260_000,
        };
        let ids = nameless_ids_query(&tenant_q, t, &matchers, window);
        assert_eq!(
            nameless_series_labels(&tenant_q, "metric_labels", &ids, 50_000),
            format!(
                "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels
FROM (
  SELECT fingerprint, metric_name AS name, labels AS label_text
  FROM metric_labels
  WHERE org_id = 'tenant-q'
    AND fingerprint IN (
{ids}
    )
)
GROUP BY fingerprint
LIMIT 50001"
            )
        );
    }

    /// U3 (issue #913): statement 1 from each builder holds its lookup in
    /// one scalar set — `groupUniqArray(fingerprint) FROM (` once, with
    /// every read of the lookup or the label index after it — on the
    /// lookup route and the index route, with a negative matcher and
    /// without.
    #[test]
    fn every_statement_one_matches_labels_inside_one_scalar() {
        let indexed = SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: Some("metric_label_index"),
            label_values: Some("metric_label_values"),
        };
        let no_index = SeriesTables {
            label_index: None,
            label_values: None,
            ..indexed
        };
        let negative = [
            eq("job", "api"),
            LabelMatcher {
                key: "env".to_string(),
                op: MatchOp::Neq,
                value: "dev".to_string(),
            },
        ];
        let name_re = [re("__name__", "a.*")];
        let statements = [
            (
                "named, job=\"api\"",
                historical_series_subquery(
                    &no_tenant(),
                    "metric_series",
                    "metric_labels",
                    "up",
                    evening(),
                    &[eq("job", "api")],
                ),
            ),
            (
                "named, no matcher",
                historical_series_subquery(
                    &no_tenant(),
                    "metric_series",
                    "metric_labels",
                    "up",
                    evening(),
                    &[],
                ),
            ),
            (
                "__name__=~\"a.*\"",
                name_matcher_ids_query(
                    &no_tenant(),
                    "metric_series",
                    "metric_labels",
                    &name_re,
                    &[],
                    evening(),
                ),
            ),
            (
                "nameless, no label index",
                nameless_ids_query(&no_tenant(), no_index, &[eq("job", "api")], evening()),
            ),
            (
                "nameless, no label index, a negative matcher",
                nameless_ids_query(&no_tenant(), no_index, &negative, evening()),
            ),
            (
                "nameless, the label index",
                nameless_ids_query(&no_tenant(), indexed, &[eq("job", "api")], evening()),
            ),
            (
                "nameless, the label index, a negative matcher",
                nameless_ids_query(&no_tenant(), indexed, &negative, evening()),
            ),
        ];
        for (what, sql) in statements {
            const SCALAR: &str = "groupUniqArray(fingerprint) FROM (";
            assert_eq!(sql.matches(SCALAR).count(), 1, "{what}: one scalar\n{sql}");
            let at = sql.find(SCALAR).expect("counted above");
            let mut reads = 0;
            for table in ["FROM metric_labels", "FROM metric_label_index"] {
                for (i, _) in sql.match_indices(table) {
                    assert!(i > at, "{what}: {table} outside the scalar\n{sql}");
                    reads += 1;
                }
            }
            assert!(reads > 0, "{what}: no label read\n{sql}");
        }
    }

    /// The exemplar statements' tables, single node or clustered.
    fn exemplar_tables(distributed: bool) -> ExemplarTables<'static> {
        if distributed {
            ExemplarTables {
                exemplars: "metric_exemplars_dist",
                ids: SeriesTables {
                    series: "metric_series_dist",
                    labels: "metric_labels_dist",
                    label_index: Some("metric_label_index_dist"),
                    label_values: Some("metric_label_values"),
                },
                distributed: true,
            }
        } else {
            ExemplarTables {
                exemplars: "metric_exemplars",
                ids: SeriesTables {
                    series: "metric_series",
                    labels: "metric_labels",
                    label_index: Some("metric_label_index"),
                    label_values: Some("metric_label_values"),
                },
                distributed: false,
            }
        }
    }

    /// **T6-4** (issue #989 step 6.1), sql.rs's sites S1–S9 for tenant `t2`:
    /// each text equals the base's, at its exact length.
    #[test]
    fn t6_4_sql_rs_sites_are_exact() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let window = DataWindow {
            start_ms: 1_792_368_000_000,
            end_ms: 1_792_371_599_999,
        };
        let api = DiscoveryFilter {
            metric_name: Some("m".to_string()),
            name_matchers: vec![],
            matchers: vec![eq("job", "api")],
        };
        let filters = std::slice::from_ref(&api);
        let t = exemplar_tables(false);
        let (lo, hi) = (1_792_368_000_050, 1_792_371_599_594);
        check(
            &[
                ("S1", label_index_build_query(&t2, "metric_labels", 0, 1)),
                ("S2", label_index_feed_query(&t2, "metric_landing", 0, 0, 0)),
                (
                    "S3",
                    series_labels_by_fingerprint(
                        &t2,
                        "metric_labels",
                        &["up".to_string()],
                        "SELECT fingerprint FROM ids",
                    ),
                ),
                (
                    "S4",
                    nameless_series_labels(&t2, "metric_labels", "IDS", 50_000),
                ),
                (
                    "S5",
                    metadata_query(&t2, "metric_metadata", Some("m"), Some(1), Some(2)),
                ),
                ("S6", exemplar_count_query(&t2, t, filters, window)),
                ("S7", exemplar_rows_query(&t2, t, filters, window, lo, hi)),
                (
                    "S8",
                    exemplar_thinned_query(&t2, t, filters, window, lo, hi, 100),
                ),
                ("S9", exemplar_series_query(&t2, t, "1,2,3")),
            ],
            T6_4_SQL,
        );
    }

    /// T6-4: sql.rs's texts on the base (ddc06311).
    const T6_4_SQL: &[(&str, &str)] = &[
        (
            "S1",
            "SELECT fingerprint, metric_name, last_seen AS bucket_ms, labels\nFROM metric_labels\nWHERE org_id = 't2'\n  AND last_seen >= 0\n  AND first_seen <= 1",
        ),
        (
            "S2",
            "SELECT fingerprint, metric_name, unix_milli AS bucket_ms, labels\nFROM metric_landing\nWHERE kind = 2\n  AND org_id = 't2'\n  AND received_ms >= 0\n  AND (if(kind = 2, intDiv(received_ms, 60000), 0) >= 0\n    OR (if(kind = 2, intDiv(received_ms, 60000), 0) >= 0 AND if(kind = 2, intDiv(received_ms, 60000), 0) <= 0))\n  AND (received_ms >= 0 OR received_ms < 0)",
        ),
        (
            "S3",
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND metric_name IN ('up')\n    AND fingerprint IN (\nSELECT fingerprint FROM ids\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint",
        ),
        (
            "S4",
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND fingerprint IN (\nIDS\n    )\n)\nGROUP BY fingerprint\nLIMIT 50001",
        ),
        (
            "S5",
            "SELECT metric_name, metric_type, help, unit\nFROM metric_metadata\nWHERE org_id = 't2'\n  AND metric_name = 'm'\n  AND metric_name IN (SELECT metric_name FROM metric_metadata WHERE org_id = 't2' AND metric_name = 'm' GROUP BY metric_name ORDER BY metric_name LIMIT 1)\nGROUP BY metric_name, metric_type, help, unit\nORDER BY metric_name, metric_type, help, unit\nLIMIT 2 BY metric_name",
        ),
        (
            "S6",
            "SELECT count() AS n, min(unix_milli) AS lo, max(unix_milli) AS hi\nFROM metric_exemplars\nWHERE org_id = 't2'\n  AND unix_milli >= 1792368000000 AND unix_milli <= 1792371599999\n  AND (fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = 't2'\n  AND day BETWEEN '2026-10-19' AND '2026-10-19'\n  AND bitAnd(hours, multiIf(day = '2026-10-19' AND day = '2026-10-19', 1, day = '2026-10-19', 16777215, day = '2026-10-19', 1, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_labels\n    WHERE org_id = 't2'\n      AND metric_name = 'm'\n      AND JSONExtractString(labels, 'job') = 'api'\n  )\n))",
        ),
        (
            "S7",
            "SELECT fingerprint, unix_milli, value, trace_id, span_id, labels\nFROM metric_exemplars\nWHERE org_id = 't2'\n  AND unix_milli >= 1792368000050 AND unix_milli <= 1792371599594\n  AND (fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = 't2'\n  AND day BETWEEN '2026-10-19' AND '2026-10-19'\n  AND bitAnd(hours, multiIf(day = '2026-10-19' AND day = '2026-10-19', 1, day = '2026-10-19', 16777215, day = '2026-10-19', 1, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_labels\n    WHERE org_id = 't2'\n      AND metric_name = 'm'\n      AND JSONExtractString(labels, 'job') = 'api'\n  )\n))\nGROUP BY fingerprint, unix_milli, value, trace_id, span_id, labels\nORDER BY fingerprint, unix_milli, value, trace_id, span_id, labels\nLIMIT 100001",
        ),
        (
            "S8",
            "SELECT e.1 AS fingerprint, e.2 AS unix_milli, e.3 AS value, e.4 AS trace_id, e.5 AS span_id, e.6 AS labels\nFROM (\n  SELECT intDiv(unix_milli, 100) AS slice,\n         argMin(tuple(fingerprint, unix_milli, value, trace_id, span_id, labels),\n                tuple(-value, unix_milli, fingerprint, trace_id, span_id, labels)) AS e\n  FROM metric_exemplars\n  WHERE org_id = 't2'\n    AND unix_milli >= 1792368000050 AND unix_milli <= 1792371599594\n    AND (fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = 't2'\n  AND day BETWEEN '2026-10-19' AND '2026-10-19'\n  AND bitAnd(hours, multiIf(day = '2026-10-19' AND day = '2026-10-19', 1, day = '2026-10-19', 16777215, day = '2026-10-19', 1, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_labels\n    WHERE org_id = 't2'\n      AND metric_name = 'm'\n      AND JSONExtractString(labels, 'job') = 'api'\n  )\n))\n  GROUP BY slice\n  ORDER BY slice\n  LIMIT 100000\n)",
        ),
        (
            "S9",
            "SELECT fingerprint, any(metric_name) AS series_name, any(labels) AS series_labels\nFROM metric_labels\nWHERE org_id = 't2'\n  AND metric_name IN (\n    SELECT DISTINCT metric_name\n    FROM metric_series\n    WHERE org_id = 't2'\n      AND fingerprint IN (SELECT toUInt128(arrayJoin(splitByChar(',', '1,2,3'))))\n  )\n  AND fingerprint IN (SELECT toUInt128(arrayJoin(splitByChar(',', '1,2,3'))))\nGROUP BY fingerprint",
        ),
    ];

    /// U2 (issue #501 part 2): the four exemplar statements render the
    /// design's text exactly, single node and clustered, `{ids_k}` being
    /// the ID statement `/api/v1/series` renders for the same filter; two
    /// filters join with `OR`; no statement joins.
    #[test]
    fn the_exemplar_statements_render_exactly() {
        let tenant = no_tenant();
        let window = DataWindow {
            start_ms: 1_792_368_000_000,
            end_ms: 1_792_371_599_999,
        };
        let api = DiscoveryFilter {
            metric_name: Some("m".to_string()),
            name_matchers: vec![],
            matchers: vec![eq("job", "api")],
        };
        let (lo, hi) = (1_792_368_000_050, 1_792_371_599_594);
        for distributed in [false, true] {
            let t = exemplar_tables(distributed);
            let (ex, labels, series, in_) = if distributed {
                (
                    "metric_exemplars_dist",
                    "metric_labels_dist",
                    "metric_series_dist",
                    "GLOBAL IN",
                )
            } else {
                ("metric_exemplars", "metric_labels", "metric_series", "IN")
            };
            let ids = |f: &DiscoveryFilter| {
                format!(
                    "SELECT fingerprint\n{}",
                    discovery_read(&tenant, f, window).ids_from_where(t.ids)
                )
            };
            assert!(
                ids(&api).contains(&format!("FROM {series}\n")),
                "{distributed}: {{ids_k}} reads its own tables"
            );
            let sel = format!("fingerprint {in_} (\n{}\n)", ids(&api));
            let filters = std::slice::from_ref(&api);
            let c = exemplar_count_query(&tenant, t, filters, window);
            assert_eq!(
                c,
                format!(
                    "SELECT count() AS n, min(unix_milli) AS lo, max(unix_milli) AS hi\n\
                     FROM {ex}\n\
                     WHERE org_id = ''\n\
                     \x20 AND unix_milli >= 1792368000000 AND unix_milli <= 1792371599999\n\
                     \x20 AND ({sel})"
                ),
                "C, distributed {distributed}"
            );
            let a = exemplar_rows_query(&tenant, t, filters, window, lo, hi);
            assert_eq!(
                a,
                format!(
                    "SELECT fingerprint, unix_milli, value, trace_id, span_id, labels\n\
                     FROM {ex}\n\
                     WHERE org_id = ''\n\
                     \x20 AND unix_milli >= 1792368000050 AND unix_milli <= 1792371599594\n\
                     \x20 AND ({sel})\n\
                     GROUP BY fingerprint, unix_milli, value, trace_id, span_id, labels\n\
                     ORDER BY fingerprint, unix_milli, value, trace_id, span_id, labels\n\
                     LIMIT 100001"
                ),
                "A, distributed {distributed}"
            );
            let thinned = exemplar_thinned_query(&tenant, t, filters, window, lo, hi, 100);
            assert_eq!(
                thinned,
                format!(
                    "SELECT e.1 AS fingerprint, e.2 AS unix_milli, e.3 AS value, e.4 AS trace_id, e.5 AS span_id, e.6 AS labels\n\
                     FROM (\n\
                     \x20 SELECT intDiv(unix_milli, 100) AS slice,\n\
                     \x20        argMin(tuple(fingerprint, unix_milli, value, trace_id, span_id, labels),\n\
                     \x20               tuple(-value, unix_milli, fingerprint, trace_id, span_id, labels)) AS e\n\
                     \x20 FROM {ex}\n\
                     \x20 WHERE org_id = ''\n\
                     \x20   AND unix_milli >= 1792368000050 AND unix_milli <= 1792371599594\n\
                     \x20   AND ({sel})\n\
                     \x20 GROUP BY slice\n\
                     \x20 ORDER BY slice\n\
                     \x20 LIMIT 100000\n\
                     )"
                ),
                "T, distributed {distributed}"
            );
            let h = exemplar_series_query(&tenant, t, "1,2,3");
            assert_eq!(
                h,
                format!(
                    "SELECT fingerprint, any(metric_name) AS series_name, any(labels) AS series_labels\n\
                     FROM {labels}\n\
                     WHERE org_id = ''\n\
                     \x20 AND metric_name {in_} (\n\
                     \x20   SELECT DISTINCT metric_name\n\
                     \x20   FROM {series}\n\
                     \x20   WHERE org_id = ''\n\
                     \x20     AND fingerprint IN (SELECT toUInt128(arrayJoin(splitByChar(',', '1,2,3'))))\n\
                     \x20 )\n\
                     \x20 AND fingerprint IN (SELECT toUInt128(arrayJoin(splitByChar(',', '1,2,3'))))\n\
                     GROUP BY fingerprint"
                ),
                "H, distributed {distributed}"
            );
            // Two filters: one set per filter, joined by `OR`.
            let web = DiscoveryFilter {
                metric_name: None,
                name_matchers: vec![],
                matchers: vec![eq("job", "web")],
            };
            let two = exemplar_count_query(&tenant, t, &[api.clone(), web.clone()], window);
            let both = format!("{sel}\n    OR fingerprint {in_} (\n{}\n)", ids(&web));
            assert!(
                two.ends_with(&format!("  AND ({both})")),
                "two filters, distributed {distributed}:\n{two}"
            );
            for stmt in [&c, &a, &thinned, &h, &two] {
                assert!(!stmt.contains("JOIN"), "{stmt}");
            }
        }
    }

    /// **T5 (issue #880): the label cache's two statements, byte for
    /// byte**, for the empty tenant and `t1`, over the bare tables and
    /// their `_dist` wrappers.
    #[test]
    fn label_index_build_and_feed_statements_render_exactly() {
        let header = http::HeaderValue::from_static("t1");
        let t1 = Tenant::from_header(Some(&header), false).expect("tenant t1");
        for (tenant, org) in [(no_tenant(), "''"), (t1, "'t1'")] {
            for dist in ["", "_dist"] {
                assert_eq!(
                    label_index_build_query(
                        &tenant,
                        &format!("metric_labels{dist}"),
                        1_788_818_400_000,
                        1_788_823_800_000,
                    ),
                    format!(
                        "SELECT fingerprint, metric_name, last_seen AS bucket_ms, labels\n\
                         FROM metric_labels{dist}\n\
                         WHERE org_id = {org}\n\
                         \x20 AND last_seen >= 1788818400000\n\
                         \x20 AND first_seen <= 1788823800000"
                    )
                );
                assert_eq!(
                    label_index_feed_query(
                        &tenant,
                        &format!("metric_landing{dist}"),
                        1_788_823_320_000,
                        1_788_823_590_000,
                        1_788_823_380_000,
                    ),
                    format!(
                        "SELECT fingerprint, metric_name, unix_milli AS bucket_ms, labels\n\
                         FROM metric_landing{dist}\n\
                         WHERE kind = 2\n\
                         \x20 AND org_id = {org}\n\
                         \x20 AND received_ms >= 1788823320000\n\
                         \x20 AND (if(kind = 2, intDiv(received_ms, 60000), 0) >= 29813726\n\
                         \x20   OR (if(kind = 2, intDiv(received_ms, 60000), 0) >= 29813722 AND if(kind = 2, intDiv(received_ms, 60000), 0) <= 29813722))\n\
                         \x20 AND (received_ms >= 1788823590000 OR received_ms < 1788823380000)"
                    )
                );
            }
        }
    }

    /// Issue #913 part 4: the feed's minute bounds are ClickHouse's
    /// `intDiv`, which truncates toward zero, so no receipt time, negative
    /// ones included, is inside its exact range but outside the minute
    /// terms. `intDiv(r, 60000)` is modelled by Rust's `/` on `i64`.
    #[test]
    fn the_feed_minute_bounds_truncate_toward_zero_as_int_div_does() {
        let sql = label_index_feed_query(&no_tenant(), "metric_landing", -90_000, -30_000, -60_000);
        assert!(
            sql.ends_with(
                "  AND (if(kind = 2, intDiv(received_ms, 60000), 0) >= 0\n\
                 \x20   OR (if(kind = 2, intDiv(received_ms, 60000), 0) >= -1 AND if(kind = 2, intDiv(received_ms, 60000), 0) <= -1))\n\
                 \x20 AND (received_ms >= -30000 OR received_ms < -60000)"
            ),
            "{sql}"
        );
        // The number after the first occurrence of `key` in `sql`.
        fn bound(sql: &str, key: &str) -> i64 {
            let at = sql.find(key).unwrap_or_else(|| panic!("{key:?} in {sql}")) + key.len();
            let rest = &sql[at..];
            let end = rest
                .find(|c: char| c != '-' && !c.is_ascii_digit())
                .unwrap_or(rest.len());
            rest[..end].parse().expect("a minute")
        }
        for (from, fresh, settled_to) in [
            (-400_000, -130_000, -340_000),
            (-90_000, -30_000, -60_000),
            (-330_000, -60_000, -30_000),
            (-200_001, 70_001, 59_999),
        ] {
            let sql =
                label_index_feed_query(&no_tenant(), "metric_landing", from, fresh, settled_to);
            let fresh_min = bound(
                &sql,
                "\n  AND (if(kind = 2, intDiv(received_ms, 60000), 0) >= ",
            );
            let from_min = bound(&sql, "OR (if(kind = 2, intDiv(received_ms, 60000), 0) >= ");
            let last_min = bound(&sql, "intDiv(received_ms, 60000), 0) <= ");
            for r in (from - 120_000..fresh + 120_000).step_by(1_000) {
                let exact = r >= from && (r >= fresh || r < settled_to);
                let e = r / 60_000;
                assert!(
                    !exact || e >= fresh_min || (e >= from_min && e <= last_min),
                    "receipt {r} is in the exact ranges but not the minute terms: {sql}"
                );
            }
        }
    }
}
