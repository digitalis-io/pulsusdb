//! Time-aware label cache: activity buckets, cache window, and the SQL/JOIN
//! fallback (docs/architecture.md §5.2, docs/schemas.md §2.1, issue #30).
//! Mirrors [`super::logql`]'s plan/sql/exec split, but the public surface is
//! narrower and deliberately synchronous where it can be: a resident,
//! atomically-swapped snapshot (`fingerprint -> LabelSet` +
//! `metric_name -> sorted [fingerprint]`) is rebuilt every `PULSUS_CACHE_TTL`
//! by the §5.2 sweep over `PULSUS_CACHE_WINDOW`, and
//! [`labels::SeriesResolver::resolve`] is a **pure, synchronous** function
//! over the current snapshot — the only async/ClickHouse-touching code in
//! this module is the refresh sweep ([`refresh`]).
//!
//! **Module layout:**
//! - [`matcher`] — the issue #31 -> resolver contract: re-exports
//!   [`pulsus_model::LabelMatcher`]/[`pulsus_model::MatchOp`] (owned by
//!   `pulsus-model` per the #31 plan amendment's lands-second-rebases rule,
//!   #30 landing first) plus [`matcher::DataWindow`], the resolver-boundary
//!   window type that stays local to this crate.
//! - [`labels`] — the resolver core: [`labels::LabelCache`],
//!   [`labels::LabelCacheConfig`], [`labels::SeriesResolver`],
//!   [`labels::Resolution`],
//!   [`labels::LabelledResolution`] (issue #31's labelled variant),
//!   [`labels::FallbackReason`]. In-process matcher evaluation (incl. a
//!   bounded compiled-regex cache) lives here.
//! - [`re2_authority`] *(issue #309)* — the conservative screen deciding
//!   which matcher patterns the warm cache may evaluate in-process at all;
//!   anything whose Rust-vs-RE2 acceptance is undecidable here degrades to
//!   the storage path, where issue #280's classifier owns the verdict.
//! - [`sql`] — pure fallback SQL builders, the snapshot-testing surface for
//!   the `metric_series` historical/JOIN fallback and (issue #31) the
//!   `SqlFallback` sample-fetch path's label hydration query.
//! - [`series_where`] *(issue #315)* — the leaf renderer for
//!   `metric_series` window bounds and matcher predicates. [`sql`]'s
//!   builders obtain the two only together, so the sanctioned components
//!   cannot render a user regex without the RE2 compile probe that makes
//!   an invalid pattern a 400 even when the window holds no rows. The
//!   #240 capability token is defined there too (review round 2), so no
//!   other module — descendants of `metrics` included — can construct it
//!   and reach the escaper directly. One boundary crossing is NOT
//!   sealed: the `_for_test` literal seam (the leaf's boundary inventory
//!   states what it permits; issue #328's D1 retires it).
//! - `promql_label_index` *(issue #880)* — [`LabelIndex`], one tenant's
//!   cache: a symbol table, packed per-series labels and sorted posting
//!   lists, updated in place.
//! - [`refresh`] — the only ClickHouse-touching code: the cache's build
//!   and feed passes, and [`refresh::spawn_refresh_loop`].
//! - [`rows`] — `ChClient` result-row shapes for the passes and the
//!   discovery reads.
//! - [`stats`] — [`stats::CacheMetrics`] atomics + a plain-value snapshot,
//!   mirroring `pulsus-write`'s `WriterMetrics` precedent.
//! - [`exec`] *(issue #31)* — [`exec::MetricsEngine`]: `pulsus_promql::plan`
//!   -> resolve/fetch -> `pulsus_promql::evaluate` orchestration, the only
//!   async/ClickHouse-touching code #31 added.
//! - [`compile`] *(issue #548)* — PromQL against the shared compile core:
//!   the chain link set, the [`Lang`](crate::compile::fold::Lang) impl and
//!   the chain builder. Built only under `X-Pulsus-Explain: 1`, and it
//!   changes no statement.
//! - [`grouped`] *(issue #549)* — the grouped instant read's decision,
//!   group assignment, threshold and fold: whether `min`/`max`/`count`/
//!   `group` over a plain instant selector is answered by one statement
//!   instead of a sample fetch plus an in-process
//!   reduction.
//! - [`grouped_sql`] *(issue #549)* — that statement's pure builders,
//!   the same `data -> String` contract [`sample_sql`] holds.
//! - [`grouped_rows`] *(issue #549)* — its two `ChRow` result shapes.
//! - [`sample_sql`] *(issue #31)* — pure `metric_samples` fetch SQL
//!   builders (the §2.3 fetch shape), snapshot-testable without a
//!   database.
//! - [`sample_rows`] *(issue #31)* — the sample fetch's `ChClient`
//!   result-row shape.
//!
//! **Time-awareness invariant (correctness, not optimization):** the cache
//! answers only queries whose full data window lies inside the cache
//! window. A series alive last week but silent today is absent from the
//! window-bounded cache; a historical query for it must resolve via
//! `metric_series` with bucket-floored bounds
//! ([`pulsus_model::floor_to_activity_bucket`]), never from the cache
//! (docs/architecture.md §5.2).
//!
//! **Cardinality guard is per-selector**, not a resident-cache cap: the
//! cache itself is bounded by the *time window*
//! ([`labels::LabelCacheConfig::window_ms`]); `PULSUS_CACHE_MAX_SERIES`
//! bounds how many fingerprints one in-process match may return before
//! degrading to the SQL/JOIN fallback (task-manager resolution #1 on issue
//! #30 — see the architecture.md §5.2 amendment for both roles stated
//! explicitly).

mod charge;
pub mod compile;
mod compiled;
mod dispatch;
pub mod exec;
pub mod exemplars;
pub mod grouped;
pub mod grouped_rows;
pub mod grouped_sql;
pub mod labels;
pub mod matcher;
pub mod promql_cache_peer;
mod promql_label_index;
pub mod promql_label_peer;
pub mod promql_recent;
mod re2_authority;
pub mod read_cache;
pub mod refresh;
pub mod rollup;
mod route;
pub mod rows;
pub mod sample_rows;
pub mod sample_sql;
mod series;
mod series_where;
mod shape;
pub mod sql;
pub mod stats;

#[cfg(test)]
mod compiler_baseline_tests;
/// Issue #914: an explain-only engine against stub servers.
#[cfg(test)]
mod explain_only_stub_tests;
/// Issue #803: the label and level passes against stub servers (P1, P2a,
/// P2b).
#[cfg(test)]
pub(crate) mod pass_failure_tests;
/// Issue #778: the read cache's poll and fill against stub servers
/// (#803's rule).
#[cfg(test)]
mod read_cache_stub_tests;
/// Issue #803: the stub ClickHouse the pass-failure tests run against.
#[cfg(test)]
#[path = "../../../pulsus-clickhouse/tests/common/stub_server.rs"]
pub(crate) mod stub_server;

/// Issue #820: the profiles series subquery and the 427 detail, for
/// [`crate::profiles::selector`].
pub(crate) use dispatch::regex_rejection_detail;
/// The issue #240 capability token, re-exported so
/// [`crate::logql::escape::ch_regex_anchored_promql_re2`]'s pinned
/// signature can keep naming it as `crate::metrics::PromqlRe2Fallback`.
/// Only the NAME travels: the definition — private tuple field, private
/// `new` — lives in [`series_where`], so the token is constructible in
/// that leaf alone (issue #315, review round 2). Its full sealing
/// argument, with the measured rustc rejections for every other module,
/// is on the type itself.
pub(crate) use series_where::PromqlRe2Fallback;
pub(crate) use series_where::profile_series;
pub(crate) use series_where::profile_series_where;
pub(crate) use series_where::profile_service_terms;

pub use compiled::WholeRequest;
pub use exec::{
    EvalPhase, ExplainOnly, FetchProbe, MetricMeta, MetricQueryParams, MetricsConfig,
    MetricsEngine, PeerEvent, RecentEvalHook, StatementProbe, TsdbStatus,
};
pub use exemplars::{ExemplarSeries, StoredExemplar};
pub use labels::REGEX_COMPILES;
pub use labels::{
    Access, DEFAULT_STALENESS_MULTIPLIER, FallbackReason, LabelCache, LabelCacheConfig,
    LabelPassProbe, LabelSnapshot, LabelledResolution, ListingMark, MetricSeriesGroup,
    MultiMetricResolution, MultiMetricScanProbe, Resolution, SeriesResolver, TSDB_TOP_METRIC_NAMES,
    TsdbCacheSnapshot,
};
pub use matcher::{DataWindow, DiscoveryFilter, LabelMatcher, MatchOp};
pub use promql_label_index::{LabelIndex, MATCHER_EVALUATIONS};
pub use promql_recent::{Memory, Outcome, PEER_DEADLINE, RecentRoute, gather_bytes};
#[doc(hidden)]
pub use re2_authority::pattern_requires_re2_authority_for_test;
pub use refresh::spawn_refresh_loop;
pub use rows::{RegistrationRow, SeriesRow};
pub use sample_rows::SampleRow;
// Unsealed by design — exists because `tests/re2_screen_differential.rs`
// is an external binary. Issue #328's D1 extraction moved the SCREEN to
// `pulsus-re2` but this seam stays: the differential's SQL-meaning leg
// (#324) crosses the RENDERED literal, which only `series_where` can
// produce.
#[doc(hidden)]
pub use series_where::anchored_re2_literal_for_test;
pub use stats::{CacheMetrics, CacheMetricsSnapshot};

/// Issue #635 part 4: a [`pulsus_model::Tenant`] as SQL. The tenant
/// reaches a statement only through [`TenantSql::sql_literal`].
pub trait TenantSql {
    /// The tenant as a ClickHouse string literal: the crate's one string
    /// escaper, [`crate::logql::escape::ch_string`], over the validated
    /// text. The character set needs no escaping; the escaper is applied
    /// anyway, so a later widening of the set cannot open an injection.
    fn sql_literal(&self) -> String;
}

impl TenantSql for pulsus_model::Tenant {
    fn sql_literal(&self) -> String {
        crate::logql::escape::ch_string(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::TenantSql;
    use pulsus_model::Tenant;

    #[test]
    fn crate_compiles() {}

    /// **T7 (issue #635 part 4): a tenant's SQL literal is the crate's
    /// string escaper over its text**, for every character a tenant may
    /// hold, and for the empty tenant.
    #[test]
    fn a_tenants_sql_literal_is_its_escaped_text() {
        const VALID: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.-";
        let tenant = |v: &str| {
            let header = http::HeaderValue::from_str(v).expect("a header value");
            Tenant::from_header(Some(&header), false).expect("a valid tenant")
        };
        for c in VALID.chars() {
            let text = c.to_string();
            assert_eq!(
                tenant(&text).sql_literal(),
                crate::logql::escape::ch_string(&text),
                "{c:?}"
            );
        }
        assert_eq!(
            tenant(VALID).sql_literal(),
            crate::logql::escape::ch_string(VALID)
        );
        let none = Tenant::from_header(None, false).expect("the empty tenant");
        assert_eq!(none.sql_literal(), "''");
    }
}
