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
//! - [`render::series_where`] *(issue #315)* — the leaf renderer for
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
//!   group assignment and fold: whether `min`/`max`/`count`/
//!   `group` over a plain instant selector is answered by one statement
//!   instead of a sample fetch plus an in-process
//!   reduction.
//! - [`render::grouped`] *(issue #549)* — that statement's pure builders,
//!   the same `data -> String` contract [`render::sample`] holds.
//! - [`grouped_rows`] *(issue #549)* — its two `ChRow` result shapes.
//! - [`render::sample`] *(issue #31)* — pure `metric_samples` fetch SQL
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
mod explain;
pub mod grouped;
pub mod grouped_rows;
pub mod labels;
pub mod matcher;
pub mod promql_cache_peer;
mod promql_label_index;
pub mod promql_label_peer;
pub mod promql_recent;
mod re2_authority;
pub mod read_cache;
pub mod refresh;
pub mod render;
pub mod rollup;
mod route;
pub mod rows;
pub mod sample_rows;
mod series;
pub mod series_table;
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
/// `new` — lives in [`render::series_where`], so the token is constructible in
/// that leaf alone (issue #315, review round 2). Its full sealing
/// argument, with the measured rustc rejections for every other module,
/// is on the type itself.
pub(crate) use render::series_where::PromqlRe2Fallback;
pub(crate) use render::series_where::profile_series;
pub(crate) use render::series_where::profile_series_where;
pub(crate) use render::series_where::profile_service_terms;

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
pub use render::series_where::anchored_re2_literal_for_test;
pub use stats::{CacheMetrics, CacheMetricsSnapshot};

/// Issue #989 step 6.3b: the tenant literal's writer lives in `render`.
pub use render::tenancy::TenantSql;

/// Issue #989 step 6.1, tests only: T6-4's check, one row per renderer
/// site: its text for tenant `t2` equals the base's, at its exact length.
#[cfg(test)]
pub(crate) mod t6_4 {
    /// The tenant `t2`.
    pub(crate) fn t2() -> pulsus_model::Tenant {
        let header = http::HeaderValue::from_static("t2");
        pulsus_model::Tenant::from_header(Some(&header), false).expect("a valid tenant")
    }

    /// Each `(site, text)` against `pins`; an unpinned site prints its
    /// text as a pin row.
    pub(crate) fn check(texts: &[(&str, String)], pins: &[(&str, &str)]) {
        let mut failures = text_failures(texts, pins);
        for (site, text) in texts {
            if text.capacity() != text.len() {
                failures.push(format!(
                    "{site}: capacity {} for length {}",
                    text.capacity(),
                    text.len()
                ));
            }
        }
        assert!(failures.is_empty(), "T6-4:\n{}", failures.join("\n"));
    }

    /// [`check`]'s text comparison alone, for texts not built at their
    /// exact length (issue #989 step 6.2b: an explain's stages). Every pin
    /// is a text, and every text has its pin.
    pub(crate) fn check_text(texts: &[(&str, String)], pins: &[(&str, &str)]) {
        let mut failures = text_failures(texts, pins);
        if texts.len() != pins.len() {
            failures.push(format!("{} texts, {} pins", texts.len(), pins.len()));
        }
        assert!(failures.is_empty(), "texts:\n{}", failures.join("\n"));
    }

    fn text_failures(texts: &[(&str, String)], pins: &[(&str, &str)]) -> Vec<String> {
        let mut failures = Vec::new();
        for (site, text) in texts {
            match pins.iter().find(|(s, _)| s == site) {
                Some((_, want)) if want == text => {}
                Some((_, want)) => {
                    failures.push(format!("{site}: text differs:\n{text}\nwant:\n{want}"))
                }
                None => {
                    eprintln!("PIN ({site:?}, {text:?}),");
                    failures.push(format!("{site}: no pin"));
                }
            }
        }
        failures
    }
}

#[cfg(test)]
mod tests {
    use super::TenantSql;
    use pulsus_model::Tenant;

    #[test]
    fn crate_compiles() {}

    /// The text of `lines` without comment lines.
    pub(crate) fn code(lines: &[String]) -> String {
        lines
            .iter()
            .filter(|l| !l.trim_start().starts_with("//"))
            .map(|l| format!("{l}\n"))
            .collect()
    }

    /// The byte ranges of every `fn name` block in `text`.
    pub(crate) fn fn_spans(text: &str, name: &str) -> Vec<(usize, usize)> {
        let mut spans = Vec::new();
        for (at, _) in text.match_indices(&format!("fn {name}")) {
            let rest = &text[at + 3 + name.len()..];
            if !(rest.starts_with('(') || rest.starts_with('<')) {
                continue;
            }
            if let Some(end) = block_end(text, at) {
                spans.push((at, end));
            }
        }
        spans
    }

    /// The end of the brace block that opens after `at`, skipping string
    /// and character literals.
    fn block_end(text: &str, at: usize) -> Option<usize> {
        let open = at + text[at..].find('{')?;
        matching(text, open, '{', '}')
    }

    /// The index just past the bracket that closes the one at `open`,
    /// skipping string literals (plain and raw) and character literals.
    fn matching(text: &str, open: usize, opener: char, closer: char) -> Option<usize> {
        let bytes = text.as_bytes();
        let (mut i, mut depth) = (open, 0i64);
        while i < bytes.len() {
            match bytes[i] {
                b'r' if bytes.get(i + 1) == Some(&b'#')
                    || (bytes.get(i + 1) == Some(&b'"')
                        && !bytes[i.saturating_sub(1)].is_ascii_alphanumeric()) =>
                {
                    let hashes = bytes[i + 1..].iter().take_while(|&&x| x == b'#').count();
                    if bytes.get(i + 1 + hashes) == Some(&b'"') {
                        let close = format!("\"{}", "#".repeat(hashes));
                        let from = i + 2 + hashes;
                        i = from + text[from..].find(&close)? + close.len();
                        continue;
                    }
                }
                b'"' => {
                    i += 1;
                    while i < bytes.len() && bytes[i] != b'"' {
                        if bytes[i] == b'\\' {
                            i += 1;
                        }
                        i += 1;
                    }
                }
                b'\'' if bytes.get(i + 2) == Some(&b'\'') => i += 2,
                b'\'' if bytes.get(i + 1) == Some(&b'\\') && bytes.get(i + 3) == Some(&b'\'') => {
                    i += 3
                }
                byte if byte == opener as u8 => depth += 1,
                byte if byte == closer as u8 => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i + 1);
                    }
                }
                _ => {}
            }
            i += 1;
        }
        None
    }

    /// The spans of every call `opener` in `text` (`opener` ends with `(`).
    fn call_spans(text: &str, opener: &str) -> Vec<(usize, usize)> {
        text.match_indices(opener)
            .filter_map(|(at, _)| {
                let open = at + opener.len() - 1;
                matching(text, open, '(', ')').map(|end| (at, end))
            })
            .collect()
    }

    pub(crate) fn inside(spans: &[(usize, usize)], at: usize) -> bool {
        spans.iter().any(|&(a, b)| at > a && at < b)
    }

    /// **T6-1** (issue #989 step 6.1): every metrics table read is made by
    /// `table_read` and writes its tenant through it; one shared marker; no
    /// value carries a tenant away from its table; each stripped fragment
    /// has one writer.
    #[test]
    fn t6_1_every_table_read_writes_its_own_tenant() {
        use super::series::tests::metrics_product;
        let files: Vec<(String, String)> = metrics_product()
            .into_iter()
            .map(|(n, lines)| (n, code(&lines)))
            .collect();
        let text = |name: &str| -> &str { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let mut failures = Vec::new();
        let module = text("render/tenancy.rs");
        let org_fn = fn_spans(module, "org");
        // Issue #989 step 6.4a: the check's reader of the tenant predicate
        // sits beside its writer.
        let atom_fn = fn_spans(module, "atom");
        let markers: Vec<(usize, usize)> = module
            .match_indices("pub(crate) const SHARED_MARKERS")
            .map(|(at, _)| (at, at + module[at..].find(';').unwrap_or(0)))
            .collect();
        // (a), (b), (c)
        for (name, source) in &files {
            for (at, _) in source.match_indices("org_id") {
                let allowed = name == "render/tenancy.rs"
                    && (inside(&org_fn, at) || inside(&atom_fn, at) || inside(&markers, at));
                if !allowed {
                    let line = source[..at].matches('\n').count() + 1;
                    failures.push(format!("(a) {name}:{line} writes `org_id`"));
                }
            }
            if name != "mod.rs" && name != "render/tenancy.rs" && source.contains("TenantSql") {
                failures.push(format!("(b) {name} names `TenantSql`"));
            }
            for (at, _) in source.match_indices("kind = 1") {
                if !(name == "render/tenancy.rs" && inside(&markers, at)) {
                    failures.push(format!("(c) {name}: `kind = 1` outside `SHARED_MARKERS`"));
                }
            }
        }
        // (d), (e)
        let display_impls: Vec<(String, Vec<(usize, usize)>)> = files
            .iter()
            .map(|(name, source)| {
                let mut spans = Vec::new();
                for head in [
                    "impl TableRead<'_> {",
                    "impl std::fmt::Display for HistN<'_> {",
                ] {
                    for (at, _) in source.match_indices(head) {
                        if let Some(end) = block_end(source, at) {
                            spans.push((at, end));
                        }
                    }
                }
                (name.clone(), spans)
            })
            .collect();
        for (name, source) in &files {
            let exempt = &display_impls
                .iter()
                .find(|(n, _)| n == name)
                .expect("spans")
                .1;
            // Step 9b-2: `sql_text(`, or the `text(` `routed_statement` is
            // given, which writes or counts the same arguments; or a part
            // written straight into the statement's formatter.
            let mut texts = call_spans(source, "text(format_args!(");
            texts.extend(call_spans(source, "f.write_fmt(format_args!("));
            let formats = call_spans(source, "format!(");
            for (at, _) in source.match_indices("table_read(") {
                if source[..at].ends_with("fn ") {
                    continue;
                }
                let head = &source[source[..at].rfind('\n').map_or(0, |n| n + 1)..at];
                let binding = head
                    .trim()
                    .strip_prefix("let ")
                    .and_then(|h| h.strip_suffix(" ="))
                    .map(str::trim);
                let Some(read_name) = binding else {
                    failures.push(format!(
                        "(d) {name}: `table_read(` not bound by `let <n> =`: `{}`",
                        head.trim()
                    ));
                    continue;
                };
                let body = source[..at]
                    .rfind("fn ")
                    .and_then(|f| block_end(source, f).map(|e| &source[f..e]))
                    .unwrap_or_default();
                let both = body.contains(&format!("{read_name}.from()"))
                    && body.contains(&format!("{read_name}.org()"));
                let whole = body.contains(&format!("hist_n({read_name},"))
                    || body.contains(&format!("hist_n({read_name})"));
                if !both && !whole {
                    failures.push(format!(
                        "(d) {name}: `{read_name}` does not write both its `from()` and `org()`"
                    ));
                }
            }
            for token in [".from()", ".org()", "hist_n("] {
                for (at, _) in source.match_indices(token) {
                    let before = source[..at].chars().next_back();
                    if token == "hist_n("
                        && (source[..at].ends_with("fn ")
                            || before.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '.'))
                    {
                        continue;
                    }
                    if inside(exempt, at)
                        || (token != "hist_n(" && source[..at].ends_with("String:"))
                    {
                        continue;
                    }
                    let in_text = texts
                        .iter()
                        .filter(|&&(a, b)| at > a && at < b)
                        .map(|&(a, _)| a)
                        .max();
                    let in_format = formats
                        .iter()
                        .filter(|&&(a, b)| at > a && at < b)
                        .map(|&(a, _)| a)
                        .max();
                    let ok = match (in_text, in_format) {
                        (Some(st), Some(fm)) => st > fm,
                        (Some(_), None) => true,
                        _ => false,
                    };
                    if !ok {
                        let line = source[..at].matches('\n').count() + 1;
                        failures.push(format!(
                            "(e) {name}:{line}: `{token}` outside `text(format_args!(`"
                        ));
                    }
                }
            }
        }
        // (f)
        for (name, source) in &files {
            for token in ["hist_where", "scope.tenant"] {
                if source.contains(token) {
                    failures.push(format!("(f) {name}: `{token}`"));
                }
            }
        }
        for (file, ty) in [
            ("render/series_where.rs", "struct SeriesWhere"),
            ("exec.rs", "struct HistScope"),
        ] {
            let source = text(file);
            let fields = source
                .find(ty)
                .and_then(|at| block_end(source, at).map(|e| &source[at..e]))
                .unwrap_or_default();
            if fields.contains("tenant:") {
                failures.push(format!("(f) {file}: `{ty}` has a `tenant` field"));
            }
        }
        // (g)
        let histn = &display_impls
            .iter()
            .find(|(n, _)| n == "render/routed.rs")
            .expect("render/routed.rs")
            .1;
        for (name, source) in &files {
            for (at, _) in source.match_indices("AS hist_n") {
                let line_start = source[..at].rfind('\n').map_or(0, |n| n + 1);
                let line_end = at + source[at..].find('\n').unwrap_or(0);
                if source[line_start..line_end].contains("count()")
                    && !(name == "render/routed.rs" && inside(histn, at))
                {
                    let line = source[..at].matches('\n').count() + 1;
                    failures.push(format!(
                        "(g) {name}:{line}: a `count() … AS hist_n` outside `HistN`"
                    ));
                }
            }
            // No text that writes a tenant writes ` AND ({` straight after
            // a placeholder (the exemplar selection's ` AND ({` follows a
            // line's indent, and is no grouping).
            for (from, to) in call_spans(source, "sql_text(format_args!(") {
                let call = &source[from..to];
                if call.contains(".org()") && call.contains("} AND ({") {
                    let line = source[..from].matches('\n').count() + 1;
                    failures.push(format!(
                        "(g) {name}:{line}: ` AND ({{` after a tenant outside `HistN`"
                    ));
                }
            }
            for (at, _) in source.match_indices("org_id = {} AND ({") {
                let line = source[..at].matches('\n').count() + 1;
                failures.push(format!(
                    "(g) {name}:{line}: ` AND ({{` after a tenant outside `HistN`"
                ));
            }
        }
        // (h) the stripped fragments' single writers. Review note 2: the
        // endpoint search covers the stripped-window writers' files, so a
        // read that keeps its tenant (rollup.rs's `hist_part`, its raw arm)
        // is not counted.
        for name in ["render/sample.rs", "render/grouped.rs"] {
            let source = text(name);
            let window = fn_spans(source, "sample_window");
            for (at, _) in source.match_indices("unix_milli > {") {
                if source[..at].ends_with("hs.") || inside(&window, at) {
                    continue;
                }
                let line = source[..at].matches('\n').count() + 1;
                failures.push(format!(
                    "(h) {name}:{line}: a window's endpoints outside `sample_window`"
                ));
            }
        }
        let grouped = text("render/grouped.rs");
        // Step 6.2a: the member read's scope is `names::scope`'s, and every
        // set's text is names.rs's (T62-2). The member read calls `scope`,
        // and writes neither form the base wrote: its open, ending a
        // fragment, and its close under `{ids_sql}`. Issue #989 step 7: the
        // member read is `labels_join`'s, written once.
        let joins = fn_spans(grouped, "labels_join");
        if joins.len() != 1 {
            failures.push(format!(
                "(h) render/grouped.rs: {} `fn labels_join`, want 1",
                joins.len()
            ));
        }
        for span in fn_spans(grouped, "range_aggregate_text") {
            if !grouped[span.0..span.1].contains("labels_join(") {
                failures.push(
                    "(h) render/grouped.rs: the range statement does not call `labels_join`"
                        .to_string(),
                );
            }
        }
        for span in joins {
            let body = &grouped[span.0..span.1];
            if !body.contains("scope(") {
                failures.push(
                    "(h) render/grouped.rs: the member read does not call `names::scope`"
                        .to_string(),
                );
            }
            let hits = body
                .match_indices("fingerprint IN (\",")
                .chain(body.match_indices("{ids_sql}\n            )"));
            for _ in hits {
                failures.push(
                    "(h) render/grouped.rs: the member scope outside `names::scope`".to_string(),
                );
            }
        }
        let sides = fn_spans(grouped, "sides_histograms");
        for (name, source) in &files {
            for (at, _) in source.match_indices("(({}) OR ({}))") {
                if !(name == "render/grouped.rs" && inside(&sides, at)) {
                    failures.push(format!(
                        "(h) {name}: `(({{}}) OR ({{}}))` outside `sides_histograms`"
                    ));
                }
            }
        }
        let alternatives = fn_spans(text("render/routed.rs"), "hist_alternatives");
        // Step 6.3b: exec.rs's statement items moved to render/sample.rs
        // and render/series.rs; the check follows them.
        let moved: Vec<(usize, usize)> = fn_spans(text("render/sample.rs"), "listed_statements")
            .into_iter()
            .chain(fn_spans(text("render/sample.rs"), "multi_statements"))
            .collect();
        for (name, source) in &files {
            if name != "exec.rs"
                && name != "rollup.rs"
                && name != "render/routed.rs"
                && name != "render/series.rs"
                && name != "render/sample.rs"
            {
                continue;
            }
            for (at, _) in source.match_indices(".join(\" OR \")") {
                if name == "render/sample.rs" && !inside(&moved, at) {
                    continue;
                }
                if !(name == "render/routed.rs" && inside(&alternatives, at)) {
                    let line = source[..at].matches('\n').count() + 1;
                    failures.push(format!(
                        "(h) {name}:{line}: a ` OR ` join outside `hist_alternatives`"
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "T6-1:\n{}", failures.join("\n"));
    }

    /// **T6-3** (issue #989 step 6.1): the table read, the statement text
    /// and the shared helpers, exactly.
    #[test]
    fn t6_3_the_table_read_and_its_helpers_write_exactly() {
        use super::render::routed::{hist_alternatives, hist_n};
        use super::render::sample::{intervals_predicate, sample_window, window_predicate};
        use super::render::tenancy::{TenantLit, sql_text, table_read};
        use crate::metrics::promql_recent::tests::alloc_meter;
        use std::fmt::Write;
        let tenant = |v: Option<&str>| {
            let header = v.map(|v| http::HeaderValue::from_str(v).expect("a header value"));
            Tenant::from_header(header.as_ref(), false).expect("a valid tenant")
        };
        let (empty, t2) = (
            TenantLit::of(&tenant(None)),
            TenantLit::of(&tenant(Some("t2"))),
        );
        let mut failures = Vec::new();
        fn eq(failures: &mut Vec<String>, what: &str, got: String, want: &str) {
            if got != want {
                failures.push(format!("{what}: {got:?}, want {want:?}"));
            }
        }
        for (lit, name) in [(&empty, "''"), (&t2, "'t2'")] {
            let plain = table_read("metric_samples", None, lit);
            let hs = table_read("metric_hist_samples", Some("hs"), lit);
            eq(
                &mut failures,
                "from",
                plain.from().to_string(),
                "metric_samples",
            );
            eq(
                &mut failures,
                "from hs",
                hs.from().to_string(),
                "metric_hist_samples AS hs",
            );
            eq(
                &mut failures,
                "org",
                plain.org().to_string(),
                &format!("org_id = {name}"),
            );
            eq(
                &mut failures,
                "org hs",
                hs.org().to_string(),
                &format!("hs.org_id = {name}"),
            );
        }
        // Building a read and writing it into reserved capacity allocates
        // nothing.
        let mut out = String::with_capacity(64);
        alloc_meter::watch();
        let read = table_read("metric_hist_samples", Some("hs"), &t2);
        let _ = write!(out, "{} {}", read.from(), read.org());
        let allocated = alloc_meter::count();
        alloc_meter::stop();
        if allocated != 0 {
            failures.push(format!("a table read allocated {allocated} times"));
        }
        let text = sql_text(format_args!("{} x", 7));
        eq(&mut failures, "sql_text", text.clone(), "7 x");
        if text.capacity() != text.len() {
            failures.push(format!(
                "sql_text: capacity {} for length {}",
                text.capacity(),
                text.len()
            ));
        }
        eq(
            &mut failures,
            "hist_n",
            hist_n(table_read("metric_hist_samples", None, &t2), "A OR B").to_string(),
            "ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (A OR B)), 0) AS hist_n",
        );
        eq(
            &mut failures,
            "sample_window",
            sample_window((1000, 9000)).to_string(),
            "unix_milli > 1000 AND unix_milli <= 9000",
        );
        for (what, got, want) in [
            (
                "window_predicate",
                window_predicate(1, 2),
                "unix_milli > 1 AND unix_milli <= 2",
            ),
            ("intervals_predicate []", intervals_predicate(&[]), "0"),
            (
                "intervals_predicate [1]",
                intervals_predicate(&[(1, 2)]),
                "unix_milli > 1 AND unix_milli <= 2",
            ),
            (
                "intervals_predicate [2]",
                intervals_predicate(&[(1, 2), (3, 4)]),
                "((unix_milli > 1 AND unix_milli <= 2) OR (unix_milli > 3 AND unix_milli <= 4))",
            ),
        ] {
            if got.capacity() != got.len() {
                failures.push(format!(
                    "{what}: capacity {} for length {}",
                    got.capacity(),
                    got.len()
                ));
            }
            eq(&mut failures, what, got, want);
        }
        eq(
            &mut failures,
            "hist_alternatives",
            format!("{:?}", hist_alternatives(&["A"], &["B", "C"])),
            "Some(\"A OR B OR C\")",
        );
        eq(
            &mut failures,
            "hist_alternatives own",
            format!("{:?}", hist_alternatives(&["A"], &[])),
            "Some(\"A\")",
        );
        eq(
            &mut failures,
            "hist_alternatives none",
            format!("{:?}", hist_alternatives(&[], &[])),
            "None",
        );
        if let Some(parts) = hist_alternatives(&["A"], &["B", "C"])
            && parts.capacity() != parts.len()
        {
            failures.push("hist_alternatives: capacity above length".to_string());
        }
        assert!(failures.is_empty(), "T6-3:\n{}", failures.join("\n"));
    }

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
        for character in VALID.chars() {
            let text = character.to_string();
            assert_eq!(
                tenant(&text).sql_literal(),
                crate::logql::escape::ch_string(&text),
                "{character:?}"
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
