//! **LEAF MODULE — the only place a metrics series read's window or a
//! matcher predicate can be rendered from the sanctioned components** (issue #315, review rounds 1–3; the one boundary
//! crossing rustc does NOT police is stated under "What rustc enforces —
//! and what it does not").
//!
//! # Why the renderer lives in a leaf module
//!
//! Issue #315 has to hold an invariant across *every* builder that reads
//! the series tables: a user regex may not be rendered into SQL without the
//! constant compile probe that forces ClickHouse's RE2 to adjudicate it
//! (see [`SeriesWhere`]'s own doc for what the probe is and why it is
//! spliced into the bound). The first cut of that fix satisfied the
//! invariant at all five call sites and left it as a **hand-maintained
//! enumeration**: a sixth builder could call the private predicate
//! renderer, skip the probe, and pass every gate — the coverage test was a
//! list of builders a person had to remember to extend.
//!
//! **Private is a scope, not a restriction, and the scope must be a
//! leaf.** A private item is visible throughout the defining module's
//! subtree, so a private `fn` in `sql.rs` is reachable from every other
//! `fn` in `sql.rs`, and a private constructor in `metrics/mod.rs` is
//! reachable from every descendant — `sql.rs` included, which is how
//! review round 2 found the #240 capability token still constructible
//! from the builders' own file. Everything the hole could be rebuilt from
//! is therefore *written* HERE, in a leaf with no children:
//! `anchored_re2_literal`, `matcher_regex_literal` and `predicate` are
//! module-private with no visibility modifier at all;
//! [`SeriesWhere`]'s field is private; and [`PromqlRe2Fallback`] — the
//! token the `pub(crate)` escaper demands — has a private field and a
//! private `new`, so no other module can present one.
//!
//! **Written here is not the same as reachable only from here**, and the
//! difference is not academic: review round 9 defined a macro in a sibling
//! module, invoked it at associated-item position inside this file's own
//! `impl SeriesWhere`, and had it expand to a `pub(super)` wrapper around
//! the private `predicate`. From `sql.rs` that rendered
//! `match(JSONExtractString(labels, 'job'), '(?-s)^(?:5..)$')` with **no
//! compile probe** — the #315 hole itself — while every test in this file
//! stayed green. Rust's privacy is per-module, and a macro invoked inside
//! the module expands inside it, so the privates above are reachable from
//! any text a member of this module admits.
//!
//! That is why the rule below is stated as an obligation on authors rather
//! than a guarantee from the compiler, and why the seal is completed by
//! #328's extraction into `pulsus-re2` rather than by anything in here.
//!
//! # Boundary inventory
//!
//! Twenty-two declarations carry a visibility modifier, pinned by the in-file
//! census test `the_boundary_inventory_is_pinned` because a
//! hand-maintained inventory here was wrong once (review round 3 found
//! it listing three of the six). That pin reads `pub`-prefixed lines and
//! `impl` headers, not the language's notion of visibility — see the
//! test's own doc for what it cannot see:
//!
//! * [`SeriesWhere`] — the type name (`pub(super)`); its fields stay
//!   private, so the type can be named but not forged. Its derived `Debug`
//!   does print them, which confers nothing beyond what the two renderings
//!   below already hand to the same audience.
//! * [`SeriesWhere::activity`] — consumes the window and the matchers and
//!   renders the window, the probe and the predicates together (issue
//!   #623).
//! * [`SeriesWhere::ids_from_where`] — statement 1's `FROM … WHERE …`,
//!   whole.
//! * [`SeriesWhere::ids`] — statement 1 whole, its lookup a scalar set
//!   computed once per statement (issue #913).
//! * [`SeriesWhere::with_labels`] — statement 2, whole. The probe is in
//!   the activity read of both, so it cannot be dropped from a regex.
//! * [`SeriesWhere::labelled`] — statement 2 as it is sent alone, with the
//!   shape that gives its settings (issue #989).
//! * [`SeriesWhere::label_keys`] — `/labels` over the label index, whole
//!   (issue #635).
//! * [`SeriesWhere::label_values`] — `/label/{name}/values` over the label
//!   index, whole (issue #635).
//! * [`profile_series`] — the profiles series subquery, whole (issue #820).
//! * [`profile_series_where`] — that subquery without its `SELECT` line, for
//!   the catalogue reads' own `SELECT` (issue #821).
//! * [`profile_service_terms`] — the `service_name` matchers on a sample
//!   read's `service` column (issue #823).
//! * [`SeriesTables`] — the tables a read names (`pub(super)`, with four
//!   `pub(super)` fields): table names, nothing renderable.
//! * [`Lookup`] — `activity`'s input (`pub(super)`), with three
//!   `pub(super)` fields: a scope's predicates and the two matcher sets.
//!   It carries no rendered matcher, so it yields nothing renderable.
//! * [`MatcherTarget`] — the column a matcher reads (`pub(super)`); its
//!   variants inherit that visibility and name a column, nothing more.
//! * [`PromqlRe2Fallback`] — the TYPE only (`pub(crate)`, so the
//!   escaper's pinned signature can name it); both ways of *making* one
//!   are private to this file.
//! * [`anchored_re2_literal_for_test`] — the `#[doc(hidden)]` seam, a
//!   plain-`pub` fn returning the anchored pattern literal.
//!
//! # What rustc enforces — and what it does not
//!
//! Measured, by compiling each bypass spelling from `sql.rs` in turn
//! (review round 2; the two token rows were also compiled from `logql`,
//! same diagnostics):
//!
//! | attempted spelling | rustc |
//! |---|---|
//! | `anchored_re2_literal(..)`, `matcher_regex_literal(..)`, `predicate(..)` — unqualified | `E0425` cannot find function in this scope |
//! | `crate::metrics::render::series_where::predicate(..)` — fully qualified | `E0603` private function |
//! | `SeriesWhere { activity: … }` (struct literal) | `E0451` private field |
//! | `w.activity` (field access) | `E0616` private field |
//! | `PromqlRe2Fallback::new()` — including under a `use … as` alias | `E0624` private associated function |
//! | `PromqlRe2Fallback(())` (tuple constructor) | `E0423` cannot initialize a tuple struct which contains private fields |
//!
//! So what rustc enforces is exactly this much: **in safe Rust**, outside
//! this file, no spelling constructs the #240 token, calls the escaper
//! (its signature demands that token), calls the private predicate
//! helpers, forges [`SeriesWhere`] or names its fields — the *sanctioned
//! components* cannot be recombined into "a regex without its probe".
//!
//! Safe Rust is the boundary that matters here, and it is the only one on
//! offer: privacy is not checked by `unsafe` conversions, so
//! `unsafe { std::mem::zeroed::<PromqlRe2Fallback>() }` builds this
//! unit-field token anywhere in the crate and then satisfies the escaper's
//! signature (review round 4, measured). A workspace-wide
//! `forbid(unsafe_code)` would delete that class outright but is not
//! available — the allocation-ceiling suites install `GlobalAlloc` impls
//! and `pulsus-config`'s test support mutates the environment, both
//! `unsafe` by definition. What remains has the literal seam's standing
//! below: a deliberate, self-announcing act that no ordinary refactor
//! performs and that review reads at a glance, as against the accidental
//! "sixth builder" this seal exists to make impossible.
//!
//! **The literal seam is NOT sealed** (review round 3). Nothing stops
//! production code, at compile time, from calling the plain-`pub`
//! [`anchored_re2_literal_for_test`] and splicing the returned pattern
//! literal into a hand-written `match(...)` conjunct — no token, no
//! probe — which is precisely the #315 hole. The compiler's guarantee
//! ends at the sanctioned components; the seam is covered only by review
//! (a `_for_test` call in a production path is the tell), until issue
//! #328's D1 extracts this screen into the `pulsus-re2` crate, where the
//! differential lives beside the code it tests and the export goes away.
//!
//! **Nothing but the renderer may be added to this file.** Every item
//! declared here can reach those privates and could therefore rebuild the
//! hole — this file is the seal's trust base, and rustc cannot police
//! additions *inside* it. A new builder belongs in `sql.rs`, where the
//! only fragments available to it are a whole rendered read and the
//! seam's bare literal.

use crate::logql::escape::{ch_regex_anchored_promql_re2, ch_string};
use pulsus_model::LabelMatcher as Matcher;

use super::super::exec::{BareText, ReadShape};
use super::super::matcher::{DataWindow, LabelMatcher, MatchOp, matches_empty};
use super::tenancy::{TenantLit, sql_text, table_read};
use pulsus_model::Tenant;

/// Capability token (issue #240). Possession proves the caller is on the
/// PromQL fallback path, where ClickHouse's RE2 — not the Rust `regex`
/// crate — is the regex authority (`labels.rs:496-506`, `:521-526`).
///
/// SEALING FORM IS LOAD-BEARING — do not "tidy" any line:
///  * the tuple field has NO visibility modifier, so the tuple constructor
///    is callable only inside this leaf module;
///  * `new` has NO visibility modifier, for the same reason;
///  * the TYPE is `pub(crate)` so `crate::logql::escape`'s pinned signature
///    can name it (via `super`'s `pub(crate) use` re-export) — naming it
///    confers nothing, every way of *making* one is private to this file.
///
/// The token lived in `metrics/mod.rs` until issue #315's review round 2,
/// with field and `new` private to `metrics` — which reads sealed but is
/// not: a private item is visible to the defining module's DESCENDANTS,
/// and `sql.rs` is one, so a builder there could construct the token and
/// reach the `pub(crate)` escaper under a `use … as` alias that no textual
/// census would catch (measured: it compiled). Defined HERE, in a leaf
/// with no children that is nobody's ancestor, the same mutant is a
/// compile error — `E0624` on `new`, `E0423` on the tuple constructor —
/// measured from both `sql.rs` and `logql`; the module-doc table carries
/// the full battery.
pub(crate) struct PromqlRe2Fallback(());

impl PromqlRe2Fallback {
    fn new() -> Self {
        PromqlRe2Fallback(())
    }
}

/// Which column a matcher is evaluated against on the lookup table.
///
/// An enum rather than a boolean (workspace rule: no boolean parameters),
/// and matched exhaustively in [`predicate`], so a third target cannot be
/// added without the build failing here — the same "adding a variant
/// breaks the build" property the `MatchOp` arms already carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::metrics) enum MatcherTarget {
    /// Ordinary label matchers, read out of the lookup row's canonical JSON
    /// (`metric_labels`, one row per series, issue #623).
    /// `JSONExtractString` returns `''` for a missing key, which is
    /// Prometheus's absent-label rule and matches `super::super::labels`'
    /// in-process `""` — load-bearing for the cache-vs-SQL differential.
    Labels,
    /// `__name__` matchers, which address the lookup's **`metric_name`
    /// column** — never a stored label (docs/schemas.md §2.1).
    MetricNameColumn,
    /// Issue #820: a profiles `__profile_type__` matcher, on
    /// `profile_series.type_id`.
    ProfileTypeColumn,
    /// Issue #820: a profiles `service_name` matcher, on
    /// `profile_series.service`.
    ServiceColumn,
}

/// The tables a series read names (issue #635): the activity table, the
/// lookup, and the label index with its values table. Both index tables are
/// `None` where a read must not use them; the index route needs both.
#[derive(Debug, Clone, Copy)]
pub(in crate::metrics) struct SeriesTables<'a> {
    pub(in crate::metrics) series: &'a str,
    pub(in crate::metrics) labels: &'a str,
    pub(in crate::metrics) label_index: Option<&'a str>,
    pub(in crate::metrics) label_values: Option<&'a str>,
}

/// What a series read matches on the lookup table (issue #623): the
/// predicates its scope already states (`metric_name = 'up'`, `metric_name
/// IN (…)`, `fingerprint IN (…)`), its `__name__` matchers and its label
/// matchers. Every one of them runs on the lookup; the activity table
/// answers only the window.
#[derive(Debug, Clone, Copy)]
pub(in crate::metrics) struct Lookup<'a> {
    pub(in crate::metrics) scope: &'a [String],
    pub(in crate::metrics) name_matchers: &'a [LabelMatcher],
    pub(in crate::metrics) matchers: &'a [LabelMatcher],
}

/// A series read's window on the activity table and its matchers on the
/// lookup table, rendered together and inseparable (issue #623).
///
/// # The window
///
/// The activity table holds one row per series per UTC day, `hours` the
/// 24-bit mask of the hours the series had samples in. The window bounds
/// `day` by its first and last UTC day, and [`hour_mask`] gives each day
/// the window's hours: the first day from the window's first hour, the
/// last day to its last hour, a day between them whole. Unmerged rows of
/// one day are each tested, so no `FINAL` is needed: a row tests true when
/// any of its hours is in the window.
///
/// # The compile probe (issue #315)
///
/// ClickHouse compiles a `match()` pattern only when it evaluates that
/// `match()` on a row. A selector naming a metric with no rows in the
/// window therefore never reaches RE2 at all, so an RE2-rejected pattern
/// came back as an empty `200` where the metrics API's reference of record
/// (issue #283) answers `400`. The activity read
/// therefore carries one `0 * match('', <pattern>) = 0` line per regex
/// matcher, over a **constant** subject, which ClickHouse folds during
/// query analysis, before a single part is read: a pattern RE2 refuses
/// raises `Code: 427 CANNOT_COMPILE_REGEXP` there, and [`super::super::dispatch`]
/// classifies it into the same 400 the row predicate would have produced.
/// The patterns themselves run on the lookup rows, inside the activity
/// read's `fingerprint IN` set, so no activity row evaluates a regex.
///
/// A matcher set with no regex renders no probe line at all. Probes are
/// emitted in matcher order — name matchers, then label matchers — so the
/// FIRST invalid pattern is the one reported, matching upstream's own
/// order and issue #316's in-process `first_invalid_regex_detail`.
#[derive(Debug)]
pub(in crate::metrics) struct SeriesWhere {
    /// The activity read's conditions after `WHERE`: the day range, the
    /// probe lines and the hour mask, one per line, unindented.
    activity: Vec<String>,
    /// The lookup read's conditions: the scope, then one predicate per
    /// matcher. Empty when the read has neither.
    lookup: Vec<String>,
    /// Issue #635: the label matchers in order, each with whether it
    /// matches the empty string — `Some` only when the read may take the
    /// index route: no scope, no `__name__` matcher, every regex's verdict
    /// decided in-process, and at least one matcher that does not match
    /// `""`. Rendered on the index only when both index tables are named.
    index: Option<Vec<(LabelMatcher, bool)>>,
    /// Issue #635 part 4: the tenant's literal, which every metrics table
    /// this read names carries in its own `WHERE` (issue #989 step 6.1).
    lit: TenantLit,
}

impl SeriesWhere {
    /// Renders `window` as the activity read's day range and hour mask, the
    /// compile probe for every regex in `lookup`, and `lookup`'s
    /// predicates.
    pub(in crate::metrics) fn activity(
        tenant: &Tenant,
        window: DataWindow,
        lookup: Lookup<'_>,
    ) -> Self {
        let (first, _) = day_and_hour(window.start_ms);
        let (last, _) = day_and_hour(window.end_ms);
        let lit = TenantLit::of(tenant);
        let mut activity = vec![format!(
            "day BETWEEN '{}' AND '{}'",
            day_text(first),
            day_text(last)
        )];
        for literal in lookup
            .name_matchers
            .iter()
            .chain(lookup.matchers)
            .filter_map(matcher_regex_literal)
        {
            activity.push(format!("0 * match('', {literal}) = 0"));
        }
        activity.push(format!("bitAnd(hours, {}) != 0", hour_mask(window)));
        let lookup_preds = lookup
            .scope
            .iter()
            .cloned()
            .chain(
                lookup
                    .name_matchers
                    .iter()
                    .map(|m| predicate(m, MatcherTarget::MetricNameColumn)),
            )
            .chain(
                lookup
                    .matchers
                    .iter()
                    .map(|m| predicate(m, MatcherTarget::Labels)),
            )
            .collect();
        let index = if lookup.scope.is_empty() && lookup.name_matchers.is_empty() {
            lookup
                .matchers
                .iter()
                .map(|m| matches_empty(m).map(|e| (m.clone(), e)))
                .collect::<Option<Vec<_>>>()
                .filter(|roles| roles.iter().any(|(_, e)| !e))
        } else {
            None
        };
        SeriesWhere {
            activity,
            lookup: lookup_preds,
            index,
            lit,
        }
    }

    /// Statement 1's `FROM … WHERE …`: the activity rows in the window
    /// whose IDs the lookup predicates select. A builder prepends its own
    /// projection.
    pub(in crate::metrics) fn ids_from_where(&self, tables: SeriesTables<'_>) -> String {
        self.activity_read(tables, "")
    }

    /// Issue #913: statement 1 whole, its lookup computed once per
    /// statement. The lookup — the set lines of the activity read — is the
    /// argument of one scalar subquery, so a statement that nests this
    /// text several times matches labels once, on the server that received
    /// it; the activity read around it runs wherever the statement reads.
    pub(in crate::metrics) fn ids(&self, tables: SeriesTables<'_>) -> String {
        let (mut lines, set) = self.activity_parts(tables, "");
        lines.insert(0, "SELECT fingerprint".to_string());
        if let Some(set) = set {
            lines.push("  AND fingerprint IN (".to_string());
            lines.push(
                "    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (".to_string(),
            );
            lines.extend(set.into_iter().map(|line| format!("  {line}")));
            lines.push("    ))) AS fingerprint".to_string());
            lines.push("  )".to_string());
        }
        lines.join("\n")
    }

    /// Statement 2 whole: each series the lookup predicates select whose
    /// ID the activity read finds in the window, with its own name and
    /// labels, once.
    pub(in crate::metrics) fn with_labels(&self, tables: SeriesTables<'_>) -> String {
        let labels_read = table_read(tables.labels, None, &self.lit);
        // On the index route the ID set decides every matcher, so the
        // outer read repeats none of them.
        let on_index = self.index_route(tables).is_some();
        let preds = std::fmt::from_fn(|f| {
            if !on_index {
                for pred in &self.lookup {
                    writeln!(f, "    AND {pred}")?;
                }
            }
            Ok(())
        });
        sql_text(format_args!(
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
             FROM (\n\
             \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
             \x20 FROM {}\n\
             \x20 WHERE {}\n\
             {preds}\
             \x20   AND fingerprint IN (\n\
             \x20     SELECT fingerprint\n\
             {}\n\
             \x20   )\n\
             )\n\
             GROUP BY fingerprint\n\
             ORDER BY metric_name, fingerprint",
            labels_read.from(),
            labels_read.org(),
            self.activity_read(tables, "      ")
        ))
    }

    /// [`Self::with_labels`] as a read of its own: every caller that sends it
    /// has its shape from here.
    pub(in crate::metrics) fn labelled(&self, tables: SeriesTables<'_>) -> BareText {
        BareText::new(ReadShape::Series, self.with_labels(tables))
    }

    /// Issue #635: the distinct label keys of the series this read selects,
    /// from the label index.
    pub(in crate::metrics) fn label_keys(&self, tables: SeriesTables<'_>) -> String {
        let index_read = table_read(tables.label_index.unwrap_or_default(), None, &self.lit);
        sql_text(format_args!(
            "SELECT DISTINCT key\n\
             FROM {}\n\
             WHERE {}\n\
             \x20 AND fingerprint IN (\n\
             \x20   SELECT fingerprint\n\
             {}\n\
             \x20 )\n\
             ORDER BY key",
            index_read.from(),
            index_read.org(),
            self.activity_read(tables, "    ")
        ))
    }

    /// Issue #635: the distinct values of `key` over the series this read
    /// selects, from the label index.
    pub(in crate::metrics) fn label_values(&self, key: &str, tables: SeriesTables<'_>) -> String {
        let index_read = table_read(tables.label_index.unwrap_or_default(), None, &self.lit);
        sql_text(format_args!(
            "SELECT DISTINCT value\n\
             FROM {}\n\
             WHERE {}\n\
             \x20 AND key = {}\n\
             \x20 AND fingerprint IN (\n\
             \x20   SELECT fingerprint\n\
             {}\n\
             \x20 )\n\
             ORDER BY value",
            index_read.from(),
            index_read.org(),
            ch_string(key),
            self.activity_read(tables, "    ")
        ))
    }

    /// The index route's matchers and both index tables, when the read may
    /// take the route and `tables` names both tables; `None` sends the read to
    /// the lookup.
    #[allow(clippy::type_complexity)]
    fn index_route<'t>(
        &self,
        tables: SeriesTables<'t>,
    ) -> Option<(&[(LabelMatcher, bool)], &'t str, &'t str)> {
        Some((
            self.index.as_deref()?,
            tables.label_index?,
            tables.label_values?,
        ))
    }

    /// The activity read, every line indented by `indent`: the window, then
    /// the IDs the matchers select — from the label index when the read
    /// takes the index route and `tables` names both index tables, from the
    /// lookup's predicates otherwise, when there are any.
    fn activity_read(&self, tables: SeriesTables<'_>, indent: &str) -> String {
        let (mut lines, set) = self.activity_parts(tables, indent);
        if let Some(set) = set {
            lines.push(format!("{indent}  AND fingerprint IN ("));
            lines.extend(set);
            lines.push(format!("{indent}  )"));
        }
        lines.join("\n")
    }

    /// The activity read in two parts, every line indented by `indent`:
    /// the window's lines, and the set lines — the lines inside its
    /// `AND fingerprint IN (…)`, one per line of text — or `None` when no
    /// scope and no matcher selects IDs.
    fn activity_parts(
        &self,
        tables: SeriesTables<'_>,
        indent: &str,
    ) -> (Vec<String>, Option<Vec<String>>) {
        let series = table_read(tables.series, None, &self.lit);
        let mut lines = vec![
            sql_text(format_args!("{indent}FROM {}", series.from())),
            sql_text(format_args!("{indent}WHERE {}", series.org())),
        ];
        for cond in &self.activity {
            lines.push(format!("{indent}  AND {cond}"));
        }
        let mut set = Vec::new();
        if let Some((roles, index_table, values_table)) = self.index_route(tables) {
            let row = |matcher: &LabelMatcher, matches_empty: bool| {
                let index_read = table_read(index_table, None, &self.lit);
                sql_text(format_args!(
                    "SELECT fingerprint FROM {} WHERE {} AND {}",
                    index_read.from(),
                    index_read.org(),
                    index_row(matcher, matches_empty, values_table, &self.lit)
                ))
            };
            let positive: Vec<String> = roles
                .iter()
                .filter(|(_, e)| !e)
                .map(|(m, e)| row(m, *e))
                .collect();
            let negative: Vec<String> = roles
                .iter()
                .filter(|(_, e)| *e)
                .map(|(m, e)| row(m, *e))
                .collect();
            if negative.is_empty() {
                set.push(format!(
                    "{indent}    {}",
                    positive.join(&format!("\n{indent}    INTERSECT\n{indent}    "))
                ));
            } else {
                set.push(format!("{indent}    SELECT fingerprint"));
                set.push(format!("{indent}    FROM ("));
                set.push(format!(
                    "{indent}      {}",
                    positive.join(&format!("\n{indent}      INTERSECT\n{indent}      "))
                ));
                set.push(format!("{indent}    )"));
                let mut keyword = "WHERE";
                for neg in negative {
                    set.push(format!("{indent}    {keyword} fingerprint NOT IN ({neg})"));
                    keyword = "  AND";
                }
            }
        } else if !self.lookup.is_empty() {
            let labels_read = table_read(tables.labels, None, &self.lit);
            set.push(format!("{indent}    SELECT fingerprint"));
            set.push(sql_text(format_args!(
                "{indent}    FROM {}",
                labels_read.from()
            )));
            set.push(sql_text(format_args!(
                "{indent}    WHERE {}",
                labels_read.org()
            )));
            for pred in &self.lookup {
                set.push(format!("{indent}      AND {pred}"));
            }
        } else {
            return (lines, None);
        }
        let set = set
            .iter()
            .flat_map(|text| text.split('\n'))
            .map(str::to_string)
            .collect();
        (lines, Some(set))
    }
}

/// Issue #820: the profiles series subquery, whole — the fingerprints of
/// table `from`'s rows for tenant `t` in window `w`'s days and hours that every
/// matcher of `ms` selects, with the compile probe for every regex. One
/// line, so the census below reads the whole declaration.
pub(crate) fn profile_series(t: &Tenant, w: DataWindow, from: &str, ms: &[LabelMatcher]) -> String {
    format!(
        "SELECT fingerprint\n{}",
        profile_series_where(t, w, from, ms)
    )
}

/// Issue #821: [`profile_series`] without its `SELECT` line — the `FROM`,
/// the `WHERE` and every matcher and probe line — under which a catalogue
/// read puts its own `SELECT`.
/// One line, as [`profile_series`], so the census reads the whole
/// declaration; `Matcher` is `LabelMatcher`, aliased to fit it.
pub(crate) fn profile_series_where(t: &Tenant, w: DataWindow, f: &str, ms: &[Matcher]) -> String {
    let mut lines = vec![
        profile_head(t, w, f),
        format!("  AND bitAnd(hours, {}) != 0", hour_mask(w)),
    ];
    for m in ms {
        lines.push(format!("  AND {}", predicate(m, profile_target(&m.key))));
    }
    for literal in ms.iter().filter_map(matcher_regex_literal) {
        lines.push(format!("  AND 0 * match('', {literal}) = 0"));
    }
    lines.join("\n")
}

/// Issue #989 step 6.1: a profile series read's `FROM` and `WHERE` lines,
/// its table and its tenant from one read.
fn profile_head(tenant: &Tenant, window: DataWindow, from: &str) -> String {
    let (first, _) = day_and_hour(window.start_ms);
    let (last, _) = day_and_hour(window.end_ms);
    let lit = TenantLit::of(tenant);
    let series_read = table_read(from, None, &lit);
    sql_text(format_args!(
        "FROM {}\nWHERE {} AND day BETWEEN '{}' AND '{}'",
        series_read.from(),
        series_read.org(),
        day_text(first),
        day_text(last)
    ))
}

/// Issue #823: each `service_name` matcher of `ms`, in order, on a sample
/// read's `service` column, one `AND` line each, so the read's index serves
/// it. One line, as [`profile_series`], so the census reads the whole
/// declaration.
pub(crate) fn profile_service_terms(ms: &[Matcher]) -> String {
    ms.iter()
        .filter(|m| m.key == "service_name")
        .map(|m| format!("\n      AND {}", predicate(m, MatcherTarget::ServiceColumn)))
        .collect()
}

/// The column a profiles matcher reads: the two labels the series table
/// keys by, and every other label from its JSON.
fn profile_target(key: &str) -> MatcherTarget {
    match key {
        "__profile_type__" => MatcherTarget::ProfileTypeColumn,
        "service_name" => MatcherTarget::ServiceColumn,
        _ => MatcherTarget::Labels,
    }
}

/// A narrow, `#[doc(hidden)]` test seam, re-exported by `super` next to
/// `re2_authority`'s seam, which is its shape and precedent. Not a
/// `cfg(test)` or feature gate, for that precedent's reason: the consumer
/// is an external integration binary (`tests/re2_screen_differential.rs`)
/// that links the lib compiled *without* `cfg(test)`, and a cargo feature
/// would either drop that suite's hermetic half from the plain
/// `cargo test --workspace` lane or ship the seam in the CI-tested
/// configuration anyway. The differential must cross ClickHouse's RE2
/// over the **production** rendering, and nothing else can hand it that
/// rendering — the escaper's token is constructible only in this file.
///
/// This is the module's one UNSEALED boundary crossing (module doc,
/// "what rustc does not enforce"): plain `pub`, so production code can
/// call it and splice the returned literal into a hand-written
/// `match(...)` with no token and no probe. The export exists only
/// because the differential is an external binary; issue #328's D1 moves
/// this screen into the `pulsus-re2` crate, where the differential sits
/// beside the code it tests and this export is retired.
#[doc(hidden)]
pub fn anchored_re2_literal_for_test(pattern: &str) -> String {
    anchored_re2_literal(pattern)
}

/// The metrics path's **only** regex→SQL rendering (issue #240's PromQL
/// exemption, narrowed to one site by issue #315 so the row predicate and
/// the compile probe can never disagree about the pattern text they name).
/// Issue #324's `(?-s)` prefix lives inside the escaper, not here.
fn anchored_re2_literal(pattern: &str) -> String {
    ch_regex_anchored_promql_re2(PromqlRe2Fallback::new(), pattern)
}

/// `Some(literal)` for the two ops whose value is a regex, `None` for the
/// two whose value is a literal string and is never compiled.
fn matcher_regex_literal(matcher: &LabelMatcher) -> Option<String> {
    match matcher.op {
        MatchOp::Re | MatchOp::Nre => Some(anchored_re2_literal(&matcher.value)),
        MatchOp::Eq | MatchOp::Neq => None,
    }
}

/// One matcher, against whichever column `target` names. Label keys are
/// always string literals (see `super::super::sql`'s escaping table) — never
/// `ch_ident`, which is reserved for trusted schema identifiers.
fn predicate(matcher: &LabelMatcher, target: MatcherTarget) -> String {
    let column = match target {
        MatcherTarget::Labels => format!("JSONExtractString(labels, {})", ch_string(&matcher.key)),
        MatcherTarget::MetricNameColumn => "metric_name".to_string(),
        MatcherTarget::ProfileTypeColumn => "type_id".to_string(),
        MatcherTarget::ServiceColumn => "service".to_string(),
    };
    match matcher.op {
        MatchOp::Eq => format!("{column} = {}", ch_string(&matcher.value)),
        MatchOp::Neq => format!("{column} != {}", ch_string(&matcher.value)),
        MatchOp::Re => format!("match({column}, {})", anchored_re2_literal(&matcher.value)),
        MatchOp::Nre => format!(
            "NOT match({column}, {})",
            anchored_re2_literal(&matcher.value)
        ),
    }
}

/// One matcher's rows on the label index (issue #635). A matcher that does
/// not match `""` (`matches_empty == false`) is positive: its rows are the
/// series it holds for. One that does is negative: its rows are the series
/// it fails for, and a series without the key satisfies it. A stored empty
/// value reads as absent, exactly as `JSONExtractString` reads it: the two
/// rows that test presence carry `value != ''`.
fn index_row(m: &LabelMatcher, matches_empty: bool, values_table: &str, lit: &TenantLit) -> String {
    let key = ch_string(&m.key);
    let value = ch_string(&m.value);
    match m.op {
        MatchOp::Eq | MatchOp::Neq if m.value.is_empty() => {
            format!("key = {key} AND value != ''")
        }
        MatchOp::Eq | MatchOp::Neq => format!("key = {key} AND value = {value}"),
        MatchOp::Re | MatchOp::Nre => {
            // The values the regex accepts hold for a positive `=~` and
            // fail a negative `!~`; a regex that matches `""` flips both.
            let regex_matches_empty = matches!(m.op, MatchOp::Re) == matches_empty;
            let test = if regex_matches_empty {
                "NOT match"
            } else {
                "match"
            };
            let values_read = table_read(values_table, None, lit);
            sql_text(format_args!(
                "key = {key} AND value IN (SELECT value FROM {} WHERE {} AND key = {key} AND {test}(value, {}))",
                values_read.from(),
                values_read.org(),
                anchored_re2_literal(&m.value)
            ))
        }
    }
}

/// A UTC instant's day, in days since the epoch, and its hour — clamped to
/// the `Date` column's range, so a window reaching past it reads the days
/// the table can hold.
fn day_and_hour(ms: i64) -> (i64, i64) {
    const DAY_MS: i64 = 86_400_000;
    const LAST_DAY: i64 = u16::MAX as i64;
    let day = ms.div_euclid(DAY_MS);
    if day < 0 {
        (0, 0)
    } else if day > LAST_DAY {
        (LAST_DAY, 23)
    } else {
        (day, ms.rem_euclid(DAY_MS) / 3_600_000)
    }
}

/// A day since the epoch as the `YYYY-MM-DD` text a `Date` compares with.
fn day_text(day: i64) -> String {
    chrono::DateTime::from_timestamp(day * 86_400, 0)
        .map(|t| t.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

/// Hours `first` to `last` of a day as mask bits.
fn bits(first: i64, last: i64) -> i64 {
    (1 << (last + 1)) - (1 << first)
}

/// The hours of `window`, as each day's mask: `multiIf(day = d0 AND day =
/// d1, bits(h0, h1), day = d0, bits(h0, 23), day = d1, bits(0, h1),
/// 16777215)`. On a window inside one day the first branch decides; across
/// days it cannot hold and is rendered `0`.
fn hour_mask(window: DataWindow) -> String {
    let (d0, h0) = day_and_hour(window.start_ms);
    let (d1, h1) = day_and_hour(window.end_ms);
    let (t0, t1) = (day_text(d0), day_text(d1));
    let same_day = if d0 == d1 { bits(h0, h1) } else { 0 };
    format!(
        "multiIf(day = '{t0}' AND day = '{t1}', {same_day}, day = '{t0}', {}, \
         day = '{t1}', {}, 16777215)",
        bits(h0, 23),
        bits(0, h1)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    /// The §4 window of the design: 2026-09-07 22:30 to 23:30 UTC.
    fn evening() -> DataWindow {
        DataWindow {
            start_ms: 1_788_820_200_000,
            end_ms: 1_788_823_800_000,
        }
    }

    /// **K1 (issue #623): every name and label matcher runs on the
    /// lookup.** Each row of the design's §2 table, rendered; and a selector
    /// with a name regex and a label matcher puts both in the lookup
    /// sub-query, the regex's probe on its own line ahead of the hour mask.
    #[test]
    fn every_matcher_renders_its_lookup_predicate() {
        let name = |op, v| predicate(&m(op, "__name__", v), MatcherTarget::MetricNameColumn);
        assert_eq!(name(MatchOp::Eq, "m"), "metric_name = 'm'");
        assert_eq!(name(MatchOp::Neq, "m"), "metric_name != 'm'");
        assert_eq!(
            name(MatchOp::Re, "re"),
            "match(metric_name, '(?-s)^(?:re)$')"
        );
        assert_eq!(
            name(MatchOp::Nre, "re"),
            "NOT match(metric_name, '(?-s)^(?:re)$')"
        );
        let label = |op, v| predicate(&m(op, "k", v), LABELS);
        assert_eq!(
            label(MatchOp::Eq, "v"),
            "JSONExtractString(labels, 'k') = 'v'"
        );
        assert_eq!(
            label(MatchOp::Neq, "v"),
            "JSONExtractString(labels, 'k') != 'v'"
        );
        assert_eq!(
            label(MatchOp::Re, "re"),
            "match(JSONExtractString(labels, 'k'), '(?-s)^(?:re)$')"
        );
        assert_eq!(
            label(MatchOp::Nre, "re"),
            "NOT match(JSONExtractString(labels, 'k'), '(?-s)^(?:re)$')"
        );

        let names = [m(MatchOp::Re, "__name__", "up|down")];
        let labels = [m(MatchOp::Eq, "job", "api")];
        let series_where = SeriesWhere::activity(
            &no_tenant(),
            evening(),
            Lookup {
                scope: &[],
                name_matchers: &names,
                matchers: &labels,
            },
        );
        assert_eq!(
            series_where.ids_from_where(lookup()),
            "FROM metric_series\n\
             WHERE org_id = ''\n\
             \x20 AND day BETWEEN '2026-09-07' AND '2026-09-07'\n\
             \x20 AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n\
             \x20 AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n\
             \x20 AND fingerprint IN (\n\
             \x20   SELECT fingerprint\n\
             \x20   FROM metric_labels\n\
             \x20   WHERE org_id = ''\n\
             \x20     AND match(metric_name, '(?-s)^(?:up|down)$')\n\
             \x20     AND JSONExtractString(labels, 'job') = 'api'\n\
             \x20 )"
        );
    }

    /// **A1 (issue #623): the hour mask.** The window's UTC days bound the
    /// `day` column, and the mask gives each day the window's hours: one
    /// hour; the design's 22:30-23:30; across midnight, 23:00 on the first
    /// day and 00:00 on the next; and three days, the middle one whole.
    #[test]
    fn the_hour_mask_covers_exactly_the_windows_hours() {
        let window = |start_ms, end_ms| DataWindow { start_ms, end_ms };
        assert_eq!(
            hour_mask(window(1_788_819_000_000, 1_788_821_400_000)),
            "multiIf(day = '2026-09-07' AND day = '2026-09-07', 4194304, \
             day = '2026-09-07', 12582912, day = '2026-09-07', 8388607, 16777215)"
        );
        assert_eq!(
            hour_mask(evening()),
            "multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, \
             day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)"
        );
        let midnight = hour_mask(window(1_788_823_800_000, 1_788_827_400_000));
        assert!(
            midnight.contains("day = '2026-09-07', 8388608, day = '2026-09-08', 1, 16777215)"),
            "{midnight}"
        );
        let three = hour_mask(window(1_788_820_200_000, 1_788_915_600_000));
        assert!(
            three.contains("day = '2026-09-07', 12582912, day = '2026-09-09', 3, 16777215)"),
            "the middle day takes every hour: {three}"
        );
    }

    fn window() -> DataWindow {
        DataWindow {
            start_ms: 1_000,
            end_ms: 3_600_001,
        }
    }

    fn m(op: MatchOp, key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op,
            value: value.to_string(),
        }
    }

    /// The label column every `Labels` case below renders against.
    const LABELS: MatcherTarget = MatcherTarget::Labels;

    /// Statement 1's text for `matchers` over [`window`], unscoped: name
    /// matchers when they are `__name__`'s, label matchers otherwise.
    fn ids(matchers: &[LabelMatcher]) -> String {
        let (names, labels): (Vec<LabelMatcher>, Vec<LabelMatcher>) =
            matchers.iter().cloned().partition(|m| m.key == "__name__");
        SeriesWhere::activity(
            &no_tenant(),
            window(),
            Lookup {
                scope: &[],
                name_matchers: &names,
                matchers: &labels,
            },
        )
        .ids_from_where(lookup())
    }

    /// The module-doc boundary inventory, kept honest mechanically
    /// (review round 3: the hand-maintained list was wrong once — it
    /// said three items where six are visible). The production half of
    /// this file must contain exactly these visibility-carrying
    /// declarations, in this order; a new `pub` item, a widened
    /// visibility, or a changed signature fails here until both this pin
    /// and the module-doc inventory are updated.
    ///
    /// # What this establishes, and what it provably cannot
    ///
    /// **It establishes exactly one thing: the declarations written in
    /// this file match the module-doc inventory.** That is worth having —
    /// it is the drift this test was added for, and it caught the
    /// inventory listing three items when six were visible.
    ///
    /// **It does NOT establish that nothing else reaches `tail`, and no
    /// version of it can.** Reviews 5–8 each defeated a stricter textual
    /// form, and the last two did so with code whose text is not in this
    /// file at all:
    ///
    ///  * round 5 — a generic `impl<'a> IntoIterator for &'a SeriesWhere`
    ///    slipped an `impl `-with-a-space filter;
    ///  * round 6 — `#[rustfmt::skip]` on a declaration's own line is a
    ///    rustfmt fixpoint, so the declaration never starts a line;
    ///  * round 7 — a `macro_rules!` defined in a sibling and invoked at
    ///    item position here expanded to a leaking `impl`;
    ///  * round 8 — an indented `leak_method!()` inside the existing
    ///    `impl` block, and, in one word on an existing line,
    ///    `#[derive(Debug, serde::Serialize)]`, which was *executed* to
    ///    print `{"tail":"unix_milli >= 0 AND …"}` from a sibling module.
    ///
    /// The pattern is not that each guard was too loose. It is that the
    /// property wanted — *no declaration reaches `tail` except the listed
    /// ones* — is about expansion and reachability, and a check that reads
    /// this file's characters is downstream of neither. Escalating the
    /// textual form buys one spelling per round and keeps meeting the same
    /// wall, so the escalation stops here rather than at the next round.
    ///
    /// **What actually closes it** is making the field unreachable rather
    /// than merely unlisted, which is issue #328's D1 extraction into
    /// `pulsus-re2` — there the differential lives beside the code and the
    /// `_for_test` seam that motivates all of this goes away. Until then
    /// the compile-error table below is the real guarantee (rustc, not
    /// text), and this test is a drift alarm on the written inventory.
    ///
    /// The checks kept below are the cheap ones that demonstrably catch
    /// drift; they are not claimed to be exhaustive over anything.
    #[test]
    fn the_boundary_inventory_is_pinned() {
        let text = include_str!("series_where.rs");
        let production = &text[..text.find("mod tests {").unwrap()];
        // Item-position shape: top-level lines must be plain items or
        // attributes and carry no `!`, which keeps `macro_rules!`, an
        // item-position invocation, `include!` and `mod` out of the file.
        // Kept because it is cheap and does catch those; NOT relied on —
        // an indented invocation inside an existing `impl`, and a derive
        // added to an existing attribute, both pass it (round 8). See the
        // doc above for why no textual form closes the class.
        const ITEM_STARTS: [&str; 5] = ["use ", "pub ", "pub(", "impl ", "fn "];
        for line in production.lines() {
            if line.is_empty() || line.starts_with(' ') || line.starts_with("//") || line == "}" {
                continue;
            }
            let ok = line.starts_with("#[") || ITEM_STARTS.iter().any(|s| line.starts_with(s));
            assert!(
                ok && !line.contains('!'),
                "unexpected item-position line in this leaf: {line:?}\n\
                 Only plain `use`/`pub`/`impl`/`fn` items and `#[...]` \
                 attributes may appear at top level, and none may carry \
                 `!`. Text-importing forms (`macro_rules!`, a macro \
                 invocation, `include!`, `mod`) would put boundary-crossing \
                 code outside this file, where this test cannot see it."
            );
        }
        assert!(
            !production.contains("rustfmt::skip"),
            "`#[rustfmt::skip]` in the production half defeats this pin's \
             line-prefix matching; it is not permitted in this leaf"
        );
        let declared = |prefix: &'static str| -> Vec<&str> {
            production
                .lines()
                .map(str::trim_start)
                .filter(|line| line.starts_with(prefix))
                .collect()
        };
        assert_eq!(
            declared("pub"),
            [
                "pub(crate) struct PromqlRe2Fallback(());",
                "pub(in crate::metrics) enum MatcherTarget {",
                "pub(in crate::metrics) struct SeriesTables<'a> {",
                "pub(in crate::metrics) series: &'a str,",
                "pub(in crate::metrics) labels: &'a str,",
                "pub(in crate::metrics) label_index: Option<&'a str>,",
                "pub(in crate::metrics) label_values: Option<&'a str>,",
                "pub(in crate::metrics) struct Lookup<'a> {",
                "pub(in crate::metrics) scope: &'a [String],",
                "pub(in crate::metrics) name_matchers: &'a [LabelMatcher],",
                "pub(in crate::metrics) matchers: &'a [LabelMatcher],",
                "pub(in crate::metrics) struct SeriesWhere {",
                "pub(in crate::metrics) fn activity(",
                "pub(in crate::metrics) fn ids_from_where(&self, tables: SeriesTables<'_>) -> String {",
                "pub(in crate::metrics) fn ids(&self, tables: SeriesTables<'_>) -> String {",
                "pub(in crate::metrics) fn with_labels(&self, tables: SeriesTables<'_>) -> String {",
                "pub(in crate::metrics) fn labelled(&self, tables: SeriesTables<'_>) -> BareText {",
                "pub(in crate::metrics) fn label_keys(&self, tables: SeriesTables<'_>) -> String {",
                "pub(in crate::metrics) fn label_values(&self, key: &str, tables: SeriesTables<'_>) -> String {",
                "pub(crate) fn profile_series(t: &Tenant, w: DataWindow, from: &str, ms: &[LabelMatcher]) -> String {",
                "pub(crate) fn profile_series_where(t: &Tenant, w: DataWindow, f: &str, ms: &[Matcher]) -> String {",
                "pub(crate) fn profile_service_terms(ms: &[Matcher]) -> String {",
                "pub fn anchored_re2_literal_for_test(pattern: &str) -> String {",
            ],
            "series_where.rs declarations drifted from this test's list"
        );
        // Round 9: the assertion above compares declarations against a list
        // typed HERE, so editing the module doc alone left it green — the
        // failure message named a comparison it did not make, and the
        // unguarded direction was exactly the round-3 doc drift this test
        // exists for. Read the doc's inventory bullets and compare for real.
        // Both anchors are asserted present. The start anchor already failed
        // closed (a missing section yields an empty list, which cannot equal
        // the array below), but round 10 found the END anchor unverified:
        // renaming it let the scan run to EOF. That could not produce a wrong
        // answer — the names still came back correct and in order — so this
        // is one line closing an asymmetry, not a demonstrated defect.
        const DOC_START: &str = "//! # Boundary inventory";
        const DOC_END: &str = "//! # What rustc enforces";
        // Matched as a LINE PREFIX, not with `contains`: these constants are
        // themselves lines of this file, so `text.contains(DOC_END)` is true
        // of the declaration above and can never fail — a check satisfied by
        // its own definition. The const lines are indented, so a prefix match
        // sees only the real doc headings.
        let anchors = |a: &str| text.lines().filter(|l| l.starts_with(a)).count();
        assert!(
            anchors(DOC_START) == 1 && anchors(DOC_END) == 1,
            "the module doc's inventory section anchors moved; this parse \
             reads between {DOC_START:?} and {DOC_END:?} and cannot bound \
             the section without exactly one of each"
        );
        let doc_names: Vec<&str> = text
            .lines()
            .skip_while(|l| !l.starts_with(DOC_START))
            .take_while(|l| !l.starts_with(DOC_END))
            .filter_map(|l| l.trim_start().strip_prefix("//! * [`"))
            .filter_map(|l| l.split("`]").next())
            .collect();
        assert_eq!(
            doc_names,
            [
                "SeriesWhere",
                "SeriesWhere::activity",
                "SeriesWhere::ids_from_where",
                "SeriesWhere::ids",
                "SeriesWhere::with_labels",
                "SeriesWhere::labelled",
                "SeriesWhere::label_keys",
                "SeriesWhere::label_values",
                "profile_series",
                "profile_series_where",
                "profile_service_terms",
                "SeriesTables",
                "Lookup",
                "MatcherTarget",
                "PromqlRe2Fallback",
                "anchored_re2_literal_for_test",
            ],
            "the module-doc boundary inventory drifted from this test's list"
        );
        let impl_headers: Vec<&str> = production
            .lines()
            .map(str::trim_start)
            .filter(|line| line.starts_with("impl") || line.starts_with("unsafe impl"))
            .collect();
        assert_eq!(
            impl_headers,
            ["impl PromqlRe2Fallback {", "impl SeriesWhere {"],
            "a new impl block can expose private state without declaring `pub`"
        );
    }

    /// What this test establishes, no more: for statement 1 rendered by
    /// [`SeriesWhere::activity`] — each `MatchOp` × each target with one
    /// matcher, at fixed representative values — a `match(` predicate on
    /// the lookup appears iff its compile probe line does, and a regex-free
    /// set renders no probe. It does NOT establish that `activity` is the
    /// only source of a predicate (module doc, "what rustc does not
    /// enforce"). Fixed values rather than a generator: the pairing is
    /// decided by `MatchOp` alone, and the injection tests in `super::sql`
    /// cover hostile values.
    #[test]
    fn a_rendered_regex_and_its_compile_probe_are_inseparable() {
        for key in ["job", "__name__"] {
            for op in [MatchOp::Re, MatchOp::Nre] {
                let rendered = ids(&[m(op, key, "5..")]);
                assert!(rendered.contains("match("), "{op:?}/{key}: {rendered}");
                assert!(
                    rendered.contains("\n  AND 0 * match('', '(?-s)^(?:5..)$') = 0\n"),
                    "{op:?}/{key} rendered a regex with no probe: {rendered}"
                );
            }
            for op in [MatchOp::Eq, MatchOp::Neq] {
                let rendered = ids(&[m(op, key, "api")]);
                assert!(!rendered.contains("match("), "{op:?}/{key}: {rendered}");
            }
        }
        // No matcher: the window alone.
        assert_eq!(
            ids(&[]),
            "FROM metric_series\n\
             WHERE org_id = ''\n\
             \x20 AND day BETWEEN '1970-01-01' AND '1970-01-01'\n\
             \x20 AND bitAnd(hours, multiIf(day = '1970-01-01' AND day = '1970-01-01', 3, \
             day = '1970-01-01', 16777215, day = '1970-01-01', 3, 16777215)) != 0"
        );
    }

    /// Probes are emitted in matcher order, name matchers first (ClickHouse
    /// folds them in order, so the first invalid pattern is the one
    /// reported), and literal-valued matchers contribute none.
    #[test]
    fn probes_follow_matcher_order_and_skip_literal_matchers() {
        let rendered = ids(&[
            m(MatchOp::Re, "status", "5.."),
            m(MatchOp::Eq, "job", "api"),
            m(MatchOp::Nre, "env", "dev"),
            m(MatchOp::Re, "__name__", "up.*"),
        ]);
        let probes: Vec<&str> = rendered
            .lines()
            .filter(|l| l.starts_with("  AND 0 * match('', "))
            .collect();
        assert_eq!(
            probes,
            [
                "  AND 0 * match('', '(?-s)^(?:up.*)$') = 0",
                "  AND 0 * match('', '(?-s)^(?:5..)$') = 0",
                "  AND 0 * match('', '(?-s)^(?:dev)$') = 0",
            ],
            "{rendered}"
        );
    }

    /// The two targets address different columns; `__name__` matchers are
    /// never read out of the JSON blob (`__name__` is not a stored label,
    /// docs/schemas.md §2.1).
    #[test]
    fn the_matcher_target_selects_the_column() {
        let labels = predicate(&m(MatchOp::Re, "job", "api"), LABELS);
        assert_eq!(
            labels,
            "match(JSONExtractString(labels, 'job'), '(?-s)^(?:api)$')"
        );
        let names = predicate(
            &m(MatchOp::Re, "__name__", "up.*"),
            MatcherTarget::MetricNameColumn,
        );
        assert_eq!(names, "match(metric_name, '(?-s)^(?:up.*)$')");
    }

    /// **T14 (issue #635 part 4): the label index route scopes its values
    /// sub-query to the tenant.** A `=~` matcher (a positive branch) and a
    /// `!~` matcher (a negative branch) each resolve their values from
    /// `metric_label_values` with `org_id = 'tenant-q'` ahead of the key.
    #[test]
    fn index_row_scopes_the_values_sub_query() {
        let header = http::HeaderValue::from_static("tenant-q");
        let tenant = Tenant::from_header(Some(&header), false).expect("a tenant");
        let tables = SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: Some("metric_label_index"),
            label_values: Some("metric_label_values"),
        };
        for matchers in [
            vec![m(MatchOp::Re, "status", "5..")],
            vec![
                m(MatchOp::Eq, "job", "api"),
                m(MatchOp::Nre, "status", "5.."),
            ],
        ] {
            let sql = SeriesWhere::activity(
                &tenant,
                window(),
                Lookup {
                    scope: &[],
                    name_matchers: &[],
                    matchers: &matchers,
                },
            )
            .ids_from_where(tables);
            assert!(
                sql.contains("FROM metric_label_values WHERE org_id = 'tenant-q' AND key ="),
                "{matchers:?}:\n{sql}"
            );
        }
    }

    /// The scope's predicates lead the lookup's, and a read with neither
    /// scope nor matcher reads the window alone in statement 2.
    #[test]
    fn the_scope_leads_the_lookup_predicates() {
        let scope = ["metric_name = 'up'".to_string()];
        let labels = [m(MatchOp::Eq, "job", "api")];
        let series_where = SeriesWhere::activity(
            &no_tenant(),
            window(),
            Lookup {
                scope: &scope,
                name_matchers: &[],
                matchers: &labels,
            },
        );
        assert!(
            series_where.ids_from_where(sl()).ends_with(
                "    WHERE org_id = ''\n      AND metric_name = 'up'\n      AND JSONExtractString(labels, 'job') = 'api'\n  )"
            ),
            "{}",
            series_where.ids_from_where(sl())
        );
        let none = SeriesWhere::activity(
            &no_tenant(),
            window(),
            Lookup {
                scope: &[],
                name_matchers: &[],
                matchers: &[],
            },
        );
        assert!(
            none.with_labels(sl()).contains(
                "  FROM l\n  WHERE org_id = ''\n    AND fingerprint IN (\n      SELECT fingerprint\n      FROM s\n"
            ),
            "{}",
            none.with_labels(sl())
        );
    }

    // ------------------------------------------------------- issue #635

    /// **T6-4** (issue #989 step 6.1), series_where.rs's sites S29 and S30
    /// for tenant `t2`: each read's text equals the base's, at its exact
    /// length.
    #[test]
    fn t6_4_series_where_rs_sites_are_exact() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let names = [m(MatchOp::Re, "__name__", "up|down")];
        let labels = [m(MatchOp::Eq, "job", "api"), m(MatchOp::Re, "k", "a.*")];
        let series_where = SeriesWhere::activity(
            &t2,
            evening(),
            Lookup {
                scope: &[],
                name_matchers: &names,
                matchers: &labels,
            },
        );
        check(
            &[
                ("S29 ids", series_where.ids_from_where(lookup())),
                ("S29 labels", series_where.with_labels(lookup())),
                ("S29 keys", series_where.label_keys(lookup())),
                ("S29 values", series_where.label_values("job", lookup())),
                ("S29 index", series_where.ids_from_where(indexed())),
                ("S29 index labels", series_where.with_labels(indexed())),
                ("S30", profile_head(&t2, evening(), "metric_profile_series")),
            ],
            T6_4_SERIES_WHERE,
        );
    }

    /// T6-4: series_where.rs's texts on the base (ddc06311).
    const T6_4_SERIES_WHERE: &[(&str, &str)] = &[
        (
            "S29 ids",
            "FROM metric_series\nWHERE org_id = 't2'\n  AND day BETWEEN '2026-09-07' AND '2026-09-07'\n  AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n  AND 0 * match('', '(?-s)^(?:a.*)$') = 0\n  AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_labels\n    WHERE org_id = 't2'\n      AND match(metric_name, '(?-s)^(?:up|down)$')\n      AND JSONExtractString(labels, 'job') = 'api'\n      AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n  )",
        ),
        (
            "S29 labels",
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND match(metric_name, '(?-s)^(?:up|down)$')\n    AND JSONExtractString(labels, 'job') = 'api'\n    AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n    AND fingerprint IN (\n      SELECT fingerprint\n      FROM metric_series\n      WHERE org_id = 't2'\n        AND day BETWEEN '2026-09-07' AND '2026-09-07'\n        AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n        AND 0 * match('', '(?-s)^(?:a.*)$') = 0\n        AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n        AND fingerprint IN (\n          SELECT fingerprint\n          FROM metric_labels\n          WHERE org_id = 't2'\n            AND match(metric_name, '(?-s)^(?:up|down)$')\n            AND JSONExtractString(labels, 'job') = 'api'\n            AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n        )\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint",
        ),
        (
            "S29 keys",
            "SELECT DISTINCT key\nFROM \nWHERE org_id = 't2'\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_series\n    WHERE org_id = 't2'\n      AND day BETWEEN '2026-09-07' AND '2026-09-07'\n      AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n      AND 0 * match('', '(?-s)^(?:a.*)$') = 0\n      AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n      AND fingerprint IN (\n        SELECT fingerprint\n        FROM metric_labels\n        WHERE org_id = 't2'\n          AND match(metric_name, '(?-s)^(?:up|down)$')\n          AND JSONExtractString(labels, 'job') = 'api'\n          AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n      )\n  )\nORDER BY key",
        ),
        (
            "S29 values",
            "SELECT DISTINCT value\nFROM \nWHERE org_id = 't2'\n  AND key = 'job'\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_series\n    WHERE org_id = 't2'\n      AND day BETWEEN '2026-09-07' AND '2026-09-07'\n      AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n      AND 0 * match('', '(?-s)^(?:a.*)$') = 0\n      AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n      AND fingerprint IN (\n        SELECT fingerprint\n        FROM metric_labels\n        WHERE org_id = 't2'\n          AND match(metric_name, '(?-s)^(?:up|down)$')\n          AND JSONExtractString(labels, 'job') = 'api'\n          AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n      )\n  )\nORDER BY value",
        ),
        (
            "S29 index",
            "FROM metric_series\nWHERE org_id = 't2'\n  AND day BETWEEN '2026-09-07' AND '2026-09-07'\n  AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n  AND 0 * match('', '(?-s)^(?:a.*)$') = 0\n  AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT fingerprint\n    FROM metric_labels\n    WHERE org_id = 't2'\n      AND match(metric_name, '(?-s)^(?:up|down)$')\n      AND JSONExtractString(labels, 'job') = 'api'\n      AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n  )",
        ),
        (
            "S29 index labels",
            "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND match(metric_name, '(?-s)^(?:up|down)$')\n    AND JSONExtractString(labels, 'job') = 'api'\n    AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n    AND fingerprint IN (\n      SELECT fingerprint\n      FROM metric_series\n      WHERE org_id = 't2'\n        AND day BETWEEN '2026-09-07' AND '2026-09-07'\n        AND 0 * match('', '(?-s)^(?:up|down)$') = 0\n        AND 0 * match('', '(?-s)^(?:a.*)$') = 0\n        AND bitAnd(hours, multiIf(day = '2026-09-07' AND day = '2026-09-07', 12582912, day = '2026-09-07', 12582912, day = '2026-09-07', 16777215, 16777215)) != 0\n        AND fingerprint IN (\n          SELECT fingerprint\n          FROM metric_labels\n          WHERE org_id = 't2'\n            AND match(metric_name, '(?-s)^(?:up|down)$')\n            AND JSONExtractString(labels, 'job') = 'api'\n            AND match(JSONExtractString(labels, 'k'), '(?-s)^(?:a.*)$')\n        )\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint",
        ),
        (
            "S30",
            "FROM metric_profile_series\nWHERE org_id = 't2' AND day BETWEEN '2026-09-07' AND '2026-09-07'",
        ),
    ];

    fn lookup() -> SeriesTables<'static> {
        SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: None,
            label_values: None,
        }
    }

    fn sl() -> SeriesTables<'static> {
        SeriesTables {
            series: "s",
            labels: "l",
            label_index: None,
            label_values: None,
        }
    }

    fn indexed() -> SeriesTables<'static> {
        SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: Some("metric_label_index"),
            label_values: Some("metric_label_values"),
        }
    }

    /// The design's §4 window: 2026-10-06, the whole UTC day.
    fn oct6() -> DataWindow {
        DataWindow {
            start_ms: 1_791_244_800_000,
            end_ms: 1_791_331_199_999,
        }
    }

    fn read(scope: &[String], names: &[LabelMatcher], labels: &[LabelMatcher]) -> SeriesWhere {
        SeriesWhere::activity(
            &no_tenant(),
            oct6(),
            Lookup {
                scope,
                name_matchers: names,
                matchers: labels,
            },
        )
    }

    const OCT6: &str = "AND day BETWEEN '2026-10-06' AND '2026-10-06'";
    const MASK: &str = "bitAnd(hours, multiIf(day = '2026-10-06' AND day = '2026-10-06', 16777215, day = '2026-10-06', 16777215, day = '2026-10-06', 16777215, 16777215)) != 0";

    /// U2: statement 1 on the index route, positive matchers only (S1),
    /// and with a negative one (S2) — the design's §4 texts after the
    /// projection line; and both through [`SeriesWhere::ids`], whose set
    /// is one scalar (issue #913).
    #[test]
    fn u2_statement_one_reads_ids_from_the_index() {
        let s1 = read(
            &[],
            &[],
            &[
                m(MatchOp::Eq, "job", "api"),
                m(MatchOp::Re, "status", "5.."),
            ],
        );
        assert_eq!(
            s1.ids_from_where(indexed()),
            format!(
                "FROM metric_series\n\
                 WHERE org_id = ''\n\
                 \x20 {OCT6}\n\
                 \x20 AND 0 * match('', '(?-s)^(?:5..)$') = 0\n\
                 \x20 AND {MASK}\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'job' AND value = 'api'\n\
                 \x20   INTERSECT\n\
                 \x20   SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'status' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = 'status' AND match(value, '(?-s)^(?:5..)$'))\n\
                 \x20 )"
            )
        );
        let s2 = read(
            &[],
            &[],
            &[
                m(MatchOp::Re, "job", "api.*"),
                m(MatchOp::Eq, "zone", "z07"),
                m(MatchOp::Neq, "env", "dev"),
            ],
        );
        assert_eq!(
            s2.ids_from_where(indexed()),
            format!(
                "FROM metric_series\n\
                 WHERE org_id = ''\n\
                 \x20 {OCT6}\n\
                 \x20 AND 0 * match('', '(?-s)^(?:api.*)$') = 0\n\
                 \x20 AND {MASK}\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT fingerprint\n\
                 \x20   FROM (\n\
                 \x20     SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'job' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = 'job' AND match(value, '(?-s)^(?:api.*)$'))\n\
                 \x20     INTERSECT\n\
                 \x20     SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'zone' AND value = 'z07'\n\
                 \x20   )\n\
                 \x20   WHERE fingerprint NOT IN (SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'env' AND value = 'dev')\n\
                 \x20 )"
            )
        );
        // Issue #913: the same two reads as statement 1 whole, the set
        // lines inside one scalar.
        assert_eq!(
            s1.ids(indexed()),
            format!(
                "SELECT fingerprint\n\
                 FROM metric_series\n\
                 WHERE org_id = ''\n\
                 \x20 {OCT6}\n\
                 \x20 AND 0 * match('', '(?-s)^(?:5..)$') = 0\n\
                 \x20 AND {MASK}\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n\
                 \x20     SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'job' AND value = 'api'\n\
                 \x20     INTERSECT\n\
                 \x20     SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'status' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = 'status' AND match(value, '(?-s)^(?:5..)$'))\n\
                 \x20   ))) AS fingerprint\n\
                 \x20 )"
            )
        );
        assert_eq!(
            s2.ids(indexed()),
            format!(
                "SELECT fingerprint\n\
                 FROM metric_series\n\
                 WHERE org_id = ''\n\
                 \x20 {OCT6}\n\
                 \x20 AND 0 * match('', '(?-s)^(?:api.*)$') = 0\n\
                 \x20 AND {MASK}\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n\
                 \x20     SELECT fingerprint\n\
                 \x20     FROM (\n\
                 \x20       SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'job' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = 'job' AND match(value, '(?-s)^(?:api.*)$'))\n\
                 \x20       INTERSECT\n\
                 \x20       SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'zone' AND value = 'z07'\n\
                 \x20     )\n\
                 \x20     WHERE fingerprint NOT IN (SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'env' AND value = 'dev')\n\
                 \x20   ))) AS fingerprint\n\
                 \x20 )"
            )
        );
    }

    /// U3: every row of §3. A positive matcher is the only one (its row is
    /// the `INTERSECT` base); a negative one sits beside `zone="z07"` and
    /// its row is the `NOT IN` set.
    #[test]
    fn u3_every_matcher_renders_its_index_row() {
        let values = |op: &str, r: &str, k: &str| {
            format!(
                "key = '{k}' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = '{k}' AND {op}(value, '(?-s)^(?:{r})$'))"
            )
        };
        let positive = [
            (
                m(MatchOp::Eq, "k", "v"),
                "key = 'k' AND value = 'v'".to_string(),
            ),
            (
                m(MatchOp::Neq, "k", ""),
                "key = 'k' AND value != ''".to_string(),
            ),
            (m(MatchOp::Re, "k", "5.."), values("match", "5..", "k")),
            (
                m(MatchOp::Nre, "k", "prod|"),
                values("NOT match", "prod|", "k"),
            ),
        ];
        for (matcher, row) in positive {
            let got = read(&[], &[], std::slice::from_ref(&matcher)).ids_from_where(indexed());
            let want = format!(
                "\n    SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND {row}\n  )"
            );
            assert!(got.ends_with(&want), "{matcher:?}: {got}");
        }
        let negative = [
            (
                m(MatchOp::Eq, "k", ""),
                "key = 'k' AND value != ''".to_string(),
            ),
            (
                m(MatchOp::Neq, "k", "v"),
                "key = 'k' AND value = 'v'".to_string(),
            ),
            (
                m(MatchOp::Re, "k", "prod|"),
                values("NOT match", "prod|", "k"),
            ),
            (m(MatchOp::Nre, "k", "5.."), values("match", "5..", "k")),
        ];
        for (matcher, row) in negative {
            let got = read(&[], &[], &[m(MatchOp::Eq, "zone", "z07"), matcher.clone()])
                .ids_from_where(indexed());
            let want = format!(
                "\n    FROM (\n      SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'zone' AND value = 'z07'\n    )\n    WHERE fingerprint NOT IN (SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND {row})\n  )"
            );
            assert!(got.ends_with(&want), "{matcher:?}: {got}");
        }
    }

    /// U4: every read the index must not take renders today's lookup
    /// text, byte for byte, with the index tables named.
    #[test]
    fn u4_reads_off_the_index_route_keep_todays_text() {
        let cases: [(Vec<String>, Vec<LabelMatcher>, Vec<LabelMatcher>); 4] = [
            (
                vec!["metric_name = 'up'".to_string()],
                vec![],
                vec![m(MatchOp::Eq, "job", "api")],
            ),
            (
                vec![],
                vec![m(MatchOp::Re, "__name__", "up.*")],
                vec![m(MatchOp::Eq, "job", "api")],
            ),
            (vec![], vec![], vec![m(MatchOp::Eq, "env", "")]),
            (
                vec![],
                vec![],
                vec![
                    m(MatchOp::Eq, "job", "api"),
                    m(MatchOp::Re, "x", r"[\p{Alphabetic}]"),
                ],
            ),
        ];
        for (scope, names, labels) in cases {
            let series_where = read(&scope, &names, &labels);
            assert_eq!(
                series_where.ids_from_where(indexed()),
                series_where.ids_from_where(lookup())
            );
            assert_eq!(
                series_where.with_labels(indexed()),
                series_where.with_labels(lookup())
            );
            assert!(
                !series_where
                    .ids_from_where(indexed())
                    .contains("metric_label_index"),
                "{labels:?}"
            );
        }
        // An index-eligible read with no index table named.
        let series_where = read(&[], &[], &[m(MatchOp::Eq, "job", "api")]);
        let half = SeriesTables {
            label_values: None,
            ..indexed()
        };
        assert!(
            !series_where
                .ids_from_where(half)
                .contains("metric_label_index")
        );
        assert!(
            !series_where
                .ids_from_where(lookup())
                .contains("metric_label_index")
        );
        assert!(
            series_where
                .ids_from_where(lookup())
                .contains("WHERE org_id = ''\n      AND JSONExtractString(labels, 'job') = 'api'")
        );
    }

    /// U5: statement 2 on the index route (S3), and the two label
    /// statements, as the design's §4 prints them.
    #[test]
    fn u5_statement_two_and_the_label_statements() {
        let s3 = read(
            &[],
            &[],
            &[
                m(MatchOp::Eq, "zone", "z07"),
                m(MatchOp::Nre, "status", "2.."),
            ],
        );
        assert_eq!(
            s3.with_labels(indexed()),
            format!(
                "SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\n\
                 FROM (\n\
                 \x20 SELECT fingerprint, metric_name AS name, labels AS label_text\n\
                 \x20 FROM metric_labels\n\
                 \x20 WHERE org_id = ''\n\
                 \x20   AND fingerprint IN (\n\
                 \x20     SELECT fingerprint\n\
                 \x20     FROM metric_series\n\
                 \x20     WHERE org_id = ''\n\
                 \x20       {OCT6}\n\
                 \x20       AND 0 * match('', '(?-s)^(?:2..)$') = 0\n\
                 \x20       AND {MASK}\n\
                 \x20       AND fingerprint IN (\n\
                 \x20         SELECT fingerprint\n\
                 \x20         FROM (\n\
                 \x20           SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'zone' AND value = 'z07'\n\
                 \x20         )\n\
                 \x20         WHERE fingerprint NOT IN (SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'status' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = 'status' AND match(value, '(?-s)^(?:2..)$')))\n\
                 \x20       )\n\
                 \x20   )\n\
                 )\n\
                 GROUP BY fingerprint\n\
                 ORDER BY metric_name, fingerprint"
            )
        );
        assert_eq!(
            read(&[], &[], &[]).label_keys(indexed()),
            format!(
                "SELECT DISTINCT key\n\
                 FROM metric_label_index\n\
                 WHERE org_id = ''\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT fingerprint\n\
                 \x20   FROM metric_series\n\
                 \x20   WHERE org_id = ''\n\
                 \x20     {OCT6}\n\
                 \x20     AND {MASK}\n\
                 \x20 )\n\
                 ORDER BY key"
            )
        );
        let s1 = read(
            &[],
            &[],
            &[
                m(MatchOp::Eq, "job", "api"),
                m(MatchOp::Re, "status", "5.."),
            ],
        );
        assert_eq!(
            s1.label_values("instance", indexed()),
            format!(
                "SELECT DISTINCT value\n\
                 FROM metric_label_index\n\
                 WHERE org_id = ''\n\
                 \x20 AND key = 'instance'\n\
                 \x20 AND fingerprint IN (\n\
                 \x20   SELECT fingerprint\n\
                 \x20   FROM metric_series\n\
                 \x20   WHERE org_id = ''\n\
                 \x20     {OCT6}\n\
                 \x20     AND 0 * match('', '(?-s)^(?:5..)$') = 0\n\
                 \x20     AND {MASK}\n\
                 \x20     AND fingerprint IN (\n\
                 \x20       SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'job' AND value = 'api'\n\
                 \x20       INTERSECT\n\
                 \x20       SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'status' AND value IN (SELECT value FROM metric_label_values WHERE org_id = '' AND key = 'status' AND match(value, '(?-s)^(?:5..)$'))\n\
                 \x20     )\n\
                 \x20 )\n\
                 ORDER BY value"
            )
        );
    }
}
