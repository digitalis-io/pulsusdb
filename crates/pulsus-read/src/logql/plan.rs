//! The pure planner: `Expr → Plan`. Normalizes matchers into the single-pass
//! stage 1 shape (docs/schemas.md §3.2, architect plan amendment §1),
//! decides rollup-vs-raw routing for metric queries, compiles line-filter
//! pushdown, and derives the partition months a range touches. Nothing here
//! talks to ClickHouse — [`plan`] is `Expr + QueryParams + PlanCtx →
//! Result<Plan, ReadError>`, fully deterministic and snapshot-testable.
//!
//! Stage 2 (hydration) and stage 3/metric reads depend on stage 1's
//! *runtime* fingerprint set, so only stage 1's SQL is fully static at plan
//! time; [`Plan`] carries the resolved table names, line filters, and
//! bucket/aggregate expressions [`super::exec::LogQlEngine`] needs to call
//! [`super::sql`]'s stage 2/3/metric builders once fingerprints are known.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;

use pulsus_logql::walk;
use pulsus_logql::{
    BinModifier, BinOp, Expr, Grouping, GroupingKind, LabelFilterExpr, LineFilter, LogExpr,
    LogRange, MatchOp, Matcher, MetricExpr, ParserStage, RangeAggOp, Stage, StreamSelector,
    VariantsExpr, VectorAggOp, VectorMatching,
};

use super::charge::AggCaps;
use super::compare::ComparePlan;
use super::error::{ReadError, TooBroadReason};
use super::params::{
    Direction, PlanCtx, QueryParams, QuerySpec, ValidatedDuration, validate_duration_ns,
};
use super::pipeline::{
    CompiledPipeline, ERROR_LABEL, PRESERVE_ERROR_LABEL, ParentSum, ParserHints, RangeGrouping,
    RangeStepRules,
};
use super::predicate::{CheckedFragment, MonthLiteral};
use super::sql::{self, ScanLowerBound};
use super::window::{ClientWindow, GridWindow};

/// A pure fetch plan for either query shape. See the module docs for why
/// stage 2/3 aren't pre-rendered here. `MetricBinary` (issue M6-10) is
/// the plan for a metric expression containing binary operations or
/// scalar literals — a tree whose leaves are ordinary [`MetricPlan`]s;
/// plain single-aggregation metric queries keep planning to
/// [`Plan::Metric`] byte-identically.
#[derive(Debug, Clone, PartialEq)]
pub enum Plan {
    Streams(StreamsPlan),
    Metric(MetricPlan),
    MetricBinary(MetricNode),
}

/// The static (runtime-fingerprint-independent) part of a stream-selector
/// query plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamsPlan {
    pub stage1_sql: String,
    pub streams_table: String,
    pub samples_table: String,
    pub start_ns: i64,
    pub end_ns: i64,
    pub direction: Direction,
    /// The stage-3 SQL `LIMIT` — a *scan* bound (issue M6-09 plan v3
    /// delta 4). Equal to [`StreamsPlan::result_limit`] unless the
    /// pipeline contains an unpushed dropping stage (a label filter, or a
    /// line filter after `line_format`), in which case it is the
    /// **first-page fetch size** for fetch-until-limit paging (issue #90):
    /// `result_limit × PlanCtx::pipeline_scan_factor` (saturating). It is
    /// no longer a truncation ceiling — when [`StreamsPlan::fetch_until_limit`]
    /// is set the engine keyset-pages this many rows at a time through the
    /// pipeline until the limit fills, the window is exhausted, or the byte
    /// scan budget is spent. The byte scan budget is still the hard
    /// cumulative ceiling and aborts first.
    pub scan_limit: u32,
    /// The true response cap — re-applied in-engine to pipeline
    /// survivors, globally across streams. Responses never over-return.
    pub result_limit: u32,
    /// Fetch-until-limit paging is engaged (issue #90): set iff the
    /// pipeline has an unpushed dropping stage (label filter, or a line
    /// filter after `line_format`). The engine keyset-pages the dropping
    /// path exactly until `result_limit` survivors are collected (no more
    /// under-return), rather than truncating a single oversampled scan.
    /// Non-dropping plans leave this `false` and keep byte-identical
    /// single-`LIMIT` SQL (`scan_limit == result_limit`).
    pub fetch_until_limit: bool,
    /// One pre-rendered predicate fragment per **pushed-down** pipeline
    /// `LineFilter` stage — those positioned before the first
    /// `line_format` stage, which reference the original `body` — ANDed
    /// together by [`super::sql::stage3`]. Line filters after a
    /// `line_format` reference the rewritten line and evaluate in-engine
    /// instead ([`super::pipeline::CompiledPipeline`]).
    pub line_filters: Vec<CheckedFragment>,
    /// The full ordered pipeline, compiled per query by
    /// [`super::exec::LogQlEngine`] into the in-engine evaluator.
    pub pipeline: Vec<Stage>,
    pub probes: Vec<ProbePlan>,
}

/// Which physical table a metric read was routed to. See
/// [`RoutingDecision`] for the accompanying (deterministic, plan-derived)
/// reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteChoice {
    Rollup,
    Raw,
}

/// One vector-aggregation layer: `(op, grouping, parsed topk/bottomk k)`
/// — the parsed-parameter shape [`MetricPlan::vector_aggs`] and
/// [`MetricNode::VectorAgg`] carry (issue M6-10).
pub type VectorAggSpec = (VectorAggOp, Option<Grouping>, Option<f64>);

/// The raw-parameter shape straight off the AST, BORROWED — the walk that
/// produces it must not allocate (issue #221 review round 4: the owned
/// form cloned every grouping and parameter once per variant, before the
/// `variant_spec_bytes` charge could reject). [`parse_vector_agg_params`]
/// stays the sole producer of the OWNED [`VectorAggSpec`].
type RawVectorAggSpec<'a> = (VectorAggOp, Option<&'a Grouping>, Option<&'a str>);

/// The compiled `label_replace(...)` transform (issue #276), carried on
/// [`MetricNode::LabelReplace`] and applied by
/// [`super::post_agg::apply_label_replace`].
///
/// The regex is compiled ONCE, at plan time, with Loki's exact anchoring
/// — `^(?:regex)$`, NO dot-all flag (v3.7.4 `pkg/logql/syntax/ast.go`
/// `mustNewLabelReplaceExpr`; contrast Prometheus `label_replace`'s
/// `^(?s:…)$`) — after the #317 RE2→Rust rewrite
/// ([`pulsus_promql::re2_pattern_to_rust`]) so `\d`/`\w`/`\s` and the
/// class-set constructs keep RE2's meaning in-engine. The pattern never
/// reaches SQL: the transform runs over the already-evaluated result.
#[derive(Debug, Clone)]
pub struct LabelReplaceSpec {
    pub dst: String,
    pub replacement: String,
    pub src: String,
    /// The user's raw pattern — the `PartialEq` witness (`re` is derived
    /// from it deterministically) and the `Display`/explain text.
    pub regex: String,
    re: regex::Regex,
}

impl LabelReplaceSpec {
    /// Compiles the four raw `label_replace` arguments. An uncompilable
    /// regex is the reference's parse-time 400, and — the issue #240
    /// asymmetry, pinned as DELIBERATE — its message reports the
    /// **wrapped** `^(?:…)$` form, because the reference compiles exactly
    /// that string and surfaces the compiler's error verbatim
    /// (live-probed, v3.7.4: `invalid regex in label_replace: error
    /// parsing regexp: missing closing ): `^(?:()$``). Every other LogQL
    /// site reports the USER's pattern via `pipeline::bad_regex` — this
    /// constructor must NOT be "consistency fixed" to match them, and
    /// deliberately does not route through that seam. (The error wording
    /// after the prefix is rust-regex's, not Go's — the ledgered
    /// `template-error-wording-residuals` class.)
    pub fn compile(
        dst: &str,
        replacement: &str,
        src: &str,
        regex: &str,
    ) -> Result<Self, ReadError> {
        // Issue #400 Stage 2: the pre-check takes the UNREWRITTEN
        // argument, and takes it BEFORE the rewrite. `re2_pattern_to_rust`
        // exists to give the Rust crate RE2's reading of a pattern both
        // engines accept; asking it about a pattern RE2 REFUSES would
        // decide the question against a string the user never wrote.
        // (Two of the rewrite's own outputs make the point: it escapes
        // `\u` and gives `[a--b]` RE2's meaning, so the compile below
        // already refuses those two at this one site — but `(?x)a`,
        // `a{1001}` and `[[:foo:]]` pass through it unchanged and would
        // compile.)
        if let Some(construct) = pulsus_re2::re2_rejection_construct(regex) {
            return Err(ReadError::PipelineInvalid {
                reason: format!("invalid regex in label_replace: {construct}: `{regex}`"),
            });
        }
        let translated = pulsus_promql::re2_pattern_to_rust(regex);
        // Issue #291: routed through the shared compile budget. The
        // message prefix and the WRAPPED-form reporting are unchanged —
        // `RegexCompileError::Display` renders the engine error verbatim.
        let re = pulsus_re2::compile_user_regex_anchored(&translated).map_err(|error| {
            ReadError::PipelineInvalid {
                reason: format!("invalid regex in label_replace: {error}"),
            }
        })?;
        Ok(LabelReplaceSpec {
            dst: dst.to_string(),
            replacement: replacement.to_string(),
            src: src.to_string(),
            regex: regex.to_string(),
            re,
        })
    }

    /// The compiled, anchored matcher.
    pub(in crate::logql) fn re(&self) -> &regex::Regex {
        &self.re
    }
}

/// `re` is a deterministic function of `regex`, so field equality over
/// the four strings is full equality.
impl PartialEq for LabelReplaceSpec {
    fn eq(&self, other: &Self) -> bool {
        self.dst == other.dst
            && self.replacement == other.replacement
            && self.src == other.src
            && self.regex == other.regex
    }
}

/// The rollup-vs-raw routing decision for one metric query, computed once
/// in [`metric_plan`] and carried on both [`MetricPlan`] (for [`super::exec`]
/// to act on) and [`super::explain::PlanExplain`] (for #13's
/// `X-Pulsus-Explain` header to name). `reason` is entirely plan-derived —
/// an enum tag plus numeric nanosecond values, never user-controlled
/// data — so it is safe to surface verbatim in a response header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingDecision {
    pub chosen: RouteChoice,
    pub reason: String,
}

/// The static part of a metric query plan. `table`/`bucket_col`/`agg_expr`
/// encode the rollup-vs-raw routing decision (docs/schemas.md §3.2);
/// `rate_window_ns` is `Some` only for `rate`/`bytes_rate` (the divisor
/// [`super::exec`] applies), never for the `*_over_time` count ops.
///
/// **This struct's FIELD SET is pinned by issue #293's frozen
/// `tests/golden/plan_build_differential.txt`**, which `Debug`-prints it in
/// full (178 occurrences), so adding, removing or retyping a field moves
/// those bytes and fails both `tests/characterization_freeze.rs`' digest and
/// the replay in `tests/logql_plan_build_differential.rs`. That oracle
/// exists to freeze planner BEHAVIOUR; freezing the struct shape is a side
/// effect of `Debug`-printing it, and it is wider than #293 intended (noted
/// on #293, not fixed here).
///
/// The constraint is the golden, not the design: `bucket_col`/`agg_expr`
/// would otherwise be one `shape: super::sql::MetricShape` field. Issue #286
/// sealed the equivalent columns on [`super::sql::MetricSource`] instead and
/// reaches them here through [`MetricPlan::source_shape`] — a METHOD, so the
/// `Debug` output does not move.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricPlan {
    pub stage1_sql: String,
    pub streams_table: String,
    pub table: String,
    /// What the metric statement AGGREGATES (issue #507).
    ///
    /// **This replaces the `bucket_col`/`agg_expr` pair**, which held the
    /// two `&'static str`s of a sealed [`sql::MetricShape`] and could not
    /// express an aggregate over a name the query supplies. `Shaped(..)`
    /// carries exactly that pair; the other values carry checked values,
    /// and the text itself is assembled in `sql.rs` and nowhere else.
    ///
    /// Replacing the pair rather than joining it is what keeps
    /// [`MetricPlan::source_shape`] total-by-construction: a reduced plan
    /// answers `None` because it HAS no column pair, instead of carrying a
    /// vestigial one that reads as a fact.
    pub value: sql::MetricValue,
    pub rollup: bool,
    /// The single routing decision `rollup` is derived from
    /// (`rollup == matches!(routing.chosen, RouteChoice::Rollup)`); kept
    /// alongside the plain bool so callers that only need the SQL shape
    /// (`exec.rs`) don't have to match on the enum.
    pub routing: RoutingDecision,
    /// Line-filter pushdown for the raw fallback (the rollup table has no
    /// `body` column — a metric query with a line filter can never be
    /// rollup-served, see [`metric_plan`]).
    pub extra_predicates: Vec<CheckedFragment>,
    /// The scan lower bound (`timestamp_ns > start_ns`, or `>=` when
    /// `scan_lower` is [`ScanLowerBound::Inclusive`]). For a range query
    /// this is widened to `query_start - range` (issue #227) so the first
    /// grid point's sliding window `(start-range, start]` sees its full
    /// lookback; the emit grid still begins at `query_start`.
    pub start_ns: i64,
    /// How `start_ns` compares in SQL — [`ScanLowerBound::Inclusive`]
    /// EXACTLY when the `start - range` widening underflowed i64
    /// ([`widen_scan_start`], issue #227 review round 11): the logical
    /// bound then sits below every representable timestamp, so the
    /// saturated `i64::MIN` in `start_ns` is vacuous, not exclusive — a
    /// sample stored at exactly `i64::MIN` is inside the reference's
    /// window. A legitimately-computed `i64::MIN` bound stays
    /// [`ScanLowerBound::Exclusive`].
    pub scan_lower: ScanLowerBound,
    pub end_ns: i64,
    /// `Some(step)` = [`QuerySpec::Range`]'s Loki sliding-window shape
    /// (issue #227: the `[range]` window `(t-range, t]` re-evaluated at the
    /// start-anchored grid `{start+k·step ≤ end}`); `None` =
    /// [`QuerySpec::Instant`]'s single-window aggregate. Carries the
    /// boundary-validated [`ValidatedDuration`] (issue #227 review round 3).
    pub step_ns: Option<ValidatedDuration>,
    /// The emit grid's lower bound — `query_start` (start-anchored,
    /// issue #227). Distinct from `start_ns`, which is the (range-widened)
    /// scan lower bound. Equals `start_ns` for instant queries.
    pub grid_start_ns: i64,
    /// The `[range]` selector width in nanoseconds — the sliding window's
    /// span and (for `rate`/`bytes_rate`) the per-second divisor.
    ///
    /// **Validated** at the planner boundary into `1 ..= MAX_DURATION_NS`
    /// ([`validate_duration_ns`]) and carried as the unforgeable
    /// [`ValidatedDuration`] (issue #227 review round 3), so the evaluator
    /// can neither narrow nor be handed unvalidated client input.
    pub range_ns: ValidatedDuration,
    /// `offset <duration>` in SIGNED nanoseconds, `0` when absent (issue
    /// #343). Every time bound above is ALREADY shifted by it — this
    /// field is what the emitted point timestamps add back so a matrix
    /// comes out on the CALLER's grid, exactly as Loki v3.7.4's
    /// `batchRangeVectorIterator` reports `current + offset` after
    /// starting at `start - offset`.
    ///
    /// Signed because the reference accepts a negative offset and shifts
    /// the window forward; an instant result carries no timestamp, so
    /// only the range/matrix shape ever reads it back.
    pub offset_ns: i64,
    /// The shifted evaluation domain left the representable timestamp axis
    /// (issue #343), so the query answers empty.
    ///
    /// # NEITHER MECHANISM MAY BE DELETED ON THE GROUNDS THAT THE OTHER COVERS IT
    ///
    /// Two mechanisms carry this, and each looks redundant given the other.
    /// Deleting either reintroduces the bug while reading as tidying, so the
    /// division of labour is written down here once:
    ///
    /// * **The DEGENERATE WINDOW is what makes the answer correct.** When
    ///   [`shift_by_offset`] returns `None` the planner substitutes
    ///   `grid_start_ns = 0`, `end_ns = -1` ([`EMPTY_DOMAIN_GRID_START_NS`] /
    ///   [`EMPTY_DOMAIN_END_NS`]), and `end < grid_start` makes every path
    ///   downstream produce nothing — the SQL predicate, the emit grid, the
    ///   fence, the partition list. It holds on EVERY path, which is why the
    ///   same substitution is repeated per variant in [`build_variants_node`]:
    ///   a variant's shift is its own, so a whole-plan flag could not express
    ///   one variant leaving the axis while its siblings stay on it.
    /// * **This FLAG is defence in depth plus one saved round trip, and is
    ///   deliberately NOT the correctness mechanism.** [`super::exec`] returns
    ///   empty on it before `resolve_fingerprints`, so an off-axis query costs
    ///   zero ClickHouse round trips instead of one.
    /// * **Why the defence in depth stays rather than being trimmed:** the
    ///   instant path re-filters nothing. [`super::window::ClientWindow::Instant`]
    ///   carries no residual `[range]` because the scan already bounded the
    ///   rows, so a row that reached the engine WOULD be returned regardless of
    ///   the window. MEASURED, not reasoned: an in-engine instant fixture over
    ///   the degenerate window returned `1` (issue #343, AC 6's
    ///   `r2_instant_…`, which is pinned at the plan for exactly this reason).
    /// * **The evidence they are not interchangeable** is issue #343's AC 8
    ///   finding: forcing this flag `false` leaves the WIRE unchanged — the
    ///   degenerate window still renders `'1970-01-01'`, stage 1 resolves zero
    ///   fingerprints, the pre-existing empty-fingerprint return fires, and the
    ///   explain payload is byte-identical. The flag therefore has no
    ///   distinguishing wire observable; it is asserted DIRECTLY by
    ///   `sql_snapshots.rs::an_offset_past_the_timestamp_axis_renders_the_degenerate_empty_window`,
    ///   this module's own
    ///   `tests::offset_off_the_timestamp_axis_plans_the_degenerate_empty_window`
    ///   and `logql_metric_agg_golden.rs::r2_instant_a_beyond_rail_instant_window_reaches_stored_data`.
    ///   Conversely the saturating mutant reddens the wire test and those three
    ///   alike. Two mechanisms, two different jobs, two different gates.
    pub empty_domain: bool,
    pub rate_window_ns: Option<u64>,
    pub op: RangeAggOp,
    /// Outer-to-inner vector-aggregation chain (`sum by (...) (avg(...))`
    /// nests outer-first); finished in Rust over the per-fingerprint series
    /// (docs/schemas.md §3.2: "the engine ... finishes the `sum by`").
    /// The third element is the parsed `topk`/`bottomk` `k` (issue
    /// M6-10), `None` for every other aggregation.
    pub vector_aggs: Vec<VectorAggSpec>,
    /// `Some` = client-aggregated (issue M6-10): raw-scan + in-engine
    /// pipeline/unwrap/reduce over `metric_raw_samples` (no `LIMIT` —
    /// complete-or-error). `None` = the existing SQL-aggregated
    /// (rollup-or-raw) path, byte-identical to pre-M6-10 plans.
    pub client: Option<ClientAgg>,
    pub probes: Vec<ProbePlan>,
    /// The structured-metadata label filters this plan compiled into its
    /// statement, and the client stage it would have carried if it had
    /// not (issue #544). `None` when no metadata filter lowered, which is
    /// every plan that existed before this issue.
    ///
    /// **Boxed.** `MetricPlan` is the largest `Plan` variant, and an
    /// inline `MetadataLowering` widens every `Plan`-sized move past
    /// `clippy::large_enum_variant`'s threshold for a field that is
    /// `None` on almost every plan. The box is allocated once per query
    /// at plan time; `Debug` prints `None` either way, so the frozen
    /// planner record is unmoved by the indirection.
    pub metadata_lowering: Option<Box<MetadataLowering>>,
}

impl MetricPlan {
    /// The sealed column shape for [`super::sql::MetricSource`] (issue
    /// #286). A METHOD, not a field: this struct's `Debug` — and issue
    /// #293's frozen `tests/golden/plan_build_differential.txt` — must not
    /// move (see the type's own doc).
    ///
    /// `Some` for every plan whose statement is one of the four sealed
    /// column pairs, `None` for a reduced one — which has no pair at all,
    /// rather than a pair that happens not to render. Since issue #507 this
    /// is a read of [`MetricPlan::value`], so it cannot disagree with what
    /// the statement builders take.
    pub fn source_shape(&self) -> Option<sql::MetricShape> {
        match &self.value {
            sql::MetricValue::Shaped(shape) => Some(*shape),
            sql::MetricValue::Staged(staged) => Some(staged.shape),
            sql::MetricValue::Reduced(_) => None,
        }
    }

    /// Whether the plan answers an instant query (issue #624, part 5): an
    /// instant plan, or an instant query lowered at its one grid point.
    pub fn answers_instant(&self) -> bool {
        self.step_ns.is_none() || self.value.instant()
    }
}

/// The client-aggregated execution spec (issue M6-10): what
/// [`super::exec`] runs per surviving line after the full-window raw
/// scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientAgg {
    /// The full ordered pipeline (compiled once in exec via
    /// [`super::pipeline::CompiledPipeline`]); the line-filter prefix
    /// before the first `line_format` is ALSO pushed down as
    /// `extra_predicates` (plan v2 D3 — the pushdown-order invariant
    /// lives in [`compile_line_filters`]).
    pub pipeline: Vec<Stage>,
    /// Per-surviving-line sample value source.
    pub value: ClientValue,
    /// The over-time reducer.
    pub range_op: RangeAggOp,
    /// The `quantile_over_time` q, parsed from the AST's raw parameter.
    pub param: Option<f64>,
    /// `absent_over_time` only: the selector's `Eq`-matcher labels — the
    /// synthetic-absence series labels (oracle-probed; plan v2 D2).
    pub absent_labels: Vec<(String, String)>,
    /// The range aggregation's OWN `by`/`without` clause (issue #344),
    /// normalized at plan time. Applied per row by the compiled pipeline
    /// ([`super::pipeline::RangeGrouping`]), which is where the reference
    /// applies it too — so the merge is over the group's RAW SAMPLES and
    /// the existing fan-out machinery (which already merges streams by
    /// final label set) needs no second grouping layer.
    ///
    /// **Boxed**, so the clause costs one pointer in `ClientAgg` rather
    /// than 32 bytes. Almost every plan carries `None` here, and
    /// `MetricPlan` is the largest `Plan` variant — inlining the clause
    /// widened `Plan` past `clippy::large_enum_variant`'s threshold,
    /// making every `Plan`-sized move pay for a field that is absent in
    /// the common case. The `Box` is allocated once per query at plan
    /// time and read as `Option<&RangeGrouping>` on the row path.
    pub grouping: Option<Box<RangeGrouping>>,
}

/// Declares [`ClientValue`] and its COMPLETE variant list from one
/// source — the `bin_ops!`/`vector_agg_ops!` precedent in
/// `pulsus-logql`'s `ast.rs`, adopted here by issue #241 for the same
/// reason: a hand-maintained `ALL` slice beside a hand-written enum is
/// two sources, and a census that enumerates the value space through the
/// slice would silently cover less than the enum has.
macro_rules! client_values {
    ($($(#[$meta:meta])* $variant:ident,)+) => {
        /// Where a client-aggregated sample's value comes from. `Unwrap`
        /// carries no fields (plan v2 D1): the label/conversion live in
        /// the compiled unwrap stage inside the pipeline; this is just the
        /// marker telling exec to read the pipeline's extracted value.
        ///
        /// **Derived, never free** (`metric_plan`'s ladder): `has_unwrap`
        /// ⇒ `Unwrap`; else `bytes_rate`/`bytes_over_time` ⇒ `Bytes`; else
        /// `Count`. Query text carries the op and the presence of
        /// `unwrap` and nothing else, so `Count` versus `Bytes` is
        /// unrepresentable in the text a client sends.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum ClientValue { $($(#[$meta])* $variant),+ }

        impl ClientValue {
            /// Every variant, in declaration order — emitted by the same
            /// invocation that declares them, so no enumeration driven by
            /// this slice can miss a value the enum has.
            pub const ALL: &'static [ClientValue] = &[$(ClientValue::$variant),+];
        }
    };
}

client_values! {
    Count,
    Bytes,
    Unwrap,
}

/// One node of a binary-operation metric plan (issue M6-10): leaves are
/// ordinary [`MetricPlan`]s (each planned exactly as if it were the
/// whole query), scalars come from literal operands, and `VectorAgg`
/// covers a vector aggregation over a *binary* operand (`sum(a + b)`) —
/// a thin post-combination layer reusing the same reducer code as
/// [`MetricPlan::vector_aggs`].
/// **Issue #272 — no `#[derive]`.** `Binary::lhs`, `Binary::rhs` and
/// `VectorAgg::inner` are SCC-internal child slots spelled
/// [`walk::Child`], which implements no derivable trait, so a
/// `#[derive]` here is a compile error (C3). `Debug`, `Clone`,
/// `PartialEq` and `Drop` are hand-written below and iterative;
/// `Leaf`/`Variants`' boxed `MetricPlan` leaves the cycle and is
/// untouched.
pub enum MetricNode {
    Leaf(Box<MetricPlan>),
    Scalar(f64),
    /// `vector(<scalar>)` (issue #221): a constant promoted to a vector
    /// result (`{} => value`). Carries the resolved evaluation `window` so
    /// exec materializes an instant single-sample vector or a range
    /// constant `{}` matrix (reusing the shared bucket grid + cap).
    VectorLit {
        value: f64,
        window: GridWindow,
    },
    Binary {
        op: BinOp,
        /// The `bool` comparison modifier (0/1 instead of filtering).
        return_bool: bool,
        /// The `on`/`ignoring`/`group_left`/`group_right` vector-matching
        /// clause (issue #91); `None` = default full-label one-to-one
        /// matching (the pre-#91 behavior, byte-identical).
        matching: Option<VectorMatching>,
        lhs: walk::Child<MetricNode>,
        rhs: walk::Child<MetricNode>,
    },
    VectorAgg {
        aggs: Vec<VectorAggSpec>,
        inner: walk::Child<MetricNode>,
    },
    /// `variants(...) of (...)` (issue #221): ONE scan feeding N
    /// reducers. `scan` is planned from the COMMON log range alone
    /// (truncated at its first `unwrap` — dead syntax in the reference),
    /// so the SQL/index path is byte-identical to the equivalent
    /// single-extractor query and independent of N.
    Variants {
        scan: Box<MetricPlan>,
        variants: Vec<VariantSpec>,
        /// The plan-time fan-out charge (`Σ variant_spec_bytes` plus the
        /// spec vector's own buffer), carried so
        /// [`super::variants::VariantArena::build`] CONTINUES the same
        /// counter — one budget for plan-time + exec-time state, never
        /// two.
        spec_bytes: u64,
    },
    /// `label_replace(...)` (issue #276): a pure label transform over the
    /// inner node's evaluated result — no scan of its own, SQL/pushdown
    /// untouched.
    LabelReplace {
        spec: LabelReplaceSpec,
        inner: walk::Child<MetricNode>,
    },
    /// `compare(…)`: a leaf with a read of its own.
    Compare(Box<ComparePlan>),
}

impl MetricNode {
    /// Every [`MetricPlan`] leaf in the tree, left-to-right — the
    /// stage-1 resolution surface (`series`/explain walk these).
    pub fn leaves(&self) -> Vec<&MetricPlan> {
        let mut out = Vec::new();
        self.collect_leaves(&mut out);
        out
    }

    /// Issue #272: a driver consumer. Pre-order left-to-right visits the
    /// same nodes in the same order the recursion did, so the leaf
    /// sequence is unchanged.
    fn collect_leaves<'a>(&'a self, out: &mut Vec<&'a MetricPlan>) {
        walk::preorder::<MetricNodeScc>(self, |node| match node {
            MetricNode::Leaf(mp) => out.push(mp),
            MetricNode::Scalar(_) => {}
            // A `vector(n)` literal is series-producing but reads no DB
            // leaf (mirrors `Scalar` for leaf collection — see
            // `produces_series`).
            MetricNode::VectorLit { .. } => {}
            MetricNode::Binary { .. } => {}
            MetricNode::VectorAgg { .. } => {}
            MetricNode::Variants { scan, .. } => out.push(scan),
            // A pure label transform: its leaves are its inner's, which
            // the walk reaches through the child slot.
            MetricNode::LabelReplace { .. } => {}
            // It resolves its streams inside its own statement.
            MetricNode::Compare(_) => {}
        });
    }

    /// Whether the tree produces a series result (vector/matrix) rather
    /// than a pure scalar. True for any [`MetricNode::Leaf`] (a DB-read
    /// range aggregation) or any [`MetricNode::VectorLit`] (`vector(n)`,
    /// which yields `{} => n`); false for a pure-literal tree (`5`,
    /// `5+3`). Drives `binary_result_type`'s scalar-vs-vector/matrix
    /// classification (issue #221).
    ///
    /// Issue #272: a driver consumer with an early break, so the
    /// short-circuit the `||` gave is preserved — the walk stops at the
    /// first series-producing node.
    pub fn produces_series(&self) -> bool {
        walk::find_preorder::<MetricNodeScc, ()>(self, |node| match node {
            MetricNode::Leaf(_)
            | MetricNode::VectorLit { .. }
            | MetricNode::Variants { .. }
            | MetricNode::Compare(_) => ControlFlow::Break(()),
            MetricNode::Scalar(_) => ControlFlow::Continue(walk::Step::Descend),
            MetricNode::Binary { .. }
            | MetricNode::VectorAgg { .. }
            | MetricNode::LabelReplace { .. } => ControlFlow::Continue(walk::Step::Descend),
        })
        .is_some()
    }
}

// ---------------------------------------------------------------------
// SCC-3: `MetricNode` (issue #272)
// ---------------------------------------------------------------------

/// The zero-sized tag naming SCC-3 in [`walk::Scc`]'s type position.
/// SCC-3 is homogeneous — every SCC-internal child of a `MetricNode` is a
/// `MetricNode` — so its kinds are the trivial ones.
#[derive(Debug, Clone, Copy)]
pub struct MetricNodeScc;

/// A same-kind, non-allocating `MetricNode` the planner can never
/// produce, written over a stolen child so the emptied parent's own drop
/// is free.
#[inline]
fn mn_placeholder() -> MetricNode {
    MetricNode::Scalar(f64::NAN)
}

impl walk::Scc for MetricNodeScc {
    type Ref<'a> = walk::Ref<'a, MetricNode>;
    type Node<'a> = &'a MetricNode;
    type Slot<'a> = walk::Slot<'a, MetricNode>;
    type SlotNode<'a> = &'a mut MetricNode;
    type Val = MetricNode;

    #[inline]
    fn wrap<'a>(node: &'a MetricNode) -> walk::Ref<'a, MetricNode>
    where
        Self: 'a,
    {
        walk::Ref::new(node)
    }

    #[inline]
    fn open<'a>(node_ref: walk::Ref<'a, MetricNode>, walker: &walk::Walk) -> &'a MetricNode
    where
        Self: 'a,
    {
        node_ref.open(walker)
    }

    #[inline]
    fn open_slot<'a>(slot: walk::Slot<'a, MetricNode>, walker: &walk::Walk) -> &'a mut MetricNode
    where
        Self: 'a,
    {
        slot.open(walker)
    }

    #[inline]
    fn slot_node_ref<'x>(slot: &'x &mut MetricNode) -> &'x MetricNode
    where
        Self: 'x,
    {
        slot
    }

    #[inline]
    fn child<'a>(node: &'a MetricNode, i: usize) -> Option<walk::Ref<'a, MetricNode>>
    where
        Self: 'a,
    {
        match node {
            MetricNode::Leaf(_)
            | MetricNode::Scalar(_)
            | MetricNode::VectorLit { .. }
            | MetricNode::Variants { .. }
            | MetricNode::Compare(_) => None,
            MetricNode::Binary { lhs, rhs, .. } => match i {
                0 => Some(lhs.peek()),
                1 => Some(rhs.peek()),
                _ => None,
            },
            MetricNode::VectorAgg { inner, .. } => match i {
                0 => Some(inner.peek()),
                _ => None,
            },
            MetricNode::LabelReplace { inner, .. } => match i {
                0 => Some(inner.peek()),
                _ => None,
            },
        }
    }

    fn shallow_eq(left: &MetricNode, right: &MetricNode) -> bool {
        match (left, right) {
            (MetricNode::Leaf(a), MetricNode::Leaf(b)) => a == b,
            (MetricNode::Scalar(a), MetricNode::Scalar(b)) => a == b,
            (
                MetricNode::VectorLit {
                    value: av,
                    window: aw,
                },
                MetricNode::VectorLit {
                    value: bv,
                    window: bw,
                },
            ) => av == bv && aw == bw,
            (
                MetricNode::Binary {
                    op: ao,
                    return_bool: ab,
                    matching: am,
                    ..
                },
                MetricNode::Binary {
                    op: bo,
                    return_bool: bb,
                    matching: bm,
                    ..
                },
            ) => ao == bo && ab == bb && am == bm,
            (MetricNode::VectorAgg { aggs: a, .. }, MetricNode::VectorAgg { aggs: b, .. }) => {
                a == b
            }
            (
                MetricNode::Variants {
                    scan: asc,
                    variants: av,
                    spec_bytes: ab,
                },
                MetricNode::Variants {
                    scan: bsc,
                    variants: bv,
                    spec_bytes: bb,
                },
            ) => asc == bsc && av == bv && ab == bb,
            (
                MetricNode::LabelReplace { spec: a, .. },
                MetricNode::LabelReplace { spec: b, .. },
            ) => a == b,
            (MetricNode::Compare(left), MetricNode::Compare(right)) => left == right,
            (MetricNode::Leaf(_), _)
            | (MetricNode::Scalar(_), _)
            | (MetricNode::VectorLit { .. }, _)
            | (MetricNode::Binary { .. }, _)
            | (MetricNode::VectorAgg { .. }, _)
            | (MetricNode::Variants { .. }, _)
            | (MetricNode::LabelReplace { .. }, _)
            | (MetricNode::Compare(_), _) => false,
        }
    }

    fn rebuild(node: &MetricNode, kids: &mut Vec<MetricNode>) -> MetricNode {
        match node {
            MetricNode::Leaf(mp) => MetricNode::Leaf(mp.clone()),
            MetricNode::Scalar(v) => MetricNode::Scalar(*v),
            MetricNode::VectorLit { value, window } => MetricNode::VectorLit {
                value: *value,
                window: *window,
            },
            MetricNode::Binary {
                op,
                return_bool,
                matching,
                ..
            } => {
                // The tail of `kids` is [.., lhs, rhs].
                let rhs = drain_node(kids);
                let lhs = drain_node(kids);
                MetricNode::Binary {
                    op: *op,
                    return_bool: *return_bool,
                    matching: matching.clone(),
                    lhs: walk::Child::new(lhs),
                    rhs: walk::Child::new(rhs),
                }
            }
            MetricNode::VectorAgg { aggs, .. } => MetricNode::VectorAgg {
                aggs: aggs.clone(),
                inner: walk::Child::new(drain_node(kids)),
            },
            MetricNode::Variants {
                scan,
                variants,
                spec_bytes,
            } => MetricNode::Variants {
                scan: scan.clone(),
                variants: variants.clone(),
                spec_bytes: *spec_bytes,
            },
            MetricNode::LabelReplace { spec, .. } => MetricNode::LabelReplace {
                spec: spec.clone(),
                inner: walk::Child::new(drain_node(kids)),
            },
            MetricNode::Compare(plan) => MetricNode::Compare(plan.clone()),
        }
    }

    fn take_own_fields(slot: &mut &mut MetricNode) {
        match &mut **slot {
            MetricNode::Leaf(_)
            | MetricNode::Scalar(_)
            | MetricNode::VectorLit { .. }
            | MetricNode::Variants { .. }
            | MetricNode::Compare(_) => {}
            MetricNode::Binary { matching, .. } => {
                *matching = None;
            }
            MetricNode::VectorAgg { aggs, .. } => {
                aggs.clear();
                aggs.shrink_to_fit();
            }
            // The spec's own fields drop shallowly with the emptied node
            // (the `Leaf`/`Variants` precedent) — nothing to take.
            MetricNode::LabelReplace { .. } => {}
        }
    }

    fn steal_children(slot: &mut &mut MetricNode, out: &mut walk::ChunkStack<MetricNode>) {
        match &mut **slot {
            MetricNode::Leaf(_)
            | MetricNode::Scalar(_)
            | MetricNode::VectorLit { .. }
            | MetricNode::Variants { .. }
            | MetricNode::Compare(_) => {}
            MetricNode::Binary { lhs, rhs, .. } => {
                // Right-to-left, so LIFO pop order is left-to-right.
                out.push(rhs.replace(mn_placeholder()));
                out.push(lhs.replace(mn_placeholder()));
            }
            MetricNode::VectorAgg { inner, .. } => {
                out.push(inner.replace(mn_placeholder()));
            }
            MetricNode::LabelReplace { inner, .. } => {
                out.push(inner.replace(mn_placeholder()));
            }
        }
    }

    #[inline]
    fn val_ref(value: &MetricNode) -> walk::Ref<'_, MetricNode> {
        walk::Ref::new(value)
    }

    #[inline]
    fn val_slot(value: &mut MetricNode) -> walk::Slot<'_, MetricNode> {
        walk::Slot::new(value)
    }
}

/// Drains one child value off the tail of a rebuild value stack.
#[inline]
fn drain_node(kids: &mut Vec<MetricNode>) -> MetricNode {
    match kids.pop() {
        Some(v) => v,
        // Unreachable by construction: post-order leaves exactly
        // `arity(n)` child values on the tail. Clone path, never a `Drop`
        // path, so a release panic is correct.
        None => unreachable!("expected a `MetricNode` child value on the rebuild stack"),
    }
}

/// The tree in post-order (children before parents, left to right) plus
/// the exact high-water mark a post-order value stack reaches over it —
/// which is what `run_metric_node` reserves, once, before evaluating.
/// Post-order (children before parents, left to right) plus the exact
/// high-water mark a post-order value stack reaches over it, with
/// **every allocating step charged before it happens** — the work stack's next chunk and the node
/// vector's next reallocation alike. Leg B's entry point: a refusal
/// stops the walk before the allocation it refused, rather than after
/// (issue #272 memory L1).
pub(crate) fn metric_node_postorder_charged<'a>(
    root: &'a MetricNode,
    budget: &mut super::walkbound::WalkBudget,
) -> Result<(Vec<&'a MetricNode>, usize), ReadError> {
    let mut nodes = Vec::new();
    walk::try_postorder_into::<MetricNodeScc, ReadError>(root, &mut nodes, |bytes| {
        budget.charge(bytes)
    })?;
    Ok(postorder_peak(nodes))
}

/// The exact high-water mark a post-order value stack reaches over
/// `nodes` — what `run_metric_node` reserves, once, before evaluating.
pub(crate) fn postorder_peak(nodes: Vec<&MetricNode>) -> (Vec<&MetricNode>, usize) {
    let mut live = 0usize;
    let mut peak = 0usize;
    for node in &nodes {
        let arity = walk::arity::<MetricNodeScc>(node);
        live -= arity;
        live += 1;
        peak = peak.max(live);
    }
    (nodes, peak)
}

impl Drop for MetricNode {
    fn drop(&mut self) {
        #[cfg(test)]
        drop_order::note_visited(self);
        walk::dismantle::<MetricNodeScc>(walk::Slot::new(self));
    }
}

impl Clone for MetricNode {
    fn clone(&self) -> Self {
        walk::clone_iter::<MetricNodeScc>(self)
    }
}

impl PartialEq for MetricNode {
    fn eq(&self, other: &Self) -> bool {
        walk::eq_iter::<MetricNodeScc>(self, other)
    }
}

/// Step indices for `MetricNode`'s `Debug` step machine.
mod mn_dbg_step {
    pub(super) const ENTER: u32 = 0;
    pub(super) const AFTER_FIRST: u32 = 1;
    pub(super) const AFTER_SECOND: u32 = 2;
}

impl fmt::Debug for MetricNode {
    /// Byte-equivalent to the deleted `#[derive(Debug)]` in both modes.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let alt = f.alternate();
        walk::emit::<MetricNodeScc, fmt::Error>(self, |node, step, level| match node {
            MetricNode::Leaf(mp) => {
                walk::dbg_open_tuple(f, "Leaf", alt, level)?;
                walk::dbg_own(f, mp, alt, level + 1)?;
                walk::dbg_close_tuple(f, alt, level)?;
                Ok(walk::Emit::Done)
            }
            MetricNode::Compare(plan) => {
                walk::dbg_open_tuple(f, "Compare", alt, level)?;
                walk::dbg_own(f, plan, alt, level + 1)?;
                walk::dbg_close_tuple(f, alt, level)?;
                Ok(walk::Emit::Done)
            }
            MetricNode::Scalar(v) => {
                walk::dbg_open_tuple(f, "Scalar", alt, level)?;
                walk::dbg_own(f, v, alt, level + 1)?;
                walk::dbg_close_tuple(f, alt, level)?;
                Ok(walk::Emit::Done)
            }
            MetricNode::VectorLit { value, window } => {
                walk::dbg_open_struct(f, "VectorLit", alt, level)?;
                f.write_str("value: ")?;
                walk::dbg_own(f, value, alt, level + 1)?;
                walk::dbg_sep(f, alt, level)?;
                f.write_str("window: ")?;
                walk::dbg_own(f, window, alt, level + 1)?;
                walk::dbg_close_struct(f, alt, level)?;
                Ok(walk::Emit::Done)
            }
            MetricNode::Variants {
                scan,
                variants,
                spec_bytes,
            } => {
                walk::dbg_open_struct(f, "Variants", alt, level)?;
                f.write_str("scan: ")?;
                walk::dbg_own(f, scan, alt, level + 1)?;
                walk::dbg_sep(f, alt, level)?;
                f.write_str("variants: ")?;
                walk::dbg_own(f, variants, alt, level + 1)?;
                walk::dbg_sep(f, alt, level)?;
                f.write_str("spec_bytes: ")?;
                walk::dbg_own(f, spec_bytes, alt, level + 1)?;
                walk::dbg_close_struct(f, alt, level)?;
                Ok(walk::Emit::Done)
            }
            MetricNode::VectorAgg { aggs, inner } => {
                if step == mn_dbg_step::ENTER {
                    walk::dbg_open_struct(f, "VectorAgg", alt, level)?;
                    f.write_str("aggs: ")?;
                    walk::dbg_own(f, aggs, alt, level + 1)?;
                    walk::dbg_sep(f, alt, level)?;
                    f.write_str("inner: ")?;
                    Ok(walk::Emit::Descend {
                        next_step: mn_dbg_step::AFTER_FIRST,
                        child: inner.peek(),
                        child_step: mn_dbg_step::ENTER,
                        child_level: level + 1,
                    })
                } else {
                    walk::dbg_close_struct(f, alt, level)?;
                    Ok(walk::Emit::Done)
                }
            }
            MetricNode::LabelReplace { spec, inner } => {
                if step == mn_dbg_step::ENTER {
                    walk::dbg_open_struct(f, "LabelReplace", alt, level)?;
                    f.write_str("spec: ")?;
                    walk::dbg_own(f, spec, alt, level + 1)?;
                    walk::dbg_sep(f, alt, level)?;
                    f.write_str("inner: ")?;
                    Ok(walk::Emit::Descend {
                        next_step: mn_dbg_step::AFTER_FIRST,
                        child: inner.peek(),
                        child_step: mn_dbg_step::ENTER,
                        child_level: level + 1,
                    })
                } else {
                    walk::dbg_close_struct(f, alt, level)?;
                    Ok(walk::Emit::Done)
                }
            }
            MetricNode::Binary {
                op,
                return_bool,
                matching,
                lhs,
                rhs,
            } => match step {
                mn_dbg_step::ENTER => {
                    walk::dbg_open_struct(f, "Binary", alt, level)?;
                    f.write_str("op: ")?;
                    walk::dbg_own(f, op, alt, level + 1)?;
                    walk::dbg_sep(f, alt, level)?;
                    f.write_str("return_bool: ")?;
                    walk::dbg_own(f, return_bool, alt, level + 1)?;
                    walk::dbg_sep(f, alt, level)?;
                    f.write_str("matching: ")?;
                    walk::dbg_own(f, matching, alt, level + 1)?;
                    walk::dbg_sep(f, alt, level)?;
                    f.write_str("lhs: ")?;
                    Ok(walk::Emit::Descend {
                        next_step: mn_dbg_step::AFTER_FIRST,
                        child: lhs.peek(),
                        child_step: mn_dbg_step::ENTER,
                        child_level: level + 1,
                    })
                }
                mn_dbg_step::AFTER_FIRST => {
                    walk::dbg_sep(f, alt, level)?;
                    f.write_str("rhs: ")?;
                    Ok(walk::Emit::Descend {
                        next_step: mn_dbg_step::AFTER_SECOND,
                        child: rhs.peek(),
                        child_step: mn_dbg_step::ENTER,
                        child_level: level + 1,
                    })
                }
                _ => {
                    walk::dbg_close_struct(f, alt, level)?;
                    Ok(walk::Emit::Done)
                }
            },
        })
    }
}

/// A selectivity `count()` probe over one matcher key's index prefix.
///
/// **Probe SQL is generated and surfaced in `PlanExplain`; probe
/// *execution* (matcher reordering / pre-flight estimate) is deferred**
/// (code-review fix-plan amendment §2, de-scoped rather than implemented).
/// Rationale: with the stage-1 scan itself now budget-capped
/// (`LogQlEngine::resolve_fingerprints`, `budget_settings()` +
/// `map_read_error`), the byte budget on the *actual* index scan already
/// provides the "abort past budget" guarantee docs/schemas.md §3.2
/// attributes to probes. The single grouped scan performs the whole
/// positive/negative intersection in one `GROUP BY ... HAVING` pass
/// (architect plan amendment §1), so OR-branch/matcher ordering inside that
/// one scan is cosmetic — it has no correctness or index-prefix dependency
/// the way, say, a sequential multi-pass plan would. Executing probes to
/// reorder branches or produce a pre-flight estimate is a pure
/// optimization, left for a later milestone; [`ProbePlan`] and its
/// `PlanExplain` wiring stay as-is so the SQL a probe *would* run is still
/// inspectable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbePlan {
    pub key: String,
    pub sql: String,
}

/// Plans `expr` into a [`Plan`]. See the module docs for the two-phase
/// split with stage 2/3 SQL generation.
pub fn plan(expr: &Expr, params: &QueryParams, ctx: &PlanCtx<'_>) -> Result<Plan, ReadError> {
    check_query_span(params)?;
    match expr {
        Expr::Log(log_expr) => Ok(Plan::Streams(streams_plan(log_expr, params, ctx)?)),
        Expr::Metric(metric_expr) => plan_metric_expr(metric_expr, params, ctx),
    }
}

/// **The 5-year rule, place 3 of 3** (issue #343, owner mandate): the
/// query's own `start`-to-`end` span may not exceed
/// [`pulsus_logql::MAX_QUERY_SPAN_NS`] — the SAME constant the parser
/// bounds `offset` and `[range]` against, read rather than restated.
///
/// This is the place the parser cannot reach, and the one that closes the
/// remaining hole: a `start` in 1677 with an ordinary `offset 1h` is
/// otherwise accepted and still walks off the representable timestamp
/// domain.
///
/// Run once in [`plan`], so it covers streams and metric queries alike.
/// An [`QuerySpec::Instant`] has no span to bound — its window is
/// `[at - range, at]`, and `range` is capped in the parser. `start > end`
/// is left alone here (an empty grid, handled downstream); only the
/// MAGNITUDE is bounded, computed in `i128` so the subtraction cannot
/// overflow before it is judged.
fn check_query_span(params: &QueryParams) -> Result<(), ReadError> {
    let QuerySpec::Range {
        start_ns, end_ns, ..
    } = params.spec
    else {
        return Ok(());
    };
    check_query_span_ns(start_ns, end_ns)
}

/// The 5-year span rule over a bare `start`/`end` pair — the form the HTTP
/// layer has, and the ONE implementation both callers share.
///
/// `logs_api::handlers::parse_bounds` calls this: it is the single
/// function every LogQL endpoint carrying `start`/`end` goes through, and
/// for three of those code paths it is the ONLY thing that caps the span.
/// The full division of labour is written out once, at `parse_bounds`
/// itself; the short version is that reaching [`plan`] is a property of
/// the ENGINE METHOD a route calls, not of whether the route takes a
/// selector — `/series` reaches it, `/labels` does not, and
/// `/detected_labels` reaches it only when `query` is present.
///
/// [`plan`] keeps its own call for the LIBRARY API, whose callers (tests,
/// e2e, any embedder) never pass through `parse_bounds`.
///
/// `start > end` is left alone — an empty grid, handled downstream. Only
/// the positive magnitude is bounded, computed in `i128` so the
/// subtraction cannot overflow before it is judged.
pub fn check_query_span_ns(start_ns: i64, end_ns: i64) -> Result<(), ReadError> {
    let span = i128::from(end_ns) - i128::from(start_ns);
    if span > i128::from(pulsus_logql::MAX_QUERY_SPAN_NS) {
        return Err(ReadError::QuerySpanTooLong {
            value: span,
            max: pulsus_logql::MAX_QUERY_SPAN_NS,
        });
    }
    Ok(())
}

/// Dispatches a metric expression: a (vector-agg-wrapped) range
/// aggregation keeps today's [`Plan::Metric`] shape byte-identically;
/// anything containing a binary operation or scalar literal plans to the
/// [`Plan::MetricBinary`] tree whose leaves are ordinary [`MetricPlan`]s
/// (issue M6-10).
fn plan_metric_expr(
    metric_expr: &MetricExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
) -> Result<Plan, ReadError> {
    let (base, _) = unwrap_vector_aggs(metric_expr);
    match base {
        MetricExpr::Range { .. } => Ok(Plan::Metric(metric_plan(metric_expr, params, ctx, false)?)),
        _ => {
            // The step-domain guard normally lives in `metric_plan` (run per
            // leaf); a leaf-LESS tree (`2 + 2`, `vector(1)`) has no leaf to
            // run it, so the same boundary validation is applied here —
            // otherwise a hostile `step` would reach `window_from` ->
            // `materialize_vector_lit`'s grid math unvalidated (issue #227
            // review round 2). A zero step keeps its dedicated `InvalidStep`
            // error for request-shape consistency.
            if let QuerySpec::Range { step_ns, .. } = params.spec {
                if step_ns == 0 {
                    return Err(ReadError::InvalidStep);
                }
                validate_duration_ns(step_ns, "step")?;
            }
            Ok(Plan::MetricBinary(build_metric_node(
                metric_expr,
                params,
                ctx,
            )?))
        }
    }
}

/// One step of the linearised planner program [`build_metric_node`]
/// emits (issue #293), in PRE-ORDER — the order the recursion it replaced
/// ran its fallible work in.
///
/// `pub(crate)` only so [`super::walkbound`] can price a slot; nothing
/// outside this module constructs or matches one.
pub(crate) enum PlanOp {
    /// A finished subtree — a leaf plan, a scalar, a `vector(n)` literal
    /// or a `variants(...)` node. Consumes no operand value.
    Node(MetricNode),
    /// Consumes the two values its operands left, `lhs` then `rhs`.
    Binary {
        op: BinOp,
        return_bool: bool,
        matching: Option<VectorMatching>,
    },
    /// Consumes the one value its operand left.
    VectorAgg { aggs: Vec<VectorAggSpec> },
    /// Consumes the one value its operand left (issue #276).
    LabelReplace { spec: LabelReplaceSpec },
}

/// Plans a binary/literal metric expression into a [`MetricNode`] tree.
/// Every (vector-agg-wrapped) range-aggregation operand becomes a
/// [`MetricNode::Leaf`] via the ordinary [`metric_plan`] path, so
/// per-leaf routing/rollup decisions are exactly what the same expression
/// would get standalone.
///
/// **Issue #293 — ITERATIVE.** This was the one LogQL walk #272 left
/// recursive, and it recursed on `lhs`: a flat `a or b or c …` chain
/// parses at depth 1 into a LEFT-DEEP `MetricExpr`, so query WIDTH is
/// tree DEPTH and a single request aborted the process (measured on a
/// 2 MiB stack, release: ok at 1,200 terms / 44,486 bytes, `fatal
/// runtime error: stack overflow` at 1,250 — well inside
/// [`pulsus_logql::MAX_QUERY_BYTES`]). It is now two loops: a
/// [`walk::find_preorder`] emission pass that runs every node's own
/// fallible work in the recursion's order, and a reverse fold over the
/// emitted program. Neither costs a machine-stack frame per node.
fn build_metric_node(
    metric_expr: &MetricExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
) -> Result<MetricNode, ReadError> {
    let mut ops: Vec<PlanOp> = Vec::new();
    match emit_plan_ops(metric_expr, params, ctx, &mut ops) {
        Some(err) => Err(err),
        None => fold_plan_ops(ops),
    }
}

/// Emission pass. Pre-order, left-to-right — the exact order the
/// recursion evaluated in, so the FIRST error a malformed expression
/// produces is unchanged: a node's own fallible work runs before its
/// operands are visited, and `lhs` before `rhs`.
///
/// **The vector chain.** The recursion collapsed a whole
/// `sum(max(…))` spine in ONE step (`unwrap_vector_aggs`) and emitted a
/// single [`MetricNode::VectorAgg`] carrying every layer, so a walk that
/// visited each link and emitted per link would build a different tree.
/// `pending_aggs` carries the collapsed layers instead: it is non-empty
/// EXACTLY while the previously visited node was a `Vector` this walk
/// descended into. A `Vector` has exactly one child and a pre-order walk
/// visits a node's sole child immediately after the node, so the next
/// node is either the next link of the same chain (which emits nothing —
/// its layers are already collected) or the chain's base, which flushes.
fn emit_plan_ops(
    root: &MetricExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
    ops: &mut Vec<PlanOp>,
) -> Option<ReadError> {
    let is_range = matches!(params.spec, QuerySpec::Range { .. });
    let mut pending_aggs: Vec<RawVectorAggSpec<'_>> = Vec::new();

    walk::find_preorder::<pulsus_logql::MetricScc, ReadError>(
        pulsus_logql::MeNode::Expr(root),
        |node| {
            let expr = match node {
                pulsus_logql::MeNode::Expr(e) => e,
                // Reached ONLY as the sole child of
                // `MetricExpr::Variants`, whose arm descends one link
                // rather than reaching into the slot itself — which is
                // why this walk needs no child accessor of its own.
                pulsus_logql::MeNode::Var(v) => {
                    return match build_variants_node(v, params, ctx) {
                        Ok(node) => {
                            ops.push(PlanOp::Node(node));
                            ControlFlow::Continue(walk::Step::Prune)
                        }
                        Err(err) => ControlFlow::Break(err),
                    };
                }
            };

            if let MetricExpr::Vector { .. } = expr {
                if pending_aggs.is_empty() {
                    // A chain HEAD: the collapsed base decides the shape,
                    // exactly as the recursion's `Vector` arm did.
                    let base = unwrap_vector_aggs_into(expr, &mut pending_aggs);
                    match base {
                        MetricExpr::Range { .. } => {
                            // The whole chain plans as one ordinary leaf.
                            pending_aggs.clear();
                            return match metric_plan(expr, params, ctx, false) {
                                Ok(mp) => {
                                    ops.push(PlanOp::Node(MetricNode::Leaf(Box::new(mp))));
                                    ControlFlow::Continue(walk::Step::Prune)
                                }
                                Err(err) => ControlFlow::Break(err),
                            };
                        }
                        MetricExpr::Literal(_) => {
                            return ControlFlow::Break(ReadError::PipelineInvalid {
                                reason: "a vector aggregation cannot aggregate a bare scalar \
                                         literal"
                                    .to_string(),
                            });
                        }
                        _ => {}
                    }
                }
                // A head with a planable base, or an inner link whose
                // layer the head already collected: descend to the base.
                return ControlFlow::Continue(walk::Step::Descend);
            }

            // Not a `Vector`, so this node is the base of the chain above
            // it, if any. The layers are validated HERE — before the
            // base's own work, exactly where the recursion validated them.
            if !pending_aggs.is_empty() {
                match parse_vector_agg_params(&pending_aggs, is_range) {
                    Ok(aggs) => ops.push(PlanOp::VectorAgg { aggs }),
                    Err(err) => return ControlFlow::Break(err),
                }
                pending_aggs.clear();
            }

            match expr {
                MetricExpr::Literal(raw) => {
                    match parse_plan_number(raw, format_args!("scalar literal")) {
                        Ok(value) => {
                            ops.push(PlanOp::Node(MetricNode::Scalar(value)));
                            ControlFlow::Continue(walk::Step::Prune)
                        }
                        Err(err) => ControlFlow::Break(err),
                    }
                }
                MetricExpr::VectorFn(raw) => {
                    let value = match parse_plan_number(raw, format_args!("vector() value")) {
                        Ok(v) => v,
                        Err(err) => return ControlFlow::Break(err),
                    };
                    match window_from(params) {
                        Ok(window) => {
                            ops.push(PlanOp::Node(MetricNode::VectorLit { value, window }));
                            ControlFlow::Continue(walk::Step::Prune)
                        }
                        Err(err) => ControlFlow::Break(err),
                    }
                }
                // Infallible here: the `VariantsExpr` child arm above does
                // the work, one link down.
                MetricExpr::Variants(_) => ControlFlow::Continue(walk::Step::Descend),
                MetricExpr::Binary { op, modifier, .. } => {
                    ops.push(PlanOp::Binary {
                        op: *op,
                        return_bool: matches!(
                            modifier,
                            Some(BinModifier {
                                return_bool: true,
                                ..
                            })
                        ),
                        matching: modifier.as_ref().and_then(|m| m.matching.clone()),
                    });
                    ControlFlow::Continue(walk::Step::Descend)
                }
                MetricExpr::Range { .. } => match metric_plan(expr, params, ctx, false) {
                    Ok(mp) => {
                        ops.push(PlanOp::Node(MetricNode::Leaf(Box::new(mp))));
                        ControlFlow::Continue(walk::Step::Prune)
                    }
                    Err(err) => ControlFlow::Break(err),
                },
                MetricExpr::Compare(compare) => {
                    match super::compare::plan_compare(compare, params, ctx) {
                        Ok(plan) => {
                            ops.push(PlanOp::Node(MetricNode::Compare(Box::new(plan))));
                            ControlFlow::Continue(walk::Step::Prune)
                        }
                        Err(err) => ControlFlow::Break(err),
                    }
                }
                // `label_replace(...)` (issue #276): compile the regex
                // here in the pre-order pass — the reference surfaces its
                // parse-time regex error during validation, before the
                // evaluator factory ever sees a scalar operand
                // (live-probed ordering), and emission errors precede the
                // fold's scalar-operand rejection the same way.
                MetricExpr::LabelReplace {
                    dst,
                    replacement,
                    src,
                    regex,
                    ..
                } => match LabelReplaceSpec::compile(dst, replacement, src, regex) {
                    Ok(spec) => {
                        ops.push(PlanOp::LabelReplace { spec });
                        ControlFlow::Continue(walk::Step::Descend)
                    }
                    Err(err) => ControlFlow::Break(err),
                },
                // Unreachable: every `Vector` returns above, before the
                // chain flush.
                MetricExpr::Vector { .. } => {
                    unreachable!("a `Vector` node is handled by the chain arm above")
                }
            }
        },
    )
}

/// Fold pass. Consumes the pre-order program in REVERSE, which is a
/// bottom-up order: a parent's op precedes its operands' ops, so popping
/// from the tail reaches every operand before the op that combines them.
/// A `Binary`'s two operand values arrive `rhs` first (its right subtree
/// is the nearer tail), so the value popped first is `lhs`.
///
/// One loop, one value stack — no frame per node. The stack is reserved
/// at `ops.len()`, which is a hard upper bound on its depth (every op
/// pushes one value), so it allocates ONCE and never reallocates; a
/// three-op plan reserves three slots rather than a segmented stack's
/// whole first chunk.
///
/// Fallible since issue #276: each value carries its series-typing bit
/// (folded bottom-up in `O(ops)` total — never a per-node subtree walk),
/// and `PlanOp::LabelReplace` over a scalar-typed operand is the ONE
/// fold-time rejection. The reference 500s that operand (`unexpected
/// expr type (*syntax.LiteralExpr) for Evaluator type
/// (*logql.DefaultEvaluator)`, live-probed); PulsusDB keeps its
/// consistent plan-time 400 — the ledgered
/// `label-replace-scalar-operand-status` divergence, same class as
/// `variants-nonconforming-shape-status`.
fn fold_plan_ops(ops: Vec<PlanOp>) -> Result<MetricNode, ReadError> {
    // `(node, produces_series)` — the bool mirrors
    // `MetricNode::produces_series` incrementally: the `Node` ops are
    // childless prebuilt subtrees (`Leaf`/`Scalar`/`VectorLit`/
    // `Variants`), so their classification is O(1).
    let mut vals: Vec<(MetricNode, bool)> = Vec::with_capacity(ops.len());
    for op in ops.into_iter().rev() {
        match op {
            PlanOp::Node(node) => {
                let series = !matches!(node, MetricNode::Scalar(_));
                vals.push((node, series));
            }
            PlanOp::Binary {
                op,
                return_bool,
                matching,
            } => {
                let (lhs, ls) = pop_operand(&mut vals);
                let (rhs, rs) = pop_operand(&mut vals);
                vals.push((
                    MetricNode::Binary {
                        op,
                        return_bool,
                        matching,
                        lhs: walk::Child::new(lhs),
                        rhs: walk::Child::new(rhs),
                    },
                    ls || rs,
                ));
            }
            PlanOp::VectorAgg { aggs } => {
                let (inner, series) = pop_operand(&mut vals);
                vals.push((
                    MetricNode::VectorAgg {
                        aggs,
                        inner: walk::Child::new(inner),
                    },
                    series,
                ));
            }
            PlanOp::LabelReplace { spec } => {
                let (inner, series) = pop_operand(&mut vals);
                if !series {
                    return Err(ReadError::PipelineInvalid {
                        reason: "label_replace requires a vector operand, got a scalar \
                                 expression"
                            .to_string(),
                    });
                }
                vals.push((
                    MetricNode::LabelReplace {
                        spec,
                        inner: walk::Child::new(inner),
                    },
                    true,
                ));
            }
        }
    }
    match vals.pop() {
        Some((root, _)) if vals.is_empty() => Ok(root),
        // Unreachable by construction: every op pushes exactly one value
        // and consumes exactly the operands its emitting arm descended
        // into, so exactly one value survives. Not a `Drop` path, so a
        // release panic here is the correct failure.
        _ => unreachable!("the plan program leaves exactly one root value"),
    }
}

/// Pops one operand value off the fold's value stack.
#[inline]
fn pop_operand(vals: &mut Vec<(MetricNode, bool)>) -> (MetricNode, bool) {
    match vals.pop() {
        Some(v) => v,
        // Unreachable: see `fold_plan_ops`.
        None => unreachable!("expected an operand value on the plan fold stack"),
    }
}

/// The evaluation window for a leafless `vector(n)` node (issue #221),
/// taken from the same [`QuerySpec`] source `metric_plan` reads: instant
/// is `step_ns: None` (a single `{} => n` sample), range carries the
/// spec's `start_ns`/`end_ns`/`step_ns` so exec materializes the constant
/// `{}` matrix on the shared bucket grid.
fn window_from(params: &QueryParams) -> Result<GridWindow, ReadError> {
    // A `vector(n)` literal has no `[range]`; its constant `{}` series is
    // emitted at every start-anchored grid point regardless of window, so
    // `range_ns` is immaterial (0).
    match params.spec {
        QuerySpec::Instant { at_ns } => Ok(GridWindow {
            start_ns: at_ns,
            end_ns: at_ns,
            step_ns: None,
        }),
        QuerySpec::Range {
            start_ns,
            end_ns,
            step_ns,
        } => Ok(GridWindow {
            start_ns,
            end_ns,
            // The leafless `vector(n)` tree still routes its client `step`
            // through the boundary (issue #227 review round 3).
            step_ns: Some(validate_duration_ns(step_ns, "step")?),
        }),
    }
}

/// Parses a raw AST number the parser guaranteed to be `Number`-token
/// shaped; a non-finite/unparseable value is a named 400, never a NaN
/// smuggled into evaluation. `what` is formatted ONLY on the error path —
/// `format_args!` allocates nothing, so the happy path of a parameterized
/// vector aggregation costs zero allocations per variant (issue #221
/// review round 5, finding 1).
fn parse_plan_number(raw: &str, what: std::fmt::Arguments<'_>) -> Result<f64, ReadError> {
    match raw.parse::<f64>() {
        Ok(v) if v.is_finite() => Ok(v),
        _ => Err(ReadError::PipelineInvalid {
            reason: format!("invalid {what} {raw:?}"),
        }),
    }
}

/// Validates and parses each vector aggregation's parameter:
/// `topk`/`bottomk`/`approx_topk` require `k`; the parameterless
/// aggregations must not carry one (the parser already enforces both —
/// planner re-checks for defense in depth on programmatically-built
/// ASTs). `is_range` gates the instant-only `approx_topk` (issue #221):
/// this function is the SOLE producer of [`VectorAggSpec`] values (both
/// `metric_plan` and `build_metric_node` route through it), so the gate
/// cannot be bypassed by either plan shape.
fn parse_vector_agg_params(
    raw: &[RawVectorAggSpec<'_>],
    is_range: bool,
) -> Result<Vec<VectorAggSpec>, ReadError> {
    raw.iter()
        .map(|(op, grouping, param)| {
            // `sort`/`sort_desc` order the result vector by value; the
            // reference has no grouping form (`sort by(x)(...)` is a 400),
            // so reject a grouping rather than silently ignore it.
            if matches!(op, VectorAggOp::Sort | VectorAggOp::SortDesc) && grouping.is_some() {
                return Err(ReadError::PipelineInvalid {
                    reason: format!("`{op}` does not accept a grouping clause"),
                });
            }
            // Reference: `JoinCountMinSketchVector` refuses a non-instant
            // range type (pkg/logql/count_min_sketch.go, body verbatim —
            // the reference surfaces it as a 500, PulsusDB as a 400 per
            // the ledgered matching-error-status-divergence precedent).
            // Rejected at PLAN time, before any DB read, so no round-trip
            // is spent on a query that cannot be served.
            if matches!(op, VectorAggOp::ApproxTopk) && is_range {
                return Err(ReadError::PipelineInvalid {
                    reason: "count min sketches are only supported on instant queries".to_string(),
                });
            }
            let parsed = match (op.takes_param(), param) {
                (true, Some(raw)) => Some(parse_plan_number(raw, format_args!("{op} parameter"))?),
                (true, None) => {
                    return Err(ReadError::PipelineInvalid {
                        reason: format!("`{op}` requires a k parameter (e.g. {op}(5, ...))"),
                    });
                }
                (false, Some(_)) => {
                    return Err(ReadError::PipelineInvalid {
                        reason: format!("`{op}` takes no parameter"),
                    });
                }
                (false, None) => None,
            };
            Ok((*op, grouping.cloned().map(dedup_grouping), parsed))
        })
        .collect()
}

/// Deduplicates repeated grouping-label names (issue #288), preserving
/// first occurrence. The reference KEEPS duplicates in the parsed AST
/// (its `labels` grammar rule appends verbatim and `Grouping.String()`
/// renders them back) but they have no evaluation effect: the v3.7.4
/// `VectorAggEvaluator` builds each `by` group's label set from the
/// METRIC's own (sorted, unique) labels, taking a name at most once
/// (`metric.Range` + `break` on first membership hit), and `without`
/// deletes idempotently — live-probed, `sum by (fp, fp)` ==
/// `sum by (fp)` on the pinned container, for every aggregation and for
/// the grouping `variants` injects into. PulsusDB mirrors that split:
/// the parser keeps the AST faithful (duplicates render back), and this
/// SOLE `VectorAggSpec` producer normalizes what evaluation sees, so
/// `group_key` — whose absent-label `name=""` materialisation is owned
/// by #241 and deliberately untouched here — never receives a repeated
/// name. Names are matched byte-exactly: label names are case-sensitive
/// in the reference (`by (FP, fp)` probed as two distinct names, the
/// absent one omitted).
///
/// Two-tier, so BOTH standing constraints hold (fix round 1, U5):
/// * at or below [`DEDUP_LINEAR_SCAN_MAX`] names — every real-world
///   grouping — the pairwise scan allocates NOTHING, keeping the
///   `logql_variants_alloc` per-variant plan-time allocation bands
///   unmoved (its fixtures group by one label);
/// * above it, a hash-set pass keeps the whole thing `O(n)` expected:
///   the query-text cap admits ~20k grouping names, where the earlier
///   pairwise form cost ~80× the parse of the same query (measured,
///   release — the read-path-performance directive forbids that). The
///   probe `zz_print_dedup_grouping_timings` reproduces the
///   measurement; it prints, and never asserts wall time (CI gates stay
///   scale-invariant).
fn dedup_grouping(mut grouping: Grouping) -> Grouping {
    /// ≤ 16 names ⇒ ≤ 120 short-string comparisons — cheaper than one
    /// hash-set allocation, and allocation-free where the alloc gates
    /// look.
    const DEDUP_LINEAR_SCAN_MAX: usize = 16;
    fn first_occurrence_before(labels: &[String], i: usize) -> bool {
        labels[..i].iter().any(|l| *l == labels[i])
    }
    if grouping.labels.len() <= DEDUP_LINEAR_SCAN_MAX {
        if !(0..grouping.labels.len()).any(|i| first_occurrence_before(&grouping.labels, i)) {
            return grouping;
        }
        let mut i = 0;
        while i < grouping.labels.len() {
            if first_occurrence_before(&grouping.labels, i) {
                grouping.labels.remove(i);
            } else {
                i += 1;
            }
        }
        return grouping;
    }
    // The big-list tier: one keep-mask pass over a borrowed set (no
    // per-name clones), then an order-preserving in-place retain.
    let mut keep = Vec::with_capacity(grouping.labels.len());
    {
        let mut seen: HashSet<&str> = HashSet::with_capacity(grouping.labels.len());
        for name in &grouping.labels {
            keep.push(seen.insert(name.as_str()));
        }
    }
    if keep.iter().all(|k| *k) {
        return grouping;
    }
    let mut kept = keep.iter();
    grouping.labels.retain(|_| *kept.next().unwrap_or(&false));
    grouping
}

fn streams_plan(
    log_expr: &LogExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
) -> Result<StreamsPlan, ReadError> {
    let log_expr: &LogExpr = &*effective_log_expr(log_expr)?;
    let (start_ns, end_ns) = window_bounds_for_streams(&params.spec);
    let normalized = normalize_matchers(&log_expr.selector)?;
    let months = months_overlapping(start_ns, end_ns);
    let stage1_sql = super::sql::stage1(
        ctx.tenant,
        ctx.streams_idx,
        &months,
        &normalized.positive_branches,
        &normalized.negative_branches,
    );
    let probes = build_probes(ctx, &months, &normalized.probe_keys);

    // A bare log query cannot evaluate `unwrap` — the unwrapped value
    // only means something inside a range aggregation (plan v3 delta 1).
    if log_expr
        .pipeline
        .iter()
        .any(|s| matches!(s, Stage::Unwrap(_)))
    {
        return Err(ReadError::PipelineInvalid {
            reason: "`unwrap` is only valid inside a range aggregation (e.g. \
                     sum_over_time({...} | unwrap x [5m]))"
                .to_string(),
        });
    }

    let line_filters = compile_line_filters(&log_expr.pipeline)?;
    let result_limit = params.limit;
    let fetch_until_limit = has_unpushed_dropping_stage(&log_expr.pipeline);
    let scan_limit = if fetch_until_limit {
        result_limit.saturating_mul(ctx.pipeline_scan_factor)
    } else {
        result_limit
    };

    Ok(StreamsPlan {
        stage1_sql,
        streams_table: ctx.streams.to_string(),
        samples_table: ctx.samples.to_string(),
        start_ns,
        end_ns,
        direction: params.direction,
        scan_limit,
        result_limit,
        fetch_until_limit,
        line_filters,
        pipeline: log_expr.pipeline.clone(),
        probes,
    })
}

/// Oversample eligibility (plan v3 delta 4): the pipeline contains a
/// stage that drops lines **in-engine** — a label filter, or a line
/// filter positioned after the first `line_format` (which references the
/// rewritten line and cannot push down). Parsers and `label_format` are
/// non-dropping (a parse failure keeps the line with an `__error__`
/// label; fan-out only regroups), so they alone never trigger the
/// oversample and parser-only pipelines keep byte-identical SQL.
fn has_unpushed_dropping_stage(pipeline: &[Stage]) -> bool {
    let lowered = metadata_filter_flags(pipeline);
    let mut seen_line_format = false;
    for (i, stage) in pipeline.iter().enumerate() {
        match stage {
            Stage::LineFormat(_) => seen_line_format = true,
            // `decolorize`/`unpack` rewrite the line, so a following line
            // filter references the rewritten line and cannot push down (it
            // becomes an in-engine dropping stage — issue #200).
            Stage::Decolorize | Stage::Unpack => seen_line_format = true,
            // Issue #544: a structured-metadata label filter whose whole
            // tree compiles into the statement drops nothing in-engine —
            // the database has already dropped those rows, and the client
            // pipeline re-running an `Equivalent` filter over what comes
            // back removes none of it. So it does not oversample, which is
            // what lets the request `LIMIT` compile and turns the sample
            // read from a page loop into one statement.
            Stage::LabelFilter(_) if lowered[i] => {}
            Stage::LabelFilter(_) => return true,
            Stage::LineFilter(_) if seen_line_format => return true,
            // A non-pushable line filter (`ip(…)`/mixed-`or`) drops lines
            // in-engine (client pipeline), so it must oversample too.
            Stage::LineFilter(lf) if !is_pushable_line_filter(lf) => return true,
            _ => {}
        }
    }
    false
}

/// The first beyond-line-filter stage in pipeline order. Pre-M6-10 this
/// named the `PipelineUnsupportedInMetric` rejection; since M6-10 its
/// `Some` is the client-aggregation mode trigger — any beyond-line-filter
/// stage means the columnar store cannot express the aggregation and the
/// pipeline evaluates in-engine over the raw scan.
fn metric_pipeline_construct(pipeline: &[Stage]) -> Option<&'static str> {
    let lowered = metadata_filter_flags(pipeline);
    pipeline
        .iter()
        .enumerate()
        .find_map(|(i, stage)| match stage {
            // A pushable line filter is served by the columnar `sp.line_filters`
            // predicate; a non-pushable one (`ip(…)`/mixed-`or`) must force
            // in-engine client aggregation over the raw scan.
            Stage::LineFilter(lf) if is_pushable_line_filter(lf) => None,
            // Issue #544: a lowered structured-metadata label filter is served
            // by the statement's own predicate, exactly as a pushable line
            // filter is, so it names no beyond-line-filter construct and the
            // aggregation stays with the database.
            Stage::LabelFilter(_) if lowered[i] => None,
            stage => Some(stage_name(stage)),
        })
}

/// What a stage is called to the user. A line filter that is no
/// `ip(…)` never comes this far.
pub(in crate::logql) fn stage_name(stage: &Stage) -> &'static str {
    use pulsus_logql::ParserStage;
    match stage {
        Stage::LineFilter(_) => "ip line filter",
        Stage::Parser(ParserStage::Json { .. }) => "json",
        Stage::Parser(ParserStage::Logfmt { .. }) => "logfmt",
        Stage::Parser(ParserStage::Regexp(_)) => "regexp",
        Stage::Parser(ParserStage::Pattern(_)) => "pattern",
        Stage::LabelFilter(_) => "label filter",
        Stage::LineFormat(_) => "line_format",
        Stage::LabelFormat(_) => "label_format",
        Stage::Unwrap(_) => "unwrap",
        Stage::Unpack => "unpack",
        Stage::Decolorize => "decolorize",
        Stage::Drop(_) => "drop",
        Stage::Keep(_) => "keep",
    }
}

/// Whether every stage of `pipeline` leaves the count unchanged and reads
/// only labels, so a counting reducer (or `absent_over_time`) can be counted
/// in the database and the stages run once per returned
/// `(fingerprint, structured_metadata)` group (issue #624, part 2).
///
/// | stage | admitted |
/// |---|---|
/// | a pushable line filter before any line rewrite | yes — the statement carries it |
/// | a label filter, lowered or not; `drop`; `keep` | yes — reads labels only |
/// | `decolorize` | yes, unless a line filter follows it or the reducer sums bytes, which are the rewritten line's |
/// | anything else (`ip()` line filter, parsers, `line_format`, `label_format`, `unwrap`, `unpack`) | no |
///
/// The labels of every line in a group are the group's, because
/// `structured_metadata` is part of the statement's `GROUP BY`; so a stage
/// that reads labels only gives each line of a group the same answer.
pub(in crate::logql) fn label_only_pipeline(pipeline: &[Stage], op: RangeAggOp) -> bool {
    let sums_bytes = matches!(op, RangeAggOp::BytesOverTime | RangeAggOp::BytesRate);
    let mut rewritten = false;
    for stage in pipeline {
        match stage {
            Stage::LineFilter(lf) if !rewritten && is_pushable_line_filter(lf) => {}
            Stage::LabelFilter(_) | Stage::Drop(_) | Stage::Keep(_) => {}
            Stage::Decolorize if !sums_bytes => rewritten = true,
            _ => return false,
        }
    }
    true
}

/// Issue #624, part 3c (D7): [`label_only_pipeline`] once the stages the
/// reference's no-label hints make do nothing are taken out — `json`,
/// `logfmt` and `pattern`, and an `unpack` no line filter follows (the
/// statement pushes no line filter after an `unpack`,
/// [`compile_line_filters`]). Asked only when the hints say the query needs
/// no labels.
pub(in crate::logql) fn no_label_pipeline(pipeline: &[Stage], op: RangeAggOp) -> bool {
    let mut unpacked = false;
    let mut rest: Vec<Stage> = Vec::with_capacity(pipeline.len());
    for stage in pipeline {
        match stage {
            Stage::Parser(
                ParserStage::Json { .. } | ParserStage::Logfmt { .. } | ParserStage::Pattern(_),
            ) => {}
            Stage::Unpack => unpacked = true,
            Stage::LineFilter(_) if unpacked => return false,
            other => rest.push(other.clone()),
        }
    }
    label_only_pipeline(&rest, op)
}

/// The `regexp` count a range query lowers to, or `None` (issue #624, part
/// 3a, D1 and D4).
///
/// D1: the reducer is one part 2 lowers, and the pipeline is pushable line
/// filters, **one** `regexp` stage that no line-rewriting stage precedes,
/// and otherwise only what [`label_only_pipeline`] admits.
///
/// D4: the captures sent are the named groups whose sanitised name `n` —
/// or `n_extracted` — is a label the answer can read: one a parent `sum`
/// keeps (every label when there is no such parent), or one a later stage
/// reads. They keep their capture-index order.
pub(in crate::logql) fn regexp_count_route(
    pipeline: &[Stage],
    op: RangeAggOp,
    vector_aggs: &[VectorAggSpec],
) -> Option<sql::RegexpCount> {
    if !matches!(
        op,
        RangeAggOp::CountOverTime
            | RangeAggOp::Rate
            | RangeAggOp::BytesOverTime
            | RangeAggOp::BytesRate
            | RangeAggOp::AbsentOverTime
    ) {
        return None;
    }
    // D1 and R4: pushable line filters, then the one parser, which no line
    // rewrite precedes.
    let at = pipeline
        .iter()
        .position(|s| !matches!(s, Stage::LineFilter(lf) if is_pushable_line_filter(lf)))?;
    let (pattern, parser) = match &pipeline[at] {
        Stage::Parser(ParserStage::Regexp(p)) => (p, sql::CaptureParser::Regexp),
        // Issue #624, part 3c: a `| pattern` lowers as a `regexp` does.
        Stage::Parser(ParserStage::Pattern(p)) => (p, sql::CaptureParser::Pattern),
        _ => return None,
    };
    let after = &pipeline[at + 1..];
    if !label_only_pipeline(after, op) {
        return None;
    }
    // The capture names, in order, each with its 1-based index in the
    // statement's `g`.
    let names: Vec<(String, usize)> = match parser {
        sql::CaptureParser::Regexp => {
            // The statement runs the pattern as a pushed `|~` would render it.
            super::predicate::regexp_group_columns(pattern, &[]).ok()?;
            let re = super::pipeline::compile_regex_as_database(pattern).ok()?;
            re.capture_names()
                .enumerate()
                .filter_map(|(index, name)| Some((name?.to_string(), index)))
                .collect()
        }
        sql::CaptureParser::Pattern => {
            super::predicate::pattern_group_columns(pattern, &[]).ok()?;
            super::pipeline::pattern_capture_names(pattern)
                .ok()?
                .into_iter()
                .enumerate()
                .map(|(i, name)| (name, i + 1))
                .collect()
        }
    };

    // D4: the labels the answer can read.
    let grouping = parent_sum_grouping(op, false, vector_aggs);
    let mut read: Vec<&str> = Vec::new();
    for stage in after {
        match stage {
            Stage::LabelFilter(expr) => {
                pulsus_logql::for_each_label_filter(expr, |node: &LabelFilterExpr| match node {
                    LabelFilterExpr::Match(m) => read.push(m.name.as_str()),
                    LabelFilterExpr::Compare { name, .. } | LabelFilterExpr::Ip { name, .. } => {
                        read.push(name.as_str())
                    }
                    LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => {}
                });
            }
            Stage::Drop(elems) | Stage::Keep(elems) => {
                read.extend(elems.iter().map(|e| e.label.as_str()));
            }
            _ => {}
        }
    }
    let answer_reads = |name: &str| -> bool {
        let kept = match grouping {
            None => true,
            Some(None) => false,
            Some(Some(g)) => match g.kind {
                GroupingKind::By => g.labels.iter().any(|l| l == name),
                GroupingKind::Without => !g.labels.iter().any(|l| l == name),
            },
        };
        kept || read.contains(&name)
    };
    let groups: Vec<(String, usize)> = names
        .into_iter()
        .filter(|(name, _)| {
            let sanitised = if super::pipeline::key_needs_sanitizing(name) {
                super::pipeline::sanitize_label_key(name)
            } else {
                name.clone()
            };
            let extracted = format!("{sanitised}_extracted");
            answer_reads(&sanitised) || answer_reads(&extracted)
        })
        .collect();
    Some(sql::RegexpCount {
        pattern: pattern.clone(),
        groups,
        parser,
    })
}

/// Issue #624, part 3b: the `| json` counts the statement lowers, as
/// [`sql::JsonCount`], or `None` for today's route.
///
/// ```text
/// reducer   count_over_time, rate, bytes_over_time, bytes_rate, absent_over_time
/// chain     pushable line filters | json [<d>="<k>", …] [| <label filter>…]
/// targeted  every destination a plain top-level key; keys = the destinations
/// bare      a parent `sum` or `sum by (L)`; keys = L and the filter labels
/// never     a reserved name as a key, filter label or destination; a bare
///           key ending in `_extracted`; two destinations of one label
/// ```
pub(in crate::logql) fn json_count_route(
    pipeline: &[Stage],
    op: RangeAggOp,
    vector_aggs: &[VectorAggSpec],
) -> Option<sql::JsonCount> {
    if !matches!(
        op,
        RangeAggOp::CountOverTime
            | RangeAggOp::Rate
            | RangeAggOp::BytesOverTime
            | RangeAggOp::BytesRate
            | RangeAggOp::AbsentOverTime
    ) {
        return None;
    }
    let at = pipeline
        .iter()
        .position(|s| !matches!(s, Stage::LineFilter(lf) if is_pushable_line_filter(lf)))?;
    let Stage::Parser(ParserStage::Json { extractions }) = &pipeline[at] else {
        return None;
    };
    let mut filter_names: Vec<String> = Vec::new();
    for stage in &pipeline[at + 1..] {
        let Stage::LabelFilter(expr) = stage else {
            return None;
        };
        pulsus_logql::for_each_label_filter(expr, |filter| match filter {
            LabelFilterExpr::Match(m) => filter_names.push(m.name.clone()),
            LabelFilterExpr::Compare { name, .. } | LabelFilterExpr::Ip { name, .. } => {
                filter_names.push(name.clone())
            }
            LabelFilterExpr::And(..) | LabelFilterExpr::Or(..) => {}
        });
    }
    if filter_names.iter().any(|n| is_reserved_key_name(n)) {
        return None;
    }
    if extractions.is_empty() {
        // The bare form: only a parent `sum` bounds the labels the answer reads.
        let by: Vec<String> = match parent_sum_grouping(op, false, vector_aggs)? {
            None => Vec::new(),
            Some(g) if g.kind == GroupingKind::By => g.labels.clone(),
            Some(_) => return None,
        };
        let mut names: Vec<String> = by.into_iter().chain(filter_names).collect();
        names.sort_unstable();
        names.dedup();
        if names
            .iter()
            .any(|n| is_reserved_key_name(n) || n.ends_with("_extracted"))
        {
            return None;
        }
        return Some(sql::JsonCount {
            form: sql::UnwrapForm::Bare,
            keys: names
                .into_iter()
                .map(|name| sql::UnwrapKeyLabel {
                    label: name.clone(),
                    source: name,
                })
                .collect(),
        });
    }
    let mut keys: Vec<sql::UnwrapKeyLabel> = Vec::new();
    for extraction in extractions {
        if is_reserved_key_name(&extraction.label) {
            return None;
        }
        let segs = super::json_expr::parse_json_expr(&extraction.expression).ok()?;
        let [super::pipeline::JsonPathSeg::Field(source)] = segs.as_slice() else {
            return None;
        };
        if !plain_path_segment(source) {
            return None;
        }
        keys.push(sql::UnwrapKeyLabel {
            label: extraction.label.clone(),
            source: source.clone(),
        });
    }
    let mut destinations: Vec<&str> = keys.iter().map(|k| k.label.as_str()).collect();
    destinations.sort_unstable();
    for (i, destination) in destinations.iter().enumerate() {
        let renamed = format!("{destination}_extracted");
        if destinations[i + 1..].iter().any(|o| o == destination)
            || destinations.contains(&renamed.as_str())
        {
            return None;
        }
    }
    Some(sql::JsonCount {
        form: sql::UnwrapForm::Targeted,
        keys,
    })
}

/// Issue #624, part 3d: the `| logfmt` count a range query lowers to, as
/// [`sql::LogfmtCount`], or `None` for today's route.
///
/// ```text
/// reducer   count_over_time, rate, bytes_over_time, bytes_rate, absent_over_time
/// chain     pushable line filters | logfmt [flags] [<d>="<k>", …] | what label_only_pipeline admits
/// bare      a parent `sum` or `sum by (L)`; names = L, every label a later stage
///           reads, and the stem of each such name ending `_extracted`
/// targeted  any parent; names = every destination and every source key, nothing else
/// ```
pub(in crate::logql) fn logfmt_count_route(
    pipeline: &[Stage],
    op: RangeAggOp,
    vector_aggs: &[VectorAggSpec],
) -> Option<sql::LogfmtCount> {
    if !matches!(
        op,
        RangeAggOp::CountOverTime
            | RangeAggOp::Rate
            | RangeAggOp::BytesOverTime
            | RangeAggOp::BytesRate
            | RangeAggOp::AbsentOverTime
    ) {
        return None;
    }
    let at = pipeline
        .iter()
        .position(|s| !matches!(s, Stage::LineFilter(lf) if is_pushable_line_filter(lf)))?;
    let Stage::Parser(ParserStage::Logfmt { extractions, .. }) = &pipeline[at] else {
        return None;
    };
    let after = &pipeline[at + 1..];
    if !label_only_pipeline(after, op) {
        return None;
    }
    let mut names: Vec<String> = Vec::new();
    if extractions.is_empty() {
        // The plain parser sets a label for every field: the answer reads
        // `L` and the labels the later stages read, and a field whose key
        // is a name's stem renames to `<stem>_extracted` on a collision.
        match parent_sum_grouping(op, false, vector_aggs)? {
            None => {}
            Some(g) if g.kind == GroupingKind::By => names.extend(g.labels.iter().cloned()),
            Some(_) => return None,
        }
        for stage in after {
            match stage {
                Stage::LabelFilter(expr) => {
                    pulsus_logql::for_each_label_filter(expr, |filter| match filter {
                        LabelFilterExpr::Match(m) => names.push(m.name.clone()),
                        LabelFilterExpr::Compare { name, .. }
                        | LabelFilterExpr::Ip { name, .. } => names.push(name.clone()),
                        LabelFilterExpr::And(..) | LabelFilterExpr::Or(..) => {}
                    });
                }
                Stage::Drop(elems) | Stage::Keep(elems) => {
                    names.extend(elems.iter().map(|e| e.label.clone()));
                }
                _ => {}
            }
        }
        let stems: Vec<String> = names
            .iter()
            .filter_map(|n| n.strip_suffix("_extracted").map(str::to_string))
            .collect();
        names.extend(stems);
    } else {
        // The targeted parser reads a field only when its sanitised key is a
        // source or a destination (`logfmt_target_for`), so no other field
        // can set a label, whatever the later stages read.
        for extraction in extractions {
            names.push(extraction.label.clone());
            names.push(super::logfmt_expr::parse_logfmt_expr(&extraction.expression).ok()?);
        }
    }
    names.sort_unstable();
    names.dedup();
    Some(sql::LogfmtCount { names })
}

/// The reserved label names (issue #507): a group key read never takes one
/// as a by-label, a filter label or a targeted destination, with or without
/// `_extracted`, because the reference gives each a meaning our range step
/// reproduces only on today's route.
const RESERVED_KEY_NAMES: [&str; 4] = [
    super::pipeline::ERROR_LABEL,
    super::pipeline::ERROR_DETAILS_LABEL,
    PRESERVE_ERROR_LABEL,
    super::variants::VARIANT_LABEL,
];

pub(in crate::logql) fn is_reserved_key_name(name: &str) -> bool {
    let stem = name.strip_suffix("_extracted").unwrap_or(name);
    RESERVED_KEY_NAMES.contains(&name) || RESERVED_KEY_NAMES.contains(&stem)
}

/// A JSON path segment a statement literal reads exactly as our parser does:
/// no quote, no backslash, no control byte.
fn plain_path_segment(seg: &str) -> bool {
    !seg.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20)
}

/// The label names a `__error_details__`, `__preserve_error__` or
/// `__variant__` filter reads: a reduced key runs its stages with none of
/// them, so a filter naming one stays on today's route (issue #624, part 4).
const REDUCED_UNKEYED_NAMES: [&str; 3] = [
    super::pipeline::ERROR_DETAILS_LABEL,
    PRESERVE_ERROR_LABEL,
    super::variants::VARIANT_LABEL,
];

/// Issue #624, part 4: the `| unwrap` reducers the database reduces, as
/// [`sql::ReducedUnwrap`], or `None` for today's route. `grouping` is `G`,
/// the grouping the reducer's series take: its own `by`/`without`, or the
/// parent `sum`'s injected into `sum_over_time` and `rate` (F3).
///
/// ```text
/// reducer   the eleven that take | unwrap; quantile_over_time's q not NaN
/// stages    pushable line filters, at most one parser (part 4b), then label
///           filters, the | unwrap, label filters
/// unwrap    x read from structured metadata or the parser: not reserved, not
///           ending _extracted
/// filter    lowered into the statement (#544), or every name it reads is in the
///           key: by (L): in L or __error__; otherwise: not x, not in without (L)
/// names     no L name equal to x, reserved, or ending _extracted; no filter
///           naming __error_details__, __preserve_error__ or __variant__
/// ```
///
/// The key mode follows `G`: `by (L)` (or `by ()`) keeps the names in `L`;
/// none, or `without (L)`, drops `x` and the names in `L`. The parser is
/// [`reduced_parser`]'s.
fn reduced_unwrap_route(
    op: RangeAggOp,
    pipeline: &[Stage],
    grouping: Option<&RangeGrouping>,
    quantile: Option<f64>,
) -> Option<sql::ReducedUnwrap> {
    if !matches!(
        op,
        RangeAggOp::SumOverTime
            | RangeAggOp::AvgOverTime
            | RangeAggOp::MinOverTime
            | RangeAggOp::MaxOverTime
            | RangeAggOp::StddevOverTime
            | RangeAggOp::StdvarOverTime
            | RangeAggOp::QuantileOverTime
            | RangeAggOp::FirstOverTime
            | RangeAggOp::LastOverTime
            | RangeAggOp::Rate
            | RangeAggOp::RateCounter
    ) {
        return None;
    }
    if op == RangeAggOp::QuantileOverTime && quantile.is_none_or(f64::is_nan) {
        return None;
    }
    let mut at = 0;
    while let Some(Stage::LineFilter(lf)) = pipeline.get(at) {
        if !is_pushable_line_filter(lf) {
            return None;
        }
        at += 1;
    }
    // Part 4b: one parser, right after the line filters.
    let parser_stage = match pipeline.get(at) {
        Some(Stage::Parser(p)) => {
            at += 1;
            Some(p)
        }
        _ => None,
    };
    let mut unwrap = None;
    let mut filters: Vec<(usize, &LabelFilterExpr)> = Vec::new();
    for (i, stage) in pipeline.iter().enumerate().skip(at) {
        match stage {
            Stage::LabelFilter(expr) => filters.push((i, expr)),
            Stage::Unwrap(u) if unwrap.is_none() => unwrap = Some(u),
            _ => return None,
        }
    }
    let unwrap = unwrap?;
    let conversion = match unwrap.conversion.as_deref() {
        None => sql::UnwrapConversion::Number,
        Some("duration") | Some("duration_seconds") => sql::UnwrapConversion::Duration,
        Some("bytes") => sql::UnwrapConversion::Bytes,
        Some(_) => return None,
    };
    let unwrap_label = unwrap.label.as_str();
    if is_reserved_key_name(unwrap_label) || unwrap_label.ends_with("_extracted") {
        return None;
    }
    let named = match grouping {
        Some(RangeGrouping::By(l)) | Some(RangeGrouping::Without(l)) => l.as_slice(),
        Some(RangeGrouping::Singleton) | None => &[],
    };
    if named
        .iter()
        .any(|n| n == unwrap_label || is_reserved_key_name(n) || n.ends_with("_extracted"))
    {
        return None;
    }
    let mode = match grouping {
        Some(RangeGrouping::Singleton) => sql::KeyMode::Keep(Vec::new()),
        Some(RangeGrouping::By(l)) => sql::KeyMode::Keep(l.clone()),
        None | Some(RangeGrouping::Without(_)) => {
            let mut excluded: Vec<String> = named.to_vec();
            excluded.push(unwrap_label.to_string());
            excluded.sort_unstable();
            excluded.dedup();
            sql::KeyMode::Drop(excluded)
        }
    };
    let parser = match parser_stage {
        Some(stage) => Some(reduced_parser(stage, unwrap_label, &mode)?),
        None => None,
    };
    let lowered = metadata_filter_flags(pipeline);
    for (i, expr) in &filters {
        let mut names: Vec<&str> = Vec::new();
        pulsus_logql::for_each_label_filter(expr, |filter| match filter {
            LabelFilterExpr::Match(m) => names.push(m.name.as_str()),
            LabelFilterExpr::Compare { name, .. } | LabelFilterExpr::Ip { name, .. } => {
                names.push(name.as_str())
            }
            LabelFilterExpr::And(..) | LabelFilterExpr::Or(..) => {}
        });
        if names.iter().any(|n| REDUCED_UNKEYED_NAMES.contains(n)) {
            return None;
        }
        if lowered[*i] {
            continue;
        }
        let in_key = |name: &str| match &mode {
            sql::KeyMode::Keep(l) => name == ERROR_LABEL || l.iter().any(|k| k == name),
            sql::KeyMode::Drop(_) => name != unwrap_label && !named.iter().any(|k| k == name),
        };
        if !names.iter().all(|n| in_key(n)) {
            return None;
        }
    }
    let key_stages: Vec<Stage> = pipeline
        .iter()
        .zip(&lowered)
        .filter(|(stage, lowered)| !matches!(stage, Stage::LineFilter(_)) && !**lowered)
        .map(|(stage, _)| stage.clone())
        .collect();
    Some(sql::ReducedUnwrap {
        reducer: op,
        quantile,
        label: unwrap_label.to_string(),
        conversion,
        mode,
        key_stages,
        todays_route: ClientAgg {
            pipeline: pipeline.to_vec(),
            value: ClientValue::Unwrap,
            range_op: op,
            param: quantile,
            absent_labels: Vec::new(),
            grouping: grouping.map(|g| Box::new(g.clone())),
        },
        instant: false,
        parser,
    })
}

/// Issue #624, part 4b: the parser of a lowered `| unwrap`, as
/// [`sql::ReducedParser`], or `None` for today's route. `x` is the unwrapped
/// label and `mode` the key mode.
///
/// ```text
/// | json (bare)            keep mode only (D4); pk: the names of L
/// | json d="path", …       x a destination whose path is plain field segments;
///                          pk: the destinations in L (keep) or every one but x
///                          (drop), each one plain top-level field
/// | logfmt (bare)          keep mode only; pk: the fields of L
/// | logfmt d="src", …      x a destination whose source is one key; pk: the
///                          destinations and sources in L, or of every one but x
/// | regexp, | pattern      x a named group; pk: the groups in L, or every one but x
/// never                    a reserved or repeated destination; a key of pk that is
///                          x's source; an expression the count routes do not lower
/// ```
fn reduced_parser(
    stage: &ParserStage,
    unwrap_label: &str,
    mode: &sql::KeyMode,
) -> Option<sql::ReducedParser> {
    let keep: Option<&[String]> = match mode {
        sql::KeyMode::Keep(l) => Some(l.as_slice()),
        sql::KeyMode::Drop(_) => None,
    };
    // A name the key holds: in `L` (keep mode), or any but `x` (drop mode).
    let in_pk = |label: &str| match keep {
        Some(l) => l.iter().any(|n| n == label),
        None => label != unwrap_label,
    };
    let sanitised = |name: &str| {
        if super::pipeline::key_needs_sanitizing(name) {
            super::pipeline::sanitize_label_key(name)
        } else {
            name.to_string()
        }
    };
    match stage {
        ParserStage::Json { extractions } if extractions.is_empty() => {
            let kept = keep?;
            Some(sql::ReducedParser::Json {
                form: sql::UnwrapForm::Bare,
                keys: kept
                    .iter()
                    .map(|name| sql::UnwrapKeyLabel {
                        label: name.clone(),
                        source: name.clone(),
                    })
                    .collect(),
                x_path: vec![unwrap_label.to_string()],
            })
        }
        ParserStage::Json { extractions } => {
            let mut destinations: Vec<&str> =
                extractions.iter().map(|e| e.label.as_str()).collect();
            if destinations.iter().any(|d| is_reserved_key_name(d)) {
                return None;
            }
            destinations.sort_unstable();
            for (i, destination) in destinations.iter().enumerate() {
                let renamed = format!("{destination}_extracted");
                if destinations[i + 1..].iter().any(|o| o == destination)
                    || destinations.contains(&renamed.as_str())
                {
                    return None;
                }
            }
            let field_path = |expression: &str| -> Option<Vec<String>> {
                let segs = super::json_expr::parse_json_expr(expression).ok()?;
                segs.into_iter()
                    .map(|seg| match seg {
                        super::pipeline::JsonPathSeg::Field(f) if plain_path_segment(&f) => Some(f),
                        _ => None,
                    })
                    .collect()
            };
            let x_path = field_path(
                &extractions
                    .iter()
                    .find(|e| e.label == unwrap_label)?
                    .expression,
            )?;
            if x_path.is_empty() {
                return None;
            }
            let mut keys = Vec::new();
            for extraction in extractions
                .iter()
                .filter(|e| e.label != unwrap_label && in_pk(&e.label))
            {
                let path = field_path(&extraction.expression)?;
                let [source] = path.as_slice() else {
                    return None;
                };
                if *source == x_path[0] {
                    return None;
                }
                keys.push(sql::UnwrapKeyLabel {
                    label: extraction.label.clone(),
                    source: source.clone(),
                });
            }
            Some(sql::ReducedParser::Json {
                form: sql::UnwrapForm::Targeted,
                keys,
                x_path,
            })
        }
        ParserStage::Logfmt { extractions, .. } if extractions.is_empty() => {
            let kept = keep?;
            Some(sql::ReducedParser::Logfmt {
                names: kept.to_vec(),
                x_source: unwrap_label.to_string(),
                x_destination: None,
            })
        }
        ParserStage::Logfmt { extractions, .. } => {
            let mut sourced: Vec<(&str, String)> = Vec::new();
            for extraction in extractions {
                sourced.push((
                    extraction.label.as_str(),
                    super::logfmt_expr::parse_logfmt_expr(&extraction.expression).ok()?,
                ));
            }
            let mut xs = sourced.iter().filter(|(d, _)| *d == unwrap_label);
            let (_, x_source) = xs.next()?;
            if xs.next().is_some()
                || sanitised(x_source) != *x_source
                || !x_source
                    .bytes()
                    .all(|b| b > b' ' && b < 0x7f && b != b'"' && b != b'=')
            {
                return None;
            }
            let mut names: Vec<String> = Vec::new();
            for (destination, src) in sourced.iter().filter(|(d, _)| *d != unwrap_label) {
                if *src == *x_source || *destination == x_source.as_str() {
                    return None;
                }
                if in_pk(destination) {
                    names.push(destination.to_string());
                    names.push(src.clone());
                }
            }
            names.sort_unstable();
            names.dedup();
            Some(sql::ReducedParser::Logfmt {
                names,
                x_source: x_source.clone(),
                x_destination: Some(unwrap_label.to_string()),
            })
        }
        ParserStage::Regexp(pattern) | ParserStage::Pattern(pattern) => {
            let (parser, named): (sql::CaptureParser, Vec<(String, usize)>) = match stage {
                ParserStage::Regexp(_) => {
                    super::predicate::regexp_group_columns(pattern, &[]).ok()?;
                    let re = super::pipeline::compile_regex_as_database(pattern).ok()?;
                    (
                        sql::CaptureParser::Regexp,
                        re.capture_names()
                            .enumerate()
                            .filter_map(|(index, name)| Some((name?.to_string(), index)))
                            .collect(),
                    )
                }
                _ => {
                    super::predicate::pattern_group_columns(pattern, &[]).ok()?;
                    (
                        sql::CaptureParser::Pattern,
                        super::pipeline::pattern_capture_names(pattern)
                            .ok()?
                            .into_iter()
                            .enumerate()
                            .map(|(i, name)| (name, i + 1))
                            .collect(),
                    )
                }
            };
            let x_index = named.iter().find(|(n, _)| sanitised(n) == unwrap_label)?.1;
            let groups = named
                .into_iter()
                .filter(|(n, _)| sanitised(n) != unwrap_label && in_pk(&sanitised(n)))
                .collect();
            Some(sql::ReducedParser::Capture {
                parser,
                pattern: pattern.clone(),
                groups,
                x_index,
            })
        }
    }
}

/// The range step's rules for one range aggregation (issue #507): what the
/// reference's sample extractor does to a line's labels beyond the range
/// aggregation's own grouping. Derived from the plan's existing fields, so no
/// plan shape changes.
///
/// ```text
/// sum by (L) (count_over_time(...))      parent_sum = by (L)
/// sum (rate(...))                        parent_sum = by ()   (a singleton)
/// max by (L) (count_over_time(...))      parent_sum = none    (not a sum)
/// sum by (L) (avg_over_time(...) by (M)) parent_sum = none    (own grouping)
/// ```
///
/// `parent_sum` is the reference handing a parent `sum`'s grouping to the
/// range step (`pkg/logql/syntax/ast.go:1612-1642 @ v3.7.4`); `hints` is the
/// reference's parser hints over the grouping the sample extractor receives
/// (`pkg/logql/log/parser_hints.go:145-189`, built at
/// `pkg/logql/log/metrics_extraction.go:66-68` and `:162-168`), reduced to
/// the two reserved names.
pub(in crate::logql) fn range_step_rules(
    op: RangeAggOp,
    pipeline: &[Stage],
    own: Option<&RangeGrouping>,
    vector_aggs: &[VectorAggSpec],
) -> RangeStepRules {
    let unwrap_label = pipeline.iter().find_map(|stage| match stage {
        Stage::Unwrap(u) => Some(u.label.as_str()),
        _ => None,
    });
    let parent = parent_sum_grouping(op, own.is_some(), vector_aggs);
    // The grouping the extractor receives: (names, without, needs no labels).
    let (mut groups, mut without, mut no_labels): (Vec<&str>, bool, bool) = match (own, parent) {
        (Some(RangeGrouping::Singleton), _) | (None, Some(None)) => (Vec::new(), false, true),
        (Some(RangeGrouping::By(names)), _) => {
            (names.iter().map(String::as_str).collect(), false, false)
        }
        (Some(RangeGrouping::Without(names)), _) => {
            (names.iter().map(String::as_str).collect(), true, false)
        }
        (None, Some(Some(g))) => match g.kind {
            GroupingKind::By if g.labels.is_empty() => (Vec::new(), false, true),
            GroupingKind::By => (g.labels.iter().map(String::as_str).collect(), false, false),
            GroupingKind::Without => (g.labels.iter().map(String::as_str).collect(), true, false),
        },
        (None, None) => (Vec::new(), false, false),
    };
    if matches!(op, RangeAggOp::AbsentOverTime) {
        no_labels = true;
    }
    if let Some(label) = unwrap_label
        && (groups.is_empty() || without)
    {
        // The reference's unwrap extractor rewrites an empty or `without`
        // grouping into a `without` naming the unwrapped label
        // (`pkg/logql/log/metrics_extraction.go:162-166 @ v3.7.4`).
        without = true;
        groups.push(label);
    }
    // A required name matches with or without `_extracted`
    // (`pkg/logql/log/parser_hints.go:207-215 @ v3.7.4`).
    let names_required = |name: &str| {
        stages_require(op, pipeline, name)
            || groups
                .iter()
                .chain(unwrap_label.iter())
                .any(|g| hint_names(g, name))
    };
    let hint_list_empty =
        groups.is_empty() && unwrap_label.is_none() && !stages_require_any(op, pipeline);
    let active = if no_labels {
        !hint_list_empty
    } else {
        !(without || groups.is_empty())
    };
    RangeStepRules {
        parent_sum: parent_sum_rules(op, own.is_some(), vector_aggs, unwrap_label),
        hints: ParserHints {
            active,
            requires_error: active && names_required(ERROR_LABEL),
            requires_preserve: active && names_required(PRESERVE_ERROR_LABEL),
            no_labels: no_labels && hint_list_empty,
        },
    }
}

/// The grouping of a `sum` directly above the range aggregation, when the
/// reference hands it to the range step (`canInjectVectorGrouping`,
/// `pkg/logql/syntax/ast.go:1632-1642 @ v3.7.4`): `Some(None)` for a bare `sum`
/// (whose empty grouping the reference treats as a singleton),
/// `Some(Some(g))` for `sum by`/`sum without`, `None` when nothing is handed.
pub(in crate::logql) fn parent_sum_grouping(
    op: RangeAggOp,
    has_own: bool,
    vector_aggs: &[VectorAggSpec],
) -> Option<Option<&Grouping>> {
    match vector_aggs.last() {
        Some((VectorAggOp::Sum, grouping, _))
            if !has_own
                && matches!(
                    op,
                    RangeAggOp::CountOverTime
                        | RangeAggOp::BytesOverTime
                        | RangeAggOp::BytesRate
                        | RangeAggOp::SumOverTime
                        | RangeAggOp::Rate
                ) =>
        {
            Some(grouping.as_ref())
        }
        _ => None,
    }
}

/// [`ParentSum`] for a range aggregation, allocation-free (issue #507): the
/// `variants(...)` sub-states call it per variant, where every allocation is
/// charged.
pub(in crate::logql) fn parent_sum_rules(
    op: RangeAggOp,
    has_own: bool,
    vector_aggs: &[VectorAggSpec],
    unwrap_label: Option<&str>,
) -> Option<ParentSum> {
    let grouping = parent_sum_grouping(op, has_own, vector_aggs)?;
    let keeps = |name: &str| match grouping {
        None => false,
        Some(g) => match g.kind {
            GroupingKind::By => g.labels.iter().any(|l| l == name),
            GroupingKind::Without => !g.labels.iter().any(|l| l == name),
        },
    };
    Some(ParentSum {
        keeps_error: keeps(ERROR_LABEL),
        keeps_preserve: keeps(PRESERVE_ERROR_LABEL),
        keeps_unwrapped: unwrap_label.is_some_and(|label| {
            grouping
                .is_some_and(|g| g.kind == GroupingKind::By && g.labels.iter().any(|l| l == label))
        }),
    })
}

/// The reference's hint list: a required label ending `_extracted` also
/// requires the name without the suffix.
fn hint_names(required: &str, name: &str) -> bool {
    required == name || required.strip_suffix("_extracted") == Some(name)
}

/// Whether any stage requires any label at all (the hint list's emptiness,
/// which decides the hints for a query that needs no labels).
fn stages_require_any(op: RangeAggOp, pipeline: &[Stage]) -> bool {
    let mut any = false;
    each_required_label(op, pipeline, &mut |_| any = true);
    any
}

/// Whether the pipeline's stages require `name` (issue #507).
fn stages_require(op: RangeAggOp, pipeline: &[Stage], name: &str) -> bool {
    let mut found = false;
    each_required_label(op, pipeline, &mut |label| found |= hint_names(label, name));
    found
}

/// The labels the reference's stages require
/// (`pkg/logql/log/pipeline.go:351-358 @ v3.7.4`), after its optimiser has
/// removed the `line_format` stages a metric query does not need
/// (`pkg/logql/optimize.go:53-110`): label filters (a `=~` whose pattern is
/// the match-all `.*` or empty is a no-op filter and requires nothing,
/// `pkg/logql/log/label_filter.go:360-368`), `label_format` sources and
/// template fields (`pkg/logql/log/fmt.go:436-446`), `line_format` template
/// fields (`pkg/logql/log/fmt.go:260-316`), and `ip()` filters
/// (`pkg/logql/log/ip.go:113-115`). Templates are handed to
/// `each` as their field names via [`super::template::names_field`], so
/// `each` sees the reserved names only.
fn each_required_label(op: RangeAggOp, pipeline: &[Stage], each: &mut dyn FnMut(&str)) {
    use super::template::{TemplateKind, names_field};
    let keeps_line_format = |at: usize| {
        matches!(op, RangeAggOp::BytesOverTime | RangeAggOp::BytesRate)
            || pipeline[at..]
                .iter()
                .any(|s| matches!(s, Stage::Parser(_) | Stage::Unpack | Stage::LineFilter(_)))
    };
    for (at, stage) in pipeline.iter().enumerate() {
        match stage {
            Stage::LabelFilter(expr) => {
                pulsus_logql::for_each_label_filter(expr, |filter| match filter {
                    LabelFilterExpr::Match(m) => {
                        let match_all = m.op == MatchOp::Re
                            && matches!(m.value.as_str(), "" | ".*" | "(.*)" | "(?:.*)");
                        if !match_all {
                            each(&m.name);
                        }
                    }
                    LabelFilterExpr::Compare { name, .. } | LabelFilterExpr::Ip { name, .. } => {
                        each(name)
                    }
                    LabelFilterExpr::And(..) | LabelFilterExpr::Or(..) => {}
                });
            }
            Stage::LabelFormat(fmts) => {
                for label_fmt in fmts {
                    match label_fmt {
                        pulsus_logql::LabelFmt::Rename { src, .. } => each(src),
                        pulsus_logql::LabelFmt::Template { tmpl, .. } => {
                            for reserved in [ERROR_LABEL, PRESERVE_ERROR_LABEL] {
                                if names_field(tmpl, TemplateKind::Label, reserved) {
                                    each(reserved);
                                }
                            }
                        }
                    }
                }
            }
            Stage::LineFormat(tmpl) if keeps_line_format(at) => {
                for reserved in [ERROR_LABEL, PRESERVE_ERROR_LABEL] {
                    if names_field(tmpl, TemplateKind::Line, reserved) {
                        each(reserved);
                    }
                }
            }
            _ => {}
        }
    }
}

/// `force_client` (issue #221): `true` ONLY for the `variants(...)` scan
/// plan — the routing decision becomes `Raw` with its own named reason and
/// `client` is always `Some`, so the multi-extractor scan reads raw
/// `log_samples` and never the rollup table (which cannot serve unwraps,
/// per-variant `[range]` windows, or the common pipeline). Both
/// pre-existing call sites pass `false`, so every existing plan/SQL
/// snapshot is byte-identical.
pub(in crate::logql) fn metric_plan(
    metric_expr: &MetricExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
    force_client: bool,
) -> Result<MetricPlan, ReadError> {
    // `0.is_multiple_of(_)` is trivially `true`, which would otherwise let
    // a zero step reach the routing decision below and pick rollup, then
    // render `intDiv(bucket_ns, 0)` — undefined in ClickHouse. The raw
    // fallback's own `intDiv(timestamp_ns, 0)` bucketing is equally
    // invalid, so this is checked before *any* routing choice is made,
    // making `intDiv(_, 0)` structurally unreachable regardless of what
    // request-level validation #13 later adds (task-manager resolution #4
    // on issue #12: "defense in depth, one cheap branch").
    if let QuerySpec::Range { step_ns: 0, .. } = params.spec {
        return Err(ReadError::InvalidStep);
    }

    let (base, raw_vector_aggs) = unwrap_vector_aggs(metric_expr);
    let MetricExpr::Range {
        op,
        range,
        param,
        grouping: range_grouping,
    } = base
    else {
        // `plan_metric_expr`/`build_metric_node` route every
        // `Literal`/`Binary`-bottomed expression to the node tree, so the
        // base reaching `metric_plan` is structurally always `Range`.
        unreachable!("metric_plan is only called on Vector-chains bottoming at MetricExpr::Range")
    };
    let range: &LogRange = &*effective_range(range)?;
    let vector_aggs = parse_vector_agg_params(
        &raw_vector_aggs,
        matches!(params.spec, QuerySpec::Range { .. }),
    )?;

    // Issue M6-10: metric pipelines now execute in-engine. Classify the
    // query into the SQL-aggregated mode (the four count/bytes ops,
    // un-piped beyond line filters — byte-identical plans, rollup
    // auto-routing preserved) vs the client-aggregated mode (any
    // beyond-line-filter pipeline stage, any unwrap, or any of the new
    // over-time ops — full-window raw scan, complete-or-error).
    let pipeline = &range.selector.pipeline;
    let has_beyond_line_filter = metric_pipeline_construct(pipeline).is_some();
    // Issue #544: what `metric_pipeline_construct` would have answered
    // before a structured-metadata label filter could compile into the
    // statement. The two differ exactly when the lowering is what removed
    // the client stage, which is the condition the restored stage is
    // stored under.
    let metadata_filters = compile_metadata_label_filters(pipeline);
    let has_beyond_line_filter_unlowered = metadata_filters.is_some() || has_beyond_line_filter;
    let has_unwrap = pipeline.iter().any(|s| matches!(s, Stage::Unwrap(_))) ||
        // Defense in depth: the parser only emits the pipeline
        // `Stage::Unwrap` form and always leaves `LogRange::unwrap`
        // `None`.
        range.unwrap.is_some();

    // Unwrap arity — mirrors the oracle's parse errors verbatim
    // ("invalid aggregation X with/without unwrap", probed live).
    let requires_unwrap = matches!(
        op,
        RangeAggOp::SumOverTime
            | RangeAggOp::AvgOverTime
            | RangeAggOp::MinOverTime
            | RangeAggOp::MaxOverTime
            | RangeAggOp::StddevOverTime
            | RangeAggOp::StdvarOverTime
            | RangeAggOp::QuantileOverTime
            | RangeAggOp::FirstOverTime
            | RangeAggOp::LastOverTime
            | RangeAggOp::RateCounter
    );
    let forbids_unwrap = matches!(
        op,
        RangeAggOp::CountOverTime | RangeAggOp::BytesRate | RangeAggOp::BytesOverTime
    );
    if requires_unwrap && !has_unwrap {
        return Err(ReadError::PipelineInvalid {
            reason: format!("invalid aggregation {op} without unwrap"),
        });
    }
    if forbids_unwrap && has_unwrap {
        return Err(ReadError::PipelineInvalid {
            reason: format!("invalid aggregation {op} with unwrap"),
        });
    }
    // Issue #344: the range aggregation's own `by`/`without`, normalized
    // once here so the per-row projection is not re-deriving it. The
    // parser has already refused it on the seven ops the reference
    // refuses it on, so `Some` implies one of the eight.
    let own_grouping = range_grouping
        .as_ref()
        .map(|g| Box::new(RangeGrouping::from_ast(g)));
    // Issue #624, part 4 (F3): the reference reduces `sum_over_time` and
    // `rate` over an unwrapped range under a parent `sum` with no grouping of
    // their own on the sum's merged series (`canInjectVectorGrouping`,
    // `pkg/logql/syntax/ast.go:1612-1642 @ v3.7.4`), so today's route takes
    // the parent's grouping as the range aggregation's own.
    let grouping = match &own_grouping {
        Some(g) => Some(g.clone()),
        None if has_unwrap && matches!(op, RangeAggOp::SumOverTime | RangeAggOp::Rate) => {
            parent_sum_grouping(*op, false, &vector_aggs).map(|parent_grouping| {
                Box::new(match parent_grouping {
                    None => RangeGrouping::Singleton,
                    Some(g) => RangeGrouping::from_ast(g),
                })
            })
        }
        None => None,
    };
    let quantile = match (op, param) {
        (RangeAggOp::QuantileOverTime, Some(raw)) => {
            Some(parse_plan_number(raw, format_args!("quantile parameter"))?)
        }
        (RangeAggOp::QuantileOverTime, None) => {
            // The parser requires the parameter; re-checked for
            // programmatically-built ASTs.
            return Err(ReadError::PipelineInvalid {
                reason: "quantile_over_time requires a quantile parameter".to_string(),
            });
        }
        _ => None,
    };

    let client_only_op = requires_unwrap || matches!(op, RangeAggOp::AbsentOverTime);
    // Issue #227: EVERY range query is now client-aggregated with Loki's
    // sliding windows — the un-piped count/bytes/rate rollup fast-path is
    // retired for range reads (the 5s rollup cannot reproduce Loki's
    // per-event `(t-range, t]` boundary; only raw `log_samples` can).
    // Instant queries keep their existing routing (rollup/SQL-raw).
    let is_range = matches!(params.spec, QuerySpec::Range { .. });
    // Issue #344: a grouping is a client-path trigger in its own right.
    // Today it is subsumed — all eight ops that admit a grouping also
    // REQUIRE unwrap, so `client_only_op` is already true — but the
    // grouping is carried ON `ClientAgg`, so if that ever stopped holding
    // the SQL-aggregated path would silently drop the clause and return
    // the ungrouped answer. Naming it here makes that unrepresentable
    // instead of incidental.
    let has_grouping = grouping.is_some();
    // Issue #544: built under the UNLOWERED condition, then taken only
    // when the lowered one also holds. The unlowered condition is the
    // weaker of the two, so one construction serves both answers and the
    // restored stage is the same object the plan would have carried.
    let client_full = if force_client
        || has_beyond_line_filter_unlowered
        || has_unwrap
        || client_only_op
        || is_range
        || has_grouping
    {
        let value = if has_unwrap {
            ClientValue::Unwrap
        } else if matches!(op, RangeAggOp::BytesRate | RangeAggOp::BytesOverTime) {
            ClientValue::Bytes
        } else {
            ClientValue::Count
        };
        let absent_labels = if matches!(op, RangeAggOp::AbsentOverTime) {
            range
                .selector
                .selector
                .matchers
                .iter()
                .filter(|m| m.op == MatchOp::Eq)
                .map(|m| (m.name.clone(), m.value.clone()))
                .collect()
        } else {
            Vec::new()
        };
        Some(ClientAgg {
            pipeline: pipeline.clone(),
            value,
            range_op: *op,
            param: quantile,
            absent_labels,
            grouping,
        })
    } else {
        None
    };
    let client = if force_client
        || has_beyond_line_filter
        || has_unwrap
        || client_only_op
        || is_range
        || has_grouping
    {
        client_full.clone()
    } else {
        None
    };

    // Issue #343: `offset d` evaluates the range selector over
    // `(T - d - range, T - d]` — the WHOLE time domain moves back by `d`,
    // measured against the pinned v3.7.4 container (3 old lines vs 7 recent
    // ones, with a `[70m]` control proving the window moved rather than the
    // data being absent).
    //
    // `offset 0s` is the identity, so an absent offset and a zero one are
    // the same window — `unwrap_or(0)` rather than a branch.
    let offset_ns = range.offset_ns.unwrap_or(0);
    // Issue #227 review round 2: VALIDATE the client-controlled `[range]`
    // duration at this boundary. Everything downstream carries the validated
    // `i64` — no `as i64` narrowing of client input exists past this line.
    let range_ns = validate_duration_ns(range.range.as_nanos(), "range selector")?;

    // Issue #227: `start_ns` is the (range-widened) SCAN lower bound;
    // `grid_start_ns` is the start-anchored emit grid's first point. Both
    // paths reproduce Loki: the window `(t-range, t]` is re-evaluated at
    // `t ∈ {grid_start + k·step ≤ end}`, so the scan must reach back a full
    // `range` before `grid_start`. `rate_window_ns = range` (never `step`)
    // is the `rate([1m]) ≠ rate([10m])` fix.
    //
    // Issue #343: every bound below is the OFFSET-SHIFTED evaluation
    // domain (`shift_by_offset`), so the scan, the partition months and
    // the emit grid all move together. The emitted point TIMESTAMPS are
    // put back on the caller's grid by `MetricPlan::offset_ns` (Loki
    // v3.7.4 `pkg/logql/range_vector.go` does exactly this: it starts the
    // iterator at `start-offset` and reports `current + offset`).
    // The SINGLE decision point for a shift that leaves the representable
    // timestamp axis (issue #343): on `None` from either bound, substitute
    // the degenerate empty evaluation domain and raise `empty_domain`.
    // Everything after this — SQL, routing, client window, probes — is
    // built from the substituted bounds unchanged, so a consumer that
    // never reads the flag still produces nothing.
    let (start_ns, scan_lower, end_ns, step_ns, grid_start_ns, rate_window_ns, empty_domain) =
        match params.spec {
            QuerySpec::Instant { at_ns } => match shift_by_offset(at_ns, offset_ns) {
                Some(at_ns) => {
                    let (start, lower) = widen_scan_start(at_ns, range_ns);
                    (start, lower, at_ns, None, start, Some(range_ns), false)
                }
                None => (
                    EMPTY_DOMAIN_GRID_START_NS,
                    ScanLowerBound::Exclusive,
                    EMPTY_DOMAIN_END_NS,
                    None,
                    EMPTY_DOMAIN_GRID_START_NS,
                    Some(range_ns),
                    true,
                ),
            },
            QuerySpec::Range {
                start_ns,
                end_ns,
                step_ns,
            } => {
                // Validate the client `step` at the same boundary as `[range]`
                // (issue #227 review round 2), so the whole evaluator works over
                // in-domain durations only: every later `step as i128` /
                // `step_ns > i64::MAX` guard is then provably never taken.
                // Ahead of the shift on purpose: a bad step is a 400 whether or
                // not the offset moves the window off the axis.
                let step = validate_duration_ns(step_ns, "step")?;
                match (
                    shift_by_offset(start_ns, offset_ns),
                    shift_by_offset(end_ns, offset_ns),
                ) {
                    (Some(start_ns), Some(end_ns)) => {
                        let (scan_start, lower) = widen_scan_start(start_ns, range_ns);
                        (
                            scan_start,
                            lower,
                            end_ns,
                            Some(step),
                            start_ns,
                            Some(range_ns),
                            false,
                        )
                    }
                    _ => (
                        EMPTY_DOMAIN_GRID_START_NS,
                        ScanLowerBound::Exclusive,
                        EMPTY_DOMAIN_END_NS,
                        Some(step),
                        EMPTY_DOMAIN_GRID_START_NS,
                        Some(range_ns),
                        true,
                    ),
                }
            }
        };

    let normalized = normalize_matchers(&range.selector.selector)?;
    let months = months_overlapping(start_ns, end_ns);
    let stage1_sql = super::sql::stage1(
        ctx.tenant,
        ctx.streams_idx,
        &months,
        &normalized.positive_branches,
        &normalized.negative_branches,
    );
    let probes = build_probes(ctx, &months, &normalized.probe_keys);

    let extra_predicates = compile_line_filters(&range.selector.pipeline)?;

    // Issue #507 (W2), widened by issue #624: **the clean bucketed shape
    // lowers the aggregation into the statement.** The read returns one row
    // per `(fingerprint, grid point, structured_metadata)` instead of one row
    // per log line, so the plan carries no client aggregation at all and
    // `super::exec`'s range arm reads the counts.
    //
    // Every condition below is the fold model's
    // (`super::compile::RangeAggLower::capability` and
    // `WindowLower::capability`), restated here because the routing
    // decision is taken before any fold runs:
    //
    //   the reducer is one of the four that accumulate INTEGERS
    //   nothing in the pipeline beyond a pushable line filter
    //   step > 0, and `grid_start - step` is representable
    //
    // **Any range.** At a range equal to the step, #507's statement gives
    // each line the one grid point whose window holds it. At any other range
    // the sliding statement (`super::sql::metric_range_sliding`) gives each
    // line the grid indexes `[lo, hi]` whose windows `(g - range, g]` hold
    // it, sums +/- deltas cumulatively and expands each run to its grid
    // points — exact at every range and step (issue #624; the argument is at
    // `super::predicate::sliding_cover`).
    //
    // **Issue #624, part 2: stages that read only labels.** A pipeline
    // whose every stage [`label_only_pipeline`] admits lowers too: the
    // statement counts the rows of each `(fingerprint, structured_metadata)`
    // group, and the stages run once per group in the engine, through the
    // same pipeline today's route runs per line. `absent_over_time` lowers
    // with them: the statement's count rows say which windows hold a line.
    // Issue #624, part 3a: a counting reducer after one `regexp` stage, which
    // the statement runs; its captures join the group key.
    // Issue #624, part 3c (D7): under the reference's no-label hints the
    // `json`, `logfmt`, `pattern` and `unpack` stages do nothing, so the
    // statement counts as part 2's and the fold skips them.
    //
    // Issue #624, part 5: an instant query whose plan is client-aggregated is
    // offered the same lowerings at one grid point — `step = range` and
    // `grid_start = end = at` — so its window `(at - range, at]` is the
    // instant's. `lowerable` and `(lower_step, lower_grid_start)` are what
    // every lowering below tests.
    let lowers_instant = !is_range && !force_client && !empty_domain && client.is_some();
    let lowerable = is_range || lowers_instant;
    let (lower_step, lower_grid_start) = if is_range {
        (step_ns, grid_start_ns)
    } else {
        (Some(range_ns), end_ns)
    };
    let lower_grid_fits = match lower_step {
        Some(step) => {
            let step = step.get();
            step > 0 && lower_grid_start.checked_sub(step).is_some()
        }
        None => false,
    };
    let no_label_parsers = lowerable
        && !force_client
        && range_step_rules(*op, pipeline, None, &vector_aggs)
            .hints
            .no_labels
        && no_label_pipeline(pipeline, *op);
    let regexp = if lowerable && !force_client && !no_label_parsers {
        regexp_count_route(pipeline, *op, &vector_aggs)
    } else {
        None
    };
    // Issue #624, part 3b: a counting reducer after one `| json` stage,
    // whose key labels the statement reads.
    let json = if lowerable && !force_client && regexp.is_none() && !no_label_parsers {
        json_count_route(pipeline, *op, &vector_aggs)
    } else {
        None
    };
    // Issue #624, part 3d: a counting reducer after one `| logfmt` stage,
    // whose relevant fields the statement sends.
    let logfmt =
        if lowerable && !force_client && regexp.is_none() && json.is_none() && !no_label_parsers {
            logfmt_count_route(pipeline, *op, &vector_aggs)
        } else {
            None
        };
    let bucketed_range = lowerable
        && !force_client
        && (!has_beyond_line_filter
            || label_only_pipeline(pipeline, *op)
            || no_label_parsers
            || regexp.is_some()
            || json.is_some()
            || logfmt.is_some())
        && !has_unwrap
        // Implied by the reducer set below — none of the five requires
        // `| unwrap` — but named so that a future change to
        // `requires_unwrap` disables the lowering rather than silently
        // widening it.
        && !requires_unwrap
        && matches!(
            op,
            RangeAggOp::CountOverTime
                | RangeAggOp::BytesOverTime
                | RangeAggOp::Rate
                | RangeAggOp::BytesRate
                | RangeAggOp::AbsentOverTime
        )
        // A range aggregation's own `by`/`without` is carried on
        // `ClientAgg` and nothing on this path applies it. The parser
        // already refuses a grouping on all four reducers
        // (`RangeAggOp::allows_grouping`), so this is unreachable today —
        // read it as the assertion that makes that unreachability a
        // compile-time fact rather than a parser convention.
        && client.as_ref().is_none_or(|c| c.grouping.is_none())
        && lower_grid_fits;
    // Issue #624, part 2: a lowered plan with stages to run per group, or
    // `absent_over_time`, carries today's aggregation for its fold and its
    // fallbacks.
    let staged =
        bucketed_range && (has_beyond_line_filter || matches!(op, RangeAggOp::AbsentOverTime));
    let client = if bucketed_range { None } else { client };

    // Issue #624, part 4: the eleven `| unwrap` reducers, reduced in the
    // database at any range and step (and, part 5, at an instant's one grid
    // point); since part 4b also after one parser.
    let reduced = if lowerable && !force_client && !bucketed_range && has_unwrap && lower_grid_fits
    {
        reduced_unwrap_route(
            *op,
            pipeline,
            client.as_ref().and_then(|c| c.grouping.as_deref()),
            quantile,
        )
        .map(|mut reduced| {
            reduced.instant = lowers_instant;
            reduced
        })
    } else {
        None
    };
    let client = if reduced.is_some() { None } else { client };
    // Issue #624, part 5: an instant query that lowered is planned at its one
    // grid point.
    let instant_lowered = lowers_instant && (bucketed_range || reduced.is_some());
    let (step_ns, grid_start_ns) = if instant_lowered {
        (lower_step, lower_grid_start)
    } else {
        (step_ns, grid_start_ns)
    };
    // Any pipeline stage forces the raw route: the rollup table
    // (`log_metrics_<res>`) has no `body` to re-filter and no
    // `structured_metadata`. A plan whose `client` is set is client-
    // aggregated and always raw, under its own named reason (issue M6-10).
    //
    // A range read reaches the rollup only through
    // [`super::rollup::rollup_route`] (issue #614), whose rule is exactness:
    // every range plan that reaches the last `match` below has `client`
    // set, so that match's range arms are unreachable. Why the buckets
    // answer exactly is `sql::metric_range_rollup`'s doc, and which
    // shapes they answer is `rollup_route`'s.
    //
    // `Instant` is matched *first* in that `match`, ahead of the
    // line-filter/resolution checks: an instant query's reason must always
    // be exactly "raw: instant query", never shadowed by another raw reason
    // it also satisfies (code review fix, issue #12: an instant query that
    // also carries a line filter, or runs with `rollup_res_ns == 0`, must
    // still report "raw: instant query", not "raw: line filter present" or
    // "raw: rollup resolution not configured").
    let routing = if force_client {
        RoutingDecision {
            chosen: RouteChoice::Raw,
            reason: "raw: variants single-pass multi-extractor scan".to_string(),
        }
    } else if client.is_some() {
        // Issue #227: a plain (un-piped, non-unwrap) range aggregation now
        // reads raw and slides — name it distinctly from the pipeline/unwrap
        // client path so `X-Pulsus-Explain` stays truthful.
        let reason = if is_range && !(has_beyond_line_filter || has_unwrap || client_only_op) {
            "raw: sliding-window range aggregation (issue #227)".to_string()
        } else {
            "raw: client-side pipeline/unwrap aggregation".to_string()
        };
        RoutingDecision {
            chosen: RouteChoice::Raw,
            reason,
        }
    } else if reduced.is_some() {
        RoutingDecision {
            chosen: RouteChoice::Raw,
            reason: "raw: unwrapped range aggregation in the database (issue #624)".to_string(),
        }
    } else if let Some(reason) = super::rollup::rollup_route(
        *op,
        pipeline,
        &vector_aggs,
        bucketed_range && is_range && reduced.is_none() && !staged && !empty_domain,
        ctx.rollup_res_ns,
        (grid_start_ns, step_ns, range_ns.get(), scan_lower),
    ) {
        RoutingDecision {
            chosen: RouteChoice::Rollup,
            reason,
        }
    } else if bucketed_range {
        // Issue #507 (W2). RAW: the rollup has no `structured_metadata`,
        // which is part of the output series identity unless
        // `rollup_route` admitted the plan above (issue #614).
        //
        // Issue #624: named by the statement that runs — #507's when the
        // range equals the step, the sliding statement otherwise.
        let equal = step_ns.is_some_and(|step| step.get() == range_ns.get());
        RoutingDecision {
            chosen: RouteChoice::Raw,
            reason: if staged && logfmt.is_some() {
                "raw: range aggregation in the database, logfmt fields and label stages over its rows (issue #624)"
                    .to_string()
            } else if staged && json.is_some() {
                "raw: range aggregation in the database, json key labels and label stages over its rows (issue #624)"
                    .to_string()
            } else if staged
                && regexp
                    .as_ref()
                    .is_some_and(|r| r.parser == sql::CaptureParser::Pattern)
            {
                "raw: range aggregation in the database, pattern captures and label stages over its rows (issue #624)"
                    .to_string()
            } else if staged && regexp.is_some() {
                "raw: range aggregation in the database, regexp captures and label stages over its rows (issue #624)"
                    .to_string()
            } else if staged {
                "raw: range aggregation in the database, label stages over its rows (issue #624)"
                    .to_string()
            } else if equal {
                "raw: bucketed range aggregation (issue #507)".to_string()
            } else {
                "raw: sliding range aggregation in the database (issue #624)".to_string()
            },
        }
    } else {
        match params.spec {
            QuerySpec::Instant { .. } => RoutingDecision {
                chosen: RouteChoice::Raw,
                reason: "raw: instant query".to_string(),
            },
            QuerySpec::Range { .. } if !extra_predicates.is_empty() => RoutingDecision {
                chosen: RouteChoice::Raw,
                reason: "raw: line filter present".to_string(),
            },
            QuerySpec::Range { .. } if ctx.rollup_res_ns == 0 => RoutingDecision {
                chosen: RouteChoice::Raw,
                reason: "raw: rollup resolution not configured".to_string(),
            },
            QuerySpec::Range { step_ns, .. } if step_ns.is_multiple_of(ctx.rollup_res_ns) => {
                RoutingDecision {
                    chosen: RouteChoice::Rollup,
                    reason: format!(
                        "rollup: step {step_ns} ns divisible by resolution {} ns",
                        ctx.rollup_res_ns
                    ),
                }
            }
            QuerySpec::Range { step_ns, .. } => RoutingDecision {
                chosen: RouteChoice::Raw,
                reason: format!(
                    "raw: step {step_ns} ns not a multiple of resolution {} ns",
                    ctx.rollup_res_ns
                ),
            },
        }
    };
    let rollup_eligible = matches!(routing.chosen, RouteChoice::Rollup);

    let is_bytes = matches!(op, RangeAggOp::BytesRate | RangeAggOp::BytesOverTime);
    // `rate_counter` divides its reset-aware increase by the window
    // seconds via the same `rate_window_ns` divisor as `rate`/`bytes_rate`.
    let is_rate = matches!(
        op,
        RangeAggOp::Rate | RangeAggOp::BytesRate | RangeAggOp::RateCounter
    );

    // Issue #286: the column pair is written OUT of the sealed
    // [`super::sql::MetricShape`], so "the set is fixed" is a property the
    // compiler holds rather than a convention this call site happens to
    // follow. The emitted strings are byte-identical to the four literals
    // this block spelled by hand before.
    let shape = if rollup_eligible {
        sql::MetricShape::rollup(is_bytes)
    } else {
        sql::MetricShape::raw(is_bytes)
    };
    let table = if rollup_eligible {
        ctx.rollup_table.to_string()
    } else {
        ctx.samples.to_string()
    };
    let value = match (reduced, staged) {
        (Some(value), _) => sql::MetricValue::Reduced(Box::new(value)),
        (None, true) => sql::MetricValue::Staged(Box::new(sql::StagedCount {
            shape,
            todays_route: client_full
                .clone()
                .expect("a lowered plan always builds today's aggregation"),
            regexp: regexp.clone(),
            json: json.clone(),
            logfmt: logfmt.clone(),
            instant: lowers_instant,
        })),
        (None, false) => sql::MetricValue::Shaped(shape),
    };
    // Issue #544: the lowering removed the client stage exactly when the
    // unlowered answer would have kept one and this plan has none. The
    // `has_unwrap` route cannot reach it — a metadata
    // filter after a parser does not lower at all, so the two
    // `has_beyond_line_filter` answers agree there.
    let lowering_removed_the_client_stage =
        has_beyond_line_filter_unlowered && !has_beyond_line_filter && client.is_none();

    Ok(MetricPlan {
        stage1_sql,
        streams_table: ctx.streams.to_string(),
        table,
        value,
        rollup: rollup_eligible,
        routing,
        extra_predicates,
        start_ns,
        scan_lower,
        end_ns,
        step_ns,
        grid_start_ns,
        range_ns,
        offset_ns,
        empty_domain,
        // Widening a boundary-validated positive `i64` to `u64` for
        // `apply_rate`'s divisor — provably lossless (issue #227 round 2).
        rate_window_ns: if is_rate {
            rate_window_ns.map(|ns| ns.as_u64())
        } else {
            None
        },
        op: *op,
        vector_aggs,
        client,
        probes,
        // Issue #544. The restored stage is `Some` exactly when the
        // lowering is what removed `client` — the instant
        // database-aggregated route and the bucketed range route — which
        // is the pair on which omitting a fragment would change the
        // ANSWER rather than the bytes. On the raw range route `client`
        // is still `Some` and re-filters, so there is nothing to restore.
        metadata_lowering: metadata_filters.map(|filters| {
            Box::new(MetadataLowering {
                stages: filters.stages,
                client_without_lowering: if lowering_removed_the_client_stage {
                    client_full
                } else {
                    None
                },
            })
        }),
    })
}

/// Widens a window's lower bound back by the `[range]` selector (Loki's
/// `(t-range, t]` lookback) and decides how the SQL predicate compares
/// against it (issue #227 review round 11). `checked_sub` is the crux:
///
/// * `Some(lo)` — the logical bound is representable, so the scan keeps
///   the reference's EXCLUSIVE `timestamp_ns > lo` — including a
///   legitimately-computed `lo == i64::MIN` (e.g. `start = i64::MIN + 1`,
///   `[1ns]`), where a sample stored at exactly `i64::MIN` is genuinely
///   outside the window.
/// * `None` — the subtraction UNDERFLOWED: the logical bound sits strictly
///   below `i64::MIN`, beneath every representable timestamp, so the
///   saturated `i64::MIN` is a VACUOUS bound and must render INCLUSIVELY
///   (`timestamp_ns >= i64::MIN`). The prior saturating form kept `>` and
///   silently dropped a sample stored at exactly `i64::MIN` that the
///   reference includes.
fn widen_scan_start(start_ns: i64, range_ns: ValidatedDuration) -> (i64, ScanLowerBound) {
    match start_ns.checked_sub(range_ns.get()) {
        Some(lo) => (lo, ScanLowerBound::Exclusive),
        None => (i64::MIN, ScanLowerBound::Inclusive),
    }
}

/// Moves one evaluation-domain instant back by `offset` ns (issue #343) —
/// ONCE, at the boundary, exactly as v3.7.4
/// `pkg/logql/range_vector.go:50-52` does (`start = start - offset;
/// end = end - offset`, tag `v3.7.4` /
/// `b318f2829f0ae2094ab3a1e90780450e9e4b03be`), so every comparison
/// downstream runs offset-free in the shifted domain and cannot forget it.
///
/// **SIGNED, and that is the whole point.** The reference accepts a
/// NEGATIVE offset and shifts the window FORWARD, into the future
/// (`rate({app="x"}[5m] offset -1h)` is a v3.7.4 **200**, returning empty
/// against a fixture with no future data). Written as an absolute-value
/// subtraction this reads correctly and silently evaluates the wrong
/// window for every negative offset — a quietly wrong time window, which
/// is the worst outcome this construct can produce. One subtraction, sign
/// included, is the reason this is a named function rather than an inline
/// `-`.
///
/// `checked_sub`, not `saturating_sub`. `None` means the shifted
/// evaluation domain has left the representable timestamp axis and the
/// query answers EMPTY. The reference's plain int64 subtraction WRAPS
/// there, relocating the window to an unrelated instant; saturating
/// CLAMPS, which is what shipped and what scanned from 1977-01-08 for a
/// 2026 query (`count_over_time({env="prod"}[2500000h] offset -2500000h)`
/// rendered `timestamp_ns > 223372036854775807`). The residual — the
/// handful of shapes where answering empty is not the exact answer either
/// — is ledgered as `offset-domain-edge-exact-arithmetic`.
///
/// There is still no new rejection surface: a domain-crossing offset is a
/// 200 answering empty, never a 400.
fn shift_by_offset(instant_ns: i64, offset_ns: i64) -> Option<i64> {
    instant_ns.checked_sub(offset_ns)
}

/// The grid lower bound of the DEGENERATE empty evaluation domain
/// substituted when [`shift_by_offset`] leaves the representable
/// timestamp axis (issue #343). Paired with [`EMPTY_DOMAIN_END_NS`],
/// `0 / -1` is the minimal pair with `end < grid_start`, which is what
/// makes [`super::window::grid_point_count`] return 0 and
/// `fence_intervals` return 0 (so `kmax = -1` and no grid point exists),
/// and what makes [`months_overlapping`] — which takes
/// `end_ns.max(start_ns)` — yield the single literal `'1970-01-01'`.
const EMPTY_DOMAIN_GRID_START_NS: i64 = 0;

/// The upper bound of the degenerate empty evaluation domain; see
/// [`EMPTY_DOMAIN_GRID_START_NS`].
const EMPTY_DOMAIN_END_NS: i64 = -1;

/// Unwraps every outer `MetricExpr::Vector` layer, returning the
/// innermost non-`Vector` expression and the aggregation chain (with raw
/// parameters) in outer-to-inner order (`sum by (svc) (avg(...))` yields
/// `[(Sum, Some(by(svc)), None)]` first, then deeper wrappers after).
fn unwrap_vector_aggs(expr: &MetricExpr) -> (&MetricExpr, Vec<RawVectorAggSpec<'_>>) {
    let mut aggs = Vec::new();
    let base = unwrap_vector_aggs_into(expr, &mut aggs);
    (base, aggs)
}

/// Fills `out` (cleared first) with borrowed handles — allocates only
/// when `out`'s capacity grows, so ONE buffer reused across a variants
/// query's variant loop is N-independent (issue #221, member M5). Depth
/// is parser-bounded (`MAX_DEPTH = 64`) for every parser-produced AST.
fn unwrap_vector_aggs_into<'a>(
    expr: &'a MetricExpr,
    out: &mut Vec<RawVectorAggSpec<'a>>,
) -> &'a MetricExpr {
    out.clear();
    // Issue #272: an ALLOCATION-FREE spine descent — one loop variable,
    // no `ChunkStack`, no heap on any path — so the only allocations in
    // this window remain `out`'s own growth.
    let descent = walk::descend_spine::<pulsus_logql::MetricScc, &'a MetricExpr>(
        pulsus_logql::MeNode::Expr(expr),
        |node| match node {
            pulsus_logql::MeNode::Expr(MetricExpr::Vector {
                op,
                grouping,
                param,
                ..
            }) => {
                out.push((*op, grouping.as_ref(), param.as_deref()));
                ControlFlow::Continue(())
            }
            // Every other `MetricExpr` ends the vector chain — the base.
            pulsus_logql::MeNode::Expr(e) => ControlFlow::Break(e),
            // Unreachable: the only `Continue` arm is `Expr(Vector)`,
            // whose sole child is an `Expr`; a `Var` node is reached only
            // by descending through `MetricExpr::Variants`, which the arm
            // above breaks at.
            pulsus_logql::MeNode::Var(_) => {
                unreachable!("descent breaks at `Variants` before its child")
            }
        },
    );
    match descent {
        walk::Descent::Broke(base) => base,
        // Unreachable: `Vector` always has arity 1, so descent cannot
        // exhaust while `f` continues. Not a `debug_assert` — a release
        // panic here is correct and this is not a `Drop` path.
        walk::Descent::Exhausted(_) => unreachable!("`Vector` always has exactly one child"),
    }
}

/// The number of sub-states (variants) a single `variants(...)` query may
/// declare — the DERIVED backstop (issue #221): the smallest
/// [`AggCaps::DEFAULT`] field, so every [`AggCaps::divided`] cap stays
/// ≥ 1 and the per-field TOTAL over sub-states remains exactly today's
/// single-query bound. Derived, not chosen.
///
/// Issue #236 deleted `AggCaps::series` (the mid-scan 500-group cap), so
/// the smallest field is no longer that 500: it is now
/// [`super::charge::MAX_TS_COLLISION_GROUP`] = **10 000**, a strictly
/// PERMISSIVE re-derivation in the direction the reference sits (which is
/// unbounded here — a recorded divergence,
/// `docs/benchmarks/logs-differential-ledger.md`).
pub const MAX_VARIANT_SUB_STATES: u64 = AggCaps::DEFAULT.min_field();

/// The COMMON pipeline the reference executes for a `variants(...)` scan:
/// everything BEFORE the first `Stage::Unwrap` (issue #221 Δ1). A
/// common-range `unwrap` and its post-`unwrap` label filters are dead
/// syntax inside `variants(...) of (...)` — the reference's common
/// extraction is `logRange.Left.Pipeline()`
/// (`pkg/logql/syntax/extractor.go:104 @ v3.7.4`), and its `Unwrap` is a
/// sibling field it never reads. The parser guarantees only label filters
/// follow `unwrap`, so the truncated prefix IS `Left`.
///
/// **The COMMON side has no bare/wrapped split** (issue #397): there is
/// one path here, so this truncation is unconditional. The split lives on
/// the VARIANT side only — see [`variant_tail`].
fn common_stages(pipeline: &[Stage]) -> &[Stage] {
    match pipeline.iter().position(|s| matches!(s, Stage::Unwrap(_))) {
        Some(i) => &pipeline[..i],
        None => pipeline,
    }
}

/// A **BARE** variant's own executable TAIL: its pipeline from its first
/// `Stage::Unwrap` (the unwrap plus the post-`unwrap` label filters the
/// reference honours — `ReduceAndLabelFilter(PostFilters)`); empty for
/// every non-unwrap reducer. Everything before it — that variant's own
/// selector, line filters, parsers, formatters — is dead syntax.
///
/// **Bare only** (issue #397). A variant wrapped in a vector aggregation
/// runs its WHOLE pipeline, so `build_variants_node` passes the pipeline
/// through untruncated instead of calling this. The reference's own type
/// switch is the rule: a bare `*RangeAggregationExpr` takes
/// `variantRangeAggExprExtractor`, which passes `nil` stages
/// (`pkg/logql/syntax/extractor.go:114`, `:186`, `:225 @ v3.7.4`);
/// anything else takes `variant.Extractors()` (`:128`), which builds the
/// full stage list.
fn variant_tail(pipeline: &[Stage]) -> &[Stage] {
    match pipeline.iter().position(|s| matches!(s, Stage::Unwrap(_))) {
        Some(i) => &pipeline[i..],
        None => &[],
    }
}

pub use variant_spec::VariantSpec;

mod variant_spec {
    use super::*;

    /// One variant's reducer, derived from the variant metric expression
    /// (issue #221). A **BARE** variant's own selector, line filters,
    /// parsers and formatters are DISCARDED (reference:
    /// `variantRangeAggExprExtractor` passes `nil` stages — live-probed);
    /// a variant wrapped in a vector aggregation keeps all of them and
    /// runs them after the common pipeline (issue #397).
    ///
    /// COMPILE-ENFORCED: every `VariantSpec` in existence was sized and
    /// charged, because the fields are private to this module and
    /// [`VariantSpec::try_new`] is the only constructor; and no
    /// per-variant owned payload can be built outside this module,
    /// because `try_new` takes borrowed inputs only. NOT
    /// compile-enforced: that no unrelated temporary is allocated before
    /// the charge — Rust cannot express that. That residual is policed by
    /// the `ALLOC_CALLS`/`TOTAL_BYTES` slope gates in
    /// `tests/logql_variants_alloc.rs` and narrowed by the census.
    #[derive(Debug, Clone, PartialEq)]
    pub struct VariantSpec {
        /// `__variant__`'s numeric source: the position in the source
        /// expression (`strconv.Itoa(i)` in the reference — plain
        /// decimal, no padding).
        index: usize,
        /// `client.pipeline` is this variant's TAIL: its unwrap tail
        /// alone when the variant is BARE (empty for every non-unwrap
        /// reducer), its WHOLE pipeline when the variant is wrapped in a
        /// vector aggregation (issue #397). Either way it is NEVER the
        /// common pipeline, which lives once in the scan plan's
        /// `client.pipeline`. exec runs `common ++ tail` through the
        /// [`super::super::variants::VariantArena`]; nothing may compile
        /// `client.pipeline` on its own.
        client: ClientAgg,
        /// This variant's OWN evaluation window (its `[range]`) on the
        /// SHARED grid. The SCAN window stays the common range's, so a
        /// wider variant range simply sees fewer rows (reference-probed).
        window: ClientWindow,
        /// `true` iff the instant window's lower bound UNDERFLOWED i64
        /// during widening ([`widen_scan_start`]) — the bound is then
        /// vacuous and compares inclusively, mirroring
        /// [`super::super::sql::ScanLowerBound::Inclusive`] on the scan
        /// path. Always `false` for a range window.
        instant_lower_inclusive: bool,
        rate_window_ns: Option<u64>,
        /// 0 or 1 outer vector aggregation with `__variant__` already
        /// injected into its grouping (BOTH `by` and `without`; under
        /// `without` this deliberately STRIPS it — the reference's
        /// observed behaviour) and the label list re-sorted.
        vector_aggs: Vec<VectorAggSpec>,
    }

    impl VariantSpec {
        /// The SOLE `VariantSpec` construction site in the crate. Order
        /// (normative, single body): size from borrowed inputs
        /// ([`super::super::variants::variant_spec_bytes`]) → charge
        /// (`charge_fanout_bytes`, a 422
        /// [`TooBroadReason::VariantSpecBytes`] on breach) → clone →
        /// construct. Allocates nothing before the charge returns `Ok`.
        /// The injected grouping list is sorted with `sort_unstable`
        /// (`sort` allocates a scratch buffer, `sort_unstable` does not).
        #[allow(clippy::too_many_arguments)]
        pub(crate) fn try_new(
            charged: &mut u64,
            cap: u64,
            index: usize,
            tail: &[Stage],
            selector: &StreamSelector,
            raw_aggs: &[RawVectorAggSpec<'_>],
            agg_chain: &MetricExpr,
            range_op: RangeAggOp,
            value: ClientValue,
            param: Option<f64>,
            is_range: bool,
            window: ClientWindow,
            instant_lower_inclusive: bool,
            rate_window_ns: Option<u64>,
            range_grouping: Option<&Grouping>,
        ) -> Result<Self, ReadError> {
            let is_absent = matches!(range_op, RangeAggOp::AbsentOverTime);
            let bytes = super::super::variants::variant_spec_bytes(
                tail,
                selector,
                is_absent,
                range_grouping,
                agg_chain,
            );
            crate::logql::variants::charge_fanout_bytes(charged, bytes, cap).map_err(
                |(bytes, cap)| {
                    ReadError::QueryTooBroad(TooBroadReason::VariantSpecBytes { bytes, cap })
                },
            )?;
            // Charged — the clones below are what the charge paid for.
            let mut vector_aggs = parse_vector_agg_params(raw_aggs, is_range)?;
            for (_, grouping, _) in &mut vector_aggs {
                // `__variant__` is injected into the grouping for BOTH
                // `by` and `without` (under `without` this deliberately
                // STRIPS it), creating `by (__variant__)` when the
                // aggregation had none — the reference's non-nil default
                // `Grouping` (`mustNewVectorAggregationExpr`). Guarded
                // (issue #288): a variant that already groups
                // `by (__variant__)` must not gain a DUPLICATE entry —
                // the specs are deduplicated by `parse_vector_agg_params`
                // and re-duplicating here would re-open the emitted-dupe
                // defect (live-probed: the reference returns a single
                // `__variant__` for that shape).
                let wanted = grouping.get_or_insert_with(|| Grouping {
                    kind: GroupingKind::By,
                    labels: Vec::new(),
                });
                let variant_label = super::super::variants::VARIANT_LABEL;
                if !wanted.labels.iter().any(|l| l == variant_label) {
                    wanted.labels.push(variant_label.to_string());
                    wanted.labels.sort_unstable();
                }
            }
            // `absent_over_time`'s synthetic labels come from the
            // VARIANT'S OWN (otherwise dead) selector, not the common one
            // (issue #221 Δ2: `absentLabels(expr)` reads
            // `expr.Selector() = e.Left.Left`). Sorted so
            // `append_variant_label`'s key-sorted insertion holds.
            let mut absent_labels: Vec<(String, String)> = if is_absent {
                selector
                    .matchers
                    .iter()
                    .filter(|m| m.op == MatchOp::Eq)
                    .map(|m| (m.name.clone(), m.value.clone()))
                    .collect()
            } else {
                Vec::new()
            };
            absent_labels.sort_unstable();
            Ok(VariantSpec {
                index,
                client: ClientAgg {
                    pipeline: tail.to_vec(),
                    value,
                    range_op,
                    param,
                    absent_labels,
                    // Issue #344: charged above through
                    // `variant_spec_bytes`' range-grouping term, so the
                    // clone here is one the charge already paid for.
                    grouping: range_grouping.map(|g| Box::new(RangeGrouping::from_ast(g))),
                },
                window,
                instant_lower_inclusive,
                rate_window_ns,
                vector_aggs,
            })
        }

        pub fn index(&self) -> usize {
            self.index
        }

        pub fn client(&self) -> &ClientAgg {
            &self.client
        }

        pub fn window(&self) -> ClientWindow {
            self.window
        }

        pub fn rate_window_ns(&self) -> Option<u64> {
            self.rate_window_ns
        }

        pub fn vector_aggs(&self) -> &[VectorAggSpec] {
            &self.vector_aggs
        }

        /// Whether a scanned row at `ts_ns` falls inside THIS variant's
        /// instant window `(at - range, at]` (issue #221): the scan is
        /// bounded by the COMMON range only, so a variant with a shorter
        /// `[range]` must exclude the older rows in-engine. Always `true`
        /// for a range window — the sliding evaluator's own `(t-range, t]`
        /// windows apply the variant range there.
        pub fn admits_instant(&self, ts_ns: i64) -> bool {
            match self.window {
                ClientWindow::Instant { start_ns, end_ns } => {
                    ts_ns <= end_ns
                        && if self.instant_lower_inclusive {
                            ts_ns >= start_ns
                        } else {
                            ts_ns > start_ns
                        }
                }
                ClientWindow::Range { .. } => true,
            }
        }
    }

    /// The W-MEM field-addition guard (issue #221): adding a field to
    /// `VariantSpec` breaks this test's compilation, forcing the
    /// type-closure walk (charged in [`super::super::variants::variant_spec_bytes`])
    /// to be re-run for it before it can ship. Lives INSIDE the module
    /// because the fields are deliberately private (the sole-constructor
    /// invariant); the indented `cfg(test)` stays out of the column-0
    /// census split.
    #[cfg(test)]
    mod field_guard {
        use super::*;

        #[test]
        fn every_variant_spec_field_is_accounted() {
            let expr = pulsus_logql::parse(r#"sum(count_over_time({a="b"}[5m]))"#).expect("parse");
            let pulsus_logql::Expr::Metric(me) = &expr else {
                panic!()
            };
            let (base, raw) = unwrap_vector_aggs(me);
            let MetricExpr::Range { op, range, .. } = base else {
                panic!()
            };
            let mut charged = 0u64;
            let spec = VariantSpec::try_new(
                &mut charged,
                u64::MAX,
                7,
                &[],
                &range.selector.selector,
                &raw,
                me,
                *op,
                ClientValue::Count,
                None,
                false,
                ClientWindow::Instant {
                    start_ns: 0,
                    end_ns: 60,
                },
                false,
                None,
                None,
            )
            .expect("try_new");
            // Exhaustive, no `..` — each binding annotated with its
            // W-MEM bucket and charge term.
            let VariantSpec {
                index,                        // S
                client,                       // H — tail/absent terms
                window,                       // S (Copy)
                instant_lower_inclusive: _il, // S
                rate_window_ns: _rw,          // S
                vector_aggs,                  // C+H — grown buffer + grouping terms
            } = spec;
            assert_eq!(index, 7);
            assert!(client.pipeline.is_empty());
            assert!(matches!(window, ClientWindow::Instant { .. }));
            assert_eq!(vector_aggs.len(), 1);
        }
    }
}

/// Validates and plans a `variants(...) of (...)` expression (issue
/// #221): ONE scan planned from the truncated common range, plus one
/// [`VariantSpec`] per variant. Order is normative — count gate (no
/// allocation) → spec-vector buffer charge → reservation → per variant:
/// shape gate (no allocation) → charge (`VariantSpec::try_new`) →
/// materialize → push.
fn build_variants_node(
    variants_expr: &VariantsExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
) -> Result<MetricNode, ReadError> {
    let count = variants_expr.variants.len() as u64;
    if count > MAX_VARIANT_SUB_STATES {
        return Err(ReadError::QueryTooBroad(TooBroadReason::VariantSubStates {
            count,
            cap: MAX_VARIANT_SUB_STATES,
        }));
    }
    let cap = super::variants::MAX_VARIANT_FANOUT_STATE_BYTES;
    let mut charged: u64 = 0;
    // C2: the spec vector's own buffer, charged after the count gate and
    // before the exact reservation below — no P5 residue remains in the
    // plan-time list.
    crate::logql::variants::charge_fanout_bytes(
        &mut charged,
        super::variants::vec_buffer_bytes::<VariantSpec>(count),
        cap,
    )
    .map_err(|(bytes, cap)| {
        ReadError::QueryTooBroad(TooBroadReason::VariantSpecBytes { bytes, cap })
    })?;
    let mut variants: Vec<VariantSpec> = Vec::with_capacity(variants_expr.variants.len());

    // The ONE scan, planned from the COMMON log range alone (its pipeline
    // truncated at the first `unwrap` — Δ1). `Rate` is the deliberate
    // synthesis op: it is in neither `requires_unwrap` nor
    // `forbids_unwrap`, so a common range carrying `| unwrap` is not
    // spuriously rejected by an arity rule that belongs to the variants.
    // The emitted SQL depends only on table/services/fingerprints/window/
    // scan_lower/extra_predicates — all op-independent — so it is
    // byte-identical to the client-aggregated `count_over_time(<common
    // range>)` plan for the same range.
    let scan_expr = MetricExpr::Range {
        op: RangeAggOp::Rate,
        range: LogRange {
            selector: LogExpr {
                selector: variants_expr.range.selector.selector.clone(),
                pipeline: common_stages(&variants_expr.range.selector.pipeline).to_vec(),
            },
            range: variants_expr.range.range,
            unwrap: None,
            // Issue #343: the variants scan expression inherits the
            // source range selector's offset, so the guard above sees it
            // rather than this synthesised node silently dropping it.
            offset_ns: variants_expr.range.offset_ns,
        },
        param: None,
        // The synthesised common-range scan carries no grouping: the
        // emitted SQL is op- and grouping-independent (issue #344).
        grouping: None,
    };
    let scan = metric_plan(&scan_expr, params, ctx, /*force_client=*/ true)?;

    let is_range = matches!(params.spec, QuerySpec::Range { .. });
    // ONE raw handle buffer, reused (cleared) across the variant loop —
    // never the allocating wrapper here (issue #221 member M5).
    let mut raw_buf: Vec<RawVectorAggSpec<'_>> = Vec::new();
    for (index, variant) in walk::slice_of(variants_expr.variants.peek())
        .iter()
        .enumerate()
    {
        let base = unwrap_vector_aggs_into(variant, &mut raw_buf);
        // One rejection for every non-conforming shape — the reference
        // 500s (three different texts plus a nil-pointer panic), which is
        // not a matchable contract; both sides reject (ledgered).
        let reject = |index: usize| ReadError::PipelineInvalid {
            reason: format!(
                "variant {index} must be a range aggregation, optionally wrapped in one \
                 vector aggregation (e.g. variants(count_over_time({{app=\"x\"}}[5m]), \
                 sum by (level) (rate({{app=\"x\"}}[5m]))) of ({{app=\"x\"}}[5m]))"
            ),
        };
        if raw_buf.len() > 1 {
            return Err(reject(index));
        }
        // `approx_topk` is rejected like every other non-conforming
        // variant (the reference 500s `expected aggregation operator but
        // got "approx_topk"`).
        if raw_buf
            .iter()
            .any(|(op, ..)| matches!(op, VectorAggOp::ApproxTopk))
        {
            return Err(reject(index));
        }
        let MetricExpr::Range {
            op,
            range,
            param,
            grouping,
        } = base
        else {
            return Err(reject(index));
        };
        // Issue #344: each variant carries its OWN grouping, normalized
        // here and applied per row by the sub-state's projection — which
        // is what the reference does too
        // (`variantRangeAggExprExtractor`, `pkg/logql/syntax/extractor.go
        // :148-181 @ v3.7.4`, reads `rangeAgg.Grouping` per variant and
        // builds a per-variant `LabelExtractorWithStages`). The compiled
        // pipeline is SHARED across variants with equal tails
        // ([`super::super::variants::VariantArena`]), so the grouping
        // cannot live on it; it rides `ClientAgg` and is passed per call.
        //
        // ORDER — the asymmetry the grammar half carried forward is
        // CLOSED, by DELETING the refusals rather than by reordering
        // them. The grammar half placed the `variants(...)` grouping
        // refusal BEFORE this arm's unwrap-arity checks and the top-level
        // one AFTER, so an allowed grouped shape could in principle have
        // displaced a reference-verbatim arity message. Neither arm has a
        // grouping rejection any more: the clause is normalized (by
        // `RangeGrouping::from_ast`, inside `VariantSpec::try_new`, which
        // is total and cannot fail) and executed. With no fallible step
        // there is nothing left to order, in either arm, so the defect
        // this would have become is structurally gone rather than merely
        // unreachable. `grouping` therefore stays the AST clause here and
        // is normalized once at the single `VariantSpec` construction
        // site, where its bytes are charged before the clone.

        // Arity is decided by the VARIANT's own expression, not the
        // common range (Δ1) — the reference messages verbatim.
        let pipeline = &range.selector.pipeline;
        let has_unwrap =
            pipeline.iter().any(|s| matches!(s, Stage::Unwrap(_))) || range.unwrap.is_some();
        let requires_unwrap = matches!(
            op,
            RangeAggOp::SumOverTime
                | RangeAggOp::AvgOverTime
                | RangeAggOp::MinOverTime
                | RangeAggOp::MaxOverTime
                | RangeAggOp::StddevOverTime
                | RangeAggOp::StdvarOverTime
                | RangeAggOp::QuantileOverTime
                | RangeAggOp::FirstOverTime
                | RangeAggOp::LastOverTime
                | RangeAggOp::RateCounter
        );
        let forbids_unwrap = matches!(
            op,
            RangeAggOp::CountOverTime | RangeAggOp::BytesRate | RangeAggOp::BytesOverTime
        );
        if requires_unwrap && !has_unwrap {
            return Err(ReadError::PipelineInvalid {
                reason: format!("invalid aggregation {op} without unwrap"),
            });
        }
        if forbids_unwrap && has_unwrap {
            return Err(ReadError::PipelineInvalid {
                reason: format!("invalid aggregation {op} with unwrap"),
            });
        }
        let quantile = match (op, param) {
            (RangeAggOp::QuantileOverTime, Some(raw)) => {
                Some(parse_plan_number(raw, format_args!("quantile parameter"))?)
            }
            (RangeAggOp::QuantileOverTime, None) => {
                return Err(ReadError::PipelineInvalid {
                    reason: "quantile_over_time requires a quantile parameter".to_string(),
                });
            }
            _ => None,
        };
        // **Issue #247: a BARE variant's own pipeline is VALIDATED even
        // though nothing consumes it.** For a bare range aggregation
        // everything before the first `unwrap` is dead syntax at
        // evaluation — [`variant_tail`] discards it, and so does the
        // reference (`variantRangeAggExprExtractor` passes
        // `nil` stages, `pkg/logql/syntax/extractor.go:186`, `:225 @
        // v3.7.4`). But the reference still BUILDS it:
        // `newVariantsEvaluator` calls `variant.Extractors()`
        // (`pkg/logql/evaluator.go:1417 @ v3.7.4`) and then uses only the
        // LENGTH of the result (`for range extractors`, `:1422`), so a
        // malformed stage in a variant is a 400 there even though the
        // stage never runs. Measured on the pinned container, and NOT
        // data-dependent — 400 with and without matching rows, and with
        // the malformed side on either selector:
        //
        //   variants(count_over_time({s} | logfmt a="b.c" [5m])) of (…)   400
        //   variants(count_over_time({s} | line_format "{{" [5m])) of (…) 400
        //   variants(count_over_time({s} | addr=ip("nope") [5m])) of (…)  400
        //
        // So compile it here and throw the result away, which is exactly
        // what the reference does.
        //
        // Only the DISCARDED PREFIX, not the whole variant pipeline: the
        // complement is [`variant_tail`], which `VariantArena::build`
        // already compiles as `common ++ tail` before any I/O
        // (`exec.rs`'s `run_variants` — "the arena compiles before any
        // I/O (a bad regex is a 400, never a wasted scan)"). Compiling
        // the whole pipeline here would validate the tail a second time
        // and allocate for it, which the per-variant allocation band in
        // `logql_variants_alloc.rs` measures. `common_stages` is exactly
        // that complement — everything before the first `Stage::Unwrap`.
        //
        // The whole surface is pinned by
        // `tests/logql_logfmt_expr_matrix.rs`'s `variants_variant_side`
        // position; `variant_pipelines_are_validated_though_nothing_runs_them`
        // below is the unit-level guard.
        //
        // **Issue #397 — and it applies to the BARE arm only.** The
        // reference type-switches on the variant expression
        // (`pkg/logql/syntax/extractor.go:114 @ v3.7.4`): a bare
        // `*RangeAggregationExpr` takes `variantRangeAggExprExtractor`
        // (nil stages, `:186`/`:225`), everything else falls through to
        // `variant.Extractors()` (`:128`), which reaches the FULL stage
        // list (`ast.go:1612-1628` -> `extractor.go:52-60`). `raw_buf`
        // holds the peeled vector-aggregation layers; `> 1` and
        // `approx_topk` were already rejected above, so exactly those
        // two classes reach here.
        let tail: &[Stage] = if raw_buf.is_empty() {
            // BARE range aggregation: the prefix is dead. Validate it
            // and throw it away (issue #247, above).
            CompiledPipeline::compile(common_stages(pipeline))?;
            // **Issue #400 Stage 2 — and the compile above does NOT cover
            // it.** `compile_stage` answers `Ok(None)` for a PUSHABLE line
            // filter before it reaches `compile_regex` (`pipeline.rs`'s
            // `st.pushdown_active && !st.seen_line_format &&
            // is_pushable_line_filter` arm): such a filter's regex is
            // validated on the SQL-rendering path instead, and a
            // DISCARDED prefix renders no SQL. So the one construct the
            // reference refuses here — a malformed line filter in a bare
            // variant — was the one construct nothing validated.
            //
            // **Validation only.** Nothing here decides pushdown, reads
            // `CompileState`, or is reachable from the wrapped arm; it
            // compiles a regex, drops it, and reports the error.
            // Filters the compile above DID reach are re-validated, which
            // is idempotent and costs one plan-time compile.
            validate_pushable_line_filter_regexes(common_stages(pipeline))?;
            variant_tail(pipeline)
        } else {
            // WRAPPED in one vector aggregation: the whole pipeline is
            // live and runs AFTER the common one, on the line the common
            // pipeline already produced
            // (`pkg/logql/log/consolidated_variant_extractor.go:42-60 @
            // v3.7.4`). No validation compile here: `VariantArena::build`
            // compiles `common ++ tail` before any I/O, so a second
            // compile would double the per-variant allocation band for
            // no new rejection.
            pipeline
        };
        let value = if has_unwrap {
            ClientValue::Unwrap
        } else if matches!(op, RangeAggOp::BytesRate | RangeAggOp::BytesOverTime) {
            ClientValue::Bytes
        } else {
            ClientValue::Count
        };
        // Issue #343: **the VARIANT's own offset**, not the common range's.
        //
        // `variants(...)` fetches ONCE, from the common range's window (that
        // range's own offset included), and evaluates each variant's whole
        // expression over exactly those rows — so a variant reads its
        // shifted window INTERSECTED with the common one. Measured against
        // the pinned v3.7.4 container with a seeded store: a variant
        // `[5m] offset 1h` under a common `[63m30s]` that reaches only two
        // of the three old lines answers **2** — not 3 (which a per-variant
        // scan would give) and not empty. Under a common `[70m]` the same
        // variant answers 3; under a common `[5m]` it answers 200-EMPTY.
        //
        // Two corrections are pinned by that measurement, both of which read
        // as improvements and are not:
        //
        // * The reference does NOT reject a variant whose offset differs
        //   from the common range's — every such shape is a 200. An earlier
        //   draft of this refused them by name, which 400s the query the
        //   reference answers 3.
        // * Widening the shared scan to COVER the union of the variants'
        //   shifted windows would answer 3 where the reference answers
        //   empty. It is not a fix; it is a divergence.
        //
        // Reading the variant's own offset here is the whole of it: the
        // intersection then falls out of the single shared scan, exactly as
        // it does there.
        let offset_ns = range.offset_ns.unwrap_or(0);
        // The variant's OWN `[range]`, validated at the boundary, on the
        // SHARED grid (`grid_start_ns`/`end_ns`/`step_ns` equal the scan
        // plan's; only `range_ns` differs).
        let range_ns = validate_duration_ns(range.range.as_nanos(), "range selector")?;
        // Issue #343: the degenerate-window substitution is PER VARIANT,
        // never whole-plan. A variant whose own shift leaves the axis gets
        // the empty window and its siblings are untouched — a whole-plan
        // refusal here would 400 a query the reference serves 200.
        let (window, instant_lower_inclusive) = match params.spec {
            QuerySpec::Instant { at_ns } => match shift_by_offset(at_ns, offset_ns) {
                Some(at_ns) => {
                    let (lo, bound) = widen_scan_start(at_ns, range_ns);
                    (
                        ClientWindow::Instant {
                            start_ns: lo,
                            end_ns: at_ns,
                        },
                        matches!(bound, ScanLowerBound::Inclusive),
                    )
                }
                // `instant_lower_inclusive = false` makes `admits_instant`
                // demand `ts > 0 && ts <= -1`, which admits no timestamp.
                None => (
                    ClientWindow::Instant {
                        start_ns: EMPTY_DOMAIN_GRID_START_NS,
                        end_ns: EMPTY_DOMAIN_END_NS,
                    },
                    false,
                ),
            },
            QuerySpec::Range {
                start_ns,
                end_ns,
                step_ns,
            } => {
                let step = validate_duration_ns(step_ns, "step")?;
                let (grid_start_ns, end_ns) = match (
                    shift_by_offset(start_ns, offset_ns),
                    shift_by_offset(end_ns, offset_ns),
                ) {
                    (Some(start_ns), Some(end_ns)) => (start_ns, end_ns),
                    _ => (EMPTY_DOMAIN_GRID_START_NS, EMPTY_DOMAIN_END_NS),
                };
                (
                    ClientWindow::Range {
                        grid_start_ns,
                        end_ns,
                        step_ns: step,
                        range_ns,
                        offset_ns,
                    },
                    false,
                )
            }
        };
        let rate_window_ns = if matches!(
            op,
            RangeAggOp::Rate | RangeAggOp::BytesRate | RangeAggOp::RateCounter
        ) {
            Some(range_ns.as_u64())
        } else {
            None
        };
        let spec = VariantSpec::try_new(
            &mut charged,
            cap,
            index,
            tail,
            &range.selector.selector,
            &raw_buf,
            variant,
            *op,
            value,
            quantile,
            is_range,
            window,
            instant_lower_inclusive,
            rate_window_ns,
            grouping.as_ref(),
        )?;
        variants.push(spec);
    }
    Ok(MetricNode::Variants {
        scan: Box::new(scan),
        variants,
        spec_bytes: charged,
    })
}

/// Streams (log-selector) queries always evaluate over an explicit
/// `[start, end]` window (`Range`'s bounds); an `Instant` spec has no
/// natural range for a bare selector (that concept only exists for range
/// aggregations, which carry their own `[duration]`) and degenerates to the
/// zero-width instant `[at, at]` — callers needing an instant *log* read
/// with lookback are expected to translate that at the #13 layer before
/// calling `plan` (task-manager resolution #3 is scoped to metric queries).
fn window_bounds_for_streams(spec: &QuerySpec) -> (i64, i64) {
    match *spec {
        QuerySpec::Range {
            start_ns, end_ns, ..
        } => (start_ns, end_ns),
        QuerySpec::Instant { at_ns } => (at_ns, at_ns),
    }
}

fn build_probes(
    ctx: &PlanCtx<'_>,
    months: &[MonthLiteral],
    probe_keys: &[String],
) -> Vec<ProbePlan> {
    probe_keys
        .iter()
        .map(|key| ProbePlan {
            key: key.clone(),
            sql: super::sql::probe(
                ctx.tenant,
                ctx.streams_idx,
                months,
                &super::predicate::literal(key),
            ),
        })
        .collect()
}

/// The result of normalizing a [`StreamSelector`]'s matchers into stage 1's
/// single-pass shape (architect plan amendment §1).
#[derive(Debug)]
struct NormalizedMatchers {
    /// One pre-rendered, parenthesized OR-branch per distinct key a
    /// selected stream must carry (issue #793) — the collapse that keeps
    /// `HAVING uniqExact(key, val) = n` (or its `If`-conditional form) valid
    /// (architect plan: "Matcher normalisation").
    positive_branches: Vec<CheckedFragment>,
    /// One pre-rendered, parenthesized OR-branch per way a stream carrying
    /// the key fails: every `!=`/`!~`, and every `=`/`=~` of a key no matcher
    /// requires (issue #793) — deliberately *not* collapsed per key:
    /// `countIf(...) = 0` is correct whether one or several branches target
    /// the same key.
    negative_branches: Vec<CheckedFragment>,
    /// Distinct label keys carrying a regex matcher (`Re` or `Nre`) — the
    /// only case that warrants a selectivity probe (architect plan:
    /// "Selectivity probes").
    probe_keys: Vec<String>,
}

/// One label key's positive matchers, collapsed to a single condition
/// (architect plan: "Eq+Eq same key/value dedups, Eq+Re same key ANDs
/// both, two different Eq values is `ContradictoryMatchers`").
struct PositiveGroup {
    key: String,
    eq_value: Option<String>,
    re_patterns: Vec<String>,
}

fn push_probe_key(probe_keys: &mut Vec<String>, key: &str) {
    if !probe_keys.iter().any(|k| k == key) {
        probe_keys.push(key.to_string());
    }
}

/// Partitions and collapses a selector's matchers per the architect plan's
/// normalization rules (see [`NormalizedMatchers`] field docs).
fn normalize_matchers(selector: &StreamSelector) -> Result<NormalizedMatchers, ReadError> {
    let mut positive_order: Vec<String> = Vec::new();
    let mut positive_groups: HashMap<String, PositiveGroup> = HashMap::new();
    let mut negative_branches: Vec<CheckedFragment> = Vec::new();
    let mut probe_keys: Vec<String> = Vec::new();
    // Issue #793: the keys a negative matcher requires — one that does not
    // match "" — in first-appearance order, unique.
    let mut required_by_negative: Vec<String> = Vec::new();

    for Matcher { name, op, value } in &selector.matchers {
        match op {
            MatchOp::Eq => {
                let group = positive_groups.entry(name.clone()).or_insert_with(|| {
                    positive_order.push(name.clone());
                    PositiveGroup {
                        key: name.clone(),
                        eq_value: None,
                        re_patterns: Vec::new(),
                    }
                });
                match &group.eq_value {
                    Some(existing) if existing != value => {
                        return Err(ReadError::ContradictoryMatchers);
                    }
                    _ => group.eq_value = Some(value.clone()),
                }
            }
            MatchOp::Re => {
                push_probe_key(&mut probe_keys, name);
                let group = positive_groups.entry(name.clone()).or_insert_with(|| {
                    positive_order.push(name.clone());
                    PositiveGroup {
                        key: name.clone(),
                        eq_value: None,
                        re_patterns: Vec::new(),
                    }
                });
                if !group.re_patterns.iter().any(|p| p == value) {
                    group.re_patterns.push(value.clone());
                }
            }
            MatchOp::Neq => {
                negative_branches.push(super::predicate::index_neq_branch(name, value));
                if value.is_empty() && !required_by_negative.contains(name) {
                    required_by_negative.push(name.clone());
                }
            }
            MatchOp::Nre => {
                push_probe_key(&mut probe_keys, name);
                negative_branches.push(super::predicate::index_nre_branch(name, value)?);
                if super::pipeline::anchored_regex_matches_empty(value)?
                    && !required_by_negative.contains(name)
                {
                    required_by_negative.push(name.clone());
                }
            }
        }
    }

    // Issue #793: a stream without `k` reads as `k=""`. A key is required
    // when its `=`/`=~` group or one of its negatives does not match "";
    // otherwise the group's matchers become failure branches, after the
    // negatives.
    let mut positive_branches: Vec<CheckedFragment> = Vec::with_capacity(positive_order.len());
    for key in &positive_order {
        let group = &positive_groups[key];
        let mut group_matches_empty = group.eq_value.as_deref().is_none_or(str::is_empty);
        for pattern in &group.re_patterns {
            // Every pattern is compiled, no short-circuit, so a bad pattern
            // is reported wherever it sits.
            group_matches_empty &= super::pipeline::anchored_regex_matches_empty(pattern)?;
        }
        if !group_matches_empty || required_by_negative.contains(key) {
            positive_branches.push(super::predicate::index_positive_branch(
                &group.key,
                group.eq_value.as_deref(),
                &group.re_patterns,
            )?);
        } else {
            if group.eq_value.is_some() {
                negative_branches.push(super::predicate::index_eq_empty_failure_branch(&group.key));
            }
            for pattern in &group.re_patterns {
                // Issue #839: a pattern that matches every string gives a
                // branch that is never true, so it is not sent.
                if pulsus_re2::anchored_matches_every_string(pattern) {
                    continue;
                }
                negative_branches.push(super::predicate::index_re_failure_branch(
                    &group.key, pattern,
                )?);
            }
        }
    }
    for key in &required_by_negative {
        if !positive_groups.contains_key(key) {
            positive_branches.push(super::predicate::index_positive_branch(key, None, &[])?);
        }
    }
    if positive_branches.is_empty() {
        return Err(ReadError::EmptyMatcherSet);
    }

    Ok(NormalizedMatchers {
        positive_branches,
        negative_branches,
        probe_keys,
    })
}

/// Compiles the **pushed-down** pipeline `LineFilter` stages — those
/// positioned before the first `line_format` — into stage-3 predicate
/// fragments, in pipeline order (architect plan amendment: line filters
/// "ALWAYS paired with the exact predicate"). Filters before a parser
/// still push down (parsers read but never rewrite the line — the
/// M6-09 skip-index-preservation gate, `tests/explain_indexes.rs`);
/// filters after a `line_format` reference the rewritten line and are
/// deliberately absent here (evaluated in-engine instead).
///
/// Fallible since issue #240: a pushed-down regex is validated (by
/// compiling exactly the unanchored form the SQL emits) BEFORE any I/O,
/// so an uncompilable pattern is a 400 at plan time, never a ClickHouse
/// 500 mid-query. This is the right seam — not `pipeline.rs`'s pushdown
/// short-circuit — because `/api/logs/v1/stats` is pushdown-only and
/// never compiles a client pipeline (`exec.rs` plans via `plan::plan`),
/// so a validator behind the client-compile path would leave `stats`
/// still returning 500.
pub(crate) fn compile_line_filters(pipeline: &[Stage]) -> Result<Vec<CheckedFragment>, ReadError> {
    let mut out = Vec::new();
    // Issue #839 addendum F3: the query's filters share one check budget.
    let mut check_budget = crate::logql::predicate::LINE_FILTER_CHECK_BUDGET_BYTES;
    for stage in pipeline {
        match stage {
            // Non-pushable line filters (`ip(…)` / any `or` alternative that
            // is an `ip`) render no `body` predicate at all and are evaluated
            // in the client pipeline — never emit SQL for them here (doing so
            // would drop lines the client scan must keep / re-test).
            Stage::LineFilter(lf) if is_pushable_line_filter(lf) => out.push(
                crate::logql::predicate::line_filter_within(lf, &mut check_budget)?,
            ),
            Stage::LineFilter(_) => {}
            // `line_format`/`decolorize`/`unpack` rewrite the line — a line
            // filter after any of them references the rewritten text and must
            // NOT push down (issue #200).
            Stage::LineFormat(_) | Stage::Decolorize | Stage::Unpack => break,
            _ => {}
        }
    }
    Ok(out)
}

/// The single source of truth for "does this line filter push down to SQL,
/// or must it run in the client pipeline?" Consulted at every site that
/// decides SQL-vs-client for a `Stage::LineFilter` (this module's
/// `compile_line_filters`, `has_unpushed_dropping_stage`,
/// `metric_pipeline_construct`; `pipeline.rs`'s compile/`line_filter_only`;
/// `exec.rs`'s `stats` gate) so the two paths never drift.
///
/// An `ip(…)` alternative is a range test over IP-shaped substrings — it
/// renders no SQL predicate, so it (and any `or` group containing one) evaluates
/// client-side. A pure literal/regex `or` group pushes down as a
/// disjunction of the same per-alternative predicate.
pub(crate) fn is_pushable_line_filter(lf: &LineFilter) -> bool {
    lf.alternatives()
        .all(|m| !matches!(m, pulsus_logql::LineMatch::Ip(_)))
}

/// Compiles every `|~`/`!~` alternative of every line filter in `stages`,
/// purely to raise its error (issue #400 Stage 2).
///
/// The gap this closes is narrow and was measured, not reasoned: in a
/// BARE `variants(...)` variant the prefix is discarded, so a pushable
/// line filter is neither compiled by `compile_stage` nor rendered into
/// SQL, and `{app="x"} |~ "("` inside one was served here while the
/// reference answers `400` (`stage '|~ "("'`).
///
/// Unanchored, because a LogQL line filter is an RE2 substring search —
/// the same `validate_unanchored_regex` the SQL-rendering seam uses, so
/// the two cannot disagree about which patterns are legal.
///
/// An `ip("…")` alternative is not a regex and is skipped; a malformed
/// one is `PipelineError::BadIpFilter` from the compile above, which
/// reaches this prefix because such a filter is not pushable.
fn validate_pushable_line_filter_regexes(stages: &[Stage]) -> Result<(), ReadError> {
    for stage in stages {
        let Stage::LineFilter(lf) = stage else {
            continue;
        };
        if !matches!(
            lf.op,
            pulsus_logql::LineFilterOp::Regex | pulsus_logql::LineFilterOp::NotRegex
        ) {
            continue;
        }
        for alt in lf.alternatives() {
            if let pulsus_logql::LineMatch::Text(value) = alt {
                super::pipeline::validate_unanchored_regex(value)?;
            }
        }
    }
    Ok(())
}

/// Days since the Unix epoch, per nanosecond. Local to this module rather
/// than a `pulsus-model` dependency (out of scope per the architect plan's
/// Cargo.toml deps list) — the civil-calendar conversion below is the same
/// public-domain algorithm `pulsus-model::time::Date` uses.
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Howard Hinnant's public-domain civil-calendar algorithm
/// (<http://howardhinnant.github.io/date_algorithms.html#civil_from_days>),
/// correct for the full `i64` day range.
fn civil_from_days(days: i64) -> (i64, u32) {
    let shifted_days = days + 719_468;
    let era = if shifted_days >= 0 {
        shifted_days
    } else {
        shifted_days - 146_096
    } / 146_097;
    let doe = shifted_days - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if month <= 2 { year + 1 } else { year }, month)
}

/// The `(year, month)` UTC calendar month a nanosecond instant falls in.
/// `pub(crate)` so the live-tail month-boundary refresh (issue #94 item 2,
/// [`super::exec::LogQlEngine::tail_refresh_months`]) can detect when a
/// poll's watermark crosses into a month the current plan doesn't cover.
/// Lexicographic `(i64, u32)` ordering is exactly year-then-month order.
pub(crate) fn year_month(ts_ns: i64) -> (i64, u32) {
    civil_from_days(ts_ns.div_euclid(NANOS_PER_DAY))
}

/// Every calendar month (UTC) overlapping `[start_ns, end_ns]`, ascending,
/// rendered as quoted ClickHouse `Date` literals (`'YYYY-MM-01'`).
/// `log_streams`/`log_streams_idx` partition monthly (docs/schemas.md
/// §3.1); a range spanning a month boundary must resolve every partition it
/// touches or streams silently vanish (architect plan edge case:
/// "Multi-month ranges"). `pub` (issue #170): the `detected_labels`
/// aggregation builder takes pre-rendered months, and the EXPLAIN gate
/// (`tests/explain_indexes.rs`) renders them the same way the engine does.
///
/// Issue #286: the literals are [`MonthLiteral`]s. The mint takes
/// `(i64, u32)` integers, so no caller text can enter the month predicate —
/// a property rustc holds up, not an observation about this function's
/// callers.
pub fn months_overlapping(start_ns: i64, end_ns: i64) -> Vec<MonthLiteral> {
    let (mut year, mut month) = year_month(start_ns);
    let (end_y, end_m) = year_month(end_ns.max(start_ns));
    let mut out = Vec::new();
    loop {
        out.push(super::predicate::month_literal(year, month));
        if (year, month) == (end_y, end_m) {
            break;
        }
        if month == 12 {
            year += 1;
            month = 1;
        } else {
            month += 1;
        }
    }
    out
}

// ---------------------------------------------------------------------
// Issue #507, W3, arm 3: the parsed-name label filter's compilation.
//
// Declared here, at the end of the module, rather than beside
// `compile_line_filters` which it sits alongside logically. Forty-six
// design-record citations name a bare `plan.rs:<line>` and are FROZEN as
// unresolvable, because the basename matches several tracked files; a
// frozen row carries no file, so if one of them means this file its line
// number cannot be repaired when the file shifts. Every citation into this
// module is above this point, so declaring the three items here moves
// none of them.
// ---------------------------------------------------------------------

// ---------------------------------------------------------------------
// Issue #544: the structured-metadata label filter's compilation.
//
// Declared here for the reason the block above gives — a line added
// anywhere earlier moves every design-record citation below it, and a
// citation naming a bare `plan.rs:<line>` cannot be repaired when the
// file shifts. The walk itself is read from `has_unpushed_dropping_stage`
// and `metric_pipeline_construct`, which sit beside `compile_line_filters`
// where they belong.
// ---------------------------------------------------------------------

/// What a metric plan carries because a structured-metadata label filter
/// compiled into its statement (issue #544).
///
/// # Why the restored stage has to be STORED
///
/// A metric plan chooses its execution shape before hydration, and on two
/// of its routes the aggregate is computed by the database with no client
/// stage to re-filter: an instant count/bytes query with no unwrap and no
/// grouping, and a range query whose `[range]` equals its `step`. On
/// those two, omitting an oversized fragment does not cost bytes — it
/// returns a **wrong number**. Measured on the design record's
/// twelve-entry corpus, for
/// `count_over_time({service_name="checkout"} | trace_id="740e…c7d8" [5m])`:
///
/// ```text
/// with the fragment       1 group    n = 1       <- the reference's answer
/// without the fragment   11 groups   12 entries  <- what an unguarded omission returns
/// ```
///
/// So `exec` swaps [`MetadataLowering::client_without_lowering`] into
/// `client` when the render exceeds the budget. It cannot be rebuilt
/// there: the stage needs the pipeline, and the pipeline lives on
/// [`ClientAgg`], which is absent from the plan exactly when the restored
/// stage is needed.
///
/// **`bucketed_fallback_client_agg` is NOT this object.** That one builds
/// an empty pipeline, and its own doc says why that is sound for the case
/// it serves: the fragment IS in the statement there, so the rows coming
/// back are already filtered. Here the fragment is not in the statement,
/// and an empty pipeline filters nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct MetadataLowering {
    /// One `Stage::LabelFilter` per lowered label-filter stage, in
    /// pipeline order — [`MetadataFilterPlan::stages`]. The metric routes
    /// that need them have no `client` to read the pipeline off.
    ///
    /// **`Vec<Stage>`, not `Vec<LabelFilterExpr>`** (issue #272's census):
    /// a `Vec` of an SCC member re-opens a derivable recursive walk over
    /// that member, and the census in
    /// `crates/pulsus-read/tests/recursion_census.rs` refuses one. A
    /// `Stage` holds its `LabelFilterExpr` by value, which is the same
    /// arrangement `ClientAgg::pipeline` already has.
    pub stages: Vec<Stage>,
    /// The client-aggregation stage this plan WOULD have carried if the
    /// metadata filter had not compiled into the statement. `Some` only
    /// when the lowering is what removed `client`.
    pub client_without_lowering: Option<ClientAgg>,
}

/// The structured-metadata label filters of a pipeline that compile into
/// the statement (issue #544).
///
/// One entry per label-filter STAGE that lowers, in pipeline order; each
/// is the whole stage's boolean tree, because `and`/`or` are rendered
/// rather than split. A stage lowers **all of its leaves or none of
/// them**: dropping one arm of an `or` narrows the predicate, which drops
/// rows the evaluator keeps, and dropping one arm of an `and` widens it,
/// which forfeits the request `LIMIT`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetadataFilterPlan {
    /// **`Vec<Stage>`, not `Vec<LabelFilterExpr>`** — see
    /// [`MetadataLowering::stages`] for why the census refuses the
    /// second.
    pub stages: Vec<Stage>,
}

/// Does this label-filter stage compile into the statement, given the
/// stages BEFORE it (issue #544)?
///
/// # Why the prefix and not the whole pipeline
///
/// The shared fold model decides link by link over the relation
/// accumulated from the links before it
/// ([`crate::compile::fold::lower_chain`]), so a per-filter rule that
/// reads a LATER stage is one the model cannot express — and
/// `plan.rs`'s two walk-agreement gates assert that the model and the
/// shipped walks agree exactly, over all 3,375 chains of the atom corpus.
/// The conditions that ARE about the whole pipeline — every line filter
/// pushable, every later stage non-dropping — are not lost: they are what
/// [`has_unpushed_dropping_stage`] already answers, and that answer is
/// what decides whether the request `LIMIT` compiles. A filter whose
/// fragment is in the statement while some other stage still drops lines
/// in-engine costs nothing and reads fewer rows; it simply keeps paging.
///
/// # The rule
///
/// | a preceding stage | blocks when |
/// |---|---|
/// | a parser, `\| unpack` | always — either invents names, so the filter's name may no longer be the metadata one |
/// | `\| label_format` | it writes one of this filter's names |
/// | `\| drop` | it removes one of this filter's names |
/// | `\| keep` | it does not keep one of this filter's names |
/// | a line filter, `\| line_format`, `\| decolorize`, another label filter, `\| unwrap` | never — none of them touches the label namespace this filter reads |
///
/// Each row is the shipped half of a model condition: the two parsers and
/// `unpack` widen the model's column set with an evaluator-only open
/// source, and `label_format`, `drop` and `keep` rewrite or remove the
/// column the model would resolve the name through.
fn metadata_filter_lowers(prefix: &[Stage], expr: &LabelFilterExpr) -> bool {
    let mut names: Vec<&str> = Vec::new();
    let mut servable = true;
    pulsus_logql::for_each_label_filter(expr, |node: &LabelFilterExpr| match node {
        LabelFilterExpr::Match(m) => {
            if super::predicate::metadata_leaf_is_servable(&m.name, m.op).is_err() {
                servable = false;
            } else {
                names.push(m.name.as_str());
            }
        }
        // A numeric comparison is a comparison OR a conversion failure
        // that also sets the error label, and an `ip()` form is an
        // address match. Neither has an `Equivalent` predicate.
        LabelFilterExpr::Compare { .. } | LabelFilterExpr::Ip { .. } => servable = false,
        LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => {}
    });
    if !servable || names.is_empty() {
        return false;
    }
    for stage in prefix {
        match stage {
            Stage::Parser(_) | Stage::Unpack => return false,
            Stage::LabelFormat(fmts) => {
                if fmts
                    .iter()
                    .any(|f| names.contains(&super::compile::label_fmt_dst(f)))
                {
                    return false;
                }
            }
            Stage::Drop(elems) => {
                if elems.iter().any(|e| names.contains(&e.label.as_str())) {
                    return false;
                }
            }
            Stage::Keep(elems) => {
                if names
                    .iter()
                    .any(|n| !elems.iter().any(|e| e.label.as_str() == *n))
                {
                    return false;
                }
            }
            Stage::LineFilter(_)
            | Stage::LabelFilter(_)
            | Stage::LineFormat(_)
            | Stage::Decolorize
            | Stage::Unwrap(_) => {}
        }
    }
    true
}

/// One flag per pipeline stage: `true` exactly for a label-filter stage
/// that compiles into the statement (issue #544).
fn metadata_filter_flags(pipeline: &[Stage]) -> Vec<bool> {
    pipeline
        .iter()
        .enumerate()
        .map(|(i, stage)| match stage {
            Stage::LabelFilter(expr) => metadata_filter_lowers(&pipeline[..i], expr),
            _ => false,
        })
        .collect()
}

/// The lowered structured-metadata label filters of `pipeline`, or `None`
/// when no label-filter stage lowers and nothing changes (issue #544).
pub(crate) fn compile_metadata_label_filters(pipeline: &[Stage]) -> Option<MetadataFilterPlan> {
    let flags = metadata_filter_flags(pipeline);
    let stages: Vec<Stage> = pipeline
        .iter()
        .zip(flags)
        .filter_map(|(stage, lowered)| match stage {
            Stage::LabelFilter(_) if lowered => Some(stage.clone()),
            _ => None,
        })
        .collect();
    if stages.is_empty() {
        return None;
    }
    Some(MetadataFilterPlan { stages })
}

/// A pushed-down predicate whose soundness is conditional on state the
/// planner cannot see (issue #507, W3).
///
/// A parsed-name filter's fragment reads a key of the line. That is the
/// label the evaluator resolved **provided no selected stream carries a
/// label of the same name** — where one does, the stream label wins the
/// collision and the line's key is renamed, so the fragment would compare
/// the wrong value and drop a row the evaluator keeps.
///
/// A stream label is constant across every row the statement reads, so no
/// per-row predicate can test the proviso; it is knowable exactly once,
/// after stage 2 resolves the label sets. The other half of the same
/// hazard — a structured-metadata key of the same name — is per row, and
/// the fragment's own whole-value guard tests it inside the statement.
/// Two facts with two lifetimes, each checked where it is knowable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProvisoPredicate {
    /// The label name the fragment reads.
    pub(crate) name: String,
    pub(crate) fragment: CheckedFragment,
    /// The stem of a name ending `_extracted` (issue #624, part 3d-3): a
    /// stream carrying the stem as a label keeps every row, since there a
    /// hit on the stem lands under this name.
    pub(crate) stream_guard: Option<String>,
}

/// Compiles the parsed-name label filters of `pipeline` into fragments for
/// the third statement (issue #507, W3, arm 3).
///
/// # The chain shape this serves
///
/// ```text
/// {selector} <line filters> | <one parser> | <name> = "v"
///                                          | <name> <cmp> <number>
/// ```
///
/// **Two independent conditions stop the walk, and neither implies the
/// other:**
///
/// * a **line-rewriting** stage — `| line_format`, `| decolorize`,
///   `| unpack` — ends it, because a filter after one reads rewritten text
///   that no expression over the stored line reproduces. Same rule and
///   same reason as [`compile_line_filters`]' own `break`;
/// * a **parser-ordering** rule: the name must come from a parser that has
///   run, and from exactly one. With no parser the name is a stream label
///   or a metadata key, neither of which the fragment reads; with two, the
///   name could come from either and the fragment reads only one.
///
/// A stage that renames or removes a label — `| label_format`, `| drop`,
/// `| keep` — also ends the walk, because the name stops meaning what the
/// parser gave it.
///
/// # Rows it drops
///
/// **None the evaluator keeps, provided no selected stream carries the
/// name as a label.** That proviso travels on [`ProvisoPredicate`] and is
/// checked by `exec`'s `stage3_predicates`, immediately after stage 2.
/// Everything else is inside the fragment — see
/// [`super::predicate::parsed_string_filter`].
pub(crate) fn compile_parsed_label_filters(pipeline: &[Stage]) -> Vec<ProvisoPredicate> {
    let mut parser: Option<&ParserStage> = None;
    let mut out = Vec::new();
    for stage in pipeline {
        match stage {
            Stage::LineFilter(_) => {}
            Stage::Parser(p) => {
                if parser.is_some() {
                    // A second parser: a later name could come from
                    // either, and a fragment reads only one.
                    return out;
                }
                parser = Some(p);
            }
            Stage::LabelFilter(expr) => {
                let Some(active_parser) = parser else {
                    return out;
                };
                // A filter this cell cannot serve still RUNS in the
                // evaluator, and it rewrites nothing and renames nothing,
                // so the walk continues past it.
                if let Some(pred) = compile_one_parsed_filter(expr, active_parser) {
                    out.push(pred);
                }
            }
            // A line rewrite, or a stage that renames or removes a label.
            _ => return out,
        }
    }
    out
}

/// The stem of a label name ending `_extracted`, for
/// [`ProvisoPredicate::stream_guard`].
fn stem_of(name: &str) -> Option<String> {
    name.strip_suffix("_extracted")
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// One label-filter leaf, or `None` when this cell does not serve it.
///
/// A conjunction or a disjunction is refused: each leaf would carry its
/// own proviso, and one fragment carries one name.
fn compile_one_parsed_filter(
    expr: &LabelFilterExpr,
    parser: &ParserStage,
) -> Option<ProvisoPredicate> {
    match expr {
        LabelFilterExpr::Match(m) => {
            super::predicate::parsed_string_filter(&m.name, m.op, &m.value, parser)
                .ok()
                .map(|fragment| ProvisoPredicate {
                    name: m.name.clone(),
                    fragment,
                    stream_guard: stem_of(&m.name),
                })
        }
        LabelFilterExpr::Compare { name, op, rhs } => {
            // The threshold is the `f64` OUR unit parser produced, never a
            // re-parse of the literal's text: a size suffix is
            // interpreted by that parser and the database has no
            // equivalent function.
            let threshold = super::pipeline::json_number_threshold(rhs)?;
            super::predicate::parsed_numeric_filter(name, *op, threshold, parser)
                .ok()
                .map(|fragment| ProvisoPredicate {
                    name: name.clone(),
                    fragment,
                    stream_guard: stem_of(name),
                })
        }
        LabelFilterExpr::Ip { .. } | LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => None,
    }
}

/// What one line filter does to the lines it sees (issue #624, part 7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LineFilterEffect<'a> {
    /// It cannot exclude a line: the reference runs no filter.
    KeepsAll,
    /// It excludes every line.
    DropsAll,
    /// It filters with these alternatives: the filter itself, or a
    /// positive `or` group without the alternatives that keep every line.
    Filters(std::borrow::Cow<'a, LineFilter>),
}

/// The one rule (issue #624, part 7, D7.1–D7.3), read by the planner, the
/// SQL mint and the in-process compile. An alternative keeps every line
/// when it is `|=` of `""`, or `|~` of a pattern
/// [`pulsus_re2::reference_true_filter`] accepts. A positive filter keeps
/// every line when every alternative does, and otherwise loses those that
/// do, as the reference's `newOrFilter` drops a `TrueFilter`
/// (`pkg/logql/log/filter.go:309-322 @ v3.7.4`); a negative filter with any
/// such alternative drops every line. A filter with an `ip(…)` or `word(…)`
/// alternative is not classified.
///
/// The caller validates every regex alternative first (D7.9): this reads
/// the pattern and never refuses one.
pub(crate) fn line_filter_effect(lf: &LineFilter) -> LineFilterEffect<'_> {
    use pulsus_logql::{LineFilterOp, LineMatch};
    let keeps = |line_match: &LineMatch| match (line_match, lf.op) {
        (LineMatch::Text(v), LineFilterOp::Contains | LineFilterOp::NotContains) => v.is_empty(),
        (LineMatch::Text(v), LineFilterOp::Regex | LineFilterOp::NotRegex) => {
            pulsus_re2::reference_true_filter(v)
        }
        (LineMatch::Ip(_) | LineMatch::Words(_), _) => false,
    };
    if !lf.alternatives().all(|m| matches!(m, LineMatch::Text(_))) || !lf.alternatives().any(keeps)
    {
        return LineFilterEffect::Filters(std::borrow::Cow::Borrowed(lf));
    }
    if matches!(lf.op, LineFilterOp::NotContains | LineFilterOp::NotRegex) {
        return LineFilterEffect::DropsAll;
    }
    let mut left = lf.alternatives().filter(|m| !keeps(m)).cloned();
    match left.next() {
        None => LineFilterEffect::KeepsAll,
        Some(head) => LineFilterEffect::Filters(std::borrow::Cow::Owned(LineFilter {
            op: lf.op,
            head,
            or_matches: left.collect(),
        })),
    }
}

/// The pipeline the reference runs (issue #624, part 7, D7.4): a stage that
/// keeps every line is removed, a pruned `or` group replaces its stage,
/// and every other stage, a filter that drops every line among them, is
/// kept. A label-filter stage that is one `=~` leaf the reference treats as
/// matching everything is removed too (issue #839). Borrowed when nothing
/// changes.
///
/// Every regex alternative is validated first, as it is validated today
/// at its position (D7.9): unanchored before the first `line_format`,
/// `decolorize` or `unpack`, as the database reads it after one. A stage
/// with a pattern that fails is left as written and is not classified, so
/// today's seams refuse it in today's order (a bad matcher regex is still
/// reported before a bad line-filter one). The `Err` arm is not taken
/// today.
pub(crate) fn effective_pipeline(
    stages: &[Stage],
) -> Result<std::borrow::Cow<'_, [Stage]>, ReadError> {
    let mut rewritten = false;
    let mut out: Option<Vec<Stage>> = None;
    for (i, stage) in stages.iter().enumerate() {
        let replacement = match stage {
            Stage::LineFormat(_) | Stage::Decolorize | Stage::Unpack => {
                rewritten = true;
                None
            }
            Stage::LineFilter(lf) => {
                let regex = matches!(
                    lf.op,
                    pulsus_logql::LineFilterOp::Regex | pulsus_logql::LineFilterOp::NotRegex
                );
                let valid = !regex
                    || lf.alternatives().all(|alt| match alt {
                        pulsus_logql::LineMatch::Text(value) if rewritten => {
                            super::pipeline::compile_regex_as_database(value).is_ok()
                        }
                        pulsus_logql::LineMatch::Text(value) => {
                            super::pipeline::validate_unanchored_regex(value).is_ok()
                        }
                        _ => true,
                    });
                if !valid {
                    // Left as written: today's seam refuses it, at the
                    // point in planning it refuses it today.
                    None
                } else {
                    match line_filter_effect(lf) {
                        LineFilterEffect::KeepsAll => Some(None),
                        LineFilterEffect::Filters(std::borrow::Cow::Owned(pruned)) => {
                            Some(Some(Stage::LineFilter(pruned)))
                        }
                        LineFilterEffect::DropsAll
                        | LineFilterEffect::Filters(std::borrow::Cow::Borrowed(_)) => None,
                    }
                }
            }
            // Issue #839: one `=~` leaf the reference turns into
            // `TrueFilter` (`NoopLabelFilter`), which keeps every line and
            // changes no label, wherever it stands.
            Stage::LabelFilter(LabelFilterExpr::Match(m))
                if m.op == MatchOp::Re && pulsus_re2::reference_true_filter(&m.value) =>
            {
                Some(None)
            }
            _ => None,
        };
        match (replacement, &mut out) {
            (Some(next), None) => {
                let mut stages_left: Vec<Stage> = stages[..i].to_vec();
                stages_left.extend(next);
                out = Some(stages_left);
            }
            (Some(next), Some(v)) => v.extend(next),
            (None, Some(v)) => v.push(stage.clone()),
            (None, None) => {}
        }
    }
    Ok(match out {
        Some(v) => std::borrow::Cow::Owned(v),
        None => std::borrow::Cow::Borrowed(stages),
    })
}

/// [`effective_pipeline`] over a log query (issue #624, part 7).
fn effective_log_expr(le: &LogExpr) -> Result<std::borrow::Cow<'_, LogExpr>, ReadError> {
    Ok(match effective_pipeline(&le.pipeline)? {
        std::borrow::Cow::Borrowed(_) => std::borrow::Cow::Borrowed(le),
        std::borrow::Cow::Owned(pipeline) => std::borrow::Cow::Owned(LogExpr {
            selector: le.selector.clone(),
            pipeline,
        }),
    })
}

/// [`effective_pipeline`] over a range aggregation's operand (issue #624,
/// part 7).
fn effective_range(range: &LogRange) -> Result<std::borrow::Cow<'_, LogRange>, ReadError> {
    Ok(match effective_pipeline(&range.selector.pipeline)? {
        std::borrow::Cow::Borrowed(_) => std::borrow::Cow::Borrowed(range),
        std::borrow::Cow::Owned(pipeline) => std::borrow::Cow::Owned(LogRange {
            selector: LogExpr {
                selector: range.selector.selector.clone(),
                pipeline,
            },
            ..range.clone()
        }),
    })
}

// NOTE: the file is a `plan_`-prefixed sibling, not `plan/drop_order.rs`.
// A `plan/` directory is swallowed by a common global gitignore rule, so
// the source would never be committed.
#[cfg(test)]
#[path = "plan_drop_order.rs"]
mod drop_order;

// Issue #293: the paired pinned-stack gate, including the BODY of the
// recursive `build_metric_node` this issue deleted, with two substituted
// child accessors — not the historical function itself. It has
// to be compiled in this module because it calls six `plan.rs`-private
// items; see that file's header.
#[cfg(test)]
#[path = "plan_recursive_control.rs"]
mod recursive_control;

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;

    /// Issue #507: the range step's rules follow the reference's sample
    /// extractor: which parent `sum` hands its grouping down, and the parser
    /// hints over the grouping the extractor receives.
    #[test]
    fn range_step_rules_follow_the_reference_sample_extractor() {
        use super::super::pipeline::{ParentSum, ParserHints};
        let parent_sum = |keeps_error, keeps_preserve, keeps_unwrapped| {
            Some(ParentSum {
                keeps_error,
                keeps_preserve,
                keeps_unwrapped,
            })
        };
        let hints_for = |active, requires_error, requires_preserve| ParserHints {
            active,
            requires_error,
            requires_preserve,
            no_labels: false,
        };
        let no_labels = ParserHints {
            no_labels: true,
            ..ParserHints::default()
        };
        let cases = [
            (
                r#"sum by (service_name) (count_over_time({a="b"} | json [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, false),
            ),
            (
                r#"sum(count_over_time({a="b"} | json [5m]))"#,
                parent_sum(false, false, false),
                no_labels,
            ),
            (
                r#"sum without (__error__) (count_over_time({a="b"} | json [5m]))"#,
                parent_sum(false, true, false),
                hints_for(false, false, false),
            ),
            (
                r#"sum by (service_name) (rate({a="b"} | json [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, false),
            ),
            (
                r#"sum by (service_name) (bytes_rate({a="b"} | json [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, false),
            ),
            (
                r#"sum by (service_name) (bytes_over_time({a="b"} | json [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, false),
            ),
            // Issue #624, part 4 (F3): under a parent `sum`, `sum_over_time`
            // and `rate` over an unwrapped range take the sum's grouping as
            // their own, as the reference injects it, so no parent sum is
            // left for the step rules to apply.
            (
                r#"sum by (service_name) (sum_over_time({a="b"} | json | unwrap latency [5m]))"#,
                None,
                hints_for(true, false, false),
            ),
            (
                r#"max by (service_name) (count_over_time({a="b"} | json [5m]))"#,
                None,
                hints_for(false, false, false),
            ),
            (
                r#"sum by (service_name) (max_over_time({a="b"} | json | unwrap latency [5m]))"#,
                None,
                hints_for(false, false, false),
            ),
            (
                r#"sum by (service_name) (rate_counter({a="b"} | json | unwrap latency [5m]))"#,
                None,
                hints_for(false, false, false),
            ),
            (
                r#"sum by (__error__) (count_over_time({a="b"} | json [5m]))"#,
                parent_sum(true, false, false),
                hints_for(true, true, false),
            ),
            (
                r#"sum by (__error___extracted) (count_over_time({a="b"} | json [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, true, false),
            ),
            (
                r#"sum by (service_name) (count_over_time({a="b"} | json | __error__!="" [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, true, false),
            ),
            (
                r#"sum(count_over_time({a="b"} | json | __error__!="" [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, true, false),
            ),
            (
                r#"sum by (latency) (sum_over_time({a="b"} | json | unwrap latency [5m]))"#,
                None,
                hints_for(true, false, false),
            ),
            (
                r#"sum without (service_name) (sum_over_time({a="b"} | json | unwrap latency [5m]))"#,
                None,
                hints_for(false, false, false),
            ),
            (
                r#"avg_over_time({a="b"} | json | unwrap latency [5m]) by (x)"#,
                None,
                hints_for(true, false, false),
            ),
            (
                r#"sum by (service_name) (count_over_time({a="b"} | logfmt | __preserve_error__="true" [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, true),
            ),
            (
                r#"sum by (service_name) (count_over_time({a="b"} | logfmt | label_format x=__preserve_error__ [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, true),
            ),
            (
                r#"sum by (service_name) (count_over_time({a="b"} | logfmt | line_format "{{.__error__}}" [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, false),
            ),
            (
                r#"sum by (service_name) (count_over_time({a="b"} | line_format "{{.__error__}}" | logfmt [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, true, false),
            ),
            (
                r#"sum by (service_name) (bytes_over_time({a="b"} | logfmt | line_format "{{.__error__}}" [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, true, false),
            ),
            (
                r#"sum by (service_name) (count_over_time({a="b"} | logfmt | __error__=~".*" [5m]))"#,
                parent_sum(false, false, false),
                hints_for(true, false, false),
            ),
        ];
        for (query, parent, hints) in cases {
            let mp = metric_mp(
                query,
                QuerySpec::Instant {
                    at_ns: 600_000_000_000,
                },
            )
            .expect(query);
            // Issue #624, part 5: an instant that lowered carries today's
            // aggregation on its payload.
            let client = match (&mp.client, &mp.value) {
                (Some(client), _) => client,
                (None, sql::MetricValue::Staged(s)) => &s.todays_route,
                (None, sql::MetricValue::Reduced(r)) => &r.todays_route,
                (None, _) => panic!("{query}: today's aggregation"),
            };
            let got = range_step_rules(
                client.range_op,
                &client.pipeline,
                client.grouping.as_deref(),
                &mp.vector_aggs,
            );
            assert_eq!((got.parent_sum, got.hints), (parent, hints), "{query}");
        }
    }

    use pulsus_logql::{parse, parse_selector};

    use super::*;

    use pulsus_logql::{CompareOp, LabelFilterExpr};

    fn selector(src: &str) -> StreamSelector {
        parse_selector(src).expect("parse selector")
    }

    /// Issue #286 accessor: the rendered text of a fragment list. No
    /// expected literal below moved.
    fn frags(fs: &[CheckedFragment]) -> Vec<&str> {
        fs.iter().map(CheckedFragment::as_sql).collect()
    }

    /// The same, for month literals.
    fn frags_of_months(ms: &[MonthLiteral]) -> Vec<&str> {
        ms.iter().map(MonthLiteral::as_sql).collect()
    }

    fn test_ctx() -> PlanCtx<'static> {
        PlanCtx {
            tenant: Box::leak(Box::new(
                pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            )),
            db: "pulsus",
            streams_idx: "log_streams_idx",
            streams: "log_streams",
            samples: "log_samples",
            rollup_table: "log_metrics_5s",
            rollup_res_ns: 5_000_000_000,
            scan_budget_bytes: 1024,
            pipeline_scan_factor: 10,
        }
    }

    fn metric_mp(query: &str, spec: QuerySpec) -> Result<MetricPlan, ReadError> {
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        let expr = parse(query).expect("parse");
        match plan(&expr, &params, &test_ctx())? {
            Plan::Metric(mp) => Ok(mp),
            Plan::Streams(_) | Plan::MetricBinary(_) => panic!("expected a Metric plan"),
        }
    }

    // --- Issue #221: approx_topk is instant-only, gated at the SOLE
    // --- VectorAggSpec producer (`parse_vector_agg_params`), so BOTH
    // --- plan routes (`metric_plan` for Range-bottomed chains,
    // --- `build_metric_node` for binary/literal trees) reject it.
    // --- (`range_spec()` is the shared helper defined further down.)

    fn plan_at(query: &str, spec: QuerySpec) -> Result<Plan, ReadError> {
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        plan(&parse(query).expect("parse"), &params, &test_ctx())
    }

    // --- Issue #288: repeated grouping labels are deduplicated at the
    // --- SOLE `VectorAggSpec` producer (`parse_vector_agg_params`), so
    // --- both plan routes and the variants fan-out see unique names,
    // --- while the AST keeps the duplicates the reference's parser also
    // --- keeps (pinned in pulsus-logql's snapshots).

    /// Extracts the grouping label lists of a planned metric query's
    /// vector-aggregation specs, whichever plan shape it took.
    fn planned_grouping_labels(query: &str, spec: QuerySpec) -> Vec<Vec<String>> {
        let aggs: Vec<VectorAggSpec> = match plan_at(query, spec).expect("plan") {
            Plan::Metric(mp) => mp.vector_aggs,
            Plan::MetricBinary(ref node) => match node {
                MetricNode::VectorAgg { aggs, .. } => aggs.clone(),
                other => panic!("expected a VectorAgg node, got {other:?}"),
            },
            Plan::Streams(_) => panic!("expected a metric plan"),
        };
        aggs.into_iter()
            .map(|(_, grouping, _)| grouping.map(|g| g.labels).unwrap_or_default())
            .collect()
    }

    /// `by (fp, fp)`, `by (fp, fp, fp)` and the postfix form all plan to
    /// the single deduped name (reference-probed: identical results to
    /// `by (fp)` on grafana/loki:3.7.4); a repeat combined with a
    /// distinct name keeps first-occurrence order; `without` repeats
    /// collapse the same way. Case-sensitive: `FP` and `fp` are two
    /// distinct names, both kept.
    #[test]
    fn repeated_grouping_labels_are_deduplicated_in_the_planned_spec() {
        let instant = QuerySpec::Instant {
            at_ns: 1_000_000_000_000,
        };
        for (query, want) in [
            (
                r#"sum by (fp, fp) (count_over_time({service_name="x"}[5m]))"#,
                vec!["fp"],
            ),
            (
                r#"sum by (fp, fp, fp) (count_over_time({service_name="x"}[5m]))"#,
                vec!["fp"],
            ),
            (
                r#"sum (count_over_time({service_name="x"}[5m])) by (fp, fp)"#,
                vec!["fp"],
            ),
            (
                r#"sum by (fp, env, fp) (count_over_time({service_name="x"}[5m]))"#,
                vec!["fp", "env"],
            ),
            (
                r#"sum without (env, fp, env) (count_over_time({service_name="x"}[5m]))"#,
                vec!["env", "fp"],
            ),
            (
                r#"topk by (fp, fp) (2, count_over_time({service_name="x"}[5m]))"#,
                vec!["fp"],
            ),
            (
                r#"sum by (FP, fp) (count_over_time({service_name="x"}[5m]))"#,
                vec!["FP", "fp"],
            ),
        ] {
            assert_eq!(
                planned_grouping_labels(query, instant),
                vec![want.iter().map(|s| s.to_string()).collect::<Vec<_>>()],
                "{query}"
            );
        }
    }

    /// The hash-set tier (fix round 1, U5): lists past the linear-scan
    /// threshold dedupe identically — first occurrence kept, order
    /// preserved — and a duplicate-free big list passes through whole.
    #[test]
    fn big_grouping_lists_dedupe_through_the_hash_set_tier() {
        let dup: Vec<String> = (0..40).map(|i| format!("l{}", i % 10)).collect();
        let deduped = dedup_grouping(Grouping {
            kind: GroupingKind::By,
            labels: dup,
        });
        let want: Vec<String> = (0..10).map(|i| format!("l{i}")).collect();
        assert_eq!(deduped.labels, want, "first occurrence, order preserved");

        let distinct: Vec<String> = (0..40).map(|i| format!("l{i}")).collect();
        let deduped = dedup_grouping(Grouping {
            kind: GroupingKind::By,
            labels: distinct.clone(),
        });
        assert_eq!(
            deduped.labels, distinct,
            "a duplicate-free big list is untouched"
        );
    }

    /// Fix round 1, U5 — the reproduction probe for the reviewer's
    /// measurement. PRINT-ONLY (wall-time asserts never gate CI): run
    /// with `cargo test --release -p pulsus-read --lib -- --ignored
    /// zz_print_dedup_grouping_timings --nocapture`. Builds the widest
    /// grouping lists the 131,072-byte query-text cap admits (distinct
    /// `l0..lN` names, and the all-duplicate `fp,fp,…` form), times the
    /// parse of the maximal query as the baseline, then times
    /// `dedup_grouping` on each shape.
    #[test]
    #[ignore = "generator: prints release-mode dedup timings for the U5 record"]
    fn zz_print_dedup_grouping_timings() {
        use std::time::Instant;

        // The widest distinct-name grouping the cap admits.
        let mut query = String::from("sum by (");
        let suffix = r#") (count_over_time({a="b"}[5m]))"#;
        let mut n_distinct = 0usize;
        loop {
            let name = format!("l{n_distinct}");
            if query.len() + name.len() + 1 + suffix.len() + 1 >= pulsus_logql::MAX_QUERY_BYTES {
                break;
            }
            if n_distinct > 0 {
                query.push(',');
            }
            query.push_str(&name);
            n_distinct += 1;
        }
        query.push_str(suffix);
        let started = Instant::now();
        let expr = parse(&query).expect("maximal query parses");
        let parse_ms = started.elapsed().as_secs_f64() * 1e3;
        let Expr::Metric(MetricExpr::Vector { ref grouping, .. }) = expr else {
            panic!("expected a vector aggregation");
        };
        let maximal = grouping.clone().expect("grouping");
        println!("distinct names: {n_distinct}; parse: {parse_ms:.1} ms");
        let started = Instant::now();
        let out = dedup_grouping(maximal);
        println!(
            "dedup (all-distinct): {:.3} ms -> {} names",
            started.elapsed().as_secs_f64() * 1e3,
            out.labels.len()
        );

        // The widest all-duplicate list the cap admits (`fp,` = 3 bytes).
        let n_dup = (pulsus_logql::MAX_QUERY_BYTES - 1 - 8 - suffix.len()) / 3;
        let doubled = Grouping {
            kind: GroupingKind::By,
            labels: vec!["fp".to_string(); n_dup],
        };
        let started = Instant::now();
        let out = dedup_grouping(doubled);
        println!(
            "dedup (all-duplicate, {n_dup} names): {:.3} ms -> {} names",
            started.elapsed().as_secs_f64() * 1e3,
            out.labels.len()
        );
    }

    /// The `MetricBinary` route dedupes through the same funnel: a
    /// vector-agg layer over a binary tree carries the deduped spec.
    #[test]
    fn repeated_grouping_labels_are_deduplicated_on_the_binary_route() {
        let got = planned_grouping_labels(
            r#"sum by (fp, fp) (count_over_time({service_name="x"}[5m]) + count_over_time({service_name="y"}[5m]))"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        );
        assert_eq!(got, vec![vec!["fp".to_string()]]);
    }

    /// The variants `__variant__` injection is guarded (issue #288): a
    /// variant that already groups `by (__variant__)` gains NO duplicate
    /// entry, and a deduped user grouping keeps exactly one of each name
    /// plus the injected index label.
    #[test]
    fn variants_injection_does_not_duplicate_the_variant_label() {
        let instant = QuerySpec::Instant {
            at_ns: 60_000_000_000,
        };
        for (query, want) in [
            (
                r#"variants(sum by (__variant__) (count_over_time({a="b"}[5m]))) of ({a="b"}[5m])"#,
                vec!["__variant__"],
            ),
            (
                r#"variants(sum by (fp, fp) (count_over_time({a="b"}[5m]))) of ({a="b"}[5m])"#,
                vec!["__variant__", "fp"],
            ),
        ] {
            let plan = plan_at(query, instant).expect("plan");
            let Plan::MetricBinary(MetricNode::Variants { ref variants, .. }) = plan else {
                panic!("expected a variants plan for {query}");
            };
            let got: Vec<Vec<String>> = variants[0]
                .vector_aggs()
                .iter()
                .map(|(_, g, _)| g.as_ref().map(|g| g.labels.clone()).unwrap_or_default())
                .collect();
            assert_eq!(
                got,
                vec![want.iter().map(|s| s.to_string()).collect::<Vec<_>>()],
                "{query}"
            );
        }
    }

    // --- issue #240 AC7(b): the §3 invariant on both LogQL paths — an
    // uncompilable pushed-down regex is a 400-class plan-time rejection
    // (`bad regex: …`), never SQL handed to ClickHouse.

    fn expect_bad_regex(query: &str, spec: QuerySpec) {
        match plan_at(query, spec) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert!(reason.starts_with("bad regex: "), "{query}: {reason}");
            }
            other => panic!("{query}: expected a bad-regex rejection, got {other:?}"),
        }
    }

    #[test]
    fn an_uncompilable_pushed_down_line_filter_regex_rejects_at_plan_time() {
        let instant = QuerySpec::Instant {
            at_ns: 1_000_000_000_000,
        };
        expect_bad_regex(r#"{service_name="x"} |~ "(""#, instant);
        expect_bad_regex(r#"{service_name="x"} !~ "(""#, instant);
        expect_bad_regex(r#"{service_name="x"} |~ "ok" or "(""#, instant);
    }

    /// The metric caller (`compile_line_filters` at its second call
    /// site) rejects identically.
    #[test]
    fn an_uncompilable_line_filter_regex_in_a_metric_query_rejects_at_plan_time() {
        expect_bad_regex(
            r#"count_over_time({service_name="x"} |~ "(" [5m])"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        );
    }

    #[test]
    fn an_uncompilable_stream_matcher_regex_rejects_at_plan_time() {
        let instant = QuerySpec::Instant {
            at_ns: 1_000_000_000_000,
        };
        expect_bad_regex(r#"{service_name="x", app=~"("}"#, instant);
        expect_bad_regex(r#"{service_name="x", app!~"("}"#, instant);
    }

    /// Deterministic rejection order: `normalize_matchers` runs before
    /// `compile_line_filters` at both call sites, so a query carrying
    /// BOTH a bad matcher regex and a bad line-filter regex reports the
    /// matcher one. The two patterns produce distinct regex errors, so
    /// the assertion discriminates.
    #[test]
    fn a_bad_matcher_regex_wins_over_a_bad_line_filter_regex() {
        match plan_at(
            r#"{service_name="x", app=~"("} |~ "[""#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert!(reason.starts_with("bad regex: "), "{reason}");
                assert!(
                    reason.contains("missing closing )") || reason.contains('('),
                    "the MATCHER pattern's error, not the line filter's: {reason}"
                );
                assert!(
                    !reason.contains("[b"),
                    "must not be the line-filter pattern's error: {reason}"
                );
            }
            other => panic!("expected the matcher rejection, got {other:?}"),
        }
    }

    // --- issue #276: `label_replace(...)` planning ---------------------

    /// The #240 asymmetry, pinned as DELIBERATE: an uncompilable
    /// `label_replace` regex reports the WRAPPED `^(?:…)$` form — the
    /// reference compiles exactly that string and surfaces its compiler's
    /// error verbatim (live-probed, v3.7.4: `invalid regex in
    /// label_replace: error parsing regexp: missing closing ): `^(?:()$``)
    /// — while every other LogQL site reports the USER's raw pattern via
    /// `pipeline::bad_regex`. A "consistency fix" toward the raw pattern
    /// here would be a NEW divergence. Wording after the prefix is
    /// rust-regex's (the ledgered error-wording class); the STRUCTURE —
    /// prefix + wrapped pattern — is the pinned reference fact.
    #[test]
    fn label_replace_bad_regex_reports_the_wrapped_form_not_the_users_pattern() {
        match plan_at(
            r#"label_replace(count_over_time({service_name="x"}[5m]), "d", "r", "s", "(")"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert!(
                    reason.starts_with("invalid regex in label_replace: "),
                    "{reason}"
                );
                assert!(
                    reason.contains("^(?:()$"),
                    "must report the WRAPPED `^(?:…)$` form (issue #240 asymmetry): {reason}"
                );
                assert!(
                    !reason.starts_with("bad regex: "),
                    "must not route through the raw-pattern `bad_regex` seam: {reason}"
                );
            }
            other => panic!("expected the wrapped-regex rejection, got {other:?}"),
        }
    }

    /// A scalar-typed operand is a plan-time 400 (the reference 500s
    /// `unexpected expr type (*syntax.LiteralExpr) …` — ledgered
    /// `label-replace-scalar-operand-status`). Both the bare literal and
    /// a folded literal-only arithmetic tree reject; a series-producing
    /// operand anywhere in the tree (`vector(1) + 1`) plans.
    #[test]
    fn label_replace_over_a_scalar_typed_operand_is_rejected_at_plan_time() {
        let instant = QuerySpec::Instant {
            at_ns: 1_000_000_000_000,
        };
        for query in [
            r#"label_replace(2, "d", "r", "s", ".*")"#,
            r#"label_replace(1 + 1, "d", "r", "s", ".*")"#,
        ] {
            match plan_at(query, instant) {
                Err(ReadError::PipelineInvalid { reason }) => assert_eq!(
                    reason, "label_replace requires a vector operand, got a scalar expression",
                    "{query}"
                ),
                other => panic!("{query}: expected the scalar-operand rejection, got {other:?}"),
            }
        }
        assert!(
            plan_at(
                r#"label_replace(vector(1) + 1, "d", "r", "s", ".*")"#,
                instant
            )
            .is_ok(),
            "a series-producing operand must plan"
        );
    }

    /// Emission errors precede the fold's scalar-operand rejection — the
    /// reference's ordering (its parse-time regex error surfaces before
    /// the evaluator factory sees the literal operand).
    #[test]
    fn label_replace_regex_error_wins_over_the_scalar_operand_error() {
        match plan_at(
            r#"label_replace(2, "d", "r", "s", "(")"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert!(
                    reason.starts_with("invalid regex in label_replace: "),
                    "the regex error must win: {reason}"
                );
            }
            other => panic!("expected the regex rejection, got {other:?}"),
        }
    }

    /// Plan shape: `label_replace` over a range aggregation routes to
    /// `Plan::MetricBinary` with a `LabelReplace` node over an ordinary
    /// leaf, and composes under a vector aggregation.
    #[test]
    fn label_replace_plans_to_a_label_replace_node_over_the_ordinary_leaf() {
        let instant = QuerySpec::Instant {
            at_ns: 1_000_000_000_000,
        };
        match plan_at(
            r#"label_replace(count_over_time({service_name="x"}[5m]), "d", "r-$1", "s", "(.*)")"#,
            instant,
        ) {
            Ok(Plan::MetricBinary(MetricNode::LabelReplace { ref spec, .. })) => {
                assert_eq!(spec.dst, "d");
                assert_eq!(spec.replacement, "r-$1");
                assert_eq!(spec.src, "s");
                assert_eq!(spec.regex, "(.*)");
            }
            other => panic!("expected a LabelReplace plan, got {other:?}"),
        }
        match plan_at(
            r#"sum(label_replace(count_over_time({service_name="x"}[5m]), "d", "r", "s", ".*"))"#,
            instant,
        ) {
            Ok(Plan::MetricBinary(MetricNode::VectorAgg { .. })) => {}
            other => panic!("expected a VectorAgg over LabelReplace, got {other:?}"),
        }
    }

    /// The shape that bypassed the v1 design's gate: a vector chain
    /// bottoming at `MetricExpr::Range` goes through `metric_plan`, not
    /// `build_metric_node`.
    #[test]
    fn range_approx_topk_over_a_bare_range_agg_is_rejected() {
        match plan_at(r#"approx_topk(2, rate({app="x"}[5m]))"#, range_spec()) {
            Err(ReadError::PipelineInvalid { reason }) => assert_eq!(
                reason, "count min sketches are only supported on instant queries",
                "the reference's body, verbatim"
            ),
            other => panic!("expected the range approx_topk to be rejected, got {other:?}"),
        }
    }

    /// The `build_metric_node` route (a binary tree under the agg).
    #[test]
    fn range_approx_topk_over_a_binary_tree_is_rejected() {
        match plan_at(
            r#"approx_topk(2, rate({app="x"}[5m]) + rate({app="y"}[5m]))"#,
            range_spec(),
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert_eq!(
                    reason,
                    "count min sketches are only supported on instant queries"
                );
            }
            other => panic!("expected the range approx_topk to be rejected, got {other:?}"),
        }
    }

    /// Guards over-rejection: the same queries at `Instant` plan fine.
    #[test]
    fn instant_approx_topk_over_a_bare_range_agg_plans() {
        let planned = plan_at(
            r#"approx_topk(2, rate({app="x"}[5m]))"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        )
        .expect("instant approx_topk must plan");
        assert!(matches!(planned, Plan::Metric(_)));
        let planned = plan_at(
            r#"approx_topk(2, rate({app="x"}[5m]) + rate({app="y"}[5m]))"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        )
        .expect("instant approx_topk over a binary tree must plan");
        assert!(matches!(planned, Plan::MetricBinary(_)));
    }

    /// Issue #221 AC 20: every `VectorAggSpec` carrying `ApproxTopk` has
    /// `grouping == None` — structurally guaranteed by the parse-time
    /// grouping rejection, so `select_k_instant`'s group map always
    /// holds a single empty key on this path (row 8 of the exec
    /// accounting table holds structurally, not by convention).
    #[test]
    fn approx_topk_specs_never_carry_a_grouping() {
        let mp = metric_mp(
            r#"approx_topk(3, sum by (lvl) (count_over_time({app="x"}[1m])))"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        )
        .expect("plan");
        let approx: Vec<_> = mp
            .vector_aggs
            .iter()
            .filter(|(op, ..)| matches!(op, VectorAggOp::ApproxTopk))
            .collect();
        assert_eq!(approx.len(), 1);
        for (_, grouping, param) in approx {
            assert!(grouping.is_none(), "grouping is rejected at parse time");
            assert_eq!(*param, Some(3.0));
        }
        // The binary-tree route carries the same invariant.
        let planned = plan_at(
            r#"approx_topk(2, rate({app="x"}[5m]) + rate({app="y"}[5m]))"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000_000,
            },
        )
        .expect("plan");
        // Issue #272: E0509 — re-bind through a reference.
        let Plan::MetricBinary(MetricNode::VectorAgg { aggs, .. }) = &planned else {
            panic!("expected a VectorAgg node");
        };
        assert!(
            aggs.iter()
                .all(|(op, grouping, _)| !matches!(op, VectorAggOp::ApproxTopk)
                    || grouping.is_none())
        );
    }

    /// Test-gap flagged by the architect-plan review: a zero-step `Range`
    /// query must be rejected before it ever reaches the routing decision
    /// — `0.is_multiple_of(_)` is trivially `true`, so without this guard
    /// it would silently route to rollup and render `intDiv(_, 0)`.
    #[test]
    fn a_zero_step_range_query_is_rejected_as_an_invalid_step() {
        let err = metric_mp(
            r#"rate({env="prod"}[5m])"#,
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000,
                step_ns: 0,
            },
        )
        .unwrap_err();
        assert!(matches!(err, ReadError::InvalidStep));
    }

    /// Issue #227 (review round 2): a HOSTILE client `step` — one above the
    /// validated duration domain, including values that would narrow to a
    /// NEGATIVE `i64` — is rejected END-TO-END by the real planner with the
    /// named 400, never narrowed into the window/covering arithmetic.
    #[test]
    fn a_hostile_step_is_rejected_end_to_end_by_the_planner() {
        for hostile in [
            super::super::params::MAX_DURATION_NS as u64 + 1,
            i64::MAX as u64 + 1, // would narrow to i64::MIN
            u64::MAX,
        ] {
            let err = metric_mp(
                r#"rate({env="prod"}[5m])"#,
                QuerySpec::Range {
                    start_ns: 0,
                    end_ns: 1_000_000_000,
                    step_ns: hostile,
                },
            )
            .unwrap_err();
            assert!(
                matches!(
                    err,
                    ReadError::DurationOutOfRange { what: "step", value, .. } if value == hostile
                ),
                "hostile step {hostile} must be a named 400, got {err:?}"
            );
        }
    }

    /// The same boundary guards the LEAFLESS tree (`vector(1)`, `2 + 2`),
    /// which has no metric leaf to run `metric_plan`'s validation — a hostile
    /// step there must not reach `materialize_vector_lit`'s grid math.
    #[test]
    fn a_hostile_step_is_rejected_for_a_leafless_metric_tree() {
        let expr = parse("vector(1)").expect("parse");
        let params = QueryParams {
            spec: QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000,
                step_ns: u64::MAX,
            },
            limit: 100,
            direction: Direction::Backward,
        };
        match plan(&expr, &params, &test_ctx()) {
            Err(ReadError::DurationOutOfRange { what: "step", .. }) => {}
            other => panic!("expected a named duration rejection, got {other:?}"),
        }
    }

    /// Issue #227 review round 11: when the `start - range` scan widening
    /// UNDERFLOWS i64, the plan carries `start_ns == i64::MIN` with an
    /// INCLUSIVE lower bound — the logical bound sits below the
    /// representable domain, so a sample stored at exactly `i64::MIN`
    /// must survive the SQL predicate (the reference includes it). Both
    /// the range path and its instant analogue.
    #[test]
    fn scan_widening_underflow_makes_the_lower_bound_inclusive() {
        let mp = metric_mp(
            r#"count_over_time({env="prod"}[1ns])"#,
            QuerySpec::Range {
                start_ns: i64::MIN,
                end_ns: i64::MIN,
                step_ns: 1,
            },
        )
        .unwrap();
        assert_eq!(mp.start_ns, i64::MIN);
        assert_eq!(mp.scan_lower, ScanLowerBound::Inclusive);
        assert_eq!(mp.grid_start_ns, i64::MIN, "the emit grid is unwidened");

        let mp = metric_mp(
            r#"count_over_time({env="prod"}[1ns])"#,
            QuerySpec::Instant { at_ns: i64::MIN },
        )
        .unwrap();
        assert_eq!(mp.start_ns, i64::MIN);
        assert_eq!(mp.scan_lower, ScanLowerBound::Inclusive);
    }

    /// The negative control (the crux of the round-11 distinction): a
    /// LEGITIMATELY-computed `i64::MIN` lower bound — `start = i64::MIN +
    /// 1` minus `[1ns]`, no underflow — keeps EXCLUSIVE semantics, so a
    /// sample at exactly `i64::MIN` stays outside the window, as in the
    /// reference.
    #[test]
    fn a_legitimately_computed_i64_min_scan_bound_stays_exclusive() {
        let mp = metric_mp(
            r#"count_over_time({env="prod"}[1ns])"#,
            QuerySpec::Range {
                start_ns: i64::MIN + 1,
                end_ns: i64::MIN + 1,
                step_ns: 1,
            },
        )
        .unwrap();
        assert_eq!(mp.start_ns, i64::MIN, "exactly representable: (MIN+1) - 1");
        assert_eq!(mp.scan_lower, ScanLowerBound::Exclusive);

        let mp = metric_mp(
            r#"count_over_time({env="prod"}[1ns])"#,
            QuerySpec::Instant {
                at_ns: i64::MIN + 1,
            },
        )
        .unwrap();
        assert_eq!(mp.start_ns, i64::MIN);
        assert_eq!(mp.scan_lower, ScanLowerBound::Exclusive);
    }

    // --- Issue #343: the `offset` window shift ------------------------
    //
    // These own the INSTANT half of the shift, which the hermetic corpus
    // cannot see: an instant window is a SQL predicate, so `b19_offset.
    // test` — which drives the pure evaluator over every loaded row —
    // reaches only the range/sliding half. What a user experiences on an
    // instant query IS `start_ns`/`end_ns`, the bounds asserted here.

    const HOUR_NS: i64 = 3_600_000_000_000;
    const FIVE_MIN_NS: i64 = 300_000_000_000;

    /// A positive offset moves the whole instant window BACK by `d`, and
    /// the emitted-grid shift is recorded so a matrix can be put back.
    #[test]
    fn offset_shifts_the_instant_scan_window_back() {
        let at = 100 * HOUR_NS;
        let mp = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset 1h)"#,
            QuerySpec::Instant { at_ns: at },
        )
        .unwrap();
        assert_eq!(mp.end_ns, at - HOUR_NS, "the window's upper bound is T - d");
        assert_eq!(
            mp.start_ns,
            at - HOUR_NS - FIVE_MIN_NS,
            "and its lower bound is T - d - range"
        );
        assert_eq!(mp.grid_start_ns, mp.start_ns);
        assert_eq!(mp.scan_lower, ScanLowerBound::Exclusive);
        assert_eq!(mp.offset_ns, HOUR_NS);
    }

    /// `offset 0s` is the IDENTITY — byte-identical to the same query
    /// without an offset. It is a distinct SPELLING (bare `offset 0` is a
    /// reference 400), never a distinct plan.
    #[test]
    fn a_zero_offset_plans_identically_to_no_offset() {
        let spec = QuerySpec::Instant {
            at_ns: 100 * HOUR_NS,
        };
        let with = metric_mp(r#"count_over_time({env="prod"}[5m] offset 0s)"#, spec).unwrap();
        let without = metric_mp(r#"count_over_time({env="prod"}[5m])"#, spec).unwrap();
        assert_eq!(with, without);
        assert_eq!(with.offset_ns, 0);
    }

    /// **The sign, which is the whole trap.** A NEGATIVE offset is a
    /// reference 200 and shifts the window FORWARD. Written as an
    /// absolute-value subtraction the planner reads correctly and
    /// silently evaluates `(T-d-range, T-d]` instead — so this asserts
    /// the bounds are ABOVE `at`, and asserts they differ from the
    /// positive-offset plan, which an `|d|` implementation could not do.
    #[test]
    fn a_negative_offset_shifts_the_window_forward_not_back() {
        let at = 100 * HOUR_NS;
        let ahead = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset -1h)"#,
            QuerySpec::Instant { at_ns: at },
        )
        .unwrap();
        assert_eq!(ahead.end_ns, at + HOUR_NS, "T - (-d) is T + d");
        assert_eq!(ahead.start_ns, at + HOUR_NS - FIVE_MIN_NS);
        assert_eq!(ahead.offset_ns, -HOUR_NS);

        let behind = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset 1h)"#,
            QuerySpec::Instant { at_ns: at },
        )
        .unwrap();
        assert_ne!(
            ahead.end_ns, behind.end_ns,
            "an absolute-value shift would make these equal"
        );
        assert_eq!(
            ahead.end_ns - behind.end_ns,
            2 * HOUR_NS,
            "the two windows sit a full 2d apart, one either side of T"
        );
    }

    /// The range shape: the SCAN and the EMIT GRID both move, and
    /// `offset_ns` carries the shift the evaluator adds back so the
    /// matrix comes out on the caller's grid.
    #[test]
    fn offset_shifts_the_range_scan_and_grid_together() {
        let start = 100 * HOUR_NS;
        let end = start + HOUR_NS;
        let spec = QuerySpec::Range {
            start_ns: start,
            end_ns: end,
            step_ns: FIVE_MIN_NS as u64,
        };
        let mp = metric_mp(r#"count_over_time({env="prod"}[5m] offset 1h)"#, spec).unwrap();
        assert_eq!(mp.grid_start_ns, start - HOUR_NS);
        assert_eq!(mp.end_ns, end - HOUR_NS);
        assert_eq!(
            mp.start_ns,
            start - HOUR_NS - FIVE_MIN_NS,
            "the scan still reaches a full [range] below the grid"
        );
        assert_eq!(mp.offset_ns, HOUR_NS);

        // The SPAN is preserved: an offset translates the domain, it does
        // not widen it, so the byte budget of an offset query matches the
        // same query without one.
        let plain = metric_mp(r#"count_over_time({env="prod"}[5m])"#, spec).unwrap();
        assert_eq!(mp.end_ns - mp.start_ns, plain.end_ns - plain.start_ns);
    }

    /// The LARGEST offset that exists — `offset 43800h`, the 5-year cap —
    /// shifts both bounds by its exact amount and answers empty against
    /// 1970 data. No error, no wrap, no clamp.
    ///
    /// **This one is REPRESENTABLE** (`0 - 1.5768e17` is far inside
    /// `i64`), which is why it exercises no rail: the shipped
    /// `saturating_sub` and today's `checked_sub` agree here exactly. The
    /// rail behaviour is owned by
    /// [`offset_off_the_timestamp_axis_plans_the_degenerate_empty_window`]
    /// below, which needs a near-rail REQUEST rather than a large offset —
    /// the cap makes that the only way to reach it.
    #[test]
    fn the_largest_accepted_offset_shifts_exactly_rather_than_erroring() {
        let mp = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset 43800h)"#,
            QuerySpec::Instant { at_ns: 0 },
        )
        .unwrap();
        assert!(!mp.empty_domain, "5 years back from 1970 is representable");
        assert_eq!(
            mp.end_ns,
            -pulsus_logql::MAX_QUERY_SPAN_NS,
            "T - d, exactly"
        );
        assert_eq!(mp.start_ns, mp.end_ns - FIVE_MIN_NS);
    }

    /// Issue #343 boundary fix: when the shift leaves the representable
    /// timestamp axis the planner substitutes the DEGENERATE empty
    /// evaluation domain and raises `empty_domain` — it does NOT clamp
    /// onto the `i64` rail (which relocated the window) and it does NOT
    /// refuse (an ordinary offset over a near-rail request is a legitimate
    /// query).
    ///
    /// **THE 5-YEAR CAPS DO NOT MAKE THIS UNREACHABLE, and that is the
    /// point of the cases chosen.** The caps bound `offset`, `[range]` and
    /// the query SPAN — none of them bounds where on the axis the request
    /// SITS. `start`/`end`/`time` are plain `i64` nanoseconds at the API
    /// (`logs_api::params::parse_ts` accepts the whole domain), so a
    /// request within 5 years of a rail plus an ORDINARY offset still
    /// leaves it. Both cases below use a 1-hour offset and a 60-second
    /// span; only the request's position is extreme.
    #[test]
    fn offset_off_the_timestamp_axis_plans_the_degenerate_empty_window() {
        // Instant, high rail: `at` one hour below MAX, shifted forward.
        let instant = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset -1h)"#,
            QuerySpec::Instant {
                at_ns: i64::MAX - HOUR_NS + 1,
            },
        )
        .unwrap();
        assert!(instant.empty_domain);
        assert_eq!(
            (instant.start_ns, instant.grid_start_ns, instant.end_ns),
            (0, 0, -1),
            "grid_start = 0 and end = -1: `end < grid_start`, so no grid \
             point exists and no timestamp is admitted"
        );
        assert_eq!(instant.scan_lower, ScanLowerBound::Exclusive);
        assert_eq!(instant.step_ns, None, "still an instant plan");

        // Range, low rail: `i64::MIN - 1h` underflows on the START bound
        // alone — one failing bound is enough. The span is 60s.
        let range = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset 1h)"#,
            QuerySpec::Range {
                start_ns: i64::MIN,
                end_ns: i64::MIN + 60_000_000_000,
                step_ns: FIVE_MIN_NS as u64,
            },
        )
        .unwrap();
        assert!(range.empty_domain);
        assert_eq!(
            (range.start_ns, range.grid_start_ns, range.end_ns),
            (0, 0, -1)
        );
        assert_eq!(
            range.step_ns.map(|d| d.get()),
            Some(FIVE_MIN_NS),
            "the validated step survives: the shape stays a matrix"
        );

        // The control: an ordinary shift is untouched by any of this.
        let ok = metric_mp(
            r#"count_over_time({env="prod"}[5m] offset 1h)"#,
            QuerySpec::Instant {
                at_ns: 100 * HOUR_NS,
            },
        )
        .unwrap();
        assert!(!ok.empty_domain);
        assert_eq!(ok.end_ns, 100 * HOUR_NS - HOUR_NS);
    }

    /// **The 5-year rule, place 3 of 3** (issue #343, owner mandate): the
    /// query's own `start`-to-`end` span. Checked once in [`plan`], so it
    /// covers streams and metric queries alike, against the SAME
    /// `pulsus_logql::MAX_QUERY_SPAN_NS` the parser bounds `offset` and
    /// `[range]` against.
    ///
    /// This is the place the parser cannot see and the one that closes the
    /// remaining hole: a 1677 `start` with an ordinary `offset 1h` was
    /// accepted and still walked off the representable domain. It bounds
    /// the SPAN only — a near-rail request of ordinary width stays legal,
    /// which is why the degenerate-window path above is still reachable.
    #[test]
    fn a_query_span_over_five_years_is_refused() {
        const CAP: i64 = pulsus_logql::MAX_QUERY_SPAN_NS;
        let spec = |start_ns: i64, end_ns: i64| QuerySpec::Range {
            start_ns,
            end_ns,
            step_ns: FIVE_MIN_NS as u64,
        };
        // At the cap: accepted.
        metric_mp(r#"count_over_time({env="prod"}[5m])"#, spec(0, CAP)).expect("exactly 5 years");
        // One nanosecond over: refused, for a metric query...
        assert!(matches!(
            metric_mp(r#"count_over_time({env="prod"}[5m])"#, spec(0, CAP + 1)),
            Err(ReadError::QuerySpanTooLong { .. })
        ));
        // ...and for a plain streams query, which never reaches
        // `metric_plan` at all.
        assert!(matches!(
            plan_at(r#"{env="prod"}"#, spec(0, CAP + 1)),
            Err(ReadError::QuerySpanTooLong { .. })
        ));
        // The 1677 hole, closed: the span is what refuses it, not the
        // offset (which is an ordinary hour).
        assert!(matches!(
            metric_mp(
                r#"count_over_time({env="prod"}[5m] offset 1h)"#,
                spec(i64::MIN, 0)
            ),
            Err(ReadError::QuerySpanTooLong { .. })
        ));
        // An INSTANT query has no span to bound, so a near-rail `at` is
        // still planned — the degenerate-window path stays live.
        metric_mp(
            r#"count_over_time({env="prod"}[5m])"#,
            QuerySpec::Instant { at_ns: i64::MAX },
        )
        .expect("an instant query carries no span");
    }

    /// The shared scan and the variant windows of one `variants(...)`
    /// plan: `(scan.start_ns, scan.end_ns, [variant window bounds])`.
    fn variants_windows(query: &str, spec: QuerySpec) -> (i64, i64, Vec<(i64, i64)>) {
        match &plan_at(query, spec).expect("plans") {
            Plan::MetricBinary(MetricNode::Variants { scan, variants, .. }) => (
                scan.start_ns,
                scan.end_ns,
                variants
                    .iter()
                    .map(|variant| match variant.window() {
                        ClientWindow::Instant { start_ns, end_ns } => (start_ns, end_ns),
                        ClientWindow::Range {
                            grid_start_ns,
                            end_ns,
                            ..
                        } => (grid_start_ns, end_ns),
                    })
                    .collect(),
            ),
            other => panic!("expected a variants plan, got {other:?}"),
        }
    }

    /// **A variant's window comes from its OWN offset, over the single
    /// shared scan of the COMMON range's window** — the reference's model,
    /// measured against the pinned v3.7.4 container with a seeded store
    /// (issue #343): a variant reads its shifted window INTERSECTED with
    /// the common one.
    ///
    /// So a variant offset the common range does not share is planned, not
    /// refused: the reference answers such a query 200 in every shape
    /// probed, `3` where the common window covers the shifted data and
    /// empty where it does not. This asserts the plan that produces that —
    /// the variant window moves, the scan does not.
    #[test]
    fn a_variant_carries_its_own_offset_over_the_common_ranges_scan() {
        let at = 100 * HOUR_NS;
        let (scan_start, scan_end, windows) = variants_windows(
            r#"variants(count_over_time({env="prod"}[5m] offset 1h)) of ({env="prod"}[5m])"#,
            QuerySpec::Instant { at_ns: at },
        );
        // The scan is the COMMON range's, unshifted and NOT widened to
        // cover the variant: union-widening would answer 3 where the
        // reference answers empty, which is a divergence, not a fix.
        assert_eq!((scan_start, scan_end), (at - FIVE_MIN_NS, at));
        // The variant's window IS shifted, by its own offset.
        assert_eq!(windows, vec![(at - HOUR_NS - FIVE_MIN_NS, at - HOUR_NS)]);
        assert!(
            windows[0].1 < scan_start,
            "this pair does not overlap at all, which is what makes the \
             reference's answer for it empty rather than partial"
        );
    }

    /// The other three arrangements, each pinned by the same probe.
    #[test]
    fn every_variant_offset_arrangement_plans_with_its_own_window() {
        let at = 100 * HOUR_NS;
        let spec = QuerySpec::Instant { at_ns: at };

        // UNIFORM: scan and variant move together, and the variant's
        // window sits inside the scan — the case that answers 3.
        let (s0, s1, windows) = variants_windows(
            r#"variants(count_over_time({env="prod"}[5m] offset 1h)) of ({env="prod"}[5m] offset 1h)"#,
            spec,
        );
        assert_eq!((s0, s1), (at - HOUR_NS - FIVE_MIN_NS, at - HOUR_NS));
        assert_eq!(windows, vec![(at - HOUR_NS - FIVE_MIN_NS, at - HOUR_NS)]);

        // The COMMON range carries the offset and the variant does not:
        // the scan moves, the variant window does not.
        let (s0, s1, windows) = variants_windows(
            r#"variants(count_over_time({env="prod"}[5m])) of ({env="prod"}[5m] offset 1h)"#,
            spec,
        );
        assert_eq!((s0, s1), (at - HOUR_NS - FIVE_MIN_NS, at - HOUR_NS));
        assert_eq!(windows, vec![(at - FIVE_MIN_NS, at)]);

        // TWO variants, only the first offset: each gets its own window
        // off ONE scan. The reference returns only the second one's
        // series for exactly this shape.
        let (s0, s1, windows) = variants_windows(
            r#"variants(count_over_time({env="prod"}[5m] offset 1h), count_over_time({env="prod"}[5m])) of ({env="prod"}[5m])"#,
            spec,
        );
        assert_eq!((s0, s1), (at - FIVE_MIN_NS, at));
        assert_eq!(
            windows,
            vec![
                (at - HOUR_NS - FIVE_MIN_NS, at - HOUR_NS),
                (at - FIVE_MIN_NS, at),
            ]
        );

        // `offset 0s` on the variant against no offset on the common
        // range is the identity — the same window, not merely the same
        // `Option` shape.
        let (_, _, zero) = variants_windows(
            r#"variants(count_over_time({env="prod"}[5m] offset 0s)) of ({env="prod"}[5m])"#,
            spec,
        );
        let (_, _, absent) = variants_windows(
            r#"variants(count_over_time({env="prod"}[5m])) of ({env="prod"}[5m])"#,
            spec,
        );
        assert_eq!(zero, absent);
    }

    /// Issue #227: a range query NO LONGER routes to the 5s rollup on a
    /// resolution-dividing step — the rollup cannot reproduce Loki's
    /// per-event sliding-window boundary, so every range read is raw. Since
    /// issue #624 a clean counting one is counted in the database.
    #[test]
    fn a_range_query_routes_to_the_sliding_raw_path_regardless_of_step() {
        let mp = metric_mp(
            r#"rate({env="prod"}[5m])"#,
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
        )
        .unwrap();
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert!(!mp.rollup);
        assert!(
            mp.client.is_none(),
            "a clean counting range read is counted in the database"
        );
        assert_eq!(
            mp.routing.reason,
            "raw: sliding range aggregation in the database (issue #624)"
        );
    }

    // -----------------------------------------------------------------
    // Issue #286 AC17: `MetricPlan::source_shape` is total for every plan
    // `metric_plan` builds — the property `exec::metric_source`'s `.expect`
    // rests on.
    // -----------------------------------------------------------------

    /// Every plan shape this crate can actually produce carries a renderable
    /// column pair.
    ///
    /// Every route is covered: the raw range, the raw instant and, since
    /// issue #614, the rollup range, whose shapes are the rollup ones.
    /// The inverse is covered by
    /// `sql::tests::metric_shape_round_trips_through_from_columns_for_every_variant`,
    /// which iterates `MetricShape::ALL`.
    #[test]
    fn source_shape_is_total_for_every_plan_metric_plan_builds() {
        for (query, spec) in [
            (
                r#"sum(bytes_rate({env="prod"}[5m]))"#,
                QuerySpec::Range {
                    start_ns: 0,
                    end_ns: 1_000_000_000_000,
                    step_ns: 60_000_000_000,
                },
            ),
            (
                r#"rate({env="prod"}[5m])"#,
                QuerySpec::Range {
                    start_ns: 0,
                    end_ns: 1_000_000_000_000,
                    step_ns: 60_000_000_000,
                },
            ),
            (
                r#"bytes_over_time({env="prod"}[5m])"#,
                QuerySpec::Range {
                    start_ns: 0,
                    end_ns: 1_000_000_000_000,
                    step_ns: 60_000_000_000,
                },
            ),
            (
                r#"count_over_time({env="prod"}[5m])"#,
                QuerySpec::Instant { at_ns: 1_000 },
            ),
            (
                r#"bytes_over_time({env="prod"}[5m])"#,
                QuerySpec::Instant { at_ns: 1_000 },
            ),
        ] {
            let mp = metric_mp(query, spec).unwrap();
            let shape = mp
                .source_shape()
                .unwrap_or_else(|| panic!("no renderable shape for {query}"));
            // Issue #507: the plan carries the SHAPE rather than the
            // two strings, so this reads the shape back out of the value
            // it was written into.
            assert_eq!(sql::MetricValue::Shaped(shape), mp.value);
        }
    }

    /// Issue #227: a non-dividing step is also the sliding raw path (there is
    /// no longer a rollup-vs-raw distinction for range reads).
    #[test]
    fn a_range_query_with_a_non_dividing_step_still_slides_raw() {
        let mp = metric_mp(
            r#"rate({env="prod"}[5m])"#,
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 3_000_000_000,
            },
        )
        .unwrap();
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert!(!mp.rollup);
        assert_eq!(
            mp.routing.reason,
            "raw: sliding range aggregation in the database (issue #624)"
        );
    }

    /// Issue #425: changing the DERIVED `step` selects no storage path.
    ///
    /// A range aggregation with no parent `sum` never reads the rollup
    /// (`rollup::rollup_route`, issue #614), so the step decides no storage
    /// path for it: two plans differing ONLY in the step agree on the route,
    /// the reason string and the table. It fails if the step ever selects a
    /// table for such a query. The rollup route itself does test the step,
    /// against the rollup resolution, and only under a parent `sum`;
    /// that rule's own cases are in `rollup::tests` (issue #614,
    /// part 2).
    ///
    /// The two steps are the old derived value for a 501 s window
    /// (`2.004 s`, not a multiple of the 5 s rollup resolution) and the new
    /// one (`2 s`, also not) alongside `1 s`; `5 s` is included precisely
    /// because it DOES divide the resolution and would take the rollup arm
    /// if that arm were live.
    #[test]
    fn derived_step_does_not_move_the_range_route() {
        let route = |step_ns: u64| {
            let mp = metric_mp(
                r#"count_over_time({env="prod"}[5m])"#,
                QuerySpec::Range {
                    start_ns: 0,
                    end_ns: 501_000_000_000,
                    step_ns,
                },
            )
            .unwrap();
            (
                mp.routing.chosen,
                mp.routing.reason.clone(),
                mp.table.clone(),
                mp.rollup,
            )
        };
        let baseline = route(1_000_000_000);
        assert_eq!(baseline.0, RouteChoice::Raw);
        assert!(!baseline.3);
        for step_ns in [2_000_000_000u64, 2_004_000_000, 5_000_000_000] {
            assert_eq!(
                route(step_ns),
                baseline,
                "step {step_ns} ns moved the route"
            );
        }
    }

    /// Issue #227: a range query WITH a line filter is the pipeline/unwrap
    /// client path (a beyond-plain aggregation), still raw and sliding.
    #[test]
    fn a_range_line_filter_query_routes_to_raw_client_aggregation() {
        let mp = metric_mp(
            r#"count_over_time({env="prod"} |= "err" [5m])"#,
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
        )
        .unwrap();
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert!(!mp.rollup);
        // A plain line filter is pushed as a predicate, not a beyond-line
        // stage, so the read is counted in the database (issue #624).
        assert!(mp.client.is_none());
        assert_eq!(
            mp.routing.reason,
            "raw: sliding range aggregation in the database (issue #624)"
        );
        assert_eq!(mp.extra_predicates.len(), 1, "the line filter is pushed");
    }

    #[test]
    fn an_instant_query_routes_to_raw_with_a_named_reason() {
        let mp = metric_mp(
            r#"rate({env="prod"}[5m])"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000,
            },
        )
        .unwrap();
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert!(!mp.rollup);
        assert_eq!(mp.routing.reason, "raw: instant query");
    }

    /// Issue #227: rollup resolution is irrelevant to a range read now (it
    /// always slides raw) — an unconfigured resolution changes nothing.
    #[test]
    fn an_unconfigured_rollup_resolution_still_slides_raw_for_range() {
        let params = QueryParams {
            spec: QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
            limit: 100,
            direction: Direction::Backward,
        };
        let mut ctx = test_ctx();
        ctx.rollup_res_ns = 0;
        let expr = parse(r#"rate({env="prod"}[5m])"#).expect("parse");
        let mp = match plan(&expr, &params, &ctx).unwrap() {
            Plan::Metric(mp) => mp,
            Plan::Streams(_) | Plan::MetricBinary(_) => panic!("expected a Metric plan"),
        };
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert_eq!(
            mp.routing.reason,
            "raw: sliding range aggregation in the database (issue #624)"
        );
    }

    /// Precedence lock (code review fix, issue #12): `Instant` must win
    /// over every other raw-fallback reason an instant query also happens
    /// to satisfy — a line filter here would otherwise (wrongly) report
    /// "raw: line filter present" instead of "raw: instant query".
    #[test]
    fn an_instant_query_with_a_line_filter_still_reports_the_instant_reason() {
        let mp = metric_mp(
            r#"rate({env="prod"} |= "err" [5m])"#,
            QuerySpec::Instant {
                at_ns: 1_000_000_000,
            },
        )
        .unwrap();
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert_eq!(mp.routing.reason, "raw: instant query");
    }

    /// Precedence lock (code review fix, issue #12): an unconfigured
    /// rollup resolution must not shadow the "raw: instant query" reason
    /// either.
    #[test]
    fn an_instant_query_with_an_unconfigured_rollup_resolution_still_reports_the_instant_reason() {
        let params = QueryParams {
            spec: QuerySpec::Instant {
                at_ns: 1_000_000_000,
            },
            limit: 100,
            direction: Direction::Backward,
        };
        let mut ctx = test_ctx();
        ctx.rollup_res_ns = 0;
        let expr = parse(r#"rate({env="prod"}[5m])"#).expect("parse");
        let mp = match plan(&expr, &params, &ctx).unwrap() {
            Plan::Metric(mp) => mp,
            Plan::Streams(_) | Plan::MetricBinary(_) => panic!("expected a Metric plan"),
        };
        assert_eq!(mp.routing.chosen, RouteChoice::Raw);
        assert_eq!(mp.routing.reason, "raw: instant query");
    }

    #[test]
    fn single_positive_matcher_collapses_to_one_branch() {
        let normalized = normalize_matchers(&selector(r#"{service_name="checkout"}"#)).unwrap();
        assert_eq!(
            frags(&normalized.positive_branches),
            vec!["(key = 'service_name' AND val = 'checkout')"]
        );
        assert!(normalized.negative_branches.is_empty());
        assert!(normalized.probe_keys.is_empty());
    }

    #[test]
    fn duplicate_eq_on_the_same_key_and_value_dedups_to_one_branch() {
        let normalized = normalize_matchers(&selector(
            r#"{service_name="checkout", service_name="checkout"}"#,
        ))
        .unwrap();
        assert_eq!(normalized.positive_branches.len(), 1);
    }

    #[test]
    fn conflicting_eq_values_on_the_same_key_are_contradictory() {
        let err = normalize_matchers(&selector(
            r#"{service_name="checkout", service_name="billing"}"#,
        ))
        .unwrap_err();
        assert!(matches!(err, ReadError::ContradictoryMatchers));
    }

    #[test]
    fn eq_and_re_on_the_same_key_and_both_conditions_into_one_branch() {
        let normalized =
            normalize_matchers(&selector(r#"{env="prod", env=~"prod|staging"}"#)).unwrap();
        assert_eq!(normalized.positive_branches.len(), 1);
        assert_eq!(
            normalized.positive_branches[0].as_sql(),
            "(key = 'env' AND val = 'prod' AND match(val, '^(?:prod|staging)$'))"
        );
        assert_eq!(normalized.probe_keys, vec!["env".to_string()]);
    }

    #[test]
    fn negative_only_selector_is_rejected_as_empty_matcher_set() {
        let err = normalize_matchers(&selector(r#"{env!="prod"}"#)).unwrap_err();
        assert!(matches!(err, ReadError::EmptyMatcherSet));
    }

    #[test]
    fn negative_matchers_are_not_collapsed_per_key() {
        let normalized = normalize_matchers(&selector(
            r#"{service_name="checkout", team!="qa", team!="staging"}"#,
        ))
        .unwrap();
        assert_eq!(normalized.negative_branches.len(), 2);
    }

    #[test]
    fn months_overlapping_a_single_month_yields_one_literal() {
        // 2026-07-10T00:00:00Z .. 2026-07-15T00:00:00Z.
        let start = 1_783_641_600_000_000_000;
        let end = 1_784_073_600_000_000_000;
        assert_eq!(
            frags_of_months(&months_overlapping(start, end)),
            vec!["'2026-07-01'"]
        );
    }

    #[test]
    fn months_overlapping_a_boundary_yields_two_literals() {
        // 2026-07-31T23:00:00Z .. 2026-08-01T01:00:00Z.
        let start = 1_785_538_800_000_000_000;
        let end = 1_785_546_000_000_000_000;
        assert_eq!(
            frags_of_months(&months_overlapping(start, end)),
            vec!["'2026-07-01'", "'2026-08-01'"]
        );
    }

    #[test]
    fn months_overlapping_a_year_boundary_advances_the_year() {
        // 2026-12-15 .. 2027-01-15.
        let start = 1_797_292_800_000_000_000;
        let end = 1_799_971_200_000_000_000;
        assert_eq!(
            frags_of_months(&months_overlapping(start, end)),
            vec!["'2026-12-01'", "'2027-01-01'"]
        );
    }

    fn streams_sp(query: &str) -> StreamsPlan {
        let params = QueryParams {
            spec: QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
            limit: 100,
            direction: Direction::Backward,
        };
        let expr = parse(query).expect("parse");
        match plan(&expr, &params, &test_ctx()).expect("plan") {
            Plan::Streams(sp) => sp,
            Plan::Metric(_) | Plan::MetricBinary(_) => panic!("expected a Streams plan"),
        }
    }

    // -----------------------------------------------------------------
    // Issue #544: which chains compile a structured-metadata filter.
    // -----------------------------------------------------------------

    fn metadata_trees(query: &str) -> Option<Vec<String>> {
        let expr = parse(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let pipeline = match &expr {
            Expr::Log(l) => l.pipeline.clone(),
            Expr::Metric(_) => panic!("{query}: a log query"),
        };
        compile_metadata_label_filters(&pipeline).map(|metadata| {
            metadata
                .stages
                .iter()
                .map(|st| match st {
                    Stage::LabelFilter(e) => e.to_string(),
                    other => panic!("a non-filter stage in the plan: {other}"),
                })
                .collect()
        })
    }

    /// Issue #544 — **every row of the capability table refuses, and each
    /// one refuses for its own reason.**
    ///
    /// The `Some` rows are the control: without them a renderer that
    /// refused everything would satisfy every negative here.
    #[test]
    fn compile_metadata_label_filters_refuses_every_row_of_the_capability_table() {
        // (query, the trees it lowers, why the refusals refuse)
        let rows: &[(&str, Option<&[&str]>, &str)] = &[
            // The served class.
            (
                r#"{a="b"} | trace_id="x""#,
                Some(&[r#"trace_id="x""#]),
                "an equality over a metadata name",
            ),
            (
                r#"{a="b"} | trace_id!="x""#,
                Some(&[r#"trace_id!="x""#]),
                "an inequality",
            ),
            (
                r#"{a="b"} |= "tok" | line_format "{{.m}}" | decolorize | trace_id="x""#,
                Some(&[r#"trace_id="x""#]),
                "a line filter, line_format and decolorize touch no label name",
            ),
            (
                r#"{a="b"} | trace_id="x" and pod="y""#,
                Some(&[r#"trace_id="x" and pod="y""#]),
                "every leaf of an `and` is served",
            ),
            (
                r#"{a="b"} | trace_id="x" | pod="y""#,
                Some(&[r#"trace_id="x""#, r#"pod="y""#]),
                "two stages, each its own tree",
            ),
            // The refusals, one per row of the table.
            (
                r#"{a="b"} | trace_id=~"x.*""#,
                None,
                "a regular-expression operator",
            ),
            (r#"{a="b"} | trace_id!~"x.*""#, None, "the negated one"),
            (r#"{a="b"} | dur > 500"#, None, "a numeric comparison"),
            (
                r#"{a="b"} | addr = ip("10.0.0.0/8")"#,
                None,
                "an address match",
            ),
            (r#"{a="b"} | __error__="x""#, None, "a reserved error name"),
            (
                r#"{a="b"} | __error___extracted="x""#,
                None,
                "its `_extracted` spelling",
            ),
            (
                r#"{a="b"} | json | trace_id="x""#,
                None,
                "a preceding parser",
            ),
            (r#"{a="b"} | logfmt | trace_id="x""#, None, "another parser"),
            (
                r#"{a="b"} | unpack | trace_id="x""#,
                None,
                "`| unpack` invents names",
            ),
            (
                r#"{a="b"} | label_format trace_id=other | trace_id="x""#,
                None,
                "`label_format` writes this very name",
            ),
            (
                r#"{a="b"} | drop trace_id | trace_id="x""#,
                None,
                "`drop` removes this very name",
            ),
            (
                r#"{a="b"} | keep pod | trace_id="x""#,
                None,
                "`keep` does not keep it",
            ),
            (
                r#"{a="b"} | trace_id="x" or dur > 500"#,
                None,
                "one leaf of an `or` is a numeric comparison — all or nothing",
            ),
            (
                r#"{a="b"} | trace_id="x" and pod=~"y.*""#,
                None,
                "one leaf of an `and` is a regular expression",
            ),
        ];
        for (query, want, why) in rows {
            let got = metadata_trees(query);
            match want {
                Some(trees) => {
                    let got = got.unwrap_or_else(|| panic!("{query} must lower ({why})"));
                    let got: Vec<&str> = got.iter().map(String::as_str).collect();
                    assert_eq!(got, *trees, "{query} ({why})");
                }
                None => assert!(got.is_none(), "{query} must NOT lower ({why}): {got:?}"),
            }
        }
        // …and a stage that names a DIFFERENT label does not block it,
        // which is what makes the three rows above about the NAME rather
        // than about the stage kind.
        for query in [
            r#"{a="b"} | label_format other=src | trace_id="x""#,
            r#"{a="b"} | drop other | trace_id="x""#,
            r#"{a="b"} | keep trace_id, other | trace_id="x""#,
        ] {
            assert!(
                metadata_trees(query).is_some(),
                "{query}: the stage names another label, so it blocks nothing"
            );
        }
    }

    /// Issue #544 — the served class removes the page loop and the
    /// refused class keeps it, on the plan the engine takes.
    #[test]
    fn a_lowered_metadata_filter_removes_the_page_loop() {
        assert!(!streams_sp(r#"{service_name="checkout"} | trace_id="x""#).fetch_until_limit);
        assert!(streams_sp(r#"{service_name="checkout"} | trace_id=~"x.*""#).fetch_until_limit);
        assert!(streams_sp(r#"{service_name="checkout"} | dur > 500"#).fetch_until_limit);
        // A pipeline whose OTHER stage still drops lines in-engine keeps
        // paging, even though the metadata filter itself lowers: the two
        // questions are different, and `has_unpushed_dropping_stage`
        // answers the second.
        assert!(
            streams_sp(r#"{service_name="checkout"} | trace_id="x" |= ip("10.0.0.0/8")"#)
                .fetch_until_limit
        );
    }

    /// Issue #544 AC14 — **no metadata filter reaches the rollup table.**
    ///
    /// The rollup table has no `structured_metadata` column, so a plan
    /// that lowered a metadata fragment onto it would name a column that
    /// does not exist. An instant query answers `Raw` unconditionally and
    /// a range query with a lowered filter is caught by the bucketed or
    /// client branch above the rollup test; this asserts it over the plan
    /// corpus rather than from the branch order.
    #[test]
    fn a_metadata_filter_never_routes_to_the_rollup() {
        let specs = [
            QuerySpec::Instant {
                at_ns: 600_000_000_000,
            },
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 600_000_000_000,
                step_ns: 60_000_000_000,
            },
            // range == step, the bucketed shape
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 600_000_000_000,
                step_ns: 300_000_000_000,
            },
        ];
        let queries = [
            r#"count_over_time({service_name="sm"} | trace_id="x" [5m])"#,
            r#"bytes_over_time({service_name="sm"} | trace_id="x" [5m])"#,
            r#"rate({service_name="sm"} | trace_id="x" [5m])"#,
            r#"bytes_rate({service_name="sm"} | trace_id="x" [5m])"#,
            r#"count_over_time({service_name="sm"} | trace_id="x" and pod!="y" [5m])"#,
            r#"sum(count_over_time({service_name="sm"} | trace_id="x" [5m]))"#,
        ];
        let mut lowered = 0usize;
        for query in queries {
            for spec in specs {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e:?}"));
                if mp.metadata_lowering.is_some() {
                    lowered += 1;
                    assert!(
                        !mp.rollup,
                        "{query}: a lowered metadata filter routed to the rollup table \
                         ({})",
                        mp.routing.reason
                    );
                }
            }
        }
        assert_eq!(
            lowered,
            queries.len() * specs.len(),
            "every case must carry a lowered filter, else the assertion is vacuous"
        );
        // The control: the same queries with the filter removed DO reach
        // the rollup on the divisible-step range spec, so "never rollup"
        // above is a consequence of the filter.
        let bare = metric_mp(
            r#"count_over_time({service_name="sm"}[5m])"#,
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 600_000_000_000,
                step_ns: 60_000_000_000,
            },
        )
        .expect("plans");
        assert!(bare.metadata_lowering.is_none());
    }

    /// Issue #544 — the restored client stage is stored exactly on the
    /// routes where the aggregate is the database's: instant, and since
    /// issue #624 range at any step.
    #[test]
    fn the_restored_client_stage_is_stored_on_the_database_aggregated_routes() {
        let instant = QuerySpec::Instant {
            at_ns: 600_000_000_000,
        };
        let bucketed = QuerySpec::Range {
            start_ns: 0,
            end_ns: 600_000_000_000,
            step_ns: 300_000_000_000,
        };
        let raw_range = QuerySpec::Range {
            start_ns: 0,
            end_ns: 600_000_000_000,
            step_ns: 60_000_000_000,
        };
        let query = r#"count_over_time({service_name="sm"} | trace_id="x" [5m])"#;
        for (spec, want_client, want_restored, what) in [
            (instant, false, true, "instant, database-aggregated"),
            (bucketed, false, true, "range, bucketed"),
            // Issue #624: at a step unequal to the range the sliding
            // statement counts it in the database too.
            (raw_range, false, true, "range, sliding"),
        ] {
            let mp = metric_mp(query, spec).expect("plans");
            assert_eq!(mp.client.is_some(), want_client, "{what}: client");
            let restored = mp
                .metadata_lowering
                .as_ref()
                .expect("the filter lowered")
                .client_without_lowering
                .is_some();
            assert_eq!(restored, want_restored, "{what}: restored stage");
            if want_restored {
                let client = mp
                    .metadata_lowering
                    .as_ref()
                    .unwrap()
                    .client_without_lowering
                    .as_ref()
                    .unwrap();
                assert_eq!(
                    client.pipeline.len(),
                    1,
                    "{what}: the restored stage carries the WHOLE pipeline, filter included"
                );
            }
        }
    }

    // -----------------------------------------------------------------
    // Issue #507, W3, arm 3: which chains compile a parsed-name filter.
    // -----------------------------------------------------------------

    /// The number of parsed-name fragments `query`'s pipeline compiles.
    fn parsed_count(query: &str) -> usize {
        let sp = streams_sp(query);
        compile_parsed_label_filters(&sp.pipeline).len()
    }

    /// Issue #507, W3 — **a line-rewriting stage ends the walk, and this
    /// is one of two independent conditions.**
    ///
    /// A filter after `| line_format`, `| decolorize` or `| unpack` reads
    /// rewritten text, which no expression over the stored line
    /// reproduces. The control above each row is the same chain without
    /// the rewrite, so a row cannot pass because the filter was refused
    /// for some other reason.
    ///
    /// **Its break:** delete the line-rewriting arm from
    /// `compile_parsed_label_filters` and keep the parser rule — this
    /// reddens and `a_filter_with_no_parser_before_it_does_not_compile`
    /// stays green. That pair is what shows the two conditions are
    /// independent.
    #[test]
    fn a_filter_after_a_line_rewrite_does_not_compile() {
        assert_eq!(
            parsed_count(r#"{service_name="a"} | json | level="error""#),
            1,
            "the control: with no rewrite between them, the filter compiles"
        );
        for rewrite in [r#"| line_format "{{.msg}}""#, "| decolorize", "| unpack"] {
            let query = format!(r#"{{service_name="a"}} | json {rewrite} | level="error""#);
            assert_eq!(parsed_count(&query), 0, "{query}");
        }
    }

    /// Issue #507, W3 — **the name must come from a parser, and from
    /// exactly one, and this is the other of the two conditions.**
    ///
    /// With no parser the name is a stream label or a
    /// structured-metadata key, neither of which the fragment reads. With
    /// two, the name could come from either and the fragment reads only
    /// one.
    ///
    /// **Its break:** delete the parser rule and keep the line-rewriting
    /// arm — this reddens and
    /// `a_filter_after_a_line_rewrite_does_not_compile` stays green.
    #[test]
    fn a_filter_with_no_parser_before_it_does_not_compile() {
        assert_eq!(
            parsed_count(r#"{service_name="a"} | json | level="error""#),
            1,
            "the control: one parser before the filter compiles it"
        );
        assert_eq!(parsed_count(r#"{service_name="a"} | level="error""#), 0);
        assert_eq!(
            parsed_count(r#"{service_name="a"} |= "x" | level="error""#),
            0,
            "a line filter is not a parser"
        );
        assert_eq!(
            parsed_count(r#"{service_name="a"} | json | logfmt | level="error""#),
            0,
            "two parsers: the name could come from either"
        );
    }

    /// Issue #507, W3 — a stage that renames or removes a label ends the
    /// walk, because the name stops meaning what the parser gave it.
    #[test]
    fn a_filter_after_a_rename_or_a_drop_does_not_compile() {
        for stage in ["| label_format lvl=level", "| drop level", "| keep level"] {
            let query = format!(r#"{{service_name="a"}} | json {stage} | level="error""#);
            assert_eq!(parsed_count(&query), 0, "{query}");
        }
    }

    /// Issue #507, W3 — what the compiled fragment is, and the filters
    /// the cell does not serve, which fall through and run in the
    /// evaluator exactly as they do today.
    #[test]
    fn a_compiled_parsed_filter_carries_its_name_and_its_fragment() {
        let sp = streams_sp(r#"{service_name="a"} | json | level="error""#);
        let got = compile_parsed_label_filters(&sp.pipeline);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].name, "level");
        assert_eq!(
            got[0].fragment.as_sql(),
            r"(JSONType(body, 'level') != 'String' OR JSONExtractString(body, 'level') = 'error' OR structured_metadata != '')"
        );
        // Unserved shapes: an ambiguous name, an operator with no cell, a
        // conjunction, and an address filter.
        for query in [
            r#"{service_name="a"} | json | trace_id="x""#,
            r#"{service_name="a"} | json | level="error" and app="x""#,
            r#"{service_name="a"} | json | level=ip("10.0.0.0/8")"#,
        ] {
            assert_eq!(parsed_count(query), 0, "{query}");
        }
        // `!=` is served on the key-precise route.
        assert_eq!(
            parsed_count(r#"{service_name="a"} | json | level!="error""#),
            1
        );
        // A numeric comparison is served, with the threshold rendered as a
        // float literal from OUR unit parser's value.
        let sp = streams_sp(r#"{service_name="a"} | json | status >= 500"#);
        let got = compile_parsed_label_filters(&sp.pipeline);
        assert_eq!(got.len(), 1);
        assert!(
            got[0].fragment.as_sql().contains(">= 500.0 OR"),
            "{}",
            got[0].fragment.as_sql()
        );
        // A size literal is converted by our unit parser, not by
        // re-reading the text.
        let sp = streams_sp(r#"{service_name="a"} | json | took > 5KB"#);
        let got = compile_parsed_label_filters(&sp.pipeline);
        assert_eq!(got.len(), 1);
        assert!(
            got[0].fragment.as_sql().contains("> 5000.0 OR"),
            "{}",
            got[0].fragment.as_sql()
        );
        // A duration is not served: a JSON number has no
        // unit, and the evaluator keeps such a line with its error.
        assert_eq!(
            parsed_count(r#"{service_name="a"} | json | took > 250ms"#),
            0
        );
    }

    /// A negative threshold is the same statement as a
    /// positive one, with another number.
    #[test]
    fn a_negative_threshold_reaches_the_statement() {
        let sp = streams_sp(r#"{app="freezer"} | json | temperature < -5"#);
        let got = compile_parsed_label_filters(&sp.pipeline);
        assert_eq!(got.len(), 1);
        assert_eq!(
            got[0].fragment.as_sql(),
            "(JSONType(body, 'temperature') NOT IN ('Int64','UInt64','Double') OR \
             JSONExtractFloat(body, 'temperature') < -5.0 OR structured_metadata != '')"
        );
    }

    // --- AC9(i), issue M6-09: scan_limit oversample eligibility. ---

    #[test]
    fn a_label_filter_pipeline_oversamples_the_scan_limit_by_the_factor() {
        let sp = streams_sp(r#"{env="prod"} | json | status = "500""#);
        assert_eq!(sp.result_limit, 100);
        assert_eq!(
            sp.scan_limit, 1_000,
            "scan_limit must be the first-page size limit * factor"
        );
        // Issue #90 AC2: a dropping pipeline engages fetch-until-limit.
        assert!(sp.fetch_until_limit);
    }

    #[test]
    fn a_line_filter_after_line_format_oversamples_the_scan_limit() {
        let sp = streams_sp(r#"{env="prod"} | line_format "{{.x}}" |= "err""#);
        assert_eq!(sp.result_limit, 100);
        assert_eq!(sp.scan_limit, 1_000);
        assert!(sp.fetch_until_limit);
        // And the unpushable filter is absent from the stage-3 predicates.
        assert!(sp.line_filters.is_empty());
    }

    #[test]
    fn a_line_filter_only_pipeline_keeps_scan_limit_equal_to_the_limit() {
        let sp = streams_sp(r#"{env="prod"} |= "err" != "debug""#);
        assert_eq!(sp.result_limit, 100);
        assert_eq!(sp.scan_limit, 100, "fast path must stay byte-identical");
        // Issue #90 AC2: the fast path never pages.
        assert!(!sp.fetch_until_limit);
        assert_eq!(sp.line_filters.len(), 2);
    }

    #[test]
    fn a_parser_only_pipeline_keeps_scan_limit_equal_to_the_limit() {
        // Parsers are non-dropping (a parse failure keeps the line with
        // an `__error__` label) — no oversample, no paging.
        let sp = streams_sp(r#"{env="prod"} |= "err" | json"#);
        assert_eq!(sp.scan_limit, 100);
        assert!(!sp.fetch_until_limit);
        assert_eq!(
            sp.line_filters.len(),
            1,
            "the line filter still pushes down"
        );
    }

    #[test]
    fn scan_limit_saturates_instead_of_overflowing() {
        let params = QueryParams {
            spec: QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
            limit: u32::MAX,
            direction: Direction::Backward,
        };
        let expr = parse(r#"{env="prod"} | json | status = "500""#).expect("parse");
        let Plan::Streams(sp) = plan(&expr, &params, &test_ctx()).expect("plan") else {
            panic!("expected a Streams plan");
        };
        assert_eq!(sp.scan_limit, u32::MAX);
    }

    // --- AC6, issue M6-10: the former M6-09 deferral seam is REMOVED —
    // --- every parseable metric pipeline now plans successfully in
    // --- client mode (the exact query list the M6-09 rejection test
    // --- covered, flipped to success).

    fn range_spec() -> QuerySpec {
        QuerySpec::Range {
            start_ns: 0,
            end_ns: 1_000_000_000_000,
            step_ns: 60_000_000_000,
        }
    }

    #[test]
    fn every_formerly_deferred_metric_pipeline_now_plans_in_client_mode() {
        for query in [
            r#"count_over_time({env="prod"} | json [5m])"#,
            r#"count_over_time({env="prod"} | logfmt [5m])"#,
            r#"count_over_time({env="prod"} | regexp "(?P<x>.*)" [5m])"#,
            r#"count_over_time({env="prod"} | pattern "<x> y" [5m])"#,
            r#"count_over_time({env="prod"} | json | status = "500" [5m])"#,
            r#"rate({env="prod"} | level = "error" [5m])"#,
            r#"rate({env="prod"} | line_format "{{.x}}" [5m])"#,
            r#"rate({env="prod"} | label_format a=b [5m])"#,
            r#"rate({env="prod"} | json | unwrap latency [5m])"#,
            r#"rate({env="prod"} | unwrap latency [5m])"#,
        ] {
            let mp = metric_mp(query, range_spec())
                .unwrap_or_else(|e| panic!("expected {query:?} to plan in client mode, got {e}"));
            assert!(!mp.rollup, "client mode always routes raw: {query}");
            // Issue #544: a structured-metadata equality filter no longer
            // names a beyond-line-filter construct, and its filter is in
            // the statement; since issue #624 the range query is then
            // counted in the database. It still plans, which is what this
            // test is about.
            if query.contains("| level = \"error\"") {
                assert!(mp.client.is_none(), "{query}");
                assert_eq!(
                    mp.routing.reason,
                    "raw: sliding range aggregation in the database (issue #624)",
                    "{query}"
                );
                continue;
            }
            // Issue #624, part 3a: a `regexp` count is counted in the
            // database, which runs the parser too. It still plans.
            if query.contains("| regexp ") {
                assert!(mp.client.is_none(), "{query}");
                assert_eq!(
                    mp.routing.reason,
                    "raw: range aggregation in the database, regexp captures and label stages over its rows (issue #624)",
                    "{query}"
                );
                continue;
            }
            // Issue #624, part 3c: a `pattern` count likewise.
            if query.contains("| pattern ") {
                assert!(mp.client.is_none(), "{query}");
                assert_eq!(
                    mp.routing.reason,
                    "raw: range aggregation in the database, pattern captures and label stages over its rows (issue #624)",
                    "{query}"
                );
                continue;
            }
            // Issue #624, part 4: an `| unwrap` reducer with no parser is
            // reduced in the database. It still plans.
            if matches!(mp.value, sql::MetricValue::Reduced(_)) {
                assert!(mp.client.is_none(), "{query}");
                assert!(
                    query.contains("| unwrap ") && !query.contains("| json"),
                    "{query}"
                );
                continue;
            }
            let client = mp
                .client
                .as_ref()
                .unwrap_or_else(|| panic!("expected {query:?} to carry a client-aggregation spec"));
            assert_eq!(
                mp.routing.reason, "raw: client-side pipeline/unwrap aggregation",
                "{query}"
            );
            assert_eq!(
                client.pipeline.len(),
                mp.client.as_ref().unwrap().pipeline.len()
            );
        }
    }

    #[test]
    fn client_value_source_follows_op_and_unwrap_presence() {
        let count = metric_mp(
            r#"count_over_time({env="prod"} | json | status = "500" [5m])"#,
            range_spec(),
        )
        .unwrap();
        assert_eq!(count.client.as_ref().unwrap().value, ClientValue::Count);

        let bytes =
            metric_mp(r#"bytes_over_time({env="prod"} | json [5m])"#, range_spec()).unwrap();
        assert_eq!(bytes.client.as_ref().unwrap().value, ClientValue::Bytes);

        let unwrap = metric_mp(
            r#"sum_over_time({env="prod"} | logfmt | unwrap took [5m])"#,
            range_spec(),
        )
        .unwrap();
        assert_eq!(unwrap.client.as_ref().unwrap().value, ClientValue::Unwrap);
        assert_eq!(
            unwrap.client.as_ref().unwrap().range_op,
            pulsus_logql::RangeAggOp::SumOverTime
        );
    }

    #[test]
    fn every_new_over_time_op_plans_in_client_mode_with_unwrap() {
        for (query, op) in [
            (
                r#"sum_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::SumOverTime,
            ),
            (
                r#"avg_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::AvgOverTime,
            ),
            (
                r#"min_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::MinOverTime,
            ),
            (
                r#"max_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::MaxOverTime,
            ),
            (
                r#"stddev_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::StddevOverTime,
            ),
            (
                r#"stdvar_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::StdvarOverTime,
            ),
            (
                r#"quantile_over_time(0.9, {e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::QuantileOverTime,
            ),
            (
                r#"first_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::FirstOverTime,
            ),
            (
                r#"last_over_time({e="p"} | logfmt | unwrap v [5m])"#,
                pulsus_logql::RangeAggOp::LastOverTime,
            ),
        ] {
            let mp = metric_mp(query, range_spec()).unwrap_or_else(|e| panic!("{query}: {e}"));
            let client = mp.client.as_ref().expect("client mode");
            assert_eq!(client.range_op, op, "{query}");
            assert_eq!(client.value, ClientValue::Unwrap, "{query}");
        }
    }

    #[test]
    fn quantile_over_time_param_is_parsed_onto_the_client_spec() {
        let mp = metric_mp(
            r#"quantile_over_time(0.95, {e="p"} | logfmt | unwrap v [5m])"#,
            range_spec(),
        )
        .unwrap();
        assert_eq!(mp.client.as_ref().unwrap().param, Some(0.95));
    }

    /// AC6: unwrap-required ops without `unwrap` are a NAMED
    /// `PipelineInvalid` (message mirrors the oracle's parse error).
    #[test]
    fn unwrap_required_ops_without_unwrap_are_named_pipeline_invalid() {
        for op in [
            "sum_over_time",
            "avg_over_time",
            "min_over_time",
            "max_over_time",
            "stddev_over_time",
            "stdvar_over_time",
            "first_over_time",
            "last_over_time",
        ] {
            let query = format!(r#"{op}({{e="p"}} | logfmt [5m])"#);
            match metric_mp(&query, range_spec()).unwrap_err() {
                ReadError::PipelineInvalid { reason } => {
                    assert_eq!(reason, format!("invalid aggregation {op} without unwrap"));
                }
                other => panic!("expected {query:?} to be PipelineInvalid, got {other:?}"),
            }
        }
    }

    #[test]
    fn unwrap_forbidding_ops_with_unwrap_are_named_pipeline_invalid() {
        for op in ["count_over_time", "bytes_rate", "bytes_over_time"] {
            let query = format!(r#"{op}({{e="p"}} | logfmt | unwrap v [5m])"#);
            match metric_mp(&query, range_spec()).unwrap_err() {
                ReadError::PipelineInvalid { reason } => {
                    assert_eq!(reason, format!("invalid aggregation {op} with unwrap"));
                }
                other => panic!("expected {query:?} to be PipelineInvalid, got {other:?}"),
            }
        }
    }

    #[test]
    fn absent_over_time_plans_selector_wide_with_eq_matcher_labels() {
        let mp = metric_mp(
            r#"absent_over_time({env="prod", team=~"a|b", region="eu"}[5m])"#,
            range_spec(),
        )
        .unwrap();
        // Issue #624 part 2: counted in the database; the aggregation today's
        // route runs, which carries the labels, is the plan's staged value.
        let sql::MetricValue::Staged(staged) = &mp.value else {
            panic!("a staged plan, got {:?}", mp.value);
        };
        let client = &staged.todays_route;
        assert_eq!(client.range_op, pulsus_logql::RangeAggOp::AbsentOverTime);
        assert_eq!(
            client.absent_labels,
            vec![
                ("env".to_string(), "prod".to_string()),
                ("region".to_string(), "eu".to_string()),
            ],
            "only Eq matchers become the synthetic-absence labels"
        );
    }

    /// D3 (plan v2): only the line-filter prefix BEFORE the first
    /// `line_format` pushes to SQL; a post-`line_format` filter evaluates
    /// in-engine (it references the rewritten line).
    #[test]
    fn a_post_line_format_metric_line_filter_is_not_pushed_down() {
        let mp = metric_mp(
            r#"count_over_time({env="prod"} |= "a" | line_format "{{.x}}" |= "b" [5m])"#,
            range_spec(),
        )
        .unwrap();
        assert_eq!(
            mp.extra_predicates.len(),
            1,
            "only the pre-line_format filter pushes down"
        );
        assert!(mp.extra_predicates[0].as_sql().contains("body LIKE '%a%'"));
        assert!(!mp.extra_predicates[0].as_sql().contains("'%b%'"));
        // The full ordered pipeline (including the unpushed filter) rides
        // the client spec for in-engine evaluation.
        assert_eq!(mp.client.as_ref().unwrap().pipeline.len(), 3);
    }

    // --- Binary-op planning (issue M6-10). ---

    fn plan_of(query: &str, spec: QuerySpec) -> Result<Plan, ReadError> {
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        let expr = parse(query).expect("parse");
        plan(&expr, &params, &test_ctx())
    }

    /// **Issue #247 round 2: a variant's own pipeline is validated even
    /// though nothing runs it.** Everything before a variant's first
    /// `unwrap` is discarded by [`variant_tail`], so until this the
    /// planner had nothing left to refuse and every malformed stage in a
    /// variant was accepted. The reference refuses them — it builds the
    /// variant's extractor purely to count it
    /// (`pkg/logql/evaluator.go:1417`, `:1422 @ v3.7.4`) — and the first
    /// three classes below were measured as 400 on the pinned container.
    ///
    /// Deleting the `CompiledPipeline::compile(common_stages(pipeline))?`
    /// line in `build_variants_node` reddens this on the first case
    /// (verified). The argument is the DISCARDED PREFIX, not the whole
    /// pipeline — see that line's own comment for why.
    #[test]
    fn variant_pipelines_are_validated_though_nothing_runs_them() {
        for query in [
            // the logfmt extraction sub-grammar (this issue)
            r#"variants(count_over_time({a="b"} | logfmt v="x.y" [5m])) of ({a="b"}[5m])"#,
            // a malformed `line_format` template
            r#"variants(count_over_time({a="b"} | line_format "{{" [5m])) of ({a="b"}[5m])"#,
            // a malformed `ip()` pattern, in the one position #248
            // established the reference reports it
            r#"variants(count_over_time({a="b"} | logfmt | addr=ip("nope") [5m])) of ({a="b"}[5m])"#,
            // an uncompilable regex in a variant parser stage
            r#"variants(count_over_time({a="b"} | regexp "(" [5m])) of ({a="b"}[5m])"#,
        ] {
            let err = plan_of(query, range_spec()).expect_err(query).to_string();
            assert!(
                !err.is_empty(),
                "{query} must be refused with a reason, not silently"
            );
        }
        // The CONTROL: a well-formed variant pipeline still plans, so the
        // rule refuses malformed STAGES rather than variants that carry a
        // pipeline at all.
        for query in [
            r#"variants(count_over_time({a="b"} | logfmt v="x" [5m])) of ({a="b"}[5m])"#,
            r#"variants(count_over_time({a="b"} | logfmt | addr=ip("10.0.0.0/8") [5m])) of ({a="b"}[5m])"#,
            r#"variants(sum_over_time({a="b"} | logfmt | unwrap v [5m])) of ({a="b"}[5m])"#,
            r#"variants(count_over_time({a="b"}[5m])) of ({a="b"}[5m])"#,
        ] {
            plan_of(query, range_spec()).unwrap_or_else(|e| panic!("{query}: {e}"));
        }
    }

    #[test]
    fn a_binary_metric_expression_plans_to_a_node_tree_with_ordinary_leaves() {
        let planned = plan_of(
            r#"rate({env="prod"}[5m]) + rate({env="staging"}[5m])"#,
            range_spec(),
        )
        .unwrap();
        let Plan::MetricBinary(node) = planned else {
            panic!("expected a MetricBinary plan, got {planned:?}");
        };
        let MetricNode::Binary {
            op, return_bool, ..
        } = &node
        else {
            panic!("expected a Binary root");
        };
        assert_eq!(*op, BinOp::Add);
        assert!(!return_bool);
        let leaves = node.leaves();
        assert_eq!(leaves.len(), 2);
        // Each leaf routes exactly as it would standalone — a clean
        // counting range leaf is counted in the database (issue #624),
        // never rollup.
        for leaf in leaves {
            assert!(!leaf.rollup);
            assert!(leaf.client.is_none());
        }
    }

    #[test]
    fn a_scalar_only_binary_expression_plans_leafless() {
        let planned = plan_of("2 ^ 2 ^ 3", range_spec()).unwrap();
        let Plan::MetricBinary(node) = planned else {
            panic!("expected a MetricBinary plan");
        };
        assert!(node.leaves().is_empty());
    }

    #[test]
    fn a_zero_step_range_is_rejected_even_for_a_leafless_binary_expression() {
        let err = plan_of(
            "2 + 2",
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000,
                step_ns: 0,
            },
        )
        .unwrap_err();
        assert!(matches!(err, ReadError::InvalidStep));
    }

    #[test]
    fn a_vector_aggregation_over_a_binary_operand_plans_as_a_vector_agg_node() {
        let planned = plan_of(
            r#"sum by (service_name) (rate({a="b"}[5m]) + rate({a="c"}[5m]))"#,
            range_spec(),
        )
        .unwrap();
        let Plan::MetricBinary(node) = planned else {
            panic!("expected a MetricBinary plan");
        };
        let MetricNode::VectorAgg { aggs, inner } = &node else {
            panic!("expected a VectorAgg root, got {node:?}");
        };
        assert_eq!(aggs.len(), 1);
        assert_eq!(aggs[0].0, VectorAggOp::Sum);
        // Issue #272: reached through a driver. The single-opened-child
        // escape hatch this once went around is gone with #293 — census
        // check (j) now asserts its absence.
        let _ = inner;
        let mut kids: Vec<&MetricNode> = Vec::new();
        walk::postorder_into::<MetricNodeScc>(&node, &mut kids);
        assert!(
            kids.iter().any(|n| matches!(n, MetricNode::Binary { .. })),
            "the VectorAgg's inner node is the Binary"
        );
    }

    #[test]
    fn a_vector_aggregation_over_a_bare_scalar_is_rejected() {
        let err = plan_of("sum(2)", range_spec()).unwrap_err();
        assert!(matches!(err, ReadError::PipelineInvalid { .. }));
    }

    #[test]
    fn topk_k_is_parsed_onto_the_vector_agg_chain() {
        let mp = metric_mp(r#"topk(5, rate({env="prod"}[5m]))"#, range_spec()).unwrap();
        assert_eq!(mp.vector_aggs.len(), 1);
        assert_eq!(mp.vector_aggs[0].0, VectorAggOp::Topk);
        assert_eq!(mp.vector_aggs[0].2, Some(5.0));
        // topk/bottomk never disturb the inner query's routing — a clean
        // counting range leaf is counted in the database (issue #624),
        // never rollup.
        assert!(!mp.rollup);
        assert!(mp.client.is_none());
    }

    #[test]
    fn a_metric_query_with_only_line_filters_still_plans() {
        let mp = metric_mp(
            r#"count_over_time({env="prod"} |= "err" [5m])"#,
            QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
        )
        .expect("line-filter-only metric pipelines are in scope");
        assert_eq!(mp.extra_predicates.len(), 1);
    }

    // --- Bare-query unwrap: the planner-owned rejection (plan v3 D1). ---

    #[test]
    fn a_bare_log_query_with_unwrap_is_rejected_as_pipeline_invalid() {
        let params = QueryParams {
            spec: QuerySpec::Range {
                start_ns: 0,
                end_ns: 1_000_000_000_000,
                step_ns: 60_000_000_000,
            },
            limit: 100,
            direction: Direction::Backward,
        };
        let expr = parse(r#"{env="prod"} | json | unwrap latency"#).expect("parse");
        let err = plan(&expr, &params, &test_ctx()).unwrap_err();
        match err {
            ReadError::PipelineInvalid { reason } => {
                assert!(reason.contains("range aggregation"), "{reason}");
            }
            other => panic!("expected PipelineInvalid, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------
    // Issue #221: `variants(...) of (...)` — plan-time validation,
    // charges (I8–I13) and censuses.
    // -----------------------------------------------------------------

    fn variants_plan_of(query: &str, spec: QuerySpec) -> Result<Plan, ReadError> {
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        let expr = parse(query).expect("parse");
        plan(&expr, &params, &test_ctx())
    }

    fn variants_parts(query: &str, spec: QuerySpec) -> (MetricPlan, Vec<VariantSpec>, u64) {
        // Issue #272: E0509 — re-bind through a reference and take the
        // owned pieces out of the borrow.
        let mut planned = variants_plan_of(query, spec).expect("plan");
        match &mut planned {
            Plan::MetricBinary(MetricNode::Variants {
                scan,
                variants,
                spec_bytes,
            }) => ((**scan).clone(), std::mem::take(variants), *spec_bytes),
            other => panic!("expected a variants plan, got {other:?}"),
        }
    }

    fn spec_bytes_of(query: &str) -> u64 {
        variants_parts(
            query,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        )
        .2
    }

    /// B1 / AC 4 — every non-conforming variant shape (binary, literal,
    /// `vector(1)`, doubly-nested vector agg, `approx_topk`, and — since
    /// issue #276 put it in the grammar — `label_replace`, on which the
    /// reference nil-panics like the binary shape) is rejected at PLAN
    /// time with the single named message.
    #[test]
    fn variants_rejects_every_nonconforming_variant_shape() {
        for query in [
            r#"variants(count_over_time({a="b"}[5m]) + 1) of ({a="b"}[5m])"#,
            r#"variants(1) of ({a="b"}[5m])"#,
            r#"variants(vector(1)) of ({a="b"}[5m])"#,
            r#"variants(sum(sum(count_over_time({a="b"}[5m])))) of ({a="b"}[5m])"#,
            r#"variants(approx_topk(1, count_over_time({a="b"}[5m]))) of ({a="b"}[5m])"#,
            r#"variants(label_replace(count_over_time({a="b"}[5m]), "d", "r", "s", ".*")) of ({a="b"}[5m])"#,
        ] {
            match variants_plan_of(
                query,
                QuerySpec::Instant {
                    at_ns: 60_000_000_000,
                },
            ) {
                Err(ReadError::PipelineInvalid { reason }) => assert!(
                    reason.contains("must be a range aggregation"),
                    "{query}: {reason}"
                ),
                other => panic!("{query}: expected the variant-shape rejection, got {other:?}"),
            }
        }
    }

    /// Issue #344 execution half — the range-aggregation grouping is
    /// PLANNED, in both arms, and lands on the `ClientAgg` that carries
    /// it to the per-row projection. Both refusals are gone, and the
    /// ordering asymmetry between the arms goes with them: neither arm
    /// has a fallible grouping step left, so no arity message can be
    /// displaced by one.
    #[test]
    fn a_range_aggregation_grouping_is_planned_in_both_arms() {
        let spec = QuerySpec::Instant {
            at_ns: 60_000_000_000,
        };
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        // Top level.
        let expr =
            parse(r#"max_over_time({a="b"} | logfmt | unwrap v [5m]) by (fp, fp)"#).expect("parse");
        let Plan::Metric(mp) = plan(&expr, &params, &test_ctx()).expect("plans") else {
            panic!("expected a metric plan")
        };
        // Issue #624, part 4b: the chain lowers, and today's aggregation
        // rides on the reduced payload.
        let client = match (&mp.client, &mp.value) {
            (Some(client), _) => client,
            (None, sql::MetricValue::Reduced(r)) => &r.todays_route,
            (None, other) => panic!("grouped ⇒ today's aggregation, got {other:?}"),
        };
        assert_eq!(
            client.grouping,
            Some(Box::new(RangeGrouping::By(vec!["fp".to_string()]))),
            "the clause must reach `ClientAgg`, deduplicated"
        );

        // `variants(...)`: per variant, each carrying its OWN clause.
        const VARIANTS_QUERY: &str = concat!(
            r#"variants(max_over_time({a="b"} | logfmt | unwrap v [5m]) by (fp), "#,
            r#"min_over_time({a="b"} | logfmt | unwrap v [5m]) without (region), "#,
            r#"count_over_time({a="b"}[5m])) of ({a="b"}[5m])"#,
        );
        let (_, variants, _) = variants_parts(VARIANTS_QUERY, spec);
        assert_eq!(variants.len(), 3);
        assert_eq!(
            variants[0].client().grouping,
            Some(Box::new(RangeGrouping::By(vec!["fp".to_string()])))
        );
        assert_eq!(
            variants[1].client().grouping,
            Some(Box::new(RangeGrouping::Without(vec!["region".to_string()])))
        );
        assert_eq!(
            variants[2].client().grouping,
            None,
            "an ungrouped sibling is untouched"
        );

        // The arity messages both arms carry are still reached and still
        // verbatim — the property the deleted refusals could have broken.
        let arity = parse(r#"max_over_time({a="b"}[5m]) by (fp)"#).expect("parse");
        match plan(&arity, &params, &test_ctx()) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert_eq!(reason, "invalid aggregation max_over_time without unwrap");
            }
            other => panic!("expected the arity rejection, got {other:?}"),
        }
        match variants_plan_of(
            r#"variants(max_over_time({a="b"}[5m]) by (fp)) of ({a="b"}[5m])"#,
            spec,
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert_eq!(reason, "invalid aggregation max_over_time without unwrap");
            }
            other => panic!("expected the arity rejection, got {other:?}"),
        }
    }

    /// B2 / AC 4 — unwrap arity is decided by the VARIANT's own pipeline
    /// (the reference messages verbatim); a common-range unwrap alone
    /// trips NEITHER (it is dead syntax — Δ1).
    #[test]
    fn variants_unwrap_arity_is_decided_by_the_variants_own_pipeline() {
        match variants_plan_of(
            r#"variants(sum_over_time({a="b"}[5m])) of ({a="b"}[5m])"#,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert_eq!(reason, "invalid aggregation sum_over_time without unwrap");
            }
            other => panic!("expected the without-unwrap rejection, got {other:?}"),
        }
        match variants_plan_of(
            r#"variants(count_over_time({a="b"} | logfmt | unwrap v [5m])) of ({a="b"}[5m])"#,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        ) {
            Err(ReadError::PipelineInvalid { reason }) => {
                assert_eq!(reason, "invalid aggregation count_over_time with unwrap");
            }
            other => panic!("expected the with-unwrap rejection, got {other:?}"),
        }
        // A COMMON-range unwrap is dead syntax: no arity trip, and the
        // scan pipeline is truncated (B3 below).
        variants_plan_of(
            r#"variants(count_over_time({a="b"}[5m])) of ({a="b"} | logfmt | unwrap v [5m])"#,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        )
        .expect("a common-range unwrap must not trip the variant arity rule");
    }

    /// B3 / AC 5 — the scan's common pipeline is truncated at the first
    /// `Stage::Unwrap`, post-`unwrap` filters dropped: byte-identical to
    /// the same query written without the common unwrap.
    #[test]
    fn variants_scan_truncates_the_common_pipeline_at_unwrap() {
        let spec = QuerySpec::Instant {
            at_ns: 60_000_000_000,
        };
        let (with_unwrap, ..) = variants_parts(
            r#"variants(count_over_time({a="b"}[5m])) of ({a="b"} | logfmt | unwrap v | v > 1 [5m])"#,
            spec,
        );
        let (without, ..) = variants_parts(
            r#"variants(count_over_time({a="b"}[5m])) of ({a="b"} | logfmt [5m])"#,
            spec,
        );
        let wu = with_unwrap.client.expect("client scan");
        let wo = without.client.expect("client scan");
        assert_eq!(
            wu.pipeline, wo.pipeline,
            "truncated common == unwrap-free common"
        );
        assert_eq!(with_unwrap.stage1_sql, without.stage1_sql);
        // The variants scan routes raw with its own named reason and is
        // always client-aggregated (`force_client`).
        assert_eq!(
            with_unwrap.routing.reason,
            "raw: variants single-pass multi-extractor scan"
        );
    }

    /// B4 / AC 9+10, re-derived by issue #236 (AC 35).
    ///
    /// Deleting `AggCaps::series` (the mid-scan 500-group cap) makes
    /// `min_field()` land on `MAX_TS_COLLISION_GROUP`, so the DERIVED
    /// backstop moves **500 → 10 000**. Strictly permissive, in the
    /// direction the reference sits (it is unbounded here).
    ///
    /// **The `cap + 1` boundary is UNREACHABLE, and that is a finding
    /// against the plan, not a number to update.** Plan v14 pins to
    /// `d145ded`, which predates #279's query-text cap. At the shipped
    /// `pulsus_logql::MAX_QUERY_BYTES` (131 072, exclusive) the shortest
    /// legal variant expression is 28 bytes plus a 2-byte separator, so
    /// the largest expressible variant count is **4 368** and a
    /// 10 001-variant query is 300 055 bytes — rejected as `QueryTooLong`
    /// long before the backstop is consulted. The runtime rejection is
    /// therefore asserted **iff reachable**, the verdict computed from the
    /// two constants rather than assumed; this mirrors the reachability
    /// branch plan v14 §5.6 already prescribes for the O6/O7 thresholds.
    /// The arithmetic half of the derivation is asserted unconditionally
    /// (here and in `agg_caps_default_is_the_constants_and_divides_soundly`).
    #[test]
    fn variants_past_the_derived_backstop_reject_at_plan_time() {
        let cap = MAX_VARIANT_SUB_STATES;
        assert_eq!(cap, 10_000, "the #236 re-derivation");

        // The reachability verdict, computed — never assumed.
        const VARIANT: &str = r#"count_over_time({a="b"}[5m])"#;
        let text_bytes = |count: usize| {
            "variants(".len()
                + count * VARIANT.len()
                + count.saturating_sub(1) * 2
                + ") of ({a=\"b\"}[5m])".len()
        };
        let reachable = text_bytes(cap as usize + 1) < pulsus_logql::MAX_QUERY_BYTES;
        assert!(
            !reachable,
            "the backstop became reachable — assert the cap+1 rejection end-to-end \
             ({} bytes at n = {})",
            text_bytes(cap as usize + 1),
            cap + 1
        );

        // Largest expressible count, asserted so the verdict is a measured
        // property of the two constants and not a comment.
        let max_expressible = (1..)
            .take_while(|n| text_bytes(*n) < pulsus_logql::MAX_QUERY_BYTES)
            .last()
            .expect("at least one variant is expressible");
        assert_eq!(max_expressible, 4_368);
        assert!(
            (max_expressible as u64) < cap,
            "backstop sits above the parse cap"
        );

        // The acceptance win the re-derivation buys, and it IS reachable:
        // 600 variants was a `VariantSubStates` 422 before #236.
        let six_hundred = format!(
            "variants({}) of ({{a=\"b\"}}[5m])",
            vec![VARIANT; 600].join(", ")
        );
        variants_plan_of(
            &six_hundred,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        )
        .expect("600 variants must plan after the #236 re-derivation");

        // The largest expressible query still plans, so nothing between
        // the old backstop and the parse cap is refused by this guard.
        let widest = format!(
            "variants({}) of ({{a=\"b\"}}[5m])",
            vec![VARIANT; max_expressible].join(", ")
        );
        assert!(widest.len() < pulsus_logql::MAX_QUERY_BYTES);
        variants_plan_of(
            &widest,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        )
        .expect("the widest expressible variants query must plan");
    }

    /// AC 14 — a 1-variant query is admitted exactly when the equivalent
    /// single-extractor query is, and its only charge is `spec_bytes`
    /// (for a bare variant: exactly the spec-vector buffer term — every
    /// per-spec term is 0).
    #[test]
    fn one_variant_query_charges_only_the_spec_vector_buffer() {
        let spec = QuerySpec::Instant {
            at_ns: 60_000_000_000,
        };
        variants_plan_of(r#"count_over_time({a="b"}[5m])"#, spec)
            .expect("the plain query is admitted");
        let (_, variants, spec_bytes) = variants_parts(
            r#"variants(count_over_time({a="b"}[5m])) of ({a="b"}[5m])"#,
            spec,
        );
        assert_eq!(variants.len(), 1);
        assert_eq!(
            spec_bytes,
            crate::logql::variants::vec_buffer_bytes::<VariantSpec>(1)
        );
    }

    /// I8 — CHARGE: the spec's tail terms (buffer + clone factor). Pair:
    /// tail `[unwrap v]` vs `[unwrap v, v > 1, v < 9]` (single axis: the
    /// tail). Deleting either `pipeline` term zeroes half the delta.
    #[test]
    fn i8_spec_pipeline_terms_are_charged() {
        let short = spec_bytes_of(
            r#"variants(sum_over_time({a="b"} | unwrap v [5m])) of ({a="b"} | logfmt [5m])"#,
        );
        let (_, long_specs, long) = variants_parts(
            r#"variants(sum_over_time({a="b"} | unwrap v | v > 1 | v < 9 [5m])) of ({a="b"} | logfmt [5m])"#,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        );
        let (_, short_specs, _) = variants_parts(
            r#"variants(sum_over_time({a="b"} | unwrap v [5m])) of ({a="b"} | logfmt [5m])"#,
            QuerySpec::Instant {
                at_ns: 60_000_000_000,
            },
        );
        let long_tail = &long_specs[0].client().pipeline;
        let short_tail = &short_specs[0].client().pipeline;
        let expected = (crate::logql::variants::vec_buffer_bytes::<Stage>(long_tail.len() as u64)
            - crate::logql::variants::vec_buffer_bytes::<Stage>(short_tail.len() as u64))
            + (crate::logql::variants::stage_source_bytes(long_tail)
                - crate::logql::variants::stage_source_bytes(short_tail))
                * 130;
        assert!(expected > 0);
        assert_eq!(long - short, expected);
    }

    /// I9 — CHARGE: the spec's absent-label terms. Pair: an absent
    /// variant whose OWN selector carries 3 Eq matchers vs 1.
    #[test]
    fn i9_spec_absent_labels_terms_are_charged() {
        let three = spec_bytes_of(
            r#"variants(absent_over_time({a="1", b="2", c="3"}[5m])) of ({a="1"}[5m])"#,
        );
        let one = spec_bytes_of(r#"variants(absent_over_time({a="1"}[5m])) of ({a="1"}[5m])"#);
        let expected = (crate::logql::variants::vec_buffer_bytes::<(String, String)>(3)
            - crate::logql::variants::vec_buffer_bytes::<(String, String)>(1))
            + 2 * (crate::logql::charge::alloc_block_bytes(1)
                + crate::logql::charge::alloc_block_bytes(1));
        assert!(expected > 0);
        assert_eq!(three - one, expected);
    }

    /// I10 — CHARGE: the grouping terms, including the CREATED grouping
    /// (member M3: bare `sum` gets `by (__variant__)` from nothing — its
    /// low side must still charge the created buffer + injected label).
    #[test]
    fn i10_spec_grouping_terms_are_charged() {
        let declared = spec_bytes_of(
            r#"variants(sum by (aa, bb, cc) (count_over_time({a="b"}[5m]))) of ({a="b"}[5m])"#,
        );
        let bare = spec_bytes_of(r#"variants(sum(count_over_time({a="b"}[5m]))) of ({a="b"}[5m])"#);
        let ptr = size_of::<String>() as u64;
        let expected = (crate::logql::charge::grown_alloc_bytes(4 * ptr)
            - crate::logql::charge::grown_alloc_bytes(ptr))
            + 3 * crate::logql::charge::alloc_block_bytes(2);
        assert!(expected > 0);
        assert_eq!(declared - bare, expected);
    }

    /// I11 — CHARGE: the `vector_aggs` buffer term (grown — the
    /// `Result<Vec<_>>` collect grows by pushes, C1), isolated from I10:
    /// one layer vs none moves the buffer term PLUS the created-grouping
    /// terms, so I11 fails alone when only the buffer term is deleted.
    #[test]
    fn i11_spec_vector_agg_buffer_term_is_charged() {
        let one_layer =
            spec_bytes_of(r#"variants(sum(count_over_time({a="b"}[5m]))) of ({a="b"}[5m])"#);
        let bare = spec_bytes_of(r#"variants(count_over_time({a="b"}[5m])) of ({a="b"}[5m])"#);
        let ptr = size_of::<String>() as u64;
        let expected = crate::logql::charge::grown_alloc_bytes(size_of::<VectorAggSpec>() as u64)
            + crate::logql::charge::grown_alloc_bytes(ptr)
            + crate::logql::charge::alloc_block_bytes(
                crate::logql::variants::VARIANT_LABEL.len() as u64
            );
        assert_eq!(one_layer - bare, expected);
    }

    /// I12 — the spec charge GATES admission (an event, not a computed
    /// value): at exactly the sized bytes `try_new` admits; one byte
    /// under, it returns `VariantSpecBytes` — and the C2 spec-vector term
    /// is additive on top of the per-spec charges (deleting it collapses
    /// the N-delta to zero).
    #[test]
    fn i12_spec_charge_gates_admission_and_the_vec_term_is_additive() {
        let expr = parse(r#"sum by (env) (sum_over_time({a="1", t="x"} | unwrap v | v > 1 [5m]))"#)
            .expect("parse");
        let Expr::Metric(me) = &expr else { panic!() };
        let (base, raw) = unwrap_vector_aggs(me);
        let MetricExpr::Range { op, range, .. } = base else {
            panic!("range base")
        };
        let tail = variant_tail(&range.selector.pipeline);
        let window = ClientWindow::Instant {
            start_ns: 0,
            end_ns: 60_000_000_000,
        };
        let sized = crate::logql::variants::variant_spec_bytes(
            tail,
            &range.selector.selector,
            false,
            None,
            me,
        );
        assert!(sized > 0);
        let mut charged = 0u64;
        VariantSpec::try_new(
            &mut charged,
            sized,
            0,
            tail,
            &range.selector.selector,
            &raw,
            me,
            *op,
            ClientValue::Unwrap,
            None,
            false,
            window,
            false,
            None,
            None,
        )
        .expect("exactly the sized charge admits");
        assert_eq!(charged, sized);
        let mut charged = 0u64;
        match VariantSpec::try_new(
            &mut charged,
            sized - 1,
            0,
            tail,
            &range.selector.selector,
            &raw,
            me,
            *op,
            ClientValue::Unwrap,
            None,
            false,
            window,
            false,
            None,
            None,
        ) {
            Err(ReadError::QueryTooBroad(TooBroadReason::VariantSpecBytes { bytes, cap })) => {
                assert_eq!((bytes, cap), (sized, sized - 1));
            }
            other => panic!("expected VariantSpecBytes, got {other:?}"),
        }
        assert_eq!(charged, 0, "a refused spec charges nothing");
        // The C2 vec-buffer term is the only N-scaled plan-time residue,
        // charged once per query.
        let q2 = format!(
            "variants({}) of ({{a=\"b\"}}[5m])",
            [r#"count_over_time({a="b"}[5m])"#; 2].join(", ")
        );
        let q3 = format!(
            "variants({}) of ({{a=\"b\"}}[5m])",
            [r#"count_over_time({a="b"}[5m])"#; 3].join(", ")
        );
        assert_eq!(
            spec_bytes_of(&q3) - spec_bytes_of(&q2),
            crate::logql::variants::vec_buffer_bytes::<VariantSpec>(3)
                - crate::logql::variants::vec_buffer_bytes::<VariantSpec>(2)
        );
    }

    /// I13 — BEHAVIOUR only: the reused raw-aggregation buffer is
    /// CLEARED, not appended to (an append regression yields 3). The
    /// allocation claim for the reuse lives on the alloc-gate count
    /// bands, not on an end-state `capacity()` assertion.
    #[test]
    fn i13_unwrap_vector_aggs_into_clears_the_reused_buffer() {
        let two = parse(r#"sum(max(count_over_time({a="b"}[5m])))"#).expect("parse");
        let one = parse(r#"sum(count_over_time({a="b"}[5m]))"#).expect("parse");
        let (Expr::Metric(two), Expr::Metric(one)) = (&two, &one) else {
            panic!()
        };
        let mut buf = Vec::new();
        unwrap_vector_aggs_into(two, &mut buf);
        assert_eq!(buf.len(), 2);
        unwrap_vector_aggs_into(one, &mut buf);
        assert_eq!(buf.len(), 1, "the buffer is cleared, never appended to");
    }

    /// AC 32/59-style censuses over plan.rs production text (before the
    /// column-0 `#[cfg(test)]`, `//` text stripped — the precedent of the
    /// previous search engine's `search_sql.rs`).
    #[test]
    fn variants_plan_census() {
        let src = include_str!("plan.rs");
        let production = src
            .split("\n#[cfg(test)]")
            .next()
            .expect("split")
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        // Two plan-time charge sites: the C2 spec-vector buffer
        // (`build_variants_node`, `&mut charged`) and the per-spec charge
        // (`VariantSpec::try_new`, forwarding its `&mut u64` parameter).
        // (The v6 census text predates C2's second site — flagged in the
        // implementation notes.)
        let compact: String = production.chars().filter(|c| !c.is_whitespace()).collect();
        let charges = compact
            .matches("crate::logql::variants::charge_fanout_bytes(")
            .count();
        assert_eq!(charges, 2, "plan charge-site census");
        // The sole `VariantSpec { .. }` construction literal (the struct
        // declaration subtracted).
        // The declaration, the impl header and the field-guard's
        // DESTRUCTURING pattern (an indented `cfg(test)` module, kept out
        // of the column-0 split by design) are subtracted; what remains
        // is the construction literal.
        let literals = compact.matches("VariantSpec{").count()
            - compact.matches("structVariantSpec{").count()
            - compact.matches("implVariantSpec{").count()
            - compact.matches("letVariantSpec{").count();
        assert_eq!(literals, 1, "VariantSpec has exactly one construction site");
        // M1: the raw aggregation walk is borrowed — no grouping clone
        // outside the sole `grouping.cloned()` in `parse_vector_agg_params`.
        assert_eq!(compact.matches("grouping.clone()").count(), 0);
        assert_eq!(compact.matches("grouping.cloned()").count(), 1);
        // M5: the reused buffer's producer has exactly three production
        // call sites — the allocating single-shot wrapper, the variant
        // loop, and (issue #293) `emit_plan_ops`' vector-chain head,
        // which reuses ONE buffer across every chain in the expression
        // where the recursion it replaced allocated a fresh `Vec` per
        // chain. `build_variants_node` still never calls the wrapper.
        assert_eq!(compact.matches("unwrap_vector_aggs_into(").count(), 3);
        let bvn = {
            let start = production
                .find("fn build_variants_node(")
                .expect("build_variants_node");
            let tail = &production[start..];
            let end = tail.find("\n}").expect("fn end");
            &tail[..end]
        };
        assert!(
            !bvn.contains("unwrap_vector_aggs("),
            "the loop must reuse the buffer"
        );
        // M4: the injected grouping list sorts without a scratch buffer.
        assert!(!compact.contains("labels.sort()"), "sort_unstable only");
    }
    // -----------------------------------------------------------------
    // Issue #249 — a filter on a structured-metadata label is evaluated
    // CLIENT-side, in the compiled pipeline, over the merged label set.
    // It never becomes a SQL predicate, and `structured_metadata` never
    // appears in `WHERE`, `PREWHERE`, `ORDER BY` or any skip index.
    // -----------------------------------------------------------------

    /// The COMPLETE `LabelFilterExpr` enumeration, as an id per form.
    ///
    /// Every match here is EXHAUSTIVE with no `_` arm, over
    /// `LabelFilterExpr`, `MatchOp` and `CompareOp` alike — so adding a
    /// label-filter form to the AST fails to COMPILE here, and the swept
    /// enumeration cannot silently fall behind it.
    fn label_filter_form_id(filter: &LabelFilterExpr) -> &'static str {
        match filter {
            LabelFilterExpr::Match(m) => match m.op {
                MatchOp::Eq => "match-eq",
                MatchOp::Neq => "match-neq",
                MatchOp::Re => "match-re",
                MatchOp::Nre => "match-nre",
            },
            LabelFilterExpr::Compare { op, .. } => match op {
                CompareOp::Eq => "cmp-eq",
                CompareOp::Neq => "cmp-neq",
                CompareOp::Gt => "cmp-gt",
                CompareOp::Gte => "cmp-gte",
                CompareOp::Lt => "cmp-lt",
                CompareOp::Lte => "cmp-lte",
            },
            LabelFilterExpr::Ip { negated, .. } => {
                if *negated {
                    "ip-neq"
                } else {
                    "ip-eq"
                }
            }
            LabelFilterExpr::And(..) => "and",
            LabelFilterExpr::Or(..) => "or",
        }
    }

    /// Every form id `label_filter_form_id` can return. Written out rather
    /// than derived, so the sweep below can assert it covered ALL of them —
    /// the enumeration and the coverage claim are two separate statements
    /// and a missed form fails the second.
    const ALL_LABEL_FILTER_FORMS: [&str; 14] = [
        "match-eq",
        "match-neq",
        "match-re",
        "match-nre",
        "cmp-eq",
        "cmp-neq",
        "cmp-gt",
        "cmp-gte",
        "cmp-lt",
        "cmp-lte",
        "ip-eq",
        "ip-neq",
        "and",
        "or",
    ];

    /// The `Stage::LabelFilter` expressions a pipeline holds.
    fn label_filters(pipeline: &[Stage]) -> Vec<&LabelFilterExpr> {
        pipeline
            .iter()
            .filter_map(|st| match st {
                Stage::LabelFilter(e) => Some(e),
                _ => None,
            })
            .collect()
    }

    /// The range read the engine would issue for this plan, rendered
    /// through the same builder `client_metric_read_sql` calls.
    fn range_read_sql(mp: &MetricPlan) -> String {
        super::super::sql::metric_raw_samples_sliding(
            &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            &mp.table,
            &[super::super::predicate::literal("checkout")],
            crate::logql::sql::StreamSet::Listed(&[
                Fingerprint::from_raw(1).sql_literal(),
                Fingerprint::from_raw(2).sql_literal(),
            ]),
            super::super::sql::TimeWindow {
                start_ns: mp.start_ns,
                end_ns: mp.end_ns,
            },
            mp.scan_lower,
            &mp.extra_predicates,
            super::super::sql::ScanProjection::WithStructuredMetadata,
        )
    }

    fn range_spec_for_filters() -> QuerySpec {
        QuerySpec::Range {
            start_ns: 0,
            end_ns: 600_000_000_000,
            step_ns: 60_000_000_000,
        }
    }

    /// Issue #249 AC-15 — **no label-filter operator ever renders SQL**,
    /// over the WHOLE enumeration, with a positive control.
    ///
    /// The assertion is BYTE-EQUALITY of the rendered range SQL against the
    /// same query with the label filter removed — not a substring scan,
    /// which over `=~"a.*"` would be noise-prone. The `|= "tok"` control is
    /// what stops the negative assertion passing vacuously: a renderer that
    /// produced nothing at all would satisfy every negative here, and fails
    /// the control.
    ///
    /// Swept at RANGE, rendering today's raw scan for both arms — the
    /// statement a range read falls back to (issue #624). The instant leg is
    /// `an_instant_metadata_filter_can_never_reach_the_pushdown_path`.
    #[test]
    fn no_label_filter_operator_ever_renders_sql() {
        // The baseline: the same query with NO label filter.
        let baseline = metric_mp(
            r#"count_over_time({service_name="sm"}[5m])"#,
            range_spec_for_filters(),
        )
        .expect("plans");
        assert!(
            baseline.client.is_none(),
            "a clean counting range aggregation is counted in the database (issue #624)"
        );
        let baseline_sql = range_read_sql(&baseline);

        // All 14 forms. `n` is the numeric structured-metadata label the
        // b25 fixture carries; `trace` the string one.
        let queries = [
            r#"count_over_time({service_name="sm"} | trace="a" [5m])"#,
            r#"count_over_time({service_name="sm"} | trace!="a" [5m])"#,
            r#"count_over_time({service_name="sm"} | trace=~"a.*" [5m])"#,
            r#"count_over_time({service_name="sm"} | trace!~"a.*" [5m])"#,
            r#"count_over_time({service_name="sm"} | n == 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | n != 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | n > 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | n >= 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | n < 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | n <= 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | trace = ip("10.0.0.1") [5m])"#,
            r#"count_over_time({service_name="sm"} | trace != ip("10.0.0.1") [5m])"#,
            r#"count_over_time({service_name="sm"} | trace="a" and n > 15 [5m])"#,
            r#"count_over_time({service_name="sm"} | trace="a" or n > 15 [5m])"#,
        ];

        let mut swept: std::collections::BTreeSet<&'static str> = std::collections::BTreeSet::new();
        for query in queries {
            let mp = metric_mp(query, range_spec_for_filters()).unwrap_or_else(|e| {
                panic!("{query} must plan, got {e:?}");
            });
            // Issue #624: a filter that lowers into the statement leaves the
            // range read counted in the database, with the stage it would
            // have had restored beside it — the runner's selection. The
            // rest still force the client path.
            let restored = mp
                .metadata_lowering
                .as_ref()
                .and_then(|m| m.client_without_lowering.clone());
            // Issue #624 part 2: a filter that does not lower leaves the
            // read counted in the database too, with its stages run per
            // group; the plan's staged value carries them.
            let staged = match &mp.value {
                sql::MetricValue::Staged(s) => Some(s.todays_route.clone()),
                _ => None,
            };
            let client = mp
                .client
                .clone()
                .or(restored)
                .or(staged)
                .unwrap_or_else(|| panic!("{query}: a label filter keeps a client stage"));
            let filters = label_filters(&client.pipeline);
            assert_eq!(filters.len(), 1, "{query}: exactly one label filter");
            for filter in &filters {
                swept.insert(label_filter_form_id(filter));
            }
            // (i) the line-filter compiler produces nothing for it...
            assert!(
                compile_line_filters(&client.pipeline)
                    .expect("compiles")
                    .is_empty(),
                "{query}: a label filter must compile to NO pushed predicate"
            );
            // (ii) ...and the plan carries no extra predicate...
            assert!(
                mp.extra_predicates.is_empty(),
                "{query}: a label filter must add no SQL predicate, got {:?}",
                mp.extra_predicates
            );
            // (iii) ...so the rendered SQL is byte-identical to the
            // baseline's. This is the whole claim, and it covers `WHERE`,
            // `PREWHERE`, `ORDER BY` and the projection at once.
            assert_eq!(
                range_read_sql(&mp),
                baseline_sql,
                "{query}: the rendered scan must be BYTE-IDENTICAL to the same query \
                 without the label filter"
            );
        }

        // (iv) the sweep covered the whole enumeration.
        let want: std::collections::BTreeSet<&'static str> =
            ALL_LABEL_FILTER_FORMS.into_iter().collect();
        assert_eq!(
            swept, want,
            "the sweep must cover every `label_filter_form_id` arm"
        );

        // The POSITIVE CONTROL. A line filter DOES render, so "nothing
        // renders at all" cannot be why the assertions above passed.
        let control = metric_mp(
            r#"count_over_time({service_name="sm"} |= "tok" [5m])"#,
            range_spec_for_filters(),
        )
        .expect("plans");
        let control_sql = range_read_sql(&control);
        assert_ne!(
            control_sql, baseline_sql,
            "the control must NOT be byte-identical to the baseline"
        );
        assert!(
            control_sql.contains("body LIKE '%tok%'"),
            "the control must render its own pushed predicate: {control_sql}"
        );
        // ...and `structured_metadata` appears ONLY in the SELECT list,
        // in every one of these renderings.
        for sql in [&baseline_sql, &control_sql] {
            assert_eq!(
                sql.matches("structured_metadata").count(),
                1,
                "`structured_metadata` is a projected column and nothing else: {sql}"
            );
            let (select, rest) = sql.split_once("\nFROM ").expect("a SELECT list");
            assert!(
                select.contains("structured_metadata"),
                "the ONE occurrence must be in the SELECT list: {sql}"
            );
            assert!(
                !rest.contains("structured_metadata"),
                "and nowhere below it: {sql}"
            );
        }
    }

    /// Issue #249 AC-17, as issue #544 leaves it — the routing
    /// consequence, pinned in BOTH directions.
    ///
    /// An instant query carrying a structured-metadata label filter used
    /// to plan `client.is_some()`, so it could never reach the
    /// SQL-pushdown consumer. Since issue #544 the equality and
    /// inequality forms compile into the statement, so
    /// `metric_pipeline_construct` names no construct, `client` is `None`,
    /// and the aggregate is the database's — which is the whole point,
    /// and is measured on the design record's corpus as one series with
    /// value `1` against eleven series and twelve entries.
    ///
    /// The forms #544 refuses keep the old answer, and they are in the
    /// table below so the first two rows are a consequence of the
    /// OPERATOR rather than of the query shape.
    #[test]
    fn an_instant_metadata_filter_reaches_the_pushdown_path_on_the_served_operators() {
        // (query, client is Some, routing reason)
        let rows: [(&str, bool, &str); 5] = [
            (
                r#"count_over_time({service_name="sm"} | trace="a" [5m])"#,
                false,
                "raw: instant query",
            ),
            (
                r#"count_over_time({service_name="sm"} | trace!="a" [5m])"#,
                false,
                "raw: instant query",
            ),
            // Issue #624, part 5: a filter the statement does not carry is
            // run per group over an instant's one grid point.
            (
                r#"count_over_time({service_name="sm"} | trace=~"a.*" [5m])"#,
                false,
                "raw: range aggregation in the database, label stages over its rows (issue #624)",
            ),
            (
                r#"count_over_time({service_name="sm"} | n > 15 [5m])"#,
                false,
                "raw: range aggregation in the database, label stages over its rows (issue #624)",
            ),
            (
                r#"count_over_time({service_name="sm"} | trace = ip("10.0.0.1") [5m])"#,
                false,
                "raw: range aggregation in the database, label stages over its rows (issue #624)",
            ),
        ];
        for (query, client_some, reason) in rows {
            let mp = metric_mp(
                query,
                QuerySpec::Instant {
                    at_ns: 600_000_000_000,
                },
            )
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
            assert_eq!(mp.client.is_some(), client_some, "{query}: client");
            assert_eq!(mp.routing.reason, reason, "{query}: routing reason");
        }
        // The negative control: WITHOUT any filter, the same instant query
        // reaches the pushdown path too — so the `false` rows above are
        // about the filter lowering, not about a shape that never had a
        // client stage.
        let bare = metric_mp(
            r#"count_over_time({service_name="sm"}[5m])"#,
            QuerySpec::Instant {
                at_ns: 600_000_000_000,
            },
        )
        .expect("plans");
        assert!(
            bare.client.is_none(),
            "the same query without the filter IS the pushdown shape"
        );
    }

    // -----------------------------------------------------------------
    // Issue #492 §11.2: the gates that reproduce each hand-written walk
    //
    // §1's argument is that the boundary is computed several times by
    // hand. These gates ARE that argument as tests: the shared model must
    // reproduce EACH walk, not just the one that was measured.
    //
    // They are lib unit tests because `compile_line_filters` is
    // `pub(crate)` and `has_unpushed_dropping_stage` and
    // `metric_pipeline_construct` are private — an integration test can
    // call none of them, and no production item is widened for them.
    //
    // **What they will NOT establish, because they share a helper.** All
    // three shipped walks call `is_pushable_line_filter`, and so does the
    // model's `LineFilter::capability`. The sharing is deliberate and
    // stays — that function's own doc comment calls itself the single
    // source of truth "so the two paths never drift" — but the
    // consequence has to be said rather than left implicit: these three
    // establish that the model's TRAVERSAL and ACCUMULATED STATE
    // reproduce each hand-written walk, and NOTHING about pushability
    // itself. If `is_pushable_line_filter` were wrong, both sides would
    // be wrong together and all three would stay green. Pushability gets
    // its own gate below, which reaches its answer without the helper:
    // every expected value there is a literal.
    // -----------------------------------------------------------------

    use crate::compile::fold::{Disposition as CDisposition, LowerCx, lower_chain};
    use crate::logql::compile::{Lql, LqlLink, seed_relation};

    /// The fifteen atoms every chain below is built from, each parsed by
    /// the real parser rather than hand-built. They cover the two shapes
    /// the model's own negative controls turn on — an `or` alternative
    /// carrying an `ip()`, and a line rewrite — plus the parsers, the
    /// label filter and `label_format`, which are the stages the
    /// line-filter walk alone never reaches.
    const ATOMS: [&str; 15] = [
        r#"|= "CONN_REFUSED""#,
        r#"!= "noise""#,
        r#"|~ `err[0-9]+`"#,
        r#"|= ip("10.0.0.0/8")"#,
        r#"|= "x" or "y""#,
        r#"|= "x" or ip("10.0.0.1")"#,
        "| json",
        "| logfmt",
        r#"| regexp "(?P<a>.*)""#,
        r#"| pattern "<a>""#,
        r#"| level="error""#,
        r#"| line_format "{{.msg}}""#,
        "| label_format dst=src",
        "| decolorize",
        "| unpack",
    ];

    /// Every ordered triple of [`ATOMS`] — 15³ = 3,375 chains.
    fn every_chain_of_length_three() -> Vec<Vec<Stage>> {
        let atoms: Vec<Stage> = ATOMS
            .iter()
            .map(|a| crate::logql::compile::parsed_stage(a))
            .collect();
        let mut out = Vec::with_capacity(atoms.len().pow(3));
        for first in &atoms {
            for second in &atoms {
                for third in &atoms {
                    out.push(vec![first.clone(), second.clone(), third.clone()]);
                }
            }
        }
        out
    }

    fn model_chain(pipeline: &[Stage]) -> Vec<LqlLink> {
        std::iter::once(LqlLink::Source)
            .chain(pipeline.iter().cloned().map(LqlLink::Pipe))
            .collect()
    }

    fn model_bounds() -> crate::compile::fold::RequestBounds {
        crate::compile::fold::RequestBounds {
            start_ns: 0,
            end_ns: 1,
            step_ns: None,
            limit: Some(100),
        }
    }

    /// Folds one pipeline through the shared model and returns the
    /// dispositions, in chain order, alongside the accumulated relation.
    fn model_fold(pipeline: &[Stage]) -> (Vec<CDisposition>, bool) {
        let chain = model_chain(pipeline);
        let bounds = model_bounds();
        let cx = LowerCx::<Lql>::new(&bounds);
        let lowering =
            lower_chain::<Lql>(&chain, seed_relation(), &cx).expect("the model folds every chain");
        (lowering.how, lowering.rel.exact)
    }

    /// The ordered list of line-filter predicates the MODEL pushes.
    fn model_pushed_predicates(pipeline: &[Stage]) -> Vec<String> {
        let (how, _) = model_fold(pipeline);
        let mut out = Vec::new();
        for (i, stage) in pipeline.iter().enumerate() {
            // `how[0]` is the synthesised `Source` link.
            if let (Stage::LineFilter(lf), CDisposition::Lowered(_)) = (stage, &how[i + 1]) {
                out.push(
                    crate::logql::predicate::line_filter(lf)
                        .expect("every atom's predicate compiles")
                        .as_sql()
                        .to_string(),
                );
            }
        }
        out
    }

    /// The same list, from the SHIPPED function — the real one, not a
    /// transcription.
    fn shipped_pushed_predicates(pipeline: &[Stage]) -> Vec<String> {
        compile_line_filters(pipeline)
            .expect("every atom's predicate compiles")
            .iter()
            .map(|f| f.as_sql().to_string())
            .collect()
    }

    /// Walk 1: the model's ordered pushed-filter list equals
    /// `compile_line_filters`' own, over all 3,375 chains.
    #[test]
    fn the_model_reproduces_compile_line_filters_ordered_predicate_list() {
        let chains = every_chain_of_length_three();
        assert_eq!(chains.len(), 3_375);
        let mut mismatches = 0usize;
        let mut pushing = 0usize;
        let mut first: Option<(Vec<String>, Vec<String>, Vec<String>)> = None;
        for chain in &chains {
            let shipped = shipped_pushed_predicates(chain);
            if !shipped.is_empty() {
                pushing += 1;
            }
            let model = model_pushed_predicates(chain);
            if model != shipped {
                mismatches += 1;
                if first.is_none() {
                    first = Some((
                        chain.iter().map(|s| s.to_string()).collect(),
                        model,
                        shipped,
                    ));
                }
            }
        }
        assert!(
            pushing > 0,
            "the corpus must contain chains the shipped walk pushes from, or the equality is \
             vacuous"
        );
        assert_eq!(
            mismatches,
            0,
            "the model and the shipped walk disagree on {mismatches} of {} chains; first: {first:?}",
            chains.len()
        );
    }

    /// The negative control, and it is what makes the zero above mean
    /// something: a fold that returns at the FIRST refusal — the shape
    /// this design's first version had — still disagrees with the shipped
    /// walk, so the regression cannot silently return.
    #[test]
    fn a_first_refusal_fold_still_mismatches_the_shipped_walk() {
        let chains = every_chain_of_length_three();
        let mut mismatches = 0usize;
        for chain in &chains {
            let (how, _) = model_fold(chain);
            // Stop at the first link that did not lower, and take only
            // the line filters before it.
            let mut prefix = Vec::new();
            for (i, stage) in chain.iter().enumerate() {
                if !matches!(how[i + 1], CDisposition::Lowered(_)) {
                    break;
                }
                if let Stage::LineFilter(lf) = stage {
                    prefix.push(
                        crate::logql::predicate::line_filter(lf)
                            .expect("compiles")
                            .as_sql()
                            .to_string(),
                    );
                }
            }
            if prefix != shipped_pushed_predicates(chain) {
                mismatches += 1;
            }
        }
        assert_ne!(
            mismatches, 0,
            "a first-refusal fold must NOT agree with the shipped walk — if it does, this \
             corpus no longer discriminates and the zero above proves nothing"
        );
    }

    /// Walk 2: `!exact` on a `Lines` shape after the fold equals
    /// `has_unpushed_dropping_stage` on the same pipeline.
    #[test]
    fn exact_after_the_fold_agrees_with_has_unpushed_dropping_stage() {
        let chains = every_chain_of_length_three();
        let mut mismatches = 0usize;
        let mut dropping = 0usize;
        let mut first: Option<(Vec<String>, bool, bool)> = None;
        for chain in &chains {
            let (_, exact) = model_fold(chain);
            // The model's answer to the shipped question: the SQL is a
            // superset, so something drops lines in our own engine.
            let model_drops = !exact;
            let shipped = has_unpushed_dropping_stage(chain);
            if shipped {
                dropping += 1;
            }
            if model_drops != shipped {
                mismatches += 1;
                if first.is_none() {
                    first = Some((
                        chain.iter().map(|s| s.to_string()).collect(),
                        model_drops,
                        shipped,
                    ));
                }
            }
        }
        assert!(
            dropping > 0 && dropping < chains.len(),
            "the corpus must contain chains on BOTH sides of the shipped answer, else the \
             equality is vacuous: {dropping} of {}",
            chains.len()
        );
        assert_eq!(
            mismatches,
            0,
            "the model's !exact and has_unpushed_dropping_stage disagree on {mismatches} of {} \
             chains; first: {first:?}",
            chains.len()
        );
    }

    /// `metric_pipeline_construct`'s own vocabulary, as the model would
    /// name each link. Written here as literals, so the mapping is a
    /// second producer and not the function's own answer echoed back.
    fn construct_word(stage: &Stage) -> Option<&'static str> {
        use pulsus_logql::ParserStage;
        match stage {
            Stage::LineFilter(_) => Some("ip line filter"),
            Stage::Parser(ParserStage::Json { .. }) => Some("json"),
            Stage::Parser(ParserStage::Logfmt { .. }) => Some("logfmt"),
            Stage::Parser(ParserStage::Regexp(_)) => Some("regexp"),
            Stage::Parser(ParserStage::Pattern(_)) => Some("pattern"),
            Stage::LabelFilter(_) => Some("label filter"),
            Stage::LineFormat(_) => Some("line_format"),
            Stage::LabelFormat(_) => Some("label_format"),
            Stage::Unwrap(_) => Some("unwrap"),
            Stage::Unpack => Some("unpack"),
            Stage::Decolorize => Some("decolorize"),
            Stage::Drop(_) => Some("drop"),
            Stage::Keep(_) => Some("keep"),
        }
    }

    /// Walk 3: the first `Pipe` link the fold marks residual is the stage
    /// `metric_pipeline_construct` names.
    #[test]
    fn the_first_residual_pipe_link_agrees_with_metric_pipeline_construct() {
        let chains = every_chain_of_length_three();
        let mut mismatches = 0usize;
        let mut named = 0usize;
        let mut first: Option<(Vec<String>, Option<&str>, Option<&str>)> = None;
        for chain in &chains {
            let (how, _) = model_fold(chain);
            let model = chain
                .iter()
                .enumerate()
                .find(|(i, _)| matches!(how[i + 1], CDisposition::Residual(_)))
                .and_then(|(_, s)| construct_word(s));
            let shipped = metric_pipeline_construct(chain);
            if shipped.is_some() {
                named += 1;
            }
            if model != shipped {
                mismatches += 1;
                if first.is_none() {
                    first = Some((
                        chain.iter().map(|s| s.to_string()).collect(),
                        model,
                        shipped,
                    ));
                }
            }
        }
        assert!(
            named > 0 && named < chains.len(),
            "the corpus must contain chains on both sides: {named} of {}",
            chains.len()
        );
        assert_eq!(
            mismatches,
            0,
            "the model's first residual link and metric_pipeline_construct disagree on \
             {mismatches} of {} chains; first: {first:?}",
            chains.len()
        );
    }

    /// The residual rule as behaviour: a refused `line_format` marks the
    /// line rewritten, and the next line filter is residual BECAUSE of
    /// it. Nothing is skipped silently.
    #[test]
    fn a_refused_line_format_marks_the_body_computed_and_the_next_filter_residual() {
        let pipeline = vec![
            crate::logql::compile::parsed_stage(r#"|= "CONN_REFUSED""#),
            crate::logql::compile::parsed_stage(r#"| line_format "{{.msg}}""#),
            crate::logql::compile::parsed_stage(r#"|= "pod-044""#),
        ];
        let (how, _) = model_fold(&pipeline);
        assert!(
            matches!(how[1], CDisposition::Lowered(_)),
            "the filter BEFORE the rewrite lowers"
        );
        assert!(matches!(how[2], CDisposition::Residual(_)));
        assert!(
            matches!(how[3], CDisposition::Residual(_)),
            "the filter AFTER the rewrite is residual because the rewrite said so"
        );
        // And it is not merely residual by position: the model pushed the
        // first needle and not the second, exactly as the shipped walk
        // does.
        assert_eq!(
            model_pushed_predicates(&pipeline),
            shipped_pushed_predicates(&pipeline)
        );
        assert_eq!(model_pushed_predicates(&pipeline).len(), 1);
    }

    /// Pushability gets its own gate, and it reaches its answer WITHOUT
    /// the shared helper: every expected value below is a literal written
    /// here, never a value `is_pushable_line_filter` produced.
    ///
    /// The table is adversarial on purpose: two rows spell an IP address
    /// without being an `ip()` filter, and two put the `ip()` on the `or`
    /// side rather than the head.
    #[test]
    fn the_pushability_rule_matches_a_hand_written_table() {
        #[derive(Debug, PartialEq)]
        enum Kind {
            Text,
            Ip,
            Words,
        }
        struct Row {
            query: &'static str,
            kinds: &'static [Kind],
            pushable: bool,
        }
        const TABLE: &[Row] = &[
            Row {
                query: r#"{service_name="checkout"} |= "x""#,
                kinds: &[Kind::Text],
                pushable: true,
            },
            Row {
                // A regex that SPELLS an IP address is not an `ip()`
                // filter. The backtick form is the spelling that parses.
                query: r#"{service_name="checkout"} |~ `1\.2\.3\.4`"#,
                kinds: &[Kind::Text],
                pushable: true,
            },
            Row {
                // A literal that spells the call is not the call.
                query: r#"{service_name="checkout"} |= "ip(""#,
                kinds: &[Kind::Text],
                pushable: true,
            },
            Row {
                query: r#"{service_name="checkout"} |= ip("10.0.0.1")"#,
                kinds: &[Kind::Ip],
                pushable: false,
            },
            Row {
                query: r#"{service_name="checkout"} != ip("10.0.0.1")"#,
                kinds: &[Kind::Ip],
                pushable: false,
            },
            Row {
                query: r#"{service_name="checkout"} |= "x" or "y""#,
                kinds: &[Kind::Text, Kind::Text],
                pushable: true,
            },
            Row {
                // The `ip()` is not the head.
                query: r#"{service_name="checkout"} |= "x" or ip("10.0.0.1")"#,
                kinds: &[Kind::Text, Kind::Ip],
                pushable: false,
            },
            Row {
                query: r#"{service_name="checkout"} |= ip("10.0.0.1") or "x""#,
                kinds: &[Kind::Ip, Kind::Text],
                pushable: false,
            },
            Row {
                // Issue #757: a `word(…)` alternative pushes down.
                query: r#"{service_name="checkout"} |= word("a")"#,
                kinds: &[Kind::Words],
                pushable: true,
            },
            Row {
                query: r#"{service_name="checkout"} != word("a", "b")"#,
                kinds: &[Kind::Words],
                pushable: true,
            },
            Row {
                query: r#"{service_name="checkout"} |= word("a") or "x""#,
                kinds: &[Kind::Words, Kind::Text],
                pushable: true,
            },
            Row {
                query: r#"{service_name="checkout"} |= word("a") or ip("10.0.0.1")"#,
                kinds: &[Kind::Words, Kind::Ip],
                pushable: false,
            },
        ];
        for row in TABLE {
            let expr = parse(row.query).unwrap_or_else(|e| panic!("{}: {e}", row.query));
            let pulsus_logql::Expr::Log(log) = expr else {
                panic!("{} is not a log expression", row.query)
            };
            let Some(Stage::LineFilter(lf)) = log.pipeline.first() else {
                panic!("{} has no line filter", row.query)
            };
            let got: Vec<Kind> = lf
                .alternatives()
                .map(|line_match| match line_match {
                    pulsus_logql::LineMatch::Text(_) => Kind::Text,
                    pulsus_logql::LineMatch::Ip(_) => Kind::Ip,
                    pulsus_logql::LineMatch::Words(_) => Kind::Words,
                })
                .collect();
            assert_eq!(got.as_slice(), row.kinds, "{}", row.query);
            assert_eq!(
                is_pushable_line_filter(lf),
                row.pushable,
                "{}: the expected answer is a literal in this table",
                row.query
            );
        }

        // Two shapes that do NOT reach the rule, because the parser
        // refuses them first. They are asserted so that a later parser
        // change cannot quietly add a case the table does not cover.
        for (query, needle) in [
            (
                r#"{service_name="checkout"} |~ "1\.2\.3\.4""#,
                "invalid char escape",
            ),
            (
                r#"{service_name="checkout"} !~ "x" or ip("::1")"#,
                "expected a string",
            ),
        ] {
            let err = parse(query).expect_err(query).to_string();
            assert!(err.contains(needle), "{query}: got {err}");
        }
    }

    /// Issue #492 §7.2: the eight plan-shape rows this issue names, as
    /// literals.
    ///
    /// These are the fields the plan object's LogQL fit turns on —
    /// `fetch_until_limit` is `Cut::InexactLimit`'s recogniser and
    /// `scan_limit` is what it costs — measured through the real planner
    /// at the request the issue names. **Nothing here is an aspiration:**
    /// every value is what this tree produces today, so a wave that
    /// changes one has to move a literal in the same change.
    ///
    /// Row 3 is the must-not-cut rule as a number: the `ip()` query
    /// compiles **2** line filters, the two literal ones on either side
    /// of the filter that cannot compile. A prefix model would compile
    /// one, and that difference is the measured metered-byte regression.
    #[test]
    fn the_plan_shape_fields_this_issue_names_are_what_the_planner_produces() {
        struct Row {
            query: &'static str,
            limit: u32,
            fetch_until_limit: bool,
            scan_limit: u32,
            line_filters: usize,
            probes: usize,
        }
        const ROWS: &[Row] = &[
            Row {
                query: r#"{service_name="checkout"} |= "CONN_REFUSED""#,
                limit: 100,
                fetch_until_limit: false,
                scan_limit: 100,
                line_filters: 1,
                probes: 0,
            },
            Row {
                query: r#"{service_name="does-not-exist"} |= "x""#,
                limit: 100,
                fetch_until_limit: false,
                scan_limit: 100,
                line_filters: 1,
                probes: 0,
            },
            Row {
                query: r#"{service_name="ipcase"} |= "CONN_REFUSED" |= ip("10.0.0.0/8") |= "pod-044""#,
                limit: 100,
                fetch_until_limit: true,
                scan_limit: 1000,
                line_filters: 2,
                probes: 0,
            },
            Row {
                query: r#"{service_name="checkout"} | json | dur_ms="31.0""#,
                limit: 100,
                fetch_until_limit: true,
                scan_limit: 1000,
                line_filters: 0,
                probes: 0,
            },
            Row {
                query: r#"{service_name="checkout"} | json | dur_ms="31""#,
                limit: 100,
                fetch_until_limit: true,
                scan_limit: 1000,
                line_filters: 0,
                probes: 0,
            },
            Row {
                query: r#"{service_name="checkout"} | json | line_format "{{.msg}}" |= "pod-044""#,
                limit: 100,
                fetch_until_limit: true,
                scan_limit: 1000,
                line_filters: 0,
                probes: 0,
            },
            Row {
                query: r#"{service_name=~".+"} |= "pod-044""#,
                limit: 2,
                fetch_until_limit: false,
                scan_limit: 2,
                line_filters: 1,
                probes: 1,
            },
            // Issue #544: the structured-metadata equality filter
            // compiles into the statement, so nothing drops lines
            // in-engine and the request `LIMIT` goes with it — one
            // statement, `scan_limit == result_limit`.
            Row {
                query: r#"{service_name="checkout"} | trace_id="740eda9f12aec8e8""#,
                limit: 100,
                fetch_until_limit: false,
                scan_limit: 100,
                line_filters: 0,
                probes: 0,
            },
            // …and the forms issue #544 refuses keep the page loop, so
            // the row above is a consequence of the operator rather than
            // of the shape.
            Row {
                query: r#"{service_name="checkout"} | trace_id=~"740.*""#,
                limit: 100,
                fetch_until_limit: true,
                scan_limit: 1000,
                line_filters: 0,
                probes: 0,
            },
            Row {
                query: r#"{service_name="checkout"} | dur > 500"#,
                limit: 100,
                fetch_until_limit: true,
                scan_limit: 1000,
                line_filters: 0,
                probes: 0,
            },
        ];

        for row in ROWS {
            let params = QueryParams {
                spec: QuerySpec::Range {
                    start_ns: 1_788_256_175_000_000_000,
                    end_ns: 1_788_256_835_000_000_000,
                    step_ns: 60_000_000_000,
                },
                limit: row.limit,
                direction: Direction::Backward,
            };
            let expr = parse(row.query).unwrap_or_else(|e| panic!("{}: {e}", row.query));
            let Plan::Streams(sp) = plan(&expr, &params, &test_ctx())
                .unwrap_or_else(|e| panic!("{}: {e:?}", row.query))
            else {
                panic!("{} is not a streams plan", row.query)
            };
            assert_eq!(
                sp.fetch_until_limit, row.fetch_until_limit,
                "{}: fetch_until_limit",
                row.query
            );
            assert_eq!(sp.scan_limit, row.scan_limit, "{}: scan_limit", row.query);
            assert_eq!(
                sp.line_filters.len(),
                row.line_filters,
                "{}: compiled line filters",
                row.query
            );
            assert_eq!(sp.probes.len(), row.probes, "{}: probes", row.query);
            assert_eq!(sp.result_limit, row.limit, "{}: result_limit", row.query);
        }
    }

    /// Issue #507, W2 — **the routing relaxation, one clause at a time.**
    ///
    /// A clean bucketed chain plans no client aggregation, which is what
    /// sends it down `exec.rs`'s bucketed range read. Every other row
    /// differs from the lowering row in ONE clause, so no row keeps its
    /// client aggregation because a different clause refused first.
    ///
    /// The `rollup` assertion is not decoration: a `client: None` range
    /// plan falls into the rollup-eligibility test, whose only input is
    /// whether the step divides the resolution — and 60s divides the
    /// fixture's 5s. Without the branch this issue adds, this plan would
    /// route to a table that has no `structured_metadata` column.
    /// T2 (issue #624, part 2): a counting reducer, or `absent_over_time`,
    /// whose pipeline holds only stages that read labels plans no client
    /// aggregation and a staged value, at a range equal to, above and below
    /// the step and with an end off the grid; every other pipeline stays on
    /// today's route.
    #[test]
    fn label_only_pipelines_lower_and_the_rest_stay() {
        use crate::logql::testkit::ADMITTED_PIPELINES;
        const STAGED: &str =
            "raw: range aggregation in the database, label stages over its rows (issue #624)";
        const MIN: u64 = 60_000_000_000;
        // (range, end): equal to the step, above, below, and an end off the grid.
        let shapes: [(&str, i64); 4] = [
            ("1m", 1_200_000_000_000),
            ("5m", 1_200_000_000_000),
            ("30s", 1_200_000_000_000),
            ("1m", 1_210_000_000_000),
        ];
        for (range, end_ns) in shapes {
            let spec = QuerySpec::Range {
                start_ns: 600_000_000_000,
                end_ns,
                step_ns: MIN,
            };
            let mut lowered: Vec<String> = ADMITTED_PIPELINES
                .iter()
                .filter(|case| **case != r#"| x="y""#)
                .map(|case| format!(r#"count_over_time({{a="b"}} {case} [{range}])"#))
                .collect();
            lowered.extend([
                format!(r#"rate({{a="b"}} | decolorize [{range}])"#),
                format!(r#"absent_over_time({{a="b"}}[{range}])"#),
                format!(r#"absent_over_time({{a="b"}} | x="y" [{range}])"#),
                format!(
                    r#"sum by (level, detected_level) (count_over_time({{a="b"}} | drop __error__ [{range}]))"#
                ),
            ]);
            for query in &lowered {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(
                    mp.client.is_none(),
                    "{query} at [{range}], end {end_ns}: must lower"
                );
                assert!(
                    matches!(mp.value, sql::MetricValue::Staged(_)),
                    "{query} at [{range}]: a staged value, got {:?}",
                    mp.value
                );
                assert_eq!(mp.routing.reason, STAGED, "{query} at [{range}]");
                assert!(!mp.rollup, "{query}: raw, never rollup");
            }
            // An equality over a metadata name lowers into the statement
            // itself (issue #544), so the chain is a clean one.
            let clean = format!(r#"count_over_time({{a="b"}} | x="y" [{range}])"#);
            let mp = metric_mp(&clean, spec).expect("plans");
            assert!(mp.client.is_none(), "{clean}");
            assert!(matches!(mp.value, sql::MetricValue::Shaped(_)), "{clean}");
            for query in [
                format!(r#"bytes_over_time({{a="b"}} | decolorize [{range}])"#),
                format!(r#"count_over_time({{a="b"}} | decolorize |= "x" [{range}])"#),
                format!(r#"count_over_time({{a="b"}} |= ip("1.2.3.4") [{range}])"#),
                format!(r#"count_over_time({{a="b"}} | line_format "x" [{range}])"#),
                format!(r#"count_over_time({{a="b"}} | label_format a=b [{range}])"#),
                format!(r#"count_over_time({{a="b"}} | json [{range}])"#),
                format!(r#"count_over_time({{a="b"}} | unpack [{range}])"#),
            ] {
                let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_some(), "{query} at [{range}]: today's route");
            }
        }
    }

    /// The routing reason of a lowered `regexp` count (issue #624, part 3a).
    const REGEXP_STAGED: &str = "raw: range aggregation in the database, regexp captures and label stages over its rows (issue #624)";

    /// **T1 (issue #624, part 3a): a `regexp` counting chain lowers** at a
    /// range equal to, above and below the step, under every reducer part 2
    /// lowers and the stages after the parser part 2 admits; a line rewrite
    /// before the parser, a rewrite or `label_format` after it, two parsers,
    /// and `decolorize` under a bytes reducer stay on today's route.
    #[test]
    fn a_regexp_counting_chain_lowers() {
        const MIN: u64 = 60_000_000_000;
        let parser = r#"| regexp "(?P<proc>[a-z]+)\\[[0-9]+\\]""#;
        for range in ["1m", "5m", "30s"] {
            let spec = QuerySpec::Range {
                start_ns: 600_000_000_000,
                end_ns: 1_200_000_000_000,
                step_ns: MIN,
            };
            let sel = r#"{a="b"}"#;
            let mut inner: Vec<String> = Vec::new();
            for op in [
                "count_over_time",
                "rate",
                "bytes_over_time",
                "bytes_rate",
                "absent_over_time",
            ] {
                for after in [r#"| proc != """#, r#"| proc=~"s.*""#, "| drop proc"] {
                    inner.push(format!("{op}({sel} {parser} {after} [{range}])"));
                }
            }
            for op in ["count_over_time", "rate"] {
                inner.push(format!("{op}({sel} {parser} | decolorize [{range}])"));
            }
            for pattern in [r#"(?P<a>x)?y"#, r#"(?P<a>x)|(?P<b>y)"#, r#"(?P<a>\\w+)"#] {
                inner.push(format!(
                    r#"count_over_time({sel} | regexp "{pattern}" [{range}])"#
                ));
            }
            let mut lowered: Vec<String> = Vec::new();
            for inner_query in &inner {
                lowered.push(format!("sum by (proc) ({inner_query})"));
                lowered.push(format!("topk(10, sum by (proc) ({inner_query}))"));
                lowered.push(format!("count by (proc) ({inner_query})"));
            }
            lowered.push(format!(
                r#"topk(10, sum by (proc) (count_over_time({sel} | regexp `(?P<proc>[a-zA-Z0-9_.-]+)\[[0-9]+\]` | proc != "" [{range}])))"#
            ));
            for query in &lowered {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_none(), "{query} at [{range}]: must lower");
                match &mp.value {
                    sql::MetricValue::Staged(s) => assert!(
                        s.regexp.is_some(),
                        "{query} at [{range}]: the statement runs the regexp"
                    ),
                    other => panic!("{query} at [{range}]: a staged value, got {other:?}"),
                }
                assert_eq!(mp.routing.reason, REGEXP_STAGED, "{query} at [{range}]");
                assert!(!mp.rollup, "{query}: raw, never rollup");
            }
            for query in [
                format!("bytes_over_time({sel} {parser} | decolorize [{range}])"),
                format!("bytes_rate({sel} {parser} | decolorize [{range}])"),
                format!("count_over_time({sel} | decolorize {parser} [{range}])"),
                format!(r#"count_over_time({sel} | line_format "x" {parser} [{range}])"#),
                format!("count_over_time({sel} | label_format a=b {parser} [{range}])"),
                format!(r#"count_over_time({sel} {parser} | line_format "x" [{range}])"#),
                format!("count_over_time({sel} {parser} | label_format a=b [{range}])"),
                format!(r#"count_over_time({sel} {parser} | regexp "(?P<q>[0-9])" [{range}])"#),
                format!("count_over_time({sel} {parser} | json [{range}])"),
            ] {
                let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_some(), "{query} at [{range}]: today's route");
            }
        }
    }

    /// The routing reason of a count whose parsers the no-label hints make
    /// do nothing (issue #624, part 3c, D7): part 2's.
    const NO_LABEL_STAGED: &str =
        "raw: range aggregation in the database, label stages over its rows (issue #624)";

    /// The routing reason of a lowered `pattern` count (issue #624, part 3c).
    const PATTERN_STAGED: &str = "raw: range aggregation in the database, pattern captures and label stages over its rows (issue #624)";

    /// **T1 (issue #624, part 3c): a `pattern` counting chain lowers** at a
    /// range equal to, above and below the step, under the parents and after
    /// the stages part 3a lowers a `regexp` under; the rest stays.
    #[test]
    fn a_pattern_counting_chain_lowers() {
        const MIN: u64 = 60_000_000_000;
        let parser = r#"| pattern "<_> <proc>[<pid>]: <_>""#;
        for range in ["1m", "5m", "30s"] {
            let spec = QuerySpec::Range {
                start_ns: 600_000_000_000,
                end_ns: 1_200_000_000_000,
                step_ns: MIN,
            };
            let sel = r#"{a="b"}"#;
            let mut inner: Vec<String> = Vec::new();
            for op in [
                "count_over_time",
                "rate",
                "bytes_over_time",
                "bytes_rate",
                "absent_over_time",
            ] {
                for after in [r#"| proc != """#, r#"| proc=~"s.*""#, "| drop proc", ""] {
                    inner.push(format!("{op}({sel} {parser} {after} [{range}])"));
                }
            }
            for op in ["count_over_time", "rate"] {
                inner.push(format!("{op}({sel} {parser} | decolorize [{range}])"));
            }
            for pattern in ["<a>", "x<a>", "<a>x", "<a> <_> <b>", "[<a>] <b>"] {
                inner.push(format!(
                    r#"count_over_time({sel} | pattern "{pattern}" [{range}])"#
                ));
            }
            inner.push(format!(
                r#"count_over_time({sel} |= "x" {parser} [{range}])"#
            ));
            let mut lowered: Vec<String> = Vec::new();
            for inner_query in &inner {
                lowered.push(format!("sum by (proc) ({inner_query})"));
                lowered.push(format!("topk(10, sum by (proc) ({inner_query}))"));
                lowered.push(format!("count by (proc) ({inner_query})"));
                lowered.push(inner_query.clone());
            }
            for query in &lowered {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_none(), "{query} at [{range}]: must lower");
                // D7: `absent_over_time` with no stage reading a capture
                // needs no labels, and its `pattern` does nothing.
                if query.contains("absent_over_time")
                    && !query.contains("| proc != ")
                    && !query.contains("| proc=~")
                {
                    assert_eq!(mp.routing.reason, NO_LABEL_STAGED, "{query} at [{range}]");
                    continue;
                }
                match &mp.value {
                    sql::MetricValue::Staged(s) => assert!(
                        s.regexp
                            .as_ref()
                            .is_some_and(|r| r.parser == sql::CaptureParser::Pattern),
                        "{query} at [{range}]: the statement runs the pattern"
                    ),
                    other => panic!("{query} at [{range}]: a staged value, got {other:?}"),
                }
                assert_eq!(mp.routing.reason, PATTERN_STAGED, "{query} at [{range}]");
            }
            for query in [
                format!("bytes_over_time({sel} {parser} | decolorize [{range}])"),
                format!("bytes_rate({sel} {parser} | decolorize [{range}])"),
                format!("count_over_time({sel} | decolorize {parser} [{range}])"),
                format!(r#"count_over_time({sel} | line_format "x" {parser} [{range}])"#),
                format!("count_over_time({sel} | label_format a=b {parser} [{range}])"),
                format!(r#"count_over_time({sel} {parser} | line_format "x" [{range}])"#),
                format!("count_over_time({sel} {parser} | label_format a=b [{range}])"),
                format!(r#"count_over_time({sel} {parser} | pattern "<q> <_>" [{range}])"#),
                format!(r#"count_over_time({sel} {parser} | regexp "(?P<q>[0-9])" [{range}])"#),
                format!("count_over_time({sel} {parser} | json [{range}])"),
            ] {
                let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_some(), "{query} at [{range}]: today's route");
            }
            // Issue #624, part 4b: an `| unwrap` after the pattern reduces.
            let query = format!("sum_over_time({sel} {parser} | unwrap pid [{range}])");
            let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert!(
                matches!(mp.value, sql::MetricValue::Reduced(_)),
                "{query} at [{range}]: the reduced statement"
            );
        }
    }

    /// **T2 (issue #624, part 3c): the captures sent follow the parent
    /// `sum`**, as part 3a's D4: `(name, ordinal among the named captures)`.
    #[test]
    fn the_pattern_capture_list_follows_the_parent_sum() {
        let spec = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: 60_000_000_000,
        };
        let groups = |query: &str| -> Vec<(String, usize)> {
            match metric_mp(query, spec)
                .unwrap_or_else(|e| panic!("{query}: {e}"))
                .value
            {
                sql::MetricValue::Staged(s) => s.regexp.expect("a pattern count").groups,
                other => panic!("{query}: {other:?}"),
            }
        };
        let named = |v: &[(&str, usize)]| -> Vec<(String, usize)> {
            v.iter().map(|(n, i)| (n.to_string(), *i)).collect()
        };
        let query = r#"{x="y"} | pattern "<a> <_> <b>""#;
        assert_eq!(
            groups(&format!("sum by (a) (count_over_time({query} [1m]))")),
            named(&[("a", 1)])
        );
        assert_eq!(
            groups(&format!("sum by (b) (count_over_time({query} [1m]))")),
            named(&[("b", 2)])
        );
        assert_eq!(
            groups(&format!(
                r#"sum by (a) (count_over_time({query} | b != "" [1m]))"#
            )),
            named(&[("a", 1), ("b", 2)])
        );
        assert_eq!(
            groups(&format!("count by (a) (count_over_time({query} [1m]))")),
            named(&[("a", 1), ("b", 2)])
        );
        assert_eq!(
            groups(&format!("count_over_time({query} [1m])")),
            named(&[("a", 1), ("b", 2)])
        );
        assert_eq!(
            groups(&format!(
                "sum by (a_extracted) (count_over_time({query} [1m]))"
            )),
            named(&[("a", 1)])
        );
        // D7: a bare `sum` needs no labels; the `pattern` does nothing.
        let bare = metric_mp(&format!("sum(count_over_time({query} [1m]))"), spec).expect("plans");
        assert_eq!(bare.routing.reason, NO_LABEL_STAGED);
    }

    const JSON_STAGED: &str = "raw: range aggregation in the database, json key labels and label stages over its rows (issue #624)";

    /// **T1 (issue #624, part 3b): a `| json` counting chain lowers**, bare
    /// under a parent `sum`, targeted under any parent, at any range; the
    /// rest stays on today's route.
    #[test]
    fn a_json_counting_chain_lowers() {
        const MIN: u64 = 60_000_000_000;
        let spec = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: MIN,
        };
        let sel = r#"{a="b"}"#;
        for range in ["1m", "5m", "30s"] {
            let mut lowered: Vec<(String, &[&str])> = Vec::new();
            for op in ["count_over_time", "rate", "bytes_over_time", "bytes_rate"] {
                lowered.push((
                    format!("sum by (level) ({op}({sel} | json [{range}]))"),
                    &["level"],
                ));
                lowered.push((format!("sum({op}({sel} | json [{range}]))"), &[]));
                lowered.push((
                    format!(
                        r#"topk(3, sum by (level) ({op}({sel} | json | status != "" [{range}])))"#
                    ),
                    &["level", "status"],
                ));
                lowered.push((
                    format!(
                        r#"sum by (level) ({op}({sel} |= "x" | json | status >= 400 [{range}]))"#
                    ),
                    &["level", "status"],
                ));
                lowered.push((
                    format!(r#"{op}({sel} | json lvl="level" [{range}])"#),
                    &["lvl"],
                ));
                lowered.push((
                    format!(r#"count by (st) ({op}({sel} | json st="status", m="method" | m="GET" [{range}]))"#),
                    &["st", "m"],
                ));
            }
            lowered.push((
                format!(r#"absent_over_time({sel} | json lvl="level" [{range}])"#),
                &["lvl"],
            ));
            lowered.push((format!("absent_over_time({sel} | json [{range}])"), &[]));
            for (query, keys) in &lowered {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_none(), "{query} at [{range}]: must lower");
                // Issue #624, part 3c (D7): a query that needs no labels
                // skips its `| json`; part 2's statement counts it.
                if query.starts_with("sum(") || query.starts_with("absent_over_time(") {
                    match &mp.value {
                        sql::MetricValue::Staged(s) => assert!(s.json.is_none(), "{query}"),
                        other => panic!("{query}: a staged value, got {other:?}"),
                    }
                    assert_eq!(mp.routing.reason, NO_LABEL_STAGED, "{query} at [{range}]");
                    continue;
                }
                match &mp.value {
                    sql::MetricValue::Staged(s) => {
                        let j = s
                            .json
                            .as_ref()
                            .unwrap_or_else(|| panic!("{query}: json keys"));
                        let got: Vec<&str> = j.keys.iter().map(|k| k.label.as_str()).collect();
                        let mut want = keys.to_vec();
                        if j.form == sql::UnwrapForm::Bare {
                            want.sort_unstable();
                        }
                        assert_eq!(got, want, "{query} at [{range}]: the key labels");
                    }
                    other => panic!("{query} at [{range}]: a staged value, got {other:?}"),
                }
                assert_eq!(mp.routing.reason, JSON_STAGED, "{query} at [{range}]");
            }
            for query in [
                format!("count_over_time({sel} | json [{range}])"),
                format!("count by (level) (count_over_time({sel} | json [{range}]))"),
                format!("sum without (level) (count_over_time({sel} | json [{range}]))"),
                format!("sum by (level_extracted) (count_over_time({sel} | json [{range}]))"),
                format!(
                    r#"sum by (level) (count_over_time({sel} | json | __error__="" [{range}]))"#
                ),
                format!(
                    "sum by (level) (count_over_time({sel} | json | drop __error__ [{range}]))"
                ),
                format!(
                    r#"sum by (level) (count_over_time({sel} | json | line_format "x" [{range}]))"#
                ),
                format!(
                    r#"sum by (level) (count_over_time({sel} | line_format "x" | json [{range}]))"#
                ),
                format!(r#"count_over_time({sel} | json a="lvl.nested" [{range}])"#),
                format!(r#"count_over_time({sel} | json a="lvl[0]" [{range}])"#),
                format!(r#"count_over_time({sel} | json a="x", a="y" [{range}])"#),
                format!(r#"count_over_time({sel} | json a="x", a_extracted="y" [{range}])"#),
                format!(r#"count_over_time({sel} | json __error__="x" [{range}])"#),
                format!(r#"sum by (level) (count_over_time({sel} | json | logfmt [{range}]))"#),
            ] {
                let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_some(), "{query} at [{range}]: today's route");
            }
        }
    }

    const LOGFMT_STAGED: &str = "raw: range aggregation in the database, logfmt fields and label stages over its rows (issue #624)";

    /// **T1 (issue #624, part 3d): a `| logfmt` counting chain lowers, and
    /// the field names it sends are the ones the answer can read.**
    #[test]
    fn a_logfmt_counting_chain_lowers() {
        let spec = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: 60_000_000_000,
        };
        const OPS: [&str; 4] = ["count_over_time", "rate", "bytes_over_time", "bytes_rate"];
        const RANGES: [&str; 3] = ["1m", "5m", "30s"];
        // (query with <op> and <r>, the names sent; empty = part 2's no-label route)
        const LOWERED: [(&str, &[&str]); 10] = [
            (
                "sum by (level) (<op>({a=\"b\"} | logfmt [<r>]))",
                &["level"],
            ),
            (
                "sum by (level) (<op>({a=\"b\"} |= \"x\" | logfmt --strict | status >= 400 [<r>]))",
                &["level", "status"],
            ),
            (
                "sum(<op>({a=\"b\"} | logfmt --keep-empty | level=\"error\" [<r>]))",
                &["level"],
            ),
            (
                "sum by (level_extracted) (<op>({a=\"b\"} | logfmt [<r>]))",
                &["level", "level_extracted"],
            ),
            (
                "<op>({a=\"b\"} | logfmt lvl=\"level\" [<r>])",
                &["level", "lvl"],
            ),
            (
                "count by (m) (<op>({a=\"b\"} | logfmt --strict m=\"msg\", st=\"status\" | st=\"500\" [<r>]))",
                &["m", "msg", "st", "status"],
            ),
            (
                "topk(3, sum by (path) (<op>({a=\"b\"} | logfmt | drop msg [<r>])))",
                &["msg", "path"],
            ),
            (
                "sum by (level) (<op>({a=\"b\"} | logfmt | __error__=\"\" [<r>]))",
                &["__error__", "level"],
            ),
            ("sum(<op>({a=\"b\"} | logfmt [<r>]))", &[]),
            (
                "<op>({a=\"b\"} | logfmt x=\"id_extracted\" [<r>])",
                &["id_extracted", "x"],
            ),
        ];
        // `absent_over_time`, once per range: (template, names; empty = part
        // 2's route, None = today's route).
        const ABSENT: [(&str, Option<&[&str]>); 3] = [
            (
                "absent_over_time({a=\"b\"} | logfmt lvl=\"level\" | lvl=\"info\" [<r>])",
                Some(&["level", "lvl"]),
            ),
            (
                "absent_over_time({a=\"b\"} | logfmt --strict lvl=\"level\" [<r>])",
                Some(&[]),
            ),
            (
                "absent_over_time({a=\"b\"} | logfmt | level=\"error\" [<r>])",
                None,
            ),
        ];
        const STAYS: [&str; 9] = [
            "<op>({a=\"b\"} | logfmt [<r>])",
            "count by (level) (<op>({a=\"b\"} | logfmt [<r>]))",
            "sum without (level) (<op>({a=\"b\"} | logfmt [<r>]))",
            "sum by (level) (<op>({a=\"b\"} | logfmt | line_format \"x\" [<r>]))",
            "sum by (level) (<op>({a=\"b\"} | line_format \"x\" | logfmt [<r>]))",
            "sum by (level) (<op>({a=\"b\"} | logfmt | label_format a=level [<r>]))",
            "sum by (level) (<op>({a=\"b\"} | logfmt | json [<r>]))",
            "sum by (level) (<op>({a=\"b\"} | json | logfmt [<r>]))",
            "sum by (level) (<op>({a=\"b\"} | unpack | logfmt [<r>]))",
        ];
        let mut cells = 0usize;
        let mut wrong: Vec<String> = Vec::new();
        for range in RANGES {
            for (template, names) in ABSENT {
                cells += 1;
                let query = template.replace("<r>", range);
                let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                let got = match &mp.value {
                    sql::MetricValue::Staged(s) => s.logfmt.as_ref().map(|l| l.names.clone()),
                    _ => None,
                };
                let ok = match names {
                    None => mp.client.is_some(),
                    Some([]) => {
                        mp.client.is_none() && got.is_none() && mp.routing.reason == NO_LABEL_STAGED
                    }
                    Some(n) => {
                        mp.client.is_none()
                            && got == Some(n.iter().map(|x| x.to_string()).collect())
                            && mp.routing.reason == LOGFMT_STAGED
                    }
                };
                if !ok {
                    wrong.push(format!(
                        "{query}: client {:?}, names {got:?}, reason {}",
                        mp.client.is_some(),
                        mp.routing.reason
                    ));
                }
            }
            for op in OPS {
                for (template, names) in LOWERED {
                    cells += 1;
                    let query = template.replace("<op>", op).replace("<r>", range);
                    let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                    let got = match &mp.value {
                        sql::MetricValue::Staged(s) => s.logfmt.as_ref().map(|l| l.names.clone()),
                        _ => None,
                    };
                    let (want_names, want_reason) = if names.is_empty() {
                        (None, NO_LABEL_STAGED)
                    } else {
                        (
                            Some(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()),
                            LOGFMT_STAGED,
                        )
                    };
                    if mp.client.is_some() || got != want_names || mp.routing.reason != want_reason
                    {
                        wrong.push(format!(
                            "{query}: client {:?}, names {got:?}, reason {}",
                            mp.client.is_some(),
                            mp.routing.reason
                        ));
                    }
                }
                for template in STAYS {
                    cells += 1;
                    let query = template.replace("<op>", op).replace("<r>", range);
                    let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                    if mp.client.is_none() {
                        wrong.push(format!("{query}: lowered, today's route expected"));
                    }
                }
            }
        }
        assert_eq!(
            cells,
            RANGES.len() * (OPS.len() * (LOWERED.len() + STAYS.len()) + ABSENT.len())
        );
        assert!(
            wrong.is_empty(),
            "{} of {cells} cells:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    /// **T2 (issue #624, part 3a): the captures sent follow the parent
    /// `sum`.** Under `sum` only the labels the sum keeps, and the names a
    /// later stage reads, can reach the answer; any other parent, or none,
    /// reads every label. `n_extracted` in the kept set sends `n`, and the
    /// sent groups keep their capture-index order.
    #[test]
    fn the_capture_list_follows_the_parent_sum() {
        let spec = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: 60_000_000_000,
        };
        let ab = r#"| regexp "(?P<a>[a-z])(?P<b>[0-9])""#;
        let aa = r#"| regexp "(?P<a>[a-z])(?P<a_extracted>[0-9])""#;
        let sel = r#"{x="y"}"#;
        let cases: Vec<(String, Vec<(&str, usize)>)> = vec![
            (
                format!("sum by (a) (count_over_time({sel} {ab} [1m]))"),
                vec![("a", 1)],
            ),
            (
                format!(r#"sum by (a) (count_over_time({sel} {ab} | b != "" [1m]))"#),
                vec![("a", 1), ("b", 2)],
            ),
            (
                format!("count by (a) (count_over_time({sel} {ab} [1m]))"),
                vec![("a", 1), ("b", 2)],
            ),
            (
                format!("count_over_time({sel} {ab} [1m])"),
                vec![("a", 1), ("b", 2)],
            ),
            (
                format!("sum by (a_extracted) (count_over_time({sel} {ab} [1m]))"),
                vec![("a", 1)],
            ),
            (
                format!("sum by (a_extracted) (count_over_time({sel} {aa} [1m]))"),
                vec![("a", 1), ("a_extracted", 2)],
            ),
        ];
        for (query, want) in cases {
            let mp = metric_mp(&query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
            let groups = match &mp.value {
                sql::MetricValue::Staged(s) => s.regexp.as_ref().map(|r| r.groups.clone()),
                _ => None,
            };
            let want: Vec<(String, usize)> =
                want.into_iter().map(|(n, i)| (n.to_string(), i)).collect();
            assert_eq!(groups, Some(want), "{query}");
        }
    }

    #[test]
    fn a_clean_bucketed_chain_plans_no_client_aggregation() {
        const MIN: u64 = 60_000_000_000;
        let spec = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: MIN,
        };
        let lowers = |query: &str| {
            let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert!(
                mp.client.is_none(),
                "{query} must lower its aggregation into the statement"
            );
            assert_eq!(
                mp.routing.reason, "raw: bucketed range aggregation (issue #507)",
                "{query}"
            );
            assert!(!mp.rollup, "{query} must route RAW, never rollup");
            assert!(matches!(mp.routing.chosen, RouteChoice::Raw), "{query}");
            mp
        };
        let stays_client = |query: &str, why: &str| {
            let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert!(
                mp.client.is_some(),
                "{query} must stay client-aggregated: {why}"
            );
            assert_ne!(
                mp.routing.reason, "raw: bucketed range aggregation (issue #507)",
                "{query}"
            );
        };

        // The row every other row is a one-clause perturbation of, and its
        // three siblings among the four counting reducers.
        lowers(r#"count_over_time({a="b"}[1m])"#);
        lowers(r#"bytes_over_time({a="b"}[1m])"#);
        lowers(r#"rate({a="b"}[1m])"#);
        lowers(r#"bytes_rate({a="b"}[1m])"#);
        // A PUSHABLE line filter is already in the statement, so it does
        // not stop the aggregation from joining it.
        let filtered = lowers(r#"count_over_time({a="b"} |= "boom" [1m])"#);
        assert_eq!(
            filtered.extra_predicates.len(),
            1,
            "the line filter is pushed, not dropped"
        );
        // A vector aggregation is finished over the returned series and
        // does not block the leaf.
        // Its `sum` reads the rollup on this grid: `rollup::tests` (issue #614).

        // Issue #624: a range WIDER or SHORTER than the step lowers too, to
        // the sliding statement, which gives an entry every window that
        // holds it — several, or none.
        for query in [
            r#"count_over_time({a="b"}[2m])"#,
            r#"count_over_time({a="b"}[30s])"#,
        ] {
            let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert!(mp.client.is_none(), "{query} must lower");
            assert_eq!(
                mp.routing.reason, "raw: sliding range aggregation in the database (issue #624)",
                "{query}"
            );
            assert!(!mp.rollup, "{query} must route RAW, never rollup");
        }
        // A stage beyond a pushable line filter.
        stays_client(r#"count_over_time({a="b"} | json [1m])"#, "a parser");
        stays_client(
            r#"count_over_time({a="b"} | logfmt | lvl="x" [1m])"#,
            "a label filter",
        );
        stays_client(
            r#"count_over_time({a="b"} |= ip("10.0.0.0/8") [1m])"#,
            "a line filter that cannot be pushed",
        );
        // `| drop`, `| keep`, a label filter and `| decolorize` under a
        // counting reducer lower since issue #624 part 2, with their stages
        // run per group — `label_only_pipelines_lower_and_the_rest_stay`.
        // `decolorize` under a bytes reducer stays: the bytes are the
        // rewritten line's.
        stays_client(
            r#"bytes_over_time({a="b"} | decolorize [1m])"#,
            "bytes of a rewritten line",
        );
        // An `| unwrap` reducer is not counted: since issue #624, part 4 the
        // statement reduces it in its own form, not this one.
        for query in [
            r#"sum_over_time({a="b"} | unwrap v [1m])"#,
            r#"rate({a="b"} | unwrap v [1m])"#,
        ] {
            let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert!(
                matches!(mp.value, sql::MetricValue::Reduced(_)),
                "{query}: the reduced statement"
            );
            assert_ne!(
                mp.routing.reason, "raw: bucketed range aggregation (issue #507)",
                "{query}"
            );
        }

        // `grid_start - step` must be representable. At the bottom of the
        // axis it is not, and the widened scan start saturates with it.
        let low = QuerySpec::Range {
            start_ns: i64::MIN + 1,
            end_ns: i64::MIN + 1 + 600_000_000_000,
            step_ns: MIN,
        };
        let mp = metric_mp(r#"count_over_time({a="b"}[1m])"#, low).expect("plan");
        assert!(
            mp.client.is_some(),
            "an unrepresentable anchor keeps the client path"
        );

        // An instant query has no grid at all and is unaffected.
        let mp = metric_mp(
            r#"count_over_time({a="b"}[1m])"#,
            QuerySpec::Instant {
                at_ns: 600_000_000_000,
            },
        )
        .expect("plan");
        assert!(mp.step_ns.is_none());
        assert_eq!(mp.routing.reason, "raw: instant query");
    }

    const REDUCED: &str = "raw: unwrapped range aggregation in the database (issue #624)";

    /// **T1 (issue #624, part 4): the eleven `| unwrap` reducers lower over
    /// a pipeline with no parser, keyed as §2 decides, range and instant;
    /// the rest stay on today's route.**
    #[test]
    fn unwrap_reducers_lower_and_the_rest_stay() {
        let range = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: 60_000_000_000,
        };
        let instant = QuerySpec::Instant {
            at_ns: 1_200_000_000_000,
        };
        let keep =
            |names: &[&str]| sql::KeyMode::Keep(names.iter().map(|n| n.to_string()).collect());
        let drop =
            |names: &[&str]| sql::KeyMode::Drop(names.iter().map(|n| n.to_string()).collect());
        const CONVERSIONS: [(&str, sql::UnwrapConversion); 3] = [
            ("x", sql::UnwrapConversion::Number),
            ("duration(x)", sql::UnwrapConversion::Duration),
            ("bytes(x)", sql::UnwrapConversion::Bytes),
        ];
        let mut cases: Vec<(String, sql::KeyMode, RangeAggOp)> = Vec::new();
        for (op, reducer) in [
            ("avg_over_time", RangeAggOp::AvgOverTime),
            ("min_over_time", RangeAggOp::MinOverTime),
            ("max_over_time", RangeAggOp::MaxOverTime),
            ("stddev_over_time", RangeAggOp::StddevOverTime),
            ("stdvar_over_time", RangeAggOp::StdvarOverTime),
            ("quantile_over_time", RangeAggOp::QuantileOverTime),
            ("first_over_time", RangeAggOp::FirstOverTime),
            ("last_over_time", RangeAggOp::LastOverTime),
        ] {
            let param = if reducer == RangeAggOp::QuantileOverTime {
                "0.9, "
            } else {
                ""
            };
            for (conv, _) in CONVERSIONS {
                let inner =
                    format!(r#"{op}({param}{{a="b"}} |= "q" | unwrap {conv} | __error__="" [5m])"#);
                cases.push((format!("{inner} by (route)"), keep(&["route"]), reducer));
                cases.push((inner.clone(), drop(&["x"]), reducer));
                cases.push((
                    format!("{inner} without (trace_id)"),
                    drop(&["trace_id", "x"]),
                    reducer,
                ));
            }
        }
        for (op, reducer, injected) in [
            ("sum_over_time", RangeAggOp::SumOverTime, true),
            ("rate", RangeAggOp::Rate, true),
            ("rate_counter", RangeAggOp::RateCounter, false),
        ] {
            for (conv, _) in CONVERSIONS {
                let inner = format!(r#"{op}({{a="b"}} | unwrap {conv} | __error__="" [5m])"#);
                cases.push((inner.clone(), drop(&["x"]), reducer));
                cases.push((
                    format!("sum by (route) ({inner})"),
                    if injected {
                        keep(&["route"])
                    } else {
                        drop(&["x"])
                    },
                    reducer,
                ));
                cases.push((format!("max by (route) ({inner})"), drop(&["x"]), reducer));
            }
        }
        assert_eq!(cases.len(), 8 * 3 * 3 + 3 * 3 * 3);
        for (query, mode, reducer) in &cases {
            let conversion = CONVERSIONS
                .iter()
                .find(|(c, _)| query.contains(&format!("unwrap {c} |")))
                .map(|(_, k)| *k)
                .expect("a conversion");
            for spec in [range, instant] {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_none(), "{query} ({spec:?}): must lower");
                assert_eq!(mp.routing.reason, REDUCED, "{query} ({spec:?})");
                let sql::MetricValue::Reduced(reduced) = &mp.value else {
                    panic!(
                        "{query} ({spec:?}): expected a reduced plan, got {:?}",
                        mp.value
                    );
                };
                assert_eq!(&reduced.mode, mode, "{query} ({spec:?})");
                assert_eq!(reduced.reducer, *reducer, "{query}");
                assert_eq!(reduced.label, "x", "{query}");
                assert_eq!(reduced.conversion, conversion, "{query}");
                assert_eq!(
                    reduced.quantile,
                    (*reducer == RangeAggOp::QuantileOverTime).then_some(0.9),
                    "{query}"
                );
                match spec {
                    QuerySpec::Instant { at_ns } => {
                        assert!(reduced.instant, "{query}: an instant payload");
                        assert!(mp.answers_instant(), "{query}");
                        assert_eq!(mp.step_ns.map(|s| s.get()), Some(300_000_000_000));
                        assert_eq!((mp.grid_start_ns, mp.end_ns), (at_ns, at_ns), "{query}");
                    }
                    QuerySpec::Range { .. } => {
                        assert!(!reduced.instant, "{query}");
                        assert!(!mp.answers_instant(), "{query}");
                    }
                }
            }
        }

        // Today's route.
        for query in [
            r#"avg_over_time({a="b"} | json | unwrap x [5m])"#,
            r#"avg_over_time({a="b"} | drop a | unwrap x [5m])"#,
            r#"avg_over_time({a="b"} | unwrap x | x > 1 [5m])"#,
            r#"avg_over_time({a="b"} | x > 1 | unwrap x [5m])"#,
            r#"avg_over_time({a="b"} | unwrap x [5m]) by (x)"#,
            r#"avg_over_time({a="b"} | unwrap a_extracted [5m])"#,
            r#"absent_over_time({a="b"} | unwrap x [5m])"#,
        ] {
            for spec in [range, instant] {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_some(), "{query} ({spec:?}): today's route");
                assert!(
                    !matches!(mp.value, sql::MetricValue::Reduced(_)),
                    "{query} ({spec:?})"
                );
            }
        }
        // `quantile_over_time(NaN, …)`: the query text cannot spell a NaN
        // parameter (the parser wants a number), so the route is asked
        // directly.
        let pipeline = match parse(r#"{a="b"} | unwrap x"#).expect("parse") {
            Expr::Log(le) => le.pipeline,
            _ => panic!("a log query"),
        };
        assert!(
            reduced_unwrap_route(
                RangeAggOp::QuantileOverTime,
                &pipeline,
                None,
                Some(f64::NAN)
            )
            .is_none(),
            "a NaN quantile stays on today's route"
        );
        assert!(
            reduced_unwrap_route(RangeAggOp::QuantileOverTime, &pipeline, None, Some(0.5))
                .is_some(),
            "the control"
        );
        for spec in [range, instant] {
            let query = r#"variants(avg_over_time({a="b"} | unwrap x [5m])) of ({a="b"}[5m])"#;
            let Plan::MetricBinary(node) = plan_at(query, spec).expect("plan") else {
                panic!("{query}: a variants node");
            };
            let MetricNode::Variants { scan, .. } = &node else {
                panic!("{query}: a variants node");
            };
            assert!(scan.client.is_some(), "{query} ({spec:?}): today's route");
        }
    }

    /// **T1 (issue #624, part 4b): an `| unwrap` reducer after one parser
    /// lowers where the key holds the series.** The bare `| json` and
    /// `| logfmt` lower in keep mode only (D4); the targeted forms,
    /// `| regexp` and `| pattern` in either mode; two parsers, a stage that
    /// rewrites the line before the parser, and a `| json` expression that
    /// is not plain field segments stay on today's route.
    #[test]
    fn unwrap_after_a_parser_lowers_where_the_key_holds_the_series() {
        let range = QuerySpec::Range {
            start_ns: 600_000_000_000,
            end_ns: 1_200_000_000_000,
            step_ns: 60_000_000_000,
        };
        let instant = QuerySpec::Instant {
            at_ns: 1_200_000_000_000,
        };
        let strings =
            |names: &[&str]| -> Vec<String> { names.iter().map(|n| n.to_string()).collect() };
        let route_key = || {
            vec![sql::UnwrapKeyLabel {
                label: "route".to_string(),
                source: "route".to_string(),
            }]
        };
        // (stage, bare, the parser the plan carries)
        let parsers: [(&str, bool, sql::ReducedParser); 6] = [
            (
                "| json",
                true,
                sql::ReducedParser::Json {
                    form: sql::UnwrapForm::Bare,
                    keys: route_key(),
                    x_path: strings(&["latency"]),
                },
            ),
            (
                r#"| json latency="latency", route="route""#,
                false,
                sql::ReducedParser::Json {
                    form: sql::UnwrapForm::Targeted,
                    keys: route_key(),
                    x_path: strings(&["latency"]),
                },
            ),
            (
                "| logfmt",
                true,
                sql::ReducedParser::Logfmt {
                    names: strings(&["route"]),
                    x_source: "latency".to_string(),
                    x_destination: None,
                },
            ),
            (
                r#"| logfmt latency="latency", route="route""#,
                false,
                sql::ReducedParser::Logfmt {
                    names: strings(&["route"]),
                    x_source: "latency".to_string(),
                    x_destination: Some("latency".to_string()),
                },
            ),
            (
                r#"| regexp "route=(?P<route>\\S+) latency=(?P<latency>\\S+)""#,
                false,
                sql::ReducedParser::Capture {
                    parser: sql::CaptureParser::Regexp,
                    pattern: r"route=(?P<route>\S+) latency=(?P<latency>\S+)".to_string(),
                    groups: vec![("route".to_string(), 1)],
                    x_index: 2,
                },
            ),
            (
                r#"| pattern "<_> route=<route> latency=<latency>""#,
                false,
                sql::ReducedParser::Capture {
                    parser: sql::CaptureParser::Pattern,
                    pattern: "<_> route=<route> latency=<latency>".to_string(),
                    groups: vec![("route".to_string(), 1)],
                    x_index: 2,
                },
            ),
        ];
        // (query, keep mode)
        let shapes = |stage: &str| -> Vec<(String, bool)> {
            let mut out = Vec::new();
            for op in [
                "avg_over_time",
                "min_over_time",
                "max_over_time",
                "stddev_over_time",
                "stdvar_over_time",
                "quantile_over_time",
                "first_over_time",
                "last_over_time",
            ] {
                let param = if op == "quantile_over_time" {
                    "0.9, "
                } else {
                    ""
                };
                let inner = format!(r#"{op}({param}{{a="b"}} {stage} | unwrap latency [5m])"#);
                out.push((format!("{inner} by (route)"), true));
                out.push((inner.clone(), false));
                out.push((format!("{inner} without (request_id)"), false));
            }
            for (op, injected) in [
                ("sum_over_time", true),
                ("rate", true),
                ("rate_counter", false),
            ] {
                let inner = format!(r#"{op}({{a="b"}} {stage} | unwrap latency [5m])"#);
                out.push((inner.clone(), false));
                out.push((format!("sum by (route) ({inner})"), injected));
                out.push((format!("max by (route) ({inner})"), false));
            }
            out
        };
        let mut lowered = 0usize;
        for (stage, bare, parser) in &parsers {
            let cases = shapes(stage);
            assert_eq!(cases.len(), 8 * 3 + 3 * 3);
            for (query, keep) in &cases {
                let lowers = !bare || *keep;
                for spec in [range, instant] {
                    let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                    if !lowers {
                        assert!(
                            mp.client.is_some(),
                            "{query} ({spec:?}): a bare parser in drop mode is today's route"
                        );
                        assert!(
                            !matches!(mp.value, sql::MetricValue::Reduced(_)),
                            "{query} ({spec:?})"
                        );
                        continue;
                    }
                    assert!(mp.client.is_none(), "{query} ({spec:?}): must lower");
                    let sql::MetricValue::Reduced(reduced) = &mp.value else {
                        panic!(
                            "{query} ({spec:?}): expected a reduced plan, got {:?}",
                            mp.value
                        );
                    };
                    assert_eq!(reduced.parser.as_ref(), Some(parser), "{query} ({spec:?})");
                    assert_eq!(reduced.label, "latency", "{query}");
                    assert_eq!(
                        matches!(reduced.mode, sql::KeyMode::Keep(_)),
                        *keep,
                        "{query} ({spec:?}): {:?}",
                        reduced.mode
                    );
                    assert_eq!(reduced.instant, matches!(spec, QuerySpec::Instant { .. }));
                    lowered += 1;
                }
            }
        }
        // Four parsers in every shape, the two bare ones in the ten keep shapes.
        assert_eq!(lowered, 2 * (4 * 33 + 2 * 10));

        // Today's route.
        for query in [
            r#"avg_over_time({a="b"} | json | logfmt | unwrap latency [5m]) by (route)"#,
            r#"avg_over_time({a="b"} | logfmt | json | unwrap latency [5m]) by (route)"#,
            r#"avg_over_time({a="b"} | line_format "{{.a}}" | json | unwrap latency [5m]) by (route)"#,
            r#"avg_over_time({a="b"} | line_format "{{.a}}" | regexp "(?P<latency>\\S+)" | unwrap latency [5m]) by (route)"#,
            r#"max_over_time({a="b"} | json x="a[0]" | unwrap x [5m])"#,
            r#"max_over_time({a="b"} | json x="a[0]", route="route" | unwrap x [5m]) by (route)"#,
        ] {
            for spec in [range, instant] {
                let mp = metric_mp(query, spec).unwrap_or_else(|e| panic!("{query}: {e}"));
                assert!(mp.client.is_some(), "{query} ({spec:?}): today's route");
                assert!(
                    !matches!(mp.value, sql::MetricValue::Reduced(_)),
                    "{query} ({spec:?})"
                );
            }
        }
    }

    // Issue #624, part 7: a line filter that cannot exclude a line is not sent
    // to the database. T7.1 and T7.2 of its plan.
    mod true_filter_tests {
        use super::super::super::params::{Direction, PlanCtx, QueryParams, QuerySpec};
        use super::super::{Plan, plan};

        /// The patterns the classifier accepts (§A.2's *yes* rows).
        const YES: &[&str] = &[
            "",
            ".*",
            ".*|.*",
            ".*||||",
            ".*?",
            "|",
            ".*|",
            "|.*",
            "(?i)",
            "(?s)",
            "(?i).*",
            "(?-s).*",
            "(?s)(?-s).*",
            "(?:.*)",
            "(?:)",
            "(?i:.*)",
            "(?:(?:.*))",
            "(?:(?i))",
        ];

        /// The patterns it refuses (§A.2's *no* rows, `(?x)` aside).
        const NO: &[&str] = &[
            "(?s).*",
            "(?s:.*)",
            "(?s)(?:.*)",
            "(?s)|.*",
            "x{0}|x{0}",
            "a{0}",
            ".{0,}",
            "(?:.)*",
            "(.*)",
            "()",
            "(.*)|()",
            "(?:.*)*",
            ".*?|.*",
            "(?:.*)|.*",
            "(?:.*|.*)",
            ".+",
            "^",
            "^.*",
            ".*.*",
            "().*",
            "(?:).*",
            ".*(?:)",
            "(.)*",
            r"[^\n]*",
            ".{0,5}",
            "foo|",
            ".*|foo",
        ];

        fn ctx() -> PlanCtx<'static> {
            PlanCtx {
                tenant: Box::leak(Box::new(
                    pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
                )),
                db: "pulsus",
                streams_idx: "log_streams_idx",
                streams: "log_streams",
                samples: "log_samples",
                rollup_table: "log_metrics_5s",
                rollup_res_ns: 5_000_000_000,
                scan_budget_bytes: 1024,
                pipeline_scan_factor: 10,
            }
        }

        fn range() -> QueryParams {
            const SECOND_NS: i64 = 1_000_000_000;
            QueryParams {
                spec: QuerySpec::Range {
                    start_ns: 1_800_000 * SECOND_NS,
                    end_ns: 1_803_600 * SECOND_NS,
                    step_ns: 60_000_000_000,
                },
                limit: 100,
                direction: Direction::Backward,
            }
        }

        /// A pipeline as each stage's `Display`, joined by a space.
        fn shown(stages: &[pulsus_logql::Stage]) -> String {
            stages
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>()
                .join(" ")
        }

        /// The pipeline of `query` as parsed: what "unchanged" means.
        fn as_written(query: &str) -> String {
            match pulsus_logql::parse(query).expect("parse") {
                pulsus_logql::Expr::Log(le) => shown(&le.pipeline),
                other => panic!("a log query, not {other:?}"),
            }
        }

        /// `(line_filters, pipeline)` of a log query's plan, or its error.
        fn streams(query: &str) -> Result<(Vec<String>, String), String> {
            let expr = pulsus_logql::parse(query).map_err(|e| format!("parse: {e:?}"))?;
            match plan(&expr, &range(), &ctx()) {
                Ok(Plan::Streams(sp)) => Ok((
                    sp.line_filters
                        .iter()
                        .map(|f| f.as_sql().to_string())
                        .collect(),
                    shown(&sp.pipeline),
                )),
                Ok(_) => Err("not a streams plan".to_string()),
                Err(e) => Err(e.to_string()),
            }
        }

        /// What a row expects of `line_filters`.
        enum Want {
            Exactly(Vec<&'static str>),
            /// One fragment, `match(` once: the one regex alternative left.
            OneMatch,
            /// One fragment with two disjuncts.
            TwoDisjuncts,
            /// One `NOT ((…) OR (…))` fragment.
            NotTwo,
        }

        fn check(query: &str, want: &Want, pipeline: &str, failures: &mut Vec<String>) {
            let (filters, got_pipeline) = match streams(query) {
                Ok(v) => v,
                Err(e) => {
                    failures.push(format!("{query}: refused: {e}"));
                    return;
                }
            };
            let ok = match want {
                Want::Exactly(w) => filters.iter().map(String::as_str).eq(w.iter().copied()),
                Want::OneMatch => filters.len() == 1 && filters[0].matches("match(").count() == 1,
                Want::TwoDisjuncts => {
                    filters.len() == 1
                        && filters[0].starts_with("((")
                        && filters[0].matches(") OR (").count() == 1
                }
                Want::NotTwo => {
                    filters.len() == 1
                        && filters[0].starts_with("NOT ((")
                        && filters[0].matches(") OR (").count() == 1
                }
            };
            if !ok {
                failures.push(format!("{query}: line_filters {filters:?}"));
            }
            if got_pipeline != pipeline {
                failures.push(format!(
                    "{query}: pipeline `{got_pipeline}`, expected `{pipeline}`"
                ));
            }
        }

        /// T7.1: the planner removes a filter that keeps every line, prunes such
        /// an alternative from a positive `or` group, and renders a negative one
        /// `0`. Every row is checked before the test fails.
        #[test]
        fn a_line_filter_that_keeps_every_line_is_not_planned() {
            let mut failures = Vec::new();
            let sink = &mut failures;
            let query_of = |stages: &str| format!(r#"{{a="b"}} {stages}"#);
            let bt = |p: &str| format!("`{p}`");

            check(&query_of(r#"|= """#), &Want::Exactly(vec![]), "", sink);
            for pattern in YES {
                check(
                    &query_of(&format!("|~ {}", bt(pattern))),
                    &Want::Exactly(vec![]),
                    "",
                    sink,
                );
                for query in [
                    query_of(&format!(r#"|~ {} or "x""#, bt(pattern))),
                    query_of(&format!(r#"|~ "x" or {}"#, bt(pattern))),
                ] {
                    check(&query, &Want::OneMatch, r#"|~ "x""#, sink);
                }
                let negative = query_of(&format!(r#"!~ {} or "a""#, bt(pattern)));
                let unchanged = as_written(&negative);
                check(&negative, &Want::Exactly(vec!["0"]), &unchanged, sink);
            }
            check(
                &query_of(r#"!= """#),
                &Want::Exactly(vec!["0"]),
                r#"!= """#,
                sink,
            );
            check(
                &query_of(r#"!~ ".*|.*""#),
                &Want::Exactly(vec!["0"]),
                r#"!~ ".*|.*""#,
                sink,
            );
            for query in [query_of(r#"|= "" or "x""#), query_of(r#"|= "x" or """#)] {
                check(
                    &query,
                    &Want::Exactly(vec!["body LIKE '%x%'"]),
                    r#"|= "x""#,
                    sink,
                );
            }
            for query in [query_of(r#"|= "" or """#), query_of(r#"|~ ".*" or "|""#)] {
                check(&query, &Want::Exactly(vec![]), "", sink);
            }
            check(
                &query_of(r#"!= "" or "x""#),
                &Want::Exactly(vec!["0"]),
                r#"!= "" or "x""#,
                sink,
            );
            check(
                &query_of(r#"|= "" |= "x""#),
                &Want::Exactly(vec!["body LIKE '%x%'"]),
                r#"|= "x""#,
                sink,
            );
            check(
                &query_of(r#"| json |= """#),
                &Want::Exactly(vec![]),
                "| json",
                sink,
            );
            check(
                &query_of(r#"| line_format "{{.m}}" |= """#),
                &Want::Exactly(vec![]),
                r#"| line_format "{{.m}}""#,
                sink,
            );
            // Controls: every other pattern is evaluated as written.
            for pattern in NO {
                let query = query_of(&format!("|~ {}", bt(pattern)));
                let unchanged = as_written(&query);
                check(&query, &Want::OneMatch, &unchanged, sink);
                let query = query_of(&format!(r#"|~ {} or "x""#, bt(pattern)));
                let unchanged = as_written(&query);
                check(&query, &Want::TwoDisjuncts, &unchanged, sink);
            }
            let query = query_of(r#"!~ "(?s).*" or "a""#);
            let unchanged = as_written(&query);
            check(&query, &Want::NotTwo, &unchanged, sink);
            let query = query_of(r#"|= ".*""#);
            let unchanged = as_written(&query);
            check(
                &query,
                &Want::Exactly(vec!["body LIKE '%.*%'"]),
                &unchanged,
                sink,
            );
            let query = query_of(r#"|= ip("10.0.0.0/8") or """#);
            let unchanged = as_written(&query);
            check(&query, &Want::Exactly(vec![]), &unchanged, sink);
            // Guard: `(?x)` is refused before it is classified, as today.
            for query in [query_of(r#"|~ "(?x)""#), query_of(r#"|~ "(?x)" or "y""#)] {
                match streams(&query) {
                    Err(e) if e.contains("(?x)") => {}
                    other => failures.push(format!("{query}: must be refused, got {other:?}")),
                }
            }
            assert!(
                failures.is_empty(),
                "{} row(s) differ:\n{}",
                failures.len(),
                failures.join("\n")
            );
        }

        /// T7.2: a counting query over such a filter plans no predicate for it,
        /// range and instant; a negative one plans `0`.
        #[test]
        fn a_counting_query_plans_no_predicate_for_a_filter_that_keeps_every_line() {
            let instant = QueryParams {
                spec: QuerySpec::Instant {
                    at_ns: 1_803_600_000_000_000,
                },
                limit: 100,
                direction: Direction::Backward,
            };
            let mut failures = Vec::new();
            for (query, want) in [
                (r#"count_over_time({a="b"} |= "" [1m])"#, vec![]),
                (r#"count_over_time({a="b"} |~ ".*|.*" [1m])"#, vec![]),
                (r#"count_over_time({a="b"} != "" [1m])"#, vec!["0"]),
            ] {
                for (spec, params) in [("range", range()), ("instant", instant)] {
                    let expr = pulsus_logql::parse(query).expect("parse");
                    match plan(&expr, &params, &ctx()) {
                        Ok(Plan::Metric(mp)) => {
                            let got: Vec<&str> =
                                mp.extra_predicates.iter().map(|f| f.as_sql()).collect();
                            if got != want {
                                failures
                                    .push(format!("{query} ({spec}): {got:?}, expected {want:?}"));
                            }
                        }
                        Ok(_) => failures.push(format!("{query} ({spec}): not a metric plan")),
                        Err(e) => failures.push(format!("{query} ({spec}): {e}")),
                    }
                }
            }
            assert!(
                failures.is_empty(),
                "{} row(s) differ:\n{}",
                failures.len(),
                failures.join("\n")
            );
        }
    }

    /// Issue #839: what matches everything, and the example's one-statement
    /// shape.
    mod issue_839 {
        use super::*;

        fn range() -> QuerySpec {
            QuerySpec::Range {
                start_ns: 1_000_000_000_000,
                end_ns: 1_003_600_000_000,
                step_ns: 60_000_000_000,
            }
        }

        fn streams_stage1(query: &str) -> Result<String, ReadError> {
            match plan_at(query, range())? {
                Plan::Streams(sp) => Ok(sp.stage1_sql),
                other => panic!("{query}: expected a streams plan, got {other:?}"),
            }
        }

        /// T3: a selector `=~` matcher whose pattern matches every string
        /// gives no stage-1 branch.
        #[test]
        fn a_matcher_that_matches_every_string_gives_no_stage1_branch() {
            let with =
                streams_stage1(r#"{job=~".+", ns=~".*", p=~"(?s).*"} |= "x""#).expect("plan");
            let without = streams_stage1(r#"{job=~".+"} |= "x""#).expect("plan");
            assert_eq!(with, without);
        }

        /// G1: every other matcher keeps today's branches, byte for byte.
        /// The goldens were captured before issue #839 changed the planner.
        #[test]
        fn every_other_matcher_keeps_its_stage1_branches() {
            let rows: [(&str, &str); 7] = [
                (r#"{job="a", ns=~"(?-s).*"}"#, G1_DOT_NO_NEWLINE),
                (r#"{job="a", ns=~""}"#, G1_EMPTY),
                (r#"{job="a", ns=~"(?i)"}"#, G1_FLAG_ONLY),
                (r#"{job="a", ns=~".+"}"#, G1_PLUS),
                (r#"{job="a", ns!=""}"#, G1_NEQ_EMPTY),
                (r#"{job="a", ns!~""}"#, G1_NRE_EMPTY),
                (r#"{job="a", ns=~".*x"}"#, G1_STAR_X),
            ];
            let mut wrong = Vec::new();
            for (query, want) in rows {
                let got = streams_stage1(query).expect("plan");
                if got != want {
                    wrong.push(format!("{query}:\n{got}\n--- expected ---\n{want}"));
                }
            }
            assert!(
                matches!(
                    streams_stage1(r#"{ns=~".*", p=~".*"}"#),
                    Err(ReadError::EmptyMatcherSet)
                ),
                "a selector of only match-everything matchers is still refused"
            );
            assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
        }

        const G1_DOT_NO_NEWLINE: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns' AND NOT match(val, '^(?:(?-s).*)$|$.')))\nGROUP BY fingerprint\nHAVING uniqExactIf((key, val), (key = 'job' AND val = 'a')) = 1\n   AND countIf((key = 'ns' AND NOT match(val, '^(?:(?-s).*)$|$.'))) = 0";
        const G1_EMPTY: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns' AND NOT match(val, '^(?:)$')))\nGROUP BY fingerprint\nHAVING uniqExactIf((key, val), (key = 'job' AND val = 'a')) = 1\n   AND countIf((key = 'ns' AND NOT match(val, '^(?:)$'))) = 0";
        const G1_FLAG_ONLY: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns' AND NOT match(val, '^(?:(?i))$')))\nGROUP BY fingerprint\nHAVING uniqExactIf((key, val), (key = 'job' AND val = 'a')) = 1\n   AND countIf((key = 'ns' AND NOT match(val, '^(?:(?i))$'))) = 0";
        const G1_PLUS: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns' AND match(val, '^(?:.+)$')))\nGROUP BY fingerprint\nHAVING uniqExact(key, val) = 2";
        const G1_NEQ_EMPTY: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns') OR (key = 'ns' AND val = ''))\nGROUP BY fingerprint\nHAVING uniqExactIf((key, val), (key = 'job' AND val = 'a') OR (key = 'ns')) = 2\n   AND countIf((key = 'ns' AND val = '')) = 0";
        const G1_NRE_EMPTY: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns') OR (key = 'ns' AND match(val, '^(?:)$')))\nGROUP BY fingerprint\nHAVING uniqExactIf((key, val), (key = 'job' AND val = 'a') OR (key = 'ns')) = 2\n   AND countIf((key = 'ns' AND match(val, '^(?:)$'))) = 0";
        const G1_STAR_X: &str = "SELECT fingerprint\nFROM log_streams_idx\nWHERE org_id = '' AND month = '1970-01-01'\n  AND ((key = 'job' AND val = 'a') OR (key = 'ns' AND match(val, '^(?:.*x)$')))\nGROUP BY fingerprint\nHAVING uniqExact(key, val) = 2";

        /// T5: a label-filter stage that is one `=~` leaf the reference
        /// treats as matching everything is removed; every other stage is
        /// kept.
        #[test]
        fn a_label_filter_that_matches_everything_is_removed() {
            let base = r#"{a="b"} |= "x""#;
            let without = plan_at(base, range()).expect("plan");
            let removed = [
                r#"| l=~".*""#,
                r#"| l=~"""#,
                r#"| l=~"(?i)""#,
                r#"| l=~".*|.*""#,
                r#"| l=~"(?:.*)""#,
            ];
            let kept = [
                r#"| l=~"(?s).*""#,
                r#"| l=~".*|foo""#,
                r#"| l!~".*""#,
                r#"| l=~".+""#,
                r#"| l="v""#,
                r#"| l=~".*" or m="x""#,
                r#"| l=~".*", m="x""#,
            ];
            let mut wrong = Vec::new();
            for stage in removed {
                let query = format!("{base} {stage}");
                let got = plan_at(&query, range()).expect("plan");
                if got != without {
                    wrong.push(format!("{query}: the stage must be removed"));
                }
                // Anywhere in the pipeline.
                let query = format!(r#"{{a="b"}} {stage} |= "x""#);
                let got = plan_at(&query, range()).expect("plan");
                if got != without {
                    wrong.push(format!("{query}: the stage must be removed"));
                }
            }
            for stage in kept {
                let query = format!("{base} {stage}");
                let expr = parse(&query).expect("parse");
                let Expr::Log(le) = &expr else {
                    panic!("{query}: a log query");
                };
                let effective = effective_pipeline(&le.pipeline).expect("effective");
                if effective.as_ref() != le.pipeline.as_slice() {
                    wrong.push(format!("{query}: the stage must be kept"));
                }
            }
            assert!(wrong.is_empty(), "{wrong:#?}");
        }

        /// T6: the example plans in SQL mode, counting raw lines, with its
        /// two body conjuncts.
        #[test]
        fn the_example_plans_in_sql_mode_with_two_body_conjuncts() {
            let query = r#"sum(count_over_time({job=~".+", host=~".+", namespace=~".*", service_name=~".*", pod=~".*", container=~".*", unit=~".*", stream=~".*"} | detected_level=~".*" |~ "(?i)" !~ "(?i)^$" |~ "(?i)(error|fatal|panic|exception|fail)" [1h]))"#;
            let mp = metric_mp(
                query,
                QuerySpec::Instant {
                    at_ns: 1_003_600_000_000,
                },
            )
            .expect("plan");
            let got: Vec<&str> = mp.extra_predicates.iter().map(|f| f.as_sql()).collect();
            assert_eq!(
                (
                    mp.client.is_none(),
                    mp.metadata_lowering.is_none(),
                    &mp.value,
                    got,
                ),
                (
                    true,
                    true,
                    &sql::MetricValue::Shaped(sql::MetricShape::RawCount),
                    vec![
                        "NOT (match(identity(body), '(?i)^$'))",
                        "(multiSearchAny(lowerUTF8(body), ['error', 'fatal', 'panic', 'exception', 'fail']) AND match(identity(body), '(?i)(error|fatal|panic|exception|fail)'))",
                    ],
                )
            );
        }
    }
}
