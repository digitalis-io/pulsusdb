//! LogQL against the shared compile core (issue #492, wave 1).
//!
//! **Compiled and unwired.** [`super::plan`] does not call anything here,
//! so no LogQL statement moves: what this module buys is the second
//! language the core has to fit, made a compiler result rather than a
//! reading.
//!
//! **LogQL's chain link is not its AST stage enum.** `pulsus_logql::Stage`
//! has ten variants and carries **none** of the window, the range
//! aggregation, the vector aggregation, the ordering, the limit or the
//! response builder — while `Unwrap` **is** one of the ten, because the
//! parser represents `| unwrap …` as an ordered stage inside the
//! pipeline and always leaves `LogRange::unwrap` `None`. So `Unwrap`
//! reaches the chain through [`LqlLink::Pipe`], in its written position,
//! which is the whole reason the parser puts it there — and a separate
//! `Unwrap` link would be a second spelling of one construct.
//!
//! **What lowers here is exactly what lowers today.** The selector, and a
//! pushable line filter over a stored line. Every other link answers
//! [`Capability::No`] with the reason the design record's link table
//! states, which is what makes the three walk-agreement gates in
//! [`super::plan`]'s test module reproduce the shipped functions rather
//! than a larger lowerable set nobody has written the SQL for.

use pulsus_logql::{
    DropKeepElem, LabelFilterExpr, LabelFmt, ParserStage, RangeAggOp, Stage, VectorAggOp,
};

use crate::compile::fold::{
    BlockReason, Capability, Col, ColSet, Fidelity, Lang, Lower, LowerCx, Name, NeverReason, Pred,
    Provenance, Relation, Shape, SourceName, SqlExpr,
};
use crate::compile::plan::{HandoffCost, SourceRef};

// ---------------------------------------------------------------------
// The language's own types
// ---------------------------------------------------------------------

/// The three tables a LogQL read walks, in the order it walks them.
pub const LOG_STREAMS_IDX: SourceRef = SourceRef("log_streams_idx");
pub const LOG_STREAMS: SourceRef = SourceRef("log_streams");
pub const LOG_SAMPLES: SourceRef = SourceRef("log_samples");

/// The name a fingerprint handoff is keyed on.
pub const FINGERPRINT: &str = "fingerprint";

/// The stored line. `body`'s provenance is what makes a line filter after
/// a line-rewriting stage residual, and it is the whole of that rule.
pub const BODY: &str = "body";

/// One structured-metadata key, and the expression that reads it.
///
/// `log_samples.structured_metadata` is a `String` holding flat JSON
/// (`schema/schema.sql`, `log_samples`), so a
/// key inside it is a name that is not a column and resolves to an
/// extraction over one — the same shape the shipped metrics read path
/// already renders for `labels`
/// (`crates/pulsus-read/src/metrics/series_where.rs:393`).
///
/// **Why the seed carries one at all.** Without a resolvable
/// structured-metadata name, [`LabelFilterLower::capability`] refuses
/// every label filter at its name-resolution guard and never reaches the
/// rule under it, so a change to that rule is invisible to every gate —
/// a fixture that cannot fail on the input it is given (issue #492, code
/// review round 19). With this column present, `| level="error"` resolves
/// and the answer comes from the rule.
///
/// **It moves no SQL.** No label filter lowers in wave 1, so the
/// expression is never emitted; the walk-agreement gates measure that.
pub const LEVEL: &str = "level";
pub const LEVEL_EXPR: &str = "JSONExtractString(structured_metadata, 'level')";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LqlSource(pub SourceRef);

impl SourceName for LqlSource {
    fn source_ref(&self) -> SourceRef {
        self.0
    }

    fn named(s: SourceRef) -> Self {
        LqlSource(s)
    }
}

/// LogQL's row kinds. Not a shared enum: one enum over both languages
/// would be a union with per-language invalid states. The accumulated
/// shape pairs one of these with the pipeline-error state, so both it
/// and [`LqlShape`] are declared under "the pipeline-error state" below.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LqlKind {
    Lines,
    Samples,
    Series,
}

/// What crosses between two LogQL parts: the resolved fingerprint list,
/// bounded by `DEFAULT_NARROW_ABOVE_STREAMS`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LqlHandoff(pub Vec<u64>);

/// LogQL's chain link.
///
/// `param` is `Option<String>` and not `Option<f64>` because the AST
/// keeps the `quantile_over_time` and `topk` parameters as **raw text** so
/// it can derive `Eq`/`Hash`; parsing to `f64` is the planner's job, and
/// doing it in the link would move a parse error out of the one place
/// that reports it (`parse_vector_agg_params`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LqlLink {
    /// The stream selector, lowered by the predicate lattice rather than
    /// by the stage fold.
    Source,
    Pipe(Stage),
    Window {
        range_ns: i64,
        step_ns: i64,
        offset_ns: i64,
        grid_start_ns: i64,
    },
    RangeAgg {
        op: RangeAggOp,
        grouping: Option<pulsus_logql::Grouping>,
        param: Option<String>,
    },
    VectorAgg {
        op: VectorAggOp,
        grouping: Option<pulsus_logql::Grouping>,
        param: Option<String>,
    },
    LabelReplace {
        dst: String,
        replacement: String,
        src: String,
        regex: String,
    },
    Order,
    Limit(u32),
    Emit,
}

/// The marker the core is generic over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lql;

// ---------------------------------------------------------------------
// The dispatchers
// ---------------------------------------------------------------------

macro_rules! dispatchers {
    ($($name:ident),+ $(,)?) => {
        $(
            #[derive(Debug)]
            pub struct $name;
        )+
    };
}

dispatchers!(
    SourceLower,
    LineFilterLower,
    ParserLower,
    LabelFilterLower,
    LineFormatLower,
    LabelFormatLower,
    UnwrapLower,
    UnpackLower,
    DecolorizeLower,
    DropLower,
    KeepLower,
    WindowLower,
    RangeAggLower,
    VectorAggLower,
    LabelReplaceLower,
    OrderLower,
    LimitLower,
    EmitLower,
);

static SOURCE: SourceLower = SourceLower;
static LINE_FILTER: LineFilterLower = LineFilterLower;
static PARSER: ParserLower = ParserLower;
static LABEL_FILTER: LabelFilterLower = LabelFilterLower;
static LINE_FORMAT: LineFormatLower = LineFormatLower;
static LABEL_FORMAT: LabelFormatLower = LabelFormatLower;
static UNWRAP: UnwrapLower = UnwrapLower;
static UNPACK: UnpackLower = UnpackLower;
static DECOLORIZE: DecolorizeLower = DecolorizeLower;
static DROP: DropLower = DropLower;
static KEEP: KeepLower = KeepLower;
static WINDOW: WindowLower = WindowLower;
static RANGE_AGG: RangeAggLower = RangeAggLower;
static VECTOR_AGG: VectorAggLower = VectorAggLower;
static LABEL_REPLACE: LabelReplaceLower = LabelReplaceLower;
static ORDER: OrderLower = OrderLower;
static LIMIT: LimitLower = LimitLower;
static EMIT: EmitLower = EmitLower;

impl Lang for Lql {
    type Stage = LqlLink;
    type Source = LqlSource;
    type ColExpr = String;
    type Shape = LqlShape;
    type Handoff = LqlHandoff;
    type Err = super::ReadError;

    /// The ONE exhaustive match over the chain-link type. **No `_` arm**:
    /// adding an `LqlLink` variant, or a `Stage` variant, fails to
    /// compile here.
    fn lower_of(stage: &LqlLink) -> &'static dyn Lower<Lql> {
        match stage {
            LqlLink::Source => &SOURCE,
            LqlLink::Pipe(s) => match s {
                Stage::LineFilter(_) => &LINE_FILTER,
                // The four parser forms share one dispatcher because the
                // design record states one rule for all four; each still
                // has its own row in the residual-effect gate.
                Stage::Parser(ParserStage::Json { .. })
                | Stage::Parser(ParserStage::Logfmt { .. })
                | Stage::Parser(ParserStage::Regexp(_))
                | Stage::Parser(ParserStage::Pattern(_)) => &PARSER,
                Stage::LabelFilter(_) => &LABEL_FILTER,
                Stage::LineFormat(_) => &LINE_FORMAT,
                Stage::LabelFormat(_) => &LABEL_FORMAT,
                Stage::Unwrap(_) => &UNWRAP,
                Stage::Unpack => &UNPACK,
                Stage::Decolorize => &DECOLORIZE,
                Stage::Drop(_) => &DROP,
                Stage::Keep(_) => &KEEP,
            },
            LqlLink::Window { .. } => &WINDOW,
            LqlLink::RangeAgg { .. } => &RANGE_AGG,
            LqlLink::VectorAgg { .. } => &VECTOR_AGG,
            LqlLink::LabelReplace { .. } => &LABEL_REPLACE,
            LqlLink::Order => &ORDER,
            LqlLink::Limit(_) => &LIMIT,
            LqlLink::Emit => &EMIT,
        }
    }

    /// **No LogQL link hands off to another source in wave 1**, and that
    /// is read off the design record's own link table rather than
    /// decided here: every LogQL row's continuation column says *none*,
    /// including `Emit`'s — *"the response is built from rows the last
    /// SQL part already returned"* — and the only continuation the table
    /// gives a LogQL link is the `Limit` row's inexact-limit page loop,
    /// which is not a source handoff.
    ///
    /// The design's prose separately names LogQL's three-statement
    /// structure (`log_streams_idx` → `log_streams` / `log_samples`,
    /// three statements and two cuts) as a shipped instance of the
    /// source-handoff cut. **It does not say which links carry those two
    /// cuts**, and inventing an assignment here would put a claim in the
    /// code that no row of the table supports. Flagged rather than
    /// guessed; the TraceQL side, whose `Emit` row states its
    /// continuation explicitly, is implemented.
    fn source_of(_stage: &LqlLink, rel: &Relation<Lql>) -> SourceRef {
        rel.source_ref()
    }

    /// A fingerprint renders inside an `IN (…)` list as `'<up to 39
    /// digits>'` plus `", "`, at most 43 bytes, and the list is four AST
    /// elements whatever its length: a list of literals folds into one node
    /// (issue #399). The 32-byte constant is the `fingerprint IN ()` frame.
    fn handoff_cost(n: u64) -> HandoffCost {
        HandoffCost {
            text_bytes: 32 + n * 43,
            ast_elements: 4,
        }
    }
}

// ---------------------------------------------------------------------
// Per-link rules
// ---------------------------------------------------------------------

/// The line's provenance, or `Stored` when the set has not recorded one.
fn body_provenance(rel: &Relation<Lql>) -> Provenance {
    rel.cols
        .provenance(&Name::from(BODY))
        .cloned()
        .unwrap_or(Provenance::Stored)
}

/// Marks the line as rewritten by a stage whose SQL form has not been
/// written, so a later link that reads the line finds nothing to lower
/// against.
///
/// **This is the one place wave 1 departs from the design record's §7.1
/// rows for `Decolorize`/`Unpack`**, which state `Computed(expr)`. The
/// expression does not exist yet: nothing renders the SGR strip or the
/// `_entry` unwrap into SQL, and a `Computed(expr)` with no expression
/// would make a following line filter lower against something that is
/// never emitted — which moves the measured zero the three walk-agreement
/// gates assert. When the wave that writes those expressions lands, this
/// becomes `Computed(expr)` and the zero moves deliberately.
fn mark_line_rewritten(mut rel: Relation<Lql>) -> Relation<Lql> {
    rel.cols
        .set_provenance(&Name::from(BODY), Provenance::EvaluatorOnly);
    rel
}

impl Lower<Lql> for SourceLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::Yes
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// The seed is always applied, so there is no residual case.
    fn residual_effect(&self, _s: &LqlLink, rel: Relation<Lql>) -> Relation<Lql> {
        rel
    }
    fn fidelity(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        Fidelity::Equivalent
    }
}

impl Lower<Lql> for LineFilterLower {
    /// Two conditions, and both are the shipped rule rather than a new
    /// one: the line must resolve to a SQL expression, and the filter
    /// must be one [`super::plan::is_pushable_line_filter`] accepts — an
    /// `ip()` alternative renders no predicate the body index could prune
    /// with.
    fn capability(&self, s: &LqlLink, rel: &Relation<Lql>) -> Capability {
        let LqlLink::Pipe(Stage::LineFilter(lf)) = s else {
            return Capability::No(BlockReason::NotYetLowered);
        };
        if body_provenance(rel).resolve(&Name::from(BODY)).is_none() {
            return Capability::No(BlockReason::BodyNotStored);
        }
        if !super::plan::is_pushable_line_filter(lf) {
            return Capability::No(BlockReason::NotPushable);
        }
        Capability::Yes
    }
    fn apply(
        &self,
        s: &LqlLink,
        mut rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        let LqlLink::Pipe(Stage::LineFilter(lf)) = s else {
            return Ok(rel);
        };
        let fragment = super::predicate::line_filter(lf)?;
        rel.predicate = rel
            .predicate
            .clone()
            .and(Pred::leaf(fragment.as_sql(), rel.source_ref()));
        Ok(rel)
    }
    /// It removes lines in the evaluator, so the SQL result is a
    /// superset.
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.exact = false;
        rel
    }
    /// A pushed line filter is a substring or regex search over the same
    /// line the evaluator reads, with no guard term.
    fn fidelity(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        Fidelity::Equivalent
    }
}

impl Lower<Lql> for ParserLower {
    fn capability(&self, _s: &LqlLink, rel: &Relation<Lql>) -> Capability {
        if body_provenance(rel).resolve(&Name::from(BODY)).is_none() {
            return Capability::No(BlockReason::BodyNotStored);
        }
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// `cols` is still widened, but with an EVALUATOR-ONLY open source:
    /// a following label filter goes residual instead of lowering against
    /// a name SQL cannot see. It does **not** clear `exact` — a parse
    /// failure keeps the line with an `__error__` label, so a parser
    /// removes no line.
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        // The four forms share this dispatcher and DIFFER here: only the
        // JSON and logfmt arms write the error slot
        // (`pipeline.rs:5005`, `:5064`, `:6701`, reached from the arms at
        // `:1743` and `:1752`). A non-matching `| regexp` or `| pattern`
        // extracts nothing and raises nothing — measured, the reference
        // answers `200` with an unlabelled group for both.
        let (id, raises) = match s {
            LqlLink::Pipe(Stage::Parser(ParserStage::Json { .. })) => ("parser:json", true),
            LqlLink::Pipe(Stage::Parser(ParserStage::Logfmt { .. })) => ("parser:logfmt", true),
            LqlLink::Pipe(Stage::Parser(ParserStage::Regexp(_))) => ("parser:regexp", false),
            LqlLink::Pipe(Stage::Parser(ParserStage::Pattern(_))) => ("parser:pattern", false),
            _ => ("parser", false),
        };
        rel.cols = rel.cols.widen(std::sync::Arc::new(EvaluatorOnlyLabels(
            crate::compile::fold::OpenSourceId(id),
        )));
        if raises {
            mark_error_raisable(rel)
        } else {
            rel
        }
    }
}

/// An open column source that resolves nothing: the names a residual
/// parser produced exist, and SQL cannot see any of them.
#[derive(Debug)]
pub struct EvaluatorOnlyLabels(pub crate::compile::fold::OpenSourceId);

impl crate::compile::fold::OpenSource for EvaluatorOnlyLabels {
    fn resolve(&self, _name: &Name) -> Option<SqlExpr> {
        None
    }
    fn id(&self) -> crate::compile::fold::OpenSourceId {
        self.0
    }
}

impl Lower<Lql> for LabelFilterLower {
    /// Every referenced name must resolve in `cols`, and — since issue
    /// #544 — a filter whose every leaf is an equality or inequality over
    /// a **structured-metadata** name lowers.
    ///
    /// # What makes the metadata class lowerable and every other one not
    ///
    /// Three conditions, and each is the model's half of a shipped rule
    /// ([`super::plan::compile_metadata_label_filters`] is the other
    /// half; the two walk-agreement gates in [`super::plan`]'s test module
    /// assert they agree over all 3,375 chains of the atom corpus):
    ///
    /// * **the column set is CLOSED.** A parser or `| unpack` widens it
    ///   with an evaluator-only open source, and a name that could have
    ///   come from one is no longer provably the metadata key;
    /// * **every leaf's name resolves to the metadata extraction for that
    ///   name**, which is what `| label_format`, `| drop` and `| keep`
    ///   take away — each rewrites or removes the very column the name
    ///   would resolve through;
    /// * **every leaf is served** by the metadata cell
    ///   ([`super::predicate::metadata_leaf_is_servable`]): an equality or
    ///   inequality, a renderable name, not a reserved error name. The two
    ///   regular-expression operators, a numeric comparison and an `ip()`
    ///   form are refused there, each for a reason that cell states.
    ///
    /// **All leaves or none.** Dropping one arm of an `or` narrows the
    /// predicate, which drops rows the evaluator keeps; dropping one arm
    /// of an `and` widens it, which forfeits the request `LIMIT`.
    fn capability(&self, s: &LqlLink, rel: &Relation<Lql>) -> Capability {
        if let LqlLink::Pipe(Stage::LabelFilter(expr)) = s {
            let mut resolvable = true;
            pulsus_logql::for_each_label_filter(expr, |node: &LabelFilterExpr| {
                let name = match node {
                    LabelFilterExpr::Match(m) => Some(m.name.as_str()),
                    LabelFilterExpr::Compare { name, .. } | LabelFilterExpr::Ip { name, .. } => {
                        Some(name.as_str())
                    }
                    LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => None,
                };
                if let Some(name) = name
                    && rel.cols.resolve(&Name::from(name)).is_none()
                {
                    resolvable = false;
                }
            });
            if !resolvable {
                return Capability::No(BlockReason::NameNotResolvable);
            }
            if metadata_filter_lowers_here(expr, rel) {
                return Capability::Yes;
            }
        }
        Capability::No(BlockReason::NotYetLowered)
    }
    /// Conjoins the filter's tree over the expressions the relation
    /// resolves each name through.
    ///
    /// **The text is the model's, not the statement's.** The shipped
    /// renderer ([`super::predicate::metadata_string_filter`]) partitions
    /// the SELECTED fingerprints by which name-resolution rule the name
    /// takes on each stream, which needs the stream label sets stage 2
    /// resolves and this method cannot see. Where no selected stream
    /// carries the name — the ordinary case, and every query in the
    /// design record's corpus — that renderer collapses to exactly the
    /// text below.
    fn apply(
        &self,
        s: &LqlLink,
        mut rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        let LqlLink::Pipe(Stage::LabelFilter(expr)) = s else {
            return Ok(rel);
        };
        let Some(sql) = metadata_filter_sql(expr, &rel) else {
            return Ok(rel);
        };
        let source = rel.source_ref();
        rel.predicate = rel.predicate.clone().and(Pred::leaf(sql, source));
        Ok(rel)
    }
    /// It drops lines in the evaluator, and a NUMERIC comparison in it can
    /// raise a pipeline error on a value that does not convert.
    ///
    /// **Issue #624, part 2: a filter over names constant per group keeps
    /// `exact`.** With the column set closed — no parser or `| unpack` has
    /// opened it — every name the filter reads is a stream label or a
    /// structured-metadata key, unless a stage computed it in the evaluator.
    /// Such a name has one value across every line of a `(fingerprint,
    /// structured_metadata)` group, so the filter keeps or drops whole
    /// groups, and applying it after the statement's `GROUP BY` drops the
    /// same lines as applying it before.
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        let constant_per_group = match s {
            LqlLink::Pipe(Stage::LabelFilter(expr)) => filter_reads_group_constants(expr, &rel),
            _ => false,
        };
        if !constant_per_group {
            rel.exact = false;
        }
        if let LqlLink::Pipe(Stage::LabelFilter(expr)) = s
            && holds_a_numeric_comparison(expr)
        {
            return mark_error_raisable(rel);
        }
        rel
    }
    /// **`Equivalent`, and that is the whole point of issue #544.** The
    /// three arms of [`super::predicate::metadata_string_filter`]
    /// reproduce the merge's own name resolution exactly, and our decoder
    /// and the database read the same value out of every byte string a
    /// field source can write, so the statement's rows are the evaluator's
    /// rows — not a superset. `exact` therefore survives the link, the
    /// `Limit` link lowers, and the request `LIMIT` enters the statement.
    ///
    /// A `Wider` answer here would be silent: the fragment would still be
    /// emitted, the answer would still be right, and the page loop would
    /// still run. That is why
    /// `the_first_residual_pipe_link_agrees_with_metric_pipeline_construct`
    /// and `exact_after_the_fold_agrees_with_has_unpushed_dropping_stage`
    /// are two gates and not one: the first sees `capability`, the second
    /// sees this.
    fn fidelity(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        Fidelity::Equivalent
    }
}

/// The structured-metadata class the fold lowers (issue #544). See
/// [`LabelFilterLower::capability`] for what each condition is the model's
/// half of.
/// Whether every name `expr` reads is constant across a `(fingerprint,
/// structured_metadata)` group (issue #624, part 2): the column set is
/// closed, and no name is a column only the evaluator computes.
fn filter_reads_group_constants(expr: &LabelFilterExpr, rel: &Relation<Lql>) -> bool {
    if !matches!(rel.cols, ColSet::Closed(_)) {
        return false;
    }
    let mut constant = true;
    pulsus_logql::for_each_label_filter(expr, |node: &LabelFilterExpr| {
        let name = match node {
            LabelFilterExpr::Match(m) => m.name.as_str(),
            LabelFilterExpr::Compare { name, .. } | LabelFilterExpr::Ip { name, .. } => {
                name.as_str()
            }
            LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => return,
        };
        let evaluator_only =
            rel.cols.known().iter().any(|c| {
                c.name.as_str() == name && matches!(c.provenance, Provenance::EvaluatorOnly)
            });
        if evaluator_only || name == BODY || name == TIMESTAMP_NS {
            constant = false;
        }
    });
    constant
}

fn metadata_filter_lowers_here(expr: &LabelFilterExpr, rel: &Relation<Lql>) -> bool {
    if !matches!(rel.cols, ColSet::Closed(_)) {
        return false;
    }
    let mut leaves = 0usize;
    let mut ok = true;
    pulsus_logql::for_each_label_filter(expr, |node: &LabelFilterExpr| match node {
        LabelFilterExpr::Match(m) => {
            leaves += 1;
            if super::predicate::metadata_leaf_is_servable(&m.name, m.op).is_err() {
                ok = false;
                return;
            }
            let want = metadata_expr(&m.name);
            if rel.cols.resolve(&Name::from(m.name.as_str())).map(|e| e.0) != Some(want) {
                ok = false;
            }
        }
        // A numeric comparison is a comparison OR a conversion failure
        // that also sets the error label, and an `ip()` form is an
        // address match. Neither has an `Equivalent` predicate.
        LabelFilterExpr::Compare { .. } | LabelFilterExpr::Ip { .. } => ok = false,
        LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => {}
    });
    ok && leaves > 0
}

/// The expression one structured-metadata name resolves to — the one
/// spelling, which [`LEVEL_EXPR`] is an instance of.
fn metadata_expr(name: &str) -> String {
    format!(
        "JSONExtractString({STRUCTURED_METADATA}, {})",
        super::escape::ch_string(name)
    )
}

/// The filter tree as one boolean expression over the resolved names.
///
/// **Iterative** (issue #272): a flat `a or b or c …` chain parses into a
/// LEFT-DEEP tree of unbounded depth, so the fold walks a post-order node
/// list with an explicit operand stack rather than recursing.
fn metadata_filter_sql(expr: &LabelFilterExpr, rel: &Relation<Lql>) -> Option<String> {
    let mut nodes: Vec<&LabelFilterExpr> = Vec::new();
    if matches!(expr, LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _)) {
        pulsus_logql::walk::postorder_into::<pulsus_logql::LabelFilterScc>(expr, &mut nodes);
    } else {
        nodes.push(expr);
    }
    let mut stack: Vec<String> = Vec::with_capacity(nodes.len());
    for n in nodes {
        match n {
            LabelFilterExpr::Match(m) => {
                let cmp = match m.op {
                    pulsus_logql::MatchOp::Eq => "=",
                    pulsus_logql::MatchOp::Neq => "!=",
                    pulsus_logql::MatchOp::Re | pulsus_logql::MatchOp::Nre => return None,
                };
                let lhs = rel.cols.resolve(&Name::from(m.name.as_str()))?;
                stack.push(format!(
                    "{} {cmp} {}",
                    lhs.as_str(),
                    super::escape::ch_string(&m.value)
                ));
            }
            LabelFilterExpr::Compare { .. } | LabelFilterExpr::Ip { .. } => return None,
            LabelFilterExpr::And(_, _) | LabelFilterExpr::Or(_, _) => {
                let rhs = stack.pop()?;
                let lhs = stack.pop()?;
                let joiner = if matches!(n, LabelFilterExpr::And(_, _)) {
                    "AND"
                } else {
                    "OR"
                };
                stack.push(format!("({lhs} {joiner} {rhs})"));
            }
        }
    }
    match stack.len() {
        1 => stack.pop(),
        _ => None,
    }
}

impl Lower<Lql> for LineFormatLower {
    /// A Go text/template has no SQL form here. `No`, not `Never`.
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// Sets the line's provenance with NO resolvable expression, so every
    /// later link needing the line goes residual. It does **not** clear
    /// `exact` — it removes no line — and it CAN raise: a template that
    /// fails while rendering writes the error slot (`pipeline.rs:2231`,
    /// inside the arm at `:1897`).
    fn residual_effect(&self, _s: &LqlLink, rel: Relation<Lql>) -> Relation<Lql> {
        mark_error_raisable(mark_line_rewritten(rel))
    }
}

impl Lower<Lql> for LabelFormatLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// `cols` rewritten with evaluator-only provenance for each rewritten
    /// name; `exact` untouched. It CAN raise, for the same reason
    /// `line_format` can (`pipeline.rs:2444`, inside the arm at `:2236`).
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        if let LqlLink::Pipe(Stage::LabelFormat(fmts)) = s {
            for f in fmts {
                rel.cols.set_provenance(
                    &Name::new(label_fmt_dst(f).to_string()),
                    Provenance::EvaluatorOnly,
                );
            }
        }
        mark_error_raisable(rel)
    }
}

/// The destination label one `| label_format` element writes.
///
/// `pub(in crate::logql)` and borrowing since issue #544: the shipped
/// walk in [`super::plan`] asks the same question, and two spellings of
/// one rule are free to drift.
pub(in crate::logql) fn label_fmt_dst(f: &LabelFmt) -> &str {
    match f {
        LabelFmt::Rename { dst, .. } | LabelFmt::Template { dst, .. } => dst.as_str(),
    }
}

impl Lower<Lql> for UnwrapLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// **Shape unchanged** — stated as preservation like every other row,
    /// because a state rule that is only true by grace of a parser
    /// restriction (the parser refuses a second `unwrap`) breaks silently
    /// when the restriction moves. The sample source becomes
    /// evaluator-owned, which is what makes a following range
    /// aggregation, whose input shape is `Samples`, refuse.
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        if let LqlLink::Pipe(Stage::Unwrap(u)) = s {
            rel.cols
                .set_provenance(&Name::new(u.label.clone()), Provenance::EvaluatorOnly);
        }
        // A sample conversion can fail the same way a numeric label filter
        // can (`pipeline.rs:2488`, inside the arm at `:2452`).
        mark_error_raisable(rel)
    }
}

impl Lower<Lql> for UnpackLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// Rewrites the line, and the promoted labels arrive as an open
    /// source the evaluator owns.
    ///
    /// **It raises**, which two earlier derivations of this table missed:
    /// its two error writes sit inside `run_unpack`
    /// (`pipeline.rs:6431`, `:6439`), which is a helper reached from the
    /// `Unpack` arm at `:2263`, so walking backwards to the nearest
    /// preceding `CompiledStage::` line attributes them to a different
    /// stage entirely. Measured on both engines: `| unpack` over a
    /// malformed line answers `400`.
    fn residual_effect(&self, _s: &LqlLink, rel: Relation<Lql>) -> Relation<Lql> {
        let mut rel = mark_line_rewritten(rel);
        rel.cols = rel.cols.widen(std::sync::Arc::new(EvaluatorOnlyLabels(
            crate::compile::fold::OpenSourceId("unpack:labels"),
        )));
        mark_error_raisable(rel)
    }
}

impl Lower<Lql> for DecolorizeLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    fn residual_effect(&self, _s: &LqlLink, rel: Relation<Lql>) -> Relation<Lql> {
        mark_line_rewritten(rel)
    }
}

impl Lower<Lql> for DropLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// `cols` rewritten with the named labels REMOVED, so a later filter
    /// on a dropped name refuses; `exact` untouched.
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        if let LqlLink::Pipe(Stage::Drop(elems)) = s {
            rel.cols = rel.cols.without(&elem_names(elems));
        }
        rel
    }
}

impl Lower<Lql> for KeepLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// As `Drop`, COMPLEMENTED. The two share the payload type
    /// `Vec<DropKeepElem>`, which is why the dispatcher takes the stage:
    /// the payload alone cannot say which link it belongs to.
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        if let LqlLink::Pipe(Stage::Keep(elems)) = s {
            rel.cols = rel.cols.only(&elem_names(elems));
        }
        rel
    }
}

fn elem_names(elems: &[DropKeepElem]) -> Vec<Name> {
    elems.iter().map(|e| Name::new(e.label.clone())).collect()
}

/// The column a lowered window groups by — the alias the bucketed
/// statement gives its grid-point expression. The expression itself is
/// rendered by [`super::predicate::bucket_expr`] and never here: it needs
/// the request's time bounds, which [`Lower::capability`] does not
/// receive, and the statement's own `GROUP BY` names the alias rather than
/// the expression.
pub const BUCKET_NS: &str = "bucket_ns";

/// The metadata column, which a lowered aggregation carries in its
/// grouping unconditionally: it is part of the output series identity even
/// when no error is involved.
pub const STRUCTURED_METADATA: &str = "structured_metadata";

impl Lower<Lql> for WindowLower {
    /// **The chain-decidable half of a two-part decision, and the other
    /// half is not expressible here.**
    ///
    /// Whether a window can be bucketed depends on two things. One is a
    /// property of the chain — the grid's step and the selector's range —
    /// and this answers it. The other is whether the grid's arithmetic is
    /// representable over the newest row the statement admits, which
    /// depends on the request's time bounds. **This method cannot see
    /// them**, and there is no other channel: `capability` is the fold's
    /// only producer of `Capability::No`, which is its only way to say
    /// *fall back*; `apply` does receive the bounds, but `lower_chain`
    /// propagates its error with `?`, so an error there fails the query
    /// rather than falling back; and widening this signature is a change
    /// to the shared core.
    ///
    /// So the decision is a PARTITION, not a duplication: this asserts the
    /// necessary condition, [`super::predicate::bucket_expr`] and
    /// [`super::predicate::sliding_cover`] assert the sufficient one, neither
    /// side can express the other's input, and their
    /// conjunction is taken by the planner. A partition has no shared
    /// content to drift; its one failure mode is the join dropping a half,
    /// which is what the planner's own exhaustive match is for.
    ///
    /// **Any positive range and step** (issue #624). When the range equals
    /// the step, #507's statement gives a row the one grid point whose window
    /// `(g - step, g]` holds it. At any other range the sliding statement
    /// (`super::sql::metric_range_sliding`) gives a row every grid point
    /// whose window `(g - range, g]` holds it — several when the range is
    /// wider than the step, none when the row falls between two shorter
    /// windows — so neither a wider nor a shorter range needs refusing.
    /// `super::predicate::sliding_cover` holds the argument.
    fn capability(&self, s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        let LqlLink::Window {
            range_ns,
            step_ns,
            grid_start_ns,
            ..
        } = s
        else {
            return Capability::No(BlockReason::NotYetLowered);
        };
        if *step_ns <= 0 || *range_ns <= 0 {
            return Capability::No(BlockReason::NotYetLowered);
        }
        if grid_start_ns.checked_sub(*step_ns).is_none() {
            return Capability::No(BlockReason::NotYetLowered);
        }
        Capability::Yes
    }
    /// Groups by the grid-point column and by the metadata column, and
    /// makes the grid point resolvable so the aggregation above it can
    /// read it. The `GROUP BY` names the alias, so no expression is built
    /// here — see [`BUCKET_NS`].
    fn apply(
        &self,
        _s: &LqlLink,
        mut rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        rel.cols.set_provenance(
            &Name::from(BUCKET_NS),
            Provenance::Computed(SqlExpr::new(BUCKET_NS)),
        );
        rel.grouping = Some(crate::compile::fold::Grouping {
            keys: vec![
                FINGERPRINT.to_string(),
                BUCKET_NS.to_string(),
                STRUCTURED_METADATA.to_string(),
            ],
        });
        Ok(rel)
    }
    /// A grid-point column removes no row and computes no aggregate: the
    /// SQL gives each row every grid point whose window holds it — the
    /// window's own rule — so the evaluator must not re-apply the link.
    ///
    /// This is the window's fidelity alone. **The range aggregation above
    /// it keeps the conservative `Wider` default**, because whether
    /// summing the database's per-group partials reproduces the single
    /// accumulator is a per-reducer argument the reader's design owes, and
    /// `Wider` cannot make a plan wrong — only no better than today.
    fn fidelity(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        Fidelity::Equivalent
    }
    /// Records the grid point as evaluator-owned, so the aggregation above
    /// cannot lower: the name exists and SQL cannot see it.
    ///
    /// It is the same name the lowered arm makes resolvable. Two names for
    /// one concept is the defect class this issue has spent three rounds
    /// on, so the marker is [`BUCKET_NS`] and not a second spelling.
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.cols
            .set_provenance(&Name::from(BUCKET_NS), Provenance::EvaluatorOnly);
        rel
    }
}

impl Lower<Lql> for RangeAggLower {
    /// `AbsentOverTime` lowers with `count()` (issue #624, part 2): the
    /// statement's count rows say which windows hold a line, and the answer
    /// is 1 at every grid point none does — presence, which a count above
    /// zero is.
    fn capability(&self, s: &LqlLink, rel: &Relation<Lql>) -> Capability {
        let LqlLink::RangeAgg { op, .. } = s else {
            return Capability::No(BlockReason::NotYetLowered);
        };
        // Four of the fifteen reducers accumulate INTEGERS, so summing the
        // database's per-group partials reproduces the single accumulator
        // exactly, and `absent_over_time` reads presence from the same
        // counts. The other ten take an `f64` sample through `| unwrap`,
        // and a sum of `f64`s is not associative.
        if !matches!(
            op,
            RangeAggOp::CountOverTime
                | RangeAggOp::BytesOverTime
                | RangeAggOp::Rate
                | RangeAggOp::BytesRate
                | RangeAggOp::AbsentOverTime
        ) {
            return Capability::No(BlockReason::NotYetLowered);
        }
        // Issue #624, part 2: a bytes reducer sums the length of the line
        // AFTER the pipeline; once a stage has rewritten the line, the
        // stored `length(body)` is not that length.
        if matches!(op, RangeAggOp::BytesOverTime | RangeAggOp::BytesRate)
            && rel.cols.resolve(&Name::from(BODY)).is_none()
        {
            return Capability::No(BlockReason::NameNotResolvable);
        }
        // `rate` is the one of the four that ADMITS `| unwrap`, and with
        // one its accumulator is an `f64` sum. The exclusion is carried by
        // the error state rather than by a second test: `| unwrap` can
        // fail a sample conversion, so it makes the pipeline error
        // raisable, and the check below refuses the chain.
        // `a_rate_over_an_unwrap_does_not_lower` is the test that reddens
        // if that ever stops being true.
        if rel.shape.error != PipelineError::Clean {
            return Capability::No(BlockReason::NameNotResolvable);
        }
        // A count computed before a row filter is simply wrong, not merely
        // wide, so a superset is not good enough here the way it is for a
        // pushed-down filter.
        if !rel.exact {
            return Capability::No(BlockReason::NotExact);
        }
        // The window above it must have lowered, or there is no grid-point
        // column to group by.
        if rel.cols.resolve(&Name::from(BUCKET_NS)).is_none() {
            return Capability::No(BlockReason::NameNotResolvable);
        }
        Capability::Yes
    }
    fn apply(
        &self,
        s: &LqlLink,
        mut rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        if let LqlLink::RangeAgg { op, .. } = s {
            let agg = match op {
                RangeAggOp::BytesOverTime | RangeAggOp::BytesRate => "sum(length(body))",
                _ => "count()",
            };
            rel.projection.push((Name::from("n"), agg.to_string()));
            rel.shape.kind = LqlKind::Series;
        }
        Ok(rel)
    }
    /// `Equivalent` for the four reducers [`RangeAggLower::capability`]
    /// admits, and the argument is per reducer rather than inherited.
    ///
    /// | reducer | lowered aggregate | why the client's sum is bit-identical |
    /// |---|---|---|
    /// | `count_over_time` | `count()` | the reader sums `u64` partials; integer addition is associative and exact, so the sum over the metadata variants equals a single accumulator |
    /// | `bytes_over_time` | `sum(length(body))` | same, over byte lengths, also `u64` |
    /// | `rate` | `count()` | the divisor is applied ONCE per folded series, after summing — one division of an exact integer sum, never a sum of divided values |
    /// | `bytes_rate` | `sum(length(body))` | same |
    ///
    /// No float is summed anywhere on this path, which is what makes
    /// `Equivalent` available at all; the ten reducers that take an `f64`
    /// through `| unwrap` never reach here (`capability` refuses them), so
    /// this says nothing about them.
    ///
    /// Any other link is residual, and the fold does not consult
    /// `fidelity` for a residual link — the `Wider` fallback is
    /// unobservable rather than a claim.
    fn fidelity(&self, s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        match s {
            LqlLink::RangeAgg {
                op:
                    RangeAggOp::CountOverTime
                    | RangeAggOp::BytesOverTime
                    | RangeAggOp::Rate
                    | RangeAggOp::BytesRate,
                ..
            } => Fidelity::Equivalent,
            _ => Fidelity::Wider,
        }
    }
    /// **Shape unchanged** — `Lines` whenever the `Unwrap` above went
    /// residual, which is the case its own row describes; clears `exact`.
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.exact = false;
        rel
    }
}

impl Lower<Lql> for VectorAggLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// Retains the prior series state; clears `exact`.
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.exact = false;
        rel
    }
}

impl Lower<Lql> for LabelReplaceLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::No(BlockReason::NotYetLowered)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// Retains series state and **clears `exact`**, because at range it
    /// can REMOVE series: colliding post-rewrite label sets merge into
    /// one whose points repeat per grid timestamp. Clearing is also the
    /// conservative side — `exact` only ever blocks a later link from
    /// lowering, never permits an unsound one.
    fn residual_effect(&self, s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        if let LqlLink::LabelReplace { dst, .. } = s {
            rel.cols
                .set_provenance(&Name::new(dst.clone()), Provenance::EvaluatorOnly);
        }
        rel.exact = false;
        rel
    }
}

/// The column a LogQL read is ordered by.
pub const TIMESTAMP_NS: &str = "timestamp_ns";

impl Lower<Lql> for OrderLower {
    /// A LogQL sort key is the row's own timestamp, which no dropped row
    /// changes, so ordering a superset and then dropping rows leaves the
    /// surviving order correct — **no exactness precondition**, unlike
    /// TraceQL's, where the sort key is `max(matched-span timestamp)` and
    /// a superset makes the ORDER wrong rather than just the set. The
    /// asymmetry is the reason the precondition is per-link rather than
    /// global.
    fn capability(&self, _s: &LqlLink, rel: &Relation<Lql>) -> Capability {
        if rel.cols.resolve(&Name::from(TIMESTAMP_NS)).is_none() {
            return Capability::No(BlockReason::NameNotResolvable);
        }
        Capability::Yes
    }
    fn apply(
        &self,
        _s: &LqlLink,
        mut rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        rel.ordering = Some(crate::compile::fold::Ordering {
            keys: vec![(
                TIMESTAMP_NS.to_string(),
                crate::compile::fold::SortDir::Desc,
            )],
        });
        Ok(rel)
    }
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.ordering = None;
        rel
    }
    /// An `ORDER BY` over the row's own timestamp means exactly what the
    /// response's ordering contract means.
    fn fidelity(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        Fidelity::Equivalent
    }
}

impl Lower<Lql> for LimitLower {
    /// `ordering.is_some()` **and `exact`** — a `LIMIT` over a superset
    /// loses rows a residual link would have kept.
    fn capability(&self, _s: &LqlLink, rel: &Relation<Lql>) -> Capability {
        if rel.ordering.is_none() {
            return Capability::No(BlockReason::OrderingNotEstablished);
        }
        if !rel.exact {
            return Capability::No(BlockReason::NotExact);
        }
        Capability::Yes
    }
    fn apply(
        &self,
        s: &LqlLink,
        mut rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        if let LqlLink::Limit(n) = s {
            rel.limit = Some(u64::from(*n));
        }
        Ok(rel)
    }
    /// Leaves `limit` unset, which is today's oversample path.
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.limit = None;
        rel
    }
    /// A `LIMIT n` over rows the predicate already means exactly returns
    /// exactly the first `n` of them.
    fn fidelity(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Fidelity {
        Fidelity::Equivalent
    }
}

impl Lower<Lql> for EmitLower {
    fn capability(&self, _s: &LqlLink, _rel: &Relation<Lql>) -> Capability {
        Capability::Never(NeverReason::ResponseBuild)
    }
    fn apply(
        &self,
        _s: &LqlLink,
        rel: Relation<Lql>,
        _cx: &LowerCx<'_, Lql>,
    ) -> Result<Relation<Lql>, super::ReadError> {
        Ok(rel)
    }
    /// Records the response build as the evaluator's.
    fn residual_effect(&self, _s: &LqlLink, mut rel: Relation<Lql>) -> Relation<Lql> {
        rel.cols
            .set_provenance(&Name::from("__response"), Provenance::EvaluatorOnly);
        rel
    }
}

// ---------------------------------------------------------------------
// The pipeline-error state
//
// Declared here rather than beside [`LqlKind`] because the state, the
// shape that carries it and the two rules that write it are one
// concern, and splitting them across the file put half of it under a
// heading about the language's types.
// ---------------------------------------------------------------------

/// Whether a pipeline error can still be raised over the rows a chain has
/// accumulated (issue #507, W2).
///
/// **Why the state lives on the shape and not in `cols`.** `ColSet`'s
/// whole mutating surface — `set_provenance`, `widen`, `without`, `only`,
/// `known_mut` — is about ordinary label names, and the error is not one.
/// `| keep level, __error__` removes every other marker column while
/// leaving the engine's error slot set, so a `cols` marker would report
/// that chain clean; measured, both engines answer `400` there.
/// `Lang::Shape` is per language and the core only requires
/// `Clone + Eq + Debug` ([`crate::compile::fold::Shape`]), so the state
/// goes here and the core does not move.
///
/// **What reads it.** A range or vector aggregation may only lower while
/// the state is [`PipelineError::Clean`]: a lowered `GROUP BY` answers
/// `200` with a group where the reference answers `400` for a pipeline
/// error, and SQL has no way to refuse a whole request over one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineError {
    /// No stage folded so far can write the engine's error slot.
    Clean,
    /// Some stage can.
    Raisable,
}

/// LogQL's accumulated shape: what a row IS, and whether a pipeline error
/// can still be raised over it. Two questions, so two fields — a fourth
/// `LqlKind` variant would have put the error concern inside the type that
/// answers "lines, samples or series".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LqlShape {
    pub kind: LqlKind,
    pub error: PipelineError,
}

impl LqlShape {
    /// The shape a chain seeds with: lines, and nothing has raised yet.
    pub fn lines() -> Self {
        LqlShape {
            kind: LqlKind::Lines,
            error: PipelineError::Clean,
        }
    }
}

impl Shape for LqlShape {}

/// Marks the accumulated rows as ones a pipeline error can still be
/// raised over.
///
/// **Seven of `run_mode_into`'s thirteen `CompiledStage` arms can write
/// the engine's error slot**, and this is the state that records it. The
/// seven were derived by taking every call of the slot's two mutators,
/// workspace-wide, and mapping each call site to the arm it is reached
/// FROM rather than to the nearest preceding `CompiledStage::` line — the
/// two writes for `| unpack` sit inside `run_unpack`
/// (`crates/pulsus-read/src/logql/pipeline.rs:6416`), reached from the
/// `Unpack` arm at `:2258`, and a nearest-line reading attributes them to
/// the JSON parser.
///
/// The seven: `Json`, `Logfmt`, `LabelFilter` (a numeric comparison
/// only — see [`holds_a_numeric_comparison`]), `LineFormat`,
/// `LabelFormat`, `Unwrap`, `Unpack`. `Regexp` and `Pattern` write
/// nothing, which is why the four parser forms do not share one answer
/// here even though they share a dispatcher.
fn mark_error_raisable(mut rel: Relation<Lql>) -> Relation<Lql> {
    rel.shape.error = PipelineError::Raisable;
    rel
}

/// Does this label-filter expression hold a numeric comparison leaf?
///
/// `CompiledStage::LabelFilter`'s only write to the error slot is the
/// conversion failure of a numeric comparison: `eval_label_filter`
/// assigns its `failed` slot in exactly one arm, `LfOp::Compare`
/// (`crates/pulsus-read/src/logql/pipeline.rs:4390-4410`), and the stage
/// calls `set_err` only when that slot is filled (`:1888-1891`). A filter
/// made only of string matchers therefore raises nothing.
fn holds_a_numeric_comparison(expr: &LabelFilterExpr) -> bool {
    let mut found = false;
    pulsus_logql::for_each_label_filter(expr, |node: &LabelFilterExpr| {
        if matches!(node, LabelFilterExpr::Compare { .. }) {
            found = true;
        }
    });
    found
}

/// Parses `{service_name="x"} <atom>` and returns the single pipeline
/// stage, so that every payload a gate uses comes from the real parser
/// rather than from a hand-built AST. Test-only, and crate-visible
/// because the walk-agreement gates in [`super::plan`] build their corpus
/// from the same atoms.
#[cfg(test)]
pub(crate) fn parsed_stage(atom: &str) -> Stage {
    let q = format!(r#"{{service_name="x"}} {atom}"#);
    let expr = pulsus_logql::parse(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
    let pulsus_logql::Expr::Log(log) = expr else {
        panic!("{q} is not a log expression")
    };
    log.pipeline
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("{q} has no stage"))
}

/// The seed relation a LogQL chain folds from: the resolved selector over
/// the stream index, with the stored line, the sort key and one
/// structured-metadata key ([`LEVEL`]) in the column set.
pub fn seed_relation() -> Relation<Lql> {
    Relation {
        source: crate::compile::fold::SourceTerm::Base(LqlSource(LOG_STREAMS_IDX)),
        predicate: Pred::True,
        projection: vec![(Name::from(FINGERPRINT), FINGERPRINT.to_string())],
        cols: ColSet::Closed(vec![
            Col {
                name: Name::from(BODY),
                provenance: Provenance::Stored,
            },
            Col {
                name: Name::from(TIMESTAMP_NS),
                provenance: Provenance::Stored,
            },
            Col {
                name: Name::from(LEVEL),
                provenance: Provenance::Computed(SqlExpr::new(LEVEL_EXPR)),
            },
        ]),
        grouping: None,
        ordering: None,
        limit: None,
        shape: LqlShape::lines(),
        exact: true,
        depth: 0,
        // Issue #492 part 4 added the slot; the LogQL fit lowers no
        // aggregate into a `HAVING`, so it seeds empty and stays empty.
        having: Vec::new(),
    }
}

// ---------------------------------------------------------------------
// Gates
// ---------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::parsed_stage as stage;
    use super::*;
    use crate::compile::fold::{
        Disposition, Grouping, Lowering, Ordering, RequestBounds, ResidualReason, SortDir,
        lower_chain,
    };
    use crate::compile::plan::{Cut, Issue, Part, PlanConfig, PlanCx, plan_of};
    use crate::compile::testkit::{EffectRow, assert_every_residual_state_effect};

    fn bounds(limit: Option<u32>) -> RequestBounds {
        RequestBounds {
            start_ns: 0,
            end_ns: 1,
            step_ns: None,
            limit,
        }
    }

    fn fold(chain: &[LqlLink], b: &RequestBounds) -> Lowering<Lql> {
        let cx = LowerCx::<Lql>::new(b);
        lower_chain::<Lql>(chain, seed_relation(), &cx).expect("fold")
    }

    fn plan(
        chain: &[LqlLink],
        b: &RequestBounds,
        config: &PlanConfig,
    ) -> crate::compile::plan::QueryPlan<Lql> {
        plan_of::<Lql>(chain, fold(chain, b), &PlanCx { bounds: b, config }).expect("plan")
    }

    // --- the residual state effects -----------------------------------

    /// Written out at every seed and every expectation below, so a row's
    /// error transition is legible in the row rather than defaulted.
    const CLEAN: PipelineError = PipelineError::Clean;
    const RAISABLE: PipelineError = PipelineError::Raisable;

    /// A seed relation with an explicit row kind AND an explicit pipeline
    /// error state. Both are written out at every use below rather than
    /// defaulted: the error state is the field W2's aggregation rule
    /// reads, and a row whose seeds agreed on it could not tell a link
    /// that PRESERVES it from one that ASSIGNS it.
    fn base(kind: LqlKind, error: PipelineError) -> Relation<Lql> {
        let mut rel = seed_relation();
        rel.shape = LqlShape { kind, error };
        rel
    }

    fn with_exact(mut rel: Relation<Lql>, exact: bool) -> Relation<Lql> {
        rel.exact = exact;
        rel
    }

    fn with_col(mut rel: Relation<Lql>, name: &str, p: Provenance) -> Relation<Lql> {
        rel.cols.set_provenance(&Name::from(name), p);
        rel
    }

    fn widened(mut rel: Relation<Lql>, id: &'static str) -> Relation<Lql> {
        rel.cols = rel.cols.widen(std::sync::Arc::new(EvaluatorOnlyLabels(
            crate::compile::fold::OpenSourceId(id),
        )));
        rel
    }

    fn ordered(mut rel: Relation<Lql>, key: &str) -> Relation<Lql> {
        rel.ordering = Some(Ordering {
            keys: vec![(key.to_string(), SortDir::Desc)],
        });
        rel
    }

    fn limited(mut rel: Relation<Lql>, n: u64) -> Relation<Lql> {
        rel.limit = Some(n);
        rel
    }

    fn without_col(mut rel: Relation<Lql>, name: &str) -> Relation<Lql> {
        rel.cols = rel.cols.without(&[Name::from(name)]);
        rel
    }

    fn only_cols(mut rel: Relation<Lql>, names: &[&str]) -> Relation<Lql> {
        rel.cols = rel
            .cols
            .only(&names.iter().map(|n| Name::from(*n)).collect::<Vec<_>>());
        rel
    }

    /// Issue #492: every LogQL link's residual state effect is the one
    /// the design record states.
    ///
    /// **Twenty-one rows** — fourteen `Pipe` rows (the line filter, the four
    /// parser forms, the label filter over a parsed name and over group
    /// constants (issue #624 part 2), `line_format`, `label_format`,
    /// `unwrap`, `unpack`, `decolorize`, `drop`, `keep`) and seven
    /// synthesised links (`Window`, `RangeAgg`, `VectorAgg`,
    /// `LabelReplace`, `Order`, `Limit`, `Emit`).
    #[test]
    fn every_residual_state_effect_is_the_one_the_document_states() {
        let dropkeep = stage("| drop level");
        let keep = stage("| keep body");
        let label_format = stage(r#"| label_format dst=src"#);
        let unwrap = stage("| unwrap latency");

        let mut rows: Vec<EffectRow<Lql>> = Vec::new();

        // A line filter removes lines in the evaluator, so it clears
        // `exact`. Both seeds carry `exact = true`, or the clearing would
        // be invisible on one of them.
        rows.push(EffectRow {
            name: "LineFilter",
            link: LqlLink::Pipe(stage(r#"|= ip("10.0.0.0/8")"#)),
            s1: with_exact(base(LqlKind::Lines, CLEAN), true),
            s2: with_exact(base(LqlKind::Samples, RAISABLE), true),
            e1: with_exact(base(LqlKind::Lines, CLEAN), false),
            e2: with_exact(base(LqlKind::Samples, RAISABLE), false),
            effect_is_constant: false,
            has_effect: true,
        });

        // The four parser forms: `cols` is still widened, with an
        // evaluator-only open source, and `exact` is NOT cleared — a
        // parse failure keeps the line with an `__error__` label, so a
        // parser removes no line. The seeds therefore differ in `exact`.
        // Json and logfmt ADDITIONALLY make the pipeline error raisable;
        // regexp and pattern do not. The four share one dispatcher, so
        // this column is the only place the split is visible.
        for (name, atom, id, raises) in [
            ("Parser(Json)", "| json", "parser:json", RAISABLE),
            ("Parser(Logfmt)", "| logfmt", "parser:logfmt", RAISABLE),
            (
                "Parser(Regexp)",
                r#"| regexp "(?P<a>.*)""#,
                "parser:regexp",
                CLEAN,
            ),
            (
                "Parser(Pattern)",
                r#"| pattern "<a>""#,
                "parser:pattern",
                CLEAN,
            ),
        ] {
            rows.push(EffectRow {
                name,
                link: LqlLink::Pipe(stage(atom)),
                s1: with_exact(base(LqlKind::Lines, CLEAN), true),
                s2: with_exact(base(LqlKind::Samples, RAISABLE), false),
                e1: widened(with_exact(base(LqlKind::Lines, raises), true), id),
                e2: widened(with_exact(base(LqlKind::Samples, RAISABLE), false), id),
                effect_is_constant: false,
                has_effect: true,
            });
        }

        // A label filter over a name a parser may have made clears
        // `exact`: it drops lines in the evaluator.
        rows.push(EffectRow {
            name: "LabelFilter",
            link: LqlLink::Pipe(stage(r#"| a="x""#)),
            s1: widened(with_exact(base(LqlKind::Lines, CLEAN), true), "parser:json"),
            s2: widened(
                with_exact(base(LqlKind::Samples, RAISABLE), true),
                "parser:json",
            ),
            e1: widened(
                with_exact(base(LqlKind::Lines, CLEAN), false),
                "parser:json",
            ),
            e2: widened(
                with_exact(base(LqlKind::Samples, RAISABLE), false),
                "parser:json",
            ),
            effect_is_constant: false,
            has_effect: true,
        });
        // Issue #624 part 2: over a closed column set every name is a stream
        // label or a metadata key, constant across a `(fingerprint,
        // structured_metadata)` group, so the filter keeps or drops whole
        // groups and `exact` stays. Its stated effect is none.
        rows.push(EffectRow {
            name: "LabelFilter over group constants",
            link: LqlLink::Pipe(stage(r#"| level="error""#)),
            s1: with_exact(base(LqlKind::Lines, CLEAN), true),
            s2: with_exact(base(LqlKind::Samples, RAISABLE), true),
            e1: with_exact(base(LqlKind::Lines, CLEAN), true),
            e2: with_exact(base(LqlKind::Samples, RAISABLE), true),
            effect_is_constant: false,
            has_effect: false,
        });

        // A line rewrite leaves the line with no resolvable expression
        // and does NOT clear `exact` — it removes no line — so the seeds
        // differ in `exact` as well as in shape.
        // `line_format` renders a template and a failing render writes the
        // error slot; `decolorize` strips escape sequences and writes
        // nothing. Same line rewrite, different error column.
        for (name, atom, raises) in [
            ("LineFormat", r#"| line_format "{{.msg}}""#, RAISABLE),
            ("Decolorize", "| decolorize", CLEAN),
        ] {
            rows.push(EffectRow {
                name,
                link: LqlLink::Pipe(stage(atom)),
                s1: with_exact(base(LqlKind::Lines, CLEAN), true),
                s2: with_exact(base(LqlKind::Samples, RAISABLE), false),
                e1: with_col(
                    with_exact(base(LqlKind::Lines, raises), true),
                    BODY,
                    Provenance::EvaluatorOnly,
                ),
                e2: with_col(
                    with_exact(base(LqlKind::Samples, RAISABLE), false),
                    BODY,
                    Provenance::EvaluatorOnly,
                ),
                effect_is_constant: false,
                has_effect: true,
            });
        }

        rows.push(EffectRow {
            name: "LabelFormat",
            link: LqlLink::Pipe(label_format),
            s1: with_exact(base(LqlKind::Lines, CLEAN), true),
            s2: with_exact(base(LqlKind::Samples, RAISABLE), false),
            e1: with_col(
                with_exact(base(LqlKind::Lines, RAISABLE), true),
                "dst",
                Provenance::EvaluatorOnly,
            ),
            e2: with_col(
                with_exact(base(LqlKind::Samples, RAISABLE), false),
                "dst",
                Provenance::EvaluatorOnly,
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        // Shape unchanged — stated as PRESERVATION, not as an assignment
        // of `Lines`, because that is only true today by grace of the
        // parser refusing a second `unwrap`.
        rows.push(EffectRow {
            name: "Unwrap",
            link: LqlLink::Pipe(unwrap),
            s1: base(LqlKind::Lines, CLEAN),
            s2: base(LqlKind::Samples, RAISABLE),
            e1: with_col(
                base(LqlKind::Lines, RAISABLE),
                "latency",
                Provenance::EvaluatorOnly,
            ),
            e2: with_col(
                base(LqlKind::Samples, RAISABLE),
                "latency",
                Provenance::EvaluatorOnly,
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "Unpack",
            link: LqlLink::Pipe(stage("| unpack")),
            s1: base(LqlKind::Lines, CLEAN),
            s2: base(LqlKind::Samples, RAISABLE),
            e1: widened(
                with_col(
                    base(LqlKind::Lines, RAISABLE),
                    BODY,
                    Provenance::EvaluatorOnly,
                ),
                "unpack:labels",
            ),
            e2: widened(
                with_col(
                    base(LqlKind::Samples, RAISABLE),
                    BODY,
                    Provenance::EvaluatorOnly,
                ),
                "unpack:labels",
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        // `cols` narrowed, `exact` untouched: the seeds differ in both,
        // and both carry the label the payload names or the narrowing
        // would be invisible.
        rows.push(EffectRow {
            name: "Drop",
            link: LqlLink::Pipe(dropkeep),
            s1: with_col(
                with_exact(base(LqlKind::Lines, CLEAN), true),
                "level",
                Provenance::Stored,
            ),
            s2: with_col(
                with_exact(base(LqlKind::Samples, RAISABLE), false),
                "level",
                Provenance::Stored,
            ),
            e1: without_col(
                with_col(
                    with_exact(base(LqlKind::Lines, CLEAN), true),
                    "level",
                    Provenance::Stored,
                ),
                "level",
            ),
            e2: without_col(
                with_col(
                    with_exact(base(LqlKind::Samples, RAISABLE), false),
                    "level",
                    Provenance::Stored,
                ),
                "level",
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "Keep",
            link: LqlLink::Pipe(keep),
            s1: with_col(
                with_exact(base(LqlKind::Lines, CLEAN), true),
                "level",
                Provenance::Stored,
            ),
            s2: with_col(
                with_exact(base(LqlKind::Samples, RAISABLE), false),
                "level",
                Provenance::Stored,
            ),
            e1: only_cols(
                with_col(
                    with_exact(base(LqlKind::Lines, CLEAN), true),
                    "level",
                    Provenance::Stored,
                ),
                &[BODY],
            ),
            e2: only_cols(
                with_col(
                    with_exact(base(LqlKind::Samples, RAISABLE), false),
                    "level",
                    Provenance::Stored,
                ),
                &[BODY],
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "Window",
            link: LqlLink::Window {
                range_ns: 300_000_000_000,
                step_ns: 60_000_000_000,
                offset_ns: 0,
                grid_start_ns: 0,
            },
            s1: base(LqlKind::Lines, CLEAN),
            s2: base(LqlKind::Samples, RAISABLE),
            e1: with_col(
                base(LqlKind::Lines, CLEAN),
                BUCKET_NS,
                Provenance::EvaluatorOnly,
            ),
            e2: with_col(
                base(LqlKind::Samples, RAISABLE),
                BUCKET_NS,
                Provenance::EvaluatorOnly,
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "RangeAgg",
            link: LqlLink::RangeAgg {
                op: RangeAggOp::CountOverTime,
                grouping: None,
                param: None,
            },
            s1: with_exact(base(LqlKind::Lines, CLEAN), true),
            s2: with_exact(base(LqlKind::Samples, RAISABLE), true),
            e1: with_exact(base(LqlKind::Lines, CLEAN), false),
            e2: with_exact(base(LqlKind::Samples, RAISABLE), false),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "VectorAgg",
            link: LqlLink::VectorAgg {
                op: VectorAggOp::Sum,
                grouping: None,
                param: None,
            },
            s1: with_exact(base(LqlKind::Series, CLEAN), true),
            s2: with_exact(base(LqlKind::Samples, RAISABLE), true),
            e1: with_exact(base(LqlKind::Series, CLEAN), false),
            e2: with_exact(base(LqlKind::Samples, RAISABLE), false),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "LabelReplace",
            link: LqlLink::LabelReplace {
                dst: "dst".to_string(),
                replacement: "$1".to_string(),
                src: "src".to_string(),
                regex: "(.*)".to_string(),
            },
            s1: with_exact(base(LqlKind::Series, CLEAN), true),
            s2: with_exact(base(LqlKind::Samples, RAISABLE), true),
            e1: with_col(
                with_exact(base(LqlKind::Series, CLEAN), false),
                "dst",
                Provenance::EvaluatorOnly,
            ),
            e2: with_col(
                with_exact(base(LqlKind::Samples, RAISABLE), false),
                "dst",
                Provenance::EvaluatorOnly,
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "Order",
            link: LqlLink::Order,
            s1: ordered(base(LqlKind::Lines, CLEAN), "timestamp_ns"),
            s2: ordered(base(LqlKind::Series, RAISABLE), "t"),
            e1: base(LqlKind::Lines, CLEAN),
            e2: base(LqlKind::Series, RAISABLE),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "Limit",
            link: LqlLink::Limit(100),
            s1: limited(base(LqlKind::Lines, CLEAN), 100),
            s2: limited(base(LqlKind::Series, RAISABLE), 101),
            e1: base(LqlKind::Lines, CLEAN),
            e2: base(LqlKind::Series, RAISABLE),
            effect_is_constant: false,
            has_effect: true,
        });

        rows.push(EffectRow {
            name: "Emit",
            link: LqlLink::Emit,
            s1: base(LqlKind::Lines, CLEAN),
            s2: base(LqlKind::Series, RAISABLE),
            e1: with_col(
                base(LqlKind::Lines, CLEAN),
                "__response",
                Provenance::EvaluatorOnly,
            ),
            e2: with_col(
                base(LqlKind::Series, RAISABLE),
                "__response",
                Provenance::EvaluatorOnly,
            ),
            effect_is_constant: false,
            has_effect: true,
        });

        assert_every_residual_state_effect::<Lql>(&rows, 21);
    }

    /// Issue #507, W2 — a label filter makes the pipeline error raisable
    /// only when it holds a NUMERIC comparison.
    ///
    /// The twenty-row gate above carries one row per link, and the
    /// `LabelFilter` row's payload is a string matcher, so that gate
    /// structurally cannot see this split. `LabelFilter` is the one stage
    /// whose error answer depends on the PAYLOAD rather than on the
    /// variant: `eval_label_filter` fills its failure slot in exactly one
    /// arm, `LfOp::Compare`, and the stage calls `set_err` only when that
    /// slot is filled.
    ///
    /// The table carries both answers, so neither "every label filter
    /// raises" nor "no label filter raises" passes it.
    #[test]
    fn a_numeric_label_comparison_raises_and_a_string_matcher_does_not() {
        for (atom, want) in [
            (r#"| level="error""#, CLEAN),
            (r#"| level!="error""#, CLEAN),
            (r#"| level=~"err.*""#, CLEAN),
            (r#"| level="error" and app="x""#, CLEAN),
            ("| status >= 500", RAISABLE),
            ("| duration > 1s", RAISABLE),
            ("| size > 1kb", RAISABLE),
            (r#"| level="error" and status >= 500"#, RAISABLE),
            (r#"| status >= 500 or level="error""#, RAISABLE),
        ] {
            let link = LqlLink::Pipe(stage(atom));
            let got = Lql::lower_of(&link).residual_effect(&link, base(LqlKind::Lines, CLEAN));
            assert_eq!(
                got.shape.error, want,
                "`{atom}` must leave the pipeline error {want:?}"
            );
        }
    }

    /// Issue #507, W2 — the pipeline error state a whole chain
    /// accumulates, which is what a range or vector aggregation will read
    /// before it may lower.
    ///
    /// Seven of the thirteen compiled stage arms can write the engine's
    /// error slot; the state is `Raisable` if any link in the chain is one
    /// of the seven and `Clean` otherwise. Nothing clears it: `|
    /// drop __error__` clears the engine's slot per ROW, over the metadata
    /// the statement transports, which is the reader's job and not a
    /// plan-time fact — and a matcher form such as
    /// `| drop __error__="JSONParserErr"` clears only when the row raised
    /// that class, which no plan-time state can decide. Leaving those
    /// `Raisable` refuses the lowering, which is the safe direction.
    ///
    /// The seven raising stages appear here in a chain and the six
    /// non-raising ones appear too, so an implementation that marks every
    /// stage raisable fails the second half of the table.
    #[test]
    fn the_chains_pipeline_error_state_is_the_one_the_seven_raising_arms_give() {
        let chain = |atoms: &[&str]| -> PipelineError {
            let mut links = vec![LqlLink::Source];
            links.extend(atoms.iter().map(|a| LqlLink::Pipe(stage(a))));
            fold(&links, &bounds(None)).rel.shape.error
        };
        // Clean: the seed, and every stage that writes no error slot.
        for atoms in [
            &[][..],
            &[r#"|= "CONN_REFUSED""#][..],
            &[r#"| regexp "(?P<a>.*)""#][..],
            &[r#"| pattern "<a>""#][..],
            &["| decolorize"][..],
            &["| drop level"][..],
            &["| keep body"][..],
            &[r#"| level="error""#][..],
            &[r#"|= "x""#, "| decolorize", "| drop level"][..],
        ] {
            assert_eq!(chain(atoms), CLEAN, "{atoms:?} raises nothing");
        }
        // Raisable: each of the seven, alone.
        for atoms in [
            &["| json"][..],
            &["| logfmt"][..],
            &["| status >= 500"][..],
            &[r#"| line_format "{{.msg}}""#][..],
            &["| label_format dst=src"][..],
            &["| unwrap latency"][..],
            &["| unpack"][..],
        ] {
            assert_eq!(chain(atoms), RAISABLE, "{atoms:?} raises");
        }
        // It does not un-raise, and a clearing stage after one does not
        // either: `| json | drop __error__` stays `Raisable`, which is the
        // cell the two-value state is chosen to get right.
        assert_eq!(chain(&["| json", "| drop __error__"]), RAISABLE);
        assert_eq!(chain(&["| json", r#"| __error__="""#]), RAISABLE);
        assert_eq!(chain(&["| json", "| keep level"]), RAISABLE);
        assert_eq!(chain(&["| json", "| decolorize"]), RAISABLE);
        // And the order does not matter: clearing first then raising is
        // the same state as raising first.
        assert_eq!(chain(&["| drop __error__", "| json"]), RAISABLE);
    }

    /// A chain ending in a window and a range aggregation, with `atoms` as
    /// its pipeline. `range_ns`/`step_ns` are the selector's width and the
    /// emit grid's spacing.
    fn metric_chain(atoms: &[&str], op: RangeAggOp, range_ns: i64, step_ns: i64) -> Vec<LqlLink> {
        let mut links = vec![LqlLink::Source];
        links.extend(atoms.iter().map(|a| LqlLink::Pipe(stage(a))));
        links.push(LqlLink::Window {
            range_ns,
            step_ns,
            offset_ns: 0,
            grid_start_ns: 1_700_000_000_000_000_000,
        });
        links.push(LqlLink::RangeAgg {
            op,
            grouping: None,
            param: None,
        });
        links
    }

    /// The window link's own disposition in a folded chain.
    fn window_how(atoms: &[&str], op: RangeAggOp, range_ns: i64, step_ns: i64) -> Disposition {
        let chain = metric_chain(atoms, op, range_ns, step_ns);
        let how = fold(&chain, &bounds(None)).how;
        how[chain.len() - 2]
    }

    /// The range aggregation's own disposition in a folded chain.
    fn agg_how(atoms: &[&str], op: RangeAggOp, range_ns: i64, step_ns: i64) -> Disposition {
        let chain = metric_chain(atoms, op, range_ns, step_ns);
        let how = fold(&chain, &bounds(None)).how;
        how[chain.len() - 1]
    }

    /// Issue #624 — a window lowers at any positive range and step: the
    /// sliding statement gives a row every grid point whose window
    /// `(g - range, g]` holds it, so a range wider or shorter than the step
    /// is answered as exactly as one equal to it.
    ///
    /// **This is the chain-decidable half of a two-part decision.** Whether
    /// the grid's arithmetic is representable depends on the request's time
    /// bounds, which `Lower::capability` does not receive;
    /// `logql::predicate::sliding_cover` and `bucket_expr` answer that half
    /// and the planner takes the conjunction.
    #[test]
    fn a_window_lowers_at_any_positive_range_and_step() {
        const MIN: i64 = 60_000_000_000;
        let lowered = Disposition::Lowered(Fidelity::Equivalent);
        let blocked = Disposition::Residual(ResidualReason::Blocked(BlockReason::NotYetLowered));
        for (range, what) in [
            (MIN, "range == step"),
            (MIN + 1, "range == step + 1"),
            (MIN - 1, "range == step - 1"),
            (MIN / 2, "range == step / 2"),
            (5 * MIN, "range == 5 * step"),
        ] {
            assert_eq!(
                window_how(&[], RangeAggOp::CountOverTime, range, MIN),
                lowered,
                "{what}"
            );
        }
        // A step that is not positive has no grid points.
        assert_eq!(window_how(&[], RangeAggOp::CountOverTime, MIN, 0), blocked);
        // An anchor one step below the grid start must be representable.
        let mut chain = metric_chain(&[], RangeAggOp::CountOverTime, MIN, MIN);
        chain[1] = LqlLink::Window {
            range_ns: MIN,
            step_ns: MIN,
            offset_ns: 0,
            grid_start_ns: i64::MIN,
        };
        let how = fold(&chain, &bounds(None)).how;
        assert_eq!(how[1], blocked, "`grid_start - step` must be representable");
    }

    /// Issue #507, W2 — a range aggregation lowers only on a clean, exact
    /// chain whose window lowered, and only for a reducer whose
    /// accumulator is an integer.
    ///
    /// Each clause is exercised by a row that differs from the lowering row
    /// in that clause alone, so no row passes because another clause
    /// happened to refuse first.
    #[test]
    fn a_range_aggregation_lowers_only_on_a_clean_exact_bucketed_chain() {
        const MIN: i64 = 60_000_000_000;
        let count = RangeAggOp::CountOverTime;
        // `Equivalent` since the execution path landed: the reader sums
        // `u64` partials, which is exact — see `RangeAggLower::fidelity`.
        let lowered = Disposition::Lowered(Fidelity::Equivalent);

        // The row every other row is a one-clause perturbation of.
        assert_eq!(agg_how(&[], count, MIN, MIN), lowered);
        // A pushable line filter is `Equivalent`, so it keeps `exact` and
        // raises nothing: the aggregation still lowers over it.
        assert_eq!(agg_how(&[r#"|= "boom""#], count, MIN, MIN), lowered);

        // The window did not lower, so there is no grid-point column. A
        // step that is not positive is the one chain-decidable reason left
        // since issue #624 lowered every positive range.
        assert_eq!(
            agg_how(&[], count, MIN, 0),
            Disposition::Residual(ResidualReason::Blocked(BlockReason::NameNotResolvable))
        );
        // A stage that can raise a pipeline error. A lowered `GROUP BY`
        // answers 200 with a group where the reference answers 400, and SQL
        // cannot refuse a request over one row.
        assert_eq!(
            agg_how(&["| json"], count, MIN, MIN),
            Disposition::Residual(ResidualReason::Blocked(BlockReason::NameNotResolvable))
        );
        // A residual dropping stage clears `exact`. A count taken before a
        // row filter is wrong, not merely wide.
        assert_eq!(
            agg_how(&[r#"|= ip("10.0.0.0/8")"#], count, MIN, MIN),
            Disposition::Residual(ResidualReason::Blocked(BlockReason::NotExact))
        );
    }

    /// Issue #507, W2 — **the four lowered reducers are `Equivalent`, and
    /// the claim is per reducer.**
    ///
    /// `Equivalent` means the evaluator must NOT re-apply the link: the
    /// database's per-group partials ARE the answer. That is true here
    /// because every one of the four accumulates a `u64` — `count()` or
    /// `sum(length(body))` — and integer addition is associative and
    /// exact, and because the rate divisor is applied once per folded
    /// series after the sum rather than per partial.
    ///
    /// `exec.rs`'s `the_rate_divisor_is_applied_to_the_summed_count` and
    /// `two_metadata_variants_at_one_grid_point_sum_into_one_point` are
    /// the reader-side halves of the same claim; this is the disposition
    /// the fold reports.
    #[test]
    fn the_four_lowered_reducers_are_equivalent_not_wider() {
        const MIN: i64 = 60_000_000_000;
        for op in [
            RangeAggOp::CountOverTime,
            RangeAggOp::BytesOverTime,
            RangeAggOp::Rate,
            RangeAggOp::BytesRate,
        ] {
            assert_eq!(
                agg_how(&[], op, MIN, MIN),
                Disposition::Lowered(Fidelity::Equivalent),
                "{op}"
            );
        }
        // And the window above them, whose `Equivalent` is a different
        // statement — a grid column removes no row — asserted here so the
        // two are not read as one.
        assert_eq!(
            window_how(&[], RangeAggOp::CountOverTime, MIN, MIN),
            Disposition::Lowered(Fidelity::Equivalent)
        );
    }

    /// Issue #507, W2, AC33 — the reducer census, taken from the type.
    ///
    /// `RangeAggOp`'s variants are emitted by a macro invocation, so the
    /// match below is exhaustive with no `_` arm: a sixteenth variant is a
    /// build failure here rather than a silent absence from the census.
    ///
    /// Five lower: the four counting reducers, and — since issue #624
    /// part 2 — `absent_over_time`, which reads presence from the same
    /// counts. Ten require `| unwrap`, whose sample is an `f64`, and a sum
    /// of `f64`s is not associative, so summing the database's per-group
    /// partials need not reproduce the single accumulator. None is a
    /// permanent refusal any more.
    #[test]
    fn ac33_reducer_census() {
        const MIN: i64 = 60_000_000_000;
        let mut lowered = Vec::new();
        let mut never = Vec::new();
        let mut blocked = Vec::new();
        for op in RangeAggOp::ALL.iter().copied() {
            let name = match op {
                RangeAggOp::CountOverTime => "count_over_time",
                RangeAggOp::BytesOverTime => "bytes_over_time",
                RangeAggOp::Rate => "rate",
                RangeAggOp::BytesRate => "bytes_rate",
                RangeAggOp::AbsentOverTime => "absent_over_time",
                RangeAggOp::SumOverTime => "sum_over_time",
                RangeAggOp::AvgOverTime => "avg_over_time",
                RangeAggOp::MinOverTime => "min_over_time",
                RangeAggOp::MaxOverTime => "max_over_time",
                RangeAggOp::StddevOverTime => "stddev_over_time",
                RangeAggOp::StdvarOverTime => "stdvar_over_time",
                RangeAggOp::QuantileOverTime => "quantile_over_time",
                RangeAggOp::FirstOverTime => "first_over_time",
                RangeAggOp::LastOverTime => "last_over_time",
                RangeAggOp::RateCounter => "rate_counter",
            };
            match agg_how(&[], op, MIN, MIN) {
                Disposition::Lowered(_) => lowered.push(name),
                Disposition::Residual(ResidualReason::Never(_)) => never.push(name),
                Disposition::Residual(ResidualReason::Blocked(_)) => blocked.push(name),
            }
        }
        assert_eq!(
            RangeAggOp::ALL.len(),
            15,
            "the census is over every variant the declaring macro emits"
        );
        // Sorted, so the census is about the SET and not about the order
        // the declaring macro happens to list its variants in.
        lowered.sort_unstable();
        assert_eq!(
            lowered,
            vec![
                "absent_over_time",
                "bytes_over_time",
                "bytes_rate",
                "count_over_time",
                "rate"
            ]
        );
        assert!(never.is_empty(), "{never:?}");
        assert_eq!(blocked.len(), 10, "{blocked:?}");
    }

    /// Issue #507, W2 — `rate` is the one lowered reducer that ADMITS
    /// `| unwrap`, and with one its accumulator is an `f64` sum rather
    /// than a count.
    ///
    /// The exclusion is carried by the pipeline-error state rather than by
    /// a second test in `RangeAggLower::capability`: `| unwrap` can fail a
    /// sample conversion, so it makes the state raisable. **This test is
    /// what reddens if that ever stops being true** — two different reasons
    /// travelling on one mechanism is exactly the arrangement that breaks
    /// silently.
    #[test]
    fn a_rate_over_an_unwrap_does_not_lower() {
        const MIN: i64 = 60_000_000_000;
        assert_eq!(
            agg_how(&[], RangeAggOp::Rate, MIN, MIN),
            Disposition::Lowered(Fidelity::Equivalent),
            "the control: a rate over no unwrap lowers, so the row below is about the unwrap"
        );
        assert_eq!(
            agg_how(&["| unwrap latency"], RangeAggOp::Rate, MIN, MIN),
            Disposition::Residual(ResidualReason::Blocked(BlockReason::NameNotResolvable))
        );
    }

    /// Issue #492: `Drop` and `Keep` share the payload type
    /// `Vec<DropKeepElem>`, so the payload alone cannot say which link it
    /// belongs to — the dispatcher has to be reached through the STAGE.
    ///
    /// The three assertions a per-row table cannot make: the two links
    /// reach different dispatchers, each effect equals its own literal,
    /// and the two literals differ from each other — computed from the
    /// two literals rather than from the two dispatchers, so it cannot be
    /// satisfied by both sides collapsing together.
    #[test]
    fn drop_and_keep_dispatch_differently_on_the_same_payload_type() {
        // ONE shared payload, taken apart from two parsed stages so the
        // elements are the parser's own.
        let Stage::Drop(payload) = stage("| drop level") else {
            panic!("not a drop stage")
        };
        let drop_link = LqlLink::Pipe(Stage::Drop(payload.clone()));
        let keep_link = LqlLink::Pipe(Stage::Keep(payload.clone()));
        assert_eq!(payload.len(), 1);
        assert_eq!(payload[0].label, "level");

        let d = Lql::lower_of(&drop_link);
        let k = Lql::lower_of(&keep_link);
        assert!(
            !std::ptr::eq(d as *const dyn Lower<Lql>, k as *const dyn Lower<Lql>),
            "Drop and Keep must not reach the same dispatcher"
        );

        let seed = with_col(base(LqlKind::Lines, RAISABLE), "level", Provenance::Stored);
        let expected_drop = without_col(seed.clone(), "level");
        let expected_keep = only_cols(seed.clone(), &["level"]);

        assert_eq!(d.residual_effect(&drop_link, seed.clone()), expected_drop);
        assert_eq!(k.residual_effect(&keep_link, seed.clone()), expected_keep);
        assert_ne!(
            expected_drop, expected_keep,
            "the two literal effects must differ, computed from the literals and not from the \
             dispatchers"
        );
    }

    /// Issue #492 acceptance criterion 4: a residual filter between two
    /// pushable ones does NOT cut. The fold continues and the later
    /// filter contributes to the SAME statement.
    ///
    /// The query is `{service_name="ipcase"} |= "CONN_REFUSED"
    /// |= ip("10.0.0.0/8") |= "pod-044"`. Withdrawing this rule is the
    /// measured 20.6× metered-byte regression.
    #[test]
    fn a_residual_filter_between_two_pushable_ones_does_not_cut() {
        let b = bounds(Some(100));
        let config = PlanConfig::default();

        let with_ip = vec![
            LqlLink::Source,
            LqlLink::Pipe(stage(r#"|= "CONN_REFUSED""#)),
            LqlLink::Pipe(stage(r#"|= ip("10.0.0.0/8")"#)),
            LqlLink::Pipe(stage(r#"|= "pod-044""#)),
            LqlLink::Order,
            LqlLink::Limit(100),
            LqlLink::Emit,
        ];
        let p = plan(&with_ip, &b, &config);

        // Both literal filters lowered, into part 0, with no cut.
        for i in [1usize, 3] {
            assert_eq!(
                p.links[i].how,
                Disposition::Lowered(Fidelity::Equivalent),
                "link {i} is a literal line filter and must lower"
            );
            assert_eq!(
                p.links[i].part, 0,
                "link {i} contributes to the FIRST statement"
            );
        }
        // The `ip()` filter is residual and is engine work.
        assert_eq!(
            p.links[2].how,
            Disposition::Residual(ResidualReason::Blocked(BlockReason::NotPushable))
        );
        assert!(
            matches!(p.parts[p.links[2].part], Part::Engine { .. }),
            "the address filter is engine work, not a statement: {:?}",
            p.parts
        );
        // No line filter OPENS a statement. The only cut in the plan is
        // the inexact-limit one, which is not a second statement — it is
        // the same statement issued once per page, and it is there
        // because the residual filter cleared `exact`, which is exactly
        // today's `fetch_until_limit`.
        for part in &p.parts {
            if let Part::Sql(s) = part
                && let Some(cut) = &s.cut
            {
                assert_eq!(
                    *cut,
                    Cut::InexactLimit,
                    "a line filter must not open a statement"
                );
            }
        }
        assert_eq!(
            p.parts.iter().filter(|x| matches!(x, Part::Sql(_))).count(),
            1,
            "one statement: {:?}",
            p.parts
        );

        // The control, and it is what makes the assertions above about
        // the RULE rather than about this chain: dropping the residual
        // filter changes no statement count.
        let without_ip = vec![
            LqlLink::Source,
            LqlLink::Pipe(stage(r#"|= "CONN_REFUSED""#)),
            LqlLink::Pipe(stage(r#"|= "pod-044""#)),
            LqlLink::Order,
            LqlLink::Limit(100),
            LqlLink::Emit,
        ];
        let q = plan(&without_ip, &b, &config);
        let sql = |pl: &crate::compile::plan::QueryPlan<Lql>| {
            pl.parts
                .iter()
                .filter(|p| matches!(p, Part::Sql(_)))
                .count()
        };
        assert_eq!(
            sql(&p),
            sql(&q),
            "the unpushable filter adds no statement: {:?} vs {:?}",
            p.parts,
            q.parts
        );
    }

    /// Issue #492 acceptance criterion 5: **fidelity decides the issue
    /// count.**
    ///
    /// A chain whose lowered links are all `Equivalent` keeps `exact`, so
    /// the `Limit` link lowers and the last statement carries the
    /// request's `LIMIT` and is sent once. One `Wider` or residual link
    /// clears `exact`, the `Limit` link refuses, and the same statement
    /// becomes a page loop.
    ///
    /// **Deviation from the plan's wording, and it is deliberate.** The
    /// criterion names the structured-metadata label filter as the
    /// `Equivalent` half. Wave 1 lowers no label filter at all
    /// ([`LabelFilterLower::capability`] says why), so the half that
    /// exercises the mechanism here is the pushable line filter, which
    /// genuinely lowers today and genuinely returns `Equivalent`. The
    /// mechanism under test is the same one.
    #[test]
    fn an_equivalent_filter_lets_the_limit_lower_and_a_wider_one_does_not() {
        let b = bounds(Some(100));
        let config = PlanConfig::default();

        let equivalent = vec![
            LqlLink::Source,
            LqlLink::Pipe(stage(r#"|= "CONN_REFUSED""#)),
            LqlLink::Order,
            LqlLink::Limit(100),
            LqlLink::Emit,
        ];
        assert_eq!(
            plan(&equivalent, &b, &config)
                .parts
                .iter()
                .filter(|p| matches!(p, Part::Sql(_)))
                .count(),
            1,
            "a LogQL plan is one statement plus engine work in wave 1"
        );
        let lowering = fold(&equivalent, &b);
        assert!(lowering.rel.exact, "an equivalent link keeps `exact`");
        assert_eq!(
            lowering.how[3],
            Disposition::Lowered(Fidelity::Equivalent),
            "the Limit link lowers, so the request LIMIT enters the statement"
        );
        assert_eq!(lowering.rel.limit, Some(100), "the request LIMIT entered");
        let p = plan(&equivalent, &b, &config);
        let last = p
            .parts
            .iter()
            .rposition(|x| matches!(x, Part::Sql(_)))
            .expect("an SQL part");
        let Part::Sql(sp) = &p.parts[last] else {
            unreachable!()
        };
        assert_eq!(sp.issue, Issue::Once, "one statement, not a page loop");

        let wider = vec![
            LqlLink::Source,
            LqlLink::Pipe(stage(r#"|= ip("10.0.0.0/8")"#)),
            LqlLink::Order,
            LqlLink::Limit(100),
            LqlLink::Emit,
        ];
        let lowering = fold(&wider, &b);
        assert!(
            !lowering.rel.exact,
            "a residual dropping link clears `exact`"
        );
        assert_eq!(
            lowering.how[3],
            Disposition::Residual(ResidualReason::Blocked(BlockReason::NotExact)),
            "the Limit link refuses over a superset"
        );
        assert_eq!(lowering.rel.limit, None, "the request LIMIT did NOT enter");
        let p = plan(&wider, &b, &config);
        let last = p
            .parts
            .iter()
            .rposition(|x| matches!(x, Part::Sql(_)))
            .expect("an SQL part");
        let Part::Sql(sp) = &p.parts[last] else {
            unreachable!()
        };
        assert!(
            matches!(
                sp.issue,
                Issue::PerSeed(crate::compile::plan::Driver::Keyset { .. })
            ),
            "the same statement, issued once per page: {:?}",
            sp.issue
        );
    }

    /// The synthesised `Grouping` slot type is exercised, so the seed
    /// builders above cannot silently stop compiling against it.
    #[test]
    fn a_grouping_slot_is_part_of_the_accumulated_state() {
        let mut rel = seed_relation();
        assert!(rel.grouping.is_none());
        rel.grouping = Some(Grouping {
            keys: vec!["level".to_string()],
        });
        assert_eq!(rel.grouping.as_ref().map(|g| g.keys.len()), Some(1));
    }

    /// **T3 (issue #624, part 3d-3): the handoff cost bounds the text it
    /// stands for.** A fingerprint renders as `'<up to 39 digits>'` and
    /// `", "` (issue #399).
    #[test]
    fn handoff_cost_bounds_the_rendered_fingerprint_list() {
        use crate::compile::fold::Lang;
        for n in [0usize, 1, 2, 500] {
            let fps = vec![pulsus_model::Fingerprint::from_raw(u128::MAX).sql_literal(); n];
            let rendered = format!("fingerprint IN ({})", crate::logql::sql::fp_list(&fps));
            let cost = Lql::handoff_cost(n as u64);
            assert!(
                cost.text_bytes >= rendered.len() as u64,
                "n = {n}: {} bytes counted, {} rendered",
                cost.text_bytes,
                rendered.len()
            );
        }
    }
}
