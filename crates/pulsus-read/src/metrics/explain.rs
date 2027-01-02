//! What a request's explain says (issue #989 step 10): written here and
//! nowhere else, from what was decided and from the statements about to be
//! sent. The drivers hand a [`Trace`] each finished value; no function that
//! decides or renders is given one, so what is explained cannot change what
//! is sent.

use std::collections::BTreeSet;

use pulsus_language::statement::Statement as LanguageStatement;
use pulsus_promql::{InnerChart, PlanParams, QueryPlan, SelectorId, SelectorSpec};

use super::compile::{self, PqlShape, SelectorRead, SelectorReads};
use super::compiled::CompiledQuery;
use super::exec::{
    Decline, Fallback, HistScope, Limits, NODE_STAGE, NodeRows, Part, SelectorFetchPlan,
};
use super::render::Statement;
use super::rollup::Route;
use super::route::Route as Routing;
use super::series::{Found, Note, Taken};
use super::shape::{Reading, Shape, StagedNode, StagedNodes};
use super::stage::NodeDecline;
use crate::ReadError;
use crate::logql::explain::{ExplainStage, PlanExplain};
use crate::logql::plan::{RouteChoice, RoutingDecision};

/// Issue #914: the `undetermined` entry of a memory route `candidate`.
pub const MEMORY_ENTRY: &str =
    "memory: these statements are sent only if the memory route declines";

/// Issue #914: the `undetermined` entry of a run that stopped before its
/// concurrent fetch.
pub const STOPPED_ENTRY: &str = "statements after these depend on their rows";

/// Issue #914: the `undetermined` entry of selector `id`, whose statement's
/// rows decide what it sends next.
pub(super) fn selector_entry(id: SelectorId) -> String {
    format!("selector {id}: what it sends after this statement depends on its rows")
}

/// The stage of a selector's series.
const SERIES: &str = "series_resolution";
/// The stage of a selector's raw read.
const READ: &str = "sample_fetch";
/// The stage of a routed selector's read.
const PIECE: &str = "rollup_piece";
/// Issue #989 step P9: the note of a node pushed again raw.
const P9_NOTE: &str = "native histograms in the query: pushed again raw";

/// A request's explain while the request runs, and where a note is still
/// owed: the rows decide it, after the statement's stage is written (issue
/// #914, D8). There is none on a request that asked for no explain.
pub(super) struct Trace {
    out: PlanExplain,
    /// Each lookup's stage.
    lookups: Vec<(SelectorId, usize)>,
    /// Each routed read's stage, the window it is sent with and its raw one.
    pieces: Vec<(SelectorId, usize, [Window; 2])>,
    /// Each node's stage that reads one selector, at a level.
    levels: Vec<LevelStage>,
    /// How its reads are routed, once that is decided.
    planned: Option<PlannedReads>,
    /// Issue #1171: the traces of the query's charts, in the order they were
    /// read, which was before the rest.
    charts: Vec<Trace>,
}

/// A read's `(lo, hi]`, in milliseconds.
type Window = (i64, i64);

/// Which staging of a node it is.
#[derive(Clone, Copy)]
pub(super) enum Round<'s> {
    /// In stage P, its reads written under the request's scope.
    First(&'s HistScope),
    /// Step P9: a kept level node, pushed again raw.
    Raw,
}

impl Round<'_> {
    /// The plan a node is prepared, staged and read over.
    pub(super) fn plan<'q>(&self, cq: &'q CompiledQuery<'_>) -> &'q QueryPlan {
        match self {
            Round::First(_) => &cq.plan,
            Round::Raw => &cq.raw_plan,
        }
    }

    /// Whether a step of its nodes takes the bucket that holds it.
    pub(super) fn by_bucket(&self, cq: &CompiledQuery<'_>) -> bool {
        match self {
            Round::First(_) => cq.route.filled(),
            Round::Raw => false,
        }
    }
}

/// The stage of a node over one selector read at a level.
struct LevelStage {
    self_pos: usize,
    stage: usize,
    selector: SelectorId,
    /// What the level was read over.
    window: Window,
}

impl LevelStage {
    fn is_of(&self, node: &NodeRows) -> bool {
        self.self_pos == node.self_pos
    }
}

impl Trace {
    pub(super) fn new() -> Self {
        Trace {
            out: PlanExplain::new("metrics"),
            lookups: Vec::new(),
            pieces: Vec::new(),
            levels: Vec::new(),
            planned: None,
            charts: Vec::new(),
        }
    }

    /// Issue #1171: the trace of one chart, which begins with what it asks.
    pub(super) fn of_chart(chart: &InnerChart) -> Self {
        let mut trace = Trace::new();
        let moments = format!(
            "first {} ms, last {} ms, step {}",
            chart.start_ms,
            chart.end_ms,
            super::rollup::duration_text(chart.step_ms)
        );
        trace.stage("inner_chart", chart.expr.to_string(), Some(moments));
        trace
    }

    /// Issue #1171: `chart` was read, whether or not it came to its end.
    pub(super) fn join(&mut self, chart: Trace) {
        self.charts.push(chart);
    }

    /// The explain of a request that ran to its end: that of each chart, in
    /// the order they were read, then the rest's. The answer came from a
    /// rollup if one of them did, and there is one routing for all of them.
    pub(super) fn finish(self) -> PlanExplain {
        let (mut out, planned) = self.joined();
        if let Some(planned) = planned {
            out.set_routing(planned.decision());
        }
        out
    }

    fn joined(self) -> (PlanExplain, Option<PlannedReads>) {
        let (mut out, mut planned) = (PlanExplain::new("metrics"), None);
        // Each chart must have come to its fetch, and the rest.
        out.fetch_started = true;
        let rest = (self.out, self.planned);
        let charts = self.charts.into_iter().map(Trace::joined);
        for (part, reads) in charts.chain([rest]) {
            out.stages.extend(part.stages);
            out.plans.extend(part.plans);
            out.undetermined.extend(part.undetermined);
            out.rollup |= part.rollup;
            out.fetch_started &= part.fetch_started;
            planned = PlannedReads::both(planned, reads);
        }
        (out, planned)
    }

    /// Issue #914: the explain of an explain-only run, which stops at the
    /// first statements it would send: `listed` when it would send any,
    /// `memory` when the memory route might answer instead.
    pub(super) fn finish_unsent(self, memory: bool, listed: bool) -> PlanExplain {
        let mut out = self.finish();
        let mut first = Vec::new();
        if memory {
            first.push(MEMORY_ENTRY.to_string());
        }
        if !out.fetch_started && listed {
            first.push(STOPPED_ENTRY.to_string());
        }
        out.undetermined.splice(0..0, first);
        out
    }

    /// Writes a stage, and says where it stands.
    fn stage(&mut self, name: &'static str, sql: impl Into<String>, note: Option<String>) -> usize {
        self.out.push(name, sql, note);
        self.out.stages.len() - 1
    }

    /// A statement of a language that is asked through PromQL.
    pub(super) fn language(&mut self, stage: &'static str, statement: &LanguageStatement) {
        let parameters: Vec<String> = statement
            .parameters
            .iter()
            .map(|(name, value)| format!("{name} = {value}"))
            .collect();
        let note = Some(parameters.join("\n"));
        self.stage(stage, statement.sql.clone(), note);
    }

    /// Issue #914: the routing decision, from the planned reads; issue #18
    /// (D9): the lattice, before the reads' stages. A filled step takes its
    /// bucket's value.
    pub(super) fn routed(&mut self, route: &Routing) {
        self.planned = Some(PlannedReads::of(route));
        if let Some(note) = lattice_note(route) {
            self.stage("rollup_lattice", String::new(), Some(note));
            self.out.rollup = route.filled();
        }
    }

    /// Issue #810 (D9): the query was read and evaluated raw.
    pub(super) fn evaluated_raw(&mut self) {
        self.out.rollup = false;
    }

    /// Issue #549: the aggregates [`super::stage::Stage::of`] keeps from the
    /// database.
    pub(super) fn not_offered(&mut self, reasons: impl IntoIterator<Item = NodeDecline>) {
        for reason in reasons {
            self.stage(
                NODE_STAGE,
                format!("declined: {reason:?}"),
                Some("issue #579: this node is evaluated over the sample fetch".to_string()),
            );
        }
    }

    /// Issue #980 part 3: selector's list as of now, its window ending
    /// later.
    pub(super) fn listed_as_of_now(&mut self, series: usize) {
        self.stage(
            SERIES,
            format!("label cache: {series} matching series (end after now)"),
            None,
        );
    }

    /// Issue #914 (D8): `id`'s lookup, before it is sent.
    pub(super) fn lookup(&mut self, id: SelectorId, stmt: &Statement) {
        let stage = self.stage(SERIES, stmt.sql(), None);
        self.lookups.push((id, stage));
    }

    /// What `id`'s lookup found, led by why the cache could not list it.
    pub(super) fn looked_up(
        &mut self,
        id: SelectorId,
        why: &super::labels::FallbackReason,
        found: &Found,
    ) {
        let (_, stage) = settle(&mut self.lookups, |(of, _)| *of == id);
        let note = match found {
            Found::Failed(e) => format!("lookup failed: read with the lookup inside ({e})"),
            Found::Nothing => "no series: read with the lookup inside".to_string(),
            Found::Over(most) => format!("over {most} series: read with the lookup inside"),
            Found::Listed(pairs) => format!("label lookup: {} series", pairs.len()),
        };
        self.out.stages[stage].note = Some(format!("{why:?}; {note}"));
    }

    /// How many series a node's lookup found (issue #989 step P8a).
    pub(super) fn numbered(
        &mut self,
        id: SelectorId,
        why: Option<&super::labels::FallbackReason>,
        series: usize,
    ) {
        let (_, stage) = settle(&mut self.lookups, |(of, _)| *of == id);
        let why = why.map_or(String::new(), |why| format!("{why:?}; "));
        self.out.stages[stage].note = Some(format!("{why}label lookup: {series} series"));
    }

    /// Where a selector's series come from: why an excluded name reads
    /// nothing, the cache's fan-out, or a concrete name's note (issue #980
    /// part 2: a looked-up selector's stage is the lookup's). A selector
    /// read by the label index is told by its shape.
    pub(super) fn series(&mut self, plan: &QueryPlan, taken: &Taken<'_>, limits: &Limits<'_>) {
        let (text, note) = match taken {
            Taken::Excluded => (
                "name matchers exclude the selector's concrete metric name (empty result)"
                    .to_string(),
                None,
            ),
            // Its lookup, if it has one, has its stage already.
            Taken::ByIndex(_) | Taken::LookedUp(_) => return,
            Taken::Groups(groups) => (
                format!(
                    "label cache: {} matching series across {} metric names \
                     (name-less selector fan-out, cap {})",
                    groups.series_len(),
                    groups.names_len(),
                    limits.max_metric_fanout()
                ),
                None,
            ),
            Taken::Concrete { series, .. } => match series.note() {
                Note::LookupStaged => return,
                Note::Listed(n) => (format!("label cache: {n} matching series"), None),
                Note::Fallback { reason, inside } => {
                    let inside = inside
                        .map(|why| format!("; lookup inside: {why}"))
                        .unwrap_or_default();
                    let cap = limits.info_guard(&plan.selectors[series.id()]).map_or_else(
                        String::new,
                        |cap| {
                            format!(
                                "; issue #904 part 5: info() cardinality cap {cap}, \
                                 checked inside the sample statement"
                            )
                        },
                    );
                    (
                        "label lookup: made inside a statement below".to_string(),
                        Some(format!("{reason:?}{cap}{inside}")),
                    )
                }
            },
        };
        self.stage(SERIES, text, note);
    }

    /// What stage P reads the selector as: the statement that names the
    /// label index's series, or the level it is routed to.
    pub(super) fn shape(&mut self, cq: &CompiledQuery<'_>, shape: &Shape<'_, '_>) {
        let Shape::IndexRead(by_index) = shape else {
            if let Some((id, route)) = shape.route() {
                self.stage(
                    "rollup_route",
                    String::new(),
                    Some(route_note(&cq.plan.selectors[id], route, &cq.plan.params)),
                );
            }
            return;
        };
        self.stage(
            SERIES,
            format!(
                "label index: read in the sample statement (name-less selector, cap {})",
                by_index.cap
            ),
            None,
        );
    }

    /// A selector's raw read: its own, or in place of a declined node. A
    /// routed one's stage is written when it is sent
    /// ([`Trace::routed_reads`]).
    pub(super) fn raw_read(&mut self, read: &SelectorFetchPlan) {
        self.out.stages.extend(read_stages(read));
    }

    /// A node declined: while it was staged, or by its rows.
    pub(super) fn declined(&mut self, why: &Decline) {
        self.stage(why.stage, why.reason, Some(why.note.to_string()));
    }

    /// A staged node: its statement, if it has one, after its stages.
    pub(super) fn node(&mut self, round: Round<'_>, stages: Option<String>, node: &StagedNode) {
        let Some(stmt) = node.statement() else {
            return;
        };
        let reading = &node.reading;
        let sent = match round {
            Round::First(_) => tables_note(stmt, reading),
            Round::Raw => Some(P9_NOTE.to_string()),
        };
        let stage = self.stage(NODE_STAGE, stmt.sql(), joined(stages, sent));
        if let (Some(_), [(selector, Fallback::Routed(read))]) =
            (reading.built, &reading.fallbacks[..])
        {
            // One at a time, and none kept empty: no more than is owed.
            self.levels.reserve_exact(1);
            self.levels.push(LevelStage {
                self_pos: node.self_pos,
                stage,
                selector: *selector,
                window: reading.push.grid.served(read.place.window),
            });
        }
    }

    /// The first statements, before any is sent: each selector's plan
    /// (issue #548), each routed read's stage (issue #914, D8), and the
    /// selectors and nodes whose rows decide what is sent next.
    pub(super) fn first_reads(
        &mut self,
        cq: &CompiledQuery<'_>,
        reads: &[SelectorFetchPlan],
    ) -> Result<(), ReadError> {
        let (nodes, params) = (&cq.nodes, &cq.route.read_grid);
        for shape in compile::plan_shapes(&cq.plan, &self.selector_reads(reads, nodes), params)? {
            self.out.push_plan(shape);
        }
        self.out.fetch_started = true;
        self.routed_reads(reads.iter().enumerate());
        for (id, read) in reads.iter().enumerate() {
            if read.statements().any(|s| s.then().decides()) {
                self.out.undetermined.push(selector_entry(id));
            }
        }
        // P4a2, step 9a: a node with no statement leaves nothing open.
        for node in nodes.iter() {
            if let Some(stmt) = node.statement()
                && let Some(entry) = super::render::continuation_entry(node.self_pos, stmt.then())
            {
                self.out.undetermined.push(entry);
            }
        }
        Ok(())
    }

    /// Issue #548: what the statements about to be sent read of each
    /// selector raw. A read is recorded only where a statement is sent, and
    /// none of a level's.
    fn selector_reads(&self, reads: &[SelectorFetchPlan], nodes: &StagedNodes) -> SelectorReads {
        let mut out = SelectorReads::empty();
        let mut read = |selector, shape| out.push(SelectorRead { selector, shape });
        for (id, plan) in reads.iter().enumerate() {
            let routed = matches!(plan, SelectorFetchPlan::Rollup(_));
            if !routed && plan.statements().next().is_some() {
                read(id, PqlShape::Samples);
            }
        }
        for node in nodes.iter().filter(|node| node.statement().is_some()) {
            // The runs of a node over one selector are its answer; a pair's
            // two reads are each told as samples (step P8b).
            let node_of_one = (node.reading.fallbacks.len() == 1).then_some(node.self_pos);
            for (id, side) in &node.reading.fallbacks {
                if !matches!(side, Fallback::Routed(_)) {
                    let shape = match node_of_one {
                        Some(at) => PqlShape::GroupedRuns { node: Some(at) },
                        None => PqlShape::Samples,
                    };
                    read(*id, shape);
                }
            }
        }
        out
    }

    /// Issue #914 (D8): the stage of each routed read about to be sent; its
    /// note, which its rows decide, after ([`Trace::routed_reply`]).
    pub(super) fn routed_reads<'r>(
        &mut self,
        reads: impl Iterator<Item = (SelectorId, &'r SelectorFetchPlan)>,
    ) {
        for (id, read) in reads {
            if let SelectorFetchPlan::Rollup(read) = read {
                let stage = self.stage(PIECE, read.sql.sql(), None);
                self.pieces
                    .push((id, stage, [read.window, read.raw_window]));
            }
        }
    }

    /// A routed read's rows: read at its level, up to the point `built`; or
    /// raw. D6: a selector read at a level marks the answer `rollup`. One read
    /// raw counted histograms, so the query is evaluated raw and never marked.
    pub(super) fn routed_reply(
        &mut self,
        cq: &CompiledQuery<'_>,
        id: SelectorId,
        built: Option<i64>,
    ) {
        let (_, stage, [window, (lo, hi)]) = settle(&mut self.pieces, |(of, ..)| *of == id);
        self.out.stages[stage].note = Some(match built {
            Some(built) => served_note(cq, id, window, built),
            None => format!("native histograms: read raw ({lo}, {hi}]"),
        });
        self.out.rollup |= built.is_some();
    }

    /// Issue #904 part 4: the listed reads sent as one statement, whose
    /// stage takes the place of theirs. Reads are merged all or none, so
    /// every raw read's stage goes; no later note is owed one yet.
    pub(super) fn combined(&mut self, reads: usize, stmt: &Statement) {
        debug_assert!(self.pieces.is_empty() && self.levels.is_empty());
        self.out.stages.retain(|stage| stage.name != READ);
        self.stage(
            "combined_read",
            stmt.sql(),
            Some(format!(
                "issue #904 part 4: {reads} listed reads in one statement"
            )),
        );
    }

    /// A node that keeps its answer: what its level served up to `built`, of
    /// an instant's one selector. Issue #810 (D6): a node with a side read at
    /// a level (`at_level`) marks the answer `rollup` whatever rows it
    /// returned.
    pub(super) fn kept(
        &mut self,
        cq: &CompiledQuery<'_>,
        node: &NodeRows,
        built: Option<i64>,
        at_level: bool,
    ) {
        if let Some(built) = built
            && self.levels.iter().any(|level| level.is_of(node))
        {
            let level = settle(&mut self.levels, |level| level.is_of(node));
            let served = served_note(cq, level.selector, level.window, built);
            let note = &mut self.out.stages[level.stage].note;
            *note = joined(note.take(), Some(served));
        }
        self.out.rollup |= at_level;
    }

    /// Issue #810 (addendum r6): a routed selector's read made again raw,
    /// over `(lo, hi]`.
    pub(super) fn read_again(&mut self, sql: String, (lo, hi): (i64, i64)) {
        self.stage(
            PIECE,
            sql,
            Some(format!("native histograms: read again raw ({lo}, {hi}]")),
        );
    }
}

/// Takes the stage whose note is now decided out of those still `owed` one.
/// The driver writes a stage before it sends, so it is there. The list's
/// memory goes with its last stage.
fn settle<Owed>(owed: &mut Vec<Owed>, is_it: impl Fn(&Owed) -> bool) -> Owed {
    let place = owed.iter().position(is_it);
    let stage = owed.swap_remove(place.expect("a stage written before its note"));
    if owed.is_empty() {
        *owed = Vec::new();
    }
    stage
}

/// What a level served a selector: its column, the window its read was sent
/// with, and the built point the rows observed.
fn served_note(cq: &CompiledQuery<'_>, id: SelectorId, (lo, hi): Window, built: i64) -> String {
    let Some(super::grouped::Arm::Level(level)) = cq.route.arms.get(&id) else {
        unreachable!("a selector read at a level is routed to one");
    };
    let column = super::rollup::column_of(level.use_);
    format!(
        "{}.{column} served ({lo}, {hi}], built to {built}",
        level.table
    )
}

/// The stages of the statements a selector's raw read sends. A read in
/// chunks sends one text over and over but for the series it names, so the
/// first is written and its note says how many more there are. A routed
/// read's stage is written when it is sent.
fn read_stages(read: &SelectorFetchPlan) -> Vec<ExplainStage> {
    let (told, note) = match read {
        SelectorFetchPlan::Rollup(_) => return Vec::new(),
        SelectorFetchPlan::Chunks {
            sqls, labels_by_fp, ..
        } => {
            let note = (sqls.len() > 1).then(|| {
                format!(
                    "(+{} more chunks like this one, {} fingerprints total)",
                    sqls.len() - 1,
                    labels_by_fp.len()
                )
            });
            (1, note)
        }
        _ => (usize::MAX, None),
    };
    let mut stages: Vec<ExplainStage> = read
        .parts()
        .take(told)
        .map(|(part, stmt)| ExplainStage {
            name: match part {
                Part::Samples => READ,
                Part::Histograms => "hist_sample_fetch",
            },
            sql: stmt.sql().to_string(),
            note: None,
        })
        .collect();
    if let Some(first) = stages.first_mut() {
        first.note = note;
    }
    stages
}

/// Two parts of a stage's note, the one after the other.
fn joined(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(first), Some(second)) => Some(format!("{first}; {second}")),
        (first, second) => first.or(second),
    }
}

/// The tables sent beside a node's statement, as the statement names them,
/// each with the rows sent in it; `None` with no table.
fn tables_note(stmt: &Statement, reading: &Reading) -> Option<String> {
    let series = &reading.push.series;
    let tables: Vec<String> = stmt
        .table_sides()
        .map(|(leaf, name)| {
            format!(
                "{} ({} rows)",
                name.as_str(),
                series.of_table(name).rows(leaf)
            )
        })
        .collect();
    let as_what = match tables.len() {
        1 => "as an external table",
        _ => "as external tables",
    };
    Some(format!(
        "the series are sent beside the statement {as_what}: {}",
        tables.join(", ")
    ))
}

/// Issue #18, D9: the `rollup_lattice` stage's note, of a query read at a
/// lattice: a filled one reads its own buckets.
fn lattice_note(route: &Routing) -> Option<String> {
    let (_, lattice) = route.lattice.as_ref()?;
    let width = super::rollup::duration_text(lattice.width);
    let (g0, gu) = (route.read_grid.start_ms, route.read_grid.end_ms);
    Some(if route.filled() {
        format!("lattice {width} from {g0} to {gu}, each step takes the bucket that holds it")
    } else {
        format!("lattice {width} on the request's steps")
    })
}

/// How the reads of a query, or of one of its charts, are routed, each
/// selector's by its arm.
struct PlannedReads {
    /// There are rollup levels.
    levels: bool,
    /// The request's range selects one.
    width: bool,
    /// The widths of the levels that routed selectors read.
    widths: BTreeSet<i64>,
    /// How many selectors read a level, and how many there are.
    routed: usize,
    selectors: usize,
    /// They are read at the level's bucket ends.
    lattice: bool,
}

impl PlannedReads {
    fn of(route: &Routing) -> Self {
        PlannedReads {
            levels: route.levels.is_some(),
            width: route.width.is_some(),
            widths: super::route::level_routes(&route.arms)
                .map(|level| level.res_ms)
                .collect(),
            routed: route.routed,
            selectors: route.arms.len(),
            lattice: route.lattice.is_some(),
        }
    }

    /// Issue #1171: the reads of two parts of a query.
    fn both(one: Option<Self>, other: Option<Self>) -> Option<Self> {
        let (one, other) = match (one, other) {
            (Some(one), Some(other)) => (one, other),
            (one, other) => return one.or(other),
        };
        Some(PlannedReads {
            levels: one.levels || other.levels,
            width: one.width || other.width,
            widths: &one.widths | &other.widths,
            routed: one.routed + other.routed,
            selectors: one.selectors + other.selectors,
            lattice: one.lattice || other.lattice,
        })
    }

    /// Issue #914: the routing decision: the level widths the routed
    /// selectors read, never the request's width.
    fn decision(self) -> RoutingDecision {
        let raw = |reason: &str| RoutingDecision {
            chosen: RouteChoice::Raw,
            reason: reason.to_string(),
        };
        if !self.levels {
            return raw("no rollup levels");
        }
        let widths: Vec<String> = self.widths.iter().map(i64::to_string).collect();
        let widths = widths.join(", ");
        let suffix = if self.lattice {
            ", read at its bucket ends"
        } else {
            ""
        };
        let rollup = |reason: String| RoutingDecision {
            chosen: RouteChoice::Rollup,
            reason,
        };
        match self.routed {
            0 if self.width => raw("no selector reads a level"),
            0 => raw("no rollup level serves the request"),
            routed if routed == self.selectors => {
                rollup(format!("level {widths} ms for every selector{suffix}"))
            }
            routed => rollup(format!(
                "level {widths} ms for {routed} of {} selectors; the rest raw{suffix}",
                self.selectors
            )),
        }
    }
}

/// Issue #18 part B: a routed selector's `rollup_route` note.
fn route_note(sel: &SelectorSpec, route: &Route, params: &PlanParams) -> String {
    let mut range = sel
        .range_ms
        .map_or_else(|| "none".to_string(), super::rollup::duration_text);
    if let Some(written) = sel.range_ms.and_then(|read_ms| sel.written_from(read_ms)) {
        range = format!(
            "{range} (asked {})",
            super::rollup::promql_duration_text(written)
        );
    }
    format!(
        "{}, use {:?}, step {}, range {range}",
        route.table,
        route.use_,
        super::rollup::duration_text(params.step_ms)
    )
}

#[cfg(test)]
mod tests {
    use super::super::exec::verdict_tests::homes;

    /// A file of `metrics/`, its tests left out.
    fn product(text: &str) -> &str {
        text.find("\nmod tests {").map_or(text, |at| &text[..at])
    }

    /// The other half of T12 (issue #1044), which the server's encoder has: a
    /// language's stage has the name of its member, whichever it is.
    #[test]
    fn a_languages_stage() {
        let parameters = [("tenant", "t1"), ("match_0", "a = b")]
            .map(|(name, value)| (name.to_owned(), value.to_owned()));
        let statement = super::LanguageStatement {
            sql: "SELECT 1".to_owned(),
            parameters: parameters.to_vec(),
        };
        let mut trace = super::Trace::new();
        trace.language("test", &statement);
        let explain = trace.finish_unsent(false, true);
        let stages: Vec<_> = explain
            .stages
            .iter()
            .map(|stage| (stage.name, stage.sql.as_str(), stage.note.as_deref()))
            .collect();
        let note = "tenant = t1\nmatch_0 = a = b";
        assert_eq!(stages, [("test", "SELECT 1", Some(note))]);
        assert_eq!(explain.undetermined, [super::STOPPED_ENTRY]);
    }

    /// **U10-1** (issue #989 step 10): what explain says is written in this
    /// module alone, by a [`super::Trace`] that only the drivers are given;
    /// each finished value is handed to it in one place; and each stage's
    /// name is spelled once.
    #[test]
    fn u10_1_the_explain_has_one_writer() {
        let explain = product(include_str!("explain.rs"));
        let exec = product(include_str!("exec.rs"));
        let series = product(include_str!("series.rs"));
        let compile = product(include_str!("compile.rs"));
        let sample = product(include_str!("render/sample.rs"));
        let language = product(include_str!("language.rs"));
        let others = [
            ("exec.rs", exec),
            ("series.rs", series),
            ("shape.rs", product(include_str!("shape.rs"))),
            ("compile.rs", compile),
            ("compiled.rs", product(include_str!("compiled.rs"))),
            ("route.rs", product(include_str!("route.rs"))),
            ("rollup.rs", product(include_str!("rollup.rs"))),
            ("dispatch.rs", product(include_str!("dispatch.rs"))),
            ("language.rs", language),
        ];
        let mut failures = Vec::new();
        for (file, text) in others {
            for what in [
                "PlanExplain::new(",
                "ExplainStage",
                ".push_plan(",
                ".set_routing(",
                ".undetermined.",
                ".fetch_started",
                "explain.stages",
                "SelectorRead {",
                "SelectorReads::",
            ] {
                // `compile.rs` defines a selector's read.
                let own = usize::from(file == "compile.rs" && what == "SelectorRead {");
                let times = text.matches(what).count();
                if times != own {
                    failures.push(format!("{file}: `{what}` {times} times, want {own}"));
                }
            }
        }
        // The drivers, and nothing that decides or renders.
        let given: Vec<String> = homes(exec, "&mut Trace");
        let drivers = [
            "query_inner",
            "query_inner_facts",
            "read_charts",
            "read_and_evaluate",
            "read_filled",
            "read_selectors",
            "continue_reads",
            "stage_first",
            "stage_round",
            "stage_raw_again",
            "decline_node",
            "take_reply",
            "take_fallbacks",
        ];
        if given != drivers {
            failures.push(format!("given a trace: {given:?}"));
        }
        // Each finished value, handed over where it is finished.
        for (text, call, want) in [
            (exec, "trace.routed(", &["read_and_evaluate"][..]),
            (exec, "trace.evaluated_raw(", &["read_and_evaluate"]),
            (exec, "Trace::of_chart(", &["read_charts"]),
            (exec, "whole.join(", &["read_charts"]),
            (language, "trace.language(", &["each"]),
            (
                exec,
                "trace.not_offered(",
                &["read_selectors", "continue_reads"],
            ),
            (series, "trace.listed_as_of_now(", &["split"]),
            // Statement 1, and a range node's two lookups (step P8a).
            (series, "trace.lookup(", &["split"; 3]),
            (series, "trace.numbered(", &["found"]),
            (series, "trace.looked_up(", &["split"]),
            (series, "Found::of(", &["split"]),
            (exec, "trace.series(", &["read_selectors"]),
            (exec, "trace.shape(cq", &["read_selectors"]),
            (
                exec,
                "trace.raw_read(",
                &["read_selectors", "stage_round", "decline_node"],
            ),
            (exec, "trace.node(", &["stage_round"]),
            (exec, "trace.declined(", &["stage_round", "decline_node"]),
            (exec, "trace.first_reads(", &["read_selectors"]),
            (exec, "continuation_entry(", &[]),
            (explain, "continuation_entry(", &["first_reads"]),
            // Decided elsewhere, and read here: whether a lattice is filled.
            (exec, "route.filled()", &["read_and_evaluate"]),
            (
                explain,
                "route.filled()",
                &["by_bucket", "routed", "lattice_note"],
            ),
            (exec, "accepted.until_ms", &[]),
            (explain, "accepted.until_ms", &[]),
            (explain, "sel.written_from(", &["route_note"]),
            (explain, "Arm::Level(", &["served_note"]),
            (explain, "level_routes(", &["of"]),
            (explain, "route.routed", &["of"]),
            // The window told is the one sent.
            (explain, "routed_window(", &[]),
            (explain, "place.window", &["node"]),
            // A raw read is told in one way, wherever it goes.
            (explain, "read_stages(read)", &["raw_read"]),
            // Which tables a read's plan names, and as what.
            (compile, "PqlShape::Samples =>", &["tables"]),
            (compile, "shape.tables()", &["also_reads", "seed_relation"]),
            (compile, "PqlSource(METRIC", &[]),
            // Which of a split fan-out's statements is which.
            (sample, "histograms: Some(", &["multi_statements"]),
            // A routed read is told apart from a raw one.
            (
                explain,
                "SelectorFetchPlan::Rollup(",
                &["selector_reads", "routed_reads", "read_stages"],
            ),
            (exec, "trace.routed_reads(", &["continue_reads"]),
            (exec, "trace.routed_reply(", &["take_reply"]),
            (exec, "trace.combined(", &["read_selectors"]),
            (exec, "trace.kept(", &["continue_reads"]),
            (exec, "trace.read_again(", &["continue_reads"]),
        ] {
            let got = homes(text, call);
            if got != want {
                failures.push(format!("`{call}`: {got:?}, want {want:?}"));
            }
        }
        for name in [
            "inner_chart",
            "rollup_lattice",
            "rollup_route",
            "rollup_piece",
            "series_resolution",
            "sample_fetch",
            "hist_sample_fetch",
            "combined_read",
        ] {
            let quoted = format!("\"{name}\"");
            let times: Vec<usize> = others
                .iter()
                .map(|(_, text)| text)
                .chain([&explain])
                .map(|text| text.matches(&quoted).count())
                .collect();
            if times.iter().sum::<usize>() != 1 || times[times.len() - 1] != 1 {
                failures.push(format!("{quoted}: {times:?}, want once, in explain.rs"));
            }
        }
        assert!(failures.is_empty(), "U10-1:\n{}", failures.join("\n"));
    }
}
