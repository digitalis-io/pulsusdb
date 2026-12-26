//! What a request's explain says (issue #989 step 10): written here and
//! nowhere else, from what was decided and from the statements about to be
//! sent. The drivers hand a [`Trace`] each finished value; no function that
//! decides or renders is given one, so what is explained cannot change what
//! is sent.

use pulsus_promql::{PlanParams, QueryPlan, SelectorId, SelectorSpec};

use super::compile::{self, PqlShape, SelectorRead, SelectorReads};
use super::compiled::CompiledQuery;
use super::exec::{
    Decline, Fallback, HistScope, Limits, NODE_STAGE, NodeRows, Part, ReadMix, Rows,
    SelectorFetchPlan,
};
use super::render::Statement;
use super::rollup::Route;
use super::route::Route as Routing;
use super::series::{Found, Note, Taken};
use super::shape::{Shape, StagedKind, StagedNode, StagedNodes};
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
/// The stage of a grouped instant's statement (step 9b-3).
const INSTANT_STAGE: &str = "grouped_fetch";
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
    /// Each level instant's stage, by its node's place, and the window it is
    /// sent with. Both places are held in half a word: a query has one of
    /// these a node, held while its rows are read.
    levels: Vec<(u32, u32, Window)>,
    /// Issue #989 step P2: each node asked for its verdict, by its place,
    /// and where the stages of the reads it is answered from then go.
    asked: Vec<(usize, usize)>,
    /// The selectors read by a recorded fallback from the start
    /// ([`Trace::read_instead`]).
    unwritten: Vec<SelectorId>,
}

/// A read's `(lo, hi]`, in milliseconds.
type Window = (i64, i64);

/// How a node declined while it is staged reads a selector.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Instead {
    /// As the selector alone is read.
    Own,
    /// By the node's recorded fallback.
    Fallback,
}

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
}

impl Trace {
    pub(super) fn new() -> Self {
        Trace {
            out: PlanExplain::new("metrics"),
            lookups: Vec::new(),
            pieces: Vec::new(),
            levels: Vec::new(),
            asked: Vec::new(),
            unwritten: Vec::new(),
        }
    }

    /// The explain of a request that ran to its end.
    pub(super) fn finish(self) -> PlanExplain {
        self.out
    }

    /// Issue #914: the explain of an explain-only run, which stops at the
    /// first statements it would send: `listed` when it would send any,
    /// `memory` when the memory route might answer instead.
    pub(super) fn finish_unsent(mut self, memory: bool, listed: bool) -> PlanExplain {
        let mut first = Vec::new();
        if memory {
            first.push(MEMORY_ENTRY.to_string());
        }
        if !self.out.fetch_started && listed {
            first.push(STOPPED_ENTRY.to_string());
        }
        self.out.undetermined.splice(0..0, first);
        self.out
    }

    /// Writes a stage, and says where it stands.
    fn stage(&mut self, name: &'static str, sql: impl Into<String>, note: Option<String>) -> usize {
        self.out.push(name, sql, note);
        self.out.stages.len() - 1
    }

    /// Issue #914: the routing decision, from the planned reads; issue #18
    /// (D9): the lattice, before the reads' stages. A filled step takes its
    /// bucket's value.
    pub(super) fn routed(&mut self, route: &Routing) {
        self.out.set_routing(routing_decision(route));
        if let Some(note) = lattice_note(route) {
            self.stage("rollup_lattice", String::new(), Some(note));
            self.out.rollup = route.filled();
        }
    }

    /// Issue #810 (D9): the query was read and evaluated raw.
    pub(super) fn evaluated_raw(&mut self) {
        self.out.rollup = false;
    }

    /// Issue #549: the aggregate nodes not offered to the database.
    pub(super) fn not_offered(&mut self, reasons: impl Iterator<Item = impl std::fmt::Debug>) {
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

    /// Where a selector's series come from: why an excluded name reads
    /// nothing, the cache's fan-out, or a concrete name's note (issue #980
    /// part 2: a looked-up selector's stage is the lookup's). A selector
    /// read by the label index is told by its shape.
    pub(super) fn series(&mut self, plan: &QueryPlan, taken: &Taken<'_, '_>, limits: &Limits<'_>) {
        let (text, note) = match taken {
            Taken::Excluded => (
                "name matchers exclude the selector's concrete metric name (empty result)"
                    .to_string(),
                None,
            ),
            Taken::ByIndex(_) => return,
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
                Note::Fallback {
                    sql,
                    reason,
                    inside,
                } => {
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
                    (sql.to_string(), Some(format!("{reason:?}{cap}{inside}")))
                }
            },
        };
        self.stage(SERIES, text, note);
    }

    /// What stage P reads the selector as: the statement that names the
    /// label index's series, or the level it is routed to.
    pub(super) fn shape(&mut self, cq: &CompiledQuery<'_>, shape: &Shape<'_, '_>) {
        let (by_index, inside) = match shape {
            Shape::IndexRead(by_index) => (by_index, "sample"),
            Shape::IndexPush { by_index, .. } => (by_index, "pushed"),
            _ => {
                if let Some((id, route)) = shape.route() {
                    self.stage(
                        "rollup_route",
                        String::new(),
                        Some(route_note(&cq.plan.selectors[id], route, &cq.plan.params)),
                    );
                }
                return;
            }
        };
        self.stage(
            SERIES,
            format!(
                "label index: read in the {inside} statement (name-less selector, cap {})",
                by_index.cap
            ),
            None,
        );
    }

    /// A selector's own read. A routed one's stage is written when it is
    /// sent ([`Trace::routed_reads`]).
    pub(super) fn own_read(&mut self, read: &SelectorFetchPlan) {
        self.out.stages.extend(read_stages(read, true));
    }

    /// A node declined: while it was staged, or by its rows.
    pub(super) fn declined(&mut self, why: &Decline) {
        self.stage(why.stage, why.reason, Some(why.note.to_string()));
    }

    /// Selector `id`'s read of a node declined while it was staged. The
    /// first round writes no stage, and no plan, for a node's recorded
    /// fallback.
    pub(super) fn read_instead(
        &mut self,
        round: Round<'_>,
        id: SelectorId,
        how: Instead,
        read: &SelectorFetchPlan,
    ) {
        match (how, round) {
            (Instead::Own, _) => self.own_read(read),
            (Instead::Fallback, Round::Raw) => self.fallback(read),
            (Instead::Fallback, Round::First(_)) => self.unwritten.push(id),
        }
    }

    /// The read a declined node's selector takes by its recorded fallback.
    pub(super) fn fallback(&mut self, read: &SelectorFetchPlan) {
        self.out.stages.extend(fallback_stages(read));
    }

    /// A staged node: its statement, if it has one.
    pub(super) fn node(&mut self, round: Round<'_>, node: &StagedNode) {
        let Some(stmt) = node.statement() else {
            return;
        };
        let name = match &node.kind {
            StagedKind::Instant { .. } | StagedKind::Mem { .. } => INSTANT_STAGE,
            StagedKind::Range { .. } => NODE_STAGE,
        };
        let note = match round {
            Round::First(_) => tables_note(stmt, &node.kind),
            Round::Raw => Some(P9_NOTE.to_string()),
        };
        let stage = self.stage(name, stmt.sql(), note);
        if let StagedKind::Instant {
            level: Some(level), ..
        } = &node.kind
        {
            // One at a time, and none kept empty: no more than is owed.
            self.levels.reserve_exact(1);
            let window = level.place.window;
            self.levels
                .push((node.self_pos as u32, stage as u32, window));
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
            if !routed && plan.statements().next().is_some() && !self.unwritten.contains(&id) {
                read(id, PqlShape::Samples);
            }
        }
        for node in nodes.iter().filter(|node| node.statement().is_some()) {
            let runs = PqlShape::GroupedRuns {
                node: node.self_pos,
            };
            match &node.kind {
                StagedKind::Instant { level: Some(_), .. } => {}
                StagedKind::Instant { push, level: None } => read(push.selector, runs),
                StagedKind::Mem { shape, .. } => read(shape.selector, runs),
                StagedKind::Range { fallbacks, .. } => {
                    for (id, side) in fallbacks {
                        if !matches!(side, Fallback::Routed(_)) {
                            read(*id, PqlShape::Samples);
                        }
                    }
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

    /// Issue #904 part 4: the listed reads sent as one statement.
    pub(super) fn combined(&mut self, reads: usize, stmt: &Statement) {
        self.stage(
            "combined_read",
            stmt.sql(),
            Some(format!(
                "issue #904 part 4: {reads} listed reads in one statement"
            )),
        );
    }

    /// P4a2: the listed reads sent after their nodes' first statements.
    pub(super) fn follow_ups<'s>(&mut self, stmts: impl Iterator<Item = &'s Statement>) {
        for stmt in stmts {
            self.stage(
                INSTANT_STAGE,
                stmt.sql(),
                Some("sent: every group has one member".to_string()),
            );
        }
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
        if let (Rows::Instant { push, .. }, Some(built)) = (&node.rows, built) {
            let (_, stage, window) =
                settle(&mut self.levels, |(at, ..)| *at as usize == node.self_pos);
            self.out.stages[stage as usize].note =
                Some(served_note(cq, push.selector, window, built));
        }
        self.out.rollup |= at_level;
    }

    /// Issue #989 step P2: a node asked for its verdict.
    pub(super) fn verdict(&mut self, self_pos: usize, why: &Decline, stmt: &Statement) {
        self.declined(why);
        let stage = self.stage("match_verdict", stmt.sql(), None);
        self.asked.push((self_pos, stage + 1));
    }

    /// A read of a node whose verdict found nothing: its stage goes right
    /// after the node's own, before the later nodes'.
    pub(super) fn after_verdict(&mut self, self_pos: usize, read: &SelectorFetchPlan) {
        let asked = self.asked.iter().find(|(node, _)| *node == self_pos);
        let (_, at) = *asked.expect("a verdict's own stage");
        let stages = fallback_stages(read);
        let added = stages.len();
        self.out.stages.splice(at..at, stages);
        for (_, place) in self.asked.iter_mut().filter(|(_, place)| *place >= at) {
            *place += added;
        }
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

/// The stages of a declined node's read, wherever they go: its parts are not
/// counted.
fn fallback_stages(read: &SelectorFetchPlan) -> Vec<ExplainStage> {
    read_stages(read, false)
}

/// The stages of the statements a selector's raw read sends. Of a read in
/// chunks only the first is written; `counted`, its note says how many more
/// there are. A routed read's stage is written when it is sent.
fn read_stages(read: &SelectorFetchPlan, counted: bool) -> Vec<ExplainStage> {
    let (told, note) = match read {
        SelectorFetchPlan::Rollup(_) => return Vec::new(),
        SelectorFetchPlan::Chunks {
            sqls, labels_by_fp, ..
        } => {
            let note = (counted && sqls.len() > 1).then(|| {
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

/// P3b: the tables sent beside a node's statement, as the statement names
/// them, each with the rows sent in it; `None` with no table.
fn tables_note(stmt: &Statement, kind: &StagedKind) -> Option<String> {
    let StagedKind::Range { fallbacks, .. } = kind else {
        return None;
    };
    let tables: Vec<String> = super::exec::table_lists(stmt, fallbacks)
        .map(|(name, _, pairs)| format!("{} ({} rows)", name.as_str(), pairs.len()))
        .collect();
    (!tables.is_empty()).then(|| {
        format!(
            "P3b: the series lists are sent beside the statement as external tables: {}",
            tables.join(", ")
        )
    })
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

/// Issue #914: the routing decision of a query, from each selector's arm
/// and how its reads are routed: the level widths the routed selectors
/// read, never the request's width.
fn routing_decision(route: &Routing) -> RoutingDecision {
    let raw = |reason: &str| RoutingDecision {
        chosen: RouteChoice::Raw,
        reason: reason.to_string(),
    };
    if !route.has_levels {
        return raw("no rollup levels");
    }
    let mut widths: Vec<i64> = super::route::level_routes(&route.arms)
        .map(|level| level.res_ms)
        .collect();
    widths.sort_unstable();
    widths.dedup();
    let ws = widths
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let suffix = if route.lattice.is_some() {
        ", read at its bucket ends"
    } else {
        ""
    };
    let rollup = |reason: String| RoutingDecision {
        chosen: RouteChoice::Rollup,
        reason,
    };
    match route.reads {
        ReadMix::AllRouted => rollup(format!("level {ws} ms for every selector{suffix}")),
        ReadMix::Mixed => rollup(format!(
            "level {ws} ms for {} of {} selectors; the rest raw{suffix}",
            route.routed,
            route.arms.len()
        )),
        ReadMix::Unrouted if route.width.is_some() => raw("no selector reads a level"),
        ReadMix::Unrouted => raw("no rollup level serves the request"),
    }
}

/// The range a selector was written with, when it is read with another
/// (D8). A selector is planned with both the same.
fn rounded_from(sel: &SelectorSpec) -> Option<i64> {
    sel.written_range_ms
        .filter(|written| Some(*written) != sel.range_ms)
}

/// Issue #18 part B: a routed selector's `rollup_route` note.
fn route_note(sel: &SelectorSpec, route: &Route, params: &PlanParams) -> String {
    let mut range = sel
        .range_ms
        .map_or_else(|| "none".to_string(), super::rollup::duration_text);
    if let Some(written) = rounded_from(sel) {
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
        let others = [
            ("exec.rs", exec),
            ("series.rs", series),
            ("shape.rs", product(include_str!("shape.rs"))),
            ("compile.rs", compile),
            ("compiled.rs", product(include_str!("compiled.rs"))),
            ("route.rs", product(include_str!("route.rs"))),
            ("rollup.rs", product(include_str!("rollup.rs"))),
            ("dispatch.rs", product(include_str!("dispatch.rs"))),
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
                ".stages",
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
            "read_filled",
            "read_selectors",
            "continue_reads",
            "stage_first",
            "stage_round",
            "stage_raw_again",
            "decline_node",
            "follow_if_any",
            "follow_listed",
            "take_reply",
            "take_fallbacks",
        ];
        if given != drivers {
            failures.push(format!("given a trace: {given:?}"));
        }
        // Each finished value, handed over where it is finished.
        for (text, call, want) in [
            (exec, "trace.routed(", &["query_inner_facts"][..]),
            (exec, "trace.evaluated_raw(", &["query_inner_facts"]),
            (exec, "trace.not_offered(", &["read_selectors"]),
            (series, "trace.listed_as_of_now(", &["split"]),
            (series, "trace.lookup(", &["split"]),
            (series, "trace.looked_up(", &["split"]),
            (series, "Found::of(", &["split"]),
            (exec, "trace.series(", &["read_selectors"]),
            (exec, "trace.shape(cq", &["read_selectors"]),
            (exec, "trace.own_read(", &["read_selectors"]),
            (exec, "trace.node(", &["stage_round"]),
            (exec, "trace.read_instead(", &["stage_round"]),
            (exec, "trace.declined(", &["stage_round", "decline_node"]),
            (exec, "trace.fallback(", &["decline_node"]),
            (exec, "trace.first_reads(", &["read_selectors"]),
            (exec, "continuation_entry(", &[]),
            (explain, "continuation_entry(", &["first_reads"]),
            // Decided elsewhere, and read here: whether a lattice is filled;
            // which rows go with a node's statement.
            (exec, "route.filled()", &["query_inner_facts"]),
            (explain, "route.filled()", &["routed", "lattice_note"]),
            (exec, "accepted.until_ms", &[]),
            (explain, "accepted.until_ms", &[]),
            (exec, "table_lists(", &["node_tables"]),
            (explain, "table_lists(", &["tables_note"]),
            (explain, "sel.written_range_ms", &["rounded_from"]),
            (explain, "Arm::Level(", &["served_note"]),
            (explain, "level_routes(", &["routing_decision"]),
            (explain, "route.routed", &["routing_decision"]),
            (explain, "Rows::Instant {", &["kept"]),
            // The window told is the one sent.
            (explain, "routed_window(", &[]),
            (explain, "place.window", &["node"]),
            // A declined node's read is told in one way, wherever it goes.
            (explain, "fallback_stages(", &["fallback", "after_verdict"]),
            (explain, "read_stages(read, false)", &["fallback_stages"]),
            (explain, "read_stages(read, true)", &["own_read"]),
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
            (exec, "trace.follow_ups(", &["follow_listed"]),
            (exec, "trace.kept(", &["continue_reads"]),
            (exec, "trace.verdict(", &["continue_reads"]),
            (exec, "trace.after_verdict(", &["continue_reads"]),
            (exec, "trace.read_again(", &["continue_reads"]),
        ] {
            let got = homes(text, call);
            if got != want {
                failures.push(format!("`{call}`: {got:?}, want {want:?}"));
            }
        }
        for name in [
            "rollup_lattice",
            "rollup_route",
            "rollup_piece",
            "series_resolution",
            "sample_fetch",
            "hist_sample_fetch",
            "grouped_fetch",
            "combined_read",
            "match_verdict",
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
