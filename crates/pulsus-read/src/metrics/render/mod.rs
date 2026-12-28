//! Issue #989 step 6.3a: a PromQL statement and the facts sent with it,
//! made together. [`Statement`] has no public constructor: each function
//! here calls one builder and binds the facts its owner decides, so a text
//! the dispatcher accepts always carries its read shape, charge rule, form
//! and label source.

pub mod grouped;
pub mod names;
pub mod routed;
pub mod sample;
pub mod series;
pub mod series_where;
pub mod stages;
pub mod tenancy;

pub mod check;

use pulsus_model::{FpLiteral, Tenant};
use pulsus_promql::Grouping;

use self::names::{Form, LabelSource, Named, SideForm};
use super::charge::ChargeRule;
use super::compiled::CompiledQuery;
use super::exec::SideSpec;
use super::exec::{ReadSettings, ReadShape};
use super::grouped::{Grid, GroupedOp, PushedRangeFn, RangeAggOp, ScalarSteps};
use super::shape::SidedForm;

/// A PromQL statement and the facts sent with it. Built only by this
/// module's constructors.
#[derive(Debug, PartialEq, Eq, Clone)]
pub(in crate::metrics) struct Statement {
    sql: Box<str>,
    facts: Facts,
}

/// How many sets a statement names: one, or a join's two, left first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::metrics) enum Forms {
    One(Form),
    Two(Form, Form),
}

/// The five facts in one word: the shape (bit 0), the charge rule's tag
/// (bits 1–4, 0 for none), the forms (bit 40 for two, three bits a form at
/// 41–43 and 44–46), the label source (bits 47–48), and what its rows may
/// decide (bits 50–57, [`Then`]'s own), none as built. Issue #989 step 9c:
/// with the shape, bit 58 says what it is sent with ([`ReadSettings`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Facts(u64);

impl Facts {
    /// Issue #989 step 6.4a: bit 49, set by `check::at_build` alone.
    const CHECKED: u64 = 1 << 49;
    /// Issue #989 step 9b-6: where [`Then`]'s eight bits are.
    const THEN: u32 = 50;
    /// Issue #989 step 9c: its settings keep the lag guard; recorded with
    /// the mark ([`Statement::mark_checked`]).
    const LAG_GUARD: u64 = 1 << 58;

    fn new(
        shape: ReadShape,
        charge: Option<ChargeRule>,
        forms: Forms,
        labels: LabelSource,
    ) -> Self {
        let shape = match shape {
            ReadShape::Series => 1,
            _ => 0,
        };
        let tag: u64 = match charge {
            None => 0,
            Some(ChargeRule::Every) => 1,
            Some(ChargeRule::SampleArms) => 2,
            Some(ChargeRule::Routed) => 3,
            Some(ChargeRule::RoutedRaw) => 4,
            Some(ChargeRule::KeyedValues) => 5,
            Some(ChargeRule::MemRuns) => 6,
            Some(ChargeRule::RangeSentinels) => 7,
            Some(ChargeRule::PerCopy) => 8,
            Some(ChargeRule::LevelRuns) => 9,
            Some(ChargeRule::Runs) => 10,
        };
        let form = |one_form: Form| match one_form {
            Form::Inline => 0,
            Form::Lookup => 1,
            Form::Array => 2,
            Form::Tuple => 3,
            Form::Table { once: false } => 4,
            Form::Table { once: true } => 5,
        };
        let forms = match forms {
            Forms::One(a) => form(a) << 1,
            Forms::Two(a, b) => 1 | (form(a) << 1) | (form(b) << 4),
        };
        let labels = match labels {
            LabelSource::List => 0,
            LabelSource::Rows => 1,
            LabelSource::Groups => 2,
            LabelSource::PerRead => 3,
        };
        Facts(shape | (tag << 1) | (forms << 40) | (labels << 47))
    }

    /// Issue #989 step 9c: a built statement's facts, its shape told from the
    /// others. It reads the series tables beside the samples when its labels
    /// are its rows', when a lookup names its series, and when it is a routed
    /// read, listed or not. A join's are always its rows'.
    fn given(charge: Option<ChargeRule>, forms: Forms, labels: LabelSource) -> Self {
        let lookup = forms == Forms::One(Form::Lookup);
        let routed = matches!(charge, Some(ChargeRule::Routed | ChargeRule::RoutedRaw));
        let shape = if labels == LabelSource::Rows || lookup || routed {
            ReadShape::Series
        } else {
            ReadShape::Samples
        };
        Facts::new(shape, charge, forms, labels)
    }

    fn shape(self) -> ReadShape {
        if self.0 & 1 == 1 {
            ReadShape::Series
        } else {
            ReadShape::Samples
        }
    }

    fn charge(self) -> Option<ChargeRule> {
        Some(match (self.0 >> 1) & 0xf {
            0 => return None,
            1 => ChargeRule::Every,
            2 => ChargeRule::SampleArms,
            3 => ChargeRule::Routed,
            4 => ChargeRule::RoutedRaw,
            5 => ChargeRule::KeyedValues,
            6 => ChargeRule::MemRuns,
            7 => ChargeRule::RangeSentinels,
            8 => ChargeRule::PerCopy,
            _ => ChargeRule::LevelRuns,
        })
    }

    fn forms(self) -> Forms {
        let form = |bits: u64| match bits & 7 {
            0 => Form::Inline,
            1 => Form::Lookup,
            2 => Form::Array,
            3 => Form::Tuple,
            4 => Form::Table { once: false },
            _ => Form::Table { once: true },
        };
        let bits = self.0 >> 40;
        if bits & 1 == 1 {
            Forms::Two(form(bits >> 1), form(bits >> 4))
        } else {
            Forms::One(form(bits >> 1))
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn labels(self) -> LabelSource {
        match (self.0 >> 47) & 3 {
            0 => LabelSource::List,
            1 => LabelSource::Rows,
            2 => LabelSource::Groups,
            _ => LabelSource::PerRead,
        }
    }

    fn then(self) -> Then {
        Then((self.0 >> Self::THEN) as u8)
    }

    fn deciding(self, then: Then) -> Self {
        let rest = self.0 & !(0xff << Self::THEN);
        Facts(rest | (u64::from(then.0) << Self::THEN))
    }
}

impl Statement {
    fn new(sql: String, facts: Facts) -> Self {
        Statement {
            sql: sql.into_boxed_str(),
            facts,
        }
    }

    pub(in crate::metrics) fn into_sql(self) -> String {
        self.sql.into_string()
    }

    pub(in crate::metrics) fn sql(&self) -> &str {
        &self.sql
    }

    pub(in crate::metrics) fn shape(&self) -> ReadShape {
        self.facts.shape()
    }

    /// Issue #989 step 9c (design part 1 §4.4): what it is sent with, as its
    /// text was judged when it was checked. `MetricsEngine::sent_settings`
    /// gives the list.
    pub(in crate::metrics) fn settings(&self) -> ReadSettings {
        ReadSettings {
            shape: self.shape(),
            lag_guard: self.facts.0 & Facts::LAG_GUARD != 0,
        }
    }

    /// The charge rule; `None` for a lookup, which charges nothing.
    pub(in crate::metrics) fn charge(&self) -> Option<ChargeRule> {
        self.facts.charge()
    }

    pub(in crate::metrics) fn form(&self) -> Forms {
        self.facts.forms()
    }

    /// Issue #989 step 9b-6 (design part 1 §4.3): what its rows may decide is
    /// sent next. A statement is built deciding nothing; the owner of its
    /// read records the set, once ([`Self::deciding`]).
    pub(in crate::metrics) fn then(&self) -> Then {
        self.facts.then()
    }

    /// This statement, its rows deciding `then`.
    pub(in crate::metrics) fn deciding(self, then: Then) -> Self {
        Statement {
            facts: self.facts.deciding(then),
            ..self
        }
    }

    /// P3b: the one ordered enumeration of the statement's table sides:
    /// `(side index, table, once)` for each `Form::Table` side, written
    /// order. The send, the rows and the check all read it.
    pub(in crate::metrics) fn table_sides(
        &self,
    ) -> impl Iterator<Item = (usize, names::TableName, bool)> {
        let forms = match self.form() {
            Forms::One(a) => [Some(a), None],
            Forms::Two(a, b) => [Some(a), Some(b)],
        };
        forms.into_iter().enumerate().filter_map(|(i, f)| match f {
            Some(Form::Table { once }) => Some((i, names::TableName::of_side(i), once)),
            _ => None,
        })
    }

    /// Issue #989 step 9c: the names of the tables sent with the statement,
    /// by side, for whatever reads its text: none is a stored table.
    pub(in crate::metrics) fn external_names(&self) -> [Option<&'static str>; 2] {
        let mut names = [None; 2];
        for (i, name, _) in self.table_sides() {
            names[i] = Some(name.as_str());
        }
        names
    }

    /// Plan §2.1 declares it with the other facts; no product code reads
    /// it yet, so it is allowed to be unread.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::metrics) fn labels_from(&self) -> LabelSource {
        self.facts.labels()
    }

    /// Tests only: a statement with the facts given.
    #[cfg(test)]
    pub(in crate::metrics) fn for_test(
        sql: &str,
        shape: ReadShape,
        charge: Option<ChargeRule>,
        forms: Forms,
        labels: LabelSource,
    ) -> Self {
        let mut stmt = Statement::unchecked_for_test(sql, shape, charge, forms, labels);
        stmt.mark_checked();
        stmt
    }

    /// Tests only (issue #989 step 6.4a): [`Statement::for_test`] without
    /// the checked mark.
    #[cfg(test)]
    pub(in crate::metrics) fn unchecked_for_test(
        sql: &str,
        shape: ReadShape,
        charge: Option<ChargeRule>,
        forms: Forms,
        labels: LabelSource,
    ) -> Self {
        Statement::new(sql.to_string(), Facts::new(shape, charge, forms, labels))
    }

    /// Tests only (P3b, T-P3b-11): this statement with spaces appended to
    /// `len` bytes, its facts and mark kept.
    #[cfg(test)]
    pub(in crate::metrics) fn padded_for_test(self, len: usize) -> Self {
        let mut sql = self.sql.into_string();
        let pad = len.saturating_sub(sql.len());
        sql.extend(std::iter::repeat_n(' ', pad));
        Statement::new(sql, self.facts)
    }

    /// Issue #989 step 6.4a: set by `check::at_build` when every rule passes.
    /// Step 9c: what the statement is sent with is recorded with the mark, so
    /// none that may be sent is without it.
    pub(in crate::metrics) fn mark_checked(&mut self) {
        let sent = ReadSettings::of(self.shape(), &self.sql, &self.external_names());
        self.facts.0 |= Facts::CHECKED;
        if sent.lag_guard {
            self.facts.0 |= Facts::LAG_GUARD;
        }
    }

    /// Issue #989 step 6.4a: whether `check::at_build` passed this statement.
    pub(in crate::metrics) fn checked(&self) -> bool {
        self.facts.0 & Facts::CHECKED != 0
    }
}

/// Tests only (issue #989 step 6.4a): the one way a valid engine builds a
/// breaching statement. When a statement's text holds every one of
/// `needles`, its first `from` is replaced by `to` before it is checked.
#[cfg(test)]
pub(in crate::metrics) mod alteration {
    use std::cell::RefCell;

    type Alteration = (Vec<String>, String, String);

    thread_local! {
        static ALTERATION: RefCell<Option<Alteration>> = const { RefCell::new(None) };
    }

    /// Sets the alteration on this thread.
    pub(in crate::metrics) fn set(needles: &[&str], from: &str, to: &str) {
        ALTERATION.with(|alteration| {
            *alteration.borrow_mut() = Some((
                needles.iter().map(|n| n.to_string()).collect(),
                from.to_string(),
                to.to_string(),
            ))
        });
    }

    /// Clears it.
    pub(in crate::metrics) fn clear() {
        ALTERATION.with(|a| *a.borrow_mut() = None);
    }

    /// `sql`, altered when the alteration applies.
    pub(in crate::metrics) fn apply(sql: String) -> String {
        ALTERATION.with(|alteration| match alteration.borrow().as_ref() {
            Some((needles, from, to))
                if needles.iter().all(|n| sql.contains(n.as_str()))
                    && sql.contains(from.as_str()) =>
            {
                sql.replacen(from.as_str(), to, 1)
            }
            _ => sql,
        })
    }
}

/// The facts of a statement charged by `rule`, naming one set in `form`.
fn one(rule: ChargeRule, form: Form, labels: LabelSource) -> Facts {
    Facts::given(Some(rule), Forms::One(form), labels)
}

/// A listed read: the cache's list in one paired statement.
pub(in crate::metrics) fn paired(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let sql = sample::paired_fetch(
        cq.tenant(),
        samples_table,
        hist_table,
        sample::PairedSeries::List(fps),
        lower_excl_ms,
        upper_incl_ms,
    );
    built(
        cq,
        Statement::new(sql, one(ChargeRule::Every, Form::Inline, LabelSource::List)),
    )
}

/// A fan-out read in one paired statement: the IDs as a list, or nested by
/// statement 1, which reads the series tables. The series source decides
/// both the text and the facts (review r1 finding 3).
pub(in crate::metrics) fn paired_multi(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_table: &str,
    series: sample::PairedSeries<'_>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let nested = matches!(series, sample::PairedSeries::Ids(_));
    let sql = sample::paired_fetch(
        cq.tenant(),
        samples_table,
        hist_table,
        series,
        lower_excl_ms,
        upper_incl_ms,
    );
    let form = if nested { Form::Lookup } else { Form::Inline };
    built(
        cq,
        Statement::new(sql, one(ChargeRule::Every, form, LabelSource::Groups)),
    )
}

/// A fan-out's float statement, past the text limit.
pub(in crate::metrics) fn multi_floats(
    cq: &CompiledQuery<'_>,
    table: &str,
    fps: &sample::FittedSet,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let sql = sample::multi_float_text(cq.tenant(), table, fps, lower_excl_ms, upper_incl_ms);
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::Every, Form::Inline, LabelSource::Groups),
        ),
    )
}

/// A fan-out's histogram statement, past the text limit.
pub(in crate::metrics) fn multi_hists(
    cq: &CompiledQuery<'_>,
    table: &str,
    fps: &sample::FittedSet,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let sql = sample::multi_hist_text(cq.tenant(), table, fps, lower_excl_ms, upper_incl_ms);
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::Every, Form::Inline, LabelSource::Groups),
        ),
    )
}

/// A request's listed reads in one statement.
pub(in crate::metrics) fn paired_merged(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_table: &str,
    parts: &[sample::PairedPart<'_>],
) -> Statement {
    let sql = sample::paired_fetch_merged(cq.tenant(), samples_table, hist_table, parts);
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::PerCopy, Form::Array, LabelSource::PerRead),
        ),
    )
}

/// A labelled read: the samples and the series' labels by the lookup.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn labelled(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_table: &str,
    ids: &str,
    labels_sql: &str,
    label_text: &str,
    guard: Option<u64>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let sql = sample::labelled_paired_fetch(
        cq.tenant(),
        samples_table,
        hist_table,
        ids,
        labels_sql,
        label_text,
        guard,
        lower_excl_ms,
        upper_incl_ms,
    );
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::SampleArms, Form::Lookup, LabelSource::Rows),
        ),
    )
}

/// A grouped instant push over the cache's list.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn grouped(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    fps: &[FpLiteral],
    gids: &[u32],
    grid: Grid,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    op: GroupedOp,
    steps: &ScalarSteps,
    shape: grouped::RunShape,
) -> Statement {
    let sql = grouped::grouped_fetch(
        cq.tenant(),
        samples_table,
        hist_samples_table,
        fps,
        gids,
        grid,
        lower_excl_ms,
        upper_incl_ms,
        op,
        steps,
        shape,
    );
    built(
        cq,
        Statement::new(sql, one(ChargeRule::Every, Form::Array, LabelSource::List)),
    )
}

/// P4b: a grouped instant push over a level-routed selector's list.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn level_grouped(
    cq: &CompiledQuery<'_>,
    tables: &routed::RoutedTables<'_>,
    shards: u32,
    hist_parts: &str,
    fps: &[FpLiteral],
    gids: &[u32],
    grid: Grid,
    window: (i64, i64),
    op: GroupedOp,
    steps: &ScalarSteps,
    form: super::grouped::RunForm,
) -> Statement {
    let sql = grouped::level_runs_fetch(
        cq.tenant(),
        tables.level,
        tables.hist,
        tables.shard,
        shards,
        hist_parts,
        fps,
        gids,
        grid,
        window,
        op,
        steps,
        form,
    );
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::LevelRuns, Form::Array, LabelSource::List),
        ),
    )
}

/// Issue #989 step 9a (design part 1 §4.3): what a staged statement's rows
/// may decide is sent next. F12, the match sentinel, is not recorded: a
/// node's candidate says it is an explicit-match join (exec.rs
/// `MatchJoin::of`), which the verdict path needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::metrics) enum Continuation {
    /// F6: its own histogram count discards the node; its sides' fallbacks
    /// are sent.
    Histograms,
    /// D9: its level answer is read again raw when any statement of the
    /// request counts a native histogram.
    Reread,
    /// P4a2: a listed per-series read follows when its rows show one series
    /// a group.
    Follow,
}

/// Issue #989 step 9a: a staged statement's continuations, one bit each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(in crate::metrics) struct Then(u8);

impl Then {
    pub(in crate::metrics) const NONE: Then = Then(0);
    /// A grouped instant over a level (P4b): read again raw (pushed again
    /// raw, issue #989 step P9). Its count's histograms never decline it:
    /// shape B reads raw histograms itself, as a raw instant push does.
    pub(in crate::metrics) const LEVEL_INSTANT: Then = Then::of(&[Continuation::Reread]);
    /// A routed read: read again raw.
    pub(in crate::metrics) const ROUTED: Then = Then::of(&[Continuation::Reread]);
    /// A statement-R-fed instant whose listed read may follow (P4a2).
    pub(in crate::metrics) const FOLLOW: Then = Then::of(&[Continuation::Follow]);

    pub(in crate::metrics) const fn of(cs: &[Continuation]) -> Then {
        let mut bits = 0;
        let mut i = 0;
        while i < cs.len() {
            bits |= 1 << cs[i] as u8;
            i += 1;
        }
        Then(bits)
    }

    /// Issue #989 step P5a: this set and `continuation`.
    pub(in crate::metrics) const fn and(self, continuation: Continuation) -> Then {
        Then(self.0 | 1 << continuation as u8)
    }

    pub(in crate::metrics) fn has(self, continuation: Continuation) -> bool {
        self.0 & (1 << continuation as u8) != 0
    }

    /// Issue #989 step 9b-6: whether it holds any: the one test of whether a
    /// statement leaves something open, for a node's and a selector's entry.
    pub(in crate::metrics) fn decides(self) -> bool {
        self != Then::NONE
    }

    /// The one table of a pushed node's continuations: every node counts its
    /// own histograms; a node with a level side is read again raw.
    pub(in crate::metrics) fn for_node(level: bool) -> Then {
        let mut then = Then::of(&[Continuation::Histograms]);
        if level {
            then.0 |= Then::of(&[Continuation::Reread]).0;
        }
        then
    }
}

/// Issue #989 step 9a: the explain-only run's `undetermined` entry of node
/// `position`'s statement, from its continuations; `None` when its rows decide
/// nothing.
pub(in crate::metrics) fn continuation_entry(position: usize, then: Then) -> Option<String> {
    if then.has(Continuation::Follow) {
        let read_in = if then.has(Continuation::Histograms) {
            "; its selector is read again if their rows decline it"
        } else {
            ""
        };
        Some(format!(
            "node {position}: a second statement follows if this statement's rows show one series a group{read_in}"
        ))
    } else if !then.decides() {
        None
    } else {
        Some(format!(
            "node {position}: its selectors are read again if this statement's rows decline it"
        ))
    }
}

/// A grouped instant push reading statement R.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn grouped_by_mem(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    ids_sql: &str,
    r_sql: &str,
    grouping: Option<&Grouping>,
    name_in_key: bool,
    grid: Grid,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    op: GroupedOp,
    steps: &ScalarSteps,
    cap: Option<u64>,
    instant: bool,
) -> Statement {
    let sql = grouped::grouped_fetch_by_mem(
        cq.tenant(),
        samples_table,
        hist_samples_table,
        ids_sql,
        r_sql,
        grouping,
        name_in_key,
        grid,
        lower_excl_ms,
        upper_incl_ms,
        op,
        steps,
        cap,
        instant,
    );
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::MemRuns, Form::Tuple, LabelSource::Rows),
        ),
    )
}

/// A raw range push, its side named as `form` says (issue #989 step 7:
/// the list when the label cache lists the metric's whole set, else the
/// lookup), the form recorded.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn range(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    labels_table: &str,
    form: &SideForm,
    ids_sql: &str,
    members_scope: Option<&str>,
    grouping: Option<&Grouping>,
    grid: Grid,
    range_ms: i64,
    op: RangeAggOp,
    steps: &ScalarSteps,
    func: PushedRangeFn,
) -> Statement {
    let sql = grouped::range_aggregate_side(
        cq.tenant(),
        samples_table,
        hist_samples_table,
        labels_table,
        form,
        ids_sql,
        members_scope,
        grouping,
        grid,
        range_ms,
        op,
        steps,
        func,
    );
    built(
        cq,
        Statement::new(sql, one(ChargeRule::Every, form.form(), LabelSource::Rows)),
    )
}

/// A name-less range push reading statement R.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn range_by_mem(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    grouping: Option<&Grouping>,
    grid: Grid,
    range_ms: i64,
    op: RangeAggOp,
    steps: &ScalarSteps,
    func: PushedRangeFn,
    r_sql: &str,
    cap: u64,
) -> Statement {
    let sql = grouped::range_aggregate_fetch_by_mem(
        cq.tenant(),
        samples_table,
        hist_samples_table,
        grouping,
        grid,
        range_ms,
        op,
        steps,
        func,
        r_sql,
        cap,
    );
    built(
        cq,
        Statement::new(
            sql,
            one(ChargeRule::RangeSentinels, Form::Tuple, LabelSource::Rows),
        ),
    )
}

/// One side of a pushed node, given once (review r2 finding 1): its form
/// is the one source of both how the statement names the side's series
/// and the form the statement records. Its fields are private, so the two
/// cannot be set apart.
pub(in crate::metrics) struct NodeSide<'a> {
    form: &'a SideForm,
    ids_sql: &'a str,
    tenant: &'a Tenant,
    samples_table: &'a str,
    labels_table: &'a str,
    spec: &'a SideSpec<'a>,
    window: (i64, i64),
    level: Option<grouped::LevelRead<'a>>,
}

impl<'a> NodeSide<'a> {
    /// The side named by `form`: by its list and members when listed,
    /// else by its ID statement `ids_sql`.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::metrics) fn new(
        form: &'a SideForm,
        ids_sql: &'a str,
        cq: &'a CompiledQuery<'a>,
        samples_table: &'a str,
        labels_table: &'a str,
        spec: &'a SideSpec<'a>,
        window: (i64, i64),
        level: Option<grouped::LevelRead<'a>>,
    ) -> Self {
        NodeSide {
            form,
            ids_sql,
            tenant: cq.tenant(),
            samples_table,
            labels_table,
            spec,
            window,
            level,
        }
    }

    /// The side's builder input, its series named by its form. Made where
    /// it is read and not stored, so a node's sides hold no more than the
    /// inputs.
    fn sql(&self) -> grouped::SideSql<'a> {
        grouped::SideSql {
            tenant: self.tenant,
            samples_table: self.samples_table,
            labels_table: self.labels_table,
            series: self.form.series(self.ids_sql),
            metric_name: self.spec.metric_name,
            func: self.spec.func,
            range_ms: self.spec.range_ms,
            scale: self.spec.scale,
            grid: self.spec.grid,
            window: self.window,
            level: self.level,
        }
    }
}

/// A pushed node's statement, its text and facts from the same inputs:
/// the node's form picks the builder, whose rows' form gives the charge
/// rule; each side, given once, gives its builder input and its set's
/// form, the left side first, and whether a level statement names the
/// IDs once. Review r1 finding 2: no finished text comes in.
pub(in crate::metrics) fn node(
    cq: &CompiledQuery<'_>,
    form: &SidedForm<'_>,
    sides: &[NodeSide<'_>],
    hist_samples_table: &str,
    grid: Grid,
    counts: &grouped::Counts<'_>,
) -> Statement {
    let lhs = sides[0].sql();
    let rendered = match form {
        SidedForm::LevelRange(range, _) => grouped::level_aggregate_statement(
            &lhs,
            hist_samples_table,
            range.grouping.as_ref(),
            grid,
            range.op,
            &range.steps,
            counts,
            sides[0].form.series_ids(),
        ),
        SidedForm::Join(join) => {
            let rhs = sides[1].sql();
            grouped::Rendered::plain(match &join.matching {
                None => grouped::join_aggregate_fetch(
                    &lhs,
                    &rhs,
                    hist_samples_table,
                    join.grouping.as_ref(),
                    grid,
                    join.op,
                    join.bin,
                    join.bool_modifier,
                    counts,
                ),
                // Part 5: S3c, its sides in (many, one) order.
                Some(spec) => {
                    let (many, one) = spec.many_one(&lhs, &rhs);
                    grouped::match_aggregate_fetch(
                        many,
                        one,
                        hist_samples_table,
                        join.grouping.as_ref(),
                        grid,
                        join.op,
                        join.bin,
                        join.bool_modifier,
                        spec,
                        counts,
                    )
                }
            })
        }
    };
    let rule = match rendered.rows {
        grouped::RowFormat::Keyed => ChargeRule::KeyedValues,
        grouped::RowFormat::Plain => ChargeRule::Every,
    };
    let forms = match sides {
        [l, r] => Forms::Two(l.form.form(), r.form.form()),
        _ => Forms::One(sides[0].form.form()),
    };
    built(
        cq,
        Statement::new(
            rendered.sql,
            Facts::given(Some(rule), forms, LabelSource::Rows),
        ),
    )
}

/// Issue #989 step P2: an S3c node's verdict at one step, over its sides
/// as their fallbacks name them. Uncharged: its one row is no sample.
pub(in crate::metrics) fn match_verdict(
    cq: &CompiledQuery<'_>,
    spec: &super::grouped::MatchSpec,
    bin: super::grouped::JoinOp,
    sides: &[NodeSide<'_>],
    at: Grid,
) -> Statement {
    let (lhs, rhs) = (sides[0].sql(), sides[1].sql());
    let (many, one) = spec.many_one(&lhs, &rhs);
    let sql = grouped::match_verdict_fetch(many, one, at, bin, spec);
    built(
        cq,
        Statement::new(
            sql,
            Facts::given(
                None,
                Forms::Two(sides[0].form.form(), sides[1].form.form()),
                LabelSource::Rows,
            ),
        ),
    )
}

/// A routed read, its form chosen and written in one call, for tests.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn routed(
    cq: &CompiledQuery<'_>,
    tables: &routed::RoutedTables<'_>,
    name: &str,
    window: &routed::RoutedWindow,
    others: &[&str],
    known: Option<String>,
    ids: String,
    text_cap: u64,
) -> (Statement, Named) {
    let routed::Routed { sql, named } = routed::routed_fetch(
        cq.tenant(),
        tables,
        name,
        window,
        others,
        known,
        ids,
        text_cap,
    );
    (routed_built(cq, sql, &named), named)
}

/// A routed read, written in the form chosen for it (issue #989 step
/// 9b-2): `named`, and whether it counts the `others`' histograms.
pub(in crate::metrics) fn routed_as(
    cq: &CompiledQuery<'_>,
    read: &routed::GatedRead<'_>,
    others: bool,
    named: &Named,
) -> Statement {
    let sql = read.write(cq.tenant(), others, named.as_ref());
    routed_built(cq, sql, named)
}

/// A gated routed read's facts: its form is `named`'s.
fn routed_built(cq: &CompiledQuery<'_>, sql: String, named: &Named) -> Statement {
    let facts = one(
        ChargeRule::Routed,
        named.form(),
        named.as_ref().labels_from(),
    );
    built(cq, Statement::new(sql, facts))
}

/// A routed read's raw re-read, in its recorded form.
pub(in crate::metrics) fn routed_again(
    cq: &CompiledQuery<'_>,
    tables: &routed::RoutedTables<'_>,
    name: &str,
    raw_window: (i64, i64),
    named: &Named,
) -> Statement {
    let sql = routed::routed_again(cq.tenant(), tables, name, raw_window, named);
    let facts = one(
        ChargeRule::RoutedRaw,
        named.form(),
        named.as_ref().labels_from(),
    );
    built(cq, Statement::new(sql, facts))
}

/// Stage S's lookup: statement 1, sent uncharged.
pub(in crate::metrics) fn split_lookup(
    cq: &CompiledQuery<'_>,
    series_table: &str,
    labels_table: &str,
    metric_name: &str,
    window: super::matcher::DataWindow,
    matchers: &[super::matcher::LabelMatcher],
    cap: u64,
) -> Statement {
    let sql = series::split_lookup_query(
        cq.tenant(),
        series_table,
        labels_table,
        metric_name,
        window,
        matchers,
        cap,
    );
    // Statement 1 charges nothing: no meter takes it.
    built(
        cq,
        Statement::new(
            sql,
            Facts::given(None, Forms::One(Form::Lookup), LabelSource::Rows),
        ),
    )
}

/// Issue #989 step 6.4a: `stmt` after the check. Every constructor ends
/// here, so each statement is walked once, when it is built.
fn built(cq: &CompiledQuery<'_>, mut stmt: Statement) -> Statement {
    #[cfg(test)]
    {
        stmt.sql = alteration::apply(std::mem::take(&mut stmt.sql).into_string()).into_boxed_str();
    }
    check::at_build(&mut stmt, cq);
    stmt
}

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;

    use super::*;

    fn t2() -> Tenant {
        crate::metrics::t6_4::t2()
    }

    fn lits() -> Vec<FpLiteral> {
        [101u128, 205]
            .map(|v| Fingerprint::from_raw(v).sql_literal())
            .to_vec()
    }

    fn grid() -> Grid {
        Grid {
            start_ms: 1_800_000,
            step_ms: 60_000,
            points: 5,
            lookback_ms: 300_000,
            later_ms: Some(0),
        }
    }

    /// `RangeSentinels`, as the rule is spelled on this tree.
    fn sentinels() -> ChargeRule {
        ChargeRule::RangeSentinels
    }

    type Want = (ReadShape, Option<ChargeRule>, Forms, LabelSource);

    /// **T63a-2**: each constructor binds its row's facts (plan §2.2), and
    /// its text is the wrapped builder's for the same inputs. **T63c-3**
    /// (issue #989 step 6.3c): each constructor's tenant is a compiled
    /// query's, and every statement reads `t2`.
    #[tokio::test(flavor = "multi_thread")]
    async fn t63a_2_each_constructor_binds_its_facts() {
        use crate::metrics::compiled::{Front, MemoryMode};
        use crate::metrics::compiler_baseline_tests::{case_engine, cases};
        use Form::{Array, Inline, Lookup, Tuple};
        use LabelSource::{Groups, List, PerRead, Rows};
        use ReadShape::{Samples, Series};
        let case_tenant = t2();
        // Step 6.3c (T63c-3): the constructors' tenant is a compiled
        // query's, for `t2`.
        let case = cases()
            .into_iter()
            .find(|c| c.id == "1")
            .expect("a C1 case");
        let (_a, _b, engine) = case_engine(&case, "t2").await;
        let expr = pulsus_promql::parse(case.query).expect("parses");
        let whole = engine.compile_whole(&expr, &case.params);
        let Front {
            grid: at,
            tenant,
            planned,
            ..
        } = engine.compile_front(&case_tenant, &expr, &whole, &case.params, MemoryMode::Off);
        let cq = engine.compile(at, tenant, planned.expect("the case plans"));
        let org = regex::Regex::new(r"org_id = '([^']*)'").expect("a pattern");
        let lits = lits();
        let one = |f| Forms::One(f);
        let mut failures = Vec::new();
        let mut row = |name: &str, got: Statement, want: Want, text: String| {
            let facts = (got.shape(), got.charge(), got.form(), got.labels_from());
            if facts != want {
                failures.push(format!("{name}: {facts:?}, want {want:?}"));
            }
            if got.sql() != text {
                failures.push(format!("{name}: the text is not the builder's"));
            }
            // T63c-3: its tenant is the compiled query's; the shared build
            // marker's `org_id = ''` is no request data.
            let data = got.sql().replace(tenancy::SHARED_MARKERS, "");
            let orgs: Vec<&str> = org
                .captures_iter(&data)
                .map(|c| c.get(1).expect("the literal").as_str())
                .collect();
            if orgs.is_empty() || orgs.iter().any(|o| *o != "t2") {
                failures.push(format!("{name}: reads tenants {orgs:?}"));
            }
        };
        let list = sample::PairedSeries::List(&lits);
        let fitted = sample::FittedSet::of(lits.clone()).expect("fits");
        row(
            "paired",
            paired(&cq, "s", "h", &lits, 1, 2),
            (Samples, Some(ChargeRule::Every), one(Inline), List),
            sample::paired_fetch(&case_tenant, "s", "h", list, 1, 2),
        );
        row(
            "paired_multi",
            paired_multi(&cq, "s", "h", list, 1, 2),
            (Samples, Some(ChargeRule::Every), one(Inline), Groups),
            sample::paired_fetch(&case_tenant, "s", "h", list, 1, 2),
        );
        let nested = sample::PairedSeries::Ids("IDS");
        row(
            "paired_multi nested",
            paired_multi(&cq, "s", "h", nested, 1, 2),
            (Series, Some(ChargeRule::Every), one(Lookup), Groups),
            sample::paired_fetch(&case_tenant, "s", "h", nested, 1, 2),
        );
        row(
            "multi_floats",
            multi_floats(&cq, "s", &fitted, 1, 2),
            (Samples, Some(ChargeRule::Every), one(Inline), Groups),
            sample::sample_fetch_multi(&case_tenant, "s", &lits, 1, 2).expect("fits"),
        );
        row(
            "multi_hists",
            multi_hists(&cq, "h", &fitted, 1, 2),
            (Samples, Some(ChargeRule::Every), one(Inline), Groups),
            sample::hist_sample_fetch_multi(&case_tenant, "h", &lits, 1, 2).expect("fits"),
        );
        let parts = [sample::PairedPart {
            fps: &lits,
            lower_excl_ms: 1,
            upper_incl_ms: 2,
        }];
        row(
            "paired_merged",
            paired_merged(&cq, "s", "h", &parts),
            (Samples, Some(ChargeRule::PerCopy), one(Array), PerRead),
            sample::paired_fetch_merged(&case_tenant, "s", "h", &parts),
        );
        row(
            "labelled",
            labelled(&cq, "s", "h", "IDS", "LABELS", "label_text", None, 1, 2),
            (Series, Some(ChargeRule::SampleArms), one(Lookup), Rows),
            sample::labelled_paired_fetch(
                &case_tenant,
                "s",
                "h",
                "IDS",
                "LABELS",
                "label_text",
                None,
                1,
                2,
            ),
        );
        row(
            "grouped",
            grouped(
                &cq,
                "s",
                "h",
                &lits,
                &[1, 2],
                grid(),
                1,
                2,
                GroupedOp::Max,
                &ScalarSteps::NONE,
                grouped::RunShape::of(grid(), 1, 2, crate::metrics::grouped::RunForm::PerPoint),
            ),
            (Samples, Some(ChargeRule::Every), one(Array), List),
            grouped::grouped_fetch(
                &case_tenant,
                "s",
                "h",
                &lits,
                &[1, 2],
                grid(),
                1,
                2,
                GroupedOp::Max,
                &ScalarSteps::NONE,
                grouped::RunShape::of(grid(), 1, 2, crate::metrics::grouped::RunForm::PerPoint),
            ),
        );
        row(
            "grouped_by_mem",
            grouped_by_mem(
                &cq,
                "s",
                "h",
                "IDS",
                "R",
                None,
                false,
                grid(),
                1,
                2,
                GroupedOp::Max,
                &ScalarSteps::NONE,
                Some(9),
                grouped::is_instant(grid(), 1, 2),
            ),
            (Series, Some(ChargeRule::MemRuns), one(Tuple), Rows),
            grouped::grouped_fetch_by_mem(
                &case_tenant,
                "s",
                "h",
                "IDS",
                "R",
                None,
                false,
                grid(),
                1,
                2,
                GroupedOp::Max,
                &ScalarSteps::NONE,
                Some(9),
                grouped::is_instant(grid(), 1, 2),
            ),
        );
        row(
            "range",
            range(
                &cq,
                "s",
                "h",
                "l",
                &SideForm::Lookup,
                "IDS",
                Some("m"),
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                &ScalarSteps::NONE,
                PushedRangeFn::Rate,
            ),
            (Series, Some(ChargeRule::Every), one(Lookup), Rows),
            grouped::range_aggregate_fetch(
                &case_tenant,
                "s",
                "h",
                "l",
                "IDS",
                Some("m"),
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                &ScalarSteps::NONE,
                PushedRangeFn::Rate,
            ),
        );
        // Issue #989 step 7 (T7-F): a raw range side's listed form is
        // recorded as sent.
        for (what, form, want) in [
            (
                "range Listed",
                SideForm::Listed {
                    list: "'1'".to_string(),
                    members: String::new(),
                },
                Inline,
            ),
            (
                "range ListedOnce",
                SideForm::ListedOnce {
                    list: "'1'".to_string(),
                    members: String::new(),
                },
                Array,
            ),
        ] {
            row(
                what,
                range(
                    &cq,
                    "s",
                    "h",
                    "l",
                    &form,
                    "IDS",
                    Some("m"),
                    None,
                    grid(),
                    300_000,
                    RangeAggOp::Sum,
                    &ScalarSteps::NONE,
                    PushedRangeFn::Rate,
                ),
                (Series, Some(ChargeRule::Every), one(want), Rows),
                grouped::range_aggregate_side(
                    &case_tenant,
                    "s",
                    "h",
                    "l",
                    &form,
                    "IDS",
                    Some("m"),
                    None,
                    grid(),
                    300_000,
                    RangeAggOp::Sum,
                    &ScalarSteps::NONE,
                    PushedRangeFn::Rate,
                ),
            );
        }
        row(
            "range_by_mem",
            range_by_mem(
                &cq,
                "s",
                "h",
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                &ScalarSteps::NONE,
                PushedRangeFn::Rate,
                "R",
                9,
            ),
            (Series, Some(sentinels()), one(Tuple), Rows),
            grouped::range_aggregate_fetch_by_mem(
                &case_tenant,
                "s",
                "h",
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                &ScalarSteps::NONE,
                PushedRangeFn::Rate,
                "R",
                9,
            ),
        );
        // Review r1 finding 2: a node's statement is built from the node's
        // own inputs; its text is the builder's for the same inputs. Review
        // r2 finding 1: each side is given once, as a `NodeSide`; the text
        // here is the builder's over a side named, apart, by the same form.
        let listed = |once: bool| {
            let (list, members) = ("L".to_string(), "M".to_string());
            if once {
                SideForm::ListedOnce { list, members }
            } else {
                SideForm::Listed { list, members }
            }
        };
        let level = grouped::LevelRead {
            table: "metric_samples_60s",
            res_ms: 60_000,
            served: (1_000, 2_000),
            built: None,
            markers_hi: 2_000,
        };
        let spec = SideSpec {
            func: PushedRangeFn::Rate,
            range_ms: 300_000,
            scale: None,
            grid: grid(),
            metric_name: "m",
        };
        let side = |series| grouped::SideSql {
            tenant: &case_tenant,
            samples_table: "s",
            labels_table: "l",
            series,
            metric_name: "m",
            func: PushedRangeFn::Rate,
            range_ms: 300_000,
            scale: None,
            grid: grid(),
            window: (1_000, 2_000),
            level: Some(level),
        };
        let raw = |series| grouped::SideSql {
            level: None,
            ..side(series)
        };
        let node_side =
            |form, level| NodeSide::new(form, "IDS", &cq, "s", "l", &spec, (1_000, 2_000), level);
        let without = Grouping {
            without: true,
            labels: vec!["cpu".to_string()],
        };
        let range = |grouping: Option<Grouping>| super::super::grouped::RangeShape {
            op: RangeAggOp::Sum,
            steps: ScalarSteps::NONE,
            func: PushedRangeFn::Rate,
            selector: 0,
            metric_name: Some("m".to_string()),
            grouping,
            grid: grid(),
            range_ms: 300_000,
            instant: false,
            arm: super::super::grouped::Arm::Raw,
        };
        let counts = grouped::Counts::default();
        let (plain, keyed) = (listed(false), listed(true));
        for (name, form, grouping, want) in [
            (
                "node, a level range side of 256",
                &plain,
                None,
                (Series, Some(ChargeRule::Every), one(Inline), Rows),
            ),
            (
                "node, keyed, a level range side above 256",
                &keyed,
                Some(without.clone()),
                (Series, Some(ChargeRule::KeyedValues), one(Array), Rows),
            ),
            (
                "node, a level range side named by its lookup",
                &SideForm::LookupOnce,
                None,
                (Series, Some(ChargeRule::Every), one(Array), Rows),
            ),
        ] {
            let shape = range(grouping.clone());
            let text = grouped::level_aggregate_statement(
                &side(form.series("IDS")),
                "h",
                grouping.as_ref(),
                grid(),
                RangeAggOp::Sum,
                &ScalarSteps::NONE,
                &counts,
                form.series_ids(),
            )
            .sql;
            row(
                name,
                node(
                    &cq,
                    &SidedForm::LevelRange(&shape, None),
                    &[node_side(form, Some(level))],
                    "h",
                    grid(),
                    &counts,
                ),
                want,
                text,
            );
        }
        let join_side = |metric_name: &str| super::super::grouped::JoinSide {
            func: PushedRangeFn::Rate,
            selector: 0,
            metric_name: metric_name.to_string(),
            range_ms: 300_000,
            scale: None,
            grid: grid(),
            arm: super::super::grouped::Arm::Raw,
        };
        let join = super::super::grouped::JoinShape {
            op: RangeAggOp::Sum,
            grouping: None,
            bin: crate::metrics::grouped::JoinOp::of(pulsus_promql::BinOp::Add)
                .expect("a pushed operator"),
            bool_modifier: false,
            lhs: join_side("a"),
            rhs: join_side("b"),
            matching: None,
        };
        let (lhs, rhs) = (listed(false), SideForm::Lookup);
        let text = grouped::join_aggregate_fetch(
            &side(lhs.series("IDS")),
            &raw(rhs.series("IDS")),
            "h",
            None,
            grid(),
            RangeAggOp::Sum,
            crate::metrics::grouped::JoinOp::of(pulsus_promql::BinOp::Add)
                .expect("a pushed operator"),
            false,
            &counts,
        );
        row(
            "node, a join of a listed level side and a raw side",
            node(
                &cq,
                &SidedForm::Join(&join),
                &[node_side(&lhs, Some(level)), node_side(&rhs, None)],
                "h",
                grid(),
                &counts,
            ),
            (
                Series,
                Some(ChargeRule::Every),
                Forms::Two(Inline, Lookup),
                Rows,
            ),
            text,
        );
        // Issue #989 step 8 (U8-4): the raw side's IDs written where its
        // lookup was: the statement records the raw side `Inline`.
        let ids = SideForm::ListedIds {
            list: "'7', '8'".to_string(),
        };
        let text = grouped::join_aggregate_fetch(
            &side(lhs.series("IDS")),
            &raw(ids.series("IDS")),
            "h",
            None,
            grid(),
            RangeAggOp::Sum,
            crate::metrics::grouped::JoinOp::of(pulsus_promql::BinOp::Add)
                .expect("a pushed operator"),
            false,
            &counts,
        );
        row(
            "node, a join of a listed level side and a listed raw side",
            node(
                &cq,
                &SidedForm::Join(&join),
                &[node_side(&lhs, Some(level)), node_side(&ids, None)],
                "h",
                grid(),
                &counts,
            ),
            (
                Series,
                Some(ChargeRule::Every),
                Forms::Two(Inline, Inline),
                Rows,
            ),
            text,
        );
        // Issue #989 step P2: a verdict over a listed left side (step 8's
        // `ListedIds`) and a looked-up right side: uncharged, each side's
        // form as sent.
        let spec_on = super::super::grouped::MatchSpec {
            on: true,
            labels: vec!["job".to_string()],
            group: pulsus_promql::Group::OneToOne,
        };
        let at = grid().point(0);
        let verdict_sides = [node_side(&ids, None), node_side(&SideForm::Lookup, None)];
        let bin = crate::metrics::grouped::JoinOp::of(pulsus_promql::BinOp::Div)
            .expect("a pushed operator");
        let text = grouped::match_verdict_fetch(
            &verdict_sides[0].sql(),
            &verdict_sides[1].sql(),
            at,
            bin,
            &spec_on,
        );
        row(
            "verdict, a listed raw side and a looked-up side",
            match_verdict(&cq, &spec_on, bin, &verdict_sides, at),
            (Series, None, Forms::Two(Inline, Lookup), Rows),
            text,
        );
        let tables = routed::RoutedTables {
            level: "metric_samples_60s",
            samples: "s",
            hist: "h",
            labels: "l",
            shard: "1",
        };
        let window = routed::RoutedWindow {
            level: (1_000, 2_000),
            raw: (900, 2_000),
        };
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let (stmt, named) = routed(
            &cq,
            &tables,
            "m",
            &window,
            &[],
            Some("'1'".to_string()),
            "IDS".to_string(),
            cap,
        );
        let text = routed::routed_fetch(
            &case_tenant,
            &tables,
            "m",
            &window,
            &[],
            Some("'1'".to_string()),
            "IDS".to_string(),
            cap,
        )
        .sql;
        row(
            "routed",
            stmt,
            (Series, Some(ChargeRule::Routed), one(Inline), List),
            text,
        );
        row(
            "routed_again",
            routed_again(&cq, &tables, "m", (900, 2_000), &named),
            (Series, Some(ChargeRule::RoutedRaw), one(Inline), List),
            routed::routed_again(&case_tenant, &tables, "m", (900, 2_000), &named),
        );
        let per_point = crate::metrics::grouped::RunForm::PerPoint;
        row(
            "level_grouped",
            level_grouped(
                &cq,
                &tables,
                1,
                "",
                &lits,
                &[1, 2],
                grid(),
                (1, 2),
                GroupedOp::Max,
                &ScalarSteps::NONE,
                per_point,
            ),
            (Samples, Some(ChargeRule::LevelRuns), one(Array), List),
            grouped::level_runs_fetch(
                &case_tenant,
                tables.level,
                tables.hist,
                tables.shard,
                1,
                "",
                &lits,
                &[1, 2],
                grid(),
                (1, 2),
                GroupedOp::Max,
                &ScalarSteps::NONE,
                per_point,
            ),
        );
        let data_window = crate::metrics::matcher::DataWindow {
            start_ms: 0,
            end_ms: 3_600_000,
        };
        row(
            "split_lookup",
            split_lookup(&cq, "ser", "lab", "m", data_window, &[], 256),
            (Series, None, one(Lookup), Rows),
            crate::metrics::render::series::split_lookup_query(
                &case_tenant,
                "ser",
                "lab",
                "m",
                data_window,
                &[],
                256,
            ),
        );
        assert!(failures.is_empty(), "T63a-2:\n{}", failures.join("\n"));
    }

    /// **T63a-1**: only `render` makes a statement; the engine's PromQL
    /// entries take a meter or a statement, and every transport entry
    /// borrows its text; no carrier holds a text; a label source is
    /// produced only where its owner decides it.
    #[test]
    fn t63a_1_only_render_makes_a_statement() {
        use crate::metrics::series::tests::metrics_product;
        use crate::metrics::tests::code;
        let files: Vec<(String, String)> = metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect();
        let file = |wanted: &str| {
            files
                .iter()
                .find(|(name, _)| name == wanted)
                .map(|(_, t)| t.as_str())
                .unwrap_or_else(|| panic!("no {wanted}"))
        };
        // A function's signature: from `fn name` to its body's brace.
        let signature = |text: &str, name: &str| -> Vec<String> {
            text.match_indices(&format!("fn {name}"))
                .filter(|(at, _)| {
                    let rest = &text[at + 3 + name.len()..];
                    rest.starts_with('(') || rest.starts_with('<')
                })
                .map(|(at, _)| text[at..at + text[at..].find('{').unwrap_or(0)].to_string())
                .collect()
        };
        let mut failures = Vec::new();
        for (name, text) in &files {
            for (at, _) in text.match_indices("Statement {") {
                let before = &text[text[..at].rfind('\n').map_or(0, |n| n + 1)..at];
                // A return type names the type; it builds nothing.
                let declares = ["struct ", "impl ", "for ", "-> "]
                    .iter()
                    .any(|d| before.ends_with(d));
                let longer = before
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_');
                if !declares && !longer && name != "render/mod.rs" {
                    let line = text[..at].matches('\n').count() + 1;
                    failures.push(format!("{name}:{line}: builds a `Statement`"));
                }
            }
            if text.contains("Meter::new(") {
                failures.push(format!("{name}: `Meter::new(` in product code"));
            }
        }
        let exec = file("exec.rs");
        // Step 9c: none takes settings beside the statement that holds them.
        for (entry, takes) in [
            ("fetch_charged", ["stmt: Statement", "meter: &mut Meter"]),
            (
                "fetch_each_charged",
                ["stmt: Statement", "meter: &mut Meter"],
            ),
            ("fetch_lookup", ["stmt: &Statement", ""]),
        ] {
            let sigs = signature(exec, entry);
            if sigs.len() != 1
                || takes.iter().any(|t| !sigs[0].contains(t))
                || sigs[0].contains("settings")
            {
                failures.push(format!(
                    "exec.rs: `{entry}` does not take {takes:?}: {sigs:?}"
                ));
            }
        }
        // The transport and the uncharged entries own their text, as on
        // the base: an owned text is dropped where its stream opens. Step
        // 9c: a read reaches the transport with its own settings.
        for (name, entry, takes) in [
            ("dispatch.rs", "fetch_rows_with", "sent: Outgoing<"),
            ("dispatch.rs", "fetch_rows_charged_bytes", "sent: Outgoing<"),
            (
                "dispatch.rs",
                "fetch_each_charged",
                "sent: Outgoing<Statement>",
            ),
            ("dispatch.rs", "stream", "sql: String"),
            ("exec.rs", "fetch_text", "text: BareText"),
        ] {
            let sigs = signature(file(name), entry);
            if sigs.is_empty() || sigs.iter().any(|s| !s.contains(takes)) {
                failures.push(format!(
                    "{name}: `{entry}` does not take `{takes}`: {sigs:?}"
                ));
            }
        }
        // §2.3's carriers hold statements.
        let block = |text: &str, head: &str| -> String {
            let at = text.find(head).unwrap_or_else(|| panic!("no `{head}`"));
            text[at..at + text[at..].find("\n}").expect("its end")].to_string()
        };
        for (head, field) in [
            ("enum SelectorFetchPlan {", "sqls: Vec<String>"),
            ("enum SelectorFetchPlan {", "sql: String"),
            ("struct RollupFetch {", "sql: String"),
            // Step 9c: a discovery read waits with its settings.
            ("enum DiscoveryQuery {", "String"),
        ] {
            if block(exec, head).contains(field) {
                failures.push(format!("exec.rs: `{head}` holds `{field}`"));
            }
        }
        if block(file("shape.rs"), "struct StagedNode {").contains("sql: Option<String>") {
            failures.push("shape.rs: `struct StagedNode {` holds a `String`".to_string());
        }
        if block(file("render/sample.rs"), "struct MultiSql {").contains("String") {
            failures.push("render/sample.rs: `struct MultiSql {` holds `String`".to_string());
        }
        if !file("series.rs").contains("fetch_lookup") {
            failures.push("series.rs: the lookups are not sent by `fetch_lookup`".to_string());
        }
        // A label source is produced in `labels_from` and in `render`; any
        // other mention is a match pattern on a returned value.
        for (name, text) in &files {
            if name == "render/names.rs" || name == "render/mod.rs" {
                continue;
            }
            for (at, _) in text.match_indices("LabelSource::") {
                let line_start = text[..at].rfind('\n').map_or(0, |n| n + 1);
                let line_end = at + text[at..].find('\n').unwrap_or(text.len() - at);
                let arm = text[at..line_end].contains("=>");
                let tested = text[line_start..at].ends_with("labels_from(), ");
                if !arm && !tested {
                    let line = text[..at].matches('\n').count() + 1;
                    failures.push(format!("{name}:{line}: a label source decided here"));
                }
            }
        }
        assert!(failures.is_empty(), "T63a-1:\n{}", failures.join("\n"));
    }

    /// **T64-8** (issue #989 step 6.4a): the check allocates nothing: over a
    /// 100,000-ID listed read and over C1 case 13's level read, `at_build`
    /// marks each and allocates nothing while it runs.
    #[test]
    fn t64_8_the_check_allocates_nothing() {
        use crate::metrics::compiled::tests::{TEST_GRID, compiled_for};
        use crate::metrics::promql_recent::tests::alloc_meter;
        let tenant = t2();
        let cq = compiled_for(&TEST_GRID, &tenant);
        let lits: Vec<FpLiteral> = (0..100_000u128)
            .map(|v| Fingerprint::from_raw(9_100_000 + v).sql_literal())
            .collect();
        let listed = sample::paired_fetch(
            &tenant,
            "metric_samples",
            "metric_hist_samples",
            sample::PairedSeries::List(&lits),
            1_764_999_700_000,
            1_765_000_000_000,
        );
        let c1 = include_str!("../../../tests/golden/promql_compiler/c1.txt");
        let at = c1.find("=== case 13 tenant 't2':").expect("case 13");
        let rest = &c1[at..];
        let rest = &rest[rest.find("-- statements ").expect("its statements")..];
        let level = rest[rest.find('\n').expect("a line") + 1..]
            .split("\n-- end\n")
            .next()
            .expect("its statement")
            .to_string();
        let mut failures = Vec::new();
        for (name, sql) in [("listed", listed), ("level", level)] {
            let mut stmt = Statement::new(
                sql,
                Facts::new(
                    ReadShape::Samples,
                    None,
                    Forms::One(Form::Inline),
                    LabelSource::List,
                ),
            );
            alloc_meter::watch();
            check::at_build(&mut stmt, &cq);
            let count = alloc_meter::count();
            let _ = alloc_meter::stop();
            if count != 0 || !stmt.checked() {
                failures.push(format!(
                    "{name}: {count} allocations, checked {}",
                    stmt.checked()
                ));
            }
        }
        assert!(failures.is_empty(), "T64-8:\n{}", failures.join("\n"));
    }

    /// **T64-9** (issue #989 step 6.4a, plan §2.4): every builder branch,
    /// through the constructor that wraps it, for the default tenant and
    /// `t2`, on a 61-point and a one-point grid: every statement is marked
    /// and none is refused. The branch dimensions and their inputs are
    /// plan §2.4's table's and the architect's render's
    /// (`branch_render_tests.rs`, sha256 0258fe50…); the ID statements of
    /// the series builders are read through the constructors that embed
    /// them. A branch added later needs a row here.
    #[test]
    fn t64_9_every_builder_branch_passes_the_check() {
        use super::super::grouped::{Arm, JoinShape, JoinSide, MatchSpec, RangeShape};
        use crate::metrics::compiled::tests::{TEST_GRID, compiled_for};
        use crate::metrics::matcher::{DataWindow, LabelMatcher, MatchOp};
        use grouped::{BuiltCut, Counts, LevelRead};
        use names::Set;
        use pulsus_model::LabelSet;
        use pulsus_promql::{BinOp, Group};
        use series_where::SeriesTables;
        let quantile = super::super::grouped::Phi::of(0.9).expect("a quantile");
        const NOW_MS: i64 = 1_765_000_000_000;
        fn fps(count: u128) -> Vec<FpLiteral> {
            (0..count)
                .map(|i| Fingerprint::from_raw(9_100_000 + i).sql_literal())
                .collect()
        }
        fn matcher(op: MatchOp, key: &str, value: &str) -> LabelMatcher {
            LabelMatcher {
                key: key.into(),
                op,
                value: value.into(),
            }
        }
        fn grouping(without: bool) -> Grouping {
            Grouping {
                without,
                labels: vec!["i".to_string()],
            }
        }
        let window = DataWindow {
            start_ms: NOW_MS - 30 * 3_600_000,
            end_ms: NOW_MS,
        };
        let matcher_sets: Vec<(&str, Vec<LabelMatcher>)> = vec![
            ("eq", vec![matcher(MatchOp::Eq, "job", "x")]),
            (
                "eq+re",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Re, "i", "a|b"),
                ],
            ),
            (
                "eq+neq",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Neq, "i", "a"),
                ],
            ),
            ("re", vec![matcher(MatchOp::Re, "job", "x|y")]),
            ("nre", vec![matcher(MatchOp::Nre, "job", "y")]),
            ("eq-empty", vec![matcher(MatchOp::Eq, "job", "")]),
            (
                "eq+re+neq",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Re, "i", "a|b"),
                    matcher(MatchOp::Neq, "z", "q"),
                ],
            ),
            (
                "eq+neq-empty",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Neq, "i", ""),
                ],
            ),
            (
                "eq+re-matches-empty",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Re, "i", "a|"),
                ],
            ),
            (
                "eq+nre-matches-empty",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Nre, "i", "a|"),
                ],
            ),
            (
                "eq+neq+neq",
                vec![
                    matcher(MatchOp::Eq, "job", "x"),
                    matcher(MatchOp::Neq, "i", "a"),
                    matcher(MatchOp::Neq, "z", "q"),
                ],
            ),
            // A label value holding a FROM, a WHERE and a table name:
            // quoted, so never a read.
            (
                "eq-quoted-from",
                vec![matcher(MatchOp::Eq, "job", "a FROM metric_samples WHERE b")],
            ),
        ];
        let indexed = SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: Some("metric_label_index"),
            label_values: Some("metric_label_values"),
        };
        let plain = SeriesTables {
            series: "metric_series",
            labels: "metric_labels",
            label_index: None,
            label_values: None,
        };
        let (samples, hists, labels_table) =
            ("metric_samples", "metric_hist_samples", "metric_labels");
        let first_labels = LabelSet::from_verbatim([
            ("job".to_string(), "x".to_string()),
            ("i".to_string(), "a".to_string()),
        ]);
        let second_labels = LabelSet::from_verbatim([
            ("job".to_string(), "x".to_string()),
            ("i".to_string(), "b".to_string()),
        ]);
        let (one_fp, two, three) = (fps(1), fps(2), fps(3));
        let pairs: Vec<(FpLiteral, &LabelSet)> =
            vec![(two[0], &first_labels), (two[1], &second_labels)];
        let list = sample::render_fingerprint_list(&two);
        let known_members = grouped::members_known(&pairs);
        let (lo, hi) = (NOW_MS - 300_000, NOW_MS);
        let rw = (lo - 300_000, hi);
        let other = routed::hist_part(
            Set::List(&sample::render_fingerprint_list(&one_fp)),
            (lo - 7_200_000, hi - 3_600_000),
        );
        let empty_other = routed::hist_part(Set::List(""), (lo - 7_200_000, hi - 3_600_000));
        let groupings = [
            ("none", None),
            ("by", Some(grouping(false))),
            ("without", Some(grouping(true))),
        ];
        let mut count = 0usize;
        let mut failures: Vec<String> = Vec::new();
        let tenants = [
            (
                "default",
                Tenant::from_header(None, false).expect("a tenant"),
            ),
            ("t2", t2()),
        ];
        for points in [61u32, 1] {
            let grid = if points == 1 {
                Grid {
                    start_ms: NOW_MS,
                    step_ms: 60_000,
                    points: 1,
                    lookback_ms: 300_000,
                    later_ms: Some(0),
                }
            } else {
                Grid {
                    start_ms: NOW_MS - 3_600_000,
                    step_ms: 60_000,
                    points,
                    lookback_ms: 300_000,
                    later_ms: Some(0),
                }
            };
            let spec = |name: &'static str, func: PushedRangeFn| SideSpec {
                func,
                range_ms: 300_000,
                scale: None,
                grid,
                metric_name: name,
            };
            for (tn, tenant) in &tenants {
                let cq = compiled_for(&TEST_GRID, tenant);
                let mut put = |name: String, stmt: Statement| {
                    count += 1;
                    if !stmt.checked() {
                        let why = check::walk(
                            stmt.sql(),
                            &check::ContractTables::for_statement(&cq, &stmt),
                            tenant,
                        );
                        failures.push(format!("{name} grid={points}:{tn}: {why:?}"));
                    }
                };
                // The series builders, each read through the constructor
                // that embeds it.
                for (mn, ms) in &matcher_sets {
                    for (bn, ids) in [
                        (
                            "historical_series_subquery",
                            series::historical_series_subquery(
                                tenant,
                                "metric_series",
                                labels_table,
                                "m_total",
                                window,
                                ms,
                            ),
                        ),
                        (
                            "name_matcher_ids_query",
                            series::name_matcher_ids_query(
                                tenant,
                                "metric_series",
                                labels_table,
                                &[matcher(MatchOp::Re, "__name__", "m_.*")],
                                ms,
                                window,
                            ),
                        ),
                        (
                            "nameless_ids_query indexed",
                            series::nameless_ids_query(tenant, indexed, ms, window),
                        ),
                        (
                            "nameless_ids_query plain",
                            series::nameless_ids_query(tenant, plain, ms, window),
                        ),
                    ] {
                        put(
                            format!("paired_multi over {bn} {mn}"),
                            paired_multi(
                                &cq,
                                samples,
                                hists,
                                sample::PairedSeries::Ids(&ids),
                                lo,
                                hi,
                            ),
                        );
                    }
                    for (tb, tt) in [("indexed", indexed), ("plain", plain)] {
                        let r_sql = series::nameless_resolution_query(tenant, tt, ms, window, 300);
                        put(
                            format!("range_by_mem over nameless_resolution_query {mn} {tb}"),
                            range_by_mem(
                                &cq,
                                samples,
                                hists,
                                None,
                                grid,
                                300_000,
                                RangeAggOp::Sum,
                                &ScalarSteps::NONE,
                                PushedRangeFn::Rate,
                                &r_sql,
                                300,
                            ),
                        );
                    }
                    put(
                        format!("split_lookup {mn}"),
                        split_lookup(
                            &cq,
                            "metric_series",
                            labels_table,
                            "m_total",
                            window,
                            ms,
                            50_000,
                        ),
                    );
                }
                let ids = series::historical_series_subquery(
                    tenant,
                    "metric_series",
                    labels_table,
                    "m_total",
                    window,
                    &matcher_sets[1].1,
                );
                let nameless_ids =
                    series::nameless_ids_query(tenant, indexed, &matcher_sets[1].1, window);
                let r_sql = series::nameless_resolution_query(
                    tenant,
                    indexed,
                    &matcher_sets[1].1,
                    window,
                    300,
                );
                // sample::paired_fetch: list; lookup.
                put(
                    "paired List".into(),
                    paired(&cq, samples, hists, &two, lo, hi),
                );
                put(
                    "paired_multi Ids".into(),
                    paired_multi(&cq, samples, hists, sample::PairedSeries::Ids(&ids), lo, hi),
                );
                // sample::labelled_paired_fetch: named and name-less; guard
                // off and on.
                for guard in [None, Some(300u64)] {
                    let labels = series::series_labels_by_fingerprint(
                        tenant,
                        labels_table,
                        &["target_info".to_string()],
                        &ids,
                    );
                    put(
                        format!("labelled named guard={guard:?}"),
                        labelled(&cq, samples, hists, &ids, &labels, "labels", guard, lo, hi),
                    );
                    let nl =
                        series::nameless_series_labels(tenant, labels_table, &nameless_ids, 300);
                    put(
                        format!("labelled nameless guard={guard:?}"),
                        labelled(
                            &cq,
                            samples,
                            hists,
                            &nameless_ids,
                            &nl,
                            "concat(labels, '\\n', metric_name)",
                            guard,
                            lo,
                            hi,
                        ),
                    );
                }
                // sample::paired_fetch_merged: one window; two.
                let part = |fps: &'static [FpLiteral], shift: i64| sample::PairedPart {
                    fps,
                    lower_excl_ms: lo - shift,
                    upper_incl_ms: hi - shift,
                };
                let two_s: &'static [FpLiteral] = Box::leak(two.clone().into_boxed_slice());
                let one_s: &'static [FpLiteral] = Box::leak(one_fp.clone().into_boxed_slice());
                put(
                    "paired_merged 1 window".into(),
                    paired_merged(&cq, samples, hists, &[part(two_s, 0)]),
                );
                put(
                    "paired_merged 2 windows".into(),
                    paired_merged(
                        &cq,
                        samples,
                        hists,
                        &[part(two_s, 0), part(one_s, 3_600_000)],
                    ),
                );
                let fitted = sample::FittedSet::of(three.to_vec()).expect("fits");
                put(
                    "multi_floats".into(),
                    multi_floats(&cq, samples, &fitted, lo, hi),
                );
                put(
                    "multi_hists".into(),
                    multi_hists(&cq, hists, &fitted, lo, hi),
                );
                for op in [
                    GroupedOp::Min,
                    GroupedOp::Max,
                    GroupedOp::Count,
                    GroupedOp::Group,
                    GroupedOp::Fold(RangeAggOp::Sum),
                    GroupedOp::Fold(RangeAggOp::Stddev),
                    GroupedOp::Fold(RangeAggOp::Quantile(quantile)),
                ] {
                    put(
                        format!("grouped {op:?}"),
                        grouped(
                            &cq,
                            samples,
                            hists,
                            &three,
                            &[0, 0, 1],
                            grid,
                            lo,
                            hi,
                            op,
                            &ScalarSteps::NONE,
                            grouped::RunShape::of(
                                grid,
                                lo,
                                hi,
                                crate::metrics::grouped::RunForm::PerPoint,
                            ),
                        ),
                    );
                    for (gn, gr) in &groupings {
                        for name_in_key in [false, true] {
                            put(
                                format!("grouped_by_mem {op:?} {gn} name_in_key={name_in_key}"),
                                grouped_by_mem(
                                    &cq,
                                    samples,
                                    hists,
                                    &nameless_ids,
                                    &r_sql,
                                    gr.as_ref(),
                                    name_in_key,
                                    grid,
                                    lo,
                                    hi,
                                    op,
                                    &ScalarSteps::NONE,
                                    Some(50_000),
                                    grouped::is_instant(grid, lo, hi),
                                ),
                            );
                        }
                    }
                }
                for op in [
                    RangeAggOp::Sum,
                    RangeAggOp::Avg,
                    RangeAggOp::Count,
                    RangeAggOp::Min,
                    RangeAggOp::Max,
                    RangeAggOp::Group,
                    RangeAggOp::Stddev,
                    RangeAggOp::Stdvar,
                    RangeAggOp::Quantile(quantile),
                ] {
                    for func in [
                        PushedRangeFn::Rate,
                        PushedRangeFn::Irate,
                        PushedRangeFn::Increase,
                    ] {
                        for (gn, gr) in &groupings {
                            for scope in [None, Some("metric_name = 'm_total'")] {
                                put(
                                    format!("range {op:?} {func:?} {gn} scope={}", scope.is_some()),
                                    range(
                                        &cq,
                                        samples,
                                        hists,
                                        labels_table,
                                        &SideForm::Lookup,
                                        &ids,
                                        scope,
                                        gr.as_ref(),
                                        grid,
                                        300_000,
                                        op,
                                        &ScalarSteps::NONE,
                                        func,
                                    ),
                                );
                            }
                            put(
                                format!("range_by_mem {op:?} {func:?} {gn}"),
                                range_by_mem(
                                    &cq,
                                    samples,
                                    hists,
                                    gr.as_ref(),
                                    grid,
                                    300_000,
                                    op,
                                    &ScalarSteps::NONE,
                                    func,
                                    &r_sql,
                                    300,
                                ),
                            );
                        }
                    }
                }
                // Level nodes, joins and matches, through `node`. The
                // histogram count as exec.rs builds it: a node with a level
                // side always counts its own part (its form's `count_set`),
                // alone or with another selector's; a node with none counts
                // nothing, or the others' parts.
                let level = |built: bool| LevelRead {
                    table: "metric_samples_720s",
                    res_ms: 720_000,
                    served: (lo - 3_600_000, hi),
                    built: built.then_some(BuiltCut {
                        shard: "_shard_num",
                        shards: 2,
                    }),
                    markers_hi: hi,
                };
                let counts_of = |own: &[String], with_own: bool, with_other: bool| {
                    let own: Vec<&str> = if with_own {
                        own.iter().map(String::as_str).collect()
                    } else {
                        vec![]
                    };
                    let others: Vec<&str> = if with_other { vec![&other] } else { vec![] };
                    routed::hist_alternatives(&own, &others)
                };
                let level_counts = [("count own", true, false), ("count own+other", true, true)];
                let raw_counts = [("no count", false, false), ("count other", false, true)];
                for (fname, func) in [
                    ("rate", PushedRangeFn::Rate),
                    ("irate", PushedRangeFn::Irate),
                ] {
                    let sp = spec("m_total", func);
                    for (bn, built) in [("built", true), ("not built", false)] {
                        for (gn, gr) in &groupings {
                            let shape = RangeShape {
                                op: RangeAggOp::Sum,
                                steps: ScalarSteps::NONE,
                                func,
                                selector: 0,
                                metric_name: Some("m_total".to_string()),
                                grouping: gr.clone(),
                                grid,
                                range_ms: 300_000,
                                instant: false,
                                arm: Arm::Raw,
                            };
                            let forms = [
                                (
                                    "Listed",
                                    SideForm::Listed {
                                        list: list.clone(),
                                        members: known_members.clone(),
                                    },
                                ),
                                (
                                    "ListedOnce",
                                    SideForm::ListedOnce {
                                        list: list.clone(),
                                        members: grouped::level_members(&pairs, gr.as_ref()),
                                    },
                                ),
                                ("LookupOnce", SideForm::LookupOnce),
                                // P3b (T-P3b-7): each listed form read
                                // from its table.
                                (
                                    "Table",
                                    SideForm::Table {
                                        once: false,
                                        name: names::TableName::Lhs,
                                    },
                                ),
                                (
                                    "TableOnce",
                                    SideForm::Table {
                                        once: true,
                                        name: names::TableName::Lhs,
                                    },
                                ),
                            ];
                            for (sn, form) in &forms {
                                let own = [routed::hist_part(form.count_set(&ids), rw)];
                                for (cn, wo, wt) in level_counts {
                                    let parts = counts_of(&own, wo, wt);
                                    let counts = Counts {
                                        hist_parts: parts.as_deref(),
                                    };
                                    let side = NodeSide::new(
                                        form,
                                        &ids,
                                        &cq,
                                        samples,
                                        labels_table,
                                        &sp,
                                        rw,
                                        Some(level(built)),
                                    );
                                    put(
                                        format!("node LevelRange {sn} {bn} {fname} {gn} {cn}"),
                                        node(
                                            &cq,
                                            &SidedForm::LevelRange(&shape, None),
                                            &[side],
                                            hists,
                                            grid,
                                            &counts,
                                        ),
                                    );
                                }
                            }
                        }
                    }
                    // Join and match sides: a level side listed or by its
                    // lookup; a raw side by its lookup, or listed (builder
                    // coverage). The built cut on a range grid only.
                    let on_range = grid.points > 1;
                    let listed_form = SideForm::Listed {
                        list: list.clone(),
                        members: known_members.clone(),
                    };
                    // P3b (T-P3b-7): a level side read from its table,
                    // named by its place (`TableName::of_side`).
                    let table_form = |i: usize| SideForm::Table {
                        once: false,
                        name: names::TableName::of_side(i),
                    };
                    let (table_l, table_r) = (table_form(0), table_form(1));
                    let kinds: [(&str, &SideForm, bool, &str); 5] = [
                        ("level Known", &listed_form, true, "m_total"),
                        ("level Ids", &SideForm::Lookup, true, "m_total"),
                        ("raw Known", &listed_form, false, "n_total"),
                        ("raw Ids", &SideForm::Lookup, false, "n_total"),
                        ("level Table", &table_l, true, "m_total"),
                    ];
                    let (spec_m, spec_n) = (spec("m_total", func), spec("n_total", func));
                    let join_side = |name: &str| JoinSide {
                        func,
                        selector: 0,
                        metric_name: name.to_string(),
                        range_ms: 300_000,
                        scale: None,
                        grid,
                        arm: Arm::Raw,
                    };
                    for (ln, lform, llevel, lname) in kinds {
                        for (rn, rform, rlevel, rname) in kinds {
                            let rform = if rn == "level Table" { &table_r } else { rform };
                            let (lf, llv, rf, rlv) = (lform, llevel, rform, rlevel);
                            let lsp = if lname == "m_total" { &spec_m } else { &spec_n };
                            let rsp = if rname == "m_total" { &spec_m } else { &spec_n };
                            let sides = || {
                                [
                                    NodeSide::new(
                                        lf,
                                        &ids,
                                        &cq,
                                        samples,
                                        labels_table,
                                        lsp,
                                        rw,
                                        llv.then(|| level(on_range)),
                                    ),
                                    NodeSide::new(
                                        rf,
                                        &ids,
                                        &cq,
                                        samples,
                                        labels_table,
                                        rsp,
                                        rw,
                                        rlv.then(|| level(on_range)),
                                    ),
                                ]
                            };
                            let own: Vec<String> = [(lf, llv), (rf, rlv)]
                                .into_iter()
                                .filter(|(_, lv)| *lv)
                                .map(|(f, _)| routed::hist_part(f.count_set(&ids), rw))
                                .collect();
                            let forms = if own.is_empty() {
                                raw_counts
                            } else {
                                level_counts
                            };
                            for (cn, wo, wt) in forms {
                                let parts = counts_of(&own, wo, wt);
                                let counts = Counts {
                                    hist_parts: parts.as_deref(),
                                };
                                for (bn, bin, bool_modifier) in [
                                    ("+", BinOp::Add, false),
                                    (">", BinOp::Gt, false),
                                    ("> bool", BinOp::Gt, true),
                                ] {
                                    let join = JoinShape {
                                        op: RangeAggOp::Sum,
                                        grouping: Some(grouping(false)),
                                        bin: crate::metrics::grouped::JoinOp::of(bin)
                                            .expect("a pushed operator"),
                                        bool_modifier,
                                        lhs: join_side(lname),
                                        rhs: join_side(rname),
                                        matching: None,
                                    };
                                    put(
                                        format!("node Join {ln} {bn} {rn} {fname} {cn}"),
                                        node(
                                            &cq,
                                            &SidedForm::Join(&join),
                                            &sides(),
                                            hists,
                                            grid,
                                            &counts,
                                        ),
                                    );
                                }
                                for (gname, group) in [
                                    ("one-to-one", Group::OneToOne),
                                    ("group_left", Group::Left(vec!["role".into()])),
                                    ("group_right", Group::Right(vec!["role".into()])),
                                ] {
                                    let join = JoinShape {
                                        op: RangeAggOp::Sum,
                                        grouping: None,
                                        bin: crate::metrics::grouped::JoinOp::of(BinOp::Mul)
                                            .expect("a pushed operator"),
                                        bool_modifier: false,
                                        lhs: join_side(lname),
                                        rhs: join_side(rname),
                                        matching: Some(MatchSpec {
                                            on: true,
                                            labels: vec!["i".into()],
                                            group,
                                        }),
                                    };
                                    put(
                                        format!("node match {ln} {gname} {rn} {fname} {cn}"),
                                        node(
                                            &cq,
                                            &SidedForm::Join(&join),
                                            &sides(),
                                            hists,
                                            grid,
                                            &counts,
                                        ),
                                    );
                                }
                            }
                        }
                    }
                }
                // Routed reads, every fit form, and the raw re-read.
                let tables = routed::RoutedTables {
                    level: "metric_samples_720s",
                    samples,
                    hist: hists,
                    labels: labels_table,
                    shard: "_shard_num",
                };
                let raw_tables = routed::RoutedTables {
                    level: "",
                    ..tables
                };
                let routed_window = routed::RoutedWindow {
                    level: (lo - 3_600_000, hi),
                    raw: rw,
                };
                for (on, others) in [
                    ("no others", vec![]),
                    ("one other", vec![other.as_str()]),
                    ("an empty other", vec![empty_other.as_str()]),
                ] {
                    for (kn, known) in [("Inline", Some(list.clone())), ("Lookup", None)] {
                        for (capn, cap) in [("cap", u64::MAX), ("tight", 900)] {
                            let (stmt, named) = routed(
                                &cq,
                                &tables,
                                "m_total",
                                &routed_window,
                                &others,
                                known.clone(),
                                ids.clone(),
                                cap,
                            );
                            let inline = matches!(named, Named::Inline { .. });
                            put(format!("routed {kn} {on} {capn} inline={inline}"), stmt);
                        }
                    }
                }
                for (kn, named) in [
                    ("Inline", Named::Inline { list: list.clone() }),
                    ("Lookup", Named::Lookup { ids: ids.clone() }),
                ] {
                    put(
                        format!("routed_again {kn}"),
                        routed_again(&cq, &raw_tables, "m_total", rw, &named),
                    );
                }
            }
        }
        assert!(
            failures.is_empty(),
            "T64-9: {} of {count} statements refused:\n{}",
            failures.len(),
            failures.join("\n")
        );
        // The matrix's size (plan §2.4: 2,908; P3b adds 1,056 table-form
        // statements: 192 level ranges, 864 joins and matches; P5b's `group`
        // adds 108), so a dimension dropped later is seen.
        assert_eq!(count, 4_480, "T64-9: the matrix's size");
    }

    /// **T-P3b-7** (plan-P3b §2.6): the prototype's 12j and 13p table
    /// statements as sent (tenant `t2`), checked with the facts that name
    /// their tables: marked; with facts that name none: unmarked, the
    /// table's `FROM` read as a level read without a `WHERE`; and a table
    /// statement left unmarked is refused by `phase` as unchecked, not as a
    /// tenancy breach.
    #[test]
    fn t_p3b_7_a_table_read_is_no_stored_read() {
        use crate::metrics::compiled::tests::{TEST_GRID, compiled_for};
        let tenant = t2();
        let cq = compiled_for(&TEST_GRID, &tenant);
        let hist = cq.config().hist_samples_table.clone();
        let table = Form::Table { once: false };
        let once = Form::Table { once: true };
        let texts = [
            (
                "12j",
                include_str!("../../../tests/golden/promql_compiler/p3b_12j_table.txt"),
                Forms::Two(table, table),
                Forms::Two(Form::Inline, Form::Inline),
            ),
            (
                "13p",
                include_str!("../../../tests/golden/promql_compiler/p3b_13p_table.txt"),
                Forms::One(once),
                Forms::One(Form::Array),
            ),
        ];
        let mut failures = Vec::new();
        for (what, text, with, without) in texts {
            // The fixture's tables are `_dist`; the test config's raw
            // histogram table is its own name.
            let text = text.replace("metric_hist_samples_dist", &hist);
            let stmt = |forms| {
                Statement::unchecked_for_test(
                    &text,
                    ReadShape::Samples,
                    Some(sentinels()),
                    forms,
                    LabelSource::Groups,
                )
            };
            let mut marked = stmt(with);
            check::at_build(&mut marked, &cq);
            if !marked.checked() {
                let why = check::walk(
                    &text,
                    &check::ContractTables::for_statement(&cq, &marked),
                    &tenant,
                );
                failures.push(format!("{what} with its tables: unmarked, {why:?}"));
            }
            let mut bare = stmt(without);
            check::at_build(&mut bare, &cq);
            let why = check::walk(
                &text,
                &check::ContractTables::for_statement(&cq, &bare),
                &tenant,
            );
            let tenancy = matches!(&why, Err(b) if b.rule == check::Rule::Tenancy
                && b.detail == "a read without a WHERE");
            if bare.checked() || !tenancy {
                failures.push(format!(
                    "{what} without its tables: checked {}, {why:?}",
                    bare.checked()
                ));
            }
            let left = stmt(with);
            let got = check::phase([&left], &cq);
            if !matches!(&got, Err(crate::logql::error::ReadError::Contract(b)) if *b == check::UNCHECKED)
            {
                failures.push(format!("{what} unmarked, through phase: {got:?}"));
            }
        }
        assert!(failures.is_empty(), "T-P3b-7:\n{}", failures.join("\n"));
    }

    /// **T63a-4** (its packing half): every combination of the four facts
    /// comes back as it went in.
    #[test]
    fn t63a_4_the_facts_round_trip() {
        use Form::{Array, Inline, Lookup, Tuple};
        // P3b (T-P3b-5): both table forms, in every pair.
        let (table, table_once) = (Form::Table { once: false }, Form::Table { once: true });
        let rules = [
            None,
            Some(ChargeRule::Every),
            Some(ChargeRule::SampleArms),
            Some(ChargeRule::Routed),
            Some(ChargeRule::RoutedRaw),
            Some(ChargeRule::KeyedValues),
            Some(ChargeRule::MemRuns),
            Some(sentinels()),
            Some(ChargeRule::PerCopy),
        ];
        let forms_of = [Inline, Lookup, Array, Tuple, table, table_once];
        let mut forms = Vec::new();
        for first in forms_of {
            forms.push(Forms::One(first));
            for second in forms_of {
                forms.push(Forms::Two(first, second));
            }
        }
        let mut failures = Vec::new();
        for shape in [ReadShape::Samples, ReadShape::Series] {
            for rule in rules {
                for form in &forms {
                    for labels in [
                        LabelSource::List,
                        LabelSource::Rows,
                        LabelSource::Groups,
                        LabelSource::PerRead,
                    ] {
                        let facts = Facts::new(shape, rule, *form, labels);
                        let back = (facts.shape(), facts.charge(), facts.forms(), facts.labels());
                        if back != (shape, rule, *form, labels) {
                            failures.push(format!("{:?} → {back:?}", (shape, rule, form, labels)));
                        }
                        // The checked mark is its own bit: set, every fact
                        // reads back, and unset by a new word.
                        let mut marked = facts;
                        marked.0 |= Facts::CHECKED;
                        let again = (
                            marked.shape(),
                            marked.charge(),
                            marked.forms(),
                            marked.labels(),
                        );
                        if again != back || facts.0 & Facts::CHECKED != 0 {
                            failures.push(format!(
                                "checked {:?} → {again:?}",
                                (shape, rule, form, labels)
                            ));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "T63a-4:\n{}", failures.join("\n"));
        assert_eq!(size_of::<Statement>(), 24, "T-P3b-5: a statement's size");
    }

    /// **U9b6-2** (issue #989 step 9b-6): a statement is built deciding
    /// nothing; the set recorded on it is the set it holds, over any other
    /// fact and either mark, and leaves its text, its facts and its mark as
    /// they were.
    #[test]
    fn u9b6_2_a_statement_holds_its_continuations_beside_its_facts() {
        use Continuation::{Follow, Histograms, Reread};
        let sets = [
            Then::NONE,
            Then::ROUTED,
            Then::FOLLOW,
            Then::for_node(false),
            Then::for_node(true),
            Then::of(&[Histograms, Reread, Follow]),
        ];
        let facts = |stmt: &Statement| {
            (
                stmt.sql().to_string(),
                stmt.shape(),
                stmt.charge(),
                stmt.form(),
                stmt.labels_from(),
                stmt.checked(),
            )
        };
        let once = Form::Table { once: true };
        for (shape, charge, forms, labels) in [
            (
                ReadShape::Samples,
                None,
                Forms::One(Form::Inline),
                LabelSource::List,
            ),
            (
                ReadShape::Series,
                Some(ChargeRule::LevelRuns),
                Forms::Two(once, once),
                LabelSource::PerRead,
            ),
        ] {
            for checked in [false, true] {
                let mut built = Statement::unchecked_for_test("S", shape, charge, forms, labels);
                if checked {
                    built.mark_checked();
                }
                assert_eq!(built.then(), Then::NONE, "U9b6-2: as built");
                for then in sets {
                    let got = built.clone().deciding(then);
                    assert_eq!(got.then(), then, "U9b6-2: {shape:?}");
                    assert_eq!(facts(&got), facts(&built), "U9b6-2: {then:?}");
                    // The set recorded last is the set held.
                    assert_eq!(got.deciding(Then::NONE), built, "U9b6-2: {then:?}");
                }
            }
        }
    }

    /// **U9c-2** (issue #989 step 9c): a statement holds what it is sent
    /// with once it is checked: its shape, and the lag guard when its text
    /// reads one table per access, a table sent with it none; beside its
    /// other facts, whichever they are, and kept by a copy.
    #[test]
    fn u9c_2_a_checked_statement_holds_its_settings() {
        const ONE: &str = "SELECT a FROM t WHERE f IN ('1', '?')";
        const NESTED: &str = "SELECT a FROM t WHERE f IN (SELECT f FROM u)";
        const LHS: &str = "SELECT a FROM t WHERE f IN (SELECT fp FROM ids_lhs)";
        const RHS: &str = "SELECT a FROM t WHERE f IN (SELECT fp FROM ids_rhs)";
        // No name is an empty one.
        const NO_NAME: &str = "SELECT a FROM t WHERE f IN (SELECT a FROM (SELECT 1))";
        let table = Form::Table { once: false };
        let (inline, lookup) = (Form::Inline, Form::Lookup);
        for (sql, forms, lag_guard) in [
            (ONE, Forms::One(inline), true),
            (NESTED, Forms::One(lookup), false),
            (LHS, Forms::One(table), true),
            (LHS, Forms::Two(table, inline), true),
            (LHS, Forms::Two(inline, table), false),
            (LHS, Forms::One(inline), false),
            (RHS, Forms::Two(inline, table), true),
            (RHS, Forms::Two(table, table), true),
            (RHS, Forms::One(table), false),
            (NO_NAME, Forms::One(table), false),
            (NO_NAME, Forms::Two(inline, inline), false),
        ] {
            for shape in [ReadShape::Samples, ReadShape::Series] {
                for charge in [None, Some(ChargeRule::Every), Some(ChargeRule::LevelRuns)] {
                    for labels in [LabelSource::List, LabelSource::PerRead] {
                        let case = format!("U9c-2: {sql} {forms:?} {shape:?} {charge:?}");
                        let mut stmt =
                            Statement::unchecked_for_test(sql, shape, charge, forms, labels);
                        stmt.mark_checked();
                        let want = ReadSettings { shape, lag_guard };
                        assert_eq!(stmt.settings(), want, "{case}");
                        assert_eq!(
                            (stmt.shape(), stmt.charge(), stmt.form(), stmt.labels_from()),
                            (shape, charge, forms, labels),
                            "{case}"
                        );
                        assert_eq!((stmt.checked(), stmt.then()), (true, Then::NONE), "{case}");
                        let all = Then::of(&[
                            Continuation::Histograms,
                            Continuation::Reread,
                            Continuation::Follow,
                        ]);
                        let copy = stmt.clone().deciding(all);
                        assert_eq!((copy.settings(), copy.then()), (want, all), "{case}");
                    }
                }
            }
        }
    }

    /// **U9a-1**: the continuations table and the explain-only entries it
    /// writes, by text.
    #[test]
    fn u9a_1_the_continuations_table() {
        use Continuation::{Follow, Histograms, Reread};
        let set = |then: Then| -> Vec<Continuation> {
            [Histograms, Reread, Follow]
                .into_iter()
                .filter(|c| then.has(*c))
                .collect()
        };
        assert_eq!(set(Then::for_node(false)), [Histograms]);
        assert_eq!(set(Then::for_node(true)), [Histograms, Reread]);
        assert_eq!(set(Then::LEVEL_INSTANT), [Reread]);
        assert_eq!(set(Then::ROUTED), [Reread]);
        assert_eq!(set(Then::FOLLOW), [Follow]);
        assert_eq!(set(Then::NONE), []);
        assert_eq!(
            continuation_entry(2, Then::for_node(false)).as_deref(),
            Some("node 2: its selectors are read again if this statement's rows decline it")
        );
        assert_eq!(
            continuation_entry(0, Then::LEVEL_INSTANT).as_deref(),
            Some("node 0: its selectors are read again if this statement's rows decline it")
        );
        assert_eq!(
            continuation_entry(3, Then::FOLLOW).as_deref(),
            Some(
                "node 3: a second statement follows if this statement's rows show one series a group"
            )
        );
        assert_eq!(continuation_entry(1, Then::NONE), None);
        // Step P5a: a set with one more, and both of a looked-up fold's.
        assert_eq!(set(Then::NONE.and(Histograms)), [Histograms]);
        assert_eq!(set(Then::FOLLOW.and(Histograms)), [Histograms, Follow]);
        assert_eq!(
            continuation_entry(3, Then::FOLLOW.and(Histograms)).as_deref(),
            Some(
                "node 3: a second statement follows if this statement's rows show one series a \
                 group; its selector is read again if their rows decline it"
            )
        );
    }

    /// **Review r2, finding 1**: a pushed node's side is given once, so the
    /// way its statement names the side's series and the form the statement
    /// records cannot disagree. `node` takes neither a builder input nor a
    /// form apart; a side's builder input is made in one place, `NodeSide`'s
    /// own `impl`, its series from the side's form; and `NodeSide`'s fields
    /// are private, so no caller sets one without the other.
    #[test]
    fn a_node_side_is_given_once() {
        use crate::metrics::series::tests::metrics_product;
        use crate::metrics::tests::code;
        let files: Vec<(String, String)> = metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect();
        let render = files
            .iter()
            .find(|(name, _)| name == "render/mod.rs")
            .map(|(_, t)| t.as_str())
            .expect("render/mod.rs");
        let mut failures = Vec::new();
        let head = "pub(in crate::metrics) fn node(";
        match render.find(head) {
            None => failures.push(format!("render/mod.rs: no `{head}`")),
            Some(at) => {
                let sig = &render[at..at + render[at..].find('{').unwrap_or(0)];
                for apart in ["SideSql", "SideForm"] {
                    if sig.contains(apart) {
                        failures.push(format!("`node` takes a `{apart}` apart: {sig}"));
                    }
                }
                if !sig.contains("NodeSide") {
                    failures.push(format!("`node` does not take `NodeSide`s: {sig}"));
                }
            }
        }
        match render.find("struct NodeSide") {
            None => failures.push("render/mod.rs: no `struct NodeSide`".to_string()),
            Some(at) => {
                let body = &render[at..at + render[at..].find("\n}").unwrap_or(0)];
                if body.lines().any(|l| l.trim_start().starts_with("pub")) {
                    failures.push(format!("`NodeSide` has a public field:\n{body}"));
                }
            }
        }
        // Every place the product builds a side's builder input, but the
        // builders' own module, which re-names a side it was given.
        let mut built = Vec::new();
        for (name, text) in files.iter().filter(|(name, _)| name != "render/grouped.rs") {
            for (at, _) in text.match_indices("SideSql {") {
                let before = &text[text[..at].rfind('\n').map_or(0, |n| n + 1)..at];
                if before.ends_with("struct ") {
                    continue;
                }
                let line = text[..at].matches('\n').count() + 1;
                // The top-level item the site is in: the last line before it
                // that starts with a letter.
                let item = text[..at]
                    .lines()
                    .rev()
                    .find(|l| l.starts_with(|c: char| c.is_ascii_alphabetic()))
                    .unwrap_or("");
                let fields = &text[at..at + text[at..].find('}').unwrap_or(0)];
                let owned = name == "render/mod.rs"
                    && item.starts_with("impl")
                    && item.contains("NodeSide")
                    && fields.contains("series: self.form.series(");
                built.push((format!("{name}:{line}"), owned));
            }
        }
        if built.len() != 1 || !built[0].1 {
            failures.push(format!(
                "a side's builder input is built at {built:?}, want once, in `NodeSide`'s `impl`"
            ));
        }
        assert!(
            failures.is_empty(),
            "review r2 finding 1:\n{}",
            failures.join("\n")
        );
    }

    /// Issue #989 step 6.3b (plan §2): every item the move takes, by the
    /// `render/` file it lives in. Whole files are listed item by item at
    /// 6.3a's head; `names.rs`' `Member` is left out, because grouped.rs
    /// defines a different `Member` of its own, and so is render/sample.rs'
    /// test-only `preflight_sets`, which the product scan cannot see.
    const MOVED: &[(&str, &[&str])] = &[
        (
            "render/sample.rs",
            &[
                "window_predicate",
                "sample_window",
                "intervals_predicate",
                "fingerprints_predicate",
                "subquery_predicate",
                "sample_fetch",
                "sample_fetch_within",
                "sample_fetch_subquery",
                "sample_fetch_multi",
                "PairedSeries",
                "paired_fetch",
                "paired_fetch_as",
                "labelled_paired_fetch",
                "PairedPart",
                "paired_fetch_merged",
                "HIST_VALUE_COLUMNS",
                "hist_sample_fetch",
                "hist_sample_fetch_subquery",
                "hist_sample_fetch_multi",
                "render_fingerprint_list",
                "render_fingerprint_array",
                "CHUNK_THRESHOLD",
                "chunk_fingerprints",
                "listed_statements",
                "multi_statements",
                "MultiSql",
            ],
        ),
        (
            "render/grouped.rs",
            &[
                "STALE_NAN_DECIMAL",
                "grouped_fetch",
                "is_instant",
                "run_samples",
                "run_body",
                "grouped_fetch_by_mem",
                "range_aggregate_fetch_by_mem",
                "Members",
                "range_aggregate_fetch",
                "range_aggregate_text",
                "series_windows",
                "value_text",
                "value_parts",
                "HISTOGRAM_SENTINEL_KEY",
                "SERIES_SENTINEL_KEY",
                "group_key_expression",
                "range_window",
                "kahan_inc",
                "range_agg_expression",
                "mean_fold",
                "member_rank",
                "values_in_order",
                "write_folded_points",
                "rank_columns",
                "LevelRead",
                "BuiltCut",
                "SideSeries",
                "Counts",
                "members_known",
                "members_known_for",
                "SideSql",
                "level_scan",
                "level_steps",
                "raw_gather_within",
                "series_steps",
                "members",
                "group_key_over",
                "HIST_N_SENTINEL_KEY",
                "aggregate_over",
                "aggregate_over_with",
                "Layout",
                "hist_window",
                "sides_histograms",
                "RowFormat",
                "Rendered",
                "level_aggregate_fetch",
                "level_aggregate_statement",
                "keyed_level",
                "keyed_level_fetch",
                "MATCH_SENTINEL_KEY",
                "match_aggregate_fetch",
                "join_aggregate_fetch",
                "level_members",
            ],
        ),
        (
            "render/series_where.rs",
            &[
                "PromqlRe2Fallback",
                "MatcherTarget",
                "SeriesTables",
                "Lookup",
                "SeriesWhere",
                "profile_series",
                "profile_series_where",
                "profile_head",
                "profile_service_terms",
                "profile_target",
                "anchored_re2_literal_for_test",
                "anchored_re2_literal",
                "matcher_regex_literal",
                "predicate",
                "index_row",
                "day_and_hour",
                "day_text",
                "bits",
                "hour_mask",
            ],
        ),
        (
            "render/names.rs",
            &[
                "SERIES_IDS",
                "SERIES_IDS_SELECT",
                "SERIES_IDS_KNOWN_ABOVE",
                "Col",
                "Set",
                "member",
                "Scope",
                "scope",
                "IdsFrom",
                "series_ids_decl",
                "has",
                "has_decl",
                "SideRole",
                "FormKind",
                "SideForm",
                "side_form",
                "Named",
                "Form",
                "LabelSource",
                "NamedRef",
            ],
        ),
        (
            "render/tenancy.rs",
            &[
                "TenantSql",
                "TenantLit",
                "TableRead",
                "table_read",
                "sql_text",
                "SHARED_MARKERS",
            ],
        ),
        (
            "render/routed.rs",
            &[
                "RoutedTables",
                "RoutedWindow",
                "RoutedFetch",
                "hist_part",
                "HIST_TUPLE",
                "HIST_TUPLE_L",
                "routed_fetch",
                "routed_statement",
                "HistN",
                "hist_n",
                "hist_alternatives",
                "Routed",
                "routed_again",
                "shard_expr",
            ],
        ),
        (
            "render/series.rs",
            &[
                "historical_series_subquery",
                "info_series_cardinality_probe",
                "historical_resolution_query",
                "series_labels_by_fingerprint",
                "nameless_resolution_query",
                "nameless_ids_query",
                "nameless_series_labels",
                "name_matcher_ids_query",
                "name_scope",
                "names_scope",
                "ids_scope",
                "series_read",
                "lookup_tables",
                "nameless_filter",
                "discovery_read",
                "discovery_series_query",
                "split_lookup_query",
            ],
        ),
    ];

    /// The product files of `metrics/`, comment lines dropped.
    fn product() -> Vec<(String, String)> {
        use crate::metrics::series::tests::metrics_product;
        use crate::metrics::tests::code;
        metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect()
    }

    /// Whether `text` defines `name` as a function, type, constant or
    /// trait, at any indentation.
    fn defines(text: &str, name: &str) -> bool {
        defines_at(text, name, r"\s*")
    }

    /// Whether `text` defines `name` as a top-level item: a method of the
    /// same name is another item.
    fn defines_top(text: &str, name: &str) -> bool {
        defines_at(text, name, "")
    }

    fn defines_at(text: &str, name: &str, indent: &str) -> bool {
        regex::Regex::new(&format!(
            r"(?m)^{indent}(pub(\([^)]*\))? )?((const|async|unsafe) )*(fn|struct|enum|const|type|trait|static) {name}\b"
        ))
        .expect("a pattern")
        .is_match(text)
    }

    /// **T63b-1**: every moved item is defined in its `render/` file and
    /// nowhere outside `render/`; the whole files are gone from
    /// `metrics/`.
    #[test]
    fn t63b_1_each_moved_item_lives_in_render() {
        let files = product();
        let mut failures = Vec::new();
        for (target, names) in MOVED {
            let text = files.iter().find(|(n, _)| n == target).map(|(_, t)| t);
            if text.is_none() {
                failures.push(format!("{target}: no such file"));
            }
            for name in *names {
                if text.is_some_and(|t| !defines(t, name)) {
                    failures.push(format!("{target}: `{name}` is not defined here"));
                }
                for (file, other) in &files {
                    if !file.starts_with("render/") && defines_top(other, name) {
                        failures.push(format!("{file}: defines `{name}` (its place is {target})"));
                    }
                }
            }
        }
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/metrics");
        for gone in [
            "sample_sql.rs",
            "grouped_sql.rs",
            "series_where.rs",
            "names.rs",
        ] {
            if dir.join(gone).exists() {
                failures.push(format!("metrics/{gone} still exists"));
            }
        }
        assert!(failures.is_empty(), "T63b-1:\n{}", failures.join("\n"));
    }

    /// **T63b-5**: no `render/` product file names a raw `Fingerprint`
    /// or mints one: the mint (`exec.rs`'s private `sql_literals`) runs
    /// before a builder is called. tenancy.rs's `TenantSql::sql_literal`
    /// is the tenant's literal, not a fingerprint's.
    #[test]
    fn t63b_5_render_takes_minted_fingerprints_only() {
        let raw = regex::Regex::new(r"\bFingerprint\b").expect("a pattern");
        let mut failures = Vec::new();
        for (name, text) in product() {
            if !name.starts_with("render/") {
                continue;
            }
            let line = |at: usize| text[..at].matches('\n').count() + 1;
            for found in raw.find_iter(&text) {
                failures.push(format!("{name}:{}: `Fingerprint`", line(found.start())));
            }
            if name != "render/tenancy.rs" {
                for (at, _) in text.match_indices("sql_literal") {
                    failures.push(format!("{name}:{}: `sql_literal`", line(at)));
                }
            }
        }
        assert!(failures.is_empty(), "T63b-5:\n{}", failures.join("\n"));
    }

    /// **T63c-1** (issue #989 step 6.3c): the request's tenant has one
    /// owner after `compile`. (a) `CompiledQuery` has one `tenant` field,
    /// set only in `compile`. (b) No render constructor takes a `Tenant`.
    /// (c) In exec.rs and series.rs, the functions with a `tenant`
    /// parameter are exactly the request's entries and front stage, the
    /// APIs that send no PromQL query statement, and stage S's label-cache
    /// helpers. (d) The PromQL path's functions read the tenant from the
    /// compiled query alone. (e) `query_inner_facts` and
    /// `explain_only_front` take no tenant, and exec.rs's one `compile(`
    /// call passes the `Front`'s.
    #[test]
    fn t63c_1_the_tenant_has_one_owner_after_compile() {
        use crate::metrics::tests::fn_spans;
        let files = product();
        let file = |wanted: &str| -> &str {
            files
                .iter()
                .find(|(name, _)| name == wanted)
                .map(|(_, t)| t.as_str())
                .unwrap_or_else(|| panic!("no {wanted}"))
        };
        // A function's signature: from `fn name` to its body's brace.
        let signatures = |text: &str, name: &str| -> Vec<String> {
            fn_spans(text, name)
                .into_iter()
                .map(|(a, b)| text[a..a + text[a..b].find('{').unwrap_or(0)].to_string())
                .collect()
        };
        let bodies = |text: &str, name: &str| -> String {
            fn_spans(text, name)
                .into_iter()
                .map(|(a, b)| &text[a..b])
                .collect()
        };
        let takes_tenant =
            regex::Regex::new(r"\b\w+: &('[a-z]+ )?(pulsus_model::)?Tenant\b").expect("a pattern");
        let mut failures = Vec::new();
        // (a)
        let compiled = file("compiled.rs");
        match compiled.find("struct CompiledQuery<'q> {") {
            None => failures.push("(a) compiled.rs: no `struct CompiledQuery<'q> {`".to_string()),
            Some(at) => {
                let fields = &compiled[at..at + compiled[at..].find("\n}").unwrap_or(0)];
                let tenant_fields = fields
                    .lines()
                    .filter(|l| l.trim_start().starts_with("tenant:"))
                    .count();
                if tenant_fields != 1 {
                    failures.push(format!(
                        "(a) `CompiledQuery` has {tenant_fields} `tenant` fields, want 1"
                    ));
                }
            }
        }
        let compile = fn_spans(compiled, "compile");
        let mut built = 0;
        for (name, text) in &files {
            for (at, _) in text.match_indices("CompiledQuery {") {
                let line = &text[text[..at].rfind('\n').map_or(0, |n| n + 1)..at];
                if line.contains("struct ") || line.contains("impl") || line.contains("-> ") {
                    continue;
                }
                built += 1;
                let literal = &text[at..at + text[at..].find("\n        }").unwrap_or(0)];
                let in_compile =
                    name == "compiled.rs" && compile.iter().any(|&(a, b)| at > a && at < b);
                if !in_compile || !literal.contains("tenant") {
                    failures.push(format!(
                        "(a) {name}: a `CompiledQuery` built outside `compile` or with no tenant"
                    ));
                }
            }
        }
        if built == 0 {
            failures.push("(a) no `CompiledQuery` is built".to_string());
        }
        // (b) 6.3a's constructors, the node's side, and the two statement
        // choices the executor calls.
        for (name, ctors) in [
            (
                "render/mod.rs",
                &[
                    "paired",
                    "paired_multi",
                    "multi_floats",
                    "multi_hists",
                    "paired_merged",
                    "labelled",
                    "grouped",
                    "grouped_by_mem",
                    "range",
                    "range_by_mem",
                    "node",
                    "new",
                    "routed_as",
                    "routed_again",
                    "split_lookup",
                    // Issue #989 step P2: the verdict.
                    "match_verdict",
                ][..],
            ),
            (
                "render/sample.rs",
                &["listed_statements", "multi_statements"][..],
            ),
        ] {
            for ctor in ctors {
                let sigs = signatures(file(name), ctor);
                if sigs.is_empty() {
                    failures.push(format!("(b) {name}: no `fn {ctor}`"));
                }
                for sig in sigs.iter().filter(|s| s.contains("Tenant")) {
                    failures.push(format!("(b) {name}: `{ctor}` takes a tenant: {sig}"));
                }
            }
        }
        // (c)
        let want: std::collections::BTreeSet<(&str, &str)> = [
            ("exec.rs", "query"),
            ("exec.rs", "query_explained"),
            ("exec.rs", "query_with_facts"),
            ("exec.rs", "query_explain_only"),
            ("exec.rs", "query_inner"),
            ("exec.rs", "discovery_series"),
            ("exec.rs", "label_discovery"),
            ("exec.rs", "discovery_query_for"),
            ("exec.rs", "discovery_multi_query"),
            ("exec.rs", "probe_distinct_names"),
            ("exec.rs", "label_names"),
            ("exec.rs", "discovery_metric_names"),
            ("exec.rs", "label_values"),
            ("exec.rs", "series"),
            ("exec.rs", "exemplars"),
            ("exec.rs", "metadata"),
            ("exec.rs", "tsdb_status"),
            ("series.rs", "cache_groups"),
            ("series.rs", "first_answers"),
        ]
        .into_iter()
        .collect();
        let head = regex::Regex::new(r"(?m)^\s*(pub(\([^)]*\))? )?(async )?fn ([a-z_0-9]+)")
            .expect("a pattern");
        let mut got = std::collections::BTreeSet::new();
        for name in ["exec.rs", "series.rs"] {
            let text = file(name);
            for captures in head.captures_iter(text) {
                let at = captures.get(0).expect("the match").start();
                let sig = &text[at..at + text[at..].find('{').unwrap_or(0)];
                if takes_tenant.is_match(sig) {
                    got.insert((name, captures.get(4).expect("the name").as_str()));
                }
            }
        }
        for extra in got.difference(&want) {
            failures.push(format!("(c) {extra:?} takes a tenant"));
        }
        for missing in want.difference(&got) {
            failures.push(format!("(c) {missing:?} no longer takes a tenant"));
        }
        // (d) the functions after `compile`: their only tenant is the
        // compiled query's.
        let word = regex::Regex::new(r"\btenant\b").expect("a pattern");
        for (name, fns) in [
            (
                "exec.rs",
                &[
                    "read_filled",
                    "read_selectors",
                    "level_side",
                    "concrete_raw_side",
                    "concrete_fetch_plan",
                    "multi_fetch_plan",
                    // Step 9b-3: the one stager, what its forms render,
                    // and its declined nodes' reads.
                    "stage_node",
                    "stage_form",
                    "render_as",
                    "render_sides",
                    "write_fallbacks",
                    "read_listed_together",
                    "merged_listed_read",
                    "rollup_fetch_plan",
                    "choose_routed",
                    "routed_plan",
                    "fetch_raw_again",
                    "grouped_statement",
                    "read_declined",
                    // Issue #989 step P2: the verdict's sides.
                    "render_verdict",
                    // Issue #989 step P9: the raw push's staging.
                    "stage_raw_again",
                    "raw_again",
                    "mem_of_lookup",
                    "follow_if_any",
                ][..],
            ),
            ("series.rs", &["take_series", "split"][..]),
        ] {
            for fn_name in fns {
                let body = bodies(file(name), fn_name);
                if body.is_empty() {
                    failures.push(format!("(d) {name}: no `fn {fn_name}`"));
                }
                for found in word.find_iter(&body) {
                    let before = &body[..found.start()];
                    let after = &body[found.end()..];
                    let read = (before.ends_with("cq.") || before.ends_with("compiled."))
                        && after.starts_with("()");
                    if !read {
                        let from = before.rfind('\n').map_or(0, |n| n + 1);
                        let to = found.end() + after.find('\n').unwrap_or(after.len());
                        failures.push(format!(
                            "(d) {name}: `{fn_name}` reads a tenant: `{}`",
                            body[from..to].trim()
                        ));
                    }
                }
            }
        }
        // (e)
        let exec = file("exec.rs");
        for fn_name in ["query_inner_facts", "explain_only_front"] {
            for sig in signatures(exec, fn_name) {
                if takes_tenant.is_match(&sig) {
                    failures.push(format!("(e) `{fn_name}` takes a tenant"));
                }
            }
        }
        let calls = exec.matches(".compile(").count();
        if calls != 1 {
            failures.push(format!(
                "(e) exec.rs calls `compile(` {calls} times, want 1"
            ));
        }
        let inner = bodies(exec, "query_inner_facts");
        let destructure = inner
            .find("let Front {")
            .map(|at| &inner[at..at + inner[at..].find("} = front;").unwrap_or(0)])
            .unwrap_or_default();
        if !destructure.lines().any(|l| l.trim() == "tenant,")
            || !inner.contains("self.compile(grid, tenant, planned?)")
        {
            failures.push(
                "(e) `query_inner_facts` does not pass the `Front`'s tenant to `compile`"
                    .to_string(),
            );
        }
        assert!(failures.is_empty(), "T63c-1:\n{}", failures.join("\n"));
    }

    /// The byte ranges of the string literals in `text`, plain and raw;
    /// a character literal is skipped.
    fn literals(text: &str) -> Vec<(usize, usize)> {
        let bytes = text.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            match bytes[i] {
                b'r' if (bytes.get(i + 1) == Some(&b'#') || bytes.get(i + 1) == Some(&b'"'))
                    && !(i > 0
                        && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')) =>
                {
                    let hashes = bytes[i + 1..].iter().take_while(|&&x| x == b'#').count();
                    if bytes.get(i + 1 + hashes) == Some(&b'"') {
                        let close = format!("\"{}", "#".repeat(hashes));
                        let from = i + 2 + hashes;
                        let end = text[from..].find(&close).map_or(bytes.len(), |n| from + n);
                        out.push((from, end));
                        i = end + close.len();
                        continue;
                    }
                }
                b'"' => {
                    let from = i + 1;
                    i += 1;
                    while i < bytes.len() && bytes[i] != b'"' {
                        if bytes[i] == b'\\' {
                            i += 1;
                        }
                        i += 1;
                    }
                    out.push((from, i.min(bytes.len())));
                }
                b'\'' if bytes.get(i + 2) == Some(&b'\'') => i += 2,
                b'\'' if bytes.get(i + 1) == Some(&b'\\') && bytes.get(i + 3) == Some(&b'\'') => {
                    i += 3
                }
                _ => {}
            }
            i += 1;
        }
        out
    }

    /// **T63b-2**: outside `render/`, the functions with a `SELECT ` string
    /// literal are exactly the statements outside the scope (plan §4).
    #[test]
    fn t63b_2_the_selects_left_outside_render() {
        let want: std::collections::BTreeSet<(&str, &str)> = [
            ("read_cache.rs", "identity_sql"),
            ("read_cache.rs", "lag_sql"),
            ("read_cache.rs", "marker_arm"),
            ("rollup.rs", "discovery_sql"),
            ("rollup.rs", "replica_delay_sql"),
            ("rollup.rs", "shards_sql"),
            ("sql.rs", "discovery_distinct_names_query"),
            ("sql.rs", "discovery_names_query"),
            ("sql.rs", "distinct_metric_names_probe"),
            ("sql.rs", "exemplar_count_query"),
            ("sql.rs", "exemplar_rows_query"),
            ("sql.rs", "exemplar_selection"),
            ("sql.rs", "exemplar_series_query"),
            ("sql.rs", "exemplar_thinned_query"),
            ("sql.rs", "label_index_build_query"),
            ("sql.rs", "label_index_feed_query"),
            ("sql.rs", "metadata_query"),
        ]
        .into_iter()
        .collect();
        let fn_line = regex::Regex::new(r"\bfn ([a-z_0-9]+)\s*[<(]").expect("a pattern");
        let mut got = std::collections::BTreeSet::new();
        for (file, text) in product() {
            if file.starts_with("render/") {
                continue;
            }
            for (from, to) in literals(&text) {
                if !text[from..to].contains("SELECT ") {
                    continue;
                }
                let owner = fn_line
                    .captures_iter(&text[..from])
                    .last()
                    .map_or("(none)".to_string(), |c| c[1].to_string());
                got.insert((file.clone(), owner));
            }
        }
        let got: std::collections::BTreeSet<(&str, &str)> =
            got.iter().map(|(f, n)| (f.as_str(), n.as_str())).collect();
        let extra: Vec<_> = got.difference(&want).collect();
        let missing: Vec<_> = want.difference(&got).collect();
        assert!(
            extra.is_empty() && missing.is_empty(),
            "T63b-2: outside render/, SELECT literals also in {extra:?}; missing {missing:?}"
        );
    }

    /// **T63b-4**: outside `render/`, every function whose return type is
    /// text is one of search X's "no" rows, taken at 6.3a's head (plan §5,
    /// sweep-6.3b.md); every "yes" row's function is defined in `render/`.
    #[test]
    fn t63b_4_text_functions_outside_render_are_not_writers() {
        const NO: &[(&str, &str)] = &[
            ("charge.rs", "sendable"),
            ("compile.rs", "stage_names"),
            ("compile.rs", "stage_name"),
            ("compile.rs", "range_fn_name"),
            ("compile.rs", "over_time_name"),
            ("compile.rs", "over_time_param_name"),
            ("compile.rs", "histogram_accessor_name"),
            ("compile.rs", "agg_op_name"),
            ("compile.rs", "bin_op_name"),
            ("compile.rs", "set_op_name"),
            ("compile.rs", "math_fn_name"),
            ("compile.rs", "scalar_fn_name"),
            ("compile.rs", "date_fn_name"),
            ("dispatch.rs", "re2_reject_detail"),
            ("dispatch.rs", "regex_rejection_detail"),
            ("exec.rs", "routed_tables"),
            // Step 9b-2: `historical_series_subquery`'s text, as `labels.rs`'
            // `sql_fallback_sql`.
            ("exec.rs", "id_statement"),
            // Step 10: what explain says beside a statement.
            ("explain.rs", "selector_entry"),
            ("explain.rs", "served_note"),
            ("explain.rs", "tables_note"),
            ("explain.rs", "lattice_note"),
            ("explain.rs", "route_note"),
            // Step 9c: a read hands over the text it holds, or lends it.
            ("exec.rs", "into_sql"),
            ("exec.rs", "sql"),
            // Step 9b-2: a selector's name, borrowed.
            ("exec.rs", "read_name"),
            ("exemplars.rs", "hydration_chunks"),
            ("exemplars.rs", "hex"),
            ("grouped.rs", "ignored_in_aggregation_name"),
            // A pushed join's operator token, as `compile.rs`' `bin_op_name`.
            ("grouped.rs", "sql"),
            ("labels.rs", "sql_fallback_sql"),
            ("promql_label_index.rs", "get"),
            ("promql_label_index.rs", "metric_name"),
            ("promql_label_peer.rs", "read_string"),
            ("promql_recent.rs", "label"),
            ("re2_authority.rs", "first_invalid_regex_detail"),
            ("read_cache.rs", "as_str"),
            ("read_cache.rs", "label"),
            ("read_cache.rs", "lag_sql"),
            ("read_cache.rs", "watermark_sql"),
            ("read_cache.rs", "marker_arm"),
            ("read_cache.rs", "identity_sql"),
            ("rollup.rs", "replica_delay_sql"),
            ("rollup.rs", "discovery_sql"),
            ("rollup.rs", "shards_sql"),
            ("rollup.rs", "duration_text"),
            ("rollup.rs", "promql_duration_text"),
            ("rollup.rs", "column_of"),
            ("series.rs", "into_inside"),
            ("sql.rs", "label_index_build_query"),
            ("sql.rs", "label_index_feed_query"),
            ("sql.rs", "discovery_query"),
            ("sql.rs", "discovery_names_query"),
            ("sql.rs", "discovery_label_names_query"),
            ("sql.rs", "discovery_label_values_query"),
            ("sql.rs", "discovery_distinct_names_query"),
            ("sql.rs", "discovery_fetch_multi"),
            ("sql.rs", "distinct_metric_names_probe"),
            ("sql.rs", "discovery_fetch_by_names"),
            ("sql.rs", "metadata_query"),
            ("sql.rs", "global_in"),
            ("sql.rs", "exemplar_selection"),
            ("sql.rs", "exemplar_count_query"),
            ("sql.rs", "exemplar_rows_query"),
            ("sql.rs", "exemplar_thinned_query"),
            ("sql.rs", "exemplar_series_query"),
        ];
        // Search X's "yes" rows at 6.3a's head, with the five writers
        // review r2 found the signature pattern misses.
        const YES: &[&str] = &[
            "split_lookup_query",
            "shard_expr",
            "grouped_fetch",
            "run_samples",
            "run_body",
            "grouped_fetch_by_mem",
            "range_aggregate_fetch_by_mem",
            "range_aggregate_fetch",
            "range_aggregate_text",
            "series_windows",
            "value_text",
            "value_parts",
            "group_key_expression",
            "kahan_inc",
            "range_agg_expression",
            "mean_fold",
            "write_folded_points",
            "rank_columns",
            "members_known",
            "members_known_for",
            "level_scan",
            "level_steps",
            "raw_gather_within",
            "series_steps",
            "members",
            "group_key_over",
            "aggregate_over",
            "aggregate_over_with",
            "hist_window",
            "sides_histograms",
            "level_aggregate_fetch",
            "level_aggregate_statement",
            "keyed_level_fetch",
            "match_aggregate_fetch",
            "join_aggregate_fetch",
            "level_members",
            "sql_literal",
            "sql_text",
            "hist_alternatives",
            "hist_part",
            "routed_again",
            "routed_statement",
            "window_predicate",
            "sample_window",
            "intervals_predicate",
            "fingerprints_predicate",
            "subquery_predicate",
            "sample_fetch",
            "sample_fetch_within",
            "sample_fetch_subquery",
            "sample_fetch_multi",
            "paired_fetch",
            "paired_fetch_as",
            "labelled_paired_fetch",
            "paired_fetch_merged",
            "hist_sample_fetch",
            "hist_sample_fetch_subquery",
            "hist_sample_fetch_multi",
            "render_fingerprint_list",
            "render_fingerprint_array",
            "ids_from_where",
            "ids",
            "with_labels",
            "label_keys",
            "label_values",
            "activity",
            "activity_read",
            "activity_parts",
            "profile_series",
            "profile_series_where",
            "profile_head",
            "profile_service_terms",
            "anchored_re2_literal_for_test",
            "anchored_re2_literal",
            "matcher_regex_literal",
            "predicate",
            "index_row",
            "day_text",
            "hour_mask",
            "name_scope",
            "names_scope",
            "ids_scope",
            "series_read",
            "historical_series_subquery",
            "info_series_cardinality_probe",
            "historical_resolution_query",
            "series_labels_by_fingerprint",
            "discovery_series_query",
            "nameless_resolution_query",
            "nameless_ids_query",
            "nameless_series_labels",
            "name_matcher_ids_query",
            "discovery_read",
            "name",
            "text",
            "series",
            "from",
            "org",
        ];
        // Search X's signature pattern (plan §5), unchanged.
        let sig = regex::Regex::new(
            r"->\s*(?:[a-z_]+::)*(String|&'static str|&'[a-z] str|&str|impl (?:std::fmt::)?Display[^{]*|Option<String>|Option<&'static str>|Vec<String>|Rendered|MultiSql|RoutedTables<[^>]*>|SideSeries<[^>]*>|\(String, bool\)|Result<String[^{]*|Result<Option<String>[^{]*|SeriesWhere|Option<\(Vec<SelectorId>, String\)>|Cow<[^>]*str>|Box<str>)\s*(\{|where)",
        )
        .expect("a pattern");
        let head = regex::Regex::new(r"^\s*(pub(\([^)]*\))? )?(const )?(async )?fn ([a-z_0-9]+)")
            .expect("a pattern");
        let files = product();
        let mut failures = Vec::new();
        for (file, text) in &files {
            if file.starts_with("render/") {
                continue;
            }
            let lines: Vec<&str> = text.lines().collect();
            for (i, line) in lines.iter().enumerate() {
                let Some(captures) = head.captures(line) else {
                    continue;
                };
                let mut signature = String::new();
                for part in &lines[i..] {
                    signature.push_str(part);
                    signature.push(' ');
                    if part.contains('{') || part.trim_end().ends_with(';') {
                        break;
                    }
                }
                let name = &captures[5];
                if sig.is_match(&signature) && !NO.contains(&(file.as_str(), name)) {
                    failures.push(format!("{file}:{}: `{name}` returns text", i + 1));
                }
            }
        }
        for name in YES {
            if !files
                .iter()
                .any(|(file, text)| file.starts_with("render/") && defines(text, name))
            {
                failures.push(format!("`{name}` is not defined in render/"));
            }
        }
        assert!(failures.is_empty(), "T63b-4:\n{}", failures.join("\n"));
    }
}
