//! Issue #989 step 6.3a: a PromQL statement and the facts sent with it,
//! made together. [`Statement`] has no public constructor: each function
//! here calls one builder and binds the facts its owner decides, so a text
//! the dispatcher accepts always carries its read shape, charge rule, form
//! and label source.

use pulsus_model::{FpLiteral, Tenant};
use pulsus_promql::Grouping;

use super::charge::ChargeRule;
use super::exec::ReadShape;
use super::exec::SideSpec;
use super::grouped::{Grid, GroupedOp, PushedRangeFn, RangeAggOp};
use super::names::{Form, LabelSource, Named, SideForm};
use super::shape::NodeForm;
use super::{grouped_sql, rollup, sample_sql};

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

/// The four facts in one word: the shape (bit 0), the charge rule's tag
/// (bits 1–4, 0 for none) and `MemRuns`' grid (bits 8–39), the forms (bit
/// 40 for two, bits 41–44), and the label source (bits 45–46).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Facts(u64);

impl Facts {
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
        let (tag, grid) = match charge {
            None => (0, 0),
            Some(ChargeRule::Every) => (1, 0),
            Some(ChargeRule::SampleArms) => (2, 0),
            Some(ChargeRule::Routed) => (3, 0),
            Some(ChargeRule::RoutedRaw) => (4, 0),
            Some(ChargeRule::KeyedValues) => (5, 0),
            Some(ChargeRule::MemRuns { grid_n }) => (6, u64::from(grid_n)),
            Some(ChargeRule::RangeSentinels) => (7, 0),
            Some(ChargeRule::PerCopy) => (8, 0),
        };
        let form = |f: Form| match f {
            Form::Inline => 0,
            Form::Lookup => 1,
            Form::Array => 2,
            Form::Tuple => 3,
        };
        let forms = match forms {
            Forms::One(a) => form(a) << 1,
            Forms::Two(a, b) => 1 | (form(a) << 1) | (form(b) << 3),
        };
        let labels = match labels {
            LabelSource::List => 0,
            LabelSource::Rows => 1,
            LabelSource::Groups => 2,
            LabelSource::PerRead => 3,
        };
        Facts(shape | (tag << 1) | (grid << 8) | (forms << 40) | (labels << 45))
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
            6 => ChargeRule::MemRuns {
                grid_n: ((self.0 >> 8) & 0xffff_ffff) as u32,
            },
            7 => ChargeRule::RangeSentinels,
            _ => ChargeRule::PerCopy,
        })
    }

    fn forms(self) -> Forms {
        let form = |bits: u64| match bits & 3 {
            0 => Form::Inline,
            1 => Form::Lookup,
            2 => Form::Array,
            _ => Form::Tuple,
        };
        let bits = self.0 >> 40;
        if bits & 1 == 1 {
            Forms::Two(form(bits >> 1), form(bits >> 3))
        } else {
            Forms::One(form(bits >> 1))
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn labels(self) -> LabelSource {
        match (self.0 >> 45) & 3 {
            0 => LabelSource::List,
            1 => LabelSource::Rows,
            2 => LabelSource::Groups,
            _ => LabelSource::PerRead,
        }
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

    /// The charge rule; `None` for a lookup, which charges nothing.
    pub(in crate::metrics) fn charge(&self) -> Option<ChargeRule> {
        self.facts.charge()
    }

    pub(in crate::metrics) fn form(&self) -> Forms {
        self.facts.forms()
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
        Statement::new(sql.to_string(), Facts::new(shape, charge, forms, labels))
    }
}

/// The facts of a statement charged by `rule`, naming one set in `form`.
fn one(shape: ReadShape, rule: ChargeRule, form: Form, labels: LabelSource) -> Facts {
    Facts::new(shape, Some(rule), Forms::One(form), labels)
}

/// A listed read: the cache's list in one paired statement.
pub(in crate::metrics) fn paired(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let sql = sample_sql::paired_fetch(
        tenant,
        samples_table,
        hist_table,
        sample_sql::PairedSeries::List(fps),
        lower_excl_ms,
        upper_incl_ms,
    );
    Statement::new(
        sql,
        one(
            ReadShape::Samples,
            ChargeRule::Every,
            Form::Inline,
            LabelSource::List,
        ),
    )
}

/// A fan-out read in one paired statement: the IDs as a list, or nested by
/// statement 1, which reads the series tables. The series source decides
/// both the text and the facts (review r1 finding 3).
pub(in crate::metrics) fn paired_multi(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    series: sample_sql::PairedSeries<'_>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let nested = matches!(series, sample_sql::PairedSeries::Ids(_));
    let sql = sample_sql::paired_fetch(
        tenant,
        samples_table,
        hist_table,
        series,
        lower_excl_ms,
        upper_incl_ms,
    );
    // Nested by statement 1, the read reads the series tables.
    let (shape, form) = if nested {
        (ReadShape::Series, Form::Lookup)
    } else {
        (ReadShape::Samples, Form::Inline)
    };
    Statement::new(
        sql,
        one(shape, ChargeRule::Every, form, LabelSource::Groups),
    )
}

/// A fan-out's float statement, past the text limit.
pub(in crate::metrics) fn multi_floats(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Result<Statement, crate::logql::TooBroadReason> {
    let sql = sample_sql::sample_fetch_multi(tenant, table, fps, lower_excl_ms, upper_incl_ms)?;
    Ok(Statement::new(
        sql,
        one(
            ReadShape::Samples,
            ChargeRule::Every,
            Form::Inline,
            LabelSource::Groups,
        ),
    ))
}

/// A fan-out's histogram statement, past the text limit.
pub(in crate::metrics) fn multi_hists(
    tenant: &Tenant,
    table: &str,
    fps: &[FpLiteral],
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Result<Statement, crate::logql::TooBroadReason> {
    let sql =
        sample_sql::hist_sample_fetch_multi(tenant, table, fps, lower_excl_ms, upper_incl_ms)?;
    Ok(Statement::new(
        sql,
        one(
            ReadShape::Samples,
            ChargeRule::Every,
            Form::Inline,
            LabelSource::Groups,
        ),
    ))
}

/// A request's listed reads in one statement.
pub(in crate::metrics) fn paired_merged(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    parts: &[sample_sql::PairedPart<'_>],
) -> Statement {
    let sql = sample_sql::paired_fetch_merged(tenant, samples_table, hist_table, parts);
    Statement::new(
        sql,
        one(
            ReadShape::Samples,
            ChargeRule::PerCopy,
            Form::Array,
            LabelSource::PerRead,
        ),
    )
}

/// A labelled read: the samples and the series' labels by the lookup.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn labelled(
    tenant: &Tenant,
    samples_table: &str,
    hist_table: &str,
    ids: &str,
    labels_sql: &str,
    label_text: &str,
    guard: Option<u64>,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
) -> Statement {
    let sql = sample_sql::labelled_paired_fetch(
        tenant,
        samples_table,
        hist_table,
        ids,
        labels_sql,
        label_text,
        guard,
        lower_excl_ms,
        upper_incl_ms,
    );
    Statement::new(
        sql,
        one(
            ReadShape::Series,
            ChargeRule::SampleArms,
            Form::Lookup,
            LabelSource::Rows,
        ),
    )
}

/// A grouped instant push over the cache's list.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn grouped(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    fps: &[FpLiteral],
    gids: &[u32],
    grid: Grid,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    op: GroupedOp,
) -> Statement {
    let sql = grouped_sql::grouped_fetch(
        tenant,
        samples_table,
        hist_samples_table,
        fps,
        gids,
        grid,
        lower_excl_ms,
        upper_incl_ms,
        op,
    );
    Statement::new(
        sql,
        one(
            ReadShape::Samples,
            ChargeRule::Every,
            Form::Array,
            LabelSource::List,
        ),
    )
}

/// A grouped instant push reading statement R.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn grouped_by_mem(
    tenant: &Tenant,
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
    cap: u64,
) -> Statement {
    let sql = grouped_sql::grouped_fetch_by_mem(
        tenant,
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
        cap,
    );
    Statement::new(
        sql,
        one(
            ReadShape::Series,
            ChargeRule::MemRuns {
                grid_n: grid.points,
            },
            Form::Tuple,
            LabelSource::Rows,
        ),
    )
}

/// A raw range push over the lookup.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn range(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    labels_table: &str,
    ids_sql: &str,
    members_scope: Option<&str>,
    grouping: Option<&Grouping>,
    grid: Grid,
    range_ms: i64,
    op: RangeAggOp,
    func: PushedRangeFn,
) -> Statement {
    let sql = grouped_sql::range_aggregate_fetch(
        tenant,
        samples_table,
        hist_samples_table,
        labels_table,
        ids_sql,
        members_scope,
        grouping,
        grid,
        range_ms,
        op,
        func,
    );
    Statement::new(
        sql,
        one(
            ReadShape::Series,
            ChargeRule::Every,
            Form::Lookup,
            LabelSource::Rows,
        ),
    )
}

/// A name-less range push reading statement R.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn range_by_mem(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    grouping: Option<&Grouping>,
    grid: Grid,
    range_ms: i64,
    op: RangeAggOp,
    func: PushedRangeFn,
    r_sql: &str,
    cap: u64,
) -> Statement {
    let sql = grouped_sql::range_aggregate_fetch_by_mem(
        tenant,
        samples_table,
        hist_samples_table,
        grouping,
        grid,
        range_ms,
        op,
        func,
        r_sql,
        cap,
    );
    Statement::new(
        sql,
        one(
            ReadShape::Series,
            ChargeRule::RangeSentinels,
            Form::Tuple,
            LabelSource::Rows,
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
    level: Option<grouped_sql::LevelRead<'a>>,
}

impl<'a> NodeSide<'a> {
    /// The side named by `form`: by its list and members when listed,
    /// else by its ID statement `ids_sql`.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::metrics) fn new(
        form: &'a SideForm,
        ids_sql: &'a str,
        tenant: &'a Tenant,
        samples_table: &'a str,
        labels_table: &'a str,
        spec: &'a SideSpec<'a>,
        window: (i64, i64),
        level: Option<grouped_sql::LevelRead<'a>>,
    ) -> Self {
        NodeSide {
            form,
            ids_sql,
            tenant,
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
    fn sql(&self) -> grouped_sql::SideSql<'a> {
        grouped_sql::SideSql {
            tenant: self.tenant,
            samples_table: self.samples_table,
            labels_table: self.labels_table,
            series: self.form.series(self.ids_sql),
            metric_name: self.spec.metric_name,
            func: self.spec.func,
            range_ms: self.spec.range_ms,
            scale: self.spec.scale,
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
    form: &NodeForm<'_>,
    sides: &[NodeSide<'_>],
    hist_samples_table: &str,
    grid: Grid,
    counts: &grouped_sql::Counts<'_>,
) -> Statement {
    let lhs = sides[0].sql();
    let rendered = match form {
        // A raw range node's statement is `stage_range_push`'s.
        NodeForm::RawRange(_) => {
            unreachable!("a raw range node is rendered by stage_range_push")
        }
        NodeForm::LevelRange(r, _) => grouped_sql::level_aggregate_statement(
            &lhs,
            hist_samples_table,
            r.grouping.as_ref(),
            grid,
            r.op,
            counts,
            sides[0].form.level_ids(),
        ),
        NodeForm::Join(j) => {
            let rhs = sides[1].sql();
            grouped_sql::Rendered::plain(match &j.matching {
                None => grouped_sql::join_aggregate_fetch(
                    &lhs,
                    &rhs,
                    hist_samples_table,
                    j.grouping.as_ref(),
                    grid,
                    j.op,
                    j.bin,
                    j.bool_modifier,
                    counts,
                ),
                // Part 5: S3c, its sides in (many, one) order.
                Some(spec) => {
                    let (many, one) = if matches!(spec.group, pulsus_promql::Group::Right(_)) {
                        (&rhs, &lhs)
                    } else {
                        (&lhs, &rhs)
                    };
                    grouped_sql::match_aggregate_fetch(
                        many,
                        one,
                        hist_samples_table,
                        j.grouping.as_ref(),
                        grid,
                        j.op,
                        j.bin,
                        j.bool_modifier,
                        spec,
                        counts,
                    )
                }
            })
        }
    };
    let rule = match rendered.rows {
        grouped_sql::RowFormat::Keyed => ChargeRule::KeyedValues,
        grouped_sql::RowFormat::Plain => ChargeRule::Every,
    };
    let forms = match sides {
        [l, r] => Forms::Two(l.form.form(), r.form.form()),
        _ => Forms::One(sides[0].form.form()),
    };
    Statement::new(
        rendered.sql,
        Facts::new(ReadShape::Series, Some(rule), forms, LabelSource::Rows),
    )
}

/// A routed read: its form chosen by text fit, recorded.
#[allow(clippy::too_many_arguments)]
pub(in crate::metrics) fn routed(
    tenant: &Tenant,
    tables: &rollup::RoutedTables<'_>,
    name: &str,
    window: &rollup::RoutedWindow,
    others: &[&str],
    known: Option<String>,
    ids: String,
    text_cap: u64,
) -> (Statement, Named) {
    let rollup::Routed { sql, named } =
        rollup::routed_fetch(tenant, tables, name, window, others, known, ids, text_cap);
    let facts = one(
        ReadShape::Series,
        ChargeRule::Routed,
        named.form(),
        named.as_ref().labels_from(),
    );
    (Statement::new(sql, facts), named)
}

/// A routed read's raw re-read, in its recorded form.
pub(in crate::metrics) fn routed_again(
    tenant: &Tenant,
    tables: &rollup::RoutedTables<'_>,
    name: &str,
    raw_window: (i64, i64),
    named: &Named,
) -> Statement {
    let sql = rollup::routed_again(tenant, tables, name, raw_window, named);
    let facts = one(
        ReadShape::Series,
        ChargeRule::RoutedRaw,
        named.form(),
        named.as_ref().labels_from(),
    );
    Statement::new(sql, facts)
}

/// Stage S's lookup: statement 1, sent uncharged.
pub(in crate::metrics) fn split_lookup(
    tenant: &Tenant,
    series_table: &str,
    labels_table: &str,
    metric_name: &str,
    window: super::matcher::DataWindow,
    matchers: &[super::matcher::LabelMatcher],
    cap: u64,
) -> Statement {
    let sql = super::exec::split_lookup_query(
        tenant,
        series_table,
        labels_table,
        metric_name,
        window,
        matchers,
        cap,
    );
    // Statement 1 charges nothing: no meter takes it.
    Statement::new(
        sql,
        Facts::new(
            ReadShape::Series,
            None,
            Forms::One(Form::Lookup),
            LabelSource::Rows,
        ),
    )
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
        }
    }

    /// `RangeSentinels`, as the rule is spelled on this tree.
    fn sentinels() -> ChargeRule {
        ChargeRule::RangeSentinels
    }

    type Want = (ReadShape, Option<ChargeRule>, Forms, LabelSource);

    /// **T63a-2**: each constructor binds its row's facts (plan §2.2), and
    /// its text is the wrapped builder's for the same inputs.
    #[test]
    fn t63a_2_each_constructor_binds_its_facts() {
        use Form::{Array, Inline, Lookup, Tuple};
        use LabelSource::{Groups, List, PerRead, Rows};
        use ReadShape::{Samples, Series};
        let t = t2();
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
        };
        let list = sample_sql::PairedSeries::List(&lits);
        row(
            "paired",
            paired(&t, "s", "h", &lits, 1, 2),
            (Samples, Some(ChargeRule::Every), one(Inline), List),
            sample_sql::paired_fetch(&t, "s", "h", list, 1, 2),
        );
        row(
            "paired_multi",
            paired_multi(&t, "s", "h", list, 1, 2),
            (Samples, Some(ChargeRule::Every), one(Inline), Groups),
            sample_sql::paired_fetch(&t, "s", "h", list, 1, 2),
        );
        let nested = sample_sql::PairedSeries::Ids("IDS");
        row(
            "paired_multi nested",
            paired_multi(&t, "s", "h", nested, 1, 2),
            (Series, Some(ChargeRule::Every), one(Lookup), Groups),
            sample_sql::paired_fetch(&t, "s", "h", nested, 1, 2),
        );
        row(
            "multi_floats",
            multi_floats(&t, "s", &lits, 1, 2).expect("fits"),
            (Samples, Some(ChargeRule::Every), one(Inline), Groups),
            sample_sql::sample_fetch_multi(&t, "s", &lits, 1, 2).expect("fits"),
        );
        row(
            "multi_hists",
            multi_hists(&t, "h", &lits, 1, 2).expect("fits"),
            (Samples, Some(ChargeRule::Every), one(Inline), Groups),
            sample_sql::hist_sample_fetch_multi(&t, "h", &lits, 1, 2).expect("fits"),
        );
        let parts = [sample_sql::PairedPart {
            fps: &lits,
            lower_excl_ms: 1,
            upper_incl_ms: 2,
        }];
        row(
            "paired_merged",
            paired_merged(&t, "s", "h", &parts),
            (Samples, Some(ChargeRule::PerCopy), one(Array), PerRead),
            sample_sql::paired_fetch_merged(&t, "s", "h", &parts),
        );
        row(
            "labelled",
            labelled(&t, "s", "h", "IDS", "LABELS", "label_text", None, 1, 2),
            (Series, Some(ChargeRule::SampleArms), one(Lookup), Rows),
            sample_sql::labelled_paired_fetch(
                &t,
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
            grouped(&t, "s", "h", &lits, &[1, 2], grid(), 1, 2, GroupedOp::Max),
            (Samples, Some(ChargeRule::Every), one(Array), List),
            grouped_sql::grouped_fetch(&t, "s", "h", &lits, &[1, 2], grid(), 1, 2, GroupedOp::Max),
        );
        row(
            "grouped_by_mem",
            grouped_by_mem(
                &t,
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
                9,
            ),
            (
                Series,
                Some(ChargeRule::MemRuns { grid_n: 5 }),
                one(Tuple),
                Rows,
            ),
            grouped_sql::grouped_fetch_by_mem(
                &t,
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
                9,
            ),
        );
        row(
            "range",
            range(
                &t,
                "s",
                "h",
                "l",
                "IDS",
                Some("m"),
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                PushedRangeFn::Rate,
            ),
            (Series, Some(ChargeRule::Every), one(Lookup), Rows),
            grouped_sql::range_aggregate_fetch(
                &t,
                "s",
                "h",
                "l",
                "IDS",
                Some("m"),
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                PushedRangeFn::Rate,
            ),
        );
        row(
            "range_by_mem",
            range_by_mem(
                &t,
                "s",
                "h",
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
                PushedRangeFn::Rate,
                "R",
                9,
            ),
            (Series, Some(sentinels()), one(Tuple), Rows),
            grouped_sql::range_aggregate_fetch_by_mem(
                &t,
                "s",
                "h",
                None,
                grid(),
                300_000,
                RangeAggOp::Sum,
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
        let level = grouped_sql::LevelRead {
            table: "metric_samples_60s",
            res_ms: 60_000,
            served: (1_000, 2_000),
            built: None,
        };
        let spec = SideSpec {
            func: PushedRangeFn::Rate,
            range_ms: 300_000,
            scale: None,
            metric_name: "m",
        };
        let side = |series| grouped_sql::SideSql {
            tenant: &t,
            samples_table: "s",
            labels_table: "l",
            series,
            metric_name: "m",
            func: PushedRangeFn::Rate,
            range_ms: 300_000,
            scale: None,
            window: (1_000, 2_000),
            level: Some(level),
        };
        let raw = |series| grouped_sql::SideSql {
            level: None,
            ..side(series)
        };
        let node_side =
            |form, level| NodeSide::new(form, "IDS", &t, "s", "l", &spec, (1_000, 2_000), level);
        let without = Grouping {
            without: true,
            labels: vec!["cpu".to_string()],
        };
        let range = |grouping: Option<Grouping>| super::super::grouped::RangeShape {
            op: RangeAggOp::Sum,
            func: PushedRangeFn::Rate,
            selector: 0,
            metric_name: Some("m".to_string()),
            grouping,
            grid: grid(),
            range_ms: 300_000,
            instant: false,
            arm: super::super::grouped::Arm::Raw,
        };
        let counts = grouped_sql::Counts::default();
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
            let text = grouped_sql::level_aggregate_statement(
                &side(form.series("IDS")),
                "h",
                grouping.as_ref(),
                grid(),
                RangeAggOp::Sum,
                &counts,
                form.level_ids(),
            )
            .sql;
            row(
                name,
                node(
                    &NodeForm::LevelRange(&shape, None),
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
            arm: super::super::grouped::Arm::Raw,
        };
        let join = super::super::grouped::JoinShape {
            op: RangeAggOp::Sum,
            grouping: None,
            bin: pulsus_promql::BinOp::Add,
            bool_modifier: false,
            lhs: join_side("a"),
            rhs: join_side("b"),
            grid: grid(),
            matching: None,
        };
        let (lhs, rhs) = (listed(false), SideForm::Lookup);
        let text = grouped_sql::join_aggregate_fetch(
            &side(lhs.series("IDS")),
            &raw(rhs.series("IDS")),
            "h",
            None,
            grid(),
            RangeAggOp::Sum,
            pulsus_promql::BinOp::Add,
            false,
            &counts,
        );
        row(
            "node, a join of a listed level side and a raw side",
            node(
                &NodeForm::Join(&join),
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
        let tables = rollup::RoutedTables {
            level: "metric_samples_60s",
            samples: "s",
            hist: "h",
            labels: "l",
            shard: "1",
        };
        let window = rollup::RoutedWindow {
            level: (1_000, 2_000),
            raw: (900, 2_000),
        };
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let (stmt, named) = routed(
            &t,
            &tables,
            "m",
            &window,
            &[],
            Some("'1'".to_string()),
            "IDS".to_string(),
            cap,
        );
        let text = rollup::routed_fetch(
            &t,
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
            routed_again(&t, &tables, "m", (900, 2_000), &named),
            (Series, Some(ChargeRule::RoutedRaw), one(Inline), List),
            rollup::routed_again(&t, &tables, "m", (900, 2_000), &named),
        );
        let w = crate::metrics::matcher::DataWindow {
            start_ms: 0,
            end_ms: 3_600_000,
        };
        row(
            "split_lookup",
            split_lookup(&t, "ser", "lab", "m", w, &[], 256),
            (Series, None, one(Lookup), Rows),
            crate::metrics::exec::split_lookup_query(&t, "ser", "lab", "m", w, &[], 256),
        );
        assert!(failures.is_empty(), "T63a-2:\n{}", failures.join("\n"));
    }

    /// **T63a-1**: only `render` makes a statement; the engine's PromQL
    /// entries take a meter or a statement, and every transport entry
    /// borrows its text; no carrier holds a text; a label source is
    /// produced only where its owner decides it.
    #[test]
    fn t63a_1_only_render_makes_a_statement() {
        use crate::metrics::series::tests::{metrics_product, without_tests};
        use crate::metrics::tests::code;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/metrics");
        let render = std::fs::read_to_string(dir.join("render/mod.rs")).expect("render/mod.rs");
        let mut files: Vec<(String, String)> = metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect();
        files.push(("render/mod.rs".to_string(), code(&without_tests(&render))));
        let file = |n: &str| {
            files
                .iter()
                .find(|(name, _)| name == n)
                .map(|(_, t)| t.as_str())
                .unwrap_or_else(|| panic!("no {n}"))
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
        for (entry, takes) in [
            (
                "fetch_charged",
                [
                    "stmt: Statement",
                    "settings: &QuerySettings",
                    "meter: &mut Meter",
                ],
            ),
            (
                "fetch_each_charged",
                [
                    "stmt: Statement",
                    "settings: &QuerySettings",
                    "meter: &mut Meter",
                ],
            ),
            ("fetch_lookup", ["stmt: &Statement", "", ""]),
        ] {
            let sigs = signature(exec, entry);
            if sigs.len() != 1 || takes.iter().any(|t| !sigs[0].contains(t)) {
                failures.push(format!(
                    "exec.rs: `{entry}` does not take {takes:?}: {sigs:?}"
                ));
            }
        }
        // The transport and the uncharged entries own their text, as on
        // the base: an owned text is dropped where its stream opens.
        for (name, entry) in [
            ("dispatch.rs", "fetch_rows_with"),
            ("dispatch.rs", "fetch_rows_charged"),
            ("dispatch.rs", "fetch_each_charged"),
            ("dispatch.rs", "fetch_rows_charged_bytes"),
            ("dispatch.rs", "stream"),
            ("exec.rs", "fetch_rows"),
            ("exec.rs", "fetch_series_rows"),
            ("exec.rs", "fetch_rows_with"),
        ] {
            let sigs = signature(file(name), entry);
            if sigs.is_empty() || sigs.iter().any(|s| !s.contains("sql: String")) {
                failures.push(format!("{name}: `{entry}` does not own its text: {sigs:?}"));
            }
        }
        // A charged statement's settings are its shape's, read in
        // `settings_of` or, for one read's chunks, `group_settings`.
        let owners = [
            "fn settings_of",
            "fn group_settings",
            "fn fetch_lookup",
            "fn fetch_rows<",
            "fn fetch_series_rows",
            "fn read_settings",
            "fn exemplars",
        ];
        let mut owner = "";
        for line in exec.lines() {
            if let Some(o) = owners.iter().find(|o| line.contains(**o)) {
                owner = o;
            } else if line.trim_start().starts_with("fn ") || line.contains(" fn ") {
                owner = "";
            }
            if line.contains(".read_settings(") && owner.is_empty() {
                failures.push(format!(
                    "exec.rs: settings read outside their owner: `{}`",
                    line.trim()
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
            ("enum MultiSql {", "String"),
            ("struct RollupFetch {", "sql: String"),
            ("enum PendingPush {", "sql: Option<String>"),
            ("enum PendingPush {", "sql: String"),
        ] {
            if block(exec, head).contains(field) {
                failures.push(format!("exec.rs: `{head}` holds `{field}`"));
            }
        }
        if !file("series.rs").contains("fetch_lookup") {
            failures.push("series.rs: the lookups are not sent by `fetch_lookup`".to_string());
        }
        // A label source is produced in `labels_from` and in `render`; any
        // other mention is a match pattern on a returned value.
        for (name, text) in &files {
            if name == "names.rs" || name == "render/mod.rs" {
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

    /// **T63a-4** (its packing half): every combination of the four facts
    /// comes back as it went in.
    #[test]
    fn t63a_4_the_facts_round_trip() {
        use Form::{Array, Inline, Lookup, Tuple};
        let rules = [
            None,
            Some(ChargeRule::Every),
            Some(ChargeRule::SampleArms),
            Some(ChargeRule::Routed),
            Some(ChargeRule::RoutedRaw),
            Some(ChargeRule::KeyedValues),
            Some(ChargeRule::MemRuns { grid_n: 0 }),
            Some(ChargeRule::MemRuns { grid_n: u32::MAX }),
            Some(sentinels()),
            Some(ChargeRule::PerCopy),
        ];
        let forms_of = [Inline, Lookup, Array, Tuple];
        let mut forms = Vec::new();
        for a in forms_of {
            forms.push(Forms::One(a));
            for b in forms_of {
                forms.push(Forms::Two(a, b));
            }
        }
        let mut failures = Vec::new();
        for shape in [ReadShape::Samples, ReadShape::Series] {
            for rule in rules {
                for f in &forms {
                    for labels in [
                        LabelSource::List,
                        LabelSource::Rows,
                        LabelSource::Groups,
                        LabelSource::PerRead,
                    ] {
                        let facts = Facts::new(shape, rule, *f, labels);
                        let back = (facts.shape(), facts.charge(), facts.forms(), facts.labels());
                        if back != (shape, rule, *f, labels) {
                            failures.push(format!("{:?} → {back:?}", (shape, rule, f, labels)));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "T63a-4:\n{}", failures.join("\n"));
    }

    /// **Review r2, finding 1**: a pushed node's side is given once, so the
    /// way its statement names the side's series and the form the statement
    /// records cannot disagree. `node` takes neither a builder input nor a
    /// form apart; a side's builder input is made in one place, `NodeSide`'s
    /// own `impl`, its series from the side's form; and `NodeSide`'s fields
    /// are private, so no caller sets one without the other.
    #[test]
    fn a_node_side_is_given_once() {
        use crate::metrics::series::tests::{metrics_product, without_tests};
        use crate::metrics::tests::code;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/metrics");
        let render = std::fs::read_to_string(dir.join("render/mod.rs")).expect("render/mod.rs");
        let render = code(&without_tests(&render));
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
        let mut files: Vec<(String, String)> = metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect();
        files.push(("render/mod.rs".to_string(), render.clone()));
        let mut built = Vec::new();
        for (name, text) in files.iter().filter(|(name, _)| name != "grouped_sql.rs") {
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
}
