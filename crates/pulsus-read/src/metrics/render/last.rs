//! Issue #989 step P8a2: the leaf of a plain metric. A series' value at a
//! step is its last reading no older than the lookback, and none after a
//! stale marker. A reading holds from the step after it to the next reading's
//! or its expiry, so the leaf gives stretches of steps, and the fold is over
//! what is gathered at each.
//!
//! Three choices are made here, once each, and by nothing about the data
//! that is read: where the readings come from ([`readings`]) by the
//! selector's arm; by the grid ([`Grid::one_step`]) whether there are
//! stretches at all, for one step needs no neighbour of a reading
//! ([`covered`]) and has nothing to keep whole ([`rows`]); and what is
//! gathered ([`Gather`]) by the aggregation. Where there are stretches, the
//! server gathers a group's only series as one array of them, not step by
//! step.

use std::borrow::Cow;

use super::super::grouped::{LeafValue, OnHistogram, RangeAggOp, ScalarSteps};
use super::grouped::{
    BuiltCut, Members, STALE_NAN_DECIMAL, SideSql, Stepped, built_point_sql, number_before_nan,
    number_of_members, range_agg_expression, range_window, stepped, values_in_order,
};
use super::names::{Col, Set, member};
use super::routed::last_events;
use super::sample;
use super::stages::{
    Facts, FoldSql, Histograms, LeavesSql, Points, ToldAt, by_step, on_grid, sent,
};
use super::tenancy::{TenantLit, level_markers, level_rows, sql_text, table_read};

/// The step of what is gathered of a group's only series: past every grid's.
const WHOLE: u32 = u32::MAX;

/// How many series each group has, by its number, beside the numbers.
const SIZES: &str = "arrayReduce('sumMap', arrayMap(g -> [g], grouped), arrayMap(g -> [toUInt32(1)], grouped)).2 AS sizes";

/// What the readings of a plain metric tell beside themselves: the one answer
/// for the leaf, which gives a row of it under number 0, and for the pair and
/// the fold, which read that row.
#[derive(Clone, Copy)]
pub(super) enum Tells<'a> {
    /// Read raw: that the reading at a step is a native histogram.
    Histograms,
    /// Read at a level: the times it is built to, a run row for each shard.
    BuiltTimes(BuiltCut<'a>),
}

impl<'a> Tells<'a> {
    /// `None` for a range function's leaf, and for a level whose built point
    /// its rows do not tell ([`SideSql::tells_built`]).
    pub(super) fn of(side: &SideSql<'a>) -> Option<Self> {
        match (side.value, side.level) {
            (LeafValue::Window(_), _) => None,
            (LeafValue::LastReading, None) => Some(Tells::Histograms),
            (LeafValue::LastReading, Some(level)) => {
                side.tells_built().then_some(Tells::BuiltTimes(level.built))
            }
        }
    }
}

/// A selector's readings, `y` at `ts`.
struct Readings {
    rows: String,
    /// Its columns beside `fingerprint`.
    columns: &'static str,
    /// Native histograms are among them, told by `is_hist`; a level has none.
    histograms: bool,
    /// At a level with a built point: the point its run rows, which number no
    /// series, observe.
    built: Option<String>,
}

fn readings(reads: &LeavesSql<'_>, side: &SideSql<'_>, histograms: &Histograms) -> Readings {
    let told = Tells::of(side);
    let lit = TenantLit::of(side.tenant);
    if let Some(level) = &side.level {
        let (lo, hi) = level.served;
        let table = table_read(level.table, None, &lit);
        let set = member(Col::Fp, Set::Table(side.table)).global();
        let events = last_events();
        // The run rows are read by the same scan, so the replica that answers
        // a shard's rows answers its point.
        let built = match told {
            Some(Tells::BuiltTimes(cut)) => Some(cut),
            Some(Tells::Histograms) | None => None,
        };
        let (shard, markers, points) = match built {
            Some(BuiltCut { shard, .. }) => (
                shard,
                format!("\n     OR {}", level_markers(lo, level.markers_hi)),
                format!("if(kind = 0, {events}, [(t_end, 0., toUInt8(0), row_shard)])"),
            ),
            None => ("0", String::new(), events),
        };
        // A shard can be built further than the window's end.
        let until = match side.grid.one_window {
            true => "\nWHERE ts <= grid_start",
            false => "",
        };
        return Readings {
            rows: sql_text(format_args!(
                "SELECT fingerprint, p.1 AS ts, p.2 AS y, p.3 = 1 AS stale, p.4 AS shard
FROM (
  SELECT kind, fingerprint, t_end, t_last, last, flags, toUInt32({shard}) AS row_shard
  FROM {from}
  WHERE {rows}{markers}
)
ARRAY JOIN {points} AS p{until}",
                from = table.from(),
                rows = level_rows(table.org(), (lo, hi), set),
            )),
            columns: "ts, y, stale, shard",
            histograms: false,
            built: built.map(|cut| built_point_sql("shard", "ts", "num = 0", cut.shards, lo)),
        };
    }
    let (lo, hi) = range_window(side.grid, side.range_ms);
    let window = sample::window_predicate(lo, hi);
    let samples = table_read(side.samples_table, None, &lit);
    let hist = table_read(reads.hist_samples_table, None, &lit);
    // Where another leaf's histograms were counted first and there are some,
    // the node is read again.
    let unmet = histograms
        .unmet
        .map_or_else(String::new, |unmet| format!(" AND {unmet}"));
    Readings {
        rows: sql_text(format_args!(
            "SELECT fingerprint, unix_milli AS ts, value AS y, toUInt8(0) AS is_hist, reinterpretAsUInt64(value) = {STALE_NAN_DECIMAL} AS stale
FROM {samples_from}
WHERE {samples_org} AND {window} AND {set}{unmet}
UNION ALL
SELECT fingerprint, unix_milli AS ts, 0. AS y, toUInt8(1) AS is_hist, reinterpretAsUInt64(sum) = {STALE_NAN_DECIMAL} AS stale
FROM {hist_from}
WHERE {hist_org} AND {window} AND {set}{unmet}",
            set = member(Col::Fp, Set::Table(side.table)),
            samples_from = samples.from(),
            samples_org = samples.org(),
            hist_from = hist.from(),
            hist_org = hist.org(),
        )),
        columns: "ts, y, stale, is_hist",
        histograms: matches!(told, Some(Tells::Histograms)),
        built: None,
    }
}

/// What a series' readings are taken by, first to last, and the bit each
/// stands at where they are one number.
const ORDER: [(&str, u32); 3] = [("ts", 65), (IS_HIST, 64), ("reinterpretAsUInt64(y)", 0)];
const IS_HIST: &str = "is_hist";

impl Readings {
    /// [`ORDER`] over the columns it has, each written by `field`.
    fn order(&self, field: impl Fn(&(&str, u32)) -> String, between: &str) -> String {
        let fields: Vec<String> = ORDER
            .iter()
            .filter(|(column, _)| self.histograms || *column != IS_HIST)
            .map(field)
            .collect();
        fields.join(between)
    }
}

/// Each reading with its series' number and the time it holds to,
/// `cover_end`: its series' next reading or its expiry; past the window's
/// end, no sooner than its expiry. A series' readings are taken by time, a
/// histogram after a number, then by the value's bits. A grid of one step has
/// one window, whose last reading is the answer: only that one is kept.
fn covered(readings: &Readings, side: &SideSql<'_>, number: &str) -> String {
    let Readings { rows, columns, .. } = readings;
    let lookback = side.range_ms;
    if side.grid.one_step() {
        let columns_made: String = columns
            .split(", ")
            .enumerate()
            .map(|(at, column)| format!("last.{} AS {column}, ", at + 1))
            .collect();
        let latest = readings.order(
            |(field, bit)| match bit {
                0 => format!("toUInt128({field})"),
                _ => format!("bitShiftLeft(toUInt128({field}), {bit})"),
            },
            " + ",
        );
        // Of the run rows, each shard's newest; a series has no shard.
        let of_shard = match readings.built {
            Some(_) => ", shard",
            None => "",
        };
        return format!(
            "SELECT {number}, {columns_made}ts + {lookback} AS cover_end
FROM (
SELECT fingerprint, argMax(({columns}), {latest}) AS last
FROM (
{rows}
)
GROUP BY fingerprint{of_shard}
)"
        );
    }
    let end = range_window(side.grid, lookback).1;
    let order = readings.order(|(field, _)| field.to_string(), ", ");
    format!(
        "SELECT {number}, {columns},
  least(leadInFrame(ts, 1, toInt64({end}) + {lookback} + 1) OVER (PARTITION BY fingerprint ORDER BY {order}
    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), ts + {lookback}) AS cover_end
FROM (
{rows}
)"
    )
}

/// The first step at or after `time`; `grid_n` past the grid.
fn first_step(time: &str) -> String {
    format!(
        "toUInt32(least(grid_n, intDiv(greatest({time}, grid_start) - grid_start + grid_step - 1, grid_step)))"
    )
}

/// What is gathered of the values `v` at a step, each at its place `ord`, and
/// the aggregation read from it.
struct Gather {
    /// `members`: what is gathered.
    members: Cow<'static, str>,
    /// The values of a group's only series in time order, where `members` is
    /// not that array already.
    whole: Option<&'static str>,
    /// `members` of the stretch `r` of a group's only series.
    one: &'static str,
    /// `agg`, from `vs`, the members at a step.
    agg: String,
    /// `v`, where it is not the reading's.
    given: Option<&'static str>,
}

impl Gather {
    /// `count` and `group` need no value, and `min` and `max` one: the
    /// extremum of the numbers, or the last member's where there is none.
    /// Every other aggregation is a fold over the members in their order.
    fn of(op: RangeAggOp) -> Self {
        let counted = || Gather {
            members: Cow::Borrowed("count()"),
            whole: Some("whole"),
            one: "toUInt64(1)",
            agg: format!("  {} AS agg", number_of_members(op, "vs")),
            given: Some("1."),
        };
        let extremum = || Gather {
            members: Cow::Owned(number_before_nan(op, Members::Rows)),
            whole: Some("whole"),
            one: "whole[r[1]]",
            agg: "  vs AS agg".to_string(),
            given: None,
        };
        match op {
            RangeAggOp::Count | RangeAggOp::Group => counted(),
            RangeAggOp::Min | RangeAggOp::Max => extremum(),
            RangeAggOp::Sum
            | RangeAggOp::Avg
            | RangeAggOp::Stddev
            | RangeAggOp::Stdvar
            | RangeAggOp::Quantile(_) => Gather {
                members: Cow::Owned(values_in_order("v", "ord").to_string()),
                whole: None,
                one: "[members[r[1]]]",
                agg: range_agg_expression(op),
                given: None,
            },
        }
    }
}

/// A fact the readings tell: the rows that tell it, the step they are at, and
/// its value.
struct Fact {
    row: &'static str,
    steps: String,
    value: &'static str,
}

impl Fact {
    /// A level's built point, by its run rows; read raw, that the reading at
    /// a step is a native histogram, but where one counts as a reading.
    fn of(readings: &Readings, on_histogram: OnHistogram, told_at: &ToldAt) -> Option<Self> {
        if readings.built.is_some() {
            Some(Fact {
                row: "sn = 0",
                steps: format!("[toUInt32({})]", Facts::FROM),
                value: "built",
            })
        } else if readings.histograms && on_histogram != OnHistogram::Counted {
            Some(Fact {
                row: "is_hist",
                steps: told_at.to_string(),
                value: "1.",
            })
        } else {
            None
        }
    }
}

/// Which series the leaf gives by their stretches: a test of `sn`.
pub(super) struct Alone<'t> {
    pub test: &'t str,
}

/// The leaf: a row a series and step, `(num, step, v)`, `num` the series'
/// number, and under number 0 the facts its readings tell.
pub(super) struct Leaf {
    pub rows: String,
    /// The value of the facts, at the steps from [`Facts::FROM`] on, over the rows
    /// under number 0. A level's built point is an aggregate of them, and
    /// they have `shard` and `ts` for it.
    fact: Option<Fact>,
    pub built: Option<String>,
}

/// The leaf of one selector, `side`, of `reads`, its series numbered by the
/// text `number`: its values with the numbers of `steps` applied, or `given` for each. A
/// series that `alone` tells is given as a row a stretch: `step`
/// is [`WHOLE`], and `ord`, elsewhere the series' number, its first step and
/// the step after its last.
pub(super) fn leaf(
    reads: &LeavesSql<'_>,
    steps: &ScalarSteps,
    side: &SideSql<'_>,
    histograms: &Histograms,
    number: &str,
    given: Option<&str>,
    alone: Option<Alone<'_>>,
) -> Leaf {
    let readings = readings(reads, side, histograms);
    let fact = Fact::of(&readings, reads.on_histogram, &histograms.told_at);
    let Stepped { value, kept } = stepped(steps, "y");
    let value = given.unwrap_or(&value);
    // A reading that no step has is left out, a run row kept.
    let mut kept = match (kept, &fact) {
        (None, _) => "NOT stale".to_string(),
        (Some(kept), None) => format!("NOT stale AND {kept}"),
        (Some(kept), Some(fact)) => format!("NOT stale AND ({} OR {kept})", fact.row),
    };
    kept.push_str(match readings.built {
        Some(_) => " AND (sn = 0 OR from_step < to_step)",
        None => " AND from_step < to_step",
    });
    let mut steps: Vec<String> = Vec::new();
    if let Some(fact) = &fact {
        steps.push(format!("{}, {}", fact.row, fact.steps));
    }
    let ord = match alone {
        Some(Alone { test }) => {
            steps.push(format!("{test}, [toUInt32({WHOLE})]"));
            format!(
                "if(step < {WHOLE}, toUInt64(sn), bitShiftLeft(toUInt64(from_step), 32) + to_step)"
            )
        }
        None => "toUInt64(sn)".to_string(),
    };
    let every = "range(from_step, to_step)";
    let steps = match steps.len() {
        0 => every.to_string(),
        1 => format!("if({}, {every})", steps[0]),
        _ => format!("multiIf({}, {every})", steps.join(", ")),
    };
    // Both facts are told under number 0; a run row has it already.
    let num = match &fact {
        Some(_) if readings.histograms => "if(is_hist, 0, sn)",
        _ => "sn",
    };
    let scan = match &readings.built {
        Some(_) => " shard, ts,",
        None => "",
    };
    Leaf {
        rows: format!(
            "SELECT {num} AS num, {value} AS v,{scan}
  arrayJoin({steps}) AS step,
  {ord} AS ord
FROM (
SELECT *, {from} AS from_step, {to} AS to_step
FROM (
{covered}
)
WHERE {kept}
)",
            from = first_step("ts"),
            to = first_step("cover_end"),
            covered = covered(&readings, side, number),
        ),
        fact,
        built: readings.built,
    }
}

/// The rows of an aggregation over a plain metric, its series numbered by the
/// text `number`: a group's points, and
/// under number 0 the facts its readings tell; and what the statement's head
/// has for them. Over several steps a group's only series is gathered whole,
/// its stretches as they are, and sent so ([`Points::Stretches`]).
pub(super) fn rows(
    fold: &FoldSql<'_>,
    op: RangeAggOp,
    number: &str,
) -> (String, Option<&'static str>) {
    let gather = Gather::of(op);
    let alone = (!fold.leaves.side.grid.one_step()).then_some(Alone {
        test: "sizes[grouped[sn]] = 1",
    });
    let stretches = alone.is_some();
    let Leaf { rows, fact, built } = leaf(
        &fold.leaves,
        fold.steps,
        &fold.leaves.side,
        &fold.leaves.histograms(),
        number,
        gather.given,
        alone,
    );
    let rows = on_grid(rows, &fold.leaves.side, fold.leaves.grid, None);
    let (built, carried) = match &built {
        Some(built) => (format!("toFloat64({built}) AS built, "), " built,"),
        None => (String::new(), ""),
    };
    let agg = match &fact {
        Some(fact) => {
            let own = gather.agg.strip_suffix(" AS agg").expect("it names agg");
            format!(
                "{own} AS own,\n  if({}, {}, own) AS agg",
                Facts::PAST,
                fact.value
            )
        }
        None => gather.agg,
    };
    let members = &gather.members;
    let step = "step AS gi";
    if !stretches {
        let groups = by_step(
            "grouped[num]",
            step,
            &format!("{built}{members} AS vs"),
            &rows,
            "",
        );
        return (sent(Points::Each, &agg, &groups, ""), None);
    }
    let (whole, whole_column) = match gather.whole {
        Some(name) => (
            name,
            format!(
                ",\n    arraySort((x, r) -> r, groupArrayIf(v, step = {WHOLE}), groupArrayIf(ord, step = {WHOLE})) AS {name}"
            ),
        ),
        None => ("members", String::new()),
    };
    let gathered = format!(
        "{built}{members} AS members,
    arraySort(groupArrayIf(ord, step = {WHOLE})) AS places{whole_column}"
    );
    let groups = format!(
        "  SELECT g,{carried} arrayJoin(if(gi < {WHOLE}, [(gi, toUInt32(gi + 1), members)],
    arrayMap(r -> (toUInt32(bitShiftRight(places[r[1]], 32)), toUInt32(bitAnd(places[r[-1]], 4294967295)), {one}),
      arraySplit((i, o, p, x, y) -> bitShiftRight(o, 32) != bitAnd(p, 4294967295) OR reinterpretAsUInt64(x) != reinterpretAsUInt64(y),
        arrayEnumerate(places), places, arrayShiftRight(places, 1), {whole}, arrayShiftRight({whole}, 1))))) AS piece
  FROM (
{by_step}
  )",
        one = gather.one,
        by_step = by_step("grouped[num]", step, &gathered, &rows, ""),
    );
    (sent(Points::Stretches, &agg, &groups, ""), Some(SIZES))
}

/// The leaf of `side`, one of a pair, of a comparison or a pick's, as rows `sn, gi,
/// v`. A run row of its level gives its time, `ahead_ms` later, and its
/// `shard`.
pub(super) fn steps(
    reads: &LeavesSql<'_>,
    steps: &ScalarSteps,
    side: &SideSql<'_>,
    histograms: &Histograms,
    number: &str,
    ahead_ms: i64,
) -> String {
    let Leaf { rows, built, .. } = leaf(reads, steps, side, histograms, number, None, None);
    let (value, shard) = match built {
        Some(_) => (
            format!("if(num = 0, toFloat64(ts + {ahead_ms}), v) AS v"),
            ", shard",
        ),
        None => ("v".to_string(), ""),
    };
    format!("SELECT num AS sn, step AS gi, {value}{shard}\nFROM (\n{rows}\n)")
}

#[cfg(test)]
mod tests {
    use pulsus_model::Tenant;

    use super::super::super::grouped::{
        BuiltLeaves, Grid, JoinOp, LeafValue, OverGroup, Phi, ScalarStep, ScalarSteps,
    };
    use super::super::grouped::LevelRead;
    use super::super::names::TableName;
    use super::super::stages::{NODE_HISTOGRAMS, fold_statement};
    use super::*;

    const START: i64 = 1_765_000_000_000;

    /// What a statement reads, and at how many steps.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum At {
        Raw(u32),
        /// At a level, its windows moving with the steps, so that its built
        /// point is told, or one window.
        Level(u32, bool),
    }

    /// The aggregate `op` over the series of `list`, read as `at` says.
    fn fold<'a>(
        tenant: &'a Tenant,
        at: At,
        list: TableName,
        op: RangeAggOp,
        steps: &'a ScalarSteps,
    ) -> FoldSql<'a> {
        let (points, level) = match at {
            At::Raw(points) => (points, None),
            At::Level(points, moving) => (points, Some(moving)),
        };
        let grid = Grid {
            start_ms: START,
            step_ms: 60_000,
            points,
            later_ms: Some(0),
            one_window: level == Some(false),
        };
        let window = range_window(grid, 300_000);
        let side = SideSql {
            tenant,
            samples_table: "metric_samples",
            table: list,
            value: LeafValue::LastReading,
            range_ms: 300_000,
            scale: None,
            grid,
            window,
            level: level.map(|_| LevelRead {
                use_: pulsus_promql::RollupUse::Last,
                table: "metric_samples_60s",
                res_ms: 60_000,
                served: window,
                built: BuiltCut {
                    shard: "_shard_num",
                    shards: 2,
                },
                markers_hi: window.1,
            }),
        };
        FoldSql {
            leaves: LeavesSql {
                grid,
                side,
                hist_samples_table: "metric_hist_samples",
                on_histogram: OnHistogram::of(
                    LeafValue::LastReading,
                    OverGroup::Fold(op),
                    steps,
                    0,
                ),
                built: BuiltLeaves::of_sides(grid, &[Some(side)]),
                others: vec![],
            },
            pair: None,
            op: OverGroup::Fold(op),
            steps,
            hist_parts: level.map(|_| "PARTS"),
        }
    }

    fn tenant(name: &'static str) -> Tenant {
        let header = http::HeaderValue::from_static(name);
        Tenant::from_header((!name.is_empty()).then_some(&header), false).expect("a tenant")
    }

    /// The statement of `op` over a plain metric of the tenant `org`.
    fn sql(org: &'static str, at: At, op: RangeAggOp, steps: &ScalarSteps) -> String {
        fold_statement(&fold(&tenant(org), at, TableName::Lhs, op, steps))
    }

    /// One selector's part of a statement: the series of the table `list`,
    /// each numbered by the text `number`, those that `alone` tells given by
    /// their stretches.
    struct LeafCase<'t> {
        list: TableName,
        number: &'t str,
        alone: Option<&'t str>,
    }

    /// The rows of that part alone, read as `at` says, of a fold over
    /// `ids_lhs`.
    fn leaf_rows(at: At, case: LeafCase<'_>) -> String {
        let (tenant, steps) = (tenant(""), ScalarSteps::NONE);
        let fold = fold(&tenant, at, TableName::Lhs, RangeAggOp::Sum, &steps);
        let side = SideSql {
            table: case.list,
            ..fold.leaves.side
        };
        let alone = case.alone.map(|test| Alone { test });
        leaf(
            &fold.leaves,
            &steps,
            &side,
            &fold.leaves.histograms(),
            case.number,
            None,
            alone,
        )
        .rows
    }

    /// `(m > 0.01) * 8`.
    fn numbers() -> ScalarSteps {
        let step = |op, number| ScalarStep {
            op,
            number,
            number_on_left: false,
            bool_modifier: false,
            drops_name: false,
        };
        ScalarSteps::of(
            vec![step(JoinOp::Gt, 0.01), step(JoinOp::Mul, 8.)]
                .into_iter()
                .map(crate::metrics::grouped::ValueStep::Number)
                .collect(),
        )
    }

    const FORMS: [At; 5] = [
        At::Raw(10),
        At::Raw(1),
        At::Level(10, true),
        At::Level(1, true),
        At::Level(1, false),
    ];

    /// **T-P8a2-1**: the statements over a plain metric are the committed
    /// ones: `sum`, `max` and `count`, without and with numbers inside, raw
    /// and at a level, at ten steps and at one.
    #[test]
    fn t_p8a2_1_the_statements_are_the_committed_ones() {
        let mut got = String::new();
        for (name, steps) in [("", ScalarSteps::NONE), (" with numbers", numbers())] {
            for op in [RangeAggOp::Sum, RangeAggOp::Max, RangeAggOp::Count] {
                for at in FORMS {
                    let text = sql("", at, op, &steps);
                    got.push_str(&format!("-- {op:?}{name} {at:?}\n{text}\n"));
                }
            }
        }
        if let Ok(path) = std::env::var("P8A2_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p8a2_last_reading.txt");
        assert_eq!(got.matches("\n-- ").count() + 1, 30);
        assert_eq!(got, want, "T-P8a2-1: the statements' texts");
    }

    /// **T-P8a2-2**: the other six aggregations differ from those three in
    /// what is read from the gathered members alone, and a tenant in its own
    /// name alone.
    #[test]
    fn t_p8a2_2_an_aggregation_changes_what_is_gathered_alone() {
        let phi = Phi::of(0.9).expect("a quantile");
        for at in FORMS {
            for steps in [ScalarSteps::NONE, numbers()] {
                let text = |op| sql("", at, op, &steps);
                assert!(text(RangeAggOp::Sum).contains("FROM ids_lhs"), "{at:?}");
                let own = |op| {
                    range_agg_expression(op)
                        .strip_suffix(" AS agg")
                        .expect("it names agg")
                        .to_string()
                };
                for op in [
                    RangeAggOp::Avg,
                    RangeAggOp::Stddev,
                    RangeAggOp::Stdvar,
                    RangeAggOp::Quantile(phi),
                ] {
                    let of_sum = text(RangeAggOp::Sum).replace(&own(RangeAggOp::Sum), &own(op));
                    assert_eq!(text(op), of_sum, "{op:?} {at:?}");
                }
                let of_max = text(RangeAggOp::Max).replace("maxIf(v,", "minIf(v,");
                assert_eq!(text(RangeAggOp::Min), of_max, "min {at:?}");
                let of_count =
                    text(RangeAggOp::Count).replace("  toFloat64(vs) AS", "  toFloat64(1) AS");
                assert_eq!(text(RangeAggOp::Group), of_count, "group {at:?}");
                for op in [RangeAggOp::Sum, RangeAggOp::Max, RangeAggOp::Count] {
                    let named = sql("t2", at, op, &steps);
                    // The rows that say how far a level is built have no tenant.
                    let own_rows = named.replace("kind = 1 AND org_id = ''", "");
                    assert!(!own_rows.contains("org_id = ''"), "{op:?} {at:?}: {named}");
                    assert_eq!(named.replace("'t2'", "''"), text(op), "{op:?} {at:?}");
                }
            }
        }
    }

    /// **T-P8a2-3**: the choice of a statement is by the grid and the arm: one
    /// step takes the last reading by `argMax` and keeps no stretches, more
    /// steps take it by the reading after it.
    #[test]
    fn t_p8a2_3_the_grid_chooses_how_the_last_reading_is_found() {
        for (points, one) in [(1, true), (2, false)] {
            for at in [At::Raw(points), At::Level(points, true)] {
                let text = sql("", at, RangeAggOp::Sum, &ScalarSteps::NONE);
                assert_eq!(text.contains("argMax((ts, y, stale"), one, "{at:?}");
                assert_eq!(text.contains("leadInFrame("), !one, "{at:?}");
                assert_eq!(text.contains("AS piece"), !one, "{at:?}");
                assert_eq!(text.contains(" AS sizes"), !one, "{at:?}");
            }
        }
    }

    /// **T-P8a2-4**: the leaf alone, for a reader that needs each series at
    /// each step, is the fold's leaf but for a group's only series, and reads
    /// the series of the side it is of.
    #[test]
    fn t_p8a2_4_the_leaf_alone_is_the_folds() {
        use TableName::{Lhs, Rhs};
        for at in FORMS {
            let of = |list, number, alone| {
                let case = LeafCase {
                    list,
                    number,
                    alone,
                };
                leaf_rows(at, case)
            };
            let all = of(Lhs, "FIRST AS sn", None);
            let some = of(Lhs, "FIRST AS sn", Some("ALONE"));
            assert!(!all.contains(&WHOLE.to_string()), "{all}");
            assert!(some.contains(&WHOLE.to_string()), "{some}");
            for text in [&all, &some] {
                let columns = text.split_once("\nFROM").expect("a FROM").0;
                let mut after = 0;
                for column in [" AS num,", " AS v,", " AS step,", " AS ord"] {
                    let place = columns.find(column).expect(column);
                    assert!(place >= after, "{columns}");
                    after = place;
                }
            }
            let every = "range(from_step, to_step)";
            let whole = format!("ALONE, [toUInt32({WHOLE})]");
            let histogram = format!("is_hist, [toUInt32(grid_n + {NODE_HISTOGRAMS})]");
            let built = "sn = 0, [toUInt32(grid_n)]";
            let as_all = some
                .replace(&format!("multiIf({histogram}, {whole}"), &format!("if({histogram}"))
                .replace(&format!("multiIf({built}, {whole}"), &format!("if({built}"))
                .replace(&format!("if({whole}, {every})"), every)
                .replace(
                    &format!(
                        "if(step < {WHOLE}, toUInt64(sn), bitShiftLeft(toUInt64(from_step), 32) + to_step)"
                    ),
                    "toUInt64(sn)",
                );
            assert_eq!(as_all, all, "{at:?}");
            let second = of(Rhs, "SECOND AS sn", None);
            let want = all
                .replace("ids_lhs", "ids_rhs")
                .replace("FIRST AS sn", "SECOND AS sn");
            assert_ne!(second, all);
            assert_eq!(second, want, "{at:?}");
        }
    }
}
