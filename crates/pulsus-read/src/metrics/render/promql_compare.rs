//! Issue #873: the statement of `compare()` over metrics, written from the
//! reads of its two arguments: a selector's leaf, or the whole statement of an
//! aggregation, its results renumbered as a leaf's series are. A row of number 0 is a fact, as in an
//! aggregate's statement ([`super::stages`]); every other number is one side
//! of a pair of a label and a value
//! ([`CompareTable`](super::super::promql_compare::CompareTable)).

use super::super::grouped::ScalarSteps;
use super::super::promql_compare::ARGUMENTS;
use super::grouped::SideSql;
use super::names::{Set, TableName};
use super::routed::{hist_alternatives, hist_counts};
use super::stages::{
    Facts, FoldSql, Histograms, HistogramsOf, LeavesSql, NODE_HISTOGRAMS, ReadSql,
    SCOPE_HISTOGRAMS, SECOND_HISTOGRAMS, ToldAt, UNDIVIDED, Unmet, Value, WRONG_MATCHES,
    fold_statement_over, grid_and_series, histogram_window, leaf, leaves, of_input,
    tells_histograms,
};
use super::tenancy::{TenantLit, sql_text, table_read};
use crate::compare::{gap, ranked};

/// What the statement is written from.
pub struct CompareSql<'a> {
    /// One read for each argument, or one that gives both.
    pub leaves: LeavesSql<'a, ArgumentSql<'a>>,
    /// The numbers applied to a value of each argument.
    pub steps: [&'a ScalarSteps; ARGUMENTS],
    /// The first step asked for and the distance to the next, where the steps
    /// read are a level's bucket ends.
    pub asked: Option<(i64, i64)>,
}

/// What gives an argument's values; a statement has two at most.
#[allow(clippy::large_enum_variant)]
pub enum ArgumentSql<'a> {
    Leaf(SideSql<'a>),
    /// An aggregation, its results told by the table named.
    Results(Box<FoldSql<'a>>, TableName),
}

impl ArgumentSql<'_> {
    /// The selectors it reads.
    fn sides(&self) -> impl Iterator<Item = &SideSql<'_>> {
        let (alone, fold) = match self {
            ArgumentSql::Leaf(side) => (Some(side), None),
            ArgumentSql::Results(fold, _) => (None, Some(fold)),
        };
        let inner = fold.into_iter().flat_map(|fold| fold.leaves.each());
        alone.into_iter().chain(inner)
    }

    /// The selector whose native histograms are counted before it is read.
    fn counted(&self) -> Option<&SideSql<'_>> {
        match self {
            ArgumentSql::Leaf(side) => Some(side).filter(|side| !tells_histograms(side)),
            ArgumentSql::Results(..) => None,
        }
    }
}

impl ReadSql for ArgumentSql<'_> {
    fn table(&self) -> TableName {
        match self {
            ArgumentSql::Leaf(side) => side.table,
            ArgumentSql::Results(_, table) => *table,
        }
    }

    /// An aggregation tells the least of its own once.
    fn points_told(&self) -> u32 {
        match self {
            ArgumentSql::Leaf(side) => side.points_told(),
            ArgumentSql::Results(fold, _) => u32::from(fold.leaves.built.is_some()),
        }
    }

    fn gives_shards(&self) -> bool {
        match self {
            ArgumentSql::Leaf(side) => side.gives_shards(),
            ArgumentSql::Results(..) => false,
        }
    }

    fn tells_more(&self) -> bool {
        match self {
            ArgumentSql::Leaf(side) => side.tells_more(),
            ArgumentSql::Results(..) => true,
        }
    }
}

/// The counts of each argument's native histograms, made before anything is
/// read: what they are called, and the two together.
const MET: [&str; ARGUMENTS] = ["met.1", "met.2"];
const MET_IN_ALL: &str = "met.1 + met.2";

/// Where the readings of a plain metric tell of theirs, by the arguments their
/// series are of.
const TOLD_AT: [&[u32]; 1 << ARGUMENTS] = [
    &[],
    &[NODE_HISTOGRAMS],
    &[SECOND_HISTOGRAMS],
    &[NODE_HISTOGRAMS, SECOND_HISTOGRAMS],
];

impl CompareSql<'_> {
    /// The tables sent beside the statement: its own, and each aggregation's.
    pub fn tables(&self) -> impl Iterator<Item = TableName> {
        let results = self.leaves.each().filter_map(|read| match read {
            ArgumentSql::Leaf(_) => None,
            ArgumentSql::Results(fold, _) => Some(fold.leaves.lists()),
        });
        self.leaves.lists().chain(results.flatten())
    }

    /// Every selector it reads.
    pub fn sides(&self) -> impl Iterator<Item = &SideSql<'_>> {
        self.leaves.each().flat_map(ArgumentSql::sides)
    }

    /// The place of the leaf that gives argument `argument`.
    fn leaf_of(&self, argument: usize) -> usize {
        argument.min(self.leaves.others.len())
    }

    /// How a leaf stands to the native histograms: the count of its own
    /// argument, or of both, is the one its read asks for; the readings of a
    /// plain metric tell of theirs at their argument's place.
    fn histograms(&self, leaf: usize, side: &SideSql<'_>) -> Histograms<'_> {
        let one_read = self.leaves.others.is_empty();
        let counted = !tells_histograms(side);
        Histograms {
            table: self.leaves.hist_samples_table,
            count: counted.then_some(if one_read { MET_IN_ALL } else { MET[leaf] }),
            unmet: counted.then_some(Unmet::NONE_OF_THE_NODE),
            told_at: Some(match one_read {
                true => ToldAt::OfSides(&TOLD_AT),
                false => ToldAt::Places(TOLD_AT[1 << leaf]),
            }),
        }
    }

    /// Which native histograms count: nothing else can work a comparison out,
    /// so those alone that it reads.
    fn histograms_counted(&self) -> HistogramsOf {
        HistogramsOf::Steps(self.asked)
    }

    /// The rows of the aggregation `fold`, argument `argument`, as a leaf's:
    /// each result by its place in the array `ids`, and the facts it tells at
    /// its own places moved to the argument's, a native histogram to that of
    /// each argument it gives. One at a fixed time has one step, whose values
    /// every step gets.
    fn results(&self, argument: usize, fold: &FoldSql<'_>, ids: &str) -> String {
        let (grid, own) = (self.leaves.grid, fold.leaves.grid);
        let from = Facts::FROM;
        let wrong = format!("toUInt32({from} + {})", WRONG_MATCHES as usize + argument);
        let arguments = match self.leaves.others.is_empty() {
            true => TOLD_AT.len() - 1,
            false => 1 << argument,
        };
        let met = ToldAt::Places(TOLD_AT[arguments]).to_string();
        let (steps, value, kept) = if own.is_pinned() && !grid.is_pinned() {
            (
                format!(
                    "arrayJoin(multiIf(number > 0, range({from}), point.1 < 1, [{wrong}], point.1 = 1 + {NODE_HISTOGRAMS}, {met}, [toUInt32(point.1 - 1 + {from})]))"
                ),
                "if(number = 0 AND point.1 < 1, 0., point.2)".to_string(),
                String::new(),
            )
        } else {
            let built = match grid.ahead_of(own) {
                0 => String::new(),
                ahead_ms => format!("point.1 = {from}, point.2 + {ahead_ms}, "),
            };
            let asked = self.is_asked("point.1").map_or_else(String::new, |asked| {
                format!("\nWHERE number > 0 OR point.1 >= {from} OR {asked}")
            });
            (
                format!(
                    "arrayJoin(multiIf(number > 0, [point.1], point.1 < {from}, [{wrong}], point.1 = {from} + {NODE_HISTOGRAMS}, {met}, [point.1]))"
                ),
                format!(
                    "multiIf(number > 0, point.2, point.1 < {from}, toFloat64(point.1), {built}point.2)"
                ),
                asked,
            )
        };
        format!(
            "\
SELECT transform(toUInt128(number), {ids}, arrayEnumerate({ids}), toUInt32(0)) AS sn,
  {steps} AS gi,
  {value} AS v
FROM (
SELECT sn AS number, arrayJoin(points) AS point FROM (
{rows}
)
){kept}",
            rows = fold_statement_over(fold, self.histograms_counted()),
        )
    }

    /// The value of a step's rows of number 0.
    fn fact(&self) -> String {
        let facts = self.leaves.facts();
        let fact = facts.map_or_else(|| "0.".to_string(), |facts| facts.value);
        let aggregates = |read: &ArgumentSql<'_>| matches!(read, ArgumentSql::Results(..));
        match self.leaves.each().any(aggregates) {
            true => format!(
                "if(gi >= {} + {WRONG_MATCHES}, min(v), {fact})",
                Facts::FROM
            ),
            false => fact,
        }
    }

    /// `met`: how many native histograms each argument's series have; none
    /// are counted for one whose readings tell of them.
    fn met(&self) -> String {
        let of_argument: [Option<String>; ARGUMENTS] = std::array::from_fn(|argument| {
            let side = self.leaves.each().nth(self.leaf_of(argument))?.counted()?;
            let set = Set::SideOf(side.table, argument);
            let counted = self.histograms_counted();
            let window = histogram_window(side, counted);
            Some(counted.part(set, window, side.grid, side.range_ms))
        });
        let parts: Vec<&str> = of_argument.iter().flatten().map(String::as_str).collect();
        let counted = self.leaves.each().find_map(ArgumentSql::counted);
        let (Some(any), Some(side)) = (hist_alternatives(&parts, &[]), counted) else {
            return "(0, 0) AS met".to_string();
        };
        let counts = of_argument.each_ref().map(|part| match part {
            Some(part) => format!("countIf({part})"),
            None => "0".to_string(),
        });
        let lit = TenantLit::of(side.tenant);
        let read = table_read(self.leaves.hist_samples_table, None, &lit);
        format!("{} AS met", hist_counts(read, &counts.join(", "), &any))
    }

    /// Whether the step `gi` was asked for: one is in the bucket that ends
    /// there. The one place that says so; `None` where every step was.
    fn is_asked(&self, gi: &str) -> Option<String> {
        let (first, step) = self.leaves.grid.asked(self.asked?)?;
        Some(format!(
            "(grid_start + {gi} * grid_step - {first}) % {step} < grid_step"
        ))
    }

    /// The statement. Each series' value is in the selection where a series
    /// with the same labels is in the second argument; each pair's share of
    /// either side is its part of the side's sum at the step. Only steps asked
    /// for, and up to the point the levels are built to, are answered or say
    /// anything of the order.
    pub fn statement(&self) -> String {
        let reads = &self.leaves;
        let fact = self.fact();
        let [input, selection]: [Value; ARGUMENTS] =
            std::array::from_fn(|argument| of_input(self.steps[argument], argument));
        // The selection is told by the values it has, whatever they are.
        let (value, kept, selected) = (input.value, input.is_there, selection.is_there);
        // The numbers of an argument are applied here, for one read can give
        // both.
        let rows = leaves(reads, &|at, read, ids| match read {
            ArgumentSql::Leaf(side) => {
                let histograms = self.histograms(at, side);
                leaf(side, reads.grid, &ScalarSteps::NONE, &histograms, ids)
            }
            ArgumentSql::Results(fold, _) => self.results(at, fold, ids),
        });
        let asked = self.is_asked("gi").map_or_else(String::new, |asked| {
            format!("\n        WHERE {} OR {asked}", Facts::PAST)
        });
        let gap = gap("selected", "others");
        let shares = format!(
            "\
SELECT gi, pair, bad, vo, selected, others, if(pair = 0, 2, {gap}) AS gap
FROM (
  SELECT gi, pair, bad, vo, vs / anyIf(vs, pair = 0) OVER (PARTITION BY gi) AS selected, vo / anyIf(vo, pair = 0) OVER (PARTITION BY gi) AS others,
    anyIf(vs > 0 AND vo > 0 AND isFinite(vs) AND isFinite(vo) AND bad = 0, pair = 0) OVER (PARTITION BY gi) AS told_here
  FROM (
    SELECT gi, pair, sumIf(member.2, picked) AS vs, sumIf(member.2, NOT picked) AS vo, countIf(NOT (member.2 >= 0 AND isFinite(member.2))) AS bad
    FROM (
      SELECT gi, arrayJoin(members) AS member, picked FROM (
        SELECT matched[sn] AS k, gi, if(k = 0, [(toUInt32(0), {fact})], groupArrayIf((sn, {value}), {kept})) AS members, countIf({selected}) > 0 AS picked
        FROM (
{rows}
        ){asked}
        GROUP BY k, gi)
    ) ARRAY JOIN if(member.1 = 0, [toUInt64(0)], pairs[member.1]) AS pair
    GROUP BY gi, pair
  )
)
WHERE pair = 0 OR told_here"
        );
        let in_order = ranked(&shares, "bitShiftRight(pair, 32)", "pair", Some("gi"));
        let level_met = match reads
            .each()
            .any(|read| read.counted().is_some_and(|side| side.level.is_some()))
        {
            true => MET_IN_ALL,
            false => "0",
        };
        let met = self.met();
        let arrays = ("matched, side, pairs", &["matched", "side", "pairs"][..]);
        sql_text(format_args!(
            "{head},
  {met}
SELECT sn, points FROM (
SELECT told.1 AS sn, arraySort(groupArray((told.2, told.3))) AS points, min(place) AS first_place
FROM (
SELECT * FROM (
SELECT *, min(if(pair = 0 AND {built}, vo, inf)) OVER () AS built FROM (
{in_order}
)
)
WHERE {past} OR grid_start + gi * grid_step <= built
) ARRAY JOIN multiIf(pair > 0, [(toUInt32(2 * toUInt32(pair) - 1), gi, selected), (toUInt32(2 * toUInt32(pair)), gi, others)],
  {past}, [(toUInt32(0), gi, vo)], bad > 0, [(toUInt32(0), toUInt32({from} + {UNDIVIDED}), toFloat64(gi))], []) AS told
GROUP BY sn
UNION ALL
SELECT toUInt32(0) AS sn, CAST(arrayFilter(fact -> fact.2 > 0, [({from} + {NODE_HISTOGRAMS}, {first}), ({from} + {SECOND_HISTOGRAMS}, {second}), ({from} + {SCOPE_HISTOGRAMS}, {level_met})]), 'Array(Tuple(UInt32, Float64))') AS points, 0 AS first_place
WHERE {MET_IN_ALL} > 0
)
ORDER BY first_place, sn",
            head = grid_and_series(reads, arrays),
            built = Facts::BUILT,
            past = Facts::PAST,
            from = Facts::FROM,
            first = MET[0],
            second = MET[1],
        ))
    }
}
