//! Issue #873: the statement of `compare()` over metrics, written from the
//! leaves of its two arguments. A row of number 0 is a fact, as in an
//! aggregate's statement ([`super::stages`]); every other number is one side
//! of a pair of a label and a value
//! ([`CompareTable`](super::super::promql_compare::CompareTable)).

use super::super::grouped::ScalarSteps;
use super::super::promql_compare::ARGUMENTS;
use super::names::Set;
use super::routed::{hist_alternatives, hist_counts, hist_part};
use super::stages::{
    Facts, Histograms, LeavesSql, NODE_HISTOGRAMS, SCOPE_HISTOGRAMS, SECOND_HISTOGRAMS, ToldAt,
    UNDIVIDED, Unmet, Value, grid_and_series, histogram_window, leaves, of_input, tells_histograms,
};
use super::tenancy::{TenantLit, sql_text, table_read};
use crate::compare::{gap, ranked};

/// What the statement is written from.
pub struct CompareSql<'a> {
    /// One read for each argument, or one that gives both.
    pub leaves: LeavesSql<'a>,
    /// The numbers applied to a value of each argument.
    pub steps: [&'a ScalarSteps; ARGUMENTS],
    /// The first step asked for and the distance to the next, in the node's
    /// data time, where the steps read are a level's bucket ends.
    pub asked: Option<(i64, i64)>,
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
    /// The place of the leaf that gives argument `argument`.
    fn leaf_of(&self, argument: usize) -> usize {
        argument.min(self.leaves.others.len())
    }

    /// How a leaf stands to the native histograms: the count of its own
    /// argument, or of both, is the one its read asks for; the readings of a
    /// plain metric tell of theirs at their argument's place.
    fn histograms(&self, leaf: usize) -> Histograms {
        let side = self.leaves.each().nth(leaf).expect("a leaf");
        let one_read = self.leaves.others.is_empty();
        let told_at = match one_read {
            true => ToldAt::OfSides(&TOLD_AT),
            false => ToldAt::Places(TOLD_AT[1 << leaf]),
        };
        if tells_histograms(side) {
            return Histograms {
                count: None,
                unmet: None,
                told_at,
            };
        }
        Histograms {
            count: Some(if one_read { MET_IN_ALL } else { MET[leaf] }),
            unmet: Some(Unmet::NONE_OF_THE_NODE),
            told_at,
        }
    }

    /// `met`: how many native histograms each argument's series have; none
    /// are counted for one whose readings tell of them.
    fn met(&self) -> String {
        let of_argument: [Option<String>; ARGUMENTS] = std::array::from_fn(|argument| {
            let side = self.leaves.each().nth(self.leaf_of(argument))?;
            let set = Set::SideOf(side.table, argument);
            (!tells_histograms(side)).then(|| hist_part(set, histogram_window(side)))
        });
        let parts: Vec<&str> = of_argument.iter().flatten().map(String::as_str).collect();
        let Some(any) = hist_alternatives(&parts, &[]) else {
            return "(0, 0) AS met".to_string();
        };
        let counts = of_argument.each_ref().map(|part| match part {
            Some(part) => format!("countIf({part})"),
            None => "0".to_string(),
        });
        let lit = TenantLit::of(self.leaves.side.tenant);
        let read = table_read(self.leaves.hist_samples_table, None, &lit);
        format!("{} AS met", hist_counts(read, &counts.join(", "), &any))
    }

    /// Whether the step `gi` was asked for: one is in the bucket that ends
    /// there. The one place that says so; `None` where every step was.
    fn is_asked(&self, gi: &str) -> Option<String> {
        let (first, step) = self.asked?;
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
        let facts = reads.facts();
        let fact = facts.as_ref().map_or("0.", |facts| &facts.value);
        let [input, selection]: [Value; ARGUMENTS] =
            std::array::from_fn(|argument| of_input(self.steps[argument], argument));
        // The selection is told by the values it has, whatever they are.
        let (value, kept, selected) = (input.value, input.is_there, selection.is_there);
        let rows = leaves(reads, &ScalarSteps::NONE, &|leaf| self.histograms(leaf));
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
        let level_met = match reads.each().any(|side| side.level.is_some()) {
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
