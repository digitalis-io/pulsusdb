//! Issue #989 step P8a: an aggregate's statement, written from its stages.
//! Each stage gives rows `(sn, gi, v)`: a number of the stage's
//! [`SeriesTable`](super::super::series_table::SeriesTable), a step's index
//! and a value. Number 0 is no series: its rows are facts of the statement,
//! told apart by their `gi`.

use super::super::grouped::{
    BuiltLeaves, Combine, Combined, Grid, JoinShape, LeafValue, MOST_INPUTS, OnHistogram,
    OverGroup, Pick, PushedRangeFn, RangeAggOp, ScalarSteps, Term,
};
use super::grouped::{
    self, MOST_TEXT, RangeWindows, SideSql, Stepped, agg_with_fact, binary_value, built_point_sql,
    grouped_value, level_steps, pick, pick_expression, range_agg_expression, range_window,
    range_windows, stepped, stepped_to, values_in_order,
};
use super::last::Tells;
use super::names::{Col, SERIES_IDS, Set, TableName, member};
use super::routed::{NONE_COUNTED, hist_alternatives, hist_n, hist_part_read};
use super::tenancy::{TenantLit, sql_text, table_read};
use super::{last, sample};

/// What each leaf's table is read into, and its series' IDs.
const LEAVES: [(&str, &str); MOST_INPUTS] = [
    ("series", SERIES_IDS),
    ("second", "second_ids"),
    ("third", "third_ids"),
    ("fourth", "fourth_ids"),
    ("fifth", "fifth_ids"),
    ("sixth", "sixth_ids"),
    ("seventh", "seventh_ids"),
    ("eighth", "eighth_ids"),
];

/// What each input's value at a step is called.
const VALUES: [&str; MOST_INPUTS] = ["mv", "ov", "v3", "v4", "v5", "v6", "v7", "v8"];

/// The number of the series `fingerprint` is, its place in the array `ids`.
fn number(ids: &str) -> String {
    format!("transform(fingerprint, {ids}, arrayEnumerate({ids}), toUInt32(0)) AS sn")
}

/// The `gi` past the grid's of the facts beside a level's built point
/// ([`Facts::FROM`]): native histograms met by the node, and by any selector the
/// guard for levels covers.
pub const NODE_HISTOGRAMS: u32 = 1;
pub const SCOPE_HISTOGRAMS: u32 = 2;
/// Those of a comparison (issue #873): an answered step has a value no share
/// can be taken of, and native histograms met by its second argument.
pub const UNDIVIDED: u32 = 3;
pub const SECOND_HISTOGRAMS: u32 = 4;
/// A wrong match in its first argument, the step as the value; in the second,
/// one further.
pub const WRONG_MATCHES: u32 = 5;

/// Issue #989 step P8a2: set in a point's step: the value before it holds up
/// to there.
pub const HOLDS: u32 = 1 << 31;

/// Results combined, each match's by its number (issue #989 step P8b).
#[derive(Clone)]
pub struct PairSql<'a> {
    /// What is applied to a value of each input.
    pub inputs: Vec<&'a ScalarSteps>,
    /// What is made of them.
    pub result: &'a Combined,
    /// `group_left` and `group_right`: whether the "one" side is the left.
    pub one_is_left: Option<bool>,
    /// Whether a step's match can be wrong, and so is judged.
    pub checked: bool,
    /// Whether a group is two parts that add up.
    pub adds: bool,
    /// How far apart the numbers of a pick's results are, where each is two
    /// series' ([`PairTable::apart`](super::super::pair_table::PairTable::apart)).
    pub apart: Option<u64>,
    /// How far apart the numbers of two inputs' results are, where a result
    /// can be more than one's
    /// ([`PairTable::leads_apart`](super::super::pair_table::PairTable::leads_apart)).
    pub leads_apart: Option<u64>,
}

/// A read of a statement, as the stages after it see it: a selector's, or the
/// results of an aggregation that is an argument of a comparison.
pub trait ReadSql {
    /// The table that says what its numbers are.
    fn table(&self) -> TableName;
    /// How many built points it gives.
    fn points_told(&self) -> u32;
    /// Whether it gives them one a shard.
    fn gives_shards(&self) -> bool;
    /// Whether its rows of number 0 tell more than that.
    fn tells_more(&self) -> bool;
}

impl ReadSql for SideSql<'_> {
    fn table(&self) -> TableName {
        self.table
    }

    /// A range function's gives its own.
    fn points_told(&self) -> u32 {
        match (Tells::of(self), self.value) {
            (Some(Tells::BuiltTimes(cut)), _) => cut.shards,
            (Some(Tells::Histograms), _) | (None, LeafValue::LastReading) => 0,
            (None, LeafValue::Window(_)) => u32::from(self.tells_built()),
        }
    }

    /// Its level's run rows, one a run.
    fn gives_shards(&self) -> bool {
        matches!(Tells::of(self), Some(Tells::BuiltTimes(_)))
    }

    fn tells_more(&self) -> bool {
        tells_histograms(self)
    }
}

/// The reads of a statement: an aggregate's, or the two arguments' of a
/// comparison (issue #873).
pub struct LeavesSql<'a, R = SideSql<'a>> {
    /// The node's own grid, whose steps its rows count: a side may stand on
    /// another.
    pub grid: Grid,
    /// The first leaf's read, its series those of the table sent beside the
    /// statement ([`Self::lists`]).
    pub side: R,
    /// The leaves after the first.
    pub others: Vec<R>,
    pub hist_samples_table: &'a str,
    /// The leaves that tell their built point.
    pub built: Option<BuiltLeaves>,
}

/// One aggregate over one leaf, or over two results combined.
pub struct FoldSql<'a> {
    pub leaves: LeavesSql<'a>,
    pub pair: Option<PairSql<'a>>,
    pub op: OverGroup,
    pub steps: &'a ScalarSteps,
    /// What a native histogram does to it.
    pub on_histogram: OnHistogram,
    /// Read at a level: the histogram counts of its scope.
    pub hist_parts: Option<&'a str>,
    /// Whether its rows are sent, and not read by a further stage.
    pub sent: bool,
}

#[cfg(test)]
impl BuiltLeaves {
    /// Those of a statement's `leaves` on `grid`, as its node gives them.
    pub(super) fn of_sides(grid: Grid, leaves: &[Option<SideSql<'_>>]) -> Option<Self> {
        let starts = leaves.iter().flatten().filter_map(|side| {
            let level = side.level.filter(|_| side.tells_built())?;
            Some(grid.told(side.grid, level.served.0))
        });
        BuiltLeaves::of(starts)
    }
}

impl FoldSql<'_> {
    /// Whether a step's match can be wrong, and so is judged.
    fn checked(&self) -> bool {
        self.pair.as_ref().is_some_and(|pair| pair.checked)
    }

    /// How each of its leaves stands to the native histograms: a counted one
    /// is a reading like any other, and is not told of.
    pub(super) fn histograms(&self) -> Histograms<'_> {
        Histograms {
            table: self.leaves.hist_samples_table,
            count: None,
            unmet: self.leaves.unmet(),
            told_at: (self.on_histogram != OnHistogram::Counted)
                .then_some(ToldAt::Places(&[NODE_HISTOGRAMS])),
        }
    }
}

impl<'a> LeavesSql<'a> {
    /// The leaves whose native histograms are counted before anything is read;
    /// a plain metric read raw tells of its own as it is read.
    fn counted(&self) -> impl Iterator<Item = &SideSql<'a>> {
        self.each().filter(|side| !tells_histograms(side))
    }

    /// Whether, of those, one is read raw and the other at a level. The raw
    /// one is then not read where the node met a native histogram, for the
    /// level's histograms are only counted.
    fn raw_beside_a_level(&self) -> bool {
        let at_a_level = |side: &SideSql<'_>| side.level.is_some();
        self.counted().any(at_a_level) && !self.counted().all(at_a_level)
    }

    /// What a leaf is read under where native histograms were counted before:
    /// that there are none ([`NONE_COUNTED`]), and before a raw one beside a
    /// level, none of the node's own. `None` where none are counted.
    fn unmet(&self) -> Option<Unmet> {
        self.counted().next()?;
        Some(Unmet {
            own: self.raw_beside_a_level(),
        })
    }

    #[cfg(test)]
    pub(super) fn own_histograms(&self) -> String {
        self.histograms_of(HistogramsOf::Window)
    }

    /// The histograms of the node's own series, counted where its samples are
    /// read: written as its scope's are, so that a scope of no other selector
    /// is the same text and is counted once.
    fn histograms_of(&self, of: HistogramsOf) -> String {
        let part = |side: &SideSql<'_>| {
            let window = histogram_window(side, of);
            of.part(Set::Table(side.table), window, side.grid, side.range_ms)
        };
        let parts = self.counted().map(part);
        let parts: Vec<String> = parts.collect();
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        hist_alternatives(&parts, &[]).expect("a leaf whose histograms are counted")
    }
}

impl<R: ReadSql> LeavesSql<'_, R> {
    /// The reads the statement makes, in the order their series are numbered.
    pub(super) fn each(&self) -> impl Iterator<Item = &R> {
        std::iter::once(&self.side).chain(&self.others)
    }

    /// The tables sent beside the statement, one for each leaf: its series,
    /// each with what the statement knows it by.
    pub fn lists(&self) -> impl Iterator<Item = TableName> {
        self.each().map(ReadSql::table)
    }

    /// Whether a leaf gives the times its level is built to as they are read,
    /// one a shard: a plain metric's.
    fn by_shard(&self) -> bool {
        self.each().any(ReadSql::gives_shards)
    }

    /// The text of the least built point, over the rows of number 0, of which
    /// each of [`Self::built`]'s leaves gives one, or one a shard, or none.
    fn least_built(&self) -> Option<String> {
        let BuiltLeaves {
            count,
            least_start_ms,
        } = self.built?;
        if self.by_shard() {
            let points = self.each().map(ReadSql::points_told).sum();
            // Of number 0's rows alone: a value may be no whole number.
            let time = "toInt64(if(sn = 0, v, 0))";
            let least = built_point_sql("shard", time, "sn = 0", points, least_start_ms);
            return Some(format!("toFloat64({least})"));
        }
        Some(match count {
            1 => "min(v)".to_string(),
            _ => format!("if(count() < {count}, toFloat64({least_start_ms}), min(v))"),
        })
    }

    /// What number 0 holds past the grid's steps, over its rows there.
    pub(super) fn facts(&self) -> Option<Facts> {
        let more = self.each().any(ReadSql::tells_more);
        match (self.least_built(), more) {
            (None, false) => None,
            (Some(value), false) => Some(Facts {
                value,
                at: Facts::BUILT,
            }),
            (None, true) => Some(Facts {
                value: "1.".to_string(),
                at: Facts::PAST,
            }),
            (Some(least), true) => Some(Facts {
                value: format!("if({}, {least}, 1.)", Facts::BUILT),
                at: Facts::PAST,
            }),
        }
    }
}

/// The first `gi` of number 0's facts, just past the grid's steps. Everything
/// that puts a fact there or tells one from a step takes it from [`Facts`].
macro_rules! facts_from {
    () => {
        "grid_n"
    };
}

/// What number 0 holds: `value`, and the test of the steps it is `at`.
pub(super) struct Facts {
    pub(super) value: String,
    at: &'static str,
}

impl Facts {
    /// Their first `gi`, a level's built point's.
    pub(super) const FROM: &'static str = facts_from!();
    /// Whether a row is a level's built point.
    pub(super) const BUILT: &'static str = concat!("gi = ", facts_from!());
    /// Whether a row is a fact, and whether it is a step's.
    pub(super) const PAST: &'static str = concat!("gi >= ", facts_from!());
    pub(super) const ON_A_STEP: &'static str = concat!("gi < ", facts_from!());
}

/// What a raw leaf is read under: that no native histogram was counted, nor,
/// with `own`, one of the node's own.
#[derive(Clone, Copy)]
pub(super) struct Unmet {
    own: bool,
}

impl Unmet {
    pub(super) const NONE_OF_THE_NODE: Self = Unmet { own: false };
}

impl std::fmt::Display for Unmet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(NONE_COUNTED)?;
        match self.own {
            true => f.write_str(" AND own_n = 0"),
            false => Ok(()),
        }
    }
}

/// How a leaf stands to the native histograms.
pub(super) struct Histograms<'a> {
    /// The table of them.
    pub table: &'a str,
    /// What the count its read asks for is, where the statement counts each
    /// argument's.
    pub count: Option<&'static str>,
    /// What it is read raw under; `None` where nothing is counted before it.
    pub unmet: Option<Unmet>,
    /// The steps at which the readings of a plain metric tell of one.
    pub told_at: Option<ToldAt>,
}

/// The steps at which a native histogram is told of, each so much past the
/// facts' first.
pub(super) enum ToldAt {
    Places(&'static [u32]),
    /// By the side of the series, a bit for each argument.
    OfSides(&'static [&'static [u32]]),
}

impl std::fmt::Display for ToldAt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let places = |places: &[u32]| {
            let step = |past: &u32| format!("toUInt32({} + {past})", Facts::FROM);
            format!(
                "[{}]",
                places.iter().map(step).collect::<Vec<_>>().join(", ")
            )
        };
        match self {
            ToldAt::Places(one) => f.write_str(&places(one)),
            ToldAt::OfSides(sides) => {
                let sides: Vec<String> = sides.iter().map(|one| places(one)).collect();
                write!(f, "[{}][side[sn] + 1]", sides.join(", "))
            }
        }
    }
}

/// Which native histograms of a leaf's series a statement counts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum HistogramsOf {
    /// Every one of the window it reads: where there are any the samples are
    /// read another way, which gives the answer.
    Window,
    /// Those that a step asked for reads, for a statement that nothing stands
    /// in for. Given are the first of these steps and the distance to the
    /// next, in the request's time, where the steps read are a level's bucket
    /// ends; each then reads what the bucket that holds it does.
    Steps(Option<(i64, i64)>),
}

impl HistogramsOf {
    /// The window `(lo, hi]` they are counted over where a level is read
    /// `served` and its samples would be `raw`, each step of `grid` reading
    /// `range_ms`. For the steps it is from the start of the first's window to
    /// the end of what is read. One window alone can end before its step, where
    /// the level is built to, so it can begin wherever the level is read from:
    /// with the whole bucket, `res_ms` long, that lies across that time.
    pub fn at_level(
        self,
        raw: (i64, i64),
        served: (i64, i64),
        res_ms: i64,
        grid: Grid,
        range_ms: i64,
    ) -> (i64, i64) {
        match self {
            HistogramsOf::Window => raw,
            HistogramsOf::Steps(_) if grid.one_window => (served.0 - res_ms, served.1),
            HistogramsOf::Steps(_) => (range_window(grid, range_ms).0, served.1),
        }
    }

    /// The condition that counts them, of the series `set`, where each step of
    /// `grid` reads `range_ms`, and all of them `window`.
    pub fn part(self, set: Set<'_>, window: (i64, i64), grid: Grid, range_ms: i64) -> String {
        hist_part_read(set, window, self.read(grid, range_ms).as_deref())
    }

    /// Whether a step asked for reads the time `unix_milli`; `None` where
    /// every time of the window is read, for no step is further from the next
    /// than it reads.
    fn read(self, grid: Grid, range_ms: i64) -> Option<String> {
        let HistogramsOf::Steps(asked) = self else {
            return None;
        };
        let own = (grid.start_ms, grid.step_ms);
        let (first, step) = asked.map_or(Some(own), |asked| grid.asked(asked))?;
        if grid.one_step() || step <= range_ms {
            return None;
        }
        if asked.is_none() {
            let from = first - range_ms + 1;
            return Some(format!(
                "positiveModulo(unix_milli - {from}, {step}) < {range_ms}"
            ));
        }
        // The bucket ends that read it are those from `low`, which is not one,
        // to `high`. A step is between the two, or none of them is asked for.
        let bucket_end = |time: String| {
            format!(
                "({time} - positiveModulo({time} - {}, {}))",
                grid.start_ms, grid.step_ms
            )
        };
        let low = bucket_end("(unix_milli - 1)".to_string());
        let high = bucket_end(format!("(unix_milli + {})", range_ms - 1));
        Some(format!(
            "positiveModulo({high} - {first}, {step}) < {high} - {low}"
        ))
    }
}

/// The window a leaf's native histograms, those `of`, are counted over.
pub(super) fn histogram_window(side: &SideSql<'_>, of: HistogramsOf) -> (i64, i64) {
    match side.level {
        Some(level) => of.at_level(
            side.window,
            level.served,
            level.res_ms,
            side.grid,
            side.range_ms,
        ),
        None => range_window(side.grid, side.range_ms),
    }
}

/// Whether a leaf tells of a native histogram by a row of its own.
pub(super) fn tells_histograms(side: &SideSql<'_>) -> bool {
    matches!(Tells::of(side), Some(Tells::Histograms))
}

/// The statement: leaves, their pairs if they are two results, numbers applied
/// to a value, fold, send. The native histograms of its window are counted
/// first where a leaf does not tell of its own, and nothing is read where
/// there are any.
pub fn fold_statement(fold: &FoldSql<'_>) -> String {
    fold_statement_over(fold, HistogramsOf::Window)
}

/// The same, the native histograms counted those of `of`.
pub(super) fn fold_statement_over(fold: &FoldSql<'_>, of: HistogramsOf) -> String {
    let (rows, beside) = match (&fold.pair, fold.leaves.side.value, fold.op) {
        (None, LeafValue::LastReading, OverGroup::Fold(op)) => {
            last::rows(fold, op, &number(SERIES_IDS))
        }
        (pair, _, op) => {
            let facts = fold.leaves.facts();
            let histograms = fold.histograms();
            let mut rows = leaves(&fold.leaves, &|_, side, ids| {
                leaf(side, fold.leaves.grid, fold.steps, &histograms, ids)
            });
            if let Some(pair) = pair {
                rows = paired(&rows, pair, facts.as_ref());
            }
            let rows = match op {
                OverGroup::Fold(op) => folded(&rows, fold, op, facts),
                OverGroup::Pick(pick) => picked(&rows, fold, pick, facts),
            };
            (rows, None)
        }
    };
    match fold.leaves.counted().next() {
        Some(_) => counted(fold, &rows, beside, of),
        None => format!("{}\n{rows}", head(fold, beside)),
    }
}

/// What every stage names: the grid, the series by their numbers, and what
/// is `beside` them.
fn head(fold: &FoldSql<'_>, beside: Option<&str>) -> String {
    let beside = beside.map_or_else(String::new, |beside| format!(",\n  {beside}"));
    let arrays: (_, &[&str]) = match &fold.pair {
        None => ("toUInt32(labels)", &["grouped"]),
        Some(pair) if pair.adds => (
            "matched, side, grouped, copied, out",
            &["matched", "side", "grouped", "copied", "out"],
        ),
        Some(_) => ("matched, side, grouped", &["matched", "side", "grouped"]),
    };
    format!("{}{beside}", grid_and_series(&fold.leaves, arrays))
}

/// The start of a statement's head: the grid, and the arrays of its series
/// ([`numbers`]).
pub(super) fn grid_and_series<R: ReadSql>(
    reads: &LeavesSql<'_, R>,
    arrays: (&str, &[&str]),
) -> String {
    let Grid {
        start_ms,
        step_ms,
        points,
        ..
    } = reads.grid;
    format!(
        "WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n,
  {numbers}",
        numbers = numbers(reads, arrays),
    )
}

/// A statement that counts the native histograms of its window first: nothing
/// is read where there are any, and its facts tell how many.
fn counted(fold: &FoldSql<'_>, rows: &str, beside: Option<&str>, of: HistogramsOf) -> String {
    let own = fold.leaves.histograms_of(of);
    let parts = fold.hist_parts.unwrap_or(&own);
    let lit = TenantLit::of(fold.leaves.side.tenant);
    let hist_read = table_read(fold.leaves.hist_samples_table, None, &lit);
    let scope_read = table_read(fold.leaves.hist_samples_table, None, &lit);
    // A single part has brackets of its own.
    let (open, close) = match fold.leaves.counted().count() {
        1 => ("", ""),
        _ => ("(", ")"),
    };
    let own_count = std::fmt::from_fn(|formatter| {
        write!(
            formatter,
            "ifNull((SELECT count() FROM {} WHERE {} AND {open}{own}{close}), 0)",
            hist_read.from(),
            hist_read.org()
        )
    });
    // The node's own count: before its raw leaf is read, and apart where the
    // scope has another selector.
    let first = fold.leaves.raw_beside_a_level();
    let own_n = std::fmt::from_fn(|formatter| match (first, parts == own) {
        (true, _) => formatter.write_str("own_n"),
        (false, true) => formatter.write_str("hist_n"),
        (false, false) => write!(formatter, "{own_count}"),
    });
    let facts = std::fmt::from_fn(|formatter| {
        write!(formatter, "({} + {NODE_HISTOGRAMS}, {own_n})", Facts::FROM)?;
        match fold.hist_parts {
            Some(_) => write!(
                formatter,
                ", ({} + {SCOPE_HISTOGRAMS}, hist_n)",
                Facts::FROM
            ),
            None => Ok(()),
        }
    });
    let counted_first = std::fmt::from_fn(|formatter| match first {
        true => write!(formatter, "{own_count} AS own_n,\n  "),
        false => Ok(()),
    });
    sql_text(format_args!(
        "{head},
  {counted_first}{hist}
{rows}
UNION ALL
SELECT toUInt32(0) AS sn, CAST([{facts}], 'Array(Tuple(UInt32, Float64))') AS points
WHERE hist_n > 0{or_own}",
        head = head(fold, beside),
        hist = hist_n(scope_read, parts),
        or_own = if first { " OR own_n > 0" } else { "" },
    ))
}

/// The arrays of what the statement knows its series by, each in number order:
/// the IDs of each leaf's, and of all together the `columns` the later stages
/// read, by their `names`. A second leaf's numbers go on after the first's.
fn numbers<R: ReadSql>(reads: &LeavesSql<'_, R>, (columns, names): (&str, &[&str])) -> String {
    let mut told: Vec<String> = Vec::new();
    for (list, (array, ids)) in reads.lists().zip(LEAVES) {
        told.push(format!(
            "(SELECT arraySort(groupArray((rank, fp, {columns}))) FROM {}) AS {array}",
            list.as_str()
        ));
        told.push(format!("{array}.2 AS {ids}"));
    }
    let count = reads.lists().count();
    told.extend(names.iter().zip(3..).map(|(name, at)| {
        let parts = LEAVES[..count].iter();
        let parts: Vec<String> = parts.map(|(array, _)| format!("{array}.{at}")).collect();
        match count {
            1 => format!("{} AS {name}", parts[0]),
            _ => format!("arrayConcat({}) AS {name}", parts.join(", ")),
        }
    }));
    told.join(",\n  ")
}

/// The rows of a selector's read, its steps those of `grid`, `steps` applied to
/// a plain metric's values, its series numbered by the array `ids`.
pub(super) fn leaf(
    side: &SideSql<'_>,
    grid: Grid,
    steps: &ScalarSteps,
    histograms: &Histograms<'_>,
    ids: &str,
) -> String {
    let (number, ahead_ms) = (number(ids), grid.ahead_of(side.grid));
    let steps = match (side.value, &side.level) {
        (LeafValue::LastReading, _) => last::steps(steps, side, histograms, &number, ahead_ms),
        (LeafValue::Window(func), Some(level)) => level_steps(side, func, level, ahead_ms, &number),
        (LeafValue::Window(func), None) => {
            let unmet = histograms.unmet.expect("its histograms are counted");
            raw_leaf(side, func, &number, unmet)
        }
    };
    on_grid(steps, side, grid, histograms.count)
}

/// The rows of the leaves, each `read` from its place, itself, and the array
/// of what its numbers stand for.
pub(super) fn leaves<R: ReadSql>(
    reads: &LeavesSql<'_, R>,
    read: &dyn Fn(usize, &R, &str) -> String,
) -> String {
    if reads.lists().count() == 1 {
        return read(0, &reads.side, SERIES_IDS);
    }
    // A leaf's numbers go on after those before it, and its shards are apart
    // by the points those give.
    let (mut before, mut points) = (String::new(), 0);
    let mut texts = Vec::new();
    for (at, (side, (_, ids))) in reads.each().zip(LEAVES).enumerate() {
        let number = match before.is_empty() {
            true => "sn".to_string(),
            false => format!("if(sn = 0, 0, sn{before}) AS sn"),
        };
        let shard = match (reads.by_shard(), side.gives_shards()) {
            (false, _) => String::new(),
            (true, true) => format!(", toUInt32(shard + {points}) AS shard"),
            (true, false) => format!(", toUInt32({}) AS shard", points + 1),
        };
        texts.push(format!(
            "SELECT {number}, gi, v{shard} FROM (\n{}\n)",
            read(at, side, ids)
        ));
        before += &format!(" + length({ids})");
        points += side.points_told();
    }
    texts.join("\nUNION ALL\n")
}

/// The `steps` of the leaf `side`, written on its own grid, as rows of the
/// node's `grid`: `gi` counts the same steps on both, and a leaf pinned by `@`
/// in a node that is not answers at each of them, the histograms it tells of
/// moved past them once. With `count`, `hist_n` is that count inside. The one
/// place a leaf's own `grid_start` is written ([`grouped::level_start`]).
pub(super) fn on_grid(
    steps: String,
    side: &SideSql<'_>,
    grid: Grid,
    count: Option<&str>,
) -> String {
    let own = side.grid;
    let start = grouped::level_start(side);
    if own == grid && start.is_none() {
        return match count {
            Some(count) => format!("WITH {count} AS hist_n\n{steps}"),
            None => steps,
        };
    }
    let count = count.map_or_else(String::new, |count| format!(", {count} AS hist_n"));
    let Grid {
        start_ms,
        step_ms,
        points,
        ..
    } = own;
    let start = start.unwrap_or_else(|| start_ms.to_string());
    let steps = format!(
        "WITH {start} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n{count}\n{steps}"
    );
    if !own.is_pinned() || grid.is_pinned() {
        return steps;
    }
    let points = grid.points;
    let each = match tells_histograms(side) {
        true => format!(
            "if(sn = 0, [toUInt32(gi + {})], range({points}))",
            points - own.points
        ),
        false => format!("range({points})"),
    };
    format!("SELECT sn, toUInt32(arrayJoin({each})) AS gi, v FROM (\n{steps}\n)")
}

/// A raw leaf: each series' value at each step, none read unless `unmet`: a
/// native histogram has the node read again.
fn raw_leaf(
    side: &SideSql<'_>,
    func: PushedRangeFn,
    number: &str,
    unmet: impl std::fmt::Display,
) -> String {
    let range = side.range_ms.to_string();
    let window = range_window(side.grid, side.range_ms);
    let lit = TenantLit::of(side.tenant);
    let reads = table_read(side.samples_table, None, &lit);
    let gather = |of_series: &str| {
        sql_text(format_args!(
            "SELECT fingerprint, {of_series}
FROM {}
WHERE {} AND {} AND {}
  AND reinterpretAsUInt64(value) != {} AND {unmet}
GROUP BY fingerprint",
            reads.from(),
            reads.org(),
            sample::window_predicate(window.0, window.1),
            member(Col::Fp, Set::Table(side.table)),
            grouped::STALE_NAN_DECIMAL,
        ))
    };
    let steps = range_windows(func, gather, number, &range, side.scale);
    let RangeWindows { stage, columns, .. } = &steps;
    let keep = match &steps.keep {
        Some(keep) => format!("\nWHERE {keep}"),
        None => String::new(),
    };
    format!("SELECT sn, {columns}\nFROM (\n{stage}\n){keep}")
}

/// A value of the statement: its text, what it is there by where it is not at
/// every step it is read at, and the number its series has among the results'.
#[derive(Clone)]
struct Made {
    value: String,
    there: Option<String>,
    lead: String,
}

impl Made {
    fn always(value: String) -> Self {
        Made {
            value,
            there: None,
            lead: String::new(),
        }
    }

    fn size(&self) -> usize {
        self.value.len() + self.there.as_ref().map_or(0, String::len) + self.lead.len()
    }
}

/// Whether what `shape` applies to its inputs' values is held to
/// [`MOST_TEXT`], by [`made`]'s own text, before any series is known.
pub(in crate::metrics) fn result_fits(shape: &JoinShape) -> bool {
    let inputs = shape.inputs.iter().enumerate().map(|(at, _)| Made {
        value: VALUES[at].to_string(),
        there: shape
            .result
            .has_sets()
            .then(|| format!("bitTest(sides, {at})")),
        lead: format!("s{} + {}", at + 1, u32::MAX),
    });
    let applied = shape
        .inputs
        .iter()
        .map(|leaf| stepped_to(&leaf.steps, "v", MOST_TEXT).size());
    applied.sum::<usize>() <= MOST_TEXT
        && made_to(&shape.result, &inputs.collect::<Vec<_>>(), MOST_TEXT).size() <= MOST_TEXT
}

/// What `result` is of the values its `inputs` have. The tests are functions,
/// not `AND` and `OR`: see [`stepped`].
fn made(result: &Combined, inputs: &[Made]) -> Made {
    made_to(result, inputs, usize::MAX)
}

/// [`made`], given up once its text is past `most`, as [`stepped_to`].
fn made_to(result: &Combined, inputs: &[Made], most: usize) -> Made {
    let both = |first: Option<String>, second: Option<String>| match (first, second) {
        (Some(first), Some(second)) => Some(format!("bitAnd({first}, {second})")),
        (first, second) => first.or(second),
    };
    let [left, right] = result.sides.each_ref().map(|side| match side {
        Term::Input(at) => inputs[*at].clone(),
        Term::Result(inner) => {
            let mut inner_made = made_to(inner, inputs, most);
            if inner.steps.is_empty() && matches!(inner.by, Combine::Operator { .. }) {
                inner_made.value = format!("({})", inner_made.value);
            }
            inner_made
        }
    });
    if left.size() > most {
        return left;
    }
    if right.size() > most {
        return right;
    }
    let has = result.by.has();
    let combined = match result.by {
        Combine::Operator {
            written,
            bool_modifier,
            ..
        } => {
            let (kept, other) = (&left.value, &right.value);
            let (value, test) = binary_value(written, bool_modifier, kept, other, kept);
            Made {
                value,
                there: both(both(left.there, right.there), test),
                lead: left.lead,
            }
        }
        Combine::Set(_) if has.right_alone => {
            let first = left.there.expect("told where an input can be missing");
            let second = right.there.expect("told where an input can be missing");
            Made {
                value: format!("if({first}, {}, {})", left.value, right.value),
                lead: format!("if({first}, {}, {})", left.lead, right.lead),
                there: Some(format!("bitOr({first}, {second})")),
            }
        }
        Combine::Set(_) => Made {
            there: both(
                left.there,
                match has.both {
                    true => right.there,
                    false => right.there.map(|there| format!("not({there})")),
                },
            ),
            ..left
        },
    };
    if result.steps.is_empty() {
        return combined;
    }
    let Stepped { value, kept } = stepped_to(&result.steps, format!("({})", combined.value), most);
    Made {
        value: value.into_owned(),
        there: both(combined.there, kept),
        lead: combined.lead,
    }
}

/// What an input's values are, of a pair or of a comparison.
pub(super) struct Value {
    /// Whether a row is one of them.
    pub is_there: String,
    pub value: String,
    /// Whether a number leaves some out.
    filtered: bool,
}

/// The values of the input `at`, `steps` applied to them.
pub(super) fn of_input(steps: &ScalarSteps, at: usize) -> Value {
    let of_input = format!("bitTest(side[sn], {at})");
    let Stepped { value, kept } = stepped(steps, "v");
    let value = value.into_owned();
    match kept {
        None => Value {
            is_there: of_input,
            value,
            filtered: false,
        },
        Some(kept) => Value {
            is_there: format!("bitAnd({of_input}, {kept})"),
            value,
            filtered: true,
        },
    }
}

/// Each match's rows at each step made its results' rows: `matched[sn]` tells
/// the match, `side[sn]` the side. A result has the number of its "many"
/// series, the left one of a one-to-one match, whose place is the order its
/// group's values are added in.
///
/// Where a match is [`checked`](PairSql::checked), each also gives bits under
/// number 0 at each step: 1 for a "many" series, 2 for a second "one", and
/// both for what the evaluator gives an error for by itself: a second "many" of
/// a one-to-one match, or two results with the same labels. The fold joins the
/// bits of all matches, for the evaluator refuses a doubled "one" series
/// wherever the step has any "many" series.
///
/// The numbers of a side are applied to its values as they are met, for one
/// read can be both sides; those of the result where it is made. `facts` is
/// what number 0 passes on past the grid's steps.
fn paired(rows: &str, pair: &PairSql<'_>, facts: Option<&Facts>) -> String {
    let one_is_left = pair.one_is_left == Some(true);
    let side = |right: bool| {
        let at = usize::from(right);
        let Value {
            is_there, value, ..
        } = of_input(pair.inputs[at], at);
        (is_there, value)
    };
    let (many, many_value) = side(one_is_left);
    let (one, one_value) = side(!one_is_left);
    // Each result's value and what a comparison keeps it by, of the operands
    // as they are written; a comparison passes its left one on.
    let result = |many: &str| {
        let (left, right) = if one_is_left {
            ("ov", many)
        } else {
            (many, "ov")
        };
        let inputs = [left, right].map(|value| Made::always(value.to_string()));
        let Made { value, there, .. } = made(pair.result, &inputs);
        (value, there)
    };
    let or_told = |test: String| match facts {
        Some(_) => format!("{test} OR k = 0"),
        None => test,
    };
    let judged = |results: String, faults: String| {
        format!("arrayPushBack({results}, (toUInt32(0), toFloat64({faults})))")
    };

    let mut columns;
    // The matches that answer, the list of results of each, and a result's
    // number, value and test.
    let (mut having, mut each) = (None, None);
    let (number, value, kept);
    match (pair.one_is_left, pair.checked) {
        (None, false) => {
            let inputs: Vec<Value> = (0..pair.inputs.len())
                .map(|at| of_input(pair.inputs[at], at))
                .collect();
            let filtered = inputs.iter().any(|input| input.filtered);
            // Where some can be missing, each tells whether it is there.
            let told = pair.result.has_sets();
            let mut of_inputs = Vec::with_capacity(inputs.len());
            columns = Vec::new();
            for (at, input) in inputs.iter().enumerate() {
                let (test, value) = (&input.is_there, &input.value);
                columns.push(format!("anyIf({value}, {test}) AS {}", VALUES[at]));
                let there = match (told, filtered) {
                    (false, _) => None,
                    (true, false) => Some(format!("bitTest(sides, {at})")),
                    (true, true) => {
                        columns.push(format!("countIf({test}) > 0 AS h{}", at + 1));
                        Some(format!("h{}", at + 1))
                    }
                };
                let lead = match pair.leads_apart {
                    Some(apart) if pair.result.leads() >> at & 1 == 1 => {
                        columns.push(format!("anyIf(sn, {test}) AS s{}", at + 1));
                        format!("s{} + {}", at + 1, at as u64 * apart)
                    }
                    _ => String::new(),
                };
                of_inputs.push(Made {
                    value: VALUES[at].to_string(),
                    there,
                    lead,
                });
            }
            if !filtered {
                columns.push("groupBitOr(side[sn]) AS sides".to_string());
            }
            if !told {
                having = Some(or_told(if filtered {
                    let there = inputs
                        .iter()
                        .map(|input| format!("countIf({}) > 0", input.is_there));
                    there.collect::<Vec<_>>().join(" AND ")
                } else {
                    format!("sides = {}", (1u32 << inputs.len()) - 1)
                }));
            }
            let Made {
                value: made_value,
                there,
                lead,
            } = made(pair.result, &of_inputs);
            let zero = |rest: String, value: &str| match facts {
                Some(_) => format!("if(k = 0, {value}, {rest})"),
                None => rest,
            };
            number = match pair.leads_apart {
                Some(_) => format!("toUInt32({})", zero(lead, "0")),
                None => "k".to_string(),
            };
            value = zero(made_value, "least");
            kept = there.map(|there| match facts {
                Some(_) => format!("k = 0 OR {there}"),
                None => there,
            });
        }
        (None, true) => {
            columns = vec![
                format!("anyIf(sn, {many}) AS ms"),
                format!("anyIf({many_value}, {many}) AS mv"),
                format!("anyIf({one_value}, {one}) AS ov"),
                format!("countIf({many}) AS mc"),
                format!("countIf({one}) AS oc"),
            ];
            let (of_pair, test) = result("mv");
            let test = test.map_or_else(String::new, |test| format!(" AND {test}"));
            each = Some(judged(
                format!("if(mc = 1 AND oc = 1{test}, [(ms, {of_pair})], [])"),
                "bitOr((mc > 0) * 1, bitOr((oc > 1) * 2, (mc > 1 AND oc > 0) * 3))".to_string(),
            ));
            (number, value, kept) = ("p.1".to_string(), "p.2".to_string(), None);
        }
        (Some(_), checked) => {
            columns = vec![
                format!("groupArrayIf((sn, {many_value}), {many}) AS ms"),
                format!("anyIf({one_value}, {one}) AS ov"),
                format!("countIf({one}) AS oc"),
            ];
            if pair.adds {
                columns.push(format!("anyIf(sn, {one}) AS os"));
            }
            if checked {
                let alike = "length(arrayDistinct(arrayMap(x -> out[x.1], ms))) < length(ms)";
                let same_labels = match pair.adds {
                    true => format!("(oc > 0 AND {alike}) * 3"),
                    false => "0".to_string(),
                };
                each = Some(judged(
                    "if(oc = 1, ms, [])".to_string(),
                    format!("bitOr(bitOr(notEmpty(ms) * 1, (oc > 1) * 2), {same_labels})"),
                ));
            } else {
                having = Some(or_told("notEmpty(ms) AND oc > 0".to_string()));
                // The brackets keep its name from being read as a table's.
                each = Some("(ms)".to_string());
            }
            let (of_pair, test) = result("p.2");
            number = "p.1".to_string();
            // Number 0 passes on what it holds.
            (value, kept) = if checked || facts.is_some() {
                (
                    format!("if(p.1 = 0, p.2, {of_pair})"),
                    test.map(|test| format!("p.1 = 0 OR {test}")),
                )
            } else {
                (of_pair, test)
            };
        }
    }
    if let Some(Facts { value, .. }) = facts {
        columns.push(format!("{value} AS least"));
        each = each.map(|each| format!("if(k = 0, [(toUInt32(0), least)], {each})"));
    }
    let line = |word: &str, test: Option<String>| {
        test.map_or_else(String::new, |test| format!("\n{word} {test}"))
    };
    format!(
        "SELECT {number} AS sn, gi, {value} AS v{os}
FROM (
SELECT matched[sn] AS k, gi, {columns}
FROM (
{rows}
)
GROUP BY k, gi{having}
){each}{kept}",
        each = each.map_or_else(String::new, |each| format!("\nARRAY JOIN {each} AS p")),
        os = if pair.adds { ", os" } else { "" },
        columns = columns.join(", "),
        having = line("HAVING", having),
        kept = line("WHERE", kept),
    )
}

/// The fold, and what is sent: a group's row holds its points in step order,
/// each `op` over the group's values in number order. With `facts`, number
/// 0's least value is passed on; where a pair is checked, number 0 holds 1 at
/// each step at which a match is wrong, and no other step of the grid.
fn folded(rows: &str, fold: &FoldSql<'_>, op: RangeAggOp, facts: Option<Facts>) -> String {
    let pair = fold.pair.as_ref();
    let checked = fold.checked();
    let (value, kept) = grouped_value(fold.steps, facts.is_some());
    let agg = match (
        told_by_zero(checked, facts.is_some(), "arrayMin(vs)"),
        &facts,
    ) {
        (Some(told), Some(facts)) if !checked => agg_with_fact(op, pick("agg0", &told, facts.at)),
        (Some(told), _) => agg_with_fact(op, format_args!("if(g = 0, {told}, agg0)")),
        (None, _) => range_agg_expression(op),
    };
    let left_out = quiet_left_out(checked, "g", "agg");
    let values = format!("{} AS vs", values_in_order(&value, "sn"));
    let groups = by_step(&group_of(pair), "gi", &values, rows, &kept);
    sent(Points::Each, &agg, &groups, &left_out)
}

/// Over the bits its matches give under number 0: whether a step is one the
/// evaluator gives an error for.
const WRONG: &str = "toFloat64(arrayReduce('groupBitOr', arrayMap(x -> toUInt8(x), vs)) = 3)";

/// What number 0 tells of a step, for a fold and for a pick: where a pair is
/// `checked`, whether a match is wrong at a step of the grid; past the grid,
/// or where nothing is checked, the `least` value of the facts it holds.
fn told_by_zero(checked: bool, facts: bool, least: &str) -> Option<String> {
    match (checked, facts) {
        (true, true) => Some(format!("if({}, {WRONG}, {least})", Facts::ON_A_STEP)),
        (true, false) => Some(WRONG.to_string()),
        (false, true) => Some(least.to_string()),
        (false, false) => None,
    }
}

/// The line that leaves out the steps at which number 0 tells nothing: where
/// a pair is `checked`, those of the grid with no wrong match.
fn quiet_left_out(checked: bool, number: &str, told: &str) -> String {
    match checked {
        true => format!("\nWHERE {number} > 0 OR {} OR {told} > 0", Facts::PAST),
        false => String::new(),
    }
}

/// The number of the group a row is in.
fn group_of(pair: Option<&PairSql<'_>>) -> String {
    match pair {
        Some(pair) if pair.adds => "if(sn = 0, 0, toUInt32(grouped[sn] + copied[os]))".to_string(),
        Some(PairSql {
            leads_apart: Some(apart),
            ..
        }) => format!("grouped[sn % {apart}]"),
        _ => "grouped[sn]".to_string(),
    }
}

/// Issue #989 step P6b: the members kept, and what is sent: a kept result's
/// row holds its points in step order. A result is told by the number of its
/// "many" series and, where a copied label can change, of its "one" series
/// too ([`PairTable::told`](super::super::pair_table::PairTable::told)).
/// Number 0 is told as in a fold.
fn picked(rows: &str, fold: &FoldSql<'_>, pick: Pick, facts: Option<Facts>) -> String {
    let pair = fold.pair.as_ref();
    let checked = fold.checked();
    let (value, kept) = match fold.leaves.side.value.applies_numbers() {
        true => ("v".into(), String::new()),
        false => grouped_value(fold.steps, facts.is_some()),
    };
    let number = match pair.and_then(|pair| pair.apart) {
        Some(apart) => format!("toUInt32(if(sn = 0, 0, sn * {apart} + os))"),
        None => "toUInt32(sn)".to_string(),
    };
    // A pair has made one row of them.
    let least = match (&facts, pair) {
        (Some(facts), None) => format!(", {} AS least", facts.value),
        (Some(_), Some(_)) => ", min(v) AS least".to_string(),
        (None, _) => String::new(),
    };
    let kept_or_told = match told_by_zero(checked, facts.is_some(), "least") {
        Some(told) => format!("if(g = 0, [(toUInt32(0), {told})], kept)"),
        None => "kept".to_string(),
    };
    let left_out = quiet_left_out(checked, "p.1", "p.2");
    let gathered = format!("groupArray({number}) AS ns, groupArray({value}) AS vs{least}");
    let groups = by_step(&group_of(pair), "gi", &gathered, rows, &kept);
    let members = pick_expression(pick);
    let worked = format!("gi,\n{members},\n  arrayJoin({kept_or_told}) AS p");
    reply("p.1", &in_step_order("p.2"), &worked, &groups, &left_out)
}

/// The values of a group at a step, gathered: `group` tells a row's group,
/// and `step` gives its step as `gi`.
pub(super) fn by_step(group: &str, step: &str, gathered: &str, rows: &str, kept: &str) -> String {
    format!(
        "  SELECT {group} AS g, {step}, {gathered}
  FROM (
{rows}
  ){kept}
  GROUP BY g, gi"
    )
}

/// How a group's points are sent.
#[derive(Clone, Copy)]
pub(super) enum Points {
    /// One a step.
    Each,
    /// One a `piece` of its rows, `(first step, the step after the last,
    /// members)`, and one more, marked [`HOLDS`], for a piece longer than a
    /// step.
    Stretches,
}

/// What is sent: a row a group, `agg` over what `groups` gathered, its points
/// in step order, but those `left_out` leaves out.
pub(super) fn sent(points: Points, agg: &str, groups: &str, left_out: &str) -> String {
    let (sorted, step) = match points {
        Points::Each => (in_step_order("agg"), "gi"),
        Points::Stretches => (
            format!(
                "arrayFlatten(arrayMap(p -> if(p.2 = p.1 + 1, [(p.1, p.3)], [(p.1, p.3), (toUInt32(p.2 - 1 + {HOLDS}), p.3)]), arraySort(groupArray((gi, till, agg)))))"
            ),
            "piece.1 AS gi, piece.2 AS till, piece.3 AS vs",
        ),
    };
    reply(
        "g",
        &sorted,
        &format!("g, {step},\n{agg}"),
        groups,
        left_out,
    )
}

/// The points of a row, one a step, in step order.
fn in_step_order(value: &str) -> String {
    format!("arraySort(groupArray((gi, {value})))")
}

/// The one writer of what is sent, of a fold and of a pick: a row a `number`
/// with its `points`, over what is `worked` out of the `groups`, but those
/// `left_out` leaves out.
fn reply(number: &str, points: &str, worked: &str, groups: &str, left_out: &str) -> String {
    format!(
        "SELECT {number} AS sn, {points} AS points
FROM (
SELECT {worked}
FROM (
{groups}
)
){left_out}
GROUP BY {number}"
    )
}
