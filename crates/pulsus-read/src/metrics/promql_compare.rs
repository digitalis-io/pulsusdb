//! Issue #873: `compare(<input>, <selection>)` over metrics: its two
//! arguments, the table of their series, and the words it is refused with.
//! What the database makes of them is `render/promql_compare.rs`.

use std::borrow::Cow;
use std::collections::BTreeMap;

use pulsus_promql::{Labels, PlanExpr, PromqlError, QueryPlan};

use super::compile::{operator_of, spelled};
use super::grouped::{Grid, Leaf, LeafValue, MOST_INPUTS, MadeInto, OnHistogram, ScalarSteps};
use super::pair_table::NumberedSide;
use super::series_table::{GroupKey, NodeSeries};
use super::shape::FoldShape;
use super::stage::{Cause, Refused, Stage, combines};
use crate::compare::{META_TYPE, SIDES};

/// How many arguments a comparison has.
pub const ARGUMENTS: usize = 2;

/// One argument.
#[derive(Debug, Clone, PartialEq)]
pub enum Argument {
    /// What it reads of a selector, and where in the query a note about it
    /// points.
    Leaf(Leaf, usize),
    /// The results of an aggregation, and the numbers applied to each.
    Results(Stage, ScalarSteps),
}

impl Argument {
    /// The selectors it reads, in written order.
    pub fn inputs(&self) -> &[Leaf] {
        match self {
            Argument::Leaf(leaf, _) => std::slice::from_ref(leaf),
            Argument::Results(stage, _) => stage.inputs(),
        }
    }

    /// The aggregation whose results it is, if it is one.
    pub fn results(&self) -> Option<&Stage> {
        match self {
            Argument::Leaf(..) => None,
            Argument::Results(stage, _) => Some(stage),
        }
    }

    /// The numbers applied to a value it is compared by.
    pub fn steps(&self) -> &ScalarSteps {
        match self {
            Argument::Leaf(leaf, _) => &leaf.steps,
            Argument::Results(_, steps) => steps,
        }
    }

    pub fn grid(&self) -> Grid {
        match self {
            Argument::Leaf(leaf, _) => leaf.grid,
            Argument::Results(stage, _) => FoldShape::of(stage).grid(),
        }
    }

    /// What a native histogram among its values does.
    pub fn on_histogram(&self) -> OnHistogram {
        match self {
            Argument::Leaf(leaf, noted_at) => {
                OnHistogram::of(leaf.value, MadeInto::Comparison, &leaf.steps, *noted_at)
            }
            // Nothing else can read it in.
            Argument::Results(stage, _) => match FoldShape::of(stage).on_histogram() {
                OnHistogram::ReadIn => OnHistogram::Refused,
                other => other,
            },
        }
    }

    /// What is refused where it meets a native histogram it has no answer
    /// for.
    pub fn of_histograms(&self) -> String {
        let function = |value: LeafValue| {
            value.windowed().map(|func| {
                let name = func.name();
                // Without the number it is given.
                let (name, _) = name.split_once('(').unwrap_or((&name, ""));
                format!("{name}() of ")
            })
        };
        let over = match self {
            Argument::Leaf(leaf, _) => function(leaf.value)
                .unwrap_or_else(|| "a metric with a number applied, of ".to_string()),
            Argument::Results(stage, _) => {
                let inside = match stage {
                    Stage::Fold(shape) => function(shape.leaf.value),
                    Stage::Join(join) => Some(format!("\"{}\" of ", join.result.by.written())),
                    Stage::Compare(_) => None,
                };
                format!("{}() of {}", stage.name(), inside.unwrap_or_default())
            }
        };
        not_over(&format!("{over}native histograms"))
    }

    /// What it reads, as an explain entry says it: an aggregation in brackets,
    /// after the numbers applied to it.
    fn told(&self) -> String {
        match self {
            Argument::Leaf(leaf, _) => leaf.told(),
            Argument::Results(stage, steps) => {
                format!("{}({})", steps.told(), FoldShape::of(stage).stages())
            }
        }
    }
}

/// What [`Stage::of`](super::stage::Stage::of) establishes for a comparison:
/// the input, then the selection.
#[derive(Debug, Clone, PartialEq)]
pub struct CompareShape {
    pub arguments: [Argument; ARGUMENTS],
    /// Where in the query it stands, which a note about its values points at.
    pub self_pos: usize,
}

impl CompareShape {
    /// The steps it is answered at: the first argument's that moves with
    /// them, as a pair's are.
    pub fn grid(&self) -> Grid {
        let [first, second] = self.arguments.each_ref().map(Argument::grid);
        if first.is_pinned() { second } else { first }
    }

    /// Whether the two give the same values but for the numbers applied, so
    /// that one read is both: `alike` tells whether two selectors, by their
    /// places among the inputs, are read alike and have the same series.
    pub fn one_read(&self, alike: impl Fn(usize, usize) -> bool) -> bool {
        let [first, second] = &self.arguments;
        let Some(results) = first.results().zip(second.results()) else {
            return first.results().or(second.results()).is_none() && alike(0, 1);
        };
        let inputs = first.inputs().len();
        results.0.works_as(results.1) && (0..inputs).all(|at| alike(at, inputs + at))
    }

    /// What is refused of the series of `table`: groups it can not list, or a
    /// match it can not make. That match can leave an argument no series here
    /// and some in the query by itself, so an empty table is asked too.
    pub fn refused_over(&self, table: &CompareTable) -> Option<PromqlError> {
        let refused = |(argument, series): (&Argument, &Option<NodeSeries>)| {
            let NodeSeries::Pair(pair) = series.as_ref()? else {
                return None;
            };
            let why = if pair.metadata() {
                "of this match of series with the label __type__ or __unit__"
            } else if pair.adds() {
                "with a copied label that changes within the range"
            } else {
                return None;
            };
            let aggregation = argument.results()?.name();
            let construct = not_over(&format!("{aggregation}() {why}"));
            Some(PromqlError::Unsupported { construct })
        };
        let mut arguments = self.arguments.iter().zip(&table.results);
        arguments.find_map(refused)
    }

    /// The stages of its statement, as its explain entry begins with them.
    pub fn stages(&self) -> String {
        let [first, second] = self.arguments.each_ref().map(Argument::told);
        format!("compare; {first}; {second}")
    }
}

/// What a comparison's rows are read by, but for its series.
#[derive(Debug, Clone)]
pub struct Compared {
    /// Where a note about values no share can be taken of points.
    pub shares_at: usize,
    /// The outermost operator of each argument that matches two vectors.
    pub operators: [Option<&'static str>; ARGUMENTS],
    /// The first step asked for, and the step.
    pub asked_ms: (i64, i64),
}

impl Compared {
    pub fn of(compare: &CompareShape, asked_ms: (i64, i64)) -> Self {
        let operator = |argument: &Argument| match argument.results()? {
            Stage::Join(join) => Some(join.result.by.written()),
            Stage::Fold(_) | Stage::Compare(_) => None,
        };
        Compared {
            shares_at: compare.self_pos,
            operators: compare.arguments.each_ref().map(operator),
            asked_ms,
        }
    }

    /// The error of the match of argument `argument`, wrong in the `width_ms`
    /// up to `at_ms`, a step that was read: told at the first step asked for
    /// that is there.
    pub fn wrong_match(&self, argument: usize, at_ms: i64, width_ms: i64) -> PromqlError {
        let (first_ms, step_ms) = self.asked_ms;
        let from_ms = at_ms.saturating_sub(width_ms).saturating_add(1);
        let after_ms = first_ms.saturating_sub(from_ms).rem_euclid(step_ms.max(1));
        let asked_ms = from_ms.saturating_add(after_ms).max(first_ms);
        let at = chrono::DateTime::from_timestamp_millis(asked_ms).unwrap_or_default();
        PromqlError::BadMatching {
            detail: format!(
                "compare(): the {} argument has more than one series for the same match group of \
                 \"{}\" at {}; ask it alone to see which",
                ["first", "second"][argument],
                self.operators[argument].unwrap_or_default(),
                at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            ),
        }
    }
}

/// What a comparison that is not answered says, `over` what.
fn not_over(over: &str) -> String {
    format!("compare() over {over}")
}

/// A statement too long to be sent, in the same words.
const TOO_LONG: &str = "compare() with a statement this long";

/// A comparison refused, `construct` being what of it is not answered.
fn unsupported(construct: String) -> PromqlError {
    PromqlError::Unsupported { construct }
}

/// The refusal of a comparison whose statement is too long to be sent.
pub fn too_long() -> PromqlError {
    unsupported(TOO_LONG.to_string())
}

/// What the comparison of `plan` that `refused` is about is refused with;
/// `None` for an aggregate, which is read in. The one place that words it.
pub fn refusal(plan: &QueryPlan, refused: &Refused) -> Option<PromqlError> {
    let (place, cause) = refused.declined?;
    declined(&place.in_query(plan), cause).map(unsupported)
}

/// What is said where the last expression of `path` is declined for `cause`:
/// it, and what of the comparison's argument stands around it, from the outside
/// in, but for the numbers and the functions of one value.
fn declined(path: &[&PlanExpr], cause: Cause) -> Option<String> {
    let (&node, outer) = path.split_last()?;
    let argument = outer.rsplit(|expr| matches!(expr, PlanExpr::Compare { .. }));
    let around = argument.take(1).flatten().copied();
    let around = around.filter(|expr| groups(expr));
    let name = || spelled(node);
    let operator = || format!("\"{}\"", operator_of(node).unwrap_or_default());
    // What a selector is, by itself or under its range function.
    let selector = |what: &str| match node {
        PlanExpr::Selector(_) => what.to_string(),
        _ => format!("{} of {what}", name()),
    };
    let over = match cause {
        Cause::GridOverflow => return Some(not_over("times this far apart")),
        Cause::StatementTooLarge => return Some(TOO_LONG.to_string()),
        Cause::InSubquery => return Some("compare() inside a subquery".to_string()),
        Cause::Aggregation
        | Cause::RangeFunction
        | Cause::Function
        | Cause::Selector
        | Cause::Operator => name(),
        Cause::AggregationNumber | Cause::RangeFunctionNumber => {
            format!("{} with this number", name())
        }
        Cause::FunctionNumbers => format!("{} with these numbers", name()),
        Cause::RangeFunctionFixed => format!("{} at a fixed time", name()),
        Cause::OfSubquery => selector("a subquery"),
        Cause::Smoothed => selector("a smoothed range"),
        Cause::Anchored => selector("an anchored range"),
        Cause::SecondName => selector("a metric name with a second matcher on the name"),
        Cause::NoName => selector("a selector without a metric name"),
        Cause::NameGrouping => format!("{} by the metric's name", name()),
        Cause::TooManyVectors => format!("more than {MOST_INPUTS} vectors"),
        Cause::MembersOfSeveral => operator(),
        Cause::Fill => format!("{} with fill", operator()),
        Cause::ChosenLabels => format!(
            "{} of more than two vectors, matched by chosen labels",
            operator()
        ),
        Cause::Parameter => "a number that a function gives".to_string(),
    };
    let around = around.map(|outer| match operator_of(outer) {
        Some(operator) => format!("\"{operator}\" of "),
        None => format!("{} of ", spelled(outer)),
    });
    Some(not_over(&(around.collect::<String>() + &over)))
}

/// Whether `expr` makes series of several: an aggregation, or an operator
/// between two vectors.
fn groups(expr: &PlanExpr) -> bool {
    matches!(expr, PlanExpr::Aggregate { .. }) || combines(expr)
}

/// One series of a comparison's read, its number its place in it.
#[derive(Debug, PartialEq)]
struct Row {
    id: u128,
    /// The series with the same labels, in either argument, by a number.
    matched: u32,
    /// The arguments it is of, a bit each from the first.
    side: u8,
    /// The pairs its value counts for, in order, after the totals; none of a
    /// series of the second argument alone.
    pairs: Box<[u64]>,
}

/// What one argument's values are of, each by its number in the argument's
/// read.
pub enum ArgumentSeries {
    /// A selector's series, by their IDs.
    Selector(NumberedSide),
    /// An aggregation's results, by the numbers its statement gives them.
    Results(NodeSeries),
}

/// One of them: its number, the hash of the labels it is matched by, all but
/// the metric's name, and its labels.
type Numbered<'s> = (u128, u128, Cow<'s, GroupKey>);

impl ArgumentSeries {
    /// Each, in the order of the numbers.
    fn compared(&self) -> Vec<Numbered<'_>> {
        match self {
            ArgumentSeries::Selector(side) => {
                let id = pulsus_recent::wire::raw;
                let series = side.series();
                series
                    .map(|(own, matched, labels)| (id(own), matched, Cow::Borrowed(labels)))
                    .collect()
            }
            ArgumentSeries::Results(series) => {
                let results = series.results().into_iter();
                results
                    .map(|(number, labels)| (number.into(), labels.matched(), labels))
                    .collect()
            }
        }
    }

    /// Whether it gives nothing at all. A match that can be wrong has series,
    /// though it may have no result.
    fn is_empty(&self) -> bool {
        match self {
            ArgumentSeries::Selector(side) => side.is_empty(),
            ArgumentSeries::Results(series) => series.is_empty(),
        }
    }

    fn into_results(self) -> Option<NodeSeries> {
        match self {
            ArgumentSeries::Selector(_) => None,
            ArgumentSeries::Results(series) => Some(series),
        }
    }
}

/// The series of a comparison, and the pairs of a label and a value its answer
/// is about: those of the first argument's series, without the ones they all
/// have. Two metrics' series match by every label, the name apart.
#[derive(Debug)]
pub struct CompareTable {
    leaves: Vec<Vec<Row>>,
    /// The label of each pair, by its number less one among `labels`, and its
    /// value: in order of the label, then the value.
    pairs: Vec<(u32, Box<str>)>,
    labels: Vec<Box<str>>,
    /// What each leaf that is an aggregation reads.
    results: [Option<NodeSeries>; ARGUMENTS],
    /// Whether an argument has no series, so that nothing is asked.
    pub is_empty: bool,
}

/// How a pair is told in the statement: its label's number above its own, so
/// that the numbers order as the pairs do.
const LABEL_BITS: u32 = 32;
/// What stands for a pair in the totals, which every series counts in.
const TOTALS: u64 = 0;

impl CompareTable {
    /// Of the two arguments' series; `one_read` where one read gives both.
    pub fn of(sides: [ArgumentSeries; ARGUMENTS], one_read: bool) -> Self {
        let is_empty = sides.iter().any(ArgumentSeries::is_empty);
        let (leaves, pairs, labels) = Self::numbered(&sides, one_read);
        let mut results = sides.map(ArgumentSeries::into_results);
        if one_read {
            results[1] = None;
        }
        CompareTable {
            leaves,
            pairs,
            labels,
            results,
            is_empty,
        }
    }

    /// The rows of each leaf, the pairs, and their labels.
    #[allow(clippy::type_complexity)]
    fn numbered(
        sides: &[ArgumentSeries; ARGUMENTS],
        one_read: bool,
    ) -> (Vec<Vec<Row>>, Vec<(u32, Box<str>)>, Vec<Box<str>>) {
        let [first, second] = sides.each_ref().map(ArgumentSeries::compared);
        let mut met: BTreeMap<(&str, &str), usize> = BTreeMap::new();
        for (.., labels) in &first {
            if pulsus_clickhouse::request_memory::stopped() {
                break;
            }
            for pair in labels.label_pairs() {
                *met.entry(pair).or_default() += 1;
            }
        }
        met.retain(|_, series| *series < first.len());
        let (mut labels, mut pairs): (Vec<Box<str>>, Vec<_>) = (Vec::new(), Vec::new());
        // From here on a pair's number, no longer how many series have it.
        let mut numbers: BTreeMap<(&str, &str), u64> = BTreeMap::new();
        for (label, value) in met.into_keys() {
            if pulsus_clickhouse::request_memory::stopped() {
                break;
            }
            if labels.last().is_none_or(|last| **last != *label) {
                labels.push(label.into());
            }
            let of_label = labels.len() as u32;
            pairs.push((of_label - 1, value.into()));
            let number = u64::from(of_label) << LABEL_BITS | pairs.len() as u64;
            numbers.insert((label, value), number);
        }

        let mut matches = std::collections::HashMap::new();
        let mut row = |(id, matched, labels): &Numbered<'_>, side: u8| {
            let next = matches.len() as u32 + 1;
            let of_labels = || labels.label_pairs().filter_map(|pair| numbers.get(&pair));
            Row {
                id: *id,
                matched: *matches.entry(*matched).or_insert(next),
                side,
                pairs: match side & 1 {
                    1 => std::iter::once(TOTALS)
                        .chain(of_labels().copied())
                        .collect(),
                    _ => Box::default(),
                },
            }
        };
        let mut firsts: Vec<Row> = Vec::with_capacity(first.len());
        for series in &first {
            if pulsus_clickhouse::request_memory::stopped() {
                break;
            }
            firsts.push(row(series, 1));
        }
        let seconds = second.iter();
        let leaves = if one_read {
            // Both are in the order of their IDs.
            let mut more = Vec::new();
            let mut at = 0;
            for series in seconds {
                let id = series.0;
                while firsts.get(at).is_some_and(|row| row.id < id) {
                    at += 1;
                }
                match firsts.get_mut(at).filter(|row| row.id == id) {
                    Some(both) => both.side |= 2,
                    None => more.push(row(series, 2)),
                }
            }
            firsts.extend(more);
            vec![firsts]
        } else {
            vec![firsts, seconds.map(|series| row(series, 2)).collect()]
        };
        (leaves, pairs, labels)
    }

    /// What leaf `leaf` reads, where it is an aggregation.
    pub fn results(&self, leaf: usize) -> Option<&NodeSeries> {
        self.results[leaf].as_ref()
    }

    /// How many reads the statement makes.
    pub fn leaves(&self) -> usize {
        self.leaves.len()
    }

    /// How many series leaf `leaf` reads; none where an argument has none.
    pub fn rows(&self, leaf: usize) -> usize {
        if self.is_empty {
            0
        } else {
            self.leaves[leaf].len()
        }
    }

    /// The labels of the series numbered `number`: two for each pair, its share
    /// of the selection, then its share of the others.
    pub fn told(&self, number: u32) -> Labels {
        let at = number as usize - 1;
        let (label, value) = &self.pairs[at / SIDES.len()];
        Labels::new([
            (META_TYPE.to_string(), SIDES[at % SIDES.len()].to_string()),
            (self.labels[*label as usize].to_string(), value.to_string()),
        ])
    }

    /// The external table leaf `leaf` is read from.
    pub fn external(&self, leaf: usize, name: &str) -> clickhouse::query::ExternalTable {
        let rows = &self.leaves[leaf];
        // A length of 127 pairs or fewer takes one byte.
        let sizes = rows.iter().map(|row| 30 + row.pairs.len() * 8);
        let mut data: Vec<u8> = Vec::with_capacity(sizes.sum());
        for (row, rank) in rows.iter().zip(1u64..) {
            data.extend_from_slice(&row.id.to_le_bytes());
            data.extend_from_slice(&rank.to_le_bytes());
            data.extend_from_slice(&row.matched.to_le_bytes());
            data.push(row.side);
            pulsus_clickhouse::id_table::put_length(&mut data, row.pairs.len());
            for pair in &row.pairs {
                data.extend_from_slice(&pair.to_le_bytes());
            }
        }
        clickhouse::query::ExternalTable {
            name: name.to_string(),
            structure: "fp UInt128, rank UInt64, matched UInt32, side UInt8, pairs Array(UInt64)",
            format: "RowBinary",
            data: data.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExplainOnly;
    use crate::metrics::exec::TABLE_FORM_LEN;
    use crate::metrics::exec::statement_tests::{TABLE_QUERY_MAX, explain_only_back};

    const MINUTE: i64 = 60_000;
    const DAY: i64 = 24 * 60 * MINUTE;
    const A_LEVEL: &str = "FROM metric_samples_";
    const LEVEL: &str = "FROM metric_samples_720s";

    /// What `query` would send over the `back_ms` before the fixture's end, a
    /// step every 12 minutes, or at that end.
    async fn sent(query: &str, back_ms: i64) -> ExplainOnly {
        let step_ms = if back_ms == 0 { 0 } else { 12 * MINUTE };
        explain_only_back(query, back_ms, step_ms, None)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err}"))
    }

    fn texts(sent: &ExplainOnly) -> Vec<&str> {
        let statements = sent.statements.iter();
        statements.map(|statement| statement.sql.as_str()).collect()
    }

    /// The whole statement of one read and of two, raw and at a level, at one
    /// step and at many, is the recorded one.
    #[tokio::test]
    async fn a_comparison_renders_its_golden() {
        let mut got = String::new();
        for (query, back_ms) in [
            (
                r#"compare(irate(m_total[5m]), irate(m_total{i="a"}[5m]))"#,
                0,
            ),
            (
                r#"compare(rate(m_total[12m]), rate(m_total[12m]) > 5)"#,
                2 * DAY,
            ),
            ("compare(m_total >= bool 0, irate(n_total[5m]) > 5)", 0),
            ("compare(m_total, rate(n_total[12m]) > 5)", 2 * DAY),
            // Aggregations: two alike, two that are not, one of which has other
            // times, and one beside a selector.
            (
                "compare(sum by (i) (rate(m_total[12m])), sum by (i) (rate(m_total[12m])) > 5)",
                2 * DAY,
            ),
            (
                "compare(sum by (i) (m_total / n_total), max by (i) (m_total @ 1764990000) * 2)",
                2 * DAY,
            ),
            (
                "compare(topk(3, irate(m_total[5m])), sum by (i) (n_total offset 1h))",
                0,
            ),
            (
                "compare(m_total, count by (i) (n_total offset 12m))",
                2 * DAY,
            ),
        ] {
            let sent = sent(query, back_ms).await;
            let [text] = texts(&sent)[..] else {
                panic!("{query}: {:?}", texts(&sent));
            };
            got.push_str(&format!("-- golden[{query} back {back_ms}]\n{text}\n"));
        }
        if let Ok(path) = std::env::var("PROMQL_COMPARE_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        let want = include_str!("../../tests/golden/promql_compiler/promql_compare.txt");
        assert_eq!(got, want);
    }

    /// At a level the native histograms counted are those after the start of
    /// the first window read and up to the last step: neither the start of the
    /// request's own first window nor the request's end.
    #[tokio::test]
    async fn a_comparison_counts_the_histograms_of_the_windows_read() {
        const END: i64 = 1_764_999_360_000;
        for (range, back, step, first_end, last_step) in [
            // Steps 5 minutes before a bucket's end: the first reads the 12
            // minutes before that end.
            (1, 2_885, 12, 2_880, 5),
            // The last step is 24 minutes before the request's end.
            (24, 2_904, 36, 2_904, 24),
        ] {
            let lo = END - (first_end + range.max(12)) * MINUTE;
            let hi = END - last_step * MINUTE;
            let want = format!("unix_milli > {lo} AND unix_milli <= {hi}");
            for query in [
                format!("compare(rate(m_total[{range}m]), rate(m_total[{range}m]) > 5)"),
                format!(
                    "compare(sum by (i) (rate(m_total[{range}m])), \
                     sum by (i) (rate(n_total[{range}m])))"
                ),
            ] {
                let sent = explain_only_back(&query, back * MINUTE, step * MINUTE, None)
                    .await
                    .unwrap_or_else(|err| panic!("{query}: {err}"));
                let [text] = texts(&sent)[..] else {
                    panic!("{query}: {:?}", texts(&sent));
                };
                let counted: Vec<&str> = text
                    .split("fingerprint IN (")
                    .filter(|part| part.contains(") AND unix_milli > "))
                    .collect();
                assert!(!counted.is_empty(), "{query}: {text}");
                for part in counted {
                    assert!(part.contains(&want), "{query}: want {want} in {part}");
                }
            }
        }
    }

    /// A comparison reads each argument at a level or each of them raw, over
    /// the range that was asked for; what stands beside it keeps its level.
    #[tokio::test]
    async fn a_comparison_is_read_at_one_place() {
        // 13 and a half minutes are read as more at a level, and only there.
        let alone = sent("sum(rate(m_total[13m30s]))", 2 * DAY).await;
        assert!(texts(&alone)[0].contains(A_LEVEL), "{:?}", texts(&alone));
        for query in [
            "compare(rate(m_total[13m30s]), irate(n_total[5m]))",
            "compare(irate(n_total[5m]), rate(m_total[13m30s]))",
        ] {
            let beside = format!("{query} or sum(rate(n_total[12m]))");
            for (query, levels) in [(query, 0), (beside.as_str(), 1)] {
                let sent = sent(query, 2 * DAY).await;
                let (compared, others): (Vec<&str>, Vec<&str>) = texts(&sent)
                    .into_iter()
                    .partition(|text| text.contains("AS first_place"));
                let [compared] = compared[..] else {
                    panic!("{query}: {compared:?}");
                };
                assert!(!compared.contains(A_LEVEL), "{query}: {compared}");
                assert!(
                    compared.contains("toFloat64(810000)"),
                    "{query}: {compared}"
                );
                let at_level = others.iter().filter(|text| text.contains(LEVEL)).count();
                assert_eq!((at_level, others.len()), (levels, levels), "{query}");
            }
        }
    }

    /// Over thirty days a comparison reads what an aggregate of the same
    /// argument reads, with one statement.
    #[tokio::test]
    async fn a_comparison_has_no_level_of_its_own() {
        for back_ms in [2 * DAY, 30 * DAY] {
            let aggregate = sent("sum by (i) (rate(m_total[1h]))", back_ms).await;
            let compare = r#"compare(rate(m_total[1h]), rate(m_total{i="a"}[1h]))"#;
            let compared = sent(compare, back_ms).await;
            let (aggregate, compared) = (texts(&aggregate), texts(&compared));
            assert_eq!((aggregate.len(), compared.len()), (1, 1), "{compared:?}");
            for text in [aggregate[0], compared[0]] {
                assert!(text.contains(LEVEL), "{text}");
                assert!(!text.contains("FROM metric_samples\n"), "{text}");
            }
        }
    }

    /// A statement of as many bytes as a table can go with is sent; with one
    /// more the query is refused, and nothing is read in its place.
    #[tokio::test]
    async fn a_comparison_too_long_is_refused() {
        for (query, back_ms) in [
            ("compare(irate(m_total[5m]), irate(m_total[5m]) > 5)", 0),
            ("compare(rate(m_total[12m]), n_total)", 2 * DAY),
        ] {
            for (length, fits) in [(TABLE_QUERY_MAX, true), (TABLE_QUERY_MAX + 1, false)] {
                TABLE_FORM_LEN.with(|len| len.set(Some(length)));
                let got = explain_only_back(query, back_ms, 12 * MINUTE, None).await;
                TABLE_FORM_LEN.with(|len| len.set(None));
                match got {
                    Ok(sent) => assert!(fits && texts(&sent).len() == 1, "{query}: {length}"),
                    Err(refused) => {
                        assert!(!fits, "{query}: {refused}");
                        assert_eq!(
                            refused.to_string(),
                            format!("promql: {}", too_long()),
                            "{query}"
                        );
                    }
                }
            }
        }
    }

    /// What an argument can be, as the first and as the second: one statement,
    /// or a refusal that names what is not read, and nothing sent.
    #[tokio::test]
    async fn an_argument_is_read_or_named() {
        for (argument, over) in [
            ("m_total", None),
            (r#"{__name__="m_total"} * 60 > bool 5"#, None),
            ("-rate(m_total[5m] offset 1h) > 5", None),
            ("quantile_over_time(0.9, m_total[5m])", None),
            ("sum by (i) (m_total) * 60 > bool 5", None),
            ("-sum(rate(m_total[5m] offset 1h) / n_total) > 5", None),
            ("topk(3, rate(m_total[5m]))", None),
            ("sum(stddev_over_time(m_total[5m]) == 0)", None),
            ("sum by (i) (m_total or n_total or m_total)", None),
            ("count_values(\"v\", m_total)", Some("count_values()")),
            ("sum(max by (i) (m_total))", Some("sum() of max()")),
            ("max(sum(rate(m_total[1h:1m])))", Some("max() of sum()")),
            (
                "sum by (__name__) (rate(m_total[5m]))",
                Some("sum() by the metric's name"),
            ),
            (
                "sum(m_total + fill(0) n_total)",
                Some("sum() of \"+\" with fill"),
            ),
            (
                "sum(m_total / on (i) n_total / n_total)",
                Some("sum() of \"/\" of more than two vectors, matched by chosen labels"),
            ),
            ("topk(3, m_total or n_total)", Some("topk() of \"or\"")),
            (
                "topk(9, m_total + n_total + m_total)",
                Some("topk() of \"+\""),
            ),
            // Nine vectors are too many for every aggregation, whether it has
            // a number or not.
            (
                "sum(m_total+n_total+m_total+n_total+m_total+n_total+m_total+n_total+m_total)",
                Some("sum() of more than 8 vectors"),
            ),
            (
                "quantile(0.9, m_total+n_total+m_total+n_total+m_total+n_total+m_total+n_total+m_total)",
                Some("quantile() of more than 8 vectors"),
            ),
            ("quantile(2, m_total)", Some("quantile() with this number")),
            ("sum(quantile(2, m_total))", Some("sum() of quantile()")),
            ("limit_ratio(0.5, m_total)", Some("limit_ratio()")),
            // What stands inside is named before what is around it.
            ("sum(exp(m_total)) ^ 2", Some("sum() of exp()")),
            ("sum(exp(m_total) ^ 2)", Some("sum() of exp()")),
            (
                "sum((m_total ^ n_total) ^ 2)",
                Some("sum() of \"^\" between two vectors"),
            ),
            (
                "sum((m_total + fill(0) n_total) / n_total)",
                Some("sum() of \"/\" of \"+\" with fill"),
            ),
            (
                "sum(m_total / (n_total - exp(m_total)))",
                Some("sum() of \"/\" of \"-\" of exp()"),
            ),
            (
                "sum(label_join(m_total, \"a\", \"\", \"i\"))",
                Some("sum() of label_join()"),
            ),
            (
                "sum(n_total / abs(timestamp(m_total)))",
                Some("sum() of \"/\" of timestamp()"),
            ),
            (
                "sum(n_total / {i=\"a\"})",
                Some("sum() of \"/\" of a selector without a metric name"),
            ),
            (
                "avg(rate(m_total[1h:1m]))",
                Some("avg() of rate() of a subquery"),
            ),
            (
                "avg(m_total * scalar(n_total))",
                Some("avg() of a number that a function gives"),
            ),
            (
                "abs(label_join(m_total, \"a\", \"\", \"i\"))",
                Some("label_join()"),
            ),
            (
                "m_total unless n_total",
                Some("\"unless\" between two vectors"),
            ),
            ("(m_total ^ n_total) > 5", Some("\"^\" between two vectors")),
            ("rate(m_total[1h:1m])", Some("rate() of a subquery")),
            ("m_total ^ 2", Some("\"^\" with a number")),
            ("2 ^ m_total > 5", Some("\"^\" with a number")),
            ("rate(m_total[5m]) * 8 % 2 > 1", Some("\"%\" with a number")),
            ("abs(m_total atan2 2)", Some("\"atan2\" with a number")),
            ("(m_total / n_total) ^ 2", Some("\"/\" between two vectors")),
            ("exp(m_total) * 2", Some("exp()")),
            ("clamp(m_total, 5, 1)", Some("clamp() with these numbers")),
            ("round(m_total, 1 / 0)", Some("round() with these numbers")),
            (
                "quantile_over_time(2, m_total[5m])",
                Some("quantile_over_time() with this number"),
            ),
            (
                "predict_linear(m_total[5m], scalar(n_total))",
                Some("predict_linear() with this number"),
            ),
            (
                "double_exponential_smoothing(m_total[5m], 0.5, 0.5)",
                Some("double_exponential_smoothing()"),
            ),
            (
                "rate(m_total[5m] anchored)",
                Some("rate() of an anchored range"),
            ),
            (
                "rate(m_total[5m] smoothed)",
                Some("rate() of a smoothed range"),
            ),
            (
                "max_over_time(rate(m_total[5m])[1h:1m])",
                Some("max_over_time() of a subquery"),
            ),
            (
                r#"{__name__="m_total", __name__!="n"}"#,
                Some("a metric name with a second matcher on the name"),
            ),
            (
                r#"rate({__name__="m_total", __name__!="n"}[5m])"#,
                Some("rate() of a metric name with a second matcher on the name"),
            ),
            ("m_total * pi()", Some("a number that a function gives")),
            ("time() - m_total", Some("a number that a function gives")),
            (
                "m_total * scalar(n_total)",
                Some("a number that a function gives"),
            ),
        ] {
            for query in [
                format!("compare({argument}, n_total)"),
                format!("compare(n_total, {argument})"),
                format!("topk(3, compare({argument}, n_total)) * 100"),
            ] {
                match (explain_only_back(&query, 0, 0, None).await, over) {
                    (Ok(sent), None) => assert_eq!(texts(&sent).len(), 1, "{query}"),
                    (Err(refused), Some(over)) => assert_eq!(
                        refused.to_string(),
                        format!("promql: not yet supported: compare() over {over}"),
                        "{query}"
                    ),
                    (Ok(sent), Some(_)) => panic!("{query}: {:?}", texts(&sent)),
                    (Err(refused), None) => panic!("{query}: {refused}"),
                }
            }
        }
    }

    /// A label that a match copies and that changes within the range is refused
    /// under every aggregation, in either argument: no result of it is asked
    /// for before.
    #[tokio::test]
    async fn a_changing_copied_label_is_named() {
        let copied = "m_total * on (job) group_left (i) n_total";
        let other_way = "n_total * on (job) group_right (i) m_total";
        for (aggregation, name) in [
            ("sum by (i) (", "sum"),
            ("quantile(0.5, ", "quantile"),
            ("topk(2, ", "topk"),
            ("bottomk by (i) (2, ", "bottomk"),
            ("limitk(2, ", "limitk"),
        ] {
            for of in [copied, other_way] {
                let argument = format!("{aggregation}{of})");
                for query in [
                    format!("compare({argument}, m_total)"),
                    format!("compare(m_total, {argument} > 5)"),
                    format!("compare({argument}, {argument} > 5)"),
                ] {
                    for back_ms in [0, 2 * DAY] {
                        let sent = explain_only_back(&query, back_ms, 12 * MINUTE, None).await;
                        let Err(refused) = sent else {
                            panic!("{query} is answered");
                        };
                        assert_eq!(
                            refused.to_string(),
                            format!(
                                "promql: not yet supported: compare() over {name}() with a copied \
                                 label that changes within the range"
                            ),
                            "{query}"
                        );
                    }
                }
            }
        }
    }

    /// A wrong match is told at the first step asked for that it is wrong at:
    /// read at a level, the first whose bucket it is, and none before the
    /// request's.
    #[test]
    fn a_wrong_match_is_told_at_the_first_step_of_its_bucket() {
        use crate::metrics::grouped::{RangePush, RangeRows, runs_class};
        use crate::metrics::grouped_rows::RunsRow;
        use crate::metrics::render::stages::WRONG_MATCHES;
        const SECOND: i64 = 1_000;
        let told = |grid: Grid, asked_ms, gi: u32| {
            let side = || {
                let rule = crate::metrics::pair_table::SideRule::whole();
                let side = crate::metrics::pair_table::SideNumbering::new(rule, 0);
                ArgumentSeries::Selector(side.finish())
            };
            let table = CompareTable::of([side(), side()], false);
            let push = RangePush {
                grid,
                series: std::sync::Arc::new(NodeSeries::Compare(Box::new(table))),
                drop_name: true,
                met: Default::default(),
                compared: Some(Box::new(Compared {
                    shares_at: 0,
                    operators: [Some("/"), None],
                    asked_ms,
                })),
                kept: None,
            };
            let mut rows = RangeRows::default();
            let fact = RunsRow {
                sn: 0,
                points: vec![(grid.points + WRONG_MATCHES, gi.into())],
            };
            let class = runs_class(&fact);
            rows.push_runs_as(fact, class, grid.points);
            push.wrong_match(&rows, None)
                .expect("a wrong match")
                .to_string()
        };
        let grid = |start_ms, step_ms, points| Grid {
            start_ms,
            step_ms,
            points,
            later_ms: Some(0),
            one_window: false,
        };
        let of_minutes = grid(MINUTE, MINUTE, 60);
        let pinned = Grid {
            later_ms: None,
            ..grid(30 * MINUTE, 1, 1)
        };
        for (grid, asked, gi, want) in [
            // Steps at 15, 30, 45 and 60 seconds are of one bucket.
            (of_minutes, (15 * SECOND, 15 * SECOND), 0, "00:00:15Z"),
            (of_minutes, (15 * SECOND, 15 * SECOND), 2, "00:02:15Z"),
            // The request begins within the bucket.
            (of_minutes, (40 * SECOND, 15 * SECOND), 0, "00:00:40Z"),
            (of_minutes, (40 * SECOND, 15 * SECOND), 1, "00:01:10Z"),
            // A step is in some of the buckets alone.
            (of_minutes, (30 * SECOND, 2 * MINUTE), 2, "00:02:30Z"),
            // An offset moves both alike.
            (
                Grid {
                    later_ms: Some(10 * MINUTE),
                    ..of_minutes
                },
                (10 * MINUTE + 15 * SECOND, 15 * SECOND),
                0,
                "00:10:15Z",
            ),
            // Read raw, and at one step, a step is its own.
            (
                grid(15 * SECOND, 15 * SECOND, 9),
                (15 * SECOND, 15 * SECOND),
                3,
                "00:01:00Z",
            ),
            (grid(MINUTE, 1, 1), (MINUTE, 0), 0, "00:01:00Z"),
            // At a fixed time it is every step's.
            (pinned, (20 * SECOND, 15 * SECOND), 0, "00:00:20Z"),
        ] {
            let told = told(grid, asked, gi);
            let want = format!("of \"/\" at 1970-01-01T{want};");
            assert!(told.contains(&want), "{asked:?}, {gi}: {told}, not {want}");
        }
    }

    /// `predict_linear` at a fixed time, in a query over many steps, is refused
    /// for the time, not for its number.
    #[tokio::test]
    async fn a_prediction_at_a_fixed_time_is_named() {
        let fixed = "predict_linear(m_total[5m] @ end(), 60)";
        for query in [
            format!("compare({fixed}, n_total)"),
            format!("compare(n_total, {fixed})"),
            format!("compare({fixed} ^ 2, n_total)"),
        ] {
            let Err(refused) = explain_only_back(&query, 2 * DAY, 12 * MINUTE, None).await else {
                panic!("{query} is answered");
            };
            assert_eq!(
                refused.to_string(),
                "promql: not yet supported: compare() over predict_linear() at a fixed time",
                "{query}"
            );
        }
    }

    /// A value whose last digits can be others than those the query has by
    /// itself may still decide which series an argument has, by a comparison
    /// or a function that jumps, in either argument, raw and at a level:
    /// nothing else can work a comparison out.
    #[tokio::test]
    async fn a_last_digit_is_no_reason_to_refuse() {
        for of in [
            "avg_over_time(m_total[12m])",
            "stddev_over_time(m_total[12m])",
            "stdvar_over_time(m_total[12m])",
            "delta(m_total[12m])",
            "deriv(m_total[12m])",
            "predict_linear(m_total[12m], 60)",
            "rate(m_total[12m])",
            "sum_over_time(m_total[12m])",
        ] {
            let mut arguments = vec![
                of.to_string(),
                format!("{of} * 100 > 10 < 20"),
                format!("clamp_max(abs({of}) * 8 / 2, 1)"),
            ];
            for by in ["==", "!=", ">", "<", ">=", "<=", "> bool", "== bool"] {
                arguments.push(format!("{of} {by} 0.1"));
                arguments.push(format!("0.1 {by} {of} * 2"));
            }
            for jump in ["floor", "ceil", "round", "sgn", "sqrt"] {
                arguments.push(format!("{jump}({of} * 10) > 1"));
            }
            for argument in arguments {
                for query in [
                    format!("compare({argument}, rate(m_total[12m]))"),
                    format!("compare(rate(m_total[12m]), {argument})"),
                ] {
                    for back_ms in [0, 2 * DAY] {
                        let sent = sent(&query, back_ms).await;
                        assert_eq!(texts(&sent).len(), 1, "{query}, {back_ms}");
                    }
                }
            }
        }
    }

    /// A request told to stop makes no more of a comparison's tables: each
    /// of three series is asked for as its pairs are counted, as its pair is
    /// numbered and as its row is made.
    #[tokio::test]
    async fn a_stopped_comparison_is_not_numbered() {
        use crate::metrics::pair_table::{SideNumbering, SideRule};
        use pulsus_clickhouse::request_memory::{Requests, scope};
        use pulsus_model::Fingerprint;
        let side = || {
            let mut side = SideNumbering::new(SideRule::whole(), 0);
            for (id, pod) in [(1, "a"), (2, "b"), (3, "c")] {
                side.meet(Fingerprint::from_raw(id), [("pod", pod)].into_iter());
            }
            ArgumentSeries::Selector(side.finish())
        };
        for (asks, pairs, rows) in [(1, 0, 0), (4, 1, 0), (7, 3, 1), (9, 3, 3)] {
            let request = Requests::default().enter("/q", "id");
            request.stop_after(asks);
            let table = async { CompareTable::of([side(), side()], false) };
            let table = scope(request, table).await;
            let made = (table.pairs.len(), table.leaves[0].len());
            assert_eq!(made, (pairs, rows), "stopped after {asks}");
        }
    }

    /// Each pair has a number that orders as its label and value do, over more
    /// labels than a byte counts; the totals come first, a pair every series
    /// has gets none, and a series that only the second argument has gets no
    /// pairs.
    #[test]
    fn the_pairs_are_numbered_in_their_order() {
        use crate::metrics::pair_table::{SideNumbering, SideRule};
        use pulsus_model::Fingerprint;
        let side = |series: &[(u128, Vec<(String, String)>)]| {
            let mut side = SideNumbering::new(SideRule::whole(), 0);
            for (id, labels) in series {
                let labels = labels
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()));
                side.meet(Fingerprint::from_raw(*id), labels);
            }
            side.finish()
        };
        let labels = |value: &str, count: usize| -> Vec<(String, String)> {
            let all = [("all".to_string(), "same".to_string())].into_iter();
            all.chain((0..count).map(|at| (format!("l{at:03}"), value.to_string())))
                .collect()
        };
        let first = side(&[(7, labels("x", 300)), (3, labels("w", 300))]);
        let second = side(&[(7, labels("x", 300)), (9, labels("other", 2))]);
        let sides = [first, second].map(ArgumentSeries::Selector);
        let table = CompareTable::of(sides, true);
        assert_eq!((table.leaves(), table.rows(0)), (1, 3));
        let pairs = |label: u64| {
            [
                (label + 1) << 32 | (2 * label + 1),
                (label + 1) << 32 | (2 * label + 2),
            ]
        };
        let want = |at: usize| -> Vec<u64> {
            let mine = (0..300).map(|label| pairs(label)[at]);
            std::iter::once(0).chain(mine).collect()
        };
        let rows: Vec<(u128, u8, &[u64])> = table.leaves[0]
            .iter()
            .map(|row| (row.id, row.side, &row.pairs[..]))
            .collect();
        assert_eq!(rows, [(3, 1, &want(0)[..]), (7, 3, &want(1)), (9, 2, &[])]);
        for (number, side, label, value) in [
            (1, "selection", "l000", "w"),
            (2, "baseline", "l000", "w"),
            (1_200, "baseline", "l299", "x"),
        ] {
            let told = [("__meta_type", side), (label, value)]
                .map(|(name, value)| (name.to_string(), value.to_string()));
            assert_eq!(*table.told(number).0, told, "{number}");
        }
    }
}
