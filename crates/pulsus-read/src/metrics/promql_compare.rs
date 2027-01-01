//! Issue #873: `compare(<input>, <selection>)` over metrics: its two
//! arguments, the table of their series, and the words it is refused with.
//! What the database makes of them is `render/promql_compare.rs`.

use std::borrow::Cow;
use std::collections::BTreeMap;

use pulsus_promql::plan::{OverTimeParamFn, RangeSource};
use pulsus_promql::{Labels, PlanExpr, PromqlError, QueryPlan, SelectorId, SelectorSpec};

use super::compile::{operator_of, spelled};
use super::grouped::{
    Grid, JoinOp, Leaf, LeafValue, MOST_INPUTS, MadeInto, OnHistogram, RangeCall, ScalarSteps,
};
use super::pair_table::NumberedSide;
use super::series_table::{GroupKey, NodeSeries};
use super::shape::FoldShape;
use super::stage::{NodeDecline, Refused, Stage, combines};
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

    /// The error of the match of argument `argument`, wrong at `at_ms`, a step
    /// that was read: told at the step asked for that takes it.
    pub fn wrong_match(&self, argument: usize, at_ms: i64) -> PromqlError {
        let (first_ms, step_ms) = self.asked_ms;
        let after_ms = at_ms.saturating_sub(first_ms);
        let asked_ms = at_ms - after_ms.checked_rem_euclid(step_ms).unwrap_or(0);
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
    let path = refused.declined?.in_query(plan);
    declined(plan, &path, refused.why).map(unsupported)
}

/// What is said where the last expression of `path` is declined for `why`: it,
/// and what of the comparison's argument stands around it, from the outside
/// in, but for the numbers and the functions of one value.
fn declined(plan: &QueryPlan, path: &[&PlanExpr], why: NodeDecline) -> Option<String> {
    let (&node, outer) = path.split_last()?;
    let argument = outer.rsplit(|expr| matches!(expr, PlanExpr::Compare { .. }));
    let around = argument.take(1).flatten().copied();
    let around: Vec<&PlanExpr> = around.filter(|expr| groups(expr)).collect();
    let over = match why {
        NodeDecline::Parameter => "a number that can change with the step".to_string(),
        NodeDecline::GridOverflow => return Some(not_over("times this far apart")),
        NodeDecline::StatementTooLarge => return Some(TOO_LONG.to_string()),
        NodeDecline::Selector => {
            let inside = selector_of(node).is_some_and(|id| plan.selectors[id].in_subquery);
            if inside {
                return Some("compare() inside a subquery".to_string());
            }
            unread_selector(plan, node)
        }
        NodeDecline::RangeFunction | NodeDecline::Function => unread_function(node),
        NodeDecline::Aggregation => match (node, around.is_empty()) {
            (PlanExpr::Aggregate { param: Some(_), .. }, true) => {
                format!("{} with this number", spelled(node))
            }
            _ => spelled(node),
        },
        NodeDecline::NameGrouping => format!("{} by the metric's name", spelled(node)),
        NodeDecline::Operator => uncombined(&around, node),
        NodeDecline::Matching => unmatched(node),
    };
    let around = around.into_iter().map(|outer| match operator_of(outer) {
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

/// An operator whose results are not worked out: no statement computes it, or
/// not what is `around` it of so many vectors.
fn uncombined(around: &[&PlanExpr], node: &PlanExpr) -> String {
    let computed = match node {
        PlanExpr::Binary { op, .. } => JoinOp::of(*op).is_ok(),
        _ => true,
    };
    match around {
        [PlanExpr::Aggregate { param, .. }, ..] if computed => match (param, operator_of(node)) {
            (Some(_), Some(operator)) => format!("\"{operator}\""),
            _ => format!("more than {MOST_INPUTS} vectors"),
        },
        _ => spelled(node),
    }
}

/// What of the match of `node` is not worked out.
fn unmatched(node: &PlanExpr) -> String {
    let operator = operator_of(node).unwrap_or_default();
    match node {
        PlanExpr::Binary { fill, .. } if *fill != pulsus_promql::FillValues::default() => {
            format!("\"{operator}\" with fill")
        }
        _ => format!("\"{operator}\" of more than two vectors, matched by chosen labels"),
    }
}

/// What a range function reads, `None` for any other expression.
fn range_of(node: &PlanExpr) -> Option<&RangeSource> {
    match node {
        PlanExpr::RangeFn { source, .. }
        | PlanExpr::OverTime { source, .. }
        | PlanExpr::OverTimeParam { source, .. } => Some(source),
        _ => None,
    }
}

/// The selector `node` reads by itself, no subquery between.
fn selector_of(node: &PlanExpr) -> Option<SelectorId> {
    match (node, range_of(node)) {
        (PlanExpr::Selector(id), _) | (_, Some(RangeSource::Selector(id))) => Some(*id),
        _ => None,
    }
}

/// A function that is not worked out; one that is, but for the numbers it is
/// given, or for its fixed time.
fn unread_function(node: &PlanExpr) -> String {
    let name = spelled(node);
    match node {
        PlanExpr::MathFn { scalar_args, .. } if !scalar_args.is_empty() => {
            format!("{name} with these numbers")
        }
        PlanExpr::OverTimeParam {
            func: OverTimeParamFn::Quantile | OverTimeParamFn::PredictLinear,
            ..
        } => match RangeCall::of(node).and_then(|call| call.parts().0) {
            None => format!("{name} with this number"),
            Some(_) => format!("{name} at a fixed time"),
        },
        _ => name,
    }
}

/// What of a selector's name is not read.
fn unread_name(selector: &SelectorSpec) -> &'static str {
    match selector.metric_name {
        Some(_) => "a metric name with a second matcher on the name",
        // Only a side of a pair needs one.
        None => "a selector without a metric name",
    }
}

/// What of a selector is not read: what stands around it, or its name.
fn unread_selector(plan: &QueryPlan, node: &PlanExpr) -> String {
    match (node, range_of(node)) {
        (PlanExpr::Selector(id), _) => unread_name(&plan.selectors[*id]).to_string(),
        (_, Some(RangeSource::Subquery(_))) => format!("{} of a subquery", spelled(node)),
        (_, Some(RangeSource::Selector(id))) => {
            let selector = &plan.selectors[*id];
            let range = match (selector.smoothed, selector.anchored) {
                (true, _) => "a smoothed range",
                (false, true) => "an anchored range",
                (false, false) => unread_name(selector),
            };
            format!("{} of {range}", spelled(node))
        }
        (_, None) => spelled(node),
    }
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
            for pair in labels.label_pairs() {
                *met.entry(pair).or_default() += 1;
            }
        }
        met.retain(|_, series| *series < first.len());
        let (mut labels, mut pairs): (Vec<Box<str>>, Vec<_>) = (Vec::new(), Vec::new());
        // From here on a pair's number, no longer how many series have it.
        let mut numbers: BTreeMap<(&str, &str), u64> = BTreeMap::new();
        for (label, value) in met.into_keys() {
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
        let mut firsts: Vec<Row> = first.iter().map(|series| row(series, 1)).collect();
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
                Some("avg() of a number that can change with the step"),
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
            (
                "m_total * scalar(n_total)",
                Some("a number that can change with the step"),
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
