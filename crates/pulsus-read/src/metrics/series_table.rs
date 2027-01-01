//! Issue #989 step P8a: the numbers a statement knows its series by.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;

use pulsus_model::Fingerprint;
use pulsus_promql::{Grouping, KeptLabels, Labels, group_order};
use xxhash_rust::xxh3::xxh3_128;

use super::grouped::{LeafShape, by_name};
use super::pair_table::{NumberedSide, PairTable, SideNumbering, SideRule};
use super::promql_compare::CompareTable;
use super::render::names::TableName;

/// A leaf's series numbered from 1 in the order the evaluator adds them
/// (name, then ID), and the group each is in, numbered from 1 in the order
/// the evaluator answers them (labels); a pick's groups in any order.
#[derive(Debug, PartialEq)]
pub struct SeriesTable {
    pub ids: Vec<Fingerprint>,
    /// Each series' group.
    pub grouped: Vec<u32>,
    /// The groups' labels, none for a pick.
    groups: Vec<GroupKey>,
    /// For a pick, whose numbers are its series'.
    results: Option<Box<Results>>,
}

/// Issue #989 step P6b: each series' labels and the place of its metric among
/// `names`, in the order of their numbers.
#[derive(Debug, PartialEq)]
struct Results {
    series: Vec<(GroupKey, u32)>,
    names: Vec<String>,
}

/// One group's labels in a single allocation, in label order: a group that
/// has no value is never told, and most need not be more than its bytes.
#[derive(Debug, Default, Clone, PartialEq, Eq, Hash)]
pub(super) struct GroupKey(Box<[u8]>);

impl std::borrow::Borrow<[u8]> for GroupKey {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

impl GroupKey {
    pub(super) fn of(key: &[u8]) -> Self {
        GroupKey(key.into())
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.0
    }

    /// A name or a value: its length, then its bytes.
    pub(super) fn put(out: &mut Vec<u8>, text: &str) {
        out.extend_from_slice(&(text.len() as u32).to_le_bytes());
        out.extend_from_slice(text.as_bytes());
    }

    /// The number of `key` among those `seen`, from 0 as they are met. A pick
    /// tells no group: the hash of its group's labels stands for them.
    pub(super) fn number(seen: &mut HashMap<GroupKey, u32>, key: &[u8], picks: bool) -> u32 {
        let hash;
        let key = if picks {
            hash = xxh3_128(key).to_le_bytes();
            &hash[..]
        } else {
            key
        };
        if let Some(number) = seen.get(key) {
            return *number;
        }
        let next = seen.len() as u32;
        seen.insert(GroupKey(key.into()), next);
        next
    }

    /// These labels and `other`'s, which has none of the same name.
    pub(super) fn with(&self, other: &Self) -> Self {
        let (mut left, mut right) = (self.pairs().peekable(), other.pairs().peekable());
        let mut both = Vec::with_capacity(self.0.len() + other.0.len());
        while let Some((name, value)) = match (left.peek(), right.peek()) {
            (Some(own), Some(others)) if others < own => right.next(),
            (Some(_), _) => left.next(),
            (None, _) => right.next(),
        } {
            Self::put(&mut both, name);
            Self::put(&mut both, value);
        }
        GroupKey(both.into())
    }

    /// Names and values in turn, then, for a group that keeps its series'
    /// metric name, `""` and that name: no label is named `""`.
    fn texts(&self) -> impl Iterator<Item = &str> {
        let mut rest = &self.0[..];
        std::iter::from_fn(move || {
            let (len, after) = rest.split_first_chunk::<4>()?;
            let (text, next) = after.split_at(u32::from_le_bytes(*len) as usize);
            rest = next;
            Some(std::str::from_utf8(text).expect("a label's text"))
        })
    }

    /// The two of a pair, the metric's name the last, its label `""`.
    fn pairs(&self) -> impl Iterator<Item = (&str, &str)> {
        let mut texts = self.texts();
        std::iter::from_fn(move || Some((texts.next()?, texts.next()?)))
    }

    /// The labels alone, each with its value.
    pub(super) fn label_pairs(&self) -> impl Iterator<Item = (&str, &str)> {
        self.pairs().take_while(|(label, _)| !label.is_empty())
    }

    /// The hash of the labels alone, as a series matched by all of its labels
    /// has it.
    pub(super) fn matched(&self) -> u128 {
        let mut labels = Vec::with_capacity(self.0.len());
        for (label, value) in self.label_pairs() {
            Self::put(&mut labels, label);
            Self::put(&mut labels, value);
        }
        xxh3_128(&labels)
    }

    /// The metric's name, where the group keeps it.
    fn name(&self) -> Option<&str> {
        let mut pairs = self.pairs();
        pairs.find_map(|(label, value)| label.is_empty().then_some(value))
    }

    /// The evaluator's order of the groups.
    pub(super) fn order(&self, other: &Self) -> Ordering {
        group_order(self.label_pairs().cmp(other.label_pairs()), || {
            self.name().cmp(&other.name())
        })
    }

    pub(super) fn labels(&self) -> Labels {
        let labels = self
            .label_pairs()
            .map(|(label, value)| (label.to_string(), value.to_string()));
        Labels::from_vec(labels.collect())
    }
}

/// What a selector's series are numbered for: an aggregate over it alone, or
/// one side of a pair (issue #989 step P8b).
#[derive(Debug, Clone, Copy)]
pub enum Wanted<'g> {
    Group(&'g LeafShape),
    Side(SideRule<'g>),
}

impl<'g> Wanted<'g> {
    /// The labels a lookup of the series has to return; `None` for none.
    pub fn looked_up(&self) -> Option<Cow<'g, Grouping>> {
        match self {
            // Any of a pick's series can be kept.
            Wanted::Group(shape) if shape.op.pick().is_some() => {
                Some(Cow::Owned(Grouping::every_label()))
            }
            Wanted::Group(shape) => shape.grouping.as_ref().map(Cow::Borrowed),
            Wanted::Side(rule) => Some(Cow::Owned(rule.looked_up())),
        }
    }

    /// The numbering of about `series` series.
    pub fn numbering(self, series: usize) -> Meeting<'g> {
        match self {
            Wanted::Group(shape) => Meeting::Group(Numbering::new(shape, series)),
            Wanted::Side(rule) => Meeting::Side(SideNumbering::new(rule, series)),
        }
    }
}

/// A selector's series being met, one at a time, in any order.
pub enum Meeting<'g> {
    Group(Numbering<'g>),
    Side(SideNumbering<'g>),
}

impl Meeting<'_> {
    /// One series of the metric `name`, its labels sorted by name. A side has
    /// one metric, so its name tells nothing apart.
    pub fn meet<'l>(
        &mut self,
        name: &str,
        id: Fingerprint,
        labels: impl Iterator<Item = (&'l str, &'l str)>,
    ) {
        match self {
            Meeting::Group(numbering) => numbering.meet(name, id, labels),
            Meeting::Side(numbering) => numbering.meet(id, labels),
        }
    }

    pub fn finish(self) -> Numbered {
        match self {
            Meeting::Group(numbering) => Numbered::Group(numbering.finish()),
            Meeting::Side(numbering) => Numbered::Side(numbering.finish()),
        }
    }
}

/// A selector's series as they were [`Wanted`].
#[derive(Debug, PartialEq)]
pub enum Numbered {
    Group(SeriesTable),
    Side(NumberedSide),
}

impl Numbered {
    pub fn len(&self) -> usize {
        match self {
            Numbered::Group(table) => table.len(),
            Numbered::Side(side) => side.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The series of a selector that is matched, or compared by itself.
    pub(super) fn into_side(self) -> NumberedSide {
        match self {
            Numbered::Side(side) => side,
            Numbered::Group(_) => unreachable!("such a selector's series are in no group"),
        }
    }
}

/// The series a node's statement reads and the groups its rows are of: one
/// selector's, or two selectors' matched (issue #989 step P8b) or compared
/// (issue #873).
#[derive(Debug)]
pub enum NodeSeries {
    One(SeriesTable),
    Pair(PairTable),
    Compare(Box<CompareTable>),
}

impl NodeSeries {
    /// How many reads the statement makes, a table sent for each.
    pub fn leaves(&self) -> usize {
        match self {
            NodeSeries::One(_) => 1,
            NodeSeries::Pair(pair) => pair.leaves(),
            NodeSeries::Compare(table) => table.leaves(),
        }
    }

    /// The first input leaf `leaf` gives.
    pub fn read_by(&self, leaf: usize) -> usize {
        match self {
            NodeSeries::One(_) => 0,
            NodeSeries::Pair(pair) => pair.read_by(leaf),
            // One read is both arguments', two are one each.
            NodeSeries::Compare(_) => leaf,
        }
    }

    /// The numbers its statement can give a result, in order, each with the
    /// result's labels and, where it has one, its name; none for a comparison.
    /// Not to be asked of a pair whose groups are two parts
    /// ([`PairTable::adds`]), for those are not listed.
    pub(super) fn results(&self) -> Vec<(u32, Cow<'_, GroupKey>)> {
        match self {
            NodeSeries::One(table) => table.told_all().collect(),
            NodeSeries::Pair(pair) => pair.told_all(),
            NodeSeries::Compare(_) => Vec::new(),
        }
    }

    /// The series `table` holds: this node's, or those of the aggregation that
    /// is an argument of it.
    pub fn of_table(&self, table: TableName) -> &NodeSeries {
        match (self, table.argument()) {
            (NodeSeries::Compare(compare), Some(argument)) => compare
                .results(argument)
                .expect("a table of an aggregation"),
            _ => self,
        }
    }

    /// Whether a series can not be matched as the evaluator matches it.
    pub fn metadata(&self) -> bool {
        matches!(self, NodeSeries::Pair(pair) if pair.metadata())
    }

    /// How many series leaf `leaf` reads: the rows of its table.
    pub fn rows(&self, leaf: usize) -> usize {
        match self {
            NodeSeries::One(table) => table.len(),
            NodeSeries::Pair(pair) => pair.rows(leaf),
            NodeSeries::Compare(table) => table.rows(leaf),
        }
    }

    pub fn len(&self) -> usize {
        (0..self.leaves()).map(|leaf| self.rows(leaf)).sum()
    }

    /// A comparison is empty where either argument is, not where its
    /// aggregations have no result: one of a match that is wrong has none.
    pub fn is_empty(&self) -> bool {
        match self {
            NodeSeries::Compare(table) => table.is_empty,
            NodeSeries::One(_) | NodeSeries::Pair(_) => self.len() == 0,
        }
    }

    /// Leaf `leaf`'s table, under `name`.
    pub fn external(&self, leaf: usize, name: &str) -> clickhouse::query::ExternalTable {
        match self {
            NodeSeries::One(table) => table.external(name),
            NodeSeries::Pair(pair) => pair.external(leaf, name),
            NodeSeries::Compare(table) => table.external(leaf, name),
        }
    }

    /// The labels of the group numbered `number`, and its series' metric name
    /// where the group keeps it, as no pair's does; for a pick, those of the
    /// result kept.
    pub fn told(&self, number: u32) -> (Labels, Option<String>) {
        match self {
            NodeSeries::One(table) => table.told(number),
            NodeSeries::Pair(pair) => pair.told(number),
            NodeSeries::Compare(table) => (table.told(number), None),
        }
    }

    /// Whether a group would need a number greater than a row can hold.
    pub fn too_many(&self) -> bool {
        matches!(self, NodeSeries::Pair(pair) if pair.too_many())
    }

    /// Whether its rows come in the order of the answer, whatever their
    /// numbers.
    pub fn as_sent(&self) -> bool {
        matches!(self, NodeSeries::Compare(_))
    }

    /// Whether nothing can be answered at any step, so that nothing is sent,
    /// not even for the point a level is built to.
    pub fn answers_nothing(&self) -> bool {
        matches!(self, NodeSeries::Compare(table) if table.is_empty)
    }

    /// Whether a lesser number is answered before: a group's by its labels, a
    /// pick's result by its series.
    pub fn in_order(&self) -> bool {
        !matches!(self, NodeSeries::Pair(pair) if pair.adds() && !pair.picks())
    }
}

/// A series of a [`Numbering`].
struct Met {
    id: Fingerprint,
    /// Its metric's place among the names met.
    name: u32,
    /// Its group's place among those met.
    group: u32,
    /// Its own place, where its labels are for a pick.
    at: u32,
}

/// A [`SeriesTable`] being made: series are met one at a time, in any order,
/// and only their groups' labels are kept.
pub struct Numbering<'g> {
    kept: KeptLabels<'g>,
    /// Whether a group has its series' metric name.
    keeps_name: bool,
    /// The one metric every series is of, where the selector names it: a list
    /// or a lookup by name hands none on.
    one_name: Option<&'g str>,
    seen: HashMap<GroupKey, u32>,
    /// The key of the series being met.
    key: Vec<u8>,
    /// Each series as met.
    rows: Vec<Met>,
    names: Vec<String>,
    /// All labels of each series, as met, for a pick.
    results: Option<Vec<GroupKey>>,
}

impl<'g> Numbering<'g> {
    /// Room for `series` of the aggregate `shape`.
    pub fn new(shape: &'g LeafShape, series: usize) -> Self {
        let grouping = shape.grouping.as_ref();
        Numbering {
            kept: KeptLabels::of(grouping),
            keeps_name: by_name(grouping),
            one_name: shape.leaf.metric_name.as_deref(),
            seen: HashMap::new(),
            key: Vec::new(),
            rows: Vec::with_capacity(series),
            names: Vec::new(),
            results: shape.op.pick().map(|_| Vec::with_capacity(series)),
        }
    }

    /// One series, its labels sorted by name, as a series' stored labels are;
    /// `name` is its metric's, or anything where the selector names one.
    pub fn meet<'l>(
        &mut self,
        name: &str,
        id: Fingerprint,
        labels: impl Iterator<Item = (&'l str, &'l str)>,
    ) {
        let name = self.one_name.unwrap_or(name);
        self.key.clear();
        let mut every = Vec::new();
        for (label, value) in labels {
            if self.kept.keeps(label) {
                GroupKey::put(&mut self.key, label);
                GroupKey::put(&mut self.key, value);
            }
            if self.results.is_some() {
                GroupKey::put(&mut every, label);
                GroupKey::put(&mut every, value);
            }
        }
        if let Some(results) = &mut self.results {
            results.push(GroupKey(every.into()));
        }
        if self.keeps_name {
            GroupKey::put(&mut self.key, "");
            GroupKey::put(&mut self.key, name);
        }
        let group = GroupKey::number(&mut self.seen, &self.key, self.results.is_some());
        // A metric's series arrive together.
        if self.names.last().is_none_or(|last| last != name) {
            self.names.push(name.to_string());
        }
        self.rows.push(Met {
            id,
            name: self.names.len() as u32 - 1,
            group,
            at: self.rows.len() as u32,
        });
    }

    pub fn finish(self) -> SeriesTable {
        let Numbering {
            seen,
            mut rows,
            names,
            results,
            ..
        } = self;
        rows.sort_unstable_by(|left, right| {
            let key = |met: &Met| (&names[met.name as usize], met.id);
            key(left).cmp(&key(right))
        });
        // A pick's groups are numbered as met, and none is told.
        let mut number: Vec<u32> = (1..=seen.len() as u32).collect();
        let mut groups = Vec::new();
        if results.is_none() {
            groups.extend(seen);
            groups.sort_unstable_by(|(a, _): &(GroupKey, u32), (b, _)| a.order(b));
        } else {
            drop(seen);
        }
        for (at, (_, met)) in groups.iter().enumerate() {
            number[*met as usize] = at as u32 + 1;
        }
        let results = results.map(|mut labels| {
            let series = rows
                .iter()
                .map(|met| (std::mem::take(&mut labels[met.at as usize]), met.name));
            let series = series.collect();
            Box::new(Results { series, names })
        });
        SeriesTable {
            ids: rows.iter().map(|met| met.id).collect(),
            grouped: rows.iter().map(|met| number[met.group as usize]).collect(),
            groups: groups.into_iter().map(|(key, _)| key).collect(),
            results,
        }
    }
}

impl SeriesTable {
    /// The external table its statement reads it from: ID, number, group.
    pub fn external(&self, name: &str) -> clickhouse::query::ExternalTable {
        pulsus_clickhouse::id_table::encode(|| {
            self.ids
                .iter()
                .zip(&self.grouped)
                .enumerate()
                .map(|(at, (id, group))| {
                    (
                        pulsus_recent::wire::raw(*id),
                        at as u64 + 1,
                        pulsus_clickhouse::id_table::Digits::of(*group),
                    )
                })
        })
        .into_table(name.to_string())
    }

    /// Every group, or every series of a pick, by its number, with the labels
    /// and the name its result has.
    fn told_all(&self) -> impl Iterator<Item = (u32, Cow<'_, GroupKey>)> {
        let picked = self.results.iter().flat_map(|results| &results.series);
        let labels = self.groups.iter().chain(picked.map(|(labels, _)| labels));
        (1..).zip(labels.map(Cow::Borrowed))
    }

    /// [`NodeSeries::told`].
    pub fn told(&self, number: u32) -> (Labels, Option<String>) {
        let at = number as usize - 1;
        let Some(results) = &self.results else {
            let group = &self.groups[at];
            return (group.labels(), group.name().map(str::to_string));
        };
        let (labels, name) = &results.series[at];
        (labels.labels(), Some(results.names[*name as usize].clone()))
    }

    pub fn len(&self) -> usize {
        self.grouped.len()
    }

    pub fn is_empty(&self) -> bool {
        self.grouped.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::super::grouped::{OverGroup, Pick, PickBy};
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        Labels::new(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())))
    }

    /// The series `met` of a selector, which names its metric `own` or none,
    /// numbered for `grouping`: their IDs and groups, and each group's labels
    /// and name.
    #[allow(clippy::type_complexity)]
    fn numbered(
        grouping: &Grouping,
        own: Option<&str>,
        met: &[(&str, u128, &str)],
    ) -> (Vec<Fingerprint>, Vec<u32>, Vec<(Labels, Option<String>)>) {
        let shape = LeafShape::for_test(Some(grouping), own);
        let mut numbering = Numbering::new(&shape, 0);
        for (name, id, value) in met {
            let pairs = [("i", *value)];
            numbering.meet(name, Fingerprint::from_raw(*id), pairs.into_iter());
        }
        let table = numbering.finish();
        let numbers = 1..=table.groups.len() as u32;
        let groups = numbers.map(|number| table.told(number)).collect();
        (table.ids, table.grouped, groups)
    }

    /// **T-P8a2-5**: `by (__name__)` keeps the metric's name in the group,
    /// after its labels; a selector's own name is every series'.
    #[test]
    fn t_p8a2_5_a_group_may_keep_the_metrics_name() {
        let clause = Grouping {
            without: false,
            labels: vec!["__name__".to_string(), "i".to_string()],
        };
        let met = [("n", 1u128, "a"), ("m", 2, "b"), ("m", 3, "a")];
        type Row<'a> = (
            Option<&'a str>,
            [u128; 3],
            [u32; 3],
            Vec<(&'a str, &'a str)>,
        );
        let rows: [Row<'_>; 2] = [
            (
                None,
                [2, 3, 1],
                [3, 1, 2],
                vec![("a", "m"), ("a", "n"), ("b", "m")],
            ),
            (
                Some("up"),
                [1, 2, 3],
                [1, 2, 1],
                vec![("a", "up"), ("b", "up")],
            ),
        ];
        for (own, ids, grouped, want) in rows {
            let got = numbered(&clause, own, &met);
            let want: Vec<_> = want
                .into_iter()
                .map(|(value, name)| (labels(&[("i", value)]), Some(name.to_string())))
                .collect();
            let ids = ids.map(Fingerprint::from_raw).to_vec();
            assert_eq!(got, (ids, grouped.to_vec(), want), "{own:?}");
        }
    }

    /// **T-P8a-1: a series' number is its place among the names, then the
    /// IDs; a group's its place among the labels.** Met in any order.
    #[test]
    fn t_p8a_1_numbers_are_the_evaluators_order() {
        let met = [
            ("n", 3u128, [("i", "b"), ("job", "x")]),
            ("n", 1, [("i", "a"), ("job", "y")]),
            ("m", 9, [("i", "b"), ("job", "x")]),
            ("m", 2, [("i", "c"), ("job", "x")]),
        ];
        let clause = |without: bool, names: &[&str]| Grouping {
            without,
            labels: names.iter().map(|name| name.to_string()).collect(),
        };
        let (by, without) = (clause(false, &["i"]), clause(true, &["i"]));
        for (grouping, grouped, groups) in [
            (None, [1, 1, 1, 1], vec![labels(&[])]),
            (
                Some(&by),
                [3, 2, 1, 2],
                ["a", "b", "c"]
                    .map(|value| labels(&[("i", value)]))
                    .to_vec(),
            ),
            (
                Some(&without),
                [1, 1, 2, 1],
                ["x", "y"].map(|value| labels(&[("job", value)])).to_vec(),
            ),
        ] {
            let shape = LeafShape::for_test(grouping, None);
            let mut numbering = Numbering::new(&shape, 0);
            for (name, id, pairs) in &met {
                numbering.meet(name, Fingerprint::from_raw(*id), pairs.iter().copied());
            }
            let table = numbering.finish();
            assert_eq!(table.ids, [2u128, 9, 1, 3].map(Fingerprint::from_raw));
            assert_eq!(table.grouped, grouped, "{grouping:?}");
            let got: Vec<Labels> = table.groups.iter().map(GroupKey::labels).collect();
            assert_eq!(got, groups, "{grouping:?}");
        }
    }

    /// **T-P6b-3: a kept series has its own labels and its metric's name**,
    /// met in any order, one ID under two metrics; and the name the selector
    /// writes, where its series are met without one.
    #[test]
    fn t_p6b_3_a_kept_series_has_its_labels_and_name() {
        let clause = Grouping {
            without: false,
            labels: vec!["job".to_string()],
        };
        type Series = (&'static str, u128, [(&'static str, &'static str); 2]);
        let kept = |metric, met: &[Series]| {
            let mut shape = LeafShape::for_test(Some(&clause), metric);
            let (by, keep) = (PickBy::First, 1);
            shape.op = OverGroup::Pick(Pick { by, keep });
            let wanted = Wanted::Group(&shape);
            assert_eq!(
                wanted.looked_up().as_deref(),
                Some(&Grouping::every_label())
            );
            let mut meeting = wanted.numbering(met.len());
            for (name, id, pairs) in met {
                meeting.meet(name, Fingerprint::from_raw(*id), pairs.iter().copied());
            }
            let Numbered::Group(table) = meeting.finish() else {
                panic!("a pick's series");
            };
            [1, 2, 3].map(|number| table.told(number))
        };
        let named = |pairs: &[(&str, &str)], name: &str| (labels(pairs), Some(name.to_string()));
        let (ax, by, cx) = (
            [("i", "a"), ("job", "x")],
            [("i", "b"), ("job", "y")],
            [("i", "c"), ("job", "x")],
        );
        assert_eq!(
            kept(None, &[("n", 7, cx), ("m", 9, by), ("m", 7, ax)]),
            [named(&ax, "m"), named(&by, "m"), named(&cx, "n")]
        );
        assert_eq!(
            kept(Some("m"), &[("", 9, cx), ("", 1, ax), ("", 4, by)]),
            [named(&ax, "m"), named(&by, "m"), named(&cx, "m")]
        );
    }

    /// **T-P8a-8: a group's key, its number and the lookup's SQL keep the
    /// same labels.** For no clause, `by` and `without`, over the same four
    /// series: the numbering's labels are the evaluator's key, and the
    /// lookup's text names the clause's labels in the same sense. (That
    /// ClickHouse reads the text so: `the_group_key_rule_matches_the_evaluator`.)
    #[test]
    fn t_p8a_8_one_selection_of_labels() {
        let clause = |without: bool, names: &[&str]| Grouping {
            without,
            labels: names.iter().map(|name| name.to_string()).collect(),
        };
        // `a` before `ab`, though the shorter's value sorts after.
        let series = [
            [("a", "z"), ("job", "x")],
            [("ab", "a"), ("job", "x")],
            [("a", ""), ("job", "\u{1}")],
            [("a", "é"), ("job", "y")],
        ];
        let written = "arrayFilter(kv -> kv.1";
        for (grouping, sql) in [
            (None, "CAST([], 'Array(Tuple(String, String))')".to_string()),
            (
                Some(clause(false, &["a", "none"])),
                format!("{written} IN ('a', 'none'), kv)"),
            ),
            (
                Some(clause(true, &["job"])),
                format!("{written} NOT IN ('job'), kv)"),
            ),
            (Some(clause(true, &[])), format!("{written} NOT IN (), kv)")),
        ] {
            let shape = LeafShape::for_test(grouping.as_ref(), None);
            let mut numbering = Numbering::new(&shape, 0);
            let mut want = Vec::new();
            for (at, pairs) in series.iter().enumerate() {
                numbering.meet(
                    "m",
                    Fingerprint::from_raw(at as u128),
                    pairs.iter().copied(),
                );
                want.push(
                    pulsus_promql::group_key_of(&labels(pairs), Some("m"), grouping.as_ref()).0,
                );
            }
            let table = numbering.finish();
            let got: Vec<Labels> = table.grouped.iter().map(|at| table.told(*at).0).collect();
            assert_eq!(got, want, "{grouping:?}");
            want.sort();
            want.dedup();
            let told: Vec<Labels> = table.groups.iter().map(GroupKey::labels).collect();
            assert_eq!(told, want, "{grouping:?}");
            let text = super::super::render::grouped::group_key_over(grouping.as_ref(), "kv");
            assert_eq!(text, sql);
        }
    }
}
