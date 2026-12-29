//! Issue #989 step P8b: how the series of two results combined match.
//! Not made yet: stubs its tests are written against.
#![allow(dead_code, unused_imports)]

use std::collections::HashMap;

use pulsus_model::Fingerprint;
use pulsus_promql::Labels;

use super::grouped::JoinShape;
use super::series_table::GroupKey;

/// What a side gives its result, and is matched by.
#[derive(Clone, Copy)]
pub struct SideRule<'q>(std::marker::PhantomData<&'q JoinShape>);

impl<'q> SideRule<'q> {
    /// The rules of `join`'s sides, left first.
    pub fn of(_join: &'q JoinShape) -> [Self; 2] {
        [SideRule(std::marker::PhantomData); 2]
    }
}

/// A side's series, each with its match and its part of the group.
pub struct NumberedSide;

/// [`NumberedSide`] being made.
pub struct SideNumbering<'q>(SideRule<'q>);

impl<'q> SideNumbering<'q> {
    pub fn new(rule: SideRule<'q>, _series: usize) -> Self {
        SideNumbering(rule)
    }

    pub fn meet<'l>(&mut self, _id: Fingerprint, labels: impl Iterator<Item = (&'l str, &'l str)>) {
        labels.for_each(drop);
    }

    pub fn finish(self) -> NumberedSide {
        NumberedSide
    }
}

/// One series of a leaf.
pub struct PairRow {
    pub id: Fingerprint,
    pub matched: u32,
    pub side: u8,
    pub grouped: u32,
    pub copied: u32,
    pub out: u32,
}

enum Groups {
    Listed(Vec<GroupKey>),
    Added(AddedParts),
}

struct AddedParts {
    many: Vec<GroupKey>,
    one: Vec<GroupKey>,
}

/// A pair's series, a table for each leaf.
pub struct PairTable {
    leaves: Vec<Vec<PairRow>>,
    pub checked: bool,
    groups: Groups,
}

impl PairTable {
    pub fn of(_join: &JoinShape, _sides: [NumberedSide; 2], _one_leaf: bool) -> Self {
        PairTable {
            leaves: Vec::new(),
            checked: false,
            groups: Groups::Listed(Vec::new()),
        }
    }

    pub fn adds(&self) -> bool {
        matches!(self.groups, Groups::Added(_))
    }

    pub fn too_many(&self) -> bool {
        false
    }

    pub fn group(&self, _number: u32) -> Labels {
        Labels::default()
    }
}

#[cfg(test)]
mod tests {
    use super::super::stage::{Stage, node_verdicts};
    use super::*;
    use pulsus_promql::PlanParams;

    /// A side's series: `id`, then `name=value` for each label.
    type Series = &'static [(u128, &'static str)];

    /// The one node of `query`, its sides' series matched.
    fn table(query: &str, sides: [Series; 2], one_leaf: bool) -> (PairTable, String) {
        let params = PlanParams {
            start_ms: 1_000_000,
            end_ms: 2_000_000,
            step_ms: 60_000,
            lookback_ms: 300_000,
            experimental_functions: false,
        };
        let expr = pulsus_promql::parser::parse(query).expect("parse");
        let plan = pulsus_promql::plan(&expr, params).expect("plan");
        let verdicts = node_verdicts(&plan, &params, true, &HashMap::new());
        let shapes = super::super::shape::Candidates::new(verdicts);
        let shape = shapes.nodes().next().expect("a node");
        let Stage::Join(join) = &shape.kind else {
            panic!("{query}: not two results: {shape:?}");
        };
        let rules = SideRule::of(join);
        let met = [0, 1].map(|at| {
            let mut side = SideNumbering::new(rules[at], 0);
            for (id, labels) in sides[at] {
                let labels = labels.split(' ').filter_map(|pair| pair.split_once('='));
                side.meet(Fingerprint::from_raw(*id), labels);
            }
            side.finish()
        });
        let table = PairTable::of(join, met, one_leaf);
        let mut told = String::new();
        for (leaf, rows) in table.leaves.iter().enumerate() {
            for row in rows {
                let id = pulsus_recent::wire::raw(row.id);
                told += &format!("{leaf}:{id} {} {} {}", row.matched, row.side, row.grouped);
                if table.adds() {
                    told += &format!(" {} {}", row.copied, row.out);
                }
                told += "; ";
            }
        }
        (table, told)
    }

    fn group(pairs: &[(&str, &str)]) -> Labels {
        Labels::new(
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string())),
        )
    }

    /// **T-P8b-2: each way of matching numbers its series as the labels
    /// say.** For each query and its two sides: whether a step's match is
    /// judged, whether the group is two parts, and every row, `leaf:id match
    /// side group`, with `copied out` where the parts are added.
    #[test]
    fn t_p8b_2_series_are_numbered_by_their_match() {
        let (pods, other): (Series, Series) = (
            &[(1, "ns=b pod=p1"), (2, "ns=a pod=p2"), (3, "ns=a pod=p3")],
            &[
                (11, "ns=a pod=p2"),
                (12, "ns=b pod=p1"),
                (13, "ns=a pod=p9"),
            ],
        );
        let (load, seen): (Series, Series) = (
            &[
                (1, "cpu=x node=own pod=r0"),
                (2, "cpu=y node=own pod=r0"),
                (3, "cpu=x pod=r1"),
            ],
            &[
                (11, "node=k1 pod=r0"),
                (12, "node=k2 pod=r0"),
                (13, "node=k2 pod=r1"),
            ],
        );
        let one: Series = &[(11, "node=k1 pod=r0"), (13, "node=k2 pod=r1")];
        type Case = (&'static str, [Series; 2], bool, bool, &'static str);
        let cases: [Case; 9] = [
            // A match without a check is its left series' number; `p3` and
            // `p9` match nothing and are not sent; `a` is before `b`.
            (
                "sum by (ns) (rate(a[5m]) / rate(b[5m]))",
                [pods, other],
                false,
                false,
                "0:1 1 1 2; 0:2 2 1 1; 0:11 2 2 0; 0:12 1 2 0; ",
            ),
            // One of the match's labels is no label of the result.
            (
                "sum by (ns) (rate(a[5m]) / on (pod) rate(b[5m]))",
                [pods, other],
                false,
                false,
                "0:1 1 1 1; 0:2 2 1 1; 0:11 2 2 0; 0:12 1 2 0; ",
            ),
            // A copied label that no pod has two of.
            (
                "sum by (node) (rate(a[5m]) * on (pod) group_left (node) rate(b[5m]))",
                [load, one],
                false,
                false,
                "0:1 1 1 1; 0:2 1 1 1; 0:3 3 1 2; 0:11 1 2 0; 0:13 3 2 0; ",
            ),
            // The "one" side on the left.
            (
                "sum by (node) (rate(a[5m]) * on (pod) group_right (node) rate(b[5m]))",
                [one, load],
                false,
                false,
                "0:1 1 2 1; 0:2 1 2 1; 0:3 3 2 2; 0:11 1 1 0; 0:13 3 1 0; ",
            ),
            // `r0` replaced: judged, and nothing copied: one group each.
            (
                "sum by (pod) (rate(a[5m]) * on (pod) group_left rate(b[5m]))",
                [load, seen],
                true,
                false,
                "0:1 1 1 1; 0:2 1 1 1; 0:3 3 1 2; 0:11 1 2 0; 0:12 1 2 0; 0:13 3 2 0; ",
            ),
            // The same with the label that changes: two parts, 1 + 2 × k.
            (
                "sum by (node) (rate(a[5m]) * on (pod) group_left (node) rate(b[5m]))",
                [load, seen],
                true,
                true,
                "0:1 1 1 1 0 1; 0:2 1 1 1 0 2; 0:3 3 1 1 0 3; 0:11 1 2 0 0 0; 0:12 1 2 0 2 0; 0:13 3 2 0 2 0; ",
            ),
            // The copied label alone told two results apart.
            (
                "sum by (pod) (rate(a[5m]) * on (pod) group_left (cpu) rate(b[5m]))",
                [load, one],
                true,
                true,
                "0:1 1 1 1 0 1; 0:2 1 1 1 0 1; 0:3 3 1 2 0 3; 0:11 1 2 0 0 0; 0:13 3 2 0 0 0; ",
            ),
            // Two on the left of a one-to-one match.
            (
                "sum(rate(a[5m]) / on (pod) rate(b[5m]))",
                [load, one],
                true,
                false,
                "0:1 1 1 1; 0:2 1 1 1; 0:3 3 1 1; 0:11 1 2 0; 0:13 3 2 0; ",
            ),
            // Nothing matches, and nothing can be wrong.
            (
                "sum(rate(a[5m]) / rate(b[5m]))",
                [load, one],
                false,
                false,
                "",
            ),
        ];
        let mut failures = Vec::new();
        for (query, sides, checked, adds, rows) in cases {
            let (table, told) = table(query, sides, true);
            if (table.checked, table.adds(), &*told) != (checked, adds, rows) {
                failures.push(format!(
                    "{query}: {} {} {told}",
                    table.checked,
                    table.adds()
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
        // A series on both sides of one leaf has one row; two leaves have a
        // row each, numbered on.
        let own = "sum by (ns) (rate(a[5m]) / rate(a[5m]))";
        assert_eq!(
            table(own, [pods, pods], true).1,
            "0:1 1 3 2; 0:2 2 3 1; 0:3 3 3 1; "
        );
        let ranges = "sum by (ns) (rate(a[5m]) / rate(a[15m]))";
        assert_eq!(
            table(ranges, [pods, pods], false).1,
            "0:1 1 1 2; 0:2 2 1 1; 0:3 3 1 1; 1:1 1 2 0; 1:2 2 2 0; 1:3 3 2 0; "
        );
        // Arithmetic takes the type and the unit from a result, a comparison
        // leaves them, and `by` reads what is left.
        let typed: Series = &[(1, "__type__=counter pod=p")];
        for (op, keeps) in [("/", false), (">", true), ("> bool", true)] {
            let query = format!("sum by (__type__) (rate(a[5m]) {op} rate(b[5m]))");
            let kept = if keeps {
                &[("__type__", "counter")][..]
            } else {
                &[]
            };
            assert_eq!(
                table(&query, [typed, typed], false).0.group(1),
                group(kept),
                "{op}"
            );
        }
    }

    /// **T-P8b-3: a group told by two parts has the labels of both.**
    #[test]
    fn t_p8b_3_two_parts_name_their_group() {
        let load: Series = &[(1, "ns=a pod=r0"), (2, "ns=b pod=r1")];
        let seen: Series = &[
            (11, "node=k1 pod=r0"),
            (12, "node=k2 pod=r0"),
            (13, "pod=r1"),
        ];
        let query = "sum by (ns, node) (rate(a[5m]) * on (pod) group_left (node) rate(b[5m]))";
        let (table, _) = table(query, [load, seen], true);
        let named = [1, 2, 4, 5, 7, 8].map(|number| table.group(number));
        let want = [
            group(&[("node", "k1"), ("ns", "a")]),
            group(&[("node", "k1"), ("ns", "b")]),
            group(&[("node", "k2"), ("ns", "a")]),
            group(&[("node", "k2"), ("ns", "b")]),
            group(&[("ns", "a")]),
            group(&[("ns", "b")]),
        ];
        assert_eq!(named, want);
    }

    /// **T-P8b-4: more groups than a number tells are not asked for**: the
    /// parts' product one under the limit and one over it.
    #[test]
    fn t_p8b_4_groups_past_a_number_are_refused() {
        let table = |many: usize, one: usize| PairTable {
            leaves: Vec::new(),
            checked: true,
            groups: Groups::Added(AddedParts {
                many: (0..many).map(|_| GroupKey::default()).collect(),
                one: (0..one).map(|_| GroupKey::default()).collect(),
            }),
        };
        assert!(!table(65_534, 65_537).too_many(), "4,294,967,295 numbers");
        assert!(table(65_535, 65_536).too_many(), "4,294,967,296 numbers");
    }
}
