//! Issue #989 step P8a: the numbers a statement knows its series by.

use pulsus_model::Fingerprint;
use pulsus_promql::{Grouping, Labels};

/// A leaf's series numbered from 1 in the order the evaluator adds them
/// (name, then ID), and the group each is in, numbered from 1 in the order
/// the evaluator answers them (labels).
#[derive(Debug, PartialEq)]
pub struct SeriesTable {
    pub ids: Vec<Fingerprint>,
    /// Each series' group.
    pub grouped: Vec<u32>,
}

/// A [`SeriesTable`] being made.
pub struct Numbering;

impl Numbering {
    pub fn new(_grouping: Option<&Grouping>, _series: usize) -> Self {
        Numbering
    }

    pub fn meet<'l>(
        &mut self,
        _name: &str,
        _id: Fingerprint,
        _labels: impl Iterator<Item = (&'l str, &'l str)>,
    ) {
    }

    pub fn finish(self) -> SeriesTable {
        SeriesTable {
            ids: Vec::new(),
            grouped: Vec::new(),
        }
    }
}

impl SeriesTable {
    /// The external table its statement reads it from: ID, number, group.
    pub fn external(&self, name: &str) -> clickhouse::query::ExternalTable {
        pulsus_clickhouse::id_table::encode(std::iter::empty).into_table(name.to_string())
    }

    /// Every group's labels, in number order.
    pub fn groups(&self) -> impl Iterator<Item = Labels> {
        std::iter::empty()
    }

    /// The labels of the group numbered `number`.
    pub fn group(&self, _number: u32) -> Labels {
        Labels::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        Labels::new(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())))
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
            let mut numbering = Numbering::new(grouping, 0);
            for (name, id, pairs) in &met {
                numbering.meet(name, Fingerprint::from_raw(*id), pairs.iter().copied());
            }
            let table = numbering.finish();
            assert_eq!(table.ids, [2u128, 9, 1, 3].map(Fingerprint::from_raw));
            assert_eq!(table.grouped, grouped, "{grouping:?}");
            let got: Vec<Labels> = table.groups().collect();
            assert_eq!(got, groups, "{grouping:?}");
        }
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
            let mut numbering = Numbering::new(grouping.as_ref(), 0);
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
            let got: Vec<Labels> = table.grouped.iter().map(|at| table.group(*at)).collect();
            assert_eq!(got, want, "{grouping:?}");
            want.sort();
            want.dedup();
            let told: Vec<Labels> = table.groups().collect();
            assert_eq!(told, want, "{grouping:?}");
            let text = super::super::render::grouped::group_key_over(grouping.as_ref(), "kv");
            assert_eq!(text, sql);
        }
    }
}
