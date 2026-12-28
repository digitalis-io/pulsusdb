//! Issue #989 step P8a: the numbers a statement knows its series by.

use std::cmp::Ordering;
use std::collections::HashMap;

use pulsus_model::Fingerprint;
use pulsus_promql::{Grouping, KeptLabels, Labels};

/// A leaf's series numbered from 1 in the order the evaluator adds them
/// (name, then ID), and the group each is in, numbered from 1 in the order
/// the evaluator answers them (labels).
#[derive(Debug, PartialEq)]
pub struct SeriesTable {
    pub ids: Vec<Fingerprint>,
    /// Each series' group.
    pub grouped: Vec<u32>,
    groups: Vec<GroupKey>,
}

/// One group's labels in a single allocation, in label order: a group that
/// has no value is never told, and most need not be more than its bytes.
#[derive(Debug, PartialEq, Eq, Hash)]
struct GroupKey(Box<[u8]>);

impl std::borrow::Borrow<[u8]> for GroupKey {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

impl GroupKey {
    /// A name or a value: its length, then its bytes.
    fn put(out: &mut Vec<u8>, text: &str) {
        out.extend_from_slice(&(text.len() as u32).to_le_bytes());
        out.extend_from_slice(text.as_bytes());
    }

    /// Names and values in turn.
    fn texts(&self) -> impl Iterator<Item = &str> {
        let mut rest = &self.0[..];
        std::iter::from_fn(move || {
            let (len, after) = rest.split_first_chunk::<4>()?;
            let (text, next) = after.split_at(u32::from_le_bytes(*len) as usize);
            rest = next;
            Some(std::str::from_utf8(text).expect("a label's text"))
        })
    }

    /// [`Labels`]' own order.
    fn order(&self, other: &Self) -> Ordering {
        self.texts().cmp(other.texts())
    }

    fn labels(&self) -> Labels {
        let mut texts = self.texts().map(str::to_string);
        let pairs = std::iter::from_fn(|| Some((texts.next()?, texts.next()?)));
        Labels::from_vec(pairs.collect())
    }
}

/// A [`SeriesTable`] being made: series are met one at a time, in any order,
/// and only their groups' labels are kept.
pub struct Numbering<'g> {
    kept: KeptLabels<'g>,
    seen: HashMap<GroupKey, u32>,
    /// The key of the series being met.
    key: Vec<u8>,
    /// Each series' metric's place among those met, ID and group as met.
    rows: Vec<(u32, Fingerprint, u32)>,
    names: Vec<String>,
}

impl<'g> Numbering<'g> {
    pub fn new(grouping: Option<&'g Grouping>, series: usize) -> Self {
        Numbering {
            kept: KeptLabels::of(grouping),
            seen: HashMap::new(),
            key: Vec::new(),
            rows: Vec::with_capacity(series),
            names: Vec::new(),
        }
    }

    /// One series, its labels sorted by name, as a series' stored labels are.
    pub fn meet<'l>(
        &mut self,
        name: &str,
        id: Fingerprint,
        labels: impl Iterator<Item = (&'l str, &'l str)>,
    ) {
        self.key.clear();
        for (label, value) in labels.filter(|(label, _)| self.kept.keeps(label)) {
            GroupKey::put(&mut self.key, label);
            GroupKey::put(&mut self.key, value);
        }
        let group = match self.seen.get(&self.key[..]) {
            Some(group) => *group,
            None => {
                let next = self.seen.len() as u32;
                self.seen.insert(GroupKey(self.key.as_slice().into()), next);
                next
            }
        };
        // A metric's series arrive together.
        if self.names.last().is_none_or(|last| last != name) {
            self.names.push(name.to_string());
        }
        self.rows.push((self.names.len() as u32 - 1, id, group));
    }

    pub fn finish(self) -> SeriesTable {
        let Numbering {
            seen,
            mut rows,
            names,
            ..
        } = self;
        rows.sort_unstable_by(|a, b| (&names[a.0 as usize], a.1).cmp(&(&names[b.0 as usize], b.1)));
        let mut groups: Vec<(GroupKey, u32)> = seen.into_iter().collect();
        groups.sort_unstable_by(|(a, _), (b, _)| a.order(b));
        let mut number = vec![0; groups.len()];
        for (at, (_, met)) in groups.iter().enumerate() {
            number[*met as usize] = at as u32 + 1;
        }
        SeriesTable {
            ids: rows.iter().map(|(_, id, _)| *id).collect(),
            grouped: rows.iter().map(|(.., met)| number[*met as usize]).collect(),
            groups: groups.into_iter().map(|(key, _)| key).collect(),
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

    /// Every group's labels, in number order.
    pub fn groups(&self) -> impl Iterator<Item = Labels> {
        self.groups.iter().map(GroupKey::labels)
    }

    /// The labels of the group numbered `number`.
    pub fn group(&self, number: u32) -> Labels {
        self.groups[number as usize - 1].labels()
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
