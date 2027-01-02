//! What the pickers of a dashboard ask for: the labels of a name, the values
//! of one label, and the series.

use pulsus_model::LabelMatcher;

use crate::error::LanguageError;
use crate::form::{Filter, kept_labels, known_parameters};
use crate::registry::{Name, NamedLabel, Registry, Use};
use crate::statement::Statement;
use pulsus_promql::KeptLabels;

/// How far back a list looks at least, from the end of its time range, in
/// seconds: bills come a day late, and a dashboard can show the last hours.
const AT_LEAST: i64 = 31 * 86_400;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wanted<'a> {
    Labels,
    Values(&'a str),
    Series,
}

/// A list of one name.
#[derive(Debug, Clone, Copy)]
pub struct Picked<'a> {
    pub name: &'static str,
    pub filters: &'a [LabelMatcher],
    pub wanted: Wanted<'a>,
    /// Unix milliseconds, as the request has them.
    pub from: i64,
    pub until: i64,
    /// `limit`.
    pub at_most: Option<usize>,
    /// Those of the request that are a language's.
    pub parameters: &'a [(String, String)],
}

/// Pairs of a label and its value.
pub type Labels = Vec<(String, String)>;

/// A statement, and what its rows are in the picker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListRead {
    pub statement: Statement,
    /// The most rows that it may read.
    pub most_rows_read: u64,
    /// The most entries that a list of the language has.
    pub most_entries: usize,
    /// The labels of its rows, in the order of their numbers from 1.
    pub names: Vec<String>,
    /// What each entry has beside its row.
    pub beside: Labels,
    /// The labels that the name has whatever is stored.
    pub own: Vec<&'static str>,
    /// A text that stands for the lack of a value: it is no value if a
    /// request finds no other.
    pub alone: Option<&'static str>,
}

impl ListRead {
    /// The rows as the picker shows them: label sets; for labels and values
    /// each set is one text.
    pub fn listed(&self, rows: &[Vec<(u8, String)>]) -> Vec<Labels> {
        let pair = |(number, text): &(u8, String)| {
            let name = self.names.get(usize::from(*number).saturating_sub(1));
            let name = name.cloned().unwrap_or_default();
            (name, text.clone())
        };
        let listed = rows.iter().map(|row| {
            let mut labels: Labels = row.iter().map(pair).chain(self.beside.clone()).collect();
            labels.sort();
            labels
        });
        listed.collect()
    }
}

/// A list that reads something, with the labels of its request.
pub struct Listed<'a, Amount: 'static, Value: 'static> {
    pub name: &'static Name<Amount, Value>,
    pub amount: &'static Amount,
    pub filters: Vec<Filter<Value>>,
    pub what: ListedLabels<Value>,
    pub picked: &'a Picked<'a>,
}

/// The labels whose values are listed.
pub enum ListedLabels<Value: 'static> {
    /// The keys behind a beginning.
    Keys,
    One(NamedLabel<Value>),
    /// In the order of their names.
    OfSeries(Vec<NamedLabel<Value>>),
}

/// What `picked` lists, or why it is refused; `None` if the name lacks a
/// label of the request, or one that cannot stand in a filter.
pub fn read<'a, Amount, Value>(
    picked: &'a Picked<'a>,
    registry: &Registry<Amount, Value>,
) -> Result<Option<Listed<'a, Amount, Value>>, LanguageError> {
    known_parameters(picked.parameters)?;
    Ok(listed(picked, registry))
}

fn listed<'a, Amount, Value>(
    picked: &'a Picked<'a>,
    registry: &Registry<Amount, Value>,
) -> Option<Listed<'a, Amount, Value>> {
    let name = registry.name(picked.name)?;
    let filters = picked.filters.iter().map(|matcher| {
        let named = name.in_filter(&matcher.key)?;
        Some((named, matcher.op, matcher.value.clone()))
    });
    let filters = filters.collect::<Option<Vec<Filter<Value>>>>()?;
    let what = match picked.wanted {
        Wanted::Labels => ListedLabels::Keys,
        Wanted::Values(label) => ListedLabels::One(name.in_filter(label)?),
        Wanted::Series => {
            let mut labels = kept_labels(name, KeptLabels::AllBut(&[]), &[], &filters);
            labels.sort_by(|one, other| one.name.cmp(&other.name));
            ListedLabels::OfSeries(labels)
        }
    };
    Some(Listed {
        name,
        amount: name.here.as_ref()?,
        filters,
        what,
        picked,
    })
}

impl Picked<'_> {
    /// The time that is listed, in Unix seconds, the second one not in it.
    pub fn span(&self) -> (u32, u32) {
        let until = self.until.div_euclid(1_000) + i64::from(self.until.rem_euclid(1_000) > 0);
        let from = self.from.div_euclid(1_000).min(until - AT_LEAST);
        let second = |second: i64| second.clamp(0, i64::from(u32::MAX)) as u32;
        (second(from), second(until))
    }

    /// One more than the entries that can be in the answer, which says that
    /// there are more.
    pub fn list_limit(&self, most_entries: usize) -> usize {
        self.at_most.unwrap_or(usize::MAX).min(most_entries) + 1
    }
}

impl<Amount, Value> Name<Amount, Value> {
    /// The label of a filter; `None` for one that cannot stand there.
    fn in_filter(&self, label: &str) -> Option<NamedLabel<Value>> {
        let named = self.label(label)?;
        (named.label.filter == Use::Yes).then_some(named)
    }

    /// The labels that a query can group by, without those that a key
    /// follows.
    pub fn own_labels(&self) -> Vec<&'static str> {
        let labels = self.labels.iter();
        let own = labels.filter(|label| label.by == Use::Yes && !label.is_beginning());
        own.map(|label| label.name).collect()
    }
}

impl<Amount, Value> Registry<Amount, Value> {
    /// The names that are answered, in their order.
    pub fn answered(&self) -> impl Iterator<Item = &'static Name<Amount, Value>> {
        let mut names: Vec<_> = self
            .names
            .iter()
            .filter(|name| name.here.is_some())
            .collect();
        names.sort_by_key(|name| name.name);
        names.into_iter()
    }

    /// Whether the name is answered and has a label that can stand in a
    /// filter.
    pub fn has(&self, name: &str, label: &str) -> bool {
        let mut answered = self.answered();
        answered.any(|row| row.name == name && row.in_filter(label).is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T2 of query plan 5: the time, and the limit.
    #[test]
    fn the_time_that_is_listed() {
        const DECEMBER: i64 = 1_796_083_200;
        const DAY: i64 = 86_400;
        let asked = |from: i64, until: i64, at_most: Option<usize>| Picked {
            name: "",
            filters: &[],
            wanted: Wanted::Labels,
            from,
            until,
            at_most,
            parameters: &[],
        };
        let span = |from: i64, until: i64| asked(from, until, None).span();
        let in_range = |from: i64| {
            let (from, until) = span((DECEMBER - from) * 1_000, DECEMBER * 1_000);
            (i64::from(from) - DECEMBER, i64::from(until) - DECEMBER)
        };
        for (range, from) in [
            (3_600, -31 * DAY),
            (31 * DAY, -31 * DAY),
            (31 * DAY + 1, -31 * DAY - 1),
        ] {
            assert_eq!(in_range(range), (from, 0), "{range}");
        }
        let (always, never) = (i64::MIN / 2_000, i64::MAX / 2_000);
        let second = |time: i64| time as u32;
        for (from, until, expected) in [
            (always, DECEMBER * 1_000, (0, second(DECEMBER))),
            (DECEMBER * 1_000, never, (second(DECEMBER), u32::MAX)),
            (always, never, (0, u32::MAX)),
            (0, 1, (0, 1)),
        ] {
            assert_eq!(span(from, until), expected, "{from}, {until}");
        }
        for (at_most, expected) in [(None, 10_001), (Some(5), 6), (Some(20_000), 10_001)] {
            assert_eq!(asked(0, 0, at_most).list_limit(10_000), expected);
        }
    }
}
