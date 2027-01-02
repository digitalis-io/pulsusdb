//! What a language's names and labels are: rows that it gives, and the
//! questions that [`crate::form`] asks of them.

use std::sync::LazyLock;

use regex::Regex;

use crate::error::Code;

/// The names of a language. `Amount` is what it reads for a name, `Value`
/// where it finds a label's value: both are the language's own, and nothing
/// here looks into them.
#[derive(Debug)]
pub struct Registry<Amount: 'static, Value: 'static> {
    /// What every name begins with.
    pub prefix: &'static str,
    /// What a refusal calls one of them, as in "cost name".
    pub noun: &'static str,
    /// The code for a text that begins like a name and is none.
    pub unknown: Code,
    pub names: &'static [Name<Amount, Value>],
}

#[derive(Debug, PartialEq, Eq)]
pub struct Name<Amount: 'static, Value: 'static> {
    /// With a colon at its end, the beginning of names.
    pub name: &'static str,
    /// `None`: this server does not answer it yet.
    pub here: Option<Amount>,
    /// Why it has no chart; `None`: it has one.
    pub chart: Option<&'static str>,
    /// Why it cannot be moved by `offset` and `@`; `None`: it can.
    pub moved: Option<&'static str>,
    /// What the time range picks, as in "charges".
    pub picked: &'static str,
    /// What it is, in one sentence.
    pub help: &'static str,
    pub labels: &'static [Label<Value>],
}

/// When a series has a label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shown {
    /// Without a grouping.
    Default,
    /// When a filter or a grouping names it.
    Named,
    Always,
}

/// Whether a label can stand in a place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Use {
    Yes,
    Later,
    /// The code, and what follows the label in the text.
    Never(Code, &'static str),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Label<Value: 'static> {
    /// With a colon at its end, the beginning of labels: a key follows. The
    /// empty text begins every plain label that has no row of its own.
    pub name: &'static str,
    /// How a refusal tells of it, after the names of the others.
    pub told: Option<&'static str>,
    pub value: Value,
    pub shown: Shown,
    /// In a filter, in `sum by`, and in `sum without`.
    pub filter: Use,
    pub by: Use,
    pub without: Use,
    /// The beginnings that come along with the same key.
    pub beside: &'static [&'static str],
}

/// A label as a query names it.
#[derive(Debug, PartialEq, Eq)]
pub struct NamedLabel<Value: 'static> {
    pub label: &'static Label<Value>,
    pub name: String,
}

/// A label that can stand everywhere.
pub const fn label<Value>(name: &'static str, value: Value, shown: Shown) -> Label<Value> {
    Label {
        name,
        told: None,
        value,
        shown,
        filter: Use::Yes,
        by: Use::Yes,
        without: Use::Yes,
        beside: &[],
    }
}

/// The pattern of a plain label, which a metric could have too.
pub const PLAIN: &str = "^[a-z][a-z0-9_]*$";

/// Whether `label` has the form of [`PLAIN`].
pub fn is_plain(label: &str) -> bool {
    static IS_PLAIN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(PLAIN).expect("the pattern is valid"));
    IS_PLAIN.is_match(label)
}

impl<Value> Label<Value> {
    pub(crate) fn is_beginning(&self) -> bool {
        self.name.is_empty() || self.name.ends_with(':')
    }

    /// Whether a query means it by `name`. A beginning alone is no label.
    fn is_named(&self, name: &str) -> bool {
        match name.strip_prefix(self.name) {
            Some(key) if self.name.is_empty() => is_plain(key),
            Some(key) => key.is_empty() != self.is_beginning(),
            None => false,
        }
    }

    /// As a refusal lists it.
    fn listed(&self) -> String {
        let key = if self.is_beginning() { "<key>" } else { "" };
        format!("{}{key}", self.name)
    }

    /// By the name of its row, for one that is not a beginning.
    pub fn named(&'static self) -> NamedLabel<Value> {
        NamedLabel {
            label: self,
            name: self.name.to_owned(),
        }
    }
}

impl<Value> Clone for NamedLabel<Value> {
    fn clone(&self) -> Self {
        NamedLabel {
            label: self.label,
            name: self.name.clone(),
        }
    }
}

impl<Value> NamedLabel<Value> {
    /// What follows the beginning.
    pub fn key(&self) -> &str {
        self.name.strip_prefix(self.label.name).unwrap_or_default()
    }
}

impl<Amount, Value> Registry<Amount, Value> {
    pub fn name(&self, name: &str) -> Option<&'static Name<Amount, Value>> {
        let is_it = |row: &&Name<Amount, Value>| {
            row.name == name || (row.name.ends_with(':') && name.starts_with(row.name))
        };
        self.names.iter().find(is_it)
    }

    /// The names that are answered, as a refusal lists them.
    pub(crate) fn list(&self) -> String {
        let here = self.names.iter().filter(|name| name.here.is_some());
        here.map(|name| name.name).collect::<Vec<_>>().join(", ")
    }
}

impl<Amount, Value> Name<Amount, Value> {
    pub fn label(&self, name: &str) -> Option<NamedLabel<Value>> {
        let named = self.labels.iter().filter(|label| label.is_named(name));
        // The empty beginning counts only where no other row does.
        let label = named.min_by_key(|label| label.name.is_empty())?;
        Some(NamedLabel {
            label,
            name: name.to_owned(),
        })
    }

    /// `named`, and the labels that come along with it.
    pub(crate) fn with_beside(
        &self,
        named: &NamedLabel<Value>,
    ) -> impl Iterator<Item = NamedLabel<Value>> {
        let beside = named.label.beside.iter();
        let beside = beside.filter_map(|begins| self.label(&format!("{begins}{}", named.key())));
        std::iter::once(named.clone()).chain(beside)
    }

    /// Its labels, as a refusal lists them.
    pub(crate) fn label_list(&self) -> String {
        let here = self.labels.iter().filter(|label| label.by != Use::Later);
        let (told, named): (Vec<_>, Vec<_>) = here.partition(|label| label.told.is_some());
        let named: Vec<String> = named.into_iter().map(Label::listed).collect();
        let told = told.iter().filter_map(|label| label.told);
        let told: String = told.map(|told| format!(" and {told}")).collect();
        named.join(", ") + &told
    }
}
