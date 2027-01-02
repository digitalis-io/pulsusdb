//! What a language's names and labels are: rows that it gives, and the
//! questions that [`crate::form`] asks of them.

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
    pub name: &'static str,
    pub value: Value,
    pub shown: Shown,
    /// In a filter, in `sum by`, and in `sum without`.
    pub filter: Use,
    pub by: Use,
    pub without: Use,
}

/// A label that can stand everywhere.
pub const fn label<Value>(name: &'static str, value: Value, shown: Shown) -> Label<Value> {
    Label {
        name,
        value,
        shown,
        filter: Use::Yes,
        by: Use::Yes,
        without: Use::Yes,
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
    pub fn label(&self, name: &str) -> Option<&'static Label<Value>> {
        self.labels.iter().find(|label| label.name == name)
    }

    /// Its labels, as a refusal lists them.
    pub(crate) fn label_list(&self) -> String {
        let here = self.labels.iter().filter(|label| label.by != Use::Later);
        here.map(|label| label.name).collect::<Vec<_>>().join(", ")
    }
}
