//! What a carbon name and a label of one is. Both are rows here, and no other
//! code compares a name or a label with a text.

use pulsus_language::error::Code;
use pulsus_language::registry::{self, Registry, Shown, Use, label};

use crate::reader::Project;

/// What a name asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Amount {
    /// The kilograms of the deliveries.
    Emissions,
    /// The state of each account's month.
    Coverage,
}

/// A label, and what a statement reads it from.
#[derive(Debug, PartialEq, Eq)]
pub struct Column {
    pub label: &'static str,
    /// Of the rows of a delivery.
    pub(super) text: &'static str,
}

pub static PROVIDER: Column = Column {
    label: "provider",
    text: "provider",
};
pub static BILLING_ACCOUNT: Column = Column {
    label: "billing_account",
    text: "billing_account_id",
};
pub static USAGE_MONTH: Column = Column {
    label: "usage_month",
    text: "formatDateTime(usage_month, '%Y-%m')",
};

/// What a label says of an account's month.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Told {
    Provider,
    BillingAccount,
    SubAccount,
    Month,
    State,
    Reason,
}

/// Where a label's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Column(&'static Column),
    Told(Told),
}

/// `None` for a label that every series has, and for one that is not answered
/// yet.
pub type Value = Option<Source>;
pub type Name = registry::Name<Amount, Value>;
pub type Label = registry::Label<Value>;
pub type NamedLabel = registry::NamedLabel<Value>;

/// The names and labels that can be asked for.
pub static CARBON: Registry<Amount, Value> = Registry {
    prefix: "carbonql:",
    noun: "carbon name",
    unknown: Code::UnknownCarbonName,
    names: &[
        name("carbonql:emissions", Some(Amount::Emissions)),
        name("carbonql:restatement", None),
        Name {
            labels: LABELS_OF_COVERAGE,
            has_own_labels: true,
            ..name("carbonql:coverage", Some(Amount::Coverage))
        },
        name("carbonql:method_info", None),
        name("carbonql:spend", None),
        name("carbonql:list_spend", None),
        name("carbonql:consumed_quantity", None),
    ],
};

/// The clouds report whole months, so there is one value for a range.
const fn name(name: &'static str, here: Option<Amount>) -> Name {
    Name {
        name,
        here,
        chart: Some("ask for it with an instant query"),
        moved: Some("the time range picks the months"),
        picked: "months",
        labels: LABELS,
        has_own_labels: false,
    }
}

const IN_NO_FILTER: Use = Use::Never(Code::InvalidContext, "cannot stand in a filter");
const OF_DIFFERENT_KINDS: Use =
    Use::Never(Code::UnitMismatch, "would add figures of different kinds");

const fn later(name: &'static str) -> Label {
    Label {
        filter: Use::Later,
        by: Use::Later,
        without: Use::Later,
        ..label(name, None, Shown::Named)
    }
}

const fn of_column(column: &'static Column, shown: Shown) -> Label {
    label(column.label, Some(Source::Column(column)), shown)
}

const fn telling(name: &'static str, told: Told, shown: Shown) -> Label {
    label(name, Some(Source::Told(told)), shown)
}

static LABELS: &[Label] = &[
    of_column(&PROVIDER, Shown::Default),
    of_column(&BILLING_ACCOUNT, Shown::Default),
    Label {
        filter: IN_NO_FILTER,
        ..of_column(&USAGE_MONTH, Shown::Named)
    },
    Label {
        without: Use::Never(Code::UnitMismatch, "would add figures on different bases"),
        ..label(BASIS, None, Shown::Always)
    },
    Label {
        without: OF_DIFFERENT_KINDS,
        ..label(KIND, None, Shown::Always)
    },
    Label {
        filter: IN_NO_FILTER,
        without: OF_DIFFERENT_KINDS,
        ..label(MONTHS, None, Shown::Always)
    },
    later("cloud_service"),
    later("region"),
    later(SUB_ACCOUNT),
    later("scope"),
    later("team"),
];

/// Those of the accounts' months, in the order in which a refusal lists them.
static LABELS_OF_COVERAGE: &[Label] = &[
    telling(PROVIDER.label, Told::Provider, Shown::Default),
    telling(BILLING_ACCOUNT.label, Told::BillingAccount, Shown::Default),
    telling(SUB_ACCOUNT, Told::SubAccount, Shown::Named),
    Label {
        filter: IN_NO_FILTER,
        ..telling(USAGE_MONTH.label, Told::Month, Shown::Named)
    },
    telling(STATE, Told::State, Shown::Default),
    telling(REASON, Told::Reason, Shown::Default),
    Label {
        filter: IN_NO_FILTER,
        without: Use::Never(
            Code::UnitMismatch,
            "would count an account once for each month",
        ),
        ..telling(MONTHS, Told::Month, Shown::Always)
    },
];

/// A project, or an account inside a billing account, as its label has it: by
/// its ID, or by its number if the cloud gives no ID.
pub fn project_label((id, number): &Project) -> String {
    match id.as_str() {
        "" => format!("(id gone, number {number})"),
        id => id.to_owned(),
    }
}

pub const SUB_ACCOUNT: &str = "sub_account";
pub const STATE: &str = "state";
pub const REASON: &str = "reason";

pub const BASIS: &str = "basis";
pub const KIND: &str = "kind";
pub const MONTHS: &str = "months";
/// The one value of [`KIND`]: nothing bought to make up for emissions is
/// subtracted.
pub const REPORTED_GROSS: &str = "reported_gross";

#[cfg(test)]
mod tests {
    use super::*;

    /// T1.
    #[test]
    fn names_and_labels() {
        let names: Vec<_> = CARBON
            .names
            .iter()
            .map(|name| (name.name, name.here.is_some()))
            .collect();
        assert_eq!(
            names,
            [
                ("carbonql:emissions", true),
                ("carbonql:restatement", false),
                ("carbonql:coverage", true),
                ("carbonql:method_info", false),
                ("carbonql:spend", false),
                ("carbonql:list_spend", false),
                ("carbonql:consumed_quantity", false),
            ]
        );
        let place_of = |place: &Use| match place {
            Use::Yes => "yes",
            Use::Later => "later",
            Use::Never(code, _) => code.name(),
        };
        type Row = (&'static str, Shown, [&'static str; 3], Option<&'static str>);
        let rows = |labels: &'static [Label]| -> Vec<Row> {
            let row = |label: &'static Label| {
                let places = [&label.filter, &label.by, &label.without].map(place_of);
                let text = match label.value {
                    Some(Source::Column(column)) => Some(column.text),
                    _ => None,
                };
                (label.name, label.shown, places, text)
            };
            labels.iter().map(row).collect()
        };
        let labels = rows(LABELS);
        let everywhere = ["yes"; 3];
        let later = ["later"; 3];
        let month = "formatDateTime(usage_month, '%Y-%m')";
        assert_eq!(
            labels,
            [
                ("provider", Shown::Default, everywhere, Some("provider")),
                (
                    "billing_account",
                    Shown::Default,
                    everywhere,
                    Some("billing_account_id")
                ),
                (
                    "usage_month",
                    Shown::Named,
                    ["INVALID_CONTEXT", "yes", "yes"],
                    Some(month)
                ),
                (
                    "basis",
                    Shown::Always,
                    ["yes", "yes", "UNIT_MISMATCH"],
                    None
                ),
                ("kind", Shown::Always, ["yes", "yes", "UNIT_MISMATCH"], None),
                (
                    "months",
                    Shown::Always,
                    ["INVALID_CONTEXT", "yes", "UNIT_MISMATCH"],
                    None
                ),
                ("cloud_service", Shown::Named, later, None),
                ("region", Shown::Named, later, None),
                ("sub_account", Shown::Named, later, None),
                ("scope", Shown::Named, later, None),
                ("team", Shown::Named, later, None),
            ]
        );
        let months = ["INVALID_CONTEXT", "yes", "yes"];
        assert_eq!(
            rows(LABELS_OF_COVERAGE),
            [
                ("provider", Shown::Default, everywhere, None),
                ("billing_account", Shown::Default, everywhere, None),
                ("sub_account", Shown::Named, everywhere, None),
                ("usage_month", Shown::Named, months, None),
                ("state", Shown::Default, everywhere, None),
                ("reason", Shown::Default, everywhere, None),
                (
                    "months",
                    Shown::Always,
                    ["INVALID_CONTEXT", "yes", "UNIT_MISMATCH"],
                    None
                ),
            ]
        );
    }
}
