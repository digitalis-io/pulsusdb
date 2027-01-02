//! What a carbon name and a label of one is. Both are rows here, and no other
//! code compares a name or a label with a text.

use pulsus_language::error::Code;
use pulsus_language::registry::{self, Registry, Shown, Use, label};
use pulsus_model::Namespace;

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

/// Whether a label is read from the rows: `None` for one that every series
/// has, and for one that is not answered yet.
pub type Value = Option<&'static Column>;
pub type Name = registry::Name<(), Value>;
pub type Label = registry::Label<Value>;

/// The names and labels that can be asked for.
pub static CARBON: Registry<(), Value> = Registry {
    prefix: Namespace::Carbon.prefix(),
    noun: "carbon name",
    unknown: Code::UnknownCarbonName,
    names: &[
        name("carbonql:emissions", Some(())),
        name("carbonql:restatement", None),
        name("carbonql:coverage", None),
        name("carbonql:method_info", None),
        name("carbonql:spend", None),
        name("carbonql:list_spend", None),
        name("carbonql:consumed_quantity", None),
    ],
};

/// The clouds report whole months, so there is one value for a range.
const fn name(name: &'static str, here: Option<()>) -> Name {
    Name {
        name,
        here,
        chart: Some("ask for it with an instant query"),
        moved: Some("the time range picks the months"),
        picked: "months",
        help: "",
        labels: LABELS,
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

static LABELS: &[Label] = &[
    label(PROVIDER.label, Some(&PROVIDER), Shown::Default),
    label(
        BILLING_ACCOUNT.label,
        Some(&BILLING_ACCOUNT),
        Shown::Default,
    ),
    Label {
        filter: IN_NO_FILTER,
        ..label(USAGE_MONTH.label, Some(&USAGE_MONTH), Shown::Named)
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
    later("sub_account"),
    later("scope"),
    later("team"),
];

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
                ("carbonql:coverage", false),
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
        let labels: Vec<_> = LABELS
            .iter()
            .map(|label| {
                let places = [&label.filter, &label.by, &label.without].map(place_of);
                let text = label.value.map(|column| column.text);
                (label.name, label.shown, places, text)
            })
            .collect();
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
    }
}
