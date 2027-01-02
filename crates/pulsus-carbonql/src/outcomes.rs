//! What can become of a read of an account's month, and which of several
//! reads is the last. Both are data here: no other code names an outcome but
//! [`DELIVERED`] and [`UNCHANGED`].

use std::cmp::Ordering;

use serde::{Serialize, Serializer};

/// The outcome of a row that publishes a delivery.
pub const DELIVERED: &str = "delivered";
/// The month was read whole, and its content is the one held.
pub const UNCHANGED: &str = "unchanged";

/// How a statement orders the reads of an account's month, the last one
/// highest: by time; of two at the same time the good one; then by epoch.
pub const ORDER_OF_READS: &str = "read_at, outcome IN ('delivered', 'unchanged'), epoch";

/// What a sender can say of a read that made no delivery.
#[derive(Debug, PartialEq, Eq)]
pub struct Outcome {
    pub name: &'static str,
    /// What is said of a month of which nothing is held.
    pub without_figure: &'static str,
    /// What is said beside a figure, before the day of the first such read;
    /// empty: nothing.
    pub beside_figure: &'static str,
    /// Whether it is told while the cloud has time to publish the month.
    pub is_told_at_once: bool,
    /// Whether its sender may say why, in words of its own.
    pub takes_reason: bool,
}

/// A read that went wrong, told at once, without a reason.
const fn outcome(
    name: &'static str,
    _without_figure: &'static str,
    _beside_figure: &'static str,
) -> Outcome {
    Outcome {
        name,
        without_figure: "",
        beside_figure: "",
        is_told_at_once: true,
        takes_reason: false,
    }
}

/// In the order in which they are told.
pub static OUTCOMES: [Outcome; 9] = [
    // A good read: no words.
    outcome(UNCHANGED, "", ""),
    outcome("denied", "access denied", "access denied"),
    Outcome {
        takes_reason: true,
        ..outcome(
            "read_failed",
            "published, not captured",
            "could not be read",
        )
    },
    outcome(
        "not_whole",
        "not known: the export does not hold the whole account",
        "no whole export",
    ),
    outcome(
        "not_listed",
        "not known: the sign-in does not see it",
        "not seen by the sign-in",
    ),
    outcome(
        "not_in_export",
        "not in the customer's export",
        "not in the customer's export",
    ),
    outcome("gone", "no longer offered by the cloud", ""),
    Outcome {
        is_told_at_once: false,
        ..outcome(
            "empty_answer",
            "not known: the last read returned nothing",
            "reads return nothing",
        )
    },
    Outcome {
        is_told_at_once: false,
        ..outcome(
            "not_yet_published",
            "due, but not yet published",
            "read as not yet published",
        )
    },
];

impl Outcome {
    pub fn named(name: &str) -> Option<&'static Outcome> {
        OUTCOMES.iter().find(|outcome| outcome.name == name)
    }

    /// Whether the read found the month as it is held.
    pub fn is_good(&self) -> bool {
        self.name == UNCHANGED
    }

    fn place(&self) -> Option<usize> {
        OUTCOMES.iter().position(|outcome| outcome == self)
    }
}

impl Ord for Outcome {
    fn cmp(&self, other: &Outcome) -> Ordering {
        self.place().cmp(&other.place())
    }
}

impl PartialOrd for Outcome {
    fn partial_cmp(&self, other: &Outcome) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Serialize for Outcome {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T4: the table of outcomes as it is written down in docs/api.md.
    #[test]
    fn each_outcome_once() {
        let held = OUTCOMES.each_ref().map(|outcome| {
            let Outcome {
                name,
                without_figure,
                beside_figure,
                is_told_at_once,
                takes_reason,
            } = *outcome;
            (
                name,
                without_figure,
                beside_figure,
                is_told_at_once,
                takes_reason,
            )
        });
        let whole = "not known: the export does not hold the whole account";
        let in_export = "not in the customer's export";
        let empty = "not known: the last read returned nothing";
        let late = "due, but not yet published";
        let expected = [
            ("unchanged", "", "", true, false),
            ("denied", "access denied", "access denied", true, false),
            (
                "read_failed",
                "published, not captured",
                "could not be read",
                true,
                true,
            ),
            ("not_whole", whole, "no whole export", true, false),
            (
                "not_listed",
                "not known: the sign-in does not see it",
                "not seen by the sign-in",
                true,
                false,
            ),
            ("not_in_export", in_export, in_export, true, false),
            ("gone", "no longer offered by the cloud", "", true, false),
            ("empty_answer", empty, "reads return nothing", false, false),
            (
                "not_yet_published",
                late,
                "read as not yet published",
                false,
                false,
            ),
        ];
        assert_eq!(held, expected);
        assert_eq!(Outcome::named(DELIVERED), None);
        let good = OUTCOMES.iter().filter(|outcome| outcome.is_good());
        assert_eq!(
            good.map(|outcome| outcome.name).collect::<Vec<_>>(),
            [UNCHANGED]
        );
        let good = format!("outcome IN ('{DELIVERED}', '{UNCHANGED}')");
        assert!(ORDER_OF_READS.contains(&good));
    }
}
