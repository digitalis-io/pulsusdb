//! The labels by which the figures can be grouped.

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

pub const BASIS: &str = "basis";
pub const KIND: &str = "kind";
pub const MONTHS: &str = "months";
/// The one value of [`KIND`]: nothing bought to make up for emissions is
/// subtracted.
pub const REPORTED_GROSS: &str = "reported_gross";
