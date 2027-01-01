//! What `compare` keeps of the values it finds, and in which order (issue
//! #873): the same for every signal. A signal's own module writes the rows
//! this text stands over, with the columns `label`, `value` and `gap`; the
//! row of the totals has the empty label and a `gap` above every share.

/// The smallest gap between the two shares of a value that is kept.
const KEPT_GAP: f64 = 0.01;
/// The most values kept of one label.
const VALUES_OF_A_LABEL: u32 = 10;
/// The most values kept in all.
const VALUES_IN_ALL: u32 = 100;
/// The decimals a gap is rounded to before it is compared, so that a value
/// just at the limit does not depend on how its two shares were rounded.
const GAP_DECIMALS: u32 = 9;

/// The order of the answer: the widest gap first.
pub(crate) const VALUE_ORDER: &str = "gap DESC, label, value";

/// How far apart two shares are, as SQL over the two expressions.
pub(crate) fn gap(selected: &str, others: &str) -> String {
    format!("round(abs({selected} - {others}), {GAP_DECIMALS})")
}

/// The clauses that keep the values with the widest gaps, and with them the
/// row of the totals.
pub(crate) fn kept_values() -> String {
    format!(
        "WHERE gap >= {KEPT_GAP}\nORDER BY {VALUE_ORDER}\nLIMIT {VALUES_OF_A_LABEL} BY label\nLIMIT {}",
        VALUES_IN_ALL + 1
    )
}
