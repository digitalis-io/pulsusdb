//! What `compare` keeps of the values it finds, and in which order (issue
//! #873): the same for every signal. A signal's own module writes the rows
//! this text stands over, with a column `gap`; the row of the totals has one
//! above every share.

/// The label that tells which side a series of the answer is about, and its
/// two values in the order of the series.
pub(crate) const META_TYPE: &str = "__meta_type";
pub(crate) const SIDES: [&str; 2] = ["selection", "baseline"];

/// The smallest gap between the two shares of a value that is kept.
const KEPT_GAP: f64 = 0.01;
/// The most values kept of one label.
const VALUES_OF_A_LABEL: u32 = 10;
/// The most values kept in all.
const VALUES_IN_ALL: u32 = 100;
/// The decimals a gap is rounded to before it is compared, so that a value
/// just at the limit does not depend on how its two shares were rounded.
const GAP_DECIMALS: u32 = 9;

/// How far apart two shares are, as SQL over the two expressions.
pub(crate) fn gap(selected: &str, others: &str) -> String {
    format!("round(abs({selected} - {others}), {GAP_DECIMALS})")
}

/// The rows that are kept, each with its `place`: the widest gap first, and
/// what `tie` orders by where two are as wide. `rows` have a `gap`, and
/// `label` tells the label of each. With a `step` every step is ranked by
/// itself. The row of the totals has the place 0.
pub(crate) fn ranked(rows: &str, label: &str, tie: &str, step: Option<&str>) -> String {
    let (partition, step) = match step {
        Some(step) => (format!("PARTITION BY {step} "), format!("{step}, ")),
        None => (String::new(), String::new()),
    };
    format!(
        "\
SELECT * FROM (
  SELECT *, row_number() OVER ({partition}ORDER BY gap DESC, {tie}) - 1 AS place
  FROM (
    SELECT * FROM (
{rows}
    )
    WHERE gap >= {KEPT_GAP}
    ORDER BY gap DESC, {tie}
    LIMIT {VALUES_OF_A_LABEL} BY {step}{label}
  )
)
WHERE place <= {VALUES_IN_ALL}"
    )
}
