//! A line as the `INSERT` sends it: RowBinary, and the list of its columns.

use super::line::Stored;

/// The table the lines go to, without what its distributed form adds.
pub const LINE_TABLE: &str = "focus_rows_CostAndUsage";

/// The columns of a line, in the order [`Encoder::line`] writes them.
pub fn line_columns() -> Vec<&'static str> {
    Vec::new()
}

/// Writes the lines of one batch.
pub struct Encoder;

impl Encoder {
    pub fn new(tenant: &str, source_id: &str, batch_id: (u64, u64)) -> Encoder {
        Encoder
    }

    pub fn line(&self, out: &mut Vec<u8>, row_ordinal: u64, line: &Stored<'_>) {}
}
