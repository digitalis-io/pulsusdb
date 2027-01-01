//! The fields of a stored line as SQL (issue #873). Not written yet.

use super::super::error::ReadError;
use super::{CompiledStage, RxSource};

/// What one parser makes of a line.
pub(super) struct LineFields {
    /// The (name, value) pairs, in the order of the line.
    pub(super) pairs: String,
}

pub(super) fn fields_of(
    _stage: &CompiledStage,
    _captures: &[RxSource],
) -> Result<LineFields, ReadError> {
    Ok(LineFields {
        pairs: String::new(),
    })
}
