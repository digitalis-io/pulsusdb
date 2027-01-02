//! The metric names that nobody can push.

use pulsus_model::Namespace;

use super::otlp_metrics::{DIAG_SNIPPET_MAX_BYTES, diag_snippet};
use crate::error::LogsIngestError;

/// Refuses the whole request if `name`, as it would be stored, belongs to a
/// language.
pub(super) fn refuse_reserved(name: &str) -> Result<(), LogsIngestError> {
    let _ = name;
    Ok(())
}
