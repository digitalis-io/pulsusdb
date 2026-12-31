//! The error-origins statement over the error-span table (issue #871).
//! Stubs: the statement is empty and no group is told from another.

use super::graph::{GraphStep, GraphWindow};
use crate::traces::tenant_scope::TenantTerm;

/// What the counts are kept apart by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorGroup {
    Service,
    Operation,
    Kind,
}

/// Each group's name, in a request and in the answer, and its text over an
/// `error_spans` row.
const GROUPS: [(ErrorGroup, &str, &str); 3] = [
    (ErrorGroup::Service, "service", "service"),
    (ErrorGroup::Operation, "operation", "name"),
    (ErrorGroup::Kind, "kind", "kind"),
];

impl ErrorGroup {
    pub fn name(self) -> &'static str {
        GROUPS[self as usize].1
    }
}

/// One request: the window whose error spans are counted, the step, and the
/// groups in the order they were asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorOriginsRequest {
    pub window: GraphWindow,
    pub step: Option<GraphStep>,
    pub by: Vec<ErrorGroup>,
}

impl ErrorOriginsRequest {
    /// The most groups the answer carries, the service graph's cap.
    pub fn group_cap(&self) -> u64 {
        0
    }
}

/// The statement. Stub: empty.
pub fn error_origins_sql(
    _tenant: &TenantTerm,
    _request: &ErrorOriginsRequest,
    _error_spans: &str,
    _max_groups: u64,
) -> String {
    String::new()
}
