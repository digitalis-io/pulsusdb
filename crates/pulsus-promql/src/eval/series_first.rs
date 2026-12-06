//! Issue #917: range evaluations computed series by series instead of at
//! each step. Not yet built.

use std::collections::HashMap;

use super::{CancelToken, EvalCaches, EvalData};
use crate::error::PromqlError;
use crate::plan::{PlanExpr, PlanParams, SelectorSpec};
use crate::value::{PushedNode, RangeSeries};

/// The in-process pushed nodes of a range query, by `self_pos`.
pub(super) fn prepare_nodes(
    _root: &PlanExpr,
    _selectors: &[SelectorSpec],
    _data: &EvalData<'_>,
    _p: &PlanParams,
    _caches: &EvalCaches,
) -> Result<HashMap<usize, PushedNode>, PromqlError> {
    Ok(HashMap::new())
}

/// A root range function answered series by series, or `None`.
pub(super) fn root_range(
    _root: &PlanExpr,
    _selectors: &[SelectorSpec],
    _data: &EvalData<'_>,
    _p: &PlanParams,
    _cancel: &CancelToken,
) -> Result<Option<Vec<RangeSeries>>, PromqlError> {
    Ok(None)
}
