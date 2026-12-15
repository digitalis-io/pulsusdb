//! Issue #989 step 2.1: stage R, each selector's level route decided once.

use pulsus_promql::{PlanParams, SelectorSpec};

use super::grouped::Arm;
use super::rollup::Levels;

/// Memo for one stage R call: `rollup::route` is asked at most once per input.
pub(crate) struct Routes<'l> {
    #[allow(dead_code)]
    levels: &'l Levels,
}

impl<'l> Routes<'l> {
    pub(crate) fn new(levels: &'l Levels) -> Self {
        Routes { levels }
    }
}

/// Request-grid path, one selector: its arm, and its range rounded in
/// place (D6) when it is a counter that misses.
pub(super) fn select(
    _routes: &mut Routes<'_>,
    _sel: &mut SelectorSpec,
    _p: &PlanParams,
    _res: i64,
) -> Arm {
    Arm::Raw
}
