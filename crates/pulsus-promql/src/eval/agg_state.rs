//! Issue #964 part 2: what an `Aggregate` node keeps from one step to the
//! next. A stub until the tests are written.

#![allow(dead_code)]

use crate::plan::{AggOp, Grouping, SelectorSpec};
use crate::value::{FetchedSeries, InstantSample};

/// The ops whose float members fold through `FloatAcc` alone.
pub(super) fn folds(op: AggOp) -> bool {
    matches!(
        op,
        AggOp::Sum
            | AggOp::Avg
            | AggOp::Min
            | AggOp::Max
            | AggOp::Count
            | AggOp::Group
            | AggOp::Stddev
            | AggOp::Stdvar
    )
}

#[derive(Debug, Default)]
pub(super) struct AggNode {}

impl AggNode {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn reduce_selected(
        &mut self,
        _op: AggOp,
        _sel: &SelectorSpec,
        _read: &[FetchedSeries],
        _grouping: Option<&Grouping>,
        _eff_t: i64,
        _lookback_ms: i64,
        _t_ms: i64,
    ) -> Option<Vec<InstantSample>> {
        None
    }

    pub(super) fn reduce(
        &mut self,
        _op: AggOp,
        _vector: &[InstantSample],
        _grouping: Option<&Grouping>,
    ) -> Option<Vec<InstantSample>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::PlanParams;
    use crate::value::{Labels, Sample};

    /// **T10 (issue #964 part 2)**: a time earlier than the last one reads
    /// from the start of the series again.
    #[test]
    fn p2_t10_an_earlier_time_reads_back() {
        let p = PlanParams {
            start_ms: 0,
            end_ms: 0,
            step_ms: 0,
            lookback_ms: 300_000,
            experimental_functions: false,
        };
        let planned = crate::plan::plan(&crate::parser::parse("m").unwrap(), p).unwrap();
        let sel = &planned.selectors[0];
        let read = vec![FetchedSeries {
            fingerprint: pulsus_model::Fingerprint::from_raw(1),
            metric_name: None,
            labels: Labels::new([("job".to_string(), "a".to_string())]),
            samples: vec![
                Sample::float(0, 1.0),
                Sample::float(30_000, 2.0),
                Sample::float(60_000, 3.0),
            ],
            start_ts: None,
            raw_overlay: None,
        }];
        let mut node = AggNode::default();
        let mut at = |t: i64| {
            node.reduce_selected(AggOp::Sum, sel, &read, None, t, 300_000, t)
                .map(|out| out.iter().map(|s| s.v).collect::<Vec<_>>())
        };
        let got = [at(60_000), at(30_000), at(45_000), at(0)];
        assert_eq!(
            got,
            [
                Some(vec![3.0]),
                Some(vec![2.0]),
                Some(vec![2.0]),
                Some(vec![1.0])
            ]
        );
    }
}
