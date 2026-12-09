//! Issue #964 part 3a: what a vector-matching node keeps from one step to
//! the next. Stub: today's code, so the tests compile and fail by assertion.

#![allow(dead_code)]

use crate::plan::{Matching, SetOp};
use crate::value::InstantSample;

#[derive(Debug, Default)]
pub(super) struct MatchNode;

impl MatchNode {
    /// `binop::set_op`, for a node whose signature depends only on its
    /// label sets.
    pub(super) fn set_op(
        &mut self,
        op: SetOp,
        matching: &Matching,
        lhs: &[InstantSample],
        rhs: &[InstantSample],
    ) -> Vec<InstantSample> {
        super::binop::set_op(op, matching, lhs, rhs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eval::tests::alloc_meter;
    use crate::value::Labels;

    fn samples(pods: std::ops::Range<u32>) -> Vec<InstantSample> {
        pods.map(|j| InstantSample {
            labels: Labels::new([("pod".to_string(), format!("p{j}"))]),
            metric_name: None,
            drop_name: false,
            t_ms: 0,
            v: 1.0,
            h: None,
        })
        .collect()
    }

    /// **P3a-T14**: `or` builds its answer in one vector: the left side's
    /// copy and one growth, 2 allocations, once the signatures are kept.
    #[test]
    fn p3a_t14_or_builds_one_vector() {
        let (lhs, rhs) = (samples(0..1_000), samples(1_000..2_000));
        let on_pod = Matching {
            on: true,
            labels: vec!["pod".to_string()],
        };
        let mut node = MatchNode::default();
        node.set_op(SetOp::Or, &on_pod, &lhs, &rhs);
        let before = alloc_meter::allocs();
        let out = node.set_op(SetOp::Or, &on_pod, &lhs, &rhs);
        let made = alloc_meter::allocs() - before;
        assert_eq!(out.len(), 2_000);
        assert_eq!(made, 2, "{made} allocations");
    }
}
