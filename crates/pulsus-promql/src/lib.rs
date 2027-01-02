//! PromQL planner and hybrid evaluation engine. See docs/architecture.md
//! §5.1. Pure — no I/O, no ClickHouse; `pulsus-read::metrics::exec` is the
//! only crate that resolves/fetches and then calls into this one
//! (`plan` -> `evaluate`).

// Issue #917: the evaluator's tests read gate E1's fixture from its
// example program, which names this crate.
#[cfg(test)]
extern crate self as pulsus_promql;

pub mod annotations;
pub mod error;
pub mod eval;
/// The parsed-expression depth cap (issue #262) — see the module doc
/// for why it exists and `docs/benchmarks/metrics-differential-ledger.md`
/// for the divergence row (moved out of `docs/api.md` §3.5 by issue #461).
pub mod limits;
pub mod math;
mod moments;
pub mod parser;
pub mod plan;
/// The #317 RE2→Rust meaning rewrite, moved verbatim to `pulsus-re2`
/// (issue #328 D1 — a third surface needed it and the direct dependency
/// edge would be a cargo cycle). Re-exported here so no call site
/// churned; the module path is kept because `eval::labels`/`eval::info`
/// and external consumers name `re2_syntax::re2_pattern_to_rust`.
pub mod re2_syntax {
    pub use pulsus_re2::re2_pattern_to_rust;
}
pub mod value;

pub use annotations::{Annotation, AnnotationKind, Annotations, ForcedMonotonicityDetail};
pub use error::PromqlError;
pub use eval::aggregation::{group_key_of, group_order};
pub use eval::{ByteBound, CancelToken, evaluate, evaluate_cancellable};
pub use limits::{MAX_EXPR_DEPTH, MAX_EXPR_OPERATORS};
pub use math::KahanSum;
pub use parser::{parse, parse_metric_selector};
pub use plan::{
    AggOp, BinOp, ChartWindow, DEFAULT_LOOKBACK_MS, FillValues, Group, Grouping, InnerChart,
    KeptLabels, Matching, MathFn, OverTimeFn, OverTimeParamFn, PlanExpr, PlanParams, QueryPlan,
    RangeFn, RollupUse, ScalarFn, SelectorFill, SelectorId, SelectorSpec, SetOp,
    exemplar_selectors, metric_selector, pair_keeps, pair_name, plan, plan_chart, plan_with_charts,
    reads_eval_time, result_has, series_selector,
};
pub use re2_syntax::re2_pattern_to_rust;
pub use value::{
    FetchedSeries, InstantSample, Labels, NodeAnswer, NodeCursor, NodeCursors, Point, PushedNode,
    QueryValue, RangeSeries, RawOverlay, Sample, SeriesData, Span, SpanSeries,
};

/// True iff the (paren-stripped) root of `expr` is a call to `compare`
/// (issue #873), whose answer comes greatest difference first, or to one of
/// the four sort functions (`sort`/`sort_desc`/`sort_by_label`/
/// `sort_by_label_desc`) — issue #68 (M6-05): the server encoder skips
/// its deterministic label re-sort for a sort-rooted **instant** query so
/// the evaluator's value/label order survives on the wire; every other
/// query keeps the label-sorted output.
pub fn expr_is_sort_root(expr: &parser::Expr) -> bool {
    let mut inner = expr;
    while let parser::Expr::Paren(p) = inner {
        inner = &p.expr;
    }
    matches!(
        inner,
        parser::Expr::Call(call) if matches!(
            call.func.name,
            "sort" | "sort_desc" | "sort_by_label" | "sort_by_label_desc" | "compare"
        )
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn crate_compiles() {}

    /// Issue #68: the encoder-ordering gate keys off this predicate —
    /// paren-stripped root only, never a nested sort.
    #[test]
    fn expr_is_sort_root_matches_the_four_sort_functions_at_the_root_only() {
        for query in [
            "sort(up)",
            "sort_desc(up)",
            r#"sort_by_label(up, "job")"#,
            r#"sort_by_label_desc(up, "job")"#,
            "((sort(up)))",
        ] {
            let expr = crate::parse(query).unwrap();
            assert!(super::expr_is_sort_root(&expr), "{query}");
        }
        for query in ["up", "sum(sort(up))", "sort(up) + 0", "abs(up)", "1"] {
            let expr = crate::parse(query).unwrap();
            assert!(!super::expr_is_sort_root(&expr), "{query}");
        }
    }
}
