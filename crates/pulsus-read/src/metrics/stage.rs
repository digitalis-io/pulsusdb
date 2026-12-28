//! May an aggregate be worked out in the database, and if not, why.

#[cfg(test)]
use std::collections::HashMap;

#[cfg(test)]
use pulsus_promql::{PlanExpr, PlanParams, SelectorId, plan::for_each_child};

#[cfg(test)]
use super::grouped::{Arm, Operand};
pub use super::grouped::{NodeDecline, PushKind as Stage, PushShape, node_verdicts};

/// What is said of one aggregate of the query.
pub type Verdict = Result<PushShape, Refused>;

/// An aggregate read in: its place in the query (`self_pos`), which
/// `count_values` has none of, and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused {
    pub self_pos: Option<usize>,
    pub why: NodeDecline,
}

#[cfg(test)]
mod tests {
    use super::super::shape::Candidates;
    use super::*;

    const HOUR: i64 = 3_600_000;
    const END: i64 = 1_765_000_800_000;

    fn asked_at(start_ms: i64, step_ms: i64) -> PlanParams {
        PlanParams {
            start_ms,
            end_ms: END,
            step_ms,
            experimental_functions: true,
            lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
        }
    }

    /// What is said of each aggregate of `query`, in written order: the kind
    /// it is worked out as, or why it is read in.
    fn told(query: &str, params: PlanParams, arms: &HashMap<SelectorId, Arm>) -> Vec<String> {
        let expr = pulsus_promql::parse(query).unwrap_or_else(|error| panic!("{query}: {error}"));
        let plan =
            pulsus_promql::plan(&expr, params).unwrap_or_else(|error| panic!("{query}: {error}"));
        node_verdicts(&plan, &plan.params, true, arms)
            .into_iter()
            .map(|verdict| match verdict.map(|node| node.kind) {
                Ok(Stage::Range(_)) => "range".to_string(),
                Ok(Stage::Instant(_)) => "plain".to_string(),
                Ok(Stage::Join(_)) => "join".to_string(),
                Err(refused) => format!("{:?}", refused.why),
            })
            .collect()
    }

    /// The kind of each aggregate's operand under `parent`.
    fn note_operands(parent: &PlanExpr, seen: &mut std::collections::BTreeSet<String>) {
        if let PlanExpr::Aggregate { expr, .. } | PlanExpr::CountValues { expr, .. } = parent {
            let shown = format!("{:?}", Operand::of(expr).leaf);
            let end = shown.find(|letter: char| !letter.is_alphanumeric());
            seen.insert(shown[..end.unwrap_or(shown.len())].to_string());
        }
        for_each_child(parent, &mut |child| note_operands(child, seen));
    }

    /// **T-P8s-1**: each aggregate of a query has one verdict, in written
    /// order, whatever it is over: every kind of expression that can stand
    /// inside one, and one inside another, a function, an operator, a
    /// parameter or a subquery.
    #[test]
    fn t_p8s_1_every_aggregate_has_a_verdict() {
        let mut seen = std::collections::BTreeSet::new();
        for (query, want) in [
            ("sum(m)", &["plain"][..]),
            ("sum(m * 8)", &["plain"]),
            ("sum(rate(m[5m]))", &["range"]),
            ("sum(rate(m[5m]) / rate(n[5m]))", &["join"]),
            // An aggregation no statement computes.
            ("topk(5, m)", &["Aggregation"]),
            ("bottomk(5, rate(m[5m]))", &["Aggregation"]),
            ("limitk(5, m)", &["Aggregation"]),
            ("limit_ratio(0.5, abs(m))", &["Aggregation"]),
            ("quantile(scalar(n), m)", &["Aggregation"]),
            (r#"count_values("v", m)"#, &["Aggregation"]),
            // Over another aggregate: the inner one has its own.
            (
                "topk(5, sum by (i) (rate(m[5m])))",
                &["Aggregation", "range"],
            ),
            ("count(count by (i) (m))", &["Aggregation", "plain"]),
            (
                r#"sum(count_values by (i) ("v", max by (i) (m)))"#,
                &["Aggregation", "Aggregation", "plain"],
            ),
            (
                "quantile(scalar(sum(n)), sum(abs(m)))",
                &["Aggregation", "Function", "plain"],
            ),
            // A range function.
            ("sum(delta(m[5m]))", &["RangeFunction"]),
            ("sum(max_over_time(m[5m]))", &["RangeFunction"]),
            ("sum(quantile_over_time(0.9, m[5m]))", &["RangeFunction"]),
            ("sum(rate(m[5m]) / delta(n[5m]))", &["RangeFunction"]),
            // A function.
            ("sum(abs(m))", &["Function"]),
            ("sum(abs(m) * 8)", &["Function"]),
            ("sum(hour(m))", &["Function"]),
            ("sum(timestamp(m))", &["Function"]),
            ("sum(absent(m))", &["Function"]),
            ("sum(absent_over_time(m[5m]))", &["Function"]),
            ("sum(vector(1))", &["Function"]),
            ("sum(sort(m))", &["Function"]),
            (r#"sum(sort_by_label(m, "i"))"#, &["Function"]),
            (
                r#"sum(label_replace(m, "a", "$1", "i", "(.*)"))"#,
                &["Function"],
            ),
            (r#"sum(label_join(m, "a", "-", "i"))"#, &["Function"]),
            ("sum(histogram_quantile(0.9, m))", &["Function"]),
            (
                r#"sum(histogram_quantiles(m, "q", 0.5, 0.9))"#,
                &["Function"],
            ),
            ("sum(histogram_count(m))", &["Function"]),
            ("sum(histogram_fraction(0, 1, m))", &["Function"]),
            // An operator, or what it stands between.
            ("sum(m % 2)", &["Operator"]),
            ("sum(rate(m[5m]) ^ rate(n[5m]))", &["Operator"]),
            ("sum(m / n)", &["Operator"]),
            ("sum(rate(m[5m]) / n)", &["Operator"]),
            ("sum((rate(m[5m]) / rate(n[5m])) * 100)", &["Operator"]),
            ("sum(m or n)", &["Operator"]),
            ("sum(m unless n)", &["Operator"]),
            ("sum(m / on() group_left sum(n))", &["Operator", "plain"]),
            ("sum(rate(m[5m]) + fill(0) rate(n[5m]))", &["Matching"]),
            // A number not worked out beforehand.
            ("sum(m * time())", &["Parameter"]),
            ("sum(scalar(n) * m)", &["Parameter"]),
            ("sum(m * (2 * pi()))", &["Parameter"]),
            ("sum(m * scalar(max(n)))", &["Parameter", "plain"]),
            // What it is over.
            ("sum(info(m))", &["Selector"]),
            ("sum(rate(m[10m:1m]))", &["Selector"]),
            ("sum(rate(m[5m] anchored))", &["Selector"]),
            ("histogram_count(sum(m))", &["Selector"]),
            (
                "histogram_quantile(0.9, sum by (le) (rate(m[5m])))",
                &["range"],
            ),
            ("sum by (__name__) (rate(m[5m]))", &["NameGrouping"]),
            ("sum by (__name__) (m)", &["plain"]),
            // In a subquery, of each kind of function over a range.
            ("max_over_time(sum(m)[10m:1m])", &["Selector"]),
            ("rate(sum(rate(m[5m]))[10m:1m])", &["Selector"]),
            ("quantile_over_time(0.9, sum(m)[10m:1m])", &["Selector"]),
            ("absent_over_time(sum(m / n)[10m:1m])", &["Operator"]),
            (
                "sum(max_over_time(topk(1, sum(m))[10m:1m]))",
                &["RangeFunction", "Aggregation", "Selector"],
            ),
            // Beside each other, and none.
            ("sum(m) / sum(abs(n))", &["plain", "Function"]),
            ("m / n", &[]),
        ] {
            for params in [asked_at(END - HOUR, 60_000), asked_at(END, 0)] {
                assert_eq!(told(query, params, &HashMap::new()), want, "{query}");
            }
            let expr = pulsus_promql::parse(query).expect("parses");
            let plan = pulsus_promql::plan(&expr, asked_at(END, 0)).expect("plans");
            note_operands(&plan.root, &mut seen);
        }
        // Every kind but the six the parser puts under no aggregate: a
        // number (four of them), a string and a bare range.
        assert_eq!(
            seen.into_iter().collect::<Vec<_>>(),
            [
                "Absent",
                "AbsentOverTime",
                "Aggregate",
                "Binary",
                "CountValues",
                "DateFn",
                "HistogramAccessor",
                "HistogramFraction",
                "HistogramQuantile",
                "HistogramQuantiles",
                "Info",
                "LabelJoin",
                "LabelReplace",
                "MathFn",
                "OverTime",
                "OverTimeParam",
                "RangeFn",
                "Selector",
                "SetOp",
                "Sort",
                "SortByLabel",
                "Timestamp",
                "VectorOf",
            ]
        );
    }

    /// **T-P8s-2**: a plain metric read at a level for one point is read in,
    /// `LevelPoint`; for more, pinned by an `@` over a range, raw, or
    /// under a range function, it is not.
    #[test]
    fn t_p8s_2_a_level_for_one_point_is_read_in() {
        let level = Arm::Level(super::super::rollup::Route {
            level: 0,
            res_ms: 60_000,
            table: "metric_samples_60s".to_string(),
            use_: pulsus_promql::RollupUse::Last,
        });
        let at_level = HashMap::from([(0, level)]);
        let one_step = asked_at(END, 60_000);
        let two_steps = asked_at(END - 60_000, 60_000);
        for (query, params, arms, want) in [
            ("sum(m)", asked_at(END, 0), &at_level, "LevelPoint"),
            ("max(m * 8)", asked_at(END, 0), &at_level, "LevelPoint"),
            ("sum(m)", one_step, &at_level, "LevelPoint"),
            ("sum(m)", two_steps, &at_level, "plain"),
            (
                "sum(m @ end())",
                asked_at(END - HOUR, 60_000),
                &at_level,
                "plain",
            ),
            ("sum(m @ end())", asked_at(END, 0), &at_level, "LevelPoint"),
            ("sum(rate(m[5m]))", asked_at(END, 0), &at_level, "range"),
            ("sum(m)", asked_at(END, 0), &HashMap::new(), "plain"),
        ] {
            assert_eq!(told(query, params, arms), [want], "{query} {params:?}");
        }
        assert_eq!(
            told("count(count by (i) (m))", one_step, &at_level),
            ["Aggregation", "LevelPoint"]
        );
    }

    /// **T-P8s-3**: a node is found by its place in the query, accepted or
    /// declined, and only the accepted ones are kept for the read.
    #[test]
    fn t_p8s_3_a_verdict_is_found_by_its_place() {
        let params = asked_at(END - HOUR, 60_000);
        let expr =
            pulsus_promql::parse(r#"count_values("v", m) + topk(5, sum(m))"#).expect("parses");
        let plan = pulsus_promql::plan(&expr, params).expect("plans");
        let mut candidates =
            Candidates::new(node_verdicts(&plan, &plan.params, true, &HashMap::new()));
        assert_eq!(
            candidates.refusal(23),
            Some(NodeDecline::Aggregation),
            "topk"
        );
        assert_eq!(candidates.refusal(31), None, "sum");
        assert_eq!(candidates.refusal(0), None, "count_values has no place");
        let places: Vec<usize> = candidates.nodes().map(|node| node.self_pos).collect();
        assert_eq!(places, [31]);
        candidates.keep_accepted();
        assert_eq!(candidates.declined().count(), 0);
        assert_eq!(candidates.nodes().count(), 1);
    }
}
