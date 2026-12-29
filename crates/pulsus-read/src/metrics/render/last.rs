//! Issue #989 step P8a2: the leaf of a plain metric.

#[cfg(test)]
mod tests {
    use super::super::super::grouped::{JoinOp, Phi, RangeAggOp, ScalarStep, ScalarSteps};
    use super::super::grouped::range_agg_expression;
    use super::super::stages::NODE_HISTOGRAMS;

    /// The step of a stretch of a group's only series.
    const WHOLE: u32 = u32::MAX;

    /// What a statement reads, and at how many steps.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum At {
        Raw(u32),
        /// At a level, its built point read or not.
        Level(u32, bool),
    }

    /// The statement of `op` over a plain metric of the tenant `org`.
    fn sql(_org: &'static str, _at: At, _op: RangeAggOp, _steps: &ScalarSteps) -> String {
        String::new()
    }

    /// One selector's part of a statement: the series of the table `list`,
    /// each numbered by the text `number`, those that `alone` tells given by
    /// their stretches.
    struct LeafCase<'t> {
        list: super::super::names::TableName,
        number: &'t str,
        alone: Option<&'t str>,
    }

    /// The rows of that part alone, read as `at` says.
    fn leaf_rows(_at: At, case: LeafCase<'_>) -> String {
        format!("{} {} {:?}", case.list.as_str(), case.number, case.alone)
    }

    /// `(m > 0.01) * 8`.
    fn numbers() -> ScalarSteps {
        let step = |op, number| ScalarStep {
            op,
            number,
            number_on_left: false,
            bool_modifier: false,
            drops_name: false,
        };
        ScalarSteps::of(vec![step(JoinOp::Gt, 0.01), step(JoinOp::Mul, 8.)])
    }

    const FORMS: [At; 5] = [
        At::Raw(10),
        At::Raw(1),
        At::Level(10, true),
        At::Level(10, false),
        At::Level(1, false),
    ];

    /// **T-P8a2-1**: the statements over a plain metric are the committed
    /// ones: `sum`, `max` and `count`, without and with numbers inside, raw
    /// and at a level, at ten steps and at one.
    #[test]
    fn t_p8a2_1_the_statements_are_the_committed_ones() {
        let mut got = String::new();
        for (name, steps) in [("", ScalarSteps::NONE), (" with numbers", numbers())] {
            for op in [RangeAggOp::Sum, RangeAggOp::Max, RangeAggOp::Count] {
                for at in FORMS {
                    let text = sql("", at, op, &steps);
                    got.push_str(&format!("-- {op:?}{name} {at:?}\n{text}\n"));
                }
            }
        }
        if let Ok(path) = std::env::var("P8A2_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p8a2_last_reading.txt");
        assert_eq!(got.matches("\n-- ").count() + 1, 30);
        assert_eq!(got, want, "T-P8a2-1: the statements' texts");
    }

    /// **T-P8a2-2**: the other six aggregations differ from those three in
    /// what is read from the gathered members alone, and a tenant in its own
    /// name alone.
    #[test]
    fn t_p8a2_2_an_aggregation_changes_what_is_gathered_alone() {
        let phi = Phi::of(0.9).expect("a quantile");
        for at in FORMS {
            for steps in [ScalarSteps::NONE, numbers()] {
                let text = |op| sql("", at, op, &steps);
                assert!(text(RangeAggOp::Sum).contains("FROM ids_lhs"), "{at:?}");
                let own = |op| {
                    range_agg_expression(op)
                        .strip_suffix(" AS agg")
                        .expect("it names agg")
                        .to_string()
                };
                for op in [
                    RangeAggOp::Avg,
                    RangeAggOp::Stddev,
                    RangeAggOp::Stdvar,
                    RangeAggOp::Quantile(phi),
                ] {
                    let of_sum = text(RangeAggOp::Sum).replace(&own(RangeAggOp::Sum), &own(op));
                    assert_eq!(text(op), of_sum, "{op:?} {at:?}");
                }
                let of_max = text(RangeAggOp::Max).replace("maxIf(v,", "minIf(v,");
                assert_eq!(text(RangeAggOp::Min), of_max, "min {at:?}");
                let of_count =
                    text(RangeAggOp::Count).replace("  toFloat64(vs) AS", "  toFloat64(1) AS");
                assert_eq!(text(RangeAggOp::Group), of_count, "group {at:?}");
                for op in [RangeAggOp::Sum, RangeAggOp::Max, RangeAggOp::Count] {
                    let named = sql("t2", at, op, &steps);
                    // The rows that say how far a level is built have no tenant.
                    let own_rows = named.replace("kind = 1 AND org_id = ''", "");
                    assert!(!own_rows.contains("org_id = ''"), "{op:?} {at:?}: {named}");
                    assert_eq!(named.replace("'t2'", "''"), text(op), "{op:?} {at:?}");
                }
            }
        }
    }

    /// **T-P8a2-3**: the choice of a statement is by the grid and the arm: one
    /// step takes the last reading by `argMax` and keeps no stretches, more
    /// steps take it by the reading after it.
    #[test]
    fn t_p8a2_3_the_grid_chooses_how_the_last_reading_is_found() {
        for (points, one) in [(1, true), (2, false)] {
            for at in [At::Raw(points), At::Level(points, true)] {
                let text = sql("", at, RangeAggOp::Sum, &ScalarSteps::NONE);
                assert_eq!(text.contains("argMax((ts, y, stale"), one, "{at:?}");
                assert_eq!(text.contains("leadInFrame("), !one, "{at:?}");
                assert_eq!(text.contains("AS piece"), !one, "{at:?}");
                assert_eq!(text.contains(" AS sizes"), !one, "{at:?}");
            }
        }
    }

    /// **T-P8a2-4**: the leaf alone, for a reader that needs each series at
    /// each step, is the fold's leaf but for a group's only series, and reads
    /// the series of the side it is of.
    #[test]
    fn t_p8a2_4_the_leaf_alone_is_the_folds() {
        use super::super::names::TableName::{Lhs, Rhs};
        for at in FORMS {
            let of = |list, number, alone| {
                let case = LeafCase {
                    list,
                    number,
                    alone,
                };
                leaf_rows(at, case)
            };
            let all = of(Lhs, "FIRST AS sn", None);
            let some = of(Lhs, "FIRST AS sn", Some("ALONE"));
            assert!(!all.contains(&WHOLE.to_string()), "{all}");
            assert!(some.contains(&WHOLE.to_string()), "{some}");
            for text in [&all, &some] {
                let columns = text.split_once("\nFROM").expect("a FROM").0;
                let mut after = 0;
                for column in [" AS num,", " AS v,", " AS step,", " AS ord"] {
                    let place = columns.find(column).expect(column);
                    assert!(place >= after, "{columns}");
                    after = place;
                }
            }
            let every = "range(from_step, to_step)";
            let whole = format!("ALONE, [toUInt32({WHOLE})]");
            let histogram = format!("is_hist, [toUInt32(grid_n + {NODE_HISTOGRAMS})]");
            let built = "sn = 0, [toUInt32(grid_n)]";
            let as_all = some
                .replace(&format!("multiIf({histogram}, {whole}"), &format!("if({histogram}"))
                .replace(&format!("multiIf({built}, {whole}"), &format!("if({built}"))
                .replace(&format!("if({whole}, {every})"), every)
                .replace(
                    &format!(
                        "if(step < {WHOLE}, toUInt64(sn), bitShiftLeft(toUInt64(from_step), 32) + to_step)"
                    ),
                    "toUInt64(sn)",
                );
            assert_eq!(as_all, all, "{at:?}");
            let second = of(Rhs, "SECOND AS sn", None);
            let want = all
                .replace("ids_lhs", "ids_rhs")
                .replace("FIRST AS sn", "SECOND AS sn");
            assert_ne!(second, all);
            assert_eq!(second, want, "{at:?}");
        }
    }
}
