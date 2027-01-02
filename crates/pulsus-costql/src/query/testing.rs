//! Queries as a request's handler has them, for the tests of this folder.

use pulsus_language::form::Asked;
use pulsus_promql::QueryPlan;
use pulsus_promql::parser::Expr;
use pulsus_promql::plan::{DEFAULT_LOOKBACK_MS, PlanParams};

use super::BillTables;
use crate::coverage::ReportedRow;
use crate::coverage::testing::source;

/// 1 December 2026, in Unix milliseconds.
pub const DECEMBER: i64 = 1_796_083_200_000;
pub const DAY: i64 = 86_400_000;

#[derive(Clone, Copy)]
pub struct Times {
    pub start: i64,
    pub end: i64,
    /// 0 for an instant query.
    pub step: i64,
}

impl Times {
    pub fn instant(time: i64) -> Times {
        Times::chart(time, time, 0)
    }

    pub fn chart(start: i64, end: i64, step: i64) -> Times {
        Times { start, end, step }
    }
}

pub fn planned(query: &str, times: Times) -> (Expr, QueryPlan) {
    let expr = pulsus_promql::parse(query).expect("it parses");
    let params = PlanParams {
        start_ms: times.start,
        end_ms: times.end,
        step_ms: times.step,
        lookback_ms: DEFAULT_LOOKBACK_MS,
        experimental_functions: false,
    };
    let plan = pulsus_promql::plan(&expr, params).expect("it is planned");
    (expr, plan)
}

pub fn single() -> BillTables {
    BillTables {
        database: "pulsus".to_owned(),
        cluster: None,
        lines: "focus_rows_CostAndUsage".to_owned(),
        most_series: 10_000,
        most_rows_read: 1_000_000_000,
    }
}

pub fn to_ask<'a>(
    expr: &'a Expr,
    plan: &'a QueryPlan,
    parameters: &'a [(String, String)],
) -> Asked<'a> {
    Asked {
        expr,
        plan,
        parameters,
        tenant: "t1",
        now_ms: DECEMBER,
        most_series: None,
    }
}

/// How far the sources have reported when nothing is held back: one source
/// that is not sent by day, and can have any provider.
pub fn as_they_came() -> Vec<ReportedRow> {
    vec![ReportedRow {
        last_epoch: 12,
        ..source("gcp-main", &["A"], serde_json::json!({}))
    }]
}
