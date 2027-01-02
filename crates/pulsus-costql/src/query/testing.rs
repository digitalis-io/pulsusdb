//! Queries as a request's handler has them, for the tests of this folder.

use pulsus_language::form::Asked;
use pulsus_language::privacy::ShownTenants;
use pulsus_promql::QueryPlan;
use pulsus_promql::parser::Expr;
use pulsus_promql::plan::{DEFAULT_LOOKBACK_MS, PlanParams};

use super::BillTables;
use super::bills::BillRow;
use crate::coverage::ReportedRow;
use crate::coverage::testing::{BY_DAY, day, source};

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
        shown_tenants: ShownTenants::default(),
    }
}

/// Asked on 10 December 2026, 12:00.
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
        now_ms: DECEMBER + 9 * DAY + DAY / 2,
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

/// A bill of `account`, between two times.
pub fn bill(source_id: &str, account: &str, [starts, ends]: [u32; 2]) -> BillRow {
    BillRow {
        source_id: source_id.to_owned(),
        account: account.to_owned(),
        starts,
        ends,
    }
}

/// 1 October and 1 September 2026, in Unix seconds.
pub const OCTOBER: u32 = day(1, 0) - 31 * 86_400;
const SEPTEMBER: u32 = OCTOBER - 30 * 86_400;

/// Google's bills for October to December: each begins some hours after the
/// month.
pub const OF_GOOGLE: [[u32; 2]; 3] = [
    [OCTOBER + 7 * 3_600, day(1, 7)],
    [day(1, 7), day(31, 8)],
    [day(31, 8), day(62, 8)],
];
/// Those by the calendar.
pub const OF_MONTHS: [[u32; 2]; 3] = [
    [OCTOBER, day(1, 0)],
    [day(1, 0), day(31, 0)],
    [day(31, 0), day(62, 0)],
];

/// Two sources on 10 December: one that is sent by day and complete to the
/// 9th, 08:00, and one that sends a file a month for two accounts.
pub fn two_sources() -> Vec<ReportedRow> {
    let by_hour = serde_json::json!({
        "scope_keys": BY_DAY,
        "providers": ["Google Cloud"],
        "time": {"granularity": "hour", "export_delay_hours": 24},
    });
    vec![
        ReportedRow {
            last_epoch: 11,
            known_until: day(39, 8),
            first_reported: SEPTEMBER,
            reported_to: day(41, 0),
            ..source("gcp-main", &["A"], by_hour)
        },
        ReportedRow {
            last_epoch: 12,
            ..source(
                "aws-main",
                &["C", "D"],
                serde_json::json!({"providers": ["AWS"]}),
            )
        },
    ]
}

/// The bills of both from October to December. D's first is December's.
pub fn their_bills() -> Vec<BillRow> {
    let of_a = OF_GOOGLE.map(|period| bill("gcp-main", "A", period));
    let of_c = OF_MONTHS.map(|period| bill("aws-main", "C", period));
    let of_d = bill("aws-main", "D", OF_MONTHS[2]);
    of_c.into_iter().chain([of_d]).chain(of_a).collect()
}
