//! The whole bills that two suites ask for, and what each question about them
//! is answered: to the tenants `t1` and `e1`, and to `t2` and `e2`, which
//! have the same IDs and seven times the amounts.

#![allow(dead_code)]

use serde_json::{Value, json};

use super::costql_days::{
    Books, Charge, Delivery, HOUR, Invoice, OF_DECEMBER, OF_NOVEMBER, SEPTEMBER, Source, amounts,
    charge, day, sent, shown, warnings,
};
use super::costql_query::{DAY, DECEMBER, JANUARY, NOVEMBER, OCTOBER, Times, batch, get, path};

const OF_OCTOBER: Invoice = Invoice("202610", OCTOBER + 7 * HOUR, NOVEMBER + 7 * HOUR);
const IN_OCTOBER: Invoice = Invoice("202610", OCTOBER, NOVEMBER);
const IN_NOVEMBER: Invoice = Invoice("202611", NOVEMBER, DECEMBER);
const IN_DECEMBER: Invoice = Invoice("202612", DECEMBER, JANUARY);

/// The bills of 10 December without December's. `gcp-main` is sent by day
/// since September and was last read on the 10th at 08:00; `aws-main` sends a
/// file for each month.
pub fn without_december() -> Books {
    let days = (0..).map(|number| SEPTEMBER + number * DAY);
    let empty = days
        .take_while(|start| *start < day(40))
        .map(|start| sent("gcp-main", "A", start).without_lines());
    let last = sent("gcp-main", "A", day(40)).of(OF_DECEMBER);
    let last = last.without_lines().at(day(40) + 8 * HOUR);
    let on = |invoice: Invoice, number: i64, hour: i64, amount: i64, resource| {
        let start = day(number) + hour * HOUR;
        let charge = Charge {
            resource,
            ..charge(start, amount)
        };
        let sent = sent("gcp-main", "A", day(number)).of(invoice);
        sent.with(vec![charge])
    };
    let (first, second) = (Some("vm-1"), Some("vm-2"));
    let of_a = [
        on(OF_OCTOBER, -10, 3, 20_000, first),
        on(OF_NOVEMBER, 10, 3, 18_000, first),
        on(OF_NOVEMBER, 31, 3, 200, first),
        on(OF_NOVEMBER, 20, 3, 12_000, second),
        on(OF_NOVEMBER, -3, 3, -2_000, second),
        on(OF_NOVEMBER, 30, 3, 6_000, None),
    ];
    let of_c = [(IN_OCTOBER, 2_800), (IN_NOVEMBER, 3_050)].map(|(invoice, amount)| {
        let charge = Charge {
            resource: Some("i-1"),
            ..charge(invoice.1 + 9 * DAY, amount)
        };
        let file = sent("aws-main", "", invoice.1).of(invoice);
        file.with(vec![charge])
    });
    Books {
        sources: vec![
            Source::hourly("gcp-main", &["A"], 24),
            Source::with("aws-main", &["C", "D"], json!({})),
        ],
        deliveries: empty.chain([last]).chain(of_a).chain(of_c).collect(),
    }
}

/// `vm-2`'s charge of 20 November, corrected to GBP 115.
pub fn correction() -> Books {
    let charge = Charge {
        resource: Some("vm-2"),
        ..charge(day(20) + 3 * HOUR, 11_500)
    };
    Books {
        sources: without_december().sources,
        deliveries: vec![sent("gcp-main", "A", day(20)).with(vec![charge])],
    }
}

/// Bills that were revised, moved and taken back, and files with many bills.
/// `e2` alone has the last.
pub fn revised() -> [Books; 2] {
    let on = |account: &'static str, invoice: Invoice, amount: i64| Charge {
        on: Some((account, invoice)),
        ..charge(invoice.1 + 9 * DAY, amount)
    };
    let file = |source_id: &str, scope: &'static str, charges: Vec<Charge>| -> Delivery {
        let Invoice(_, from, until) = IN_NOVEMBER;
        let file = sent(source_id, "", from).of(Invoice(scope, from, until));
        file.with(charges)
    };
    let from_the_middle = Invoice("", day(16), day(46));
    let half_a_year = Invoice("", NOVEMBER, NOVEMBER + 181 * DAY);
    let sources = vec![
        Source::with("aws-many", &["R", "S", "T", "U"], json!({})),
        Source::with("gcp-revised", &["P", "Q"], json!({})),
    ];
    let of_both = vec![
        file("gcp-revised", "revised", vec![on("P", IN_NOVEMBER, 10_000)]),
        file("gcp-revised", "revised", vec![on("P", IN_NOVEMBER, 9_000)]),
        file("gcp-revised", "moved", vec![on("P", IN_NOVEMBER, 4_000)]),
        file("gcp-revised", "moved", vec![on("P", IN_DECEMBER, 5_000)]),
        file(
            "gcp-revised",
            "taken-back",
            vec![on("P", IN_OCTOBER, 7_000)],
        ),
        file("gcp-revised", "taken-back", Vec::new()),
        file(
            "aws-many",
            "many",
            vec![
                on("S", IN_OCTOBER, 1_000),
                on("R", IN_OCTOBER, 2_000),
                on("S", IN_NOVEMBER, 3_000),
                on("T", from_the_middle, 500),
                on("U", half_a_year, 60_000),
            ],
        ),
    ];
    let of_q = file("gcp-revised", "of-q", vec![on("Q", IN_OCTOBER, 100)]);
    let of_nobody = file("gcp-revised", "of-nobody", Vec::new());
    // Q's publication is no newer than the last of the other tenant.
    [of_nobody, of_q].map(|last| Books {
        sources: sources.clone(),
        deliveries: [of_both.clone(), vec![last]].concat(),
    })
}

/// Lines of `aws-many` under the batch of a published bill of `gcp-revised`,
/// and a publication of another dataset with a bill of R in November.
pub fn strays(database: &str, tenant: &str) -> [String; 2] {
    let of_revised = batch(2);
    [
        format!(
            "INSERT INTO {database}.focus_rows_CostAndUsage (tenant_id, source_id, batch_id, \
             row_ordinal, BillingAccountId, BillingCurrency, BilledCost, ChargePeriodStart, \
             ChargePeriodEnd, BillingPeriodStart, BillingPeriodEnd) VALUES \
             ('{tenant}','aws-many','{of_revised}',1,'S','USD',1000,{NOVEMBER},{},{NOVEMBER},\
             {DECEMBER})",
            NOVEMBER + HOUR
        ),
        format!(
            "INSERT INTO {database}.cost_publications SELECT * REPLACE(60 AS epoch, \
             'InvoiceDetail' AS dataset, toUInt128(60) AS scope_key, \
             [('R', toDateTime({NOVEMBER}, 'UTC'), toDateTime({DECEMBER}, 'UTC'))] AS bills, \
             60 AS claim_id) FROM (SELECT * FROM {database}.cost_publications \
             WHERE tenant_id = '{tenant}' AND epoch = 7)"
        ),
    ]
}

/// A question, and what it is answered.
pub struct Asked {
    pub ctx: &'static str,
    pub path: String,
    /// The labels by which its amounts are told apart.
    by: &'static [&'static str],
    amounts: Vec<(&'static str, i64)>,
    warnings: Vec<&'static str>,
    infos: Vec<&'static str>,
    /// Each bill's source, account, month and state.
    bills: Vec<[&'static str; 4]>,
    pub statements: usize,
}

const BY_ACCOUNT: &str = "sum by (billing_account) (sum_over_time(costql:invoice";
const AWS_SAYS: &str =
    "aws-main does not state up to when it is complete; its costs can be missing";
const NO_BILL_OF_D: &str = "aws-main has no bill in this range for account D";
const A_IN_NOVEMBER: [&str; 4] = ["gcp-main", "A", "2026-11", "closed"];
const C_IN_NOVEMBER: [&str; 4] = ["aws-main", "C", "2026-11", "unknown"];

/// What is asked of [`without_december`].
pub fn asked_of_november() -> Vec<Asked> {
    let at = |query: &str, time: i64| path(query, Times::At(time));
    vec![
        Asked {
            ctx: "November's bills",
            path: at(&format!("{BY_ACCOUNT}[30d]))"), DECEMBER),
            by: &["billing_account"],
            amounts: vec![("A", 34_200), ("C", 3_050)],
            warnings: vec![AWS_SAYS, NO_BILL_OF_D],
            infos: vec!["whole bills counted: 2026-11"],
            bills: vec![C_IN_NOVEMBER, A_IN_NOVEMBER],
            statements: 3,
        },
        Asked {
            ctx: "the servers on A's",
            path: at(
                "sum by (resource_id) \
                 (sum_over_time(costql:invoice{billing_account=\"A\"}[30d]))",
                DECEMBER,
            ),
            by: &["resource_id"],
            amounts: vec![("", 6_000), ("vm-1", 18_200), ("vm-2", 10_000)],
            warnings: vec![],
            infos: vec!["whole bills counted: 2026-11"],
            bills: vec![A_IN_NOVEMBER],
            statements: 3,
        },
        Asked {
            ctx: "two months",
            path: at(
                "sum by (billing_month) (sum_over_time(costql:invoice[61d]))",
                DECEMBER,
            ),
            by: &["billing_month", "currency"],
            amounts: vec![
                ("2026-10/GBP", 20_000),
                ("2026-11/GBP", 34_200),
                ("2026-10/USD", 2_800),
                ("2026-11/USD", 3_050),
            ],
            warnings: vec![AWS_SAYS, NO_BILL_OF_D],
            infos: vec!["whole bills counted: 2026-10, 2026-11"],
            bills: vec![
                ["aws-main", "C", "2026-10", "unknown"],
                C_IN_NOVEMBER,
                ["gcp-main", "A", "2026-10", "closed"],
                A_IN_NOVEMBER,
            ],
            statements: 3,
        },
        Asked {
            ctx: "10 to 20 November",
            path: at(&format!("{BY_ACCOUNT}[10d]))"), day(20)),
            by: &[],
            amounts: vec![],
            warnings: vec![
                AWS_SAYS,
                NO_BILL_OF_D,
                "this range does not hold most of the bill of account C for 2026-11 (aws-main)",
                "this range does not hold most of the bill of account A for 2026-11 (gcp-main)",
            ],
            infos: vec![],
            bills: vec![],
            statements: 2,
        },
        Asked {
            ctx: "an account without a bill",
            path: at(
                &format!("{BY_ACCOUNT}{{billing_account=\"D\"}}[30d]))"),
                DECEMBER,
            ),
            by: &[],
            amounts: vec![],
            warnings: vec![AWS_SAYS, NO_BILL_OF_D],
            infos: vec![],
            bills: vec![],
            statements: 2,
        },
        Asked {
            ctx: "a server that nobody has",
            path: at(
                &format!("{BY_ACCOUNT}{{resource_id=\"vm-7\"}}[30d]))"),
                DECEMBER,
            ),
            by: &[],
            amounts: vec![],
            warnings: vec![AWS_SAYS, NO_BILL_OF_D],
            infos: vec!["whole bills counted: 2026-11"],
            bills: vec![C_IN_NOVEMBER, A_IN_NOVEMBER],
            statements: 3,
        },
    ]
}

/// What is asked of [`revised`]: of `e1`, and of `e2` if `has_q`.
pub fn asked_of_revised(has_q: bool) -> Vec<Asked> {
    const MANY: &str =
        "aws-many does not state up to when it is complete; its costs can be missing";
    const REVISED: &str =
        "gcp-revised does not state up to when it is complete; its costs can be missing";
    const NONE_OF_Q: &str = "gcp-revised has no bill in this range for account Q";
    let in_month = |from: i64, until: i64| {
        let days = (until - from) / DAY;
        path(&format!("{BY_ACCOUNT}[{days}d]))"), Times::At(until))
    };
    let unknown = |source_id, account, month| [source_id, account, month, "unknown"];
    let mut october = Asked {
        ctx: "October, taken back for P",
        path: in_month(OCTOBER, NOVEMBER),
        by: &["billing_account"],
        amounts: vec![("R", 2_000), ("S", 1_000)],
        warnings: vec![
            MANY,
            REVISED,
            "aws-many has no bill in this range for 2 accounts, the first T",
            "gcp-revised has no bill in this range for 2 accounts, the first P",
        ],
        infos: vec!["whole bills counted: 2026-10"],
        bills: vec![
            unknown("aws-many", "R", "2026-10"),
            unknown("aws-many", "S", "2026-10"),
        ],
        statements: 3,
    };
    if has_q {
        october.amounts.insert(0, ("Q", 100));
        october.warnings[3] = "gcp-revised has no bill in this range for account P";
        october.bills.push(unknown("gcp-revised", "Q", "2026-10"));
    }
    vec![
        october,
        Asked {
            ctx: "November, revised for P",
            path: in_month(NOVEMBER, DECEMBER),
            by: &["billing_account"],
            amounts: vec![("P", 9_000), ("S", 3_000), ("T", 500)],
            warnings: vec![
                MANY,
                REVISED,
                "aws-many has no bill in this range for account R",
                NONE_OF_Q,
                "this range does not hold most of the bill of account U for 2027-01 (aws-many)",
            ],
            infos: vec!["whole bills counted: 2026-11"],
            bills: vec![
                unknown("aws-many", "S", "2026-11"),
                unknown("aws-many", "T", "2026-11"),
                unknown("gcp-revised", "P", "2026-11"),
            ],
            statements: 3,
        },
        Asked {
            ctx: "December, where a bill of P has moved",
            path: in_month(DECEMBER, JANUARY),
            by: &["billing_account"],
            amounts: vec![("P", 5_000)],
            warnings: vec![
                MANY,
                REVISED,
                "aws-many has no bill in this range for 2 accounts, the first R",
                NONE_OF_Q,
                "this range does not hold most of the bills of 2 accounts, the first T, for \
                 2026-11, 2027-01 (aws-many)",
            ],
            infos: vec!["whole bills counted: 2026-12"],
            bills: vec![unknown("gcp-revised", "P", "2026-12")],
            statements: 3,
        },
    ]
}

impl Asked {
    /// Asks the server at `port`, and returns the request's ID.
    pub fn assert_answered(&self, port: u16, tenant: &str, factor: i64) -> String {
        let reply = get(port, tenant, &self.path);
        let ctx = format!("{}, {tenant}: {}", self.ctx, reply.body);
        let shown = shown(&reply);
        let printed = |hundredths: i64| format!("{}.{:02}", hundredths / 100, hundredths % 100);
        let expected: Vec<(String, String)> = self
            .amounts
            .iter()
            .map(|(labels, amount)| ((*labels).to_owned(), printed(amount * factor)))
            .collect();
        assert_eq!(amounts(&shown, self.by), expected, "{ctx}");
        assert_eq!(warnings(&shown), self.warnings, "{ctx}");
        let infos = shown["infos"].as_array().into_iter().flatten();
        assert_eq!(infos.collect::<Vec<_>>(), self.infos, "{ctx}");
        assert_eq!(bills(&shown), self.bills, "{ctx}");
        reply.query_id
    }
}

/// The source, account, month and state of each bill that an answer counts.
fn bills(shown: &Value) -> Vec<[&str; 4]> {
    let bills = shown["cost"]["bills"].as_array().expect("the bills");
    bills
        .iter()
        .map(|bill| {
            ["source_id", "billing_account", "month", "state"]
                .map(|name| bill[name].as_str().expect("a text"))
        })
        .collect()
}
