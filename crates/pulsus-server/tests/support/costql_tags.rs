//! Bills whose lines have tags and names, the questions about them, and what
//! each tenant is answered (issue #1044).

#![allow(dead_code)]

use super::costql_days::{
    Books, Charge, Delivery, Described, HOUR, Invoice, Source, charge, day, sent,
};
use super::costql_query::{DAY, DECEMBER, JANUARY, NOVEMBER, OCTOBER, Series, Times, body, metric};

const FIRST: Times = Times::At(DECEMBER);
const IN_OCTOBER: Invoice = Invoice("202610", OCTOBER, NOVEMBER);
const IN_NOVEMBER: Invoice = Invoice("202611", NOVEMBER, DECEMBER);
const IN_DECEMBER: Invoice = Invoice("202612", DECEMBER, JANUARY);

/// A tenant, and how many times the amounts of `t1` its lines have.
pub struct Tenant {
    pub name: &'static str,
    pub factor: i64,
}

/// The last one has no name.
pub const TENANTS: [Tenant; 3] = [
    Tenant {
        name: "t1",
        factor: 1,
    },
    Tenant {
        name: "t2",
        factor: 7,
    },
    Tenant {
        name: "",
        factor: 3,
    },
];

/// Two sources that are sent by day, each day from 1 November to 3 December,
/// the last one read on 4 December at 00:00, with these charges.
fn by_day(of_a: &[Charge], of_c: &[Charge]) -> Books {
    by_day_from(1, of_a, of_c)
}

/// The same from another day on, by its number in November.
fn by_day_from(first: i64, of_a: &[Charge], of_c: &[Charge]) -> Books {
    let of_account = |source_id: &'static str, account, charges: &[Charge]| {
        let charges = charges.to_vec();
        (first..=33).map(move |number| -> Delivery {
            let of_day = day(number);
            let bill = match of_day {
                ..NOVEMBER => IN_OCTOBER,
                NOVEMBER..DECEMBER => IN_NOVEMBER,
                _ => IN_DECEMBER,
            };
            let is_on_it = |charge: &&Charge| (of_day..of_day + DAY).contains(&charge.start);
            let charges = charges.iter().filter(is_on_it).copied().collect();
            let sent = sent(source_id, account, of_day).of(bill).with(charges);
            match number {
                33 => sent.at(of_day + DAY),
                _ => sent,
            }
        })
    };
    Books {
        sources: vec![
            Source::hourly("aws-main", &["C"], 24).of_provider("AWS"),
            Source::hourly("gcp-main", &["A"], 24).of_provider("Google Cloud"),
        ],
        deliveries: of_account("gcp-main", "A", of_a)
            .chain(of_account("aws-main", "C", of_c))
            .collect(),
    }
}

/// A line of `resource` in this sub-account, with these tags.
fn of(start: i64, amount: i64, resource: Option<&'static str>, described: Described) -> Charge {
    Charge {
        resource,
        described,
        ..charge(start, amount)
    }
}

const NOT_TOLD: Described = Described::NOTHING;
const SANDBOX: Described = Described {
    sub_account: Some(("proj-b", "ana@example.com sandbox")),
    ..NOT_TOLD
};

/// November's bills.
pub fn november() -> Books {
    let (tenth, twentieth, thirtieth) = (day(10) + 10 * HOUR, day(20) + 10 * HOUR, day(30));
    let payments = Described {
        billed: Some(20_000),
        sub_account: Some(("proj-a", "Payments")),
        resource_name: Some("dan@example.com test"),
        tags: Some(r#"{"team":"pay","owner":"dan@example.com","enabled":true}"#),
    };
    let tagged = |tags| Described {
        tags: Some(tags),
        ..SANDBOX
    };
    let of_data = tagged(r#"{"team":"data","owner":"ana@example.com","enabled":"true"}"#);
    let of_ana = tagged(r#"{"owner":"ana@example.com"}"#);
    let production = Described {
        sub_account: Some(("111", "Production")),
        tags: Some(r#"{"team":"data"}"#),
        ..NOT_TOLD
    };
    by_day(
        &[
            of(tenth, 18_000, Some("vm-1"), payments),
            of(twentieth, 12_000, Some("vm-2"), of_data),
            Charge {
                list: None,
                ..of(twentieth, 2_000, Some("vm-3"), of_ana)
            },
            of(twentieth, 500, Some("bkt-1"), tagged(r#"{"team":""}"#)),
            of(thirtieth, 6_000, None, NOT_TOLD),
        ],
        &[of(twentieth, 3_050, Some("i-1"), production)],
    )
}

/// A charge for each kind of value that a tag can have.
pub fn kinds() -> Books {
    let tags = [
        r#"{"team":"pay"}"#,
        r#"{"team":true}"#,
        r#"{"team":4}"#,
        r#"{"team":{"a":1}}"#,
        r#"{"team":["a"]}"#,
        r#"{"team":""}"#,
        r#"{"team":null}"#,
        r#"{"env":"prod"}"#,
        r#"{"team":"(untagged)"}"#,
        r#"{"team":"pay","note":"x\nbob@example.com"}"#,
        r#"{"note":"ana@example.com or +44 7700 900123."}"#,
        r#"{"note":"+44 7700 900123@example.com"}"#,
    ];
    let start = day(10) + 10 * HOUR;
    let charges = (1..).zip(tags).map(|(number, tags)| {
        let described = Described {
            tags: Some(tags),
            ..NOT_TOLD
        };
        of(start, number * 100, None, described)
    });
    let untold = of(start, 2_000, None, NOT_TOLD);
    by_day(&charges.chain([untold]).collect::<Vec<Charge>>(), &[])
}

/// What `t1` is answered: a series' labels, its currency, the time of its
/// point and its amount in hundredths.
pub struct Asked {
    pub query: String,
    pub basis: &'static str,
    pub times: Times,
    pub series: Vec<(&'static str, &'static str, i64, i64)>,
    /// Members of the answer beside `data` and `warnings`.
    said: String,
}

const OF_BOTH: &str = r#","cost":{"attribution":"charge_start","complete_until":[{"source_id":"aws-main","granularity":"hour","from":"2026-11-01T00:00:00Z","until":"2026-12-03T00:00:00Z"},{"source_id":"gcp-main","granularity":"hour","from":"2026-11-01T00:00:00Z","until":"2026-12-03T00:00:00Z"}]}"#;
const WHOLE_BILLS: &str = r#","infos":["whole bills counted: 2026-11"],"cost":{"attribution":"bill","complete_until":[{"source_id":"aws-main","granularity":"hour","from":"2026-11-01T00:00:00Z","until":"2026-12-03T00:00:00Z"},{"source_id":"gcp-main","granularity":"hour","from":"2026-11-01T00:00:00Z","until":"2026-12-03T00:00:00Z"}],"bills":[{"source_id":"aws-main","billing_account":"C","month":"2026-11","from":"2026-11-01T00:00:00Z","until":"2026-12-01T00:00:00Z","state":"closed"},{"source_id":"gcp-main","billing_account":"A","month":"2026-11","from":"2026-11-01T00:00:00Z","until":"2026-12-01T00:00:00Z","state":"closed"}]}"#;
const LIST_PRICE: &str = r#","warnings":["no list cost on some charges: 1 series lacks points, the first at 2026-12-01T00:00:00Z"],"cost":{"attribution":"charge_start","complete_until":[{"source_id":"aws-main","granularity":"hour","from":"2026-11-01T00:00:00Z","until":"2026-12-03T00:00:00Z"},{"source_id":"gcp-main","granularity":"hour","from":"2026-11-01T00:00:00Z","until":"2026-12-03T00:00:00Z"}],"unknown":[{"labels":{"billing_currency":"GBP","cost_basis":"list","cost_kind":"money","cost_origin":"provider","currency":"GBP","tag:team":"(untagged)","tag_state:team":"absent"},"t":1796083200,"reason":"basis_unavailable"}]}"#;

/// A question of November's effective cost.
fn asked(query: &str, rows: &[(&'static str, &'static str, i64)]) -> Asked {
    let in_november = rows
        .iter()
        .map(|(labels, currency, amount)| (*labels, *currency, DECEMBER, *amount));
    Asked {
        query: query.to_owned(),
        basis: "effective",
        times: FIRST,
        series: in_november.collect(),
        said: OF_BOTH.to_owned(),
    }
}

/// The amounts that lines with `filter` have, by `labels`.
fn by(labels: &str, filter: &str) -> String {
    format!("sum by ({labels}) (sum_over_time(costql:effective{filter}[30d]))")
}

fn in_all(filter: &str) -> String {
    format!("sum(sum_over_time(costql:effective{filter}[30d]))")
}

const ABSENT: &str = "tag:team=(untagged);tag_state:team=absent";
const EMPTY: &str = "tag:team=(untagged);tag_state:team=empty";
const UNKNOWN: &str = "tag:team=(untagged);tag_state:team=unknown";
const DATA: &str = "tag:team=data;tag_state:team=value;tag_type:team=string";
const PAY: &str = "tag:team=pay;tag_state:team=value;tag_type:team=string";

/// What each team spends.
pub fn by_team() -> Asked {
    asked(
        &by(r#""tag:team""#, ""),
        &[
            (ABSENT, "GBP", 2_000),
            (EMPTY, "GBP", 500),
            (UNKNOWN, "GBP", 6_000),
            (DATA, "GBP", 12_000),
            (PAY, "GBP", 18_000),
            (DATA, "USD", 3_050),
        ],
    )
}

/// Who owns what.
pub fn by_owner() -> Asked {
    asked(
        &by(r#""tag:owner""#, ""),
        &[
            ("tag:owner=(untagged);tag_state:owner=absent", "GBP", 500),
            ("tag:owner=(untagged);tag_state:owner=unknown", "GBP", 6_000),
            (
                "tag:owner=dan@example.com;tag_state:owner=value;tag_type:owner=string",
                "GBP",
                18_000,
            ),
            (
                "tag:owner=ana@example.com;tag_state:owner=value;tag_type:owner=string",
                "GBP",
                14_000,
            ),
            ("tag:owner=(untagged);tag_state:owner=absent", "USD", 3_050),
        ],
    )
}

/// Names beside IDs.
pub fn by_name() -> Asked {
    asked(
        &by("sub_account, sub_account_name", ""),
        &[
            ("", "GBP", 6_000),
            (
                "sub_account=proj-a;sub_account_name=Payments",
                "GBP",
                18_000,
            ),
            (
                "sub_account=proj-b;sub_account_name=ana@example.com sandbox",
                "GBP",
                14_500,
            ),
            ("sub_account=111;sub_account_name=Production", "USD", 3_050),
        ],
    )
}

/// The questions that every tenant is asked of [`november`].
pub fn questions() -> Vec<Asked> {
    let pay = r#"{"tag:team"="pay"}"#;
    vec![
        by_team(),
        by_owner(),
        by_name(),
        Asked {
            query: format!("sum(sum_over_time(costql:effective{pay}[1d]))"),
            times: Times::Chart(NOVEMBER + DAY, DECEMBER, DAY),
            series: vec![("", "GBP", day(11), 18_000)],
            ..asked("", &[])
        },
        Asked {
            query: r#"sum by ("tag:team") (sum_over_time(costql:invoice[30d]))"#.to_owned(),
            basis: "billed",
            said: WHOLE_BILLS.to_owned(),
            ..asked(
                "",
                &[
                    (ABSENT, "GBP", 2_000),
                    (EMPTY, "GBP", 500),
                    (UNKNOWN, "GBP", 6_000),
                    (DATA, "GBP", 12_000),
                    (PAY, "GBP", 20_000),
                    (DATA, "USD", 3_050),
                ],
            )
        },
        Asked {
            query: r#"sum by ("tag:team") (sum_over_time(costql:list[30d]))"#.to_owned(),
            basis: "list",
            said: LIST_PRICE.to_owned(),
            ..asked(
                "",
                &[
                    (EMPTY, "GBP", 500),
                    (UNKNOWN, "GBP", 6_000),
                    (DATA, "GBP", 12_000),
                    (PAY, "GBP", 18_000),
                    (DATA, "USD", 3_050),
                ],
            )
        },
        asked(
            &by(r#""focus:ResourceName""#, r#"{resource_id="vm-1"}"#),
            &[("focus:ResourceName=dan@example.com test", "GBP", 18_000)],
        ),
        // A1, a value and a text that look the same.
        asked(
            &by(r#""tag:enabled""#, r#"{"tag_state:enabled"="value"}"#),
            &[
                (
                    "tag:enabled=true;tag_state:enabled=value;tag_type:enabled=bool",
                    "GBP",
                    18_000,
                ),
                (
                    "tag:enabled=true;tag_state:enabled=value;tag_type:enabled=string",
                    "GBP",
                    12_000,
                ),
            ],
        ),
        // A4.
        asked(
            &in_all(r#"{"tag:team"!="pay"}"#),
            &[("", "GBP", 12_000), ("", "USD", 3_050)],
        ),
        asked(&in_all(r#"{"tag:team"=""}"#), &[]),
        asked(&in_all(r#"{"tag:team"="(untagged)"}"#), &[]),
        // A5 and A7.
        asked(
            &in_all(r#"{"tag_state:team"!="value"}"#),
            &[("", "GBP", 8_500)],
        ),
        // A6.
        asked(
            &in_all(r#"{"tag:owner"=~".*ana.*"}"#),
            &[("", "GBP", 14_000)],
        ),
        asked(
            &in_all(r#"{"tag:owner"="dan@example.com"}"#),
            &[("", "GBP", 18_000)],
        ),
        // A9.
        asked(
            &by(r#""tag:team", "tag_state:owner""#, ""),
            &[
                (
                    "tag:team=(untagged);tag_state:owner=absent;tag_state:team=empty",
                    "GBP",
                    500,
                ),
                (
                    "tag:team=(untagged);tag_state:owner=unknown;tag_state:team=unknown",
                    "GBP",
                    6_000,
                ),
                (
                    "tag:team=(untagged);tag_state:owner=value;tag_state:team=absent",
                    "GBP",
                    2_000,
                ),
                (
                    "tag:team=data;tag_state:owner=value;tag_state:team=value;tag_type:team=string",
                    "GBP",
                    12_000,
                ),
                (
                    "tag:team=pay;tag_state:owner=value;tag_state:team=value;tag_type:team=string",
                    "GBP",
                    18_000,
                ),
                (
                    "tag:team=data;tag_state:owner=absent;tag_state:team=value;tag_type:team=string",
                    "USD",
                    3_050,
                ),
            ],
        ),
        // A10.
        asked(
            &by(r#""tag:nobody""#, ""),
            &[
                (
                    "tag:nobody=(untagged);tag_state:nobody=absent",
                    "GBP",
                    32_500,
                ),
                (
                    "tag:nobody=(untagged);tag_state:nobody=unknown",
                    "GBP",
                    6_000,
                ),
                (
                    "tag:nobody=(untagged);tag_state:nobody=absent",
                    "USD",
                    3_050,
                ),
            ],
        ),
    ]
}

/// The questions of [`kinds`].
pub fn questions_of_kinds() -> Vec<Asked> {
    vec![
        asked(
            &by(r#""tag:team""#, ""),
            &[
                (ABSENT, "GBP", 800 + 1_100 + 1_200),
                (EMPTY, "GBP", 600),
                ("tag:team=(untagged);tag_state:team=null", "GBP", 700),
                (UNKNOWN, "GBP", 2_000),
                // A tag that has this very text.
                (
                    "tag:team=(untagged);tag_state:team=value;tag_type:team=string",
                    "GBP",
                    900,
                ),
                (
                    "tag:team=4;tag_state:team=value;tag_type:team=number",
                    "GBP",
                    300,
                ),
                (PAY, "GBP", 100 + 1_000),
                (
                    "tag:team=true;tag_state:team=value;tag_type:team=bool",
                    "GBP",
                    200,
                ),
                ("tag_state:team=value;tag_type:team=array", "GBP", 500),
                ("tag_state:team=value;tag_type:team=object", "GBP", 400),
            ],
        ),
        asked(&in_all(r#"{"tag:team"="(untagged)"}"#), &[("", "GBP", 900)]),
        asked(
            &by(r#""tag:note""#, r#"{"tag_state:note"="value"}"#),
            &[
                (
                    "tag:note=ana@example.com or +44 7700 900123.;tag_state:note=value;tag_type:note=string",
                    "GBP",
                    1_100,
                ),
                (
                    "tag:note=+44 7700 900123@example.com;tag_state:note=value;tag_type:note=string",
                    "GBP",
                    1_200,
                ),
                (
                    "tag:note=x\nbob@example.com;tag_state:note=value;tag_type:note=string",
                    "GBP",
                    1_000,
                ),
            ],
        ),
    ]
}

/// November's bills with tags whose keys are written in different ways, and
/// two charges of October with several keys for one plain label.
pub fn of_many_keys() -> Books {
    let (earlier, of_a, of_c) = charges_of_many_keys();
    by_day_from(-30, &[earlier, of_a].concat(), &of_c)
}

fn charges_of_many_keys() -> (Vec<Charge>, Vec<Charge>, Vec<Charge>) {
    let (tenth, twentieth) = (day(10) + 10 * HOUR, day(20) + 10 * HOUR);
    let tagged = |tags| Described {
        tags: Some(tags),
        ..NOT_TOLD
    };
    let payments = Described {
        billed: Some(20_000),
        ..tagged(
            r#"{"team":"pay","owner":"dan@example.com","app.kubernetes.io/name":"api","123456789/env":"prod"}"#,
        )
    };
    let of_data = tagged(r#"{"team":"data","owner":"ana@example.com","enabled":"true"}"#);
    let of_ana = tagged(r#"{"owner":"ana@example.com"}"#);
    let of_aws = tagged(r#"{"Team":"data","cost-center":"43","Region":"eu-west-1"}"#);
    let in_october = tenth - 31 * DAY;
    let of_several =
        tagged(r#"{"team":"alpha","Team":"zeta","Owner":"","owner":"x","obj":{"a":1}}"#);
    let of_null = tagged(r#"{"TEAM":null,"team":"late"}"#);
    (
        vec![
            of(in_october, 100, None, of_several),
            of(in_october, 200, None, of_null),
        ],
        vec![
            Charge {
                list: Some(24_000),
                ..of(tenth, 18_000, Some("vm-1"), payments)
            },
            of(twentieth, 12_000, Some("vm-2"), of_data),
            Charge {
                list: None,
                ..of(twentieth, 2_000, Some("vm-3"), of_ana)
            },
            of(twentieth, 500, Some("bkt-1"), tagged(r#"{"team":""}"#)),
            of(day(30), 6_000, None, NOT_TOLD),
        ],
        vec![of(twentieth, 3_050, Some("i-1"), of_aws)],
    )
}

/// The same November with three charges more, of the 10th.
pub fn of_more_keys() -> Books {
    let (_, mut of_a, of_c) = charges_of_many_keys();
    let more = [
        (300, "n-1", r#"{"Enabled":true,"Cost-Center":43}"#),
        (400, "n-2", r#"{"enabled":"true","cost_center":"43"}"#),
        (600, "n-3", r#"{"team":"(untagged)"}"#),
    ];
    of_a.extend(more.map(|(amount, resource, tags)| {
        let described = Described {
            tags: Some(tags),
            ..NOT_TOLD
        };
        of(day(10) + 10 * HOUR, amount, Some(resource), described)
    }));
    by_day(&of_a, &of_c)
}

/// What an answer says of a plain label that only untagged lines have.
fn nobody_uses(label: &str) -> String {
    format!(
        r#""infos":["{label} is read as a tag; this answer has no value for it other than (untagged)"]"#
    )
}

/// The same question of bills that are reported from 1 October on.
fn since_october(asked: Asked) -> Asked {
    let begins = |month: &str| format!(r#""granularity":"hour","from":"2026-{month}-01"#);
    Asked {
        said: asked.said.replace(&begins("11"), &begins("10")),
        ..asked
    }
}

/// An answer that has such a note too.
fn with_note(label: &str, asked: Asked) -> Asked {
    Asked {
        said: format!(",{}{}", nobody_uses(label), asked.said),
        ..asked
    }
}

/// What each team spends, however its tag is written.
pub fn by_plain_team() -> Asked {
    asked(
        &by("team", ""),
        &[
            ("team=(untagged)", "GBP", 8_500),
            ("team=data", "GBP", 12_000),
            ("team=pay", "GBP", 18_000),
            ("team=data", "USD", 3_050),
        ],
    )
}

/// One filter for the whole dashboard.
pub fn of_plain_team() -> Asked {
    asked(
        &by("resource_id", r#"{team="data"}"#),
        &[
            ("resource_id=vm-2", "GBP", 12_000),
            ("resource_id=i-1", "USD", 3_050),
        ],
    )
}

/// The questions of [`of_many_keys`].
pub fn questions_of_many_keys() -> Vec<Asked> {
    let all = [("", "GBP", 38_500), ("", "USD", 3_050)];
    let questions = vec![
        by_plain_team(),
        of_plain_team(),
        asked(
            &in_all(r#"{team!="pay"}"#),
            &[("", "GBP", 20_500), ("", "USD", 3_050)],
        ),
        asked(&in_all(r#"{team="(untagged)"}"#), &[("", "GBP", 8_500)]),
        // What the value (untagged) holds.
        asked(
            &by(r#"team, "tag_state:team""#, ""),
            &[
                ("tag_state:team=absent;team=(untagged)", "GBP", 2_000),
                ("tag_state:team=empty;team=(untagged)", "GBP", 500),
                ("tag_state:team=unknown;team=(untagged)", "GBP", 6_000),
                ("tag_state:team=value;team=data", "GBP", 12_000),
                ("tag_state:team=value;team=pay", "GBP", 18_000),
                ("tag_state:team=absent;team=data", "USD", 3_050),
            ],
        ),
        // Of several keys the first by its bytes that has a text.
        asked(
            "sum by (team) (sum_over_time(costql:effective[30d] offset 30d))",
            &[("team=late", "GBP", 200), ("team=zeta", "GBP", 100)],
        ),
        asked(
            "sum by (owner) (sum_over_time(costql:effective[30d] offset 30d))",
            &[("owner=(untagged)", "GBP", 200), ("owner=x", "GBP", 100)],
        ),
        asked(&in_all(r#"{team=~".*"}"#), &all),
        with_note("team", asked(&in_all(r#"{team=""}"#), &[])),
        Asked {
            query: "sum by (team) (sum_over_time(costql:invoice[30d]))".to_owned(),
            basis: "billed",
            said: WHOLE_BILLS.to_owned(),
            ..asked(
                "",
                &[
                    ("team=(untagged)", "GBP", 8_500),
                    ("team=data", "GBP", 12_000),
                    ("team=pay", "GBP", 20_000),
                    ("team=data", "USD", 3_050),
                ],
            )
        },
        asked(
            &by("owner", ""),
            &[
                ("owner=(untagged)", "GBP", 6_500),
                ("owner=ana@example.com", "GBP", 14_000),
                ("owner=dan@example.com", "GBP", 18_000),
                ("owner=(untagged)", "USD", 3_050),
            ],
        ),
        asked(
            &by("cost_center", ""),
            &[
                ("cost_center=(untagged)", "GBP", 38_500),
                ("cost_center=43", "USD", 3_050),
            ],
        ),
        asked(
            &by("app_kubernetes_io_name", ""),
            &[
                ("app_kubernetes_io_name=(untagged)", "GBP", 20_500),
                ("app_kubernetes_io_name=api", "GBP", 18_000),
                ("app_kubernetes_io_name=(untagged)", "USD", 3_050),
            ],
        ),
        // The cloud's region, and not the tag.
        asked(&by("region", ""), &all),
        with_note(
            "regoin",
            asked(
                &by("regoin", ""),
                &[
                    ("regoin=(untagged)", "GBP", 38_500),
                    ("regoin=(untagged)", "USD", 3_050),
                ],
            ),
        ),
        with_note("job", asked(&in_all(r#"{job="api"}"#), &[])),
        asked(&in_all(r#"{regoin!="eu-west-2"}"#), &all),
        with_note(
            "team",
            asked(
                &by("team", r#"{resource_id="bkt-1"}"#),
                &[("team=(untagged)", "GBP", 500)],
            ),
        ),
        Asked {
            query: r#"sum(sum_over_time(costql:effective{team="pay"}[1d]))"#.to_owned(),
            times: Times::Chart(NOVEMBER + DAY, DECEMBER, DAY),
            series: vec![("", "GBP", day(11), 18_000)],
            ..asked("", &[])
        },
    ];
    questions.into_iter().map(since_october).collect()
}

/// The questions of [`of_more_keys`].
pub fn questions_of_more_keys() -> Vec<Asked> {
    let untagged = r#""tag:team":"(untagged)","tag_state:team":"absent""#;
    vec![
        // A text and a Boolean are one value.
        asked(
            &by("enabled", ""),
            &[
                ("enabled=(untagged)", "GBP", 27_100),
                ("enabled=true", "GBP", 12_700),
                ("enabled=(untagged)", "USD", 3_050),
            ],
        ),
        asked(
            &by(r#""tag:enabled""#, r#"{"tag_state:enabled"="value"}"#),
            &[(
                "tag:enabled=true;tag_state:enabled=value;tag_type:enabled=string",
                "GBP",
                12_400,
            )],
        ),
        asked(
            &by("cost_center", r#"{cost_center!="(untagged)"}"#),
            &[
                ("cost_center=43", "GBP", 700),
                ("cost_center=43", "USD", 3_050),
            ],
        ),
        asked(
            &by(r#""tag:cost-center""#, r#"{"tag:cost-center"="43"}"#),
            &[(
                "tag:cost-center=43;tag_state:cost-center=value;tag_type:cost-center=string",
                "USD",
                3_050,
            )],
        ),
        Asked {
            query: "sum by (team) (sum_over_time(costql:list[30d]))".to_owned(),
            basis: "list",
            said: LIST_PRICE.replace(untagged, r#""team":"(untagged)""#),
            ..asked(
                "",
                &[
                    ("team=data", "GBP", 12_000),
                    ("team=pay", "GBP", 24_000),
                    ("team=data", "USD", 3_050),
                ],
            )
        },
    ]
}

impl Asked {
    /// The body that `tenant` is answered. Its series stand in the order of
    /// their labels.
    pub fn answer(&self, tenant: &Tenant) -> String {
        let rows = self.series.iter();
        let mut rows: Vec<(&str, &str, i64, String)> = rows
            .map(|(labels, currency, time, amount)| {
                let amount = amount * tenant.factor;
                let amount = format!("{}.{:02}", amount / 100, amount % 100);
                (*labels, *currency, *time, amount)
            })
            .collect();
        rows.sort_by_key(|(labels, currency, ..)| {
            let labels = metric(labels, currency, self.basis);
            labels.trim_end_matches('}').to_owned()
        });
        let series: Vec<Series<'_>> = rows
            .iter()
            .map(|(labels, currency, time, amount)| {
                (*labels, *currency, vec![(*time, &amount[..])])
            })
            .collect();
        body(self.basis, self.times, &series, &self.said)
    }
}
