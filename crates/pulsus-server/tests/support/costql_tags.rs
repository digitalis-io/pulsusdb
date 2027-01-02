//! Bills whose lines have tags and names, the questions about them, and what
//! each tenant is answered (issue #1044).

#![allow(dead_code)]

use pulsus_clickhouse::ChClient;

use super::costql::run;
use super::costql_days::{
    Books, Charge, Delivery, Described, HOUR, Invoice, Source, charge, day, sent,
};
use super::costql_query::{DAY, DECEMBER, JANUARY, NOVEMBER, Series, Times, body, metric};

const FIRST: Times = Times::At(DECEMBER);
const IN_NOVEMBER: Invoice = Invoice("202611", NOVEMBER, DECEMBER);
const IN_DECEMBER: Invoice = Invoice("202612", DECEMBER, JANUARY);

/// A tenant, how many times the amounts of `t1` its lines have, its masking
/// secret, and what stands for each address in its answers.
pub struct Tenant {
    pub name: &'static str,
    pub factor: i64,
    pub secret: &'static str,
    /// Of `dan@example.com`, `ana@example.com`, `bob@example.com`,
    /// `+44 7700 900123` and `+44 7700 900123@example.com`.
    pub tokens: [&'static str; 5],
}

const ADDRESSES: [&str; 5] = [
    "dan@example.com",
    "ana@example.com",
    "bob@example.com",
    "+44 7700 900123",
    "+44 7700 900123@example.com",
];

/// The tokens were computed outside the code. The last one has no name.
pub const TENANTS: [Tenant; 3] = [
    Tenant {
        name: "t1",
        factor: 1,
        secret: "k3y",
        tokens: [
            "[masked:82B9145A11444139]",
            "[masked:9A95871181B63F29]",
            "[masked:32DE8FC890B1269D]",
            "[masked:7804A19ABA95524E]",
            "[masked:F632B28165C05798]",
        ],
    },
    Tenant {
        name: "t2",
        factor: 7,
        secret: "k4y",
        tokens: [
            "[masked:E1C5575B7DACB21F]",
            "[masked:EF06D55F9ABCF4B3]",
            "[masked:4D7B7E4CE10DBC3D]",
            "[masked:793F29D38F0EE3DA]",
            "[masked:172280321C570562]",
        ],
    },
    Tenant {
        name: "",
        factor: 3,
        secret: "k5y",
        tokens: [
            "[masked:216E81899481FAFC]",
            "[masked:882C3A48B7591194]",
            "[masked:542180F67D85D81D]",
            "[masked:F9112FF4E1E9BC06]",
            "[masked:D47E836787255FDF]",
        ],
    },
];

impl Tenant {
    /// `text` with what the tenant is shown for `{dan}`, `{ana}`, `{bob}`,
    /// `{phone}` and `{both}`.
    fn sees(&self, text: &str, is_masked: bool) -> String {
        let shown = if is_masked { &self.tokens } else { &ADDRESSES };
        ["{dan}", "{ana}", "{bob}", "{phone}", "{both}"]
            .iter()
            .zip(shown)
            .fold(text.to_owned(), |text, (place, shown)| {
                text.replace(place, shown)
            })
    }

    /// Stores its secret, as the registration of a source leaves it.
    pub async fn store_secret(&self, database: &str, client: &ChClient) {
        let sql = format!(
            "INSERT INTO {database}.masking_secrets (tenant_id, secret, claim_id) VALUES \
             ('{}','{}',1)",
            self.name, self.secret
        );
        run(client, &sql).await;
    }
}

/// Two sources that are sent by day, each day from 1 November to 3 December,
/// the last one read on 4 December at 00:00, with these charges.
fn by_day(of_a: &[Charge], of_c: &[Charge]) -> Books {
    let of_account = |source_id: &'static str, account, charges: &[Charge]| {
        let charges = charges.to_vec();
        (1..=33).map(move |number| -> Delivery {
            let of_day = day(number);
            let bill = if of_day < DECEMBER {
                IN_NOVEMBER
            } else {
                IN_DECEMBER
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
    said: &'static str,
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
        said: OF_BOTH,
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
                "tag:owner={dan};tag_state:owner=value;tag_type:owner=string",
                "GBP",
                18_000,
            ),
            (
                "tag:owner={ana};tag_state:owner=value;tag_type:owner=string",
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
                "sub_account=proj-b;sub_account_name={ana} sandbox",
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
            said: WHOLE_BILLS,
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
            said: LIST_PRICE,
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
            &[("focus:ResourceName={dan} test", "GBP", 18_000)],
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

/// A6: a filter is held against what is shown.
pub fn filters_on_owners(tenant: &Tenant, is_masked: bool) -> [Asked; 2] {
    const OF_DAN: (&str, &str, i64) = ("", "GBP", 18_000);
    const OF_ANA: (&str, &str, i64) = ("", "GBP", 14_000);
    let found = if is_masked { &[][..] } else { &[OF_ANA][..] };
    let dan = tenant.sees("{dan}", is_masked);
    [
        asked(&in_all(r#"{"tag:owner"=~".*ana.*"}"#), found),
        asked(&in_all(&format!(r#"{{"tag:owner"="{dan}"}}"#)), &[OF_DAN]),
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
                    "tag:note={ana} or {phone}.;tag_state:note=value;tag_type:note=string",
                    "GBP",
                    1_100,
                ),
                (
                    "tag:note={both};tag_state:note=value;tag_type:note=string",
                    "GBP",
                    1_200,
                ),
                (
                    "tag:note=x\n{bob};tag_state:note=value;tag_type:note=string",
                    "GBP",
                    1_000,
                ),
            ],
        ),
    ]
}

impl Asked {
    /// The body that `tenant` is answered. Its series stand in the order of
    /// their labels.
    pub fn answer(&self, tenant: &Tenant, is_masked: bool) -> String {
        let rows = self.series.iter();
        let mut rows: Vec<(String, &str, i64, String)> = rows
            .map(|(labels, currency, time, amount)| {
                let amount = amount * tenant.factor;
                let amount = format!("{}.{:02}", amount / 100, amount % 100);
                (tenant.sees(labels, is_masked), *currency, *time, amount)
            })
            .collect();
        rows.sort_by_key(|(labels, currency, ..)| {
            let labels = metric(labels, currency, self.basis);
            labels.trim_end_matches('}').to_owned()
        });
        let series: Vec<Series<'_>> = rows
            .iter()
            .map(|(labels, currency, time, amount)| {
                (&labels[..], *currency, vec![(*time, &amount[..])])
            })
            .collect();
        body(self.basis, self.times, &series, self.said)
    }
}
