//! The cases of CarbonQL's first question (issue #1147): what is delivered,
//! what is asked, and what is answered. The names are those of the design's
//! list of cases.

#![allow(dead_code)]

use serde_json::{Value, json};

use super::carbonql_store::{Amount, Delivery, L, LM, M, Row, Store, both, on, row, times};
use super::costql::Reply;
use super::costql_query::{Times, path};

/// Unix seconds of `2026-11-01` or `2026-12-28T12:00`, in UTC.
pub fn at(text: &str) -> i64 {
    let (date, time) = text.split_once('T').unwrap_or((text, "00:00"));
    let number = |digits: &str| -> i64 { digits.parse().expect("a number") };
    let mut fields = date.split('-').map(number);
    let mut field = || fields.next().expect("a date");
    let (year, month, day) = (field(), field(), field());
    // The days of the years before, counted from March.
    let (year, month) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let days = 365 * year + year / 4 - year / 100 + year / 400 + (153 * month + 2) / 5 + day;
    let (hours, minutes) = time.split_once(':').expect("a time");
    (days - 719_469) * 86_400 + number(hours) * 3600 + number(minutes) * 60
}

/// A series: its basis, its kilograms, its months, and its other labels.
pub type Shown = (
    &'static str,
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

pub struct Case {
    pub tenant: &'static str,
    /// The `sum`, where `E` stands for the emissions over the range.
    pub query: &'static str,
    pub filters: &'static str,
    /// From, and until when it is asked.
    pub range: [&'static str; 2],
    pub series: Vec<Shown>,
    /// A number in braces is seven times as large for the second tenant.
    pub warnings: Vec<&'static str>,
}

impl Case {
    pub fn path(&self) -> String {
        let [from, until] = self.range.map(at);
        let emissions = format!(
            "sum_over_time(carbonql:emissions{{{}}}[{}s])",
            self.filters,
            until - from
        );
        path(&self.query.replace('E', &emissions), Times::At(until))
    }

    /// Holds the series and the warnings against what is expected.
    pub fn check(&self, reply: &Reply, factor: i128) {
        let until = at(self.range[1]);
        let series = self
            .series
            .iter()
            .map(|(basis, kilograms, months, others)| {
                let mut metric =
                    json!({"basis": basis, "kind": "reported_gross", "months": months});
                for (name, value) in *others {
                    metric[*name] = json!(value);
                }
                json!({"metric": metric, "value": [until, times(kilograms, factor)]})
            });
        let series: Vec<Value> = series.collect();
        let warnings = self.warnings.iter().map(|text| json!(larger(text, factor)));
        let warnings: Vec<Value> = warnings.collect();
        let ctx = format!("{}: {} {{{}}}", self.tenant, self.query, self.filters);
        assert_eq!(reply.status, 200, "{ctx}: {}", reply.body);
        let body: Value = serde_json::from_str(&reply.body).expect("JSON");
        let found = body["warnings"].as_array().cloned().unwrap_or_default();
        assert_eq!(
            (&body["data"]["result"], found),
            (&json!(series), warnings),
            "{ctx}"
        );
    }
}

/// `text` with each number in braces `factor` times as large.
pub fn larger(text: &str, factor: i128) -> String {
    let mut pieces = text.split('{');
    let mut whole = pieces.next().unwrap_or_default().to_owned();
    for piece in pieces {
        let (number, rest) = piece.split_once('}').expect("a closing brace");
        whole.push_str(&times(number, factor));
        whole.push_str(rest);
    }
    whole
}

const fn delivery(
    source_id: &'static str,
    provider: &'static str,
    account: &'static str,
) -> Delivery {
    delivery_on(LM, source_id, provider, account)
}

const fn delivery_on(
    bases: &'static [&'static str],
    source_id: &'static str,
    provider: &'static str,
    account: &'static str,
) -> Delivery {
    Delivery {
        source_id,
        provider,
        account,
        month: String::new(),
        bases,
        method_version: "1",
        rows: Vec::new(),
    }
}

const GOOGLE: Delivery = delivery("g", "gcp", "G");
const AMAZON: Delivery = delivery("a", "aws", "P");
const ORACLE: Delivery = delivery("o", "oci", "O");
const AZURE: Delivery = delivery_on(M, "z", "azure", "Z");

impl Delivery {
    fn of(&self, month: &str, rows: Vec<Row>) -> Delivery {
        Delivery {
            month: month.to_owned(),
            rows,
            ..self.clone()
        }
    }

    fn with_account(&self, account: &'static str) -> Delivery {
        Delivery {
            account,
            ..self.clone()
        }
    }

    fn with_version(&self, method_version: &'static str) -> Delivery {
        Delivery {
            method_version,
            ..self.clone()
        }
    }
}

fn months(year: u32, months: impl IntoIterator<Item = u32>) -> Vec<String> {
    let months = months.into_iter();
    months.map(|month| format!("{year}-{month:02}")).collect()
}

/// A row of `kilograms` on both bases.
fn single(kilograms: &'static str) -> Vec<Row> {
    vec![row("x", &[both(kilograms)])]
}

/// A row of `kilograms` that Azure's portal calls market-based.
fn by_portal(kilograms: &'static str) -> Vec<Row> {
    let label = row("x", &[on(M, kilograms)]);
    vec![Row {
        market_from: "label",
        ..label
    }]
}

/// The amounts of a service: scope 1, scope 2 on each basis, scope 3 on each
/// basis.
pub fn scopes(
    [first, second, second_market, third, third_market]: [&'static str; 5],
) -> Vec<Amount> {
    vec![
        both(first),
        on(L, second),
        on(M, second_market),
        Amount("3", "location", third, L),
        Amount("3", "market", third_market, M),
    ]
}

/// November of `GB-1`: 240 and 92.
pub fn google_november() -> Delivery {
    let row = |sub_account, service, amounts| Row {
        service: Some(service),
        ..row(sub_account, &scopes(amounts))
    };
    let rows = vec![
        row("shop", "Compute Engine", ["2", "100", "20", "38", "38"]),
        row("shop", "Cloud Storage", ["1", "10", "2", "9", "9"]),
        row("data", "BigQuery", ["2", "60", "0", "18", "18"]),
    ];
    let google = GOOGLE.with_account("GB-1").with_version("17");
    google.of("2026-11", rows)
}

/// November of `P-1`: 180 and 35.
pub fn amazon_november() -> Delivery {
    let row = |sub_account, service, amounts| Row {
        service: Some(service),
        ..row(sub_account, &scopes(amounts))
    };
    let rows = vec![
        row("111", "AmazonEC2", ["1", "80", "0", "29", "19"]),
        row("111", "Other", ["0", "20", "0", "10", "8"]),
        row("222", "AmazonS3", ["1", "30", "0", "9", "6"]),
    ];
    let amazon = AMAZON.with_account("P-1").with_version("v3.0.1");
    amazon.of("2026-11", rows)
}

/// November of `Z-1`: 20, market-based by the portal's label.
pub fn azure_november() -> Delivery {
    let amounts = [
        Amount("1", "both", "0.5", M),
        on(M, "4.5"),
        Amount("3", "market", "10", M),
        Amount("1", "both", "0", M),
        on(M, "1"),
        Amount("3", "market", "4", M),
    ];
    let rows = amounts.map(|amount| Row {
        market_from: "label",
        service: None,
        ..row("Z-1", &[amount])
    });
    let azure = AZURE.with_account("Z-1").with_version("");
    azure.of("2026-11", rows.into())
}

const NOVEMBER: [&str; 2] = ["2026-11-01", "2026-12-01"];
const OCTOBER: [&str; 2] = ["2026-10-01", "2026-11-01"];
const SINCE_SEPTEMBER: [&str; 2] = ["2026-09-01", "2026-11-01"];
const IN_2025: [&str; 2] = ["2025-01-01", "2026-01-01"];

pub const SUM: &str = "sum(E)";
const BY_PROVIDER: &str = "sum by (provider) (E)";
const BY_ACCOUNT: &str = "sum by (billing_account) (E)";
const ON_MARKET: &str = r#"basis="market""#;
const ON_LOCATION: &str = r#"basis="location""#;

fn case(
    tenant: &'static str,
    (query, filters): (&'static str, &'static str),
    range: [&'static str; 2],
    series: &[Shown],
    warnings: &[&'static str],
) -> Case {
    Case {
        tenant,
        query,
        filters,
        range,
        series: series.to_vec(),
        warnings: warnings.to_vec(),
    }
}

/// The same figure on both bases.
fn twice(kilograms: &'static str, months: &'static str) -> [Shown; 2] {
    ["location", "market"].map(|basis| (basis, kilograms, months, &[][..]))
}

/// Two tenants, 110 and 7 kg of the same account.
pub fn of_one_account(store: &mut Store) -> Vec<(Case, i128)> {
    let tenants = [("N1", 110), ("N1-other", 7)];
    store.of_each(&tenants).source("a", "aws", LM, 19, 1);
    store.publish(&AMAZON.with_account("111").of("2026-11", single("1")));
    let shown = twice("1", "2026-11");
    let asked = |(tenant, factor)| (case(tenant, (SUM, ""), NOVEMBER, &shown, &[]), factor);
    tenants.map(asked).into()
}

/// Those that say the same whenever they are asked.
pub fn of_past_months(store: &mut Store) -> Vec<Case> {
    let mut cases = Vec::new();
    for add in [
        six_months,
        two_accounts,
        three_clouds,
        bases_of_deliveries,
        horizons_and_gases,
        differing_totals,
        whole_years,
        what_rows_hold,
        two_clouds,
    ] {
        cases.extend(add(store));
    }
    cases
}

fn six_months(store: &mut Store) -> Vec<Case> {
    store.of("T7").source("a", "aws", LM, 19, 1);
    for (month, kilograms) in (6..).zip(["380", "400", "390", "410", "400", "420"]) {
        store.publish(&AMAZON.of(&format!("2026-{month:02}"), single(kilograms)));
    }
    let since_july = ["2026-07-01", "2026-12-01"];
    let series = twice("2020", "2026-07 to 2026-11");
    vec![case("T7", (SUM, ""), since_july, &series, &[])]
}

/// Google's two accounts, and two sources that began no import.
fn two_accounts(store: &mut Store) -> Vec<Case> {
    store.of("pair").source("g", "gcp", LM, 19, 1);
    store.source("e", "oci", LM, 19, 1);
    store.source("f", "aws", LM, 19, 1);
    store.publish(&google_november().with_account("G1"));
    let second = GOOGLE.with_account("G2").with_version("17");
    store.publish(&second.of("2026-11", single("10")));
    const ONE: &[(&str, &str)] = &[("provider", "gcp"), ("billing_account", "G1")];
    const TWO: &[(&str, &str)] = &[("provider", "gcp"), ("billing_account", "G2")];
    const GCP: &[(&str, &str)] = &[("provider", "gcp")];
    let month = "2026-11";
    let all = [
        ("location", "240", month, ONE),
        ("location", "10", month, TWO),
        ("market", "92", month, ONE),
        ("market", "10", month, TWO),
    ];
    let by_cloud = [
        ("location", "250", month, GCP),
        ("market", "102", month, GCP),
    ];
    let named = "nothing delivered yet: e, f";
    let first = [all[0], all[2]];
    let second = [all[1], all[3]];
    vec![
        case("pair", ("E", ""), NOVEMBER, &all, &[named]),
        case(
            "pair",
            ("sum without (billing_account) (E)", ""),
            NOVEMBER,
            &by_cloud,
            &[named],
        ),
        case(
            "pair",
            ("E", r#"billing_account="G1""#),
            NOVEMBER,
            &first,
            &[],
        ),
        case(
            "pair",
            ("E", r#"billing_account!="G1""#),
            NOVEMBER,
            &second,
            &[named],
        ),
        case(
            "pair",
            ("E", r#"billing_account=~".+""#),
            NOVEMBER,
            &all,
            &[],
        ),
        case(
            "pair",
            ("E", r#"billing_account!~".+""#),
            NOVEMBER,
            &[],
            &[named],
        ),
    ]
}

fn three_clouds(store: &mut Store) -> Vec<Case> {
    for tenant in ["B1", "B11"] {
        store.of(tenant).source("g", "gcp", LM, 21, 1);
        store.source("a", "aws", LM, 21, 1);
        store.publish(&google_november());
        store.publish(&amazon_november());
    }
    store.source("i", "imported", LM, 19, 1);
    let not_stated = row("x", &[Amount("1", "not_stated", "5", &[])]);
    store.publish(&delivery("i", "imported", "F").of("2026-11", vec![not_stated]));
    store.of("B1").source("z", "azure", M, 19, 1);
    store.publish(&azure_november());

    const AZURE: &str = r#"provider="azure""#;
    let month = "2026-11";
    let never = "location: without 1 account: never published on this basis (azure Z-1)";
    vec![
        case(
            "B1",
            (SUM, ""),
            NOVEMBER,
            &[
                ("location", "420", month, &[]),
                ("market", "147", month, &[]),
            ],
            &[
                never,
                "market: {20} of {147} kg rests on a portal label (azure)",
            ],
        ),
        case(
            "B1",
            (SUM, AZURE),
            NOVEMBER,
            &[("market", "20", month, &[])],
            &[
                never,
                "market: {20} of {20} kg rests on a portal label (azure)",
            ],
        ),
        case(
            "B11",
            (SUM, ""),
            NOVEMBER,
            &[
                ("location", "420", month, &[]),
                ("market", "127", month, &[]),
            ],
            &[
                "location, market: without 1 account: no total on this basis for 2026-11 \
                 (imported F)",
                "without {5} kg whose basis is not stated",
            ],
        ),
    ]
}

/// What a delivery and its rows say of a basis.
fn bases_of_deliveries(store: &mut Store) -> Vec<Case> {
    store.of("B7").source("g", "gcp", LM, 19, 1);
    store.publish(&GOOGLE.of(
        "2022-12",
        vec![row("x", &[on(L, "100"), Amount("1", "both", "0", L)])],
    ));
    store.publish(&GOOGLE.of("2023-01", vec![row("x", &[on(L, "100"), on(M, "40")])]));

    // Oracle's support is market-based only, and nothing.
    store.of("B6").source("o", "oci", LM, 19, 1);
    let computing = row("r", &[both("0"), on(L, "3"), on(M, "1")]);
    store.publish(&ORACLE.of("2026-11", vec![computing, row("sp", &[on(M, "0")])]));

    const HOURLY: &[&str] = &["market_hourly"];
    const THREE: &[&str] = &["location", "market", "market_hourly"];
    store.of("B9").source("g", "gcp", THREE, 19, 1);
    let of_three = vec![row("x", &[on(L, "100"), on(M, "30"), on(HOURLY, "55")])];
    store.publish(&Delivery {
        bases: THREE,
        ..GOOGLE.of("2026-11", of_three)
    });

    store.of("B12").source("g", "gcp", LM, 19, 1);
    let not_applicable = row("x", &[Amount("1", "not_applicable", "5", LM)]);
    store.publish(&GOOGLE.of("2026-11", vec![not_applicable]));

    // An import that was begun, and rows that nothing names.
    store.of("W1").source("a", "aws", LM, 19, 1);
    store.begin("a", "P-1", "2026-11");
    let unnamed = "00000000-0000-4000-8000-0000000000ff";
    let of_nobody = AMAZON.with_account("P-1").of("2026-11", Vec::new());
    for kilograms in ["110", "40"] {
        store.store(&of_nobody, &row("x", &[on(L, kilograms)]), unnamed);
    }

    // A month in which an account emitted nothing.
    store.of("nothing").source("z", "azure", M, 19, 1);
    store.publish(&AZURE.with_account("Z-1").of("2026-11", Vec::new()));

    let month = "2026-11";
    vec![
        case(
            "nothing",
            (BY_ACCOUNT, ""),
            NOVEMBER,
            &[("market", "0", month, &[("billing_account", "Z-1")])],
            &["location: without 1 account: never published on this basis (azure Z-1)"],
        ),
        case(
            "B7",
            (SUM, ""),
            ["2022-12-01", "2023-02-01"],
            &[
                ("location", "200", "2022-12 to 2023-01", &[]),
                ("market", "40", "2023-01", &[]),
            ],
            &["market: without 1 account: no total on this basis for 2022-12 (gcp G)"],
        ),
        case(
            "B6",
            (SUM, ""),
            NOVEMBER,
            &[("location", "3", month, &[]), ("market", "1", month, &[])],
            &["location: without part of 1 account: no total on this basis for 2026-11 (oci O)"],
        ),
        case(
            "B6",
            (SUM, ON_MARKET),
            NOVEMBER,
            &[("market", "1", month, &[])],
            &[],
        ),
        case(
            "B9",
            (SUM, ""),
            NOVEMBER,
            &[
                ("location", "100", month, &[]),
                ("market", "30", month, &[]),
                ("market_hourly", "55", month, &[]),
            ],
            &[],
        ),
        case("B12", (SUM, ""), NOVEMBER, &twice("5", month), &[]),
        case(
            "W1",
            (SUM, ""),
            NOVEMBER,
            &[],
            &[
                "location, market: without 1 account: published, not captured: \
               delivery unfinished for 2026-11 (aws P-1)",
            ],
        ),
    ]
}

fn horizons_and_gases(store: &mut Store) -> Vec<Case> {
    let short = |kilograms, basis: &'static [&'static str]| Row {
        gwp_years: Some(20),
        ..row(
            "short",
            &[Amount(
                "1",
                if basis.len() > 1 { "both" } else { basis[0] },
                kilograms,
                basis,
            )],
        )
    };
    store.of("short").source("g", "gcp", LM, 19, 1);
    let mut rows = single("10");
    rows.push(short("7", M));
    store.publish(&GOOGLE.of("2026-11", rows));

    // Beside one that lacks a basis, which it does not make up for.
    store.of("short-part").source("g", "gcp", LM, 19, 1);
    let rows = vec![
        row("a", &[both("10")]),
        row("b", &[on(M, "4")]),
        short("7", LM),
    ];
    store.publish(&GOOGLE.of("2026-11", rows));

    store.of("G3").source("g", "gcp", LM, 19, 1);
    store.source("o", "oci", LM, 19, 1);
    store.publish(&google_november());
    let carbon_dioxide = Row {
        gas: "CO2",
        ..row("x", &[both("2")])
    };
    store.publish(&ORACLE.of("2026-11", vec![carbon_dioxide]));

    store.of("G4").source("g", "gcp", LM, 19, 1);
    let mut google = google_november();
    google.rows.push(short("5", LM));
    store.publish(&google);

    let month = "2026-11";
    let in_part = "location: without part of 1 account: no total on this basis for 2026-11 (gcp G)";
    let scopes_differ = "location: as each cloud reports it: gcp scopes 1, 2 and 3; oci scope 1";
    vec![
        case(
            "short",
            (SUM, ""),
            NOVEMBER,
            &twice("10", month),
            &["market: without {7} kg with a 20-year horizon"],
        ),
        case(
            "short-part",
            (SUM, ""),
            NOVEMBER,
            &[("location", "10", month, &[]), ("market", "14", month, &[])],
            &[
                in_part,
                "location: without {7} kg with a 20-year horizon",
                "market: without {7} kg with a 20-year horizon",
            ],
        ),
        case(
            "G3",
            (SUM, ON_LOCATION),
            NOVEMBER,
            &[("location", "242", month, &[])],
            &[scopes_differ, "location: {2} kg are labelled CO2 (oci)"],
        ),
        case(
            "G3",
            (BY_PROVIDER, ON_LOCATION),
            NOVEMBER,
            &[
                ("location", "240", month, &[("provider", "gcp")]),
                ("location", "2", month, &[("provider", "oci")]),
            ],
            &[
                scopes_differ,
                "location: {2} kg are labelled CO2 (oci); oci: {2} of {2} kg",
            ],
        ),
        case(
            "G4",
            (SUM, ON_LOCATION),
            NOVEMBER,
            &[("location", "240", month, &[])],
            &["location: without {5} kg with a 20-year horizon"],
        ),
    ]
}

/// Totals of the cloud's own that differ from its scopes', and three numbers
/// that no binary fraction holds, in two orders.
fn differing_totals(store: &mut Store) -> Vec<Case> {
    let amounts = [both("1"), on(M, "10"), Amount("3", "both", "9", LM)];
    let with_total = |differences| Row {
        differences,
        ..row("x", &amounts)
    };
    store.of("S5").source("g", "gcp", LM, 19, 1);
    store.publish(&GOOGLE.of("2026-11", vec![with_total(&[("market", "0.0002")])]));
    store.of("S5-two").source("g", "gcp", LM, 19, 1);
    let rows = vec![
        with_total(&[("market", "1")]),
        with_total(&[("market", "-1")]),
    ];
    store.publish(&GOOGLE.of("2026-11", rows));
    let mut three = ["0.1", "0.2", "0.3"];
    for tenant in ["U4", "U4-turned"] {
        store.of(tenant).source("g", "gcp", LM, 19, 1);
        let rows = three.iter().flat_map(|kilograms| single(kilograms));
        store.publish(&GOOGLE.of("2026-11", rows.collect()));
        three.reverse();
    }

    let month = "2026-11";
    vec![
        case(
            "S5",
            (SUM, ON_MARKET),
            NOVEMBER,
            &[("market", "20", month, &[])],
            &[],
        ),
        case(
            "S5-two",
            (SUM, ON_MARKET),
            NOVEMBER,
            &[("market", "40", month, &[])],
            &[
                "market: the clouds' own totals differ from their scopes by {2} kg; \
               the scopes are counted",
            ],
        ),
        case("U4", (SUM, ""), NOVEMBER, &twice("0.6", month), &[]),
        case("U4-turned", (SUM, ""), NOVEMBER, &twice("0.6", month), &[]),
    ]
}

fn whole_years(store: &mut Store) -> Vec<Case> {
    store.of("T13").source("g", "gcp", LM, 19, 1);
    store.source("z", "azure", M, 19, 1);
    for month in months(2025, 1..=12) {
        store.publish(&GOOGLE.of(&month, single("100")));
    }
    store.publish(&AZURE.of("2025-12", by_portal("20")));

    store.of("V3").source("g", "gcp", LM, 19, 1);
    store.publish(&GOOGLE.with_version("16").of("2026-06", single("100")));
    store.publish(&GOOGLE.with_version("17").of("2026-07", single("120")));

    let of_year = "2025-01 to 2025-12";
    let summer = ["2026-06-01", "2026-08-01"];
    const JUNE: &[(&str, &str)] = &[("usage_month", "2026-06")];
    const JULY: &[(&str, &str)] = &[("usage_month", "2026-07")];
    vec![
        case(
            "T13",
            (SUM, ON_MARKET),
            IN_2025,
            &[("market", "1220", of_year, &[])],
            &[
                "market: without 1 account: before the first month held for 2025-01 to 2025-11 \
                 (azure Z)",
                "market: {20} of {1220} kg rests on a portal label (azure)",
                "market: as each cloud reports it: azure scope 2; gcp scope 1",
            ],
        ),
        case(
            "V3",
            (SUM, ON_LOCATION),
            summer,
            &[("location", "220", "2026-06 to 2026-07", &[])],
            &["holds more than one method version: gcp 16 and 17"],
        ),
        case(
            "V3",
            ("sum by (usage_month) (E)", ON_LOCATION),
            summer,
            &[
                ("location", "100", "2026-06", JUNE),
                ("location", "120", "2026-07", JULY),
            ],
            &[
                "holds more than one method version: gcp 16 and 17; 2026-06: gcp 16; \
               2026-07: gcp 17",
            ],
        ),
    ]
}

/// Negative amounts, and three accounts.
fn what_rows_hold(store: &mut Store) -> Vec<Case> {
    for tenant in ["Z6", "Z6-two"] {
        store.of(tenant).source("a", "aws", LM, 19, 1);
        let rows = vec![row("1", &[both("10")]), row("2", &[both("-2")])];
        store.publish(&AMAZON.of("2026-11", rows));
    }
    store.publish(&AMAZON.with_account("R").of("2026-11", single("8")));
    store.of("T8").source("g", "gcp", LM, 19, 1);
    store.source("a", "aws", LM, 19, 1);
    store.source("o", "oci", LM, 19, 1);
    for cloud in [GOOGLE, AMAZON, ORACLE] {
        store.publish(&cloud.with_account("A").of("2026-10", single("1")));
    }

    let month = "2026-11";
    let negative = [
        "location: holds negative figures (aws)",
        "market: holds negative figures (aws)",
    ];
    let of_account = [
        "location: holds negative figures (aws); P",
        "market: holds negative figures (aws); P",
    ];
    const OF_P: &[(&str, &str)] = &[("billing_account", "P")];
    const OF_R: &[(&str, &str)] = &[("billing_account", "R")];
    let by_account = [
        ("location", "8", month, OF_P),
        ("location", "8", month, OF_R),
        ("market", "8", month, OF_P),
        ("market", "8", month, OF_R),
    ];
    vec![
        case("Z6", (SUM, ""), NOVEMBER, &twice("8", month), &negative),
        case(
            "Z6-two",
            (SUM, ""),
            NOVEMBER,
            &twice("16", month),
            &negative,
        ),
        case(
            "Z6-two",
            (BY_ACCOUNT, ""),
            NOVEMBER,
            &by_account,
            &of_account,
        ),
        case(
            "Z6-two",
            (SUM, r#"billing_account="P""#),
            NOVEMBER,
            &twice("8", month),
            &negative,
        ),
        case("T8", (SUM, ""), OCTOBER, &twice("3", "2026-10"), &[]),
    ]
}

/// A month of a cloud whose scope 1 is nothing.
fn of_scopes(
    basis: &'static [&'static str],
    second: &'static str,
    third: Option<&'static str>,
) -> Vec<Row> {
    let mut amounts = vec![Amount("1", basis[0], "0", basis), on(basis, second)];
    amounts.extend(third.map(|third| Amount("3", basis[0], third, basis)));
    vec![row("x", &amounts)]
}

const CLOUD_P: Delivery = delivery_on(L, "p", "p", "P");
const CLOUD_Q: Delivery = delivery_on(L, "q", "q", "Q");

fn publish_p(store: &mut Store) {
    store.source("p", "p", L, 19, 1);
    store.publish(&CLOUD_P.of("2026-09", of_scopes(L, "100", None)));
    store.publish(&CLOUD_P.of("2026-10", of_scopes(L, "110", None)));
}

/// The four questions of the grid: `q` in October, both, both in two months,
/// and by cloud.
fn grid(
    tenant: &'static str,
    [of_q, october, two_months]: [&'static str; 3],
    [alone, of_both, since_september, by_cloud]: [&[&'static str]; 4],
) -> Vec<Case> {
    const P: &[(&str, &str)] = &[("provider", "p")];
    const Q: &[(&str, &str)] = &[("provider", "q")];
    let month = "2026-10";
    let shown = |kilograms, months| vec![("location", kilograms, months, &[][..])];
    let is_held = !of_q.is_empty();
    let mut clouds = vec![("location", "110", month, P)];
    clouds.extend(is_held.then_some(("location", of_q, month, Q)));
    let of_q = if is_held {
        shown(of_q, month)
    } else {
        Vec::new()
    };
    let only_q = r#"basis="location", provider="q""#;
    let both_months = shown(two_months, "2026-09 to 2026-10");
    vec![
        case(tenant, (SUM, only_q), OCTOBER, &of_q, alone),
        case(
            tenant,
            (SUM, ON_LOCATION),
            OCTOBER,
            &shown(october, month),
            of_both,
        ),
        case(
            tenant,
            (SUM, ON_LOCATION),
            SINCE_SEPTEMBER,
            &both_months,
            since_september,
        ),
        case(
            tenant,
            (BY_PROVIDER, ON_LOCATION),
            OCTOBER,
            &clouds,
            by_cloud,
        ),
    ]
}

fn two_clouds(store: &mut Store) -> Vec<Case> {
    for tenant in ["X0", "X2", "X4", "X5", "X7", "X8", "X9"] {
        publish_p(store.of(tenant));
        let (in_october, third) = match tenant {
            "X5" => ("40", Some("20")),
            "X7" => ("45", None),
            "X8" => ("0", None),
            "X9" => ("-2", None),
            _ => ("60", None),
        };
        let basis = if tenant == "X2" { M } else { L };
        store.source("q", "q", if tenant == "X2" { M } else { LM }, 19, 1);
        let of_q = Delivery {
            bases: basis,
            ..CLOUD_Q
        };
        if tenant == "X7" {
            // It is corrected, and then its October too.
            store.publish(&of_q.of("2026-09", of_scopes(basis, "50", None)));
            store.publish(&of_q.of("2026-10", of_scopes(basis, "60", None)));
        }
        let (in_september, third_before) = match tenant {
            "X5" => ("35", Some("15")),
            "X7" => ("45", None),
            _ => ("50", None),
        };
        let in_october = if tenant == "X7" { "48" } else { in_october };
        let newer = if tenant == "X4" { "2" } else { "1" };
        store.publish(&of_q.of("2026-09", of_scopes(basis, in_september, third_before)));
        let october = of_q.with_version(newer);
        store.publish(&october.of("2026-10", of_scopes(basis, in_october, third)));
    }
    let none: [&[&str]; 4] = [&[], &[], &[], &[]];
    let never: &[&str] = &["location: without 1 account: never published on this basis (q Q)"];
    let versions: &[&str] = &["holds more than one method version: q 1 and 2"];
    let differ: &[&str] =
        &["location: as each cloud reports it: p scopes 1 and 2; q scopes 1, 2 and 3"];
    let negative: &[&str] = &["location: holds negative figures (q)"];
    let negative_q: &[&str] = &["location: holds negative figures (q); q"];
    [
        grid("X0", ["60", "170", "320"], none),
        grid("X2", ["", "110", "210"], [never; 4]),
        grid("X4", ["60", "170", "320"], [&[], &[], versions, &[]]),
        grid("X5", ["60", "170", "320"], [&[], differ, differ, differ]),
        grid("X7", ["48", "158", "303"], none),
        grid("X8", ["0", "110", "260"], none),
        grid(
            "X9",
            ["-2", "108", "258"],
            [negative, negative, negative, negative_q],
        ),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// When a case is asked that says something else later.
pub struct Asked {
    pub now: &'static str,
    pub case: Case,
}

/// Those whose answer depends on the day.
pub fn of_a_day(store: &mut Store) -> Vec<Asked> {
    // Question 3: a year of three clouds.
    store.of("year").source("g", "gcp", LM, 21, 1);
    store.source("a", "aws", LM, 21, 1);
    store.source("z", "azure", M, 19, 1);
    store.publish(&google_november());
    store.publish(&amazon_november());
    store.publish(&azure_november());
    let azure = AZURE.with_account("Z-1").with_version("");
    store.publish(&azure.of("2026-10", Vec::new()));
    let amazon = AMAZON.with_account("P-1").with_version("v3.0.1");
    for month in months(2026, (1..=10).filter(|month| *month != 8)) {
        store.publish(&amazon.of(&month, single("100")));
    }
    let google = GOOGLE.with_account("GB-1").with_version("17");
    for month in months(2026, 9..=10) {
        store.publish(&google.of(&month, single("50")));
    }

    store.of("T6").source("g", "gcp", LM, 16, 1);
    store.source("z", "azure", M, 19, 1);
    for month in months(2026, 1..=12) {
        store.publish(&GOOGLE.of(&month, single("100")));
    }
    for month in months(2026, 1..=11) {
        store.publish(&AZURE.of(&month, by_portal("20")));
    }

    publish_p(store.of("X1"));
    store.source("q", "q", LM, 19, 1);
    store.publish(&CLOUD_Q.of("2026-09", of_scopes(L, "50", None)));

    store.of("two-reasons").source("p", "p", LM, 10, 1);
    store.source("q", "q", LM, 21, 1);
    store.source("r", "r", LM, 10, 1);
    let of_three = [
        delivery("p", "p", "P"),
        delivery("q", "q", "Q"),
        delivery("r", "r", "R"),
    ];
    for cloud in &of_three {
        store.publish(&cloud.of("2026-10", single("10")));
    }
    store.publish(&of_three[0].of("2026-11", single("10")));

    let on = |now, case| Asked { now, case };
    let noon = "2026-12-28T12:00";
    let in_2026 = ["2026-01-01", "2027-01-01"];
    let months_held = "2026-01 to 2026-07, 2026-09 to 2026-11";
    let not_yet = "2026-12: not yet published";
    let without_location = "location: without 3 accounts: 1 never published on this basis \
        (azure Z-1), 1 before the first month held for 2026-01 to 2026-08 (gcp GB-1), 1 not known \
        for 2026-08 (aws P-1)";
    let without_market = "market: without 3 accounts: 1 before the first month held for 2026-01 \
        to 2026-08 (gcp GB-1), 1 before the first month held for 2026-01 to 2026-09 (azure Z-1), \
        1 not known for 2026-08 (aws P-1)";
    let of_year = [
        ("location", "1420", months_held, &[][..]),
        ("market", "1147", months_held, &[][..]),
    ];
    const SEPTEMBER: &[(&str, &str)] = &[("usage_month", "2026-09")];
    const IN_OCTOBER: &[(&str, &str)] = &[("usage_month", "2026-10")];
    const IN_NOVEMBER: &[(&str, &str)] = &[("usage_month", "2026-11")];
    let mut by_month = Vec::new();
    for (basis, november) in [("location", "420"), ("market", "147")] {
        for month in BEFORE_AUGUST {
            by_month.push((basis, "100", month[0].1, month));
        }
        by_month.push((basis, "150", "2026-09", SEPTEMBER));
        by_month.push((basis, "150", "2026-10", IN_OCTOBER));
        by_month.push((basis, november, "2026-11", IN_NOVEMBER));
    }
    let label = "market: {20} of {1147} kg rests on a portal label (azure)";
    let label_by_month = "market: {20} of {1147} kg rests on a portal label (azure); 2026-11: \
        {20} of {147} kg";

    let new_year = "2027-01-17T12:00";
    let last_year = ["2026-01-17T12:00", new_year];
    let of_t6 = "market: without 1 account: not yet published for 2026-12 (azure Z)";
    let differ = "market: as each cloud reports it: azure scope 2; gcp scope 1";
    let both_wait = "2026-12: not yet published (azure Z); 2027-01: not yet published";
    const OF_AZURE: &[(&str, &str)] = &[("provider", "azure")];
    const OF_GOOGLE: &[(&str, &str)] = &[("provider", "gcp")];
    let whole = "2026-01 to 2026-12";
    let (to_november, ten) = ("2026-01 to 2026-11", "2026-02 to 2026-11");

    let in_november = "2026-11-10";
    let late_q: &[&str] = &["location: without 1 account: not yet published for 2026-10 (q Q)"];
    let mut asked = vec![
        on(
            noon,
            case(
                "year",
                (SUM, ""),
                in_2026,
                &of_year,
                &[not_yet, without_location, without_market, label],
            ),
        ),
        on(
            noon,
            case(
                "year",
                ("sum by (usage_month) (E)", ""),
                in_2026,
                &by_month,
                &[not_yet, without_location, without_market, label_by_month],
            ),
        ),
        on(
            new_year,
            case(
                "T6",
                (SUM, ON_MARKET),
                in_2026,
                &[("market", "1420", whole, &[])],
                &[
                    of_t6,
                    "market: {220} of {1420} kg rests on a portal label (azure)",
                    differ,
                ],
            ),
        ),
        on(
            new_year,
            case(
                "T6",
                (BY_PROVIDER, ON_MARKET),
                in_2026,
                &[
                    ("market", "220", to_november, OF_AZURE),
                    ("market", "1200", whole, OF_GOOGLE),
                ],
                &[
                    of_t6,
                    "market: {220} of {1420} kg rests on a portal label (azure); azure: {220} of \
                     {220} kg",
                    differ,
                ],
            ),
        ),
        // T16.
        on(
            new_year,
            case(
                "T6",
                (SUM, ON_MARKET),
                last_year,
                &[("market", "1200", ten, &[])],
                &[
                    both_wait,
                    "market: {200} of {1200} kg rests on a portal label (azure)",
                    differ,
                ],
            ),
        ),
        on(
            new_year,
            case(
                "T6",
                (BY_PROVIDER, ON_MARKET),
                last_year,
                &[
                    ("market", "200", ten, OF_AZURE),
                    ("market", "1000", ten, OF_GOOGLE),
                ],
                &[
                    both_wait,
                    "market: {200} of {1200} kg rests on a portal label (azure); azure: {200} of \
                     {200} kg",
                    differ,
                ],
            ),
        ),
        // X1h.
        on(
            in_november,
            case(
                "X1",
                (SUM, ON_LOCATION),
                ["2026-09-01", in_november],
                &[("location", "150", "2026-09", &[])],
                &["2026-10: not yet published (q Q)"],
            ),
        ),
        on(
            "2026-12-20",
            case(
                "two-reasons",
                (SUM, ""),
                ["2026-11-20", "2026-12-20"],
                &twice("30", "2026-10"),
                &[
                    "2026-11: not yet published (q Q), not known (r R); 2026-12: not yet \
                   published; showing 2026-10, the last published",
                ],
            ),
        ),
    ];
    let of_grid = grid("X1", ["", "110", "260"], [late_q; 4]);
    asked.extend(of_grid.into_iter().map(|case| on(in_november, case)));
    asked
}

const BEFORE_AUGUST: [&[(&str, &str)]; 7] = [
    &[("usage_month", "2026-01")],
    &[("usage_month", "2026-02")],
    &[("usage_month", "2026-03")],
    &[("usage_month", "2026-04")],
    &[("usage_month", "2026-05")],
    &[("usage_month", "2026-06")],
    &[("usage_month", "2026-07")],
];
