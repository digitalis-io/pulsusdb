//! Sources that are sent by day, stored as their deliveries would leave them,
//! and what an answer says of how far they are complete.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use pulsus_clickhouse::ChClient;
use pulsus_costql::coverage::{reported, scope_of};
use pulsus_costql::publication::Dates;
use pulsus_costql::source::{Manifest, Registration};
use pulsus_delivery::create::key_of;
use serde_json::{Value, json};

use super::costql::{BY_DAY, Reply, run};
use super::costql_query::{DAY, DECEMBER, JANUARY, NOVEMBER, OCTOBER, batch};

pub const HOUR: i64 = 3_600;
pub const SEPTEMBER: i64 = OCTOBER - 30 * DAY;

/// The beginning of a day, counted from 1 November: 31 is 1 December.
pub const fn day(number: i64) -> i64 {
    NOVEMBER + (number - 1) * DAY
}

/// A time as an answer writes it.
pub fn written(time: i64) -> String {
    let time = chrono::DateTime::from_timestamp(time, 0).expect("a time");
    time.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// A bill: its `invoice_month`, its beginning and its end.
#[derive(Clone, Copy, Debug)]
pub struct Invoice(pub &'static str, pub i64, pub i64);

/// Google's: a month begins at 08:00, or at 07:00 in summer.
pub const OF_NOVEMBER: Invoice = Invoice("202611", NOVEMBER + 7 * HOUR, DECEMBER + 8 * HOUR);
pub const OF_DECEMBER: Invoice = Invoice("202612", DECEMBER + 8 * HOUR, JANUARY + 8 * HOUR);

/// A source, and its manifests by their versions.
#[derive(Clone)]
pub struct Source {
    pub source_id: String,
    pub accounts: Vec<&'static str>,
    pub manifests: Vec<(u64, Value)>,
}

/// A manifest whose fields beside the required ones are these.
pub fn manifest_of(version: u64, fields: Value) -> Value {
    let mut manifest = json!({
        "mapping_version": version,
        "focus_version": "1.5",
        "datasets": ["CostAndUsage"],
        "sequence_elements": [],
    });
    for (name, value) in fields.as_object().expect("an object") {
        manifest[name] = value.clone();
    }
    manifest
}

impl Source {
    /// Sent by day.
    pub fn daily(source_id: &str, accounts: &[&'static str]) -> Source {
        Source::with(source_id, accounts, json!({ "scope_keys": BY_DAY }))
    }

    /// Sent by day, and complete by the hour so many hours later.
    pub fn hourly(source_id: &str, accounts: &[&'static str], delay: u32) -> Source {
        let time = json!({"granularity": "hour", "export_delay_hours": delay});
        let fields = json!({"scope_keys": BY_DAY, "time": time});
        Source::with(source_id, accounts, fields)
    }

    pub fn with(source_id: &str, accounts: &[&'static str], fields: Value) -> Source {
        Source {
            source_id: source_id.to_owned(),
            accounts: accounts.to_vec(),
            manifests: vec![(1, manifest_of(1, fields))],
        }
    }

    /// The providers that its newest manifest names.
    pub fn of_provider(mut self, provider: &str) -> Source {
        let (_, newest) = self.manifests.last_mut().expect("a manifest");
        newest["providers"] = json!([provider]);
        self
    }

    pub fn registration(&self) -> String {
        let registration = json!({
            "source_id": self.source_id,
            "account_scope": self.accounts,
            "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24},
        });
        registration.to_string()
    }
}

/// A charge of an hour: its beginning, and its amounts in hundredths.
#[derive(Clone, Copy, Debug)]
pub struct Charge {
    pub start: i64,
    pub amount: i64,
    pub list: Option<i64>,
    pub contracted: Option<i64>,
    pub resource: Option<&'static str>,
    /// Its account and its bill, where they are not the delivery's.
    pub on: Option<(&'static str, Invoice)>,
    pub described: Described,
}

/// What else a line says.
#[derive(Clone, Copy, Debug)]
pub struct Described {
    /// What was billed, where it is not the amount.
    pub billed: Option<i64>,
    /// The ID and the name.
    pub sub_account: Option<(&'static str, &'static str)>,
    pub resource_name: Option<&'static str>,
    pub tags: Option<&'static str>,
}

impl Described {
    pub const NOTHING: Described = Described {
        billed: None,
        sub_account: None,
        resource_name: None,
        tags: None,
    };
}

/// One that costs the same at every price.
pub const fn charge(start: i64, amount: i64) -> Charge {
    Charge {
        start,
        amount,
        list: Some(amount),
        contracted: Some(amount),
        resource: None,
        on: None,
        described: Described::NOTHING,
    }
}

/// A delivery that is published.
#[derive(Clone, Debug)]
pub struct Delivery {
    pub source_id: String,
    /// Empty when the source's scopes name none.
    pub account: &'static str,
    pub invoice: Invoice,
    pub day: i64,
    pub read_at: i64,
    pub arrived_at: i64,
    pub charges: Vec<Charge>,
}

/// A day of November's bill, read and sent on the next at 02:00, with one
/// charge of 1.00 at noon.
pub fn sent(source_id: &str, account: &'static str, of_day: i64) -> Delivery {
    let read_at = of_day + DAY + 2 * HOUR;
    Delivery {
        source_id: source_id.to_owned(),
        account,
        invoice: OF_NOVEMBER,
        day: of_day,
        read_at,
        arrived_at: read_at,
        charges: vec![charge(of_day + 12 * HOUR, 100)],
    }
}

/// One of 1.00 for each of these hours of `of_day`.
pub fn hours(of_day: i64, hours: std::ops::Range<i64>, amount: i64) -> Vec<Charge> {
    hours
        .map(|hour| charge(of_day + hour * HOUR, amount))
        .collect()
}

impl Delivery {
    /// Read and sent then.
    pub fn at(self, time: i64) -> Delivery {
        Delivery {
            read_at: time,
            arrived_at: time,
            ..self
        }
    }

    pub fn of(self, invoice: Invoice) -> Delivery {
        Delivery { invoice, ..self }
    }

    pub fn with(self, charges: Vec<Charge>) -> Delivery {
        Delivery { charges, ..self }
    }

    pub fn without_lines(self) -> Delivery {
        self.with(Vec::new())
    }

    fn text_of(&self, key: &str) -> String {
        match key {
            "BillingAccountId" => self.account.to_owned(),
            "invoice_month" => self.invoice.0.to_owned(),
            "BillingPeriodStart" => written(self.invoice.1)[..10].to_owned(),
            "ChargePeriodStart" => written(self.day)[..10].to_owned(),
            other => panic!("no text for {other}"),
        }
    }
}

/// A tenant's sources and deliveries, in the order in which these came.
pub struct Books {
    pub sources: Vec<Source>,
    pub deliveries: Vec<Delivery>,
}

/// A text, or none, in SQL.
fn literal(text: Option<&str>) -> String {
    match text {
        Some(text) => format!("'{}'", text.replace('\\', r"\\").replace('\'', r"\'")),
        None => "NULL".to_owned(),
    }
}

fn texts(values: &[String]) -> String {
    let quoted: Vec<String> = values.iter().map(|value| format!("'{value}'")).collect();
    format!("[{}]", quoted.join(","))
}

impl Books {
    /// One source with its deliveries.
    pub fn of_source(&self, source_id: &str) -> Books {
        let sources = self.sources.iter();
        let deliveries = self.deliveries.iter();
        Books {
            sources: sources
                .filter(|source| source.source_id == source_id)
                .cloned()
                .collect(),
            deliveries: deliveries
                .filter(|delivery| delivery.source_id == source_id)
                .cloned()
                .collect(),
        }
    }

    /// Stores them for `tenant` with their amounts times `factor`. A delivery
    /// goes to one of `clients`, which are one of each shard.
    pub async fn store(&self, database: &str, clients: &[&ChClient], tenant: &str, factor: i64) {
        self.store_sources(database, clients[0], tenant).await;
        self.store_deliveries(database, clients, tenant, factor, 1)
            .await;
    }

    /// The deliveries alone, published from `epoch` on.
    pub async fn store_deliveries(
        &self,
        database: &str,
        clients: &[&ChClient],
        tenant: &str,
        factor: i64,
        epoch: u64,
    ) {
        let of_source: HashMap<&str, &Source> = self
            .sources
            .iter()
            .map(|source| (source.source_id.as_str(), source))
            .collect();
        let mut lines: Vec<Vec<String>> = vec![Vec::new(); clients.len()];
        let mut publications = Vec::new();
        let mut of_scopes: HashMap<u128, Dates> = HashMap::new();
        for (epoch, delivery) in (epoch..).zip(&self.deliveries) {
            let source = of_source[delivery.source_id.as_str()];
            let (version, content) = source.manifests.last().expect("a manifest");
            let currency = match source.source_id.starts_with("aws") {
                true => "USD",
                false => "GBP",
            };
            let provider = content["providers"][0].as_str().unwrap_or("Google Cloud");
            // Where a source's scopes name no account, the first has the lines.
            let account = match delivery.account {
                "" => source.accounts[0],
                account => account,
            };
            let bill_of = |charge: &Charge| charge.on.unwrap_or((account, delivery.invoice));
            let amount = |hundredths: Option<i64>| match hundredths {
                Some(hundredths) => {
                    let amount = hundredths * factor;
                    let sign = if amount < 0 { "-" } else { "" };
                    let amount = amount.abs();
                    format!("{sign}{}.{:02}", amount / 100, amount % 100)
                }
                None => "NULL".to_owned(),
            };
            let to = &mut lines[epoch as usize % clients.len()];
            to.extend((1..).zip(&delivery.charges).map(|(ordinal, charge)| {
                let (account, Invoice(_, billed_from, billed_until)) = bill_of(charge);
                let described = charge.described;
                let (sub_account, its_name) = described.sub_account.unzip();
                format!(
                    "('{tenant}','{}','{}',{ordinal},'{provider}','{account}','Compute Engine',\
                     '{currency}',{},{},{},{},{},{},{billed_from},{billed_until},{},{},{},{},{})",
                    source.source_id,
                    batch(epoch),
                    amount(described.billed.or(Some(charge.amount))),
                    amount(Some(charge.amount)),
                    amount(charge.list),
                    amount(charge.contracted),
                    charge.start,
                    charge.start + HOUR,
                    literal(charge.resource),
                    literal(sub_account),
                    literal(its_name),
                    literal(described.resource_name),
                    literal(described.tags),
                )
            }));

            let manifest = Manifest::parse(content.to_string().as_bytes()).expect("a manifest");
            let registration = source.registration();
            let registration = Registration::parse(registration.as_bytes()).expect("accepted");
            let keys = manifest.scope_keys.iter().flatten();
            let scope: Vec<String> = match keys.clone().count() {
                0 => vec![delivery.invoice.0.to_owned()],
                _ => keys.map(|key| delivery.text_of(key)).collect(),
            };
            let scope_key = key_of(&json!([source.source_id, "CostAndUsage", scope]));
            let second = |time: i64| u32::try_from(time).expect("a time that a column holds");
            let starts = || delivery.charges.iter().map(|charge| charge.start);
            let bills: BTreeSet<(&str, u32, u32)> = delivery
                .charges
                .iter()
                .map(|charge| {
                    let (account, Invoice(_, from, until)) = bill_of(charge);
                    (account, second(from), second(until))
                })
                .collect();
            let own = match (starts().min(), starts().max()) {
                (Some(first), Some(last)) => Dates {
                    charged_from: second(first),
                    charged_until: second(last + HOUR),
                    billed_from: bills.iter().map(|bill| bill.1).min().unwrap_or(u32::MAX),
                    billed_until: bills.iter().map(|bill| bill.2).max().unwrap_or(0),
                },
                _ => Dates::NONE,
            };
            let bills: Vec<String> = bills
                .iter()
                .map(|(account, from, until)| format!("('{account}',{from},{until})"))
                .collect();
            let dates = of_scopes.entry(scope_key).or_insert(Dates::NONE);
            *dates = dates.widened(own);
            let scope_says = scope_of(&scope, &manifest, &registration).expect("accepted");
            let says = reported(
                &scope_says,
                dates.bills(),
                &manifest,
                &registration,
                Some(second(delivery.read_at)),
                delivery.arrived_at * 1_000,
            );
            let batches = match delivery.charges.len() {
                0 => Vec::new(),
                _ => vec![batch(epoch)],
            };
            publications.push(format!(
                "('{tenant}',{epoch},'{}','CostAndUsage',{},{scope_key},[],{version},'i{epoch}',1,\
                 {},{},{},{},{},{},'{}',{},{},{},{},[{}],{}.000,{}.000,{epoch})",
                source.source_id,
                texts(&scope),
                texts(&batches),
                delivery.charges.len(),
                dates.charged_from,
                dates.charged_until,
                dates.billed_from,
                dates.billed_until,
                says.account,
                says.day_begun,
                says.day_ended,
                says.known_until,
                u8::from(says.caught_up),
                bills.join(","),
                delivery.arrived_at,
                delivery.arrived_at,
            ));
        }
        for (client, lines) in clients.iter().zip(&lines) {
            for some in lines.chunks(5_000) {
                let sql = format!(
                    "INSERT INTO {database}.focus_rows_CostAndUsage (tenant_id, source_id, \
                     batch_id, row_ordinal, ServiceProviderName, BillingAccountId, ServiceName, \
                     BillingCurrency, BilledCost, EffectiveCost, ListCost, ContractedCost, \
                     ChargePeriodStart, ChargePeriodEnd, BillingPeriodStart, BillingPeriodEnd, \
                     ResourceId, SubAccountId, SubAccountName, ResourceName, Tags) VALUES {}",
                    some.join(",")
                );
                run(client, &sql).await;
            }
        }
        if !publications.is_empty() {
            let sql = format!(
                "INSERT INTO {database}.cost_publications (tenant_id, epoch, source_id, dataset, \
                 scope, scope_key, sequence, mapping_version, identity, attempt, batches, \
                 row_count, charged_from, charged_until, billed_from, billed_until, \
                 reported_account, day_begun, day_ended, known_until, caught_up, bills, \
                 arrived_at, published_at, claim_id) VALUES {}",
                publications.join(",")
            );
            run(clients[0], &sql).await;
        }
    }

    pub async fn store_sources(&self, database: &str, client: &ChClient, tenant: &str) {
        let mut sources = Vec::new();
        let mut manifests = Vec::new();
        for (claim, source) in (1..).zip(&self.sources) {
            let source_id = &source.source_id;
            let registration = source.registration();
            sources.push(format!(
                "('{tenant}','{source_id}','s','{registration}',{DECEMBER},{claim})"
            ));
            manifests.extend(source.manifests.iter().map(|(version, content)| {
                format!(
                    "('{tenant}','{source_id}',{version},'s','{content}',{DECEMBER},\
                     {claim}00{version})"
                )
            }));
        }
        for (table, columns, rows) in [
            ("cost_sources", "", sources),
            ("cost_manifests", "mapping_version, ", manifests),
        ] {
            let sql = format!(
                "INSERT INTO {database}.{table} (tenant_id, source_id, {columns}sha256, content, \
                 registered_at, claim_id) VALUES {}",
                rows.join(",")
            );
            run(client, &sql).await;
        }
    }
}

/// The four sources of 3 December, 12:00: two that are sent by day and by the
/// hour, one that sends a file for each month, and one that has sent nothing.
pub fn four_sources() -> Books {
    const NO_LIST_PRICE: i64 = DECEMBER + 20 * HOUR;
    const NO_CONTRACTED_PRICE: i64 = day(30) + 5 * HOUR;
    let of_main = |charge: Charge| Charge {
        list: (charge.start != NO_LIST_PRICE).then_some(120),
        contracted: (charge.start != NO_CONTRACTED_PRICE).then_some(110),
        ..charge
    };
    let of_two = |charge: Charge| Charge {
        contracted: Some(9),
        ..charge
    };
    // 1 November begins with its bill, and 1 December is on two.
    let to_first_of_december = |source_id: &str, account, amount| {
        let mut deliveries: Vec<Delivery> = (1..=31)
            .map(|number| {
                let of_day = match number {
                    1 => 7..24,
                    31 => 0..8,
                    _ => 0..24,
                };
                sent(source_id, account, day(number)).with(hours(day(number), of_day, amount))
            })
            .collect();
        let first = sent(source_id, account, DECEMBER).of(OF_DECEMBER);
        deliveries.push(first.with(hours(DECEMBER, 8..24, amount)));
        deliveries
    };
    let (second, third) = (day(32), day(33));

    let mut of_b = to_first_of_december("gcp-two", "B", 10);
    of_b[29].charges.clear();
    let last = sent("gcp-two", "B", second).of(OF_DECEMBER);
    of_b.push(last.with(hours(second, 0..22, 10)));

    let mut of_a = to_first_of_december("gcp-main", "A", 100);
    let whole = sent("gcp-main", "A", second).of(OF_DECEMBER);
    of_a.push(whole.with(hours(second, 0..24, 100)));
    let last = sent("gcp-main", "A", third).of(OF_DECEMBER);
    let last = last.with(hours(third, 0..6, 100));
    of_a.push(last.at(third + 8 * HOUR + 600));

    let november = Invoice("202611", NOVEMBER, DECEMBER);
    let december = Invoice("202612", DECEMBER, JANUARY);
    let of_month = |invoice: Invoice, hours_of: std::ops::Range<i64>| {
        let file = sent("aws-main", "", invoice.1).of(invoice);
        let file = file.with(hours(invoice.1, hours_of, 100));
        file.at(third + 7 * HOUR)
    };
    let of_c = [of_month(november, 0..30 * 24), of_month(december, 0..55)];

    let with_prices = |deliveries: Vec<Delivery>, price: &dyn Fn(Charge) -> Charge| {
        let deliveries = deliveries.into_iter();
        let priced = deliveries.map(|delivery| {
            let charges = delivery.charges.iter().copied().map(price).collect();
            delivery.with(charges)
        });
        priced.collect::<Vec<Delivery>>()
    };
    Books {
        sources: vec![
            Source::hourly("gcp-main", &["A"], 24).of_provider("Google Cloud"),
            Source::hourly("gcp-two", &["B"], 24).of_provider("Google Cloud"),
            Source::with("aws-main", &["C"], json!({})).of_provider("AWS"),
            Source::with("azure-main", &["E"], json!({})).of_provider("Azure"),
        ],
        deliveries: [
            with_prices(of_b, &of_two),
            of_c.to_vec(),
            with_prices(of_a, &of_main),
        ]
        .concat(),
    }
}

// --- What is answered ---

/// An answer's JSON.
pub fn shown(reply: &Reply) -> Value {
    assert_eq!(reply.status, 200, "{}", reply.body);
    serde_json::from_str(&reply.body).expect("a JSON answer")
}

/// Of each source in scope its start and its cutoff.
pub fn complete_until(shown: &Value) -> BTreeMap<String, Option<(String, String)>> {
    let sources = shown["cost"]["complete_until"].as_array();
    let text = |value: &Value| value.as_str().map(str::to_owned);
    sources
        .expect("the sources")
        .iter()
        .map(|source| {
            let limits = text(&source["from"]).zip(text(&source["until"]));
            (text(&source["source_id"]).expect("an ID"), limits)
        })
        .collect()
}

pub fn warnings(shown: &Value) -> Vec<String> {
    let warnings = shown["warnings"].as_array().into_iter().flatten();
    let warnings = warnings.map(|warning| warning.as_str().expect("a text").to_owned());
    warnings.collect()
}

/// Every amount, by the values of the labels in `by` and, in a chart, by the
/// point's time.
pub fn amounts(shown: &Value, by: &[&str]) -> Vec<(String, String)> {
    let series = shown["data"]["result"].as_array().expect("the series");
    let mut amounts = Vec::new();
    for series in series {
        let labels = by.iter().map(|label| series["metric"][label].as_str());
        let labels: Vec<&str> = labels.map(Option::unwrap_or_default).collect();
        let labels = labels.join("/");
        let amount = |point: &Value| point[1].as_str().expect("an amount").to_owned();
        if series["value"].is_array() {
            amounts.push((labels.clone(), amount(&series["value"])));
        }
        for point in series["values"].as_array().into_iter().flatten() {
            let time = written(point[0].as_i64().expect("whole seconds"));
            amounts.push((
                format!("{labels} {}", &time[..13]).trim().to_owned(),
                amount(point),
            ));
        }
    }
    amounts
}
