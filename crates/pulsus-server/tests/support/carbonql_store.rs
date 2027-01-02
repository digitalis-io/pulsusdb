//! Emissions written straight into CarbonQL's tables (issue #1147), for the
//! suites that ask about them: for a tenant, and with seven times the amounts
//! for a second one that has the same accounts and batches.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use pulsus_clickhouse::ChClient;
use serde_json::{Value, json};

use super::carbonql::{Month, example};
use super::costql::{run, with};

/// How much more the second tenant has.
pub const MORE: i128 = 7;
pub const LM: &[&str] = &["location", "market"];
pub const LOCATION: &[&str] = &["location"];
pub const MARKET: &[&str] = &["market"];

/// The second tenant's name.
pub fn more_of(tenant: &str) -> String {
    format!("{tenant}-more")
}

/// A decimal number times `factor`, as it is printed: no zeros at its end.
pub fn times(number: &str, factor: i128) -> String {
    let (whole, part) = number.split_once('.').unwrap_or((number, ""));
    let units: i128 = format!("{whole}{part}").parse().expect("a number");
    let scale = 10_i128.pow(part.len() as u32);
    let units = units * factor;
    let sign = if units < 0 { "-" } else { "" };
    let (whole, rest) = (units.abs() / scale, units.abs() % scale);
    if rest == 0 {
        return format!("{sign}{whole}");
    }
    let rest = format!("{rest:0width$}", width = part.len());
    format!("{sign}{whole}.{}", rest.trim_end_matches('0'))
}

/// Kilograms of a scope on a basis, and the bases whose total they are in.
#[derive(Clone, Copy)]
pub struct Amount(
    pub &'static str,
    pub &'static str,
    pub &'static str,
    pub &'static [&'static str],
);

/// So many kilograms of scope 1 on both bases.
pub fn both(kilograms: &'static str) -> Amount {
    Amount("1", "both", kilograms, LM)
}

/// So many kilograms of scope 2 on one basis.
pub fn on(basis: &'static [&'static str], kilograms: &'static str) -> Amount {
    Amount("2", basis[0], kilograms, basis)
}

#[derive(Clone)]
pub struct Row {
    /// Empty: the cloud gives no ID.
    pub sub_account: &'static str,
    /// Empty: it gives no number.
    pub sub_account_number: &'static str,
    pub service: Option<&'static str>,
    /// What tells it apart for its sender; `None`: its place.
    pub resource: Option<&'static str>,
    pub amounts: Vec<Amount>,
    pub gas: &'static str,
    pub gwp_years: Option<u16>,
    pub market_from: &'static str,
    /// By how much the cloud's own total on a basis is higher.
    pub differences: &'static [(&'static str, &'static str)],
}

/// A text, and nothing for an empty one.
fn text_of(text: &str) -> Option<&str> {
    Some(text).filter(|text| !text.is_empty())
}

pub fn row(sub_account: &'static str, amounts: &[Amount]) -> Row {
    Row {
        sub_account,
        sub_account_number: "",
        service: Some("s"),
        resource: None,
        amounts: amounts.to_vec(),
        gas: "CO2e",
        gwp_years: None,
        market_from: "data",
        differences: &[],
    }
}

/// A month of an account as it is published.
#[derive(Clone)]
pub struct Delivery {
    pub source_id: &'static str,
    pub provider: &'static str,
    pub account: &'static str,
    pub month: String,
    pub bases: &'static [&'static str],
    pub method_version: &'static str,
    pub rows: Vec<Row>,
}

/// A read that made no delivery, as its row has it.
pub struct Read {
    pub source_id: &'static str,
    pub provider: &'static str,
    pub account: &'static str,
    pub month: &'static str,
    pub outcome: &'static str,
    /// Such as `2026-12-20 06:00:00`.
    pub read_at: &'static str,
    pub reason: &'static str,
}

/// When a delivery was read, if it is not said.
const DELIVERED_AT: &str = "2026-12-16 06:00:00";

impl Delivery {
    /// Its rows as their sender has them, each amount `factor` times as
    /// large. The key of a row is its `resource_id`.
    pub fn sent(&self, factor: i128) -> Month {
        let lines = self.rows.iter().enumerate().map(|(place, row)| {
            let amounts = row
                .amounts
                .iter()
                .map(|Amount(scope, basis, kilograms, _)| {
                    json!({
                        "measure": "emissions", "scope": scope, "basis": basis,
                        "value": times(kilograms, factor), "unit": "kgCO2e",
                    })
                });
            let resource = row.resource.map_or(format!("r{place}"), str::to_owned);
            json!({
                "provider": self.provider, "billing_account_id": self.account,
                "sub_account_id": text_of(row.sub_account),
                "sub_account_number": text_of(row.sub_account_number),
                "cloud_service": row.service,
                "resource_id": resource, "place_level": "not_given",
                "period_start": format!("{}-01", self.month),
                "period_end": format!("{}-02", self.month),
                "method_version": self.version(), "market_from": row.market_from,
                "amounts": amounts.collect::<Vec<_>>(), "delivered": {},
            })
            .to_string()
        });
        Month::of_lines(lines.collect())
    }

    /// `None`: the cloud names none.
    pub fn version(&self) -> Option<&str> {
        text_of(self.method_version)
    }
}

/// What tenants have, until it is written.
#[derive(Default)]
pub struct Store {
    /// Whose what follows is, and how many times as much.
    tenants: Vec<(String, i128)>,
    epoch: u64,
    /// The rows of each table.
    rows: BTreeMap<&'static str, Vec<String>>,
}

impl Store {
    /// What follows is `tenant`'s and, seven times as much, the other's.
    pub fn of(&mut self, tenant: &str) -> &mut Store {
        self.of_each(&[(tenant, 1), (&more_of(tenant), MORE)])
    }

    /// What follows is each of these tenants', so many times as much.
    pub fn of_each(&mut self, tenants: &[(&str, i128)]) -> &mut Store {
        let tenants = tenants.iter();
        let tenants = tenants.map(|(tenant, factor)| ((*tenant).to_owned(), *factor));
        self.tenants = tenants.collect();
        self
    }

    /// Writes what is kept: the figures in equal shares to `clients`, the
    /// rest to the first.
    pub async fn write(&mut self, clients: &[&ChClient], database: &str) {
        for (table, rows) in std::mem::take(&mut self.rows) {
            let shares = if table == "carbon_rows" {
                clients.len()
            } else {
                1
            };
            let share = rows.len().div_ceil(shares);
            for (rows, client) in rows.chunks(share).zip(clients) {
                let into = format!("INSERT INTO {database}.{table} FORMAT JSONEachRow");
                run(client, &format!("{into}\n{}", rows.join("\n"))).await;
            }
        }
    }

    /// Keeps the rows that `of` makes for each tenant.
    fn insert(&mut self, table: &'static str, of: impl Fn(&str, i128) -> Vec<Value>) {
        for (tenant, factor) in &self.tenants {
            let rows = of(tenant, *factor);
            let rows = rows.iter().map(Value::to_string);
            self.rows.entry(table).or_default().extend(rows);
        }
    }

    /// Registers a source, by its first manifest or a later one.
    pub fn source(
        &mut self,
        source_id: &str,
        provider: &str,
        bases: &[&str],
        published_by_day: u8,
        version: u64,
    ) {
        let first: Value = serde_json::from_str(example::MANIFEST_1).expect("a manifest");
        let own = json!({
            "mapping_version": version,
            "provider": provider,
            "publishes": {"bases": bases, "scopes_in": "one_row"},
            "published_by_day": published_by_day,
        });
        let content = with(&first, own).to_string();
        let of = |tenant: &str, _| {
            vec![json!({
                "tenant_id": tenant, "source_id": source_id, "mapping_version": version,
                "sha256": "", "content": content, "registered_at": "2026-01-01 00:00:00",
                "claim_id": "1",
            })]
        };
        self.insert("carbon_manifests", of);
    }

    /// Begins an import, which publishes nothing, and was read at `read_at`.
    pub fn begin(&mut self, source_id: &str, account: &str, month: &str, read_at: &str) {
        let read_at = format!("{}Z", read_at.replace(' ', "T"));
        let content = json!({"scope": [account, month], "read_at": read_at}).to_string();
        let of = |tenant: &str, _| {
            vec![json!({
                "tenant_id": tenant, "identity": format!("{source_id}{account}{month}"),
                "attempt": 1, "source_id": source_id, "content_hash": "", "content": content,
                "quarantine_reason": "", "validate_only": false,
                "created_at": "2026-12-01 00:00:00", "claim_id": "1",
            })]
        };
        self.insert("carbon_imports", of);
    }

    /// Publishes a delivery, with each row in a batch of its own.
    pub fn publish(&mut self, delivery: &Delivery) {
        self.publish_read(delivery, DELIVERED_AT);
    }

    /// The same for one that was read at `read_at`.
    pub fn publish_read(&mut self, delivery: &Delivery, read_at: &str) {
        self.epoch += 1;
        let epoch = self.epoch;
        let Delivery {
            source_id,
            provider,
            account,
            month,
            bases,
            method_version,
            rows,
        } = delivery;
        self.begin(source_id, account, month, read_at);
        let batch = |place: usize| format!("00000000-0000-4000-8000-{epoch:08x}{place:04x}");
        let batches: Vec<String> = (0..rows.len()).map(batch).collect();
        for (place, row) in rows.iter().enumerate() {
            self.store(delivery, row, &batch(place));
        }
        let named = rows.iter().filter_map(|row| {
            let number = match row.sub_account {
                "" => row.sub_account_number,
                _ => "",
            };
            let is_named = !(row.sub_account.is_empty() && number.is_empty());
            is_named.then_some([row.sub_account, number])
        });
        let sub_accounts: BTreeSet<[&str; 2]> = named.collect();
        let sub_accounts: Vec<Value> = sub_accounts
            .into_iter()
            .map(|[id, number]| json!({"id": id, "number": number}))
            .collect();
        let of = |tenant: &str, _| {
            let publication = json!({
                "tenant_id": tenant, "epoch": epoch, "source_id": source_id,
                "scope": [account, month], "scope_key": epoch.to_string(), "sequence": [epoch],
                "mapping_version": 1, "identity": format!("{source_id}{account}{month}"),
                "attempt": 1, "batches": batches, "row_count": rows.len(), "provider": provider,
                "billing_account_id": account, "usage_month": format!("{month}-01"),
                "bases": bases, "method_version": method_version,
                "outcome": "delivered", "read_at": read_at, "sub_accounts": sub_accounts,
                "cloud_time": "2026-12-15 00:00:00", "arrived_at": "2026-12-20 00:00:00",
                "published_at": "2026-12-20 00:00:00", "claim_id": "1",
            });
            // As two servers hold it, of which each is asked.
            vec![publication.clone(), publication]
        };
        self.insert("carbon_publications", of);
    }

    /// Records a read. An `unchanged` has the sequence that is next.
    pub fn record(&mut self, read: &Read) {
        self.epoch += 1;
        let epoch = self.epoch;
        let sequence = if read.outcome == "unchanged" {
            vec![epoch]
        } else {
            Vec::new()
        };
        let Read {
            source_id,
            provider,
            account,
            month,
            outcome,
            read_at,
            reason,
        } = read;
        let of = |tenant: &str, _| {
            vec![json!({
                "tenant_id": tenant, "epoch": epoch, "source_id": source_id,
                "scope": [account, month], "scope_key": epoch.to_string(), "sequence": sequence,
                "mapping_version": 0, "identity": "", "attempt": 0, "batches": [],
                "row_count": 0, "provider": provider, "billing_account_id": account,
                "usage_month": format!("{month}-01"), "bases": [], "method_version": "",
                "cloud_time": "1970-01-01 00:00:00", "outcome": outcome, "read_at": read_at,
                "reason": reason, "arrived_at": "2026-12-20 00:00:00",
                "published_at": "2026-12-20 00:00:00", "claim_id": "1",
            })]
        };
        self.insert("carbon_publications", of);
    }

    /// Stores a row of `delivery` in `batch`.
    pub fn store(&mut self, delivery: &Delivery, row: &Row, batch: &str) {
        let (year, month) = delivery.month.split_once('-').expect("a month");
        let number = |digits: &str| -> u32 { digits.parse().expect("a number") };
        let (year, month) = (number(year), number(month));
        let end = format!("{}-{:02}-01", year + month / 12, month % 12 + 1);
        let of = |tenant: &str, factor| {
            let amounts = || row.amounts.iter();
            let differences: serde_json::Map<String, Value> = row
                .differences
                .iter()
                .map(|(basis, more)| ((*basis).to_owned(), json!(times(more, factor))))
                .collect();
            vec![json!({
                "tenant_id": tenant, "usage_month": format!("{}-01", delivery.month),
                "batch_id": batch, "row_id": "0123456789abcdef", "provider": delivery.provider,
                "billing_account_id": delivery.account,
                "sub_account_id": text_of(row.sub_account),
                "sub_account_number": text_of(row.sub_account_number),
                "cloud_service": row.service, "place_level": "not_given",
                "period_start": format!("{}-01", delivery.month), "period_end": end,
                "method_version": delivery.version(), "gas": row.gas, "gwp_years": row.gwp_years,
                "market_from": row.market_from,
                "amounts.measure": amounts().map(|_| "emissions").collect::<Vec<_>>(),
                "amounts.scope": amounts().map(|amount| amount.0).collect::<Vec<_>>(),
                "amounts.basis": amounts().map(|amount| amount.1).collect::<Vec<_>>(),
                "amounts.kg": amounts().map(|amount| times(amount.2, factor)).collect::<Vec<_>>(),
                "amounts.total_on": amounts().map(|amount| amount.3).collect::<Vec<_>>(),
                "total_differences": differences, "delivered": "{}",
            })]
        };
        self.insert("carbon_rows", of);
    }
}
