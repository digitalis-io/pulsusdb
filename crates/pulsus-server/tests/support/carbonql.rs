//! What the suites of CarbonQL's routes share (issue #1146): an account's
//! month as its sender has it, and what a database adds up for it.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::Write;

use flate2::Compression;
use flate2::write::GzEncoder;
use pulsus_catalogue::canonical::sha256_hex;
use pulsus_catalogue::claim::{CatalogueTables, Statement};
use pulsus_clickhouse::ChClient;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::costql::{self, Reply, Sender, import_of, texts, with, with_active, with_faults};

#[path = "../../../pulsus-carbonql/tests/support/example.rs"]
pub mod example;

/// When the cloud had the example's figures, and the sequence this makes.
pub const E1_TIME: &str = "2026-12-16T06:00:00Z";
pub const E1_SEQUENCE: &str = "[17,0,0,1797400800000,1]";
/// The example's totals, and those of the same with seven times the amounts.
pub const E1_TOTAL: &str = "location 240, market 92";
pub const E1_TOTAL_OF_T2: &str = "location 1680, market 644";
pub const PER_PART: u64 = 100_000;

/// An account's month as its sender has it.
#[derive(Clone)]
pub struct Month {
    pub lines: Vec<String>,
    per_part: u64,
}

/// A row of Google's account with the cloud's own totals alone, in kilograms.
pub fn totals_line(
    account: &str,
    month: &str,
    version: Option<&str>,
    (service, location, market): (&str, &str, &str),
) -> String {
    let amount = |basis: &str, value: &str| json!({"measure": "emissions", "scope": "total", "basis": basis, "value": value, "unit": "kgCO2e"});
    json!({
        "provider": "gcp",
        "billing_account_id": account,
        "sub_account_id": "shop",
        "cloud_service": service,
        "place_level": "not_given",
        "period_start": format!("{month}-01"),
        "period_end": format!("{month}-02"),
        "method_version": version,
        "amounts": [amount("location", location), amount("market", market)],
        "delivered": {},
    })
    .to_string()
}

impl Month {
    pub fn of_lines(lines: Vec<String>) -> Month {
        Month {
            lines,
            per_part: PER_PART,
        }
    }

    pub fn in_parts_of(self, per_part: u64) -> Month {
        Month { per_part, ..self }
    }

    /// The example, each amount `factor` times as large.
    pub fn example(factor: i64) -> Month {
        let larger = |line: String| {
            let mut row: Value = serde_json::from_str(&line).expect("a row");
            for amount in row["amounts"].as_array_mut().expect("its amounts") {
                let value = amount["value"].as_str().expect("a text");
                let value: i64 = value.parse().expect("a whole number");
                amount["value"] = json!((value * factor).to_string());
            }
            row.to_string()
        };
        let lines = example::lines_1();
        match factor {
            1 => Month::of_lines(lines.into()),
            _ => Month::of_lines(lines.map(larger).into()),
        }
    }

    /// Google's November of `GB-1` by version 17, a row for each pair of
    /// totals: location-based, market-based.
    pub fn of_totals(totals: &[(&str, &str)]) -> Month {
        Month::of_account("GB-1", "2026-11", "17", totals)
    }

    pub fn of_account(account: &str, month: &str, version: &str, totals: &[(&str, &str)]) -> Month {
        let lines = totals.iter().enumerate().map(|(i, (location, market))| {
            let row = (&*format!("service {i:05}"), *location, *market);
            totals_line(account, month, Some(version), row)
        });
        Month::of_lines(lines.collect())
    }

    fn content_hash(&self) -> String {
        let mut digests = Vec::new();
        for line in &self.lines {
            digests.extend_from_slice(&Sha256::digest(format!("{line}\n")));
        }
        sha256_hex(&digests)
    }

    /// Its create under `delivery_id`, as `GB-1`'s November at `cloud_time`,
    /// read then, or five minutes later as the example.
    pub fn delivery(&self, delivery_id: &str, cloud_time: &str) -> Value {
        let create: Value = serde_json::from_str(example::CREATE_1).expect("JSON");
        let rows = self.lines.len() as u64;
        let own = json!({
            "delivery_id": delivery_id,
            "cloud_time": cloud_time,
            "read_at": cloud_time.replace("T06:00:00Z", "T06:05:00Z"),
            "rows_per_part": self.per_part,
            "part_count": rows.div_ceil(self.per_part),
            "row_count": rows,
            "content_hash": self.content_hash(),
        });
        with(&create, own)
    }

    /// Its parts, zipped.
    pub fn files(&self) -> Vec<Vec<u8>> {
        let parts = self.lines.chunks(self.per_part as usize);
        parts.map(|lines| zipped(&lines.join("\n"))).collect()
    }

    fn part_numbers(&self) -> Vec<u64> {
        (1..=self.lines.len() as u64)
            .step_by(self.per_part as usize)
            .zip(1..)
            .map(|(_, part)| part)
            .collect()
    }

    /// The answer for it once it is committed.
    pub fn shown(&self, import: &str, state: &str, reason: Option<&str>, active: &str) -> String {
        let shown = view(
            Some(import),
            state,
            self.per_part,
            &self.part_numbers(),
            reason,
        );
        with_active(&shown, active)
    }

    /// Creates its import of `gcp-main` and sends its parts.
    pub fn send(&self, sender: Sender, tenant: &str, create: &Value) -> String {
        self.send_of(sender, tenant, "gcp-main", create)
    }

    pub fn send_of(&self, sender: Sender, tenant: &str, source_id: &str, create: &Value) -> String {
        let import = import_of(&sender.create_of(tenant, source_id, create), 201);
        self.send_parts(sender, tenant, &import);
        import
    }

    pub fn send_parts(&self, sender: Sender, tenant: &str, import: &str) {
        for (part, file) in (1..).zip(&self.files()) {
            let reply = sender.part(tenant, import, part, file);
            assert_eq!(reply.status, 200, "part {part}: {}", reply.body);
        }
    }

    /// Sends it, commits it and waits until it is published.
    pub fn publish(&self, sender: Sender, tenant: &str, create: &Value) -> String {
        let import = self.send(sender, tenant, create);
        publish_sent(sender, tenant, &import);
        import
    }
}

/// Commits `import` and waits until it is published.
pub fn publish_sent(sender: Sender, tenant: &str, import: &str) -> Reply {
    assert_eq!(sender.commit(tenant, import).status, 202);
    let ended = sender.ended(tenant, import);
    assert_eq!(state_of(&ended), "published", "{}", ended.body);
    ended
}

pub fn zipped(text: &str) -> Vec<u8> {
    let mut file = GzEncoder::new(Vec::new(), Compression::fast());
    file.write_all(text.as_bytes()).expect("zipped");
    file.finish().expect("zipped")
}

pub fn state_of(reply: &Reply) -> String {
    let body: Value = serde_json::from_str(&reply.body).expect("a JSON answer");
    body["state"].as_str().unwrap_or_default().to_owned()
}

/// `create` for another account and month.
pub fn of_month(create: &Value, account: &str, month: &str) -> Value {
    with(create, json!({"scope": [account, month]}))
}

/// The answer to a create or a `GET` of an import without faults: a bill's
/// without its sums.
pub fn view(
    import: Option<&str>,
    state: &str,
    per_part: u64,
    parts_held: &[u64],
    reason: Option<&str>,
) -> String {
    let of_bill = costql::view(import, state, per_part, parts_held, reason);
    of_bill.replace(r#","control_totals":null"#, "")
}

/// What is told of a delivery that is kept out at its create.
pub fn kept_out(import: Option<&str>, reason: &str, active: &str) -> String {
    let shown = view(import, "quarantined", PER_PART, &[], Some(reason));
    with_active(&shown, active)
}

pub fn failed(shown: &str, faults: &[(Option<u64>, u64, &str, &str)]) -> String {
    with_faults(shown, faults)
}

/// Registers `source_id` for `tenant`, with the example's manifest.
pub fn with_source(sender: Sender, tenant: &str, source_id: &str) {
    let source = json!({"source_id": source_id}).to_string();
    let reply = sender.register(tenant, &source);
    assert_eq!(reply.status, 201, "{}", reply.body);
    let reply = sender.put_manifest(tenant, source_id, 1, example::MANIFEST_1);
    assert_eq!(reply.status, 201, "{}", reply.body);
}

const DELIVERIES_THAT_COUNT: &str = "\
SELECT provider, billing_account_id, usage_month, argMax((epoch, batches, row_count, bases), epoch) AS delivery
FROM {all_servers:carbon_publications}
WHERE tenant_id = {tenant:String} AND usage_month IN {months:Array(Date)} AND epoch <= {epoch:UInt64} AND outcome = 'delivered'
GROUP BY provider, billing_account_id, usage_month
ORDER BY provider, billing_account_id, usage_month
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

const KILOGRAMS_BY_BASIS: &str = "\
SELECT piece.1 AS basis, sum(piece.2) AS kg, count() AS pieces
FROM (SELECT arrayJoin(arrayConcat(
                 [('', toDecimal128(0, 12))],
                 arrayFlatten(arrayMap((kg, bases) -> arrayMap(basis -> (toString(basis), kg), bases), `amounts.kg`, `amounts.total_on`)))) AS piece
      FROM {rows}
      WHERE tenant_id = {tenant:String} AND usage_month IN {months:Array(Date)} AND batch_id IN {batches:Array(UUID)})
GROUP BY basis
ORDER BY basis";

/// The totals of one database, as one of its servers answers them.
pub struct Totals<'a> {
    pub client: &'a ChClient,
    pub tables: CatalogueTables,
    /// The table of rows that a question reads.
    pub rows: &'static str,
}

impl Totals<'_> {
    /// `shown` of each row of the statement, its texts joined by a tab.
    async fn ask(
        &self,
        text: &str,
        shown: &str,
        parameters: Vec<(&'static str, String)>,
    ) -> Vec<Vec<String>> {
        let text = text.replace("{rows}", &format!("{}.{}", self.tables.database, self.rows));
        let sql = format!(
            "SELECT arrayStringConcat([{shown}], '\\t') AS s FROM (\n{}\n)",
            self.tables.render(&text)
        );
        let statement = Statement {
            tables: String::new(),
            sql,
            parameters,
        };
        let settings = statement.settings(&self.tables);
        let rows = self.client.query_strings(&statement.sql, &settings).await;
        let rows = rows.unwrap_or_else(|failure| panic!("{}: {failure}", statement.sql));
        let fields = |row: &String| row.split('\t').map(str::to_owned).collect();
        rows.iter().map(fields).collect()
    }

    /// The kilograms of these batches by basis; `""` has the number of rows.
    async fn kilograms(
        &self,
        tenant: &str,
        month: &str,
        batches: &str,
    ) -> HashMap<String, [String; 2]> {
        let parameters = vec![
            ("tenant", tenant.to_owned()),
            ("months", format!("['{month}-01']")),
            ("batches", batches.to_owned()),
        ];
        let shown = "basis, toString(kg), toString(pieces)";
        let rows = self.ask(KILOGRAMS_BY_BASIS, shown, parameters).await;
        rows.into_iter()
            .map(|row| {
                let [basis, kg, pieces] = row.try_into().expect("three texts");
                (basis, [kg, pieces])
            })
            .collect()
    }

    /// How many rows of these batches the server that is asked reads.
    pub async fn rows_read(&self, tenant: &str, month: &str, batches: &str) -> u64 {
        let read = self.kilograms(tenant, month, batches).await;
        let rows = read.get("").map_or("0", |[_, pieces]| pieces.as_str());
        rows.parse().expect("a number")
    }

    /// The total of an account's month on each basis, such as `location 240,
    /// market 92`; empty before its first publication.
    pub async fn of(&self, tenant: &str, account: &str, month: &str) -> String {
        let parameters = vec![
            ("tenant", tenant.to_owned()),
            ("months", format!("['{month}-01']")),
            ("epoch", u64::MAX.to_string()),
        ];
        let shown = "billing_account_id, toString(delivery.2), toString(delivery.3), \
                     arrayStringConcat(delivery.4, ' ')";
        let rows = self.ask(DELIVERIES_THAT_COUNT, shown, parameters).await;
        let Some(delivery) = rows.into_iter().find(|row| row[0] == account) else {
            return String::new();
        };
        let [_, batches, row_count, bases] = delivery.try_into().expect("four texts");
        let read = self.kilograms(tenant, month, &batches).await;
        let rows = read.get("").map_or("0", |[_, pieces]| pieces.as_str());
        assert_eq!(rows, row_count, "{tenant}, {account}, {month}: rows read");
        let total = |basis: &str| {
            let kilograms = read.get(basis).map_or("0", |[kilograms, _]| kilograms);
            format!("{basis} {kilograms}")
        };
        bases.split(' ').map(total).collect::<Vec<_>>().join(", ")
    }
}

fn of_import(tenant: &str, import: &str) -> String {
    let (identity, attempt) = import.split_once('-').expect("an import's ID");
    format!("tenant_id = '{tenant}' AND identity = '{identity}' AND attempt = {attempt}")
}

/// The steps of `import` that one server holds, each with its outcome.
pub async fn steps_of(client: &ChClient, database: &str, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    let sql = format!(
        "SELECT toString(arraySort(groupArray((step_number, outcome)))) AS s \
         FROM {database}.carbon_import_steps WHERE {held}"
    );
    texts(client, &sql).await.concat()
}

/// The batches that `import`'s parts name, as a parameter writes them.
pub async fn batches_of(client: &ChClient, database: &str, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    let sql = format!(
        "SELECT toString(groupArray(batch_id)) AS s FROM {database}.carbon_import_parts \
         WHERE {held}"
    );
    texts(client, &sql).await.concat()
}

/// The tenant's publications that one server holds: each epoch with its
/// import.
pub async fn epochs_of(client: &ChClient, database: &str, tenant: &str) -> Vec<String> {
    let sql = format!(
        "SELECT concat(toString(epoch), ' ', identity, '-', toString(attempt)) AS s \
         FROM {database}.carbon_publications WHERE tenant_id = '{tenant}' ORDER BY epoch"
    );
    texts(client, &sql).await
}

/// How many rows `tenant` has in `carbon_rows` as the server sees it.
pub async fn rows_stored(client: &ChClient, rows: &str, tenant: &str) -> String {
    let sql = format!("SELECT toString(count()) AS s FROM {rows} WHERE tenant_id = '{tenant}'");
    texts(client, &sql).await.concat()
}
