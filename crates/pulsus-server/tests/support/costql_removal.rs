//! Bills that are stored for a while already, for the suites that remove old
//! lines (issue #1043): their rows are put there as they would be left.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;
use pulsus_costql::kind::CostQl;
use pulsus_delivery::catalogue::{Uuid, uuid_text};
use pulsus_delivery::removal::{Amounts, Removed, remove_once};

use super::costql::{run, texts};

/// 2026-12-15 12:00 UTC, in Unix milliseconds.
pub const NOON: i64 = 1_797_336_000_000;

/// So many days, in milliseconds.
pub const fn days(count: f64) -> i64 {
    (count * 86_400_000.0) as i64
}

/// What the rows say of a batch. Every time is in milliseconds before the
/// present of the test.
#[derive(Clone, Copy)]
pub enum Rows<'a> {
    /// There are lines alone.
    None,
    Import(Import<'a>),
    Bill {
        epoch: u64,
        scope_key: u64,
        published: i64,
        import: Import<'a>,
    },
}

#[derive(Clone, Copy)]
pub struct Import<'a> {
    pub created: i64,
    pub steps: &'a [(&'a str, i64)],
}

/// One stored batch of a line.
#[derive(Clone, Copy)]
pub struct Stored<'a> {
    pub tenant: &'a str,
    pub number: u64,
    /// When its try began.
    pub began: i64,
    pub rows: Rows<'a>,
    /// What makes its ID another one, so that its lines lie where a test
    /// wants them.
    pub salt: u64,
}

/// A table about deliveries, and a row that a batch has there.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Row {
    Publication,
    Create,
    Part,
    Steps,
}

const EVERY_ROW: [Row; 4] = [Row::Publication, Row::Create, Row::Part, Row::Steps];

/// A batch of its try's time and of its number.
pub fn batch_of(present: i64, stored: &Stored<'_>) -> Uuid {
    let began_at = (present - stored.began) as u64;
    (
        began_at << 16 | 0x7000,
        0b10 << 62 | stored.salt << 48 | stored.number,
    )
}

/// The rows of batches, as one server is given them.
pub struct OldBills<'a> {
    pub client: &'a ChClient,
    pub database: &'a str,
    /// The line table that takes the lines.
    pub lines: &'a str,
    pub present: i64,
}

impl OldBills<'_> {
    /// A line of it, and its rows.
    pub async fn put(&self, stored: &Stored<'_>) {
        self.put_lines(stored, 1).await;
        self.put_rows(stored).await;
    }

    pub async fn put_rows(&self, stored: &Stored<'_>) {
        for row in EVERY_ROW {
            self.put_row(stored, row).await;
        }
    }

    /// Its rows but this one.
    pub async fn put_rows_without(&self, stored: &Stored<'_>, lacking: Row) {
        for row in EVERY_ROW.into_iter().filter(|row| *row != lacking) {
            self.put_row(stored, row).await;
        }
    }

    /// The row it has in one table, if it has any.
    pub async fn put_row(&self, stored: &Stored<'_>, row: Row) {
        let (bill, import) = match stored.rows {
            Rows::None => return,
            Rows::Import(import) => (None, import),
            Rows::Bill {
                epoch,
                scope_key,
                published,
                import,
            } => (Some((epoch, scope_key, published)), import),
        };
        match (row, bill) {
            (Row::Publication, None) => {}
            (Row::Publication, Some((epoch, scope_key, published))) => {
                self.put_publication(&[*stored], epoch, scope_key, published)
                    .await;
            }
            (Row::Create, _) => self.put_create(stored, import.created).await,
            (Row::Part, _) => self.put_part(stored).await,
            (Row::Steps, _) => {
                for (number, step) in (1..).zip(import.steps) {
                    self.put_step(stored, number, *step).await;
                }
            }
        }
    }

    async fn insert(&self, table: &str, values: &str) {
        let database = self.database;
        run(
            self.client,
            &format!("INSERT INTO {database}.{table} {values}"),
        )
        .await;
    }

    fn at(&self, before: i64) -> String {
        let at = self.present - before;
        format!("fromUnixTimestamp64Milli({at}, 'UTC')")
    }

    fn batch(&self, stored: &Stored<'_>) -> String {
        format!("toUUID('{}')", uuid_text(batch_of(self.present, stored)))
    }

    /// Of GBP 1 each, charged on 15 November 2026.
    pub async fn put_lines(&self, stored: &Stored<'_>, count: u64) {
        let columns = "(tenant_id, source_id, batch_id, row_ordinal, BillingCurrency, BilledCost, \
                       ChargePeriodStart, BillingPeriodStart)";
        let values = format!(
            "{columns} SETTINGS distributed_foreground_insert = 1 SELECT '{}', 'gcp-main', {}, number + 1, 'GBP', 1, \
             toDateTime('2026-11-15 10:00:00', 'UTC'), toDateTime('2026-11-01 00:00:00', 'UTC') \
             FROM numbers({count})",
            stored.tenant,
            self.batch(stored),
        );
        self.insert(self.lines, &values).await;
    }

    /// The publication of a bill that has these batches.
    pub async fn put_publication(
        &self,
        batches: &[Stored<'_>],
        epoch: u64,
        scope_key: u64,
        published: i64,
    ) {
        let (tenant, number) = (batches[0].tenant, batches[0].number);
        let published = self.at(published);
        let batches: Vec<String> = batches.iter().map(|stored| self.batch(stored)).collect();
        let batches = batches.join(", ");
        let november = "toDateTime('2026-11-01 00:00:00', 'UTC'), \
                        toDateTime('2026-12-01 00:00:00', 'UTC')";
        let values = format!(
            "(tenant_id, epoch, source_id, dataset, scope, scope_key, sequence, mapping_version, \
             identity, attempt, batches, row_count, charged_from, charged_until, billed_from, \
             billed_until, arrived_at, published_at, claim_id) \
             SELECT '{tenant}', {epoch}, 'gcp-main', 'CostAndUsage', ['{scope_key}'], {scope_key}, \
             [{epoch}], 1, '{number}', 1, [{batches}], 1, {november}, {november}, {published}, \
             {published}, generateUUIDv4()::UInt128"
        );
        self.insert("cost_publications", &values).await;
    }

    async fn put_create(&self, stored: &Stored<'_>, created: i64) {
        let (tenant, number) = (stored.tenant, stored.number);
        let created = self.at(created);
        let values = format!(
            "SELECT '{tenant}', '{number}', 1, 'gcp-main', '', '', '', false, [], {created}, {number}"
        );
        self.insert("cost_imports", &values).await;
    }

    async fn put_part(&self, stored: &Stored<'_>) {
        let (tenant, number) = (stored.tenant, stored.number);
        let (batch, held) = (self.batch(stored), self.at(stored.began));
        let values = format!(
            "SELECT '{tenant}', '{number}', 1, 1, '', 1, 1, {batch}, map(), [], 0, {held}, {number}"
        );
        self.insert("cost_import_parts", &values).await;
    }

    pub async fn put_step(
        &self,
        stored: &Stored<'_>,
        number: u32,
        (outcome, happened): (&str, i64),
    ) {
        let (tenant, import) = (stored.tenant, stored.number);
        let happened = self.at(happened);
        let values = format!(
            "SELECT '{tenant}', '{import}', 1, {number}, '{outcome}', [], {happened}, {number}"
        );
        self.insert("cost_import_steps", &values).await;
    }

    /// The numbers of the batches that have a line, by tenant.
    pub async fn left(&self) -> BTreeMap<String, Vec<u64>> {
        let sql = format!(
            "SELECT concat(tenant_id, ' ', right(toString(batch_id), 12)) AS s FROM {}.{} GROUP BY tenant_id, batch_id",
            self.database, self.lines
        );
        let mut left: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for named in texts(self.client, &sql).await {
            let (tenant, number) = named.split_once(' ').expect("a tenant and a number");
            let numbers = left.entry(tenant.to_owned()).or_default();
            numbers.push(u64::from_str_radix(number, 16).expect("a number"));
        }
        left.values_mut()
            .for_each(|numbers| numbers.sort_unstable());
        left
    }

    /// What tells a change in the rows about deliveries.
    pub async fn history(&self) -> Vec<String> {
        let mut history = Vec::new();
        for table in ["imports", "import_steps", "import_parts", "publications"] {
            let sql = format!(
                "SELECT concat('{table} ', toString(count()), ' ', \
                 toString(groupBitXor(cityHash64(*)))) AS s FROM {}.cost_{table}",
                self.database
            );
            history.extend(texts(self.client, &sql).await);
        }
        history
    }
}

/// A run that does not wait, and the end of what it sent.
pub async fn removed_at(
    client: &ChClient,
    tables: &CatalogueTables,
    now: i64,
    amounts: Amounts,
) -> Removed {
    let removed = remove_once::<CostQl>(client, tables, now, Duration::ZERO, amounts).await;
    let removed = removed.expect("the run ends");
    wait_until_removed(client, &tables.database).await;
    removed
}

/// Waits until no removal runs on the server that is asked.
pub async fn wait_until_removed(client: &ChClient, database: &str) {
    let sql = format!(
        "SELECT latest_fail_reason AS s FROM system.mutations \
         WHERE database = '{database}' AND NOT is_done"
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let unfinished = texts(client, &sql).await;
        if unfinished.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "{unfinished:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The numbers of what a run names, by why it does.
pub fn named(removed: &Removed) -> BTreeMap<&str, Vec<u64>> {
    let mut named: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
    for (batch, why) in &removed.batches {
        let number = batch.batch_id.1 & 0xFFFF_FFFF;
        named.entry(why.as_str()).or_default().push(number);
    }
    named
        .values_mut()
        .for_each(|numbers| numbers.sort_unstable());
    named
}

const DONE: &[(&str, i64)] = &[("committed", days(200.0)), ("validated", days(200.0))];
const LONG_STORED: i64 = days(400.0);

const fn bill(epoch: u64, scope_key: u64, published: f64) -> Rows<'static> {
    Rows::Bill {
        epoch,
        scope_key,
        published: days(published),
        import: Import {
            created: days(published),
            steps: DONE,
        },
    }
}

const fn import(created: f64, steps: &'static [(&'static str, i64)]) -> Rows<'static> {
    Rows::Import(Import {
        created: days(created),
        steps,
    })
}

const fn of(tenant: &'static str, number: u64, rows: Rows<'static>) -> Stored<'static> {
    Stored {
        tenant,
        number,
        // Were a batch judged by its own time alone, it would go.
        began: LONG_STORED,
        rows,
        salt: 0,
    }
}

const fn in_no_row(tenant: &'static str, number: u64, began: f64) -> Stored<'static> {
    Stored {
        tenant,
        number,
        began: days(began),
        rows: Rows::None,
        salt: 0,
    }
}

const COMMITTED: (&str, i64) = ("committed", days(200.0));
const VALIDATED: (&str, i64) = ("validated", days(200.0));
const LOAD_FAILED: (&str, i64) = ("load_failed", days(200.0));

/// T4's table, with the numbers of the plan.
pub const OLD_BATCHES: [Stored<'static>; 22] = [
    of("t1", 4, bill(1, 2, 400.0)),
    of("t1", 1, bill(2, 1, 200.0)),
    of("t1", 22, TWO_ENDS),
    of("t1", 2, bill(4, 1, 91.5)),
    of("t1", 3, bill(5, 1, 90.5)),
    of("t2", 101, bill(1, 1, 200.0)),
    of("t2", 102, bill(2, 1, 89.0)),
    of("t1", 11, import(5.0, &[])),
    of("t1", 13, import(60.5, &[])),
    of("t1", 12, import(62.0, &[])),
    of("t1", 14, import(63.0, &[("expired", days(3.0))])),
    of("t1", 15, import(60.6, &[("expired", days(0.5))])),
    of("t1", 16, import(200.0, &[COMMITTED, ("failed", days(4.0))])),
    of(
        "t1",
        17,
        import(
            200.0,
            &[COMMITTED, VALIDATED, ("stale_sequence", days(4.0))],
        ),
    ),
    of(
        "t1",
        23,
        import(
            200.0,
            &[COMMITTED, VALIDATED, ("sequence_conflict", days(4.0))],
        ),
    ),
    of(
        "t1",
        18,
        import(200.0, &[COMMITTED, VALIDATED, LOAD_FAILED]),
    ),
    of("t1", 19, import(200.0, &[COMMITTED, VALIDATED])),
    of(
        "t1",
        20,
        import(
            200.0,
            &[COMMITTED, VALIDATED, LOAD_FAILED, ("replayed", days(200.0))],
        ),
    ),
    of("t1", 21, import(200.0, &[COMMITTED])),
    in_no_row("t1", 31, 2.0),
    in_no_row("t1", 32, 0.5),
    in_no_row("t2", 33, 2.0),
];

/// One server published it while another found a later one.
const TWO_ENDS: Rows<'static> = Rows::Bill {
    epoch: 3,
    scope_key: 3,
    published: days(100.0),
    import: Import {
        created: days(100.0),
        steps: &[COMMITTED, VALIDATED, ("stale_sequence", days(100.0))],
    },
};

/// Those of [`OLD_BATCHES`] that go, by why.
pub const GO: [(&str, &[u64]); 3] = [
    ("abandoned", &[31, 33]),
    ("never_published", &[12, 14, 16, 17, 23]),
    ("replaced", &[1]),
];

/// And those that stay, by tenant.
pub const STAY: [(&str, &[u64]); 2] = [
    ("t1", &[2, 3, 4, 11, 13, 15, 18, 19, 20, 21, 22, 32]),
    ("t2", &[101, 102]),
];
