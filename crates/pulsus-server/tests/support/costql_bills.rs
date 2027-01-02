//! Bills for the suites that publish them (issue #1043): one of a few lines
//! is made, sent and followed to its end, and what the reports say of all
//! that are published is read.

#![allow(dead_code)]

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use pulsus_catalogue::canonical::sha256_hex;
use pulsus_catalogue::claim::{self, CatalogueTables, Standing, Statement};
use pulsus_clickhouse::ChClient;
use pulsus_costql::catalogue::{DateBasis, Span, billed, published_batches};
use pulsus_costql::focus::Version;
use pulsus_costql::kind::CostQl;
use pulsus_costql::part::reader::{Plan, read_part};
use pulsus_costql::publication::{Extent, LinesHeld, PublicationRow};
use pulsus_delivery::catalogue::{StepRow, Uuid};
use pulsus_delivery::part::{LineSink, SinkError};
use pulsus_delivery::publications::{newest_epoch, scope_publications};
use pulsus_delivery::publish::{lines_held, ready};
use serde_json::{Value, json};

use super::costql::bill_lines::{BillLines, DECEMBER, NOVEMBER};
use super::costql::{
    Reply, Server, delivery, import_of, manifest, send, source, streamed, texts, view, with,
    with_active,
};

pub const DATASET: &str = "CostAndUsage";

/// 1 September, 1 October 2026, 1 January and 1 February 2027, in Unix
/// seconds.
pub const SEPTEMBER: i64 = OCTOBER - 30 * DAY;
pub const OCTOBER: i64 = NOVEMBER - 31 * DAY;
pub const JANUARY: i64 = DECEMBER + 31 * DAY;
pub const FEBRUARY: i64 = JANUARY + 31 * DAY;
pub const DAY: i64 = 86_400;

/// A bill as its sender has it.
#[derive(Clone)]
pub struct Bill {
    pub files: Vec<Vec<u8>>,
    row_count: u64,
    per_part: u64,
    content_hash: String,
    /// `control_totals`, and so the sums that an import shows.
    sums: String,
}

/// So many lines of one pound amount each, charged on 15 November.
pub fn pounds(amounts: &[&str]) -> BillLines {
    let amounts: Vec<Option<&str>> = amounts.iter().copied().map(Some).collect();
    BillLines::new(Version::V1_5, amounts.len())
        .with_all("BillingCurrency", Some("GBP"))
        .with("BilledCost", &amounts)
        .with("EffectiveCost", &amounts)
}

/// The same lines, charged for an hour from `charged` in a bill of the days
/// from `from` to `until`.
pub fn at(lines: BillLines, count: usize, charged: i64, [from, until]: [i64; 2]) -> BillLines {
    lines
        .with_times("ChargePeriodStart", &vec![Some(charged); count])
        .with_times("ChargePeriodEnd", &vec![Some(charged + 3600); count])
        .with_times("BillingPeriodStart", &vec![Some(from); count])
        .with_times("BillingPeriodEnd", &vec![Some(until); count])
}

/// A line of each of three bills, of these amounts: C's of October and of
/// November, and D's of November.
pub fn two_months(amounts: &[&str; 3]) -> BillLines {
    let starts = [OCTOBER, NOVEMBER, NOVEMBER].map(Some);
    let ends = [NOVEMBER, DECEMBER, DECEMBER].map(Some);
    pounds(amounts)
        .with("BillingAccountId", &["C", "C", "D"].map(Some))
        .with_times("ChargePeriodStart", &starts)
        .with_times("ChargePeriodEnd", &starts.map(|start| Some(start? + 3600)))
        .with_times("BillingPeriodStart", &starts)
        .with_times("BillingPeriodEnd", &ends)
}

/// The bills that their publication names.
pub const IN_THE_FILE: &str = "[('C','2026-10-01 00:00:00','2026-11-01 00:00:00'),\
                               ('C','2026-11-01 00:00:00','2026-12-01 00:00:00'),\
                               ('D','2026-11-01 00:00:00','2026-12-01 00:00:00')]";

impl Bill {
    /// Of one part.
    pub fn of(lines: &BillLines) -> Bill {
        Bill::of_parts(vec![lines.to_parquet()], 1_000_000)
    }

    /// Pounds charged on 15 November, a line each.
    pub fn of_pounds(amounts: &[&str]) -> Bill {
        Bill::of(&pounds(amounts))
    }

    /// Without a line.
    pub fn empty() -> Bill {
        Bill::of_parts(Vec::new(), 1_000_000)
    }

    /// Of these files, `per_part` lines in each but the last.
    pub fn of_parts(files: Vec<Vec<u8>>, per_part: u64) -> Bill {
        let mut read = Digests::default();
        let mut totals = pulsus_costql::totals::Totals::default();
        let mut row_count = 0;
        for file in &files {
            let lines = lines_of(file);
            let plan = Plan {
                tenant: "t1".to_owned(),
                source_id: "gcp-main".to_owned(),
                batch_id: (0, 0),
                focus_version: Version::V1_5,
                unsupplied: Vec::new(),
                resource_id: None,
                conditions: Vec::new(),
                account_scope: ["A", "B", "C", "D"].map(str::to_owned).to_vec(),
                first_row: row_count + 1,
                row_count: lines,
                stores_lines: false,
            };
            let summary = read_part(on_disk(file), &plan, &mut read).expect("nobody breaks off");
            assert!(summary.faults.is_empty(), "{:?}", summary.faults);
            totals.add_rows(&summary.totals.rows());
            row_count += lines;
        }
        let sums = totals.shown(&pulsus_costql::bill::SUMS);
        Bill {
            files,
            row_count,
            per_part,
            content_hash: sha256_hex(&read.0),
            sums: serde_json::to_string(&sums).expect("JSON"),
        }
    }

    /// Its create, for the scope of account A in November, which is not sent
    /// by day.
    pub fn delivery(&self, delivery_id: &str, sequence: &[u64]) -> Value {
        let sent = delivery(delivery_id, &self.content_hash, 1, self.per_part);
        let sums: Value = serde_json::from_str(&self.sums).expect("the sums");
        let counts = json!({
            "row_count": self.row_count,
            "part_count": self.row_count.div_ceil(self.per_part),
            "control_totals": sums,
            "scope": ["A", "202611"],
            "sequence": sequence,
        });
        let mut sent = with(&sent, counts);
        let fields = sent.as_object_mut().expect("an object");
        fields.remove("source_read_at");
        sent
    }

    pub fn part_numbers(&self) -> Vec<u64> {
        (1..=self.files.len() as u64).collect()
    }

    /// The answer for it in a state after its check.
    pub fn shown(&self, import: &str, state: &str, reason: Option<&str>, active: &str) -> String {
        let shown = view(
            Some(import),
            state,
            self.per_part,
            &self.part_numbers(),
            reason,
        );
        let shown = super::costql::with_sums(&shown, &self.sums);
        with_active(&shown, active)
    }

    /// Creates its import and sends its parts.
    pub fn send(&self, server: &Server, tenant: &str, delivery: &Value) -> String {
        self.send_of(server, tenant, "gcp-main", delivery)
    }

    pub fn send_of(
        &self,
        server: &Server,
        tenant: &str,
        source_id: &str,
        delivery: &Value,
    ) -> String {
        let import = import_of(&server.create_of(tenant, source_id, delivery), 201);
        self.send_parts(server, tenant, &import);
        import
    }

    pub fn send_parts(&self, server: &Server, tenant: &str, import: &str) {
        for (part, file) in (1..).zip(&self.files) {
            let reply = server.part(tenant, import, part, file);
            assert_eq!(reply.status, 200, "part {part}: {}", reply.body);
        }
    }

    /// Sends it, commits it and waits until it is published.
    pub fn publish(&self, server: &Server, tenant: &str, delivery: &Value) -> String {
        let import = self.send(server, tenant, delivery);
        assert_eq!(server.commit(tenant, &import).status, 202);
        let ended = server.ended(tenant, &import);
        assert_eq!(state_of(&ended), "published", "{}", ended.body);
        import
    }
}

pub fn state_of(reply: &Reply) -> String {
    let body: Value = serde_json::from_str(&reply.body).expect("a JSON answer");
    body["state"].as_str().unwrap_or_default().to_owned()
}

/// The SHA-256 of each line, one after the other.
#[derive(Default)]
struct Digests(Vec<u8>);

impl LineSink for Digests {
    fn chunk(&mut self, _: Bytes) -> Result<(), SinkError> {
        Ok(())
    }

    fn insert_ends(&mut self, _: u64, digests: Vec<u8>) -> Result<(), SinkError> {
        self.0.extend_from_slice(&digests);
        Ok(())
    }

    fn break_off(&mut self) -> Result<(), SinkError> {
        Ok(())
    }

    fn is_wanted(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

fn lines_of(file: &[u8]) -> u64 {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(Bytes::copy_from_slice(file)).expect("a Parquet file");
    let lines = reader.metadata().file_metadata().num_rows();
    lines.try_into().expect("a number of lines")
}

/// `bytes` as an open file without a name.
fn on_disk(bytes: &[u8]) -> File {
    static FILES: AtomicUsize = AtomicUsize::new(0);
    let number = FILES.fetch_add(1, Ordering::Relaxed);
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("costql-bill-{}-{number}", std::process::id()));
    std::fs::write(&path, bytes).expect("the file is written");
    let file = File::open(&path).expect("the file");
    std::fs::remove_file(&path).expect("the file loses its name");
    file
}

impl Server {
    /// Registers `source_id` for `tenant`, and its manifest 1 with these
    /// `sequence_elements`.
    pub fn with_sequence(&self, tenant: &str, source_id: &str, elements: &str) {
        let reply = self.register(tenant, &source(source_id, 24));
        assert_eq!(reply.status, 201, "{}", reply.body);
        self.with_manifest(tenant, source_id, 1, elements);
    }

    pub fn with_manifest(&self, tenant: &str, source_id: &str, version: u64, elements: &str) {
        let body = manifest(version, elements);
        let reply = self.put_manifest(tenant, source_id, version, &body);
        assert_eq!(reply.status, 201, "{}", reply.body);
    }
}

/// The reports of one database, as one of its servers answers them.
pub struct Reports<'a> {
    pub client: &'a ChClient,
    pub tables: CatalogueTables,
    /// The line table that a report reads.
    pub lines: &'static str,
    /// What the reports are sent with: a `SETTINGS` clause, or nothing.
    pub settings: &'static str,
}

/// From the first of these times to the second, in Unix seconds.
pub type Range = [i64; 2];

pub const IN_OCTOBER: Range = [OCTOBER, NOVEMBER];
pub const IN_NOVEMBER: Range = [NOVEMBER, DECEMBER];
pub const IN_DECEMBER: Range = [DECEMBER, JANUARY];

impl Reports<'_> {
    async fn rows(&self, statement: Statement, shown: &str) -> Vec<String> {
        let sql = format!(
            "SELECT {shown} AS s FROM (\n{}\n) {}",
            statement.sql, self.settings
        );
        let settings = statement.settings(&self.tables);
        let read = self.client.query_strings(&sql, &settings).await;
        read.unwrap_or_else(|failure| panic!("{sql}: {failure}"))
    }

    async fn sums(&self, statement: Statement) -> String {
        let shown =
            "arrayStringConcat([BillingCurrency, toString(billed), toString(line_count)], ' ')";
        self.rows(statement, shown).await.join(", ")
    }

    /// What was billed for the charges in `range`, each currency with its
    /// sum and its number of lines.
    pub async fn billed(&self, tenant: &str, range: Range) -> String {
        let report = billed(&self.tables, self.lines, &span(tenant, range));
        self.sums(report).await
    }

    /// What was billed by a report that chose its bills while `epoch` was
    /// the tenant's newest.
    pub async fn billed_up_to(&self, tenant: &str, range: Range, epoch: u64) -> String {
        let report = billed(&self.tables, self.lines, &span(tenant, range));
        let chosen = "WHERE tenant_id = {tenant:String} AND dataset";
        assert!(report.sql.contains(chosen), "{}", report.sql);
        let earlier =
            format!("WHERE epoch <= {epoch} AND tenant_id = {{tenant:String}} AND dataset");
        let sql = report.sql.replace(chosen, &earlier);
        self.sums(Statement { sql, ..report }).await
    }

    /// What was billed for the charges of October, November and December, and
    /// what stands on their bills, which a PulsusDB at `port` answers.
    pub async fn by_month(&self, port: u16, tenant: &str) -> [[String; 2]; 3] {
        let mut months: [[String; 2]; 3] = Default::default();
        for (month, range) in months
            .iter_mut()
            .zip([IN_OCTOBER, IN_NOVEMBER, IN_DECEMBER])
        {
            *month = [
                self.billed(tenant, range).await,
                invoiced(port, tenant, range),
            ];
        }
        months
    }

    /// The batches that a report on `basis` reads for `range`.
    async fn batches(&self, basis: DateBasis, tenant: &str, range: Range) -> Vec<String> {
        let batches = published_batches(&self.tables, basis, &span(tenant, range));
        self.rows(batches, "concat(source_id, ' ', toString(batch_id))")
            .await
    }
}

/// The sums of the whole bills that `range` picks, in each currency, as a
/// PulsusDB at `port` answers them.
fn invoiced(port: u16, tenant: &str, [from, until]: Range) -> String {
    let query = format!("sum(sum_over_time(costql:invoice%5B{}s%5D))", until - from);
    let path = format!("/api/v1/query?query={query}&time={until}");
    let sent = send(port, "GET", &path, &[("x-scope-orgid", tenant)], "");
    let reply = streamed(sent);
    assert_eq!(reply.status, 200, "{}", reply.body);
    let shown: Value = serde_json::from_str(&reply.body).expect("a JSON answer");
    let series = shown["data"]["result"].as_array().expect("the series");
    let text = |value: &Value| value.as_str().expect("a text").to_owned();
    let sums = series.iter().map(|series| {
        let currency = text(&series["metric"]["currency"]);
        format!("{currency} {}", text(&series["value"][1]))
    });
    sums.collect::<Vec<_>>().join(", ")
}

fn span(tenant: &str, [from, until]: Range) -> Span<'_> {
    let seconds = |time: i64| time.try_into().expect("a time that a column holds");
    Span {
        tenant,
        dataset: DATASET,
        from: seconds(from),
        until: seconds(until),
        epoch: u64::MAX,
    }
}

// --- T10a ---

/// A bill of T10a's table: its number in the order of the publications, its
/// scope, and the numbers of its batches.
type Published = (u64, &'static str, &'static [u64]);

/// Each tenant's. `D` has two revisions.
const BILLS: [Published; 8] = [
    (1, "S", &[1]),
    (2, "D", &[8]),
    (3, "D", &[2]),
    (4, "C", &[3]),
    (5, "Z", &[4]),
    (6, "H", &[5]),
    (7, "M", &[6, 7]),
    (8, "X", &[]),
];

/// The batches by their letters; that of `O` has no lines.
const NAMES: [(u64, &str); 9] = [
    (1, "S"),
    (2, "D"),
    (3, "C"),
    (4, "Z"),
    (5, "H"),
    (6, "M1"),
    (7, "M2"),
    (8, "D before"),
    (9, "D of t2"),
];
const OF_ANOTHER_DATASET: u64 = 99;

/// Batch, source, currency, amount, the charge's start and end, the bill's
/// start and end, and the line's number.
type Line = (
    u64,
    &'static str,
    &'static str,
    i64,
    [i64; 2],
    [i64; 2],
    u64,
);

const IN_THE_MIDDLE: [i64; 2] = [NOVEMBER + 15 * DAY, DECEMBER + 15 * DAY];
const OVER_THE_YEAR: [i64; 2] = [DECEMBER + 14 * DAY, JANUARY + 14 * DAY];
const TWENTIETH: [i64; 2] = [NOVEMBER + 19 * DAY, NOVEMBER + 20 * DAY];
const TEN_ON_THE_22ND: i64 = NOVEMBER + 21 * DAY + 10 * 3600;

const LINES: [Line; 11] = [
    (1, "gcp-main", "GBP", 1, day_of(OCTOBER, 5), IN_OCTOBER, 1),
    (1, "gcp-main", "GBP", 1, day_of(OCTOBER, 5), IN_OCTOBER, 2),
    (1, "gcp-main", "GBP", 1, day_of(OCTOBER, 6), IN_OCTOBER, 3),
    (8, "gcp-main", "GBP", 300, TWENTIETH, IN_NOVEMBER, 1),
    (2, "gcp-main", "GBP", 240, TWENTIETH, IN_NOVEMBER, 1),
    (2, "gcp-two", "GBP", 1000, TWENTIETH, IN_NOVEMBER, 1),
    (
        3,
        "gcp-main",
        "GBP",
        -20,
        day_of(OCTOBER, 28),
        IN_NOVEMBER,
        1,
    ),
    (
        4,
        "gcp-main",
        "GBP",
        5,
        [TEN_ON_THE_22ND; 2],
        IN_NOVEMBER,
        1,
    ),
    (
        5,
        "gcp-main",
        "GBP",
        16,
        day_of(NOVEMBER, 25),
        IN_THE_MIDDLE,
        1,
    ),
    (
        6,
        "gcp-main",
        "GBP",
        30,
        day_of(DECEMBER, 16),
        OVER_THE_YEAR,
        1,
    ),
    (
        7,
        "gcp-main",
        "EUR",
        10,
        day_of(DECEMBER, 16),
        OVER_THE_YEAR,
        1,
    ),
];

/// The whole of that day of the month which begins at `month`.
const fn day_of(month: i64, day: i64) -> [i64; 2] {
    let start = month + (day - 1) * DAY;
    [start, start + DAY]
}

/// The batch `00000000-0000-4000-8000-…` of this number.
fn batch(number: u64) -> Uuid {
    (0x4000, 0x8000_0000_0000_0000 | number)
}

/// The database that T10a's bills go to.
pub struct Books<'a> {
    pub tables: CatalogueTables,
    /// Where the claims are made, and the lines of bill S.
    pub first: &'a ChClient,
    /// Where the other lines are stored: another shard, if there is one.
    pub other: &'a ChClient,
}

impl Books<'_> {
    async fn store(&self, tenant: &str, line: Line, factor: i64) {
        let (number, source_id, currency, amount, [start, end], [from, until], ordinal) = line;
        let client = match number {
            1 => self.first,
            _ => self.other,
        };
        let sql = format!(
            "INSERT INTO {}.focus_rows_CostAndUsage (tenant_id, source_id, batch_id, row_ordinal, \
             BillingAccountId, BillingCurrency, BilledCost, ChargePeriodStart, ChargePeriodEnd, \
             BillingPeriodStart, BillingPeriodEnd) SELECT '{tenant}', '{source_id}', \
             toUUID('{}'), {ordinal}, 'A', '{currency}', {}, {start}, {end}, {from}, {until}",
            self.tables.database,
            pulsus_delivery::catalogue::uuid_text(batch(number)),
            amount * factor,
        );
        super::costql::run(client, &sql).await;
    }

    /// Registers the source of the bills, which is not sent by day.
    async fn register(&self, tenant: &str) {
        for (table, version, content) in [
            ("cost_sources", "", source("gcp-main", 24)),
            ("cost_manifests", "1, ", manifest(1, "")),
        ] {
            let sql = format!(
                "INSERT INTO {}.{table} SELECT '{tenant}', 'gcp-main', {version}'s', \
                 '{content}', toDateTime64({DECEMBER}, 3), 1",
                self.tables.database
            );
            super::costql::run(self.first, &sql).await;
        }
    }

    /// What the lines of these batches say, once `lines` of them are there.
    async fn extent(&self, tenant: &str, batches: &[Uuid], lines: u64) -> Extent {
        if batches.is_empty() {
            return ready::<LinesHeld>(&[], 0).expect("nothing is missing");
        }
        // The batches alone say whose lines they are.
        let bill = delivery("any", &sha256_hex(b""), 1, 1).to_string();
        let bill = pulsus_costql::bill::delivery(bill.as_bytes()).expect("a delivery");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let (client, tables) = (self.first, &self.tables);
            let (source_id, bill) = ("gcp-main", &bill);
            let held =
                lines_held::<CostQl>(client, tables, tenant, source_id, bill, batches, deadline);
            let held = held.await.expect("the lines held").expect("an answer");
            if let Some(extent) = ready(&held, lines) {
                return extent;
            }
            assert!(Instant::now() < deadline, "{batches:?}: lines are missing");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Claims the publication of `batches` as the scope's next bill.
    async fn claim(&self, tenant: &str, scope: &str, batches: &[u64], lines: u64) {
        let named: Vec<Uuid> = batches.iter().map(|number| batch(*number)).collect();
        let (client, tables) = (self.first, &self.tables);
        let of_scope = u128::from(scope.as_bytes()[0]);
        let before = scope_publications::<CostQl>(client, tables, tenant, of_scope, &(), &[]).await;
        let before = before.expect("the scope's publications");
        let newest = newest_epoch(client, tables, tenant, of_scope, 0).await;
        let epoch = newest.expect("the newest epoch").epoch + 1;
        let own = self.extent(tenant, &named, lines).await;
        let dates = before
            .first()
            .map_or(own.dates, |before| own.dates.widened(before.dates));
        let row = PublicationRow {
            tenant_id: tenant.to_owned(),
            epoch,
            source_id: "gcp-main".to_owned(),
            dataset: DATASET.to_owned(),
            scope: vec![scope.to_owned()],
            scope_key: of_scope,
            sequence: vec![epoch],
            mapping_version: 1,
            identity: format!("{epoch:032x}"),
            attempt: 1,
            batches: named,
            row_count: lines,
            charged_from: dates.charged_from,
            charged_until: dates.charged_until,
            billed_from: dates.billed_from,
            billed_until: dates.billed_until,
            reported_account: String::new(),
            day_begun: 0,
            day_ended: 0,
            known_until: 0,
            caught_up: 0,
            bills: own.bills,
            arrived_at: 1_794_819_600_000,
            published_at: 1_794_819_600_000,
            claim_id: claim::new_claim_id().expect("random bits"),
        };
        let claimed = claim::claim(client, tables, row.clone()).await;
        assert_eq!(claimed.expect("a claim"), Standing::Ours(row));
    }

    async fn fill(&self, tenant: &str, factor: i64) {
        self.register(tenant).await;
        for line in LINES {
            self.store(tenant, line, factor).await;
        }
        for (epoch, scope, batches) in BILLS {
            let lines = LINES
                .iter()
                .filter(|line| batches.contains(&line.0) && line.1 == "gcp-main")
                .count();
            self.claim(tenant, scope, batches, lines as u64).await;
            let newest = newest_epoch(self.first, &self.tables, tenant, 0, 0).await;
            assert_eq!(newest.expect("the newest epoch").epoch, epoch);
        }
        // O, a publication of another dataset with D's dates: D's line stands
        // in for its own, whose batch has none.
        self.another_dataset(tenant).await;
    }

    async fn another_dataset(&self, tenant: &str) {
        let database = &self.tables.database;
        let sql = format!(
            "INSERT INTO {database}.cost_publications SELECT * REPLACE(9 AS epoch, \
             'InvoiceDetail' AS dataset, toUInt128(8) AS scope_key, [toUUID('{}')] AS batches) \
             FROM (SELECT * FROM {database}.cost_publications \
             WHERE tenant_id = '{tenant}' AND epoch = 3)",
            pulsus_delivery::catalogue::uuid_text(batch(OF_ANOTHER_DATASET)),
        );
        super::costql::run(self.first, &sql).await;
    }
}

/// A day's hour from `hour` on, of the November day `day`.
fn hour(day: i64, hour: i64) -> Range {
    let start = NOVEMBER + (day - 1) * DAY + hour * 3600;
    [start, start + 3600]
}

/// T10a: the bills and the ranges of its two tables, as the server of each of
/// `reports` and the PulsusDB at the port beside it answer them.
pub async fn reports_read_their_own_bills(books: &Books<'_>, reports: &[(Reports<'_>, u16)]) {
    books.fill("t1", 1).await;
    books.fill("t2", 7).await;
    let of_t2 = (9, "gcp-main", "GBP", 77, TWENTIETH, IN_NOVEMBER, 1);
    books.store("t2", of_t2, 1).await;
    books.claim("t2", "D", &[9], 1).await;

    let sixteenth = [NOVEMBER + 15 * DAY, DECEMBER];
    let whole = [0, i64::from(u32::MAX)];
    let in_november = "C D H Z";
    for (ctx, tenant, range, by_charge, charged, by_bill, of_bills) in [
        ("September", "t1", [SEPTEMBER, OCTOBER], "", "", "", ""),
        (
            "October",
            "t1",
            IN_OCTOBER,
            "C S",
            "GBP -17 4",
            "S",
            "GBP 3.00",
        ),
        (
            "November",
            "t1",
            IN_NOVEMBER,
            "D H Z",
            "GBP 261 3",
            in_november,
            "GBP 241.00",
        ),
        (
            "December",
            "t1",
            IN_DECEMBER,
            "M1 M2",
            "EUR 10 1, GBP 30 1",
            "H M1 M2",
            "EUR 10.00, GBP 30.00",
        ),
        ("January", "t1", [JANUARY, FEBRUARY], "", "", "M1 M2", ""),
        (
            "5 October",
            "t1",
            day_of(OCTOBER, 5),
            "S",
            "GBP 2 2",
            "S",
            "",
        ),
        (
            "20 November, 00:00",
            "t1",
            hour(20, 0),
            "D",
            "GBP 240 1",
            in_november,
            "",
        ),
        (
            "20 November, 09:00",
            "t1",
            hour(20, 9),
            "D",
            "",
            in_november,
            "",
        ),
        ("21 November", "t1", hour(21, 0), "", "", in_november, ""),
        (
            "22 November, 10:00",
            "t1",
            hour(22, 10),
            "Z",
            "GBP 5 1",
            in_november,
            "",
        ),
        (
            "16 November to 1 December",
            "t1",
            sixteenth,
            "D H Z",
            "GBP 261 3",
            in_november,
            "GBP 16.00",
        ),
        (
            "the whole history",
            "t1",
            whole,
            "C D H M1 M2 S Z",
            "EUR 10 1, GBP 274 8",
            "C D H M1 M2 S Z",
            "EUR 10.00, GBP 274.00",
        ),
        (
            "November of t2",
            "t2",
            IN_NOVEMBER,
            "D of t2 H Z",
            "GBP 224 3",
            "C D of t2 H Z",
            "GBP 84.00",
        ),
    ] {
        for (i, (reports, port)) in reports.iter().enumerate() {
            let of_charges = reports.batches(DateBasis::Charges, tenant, range).await;
            assert_eq!(named(&of_charges), by_charge, "{ctx}, by charge, {i}");
            let billed = reports.billed(tenant, range).await;
            assert_eq!(billed, charged, "{ctx}, billed, {i}");
            let of_periods = reports.batches(DateBasis::Bills, tenant, range).await;
            assert_eq!(named(&of_periods), by_bill, "{ctx}, by bill, {i}");
            let of_range = invoiced(*port, tenant, range);
            assert_eq!(of_range, of_bills, "{ctx}, invoiced, {i}");
        }
    }
}

/// These batches by their letters, in the letters' order.
fn named(batches: &[String]) -> String {
    let name_of = |held: &String| {
        let of_number = |number: u64| {
            let text = pulsus_delivery::catalogue::uuid_text(batch(number));
            format!("gcp-main {text}")
        };
        let mut names = NAMES.iter();
        names
            .find(|(number, _)| of_number(*number) == *held)
            .map_or(held.clone(), |(_, name)| (*name).to_owned())
    };
    let mut names: Vec<String> = batches.iter().map(name_of).collect();
    names.sort();
    names.join(" ")
}

/// The steps of `import`, a bill's, that one server holds, each with its
/// outcome.
pub async fn steps_of(client: &ChClient, database: &str, tenant: &str, import: &str) -> String {
    let (identity, attempt) = import.split_once('-').expect("an import's ID");
    let sql = format!(
        "SELECT toString(arraySort(groupArray((step_number, outcome)))) AS s \
         FROM {database}.cost_import_steps WHERE tenant_id = '{tenant}' \
         AND identity = '{identity}' AND attempt = {attempt}"
    );
    texts(client, &sql).await.concat()
}

pub fn now_ms() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.expect("a clock").as_millis() as i64
}

/// Claims a step of `import` of `t1`, its number and its outcome, as one that
/// was taken at `happened_at`.
pub async fn put_step(
    client: &ChClient,
    tables: &CatalogueTables,
    import: &str,
    (step_number, outcome): (u32, &str),
    happened_at: i64,
) {
    let (identity, attempt) = import.split_once('-').expect("an import's ID");
    let row = StepRow {
        tenant_id: "t1".to_owned(),
        identity: identity.to_owned(),
        attempt: attempt.parse().expect("an attempt"),
        step_number,
        outcome: outcome.to_owned(),
        failures: Vec::new(),
        happened_at,
        claim_id: claim::new_claim_id().expect("random bits"),
    };
    let claimed = claim::claim(client, tables, row).await;
    claimed.expect("the step is claimed");
}

/// The tenant's publications that one server holds: each epoch with the
/// attempt and the identity of its import.
pub async fn epochs_of(client: &ChClient, database: &str, tenant: &str) -> Vec<String> {
    let sql = format!(
        "SELECT concat(toString(epoch), ' ', identity, '-', toString(attempt)) AS s \
         FROM {database}.cost_publications WHERE tenant_id = '{tenant}' ORDER BY epoch"
    );
    texts(client, &sql).await
}
