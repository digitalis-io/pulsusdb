//! The lines that no report can read any more: which batches they are, and
//! their removal. Every row about deliveries, imports and publications stays.
//!
//! | a batch | goes when |
//! |---|---|
//! | of a published delivery | the next one of its scope was published the kept days and a day ago, and every server holds that publication |
//! | of an import alone | the import can never count any more, for a day |
//! | that no row names | its try began a day ago |
//!
//! [`remove_once`] lists them, waits for the reports that may still be reading
//! them, and has ClickHouse remove them. What it lists can never again become
//! something that counts, so it takes no lock and stops no publication.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use clickhouse::Row;
use futures::StreamExt;
use pulsus_catalogue::claim::{CatalogueTables, Statement};
use pulsus_clickhouse::{ChClient, ChError, ChRow, Idempotency, QuerySettings};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::catalogue::{Uuid, uuid_text};
use crate::import::ends;
use crate::kind::DataKind;

/// A kind whose old lines are removed.
pub trait Removable: DataKind {
    /// The column of its publications that tells one scope from another.
    const SCOPE: &'static str;
}

// --- The statements ---

/// One batch of lines that is stored. They are in the order of these fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct StoredBatch {
    pub tenant_id: String,
    pub source_id: String,
    pub batch_id: Uuid,
}

/// The stored batches that one statement looks at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// The last batch of the page before.
    pub after: StoredBatch,
    pub length: u64,
}

impl Page {
    fn parameters(&self) -> [(&'static str, String); 4] {
        [
            ("after_tenant", self.after.tenant_id.clone()),
            ("after_source", self.after.source_id.clone()),
            ("after_batch", uuid_text(self.after.batch_id)),
            ("page", self.length.to_string()),
        ]
    }
}

const UNFINISHED_REMOVALS: &str = "\
SELECT count() AS unfinished, max(latest_fail_reason) AS reason
FROM {all_servers_system:mutations}
WHERE database = {database:String} AND table = {line_table_name:String} AND NOT is_done";

/// Whether a removal still runs, and why it does not end.
pub fn unfinished_removals<Kind: Removable>(tables: &CatalogueTables) -> Statement {
    Statement {
        tables: "system.mutations".to_owned(),
        sql: tables.render(UNFINISHED_REMOVALS),
        parameters: vec![
            ("database", tables.database.clone()),
            ("line_table_name", Kind::ROWS_TABLE.to_owned()),
        ],
    }
}

/// The next batches that have a line.
const STORED_BATCHES: &str = "\
SELECT DISTINCT tenant_id, source_id, batch_id FROM {lines}
 WHERE tenant_id >= {after_tenant:String} AND (tenant_id > {after_tenant:String}
       OR source_id >= {after_source:String} AND (source_id > {after_source:String} OR batch_id > {after_batch:UUID}))
 ORDER BY tenant_id, source_id, batch_id LIMIT {page:UInt64}";

const JUDGED_BATCHES: &str = "\
WITH
    (SELECT toUInt32(extract(comment, '{language}_revision_retention_days=([0-9]+)'))
      FROM system.tables WHERE database = {database:String} AND name = '{language}_sources') AS kept_days,
    least(now64(3, 'UTC'), {now:DateTime64(3, 'UTC')}) - INTERVAL 1 DAY AS settled,
    (SELECT groupArray((tenant_id, source_id, batch_id))
      FROM ({stored_batches})) AS next_batches,
    (SELECT groupArray(hostName()) FROM {every_server}) AS servers,
    page AS (SELECT arrayJoin(next_batches) AS stored, stored.1 AS tenant_id, stored.2 AS source_id, stored.3 AS batch_id),
    own AS (SELECT DISTINCT tenant_id, {scope}, epoch, batch_id FROM {all_servers:{language}_publications} ARRAY JOIN batches AS batch_id
      WHERE (tenant_id, batch_id) GLOBAL IN (SELECT tenant_id, batch_id FROM page)),
    following AS (SELECT tenant_id, batch_id, min(later.epoch) AS next_epoch
        FROM (SELECT tenant_id, {scope}, epoch FROM {all_servers:{language}_publications}
        WHERE (tenant_id, {scope}) GLOBAL IN (SELECT tenant_id, {scope} FROM own)) AS later
        INNER JOIN own USING (tenant_id, {scope})
        WHERE later.epoch > own.epoch GROUP BY tenant_id, batch_id),
    settled_epochs AS (SELECT tenant_id, epoch AS next_epoch, true AS is_settled, arrayFilter(server -> NOT has(groupUniqArray(hostName()), server), servers) AS lacking
        FROM {all_servers:{language}_publications}
        WHERE (tenant_id, epoch) GLOBAL IN (SELECT tenant_id, next_epoch FROM following)
        GROUP BY tenant_id, epoch HAVING max(published_at) <= settled - toIntervalDay(kept_days)),
    bills AS (SELECT tenant_id, batch_id, epoch, is_settled AND empty(lacking) AS is_over, lacking
      FROM (SELECT own.tenant_id AS tenant_id, own.batch_id AS batch_id, own.epoch AS epoch, next_epoch FROM own LEFT JOIN following USING (tenant_id, batch_id)) AS bills_read
      LEFT JOIN settled_epochs USING (tenant_id, next_epoch)),
    held AS (SELECT DISTINCT tenant_id, identity, attempt, batch_id FROM {all_servers:{language}_import_parts}
      WHERE (tenant_id, batch_id) GLOBAL IN (SELECT tenant_id, batch_id FROM page)),
    ended AS (SELECT tenant_id, identity, attempt
      FROM (SELECT tenant_id, identity, attempt, min(created_at) AS opened_at FROM {all_servers:{language}_imports}
        WHERE (tenant_id, identity, attempt) GLOBAL IN (SELECT tenant_id, identity, attempt FROM held) GROUP BY tenant_id, identity, attempt) AS imports
      LEFT JOIN (SELECT tenant_id, identity, attempt, count() AS steps, minIf(happened_at, outcome IN {ends:Array(String)}) AS ended_at
        FROM {all_servers:{language}_import_steps}
        WHERE (tenant_id, identity, attempt) GLOBAL IN (SELECT tenant_id, identity, attempt FROM held) GROUP BY tenant_id, identity, attempt) AS taken
        USING (tenant_id, identity, attempt)
      WHERE if(steps = 0, opened_at + toIntervalMillisecond({open_for:UInt64}), if(ended_at > 0, ended_at, settled + INTERVAL 1 DAY)) <= settled),
    judged AS (SELECT tenant_id, batch_id, max(is_bill) AS is_published, maxIf(is_over, is_bill) AS is_replaced, maxIf(is_over, NOT is_bill) AS has_ended, count() AS named, groupUniqArrayArray(lacking) AS lacking, max(epoch) AS epoch
      FROM (SELECT tenant_id, batch_id, true AS is_bill, is_over, lacking, epoch FROM bills
        UNION ALL SELECT tenant_id, batch_id, false, (tenant_id, identity, attempt) IN ended, [], 0 FROM held)
      GROUP BY tenant_id, batch_id)
SELECT tenant_id, source_id, batch_id,
      multiIf(is_published, multiIf(is_replaced, 'replaced', notEmpty(lacking), 'waiting', ''), named > 0, if(has_ended, 'never_published', ''),
      UUIDv7ToDateTime(batch_id) <= settled, 'abandoned', '') AS why, lacking, epoch
FROM page
LEFT JOIN judged USING (tenant_id, batch_id)
ORDER BY tenant_id, source_id, batch_id
SETTINGS max_threads = 2, max_memory_usage = 4294967296";

/// What is to become of each batch of `page` at `now`, in Unix milliseconds:
/// a [`JudgedBatch`] for each, in their order.
pub fn judged_batches<Kind: Removable>(
    tables: &CatalogueTables,
    now: i64,
    page: &Page,
) -> Statement {
    let now = format!("{}.{:03}", now.div_euclid(1000), now.rem_euclid(1000));
    let ends: Vec<String> = ends::<Kind>().into_iter().map(quoted).collect();
    let open_for = Kind::OPEN_FOR.as_millis();
    let of_page = page.parameters();
    Statement {
        tables: Kind::ROWS_TABLE.to_owned(),
        sql: over_lines::<Kind>(tables, JUDGED_BATCHES),
        parameters: [("database", tables.database.clone()), ("now", now)]
            .into_iter()
            .chain(of_page)
            .chain([
                ("ends", format!("[{}]", ends.join(","))),
                ("open_for", open_for.to_string()),
            ])
            .collect(),
    }
}

const END_OF_PAGE: &str = "\
SELECT count() AS batches, max((tenant_id, source_id, batch_id)) AS last
FROM ({stored_batches})";

/// How many batches `page` has, and its last one.
pub fn end_of_page<Kind: Removable>(tables: &CatalogueTables, page: &Page) -> Statement {
    Statement {
        tables: Kind::ROWS_TABLE.to_owned(),
        sql: over_lines::<Kind>(tables, END_OF_PAGE),
        parameters: page.parameters().into(),
    }
}

const REMOVE_LINES: &str = "\
ALTER TABLE {line_table}{on_cluster} DELETE WHERE (tenant_id, batch_id) IN {removed:Array(Tuple(String, UUID))}";

/// How many batches one removal names.
const PER_REMOVAL: usize = 1_000;

/// The removals of the lines of `batches`.
pub fn remove_lines<'a, Kind: Removable>(
    tables: &CatalogueTables,
    batches: impl IntoIterator<Item = &'a StoredBatch>,
) -> Vec<Statement> {
    let line_table = format!("{}.{}", tables.database, Kind::ROWS_TABLE);
    let sql = tables
        .render(REMOVE_LINES)
        .replace("{line_table}", &line_table);
    let named = batches.into_iter().map(|batch| {
        let batch_id = uuid_text(batch.batch_id);
        format!("({},'{batch_id}')", quoted(&batch.tenant_id))
    });
    let named: Vec<String> = named.collect();
    let removal = |removed: &[String]| Statement {
        tables: Kind::ROWS_TABLE.to_owned(),
        sql: sql.clone(),
        parameters: vec![("removed", format!("[{}]", removed.join(",")))],
    };
    named.chunks(PER_REMOVAL).map(removal).collect()
}

/// `text` with its parts about the lines and the scope of `Kind`.
fn over_lines<Kind: Removable>(tables: &CatalogueTables, text: &str) -> String {
    let text = text
        .replace("{stored_batches}", STORED_BATCHES)
        .replace("{lines}", &tables.on_every_shard(Kind::ROWS_TABLE))
        .replace("{scope}", Kind::SCOPE);
    tables.render(&text)
}

/// A text within an array that is a parameter.
fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

// --- A run ---

/// What [`judged_batches`] says of one stored batch.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
struct JudgedBatch {
    tenant_id: String,
    source_id: String,
    batch_id: Uuid,
    /// Why it goes, [`WAITING`], or empty when it stays.
    why: String,
    /// The servers that do not hold the publication that replaced it.
    lacking: Vec<String>,
    /// Of its publication; 0 without one.
    epoch: u64,
}

/// It would go, but not every server holds the publication that replaced it.
const WAITING: &str = "waiting";

impl JudgedBatch {
    fn stored(self) -> StoredBatch {
        StoredBatch {
            tenant_id: self.tenant_id,
            source_id: self.source_id,
            batch_id: self.batch_id,
        }
    }
}

#[derive(Debug, Row, Serialize, Deserialize)]
struct EndOfPage {
    batches: u64,
    last: (String, String, Uuid),
}

#[derive(Debug, Row, Serialize, Deserialize)]
struct Unfinished {
    unfinished: u64,
    reason: String,
}

/// How much one run looks at and removes, in batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Amounts {
    /// That one statement looks at.
    pub page: u64,
    /// That one run removes.
    pub run: usize,
}

impl Default for Amounts {
    fn default() -> Self {
        Amounts {
            page: 10_000,
            run: 100_000,
        }
    }
}

/// What a run found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Removed {
    /// The batches whose lines go, and why each does.
    pub batches: Vec<(StoredBatch, String)>,
    /// The publications that would go if every server held the one that
    /// replaced them, by tenant and epoch.
    pub waiting: BTreeSet<(String, u64)>,
    /// The servers that do not.
    pub lacking: BTreeSet<String>,
    /// The pages that took too much time or memory.
    pub pages_left_out: u64,
}

/// Why a run ended early. What it had sent stays sent.
#[derive(Debug, thiserror::Error)]
pub enum RemovalError {
    /// The database has no tables of the kind.
    #[error("the tables are not there")]
    NotBuilt,
    #[error("the removal before is not finished: {reason}")]
    Unfinished { reason: String },
    #[error("{0}")]
    Server(ChError),
}

/// ClickHouse's codes: a table that is not there, a statement that took
/// longer than it may, one that took more memory.
const UNKNOWN_TABLE: i32 = 60;
const TIMEOUT_EXCEEDED: i32 = 159;
const MEMORY_LIMIT_EXCEEDED: i32 = 241;

impl From<ChError> for RemovalError {
    fn from(failure: ChError) -> Self {
        match failure {
            ChError::Server { code, .. } if code == UNKNOWN_TABLE => RemovalError::NotBuilt,
            failure => RemovalError::Server(failure),
        }
    }
}

/// Whether `failure` is of the one statement: the next page may be lighter.
fn is_too_heavy(failure: &ChError) -> bool {
    match failure {
        ChError::Timeout(_) => true,
        ChError::Server { code, .. } => [TIMEOUT_EXCEEDED, MEMORY_LIMIT_EXCEEDED].contains(code),
        _ => false,
    }
}

/// Lists the lines of `Kind` that no report can read at `now`, in Unix
/// milliseconds, and has ClickHouse remove them after `wait`. It does not wait
/// for the removal's end. Where one still runs, it does nothing.
pub async fn remove_once<Kind: Removable>(
    client: &ChClient,
    tables: &CatalogueTables,
    now: i64,
    wait: Duration,
    amounts: Amounts,
) -> Result<Removed, RemovalError> {
    let run = Run { client, tables };
    let before: Vec<Unfinished> = run.read(&unfinished_removals::<Kind>(tables)).await?;
    if let Some(before) = before.into_iter().find(|before| before.unfinished > 0) {
        let reason = before.reason;
        return Err(RemovalError::Unfinished { reason });
    }
    let removed = run.list::<Kind>(now, amounts).await?;
    removed.log::<Kind>(wait);
    if removed.batches.is_empty() {
        return Ok(removed);
    }
    tokio::time::sleep(wait).await;
    let batches = removed.batches.iter().map(|(batch, _)| batch);
    for removal in remove_lines::<Kind>(tables, batches) {
        run.send(&removal).await?;
    }
    let count = removed.batches.len();
    info!(
        language = Kind::NAME,
        batches = count,
        "old lines are being removed"
    );
    Ok(removed)
}

struct Run<'a> {
    client: &'a ChClient,
    tables: &'a CatalogueTables,
}

impl Run<'_> {
    /// What every statement of a run is sent with. A list that a server's
    /// profile cuts short, or answers in another way, would name lines that
    /// count: a limit is an error, and nothing is left out.
    fn settings(&self, statement: &Statement) -> QuerySettings {
        statement
            .settings(self.tables)
            .answer_pins(false, false)
            .set("limit", 0)
            .set("offset", 0)
            .set("join_use_nulls", 0)
            .set("additional_table_filters", "{}")
            .replica_connect_timeout()
    }

    async fn read<Answer: ChRow>(&self, statement: &Statement) -> Result<Vec<Answer>, ChError> {
        let settings = self.settings(statement);
        let mut rows = self
            .client
            .query_stream::<Answer>(&statement.sql, &settings)
            .await?;
        let mut answers = Vec::new();
        while let Some(row) = rows.next().await {
            answers.push(row?);
        }
        Ok(answers)
    }

    /// How long a server may take to take a removal into its queue.
    const QUEUED_WITHIN_SECONDS: u64 = 10;

    async fn send(&self, removal: &Statement) -> Result<(), ChError> {
        let settings = self
            .settings(removal)
            .set("distributed_ddl_task_timeout", Self::QUEUED_WITHIN_SECONDS);
        self.client
            .execute(&removal.sql, &settings, Idempotency::NonIdempotent)
            .await
    }

    /// Page by page, up to the last stored batch or the most of one run.
    async fn list<Kind: Removable>(
        &self,
        now: i64,
        amounts: Amounts,
    ) -> Result<Removed, RemovalError> {
        let mut removed = Removed::default();
        let mut page = Page {
            after: StoredBatch::default(),
            length: amounts.page,
        };
        loop {
            let statement = judged_batches::<Kind>(self.tables, now, &page);
            let (length, last) = match self.read::<JudgedBatch>(&statement).await {
                Ok(judged) => {
                    let end = judged.last().map(|batch| batch.clone().stored());
                    let length = judged.len() as u64;
                    removed.take(judged);
                    (length, end)
                }
                Err(failure) if is_too_heavy(&failure) => {
                    removed.pages_left_out += 1;
                    warn!(
                        language = Kind::NAME,
                        %failure,
                        "a page of stored lines was left out of the removal"
                    );
                    self.end_of::<Kind>(&page).await?
                }
                Err(failure) => return Err(failure.into()),
            };
            removed.batches.truncate(amounts.run);
            let is_last = length < page.length || removed.batches.len() == amounts.run;
            match last {
                Some(last) if !is_last => page.after = last,
                _ => return Ok(removed),
            }
        }
    }

    async fn end_of<Kind: Removable>(
        &self,
        page: &Page,
    ) -> Result<(u64, Option<StoredBatch>), ChError> {
        let ends: Vec<EndOfPage> = self.read(&end_of_page::<Kind>(self.tables, page)).await?;
        let Some(end) = ends.into_iter().next() else {
            return Ok((0, None));
        };
        let (tenant_id, source_id, batch_id) = end.last;
        let last = StoredBatch {
            tenant_id,
            source_id,
            batch_id,
        };
        Ok((end.batches, Some(last)))
    }
}

impl Removed {
    fn take(&mut self, judged: Vec<JudgedBatch>) {
        for mut batch in judged {
            let why = std::mem::take(&mut batch.why);
            match why.as_str() {
                "" => {}
                WAITING => {
                    self.lacking.append(&mut batch.lacking.drain(..).collect());
                    self.waiting.insert((batch.tenant_id, batch.epoch));
                }
                _ => self.batches.push((batch.stored(), why)),
            }
        }
    }

    /// How many batches go, by why they do.
    pub fn counts(&self) -> BTreeMap<&str, usize> {
        let mut counts = BTreeMap::new();
        for (_, why) in &self.batches {
            *counts.entry(why.as_str()).or_default() += 1;
        }
        counts
    }

    fn log<Kind: Removable>(&self, wait: Duration) {
        let language = Kind::NAME;
        let wait_seconds = wait.as_secs();
        match self.batches.is_empty() {
            true => debug!(language, "no old lines are to be removed"),
            false => info!(
                language,
                batches = ?self.counts(),
                wait_seconds,
                "old lines will be removed"
            ),
        }
        if !self.waiting.is_empty() {
            warn!(
                language,
                deliveries = self.waiting.len(),
                servers = ?self.lacking,
                "old deliveries wait for a server that does not hold the newer ones"
            );
        }
    }
}
