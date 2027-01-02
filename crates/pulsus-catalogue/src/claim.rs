//! A claim: small tables whose every row is written once and stands for good.
//!
//! Several servers may register one key at the same moment, and an insert's
//! answer may be lost. [`claim`] makes one of them win and tells each which
//! row stands:
//!
//! 1. Read the key's row ([`standing`]). Found: that row stands.
//! 2. Insert ours, with the key as its deduplication token: ClickHouse
//!    stores only the first insert under a token, over all servers. Whatever
//!    the insert is answered, go to 3.
//! 3. Read the row again. Our `claim_id`: we won. Another: that row stands.
//!
//! # When a row may be read
//!
//! A row counts when there is one claim for its key, every server that
//! answers holds it, and at least the configured write quorum of them do.
//! [`confirmed`] reads again until that holds for each row it was given, so
//! nobody is told of what another server does not know yet.
//!
//! A row that is not there at all has no holders to count. Whoever can tell
//! that one has to be there says so to [`confirmed_when`] or
//! [`standing_when`], which then read again for it too.
//!
//! What one try has shown, a later one has to show as well. The server that
//! alone held a row may go away between two tries, and those left would then
//! agree on what stood before it ([`Readings`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clickhouse::Row;
use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChError, ChRow, QuerySettings};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

/// How long an insert is waited for, and then how long its row's copies.
const WAIT: Duration = Duration::from_secs(10);

/// How long a read that is not confirmed rests before the next.
const READ_EVERY: Duration = Duration::from_millis(50);

/// ClickHouse's code for a statement that took longer than it may.
const TIMEOUT_EXCEEDED: i32 = 159;

/// Where the catalogue's tables are, and how a statement reaches all of
/// their copies.
#[derive(Debug, Clone)]
pub struct CatalogueTables {
    pub database: String,
    /// What the names of its tables begin with, before a `_`.
    pub language: &'static str,
    /// The cluster whose every server holds a copy; `None` on a single node.
    pub cluster: Option<String>,
    /// The write quorum the inserts are sent with; 0 for none.
    pub insert_quorum: u64,
    /// What each statement carries as its `log_comment`: the request's ID.
    pub log_comment: Option<String>,
}

impl CatalogueTables {
    /// The whole name of its table `name`.
    pub fn table(&self, name: &str) -> String {
        format!("{}_{name}", self.language)
    }

    /// `table`, a whole name with its database, as every server holds it.
    fn on_all_servers(&self, table: &str) -> String {
        match &self.cluster {
            Some(cluster) => format!("clusterAllReplicas('{cluster}', {table})"),
            None => table.to_owned(),
        }
    }

    /// The rows of `table` once each, whichever shard they are on.
    pub fn on_every_shard(&self, table: &str) -> String {
        let table = format!("{}.{table}", self.database);
        match &self.cluster {
            Some(cluster) => format!("cluster('{cluster}', {table})"),
            None => table,
        }
    }

    /// The settings every statement is sent with.
    pub fn settings(&self) -> QuerySettings {
        match &self.log_comment {
            Some(comment) => QuerySettings::new().set("log_comment", comment.as_str()),
            None => QuerySettings::new(),
        }
    }

    /// A statement's text for these tables. In `text`, `{language}` stands for
    /// theirs, `{all_servers:cost_sources}`
    /// for that table as every server holds it, `{all_servers_system:mutations}`
    /// for a table of ClickHouse's own on every server, `{table:cost_sources}`
    /// for it on the server that is asked, `{every_server}` for a table of one
    /// row on every server, `{shard}` for the shard of the server that reads a
    /// row, `{servers}` for the number of servers that answer, and
    /// `{on_cluster}` for what makes a change one of every server.
    pub fn render(&self, text: &str) -> String {
        let text = text.replace("{language}", self.language);
        let rendered = put_tables(&text, "{all_servers:", |table| {
            self.on_all_servers(&format!("{}.{table}", self.database))
        });
        let rendered = put_tables(&rendered, "{all_servers_system:", |table| {
            self.on_all_servers(&format!("system.{table}"))
        });
        let rendered = put_tables(&rendered, "{table:", |table| {
            format!("{}.{table}", self.database)
        });
        let every_server = self.on_all_servers("system.one");
        let (shard, servers, on_cluster) = match &self.cluster {
            Some(cluster) => {
                // A subquery's value is nullable, a count never null.
                let servers = format!("assumeNotNull((SELECT count() FROM {every_server}))");
                let on_cluster = format!(" ON CLUSTER '{cluster}'");
                ("getMacro('shard')", servers, on_cluster)
            }
            None => ("'1'", "toUInt64(1)".to_owned(), String::new()),
        };
        rendered
            .replace("{every_server}", &every_server)
            .replace("{shard}", shard)
            .replace("{servers}", &servers)
            .replace("{on_cluster}", &on_cluster)
    }
}

/// `text` with `reached` in place of each `<opening><table>}`.
fn put_tables(text: &str, opening: &str, reached: impl Fn(&str) -> String) -> String {
    let mut parts = text.split(opening);
    let mut rendered = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let (table, rest) = part.split_once('}').unwrap_or((part, ""));
        rendered.push_str(&reached(table));
        rendered.push_str(rest);
    }
    rendered
}

/// One column of a claimed row's key: its name, and the query parameter and
/// type it is compared with.
pub struct KeyColumn {
    pub column: &'static str,
    pub parameter: &'static str,
    pub kind: &'static str,
}

/// The first column of every key.
pub const TENANT: KeyColumn = KeyColumn {
    column: "tenant_id",
    parameter: "tenant",
    kind: "String",
};

/// A kind of row that is claimed. Beside its key and its content, each has
/// a `claim_id`.
pub trait CatalogueRow: ChRow {
    /// What a claimant is told of the row that stands: the values of
    /// [`Self::STANDING`].
    type Standing: StandingValues;

    /// Its table, without what the language begins the name with.
    const TABLE: &'static str;
    /// Its key, the tenant first.
    const KEY: &'static [KeyColumn];
    /// The columns of [`Self::Standing`], in its order.
    const STANDING: &'static str;

    /// The key's values, in the order of [`Self::KEY`].
    fn key_values(&self) -> Vec<String>;

    fn claim_id(&self) -> u128;

    /// The row that stands under this row's key.
    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self;

    /// Its table's whole name: the same in every language for one that is not
    /// a language's own.
    fn table(tables: &CatalogueTables) -> String {
        tables.table(Self::TABLE)
    }

    /// What names the key in an insert's deduplication token. No value of a
    /// key can hold a `/`.
    fn token(&self) -> String {
        self.key_values().join("/")
    }
}

/// What [`CatalogueRow::Standing`] can be: a tuple of columns.
pub trait StandingValues: Serialize + DeserializeOwned + Send + Sync + 'static {}

impl<Values: Serialize + DeserializeOwned + Send + Sync + 'static> StandingValues for Values {}

/// The row that stands after a claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing<Row> {
    /// The one this claim sent.
    Ours(Row),
    /// One that was there, or came first.
    Theirs(Row),
}

/// Why a claim does not know what stands. The same claim may be made again.
#[derive(Debug, thiserror::Error)]
pub enum ClaimError {
    #[error("the registration is not yet on every server")]
    NotOnEveryServer,
    /// The insert was accepted, and no server that answers shows a row: the
    /// key was taken before, by a row that only a server which is away holds.
    #[error("the registration is not yet on every server")]
    TakenUnseen,
    /// Never written by this code; were they found, neither is chosen.
    #[error("two registrations stand under one key")]
    TwoRows { table: String, key: String },
    #[error("{0}")]
    Server(#[from] ChError),
}

impl ClaimError {
    fn two_rows(statement: &Statement) -> Self {
        let named = statement.parameters.iter().map(|(_, value)| value.as_str());
        ClaimError::TwoRows {
            table: statement.tables.clone(),
            key: named.collect::<Vec<_>>().join("/"),
        }
    }
}

/// An ID for a new claim: 128 random bits.
pub fn new_claim_id() -> Result<u128, ClaimError> {
    let half = || {
        getrandom::u64()
            .map(u128::from)
            .map_err(|failure| ClaimError::Server(ChError::Io(format!("random bits: {failure}"))))
    };
    Ok((half()? << 64) | half()?)
}

/// Claims `row`'s key: see the module's text.
pub async fn claim<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    row: Row,
) -> Result<Standing<Row>, ClaimError> {
    match standing::<Row>(client, tables, &row.key_values()).await? {
        Some(stands) => Ok(stands.beside(row)),
        None => store(client, tables, row).await,
    }
}

/// Steps 2 and 3 of a claim: what a request does that read "no row".
pub async fn store<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    row: Row,
) -> Result<Standing<Row>, ClaimError> {
    let settings = tables
        .settings()
        .set("deduplicate_insert", "enable")
        .set("insert_deduplication_token", row.token());
    let rows = [row];
    let table = Row::table(tables);
    let insert = client.insert_block_with(&table, &rows, &settings);
    let is_accepted = match tokio::time::timeout(WAIT, insert).await {
        Ok(Ok(())) => true,
        // No answer, or one that leaves the row's fate open: step 3 finds out.
        Err(_) | Ok(Err(ChError::InsertUncertain(_))) => false,
        // Nothing was sent.
        Ok(Err(failure)) => return Err(failure.into()),
    };
    let [row] = rows;
    let statement = standing_statement::<Row>(tables, &row.key_values());
    // What one read saw holds for the later ones too.
    let (was_missing, was_there) = (AtomicBool::new(false), AtomicBool::new(false));
    let is_stored = |stands: &[Stands<Row::Standing>]| {
        let is_there = is_there(stands);
        let seen = if is_there { &was_there } else { &was_missing };
        seen.store(true, Ordering::Relaxed);
        is_there
    };
    // No row yet is not the end, and no failure of a read says what became
    // of ours.
    let stands = read_confirmed(client, tables, &statement, true, is_stored).await;
    let was_only_missing =
        was_missing.load(Ordering::Relaxed) && !was_there.load(Ordering::Relaxed);
    match stands {
        Ok(stands) => match stands.into_iter().next() {
            Some(stands) => Ok(stands.beside(row)),
            None => Err(ClaimError::NotOnEveryServer),
        },
        Err(ClaimError::NotOnEveryServer) if is_accepted && was_only_missing => {
            Err(ClaimError::TakenUnseen)
        }
        Err(failure) => Err(failure),
    }
}

/// The row that stands under `key`, the values of [`CatalogueRow::KEY`];
/// `None` when no server has one.
pub async fn standing<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    key: &[String],
) -> Result<Option<Stands<Row::Standing>>, ClaimError> {
    standing_when::<Row>(client, tables, key, |_| true).await
}

/// [`standing`], read again until `is_complete` accepts that the row is
/// there or is not.
pub async fn standing_when<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    key: &[String],
    is_complete: impl Fn(bool) -> bool,
) -> Result<Option<Stands<Row::Standing>>, ClaimError> {
    let statement = standing_statement::<Row>(tables, key);
    let stands = confirmed_when(client, tables, &statement, |stands| {
        is_complete(is_there::<Row::Standing>(stands))
    })
    .await?;
    Ok(stands.into_iter().find(|stands| stands.claims > 0))
}

fn is_there<Values>(stands: &[Stands<Values>]) -> bool {
    stands.iter().any(|stands| stands.claims > 0)
}

/// What all servers hold under one key.
#[derive(Debug, Row, Serialize, Deserialize)]
#[serde(bound = "Values: StandingValues")]
pub struct Stands<Values> {
    claims: u64,
    standing_claim: u128,
    pub standing: Values,
    holders: u64,
    servers: u64,
}

impl<Values: StandingValues> Stands<Values> {
    /// Whether the row that stands is `row`, or another's.
    fn beside<Row: CatalogueRow<Standing = Values>>(self, row: Row) -> Standing<Row> {
        let ours = self.standing_claim == row.claim_id();
        let row = row.with_standing(self.standing, self.standing_claim);
        if ours {
            Standing::Ours(row)
        } else {
            Standing::Theirs(row)
        }
    }
}

impl<Values: StandingValues> Counted for Stands<Values> {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(self.claims, self.holders)].into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        self.claims >= earlier.claims
    }
}

/// The claim's read: who holds what under one key.
pub fn standing_statement<Row: CatalogueRow>(
    tables: &CatalogueTables,
    key: &[String],
) -> Statement {
    let table = Row::table(tables);
    let named = Row::KEY
        .iter()
        .map(|key| format!("{} = {{{}:{}}}", key.column, key.parameter, key.kind))
        .collect::<Vec<_>>()
        .join(" AND ");
    Statement {
        sql: tables.render(&format!(
            "SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, \
             any(({standing})) AS standing,\n       \
             uniqExact(hostName()) AS holders, {{servers}} AS servers\n\
             FROM {{all_servers:{table}}}\n\
             WHERE {named}",
            standing = Row::STANDING,
        )),
        parameters: Row::KEY
            .iter()
            .map(|key| key.parameter)
            .zip(key.iter().cloned())
            .collect(),
        tables: table,
    }
}

/// One read over claimed tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    /// What it reads, for the log.
    pub tables: String,
    pub sql: String,
    pub parameters: Vec<(&'static str, String)>,
}

impl Statement {
    /// Its parameters, and what every statement is sent with.
    pub fn settings(&self, tables: &CatalogueTables) -> QuerySettings {
        let parameters = self.parameters.iter();
        parameters.fold(tables.settings(), |settings, (name, value)| {
            settings.parameter(name, value)
        })
    }
}

/// How many claims one key has, and how many servers hold its row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Copies {
    /// 0 when there is no such row.
    pub claims: u64,
    pub holders: u64,
}

impl Copies {
    pub fn new(claims: u64, holders: u64) -> Self {
        Copies { claims, holders }
    }
}

/// An answer that says of each claimed row it was made from who holds it.
pub trait Counted: ChRow {
    fn rows(&self) -> impl Iterator<Item = Copies>;

    /// The servers that answered.
    fn servers(&self) -> u64;

    /// Whether this shows each claimed row that `earlier`, an answer to the
    /// same statement, was made from, or a newer one in its place.
    fn covers(&self, earlier: &Self) -> bool;

    /// Whether each of its rows counts, by the module's rule.
    fn is_confirmed(&self, insert_quorum: u64) -> bool {
        let needed = self.servers().max(insert_quorum);
        self.rows()
            .all(|row| row.claims == 0 || (row.claims == 1 && row.holders >= needed))
    }
}

/// The answers to one statement that is sent until its rows are confirmed.
pub struct Readings<Answer> {
    insert_quorum: u64,
    /// What earlier tries have shown and no later one has yet.
    unseen_since: Vec<Answer>,
}

impl<Answer: Counted> Readings<Answer> {
    pub fn new(insert_quorum: u64) -> Self {
        Readings {
            insert_quorum,
            unseen_since: Vec::new(),
        }
    }

    /// `answers` when they may be told: see the module's text.
    pub fn take(
        &mut self,
        answers: Vec<Answer>,
        is_complete: impl Fn(&[Answer]) -> bool,
    ) -> Option<Vec<Answer>> {
        self.unseen_since
            .retain(|earlier| !answers.iter().any(|answer| answer.covers(earlier)));
        let are_confirmed = answers
            .iter()
            .all(|answer| answer.is_confirmed(self.insert_quorum));
        if self.unseen_since.is_empty() && are_confirmed && is_complete(&answers) {
            return Some(answers);
        }
        self.unseen_since.extend(answers);
        None
    }
}

/// Sends `statement` until each row it answers with is confirmed: every 50
/// ms, and for at most 10 s.
pub async fn confirmed<Answer: Counted>(
    client: &ChClient,
    tables: &CatalogueTables,
    statement: &Statement,
) -> Result<Vec<Answer>, ClaimError> {
    confirmed_when(client, tables, statement, |_| true).await
}

/// [`confirmed`], and until `is_complete` accepts the rows together.
pub async fn confirmed_when<Answer: Counted>(
    client: &ChClient,
    tables: &CatalogueTables,
    statement: &Statement,
    is_complete: impl Fn(&[Answer]) -> bool,
) -> Result<Vec<Answer>, ClaimError> {
    read_confirmed(client, tables, statement, false, is_complete).await
}

/// [`confirmed_when`]. Once `a_row_is_there`, a read that fails is made
/// again like one that is not confirmed.
async fn read_confirmed<Answer: Counted>(
    client: &ChClient,
    tables: &CatalogueTables,
    statement: &Statement,
    mut a_row_is_there: bool,
    is_complete: impl Fn(&[Answer]) -> bool,
) -> Result<Vec<Answer>, ClaimError> {
    let deadline = Instant::now() + WAIT;
    let mut readings = Readings::new(tables.insert_quorum);
    loop {
        let answers = tokio::time::timeout_at(deadline, read::<Answer>(client, tables, statement))
            .await
            .unwrap_or(Err(ClaimError::NotOnEveryServer));
        let failure = match answers {
            Ok(answers) => {
                let rows = answers.iter().flat_map(Counted::rows);
                let most_claims = rows.map(|row| row.claims).max().unwrap_or(0);
                if most_claims > 1 {
                    return Err(ClaimError::two_rows(statement));
                }
                if let Some(answers) = readings.take(answers, &is_complete) {
                    return Ok(answers);
                }
                ClaimError::NotOnEveryServer
            }
            Err(failure) if a_row_is_there => failure,
            Err(failure) => return Err(failure),
        };
        a_row_is_there = true;
        if Instant::now() + READ_EVERY >= deadline {
            return Err(failure);
        }
        tokio::time::sleep(READ_EVERY).await;
    }
}

/// Sends `statement` once, for an answer that is not of claimed rows. `None`
/// when none comes in time: before `deadline`, or before the limit that the
/// client and ClickHouse set each statement.
pub async fn read_once<Answer: ChRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    statement: &Statement,
    deadline: std::time::Instant,
) -> Result<Option<Vec<Answer>>, ClaimError> {
    match tokio::time::timeout_at(deadline.into(), read(client, tables, statement)).await {
        Err(_)
        | Ok(Err(ClaimError::Server(
            ChError::Timeout(_)
            | ChError::Server {
                code: TIMEOUT_EXCEEDED,
                ..
            },
        ))) => Ok(None),
        Ok(answers) => answers.map(Some),
    }
}

/// Sends one read to all servers that answer.
async fn read<Answer: ChRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    statement: &Statement,
) -> Result<Vec<Answer>, ClaimError> {
    let settings = statement
        .settings(tables)
        .set("skip_unavailable_shards", 1)
        .replica_connect_timeout();
    let mut rows = client
        .query_stream::<Answer>(&statement.sql, &settings)
        .await?;
    let mut answers = Vec::new();
    while let Some(row) = rows.next().await {
        answers.push(row?);
    }
    Ok(answers)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The module's rule, each part of it by itself.
    #[test]
    fn a_row_stands_when_every_server_and_the_quorum_hold_it() {
        let read = |claims, holders, servers| Stands {
            claims,
            standing_claim: 1,
            standing: (String::new(), String::new(), 0_i64),
            holders,
            servers,
        };
        for (read, quorum, settled) in [
            (read(1, 3, 3), 0, true),
            (read(1, 3, 3), 3, true),
            (read(1, 3, 3), 4, false),
            (read(1, 2, 3), 0, false),
            (read(1, 2, 2), 3, false),
            (read(2, 3, 3), 0, false),
            // No row at all: nothing to confirm.
            (read(0, 0, 3), 3, true),
        ] {
            assert_eq!(
                read.is_confirmed(quorum),
                settled,
                "{read:?}, quorum {quorum}"
            );
        }
    }

    /// The one of three servers that held the row went away: the two others
    /// say that there is none, and what was seen says that there is.
    #[test]
    fn a_row_that_was_seen_is_not_forgotten() {
        let read = |holders, servers| {
            vec![Stands {
                claims: u64::from(holders > 0),
                standing_claim: 1,
                standing: (String::new(),),
                holders,
                servers,
            }]
        };
        let mut readings = Readings::new(2);
        for (holders, servers, is_told) in
            [(1, 3, false), (0, 2, false), (0, 2, false), (2, 2, true)]
        {
            let told = readings.take(read(holders, servers), |_| true);
            assert_eq!(told.is_some(), is_told, "{holders} of {servers}");
        }
        let none = Readings::new(2).take(read(0, 3), |_| true);
        assert!(none.is_some(), "nobody has seen a row");
    }
}
