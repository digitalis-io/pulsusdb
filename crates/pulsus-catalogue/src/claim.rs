//! A claim: small tables whose every row is written once and stands for good.
//!
//! Several servers may register one key at the same moment, and an insert's
//! answer may be lost. [`claim`] makes one of them win and tells each which
//! row stands:
//!
//! 1. Read the key's row from every server. Found: go to 3.
//! 2. Insert ours, with the key as its deduplication token: ClickHouse
//!    stores only the first insert under a token, over all servers. Whatever
//!    the insert is answered, go to 3.
//! 3. Read until every server that answers holds one and the same row, and
//!    at least the configured write quorum of them do. Our `claim_id`: we
//!    won. Another: that row stands.

use std::time::Duration;

use clickhouse::Row;
use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChError, ChRow, QuerySettings};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

/// How long an insert is waited for, and then how long its row's copies.
const WAIT: Duration = Duration::from_secs(10);

/// How long step 3 rests between two reads.
const READ_EVERY: Duration = Duration::from_millis(50);

/// Where the catalogue's tables are, and how a statement reaches all of
/// their copies.
#[derive(Debug, Clone)]
pub struct CatalogueTables {
    pub database: String,
    /// The cluster whose every server holds a copy; `None` on a single node.
    pub cluster: Option<String>,
    /// The write quorum the inserts are sent with; 0 for none.
    pub insert_quorum: u64,
    /// What each statement carries as its `log_comment`: the request's ID.
    pub log_comment: Option<String>,
}

impl CatalogueTables {
    /// `table` as every server holds it.
    pub fn on_all_servers(&self, table: &str) -> String {
        let database = &self.database;
        match &self.cluster {
            Some(cluster) => format!("clusterAllReplicas('{cluster}', {database}.{table})"),
            None => format!("{database}.{table}"),
        }
    }

    /// The settings every statement is sent with.
    pub fn settings(&self) -> QuerySettings {
        match &self.log_comment {
            Some(comment) => QuerySettings::new().set("log_comment", comment.as_str()),
            None => QuerySettings::new(),
        }
    }

    /// The number of servers that answer.
    pub fn server_count(&self) -> String {
        match &self.cluster {
            Some(cluster) => {
                // A subquery's value is nullable, a count never null.
                format!(
                    "assumeNotNull((SELECT count() FROM clusterAllReplicas('{cluster}', system.one)))"
                )
            }
            None => "toUInt64(1)".to_owned(),
        }
    }
}

/// One column of a claimed row's key: its name, and the query parameter and
/// type it is compared with.
pub struct KeyColumn {
    pub column: &'static str,
    pub parameter: &'static str,
    pub kind: &'static str,
}

/// A kind of row that is claimed. Beside its key, each has `sha256`,
/// `content`, `registered_at` and `claim_id`.
pub trait CatalogueRow: ChRow {
    const TABLE: &'static str;
    /// Its key, the tenant first.
    const KEY: &'static [KeyColumn];

    /// The key's values, in the order of [`Self::KEY`].
    fn key_values(&self) -> Vec<String>;

    fn claim_id(&self) -> u128;

    /// The row that stands under this row's key.
    fn with_standing(self, standing: StandingContent, claim_id: u128) -> Self;

    /// What names the key in an insert's deduplication token. No value of a
    /// key can hold a `/`.
    fn token(&self) -> String {
        self.key_values().join("/")
    }

    /// The query parameters that name the key.
    fn key_parameters(&self) -> Vec<(&'static str, String)> {
        Self::KEY
            .iter()
            .map(|key| key.parameter)
            .zip(self.key_values())
            .collect()
    }
}

/// A standing row's `sha256`, `content` and `registered_at`.
pub type StandingContent = (String, String, i64);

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
    /// Never written by this code; were they found, neither is chosen.
    #[error("two registrations stand under one key")]
    TwoRows { table: &'static str, key: String },
    #[error("{0}")]
    Server(#[from] ChError),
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
    let first = read_standing(client, tables, &row).await?;
    if first.claims == 0 {
        return store(client, tables, row).await;
    }
    settle(client, tables, row, Some(first)).await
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
    let insert = client.insert_block_with(Row::TABLE, &rows, &settings);
    match tokio::time::timeout(WAIT, insert).await {
        // No answer, or one that leaves the row's fate open: step 3 finds out.
        Err(_) | Ok(Ok(()) | Err(ChError::InsertUncertain(_))) => {}
        // Nothing was sent.
        Ok(Err(failure)) => return Err(failure.into()),
    }
    let [row] = rows;
    settle(client, tables, row, None).await
}

/// Step 3 of a claim. `seen` is what step 1 read, when it found a row.
async fn settle<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    row: Row,
    mut seen: Option<StandingRead>,
) -> Result<Standing<Row>, ClaimError> {
    let deadline = Instant::now() + WAIT;
    loop {
        let read = match seen.take() {
            Some(read) => Ok(read),
            None => tokio::time::timeout_at(deadline, read_standing(client, tables, &row))
                .await
                .unwrap_or(Err(ClaimError::NotOnEveryServer)),
        };
        let failure = match read {
            Ok(read) if read.claims > 1 => {
                return Err(ClaimError::TwoRows {
                    table: Row::TABLE,
                    key: row.token(),
                });
            }
            Ok(read) if read.is_settled(tables.insert_quorum) => {
                let ours = read.standing_claim == row.claim_id();
                let standing = row.with_standing(read.standing, read.standing_claim);
                return Ok(if ours {
                    Standing::Ours(standing)
                } else {
                    Standing::Theirs(standing)
                });
            }
            Ok(_) => ClaimError::NotOnEveryServer,
            Err(failure) => failure,
        };
        if Instant::now() + READ_EVERY >= deadline {
            return Err(failure);
        }
        tokio::time::sleep(READ_EVERY).await;
    }
}

/// What all servers hold under one key.
#[derive(Debug, Row, Serialize, Deserialize)]
struct StandingRead {
    claims: u64,
    standing_claim: u128,
    standing: StandingContent,
    holders: u64,
    servers: u64,
}

impl StandingRead {
    /// One and the same row on every server that answers, and on as many as
    /// the write quorum asks for.
    fn is_settled(&self, insert_quorum: u64) -> bool {
        self.claims == 1 && self.holders == self.servers && self.holders >= insert_quorum
    }
}

async fn read_standing<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    row: &Row,
) -> Result<StandingRead, ClaimError> {
    read_one(
        client,
        tables,
        &standing_sql::<Row>(tables),
        &row.key_parameters(),
    )
    .await
}

/// The claim's read: who holds what under one key.
pub fn standing_sql<Row: CatalogueRow>(tables: &CatalogueTables) -> String {
    let key = Row::KEY
        .iter()
        .map(|key| format!("{} = {{{}:{}}}", key.column, key.parameter, key.kind))
        .collect::<Vec<_>>()
        .join(" AND ");
    format!(
        "SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, \
         any((sha256, content, registered_at)) AS standing,\n       \
         uniqExact(hostName()) AS holders, {servers} AS servers\n\
         FROM {table}\n\
         WHERE {key}",
        servers = tables.server_count(),
        table = tables.on_all_servers(Row::TABLE),
    )
}

/// Sends one read to all servers that answer.
pub async fn read<Answer: ChRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    sql: &str,
    parameters: &[(&str, String)],
) -> Result<Vec<Answer>, ClaimError> {
    let settings = parameters.iter().fold(
        tables
            .settings()
            .set("skip_unavailable_shards", 1)
            .replica_connect_timeout(),
        |settings, (name, value)| settings.parameter(name, value),
    );
    let mut rows = client.query_stream::<Answer>(sql, &settings).await?;
    let mut answers = Vec::new();
    while let Some(row) = rows.next().await {
        answers.push(row?);
    }
    Ok(answers)
}

/// [`read`], of a statement that answers exactly one row.
pub async fn read_one<Answer: ChRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    sql: &str,
    parameters: &[(&str, String)],
) -> Result<Answer, ClaimError> {
    read(client, tables, sql, parameters)
        .await?
        .pop()
        .ok_or_else(|| {
            ClaimError::Server(ChError::Decode("the statement answered no row".to_owned()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Step 3's condition, each part of it by itself.
    #[test]
    fn a_row_stands_when_every_server_and_the_quorum_hold_it() {
        let read = |claims, holders, servers| StandingRead {
            claims,
            standing_claim: 1,
            standing: (String::new(), String::new(), 0),
            holders,
            servers,
        };
        for (read, quorum, settled) in [
            (read(1, 3, 3), 0, true),
            (read(1, 3, 3), 3, true),
            (read(1, 2, 3), 0, false),
            (read(1, 2, 2), 3, false),
            (read(0, 0, 3), 0, false),
            (read(2, 3, 3), 0, false),
        ] {
            assert_eq!(
                read.is_settled(quorum),
                settled,
                "{read:?}, quorum {quorum}"
            );
        }
    }
}
