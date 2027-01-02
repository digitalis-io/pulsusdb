//! The claimed rows of an import, the statements over them, and when what
//! they answered is complete.

use std::time::{SystemTime, UNIX_EPOCH};

use clickhouse::Row;
use futures::StreamExt;
use pulsus_catalogue::claim::{
    self, CatalogueRow, CatalogueTables, ClaimError, Copies, Counted, KeyColumn, Standing,
    Statement, TENANT, confirmed_when, standing_when,
};
use pulsus_clickhouse::ChClient;
use serde::{Deserialize, Serialize};

use crate::create::{Delivery, ImportId, are_all_parts};
use crate::errors::DeliveryError;
use crate::import::{COMMIT_STEP, COMMITTED, EXPIRED, ImportState, Place};
use crate::kind::DataKind;
use crate::publications::SourcePublication;
use crate::publish::OfScope;

const IDENTITY: KeyColumn = KeyColumn {
    column: "identity",
    parameter: "identity",
    kind: "String",
};

const ATTEMPT: KeyColumn = KeyColumn {
    column: "attempt",
    parameter: "attempt",
    kind: "UInt32",
};

/// A UUID as ClickHouse's `UUID` is sent: its upper and its lower half.
pub type Uuid = (u64, u64);

/// The batch of a part whose lines are not stored. No line has it.
pub const NO_BATCH: Uuid = (0, 0);

/// A batch as ClickHouse writes its UUID.
pub fn uuid_text((upper, lower): Uuid) -> String {
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        upper >> 32,
        upper >> 16 & 0xFFFF,
        upper & 0xFFFF,
        lower >> 48,
        lower & 0xFFFF_FFFF_FFFF
    )
}

/// A fault as a part's row and a step's hold it: row, column and check.
pub type StoredFault = (u64, String, String);

/// An import's create, as `imports` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct ImportRow {
    pub tenant_id: String,
    pub identity: String,
    pub attempt: u32,
    pub source_id: String,
    pub content_hash: String,
    /// The create's body as it was sent.
    pub content: String,
    /// Empty unless the import was quarantined at its create.
    pub quarantine_reason: String,
    pub validate_only: bool,
    /// The texts that the kind keeps of the source.
    pub registered: Vec<String>,
    /// Unix milliseconds.
    pub created_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for ImportRow {
    type Standing = (String, String, String, i64);

    const TABLE: &'static str = "imports";
    const KEY: &'static [KeyColumn] = &[TENANT, IDENTITY, ATTEMPT];
    const STANDING: &'static str = "content_hash, content, quarantine_reason, created_at";

    fn key_values(&self) -> Vec<String> {
        import_key(&self.tenant_id, &self.identity, self.attempt).into()
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (content_hash, content, quarantine_reason, created_at) = standing;
        ImportRow {
            content_hash,
            content,
            quarantine_reason,
            created_at,
            claim_id,
            ..self
        }
    }

    fn token(&self) -> String {
        import_token(&self.tenant_id, &self.identity, self.attempt)
    }
}

/// One step of an import, as `import_steps` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct StepRow {
    pub tenant_id: String,
    pub identity: String,
    pub attempt: u32,
    pub step_number: u32,
    pub outcome: String,
    /// The faults of the delivery as a whole.
    pub failures: Vec<StoredFault>,
    /// Unix milliseconds.
    pub happened_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for StepRow {
    type Standing = (String, Vec<StoredFault>, i64);

    const TABLE: &'static str = "import_steps";
    const KEY: &'static [KeyColumn] = &[
        TENANT,
        IDENTITY,
        ATTEMPT,
        KeyColumn {
            column: "step_number",
            parameter: "step_number",
            kind: "UInt32",
        },
    ];
    const STANDING: &'static str = "outcome, failures, happened_at";

    fn key_values(&self) -> Vec<String> {
        let mut key = import_key(&self.tenant_id, &self.identity, self.attempt).to_vec();
        key.push(self.step_number.to_string());
        key
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (outcome, failures, happened_at) = standing;
        StepRow {
            outcome,
            failures,
            happened_at,
            claim_id,
            ..self
        }
    }

    fn token(&self) -> String {
        let import = import_token(&self.tenant_id, &self.identity, self.attempt);
        format!("{import}/step/{}", self.step_number)
    }
}

/// One part that arrived, as `import_parts` holds it.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct PartRow<Kind: DataKind> {
    pub tenant_id: String,
    pub identity: String,
    pub attempt: u32,
    pub part: u64,
    pub sha256: String,
    pub bytes: u64,
    pub row_count: u64,
    /// The lines' batch; [`NO_BATCH`] when the part has a fault.
    pub batch_id: Uuid,
    /// What the kind keeps of its lines.
    pub summary: Kind::Summary,
    /// The first ones.
    pub faults: Vec<StoredFault>,
    pub faults_total: u64,
    /// Unix milliseconds.
    pub held_at: i64,
    pub claim_id: u128,
}

impl<Kind: DataKind> CatalogueRow for PartRow<Kind> {
    type Standing = (String, u64, u64);

    const TABLE: &'static str = "import_parts";
    const KEY: &'static [KeyColumn] = &[
        TENANT,
        IDENTITY,
        ATTEMPT,
        KeyColumn {
            column: "part",
            parameter: "part",
            kind: "UInt64",
        },
    ];
    const STANDING: &'static str = "sha256, row_count, faults_total";

    fn key_values(&self) -> Vec<String> {
        let id = ImportId {
            identity: self.identity.clone(),
            attempt: self.attempt,
        };
        part_key(&self.tenant_id, &id, self.part)
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (sha256, row_count, faults_total) = standing;
        PartRow {
            sha256,
            row_count,
            faults_total,
            claim_id,
            ..self
        }
    }

    fn token(&self) -> String {
        let import = import_token(&self.tenant_id, &self.identity, self.attempt);
        format!("{import}/part/{}", self.part)
    }
}

/// The digests of the lines of one insert, as `import_digests` holds
/// them. It is not claimed: a batch is one try's own.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct DigestRow {
    pub tenant_id: String,
    pub batch_id: Uuid,
    /// The ordinal of the first line.
    pub first_row: u64,
    /// 32 bytes a line.
    #[serde(with = "serde_bytes")]
    pub digests: Vec<u8>,
    /// Unix seconds.
    pub arrived_at: u32,
}

impl DigestRow {
    pub const TABLE: &'static str = "import_digests";
}

/// A batch of its own, whose ID says that its try begins now. It is never
/// [`NO_BATCH`].
pub fn new_batch_id() -> Result<Uuid, ClaimError> {
    let since_1970 = SystemTime::now().duration_since(UNIX_EPOCH);
    batch_id_at(since_1970.unwrap_or_default().as_millis() as u64)
}

/// RFC 9562's UUID of version 7: 48 bits of `began_at`, in Unix milliseconds,
/// and 74 random ones.
fn batch_id_at(began_at: u64) -> Result<Uuid, ClaimError> {
    let random = claim::new_claim_id()?;
    let upper = began_at << 16 | 7 << 12 | (random >> 64) as u64 & 0xFFF;
    let lower = random as u64 & !(0b11 << 62) | 0b10 << 62;
    Ok((upper, lower))
}

/// The key of a part's row.
pub fn part_key(tenant: &str, id: &ImportId, part: u64) -> Vec<String> {
    let mut key = import_key(tenant, &id.identity, id.attempt).to_vec();
    key.push(part.to_string());
    key
}

fn import_key(tenant: &str, identity: &str, attempt: u32) -> [String; 3] {
    [tenant.to_owned(), identity.to_owned(), attempt.to_string()]
}

fn import_token(tenant: &str, identity: &str, attempt: u32) -> String {
    format!("{tenant}/{identity}-{attempt}")
}

/// One attempt of an identity, and its steps by number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt<Kind: DataKind> {
    pub identity: String,
    pub attempt: u32,
    pub import: Import,
    pub steps: Vec<Step>,
    /// What its scope has, once that is read.
    pub publications: Option<OfScope<Kind::Publication>>,
}

/// One step that was taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub number: u32,
    pub outcome: String,
    pub faults: Vec<StoredFault>,
    /// Unix milliseconds.
    pub taken_at: i64,
}

/// What a create left of an import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Import {
    pub source_id: String,
    pub content_hash: String,
    pub content: String,
    pub quarantine_reason: String,
    /// The texts that the kind keeps of the source.
    pub registered: Vec<String>,
    /// Unix milliseconds.
    pub created_at: i64,
}

impl<Kind: DataKind> Attempt<Kind> {
    /// What its create said.
    pub fn delivery(&self) -> Result<Delivery<Kind>, DeliveryError> {
        Delivery::stored(&self.import.content)
    }

    /// The attempt that a claimed import row is.
    pub fn created(row: ImportRow) -> Self {
        Attempt {
            identity: row.identity,
            attempt: row.attempt,
            import: Import {
                source_id: row.source_id,
                content_hash: row.content_hash,
                content: row.content,
                quarantine_reason: row.quarantine_reason,
                registered: row.registered,
                created_at: row.created_at,
            },
            steps: Vec::new(),
            publications: None,
        }
    }
}

/// The parts that a request has read of an import, for [`complete`].
enum Parts<'a> {
    /// None, and it says nothing of them.
    NotRead,
    /// The numbers of all that are held, in order, of `part_count`.
    All { held: &'a [u64], part_count: u64 },
    /// The one that was sent.
    Sent { is_held: bool },
}

/// Whether nothing is missing between the rows of one import that were read.
/// A server that is alone in answering may not have copied all of them yet,
/// and a row that is not there has no count of holders that would show it.
/// Steps are taken in their order, and a committed import has all its parts.
fn complete(mut steps: impl Iterator<Item = (u32, bool)> + Clone, parts: Parts<'_>) -> bool {
    let in_order = steps
        .clone()
        .zip(1..)
        .all(|((step, _), number)| step == number);
    let is_committed = steps.any(|step| step == (COMMIT_STEP, true));
    let has_parts = match parts {
        Parts::NotRead => true,
        Parts::All { held, part_count } => are_all_parts(held.iter().copied(), part_count),
        Parts::Sent { is_held } => is_held,
    };
    in_order && (!is_committed || has_parts)
}

/// Each step's number, and whether it committed the import.
fn commits<'a>(
    steps: impl Iterator<Item = (u32, &'a str)> + Clone,
) -> impl Iterator<Item = (u32, bool)> + Clone {
    steps.map(|(number, outcome)| (number, outcome == COMMITTED))
}

impl<Kind: DataKind> Attempt<Kind> {
    fn is_complete_with(&self, parts: Parts<'_>) -> bool {
        let steps = self.steps.iter();
        complete(
            commits(steps.map(|step| (step.number, step.outcome.as_str()))),
            parts,
        )
    }
}

/// What a create left, as [`IMPORT_ATTEMPTS`] answers it.
type ImportRead = (String, String, String, String, Vec<String>, i64);

/// A step's number, outcome, faults and time, as it answers them.
type StepRead = (u32, String, Vec<StoredFault>, i64);

#[derive(Debug, Row, Serialize, Deserialize)]
struct AttemptRead {
    attempt: u32,
    import: ImportRead,
    import_claims: u64,
    import_holders: u64,
    steps: Vec<StepRead>,
    steps_claims: u64,
    steps_holders: u64,
    servers: u64,
}

impl AttemptRead {
    fn attempt_of<Kind: DataKind>(self, identity: &str) -> Attempt<Kind> {
        let (source_id, content_hash, content, quarantine_reason, registered, created_at) =
            self.import;
        let steps = self.steps.into_iter();
        Attempt {
            identity: identity.to_owned(),
            attempt: self.attempt,
            import: Import {
                source_id,
                content_hash,
                content,
                quarantine_reason,
                registered,
                created_at,
            },
            steps: steps
                .map(|(number, outcome, faults, taken_at)| Step {
                    number,
                    outcome,
                    faults,
                    taken_at,
                })
                .collect(),
            publications: None,
        }
    }
}

impl Counted for AttemptRead {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [
            Copies::new(self.import_claims, self.import_holders),
            Copies::new(self.steps_claims, self.steps_holders),
        ]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        let highest = |read: &Self| read.steps.last().map(|(number, ..)| *number);
        self.attempt == earlier.attempt && highest(self) >= highest(earlier)
    }
}

const IMPORT_ATTEMPTS: &str = "\
SELECT attempt, import, import_claims, import_holders, steps, steps_claims, steps_holders, {servers} AS servers
FROM (SELECT attempt, any((source_id, content_hash, content, quarantine_reason, registered, created_at)) AS import,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:{language}_imports}
      WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt) AS imports
LEFT JOIN (SELECT attempt, arraySort(groupArray((step_number, outcome, faults, recorded_at))) AS steps, max(claims) AS steps_claims, min(holders) AS steps_holders
           FROM (SELECT attempt, step_number, any(outcome) AS outcome, any(failures) AS faults, any(happened_at) AS recorded_at,
                        uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:{language}_import_steps}
                 WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt, step_number)
           GROUP BY attempt) AS step_rows
    USING (attempt)
ORDER BY attempt";

pub fn attempts_statement(tables: &CatalogueTables, tenant: &str, identity: &str) -> Statement {
    Statement {
        tables: tables.render("{language}_imports, {language}_import_steps"),
        sql: tables.render(IMPORT_ATTEMPTS),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            (IDENTITY.parameter, identity.to_owned()),
        ],
    }
}

/// Every attempt of one identity, the newest last.
pub async fn import_attempts<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    identity: &str,
) -> Result<Vec<Attempt<Kind>>, ClaimError> {
    let statement = attempts_statement(tables, tenant, identity);
    let are_complete = |attempts: &[AttemptRead]| {
        attempts.iter().all(|read| {
            let steps = read.steps.iter();
            let steps = steps.map(|(number, outcome, ..)| (*number, outcome.as_str()));
            complete(commits(steps), Parts::NotRead)
        })
    };
    let attempts = confirmed_when(client, tables, &statement, are_complete).await?;
    let attempts = attempts.into_iter();
    Ok(attempts.map(|read| read.attempt_of(identity)).collect())
}

/// Claims the next step of an import. The one that stands, this one or
/// another's, is answered, and is the attempt's from then on.
pub async fn take_step<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    identity: &str,
    attempt: &mut Attempt<Kind>,
    (number, outcome, faults): (u32, &str, Vec<StoredFault>),
    now: i64,
) -> Result<Step, ClaimError> {
    let row = StepRow {
        tenant_id: tenant.to_owned(),
        identity: identity.to_owned(),
        attempt: attempt.attempt,
        step_number: number,
        outcome: outcome.to_owned(),
        failures: faults,
        happened_at: now,
        claim_id: claim::new_claim_id()?,
    };
    let (Standing::Ours(row) | Standing::Theirs(row)) = claim::claim(client, tables, row).await?;
    let step = Step {
        number: row.step_number,
        outcome: row.outcome,
        faults: row.failures,
        taken_at: row.happened_at,
    };
    attempt.steps.push(step.clone());
    Ok(step)
}

/// Says of an import that has waited too long that it has expired, by
/// claiming its first step: another may have claimed it first.
pub async fn expire_if_due<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    identity: &str,
    attempt: &mut Attempt<Kind>,
    now: i64,
) -> Result<(), ClaimError> {
    if !attempt.is_due_to_expire(now) {
        return Ok(());
    }
    let step = (COMMIT_STEP, EXPIRED, Vec::new());
    take_step(client, tables, tenant, identity, attempt, step, now).await?;
    Ok(())
}

/// A part that is held.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct HeldPart<Kind: DataKind> {
    pub part: u64,
    /// Its `row_count`, `batch_id`, `summary`, `faults` and `faults_total`.
    held: (u64, Uuid, Kind::Summary, Vec<StoredFault>, u64),
    claims: u64,
    holders: u64,
    servers: u64,
}

impl<Kind: DataKind> HeldPart<Kind> {
    /// A part that the one server there is holds, for tests.
    #[doc(hidden)]
    pub fn confirmed(
        part: u64,
        summary: Kind::Summary,
        faults: Vec<StoredFault>,
        faults_total: u64,
    ) -> Self {
        HeldPart {
            part,
            held: (1, NO_BATCH, summary, faults, faults_total),
            claims: 1,
            holders: 1,
            servers: 1,
        }
    }

    /// The same of `row_count` lines under `batch_id`, for tests.
    #[doc(hidden)]
    #[must_use]
    pub fn with_lines(mut self, row_count: u64, batch_id: Uuid) -> Self {
        (self.held.0, self.held.1) = (row_count, batch_id);
        self
    }

    pub fn row_count(&self) -> u64 {
        self.held.0
    }

    pub fn batch_id(&self) -> Uuid {
        self.held.1
    }

    /// That of nothing when it has a fault.
    pub fn summary(&self) -> &Kind::Summary {
        &self.held.2
    }

    /// The first ones.
    pub fn faults(&self) -> &[StoredFault] {
        &self.held.3
    }

    pub fn faults_total(&self) -> u64 {
        self.held.4
    }

    pub fn is_faulty(&self) -> bool {
        self.faults_total() > 0
    }
}

/// What each part's row keeps of its lines.
pub fn summaries<Kind: DataKind>(parts: &[HeldPart<Kind>]) -> Vec<&Kind::Summary> {
    parts.iter().map(HeldPart::summary).collect()
}

impl<Kind: DataKind> Counted for HeldPart<Kind> {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(self.claims, self.holders)].into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        self.part == earlier.part
    }
}

const PARTS_HELD: &str = "\
SELECT part, any((row_count, batch_id, summary, faults, faults_total)) AS held,
       uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:{language}_import_parts}
WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND attempt = {attempt:UInt32}
GROUP BY part
ORDER BY part";

pub fn parts_statement(tables: &CatalogueTables, tenant: &str, id: &ImportId) -> Statement {
    Statement {
        tables: tables.render("{language}_import_parts"),
        sql: tables.render(PARTS_HELD),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            (IDENTITY.parameter, id.identity.clone()),
            (ATTEMPT.parameter, id.attempt.to_string()),
        ],
    }
}

/// The parts that `attempt` holds, by number, of `part_count`.
pub async fn parts_held<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    id: &ImportId,
    attempt: &Attempt<Kind>,
    part_count: u64,
) -> Result<Vec<HeldPart<Kind>>, ClaimError> {
    let statement = parts_statement(tables, tenant, id);
    confirmed_when(client, tables, &statement, |held: &[HeldPart<Kind>]| {
        let held: Vec<u64> = held.iter().map(|held| held.part).collect();
        attempt.is_complete_with(Parts::All {
            held: &held,
            part_count,
        })
    })
    .await
}

/// The SHA-256 of the part `part` that `attempt` holds.
pub async fn part_standing<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    id: &ImportId,
    attempt: &Attempt<Kind>,
    part: u64,
) -> Result<Option<String>, ClaimError> {
    let key = part_key(tenant, id, part);
    let stands = standing_when::<PartRow<Kind>>(client, tables, &key, |is_held| {
        attempt.is_complete_with(Parts::Sent { is_held })
    })
    .await?;
    Ok(stands.map(|stands| stands.standing.0))
}

const PART_DIGESTS: &str = "\
SELECT first_row, digests
FROM {table:{language}_import_digests}
WHERE tenant_id = {tenant:String} AND batch_id = {batch:UUID}
ORDER BY first_row
SETTINGS max_threads = 1, max_block_size = 1";

pub fn digests_statement(tables: &CatalogueTables, tenant: &str, batch: Uuid) -> Statement {
    Statement {
        tables: tables.table(DigestRow::TABLE),
        sql: tables.render(PART_DIGESTS),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("batch", uuid_text(batch)),
        ],
    }
}

/// The digests of the lines of one insert, as they are read back.
#[derive(Debug, Row, Serialize, Deserialize)]
struct DigestsRead {
    first_row: u64,
    #[serde(with = "serde_bytes")]
    digests: Vec<u8>,
}

/// Hands each row of digests of one part that the server asked holds to
/// `take`, in the order of its lines.
pub async fn part_digests(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    batch: Uuid,
    mut take: impl FnMut(u64, &[u8]),
) -> Result<(), ClaimError> {
    let statement = digests_statement(tables, tenant, batch);
    let settings = statement.settings(tables);
    let mut rows = client
        .query_stream::<DigestsRead>(&statement.sql, &settings)
        .await?;
    while let Some(row) = rows.next().await {
        let row = row?;
        take(row.first_row, &row.digests);
    }
    Ok(())
}

/// Which import is a source's newest, for a `WITH`: `place` is that of
/// [`NewestImport`]. A validation is none.
pub(crate) const NEWEST: &str = "\
newest AS (SELECT source_id, max((created_at, identity, attempt)) AS place
                FROM {all_servers:{language}_imports} WHERE tenant_id = {tenant:String} AND NOT validate_only GROUP BY source_id)";

/// The newest production import of one source.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct NewestImport {
    pub source_id: String,
    /// When it was created, in Unix milliseconds, its identity and its
    /// attempt: of two imports the newer has the greater.
    place: (i64, String, u32),
    quarantine_reason: String,
    import_claims: u64,
    import_holders: u64,
    steps: Vec<(u32, String)>,
    steps_claims: u64,
    steps_holders: u64,
    servers: u64,
}

impl NewestImport {
    pub fn import_id(&self) -> ImportId {
        let (_, identity, attempt) = &self.place;
        ImportId {
            identity: identity.clone(),
            attempt: *attempt,
        }
    }

    /// Its state. `published` is what its source has published; an import
    /// named there is shown as published, also when a later one of its scope
    /// has replaced it.
    pub fn state<Kind: DataKind>(&self, published: Option<&SourcePublication>) -> ImportState {
        let (_, identity, attempt) = &self.place;
        let is_own = |published: &&SourcePublication| {
            let (of_import, its_attempt) = &published.published_import;
            (of_import, its_attempt) == (identity, attempt)
        };
        let steps: Vec<(u32, &str)> = self.steps().collect();
        let place = published.filter(is_own).map(|_| Place::Newest);
        ImportState::of::<Kind>(&self.quarantine_reason, &steps, place)
    }

    fn steps(&self) -> impl Iterator<Item = (u32, &str)> + Clone {
        let steps = self.steps.iter();
        steps.map(|(number, outcome)| (*number, outcome.as_str()))
    }
}

impl Counted for NewestImport {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [
            Copies::new(self.import_claims, self.import_holders),
            Copies::new(self.steps_claims, self.steps_holders),
        ]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        let highest = |read: &Self| read.steps.last().map(|(number, _)| *number);
        self.source_id == earlier.source_id
            && (&self.place, highest(self)) >= (&earlier.place, highest(earlier))
    }
}

const NEWEST_IMPORTS: &str = "\
WITH {newest}
SELECT source_id, place, quarantine_reason, import_claims, import_holders, steps, steps_claims, steps_holders, {servers} AS servers
FROM (SELECT source_id, identity, attempt, (any(created_at), identity, attempt) AS place, any(quarantine_reason) AS quarantine_reason,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:{language}_imports}
      WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest)
      GROUP BY source_id, identity, attempt) AS imports
LEFT JOIN (SELECT identity, attempt, arraySort(groupArray((step_number, outcome))) AS steps, max(claims) AS steps_claims, min(holders) AS steps_holders
           FROM (SELECT identity, attempt, step_number, any(outcome) AS outcome, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:{language}_import_steps}
                 WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest)
                 GROUP BY identity, attempt, step_number)
           GROUP BY identity, attempt) AS step_rows
    USING (identity, attempt)
ORDER BY source_id";

pub fn newest_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    Statement {
        tables: tables.render("{language}_imports, {language}_import_steps"),
        sql: tables.render(&NEWEST_IMPORTS.replace("{newest}", NEWEST)),
        parameters: vec![(TENANT.parameter, tenant.to_owned())],
    }
}

/// The newest production import of each of the tenant's sources.
pub async fn newest_imports(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Vec<NewestImport>, ClaimError> {
    let are_complete = |imports: &[NewestImport]| {
        let mut imports = imports.iter();
        imports.all(|import| complete(commits(import.steps()), Parts::NotRead))
    };
    let statement = newest_statement(tables, tenant);
    confirmed_when(client, tables, &statement, are_complete).await
}

#[cfg(test)]
mod tests {
    use pulsus_catalogue::claim::Readings;

    use super::*;
    use crate::kind::tests::Note;

    /// What a read of one attempt answers, from the steps that each server
    /// which answers holds.
    fn attempts_of(servers: &[&[u32]]) -> Vec<AttemptRead> {
        let mut steps: Vec<u32> = servers.concat();
        steps.sort_unstable();
        steps.dedup();
        let holders = |step: &u32| servers.iter().filter(|held| held.contains(step)).count();
        let count = servers.len() as u64;
        vec![AttemptRead {
            attempt: 1,
            import: Default::default(),
            import_claims: 1,
            import_holders: count,
            steps_claims: u64::from(!steps.is_empty()),
            steps_holders: steps.iter().map(holders).min().unwrap_or(0) as u64,
            steps: steps
                .into_iter()
                .map(|number| (number, String::new(), Vec::new(), 0))
                .collect(),
            servers: count,
        }]
    }

    /// One server of three holds the verdict and goes away. The two others
    /// agree on the commit, and may not say that there is no verdict.
    #[test]
    fn a_step_that_was_seen_is_not_forgotten() {
        let mut readings = Readings::new(2);
        for (servers, highest) in [
            (&[&[1][..], &[1], &[1, 2]][..], None),
            (&[&[1], &[1]], None),
            (&[&[1, 2], &[1]], None),
            (&[&[1, 2], &[1, 2]], Some(2)),
        ] {
            let told = readings.take(attempts_of(servers), |_| true);
            let told = told.map(|attempts| attempts[0].steps.len());
            assert_eq!(told, highest, "{servers:?}");
        }
    }

    #[test]
    fn a_part_that_was_seen_is_not_forgotten() {
        let held = |part, holders, servers| HeldPart {
            holders,
            servers,
            ..HeldPart::<Note>::confirmed(part, String::new(), Vec::new(), 0)
        };
        let mut readings = Readings::new(2);
        for (parts, is_told) in [
            (vec![held(1, 3, 3), held(2, 1, 3)], false),
            (vec![held(1, 2, 2)], false),
            (vec![held(1, 2, 2), held(2, 2, 2), held(3, 2, 2)], true),
        ] {
            let case = format!("{parts:?}");
            assert_eq!(readings.take(parts, |_| true).is_some(), is_told, "{case}");
        }
    }

    /// A source's newest import, where only a newer one may take its place.
    #[test]
    fn an_import_that_was_seen_is_not_forgotten() {
        let newest = |created_at, steps: &[u32], holders, servers| NewestImport {
            source_id: "gcp-main".to_owned(),
            place: (created_at, String::new(), 1),
            quarantine_reason: String::new(),
            import_claims: 1,
            import_holders: holders,
            steps: steps.iter().map(|step| (*step, String::new())).collect(),
            steps_claims: 1,
            steps_holders: holders,
            servers,
        };
        for (later, is_told) in [
            (newest(5, &[1, 2], 2, 2), true),
            (newest(5, &[1], 2, 2), false),
            (newest(4, &[1, 2], 2, 2), false),
            (newest(6, &[], 2, 2), true),
        ] {
            let mut readings = Readings::new(2);
            let first = readings.take(vec![newest(5, &[1, 2], 1, 3)], |_| true);
            assert_eq!(first, None);
            let case = format!("{later:?}");
            let told = readings.take(vec![later], |_| true);
            assert_eq!(told.is_some(), is_told, "{case}");
        }
    }

    /// T10: an import's row and its steps each have to be confirmed.
    #[test]
    fn an_attempt_counts_with_its_step() {
        let read = |import: (u64, u64), step: (u64, u64), servers| AttemptRead {
            attempt: 1,
            import: Default::default(),
            import_claims: import.0,
            import_holders: import.1,
            steps: Vec::new(),
            steps_claims: step.0,
            steps_holders: step.1,
            servers,
        };
        for (read, quorum, counts) in [
            (read((1, 3), (0, 0), 3), 0, true),
            (read((1, 3), (1, 3), 3), 3, true),
            (read((1, 3), (1, 2), 3), 0, false),
            (read((1, 2), (0, 0), 3), 0, false),
            (read((1, 3), (1, 3), 3), 4, false),
            (read((2, 3), (0, 0), 3), 0, false),
            (read((1, 3), (2, 3), 3), 0, false),
        ] {
            assert_eq!(read.is_confirmed(quorum), counts, "{read:?}, {quorum}");
        }
    }

    /// T1 of the third part: nothing may be missing between the rows.
    #[test]
    fn rows_that_are_complete() {
        let committed = (1, "committed");
        for (steps, held, expected) in [
            (&[][..], &[1, 3][..], true),
            (&[(2, "validated")], &[1, 2, 3], false),
            (&[committed, (2, "validated")], &[1, 3], false),
            (&[committed, (2, "failed")], &[1, 3], false),
            (&[committed], &[], false),
            (&[committed], &[1, 2, 3], true),
            (&[committed, (2, "validated")], &[1, 2, 3], true),
            (&[(1, "expired")], &[1], true),
        ] {
            let all = Parts::All {
                held,
                part_count: 3,
            };
            let found = complete(commits(steps.iter().copied()), all);
            assert_eq!(found, expected, "{steps:?}, {held:?}");
        }
        for (steps, is_held, expected) in [
            (&[committed][..], true, true),
            (&[committed], false, false),
            (&[committed, (2, "validated")], false, false),
            (&[], false, true),
            (&[(2, "validated")], true, false),
        ] {
            let found = complete(commits(steps.iter().copied()), Parts::Sent { is_held });
            assert_eq!(found, expected, "{steps:?}, held: {is_held}");
        }
        let steps = [committed, (2, "failed")];
        assert!(complete(commits(steps.into_iter()), Parts::NotRead));
        assert!(!complete(
            commits(steps[1..].iter().copied()),
            Parts::NotRead
        ));
    }

    /// T2 of the fifth part: RFC 9562's version 7.
    #[test]
    fn a_batch_says_when_it_began() {
        // 2026-12-15 12:00:00.123 UTC.
        const BEGAN_AT: u64 = 1_797_336_000_123;
        let made = || batch_id_at(BEGAN_AT).expect("random bits");
        let (one, other) = (made(), made());
        for (upper, lower) in [one, other] {
            assert_eq!(upper >> 12 & 0xF, 7, "the version");
            assert_eq!(lower >> 62, 0b10, "the variant");
            assert_eq!(upper >> 16, BEGAN_AT);
        }
        assert_ne!(one, other);
    }
}
