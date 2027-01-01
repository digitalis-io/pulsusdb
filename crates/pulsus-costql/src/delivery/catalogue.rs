//! The claimed rows of an import, and the statements over them.

use clickhouse::Row;
use clickhouse::types::Int256;
use pulsus_catalogue::claim::{
    self, CatalogueRow, CatalogueTables, ClaimError, Copies, Counted, KeyColumn, Standing,
    Statement, TENANT, confirmed,
};
use pulsus_clickhouse::ChClient;
use serde::{Deserialize, Serialize};

use super::ImportId;
use super::import::{EXPIRED, Failure, ImportState};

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

/// The step that commits an import, or says that it has expired.
const FIRST_STEP: u32 = 1;

/// A UUID as ClickHouse's `UUID` is sent: its upper and its lower half.
pub type Uuid = (u64, u64);

/// The batch of a part whose lines are not stored. No line has it.
pub const NO_BATCH: Uuid = (0, 0);

/// An import's create, as `cost_imports` holds it.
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
    /// Unix milliseconds.
    pub created_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for ImportRow {
    type Standing = (String, String, String, i64);

    const TABLE: &'static str = "cost_imports";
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

/// One step of an import, as `cost_import_steps` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct StepRow {
    pub tenant_id: String,
    pub identity: String,
    pub attempt: u32,
    pub step_number: u32,
    pub outcome: String,
    /// Unix milliseconds.
    pub happened_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for StepRow {
    type Standing = (String, i64);

    const TABLE: &'static str = "cost_import_steps";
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
    const STANDING: &'static str = "outcome, happened_at";

    fn key_values(&self) -> Vec<String> {
        let mut key = import_key(&self.tenant_id, &self.identity, self.attempt).to_vec();
        key.push(self.step_number.to_string());
        key
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (outcome, happened_at) = standing;
        StepRow {
            outcome,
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

/// One part that arrived, as `cost_import_parts` holds it.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct PartRow {
    pub tenant_id: String,
    pub identity: String,
    pub attempt: u32,
    pub part: u64,
    pub sha256: String,
    pub bytes: u64,
    pub row_count: u64,
    /// The lines' batch; [`NO_BATCH`] when the part has a fault.
    pub batch_id: Uuid,
    /// By currency: billed and effective, in units of the 12th place.
    pub totals: Vec<(String, (Int256, Int256))>,
    /// Row, column and check of the first faults.
    pub faults: Vec<(u64, String, String)>,
    pub faults_total: u64,
    /// Unix milliseconds.
    pub held_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for PartRow {
    type Standing = (String, u64, u64);

    const TABLE: &'static str = "cost_import_parts";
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

/// The digests of the lines of one insert, as `cost_import_digests` holds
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
    pub const TABLE: &'static str = "cost_import_digests";
}

/// A batch of its own: a random UUID, never [`NO_BATCH`].
pub fn new_batch_id() -> Result<Uuid, ClaimError> {
    let random = claim::new_claim_id()?;
    // The version and the variant RFC 9562 gives a random UUID.
    let upper = (random >> 64) as u64 & !(0xF << 12) | 4 << 12;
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

/// One attempt of an identity, and its first step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    pub attempt: u32,
    pub import: Import,
    /// Its outcome; empty when there is none.
    pub first_step: String,
}

/// What a create left of an import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Import {
    pub source_id: String,
    pub content_hash: String,
    pub content: String,
    pub quarantine_reason: String,
    /// Unix milliseconds.
    pub created_at: i64,
}

impl Attempt {
    /// The attempt that a claimed import row is.
    pub fn created(row: ImportRow) -> Attempt {
        Attempt {
            attempt: row.attempt,
            import: Import {
                source_id: row.source_id,
                content_hash: row.content_hash,
                content: row.content,
                quarantine_reason: row.quarantine_reason,
                created_at: row.created_at,
            },
            first_step: String::new(),
        }
    }
}

#[derive(Debug, Row, Serialize, Deserialize)]
struct AttemptRead {
    attempt: u32,
    import: (String, String, String, String, i64),
    import_claims: u64,
    import_holders: u64,
    first_step: String,
    step_claims: u64,
    step_holders: u64,
    servers: u64,
}

impl Counted for AttemptRead {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [
            Copies::new(self.import_claims, self.import_holders),
            Copies::new(self.step_claims, self.step_holders),
        ]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }
}

const IMPORT_ATTEMPTS: &str = "\
SELECT attempt, import, import_claims, import_holders, first_step, step_claims, step_holders, {servers} AS servers
FROM (SELECT attempt, any((source_id, content_hash, content, quarantine_reason, created_at)) AS import,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:cost_imports}
      WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt) AS imports
LEFT JOIN (SELECT attempt, any(outcome) AS first_step, uniqExact(claim_id) AS step_claims, uniqExact(hostName()) AS step_holders
           FROM {all_servers:cost_import_steps}
           WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND step_number = 1 GROUP BY attempt) AS steps
    USING (attempt)
ORDER BY attempt";

pub(crate) fn attempts_statement(
    tables: &CatalogueTables,
    tenant: &str,
    identity: &str,
) -> Statement {
    Statement {
        tables: "cost_imports, cost_import_steps",
        sql: tables.render(IMPORT_ATTEMPTS),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            (IDENTITY.parameter, identity.to_owned()),
        ],
    }
}

/// Every attempt of one identity, the newest last.
pub async fn import_attempts(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    identity: &str,
) -> Result<Vec<Attempt>, ClaimError> {
    let statement = attempts_statement(tables, tenant, identity);
    let attempts = confirmed::<AttemptRead>(client, tables, &statement).await?;
    let attempts = attempts.into_iter().map(|read| {
        let (source_id, content_hash, content, quarantine_reason, created_at) = read.import;
        Attempt {
            attempt: read.attempt,
            import: Import {
                source_id,
                content_hash,
                content,
                quarantine_reason,
                created_at,
            },
            first_step: read.first_step,
        }
    });
    Ok(attempts.collect())
}

/// Says of an import that has waited too long that it has expired, by
/// claiming its first step: another may have claimed it first.
pub async fn expire_if_due(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    identity: &str,
    attempt: &mut Attempt,
    now: i64,
) -> Result<(), ClaimError> {
    if !attempt.is_due_to_expire(now) {
        return Ok(());
    }
    let step = StepRow {
        tenant_id: tenant.to_owned(),
        identity: identity.to_owned(),
        attempt: attempt.attempt,
        step_number: FIRST_STEP,
        outcome: EXPIRED.to_owned(),
        happened_at: now,
        claim_id: claim::new_claim_id()?,
    };
    let (Standing::Ours(step) | Standing::Theirs(step)) =
        claim::claim(client, tables, step).await?;
    attempt.first_step = step.outcome;
    Ok(())
}

/// A part that is held, as an import shows it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct HeldPart {
    pub part: u64,
    /// Its `row_count`, `batch_id`, `faults` and `faults_total`.
    held: (u64, Uuid, Vec<(u64, String, String)>, u64),
    claims: u64,
    holders: u64,
    servers: u64,
}

impl HeldPart {
    /// A part with these faults, held by the one server there is.
    #[cfg(test)]
    pub(super) fn confirmed(
        part: u64,
        faults: Vec<(u64, String, String)>,
        faults_total: u64,
    ) -> HeldPart {
        HeldPart {
            part,
            held: (1, NO_BATCH, faults, faults_total),
            claims: 1,
            holders: 1,
            servers: 1,
        }
    }

    pub fn faults_total(&self) -> u64 {
        self.held.3
    }

    pub fn failures(self) -> Vec<Failure> {
        let (_, _, faults, _) = self.held;
        let failures = faults
            .into_iter()
            .map(|(row_ordinal, column, check)| Failure {
                row_ordinal,
                column,
                check,
            });
        failures.collect()
    }
}

impl Counted for HeldPart {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(self.claims, self.holders)].into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }
}

const PARTS_HELD: &str = "\
SELECT part, any((row_count, batch_id, faults, faults_total)) AS held,
       uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_import_parts}
WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND attempt = {attempt:UInt32}
GROUP BY part
ORDER BY part";

pub(crate) fn parts_statement(tables: &CatalogueTables, tenant: &str, id: &ImportId) -> Statement {
    Statement {
        tables: PartRow::TABLE,
        sql: tables.render(PARTS_HELD),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            (IDENTITY.parameter, id.identity.clone()),
            (ATTEMPT.parameter, id.attempt.to_string()),
        ],
    }
}

/// The parts an import holds, by number.
pub async fn parts_held(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    id: &ImportId,
) -> Result<Vec<HeldPart>, ClaimError> {
    confirmed(client, tables, &parts_statement(tables, tenant, id)).await
}

/// The newest production import of one source.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct NewestImport {
    pub source_id: String,
    quarantine_reason: String,
    import_claims: u64,
    import_holders: u64,
    first_step: String,
    step_claims: u64,
    step_holders: u64,
    servers: u64,
}

impl NewestImport {
    pub fn state(&self) -> ImportState {
        ImportState::of(&self.quarantine_reason, &self.first_step)
    }
}

impl Counted for NewestImport {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [
            Copies::new(self.import_claims, self.import_holders),
            Copies::new(self.step_claims, self.step_holders),
        ]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }
}

const NEWEST_IMPORTS: &str = "\
WITH newest AS (SELECT argMax((identity, attempt), (created_at, identity, attempt)) AS newest_key
                FROM {all_servers:cost_imports} WHERE tenant_id = {tenant:String} AND NOT validate_only GROUP BY source_id)
SELECT source_id, quarantine_reason, import_claims, import_holders, first_step, step_claims, step_holders, {servers} AS servers
FROM (SELECT source_id, identity, attempt, any(quarantine_reason) AS quarantine_reason,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:cost_imports}
      WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT newest_key.1, newest_key.2 FROM newest)
      GROUP BY source_id, identity, attempt) AS imports
LEFT JOIN (SELECT identity, attempt, any(outcome) AS first_step, uniqExact(claim_id) AS step_claims, uniqExact(hostName()) AS step_holders
           FROM {all_servers:cost_import_steps}
           WHERE tenant_id = {tenant:String} AND step_number = 1 AND (identity, attempt) GLOBAL IN (SELECT newest_key.1, newest_key.2 FROM newest)
           GROUP BY identity, attempt) AS steps
    USING (identity, attempt)
ORDER BY source_id";

pub(crate) fn newest_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    Statement {
        tables: "cost_imports, cost_import_steps",
        sql: tables.render(NEWEST_IMPORTS),
        parameters: vec![(TENANT.parameter, tenant.to_owned())],
    }
}

/// The newest production import of each of the tenant's sources.
pub async fn newest_imports(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Vec<NewestImport>, ClaimError> {
    confirmed(client, tables, &newest_statement(tables, tenant)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T10: an import's row and its first step each have to be confirmed.
    #[test]
    fn an_attempt_counts_with_its_step() {
        let read = |import: (u64, u64), step: (u64, u64), servers| AttemptRead {
            attempt: 1,
            import: Default::default(),
            import_claims: import.0,
            import_holders: import.1,
            first_step: String::new(),
            step_claims: step.0,
            step_holders: step.1,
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
}
