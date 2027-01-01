//! The check of a committed bill, beside the request that found it due.
//!
//! Nothing waits here: a request that finds no place starts nothing, and the
//! next one that shows the import tries again.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pulsus_catalogue::claim::{CatalogueTables, ClaimError};
use pulsus_clickhouse::ChClient;
use pulsus_costql::delivery::catalogue::{Attempt, HeldPart, Step, part_digests, take_step};
use pulsus_costql::delivery::import::{CHECK_STEP, ImportState};
use pulsus_costql::delivery::verdict::{HashOfParts, Verdict};
use pulsus_costql::delivery::{Delivery, ImportId, are_all_parts};
use tokio::time::Instant;

use super::receive::now;

/// How many checks one PulsusDB runs at a time, and how many of them for one
/// tenant: one alone always leaves a place to another.
const CHECKS: usize = 4;
const TENANT_CHECKS: usize = 3;

/// How long the digests of a part are waited for, and how long a read that
/// did not find them all rests before the next.
const WAIT: Duration = Duration::from_secs(10);
const READ_EVERY: Duration = Duration::from_millis(50);

/// The checks that one PulsusDB is running.
#[derive(Debug, Default)]
pub struct Checks {
    /// Of each, its tenant and its import's ID.
    running: Mutex<HashSet<(String, String)>>,
}

/// An import, as the request that shows it has read it.
pub struct Committed {
    pub tenant: String,
    pub id: ImportId,
    pub attempt: Attempt,
    pub delivery: Delivery,
    /// Those it holds, by number.
    pub parts: Vec<HeldPart>,
}

impl Checks {
    /// Starts the check of `import` if it is due, and does not wait for it.
    pub fn carry_on(
        self: &Arc<Self>,
        client: ChClient,
        tables: CatalogueTables,
        import: Committed,
    ) {
        let parts = import.parts.iter().map(|held| held.part);
        let is_due = import.attempt.state() == ImportState::Committed
            && are_all_parts(parts, import.delivery.part_count);
        if !is_due {
            return;
        }
        let Some(place) = self.take(&import.tenant, &import.id) else {
            return;
        };
        let tables = CatalogueTables {
            log_comment: Some(format!("check of {}", import.id)),
            ..tables
        };
        tokio::spawn(async move {
            let _place = place;
            import.check(&client, &tables).await;
        });
    }

    /// A place for the check of `id`, unless it is being checked already or
    /// no place is free.
    fn take(self: &Arc<Self>, tenant: &str, id: &ImportId) -> Option<Place> {
        let mut running = self.running();
        let of_tenant = running.iter().filter(|(other, _)| other == tenant).count();
        let import = (tenant.to_owned(), id.to_string());
        let is_free = running.len() < CHECKS && of_tenant < TENANT_CHECKS;
        (is_free && running.insert(import.clone())).then(|| Place {
            checks: Arc::clone(self),
            import,
        })
    }

    fn running(&self) -> MutexGuard<'_, HashSet<(String, String)>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One check that is running. Its place is given back when this is dropped.
struct Place {
    checks: Arc<Checks>,
    import: (String, String),
}

impl Drop for Place {
    fn drop(&mut self) {
        self.checks.running().remove(&self.import);
    }
}

impl Committed {
    /// Checks the delivery and records what was found. What keeps it from
    /// doing so is logged; the import then stays committed.
    async fn check(mut self, client: &ChClient, tables: &CatalogueTables) {
        let began = Instant::now();
        let outcome = match self.find_verdict(client, tables).await {
            Ok(Some(verdict)) => self.record(client, tables, verdict).await,
            Ok(None) => Err("the server asked does not hold all digests yet".to_owned()),
            Err(failure) => Err(failure.to_string()),
        };
        let took_ms = began.elapsed().as_millis() as u64;
        let lines: u64 = self.parts.iter().map(HeldPart::row_count).sum();
        let (import, parts) = (&self.id, self.parts.len());
        match outcome {
            Ok(step) => tracing::info!(
                %import,
                parts,
                lines,
                took_ms,
                outcome = %step.outcome,
                faults = step.faults.len()
                    + self.parts.iter().map(HeldPart::faults_total).sum::<u64>() as usize,
                "a bill has been checked"
            ),
            Err(reason) => tracing::warn!(
                %import,
                parts,
                lines,
                took_ms,
                %reason,
                "the check of a bill ended without a verdict"
            ),
        }
    }

    /// `None`: the digests were not all there in time.
    async fn find_verdict(
        &self,
        client: &ChClient,
        tables: &CatalogueTables,
    ) -> Result<Option<Verdict>, ClaimError> {
        if let Some(verdict) = Verdict::of(&self.delivery, &self.parts, None) {
            return Ok(Some(verdict));
        }
        let hash = self.hash(client, tables).await?;
        Ok(hash.and_then(|hash| Verdict::of(&self.delivery, &self.parts, Some(&hash))))
    }

    /// The SHA-256 of all digests, read from one server part by part.
    async fn hash(
        &self,
        client: &ChClient,
        tables: &CatalogueTables,
    ) -> Result<Option<String>, ClaimError> {
        let mut hash = HashOfParts::new(&self.delivery, &self.parts);
        while let Some(wanted) = hash.wanted() {
            let deadline = Instant::now() + WAIT;
            loop {
                let mut reading = hash.read(&wanted);
                part_digests(
                    client,
                    tables,
                    &self.tenant,
                    wanted.batch_id,
                    |first_row, digests| reading.take(first_row, digests),
                )
                .await?;
                if hash.keep(&wanted, reading) {
                    break;
                }
                if Instant::now() + READ_EVERY >= deadline {
                    return Ok(None);
                }
                tokio::time::sleep(READ_EVERY).await;
            }
        }
        Ok(Some(hash.finish()))
    }

    /// The step that stands: this check's, or that of another server.
    async fn record(
        &mut self,
        client: &ChClient,
        tables: &CatalogueTables,
        verdict: Verdict,
    ) -> Result<Step, String> {
        let (outcome, faults) = verdict.into_step();
        let step = Step {
            number: CHECK_STEP,
            outcome: outcome.to_owned(),
            faults,
        };
        let (tenant, identity) = (&self.tenant, &self.id.identity);
        let (attempt, now) = (&mut self.attempt, now().as_millis() as i64);
        take_step(client, tables, tenant, identity, attempt, step, now)
            .await
            .map_err(|failure| failure.to_string())
    }
}
