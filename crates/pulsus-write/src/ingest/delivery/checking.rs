//! The check of a committed delivery, beside the request that found it due.
//! One that passes goes on to its publication ([`super::publishing`]), in the
//! same place.
//!
//! Nothing waits here: a request that finds no place starts nothing, and the
//! next one that shows the import tries again.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pulsus_catalogue::claim::{CatalogueTables, ClaimError};
use pulsus_clickhouse::ChClient;
use pulsus_delivery::catalogue::{Attempt, HeldPart, Step, part_digests, take_step};
use pulsus_delivery::create::{Delivery, ImportId, are_all_parts};
use pulsus_delivery::import::{CHECK_STEP, ImportState};
use pulsus_delivery::kind::DataKind;
use pulsus_delivery::log::{Event, Work};
use pulsus_delivery::verdict::{HashOfParts, Verdict};
use tokio::time::Instant;

use super::publishing::{Turns, publish};
use super::receive::now;

/// How many deliveries one PulsusDB checks or publishes at a time, and how
/// many of them for one tenant, whatever their kinds: one tenant alone always
/// leaves a place to another.
const CHECKS: usize = 4;
const TENANT_CHECKS: usize = 3;

/// How long the digests of a part are waited for, a read that stalls among
/// them, and how long one that did not find them all rests before the next.
const WAIT: Duration = Duration::from_secs(10);
const READ_EVERY: Duration = Duration::from_millis(50);

/// The deliveries that one PulsusDB is checking or publishing.
#[derive(Debug, Default)]
pub struct Checks {
    running: Mutex<HashSet<Running>>,
    turns: Turns,
}

/// One of them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Running {
    /// Its kind's.
    language: &'static str,
    tenant: String,
    /// Its import's ID.
    import: String,
}

/// An import, as the request that shows it has read it.
pub struct Committed<Kind: DataKind> {
    pub tenant: String,
    pub id: ImportId,
    pub attempt: Attempt<Kind>,
    pub delivery: Delivery<Kind>,
    /// Those it holds, by number.
    pub parts: Vec<HeldPart<Kind>>,
}

impl Checks {
    /// Starts what is due for `import`, its check or its publication, and does
    /// not wait for it.
    pub fn carry_on<Kind: DataKind>(
        self: &Arc<Self>,
        client: ChClient,
        tables: CatalogueTables,
        mut import: Committed<Kind>,
    ) {
        let parts = import.parts.iter().map(|held| held.part);
        let is_due = import.is_to_check() || import.is_to_publish();
        if !is_due || !are_all_parts(parts, import.delivery.part_count) {
            return;
        }
        let Some(place) = self.take::<Kind>(&import.tenant, &import.id) else {
            return;
        };
        let checks = Arc::clone(self);
        let tables_of = |work: &str| CatalogueTables {
            log_comment: Some(format!("{work} of {}", import.id)),
            ..tables.clone()
        };
        let (for_check, for_publication) = (tables_of("check"), tables_of("publication"));
        tokio::spawn(async move {
            let _place = place;
            if import.is_to_check() {
                import.check(&client, &for_check).await;
            }
            if import.is_to_publish() {
                publish(&client, &for_publication, &checks.turns, &mut import).await;
            }
        });
    }

    /// A place for `id`, unless it has one already or none is free.
    fn take<Kind: DataKind>(self: &Arc<Self>, tenant: &str, id: &ImportId) -> Option<Place> {
        let mut running = self.running();
        let of_tenant = running
            .iter()
            .filter(|other| other.tenant == tenant)
            .count();
        let import = Running {
            language: Kind::LANGUAGE,
            tenant: tenant.to_owned(),
            import: id.to_string(),
        };
        let is_free = running.len() < CHECKS && of_tenant < TENANT_CHECKS;
        (is_free && running.insert(import.clone())).then(|| Place {
            checks: Arc::clone(self),
            import,
        })
    }

    fn running(&self) -> MutexGuard<'_, HashSet<Running>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The place of one that is being checked or published. It is given back when
/// this is dropped.
struct Place {
    checks: Arc<Checks>,
    import: Running,
}

impl Drop for Place {
    fn drop(&mut self) {
        self.checks.running().remove(&self.import);
    }
}

impl<Kind: DataKind> Committed<Kind> {
    fn is_to_check(&self) -> bool {
        self.attempt.state() == ImportState::Committed
    }

    /// Whether it has passed its check and may count.
    fn is_to_publish(&self) -> bool {
        self.attempt.state() == ImportState::Validated && self.delivery.validates.is_none()
    }

    /// How many lines its parts hold.
    pub(super) fn lines(&self) -> u64 {
        self.parts.iter().map(HeldPart::row_count).sum()
    }

    /// What it holds, for a line in the log about work that `began` then.
    pub(super) fn work(&self, began: Instant) -> Work<'_> {
        Work {
            tenant: &self.tenant,
            source_id: &self.attempt.import.source_id,
            import: &self.id,
            parts: self.parts.len(),
            lines: self.lines(),
            took_ms: began.elapsed().as_millis() as u64,
        }
    }

    /// Checks the delivery and records what was found. What keeps it from
    /// doing so is logged; the import then stays committed.
    async fn check(&mut self, client: &ChClient, tables: &CatalogueTables) {
        let began = Instant::now();
        let outcome = match self.find_verdict(client, tables).await {
            Ok(Some(verdict)) => self.record(client, tables, verdict).await,
            Ok(None) => Err("the digests of a part could not all be read in time".to_owned()),
            Err(failure) => Err(failure.to_string()),
        };
        let work = self.work(began);
        Kind::log(match &outcome {
            Ok(step) => Event::Checked {
                work,
                validate_only: self.delivery.validates.is_some(),
                outcome: &step.outcome,
                faults: step.faults.len()
                    + self.parts.iter().map(HeldPart::faults_total).sum::<u64>() as usize,
            },
            Err(reason) => Event::NotChecked { work, reason },
        });
    }

    /// `None`: the digests were not all there in time.
    async fn find_verdict(
        &self,
        client: &ChClient,
        tables: &CatalogueTables,
    ) -> Result<Option<Verdict>, ClaimError> {
        let registered = &self.attempt.import.registered;
        let verdict =
            |hash: Option<&str>| Verdict::of(&self.delivery, registered, &self.parts, hash);
        if let Some(verdict) = verdict(None) {
            return Ok(Some(verdict));
        }
        let hash = self.hash(client, tables).await?;
        Ok(hash.and_then(|hash| verdict(Some(&hash))))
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
                let read = part_digests(
                    client,
                    tables,
                    &self.tenant,
                    wanted.batch_id,
                    |first_row, digests| reading.take(first_row, digests),
                );
                match tokio::time::timeout_at(deadline, read).await {
                    Ok(read) => read?,
                    Err(_) => return Ok(None),
                }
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
        let step = (CHECK_STEP, outcome, faults);
        let (tenant, identity) = (&self.tenant, &self.id.identity);
        let (attempt, now) = (&mut self.attempt, now().as_millis() as i64);
        take_step(client, tables, tenant, identity, attempt, step, now)
            .await
            .map_err(|failure| failure.to_string())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use pulsus_costql::bill;
    use pulsus_costql::kind::CostQl;
    use pulsus_delivery::catalogue::Import;
    use pulsus_delivery::import::{COMMIT_STEP, COMMITTED};

    use super::super::scripted::{Rows, Scripted, ScriptedServer, tables};
    use super::*;

    /// The first of two digests, as ClickHouse begins to answer
    /// `part_digests`.
    fn first_digest() -> Vec<u8> {
        let block = Rows::of(&[("first_row", "UInt64"), ("digests", "String")])
            .number(1)
            .count(32)
            .bytes(&[7; 32]);
        let mut answer = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
        answer.extend_from_slice(&block.compressed());
        answer
    }

    /// An import of one part with two lines, whose check is due.
    pub fn committed() -> Committed<CostQl> {
        let create = serde_json::json!({
            "delivery_id": "stalls",
            "dataset": "CostAndUsage",
            "scope": ["A"],
            "correction_style": "replacement",
            "sequence": [1],
            "mapping_version": 1,
            "focus_version": "1.5",
            "format": "parquet",
            "rows_per_part": 2,
            "part_count": 1,
            "row_count": 2,
            "content_hash": "0".repeat(64),
            "control_totals": {},
        });
        let delivery = bill::delivery(create.to_string().as_bytes()).expect("a delivery");
        let id = format!("{}-1", delivery.identity("t1", "gcp-main"));
        let part = serde_json::json!({
            "part": 1, "held": [2, [0, 1], [], [], 0], "claims": 1, "holders": 1, "servers": 1,
        });
        Committed {
            tenant: "t1".to_owned(),
            id: ImportId::parse(&id).expect("an import's ID"),
            attempt: Attempt {
                identity: delivery.identity("t1", "gcp-main"),
                attempt: 1,
                import: Import {
                    source_id: "gcp-main".to_owned(),
                    content_hash: String::new(),
                    content: String::new(),
                    quarantine_reason: String::new(),
                    registered: Vec::new(),
                    created_at: 0,
                },
                steps: vec![Step {
                    number: COMMIT_STEP,
                    outcome: COMMITTED.to_owned(),
                    faults: Vec::new(),
                    taken_at: 0,
                }],
                publications: None,
            },
            delivery,
            parts: vec![serde_json::from_value(part).expect("a part")],
        }
    }

    /// A read of digests that never begins, or never goes on, gives the
    /// check's place back when the digests' time is over.
    #[tokio::test]
    async fn a_read_that_stalls_gives_its_place_back() {
        let tables = tables();
        let stalled = [("no answer", Vec::new()), ("one digest", first_digest())];
        let mut started = Vec::new();
        for (case, beginning) in stalled {
            let script = move |_: &str| Scripted::Stalls(beginning.clone());
            let server = ScriptedServer::start(Duration::from_secs(60), script).await;
            let checks = Arc::new(Checks::default());
            checks.carry_on(server.client, tables.clone(), committed());
            assert_eq!(checks.running().len(), 1, "{case}: a place is taken");
            started.push((case, checks));
        }
        tokio::time::sleep(WAIT - Duration::from_secs(1)).await;
        for (case, checks) in &started {
            assert_eq!(checks.running().len(), 1, "{case}: still waiting");
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        for (case, checks) in &started {
            assert_eq!(checks.running().len(), 0, "{case}: the place is free");
        }
    }
}
