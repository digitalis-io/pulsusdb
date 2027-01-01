//! The check of a committed bill, beside the request that found it due. A
//! bill that passes goes on to its publication ([`super::publishing`]), in
//! the same place.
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

use super::publishing::{Turns, publish};
use super::receive::now;

/// How many bills one PulsusDB checks or publishes at a time, and how many of
/// them for one tenant: one alone always leaves a place to another.
const CHECKS: usize = 4;
const TENANT_CHECKS: usize = 3;

/// How long the digests of a part are waited for, a read that stalls among
/// them, and how long one that did not find them all rests before the next.
const WAIT: Duration = Duration::from_secs(10);
const READ_EVERY: Duration = Duration::from_millis(50);

/// The bills that one PulsusDB is checking or publishing.
#[derive(Debug, Default)]
pub struct Checks {
    /// Of each, its tenant and its import's ID.
    running: Mutex<HashSet<(String, String)>>,
    turns: Turns,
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
    /// Starts what is due for `import`, its check or its publication, and does
    /// not wait for it.
    pub fn carry_on(
        self: &Arc<Self>,
        client: ChClient,
        tables: CatalogueTables,
        mut import: Committed,
    ) {
        let parts = import.parts.iter().map(|held| held.part);
        let is_due = import.is_to_check() || import.is_to_publish();
        if !is_due || !are_all_parts(parts, import.delivery.part_count) {
            return;
        }
        let Some(place) = self.take(&import.tenant, &import.id) else {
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

/// One bill that is being checked or published. Its place is given back when this is dropped.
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
    fn is_to_check(&self) -> bool {
        self.attempt.state() == ImportState::Committed
    }

    /// Whether it has passed its check and is a bill that may count.
    fn is_to_publish(&self) -> bool {
        self.attempt.state() == ImportState::Validated && self.delivery.validates.is_none()
    }

    /// How many lines its parts hold.
    pub(super) fn lines(&self) -> u64 {
        self.parts.iter().map(HeldPart::row_count).sum()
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
        let took_ms = began.elapsed().as_millis() as u64;
        let lines = self.lines();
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
    use std::io::{Read, Write};
    use std::net::TcpListener;

    use pulsus_clickhouse::ChConnConfig;
    use pulsus_costql::bill;
    use pulsus_costql::delivery::catalogue::Import;
    use pulsus_costql::delivery::import::{COMMIT_STEP, COMMITTED};

    use super::*;

    /// The first of two digests, as ClickHouse begins to answer
    /// `part_digests`.
    fn first_digest() -> Vec<u8> {
        let mut block = vec![2];
        for text in ["first_row", "digests", "UInt64", "String"] {
            block.push(text.len() as u8);
            block.extend_from_slice(text.as_bytes());
        }
        block.extend_from_slice(&1_u64.to_le_bytes());
        block.push(32);
        block.extend_from_slice(&[7; 32]);
        let compressed = clickhouse::_priv::lz4_compress(&block).expect("a block");
        let mut answer = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
        answer.extend_from_slice(&compressed);
        answer
    }

    /// A ClickHouse that answers a read of `table` with `beginning`, and then
    /// neither goes on nor ends.
    pub async fn stalls_after(table: &'static str, beginning: Vec<u8>) -> ChClient {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a listener");
        let address = listener.local_addr().expect("its address");
        std::thread::spawn(move || {
            let mut stalled = Vec::new();
            for mut connection in listener.incoming().flatten() {
                let (mut request, mut piece) = (Vec::new(), [0; 4096]);
                let is_probe = loop {
                    let read = connection.read(&mut piece).unwrap_or(0);
                    request.extend_from_slice(&piece[..read]);
                    let text = String::from_utf8_lossy(&request);
                    if read == 0 || text.ends_with("SELECT 1") {
                        break true;
                    }
                    if text.contains(table) {
                        break false;
                    }
                };
                let none = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let answer = if is_probe { &none[..] } else { &beginning };
                let _ = connection.write_all(answer);
                if !is_probe {
                    stalled.push(connection);
                }
            }
        });
        let config = ChConnConfig {
            server: address.ip().to_string(),
            http_port: address.port(),
            pool_size: 1,
            query_timeout: Duration::from_secs(60),
            ..ChConnConfig::default()
        };
        ChClient::new(config).await.expect("connected")
    }

    pub fn tables() -> CatalogueTables {
        CatalogueTables {
            database: "pulsus".to_owned(),
            cluster: None,
            insert_quorum: 0,
            log_comment: None,
        }
    }

    /// An import of one part with two lines, whose check is due.
    pub fn committed() -> Committed {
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
                    account_scope: Vec::new(),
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
            let client = stalls_after("cost_import_digests", beginning).await;
            let checks = Arc::new(Checks::default());
            checks.carry_on(client, tables.clone(), committed());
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
