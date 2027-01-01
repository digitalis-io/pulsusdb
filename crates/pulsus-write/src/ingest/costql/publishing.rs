//! The publication of a checked bill: once every server has its lines, it
//! takes the tenant's next epoch, unless a newer bill of its scope has one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use pulsus_catalogue::claim::{self, CatalogueTables, ClaimError, Standing};
use pulsus_clickhouse::ChClient;
use pulsus_costql::catalogue::{lines_held, newest_manifest};
use pulsus_costql::delivery::catalogue::{HeldPart, Uuid, take_step};
use pulsus_costql::delivery::import::LOAD_FAILED;
use pulsus_costql::delivery::publications::{
    NewestEpoch, PublicationRow, newest_epoch, scope_publications,
};
use pulsus_costql::delivery::publish::{Dates, Next, ReadyBill, next, ready};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;

use super::checking::Committed;
use super::receive::now;

/// How long the lines are waited for, and how long one tenant's other
/// publications; and how often the lines are counted.
const WAIT: Duration = Duration::from_secs(10);
const COUNT_EVERY: Duration = Duration::from_secs(1);

/// Whose turn it is to take an epoch: one bill of a tenant at a time, so that
/// only another PulsusDB can take it first.
#[derive(Debug, Default)]
pub(super) struct Turns {
    of_tenants: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl Turns {
    /// `None` when the others of this tenant take too long.
    async fn take(&self, tenant: &str) -> Option<OwnedMutexGuard<()>> {
        let turn = {
            let mut of_tenants = self
                .of_tenants
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            of_tenants.retain(|_, turn| turn.strong_count() > 0);
            let waiting = of_tenants.get(tenant).and_then(Weak::upgrade);
            waiting.unwrap_or_else(|| {
                let turn = Arc::default();
                of_tenants.insert(tenant.to_owned(), Arc::downgrade(&turn));
                turn
            })
        };
        tokio::time::timeout(WAIT, turn.lock_owned()).await.ok()
    }
}

/// What one try has come to, for its line in the log.
#[derive(Debug, Default)]
struct Try {
    /// The last one it claimed.
    epoch: Option<u64>,
    /// How many epochs another took first.
    lost_epochs: u64,
}

/// How the claim of an epoch ended.
enum Claimed {
    Ours,
    /// None was claimed, for this reason.
    Not(Next),
}

/// Publishes `import`, which has passed its check, or records why it cannot
/// be. A try that cannot finish leaves the import as it is.
pub(super) async fn publish(
    client: &ChClient,
    tables: &CatalogueTables,
    turns: &Turns,
    import: &mut Committed,
) {
    let began = Instant::now();
    let mut this_try = Try::default();
    let outcome = try_to_publish(client, tables, turns, import, &mut this_try)
        .await
        .unwrap_or_else(|failure| failure.to_string());
    tracing::info!(
        tenant = %import.tenant,
        import_id = %import.id,
        epoch = this_try.epoch,
        batches = import.parts.len(),
        lines = import.lines(),
        milliseconds = began.elapsed().as_millis() as u64,
        lost_epochs = this_try.lost_epochs,
        %outcome,
        "a try to publish a bill has ended"
    );
}

/// The outcome, in words.
async fn try_to_publish(
    client: &ChClient,
    tables: &CatalogueTables,
    turns: &Turns,
    import: &mut Committed,
    this_try: &mut Try,
) -> Result<String, ClaimError> {
    let Some(dates) = dates_when_ready(client, tables, import).await? else {
        return match import.attempt.is_load_overdue(now_ms()) {
            true => record(client, tables, import, LOAD_FAILED).await,
            false => Ok("not every server has all lines yet".to_owned()),
        };
    };
    let Some(_turn) = turns.take(&import.tenant).await else {
        return Ok("other bills of the tenant are being published".to_owned());
    };
    let (tenant, source_id) = (&import.tenant, &import.attempt.import.source_id);
    let bill = ReadyBill {
        tenant,
        source_id,
        id: &import.id,
        created_at: import.attempt.import.created_at,
        delivery: &import.delivery,
        parts: &import.parts,
        dates,
    };
    let scope_key = import.delivery.scope_key(source_id);
    let version = import.delivery.mapping_version;
    let bill = &bill;
    let decide = |newest: Option<NewestEpoch>| async move {
        let scope = scope_publications(client, tables, tenant, scope_key).await?;
        let manifests = newest_manifest(client, tables, tenant, source_id, version).await?;
        let (newest_version, claim_id) = (manifests.newest_version(), claim::new_claim_id()?);
        let newest = newest.as_ref();
        Ok(next(
            newest,
            &scope,
            newest_version,
            bill,
            now_ms(),
            claim_id,
        ))
    };
    match claim_next_epoch(client, tables, tenant, this_try, decide).await? {
        Claimed::Ours => Ok("published".to_owned()),
        Claimed::Not(Next::Refused(why)) => record(client, tables, import, why.reason()).await,
        Claimed::Not(_) => Ok("published before".to_owned()),
    }
}

/// Claims the tenant's next epoch for the row that `decide` makes of the
/// newest one, which is read before anything that `decide` reads. Is the
/// epoch lost to another row, both are done again.
async fn claim_next_epoch<Decided: Future<Output = Result<Next, ClaimError>>>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    this_try: &mut Try,
    decide: impl Fn(Option<NewestEpoch>) -> Decided,
) -> Result<Claimed, ClaimError> {
    // A later read has to show the epoch that was lost.
    let mut seen = 0;
    loop {
        let newest = newest_epoch(client, tables, tenant, seen).await?;
        let row = match decide(newest).await? {
            Next::Claim(row) => *row,
            other => return Ok(Claimed::Not(other)),
        };
        let epoch = row.epoch;
        this_try.epoch = Some(epoch);
        match claim::claim::<PublicationRow>(client, tables, row).await {
            Ok(Standing::Ours(_)) => return Ok(Claimed::Ours),
            Ok(Standing::Theirs(_)) => {
                this_try.lost_epochs += 1;
                seen = epoch;
            }
            Err(failure) => {
                if matches!(failure, ClaimError::TakenUnseen) {
                    tracing::warn!(
                        "cost publication: epoch {epoch} of tenant {tenant} is taken and no \
                         server shows its row"
                    );
                }
                return Err(failure);
            }
        }
    }
}

/// The dates of the bill's lines, once every server that answers has them.
async fn dates_when_ready(
    client: &ChClient,
    tables: &CatalogueTables,
    import: &Committed,
) -> Result<Option<Dates>, ClaimError> {
    let batches: Vec<Uuid> = import.parts.iter().map(HeldPart::batch_id).collect();
    if batches.is_empty() {
        return Ok(ready(&[], import.lines()));
    }
    let source_id = &import.attempt.import.source_id;
    let deadline = Instant::now() + WAIT;
    loop {
        let tenant = &import.tenant;
        let counted = lines_held(
            client,
            tables,
            tenant,
            source_id,
            &batches,
            deadline.into_std(),
        );
        let Some(shards) = counted.await? else {
            return Ok(None);
        };
        let dates = ready(&shards, import.lines());
        if dates.is_some() || Instant::now() + COUNT_EVERY >= deadline {
            return Ok(dates);
        }
        tokio::time::sleep(COUNT_EVERY).await;
    }
}

/// Claims the import's next step. Another may stand there, and is answered.
async fn record(
    client: &ChClient,
    tables: &CatalogueTables,
    import: &mut Committed,
    outcome: &str,
) -> Result<String, ClaimError> {
    let (tenant, identity) = (&import.tenant, &import.id.identity);
    let attempt = &mut import.attempt;
    let step = (attempt.next_step(), outcome, Vec::new());
    let step = take_step(client, tables, tenant, identity, attempt, step, now_ms()).await?;
    Ok(step.outcome)
}

fn now_ms() -> i64 {
    now().as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::super::checking::tests::{committed, stalls_after, tables};
    use super::*;

    /// A count of the lines that never begins is as good as lines that are
    /// missing: whether the load has failed is asked then too.
    #[tokio::test]
    async fn a_count_that_stalls_finds_no_lines() {
        let client = stalls_after("focus_rows_CostAndUsage", Vec::new()).await;
        // The clock goes from one time limit to the next by itself, so that
        // limits of the same length end at the same moment.
        tokio::time::pause();
        let began = Instant::now();
        let dates = dates_when_ready(&client, &tables(), &committed()).await;
        assert!(matches!(dates, Ok(None)), "{dates:?}");
        assert_eq!(began.elapsed().as_secs(), WAIT.as_secs());
    }
}
