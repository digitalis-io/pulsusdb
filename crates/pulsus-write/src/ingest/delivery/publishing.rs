//! The publication of a checked delivery: once every server has its lines, it
//! takes the tenant's next epoch, unless a newer one of its scope has one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use pulsus_catalogue::claim::{self, CatalogueTables, ClaimError, Standing};
use pulsus_clickhouse::ChClient;
use pulsus_delivery::answer::Registered;
use pulsus_delivery::catalogue::{HeldPart, Uuid, take_step};
use pulsus_delivery::import::LOAD_FAILED;
use pulsus_delivery::kind::DataKind;
use pulsus_delivery::log::Event;
use pulsus_delivery::publications::{NewestEpoch, newest_epoch, scope_publications};
use pulsus_delivery::publish::{ExtentOf, KeptOut, Next, Ready, lines_held, next, ready};
use pulsus_delivery::sources::newest_manifest;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;

use super::checking::{Checks, Committed};
use super::receive::now_ms;

/// How long the lines are waited for, and how long one tenant's other
/// publications; and how often the lines are counted.
const WAIT: Duration = Duration::from_secs(10);
const COUNT_EVERY: Duration = Duration::from_secs(1);

/// A language and a tenant.
type Whose = (&'static str, String);

/// Whose turn it is to take an epoch: one delivery of a tenant at a time in
/// each language, so that only another PulsusDB can take it first.
#[derive(Debug, Default)]
pub(super) struct Turns {
    of_tenants: Mutex<HashMap<Whose, Weak<AsyncMutex<()>>>>,
}

impl Turns {
    /// `None` when the others of this tenant take too long.
    async fn take<Kind: DataKind>(&self, tenant: &str) -> Option<OwnedMutexGuard<()>> {
        let whose = (Kind::LANGUAGE, tenant.to_owned());
        let turn = {
            let mut of_tenants = self
                .of_tenants
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            of_tenants.retain(|_, turn| turn.strong_count() > 0);
            let waiting = of_tenants.get(&whose).and_then(Weak::upgrade);
            waiting.unwrap_or_else(|| {
                let turn = Arc::default();
                of_tenants.insert(whose, Arc::downgrade(&turn));
                turn
            })
        };
        tokio::time::timeout(WAIT, turn.lock_owned()).await.ok()
    }
}

/// What one try has come to, for its line in the log.
#[derive(Debug, Default)]
pub struct Try {
    /// The last one it claimed.
    pub epoch: Option<u64>,
    /// How many epochs another took first.
    pub lost_epochs: u64,
}

/// What is made of the rows that were read.
#[derive(Debug)]
pub struct Decision<Row, Answer> {
    /// To be claimed for the epoch, before there is an answer.
    pub claims: Option<Row>,
    pub answer: Answer,
}

/// Publishes `import`, which has passed its check, or records why it cannot
/// be. A try that cannot finish leaves the import as it is.
pub(super) async fn publish<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    turns: &Turns,
    import: &mut Committed<Kind>,
) {
    let began = Instant::now();
    let mut this_try = Try::default();
    let outcome = try_to_publish(client, tables, turns, import, &mut this_try)
        .await
        .unwrap_or_else(|failure| Some(failure.to_string()));
    Kind::log(Event::PublishTried {
        work: import.work(began),
        epoch: this_try.epoch,
        lost_epochs: this_try.lost_epochs,
        outcome: outcome.as_deref(),
    });
}

/// The outcome, in words. `None`: the tenant's others took too long.
async fn try_to_publish<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    turns: &Turns,
    import: &mut Committed<Kind>,
    this_try: &mut Try,
) -> Result<Option<String>, ClaimError> {
    let Some(extent) = extent_when_ready(client, tables, import).await? else {
        return match import.attempt.is_load_overdue(now_ms()) {
            true => record(client, tables, import, LOAD_FAILED).await,
            false => in_words("not every server has all lines yet"),
        };
    };
    let Some(_turn) = turns.take::<Kind>(&import.tenant).await else {
        return Ok(None);
    };
    let registered = &import.attempt.import.registered;
    let (tenant, source_id) = (&import.tenant, &import.attempt.import.source_id);
    let ready = &Ready {
        tenant,
        source_id,
        id: &import.id,
        created_at: import.attempt.import.created_at,
        delivery: &import.delivery,
        registered,
        parts: &import.parts,
        extent: &extent,
    };
    let scope_key = Kind::scope_key(source_id, &import.delivery, registered);
    let version = import.delivery.mapping_version;
    let decide = |newest: NewestEpoch| async move {
        let seen = &newest.scope_epochs;
        let sought = Default::default();
        let under_key =
            scope_publications::<Kind>(client, tables, tenant, scope_key, &sought, seen).await?;
        let manifests = newest_manifest(client, tables, tenant, source_id, version).await?;
        let source = Registered::read(&manifests)?;
        let claim_id = claim::new_claim_id()?;
        let next = next(&newest, &under_key, &source, ready, now_ms(), claim_id);
        Ok(match next {
            Next::Claim(row) => Decision {
                claims: Some(*row),
                answer: Ended::Published,
            },
            Next::Refused(kept_out) => Decision {
                claims: None,
                answer: Ended::Refused(kept_out),
            },
            Next::Done => Decision {
                claims: None,
                answer: Ended::PublishedBefore,
            },
        })
    };
    let ended = claim_next_epoch::<Kind, _, _>(client, tables, tenant, scope_key, this_try, decide);
    match ended.await? {
        Ended::Published => in_words("published"),
        Ended::PublishedBefore => in_words("already_published"),
        Ended::Refused(kept_out) => {
            Kind::log(Event::KeptOut {
                import: &import.id,
                source_id,
                kept_out: &kept_out,
            });
            record(client, tables, import, kept_out.why.reason()).await
        }
    }
}

/// How a try to publish has ended.
enum Ended {
    Published,
    PublishedBefore,
    Refused(KeptOut),
}

fn in_words(outcome: &str) -> Result<Option<String>, ClaimError> {
    Ok(Some(outcome.to_owned()))
}

/// Claims the tenant's next epoch for the row that `decide` makes, if it makes
/// one, and answers what `decide` does. It is handed the newest epoch, which is
/// read before anything that it reads. Is the epoch lost to another row, both
/// are done again.
async fn claim_next_epoch<Kind, Answer, Decided>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
    this_try: &mut Try,
    decide: impl Fn(NewestEpoch) -> Decided,
) -> Result<Answer, ClaimError>
where
    Kind: DataKind,
    Decided: Future<Output = Result<Decision<Kind::PublicationRow, Answer>, ClaimError>>,
{
    // A later read has to show the epoch that was lost.
    let mut seen = 0;
    loop {
        let newest = newest_epoch(client, tables, tenant, scope_key, seen).await;
        let newest = newest.inspect_err(|failure| {
            if matches!(failure, ClaimError::NotOnEveryServer) {
                Kind::log(Event::EpochsMissing { tenant });
            }
        })?;
        let epoch = newest.next();
        let Decision { claims, answer } = decide(newest).await?;
        let Some(row) = claims else {
            return Ok(answer);
        };
        this_try.epoch = Some(epoch);
        match claim::claim(client, tables, row).await {
            Ok(Standing::Ours(_)) => return Ok(answer),
            Ok(Standing::Theirs(_)) => {
                this_try.lost_epochs += 1;
                seen = epoch;
            }
            Err(failure) => {
                if matches!(failure, ClaimError::TakenUnseen) {
                    Kind::log(Event::EpochLost { tenant, epoch });
                }
                return Err(failure);
            }
        }
    }
}

impl Checks {
    /// Claims an epoch for a row that no import has, as a publication claims
    /// its own: by what `decide` makes of the rows it reads. `None`: the
    /// tenant's others took too long.
    pub async fn claim_epoch<Kind, Answer, Decided>(
        &self,
        client: &ChClient,
        tables: &CatalogueTables,
        tenant: &str,
        scope_key: u128,
        this_try: &mut Try,
        decide: impl Fn(NewestEpoch) -> Decided,
    ) -> Result<Option<Answer>, ClaimError>
    where
        Kind: DataKind,
        Decided: Future<Output = Result<Decision<Kind::PublicationRow, Answer>, ClaimError>>,
    {
        let Some(_turn) = self.turns.take::<Kind>(tenant).await else {
            return Ok(None);
        };
        let answer =
            claim_next_epoch::<Kind, _, _>(client, tables, tenant, scope_key, this_try, decide);
        answer.await.map(Some)
    }
}

/// The extent of its lines, once every server that answers has them.
/// A count without an answer is as good as lines that are missing.
async fn extent_when_ready<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    import: &Committed<Kind>,
) -> Result<Option<ExtentOf<Kind>>, ClaimError> {
    let batches: Vec<Uuid> = import.parts.iter().map(HeldPart::batch_id).collect();
    if batches.is_empty() {
        return Ok(ready::<Kind::Held>(&[], import.lines()));
    }
    let source_id = &import.attempt.import.source_id;
    let deadline = Instant::now() + WAIT;
    loop {
        let tenant = &import.tenant;
        let counted = lines_held::<Kind>(
            client,
            tables,
            tenant,
            source_id,
            &import.delivery,
            &batches,
            deadline.into_std(),
        );
        let counted = counted.await?;
        let extent = counted.and_then(|shards| ready(&shards, import.lines()));
        if extent.is_some() || Instant::now() + COUNT_EVERY >= deadline {
            return Ok(extent);
        }
        tokio::time::sleep(COUNT_EVERY).await;
    }
}

/// Claims the import's next step. Another may stand there, and is answered.
async fn record<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    import: &mut Committed<Kind>,
    outcome: &str,
) -> Result<Option<String>, ClaimError> {
    let (tenant, identity) = (&import.tenant, &import.id.identity);
    let attempt = &mut import.attempt;
    let step = (attempt.next_step(), outcome, Vec::new());
    let step = take_step(client, tables, tenant, identity, attempt, step, now_ms()).await?;
    Ok(Some(step.outcome))
}

#[cfg(test)]
mod tests {
    use pulsus_costql::publication::{Dates, Extent};
    use tokio::task::JoinSet;

    use super::super::checking::tests::committed;
    use super::super::scripted::{Rows, Scripted, ScriptedServer, tables};
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);
    const COUNT: &str = " AS charge_start";
    const EPOCH: &str = " AS newest_published_at";
    const MANIFESTS: &str = "cost_manifests";

    /// The two lines of [`committed`], on the one server there is.
    fn both_lines() -> Scripted {
        let mut rows = Rows::of(&[
            ("shard", "String"),
            ("fewest", "UInt64"),
            ("most", "UInt64"),
            ("charged_from", "UInt32"),
            ("charged_until", "UInt32"),
            ("billed_from", "UInt32"),
            ("billed_until", "UInt32"),
            ("bills", "Array(Tuple(String, UInt32, UInt32))"),
        ])
        .text("1")
        .number(2)
        .number(2);
        for date in [10_u32, 20, 30, 40] {
            rows = rows.bytes(&date.to_le_bytes());
        }
        // One bill, of account A.
        let bill = [
            &[1_u8, 1, b'A'][..],
            &30_u32.to_le_bytes(),
            &40_u32.to_le_bytes(),
        ];
        Scripted::Rows(rows.bytes(&bill.concat()).compressed())
    }

    fn of_both_lines() -> Extent {
        Extent {
            dates: Dates {
                charged_from: 10,
                charged_until: 20,
                billed_from: 30,
                billed_until: 40,
            },
            bills: vec![("A".to_owned(), 30, 40)],
        }
    }

    fn unanswered(_: u32) -> Scripted {
        Scripted::Stalls(Vec::new())
    }

    fn too_slow(_: u32) -> Scripted {
        Scripted::Fails(159)
    }

    fn unknown_table(_: u32) -> Scripted {
        Scripted::Fails(60)
    }

    fn the_second_time(count: u32) -> Scripted {
        match count {
            1 => unanswered(count),
            _ => both_lines(),
        }
    }

    /// A ClickHouse that answers the first count, the second and so on as
    /// `counts` says, and nothing else.
    async fn counting(query_timeout: Duration, counts: fn(u32) -> Scripted) -> ScriptedServer {
        let mut count = 0;
        let script = move |statement: &str| {
            if !statement.contains(COUNT) {
                return Scripted::Fails(60);
            }
            count += 1;
            counts(count)
        };
        ScriptedServer::start(query_timeout, script).await
    }

    /// Whether one try, of a bill that was checked long ago, claims a step.
    async fn takes_a_step(server: &ScriptedServer) -> bool {
        let (mut import, mut this_try) = (committed(), Try::default());
        let turns = Turns::default();
        let tables = tables();
        let outcome = try_to_publish(&server.client, &tables, &turns, &mut import, &mut this_try);
        assert!(outcome.await.is_err(), "nothing else is answered");
        server.was_sent(&["cost_import_steps"])
    }

    /// A count without an answer is as good as lines that are missing,
    /// whichever clock ended it, and is made again in its time.
    #[tokio::test]
    async fn a_count_that_stalls_finds_no_lines() {
        type Counts = fn(u32) -> Scripted;
        let mut cases = JoinSet::new();
        for (case, timeout, counts, found, steps) in [
            (
                "no answer",
                2 * MINUTE,
                unanswered as Counts,
                Some(None),
                true,
            ),
            (
                "no answer, a short limit",
                MINUTE / 12,
                unanswered,
                Some(None),
                true,
            ),
            ("too slow", MINUTE, too_slow, Some(None), true),
            (
                "the second is answered",
                MINUTE / 12,
                the_second_time,
                Some(Some(of_both_lines())),
                false,
            ),
            ("another error", MINUTE, unknown_table, None, false),
        ] {
            cases.spawn(async move {
                let server = counting(timeout, counts).await;
                let began = Instant::now();
                let dates = extent_when_ready(&server.client, &tables(), &committed()).await;
                let seconds = began.elapsed().as_secs();
                assert_eq!(dates.ok(), found, "{case}");
                if found == Some(None) {
                    assert!((9..=10).contains(&seconds), "{case}: {seconds} s");
                }
            });
            cases.spawn(async move {
                let server = counting(timeout, counts).await;
                assert_eq!(takes_a_step(&server).await, steps, "{case}");
            });
        }
        // Every connection is taken until the limit, by a read of another.
        for timeout in [2 * MINUTE, MINUTE / 12] {
            cases.spawn(async move {
                let server = counting(timeout, unanswered).await;
                let settings = pulsus_clickhouse::QuerySettings::new();
                let other = server.client.query_stream::<u8>("SELECT 2", &settings);
                let other = other.await.expect("its connection");
                let until_the_limit = async {
                    tokio::time::sleep(WAIT + Duration::from_millis(500)).await;
                    drop(other);
                };
                let (is_taken, ()) = tokio::join!(takes_a_step(&server), until_the_limit);
                assert!(is_taken, "every connection taken, {timeout:?}");
                assert!(!server.was_sent(&[COUNT]), "{timeout:?}: none was free");
            });
        }
        while let Some(case) = cases.join_next().await {
            case.expect("as expected");
        }
    }

    /// The tenant's newest epoch is 12, and its scope has 11 and 3.
    fn twelve() -> Scripted {
        let columns = [
            ("epoch", "UInt64"),
            ("newest_published_at", "Int64"),
            ("scope_epochs", "Array(UInt64)"),
            ("claims", "UInt64"),
            ("holders", "UInt64"),
            ("servers", "UInt64"),
        ];
        let rows = Rows::of(&columns).number(12).number(5);
        let rows = rows.count(2).number(11).number(3);
        Scripted::Rows(rows.number(1).number(1).number(1).compressed())
    }

    /// These publications of the scope, each of a bill without lines.
    fn scope(epochs: &[u64]) -> Scripted {
        let publication = "Tuple(String, UInt32, UInt64, Array(UInt64), Int64, \
                           UInt32, UInt32, UInt32, UInt32)";
        let mut rows = Rows::of(&[
            ("epoch", "UInt64"),
            ("publication", publication),
            ("claims", "UInt64"),
            ("holders", "UInt64"),
            ("servers", "UInt64"),
        ]);
        for epoch in epochs {
            rows = rows
                .number(*epoch)
                .text("another")
                .bytes(&1_u32.to_le_bytes())
                .number(1)
                .count(1)
                .number(0)
                .number(1);
            for date in [u32::MAX, 0, u32::MAX, 0] {
                rows = rows.bytes(&date.to_le_bytes());
            }
            rows = rows.number(1).number(1).number(1);
        }
        Scripted::Rows(rows.compressed())
    }

    fn no_manifest() -> Scripted {
        let columns = [
            ("registration", "String"),
            ("source_claims", "UInt64"),
            ("source_holders", "UInt64"),
            ("versions", "UInt64"),
            ("newest", "UInt64"),
            ("newest_content", "String"),
            ("registered", "UInt8"),
            ("manifest", "String"),
            ("manifest_claims", "UInt64"),
            ("manifest_holders", "UInt64"),
            ("servers", "UInt64"),
        ];
        let rows = Rows::of(&columns).text("").number(0).number(0);
        let rows = rows.number(0).number(0).text("").bytes(&[0]).text("");
        Scripted::Rows(rows.number(0).number(0).number(1).compressed())
    }

    fn epoch_is_free() -> Scripted {
        let columns = [
            ("claims", "UInt64"),
            ("standing_claim", "UInt128"),
            ("standing", "Tuple(String, UInt32, Array(UInt64), Int64)"),
            ("holders", "UInt64"),
            ("servers", "UInt64"),
        ];
        let rows = Rows::of(&columns).number(0).bytes(&[0; 16]);
        let rows = rows.text("").bytes(&[0; 4]).count(0).number(0);
        Scripted::Rows(rows.number(0).number(1).compressed())
    }

    /// The epoch is read from a server that has the scope's epoch 11, and
    /// the scope from one that has not.
    #[tokio::test]
    async fn a_scope_read_that_lacks_an_epoch() {
        let mut cases = JoinSet::new();
        for (epochs, is_published) in [(&[3][..], false), (&[11, 3], true)] {
            cases.spawn(async move {
                let script = move |statement: &str| match statement {
                    sent if sent.contains(COUNT) => both_lines(),
                    sent if sent.contains(EPOCH) => twelve(),
                    sent if sent.contains("scope_key = ") => scope(epochs),
                    sent if sent.contains(MANIFESTS) => no_manifest(),
                    sent if sent.contains("epoch = {epoch:UInt64}") => epoch_is_free(),
                    _ => Scripted::Fails(60),
                };
                let server = ScriptedServer::start(MINUTE, script).await;
                let (mut import, mut this_try) = (committed(), Try::default());
                let (tables, turns) = (tables(), Turns::default());
                let client = &server.client;
                let began = Instant::now();
                let outcome =
                    try_to_publish(client, &tables, &turns, &mut import, &mut this_try).await;
                // An insert begins with the question for the table's columns.
                let inserts = server.was_sent(&["DESCRIBE TABLE", "cost_publications"]);
                assert_eq!(inserts, is_published, "{epochs:?}: {outcome:?}");
                let is_unconfirmed = matches!(outcome, Err(ClaimError::NotOnEveryServer));
                assert_eq!(is_unconfirmed, !is_published, "{outcome:?}");
                if !is_published {
                    assert!(began.elapsed() >= WAIT - Duration::from_secs(1));
                }
            });
        }
        while let Some(case) = cases.join_next().await {
            case.expect("as expected");
        }
    }
}
