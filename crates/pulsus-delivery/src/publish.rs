//! Which delivery of a scope counts: whether one may follow another, when its
//! lines are all there, and what its publication is made from.

use std::cmp::Ordering;
use std::time::Instant;

use pulsus_catalogue::claim::{CatalogueTables, ClaimError, read_once};
use pulsus_clickhouse::ChClient;

use crate::answer::Registered;
use crate::catalogue::{HeldPart, Uuid};
use crate::create::{Delivery, ImportId};
use crate::import::Quarantine;
use crate::kind::{DataKind, EarlierPublication, LinesOfShard, SameScope};
use crate::publications::NewestEpoch;

/// Why a delivery may not become its scope's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptOut {
    pub why: Quarantine,
    /// The source that has the scope, when it is another's. The log names
    /// it, and no answer.
    pub by_source: Option<String>,
}

impl From<Quarantine> for KeptOut {
    fn from(why: Quarantine) -> KeptOut {
        KeptOut {
            why,
            by_source: None,
        }
    }
}

/// What the order of a scope's deliveries is decided by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate<'a> {
    pub mapping_version: u64,
    /// Empty when its manifest has no `sequence_elements`.
    pub sequence: &'a [u64],
    /// Unix milliseconds.
    pub created_at: i64,
    pub identity: &'a str,
    pub attempt: u32,
}

/// Whether a delivery may take the place of `active`, the newest that its
/// scope has. `newest_version` is the source's newest manifest as far as the
/// read shows, and that of `active` is known to be there too.
pub fn may_follow(
    newest_version: Option<u64>,
    active: Option<&Candidate<'_>>,
    import: &Candidate<'_>,
) -> Result<(), Quarantine> {
    let newest_version = newest_version.max(active.map(|active| active.mapping_version));
    if newest_version.is_some_and(|newest| import.mapping_version < newest) {
        return Err(Quarantine::StaleSequence);
    }
    let Some(active) = active else {
        return Ok(());
    };
    let order = match (import.sequence, active.sequence) {
        // No sequence is declared: the order in which the creates came.
        ([], []) => (import.created_at, import.identity, import.attempt).cmp(&(
            active.created_at,
            active.identity,
            active.attempt,
        )),
        (sent, active) if sent.len() == active.len() => sent.cmp(active),
        // Only a newer manifest gives a sequence another length.
        _ => Ordering::Greater,
    };
    match order {
        Ordering::Less => Err(Quarantine::StaleSequence),
        Ordering::Equal => Err(Quarantine::SequenceConflict),
        Ordering::Greater => Ok(()),
    }
}

/// An import that is to become its scope's.
#[derive(Debug, Clone, Copy)]
pub struct Contender<'a, Kind: DataKind> {
    pub source_id: &'a str,
    pub delivery: &'a Delivery<Kind>,
    /// Unix milliseconds.
    pub created_at: i64,
    pub identity: &'a str,
    pub attempt: u32,
}

impl<'a, Kind: DataKind> Contender<'a, Kind> {
    pub fn candidate(&self) -> Candidate<'a> {
        Candidate {
            mapping_version: self.delivery.mapping_version,
            sequence: &self.delivery.sequence,
            created_at: self.created_at,
            identity: self.identity,
            attempt: self.attempt,
        }
    }
}

/// What a scope has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfScope<Publication> {
    /// Its deliveries' publications, the newest first.
    pub deliveries: Vec<Publication>,
    /// The newest row by which the order of its deliveries goes.
    pub newest: Option<Publication>,
}

impl<Publication: Clone> OfScope<Publication> {
    /// Of deliveries alone, the newest first, for tests.
    #[doc(hidden)]
    pub fn of_deliveries(deliveries: &[Publication]) -> Self {
        OfScope {
            newest: deliveries.first().cloned(),
            deliveries: deliveries.to_vec(),
        }
    }
}

/// Of the rows under one scope key, the newest first, those of the scope of
/// `delivery`.
pub fn of_scope<Kind: DataKind>(
    under_key: &[Kind::Publication],
    source_id: &str,
    delivery: &Delivery<Kind>,
) -> OfScope<Kind::Publication> {
    let mut found = OfScope {
        deliveries: Vec::new(),
        newest: None,
    };
    for row in under_key {
        let same_scope = Kind::same_scope(row, source_id, delivery);
        if same_scope != SameScope::No {
            found.newest.get_or_insert_with(|| row.clone());
        }
        if same_scope == SameScope::Delivery {
            found.deliveries.push(row.clone());
        }
    }
    found
}

/// What a publication of `Kind` says of where its lines lie.
pub type ExtentOf<Kind> = <<Kind as DataKind>::Held as LinesOfShard>::Extent;

/// By shard, how many lines of these batches its servers have. `None` when
/// no answer came in time.
pub async fn lines_held<Kind: DataKind>(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    delivery: &Delivery<Kind>,
    batches: &[Uuid],
    deadline: Instant,
) -> Result<Option<Vec<Kind::Held>>, ClaimError> {
    let statement = Kind::held(tables, tenant, source_id, delivery, batches);
    read_once(client, tables, &statement, deadline).await
}

/// The extent of a delivery of `row_count` lines, once every server that
/// answered has all of them that its shard should have.
pub fn ready<Held: LinesOfShard>(shards: &[Held], row_count: u64) -> Option<Held::Extent> {
    let are_even = shards.iter().all(|shard| shard.fewest() == shard.most());
    let held: u64 = shards.iter().map(LinesOfShard::most).sum();
    (are_even && held == row_count).then(|| Held::extent(shards))
}

/// A checked delivery whose lines are all there.
#[derive(Debug, Clone, Copy)]
pub struct Ready<'a, Kind: DataKind> {
    pub tenant: &'a str,
    pub source_id: &'a str,
    pub id: &'a ImportId,
    /// Unix milliseconds.
    pub created_at: i64,
    pub delivery: &'a Delivery<Kind>,
    /// What the import's row keeps of its source.
    pub registered: &'a [String],
    /// All of them, by number.
    pub parts: &'a [HeldPart<Kind>],
    /// That of its own lines.
    pub extent: &'a ExtentOf<Kind>,
}

/// The epoch that a publication is to take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Epoch {
    pub number: u64,
    /// Unix milliseconds.
    pub published_at: i64,
    pub claim_id: u128,
}

/// What a try to publish does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next<Kind: DataKind> {
    /// The import has its publication already.
    Done,
    Refused(KeptOut),
    /// This row is to be claimed.
    Claim(Box<Kind::PublicationRow>),
}

/// `newest` is the tenant's newest epoch, read before the other two: `under_key`,
/// every publication under the import's scope key, the newest first, and
/// what is registered of its source. `now` is in Unix milliseconds.
pub fn next<Kind: DataKind>(
    newest: &NewestEpoch,
    under_key: &[Kind::Publication],
    source: &Registered<Kind>,
    import: &Ready<'_, Kind>,
    now: i64,
    claim_id: u128,
) -> Next<Kind> {
    let Ready {
        source_id,
        id,
        delivery,
        ..
    } = *import;
    let (identity, attempt) = (&id.identity, id.attempt);
    if under_key.iter().any(|one| is_of(one, identity, attempt)) {
        return Next::Done;
    }
    let contender = Contender {
        source_id,
        delivery,
        created_at: import.created_at,
        identity,
        attempt,
    };
    if let Err(kept_out) = Kind::may_publish(source.newest, under_key, &contender) {
        return Next::Refused(kept_out);
    }
    let epoch = Epoch {
        number: newest.next(),
        published_at: now.max(newest.newest_published_at),
        claim_id,
    };
    let earlier = of_scope(under_key, source_id, delivery).deliveries;
    Next::Claim(Box::new(Kind::publication(import, source, &earlier, epoch)))
}

/// Whether `publication` is that of this import.
pub(crate) fn is_of(publication: &impl EarlierPublication, identity: &str, attempt: u32) -> bool {
    publication.identity() == identity && publication.attempt() == attempt
}
