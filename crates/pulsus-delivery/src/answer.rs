//! What a create, a part, a commit and a replay are answered, from what
//! stands and what came.

use pulsus_catalogue::claim::ClaimError;

use crate::catalogue::{Attempt, HeldPart};
use crate::create::{Delivery, ImportId, PartRows, are_all_parts, is_hex};
use crate::errors::{DeliveryError, not_readable};
use crate::fields::Refusal;
use crate::import::{ImportState, LOAD_FAILED, Quarantine};
use crate::kind::DataKind;
use crate::publish::Contender;
use crate::sources::NewestManifest;

/// What the catalogue says of the source that a delivery names.
#[derive(Debug, Clone, PartialEq)]
pub struct Registered<Kind: DataKind> {
    /// `None` when there is no such source.
    pub registration: Option<Kind::Registration>,
    /// The newest mapping version; `None` when there is none.
    pub newest: Option<u64>,
    /// The manifest of the version the delivery names, when it is there.
    pub named: Option<Kind::Manifest>,
}

impl<Kind: DataKind> Registered<Kind> {
    pub fn read(found: &NewestManifest) -> Result<Self, ClaimError> {
        let registration = found.registration();
        let registration = registration.map(|content| Kind::registration(content.as_bytes()));
        let named = found.named_manifest().map(stored_manifest::<Kind>);
        Ok(Registered {
            registration: registration.transpose().map_err(not_readable)?,
            newest: found.newest_version(),
            named: named.transpose()?,
        })
    }

    /// The manifest that `delivery` is held against: a validation brings its
    /// own and asks for none that is registered.
    fn manifest_of<'a>(&'a self, delivery: &'a Delivery<Kind>) -> Option<&'a Kind::Manifest> {
        match &delivery.validates {
            Some(inline) => Some(&inline.manifest),
            None => self.named.as_ref(),
        }
    }

    /// What the row of `delivery`'s import keeps of its source; nothing when
    /// there is none.
    pub fn kept(&self, delivery: &Delivery<Kind>) -> Vec<String> {
        match (&self.registration, self.manifest_of(delivery)) {
            (Some(registration), Some(manifest)) => Kind::registered(registration, manifest),
            _ => Vec::new(),
        }
    }
}

/// A manifest that was accepted once.
pub fn stored_manifest<Kind: DataKind>(content: &str) -> Result<Kind::Manifest, ClaimError> {
    Kind::manifest(content.as_bytes()).map_err(not_readable)
}

/// A delivery whose create has come.
#[derive(Debug, Clone, Copy)]
pub struct Sent<'a, Kind: DataKind> {
    pub delivery: &'a Delivery<Kind>,
    pub source_id: &'a str,
    /// Its import's.
    pub identity: &'a str,
    /// Unix milliseconds.
    pub created_at: i64,
}

/// What to do with a create.
#[derive(Debug, Clone, PartialEq)]
pub enum CreateImport<'a, Kind: DataKind> {
    /// Held already: 200, this import as it stands.
    Again(&'a Attempt<Kind>),
    /// Another delivery under a held ID: 409, no import.
    Conflict,
    /// New, and what is registered is not known yet.
    LookUp,
    /// New and as its manifest says, and the publications under its scope
    /// key are not known yet.
    ReadScope,
    /// New: an import of its own, quarantined when a reason is given.
    Claim {
        attempt: u32,
        quarantine: Option<Quarantine>,
        /// What its row keeps of the source.
        registered: Vec<String>,
    },
}

/// Whether `sent` is another delivery than the one that `held` was created
/// for.
fn is_another<Kind: DataKind>(
    held: &Attempt<Kind>,
    sent: &Delivery<Kind>,
) -> Result<bool, DeliveryError> {
    if held.import.content_hash != sent.content_hash {
        return Ok(true);
    }
    // What a validation is has its identity from its content.
    Ok(sent.validates.is_none() && !Kind::same_delivery(&held.delivery()?, sent))
}

/// `newest` is the newest attempt of the delivery's identity; `source` and
/// `under_key`, every publication under its scope key, are asked for only
/// when the delivery turns out to be new.
pub fn create_import<'a, Kind: DataKind>(
    sent: &Sent<'_, Kind>,
    newest: Option<&'a Attempt<Kind>>,
    source: Option<&Registered<Kind>>,
    under_key: Option<&[Kind::Publication]>,
) -> Result<CreateImport<'a, Kind>, DeliveryError> {
    let Sent {
        delivery,
        source_id,
        identity,
        created_at,
    } = *sent;
    if let Some(held) = newest {
        if is_another(held, delivery)? {
            return Ok(CreateImport::Conflict);
        }
        if held.state() != ImportState::Expired {
            return Ok(CreateImport::Again(held));
        }
    }
    let Some(source) = source else {
        return Ok(CreateImport::LookUp);
    };
    let Some(registration) = &source.registration else {
        return Err(DeliveryError::NoSource(source_id.to_owned()));
    };
    let Some(manifest) = source.manifest_of(delivery) else {
        let must = format!("version {} is not registered", delivery.mapping_version);
        return Err(Refusal::new("mapping_version", must).into());
    };
    Kind::against(delivery, registration, manifest, created_at)?;
    let attempt = newest.map_or(0, |held| held.attempt) + 1;
    let contender = Contender {
        source_id,
        delivery,
        created_at,
        identity,
        attempt,
    };
    // A validation is never compared with what is published.
    let quarantine = match (&delivery.validates, under_key) {
        (Some(_), _) => None,
        (None, None) => return Ok(CreateImport::ReadScope),
        (None, Some(under_key)) => Kind::may_publish(source.newest, under_key, &contender).err(),
    };
    Ok(CreateImport::Claim {
        attempt,
        quarantine,
        registered: source.kept(delivery),
    })
}

/// The status of a create that was not held.
pub fn created_status(state: ImportState) -> u16 {
    match state {
        ImportState::Receiving => 201,
        _ => 409,
    }
}

/// The SHA-256 a part's header gives.
pub fn part_sha256(sent: &[&[u8]]) -> Result<String, Refusal> {
    let text = match sent {
        [only] => std::str::from_utf8(only).unwrap_or_default(),
        _ => "",
    };
    match is_hex(text, 64) {
        true => Ok(text.to_owned()),
        false => Err(Refusal::new(PART_SHA256, "must be 64 lowercase hex digits")),
    }
}

/// The header that holds the SHA-256 of a part's body.
pub const PART_SHA256: &str = "X-Pulsus-Part-SHA256";

/// Whether a part may come, before a byte of it is read: the lines it has to
/// hold.
pub fn may_send_part<Kind: DataKind>(
    id: &ImportId,
    state: ImportState,
    delivery: &Delivery<Kind>,
    part: &str,
) -> Result<(u64, PartRows), DeliveryError> {
    let named = part
        .parse::<u64>()
        .ok()
        .filter(|number| number.to_string() == part);
    let Some((part, rows)) = named.and_then(|part| Some((part, delivery.rows_of(part)?))) else {
        let must = match delivery.part_count {
            0 => "this import has no parts".to_owned(),
            count => format!("must be 1 to {count}"),
        };
        return Err(Refusal::new("part", must).into());
    };
    may_go_on(id, state)?;
    Ok((part, rows))
}

/// Whether anything more can become of an import.
fn may_go_on(id: &ImportId, state: ImportState) -> Result<(), DeliveryError> {
    let import = || id.to_string();
    match state {
        ImportState::QuarantinedAtCreate(_) => Err(DeliveryError::Quarantined { import: import() }),
        ImportState::Expired => Err(DeliveryError::Expired { import: import() }),
        _ => Ok(()),
    }
}

/// What to do with a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitImport {
    /// The parts that are held are not known yet.
    ReadParts,
    /// Every part is held: its step is to be claimed.
    Claim,
    /// Committed, now or before: 202, the import as it stands.
    Stands,
}

/// `held` are the parts of the import, by number; they are asked for only
/// when the import can be committed, or has been.
pub fn commit_import<Kind: DataKind>(
    id: &ImportId,
    state: ImportState,
    delivery: &Delivery<Kind>,
    held: Option<&[HeldPart<Kind>]>,
) -> Result<CommitImport, DeliveryError> {
    may_go_on(id, state)?;
    let Some(held) = held else {
        return Ok(CommitImport::ReadParts);
    };
    if state != ImportState::Receiving {
        return Ok(CommitImport::Stands);
    }
    let numbers = held.iter().map(|held| held.part);
    if are_all_parts(numbers.clone(), delivery.part_count) {
        return Ok(CommitImport::Claim);
    }
    Err(DeliveryError::PartsMissing {
        count: delivery.part_count - held.len() as u64,
        numbers: missing(numbers, delivery.part_count),
        of: delivery.part_count,
    })
}

/// What to do with a replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayImport {
    /// Its load has failed: this step, `replayed`, is to be claimed.
    Claim { step: u32 },
    /// Replayed already, or past it: 202, the import as it stands.
    Stands,
}

/// What a replay of `attempt` does, once the publications of its scope are
/// read where its state depends on them.
pub fn replay_import<Kind: DataKind>(
    id: &ImportId,
    attempt: &Attempt<Kind>,
) -> Result<ReplayImport, DeliveryError> {
    let state = attempt.state();
    if state == ImportState::FailedLoad {
        let step = attempt.next_step();
        return Ok(ReplayImport::Claim { step });
    }
    match attempt.steps.iter().any(|step| step.outcome == LOAD_FAILED) {
        true => Ok(ReplayImport::Stands),
        false => Err(DeliveryError::NotReplayable {
            import: id.to_string(),
            state: state.name(),
        }),
    }
}

/// How many missing parts a commit is told the numbers of.
const MISSING_NAMED: usize = 1000;

/// The first numbers up to `part_count` that are not in `held`, from the
/// gaps between those that are.
fn missing(held: impl Iterator<Item = u64>, part_count: u64) -> Vec<u64> {
    let mut from = 1;
    let gaps = held.chain([part_count + 1]).flat_map(|held| {
        let gap = from..held;
        from = held + 1;
        gap
    });
    gaps.take(MISSING_NAMED).collect()
}

/// What to do with a part whose body has arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceivePart {
    /// Held already with this content: 200.
    Held,
    /// Its lines are to be stored, and then its row claimed.
    Store,
}

/// `declared` is the header's SHA-256, `arrived` the body's, and `held` that
/// of the part that stands.
pub fn receive_part(
    part: u64,
    declared: &str,
    arrived: &str,
    held: Option<&str>,
) -> Result<ReceivePart, DeliveryError> {
    if arrived != declared {
        let is = format!("the body's SHA-256 is {arrived}");
        return Err(Refusal::new(PART_SHA256, is).into());
    }
    match held {
        None => Ok(ReceivePart::Store),
        Some(held) if held == arrived => Ok(ReceivePart::Held),
        Some(_) => Err(DeliveryError::OtherPart(part)),
    }
}
