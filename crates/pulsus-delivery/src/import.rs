//! An import's state, when it expires, and how it is shown.

use serde::Serialize;

use crate::catalogue::{Attempt, HeldPart, Step, StoredFault, summaries};
use crate::create::{Delivery, ImportId};
use crate::kind::{DataKind, EarlierPublication};
use crate::publish::{is_of, of_scope};

/// How long the lines of a checked import may take to reach every server.
const LOAD_FOR_MS: i64 = 10 * 60 * 1000;

/// Why a delivery does not become its scope's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quarantine {
    /// One that comes after it is published, or a newer manifest registered.
    StaleSequence,
    /// Another delivery has its sequence, or its ID.
    SequenceConflict,
    /// A reason of its kind's own, by its word.
    Own(&'static str),
}

impl Quarantine {
    /// The word for it, in a row and in an answer.
    pub const fn reason(self) -> &'static str {
        match self {
            Quarantine::StaleSequence => "stale_sequence",
            Quarantine::SequenceConflict => "sequence_conflict",
            Quarantine::Own(reason) => reason,
        }
    }

    /// Every reason there is for a delivery of `Kind`.
    fn all<Kind: DataKind>() -> impl Iterator<Item = Quarantine> {
        let own = Kind::OWN_REFUSALS.iter().copied().map(Quarantine::Own);
        [Quarantine::StaleSequence, Quarantine::SequenceConflict]
            .into_iter()
            .chain(own)
    }

    /// What an import row's `quarantine_reason` says.
    fn of_row<Kind: DataKind>(reason: &str) -> Option<Quarantine> {
        let named = || Quarantine::all::<Kind>().find(|why| why.reason() == reason);
        (!reason.is_empty()).then(|| named().unwrap_or(Quarantine::StaleSequence))
    }
}

/// The step that commits an import, or says that it has expired.
pub const COMMIT_STEP: u32 = 1;
/// The step that says what the check of the whole delivery found.
pub const CHECK_STEP: u32 = 2;

pub const COMMITTED: &str = "committed";
pub const EXPIRED: &str = "expired";
pub const VALIDATED: &str = "validated";
pub const FAILED: &str = "failed";
pub const LOAD_FAILED: &str = "load_failed";
pub const REPLAYED: &str = "replayed";

/// What an import's rows say of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportState {
    Receiving,
    Committed,
    Validated,
    /// The check found a fault.
    FailedChecks,
    /// Its lines were not found on every server in time.
    FailedLoad,
    /// Nobody committed it in time.
    Expired,
    /// Refused at its create: it takes no part and no commit.
    QuarantinedAtCreate(Quarantine),
    /// Refused when it was to be published.
    Quarantined(Quarantine),
    Published,
    /// A later delivery of its scope is published.
    Superseded,
}

/// Where an import's publication stands among those of its scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    Newest,
    Replaced,
}

/// What its rows can show of an import that was let through at its create.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sign {
    /// This step, with this outcome.
    Step(u32, &'static str),
    /// The outcome of its last step.
    Last(&'static str),
    /// Its publication.
    Publication(Place),
}

/// What each sign makes of an import that was let through at its create: of
/// these, the first that is there. A publication comes before the later
/// steps, for one server may publish while another gives up.
fn by_sign<Kind: DataKind>() -> impl Iterator<Item = (Sign, ImportState)> {
    let decided = [
        (Sign::Step(COMMIT_STEP, EXPIRED), ImportState::Expired),
        (Sign::Step(CHECK_STEP, FAILED), ImportState::FailedChecks),
        (Sign::Publication(Place::Newest), ImportState::Published),
        (Sign::Publication(Place::Replaced), ImportState::Superseded),
    ];
    let refused = Quarantine::all::<Kind>()
        .map(|why| (Sign::Last(why.reason()), ImportState::Quarantined(why)));
    let under_way = [
        (Sign::Last(LOAD_FAILED), ImportState::FailedLoad),
        (Sign::Last(VALIDATED), ImportState::Validated),
        (Sign::Last(REPLAYED), ImportState::Validated),
        (Sign::Step(COMMIT_STEP, COMMITTED), ImportState::Committed),
    ];
    decided.into_iter().chain(refused).chain(under_way)
}

/// The outcomes of a step after which an import never counts.
pub fn ends<Kind: DataKind>() -> Vec<&'static str> {
    let over = by_sign::<Kind>().filter(|(_, state)| state.is_over());
    let outcomes = over.filter_map(|(sign, _)| match sign {
        Sign::Step(_, outcome) | Sign::Last(outcome) => Some(outcome),
        Sign::Publication(_) => None,
    });
    outcomes.collect()
}

impl ImportState {
    /// `quarantine_reason` is the import row's, empty when it has none;
    /// `steps` are the number and the outcome of each of its steps, by
    /// number; `published` is given when it has a publication.
    pub fn of<Kind: DataKind>(
        quarantine_reason: &str,
        steps: &[(u32, &str)],
        published: Option<Place>,
    ) -> ImportState {
        if let Some(why) = Quarantine::of_row::<Kind>(quarantine_reason) {
            return ImportState::QuarantinedAtCreate(why);
        }
        let is_there = |sign: Sign| match sign {
            Sign::Step(number, outcome) => steps.contains(&(number, outcome)),
            Sign::Last(outcome) => steps.last().is_some_and(|(_, last)| *last == outcome),
            Sign::Publication(place) => published == Some(place),
        };
        by_sign::<Kind>()
            .find(|(sign, _)| is_there(*sign))
            .map_or(ImportState::Receiving, |(_, state)| state)
    }

    /// Its name, and the reason that is shown with it.
    fn shown(self) -> (&'static str, Option<&'static str>) {
        match self {
            ImportState::Receiving => ("receiving", None),
            ImportState::Committed => (COMMITTED, None),
            ImportState::Validated => (VALIDATED, None),
            ImportState::FailedChecks => (FAILED, Some("checks")),
            ImportState::Expired => (FAILED, Some(EXPIRED)),
            ImportState::FailedLoad => (FAILED, Some("load")),
            ImportState::QuarantinedAtCreate(why) | ImportState::Quarantined(why) => {
                ("quarantined", Some(why.reason()))
            }
            ImportState::Published => ("published", None),
            ImportState::Superseded => ("superseded", None),
        }
    }

    pub fn name(self) -> &'static str {
        self.shown().0
    }

    /// Whether the import has parts to show; the others took none in, or
    /// have to be created again.
    pub fn has_parts(self) -> bool {
        !matches!(
            self,
            ImportState::Expired | ImportState::QuarantinedAtCreate(_)
        )
    }

    /// Whether it can never become one that counts, so that nobody needs the
    /// lines. Of a published one, its publications tell.
    fn is_over(self) -> bool {
        match self {
            ImportState::FailedChecks
            | ImportState::Expired
            | ImportState::QuarantinedAtCreate(_)
            | ImportState::Quarantined(_) => true,
            // A failed load can be replayed.
            ImportState::Receiving
            | ImportState::Committed
            | ImportState::Validated
            | ImportState::FailedLoad
            | ImportState::Published
            | ImportState::Superseded => false,
        }
    }

    /// Whether the scope's newest publication has decided it, and is shown.
    fn is_by_scope(self) -> bool {
        matches!(
            self,
            ImportState::QuarantinedAtCreate(_)
                | ImportState::Quarantined(_)
                | ImportState::Published
                | ImportState::Superseded
        )
    }
}

/// Whether an import created at `created_at` has waited too long at `now`,
/// both in Unix milliseconds, and nobody has said so yet.
pub fn due_to_expire<Kind: DataKind>(state: ImportState, created_at: i64, now: i64) -> bool {
    state == ImportState::Receiving && now - created_at >= Kind::OPEN_FOR.as_millis() as i64
}

/// One fault of a delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Failure {
    /// `None` for a fault of the delivery as a whole.
    part: Option<u64>,
    /// 0 for a part's file as a whole.
    row_ordinal: u64,
    column: String,
    check: String,
}

impl Failure {
    fn of(part: Option<u64>, fault: &StoredFault) -> Failure {
        let (row_ordinal, column, check) = fault.clone();
        Failure {
            part,
            row_ordinal,
            column,
            check,
        }
    }
}

/// An import as it is answered: always these fields, in this order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(bound = "")]
pub struct ImportView<Kind: DataKind> {
    import_id: Option<String>,
    state: &'static str,
    rows_per_part: u64,
    parts_held: Vec<u64>,
    reason: Option<&'static str>,
    /// That of the scope's newest publication, in the states that a
    /// publication has decided.
    active_sequence: Option<Vec<u64>>,
    failures: Vec<Failure>,
    failures_total: u64,
    replay_eligible: bool,
    /// What the kind shows beside these.
    #[serde(flatten)]
    own: Kind::Shown,
}

impl<Kind: DataKind> ImportView<Kind> {
    /// `delivery` is what the import's create said, and `parts` are those it
    /// shows, by number.
    pub fn of(
        id: &ImportId,
        delivery: &Delivery<Kind>,
        attempt: &Attempt<Kind>,
        parts: &[HeldPart<Kind>],
    ) -> Self {
        let state = attempt.state();
        let (name, reason) = state.shown();
        let of_parts = parts.iter().flat_map(|held| {
            let faults = held.faults().iter();
            faults.map(|fault| Failure::of(Some(held.part), fault))
        });
        let of_steps = || attempt.steps.iter().flat_map(|step| &step.faults);
        let is_shown_whole = attempt.is_checked() && !parts.iter().any(HeldPart::is_faulty);
        let publications = attempt.publications.as_deref().unwrap_or_default();
        ImportView {
            import_id: Some(id.to_string()),
            state: name,
            rows_per_part: delivery.rows_per_part,
            parts_held: parts.iter().map(|held| held.part).collect(),
            reason,
            active_sequence: active_sequence::<Kind>(publications).filter(|_| state.is_by_scope()),
            failures: of_parts
                .chain(of_steps().map(|fault| Failure::of(None, fault)))
                .collect(),
            failures_total: parts.iter().map(HeldPart::faults_total).sum::<u64>()
                + of_steps().count() as u64,
            replay_eligible: state == ImportState::FailedLoad,
            own: Kind::shown(is_shown_whole.then(|| summaries(parts)).as_deref()),
        }
    }

    /// The answer to another delivery under a held ID: it is no import.
    /// `publications` are those of the scope that it names.
    pub fn conflict(rows_per_part: u64, publications: &[Kind::Publication]) -> Self {
        ImportView {
            import_id: None,
            state: "quarantined",
            rows_per_part,
            parts_held: Vec::new(),
            reason: Some(Quarantine::SequenceConflict.reason()),
            active_sequence: active_sequence::<Kind>(publications),
            failures: Vec::new(),
            failures_total: 0,
            replay_eligible: false,
            own: Kind::shown(None),
        }
    }
}

/// The sequence of a scope's newest publication, the first of these.
fn active_sequence<Kind: DataKind>(publications: &[Kind::Publication]) -> Option<Vec<u64>> {
    let newest = publications.first()?;
    Some(newest.sequence().to_vec())
}

impl<Kind: DataKind> Attempt<Kind> {
    /// Takes the publications of its scope, of all those under its scope key.
    pub fn place_among(&mut self, delivery: &Delivery<Kind>, under_key: &[Kind::Publication]) {
        self.publications = Some(of_scope(under_key, &self.import.source_id, delivery));
    }

    /// Its state. Where that depends on the scope's publications
    /// ([`Self::depends_on_scope`]) they have to be there.
    pub fn state(&self) -> ImportState {
        let steps = self.steps.iter();
        let steps: Vec<(u32, &str)> = steps
            .map(|step| (step.number, step.outcome.as_str()))
            .collect();
        ImportState::of::<Kind>(&self.import.quarantine_reason, &steps, self.place())
    }

    /// Where its publication stands, if it has one.
    fn place(&self) -> Option<Place> {
        let mut publications = self.publications.iter().flatten();
        let newer = publications.position(|one| is_of(one, &self.identity, self.attempt))?;
        Some(match newer {
            0 => Place::Newest,
            _ => Place::Replaced,
        })
    }

    /// Whether the delivery as a whole has been checked.
    fn is_checked(&self) -> bool {
        self.steps.iter().any(|step| step.number == CHECK_STEP)
    }

    /// Whether only the publications of its scope tell its state.
    pub fn depends_on_scope(&self, delivery: &Delivery<Kind>) -> bool {
        let is_good = |step: &Step| step.number == CHECK_STEP && step.outcome == VALIDATED;
        delivery.validates.is_none() && self.steps.iter().any(is_good)
    }

    /// Whether it is shown with the publications of its scope: also where
    /// its state is known without them.
    pub fn is_shown_with_scope(&self, delivery: &Delivery<Kind>) -> bool {
        !self.import.quarantine_reason.is_empty() || self.depends_on_scope(delivery)
    }

    /// Whether its lines have been waited for too long at `now`, in Unix
    /// milliseconds: since its verdict, or since it was last replayed.
    pub fn is_load_overdue(&self, now: i64) -> bool {
        let last = self.steps.last();
        last.is_some_and(|step| now - step.taken_at > LOAD_FOR_MS)
    }

    /// The number of its next step.
    pub fn next_step(&self) -> u32 {
        self.steps.last().map_or(0, |step| step.number) + 1
    }

    pub fn is_due_to_expire(&self, now: i64) -> bool {
        due_to_expire::<Kind>(self.state(), self.import.created_at, now)
    }
}
