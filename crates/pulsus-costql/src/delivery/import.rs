//! An import's state, when it expires, and how it is shown.

use std::collections::BTreeMap;

use serde::Serialize;

use super::catalogue::{Attempt, HeldPart, Step, StoredFault};
use super::publications::Publication;
use super::verdict::sums_of;
use super::{Delivery, ImportId};

/// How long an import may wait for its commit.
const OPEN_FOR_MS: i64 = 60 * 24 * 60 * 60 * 1000;

/// How long the lines of a checked import may take to reach every server.
const LOAD_FOR_MS: i64 = 10 * 60 * 1000;

/// Why a bill does not become its scope's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quarantine {
    /// One that comes after it is published, or a newer manifest registered.
    StaleSequence,
    /// Another delivery has its sequence, or its ID.
    SequenceConflict,
}

impl Quarantine {
    /// The word for it, in a row and in an answer.
    pub const fn reason(self) -> &'static str {
        match self {
            Quarantine::StaleSequence => "stale_sequence",
            Quarantine::SequenceConflict => "sequence_conflict",
        }
    }

    /// What an import row's `quarantine_reason` says.
    fn of_row(reason: &str) -> Option<Quarantine> {
        const CONFLICT: &str = Quarantine::SequenceConflict.reason();
        match reason {
            "" => None,
            CONFLICT => Some(Quarantine::SequenceConflict),
            _ => Some(Quarantine::StaleSequence),
        }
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
    /// A later bill of its scope is published.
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

/// What each sign makes of an import: of these, the first that is there. A
/// publication comes before the later steps, for one server may publish while
/// another gives up.
const BY_SIGN: [(Sign, ImportState); 10] = {
    use Quarantine::{SequenceConflict, StaleSequence};
    [
        (Sign::Step(COMMIT_STEP, EXPIRED), ImportState::Expired),
        (Sign::Step(CHECK_STEP, FAILED), ImportState::FailedChecks),
        (Sign::Publication(Place::Newest), ImportState::Published),
        (Sign::Publication(Place::Replaced), ImportState::Superseded),
        (
            Sign::Last(StaleSequence.reason()),
            ImportState::Quarantined(StaleSequence),
        ),
        (
            Sign::Last(SequenceConflict.reason()),
            ImportState::Quarantined(SequenceConflict),
        ),
        (Sign::Last(LOAD_FAILED), ImportState::FailedLoad),
        (Sign::Last(VALIDATED), ImportState::Validated),
        (Sign::Last(REPLAYED), ImportState::Validated),
        (Sign::Step(COMMIT_STEP, COMMITTED), ImportState::Committed),
    ]
};

impl ImportState {
    /// `quarantine_reason` is the import row's, empty when it has none;
    /// `steps` are the number and the outcome of each of its steps, by
    /// number; `published` is given when it has a publication.
    pub fn of(
        quarantine_reason: &str,
        steps: &[(u32, &str)],
        published: Option<Place>,
    ) -> ImportState {
        if let Some(why) = Quarantine::of_row(quarantine_reason) {
            return ImportState::QuarantinedAtCreate(why);
        }
        let is_there = |sign: Sign| match sign {
            Sign::Step(number, outcome) => steps.contains(&(number, outcome)),
            Sign::Last(outcome) => steps.last().is_some_and(|(_, last)| *last == outcome),
            Sign::Publication(place) => published == Some(place),
        };
        BY_SIGN
            .into_iter()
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
pub fn due_to_expire(state: ImportState, created_at: i64, now: i64) -> bool {
    state == ImportState::Receiving && now - created_at >= OPEN_FOR_MS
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
pub struct ImportView {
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
    /// The sums of its lines, by currency and by name, once it has been
    /// checked and no part has a fault.
    control_totals: Option<BTreeMap<String, BTreeMap<&'static str, String>>>,
}

impl ImportView {
    /// `delivery` is what the import's create said, and `parts` are those it
    /// shows, by number.
    pub fn of(
        id: &ImportId,
        delivery: &Delivery,
        attempt: &Attempt,
        parts: &[HeldPart],
    ) -> ImportView {
        let state = attempt.state();
        let (name, reason) = state.shown();
        let of_parts = parts.iter().flat_map(|held| {
            let faults = held.faults().iter();
            faults.map(|fault| Failure::of(Some(held.part), fault))
        });
        let of_steps = || attempt.steps.iter().flat_map(|step| &step.faults);
        let has_sums = attempt.is_checked() && !parts.iter().any(HeldPart::is_faulty);
        let publications = attempt.publications.as_deref().unwrap_or_default();
        ImportView {
            import_id: Some(id.to_string()),
            state: name,
            rows_per_part: delivery.rows_per_part,
            parts_held: parts.iter().map(|held| held.part).collect(),
            reason,
            active_sequence: active_sequence(publications).filter(|_| state.is_by_scope()),
            failures: of_parts
                .chain(of_steps().map(|fault| Failure::of(None, fault)))
                .collect(),
            failures_total: parts.iter().map(HeldPart::faults_total).sum::<u64>()
                + of_steps().count() as u64,
            replay_eligible: state == ImportState::FailedLoad,
            control_totals: has_sums.then(|| sums_of(parts).shown(&delivery.sums)),
        }
    }

    /// The answer to another delivery under a held ID: it is no import.
    /// `publications` are those of the scope that it names.
    pub fn conflict(rows_per_part: u64, publications: &[Publication]) -> ImportView {
        ImportView {
            import_id: None,
            state: "quarantined",
            rows_per_part,
            parts_held: Vec::new(),
            reason: Some(Quarantine::SequenceConflict.reason()),
            active_sequence: active_sequence(publications),
            failures: Vec::new(),
            failures_total: 0,
            replay_eligible: false,
            control_totals: None,
        }
    }
}

/// The sequence of a scope's newest publication, the first of these.
fn active_sequence(publications: &[Publication]) -> Option<Vec<u64>> {
    publications.first().map(|newest| newest.sequence.clone())
}

impl Attempt {
    /// Its state. Where that depends on the scope's publications
    /// ([`Self::depends_on_scope`]) they have to be there.
    pub fn state(&self) -> ImportState {
        let steps = self.steps.iter();
        let steps: Vec<(u32, &str)> = steps
            .map(|step| (step.number, step.outcome.as_str()))
            .collect();
        ImportState::of(&self.import.quarantine_reason, &steps, self.place())
    }

    /// Where its publication stands, if it has one.
    fn place(&self) -> Option<Place> {
        let mut publications = self.publications.iter().flatten();
        let newer = publications.position(|one| one.is_of(&self.identity, self.attempt))?;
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
    pub fn depends_on_scope(&self, delivery: &Delivery) -> bool {
        let is_good = |step: &Step| step.number == CHECK_STEP && step.outcome == VALIDATED;
        delivery.validates.is_none() && self.steps.iter().any(is_good)
    }

    /// Whether it is shown with the publications of its scope: also where
    /// its state is known without them.
    pub fn is_shown_with_scope(&self, delivery: &Delivery) -> bool {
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
        due_to_expire(self.state(), self.import.created_at, now)
    }
}

#[cfg(test)]
mod tests {
    use super::super::catalogue::Import;
    use super::super::publish::Dates;
    use super::super::totals::{Totals, TotalsRow};
    use super::*;

    const HASH: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";

    fn attempt(quarantine_reason: &str, steps: &[(u32, &str, &[StoredFault])]) -> Attempt {
        let steps = steps.iter();
        Attempt {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt: 1,
            import: Import {
                source_id: "gcp-main".to_owned(),
                content_hash: HASH.to_owned(),
                content: String::new(),
                quarantine_reason: quarantine_reason.to_owned(),
                account_scope: Vec::new(),
                created_at: 1,
            },
            steps: steps
                .map(|(number, outcome, faults)| Step {
                    number: *number,
                    outcome: (*outcome).to_owned(),
                    faults: faults.to_vec(),
                    taken_at: 1,
                })
                .collect(),
            publications: None,
        }
    }

    fn shown(attempt: &Attempt, parts: &[HeldPart]) -> String {
        let id = ImportId {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt: 1,
        };
        let create = format!(
            r#"{{"delivery_id":"d1","dataset":"CostAndUsage","scope":["A"],"correction_style":"replacement","sequence":[1],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":1000,"part_count":3,"row_count":3000,"content_hash":"{HASH}","control_totals":{{}}}}"#
        );
        let delivery = crate::bill::delivery(create.as_bytes()).expect("accepted");
        let view = ImportView::of(&id, &delivery, attempt, parts);
        serde_json::to_string(&view).expect("JSON")
    }

    /// An import as it is answered, where these fields differ between them.
    fn expected(state: &str, held: &str, reason: &str, failures: &str, sums: &str) -> String {
        beside_others(state, held, reason, "null", failures, sums)
    }

    /// The same with its scope's `active_sequence`.
    fn beside_others(
        state: &str,
        held: &str,
        reason: &str,
        active: &str,
        failures: &str,
        sums: &str,
    ) -> String {
        let eligible = reason == "\"load\"";
        format!(
            r#"{{"import_id":"40c89f1246805bcf90c313cc3fb2e958-1","state":"{state}","rows_per_part":1000,"parts_held":{held},"reason":{reason},"active_sequence":{active},{failures},"replay_eligible":{eligible},"control_totals":{sums}}}"#
        )
    }

    /// A publication of the scope: the import's own, or another's.
    fn publication(epoch: u64, is_own: bool, sequence: &[u64]) -> Publication {
        let identity = match is_own {
            true => "40c89f1246805bcf90c313cc3fb2e958",
            false => "887ff0a44532cd7d975aaec567820c35",
        };
        Publication {
            epoch,
            identity: identity.to_owned(),
            attempt: 1,
            mapping_version: 1,
            sequence: sequence.to_vec(),
            arrived_at: 1,
            dates: Dates::NONE,
        }
    }

    fn fault(row_ordinal: u64, column: &str, check: &str) -> StoredFault {
        (row_ordinal, column.to_owned(), check.to_owned())
    }

    fn sums(currency: &str, billed: i128, effective: i128) -> Vec<TotalsRow> {
        let mut totals = Totals::default();
        totals.add(
            currency,
            [billed, effective].map(arrow_buffer::i256::from_i128),
        );
        totals.rows()
    }

    fn with_faults(part: u64, faults: Vec<StoredFault>, faults_total: u64) -> HeldPart {
        HeldPart::confirmed(part, Vec::new(), faults, faults_total)
    }

    /// T3; T1 of the third part; T4 of the fourth.
    #[test]
    fn the_state_of_an_import() {
        // -0.5 and 90 in one part, 90 and nothing in the next.
        let good = [
            HeldPart::confirmed(
                1,
                sums("GBP", -500_000_000_000, 90_000_000_000_000),
                vec![],
                0,
            ),
            HeldPart::confirmed(2, sums("EUR", 1, 0), vec![], 0),
            HeldPart::confirmed(3, sums("GBP", 0, 1), vec![], 0),
        ];
        let all = "[1,2,3]";
        let none = r#""failures":[],"failures_total":0"#;
        let good_sums = r#"{"EUR":{"billed":"0.000000000001","effective":"0.000000000000"},"GBP":{"billed":"-0.500000000000","effective":"90.000000000001"}}"#;
        let of_the_whole = [fault(0, "BilledCost", "control_totals")];
        let (commit, validated) = ((1, "committed", &[][..]), (2, "validated", &[][..]));
        let failed = (2, "failed", &of_the_whole[..]);
        let first_failed = (2, "failed", &[][..]);
        for (quarantine_reason, steps, parts, answer) in [
            (
                "",
                &[][..],
                &good[..2],
                expected("receiving", "[1,2]", "null", none, "null"),
            ),
            (
                "",
                &[commit],
                &good,
                expected("committed", all, "null", none, "null"),
            ),
            (
                "",
                &[commit, validated],
                &good,
                expected("validated", all, "null", none, good_sums),
            ),
            (
                "",
                &[commit, failed],
                &good,
                expected(
                    "failed",
                    all,
                    "\"checks\"",
                    r#""failures":[{"part":null,"row_ordinal":0,"column":"BilledCost","check":"control_totals"}],"failures_total":1"#,
                    good_sums,
                ),
            ),
            (
                "",
                &[commit, validated],
                &[],
                expected("validated", "[]", "null", none, "{}"),
            ),
            (
                "",
                &[(1, "expired", &[][..])],
                &[],
                expected("failed", "[]", "\"expired\"", none, "null"),
            ),
            (
                "stale_sequence",
                &[],
                &[],
                expected("quarantined", "[]", "\"stale_sequence\"", none, "null"),
            ),
            (
                "stale_sequence",
                &[(1, "expired", &[][..])],
                &[],
                expected("quarantined", "[]", "\"stale_sequence\"", none, "null"),
            ),
        ] {
            let attempt = attempt(quarantine_reason, steps);
            assert_eq!(shown(&attempt, parts), answer, "{quarantine_reason:?}");
        }

        // What a later step and the scope's publications make of it.
        let load_failed = (3, "load_failed", &[][..]);
        let replayed = (4, "replayed", &[][..]);
        let failed_again = (5, "load_failed", &[][..]);
        let stale = (3, "stale_sequence", &[][..]);
        let conflict = (3, "sequence_conflict", &[][..]);
        let (own, other) = (publication(4, true, &[2]), publication(3, false, &[1]));
        let newer = publication(5, false, &[3]);
        let replaced = [newer.clone(), own.clone(), other.clone()];
        let beside_other = [own.clone(), other.clone()];
        let (newer, other) = ([newer], [other]);
        for (steps, publications, state, reason, active) in [
            (
                &[commit, validated][..],
                &beside_other[..],
                "published",
                "null",
                "[2]",
            ),
            (&[commit, validated], &replaced, "superseded", "null", "[3]"),
            // One server published while another said this.
            (
                &[commit, validated, load_failed],
                &[own],
                "published",
                "null",
                "[2]",
            ),
            (
                &[commit, validated, load_failed],
                &replaced,
                "superseded",
                "null",
                "[3]",
            ),
            (
                &[commit, validated, stale],
                &newer,
                "quarantined",
                "\"stale_sequence\"",
                "[3]",
            ),
            (
                &[
                    commit,
                    validated,
                    load_failed,
                    replayed,
                    (5, "stale_sequence", &[]),
                ],
                &newer,
                "quarantined",
                "\"stale_sequence\"",
                "[3]",
            ),
            (
                &[commit, validated, conflict],
                &[publication(3, false, &[1])],
                "quarantined",
                "\"sequence_conflict\"",
                "[1]",
            ),
            // Its manifest was not the newest, and nothing is published.
            (
                &[commit, validated, stale],
                &[],
                "quarantined",
                "\"stale_sequence\"",
                "null",
            ),
            // Nobody names a sequence here.
            (
                &[commit, validated, stale],
                &[publication(3, false, &[])],
                "quarantined",
                "\"stale_sequence\"",
                "[]",
            ),
            (
                &[commit, validated, load_failed],
                &other,
                "failed",
                "\"load\"",
                "null",
            ),
            (
                &[commit, validated, load_failed, replayed],
                &other,
                "validated",
                "null",
                "null",
            ),
            (
                &[commit, validated, load_failed, replayed, failed_again],
                &[],
                "failed",
                "\"load\"",
                "null",
            ),
            (&[commit, validated], &other, "validated", "null", "null"),
        ] {
            let mut attempt = attempt("", steps);
            attempt.publications = Some(publications.to_vec());
            assert_eq!(
                shown(&attempt, &good),
                beside_others(state, all, reason, active, none, good_sums),
                "{steps:?}, {publications:?}"
            );
        }
        for (reason, publications, active) in [
            ("stale_sequence", &[publication(3, false, &[1])][..], "[1]"),
            (
                "sequence_conflict",
                &[publication(3, false, &[1, 2])],
                "[1,2]",
            ),
            ("stale_sequence", &[], "null"),
        ] {
            let mut attempt = attempt(reason, &[]);
            attempt.publications = Some(publications.to_vec());
            let text = format!("\"{reason}\"");
            assert_eq!(
                shown(&attempt, &[]),
                beside_others("quarantined", "[]", &text, active, none, "null")
            );
        }

        // A part with a fault: no sums, in any state.
        let of_files = [
            good[0].clone(),
            with_faults(2, vec![fault(0, "BillingCurrency", "missing_column")], 1),
            with_faults(3, vec![fault(0, "x", "column_type")], 1),
        ];
        let failures = r#""failures":[{"part":2,"row_ordinal":0,"column":"BillingCurrency","check":"missing_column"},{"part":3,"row_ordinal":0,"column":"x","check":"column_type"}],"failures_total":2"#;
        for (steps, state, reason) in [
            (&[][..], "receiving", "null"),
            (&[commit, first_failed], "failed", "\"checks\""),
        ] {
            assert_eq!(
                shown(&attempt("", steps), &of_files),
                expected(state, all, reason, failures, "null")
            );
        }
        // Of more than a thousand faults the first thousand are there.
        let first = (1..=1000).map(|row| fault(row, "BilledCost", "not_null"));
        let many = [with_faults(1, first.collect(), 1001)];
        let answer = shown(&attempt("", &[commit, first_failed]), &many);
        assert_eq!(answer.matches(r#"{"part":1,"#).count(), 1000);
        assert!(answer.contains(r#""failures_total":1001,"#), "{answer}");

        for (publications, active) in [
            (&[][..], "null"),
            (&[publication(3, false, &[1, 2])], "[1,2]"),
        ] {
            let conflict = ImportView::conflict(1000, publications);
            assert_eq!(
                serde_json::to_string(&conflict).expect("JSON"),
                format!(
                    r#"{{"import_id":null,"state":"quarantined","rows_per_part":1000,"parts_held":[],"reason":"sequence_conflict","active_sequence":{active},"failures":[],"failures_total":0,"replay_eligible":false,"control_totals":null}}"#
                )
            );
        }
    }

    #[test]
    fn when_an_import_expires() {
        const CREATED: i64 = 1_794_819_600_000;
        const SIXTY_DAYS: i64 = 5_184_000_000;
        for (state, waited, due) in [
            (ImportState::Receiving, SIXTY_DAYS - 1, false),
            (ImportState::Receiving, SIXTY_DAYS, true),
            (ImportState::Receiving, 10 * SIXTY_DAYS, true),
            (ImportState::Expired, SIXTY_DAYS, false),
            (ImportState::Committed, SIXTY_DAYS, false),
            (ImportState::Validated, SIXTY_DAYS, false),
            (ImportState::FailedChecks, SIXTY_DAYS, false),
            (
                ImportState::QuarantinedAtCreate(Quarantine::StaleSequence),
                SIXTY_DAYS,
                false,
            ),
            (ImportState::FailedLoad, SIXTY_DAYS, false),
            (ImportState::Published, SIXTY_DAYS, false),
        ] {
            let found = due_to_expire(state, CREATED, CREATED + waited);
            assert_eq!(found, due, "{state:?}, {waited}");
        }
    }
}
