//! What a create, a part, a commit and a replay are answered, from what
//! stands and what came.

use super::catalogue::{Attempt, HeldPart};
use super::import::{ImportState, LOAD_FAILED, Quarantine};
use super::publications::Publication;
use super::publish::{Candidate, may_publish};
use super::{Delivery, ImportId, ManifestTerms, PartRows, are_all_parts, is_hex};
use crate::errors::CostError;
use crate::fields::Refusal;

/// What the catalogue says of the source a new delivery names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registered {
    /// The accounts that the source's registration names; `None` when there
    /// is no such source.
    pub account_scope: Option<Vec<String>>,
    /// The newest mapping version; `None` when there is none.
    pub newest: Option<u64>,
    /// The manifest of the version the delivery names, when it is there.
    pub named: Option<ManifestTerms>,
}

/// A delivery whose create has come.
#[derive(Debug, Clone, Copy)]
pub struct Sent<'a> {
    pub delivery: &'a Delivery,
    pub source_id: &'a str,
    /// Its import's.
    pub identity: &'a str,
    /// Unix milliseconds.
    pub created_at: i64,
}

/// What to do with a create.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateImport<'a> {
    /// Held already: 200, this import as it stands.
    Again(&'a Attempt),
    /// Another delivery under a held ID: 409, no import.
    Conflict,
    /// New, and what is registered is not known yet.
    LookUp,
    /// New and as its manifest says, and the publications of its scope are
    /// not known yet.
    ReadScope,
    /// New: an import of its own, quarantined when a reason is given.
    Claim {
        attempt: u32,
        quarantine: Option<Quarantine>,
        account_scope: &'a [String],
    },
}

/// `newest` is the newest attempt of the delivery's identity; `registered`
/// and `scope`, every publication of its scope, are asked for only when the
/// delivery turns out to be new.
pub fn create_import<'a>(
    sent: &Sent<'_>,
    newest: Option<&'a Attempt>,
    registered: Option<&'a Registered>,
    scope: Option<&[Publication]>,
) -> Result<CreateImport<'a>, CostError> {
    let Sent {
        delivery,
        source_id,
        identity,
        created_at,
    } = *sent;
    if let Some(held) = newest {
        if held.import.content_hash != delivery.content_hash {
            return Ok(CreateImport::Conflict);
        }
        if held.state() != ImportState::Expired {
            return Ok(CreateImport::Again(held));
        }
    }
    let Some(registered) = registered else {
        return Ok(CreateImport::LookUp);
    };
    let Some(account_scope) = &registered.account_scope else {
        return Err(CostError::NoSource(source_id.to_owned()));
    };
    // A validation brings its manifest and asks for none that is registered.
    let terms = match &delivery.validates {
        Some(manifest) => Some(&manifest.terms),
        None => registered.named.as_ref(),
    };
    let Some(terms) = terms else {
        let must = format!("version {} is not registered", delivery.mapping_version);
        return Err(Refusal::new("mapping_version", must).into());
    };
    delivery.against(terms)?;
    let attempt = newest.map_or(0, |held| held.attempt) + 1;
    let candidate = Candidate {
        mapping_version: delivery.mapping_version,
        sequence: &delivery.sequence,
        created_at,
        identity,
        attempt,
    };
    // Nor is it ever compared with what is published.
    let quarantine = match (&delivery.validates, scope) {
        (Some(_), _) => None,
        (None, None) => return Ok(CreateImport::ReadScope),
        (None, Some(scope)) => may_publish(registered.newest, scope.first(), &candidate).err(),
    };
    Ok(CreateImport::Claim {
        attempt,
        quarantine,
        account_scope,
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
pub fn may_send_part(
    id: &ImportId,
    state: ImportState,
    delivery: &Delivery,
    part: &str,
) -> Result<(u64, PartRows), CostError> {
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
fn may_go_on(id: &ImportId, state: ImportState) -> Result<(), CostError> {
    let import = || id.to_string();
    match state {
        ImportState::QuarantinedAtCreate(_) => Err(CostError::Quarantined { import: import() }),
        ImportState::Expired => Err(CostError::Expired { import: import() }),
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
pub fn commit_import(
    id: &ImportId,
    state: ImportState,
    delivery: &Delivery,
    held: Option<&[HeldPart]>,
) -> Result<CommitImport, CostError> {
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
    Err(CostError::PartsMissing {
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
pub fn replay_import(id: &ImportId, attempt: &Attempt) -> Result<ReplayImport, CostError> {
    let state = attempt.state();
    if state == ImportState::FailedLoad {
        let step = attempt.next_step();
        return Ok(ReplayImport::Claim { step });
    }
    match attempt.steps.iter().any(|step| step.outcome == LOAD_FAILED) {
        true => Ok(ReplayImport::Stands),
        false => Err(CostError::NotReplayable {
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
) -> Result<ReceivePart, CostError> {
    if arrived != declared {
        let is = format!("the body's SHA-256 is {arrived}");
        return Err(Refusal::new(PART_SHA256, is).into());
    }
    match held {
        None => Ok(ReceivePart::Store),
        Some(held) if held == arrived => Ok(ReceivePart::Held),
        Some(_) => Err(CostError::OtherPart(part)),
    }
}

#[cfg(test)]
mod tests {
    use super::super::InlineManifest;
    use super::super::catalogue::{Import, Step};
    use super::super::publish::Dates;
    use super::*;

    const HASH: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";
    const OTHER_HASH: &str = "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2";

    const QUARANTINED: ImportState = ImportState::QuarantinedAtCreate(Quarantine::StaleSequence);

    fn create(mapping_version: u64, content_hash: &str) -> Delivery {
        let body = format!(
            r#"{{"delivery_id":"d1","dataset":"CostAndUsage","scope":["A"],"correction_style":"replacement","sequence":[1,2],"mapping_version":{mapping_version},"focus_version":"1.5","format":"parquet","rows_per_part":2,"part_count":3,"row_count":5,"content_hash":"{content_hash}","control_totals":{{}}}}"#
        );
        crate::bill::delivery(body.as_bytes()).expect("accepted")
    }

    fn terms(mapping_version: u64) -> ManifestTerms {
        ManifestTerms {
            mapping_version,
            sha256: "m".to_owned(),
            focus_version: "1.5".to_owned(),
            scope_keys: Some(1),
            sequence_elements: 2,
        }
    }

    fn held(attempt: u32, content_hash: &str, reason: &str, steps: &[(u32, &str)]) -> Attempt {
        Attempt {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt,
            import: Import {
                source_id: "gcp-main".to_owned(),
                content_hash: content_hash.to_owned(),
                content: String::new(),
                quarantine_reason: reason.to_owned(),
                account_scope: Vec::new(),
                created_at: 1,
            },
            steps: steps
                .iter()
                .map(|(number, outcome)| Step {
                    number: *number,
                    outcome: (*outcome).to_owned(),
                    faults: Vec::new(),
                    taken_at: 1,
                })
                .collect(),
            publications: None,
        }
    }

    fn arriving(delivery: &Delivery) -> Sent<'_> {
        Sent {
            delivery,
            source_id: "gcp-main",
            identity: "40c89f1246805bcf90c313cc3fb2e958",
            created_at: 2,
        }
    }

    fn published(identity: &str, sequence: &[u64]) -> Publication {
        Publication {
            epoch: 11,
            identity: identity.to_owned(),
            attempt: 1,
            mapping_version: 1,
            sequence: sequence.to_vec(),
            arrived_at: 1,
            dates: Dates::NONE,
        }
    }

    fn text<Answer: std::fmt::Debug>(answer: Result<Answer, CostError>) -> String {
        match answer {
            Ok(answer) => format!("{answer:?}"),
            Err(refused) => format!("{} {}", refused.answer().status, refused.text()),
        }
    }

    /// T4, the create: the cases by their numbers in the plan.
    #[test]
    fn what_a_create_answers() {
        // The newest version, and whether the one that is named is there.
        let registered = |newest, named: Option<u64>| Registered {
            account_scope: Some(vec!["A".to_owned()]),
            newest,
            named: named.map(terms),
        };
        let unknown = Registered {
            account_scope: None,
            newest: None,
            named: None,
        };
        let sent = create(1, HASH);
        let (none, stale) = ("None", "Some(StaleSequence)");
        let conflict = "Some(SequenceConflict)";
        let claim = |attempt, reason: &str| {
            format!(
                "Claim {{ attempt: {attempt}, quarantine: {reason}, \
                 account_scope: [\"A\"] }}"
            )
        };
        let expired = || held(1, HASH, "", &[(1, "expired")]);
        let mut of_other_form = create(1, HASH);
        of_other_form.sequence.push(3);
        let not_as_named =
            "400 sequence: must have 2 elements, the manifest's sequence_elements".to_owned();
        let mut validation = create(1, HASH);
        validation.validates = Some(InlineManifest {
            terms: terms(1),
            content: String::new(),
        });

        for (case, sent, newest, registered, answer) in [
            ("C1, asked first", &sent, None, None, "LookUp".to_owned()),
            (
                "C1",
                &sent,
                None,
                Some(registered(Some(1), Some(1))),
                claim(1, none),
            ),
            (
                "C2",
                &sent,
                Some(held(1, HASH, "", &[])),
                Some(registered(Some(2), Some(1))),
                "Again".to_owned(),
            ),
            (
                "C2, committed",
                &sent,
                Some(held(1, HASH, "", &[(1, "committed")])),
                None,
                "Again".to_owned(),
            ),
            (
                "C3",
                &sent,
                Some(held(1, OTHER_HASH, "", &[])),
                None,
                "Conflict".to_owned(),
            ),
            (
                "C4",
                &sent,
                None,
                Some(registered(Some(2), Some(1))),
                claim(1, stale),
            ),
            (
                "C5",
                &sent,
                Some(held(1, HASH, "stale_sequence", &[])),
                None,
                "Again".to_owned(),
            ),
            (
                "C6, above the newest",
                &sent,
                None,
                Some(registered(Some(0), None)),
                "400 mapping_version: version 1 is not registered".to_owned(),
            ),
            (
                "C6, below it",
                &sent,
                None,
                Some(registered(Some(2), None)),
                "400 mapping_version: version 1 is not registered".to_owned(),
            ),
            (
                "C7",
                &of_other_form,
                None,
                Some(registered(Some(1), Some(1))),
                not_as_named.clone(),
            ),
            (
                "C7 before C4",
                &of_other_form,
                None,
                Some(registered(Some(2), Some(1))),
                not_as_named.clone(),
            ),
            (
                "C11, asked first",
                &sent,
                Some(expired()),
                None,
                "LookUp".to_owned(),
            ),
            (
                "C11 as C1",
                &sent,
                Some(expired()),
                Some(registered(Some(1), Some(1))),
                claim(2, none),
            ),
            (
                "C11 as C4",
                &sent,
                Some(expired()),
                Some(registered(Some(2), Some(1))),
                claim(2, stale),
            ),
            (
                "C11 as C6",
                &sent,
                Some(expired()),
                Some(registered(Some(2), None)),
                "400 mapping_version: version 1 is not registered".to_owned(),
            ),
            (
                "C11 as C7",
                &of_other_form,
                Some(expired()),
                Some(registered(Some(1), Some(1))),
                not_as_named.clone(),
            ),
            (
                "C12",
                &sent,
                Some(held(2, OTHER_HASH, "", &[(1, "expired")])),
                None,
                "Conflict".to_owned(),
            ),
            (
                "C14",
                &validation,
                None,
                Some(registered(Some(7), None)),
                claim(1, none),
            ),
            (
                "C18",
                &sent,
                None,
                Some(unknown.clone()),
                "404 no source gcp-main".to_owned(),
            ),
            (
                "C18, a validation",
                &validation,
                None,
                Some(unknown),
                "404 no source gcp-main".to_owned(),
            ),
            (
                "C20, from what the claim found",
                &sent,
                Some(held(1, HASH, "", &[])),
                None,
                "Again".to_owned(),
            ),
            (
                "C21, from what the claim found",
                &sent,
                Some(held(1, OTHER_HASH, "", &[])),
                None,
                "Conflict".to_owned(),
            ),
        ] {
            let sent = arriving(sent);
            let (newest_import, registered) = (newest.as_ref(), registered.as_ref());
            let answered = create_import(&sent, newest_import, registered, Some(&[]));
            if let Ok(CreateImport::Again(shown)) = &answered {
                assert_eq!(Some(*shown), newest.as_ref(), "{case}");
                assert_eq!(answer, "Again", "{case}");
                continue;
            }
            assert_eq!(text(answered), answer, "{case}");
        }

        // What the scope has published: read once the delivery is found to be
        // as its manifest says, and never for a validation.
        let now = registered(Some(1), Some(1));
        let at_second = registered(Some(2), Some(1));
        let asked = |sent: &Delivery, registered: &Registered| {
            text(create_import(&arriving(sent), None, Some(registered), None))
        };
        assert_eq!(asked(&sent, &now), "ReadScope");
        assert_eq!(asked(&sent, &at_second), "ReadScope");
        assert_eq!(asked(&of_other_form, &now), not_as_named);
        assert_eq!(asked(&validation, &now), claim(1, none));
        let old = expired();
        let again = create_import(&arriving(&sent), Some(&old), Some(&now), None);
        assert_eq!(text(again), "ReadScope");
        for (active, answer) in [
            (&[1, 1][..], none),
            (&[1, 2], conflict),
            (&[1, 3], stale),
            (&[1, 2, 3], none),
        ] {
            let scope = [published("887ff0a44532cd7d975aaec567820c35", active)];
            for (newest, attempt) in [(None, 1), (Some(&old), 2)] {
                let sent = arriving(&sent);
                let answered = create_import(&sent, newest, Some(&now), Some(&scope));
                assert_eq!(text(answered), claim(attempt, answer), "{active:?}");
            }
            let sent = arriving(&validation);
            let answered = create_import(&sent, None, Some(&now), Some(&scope));
            assert_eq!(text(answered), claim(1, none), "{active:?}");
        }

        // C1, C4 and C19: an import this create made.
        assert_eq!(created_status(ImportState::Receiving), 201);
        assert_eq!(created_status(QUARANTINED), 409);
        // C22.
        let failure = CostError::from(pulsus_catalogue::claim::ClaimError::NotOnEveryServer);
        assert_eq!(failure.answer().status, 503);
    }

    /// T4, the part.
    #[test]
    fn what_a_part_answers() {
        for (case, arrived, standing, answer) in [
            ("U1", HASH, None, "Store".to_owned()),
            ("U2", HASH, Some(HASH), "Held".to_owned()),
            (
                "U3",
                HASH,
                Some(OTHER_HASH),
                "409 IDEMPOTENCY_CONFLICT: part 1 is held with another SHA-256".to_owned(),
            ),
            (
                "U4",
                OTHER_HASH,
                None,
                format!("400 X-Pulsus-Part-SHA256: the body's SHA-256 is {OTHER_HASH}"),
            ),
            (
                "U4, held",
                OTHER_HASH,
                Some(OTHER_HASH),
                format!("400 X-Pulsus-Part-SHA256: the body's SHA-256 is {OTHER_HASH}"),
            ),
        ] {
            assert_eq!(
                text(receive_part(1, HASH, arrived, standing)),
                answer,
                "{case}"
            );
        }

        let id = ImportId {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt: 1,
        };
        let receiving = ImportState::Receiving;
        let three = create(1, HASH);
        let mut none = three.clone();
        (none.row_count, none.part_count) = (0, 0);
        let one_to_three = "400 part: must be 1 to 3";
        for (delivery, state, part, answer) in [
            (
                &three,
                receiving,
                "3",
                "(3, PartRows { first: 5, count: 1 })",
            ),
            (&three, receiving, "0", one_to_three),
            (&three, receiving, "01", one_to_three),
            (&three, receiving, "+1", one_to_three),
            (&three, receiving, "4", one_to_three),
            (&three, receiving, "a", one_to_three),
            (&none, receiving, "1", "400 part: this import has no parts"),
            (&three, QUARANTINED, "4", one_to_three),
            (
                &three,
                QUARANTINED,
                "1",
                "409 VERSION_CONFLICT: import 40c89f1246805bcf90c313cc3fb2e958-1 is quarantined",
            ),
            (
                &three,
                ImportState::Expired,
                "1",
                "409 VERSION_CONFLICT: import 40c89f1246805bcf90c313cc3fb2e958-1 has expired; \
                 create it again",
            ),
            // Refused after its commit: like any that is committed.
            (
                &three,
                ImportState::Quarantined(Quarantine::StaleSequence),
                "3",
                "(3, PartRows { first: 5, count: 1 })",
            ),
        ] {
            let answered = may_send_part(&id, state, delivery, part);
            assert_eq!(text(answered), answer, "{part}, {state:?}");
        }

        for (sent, answer) in [
            (vec![HASH.as_bytes()], HASH),
            (
                vec![],
                "X-Pulsus-Part-SHA256: must be 64 lowercase hex digits",
            ),
            (
                vec![HASH.as_bytes(), HASH.as_bytes()],
                "X-Pulsus-Part-SHA256: must be 64 lowercase hex digits",
            ),
            (
                vec![&HASH.as_bytes()[1..]],
                "X-Pulsus-Part-SHA256: must be 64 lowercase hex digits",
            ),
        ] {
            let read = part_sha256(&sent).unwrap_or_else(|refusal| refusal.to_string());
            assert_eq!(read, answer);
        }
    }

    /// T2 of the third part: the cases by their numbers in the plan.
    #[test]
    fn what_a_commit_answers() {
        use ImportState::*;
        const MOST: u64 = 9_007_199_254_740_991;
        let id = ImportId {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt: 1,
        };
        let of_parts = |part_count| Delivery {
            part_count,
            ..create(1, HASH)
        };
        let parts = |numbers: &[u64]| -> Vec<HeldPart> {
            let numbers = numbers.iter();
            numbers
                .map(|part| HeldPart::confirmed(*part, Vec::new(), Vec::new(), 0))
                .collect()
        };
        let mut with_a_fault = parts(&[1, 2, 3]);
        let fault = (3, "BilledCost".to_owned(), "not_null".to_owned());
        with_a_fault[1] = HeldPart::confirmed(2, Vec::new(), vec![fault], 1);
        let quarantined =
            "409 VERSION_CONFLICT: import 40c89f1246805bcf90c313cc3fb2e958-1 is quarantined";
        let expired = "409 VERSION_CONFLICT: import 40c89f1246805bcf90c313cc3fb2e958-1 has \
                       expired; create it again";
        for (case, state, part_count, held, answer) in [
            ("K1, asked first", Receiving, 3, None, "ReadParts"),
            ("K1", Receiving, 3, Some(parts(&[1, 2, 3])), "Claim"),
            ("K1, a fault", Receiving, 3, Some(with_a_fault), "Claim"),
            ("K1, no parts", Receiving, 0, Some(vec![]), "Claim"),
            ("K2, asked first", Committed, 3, None, "ReadParts"),
            ("K2, K6", Committed, 3, Some(parts(&[1, 2, 3])), "Stands"),
            ("K2", Validated, 3, Some(parts(&[1, 2, 3])), "Stands"),
            ("K2", FailedChecks, 3, Some(parts(&[1, 2, 3])), "Stands"),
            ("K2", FailedLoad, 3, Some(parts(&[1, 2, 3])), "Stands"),
            ("K2", Published, 3, Some(parts(&[1, 2, 3])), "Stands"),
            ("K2", Superseded, 3, Some(parts(&[1, 2, 3])), "Stands"),
            (
                "K2, refused after its commit",
                Quarantined(Quarantine::SequenceConflict),
                3,
                Some(parts(&[1, 2, 3])),
                "Stands",
            ),
            ("K4", QUARANTINED, 3, None, quarantined),
            ("K5", Expired, 3, None, expired),
            (
                "K7, from what the claim found",
                Expired,
                3,
                Some(parts(&[1, 2, 3])),
                expired,
            ),
        ] {
            let answered = commit_import(&id, state, &of_parts(part_count), held.as_deref());
            assert_eq!(text(answered), answer, "{case}");
        }

        // K3: the numbers that are missing, and the text.
        let first_thousand: Vec<u64> = (1..=1000).collect();
        for (part_count, held, numbers, answer) in [
            (3, &[1, 3][..], vec![2], "409 1 of 3 parts are missing"),
            (3, &[1], vec![2, 3], "409 2 of 3 parts are missing"),
            (4, &[2, 3], vec![1, 4], "409 2 of 4 parts are missing"),
            (
                1500,
                &[],
                first_thousand.clone(),
                "409 1500 of 1500 parts are missing",
            ),
            (
                MOST,
                &[],
                first_thousand,
                "409 9007199254740991 of 9007199254740991 parts are missing",
            ),
        ] {
            let held = parts(held);
            let refused = commit_import(&id, Receiving, &of_parts(part_count), Some(&held))
                .expect_err("a part is missing");
            assert_eq!(refused.missing_parts(), Some(&numbers[..]), "{answer}");
            assert_eq!(text(Err::<(), _>(refused)), answer);
        }
    }

    /// T5: the cases by their numbers in the plan.
    #[test]
    fn what_a_replay_answers() {
        let id = ImportId {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt: 1,
        };
        let (own, other) = (&id.identity, "887ff0a44532cd7d975aaec567820c35");
        let (committed, validated) = ((1, "committed"), (2, "validated"));
        let load_failed = (3, "load_failed");
        let refused = |state: &str| {
            format!(
                "409 VERSION_CONFLICT: import {id} is {state}; only a failed load can be replayed"
            )
        };
        let claim = |step: u32| format!("Claim {{ step: {step} }}");
        let stands = || "Stands".to_owned();
        let newest = vec![published(own, &[1, 2])];
        let replaced = vec![published(other, &[1, 3]), published(own, &[1, 2])];
        let others = vec![published(other, &[1, 3])];
        for (case, reason, steps, publications, answer) in [
            (
                "R1",
                "",
                &[committed, validated, load_failed][..],
                Some(vec![]),
                claim(4),
            ),
            (
                "R1, the second time",
                "",
                &[
                    committed,
                    validated,
                    load_failed,
                    (4, "replayed"),
                    (5, "load_failed"),
                ],
                Some(others.clone()),
                claim(6),
            ),
            (
                "R2",
                "",
                &[committed, validated, load_failed, (4, "replayed")],
                Some(vec![]),
                stands(),
            ),
            (
                "R3, published",
                "",
                &[committed, validated, load_failed],
                Some(newest.clone()),
                stands(),
            ),
            (
                "R3, superseded",
                "",
                &[committed, validated, load_failed],
                Some(replaced.clone()),
                stands(),
            ),
            (
                "R3, quarantined",
                "",
                &[committed, validated, load_failed, (4, "stale_sequence")],
                Some(others.clone()),
                stands(),
            ),
            (
                "R3, replayed and then published",
                "",
                &[committed, validated, load_failed, (4, "replayed")],
                Some(newest.clone()),
                stands(),
            ),
            ("R4", "", &[], None, refused("receiving")),
            ("R4", "", &[committed], None, refused("committed")),
            (
                "R4",
                "",
                &[committed, (2, "failed")],
                None,
                refused("failed"),
            ),
            ("R4", "", &[(1, "expired")], None, refused("failed")),
            ("R4", "stale_sequence", &[], None, refused("quarantined")),
            (
                "R4, a validation",
                "",
                &[committed, validated],
                None,
                refused("validated"),
            ),
            (
                "R4",
                "",
                &[committed, validated],
                Some(others.clone()),
                refused("validated"),
            ),
            (
                "R4",
                "",
                &[committed, validated],
                Some(newest),
                refused("published"),
            ),
            (
                "R4",
                "",
                &[committed, validated],
                Some(replaced),
                refused("superseded"),
            ),
            (
                "R4, refused after its commit",
                "",
                &[committed, validated, (3, "stale_sequence")],
                Some(others),
                refused("quarantined"),
            ),
        ] {
            let mut attempt = held(1, HASH, reason, steps);
            attempt.publications = publications;
            assert_eq!(text(replay_import(&id, &attempt)), answer, "{case}");
        }
    }
}
