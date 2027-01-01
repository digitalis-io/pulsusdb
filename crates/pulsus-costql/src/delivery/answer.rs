//! What a create and a part are answered, from what stands and what came.

use super::catalogue::Attempt;
use super::import::{ImportState, STALE_SEQUENCE};
use super::{Delivery, ImportId, ManifestTerms, PartRows, is_hex};
use crate::errors::CostError;
use crate::fields::Refusal;

/// What the catalogue says of the source a new delivery names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registered {
    pub source_exists: bool,
    /// The newest mapping version; `None` when there is none.
    pub newest: Option<u64>,
    /// The manifest of the version the delivery names, when it is there.
    pub named: Option<ManifestTerms>,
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
    /// New: an import of its own, quarantined when a reason is given.
    Claim {
        attempt: u32,
        quarantine_reason: &'static str,
    },
}

/// `newest` is the newest attempt of the delivery's identity; `registered`
/// is asked for only when the delivery turns out to be new.
pub fn create_import<'a>(
    sent: &Delivery,
    source_id: &str,
    newest: Option<&'a Attempt>,
    registered: Option<&Registered>,
) -> Result<CreateImport<'a>, CostError> {
    if let Some(held) = newest {
        if held.import.content_hash != sent.content_hash {
            return Ok(CreateImport::Conflict);
        }
        if !held.state().is_expired() {
            return Ok(CreateImport::Again(held));
        }
    }
    let Some(registered) = registered else {
        return Ok(CreateImport::LookUp);
    };
    if !registered.source_exists {
        return Err(CostError::NoSource(source_id.to_owned()));
    }
    // A validation brings its manifest and asks for none that is registered.
    let (terms, newest_version) = match &sent.validates {
        Some(manifest) => (Some(&manifest.terms), None),
        None => (registered.named.as_ref(), registered.newest),
    };
    let Some(terms) = terms else {
        let must = format!("version {} is not registered", sent.mapping_version);
        return Err(Refusal::new("mapping_version", must).into());
    };
    sent.against(terms)?;
    let is_stale = newest_version.is_some_and(|newest| sent.mapping_version < newest);
    Ok(CreateImport::Claim {
        attempt: newest.map_or(0, |held| held.attempt) + 1,
        quarantine_reason: if is_stale { STALE_SEQUENCE } else { "" },
    })
}

/// The status of a create that was not held.
pub fn created_status(state: &ImportState) -> u16 {
    match state.is_receiving() {
        true => 201,
        false => 409,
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
    state: &ImportState,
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
    if state.is_receiving() {
        return Ok((part, rows));
    }
    let import = id.to_string();
    Err(match state.is_expired() {
        true => CostError::Expired { import },
        false => CostError::Quarantined { import },
    })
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
    use super::super::catalogue::Import;
    use super::*;

    const HASH: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";
    const OTHER_HASH: &str = "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2";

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

    fn held(attempt: u32, content_hash: &str, reason: &str, first_step: &str) -> Attempt {
        Attempt {
            attempt,
            import: Import {
                source_id: "gcp-main".to_owned(),
                content_hash: content_hash.to_owned(),
                content: String::new(),
                quarantine_reason: reason.to_owned(),
                created_at: 1,
            },
            first_step: first_step.to_owned(),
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
            source_exists: true,
            newest,
            named: named.map(terms),
        };
        let unknown = Registered {
            source_exists: false,
            newest: None,
            named: None,
        };
        let sent = create(1, HASH);
        let claim = |attempt, reason: &str| {
            format!("Claim {{ attempt: {attempt}, quarantine_reason: {reason:?} }}")
        };
        let expired = || held(1, HASH, "", "expired");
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
                claim(1, ""),
            ),
            (
                "C2",
                &sent,
                Some(held(1, HASH, "", "")),
                Some(registered(Some(2), Some(1))),
                "Again".to_owned(),
            ),
            (
                "C2, committed",
                &sent,
                Some(held(1, HASH, "", "committed")),
                None,
                "Again".to_owned(),
            ),
            (
                "C3",
                &sent,
                Some(held(1, OTHER_HASH, "", "")),
                None,
                "Conflict".to_owned(),
            ),
            (
                "C4",
                &sent,
                None,
                Some(registered(Some(2), Some(1))),
                claim(1, "stale_sequence"),
            ),
            (
                "C5",
                &sent,
                Some(held(1, HASH, "stale_sequence", "")),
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
                claim(2, ""),
            ),
            (
                "C11 as C4",
                &sent,
                Some(expired()),
                Some(registered(Some(2), Some(1))),
                claim(2, "stale_sequence"),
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
                not_as_named,
            ),
            (
                "C12",
                &sent,
                Some(held(2, OTHER_HASH, "", "expired")),
                None,
                "Conflict".to_owned(),
            ),
            (
                "C14",
                &validation,
                None,
                Some(registered(Some(7), None)),
                claim(1, ""),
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
                Some(held(1, HASH, "", "")),
                None,
                "Again".to_owned(),
            ),
            (
                "C21, from what the claim found",
                &sent,
                Some(held(1, OTHER_HASH, "", "")),
                None,
                "Conflict".to_owned(),
            ),
        ] {
            let answered = create_import(sent, "gcp-main", newest.as_ref(), registered.as_ref());
            if let Ok(CreateImport::Again(shown)) = &answered {
                assert_eq!(Some(*shown), newest.as_ref(), "{case}");
                assert_eq!(answer, "Again", "{case}");
                continue;
            }
            assert_eq!(text(answered), answer, "{case}");
        }

        // C1, C4 and C19: an import this create made.
        assert_eq!(created_status(&ImportState::of("", "")), 201);
        assert_eq!(created_status(&ImportState::of("stale_sequence", "")), 409);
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
        let receiving = ImportState::of("", "");
        let three = create(1, HASH);
        let mut none = three.clone();
        (none.row_count, none.part_count) = (0, 0);
        let one_to_three = "400 part: must be 1 to 3";
        for (delivery, state, part, answer) in [
            (
                &three,
                receiving.clone(),
                "3",
                "(3, PartRows { first: 5, count: 1 })",
            ),
            (&three, receiving.clone(), "0", one_to_three),
            (&three, receiving.clone(), "01", one_to_three),
            (&three, receiving.clone(), "+1", one_to_three),
            (&three, receiving.clone(), "4", one_to_three),
            (&three, receiving.clone(), "a", one_to_three),
            (&none, receiving, "1", "400 part: this import has no parts"),
            (
                &three,
                ImportState::of("stale_sequence", ""),
                "4",
                one_to_three,
            ),
            (
                &three,
                ImportState::of("stale_sequence", ""),
                "1",
                "409 VERSION_CONFLICT: import 40c89f1246805bcf90c313cc3fb2e958-1 is quarantined",
            ),
            (
                &three,
                ImportState::of("", "expired"),
                "1",
                "409 VERSION_CONFLICT: import 40c89f1246805bcf90c313cc3fb2e958-1 has expired; \
                 create it again",
            ),
        ] {
            let answered = may_send_part(&id, &state, delivery, part);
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
}
