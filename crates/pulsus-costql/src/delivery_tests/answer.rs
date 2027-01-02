//! What the create of a bill, its parts, its commit and its replay are answered.

use pulsus_delivery::answer::{
    commit_import, create_import, created_status, may_send_part, part_sha256, receive_part,
    replay_import,
};
use pulsus_delivery::catalogue::{Import, Step};
use pulsus_delivery::create::{ImportId, InlineManifest};
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::import::{ImportState, Quarantine};
use pulsus_delivery::publish::OfScope;
use pulsus_delivery::register::{keeps_meaning, may_register_manifest};
use pulsus_delivery::sources::{ManifestRow, NewestManifest};

use crate::kind::CostQl;
use crate::publication::{Dates, Publication};
use crate::source::{Manifest, Registration};

type Attempt = pulsus_delivery::catalogue::Attempt<CostQl>;
type CreateImport<'a> = pulsus_delivery::answer::CreateImport<'a, CostQl>;
type Delivery = pulsus_delivery::create::Delivery<CostQl>;
type HeldPart = pulsus_delivery::catalogue::HeldPart<CostQl>;
type Registered = pulsus_delivery::answer::Registered<CostQl>;
type Sent<'a> = pulsus_delivery::answer::Sent<'a, CostQl>;

const HASH: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";
const OTHER_HASH: &str = "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2";

const QUARANTINED: ImportState = ImportState::QuarantinedAtCreate(Quarantine::StaleSequence);

fn content(mapping_version: u64, content_hash: &str) -> String {
    format!(
        r#"{{"delivery_id":"d1","dataset":"CostAndUsage","scope":["A"],"correction_style":"replacement","sequence":[1,2],"mapping_version":{mapping_version},"focus_version":"1.5","format":"parquet","rows_per_part":2,"part_count":3,"row_count":5,"content_hash":"{content_hash}","control_totals":{{}}}}"#
    )
}

fn create(mapping_version: u64, content_hash: &str) -> Delivery {
    let body = content(mapping_version, content_hash);
    crate::bill::delivery(body.as_bytes()).expect("accepted")
}

fn registration() -> Registration {
    let body = r#"{"source_id":"gcp-main","account_scope":["A"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}"#;
    Registration::parse(body.as_bytes()).expect("a registration")
}

fn manifest(mapping_version: u64) -> Manifest {
    let body = format!(
        r#"{{"mapping_version":{mapping_version},"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["a","b"],"scope_keys":["account"]}}"#
    );
    Manifest::parse(body.as_bytes()).expect("a manifest")
}

fn held(attempt: u32, content_hash: &str, reason: &str, steps: &[(u32, &str)]) -> Attempt {
    Attempt {
        identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
        attempt,
        import: Import {
            source_id: "gcp-main".to_owned(),
            content_hash: content_hash.to_owned(),
            content: content(1, content_hash),
            quarantine_reason: reason.to_owned(),
            registered: Vec::new(),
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

fn text<Answer: std::fmt::Debug>(answer: Result<Answer, DeliveryError>) -> String {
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
        registration: Some(registration()),
        newest,
        named: named.map(manifest),
    };
    let unknown = Registered {
        registration: None,
        newest: None,
        named: None,
    };
    let sent = create(1, HASH);
    let (none, stale) = (
        "None",
        "Some(KeptOut { why: StaleSequence, by_source: None })",
    );
    let conflict = "Some(KeptOut { why: SequenceConflict, by_source: None })";
    let claim = |attempt, reason: &str| {
        format!(
            "Claim {{ attempt: {attempt}, quarantine: {reason}, \
             registered: [\"A\"] }}"
        )
    };
    let expired = || held(1, HASH, "", &[(1, "expired")]);
    let mut of_other_form = create(1, HASH);
    of_other_form.sequence.push(3);
    let not_as_named =
        "400 sequence: must have 2 elements, the manifest's sequence_elements".to_owned();
    let mut validation = create(1, HASH);
    validation.validates = Some(InlineManifest {
        manifest: manifest(1),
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
    let failure = DeliveryError::from(pulsus_catalogue::claim::ClaimError::NotOnEveryServer);
    assert_eq!(failure.answer().status, 503);
}

/// What is asked of a create for a source that is sent by day, and of one for
/// a source that is not.
#[test]
fn a_create_says_what_it_is_for() {
    let base = r#"{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["a","b"]"#;
    let by_day = format!(
        r#"{base},"scope_keys":["BillingAccountId","invoice_month","ChargePeriodStart"]}}"#
    );
    let not_by_day = format!("{base}}}");
    let create = |manifest: &str, is_validation: bool, scope: &str, sequence: &str, read: &str| {
        let mut body: serde_json::Value =
            serde_json::from_str(&content(1, HASH)).expect("a create");
        let value = |text: &str| serde_json::from_str(text).expect("JSON");
        (body["scope"], body["sequence"]) = (value(scope), value(sequence));
        if !read.is_empty() {
            body["source_read_at"] = read.into();
        }
        if is_validation {
            (body["validate_only"], body["manifest"]) = (true.into(), value(manifest));
        }
        crate::bill::delivery(body.to_string().as_bytes()).expect("accepted")
    };
    let whole = r#"["A","202611","2026-11-15"]"#;
    let other_account = r#"["B","202611","2026-11-31"]"#;
    let other_day = r#"["A","202611","2026-11-31"]"#;
    let time = "2026-11-16T02:00:00Z";
    for (manifest, scope, sequence, read, refusal) in [
        (
            &by_day,
            r#"["B","202611"]"#,
            "[1]",
            "",
            Some("sequence: must have 2 elements, the manifest's sequence_elements"),
        ),
        (
            &by_day,
            r#"["B","202611"]"#,
            "[1,2]",
            "",
            Some("scope: must have 3 elements, the manifest's scope_keys"),
        ),
        (
            &by_day,
            other_account,
            "[1,2]",
            "",
            Some("scope[0]: B is not in the source's account_scope"),
        ),
        (
            &by_day,
            other_day,
            "[1,2]",
            "",
            Some("scope[2]: must be a day such as 2026-11-15"),
        ),
        (
            &by_day,
            whole,
            "[1,2]",
            "",
            Some("source_read_at: is required, as the source is sent by day"),
        ),
        (&by_day, whole, "[1,2]", time, None),
        (
            &not_by_day,
            whole,
            "[1,2]",
            time,
            Some("source_read_at: only for a source sent by day"),
        ),
        (&not_by_day, whole, "[1,2]", "", None),
    ] {
        let registered = Registered {
            registration: Some(registration()),
            newest: Some(1),
            named: Some(Manifest::parse(manifest.as_bytes()).expect("a manifest")),
        };
        for is_validation in [false, true] {
            let sent = create(manifest, is_validation, scope, sequence, read);
            let ctx = format!("{scope}, {sequence}, {read}, {is_validation}");
            let answered = create_import(&arriving(&sent), None, Some(&registered), Some(&[]));
            let answer = match refusal {
                Some(refusal) => format!("400 {refusal}"),
                None => "Claim { attempt: 1, quarantine: None, registered: [\"A\"] }".to_owned(),
            };
            assert_eq!(text(answered), answer, "{ctx}");
            // One that is held is never looked at again.
            let held = held(1, HASH, "", &[]);
            let answered = create_import(&arriving(&sent), Some(&held), Some(&registered), None);
            assert!(matches!(answered, Ok(CreateImport::Again(_))), "{ctx}");
        }
    }
}

/// A manifest is held against the newest once its version is above that.
#[test]
fn a_manifest_that_changes_its_meaning() {
    const OF_MONTHS: &str = r#","scope_keys":["BillingAccountId","invoice_month"]"#;
    let body = |version: u64, keys: &str| {
        format!(
            r#"{{"mapping_version":{version},"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":[]{keys}}}"#
        )
    };
    let told = |version: u64, keys: &str, newest: u64| {
        let content = body(version, keys);
        let manifest = Manifest::parse(content.as_bytes()).expect("a manifest");
        let sent = ManifestRow {
            tenant_id: "t1".to_owned(),
            source_id: "gcp-main".to_owned(),
            mapping_version: version,
            sha256: manifest.sha256.clone(),
            content,
            registered_at: 1,
            claim_id: 1,
        };
        let newest = NewestManifest {
            registration: "{}".to_owned(),
            source_claims: 1,
            versions: 1,
            newest,
            newest_content: body(newest, ""),
            ..NewestManifest::default()
        };
        let may = may_register_manifest(&sent, &newest);
        text(may.and_then(|()| keeps_meaning::<CostQl>(&manifest, &newest)))
    };
    let refused =
        "409 VERSION_CONFLICT: scope_keys: must stay as in manifest 1; register a new source";
    for (version, keys, newest, answer) in [
        (3, "", 1, "()"),
        (2, OF_MONTHS, 1, refused),
        (1, OF_MONTHS, 1, "()"),
        (
            1,
            OF_MONTHS,
            2,
            "409 VERSION_CONFLICT: manifest 1 is below the newest, 2",
        ),
    ] {
        assert_eq!(
            told(version, keys, newest),
            answer,
            "{version} after {newest}"
        );
    }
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
        format!("409 VERSION_CONFLICT: import {id} is {state}; only a failed load can be replayed")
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
        attempt.publications = publications.as_deref().map(OfScope::of_deliveries);
        assert_eq!(text(replay_import(&id, &attempt)), answer, "{case}");
    }
}
