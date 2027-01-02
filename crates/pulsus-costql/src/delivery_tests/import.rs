//! The state of a bill's import, and how it is shown.

use pulsus_delivery::catalogue::{Import, Step, StoredFault};
use pulsus_delivery::create::ImportId;
use pulsus_delivery::import::{ImportState, Quarantine, due_to_expire, ends};
use pulsus_delivery::publish::OfScope;

use crate::kind::CostQl;
use crate::publication::{Dates, Publication};
use crate::totals::{Totals, TotalsRow};

type Attempt = pulsus_delivery::catalogue::Attempt<CostQl>;
type HeldPart = pulsus_delivery::catalogue::HeldPart<CostQl>;
type ImportView = pulsus_delivery::import::ImportView<CostQl>;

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
            registered: Vec::new(),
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
        attempt.publications = Some(OfScope::of_deliveries(publications));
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
        attempt.publications = Some(OfScope::of_deliveries(publications));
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
        let conflict = ImportView::conflict(1000, &OfScope::of_deliveries(publications));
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
        let found = due_to_expire::<CostQl>(state, CREATED, CREATED + waited);
        assert_eq!(found, due, "{state:?}, {waited}");
    }
}

/// T1 of the fifth part. What a commit and a replay answer after each of
/// these is in `what_a_commit_answers` and `what_a_replay_answers`.
#[test]
fn what_is_over() {
    let expected = ["expired", "failed", "stale_sequence", "sequence_conflict"];
    assert_eq!(ends::<CostQl>(), expected);
}
