//! An import's state, when it expires, and how it is shown.

use serde::Serialize;

use super::ImportId;
use super::catalogue::{Attempt, HeldPart};

/// How long an import may wait for its commit.
const OPEN_FOR_MS: i64 = 60 * 24 * 60 * 60 * 1000;

/// The reason of an import whose manifest was not the newest at its create.
pub const STALE_SEQUENCE: &str = "stale_sequence";
/// The reason of a create that is another delivery under a held ID.
const SEQUENCE_CONFLICT: &str = "sequence_conflict";
/// The first step of an import that was never committed.
pub const EXPIRED: &str = "expired";

/// What an import's rows say of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportState {
    Receiving,
    Quarantined { reason: String },
    Failed { reason: String },
}

impl ImportState {
    /// `quarantine_reason` is the import row's, `first_step` the outcome of
    /// its step 1; each is empty when there is none.
    pub fn of(quarantine_reason: &str, first_step: &str) -> ImportState {
        if !quarantine_reason.is_empty() {
            return ImportState::Quarantined {
                reason: quarantine_reason.to_owned(),
            };
        }
        match first_step {
            EXPIRED => ImportState::Failed {
                reason: first_step.to_owned(),
            },
            _ => ImportState::Receiving,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            ImportState::Receiving => "receiving",
            ImportState::Quarantined { .. } => "quarantined",
            ImportState::Failed { .. } => "failed",
        }
    }

    /// Whether the import takes parts, and so shows those it holds.
    pub fn is_receiving(&self) -> bool {
        *self == ImportState::Receiving
    }

    /// The one failure after which the delivery may be created again.
    pub fn is_expired(&self) -> bool {
        matches!(self, ImportState::Failed { reason } if reason == EXPIRED)
    }

    fn reason(&self) -> Option<&str> {
        match self {
            ImportState::Receiving => None,
            ImportState::Quarantined { reason } | ImportState::Failed { reason } => Some(reason),
        }
    }
}

/// Whether an import created at `created_at` has waited too long at `now`,
/// both in Unix milliseconds, and nobody has said so yet.
pub fn due_to_expire(quarantine_reason: &str, first_step: &str, created_at: i64, now: i64) -> bool {
    quarantine_reason.is_empty() && first_step.is_empty() && now - created_at >= OPEN_FOR_MS
}

/// One fault of a delivery's lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Failure {
    /// 0 for a part's file as a whole.
    pub row_ordinal: u64,
    pub column: String,
    pub check: String,
}

/// An import as it is answered: always these fields, in this order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ImportView {
    import_id: Option<String>,
    state: &'static str,
    rows_per_part: u64,
    parts_held: Vec<u64>,
    reason: Option<String>,
    /// Nothing is published yet.
    active_sequence: Option<Vec<u64>>,
    failures: Vec<Failure>,
    failures_total: u64,
    replay_eligible: bool,
    /// Nothing is summed over a whole delivery yet.
    control_totals: Option<()>,
}

impl ImportView {
    /// `parts` are those that are held, by number.
    pub fn of(
        id: &ImportId,
        rows_per_part: u64,
        state: &ImportState,
        parts: Vec<HeldPart>,
    ) -> ImportView {
        let parts = match state.is_receiving() {
            true => parts,
            false => Vec::new(),
        };
        ImportView {
            import_id: Some(id.to_string()),
            state: state.name(),
            rows_per_part,
            parts_held: parts.iter().map(|held| held.part).collect(),
            reason: state.reason().map(str::to_owned),
            active_sequence: None,
            failures_total: parts.iter().map(HeldPart::faults_total).sum(),
            failures: parts.into_iter().flat_map(HeldPart::failures).collect(),
            replay_eligible: false,
            control_totals: None,
        }
    }

    /// The answer to another delivery under a held ID: it is no import.
    pub fn conflict(rows_per_part: u64) -> ImportView {
        ImportView {
            import_id: None,
            state: "quarantined",
            rows_per_part,
            parts_held: Vec::new(),
            reason: Some(SEQUENCE_CONFLICT.to_owned()),
            active_sequence: None,
            failures: Vec::new(),
            failures_total: 0,
            replay_eligible: false,
            control_totals: None,
        }
    }
}

impl Attempt {
    pub fn state(&self) -> ImportState {
        ImportState::of(&self.import.quarantine_reason, &self.first_step)
    }

    pub fn is_due_to_expire(&self, now: i64) -> bool {
        let import = &self.import;
        due_to_expire(
            &import.quarantine_reason,
            &self.first_step,
            import.created_at,
            now,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IDENTITY: &str = "40c89f1246805bcf90c313cc3fb2e958";

    fn shown(state: &ImportState, parts: Vec<HeldPart>) -> String {
        let id = ImportId {
            identity: IDENTITY.to_owned(),
            attempt: 1,
        };
        let view = ImportView::of(&id, 1000, state, parts);
        serde_json::to_string(&view).expect("JSON")
    }

    fn held(part: u64, faults: &[(u64, &str, &str)], faults_total: u64) -> HeldPart {
        let faults = faults
            .iter()
            .map(|(row, column, check)| (*row, (*column).to_owned(), (*check).to_owned()))
            .collect();
        HeldPart::confirmed(part, faults, faults_total)
    }

    /// T3.
    #[test]
    fn the_state_of_an_import() {
        for (quarantine_reason, first_step, name, reason) in [
            ("stale_sequence", "", "quarantined", Some("stale_sequence")),
            (
                "stale_sequence",
                "expired",
                "quarantined",
                Some("stale_sequence"),
            ),
            ("", "expired", "failed", Some("expired")),
            ("", "", "receiving", None),
        ] {
            let state = ImportState::of(quarantine_reason, first_step);
            assert_eq!(
                (state.name(), state.reason()),
                (name, reason),
                "{quarantine_reason:?}, {first_step:?}"
            );
        }

        const CREATED: i64 = 1_794_819_600_000;
        const SIXTY_DAYS: i64 = 5_184_000_000;
        for (quarantine_reason, first_step, waited, due) in [
            ("", "", SIXTY_DAYS - 1, false),
            ("", "", SIXTY_DAYS, true),
            ("", "", 10 * SIXTY_DAYS, true),
            ("", "expired", SIXTY_DAYS, false),
            ("", "committed", SIXTY_DAYS, false),
            ("stale_sequence", "", SIXTY_DAYS, false),
        ] {
            assert_eq!(
                due_to_expire(quarantine_reason, first_step, CREATED, CREATED + waited),
                due,
                "{quarantine_reason:?}, {first_step:?}, {waited}"
            );
        }

        let parts = || {
            vec![
                held(1, &[], 0),
                held(
                    2,
                    &[
                        (0, "x", "column_type"),
                        (1001, "BilledCost", "PRECISION_LOSS"),
                    ],
                    2,
                ),
                held(3, &[(2001, "BilledCost", "PRECISION_LOSS")], 1200),
            ]
        };
        let receiving = ImportState::of("", "");
        assert_eq!(
            shown(&receiving, Vec::new()),
            r#"{"import_id":"40c89f1246805bcf90c313cc3fb2e958-1","state":"receiving","rows_per_part":1000,"parts_held":[],"reason":null,"active_sequence":null,"failures":[],"failures_total":0,"replay_eligible":false,"control_totals":null}"#
        );
        assert_eq!(
            shown(&receiving, parts()),
            r#"{"import_id":"40c89f1246805bcf90c313cc3fb2e958-1","state":"receiving","rows_per_part":1000,"parts_held":[1,2,3],"reason":null,"active_sequence":null,"failures":[{"row_ordinal":0,"column":"x","check":"column_type"},{"row_ordinal":1001,"column":"BilledCost","check":"PRECISION_LOSS"},{"row_ordinal":2001,"column":"BilledCost","check":"PRECISION_LOSS"}],"failures_total":1202,"replay_eligible":false,"control_totals":null}"#
        );
        assert_eq!(
            shown(&ImportState::of("", "expired"), parts()),
            r#"{"import_id":"40c89f1246805bcf90c313cc3fb2e958-1","state":"failed","rows_per_part":1000,"parts_held":[],"reason":"expired","active_sequence":null,"failures":[],"failures_total":0,"replay_eligible":false,"control_totals":null}"#
        );
        assert_eq!(
            shown(&ImportState::of("stale_sequence", ""), parts()),
            r#"{"import_id":"40c89f1246805bcf90c313cc3fb2e958-1","state":"quarantined","rows_per_part":1000,"parts_held":[],"reason":"stale_sequence","active_sequence":null,"failures":[],"failures_total":0,"replay_eligible":false,"control_totals":null}"#
        );
        assert_eq!(
            serde_json::to_string(&ImportView::conflict(1000)).expect("JSON"),
            r#"{"import_id":null,"state":"quarantined","rows_per_part":1000,"parts_held":[],"reason":"sequence_conflict","active_sequence":null,"failures":[],"failures_total":0,"replay_eligible":false,"control_totals":null}"#
        );
    }
}
