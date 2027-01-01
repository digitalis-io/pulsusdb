//! What a registration is answered, from what stands and what came.

use crate::catalogue::{ManifestRow, NewestManifest, SourceRow, Standing};
use crate::errors::CostError;

/// A registration that is accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Registered {
    /// It is new: 201.
    New,
    /// It stood already, with the same content: 200.
    Again,
}

/// What the claim of a source's registration is answered.
pub fn register_source(_: &SourceRow, _: &Standing<SourceRow>) -> Result<Registered, CostError> {
    Err(CostError::NotBuilt)
}

/// Whether a manifest may be claimed: its source exists, and none newer
/// stands.
pub fn may_register_manifest(_: &ManifestRow, _: &NewestManifest) -> Result<(), CostError> {
    Err(CostError::NotBuilt)
}

/// What the claim of a manifest is answered.
pub fn register_manifest(
    _: &ManifestRow,
    _: &Standing<ManifestRow>,
) -> Result<Registered, CostError> {
    Err(CostError::NotBuilt)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(content: &str) -> SourceRow {
        SourceRow {
            tenant_id: "t1".to_owned(),
            source_id: "gcp-main".to_owned(),
            sha256: content.to_owned(),
            content: content.to_owned(),
            registered_at: 1_794_819_600_000,
            claim_id: 1,
        }
    }

    fn manifest(mapping_version: u64, content: &str) -> ManifestRow {
        ManifestRow {
            tenant_id: "t1".to_owned(),
            source_id: "gcp-main".to_owned(),
            mapping_version,
            sha256: content.to_owned(),
            content: content.to_owned(),
            registered_at: 1_794_819_600_000,
            claim_id: 1,
        }
    }

    fn text<Accepted: std::fmt::Debug>(answer: Result<Accepted, CostError>) -> String {
        match answer {
            Ok(accepted) => format!("{accepted:?}"),
            Err(refused) => refused.text(),
        }
    }

    /// T5.
    #[test]
    fn what_a_registration_answers() {
        let sent = source("same");
        for (standing, answer) in [
            (Standing::Ours(source("same")), "New"),
            (Standing::Theirs(source("same")), "Again"),
            (
                Standing::Theirs(source("other")),
                "IDEMPOTENCY_CONFLICT: source gcp-main is registered with other content",
            ),
        ] {
            assert_eq!(text(register_source(&sent, &standing)), answer);
        }

        let newest = |source_exists, any_version, newest| NewestManifest {
            source_exists,
            any_version,
            newest,
        };
        for (asked, newest, answer) in [
            (1, newest(false, false, 0), "no source gcp-main"),
            (1, newest(true, false, 0), "()"),
            (0, newest(true, false, 0), "()"),
            (2, newest(true, true, 1), "()"),
            (2, newest(true, true, 2), "()"),
            (
                1,
                newest(true, true, 2),
                "VERSION_CONFLICT: manifest 1 is below the newest, 2",
            ),
        ] {
            assert_eq!(
                text(may_register_manifest(&manifest(asked, "same"), &newest)),
                answer
            );
        }

        for (standing, answer) in [
            (Standing::Ours(manifest(1, "same")), "New"),
            (Standing::Theirs(manifest(1, "same")), "Again"),
            (
                Standing::Theirs(manifest(1, "other")),
                "IDEMPOTENCY_CONFLICT: manifest 1 is registered with other content",
            ),
        ] {
            assert_eq!(
                text(register_manifest(&manifest(1, "same"), &standing)),
                answer
            );
        }
    }
}
