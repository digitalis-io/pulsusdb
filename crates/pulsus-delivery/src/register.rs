//! What a registration is answered, from what stands and what came.

use pulsus_catalogue::claim::Standing;

use crate::answer::stored_manifest;
use crate::errors::DeliveryError;
use crate::kind::{DataKind, SourceManifest};
use crate::sources::{ManifestRow, NewestManifest, SourceRow};

/// A registration that is accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Registered {
    /// It is new: 201.
    New,
    /// It stood already, with the same content: 200.
    Again,
}

/// What the claim of a source's registration is answered.
pub fn register_source(
    sent: &SourceRow,
    standing: &Standing<SourceRow>,
) -> Result<Registered, DeliveryError> {
    registered(
        standing,
        |row| row.sha256 == sent.sha256,
        || format!("source {}", sent.source_id),
    )
}

/// Whether a manifest may be claimed: its source exists, and none newer
/// stands.
pub fn may_register_manifest(
    sent: &ManifestRow,
    newest: &NewestManifest,
) -> Result<(), DeliveryError> {
    if newest.registration().is_none() {
        return Err(DeliveryError::NoSource(sent.source_id.clone()));
    }
    match newest.newest_version() {
        Some(newest) if newest > sent.mapping_version => Err(DeliveryError::BelowNewest {
            asked: sent.mapping_version,
            newest,
        }),
        _ => Ok(()),
    }
}

/// Whether `manifest` may follow the source's newest. The newest itself, sent
/// again, is its claim's to compare.
pub fn keeps_meaning<Kind: DataKind>(
    manifest: &Kind::Manifest,
    newest: &NewestManifest,
) -> Result<(), DeliveryError> {
    let is_below = |held: &u64| *held < manifest.mapping_version();
    if newest.newest_version().filter(is_below).is_none() {
        return Ok(());
    }
    let held = stored_manifest::<Kind>(&newest.newest_content)?;
    Kind::keeps_meaning_of(manifest, &held).map_err(DeliveryError::OtherMeaning)
}

/// What the claim of a manifest is answered.
pub fn register_manifest(
    sent: &ManifestRow,
    standing: &Standing<ManifestRow>,
) -> Result<Registered, DeliveryError> {
    registered(
        standing,
        |row| row.sha256 == sent.sha256,
        || format!("manifest {}", sent.mapping_version),
    )
}

fn registered<Row>(
    standing: &Standing<Row>,
    same_content: impl Fn(&Row) -> bool,
    what: impl Fn() -> String,
) -> Result<Registered, DeliveryError> {
    match standing {
        Standing::Ours(_) => Ok(Registered::New),
        Standing::Theirs(row) if same_content(row) => Ok(Registered::Again),
        Standing::Theirs(_) => Err(DeliveryError::OtherContent(what())),
    }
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

    fn text<Accepted: std::fmt::Debug>(answer: Result<Accepted, DeliveryError>) -> String {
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

        let newest = |source_exists: bool, any_version: bool, newest| NewestManifest {
            source_claims: source_exists.into(),
            versions: any_version.into(),
            newest,
            ..NewestManifest::default()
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
