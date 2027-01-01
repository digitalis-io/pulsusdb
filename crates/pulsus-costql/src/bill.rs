//! What a create has to say for Cost and Usage: the values `delivery` is
//! handed.

use crate::catalogue::NewestManifest;
use crate::delivery::answer::Registered;
use crate::delivery::{Delivery, ManifestTerms};
use crate::errors::CostError;
use crate::fields::Refusal;
use crate::source::Manifest;

/// A create's body.
pub fn delivery(body: &[u8]) -> Result<Delivery, Refusal> {
    Err(Refusal::new("body", "is not read yet"))
}

/// What the catalogue says of the source a new delivery names.
pub fn registered(found: &NewestManifest) -> Result<Registered, CostError> {
    Err(CostError::NotReady)
}

/// A manifest that was accepted once.
pub fn stored_manifest(content: &str) -> Result<Manifest, CostError> {
    Manifest::parse(content.as_bytes()).map_err(CostError::not_readable)
}

impl Manifest {
    /// What it lays down for a delivery.
    pub fn terms(&self) -> ManifestTerms {
        ManifestTerms {
            mapping_version: self.mapping_version,
            sha256: self.sha256.clone(),
            focus_version: self.focus_version.name().to_owned(),
            scope_keys: self.scope_keys,
            sequence_elements: self.sequence_elements,
        }
    }
}
