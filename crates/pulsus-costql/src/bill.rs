//! What a create has to say for Cost and Usage: the values `delivery` is
//! handed.

use serde_json::Value;

use crate::catalogue::NewestManifest;
use crate::delivery::answer::Registered;
use crate::delivery::{Accepts, Delivery, ManifestTerms};
use crate::errors::CostError;
use crate::fields::{Place, Refusal};
use crate::focus::Dataset;
use crate::source::Manifest;

const ACCEPTS: Accepts = Accepts {
    dataset,
    control_totals,
    manifest: |body| Ok(Manifest::parse(body)?.terms()),
};

/// A create's body.
pub fn delivery(body: &[u8]) -> Result<Delivery, Refusal> {
    Delivery::parse(body, &ACCEPTS)
}

/// What the catalogue says of the source a new delivery names.
pub fn registered(found: &NewestManifest) -> Result<Registered, CostError> {
    let named = match found.named_manifest() {
        Some(content) => Some(stored_manifest(content)?.terms()),
        None => None,
    };
    Ok(Registered {
        source_exists: found.source_exists(),
        newest: found.newest_version(),
        named,
    })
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

fn dataset(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str().map(|name| (name, Dataset::parse(name))) {
        Some((_, Some(Dataset::CostAndUsage))) => Ok(()),
        Some((name, Some(_))) => place.refuse(format!("{name} is not accepted yet")),
        _ => place.refuse("must be CostAndUsage"),
    }
}

/// For each currency, its two sums.
fn control_totals(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let sums = |sums: &Value| {
        let Some(sums) = sums.as_object().filter(|sums| sums.len() == 2) else {
            return false;
        };
        ["billed", "effective"].iter().all(|name| {
            sums.get(*name)
                .and_then(Value::as_str)
                .is_some_and(is_amount)
        })
    };
    let accepted = value.as_object().is_some_and(|currencies| {
        currencies
            .iter()
            .all(|(currency, sent)| !currency.is_empty() && sums(sent))
    });
    match accepted {
        true => Ok(()),
        false => place.refuse(
            "must name for each currency billed and effective, each a decimal text with at most \
             26 whole digits and 12 decimal places, zeros at the end aside",
        ),
    }
}

/// Whether `Decimal(38, 12)` holds the number `text` names, exactly.
fn is_amount(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let (whole, places) = match digits.split_once('.') {
        Some((_, "")) => return false,
        Some(split) => split,
        None => (digits, ""),
    };
    let all_digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    !whole.is_empty()
        && all_digits(whole)
        && all_digits(places)
        && whole.trim_start_matches('0').len() <= 26
        && places.trim_end_matches('0').len() <= 12
}
