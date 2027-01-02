//! What a create has to say for Cost and Usage: the values `delivery` is
//! handed.

use arrow_buffer::i256;
use serde_json::Value;

use crate::catalogue::NewestManifest;
use crate::delivery::answer::Registered;
use crate::delivery::totals::{PLACES, Sum, Totals};
use crate::delivery::{Accepts, Delivery, ManifestTerms};
use crate::errors::CostError;
use crate::fields::{Place, Refusal};
use crate::focus::Dataset;
use crate::source::{Manifest, Registration};

const ACCEPTS: Accepts = Accepts {
    dataset,
    control_totals,
    totals,
    sums: [
        Sum {
            name: "billed",
            column: "BilledCost",
        },
        Sum {
            name: "effective",
            column: "EffectiveCost",
        },
    ],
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
    let account_scope = match found.registration() {
        Some(content) => Some(
            Registration::parse(content.as_bytes())
                .map_err(CostError::not_readable)?
                .account_scope,
        ),
        None => None,
    };
    Ok(Registered {
        account_scope,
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
            scope_keys: self.scope_keys.as_ref().map(Vec::len),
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

fn control_totals(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match totals(value) {
        Some(_) => Ok(()),
        None => place.refuse(
            "must name for each currency billed and effective, each a decimal text with at most \
             26 whole digits and 12 decimal places, zeros at the end aside",
        ),
    }
}

/// For each currency, its two sums.
fn totals(value: &Value) -> Option<Totals> {
    let mut totals = Totals::default();
    for (currency, sent) in value.as_object()? {
        let sent = sent.as_object().filter(|sums| sums.len() == 2)?;
        let sum = |sum: Sum| amount(sent.get(sum.name)?.as_str()?);
        let [billed, effective] = ACCEPTS.sums.map(sum);
        if currency.is_empty() {
            return None;
        }
        totals.add(currency, [billed?, effective?].map(i256::from_i128));
    }
    Some(totals)
}

/// The number `text` names, in units of the 12th place, if `Decimal(38, 12)`
/// holds it exactly.
fn amount(text: &str) -> Option<i128> {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => (-1, digits),
        None => (1, text),
    };
    let (whole, places) = match digits.split_once('.') {
        Some((_, "")) => return None,
        Some(split) => split,
        None => (digits, ""),
    };
    let all_digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    if whole.is_empty() || !all_digits(whole) || !all_digits(places) {
        return None;
    }
    let whole = whole.trim_start_matches('0');
    let places = places.trim_end_matches('0');
    if whole.len() > 26 || places.len() > PLACES as usize {
        return None;
    }
    let places_wide = PLACES as usize;
    let size: i128 = format!("{whole}{places:0<places_wide$}").parse().ok()?;
    Some(sign * size)
}
