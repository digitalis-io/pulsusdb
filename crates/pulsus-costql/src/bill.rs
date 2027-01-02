//! What a create has to say for Cost and Usage, and what a whole bill is held
//! against.

use std::collections::BTreeMap;

use arrow_buffer::i256;
use pulsus_delivery::catalogue::StoredFault;
use pulsus_delivery::create::{
    Delivery, Terms, content_hash, delivery_id, list_of_numbers, manifest, part_count,
    rows_per_part, scope, sequence,
};
use pulsus_delivery::fields::{
    Field, NOT_YET, Object, Place, Refusal, optional, refused, required, text_of, texts_of,
    true_or_false, whole_number,
};
use serde::Serialize;
use serde_json::Value;

use crate::coverage::{scope_of, time_of};
use crate::focus::Dataset;
use crate::kind::CostQl;
use crate::source::{Manifest, Registration};
use crate::totals::{PLACES, Sum, Totals, TotalsRow};

/// The two sums of each currency.
pub const SUMS: [Sum; 2] = [
    Sum {
        name: "billed",
        column: "BilledCost",
    },
    Sum {
        name: "effective",
        column: "EffectiveCost",
    },
];

pub(crate) const FIELDS: &[Field] = &[
    required("delivery_id", delivery_id),
    required("dataset", dataset),
    required("scope", scope),
    required("correction_style", correction_style),
    required("sequence", sequence),
    required("mapping_version", whole_number),
    required("focus_version", |_, _| Ok(())),
    required("format", format_name),
    required("rows_per_part", rows_per_part::<CostQl>),
    required("row_count", whole_number),
    required("part_count", part_count),
    required("content_hash", content_hash),
    required("control_totals", control_totals),
    optional("validate_only", true_or_false),
    optional("manifest", manifest),
    optional("source_read_at", read_at),
    refused("source_failure", NOT_YET),
];

/// What a create says of a bill alone.
#[derive(Debug, Clone, PartialEq)]
pub struct BillTerms {
    pub dataset: String,
    /// `None` when it is no text; then it is no manifest's either.
    pub focus_version: Option<String>,
    pub control_totals: Totals,
    /// When its sender began to read the export, in Unix seconds.
    pub source_read_at: Option<u32>,
}

/// A create's body.
pub fn delivery(body: &[u8]) -> Result<Delivery<CostQl>, Refusal> {
    Delivery::parse(body)
}

pub(crate) fn terms(body: &Object) -> Terms<BillTerms> {
    Terms {
        scope: texts_of(body, "scope"),
        sequence: list_of_numbers(&body["sequence"]).unwrap_or_default(),
        own: BillTerms {
            dataset: text_of(body, "dataset"),
            focus_version: body["focus_version"].as_str().map(str::to_owned),
            control_totals: totals(&body["control_totals"]).unwrap_or_default(),
            source_read_at: body.get("source_read_at").and_then(time_in),
        },
    }
}

/// Whether a bill is as its manifest says.
pub(crate) fn against(
    delivery: &Delivery<CostQl>,
    registration: &Registration,
    manifest: &Manifest,
) -> Result<(), Refusal> {
    let counts = [
        (
            "sequence",
            delivery.sequence.len(),
            "sequence_elements",
            Some(manifest.sequence_elements),
        ),
        (
            "scope",
            delivery.scope.len(),
            "scope_keys",
            manifest.scope_keys.as_ref().map(Vec::len),
        ),
    ];
    for (field, sent, named_by, named) in counts {
        if let Some(named) = named.filter(|named| *named != sent) {
            let must = format!("must have {named} elements, the manifest's {named_by}");
            return Err(Refusal::new(field, must));
        }
    }
    let focus_version = manifest.focus_version.name();
    if delivery.own.focus_version.as_deref() != Some(focus_version) {
        let must = format!(
            "must be {focus_version}, as manifest {} says",
            manifest.mapping_version
        );
        return Err(Refusal::new("focus_version", must));
    }
    scope_of(&delivery.scope, manifest, registration)?;
    let refuse = |must: &str| Err(Refusal::new("source_read_at", must));
    match (manifest.by_day(), delivery.own.source_read_at) {
        (true, None) => refuse("is required, as the source is sent by day"),
        (false, Some(_)) => refuse("only for a source sent by day"),
        _ => Ok(()),
    }
}

// --- A bill as a whole ---

/// The sums of all its parts.
pub(crate) fn sums_of(parts: &[&Vec<TotalsRow>]) -> Totals {
    let mut sums = Totals::default();
    for part in parts {
        sums.add_rows(part);
    }
    sums
}

/// The sums that are not as they were declared.
pub(crate) fn differences(declared: &Totals, sums: &Totals) -> Vec<StoredFault> {
    let mut faults = Vec::new();
    for (i, sum) in SUMS.iter().enumerate() {
        // A currency on one side alone is a difference, also at 0.
        let of_each = |totals: &Totals| -> Vec<_> {
            let currencies = totals.0.iter();
            currencies
                .map(|(currency, sums)| (currency.clone(), sums[i]))
                .collect()
        };
        if of_each(sums) != of_each(declared) {
            faults.push((0, sum.column.to_owned(), "control_totals".to_owned()));
        }
    }
    faults
}

/// What an import's answer has of a bill alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ShownSums {
    /// The sums of its lines, by currency and by name, once it has been
    /// checked and no part has a fault.
    control_totals: Option<BTreeMap<String, BTreeMap<&'static str, String>>>,
}

impl ShownSums {
    pub(crate) fn of(parts: Option<&[&Vec<TotalsRow>]>) -> ShownSums {
        ShownSums {
            control_totals: parts.map(|parts| sums_of(parts).shown(&SUMS)),
        }
    }
}

// --- The checks ---

fn time_in(value: &Value) -> Option<u32> {
    time_of(value.as_str()?)
}

fn read_at(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match time_in(value) {
        Some(_) => Ok(()),
        None => place.refuse("must be a time in UTC such as 2026-12-02T06:05:00Z"),
    }
}

/// The one correction style, so far.
pub(crate) fn correction_style(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some("replacement") => Ok(()),
        Some(style @ ("delta" | "ledger")) => place.refuse(format!("{style} is not accepted yet")),
        _ => place.refuse("must be replacement"),
    }
}

fn format_name(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some("parquet") => Ok(()),
        Some("csv") => place.refuse("csv is not accepted yet"),
        _ => place.refuse("must be parquet"),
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
        let [billed, effective] = SUMS.map(sum);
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
