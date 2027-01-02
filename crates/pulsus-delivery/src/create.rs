//! A delivery: what its create says, which import it is, and which lines
//! each of its parts holds.

use std::fmt;

use pulsus_catalogue::canonical::{canonical_json, sha256_hex};
use serde_json::{Value, json};

use crate::errors::{DeliveryError, not_readable};
use crate::fields::{
    MAX_WHOLE_NUMBER, Object, Place, Refusal, checked_body, list_of_texts, text_of,
};
use crate::kind::{DataKind, SourceManifest};

/// What a kind reads of a create.
#[derive(Debug, Clone, PartialEq)]
pub struct Terms<Own> {
    pub scope: Vec<String>,
    pub sequence: Vec<u64>,
    /// What else the kind keeps.
    pub own: Own,
}

/// A create's body.
#[derive(Debug, Clone, PartialEq)]
pub struct Delivery<Kind: DataKind> {
    pub delivery_id: String,
    pub scope: Vec<String>,
    pub sequence: Vec<u64>,
    pub mapping_version: u64,
    pub rows_per_part: u64,
    pub row_count: u64,
    pub part_count: u64,
    pub content_hash: String,
    /// What its kind keeps beside these.
    pub own: Kind::Own,
    /// The manifest a validation brings; `None` for a production delivery.
    pub validates: Option<InlineManifest<Kind>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InlineManifest<Kind: DataKind> {
    pub manifest: Kind::Manifest,
    pub content: String,
}

impl<Kind: DataKind> Delivery<Kind> {
    pub fn parse(body: &[u8]) -> Result<Self, Refusal> {
        let (object, _) = checked_body(Kind::fields(), body)?;
        let number = |name| whole(&object, name).unwrap_or_default();
        let mapping_version = number("mapping_version");
        let validates = match object.get("manifest") {
            Some(sent) => Some(inline_manifest(sent, mapping_version)?),
            None if is_validation(&object) => {
                return Err(Refusal::new("manifest", "is required"));
            }
            None => None,
        };
        let Terms {
            scope,
            sequence,
            own,
        } = Kind::terms(&object);
        Ok(Delivery {
            delivery_id: text_of(&object, "delivery_id"),
            scope,
            sequence,
            mapping_version,
            rows_per_part: number("rows_per_part"),
            row_count: number("row_count"),
            part_count: number("part_count"),
            content_hash: text_of(&object, "content_hash"),
            own,
            validates,
        })
    }

    /// The create of an import that stands: its body was accepted once.
    pub fn stored(content: &str) -> Result<Self, DeliveryError> {
        Ok(Self::parse(content.as_bytes()).map_err(not_readable)?)
    }

    /// The identity of its import: 32 hex digits.
    pub fn identity(&self, tenant: &str, source_id: &str) -> String {
        let names = match &self.validates {
            None => json!(["production", tenant, source_id, self.delivery_id]),
            Some(manifest) => {
                let sequence: Vec<String> = self.sequence.iter().map(u64::to_string).collect();
                json!([
                    "validation",
                    tenant,
                    source_id,
                    Kind::identifies(&self.own),
                    self.scope,
                    sequence,
                    manifest.manifest.sha256(),
                    self.content_hash,
                ])
            }
        };
        digits_of(&names)
    }

    /// The lines of part `part`; `None` when the delivery has no such part.
    pub fn rows_of(&self, part: u64) -> Option<PartRows> {
        if !(1..=self.part_count).contains(&part) {
            return None;
        }
        let before = (part - 1) * self.rows_per_part;
        Some(PartRows {
            first: before + 1,
            count: self.rows_per_part.min(self.row_count - before),
        })
    }
}

/// Whether `parts`, in order, are all of 1 to `part_count`.
pub fn are_all_parts(parts: impl ExactSizeIterator<Item = u64>, part_count: u64) -> bool {
    parts.len() as u64 == part_count && parts.zip(1..).all(|(held, number)| held == number)
}

/// The lines of one part: the ordinal of its first, and how many it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartRows {
    pub first: u64,
    pub count: u64,
}

const IDENTITY_DIGITS: usize = 32;

/// What a scope is found by, from the texts that name it.
pub fn key_of(names: &Value) -> u128 {
    u128::from_str_radix(&digits_of(names), 16).unwrap_or_default()
}

/// The first 32 hex digits of the SHA-256 of these texts' canonical form.
fn digits_of(names: &Value) -> String {
    // Texts alone: they always have a canonical form.
    let canonical = canonical_json(names.to_string().as_bytes()).unwrap_or_default();
    let mut digits = sha256_hex(&canonical);
    digits.truncate(IDENTITY_DIGITS);
    digits
}

/// An import's ID: its identity, `-`, and the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportId {
    pub identity: String,
    pub attempt: u32,
}

impl ImportId {
    pub fn parse(text: &str) -> Option<ImportId> {
        let (identity, attempt) = text.split_once('-')?;
        let id = ImportId {
            identity: identity.to_owned(),
            attempt: attempt.parse().ok().filter(|attempt| *attempt > 0)?,
        };
        (is_hex(identity, IDENTITY_DIGITS) && id.to_string() == text).then_some(id)
    }
}

impl fmt::Display for ImportId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.identity, self.attempt)
    }
}

/// Whether `text` is `digits` lowercase hex digits.
pub fn is_hex(text: &str, digits: usize) -> bool {
    text.len() == digits
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

// --- The checks that a kind names in its list of fields ---

pub fn delivery_id(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let printable = |text: &str| text.bytes().all(|byte| matches!(byte, b' '..=b'~'));
    match value.as_str() {
        Some(text) if (1..=256).contains(&text.len()) && printable(text) => Ok(()),
        _ => place.refuse("must be 1 to 256 printable ASCII characters"),
    }
}

pub fn scope(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match list_of_texts(value) {
        Some(texts) if texts.iter().all(|text| !text.is_empty()) => Ok(()),
        _ => place.refuse("must be a list of non-empty texts"),
    }
}

pub fn sequence(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match list_of_numbers(value) {
        Some(_) => Ok(()),
        None => place.refuse(format!(
            "must be a list of whole numbers from 0 to {MAX_WHOLE_NUMBER}"
        )),
    }
}

/// The items of a list of whole numbers.
pub fn list_of_numbers(value: &Value) -> Option<Vec<u64>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_u64().filter(|number| *number <= MAX_WHOLE_NUMBER))
        .collect()
}

pub fn rows_per_part<Kind: DataKind>(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let most = Kind::MOST_ROWS_PER_PART;
    match value.as_u64() {
        Some(rows) if (1..=most).contains(&rows) => Ok(()),
        _ => place.refuse(format!("must be a whole number from 1 to {most}")),
    }
}

/// As many parts as the lines fill, the last one perhaps in part. The two
/// fields it is reckoned from stand before it in the list.
pub fn part_count(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let Some(sent) = value.as_u64() else {
        return place.refuse("must be a whole number");
    };
    let (Some(rows), Some(per_part)) = (
        whole(place.body, "row_count"),
        whole(place.body, "rows_per_part"),
    ) else {
        return Ok(());
    };
    let parts = rows.div_ceil(per_part);
    if sent == parts {
        return Ok(());
    }
    place.refuse(format!(
        "must be {parts}, for row_count {rows} at rows_per_part {per_part}"
    ))
}

pub fn content_hash(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if is_hex(text, 64) => Ok(()),
        _ => place.refuse("must be 64 lowercase hex digits"),
    }
}

pub fn manifest(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value {
        _ if !is_validation(place.body) => place.refuse("only with validate_only"),
        Value::Object(_) => Ok(()),
        Value::Null => place.refuse("is required"),
        _ => place.refuse("must be an object"),
    }
}

fn is_validation(body: &Object) -> bool {
    body.get("validate_only") == Some(&Value::Bool(true))
}

fn inline_manifest<Kind: DataKind>(
    sent: &Value,
    mapping_version: u64,
) -> Result<InlineManifest<Kind>, Refusal> {
    let content = sent.to_string();
    let manifest = Kind::manifest(content.as_bytes())
        .map_err(|refusal| Refusal::new(format!("manifest.{}", refusal.field), refusal.must))?;
    if manifest.mapping_version() != mapping_version {
        let must = format!("must be the manifest's, {}", manifest.mapping_version());
        return Err(Refusal::new("mapping_version", must));
    }
    Ok(InlineManifest { manifest, content })
}

fn whole(object: &Object, name: &str) -> Option<u64> {
    object.get(name)?.as_u64()
}
