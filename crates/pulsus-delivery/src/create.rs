//! A delivery: what its create says, which import it is, and which lines
//! each of its parts holds.
//!
//! This folder knows nothing of bills. What differs from one kind of data to
//! another is handed to it ([`Accepts`]).
//!
//! | module | its one decision |
//! |---|---|
//! | this one | what a create may say, and which import it names |
//! | [`import`] | an import's state, when it expires, and how it is shown |
//! | [`answer`] | what a create, a part and a commit are answered |
//! | [`publish`] | which bill of a scope counts, and what its publication holds |
//! | [`publications`] | the claimed rows of the publications, and the statements over them |
//! | [`verdict`] | what is wrong with a delivery as a whole |
//! | [`totals`] | how sums are added up, stored and shown |
//! | [`catalogue`] | the claimed rows of an import, the statements over them, and when rows that were read are complete |

pub mod answer;
pub mod catalogue;
pub mod import;
pub mod publications;
pub mod publish;
#[path = "../../pulsus-costql/src/totals.rs"]
pub mod totals;
pub mod verdict;

use std::fmt;

use pulsus_catalogue::canonical::{canonical_json, sha256_hex};
use serde_json::{Value, json};

use self::totals::{Sum, Totals};
use crate::fields::{
    Check, Field, MAX_WHOLE_NUMBER, NOT_YET, Object, Place, Refusal, checked_body, list_of_texts,
    optional, refused, required, text_of, true_or_false, whole_number,
};

/// The most lines a part may hold.
pub const MAX_ROWS_PER_PART: u64 = 1_000_000;

/// The columns of one kind of data decide these parts of a create.
pub(crate) struct Accepts {
    pub(crate) dataset: Check,
    pub(crate) control_totals: Check,
    /// Reads what `control_totals` lets through.
    pub(crate) totals: fn(&Value) -> Option<Totals>,
    /// The two sums of a currency there.
    pub(crate) sums: [Sum; 2],
    /// Reads the manifest of a validation.
    pub(crate) manifest: fn(&[u8]) -> Result<ManifestTerms, Refusal>,
}

/// What a manifest lays down for a delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestTerms {
    pub mapping_version: u64,
    /// Of its canonical form.
    pub sha256: String,
    pub focus_version: String,
    /// How many texts a scope has, when the manifest says so.
    pub scope_keys: Option<usize>,
    pub sequence_elements: usize,
}

/// A create's body.
#[derive(Debug, Clone, PartialEq)]
pub struct Delivery {
    pub delivery_id: String,
    pub dataset: String,
    pub scope: Vec<String>,
    pub sequence: Vec<u64>,
    pub mapping_version: u64,
    pub rows_per_part: u64,
    pub row_count: u64,
    pub part_count: u64,
    pub content_hash: String,
    pub control_totals: Totals,
    /// The two sums of each currency there.
    pub sums: [Sum; 2],
    /// The manifest a validation brings; `None` for a production delivery.
    pub validates: Option<InlineManifest>,
    /// `None` when it is no text; then it is no manifest's either.
    focus_version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineManifest {
    pub terms: ManifestTerms,
    pub content: String,
}

fn fields(accepts: &Accepts) -> [Field; 16] {
    [
        required("delivery_id", delivery_id),
        required("dataset", accepts.dataset),
        required("scope", scope),
        required("correction_style", correction_style),
        required("sequence", sequence),
        required("mapping_version", whole_number),
        required("focus_version", |_, _| Ok(())),
        required("format", format_name),
        required("rows_per_part", rows_per_part),
        required("row_count", whole_number),
        required("part_count", part_count),
        required("content_hash", content_hash),
        required("control_totals", accepts.control_totals),
        optional("validate_only", true_or_false),
        optional("manifest", manifest),
        refused("source_failure", NOT_YET),
    ]
}

impl Delivery {
    pub(crate) fn parse(body: &[u8], accepts: &Accepts) -> Result<Delivery, Refusal> {
        let (object, _) = checked_body(&fields(accepts), body)?;
        let number = |name| whole(&object, name).unwrap_or_default();
        let mapping_version = number("mapping_version");
        let validates = match object.get("manifest") {
            Some(sent) => Some(inline_manifest(sent, mapping_version, accepts)?),
            None if is_validation(&object) => {
                return Err(Refusal::new("manifest", "is required"));
            }
            None => None,
        };
        Ok(Delivery {
            delivery_id: text_of(&object, "delivery_id"),
            dataset: text_of(&object, "dataset"),
            scope: list_of_texts(&object["scope"]).unwrap_or_default(),
            sequence: list_of_numbers(&object["sequence"]).unwrap_or_default(),
            mapping_version,
            rows_per_part: number("rows_per_part"),
            row_count: number("row_count"),
            part_count: number("part_count"),
            content_hash: text_of(&object, "content_hash"),
            control_totals: (accepts.totals)(&object["control_totals"]).unwrap_or_default(),
            sums: accepts.sums,
            validates,
            focus_version: object["focus_version"].as_str().map(str::to_owned),
        })
    }

    /// Whether it is as its manifest says.
    pub fn against(&self, terms: &ManifestTerms) -> Result<(), Refusal> {
        let counts = [
            (
                "sequence",
                self.sequence.len(),
                "sequence_elements",
                Some(terms.sequence_elements),
            ),
            ("scope", self.scope.len(), "scope_keys", terms.scope_keys),
        ];
        for (field, sent, named_by, named) in counts {
            if let Some(named) = named.filter(|named| *named != sent) {
                let must = format!("must have {named} elements, the manifest's {named_by}");
                return Err(Refusal::new(field, must));
            }
        }
        if self.focus_version.as_ref() != Some(&terms.focus_version) {
            let must = format!(
                "must be {}, as manifest {} says",
                terms.focus_version, terms.mapping_version
            );
            return Err(Refusal::new("focus_version", must));
        }
        Ok(())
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
                    self.dataset,
                    self.scope,
                    sequence,
                    manifest.terms.sha256,
                    self.content_hash,
                ])
            }
        };
        digits_of(&names)
    }

    /// Its scope among all of the tenant's, as the publications are found by.
    pub fn scope_key(&self, source_id: &str) -> u128 {
        let names = json!([source_id, self.dataset, self.scope]);
        u128::from_str_radix(&digits_of(&names), 16).unwrap_or_default()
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

// --- The checks ---

fn delivery_id(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let printable = |text: &str| text.bytes().all(|byte| matches!(byte, b' '..=b'~'));
    match value.as_str() {
        Some(text) if (1..=256).contains(&text.len()) && printable(text) => Ok(()),
        _ => place.refuse("must be 1 to 256 printable ASCII characters"),
    }
}

fn scope(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match list_of_texts(value) {
        Some(texts) if texts.iter().all(|text| !text.is_empty()) => Ok(()),
        _ => place.refuse("must be a list of non-empty texts"),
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

fn sequence(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match list_of_numbers(value) {
        Some(_) => Ok(()),
        None => place.refuse(format!(
            "must be a list of whole numbers from 0 to {MAX_WHOLE_NUMBER}"
        )),
    }
}

fn list_of_numbers(value: &Value) -> Option<Vec<u64>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_u64().filter(|number| *number <= MAX_WHOLE_NUMBER))
        .collect()
}

fn format_name(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some("parquet") => Ok(()),
        Some("csv") => place.refuse("csv is not accepted yet"),
        _ => place.refuse("must be parquet"),
    }
}

fn rows_per_part(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_u64() {
        Some(1..=MAX_ROWS_PER_PART) => Ok(()),
        _ => place.refuse(format!(
            "must be a whole number from 1 to {MAX_ROWS_PER_PART}"
        )),
    }
}

/// As many parts as the lines fill, the last one perhaps in part. The two
/// fields it is reckoned from stand before it in the list.
fn part_count(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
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

pub(crate) fn content_hash(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if is_hex(text, 64) => Ok(()),
        _ => place.refuse("must be 64 lowercase hex digits"),
    }
}

fn manifest(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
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

fn inline_manifest(
    sent: &Value,
    mapping_version: u64,
    accepts: &Accepts,
) -> Result<InlineManifest, Refusal> {
    let content = sent.to_string();
    let terms = (accepts.manifest)(content.as_bytes())
        .map_err(|refusal| Refusal::new(format!("manifest.{}", refusal.field), refusal.must))?;
    if terms.mapping_version != mapping_version {
        let must = format!("must be the manifest's, {}", terms.mapping_version);
        return Err(Refusal::new("mapping_version", must));
    }
    Ok(InlineManifest { terms, content })
}

fn whole(object: &Object, name: &str) -> Option<u64> {
    object.get(name)?.as_u64()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::bill::delivery;

    /// The cost agent's own create.
    fn create() -> Value {
        json!({
            "delivery_id": "3eebbf68f4876d22ef9499b16d159ab54851af0b7d8ba0a70dffd5fa1dcc1687",
            "dataset": "CostAndUsage",
            "scope": ["A", "202611", "2026-11-15"],
            "correction_style": "replacement",
            "sequence": [1, 1_794_758_400_000_000_u64, 4200],
            "mapping_version": 1,
            "focus_version": "1.5",
            "format": "parquet",
            "rows_per_part": 1_000_000,
            "part_count": 1,
            "row_count": 5,
            "content_hash": "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e",
            "control_totals": {"USD": {"billed": "11.691500000000", "effective": "18.891500000000"}},
        })
    }

    fn manifest() -> Value {
        json!({
            "mapping_version": 1,
            "focus_version": "1.5",
            "datasets": ["CostAndUsage"],
            "sequence_elements": ["mapping_version", "export_time_us", "row_count"],
        })
    }

    /// The create with these fields as given; without one that is `absent`.
    fn with(changes: Value) -> Vec<u8> {
        let mut body = create();
        let fields = body.as_object_mut().expect("a body is an object");
        for (name, value) in changes.as_object().expect("the changes are an object") {
            match value.as_str() {
                Some("absent") => fields.remove(name),
                _ => fields.insert(name.clone(), value.clone()),
            };
        }
        serde_json::to_vec(&body).expect("JSON")
    }

    fn answer(changes: Value) -> String {
        match delivery(&with(changes)) {
            Ok(_) => "accepted".to_owned(),
            Err(refusal) => refusal.to_string(),
        }
    }

    const WHOLE: &str = "must be a whole number from 0 to 9007199254740991";

    /// T1.
    #[test]
    fn every_field_has_its_rule() {
        let long = "a".repeat(256);
        let accepted = [
            json!({}),
            json!({"delivery_id": long}),
            json!({"delivery_id": "a b~"}),
            json!({"scope": []}),
            json!({"scope": ["A", "A"]}),
            json!({"sequence": [0, 9_007_199_254_740_991_u64]}),
            json!({"sequence": []}),
            json!({"mapping_version": 0}),
            json!({"rows_per_part": 1, "part_count": 5}),
            json!({"rows_per_part": 1_000_000}),
            json!({"row_count": 0, "part_count": 0}),
            json!({"row_count": 2_000_000, "part_count": 2}),
            json!({"row_count": 2_000_001, "part_count": 3}),
            json!({"control_totals": {}}),
            json!({"control_totals": {"USD": {"billed": "-0.5", "effective": "7"}}}),
            json!({"control_totals": {"USD": {"billed": "1.1234567890120", "effective": "0"}}}),
            json!({"control_totals": {"USD": {"billed": "9".repeat(26), "effective": "0"}}}),
            json!({"validate_only": false}),
            json!({"validate_only": true, "manifest": manifest()}),
        ];
        for changes in accepted {
            assert_eq!(answer(changes.clone()), "accepted", "{changes}");
        }

        for field in [
            "delivery_id",
            "dataset",
            "scope",
            "correction_style",
            "sequence",
            "mapping_version",
            "focus_version",
            "format",
            "rows_per_part",
            "row_count",
            "part_count",
            "content_hash",
            "control_totals",
        ] {
            for left_out in [json!("absent"), json!(null)] {
                let changes = json!({ field: left_out });
                assert_eq!(answer(changes), format!("{field}: is required"));
            }
        }

        let id = "must be 1 to 256 printable ASCII characters";
        let scope = "must be a list of non-empty texts";
        let sequence = "must be a list of whole numbers from 0 to 9007199254740991";
        let rows = "must be a whole number from 1 to 1000000";
        let hash = "must be 64 lowercase hex digits";
        let sums = "must name for each currency billed and effective, each a decimal text with \
                    at most 26 whole digits and 12 decimal places, zeros at the end aside";
        let usd = |billed: &str| json!({"USD": {"billed": billed, "effective": "1"}});
        let refused = [
            ("delivery_id", json!(""), id),
            ("delivery_id", json!("a".repeat(257)), id),
            ("delivery_id", json!("é"), id),
            ("delivery_id", json!("a\n"), id),
            ("delivery_id", json!(1), id),
            (
                "dataset",
                json!("BillingPeriod"),
                "BillingPeriod is not accepted yet",
            ),
            (
                "dataset",
                json!("InvoiceDetail"),
                "InvoiceDetail is not accepted yet",
            ),
            (
                "dataset",
                json!("ContractCommitment"),
                "ContractCommitment is not accepted yet",
            ),
            ("dataset", json!("SkuPrice"), "SkuPrice is not accepted yet"),
            ("dataset", json!("Costs"), "must be CostAndUsage"),
            ("dataset", json!(1), "must be CostAndUsage"),
            ("scope", json!("A"), scope),
            ("scope", json!([""]), scope),
            ("scope", json!([1]), scope),
            (
                "correction_style",
                json!("delta"),
                "delta is not accepted yet",
            ),
            (
                "correction_style",
                json!("ledger"),
                "ledger is not accepted yet",
            ),
            ("correction_style", json!("other"), "must be replacement"),
            ("sequence", json!(1), sequence),
            ("sequence", json!([-1]), sequence),
            ("sequence", json!([9_007_199_254_740_992_u64]), sequence),
            ("sequence", json!(["1"]), sequence),
            ("mapping_version", json!(-1), WHOLE),
            ("mapping_version", json!("1"), WHOLE),
            ("format", json!("csv"), "csv is not accepted yet"),
            ("format", json!("json"), "must be parquet"),
            ("rows_per_part", json!(0), rows),
            ("rows_per_part", json!(1_000_001), rows),
            ("rows_per_part", json!(1.5), rows),
            ("row_count", json!(-1), WHOLE),
            ("row_count", json!(9_007_199_254_740_992_u64), WHOLE),
            ("part_count", json!("1"), "must be a whole number"),
            (
                "part_count",
                json!(0),
                "must be 1, for row_count 5 at rows_per_part 1000000",
            ),
            ("content_hash", json!("d28c"), hash),
            ("content_hash", json!("D".repeat(64)), hash),
            ("control_totals", json!([]), sums),
            (
                "control_totals",
                json!({"": {"billed": "1", "effective": "1"}}),
                sums,
            ),
            ("control_totals", json!({"USD": {"billed": "1"}}), sums),
            (
                "control_totals",
                json!({"USD": {"billed": "1", "effective": "1", "list": "1"}}),
                sums,
            ),
            (
                "control_totals",
                json!({"USD": {"billed": 1, "effective": "1"}}),
                sums,
            ),
            ("control_totals", usd("1E400"), sums),
            ("control_totals", usd("1.1234567890121"), sums),
            ("control_totals", usd(&"9".repeat(27)), sums),
            ("control_totals", usd("1."), sums),
            ("control_totals", usd(".5"), sums),
            ("control_totals", usd("+1"), sums),
            ("control_totals", usd("-"), sums),
            ("control_totals", usd(""), sums),
            ("validate_only", json!(1), "must be true or false"),
            ("manifest", manifest(), "only with validate_only"),
            ("source_failure", json!("a"), "not accepted yet"),
            ("sequnce", json!([]), "unknown field"),
        ];
        for (field, value, must) in refused {
            let changes = json!({ field: value });
            assert_eq!(
                answer(changes.clone()),
                format!("{field}: {must}"),
                "{changes}"
            );
        }

        let mut without_elements = manifest();
        without_elements["sequence_elements"] = json!(1);
        for (changes, text) in [
            (
                json!({"row_count": 0}),
                "part_count: must be 0, for row_count 0 at rows_per_part 1000000",
            ),
            (
                json!({"row_count": 2_000_000, "part_count": 3}),
                "part_count: must be 2, for row_count 2000000 at rows_per_part 1000000",
            ),
            (
                json!({"row_count": 2_000_001, "part_count": 2}),
                "part_count: must be 3, for row_count 2000001 at rows_per_part 1000000",
            ),
            (json!({"validate_only": true}), "manifest: is required"),
            (
                json!({"validate_only": true, "manifest": null}),
                "manifest: is required",
            ),
            (
                json!({"validate_only": true, "manifest": []}),
                "manifest: must be an object",
            ),
            (
                json!({"validate_only": false, "manifest": manifest()}),
                "manifest: only with validate_only",
            ),
            (
                json!({"validate_only": true, "manifest": {}}),
                "manifest.mapping_version: is required",
            ),
            (
                json!({"validate_only": true, "manifest": without_elements}),
                "manifest.sequence_elements: must be a list of non-empty texts, none twice",
            ),
            (
                json!({"validate_only": true, "manifest": manifest(), "mapping_version": 2}),
                "mapping_version: must be the manifest's, 1",
            ),
        ] {
            assert_eq!(answer(changes.clone()), text, "{changes}");
        }

        let terms = |scope_keys| ManifestTerms {
            mapping_version: 1,
            sha256: String::new(),
            focus_version: "1.5".to_owned(),
            scope_keys,
            sequence_elements: 3,
        };
        for (changes, scope_keys, text) in [
            (json!({}), None, "accepted"),
            (json!({}), Some(3), "accepted"),
            (
                json!({"sequence": [1, 2]}),
                None,
                "sequence: must have 3 elements, the manifest's sequence_elements",
            ),
            (
                json!({"scope": ["A", "202611"]}),
                Some(3),
                "scope: must have 3 elements, the manifest's scope_keys",
            ),
            (json!({"scope": ["A", "202611"]}), None, "accepted"),
            (
                json!({"focus_version": "1.4"}),
                None,
                "focus_version: must be 1.5, as manifest 1 says",
            ),
            (
                json!({"focus_version": 1.5}),
                None,
                "focus_version: must be 1.5, as manifest 1 says",
            ),
        ] {
            let sent = delivery(&with(changes.clone())).expect("accepted by itself");
            let answer = match sent.against(&terms(scope_keys)) {
                Ok(()) => "accepted".to_owned(),
                Err(refusal) => refusal.to_string(),
            };
            assert_eq!(answer, text, "{changes}");
        }

        let three_parts = json!({"row_count": 2_000_001, "part_count": 3});
        let three_parts = delivery(&with(three_parts)).expect("accepted");
        let rows = |part| {
            let rows = three_parts.rows_of(part)?;
            Some((rows.first, rows.count))
        };
        assert_eq!(
            [0, 1, 2, 3, 4].map(rows),
            [
                None,
                Some((1, 1_000_000)),
                Some((1_000_001, 1_000_000)),
                Some((2_000_001, 1)),
                None
            ]
        );
    }

    /// T12: what a scope is found by. The literal was computed outside this
    /// code.
    #[test]
    fn a_scope_has_one_key() {
        let key = |changes: Value, source_id: &str| {
            let sent = delivery(&with(changes)).expect("accepted");
            sent.scope_key(source_id)
        };
        let expected = 105639482568733504545427921701440075494;
        assert_eq!(key(json!({}), "gcp-main"), expected);
        let other = json!({"delivery_id": "other", "sequence": [2]});
        assert_eq!(key(other, "gcp-main"), expected);
        assert_ne!(key(json!({}), "gcp-two"), expected);
        let joined = json!({"scope": ["A", "202611", "2026-11-16"]});
        assert_ne!(key(joined, "gcp-main"), expected);
    }

    /// T2. The three literals were computed outside this code.
    #[test]
    fn an_import_has_one_id() {
        let identity = |changes: Value, tenant: &str, source_id: &str| {
            let sent = delivery(&with(changes)).expect("accepted");
            sent.identity(tenant, source_id)
        };
        let production = identity(json!({}), "t1", "gcp-main");
        assert_eq!(production, "40c89f1246805bcf90c313cc3fb2e958");
        assert_eq!(
            identity(json!({}), "t2", "gcp-main"),
            "887ff0a44532cd7d975aaec567820c35"
        );
        assert_ne!(identity(json!({}), "t1", "gcp-two"), production);
        let other = identity(json!({"delivery_id": "other"}), "t1", "gcp-main");
        assert_ne!(other, production);

        let validation = |changes: Value| {
            let mut body = json!({
                "validate_only": true,
                "manifest": manifest(),
                "sequence": [3, 1_794_758_400_000_000_u64, 4200],
                "content_hash":
                    "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2",
            });
            for (name, value) in changes.as_object().expect("an object") {
                body[name] = value.clone();
            }
            identity(body, "t1", "gcp-main")
        };
        let first = validation(json!({}));
        assert_eq!(first, "5bc1add3827361213380b7ef1bc7d4c1");
        assert_eq!(validation(json!({"delivery_id": "other"})), first);
        let mut edited = manifest();
        edited["connector"] = json!("gcp");
        for changes in [
            json!({"scope": ["A"]}),
            json!({"sequence": [4, 1_794_758_400_000_000_u64, 4200]}),
            json!({"manifest": edited}),
            json!({"content_hash": "0".repeat(64)}),
        ] {
            assert_ne!(validation(changes.clone()), first, "{changes}");
        }
        // No body names another dataset yet.
        let body = with(json!({"validate_only": true, "manifest": manifest()}));
        let sent = delivery(&body).expect("accepted");
        let other = Delivery {
            dataset: "SkuPrice".to_owned(),
            ..sent.clone()
        };
        assert_ne!(
            other.identity("t1", "gcp-main"),
            sent.identity("t1", "gcp-main")
        );

        let id = ImportId {
            identity: production.clone(),
            attempt: 1,
        };
        assert_eq!(id.to_string(), format!("{production}-1"));
        assert_eq!(ImportId::parse(&format!("{production}-1")), Some(id));
        for text in [
            format!("{production}-0"),
            format!("{production}-01"),
            format!("{production}-+1"),
            format!("{}-1", production.to_uppercase()),
            format!("{}-1", &production[1..]),
            format!("{production}-"),
            production,
            String::new(),
        ] {
            assert_eq!(ImportId::parse(&text), None, "{text}");
        }
    }
}
