//! What a source's registration and its manifests may say.
//!
//! Each object of a body has one list of its fields ([`Field`]), which says
//! of each name what is accepted or why it is refused. A name outside the
//! list is refused too, so nothing that is sent is stored without effect.

use pulsus_catalogue::canonical::{NotCanonical, canonical_json, sha256_hex};
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

use crate::focus::{self, Dataset, Kind, Version};

/// The largest whole number every JSON reader holds exactly.
pub const MAX_MAPPING_VERSION: u64 = 9_007_199_254_740_991;

/// Why a body is refused: the field, and what it has to be.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{field}: {must}")]
pub struct Refusal {
    pub field: String,
    pub must: String,
}

impl Refusal {
    pub fn new(field: impl Into<String>, must: impl Into<String>) -> Self {
        Refusal {
            field: field.into(),
            must: must.into(),
        }
    }
}

type Object = Map<String, Value>;

/// The fields of a body that were sent, in the order the interface lists
/// them; serialised, a JSON object in that order.
#[derive(Debug, Clone, PartialEq)]
pub struct SentFields(pub Vec<(&'static str, Value)>);

impl Serialize for SentFields {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(name, value)| (name, value)))
    }
}

/// Where a value stands: its path in the body, and the whole body's fields.
struct Place<'a> {
    path: String,
    body: &'a Object,
}

impl<'a> Place<'a> {
    /// A field of this object, or an element of this list.
    fn inner(&self, path: String) -> Place<'a> {
        Place {
            path,
            body: self.body,
        }
    }

    fn refuse<T>(&self, must: impl Into<String>) -> Result<T, Refusal> {
        Err(Refusal::new(&self.path, must))
    }
}

type Check = fn(&Value, &Place<'_>) -> Result<(), Refusal>;

/// What is done with a field that is sent.
enum Rule {
    Required(Check),
    Optional(Check),
    Refused(&'static str),
}

struct Field {
    name: &'static str,
    rule: Rule,
}

const fn required(name: &'static str, check: Check) -> Field {
    Field {
        name,
        rule: Rule::Required(check),
    }
}

const fn optional(name: &'static str, check: Check) -> Field {
    Field {
        name,
        rule: Rule::Optional(check),
    }
}

const fn refused(name: &'static str, why: &'static str) -> Field {
    Field {
        name,
        rule: Rule::Refused(why),
    }
}

const NOT_YET: &str = "not accepted yet";

const REGISTRATION: &[Field] = &[
    required("source_id", source_id),
    required("account_scope", some_texts),
    required("expected_coverage", expected_coverage),
    optional("currency_exponents", currency_exponents),
    refused(
        "retention_class",
        "not accepted yet; the deployment's two cost retention settings apply to every source",
    ),
    refused("failure_notifications", NOT_YET),
    refused("filter", NOT_YET),
    refused(
        "credentials",
        "PulsusDB holds no cloud credential; give it to the cost agent",
    ),
];

const EXPECTED_COVERAGE: &[Field] = &[
    required("datasets", datasets),
    required("within_hours", within_hours),
];

const MANIFEST: &[Field] = &[
    required("mapping_version", mapping_version),
    required("focus_version", focus_version),
    required("datasets", datasets),
    required("sequence_elements", texts),
    optional("correction_style", correction_style),
    optional("connector", text),
    optional("connector_version", text),
    optional("providers", texts),
    optional("other_providers", true_or_false),
    optional("scope_keys", texts),
    optional("unsupplied", unsupplied),
    optional("resource_id", resource_id),
    refused("dataset_instance", NOT_YET),
    refused("columns", NOT_YET),
    refused("extensions", NOT_YET),
    refused("delivery_mechanism", NOT_YET),
    refused("time", NOT_YET),
    refused("financial_evidence", NOT_YET),
    refused("resources", NOT_YET),
    refused("features", NOT_YET),
    refused("conditions", NOT_YET),
    refused("quantity_tiers", NOT_YET),
];

const UNSUPPLIED: &[Field] = &[
    required("column", unsupplied_column),
    required("rows", row_class),
];

/// Holds `object` against its list of fields; `at` is the object's own path,
/// empty for a whole body.
fn check_fields(fields: &[Field], object: &Object, at: &str, body: &Object) -> Result<(), Refusal> {
    let path = |name: &str| match at {
        "" => name.to_owned(),
        _ => format!("{at}.{name}"),
    };
    for field in fields {
        match (&field.rule, object.get(field.name)) {
            (Rule::Required(check) | Rule::Optional(check), Some(value)) => check(
                value,
                &Place {
                    path: path(field.name),
                    body,
                },
            )?,
            (Rule::Required(_), None) => {
                return Err(Refusal::new(path(field.name), "is required"));
            }
            (Rule::Refused(why), Some(_)) => return Err(Refusal::new(path(field.name), *why)),
            (Rule::Optional(_) | Rule::Refused(_), None) => {}
        }
    }
    match object
        .keys()
        .find(|name| fields.iter().all(|field| field.name != *name))
    {
        Some(name) => Err(Refusal::new(path(name), "unknown field")),
        None => Ok(()),
    }
}

/// The fields that were sent, in the order of the object's list.
fn in_order(fields: &[Field], object: &Object) -> SentFields {
    let sent = fields
        .iter()
        .filter_map(|field| Some((field.name, object.get(field.name)?.clone())))
        .collect();
    SentFields(sent)
}

/// A body that passed its list of fields, and its content's SHA-256.
fn checked_body(fields: &[Field], body: &[u8]) -> Result<(Object, String), Refusal> {
    let canonical = canonical_json(body).map_err(|reason| {
        let field = match &reason {
            NotCanonical::NotJson(_) => "body",
            NotCanonical::RepeatedName(name) => name,
        };
        Refusal::new(field, reason.to_string())
    })?;
    let Ok(Value::Object(object)) = serde_json::from_slice(&canonical) else {
        return Err(Refusal::new("body", "must be a JSON object"));
    };
    check_fields(fields, &object, "", &object)?;
    Ok((object, sha256_hex(&canonical)))
}

/// A source's registration.
#[derive(Debug, Clone, PartialEq)]
pub struct Registration {
    pub source_id: String,
    /// The SHA-256 of the body's canonical form.
    pub sha256: String,
    pub fields: SentFields,
}

impl Registration {
    pub fn parse(body: &[u8]) -> Result<Registration, Refusal> {
        let (object, sha256) = checked_body(REGISTRATION, body)?;
        Ok(Registration {
            source_id: text_of(&object, "source_id"),
            sha256,
            fields: in_order(REGISTRATION, &object),
        })
    }
}

/// One version of a source's manifest: what the files of its connector hold.
#[derive(Debug, Clone, PartialEq)]
pub struct Manifest {
    pub mapping_version: u64,
    pub focus_version: Version,
    pub unsupplied: Vec<RowClass>,
    /// The SHA-256 of the body's canonical form.
    pub sha256: String,
    pub fields: SentFields,
}

impl Manifest {
    pub fn parse(body: &[u8]) -> Result<Manifest, Refusal> {
        let (object, sha256) = checked_body(MANIFEST, body)?;
        let focus_version = declared_version(&object)?;
        Ok(Manifest {
            mapping_version: object["mapping_version"].as_u64().unwrap_or_default(),
            focus_version,
            unsupplied: match object.get("unsupplied") {
                Some(value) => read_unsupplied(
                    value,
                    &Place {
                        path: "unsupplied".to_owned(),
                        body: &object,
                    },
                )?,
                None => Vec::new(),
            },
            sha256,
            fields: in_order(MANIFEST, &object),
        })
    }
}

/// The lines on which the provider leaves `column` without a value: those
/// for which every condition of one of `rows` holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowClass {
    pub column: String,
    pub rows: Vec<Vec<Condition>>,
}

/// One condition on a line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition {
    pub column: String,
    pub test: Test,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Test {
    Equal(Operand),
    NotEqual(Operand),
    In(Vec<String>),
    Null,
    NotNull,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operand {
    Value(String),
    Column(String),
}

// --- The checks ---

fn text_of(object: &Object, name: &str) -> String {
    object
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// What a source's ID has to be: the tenant's own rule, so that it stands in
/// a path and in a claim's token as it is.
pub fn is_source_id(text: &str) -> bool {
    (1..=pulsus_model::MAX_TENANT_BYTES).contains(&text.len())
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
}

pub const SOURCE_ID_RULE: &str = "must be 1 to 150 letters, digits, '_', '.' or '-'";

pub const MAPPING_VERSION_RULE: &str = "must be a whole number from 0 to 9007199254740991";

fn source_id(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if is_source_id(text) => Ok(()),
        _ => place.refuse(SOURCE_ID_RULE),
    }
}

fn mapping_version(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_u64() {
        Some(version) if version <= MAX_MAPPING_VERSION => Ok(()),
        _ => place.refuse(MAPPING_VERSION_RULE),
    }
}

fn text(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if !text.is_empty() => Ok(()),
        _ => place.refuse("must be a non-empty text"),
    }
}

/// The items of a list of non-empty texts, none twice.
fn distinct_texts(value: &Value) -> Option<Vec<&str>> {
    let mut items: Vec<&str> = Vec::new();
    for item in value.as_array()? {
        let item = item.as_str().filter(|item| !item.is_empty())?;
        if items.contains(&item) {
            return None;
        }
        items.push(item);
    }
    Some(items)
}

fn texts(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match distinct_texts(value) {
        Some(_) => Ok(()),
        None => place.refuse("must be a list of non-empty texts, none twice"),
    }
}

fn some_texts(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match distinct_texts(value) {
        Some(items) if !items.is_empty() => Ok(()),
        _ => place.refuse("must be a list of one or more non-empty texts, none twice"),
    }
}

fn true_or_false(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value {
        Value::Bool(_) => Ok(()),
        _ => place.refuse("must be true or false"),
    }
}

/// The datasets a source delivers: Cost and Usage alone, so far.
fn datasets(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let must = "must be CostAndUsage";
    let Some(items) = distinct_texts(value).filter(|items| !items.is_empty()) else {
        return place.refuse(must);
    };
    for item in items {
        match Dataset::parse(item) {
            Some(Dataset::CostAndUsage) => {}
            Some(_) => return place.refuse(format!("{item} is not accepted yet")),
            None => return place.refuse(must),
        }
    }
    Ok(())
}

fn expected_coverage(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_object() {
        Some(object) => check_fields(EXPECTED_COVERAGE, object, &place.path, place.body),
        None => place.refuse("must be an object of datasets and within_hours"),
    }
}

/// How long after an hour its charges are expected.
fn within_hours(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_u64() {
        Some(1..=8760) => Ok(()),
        _ => place.refuse("must be a whole number from 1 to 8760"),
    }
}

fn currency_exponents(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let whole = |exponent: &Value| matches!(exponent.as_u64(), Some(0..=12));
    match value.as_object() {
        Some(object) if !object.is_empty() && object.values().all(whole) => Ok(()),
        _ => place.refuse(
            "must be an object of one or more currencies, each with a whole number from 0 to 12",
        ),
    }
}

fn focus_version(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str().and_then(Version::parse) {
        Some(_) => Ok(()),
        None => place.refuse(format!(
            "must be one of {}",
            Version::ALL.map(|(_, text)| text).join(", ")
        )),
    }
}

/// The FOCUS version a manifest's body declares.
fn declared_version(body: &Object) -> Result<Version, Refusal> {
    Version::parse(&text_of(body, "focus_version"))
        .ok_or_else(|| Refusal::new("focus_version", "is required"))
}

fn correction_style(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some("replacement") => Ok(()),
        Some(style @ ("delta" | "ledger")) => place.refuse(format!("{style} is not accepted yet")),
        _ => place.refuse("must be replacement"),
    }
}

/// The fields that can name a resource identifier's reach, widest first.
const REACH: [&str; 4] = [
    "BillingAccountId",
    "SubAccountId",
    "RegionId",
    "AvailabilityZone",
];

fn resource_id(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let accepted = value.as_object().is_some_and(|object| {
        let mut entries = object.iter();
        match (entries.next(), entries.next()) {
            (Some((name, Value::Bool(true))), None) => name == "unique",
            (Some((name, reach)), None) if name == "within" => is_reach(reach),
            _ => false,
        }
    });
    if accepted {
        return Ok(());
    }
    place.refuse(format!(
        "must be {{\"unique\": true}}, or {{\"within\": […]}} with one or more of {}, in this order",
        REACH.join(", ")
    ))
}

/// One or more of [`REACH`], in its order, none twice.
fn is_reach(value: &Value) -> bool {
    let Some(items) = value.as_array().filter(|items| !items.is_empty()) else {
        return false;
    };
    let positions: Option<Vec<usize>> = items
        .iter()
        .map(|item| REACH.iter().position(|name| item.as_str() == Some(name)))
        .collect();
    positions.is_some_and(|positions| positions.is_sorted_by(|left, right| left < right))
}

/// The columns a provider can leave without a value on a class of lines.
const CAN_BE_UNSUPPLIED: [&str; 5] = [
    "ListCost",
    "ContractedCost",
    "ServiceName",
    "ServiceProviderName",
    "InvoiceIssuerName",
];

fn unsupplied(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    read_unsupplied(value, place).map(|_| ())
}

fn read_unsupplied(value: &Value, place: &Place<'_>) -> Result<Vec<RowClass>, Refusal> {
    let Some(items) = value.as_array() else {
        return place.refuse("must be a list of objects of column and rows");
    };
    let mut classes: Vec<RowClass> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let path = format!("{}[{i}]", place.path);
        let Some(object) = item.as_object() else {
            return Err(Refusal::new(path, "must be an object of column and rows"));
        };
        check_fields(UNSUPPLIED, object, &path, place.body)?;
        let column = text_of(object, "column");
        if classes.iter().any(|class| class.column == column) {
            return Err(Refusal::new(
                format!("{path}.column"),
                format!("{column} is listed twice"),
            ));
        }
        classes.push(RowClass {
            column,
            rows: read_rows(&object["rows"], &place.inner(format!("{path}.rows")))?,
        });
    }
    Ok(classes)
}

fn unsupplied_column(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(name) if CAN_BE_UNSUPPLIED.contains(&name) => Ok(()),
        _ => place.refuse(format!("must be one of {}", CAN_BE_UNSUPPLIED.join(", "))),
    }
}

fn row_class(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    read_rows(value, place).map(|_| ())
}

fn read_rows(value: &Value, place: &Place<'_>) -> Result<Vec<Vec<Condition>>, Refusal> {
    let must = "must be one or more lists of one or more conditions";
    let Some(sets) = value.as_array().filter(|sets| !sets.is_empty()) else {
        return place.refuse(must);
    };
    let mut rows = Vec::with_capacity(sets.len());
    for (i, set) in sets.iter().enumerate() {
        let Some(conditions) = set.as_array().filter(|set| !set.is_empty()) else {
            return place.refuse(must);
        };
        let conditions: Result<Vec<Condition>, Refusal> = conditions
            .iter()
            .enumerate()
            .map(|(j, condition)| {
                read_condition(condition, &place.inner(format!("{}[{i}][{j}]", place.path)))
            })
            .collect();
        rows.push(conditions?);
    }
    Ok(rows)
}

/// What a condition compares a column with.
enum Compares {
    /// With a text or with another column.
    One(fn(Operand) -> Test),
    /// With a list of texts.
    Any,
    /// With nothing.
    Nothing(Test),
}

/// The five tests a condition can name, and what each takes.
const TESTS: [(&str, Compares); 5] = [
    ("=", Compares::One(Test::Equal)),
    ("!=", Compares::One(Test::NotEqual)),
    ("in", Compares::Any),
    ("null", Compares::Nothing(Test::Null)),
    ("not null", Compares::Nothing(Test::NotNull)),
];

fn read_condition(value: &Value, place: &Place<'_>) -> Result<Condition, Refusal> {
    let Some(object) = value.as_object() else {
        return place.refuse("must be an object of column and is");
    };
    let column = read_column(
        object.get("column"),
        &place.inner(format!("{}.column", place.path)),
    )?;
    let named = object.get("is").and_then(Value::as_str);
    let Some((name, compares)) = TESTS.iter().find(|(name, _)| Some(*name) == named) else {
        return Err(Refusal::new(
            format!("{}.is", place.path),
            "must be one of =, !=, in, null, not null",
        ));
    };
    let mut operands = object
        .iter()
        .filter(|(name, _)| !matches!(name.as_str(), "column" | "is"));
    let operand = (operands.next(), operands.next());
    let test = match (compares, operand) {
        (Compares::One(test), (Some((field, value)), None)) => match (field.as_str(), value) {
            ("value", Value::String(text)) => test(Operand::Value(text.clone())),
            ("other_column", value) => test(Operand::Column(read_column(
                Some(value),
                &place.inner(format!("{}.other_column", place.path)),
            )?)),
            ("value", _) => {
                return Err(Refusal::new(
                    format!("{}.value", place.path),
                    "must be a text",
                ));
            }
            _ => return place.refuse(one_operand(name)),
        },
        (Compares::One(_), _) => return place.refuse(one_operand(name)),
        (Compares::Any, (Some((field, value)), None)) if field == "values" => {
            match list_of_texts(value).filter(|values| !values.is_empty()) {
                Some(values) => Test::In(values),
                None => {
                    return Err(Refusal::new(
                        format!("{}.values", place.path),
                        "must be a list of one or more texts",
                    ));
                }
            }
        }
        (Compares::Any, _) => return place.refuse(format!("{name} takes exactly values")),
        (Compares::Nothing(test), (None, _)) => test.clone(),
        (Compares::Nothing(_), _) => return place.refuse(format!("{name} takes no other field")),
    };
    Ok(Condition { column, test })
}

fn one_operand(name: &str) -> String {
    format!("{name} takes exactly one of value and other_column")
}

/// The items of a list of texts.
fn list_of_texts(value: &Value) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_owned))
        .collect()
}

/// A column a condition may read: a text column of Cost and Usage in the
/// version the manifest declares, or one of the provider's own.
fn read_column(value: Option<&Value>, place: &Place<'_>) -> Result<String, Refusal> {
    let Some(name) = value.and_then(Value::as_str) else {
        return place.refuse("must be the name of a column");
    };
    let version = declared_version(place.body)?;
    let is_text = focus::column(version, Dataset::CostAndUsage, name)
        .is_some_and(|column| column.kind == Kind::String);
    if is_text || name.starts_with("x_") {
        return Ok(name.to_owned());
    }
    place.refuse(format!(
        "{name} is not a text column of Cost and Usage {}, nor a name that begins x_",
        text_of(place.body, "focus_version")
    ))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const AGENT_MANIFEST: &str = r#"{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}"#;

    fn registration() -> Value {
        json!({
            "source_id": "gcp-main",
            "account_scope": ["01AB-23CD"],
            "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24},
        })
    }

    fn manifest() -> Value {
        serde_json::from_str(AGENT_MANIFEST).expect("the agent's manifest is JSON")
    }

    /// `body` with `field` as given; `null` leaves it out.
    fn with(mut body: Value, field: &str, value: &Value) -> Vec<u8> {
        let object = body.as_object_mut().expect("a body is an object");
        match value {
            Value::Null => object.remove(field),
            value => object.insert(field.to_owned(), value.clone()),
        };
        serde_json::to_vec(&body).expect("JSON")
    }

    fn text<Body>(read: Result<Body, Refusal>) -> String {
        match read {
            Ok(_) => "accepted".to_owned(),
            Err(refusal) => refusal.to_string(),
        }
    }

    const ACCEPTED: &str = "accepted";

    /// A class of lines for `ListCost`, of one condition.
    fn when(condition: Value) -> Value {
        json!([{"column": "ListCost", "rows": [[condition]]}])
    }

    /// T4.
    #[test]
    fn every_field_has_its_rule() {
        let coverage = |datasets: Value| json!({"datasets": datasets, "within_hours": 24});
        let hours = |hours: Value| json!({"datasets": ["CostAndUsage"], "within_hours": hours});
        let one_or_more = "must be a list of one or more non-empty texts, none twice";
        let list = "must be a list of non-empty texts, none twice";
        let currencies = "currency_exponents: must be an object of one or more currencies, \
                          each with a whole number from 0 to 12";
        let in_hours = "expected_coverage.within_hours: must be a whole number from 1 to 8760";
        let source_id = format!("source_id: {SOURCE_ID_RULE}");
        let registrations: Vec<(&str, Value, String)> = vec![
            ("source_id", json!("a".repeat(150)), ACCEPTED.into()),
            ("source_id", json!("A_1.b-2"), ACCEPTED.into()),
            ("source_id", json!("a".repeat(151)), source_id.clone()),
            ("source_id", json!(""), source_id.clone()),
            ("source_id", json!("a/b"), source_id.clone()),
            ("source_id", json!(7), source_id),
            ("source_id", json!(null), "source_id: is required".into()),
            ("account_scope", json!(["a", "b"]), ACCEPTED.into()),
            (
                "account_scope",
                json!([]),
                format!("account_scope: {one_or_more}"),
            ),
            (
                "account_scope",
                json!(["a", "a"]),
                format!("account_scope: {one_or_more}"),
            ),
            (
                "account_scope",
                json!([""]),
                format!("account_scope: {one_or_more}"),
            ),
            (
                "account_scope",
                json!("a"),
                format!("account_scope: {one_or_more}"),
            ),
            (
                "account_scope",
                json!(null),
                "account_scope: is required".into(),
            ),
            (
                "expected_coverage",
                json!(null),
                "expected_coverage: is required".into(),
            ),
            (
                "expected_coverage",
                json!([]),
                "expected_coverage: must be an object of datasets and within_hours".into(),
            ),
            ("expected_coverage", hours(json!(1)), ACCEPTED.into()),
            ("expected_coverage", hours(json!(8760)), ACCEPTED.into()),
            ("expected_coverage", hours(json!(0)), in_hours.into()),
            ("expected_coverage", hours(json!(8761)), in_hours.into()),
            ("expected_coverage", hours(json!(1.5)), in_hours.into()),
            (
                "expected_coverage",
                json!({"datasets": ["CostAndUsage"]}),
                "expected_coverage.within_hours: is required".into(),
            ),
            (
                "expected_coverage",
                json!({"within_hours": 24}),
                "expected_coverage.datasets: is required".into(),
            ),
            (
                "expected_coverage",
                json!({"datasets": ["CostAndUsage"], "within_hours": 24, "within_days": 1}),
                "expected_coverage.within_days: unknown field".into(),
            ),
            (
                "expected_coverage",
                coverage(json!(["BillingPeriod"])),
                "expected_coverage.datasets: BillingPeriod is not accepted yet".into(),
            ),
            (
                "expected_coverage",
                coverage(json!(["InvoiceDetail"])),
                "expected_coverage.datasets: InvoiceDetail is not accepted yet".into(),
            ),
            (
                "expected_coverage",
                coverage(json!(["ContractCommitment"])),
                "expected_coverage.datasets: ContractCommitment is not accepted yet".into(),
            ),
            (
                "expected_coverage",
                coverage(json!(["CostAndUsage", "SkuPrice"])),
                "expected_coverage.datasets: SkuPrice is not accepted yet".into(),
            ),
            (
                "expected_coverage",
                coverage(json!(["Costs"])),
                "expected_coverage.datasets: must be CostAndUsage".into(),
            ),
            (
                "currency_exponents",
                json!({"CREDITS": 0, "TOKENS": 12}),
                ACCEPTED.into(),
            ),
            ("currency_exponents", json!({}), currencies.into()),
            (
                "currency_exponents",
                json!({"CREDITS": 13}),
                currencies.into(),
            ),
            (
                "currency_exponents",
                json!({"CREDITS": -1}),
                currencies.into(),
            ),
            (
                "retention_class",
                json!("long"),
                "retention_class: not accepted yet; the deployment's two cost retention \
                 settings apply to every source"
                    .into(),
            ),
            (
                "failure_notifications",
                json!([]),
                "failure_notifications: not accepted yet".into(),
            ),
            ("filter", json!({}), "filter: not accepted yet".into()),
            (
                "credentials",
                json!("key"),
                "credentials: PulsusDB holds no cloud credential; give it to the cost agent".into(),
            ),
            ("sourceid", json!("a"), "sourceid: unknown field".into()),
        ];
        for (field, value, answer) in registrations {
            let body = with(registration(), field, &value);
            assert_eq!(text(Registration::parse(&body)), answer, "{field}: {value}");
        }

        let whole = format!("mapping_version: {MAPPING_VERSION_RULE}");
        let versions = "focus_version: must be one of 1.0, 1.1, 1.2, 1.3, 1.4, 1.5";
        let reach = "resource_id: must be {\"unique\": true}, or {\"within\": […]} with one or \
                     more of BillingAccountId, SubAccountId, RegionId, AvailabilityZone, in this \
                     order";
        let mut manifests: Vec<(&str, Value, String)> = vec![
            ("mapping_version", json!(0), ACCEPTED.into()),
            (
                "mapping_version",
                json!(9_007_199_254_740_991_u64),
                ACCEPTED.into(),
            ),
            (
                "mapping_version",
                json!(9_007_199_254_740_992_u64),
                whole.clone(),
            ),
            ("mapping_version", json!(-1), whole.clone()),
            ("mapping_version", json!("1"), whole),
            (
                "mapping_version",
                json!(null),
                "mapping_version: is required".into(),
            ),
            ("focus_version", json!("1.0"), ACCEPTED.into()),
            ("focus_version", json!("1.4"), ACCEPTED.into()),
            ("focus_version", json!("1.6"), versions.into()),
            ("focus_version", json!(1.5), versions.into()),
            (
                "focus_version",
                json!(null),
                "focus_version: is required".into(),
            ),
            (
                "datasets",
                json!([]),
                "datasets: must be CostAndUsage".into(),
            ),
            (
                "datasets",
                json!(["Costs"]),
                "datasets: must be CostAndUsage".into(),
            ),
            ("datasets", json!(null), "datasets: is required".into()),
            ("sequence_elements", json!([]), ACCEPTED.into()),
            (
                "sequence_elements",
                json!(["a", "a"]),
                format!("sequence_elements: {list}"),
            ),
            (
                "sequence_elements",
                json!(null),
                "sequence_elements: is required".into(),
            ),
            ("correction_style", json!("replacement"), ACCEPTED.into()),
            (
                "correction_style",
                json!("delta"),
                "correction_style: delta is not accepted yet".into(),
            ),
            (
                "correction_style",
                json!("ledger"),
                "correction_style: ledger is not accepted yet".into(),
            ),
            (
                "correction_style",
                json!("other"),
                "correction_style: must be replacement".into(),
            ),
            ("connector", json!("gcp"), ACCEPTED.into()),
            (
                "connector",
                json!(""),
                "connector: must be a non-empty text".into(),
            ),
            ("connector_version", json!("1.2.0"), ACCEPTED.into()),
            (
                "connector_version",
                json!(1),
                "connector_version: must be a non-empty text".into(),
            ),
            ("providers", json!(["Google Cloud"]), ACCEPTED.into()),
            ("providers", json!(["a", "a"]), format!("providers: {list}")),
            ("other_providers", json!(false), ACCEPTED.into()),
            (
                "other_providers",
                json!("no"),
                "other_providers: must be true or false".into(),
            ),
            ("scope_keys", json!(["day"]), ACCEPTED.into()),
            ("scope_keys", json!([1]), format!("scope_keys: {list}")),
            ("resource_id", json!({"unique": true}), ACCEPTED.into()),
            (
                "resource_id",
                json!({"within": ["BillingAccountId", "RegionId"]}),
                ACCEPTED.into(),
            ),
            ("resource_id", json!({"unique": false}), reach.into()),
            ("resource_id", json!({}), reach.into()),
            (
                "resource_id",
                json!({"unique": true, "within": ["RegionId"]}),
                reach.into(),
            ),
            ("resource_id", json!({"within": []}), reach.into()),
            (
                "resource_id",
                json!({"within": ["RegionId", "SubAccountId"]}),
                reach.into(),
            ),
            (
                "resource_id",
                json!({"within": ["RegionId", "RegionId"]}),
                reach.into(),
            ),
            ("unsuplied", json!([]), "unsuplied: unknown field".into()),
        ];
        for dataset in [
            "BillingPeriod",
            "InvoiceDetail",
            "ContractCommitment",
            "SkuPrice",
        ] {
            manifests.push((
                "datasets",
                json!([dataset]),
                format!("datasets: {dataset} is not accepted yet"),
            ));
        }
        for name in [
            "dataset_instance",
            "columns",
            "extensions",
            "delivery_mechanism",
            "time",
            "financial_evidence",
            "resources",
            "features",
            "conditions",
            "quantity_tiers",
        ] {
            manifests.push((name, json!({}), format!("{name}: not accepted yet")));
        }

        let at = "unsupplied[0].rows[0][0]";
        let one = |name| format!("{at}: {name} takes exactly one of value and other_column");
        let not_text = |field, name| {
            format!(
                "{at}.{field}: {name} is not a text column of Cost and Usage 1.5, nor a name \
                 that begins x_"
            )
        };
        let sets = "unsupplied[0].rows: must be one or more lists of one or more conditions";
        for (value, answer) in [
            (
                when(json!({"column": "x_AgentRule", "is": "=", "value": "R1c"})),
                ACCEPTED.to_owned(),
            ),
            (
                when(json!({"column": "ServiceName", "is": "!=", "other_column": "x_Service"})),
                ACCEPTED.to_owned(),
            ),
            (
                when(json!({"column": "ServiceName", "is": "in", "values": ["a", "b"]})),
                ACCEPTED.to_owned(),
            ),
            (
                when(json!({"column": "ServiceName", "is": "null"})),
                ACCEPTED.to_owned(),
            ),
            (
                when(json!({"column": "ServiceName", "is": "not null"})),
                ACCEPTED.to_owned(),
            ),
            (
                when(
                    json!({"column": "x_AgentRule", "is": "=", "value": "R1c", "other_column": "ServiceName"}),
                ),
                one("="),
            ),
            (when(json!({"column": "ServiceName", "is": "="})), one("=")),
            (
                when(json!({"column": "ServiceName", "is": "=", "values": ["a"]})),
                one("="),
            ),
            (
                when(json!({"column": "ServiceName", "is": "!="})),
                one("!="),
            ),
            (
                when(json!({"column": "ServiceName", "is": "=", "value": 1})),
                format!("{at}.value: must be a text"),
            ),
            (
                when(json!({"column": "ServiceName", "is": "in", "values": []})),
                format!("{at}.values: must be a list of one or more texts"),
            ),
            (
                when(json!({"column": "ServiceName", "is": "in", "value": "a"})),
                format!("{at}: in takes exactly values"),
            ),
            (
                when(json!({"column": "ServiceName", "is": "null", "value": "a"})),
                format!("{at}: null takes no other field"),
            ),
            (
                when(json!({"column": "ServiceName", "is": "not null", "values": ["a"]})),
                format!("{at}: not null takes no other field"),
            ),
            (
                when(json!({"column": "ServiceName", "is": "like", "value": "a"})),
                format!("{at}.is: must be one of =, !=, in, null, not null"),
            ),
            (
                when(json!({"column": "BilledCost", "is": "null"})),
                not_text("column", "BilledCost"),
            ),
            (
                when(json!({"column": "ServiceName", "is": "=", "other_column": "BilledCost"})),
                not_text("other_column", "BilledCost"),
            ),
            (
                when(json!({"column": "ProviderName", "is": "null"})),
                not_text("column", "ProviderName"),
            ),
            (
                when(json!({"is": "null"})),
                format!("{at}.column: must be the name of a column"),
            ),
            (
                when(json!("ServiceName")),
                format!("{at}: must be an object of column and is"),
            ),
            (json!([{"column": "ListCost", "rows": []}]), sets.to_owned()),
            (
                json!([{"column": "ListCost", "rows": [[]]}]),
                sets.to_owned(),
            ),
            (
                json!([{"column": "ListCost"}]),
                "unsupplied[0].rows: is required".to_owned(),
            ),
            (
                json!([{"column": "ListCost", "rows": [[{"column": "ServiceName", "is": "null"}]], "why": "a"}]),
                "unsupplied[0].why: unknown field".to_owned(),
            ),
            (
                json!([{"column": "BilledCost", "rows": [[{"column": "ServiceName", "is": "null"}]]}]),
                "unsupplied[0].column: must be one of ListCost, ContractedCost, ServiceName, \
                 ServiceProviderName, InvoiceIssuerName"
                    .to_owned(),
            ),
            (
                json!([
                    {"column": "ListCost", "rows": [[{"column": "ServiceName", "is": "null"}]]},
                    {"column": "ListCost", "rows": [[{"column": "ServiceName", "is": "not null"}]]},
                ]),
                "unsupplied[1].column: ListCost is listed twice".to_owned(),
            ),
            (
                json!({}),
                "unsupplied: must be a list of objects of column and rows".to_owned(),
            ),
        ] {
            manifests.push(("unsupplied", value, answer));
        }
        for (field, value, answer) in manifests {
            let body = with(manifest(), field, &value);
            assert_eq!(text(Manifest::parse(&body)), answer, "{field}: {value}");
        }

        for (body, answer) in [
            ("[]", "body: must be a JSON object"),
            (r#"{"filter":1,"filter":1}"#, "filter: given twice"),
        ] {
            assert_eq!(text(Registration::parse(body.as_bytes())), answer);
            assert_eq!(text(Manifest::parse(body.as_bytes())), answer);
        }
        assert!(text(Registration::parse(b"{")).starts_with("body: must be JSON: "));
    }

    /// What a reader of a parsed body is given.
    #[test]
    fn a_body_reads_as_data_in_the_interfaces_order() {
        let sent = with(
            registration(),
            "currency_exponents",
            &json!({"CREDITS": 2.0}),
        );
        let registration = Registration::parse(&sent).expect("accepted");
        assert_eq!(
            serde_json::to_string(&registration.fields).expect("JSON"),
            r#"{"source_id":"gcp-main","account_scope":["01AB-23CD"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24},"currency_exponents":{"CREDITS":2}}"#
        );

        let agent = Manifest::parse(AGENT_MANIFEST.as_bytes()).expect("accepted");
        assert_eq!(
            (
                agent.sha256.as_str(),
                agent.mapping_version,
                agent.focus_version
            ),
            (
                "32d01b6fd1587e778915240cd301cb1ebe23463f66ecf94d0deb12cee6018782",
                1,
                Version::V1_5
            )
        );
        let body = with(
            manifest(),
            "unsupplied",
            &json!([{"column": "ListCost", "rows": [[
                {"column": "x_AgentRule", "is": "=", "value": "R1c"},
                {"column": "ServiceName", "is": "not null"},
            ]]}]),
        );
        assert_eq!(
            Manifest::parse(&body).expect("accepted").unsupplied,
            [RowClass {
                column: "ListCost".to_owned(),
                rows: vec![vec![
                    Condition {
                        column: "x_AgentRule".to_owned(),
                        test: Test::Equal(Operand::Value("R1c".to_owned())),
                    },
                    Condition {
                        column: "ServiceName".to_owned(),
                        test: Test::NotNull,
                    },
                ]],
            }]
        );
    }
}
