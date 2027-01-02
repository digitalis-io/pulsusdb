//! What a source's registration and its manifests may say.
//!
//! Each object of a body has one list of its fields (`fields.rs`).

use pulsus_delivery::fields::{
    Field, NOT_YET, Object, Place, Refusal, SentFields, check_fields, checked_body, in_order,
    list_of_texts, optional, refused, required, text_of, texts_of, true_or_false, whole_number,
};
use pulsus_delivery::sources::source_id;
use serde_json::Value;

use crate::bill::correction_style;
use crate::coverage::{BILL_KEYS, DAY_KEY};
use crate::focus::{self, Dataset, Kind, Version};

const REGISTRATION: &[Field] = &[
    required("source_id", source_id),
    required("account_scope", some_texts),
    required("expected_coverage", expected_coverage),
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
    required("mapping_version", whole_number),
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
    optional("time", time),
    refused("financial_evidence", NOT_YET),
    refused("resources", NOT_YET),
    refused("features", NOT_YET),
    optional("conditions", conditions),
    refused("quantity_tiers", NOT_YET),
];

const UNSUPPLIED: &[Field] = &[
    required("column", unsupplied_column),
    required("rows", row_class),
];

/// A source's registration.
#[derive(Debug, Clone, PartialEq)]
pub struct Registration {
    pub source_id: String,
    /// The billing accounts whose lines it may send.
    pub account_scope: Vec<String>,
    /// How long after an hour its charges are expected.
    pub within_hours: u32,
    /// The SHA-256 of the body's canonical form.
    pub sha256: String,
    pub fields: SentFields,
}

impl Registration {
    pub fn parse(body: &[u8]) -> Result<Registration, Refusal> {
        let (object, sha256) = checked_body(REGISTRATION, body)?;
        Ok(Registration {
            source_id: text_of(&object, "source_id"),
            account_scope: texts_of(&object, "account_scope"),
            within_hours: small_number(&object["expected_coverage"]["within_hours"]),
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
    /// How its resource identifiers are told apart, when it says so.
    pub resource_id: Option<ResourceId>,
    /// The operating model conditions of FOCUS that it declares.
    pub conditions: Vec<String>,
    /// What the texts of a delivery's scope are, when it says so.
    pub scope_keys: Option<Vec<String>>,
    /// How many numbers a delivery's sequence has.
    pub sequence_elements: usize,
    pub granularity: Granularity,
    /// How long after an hour the export has all of it, when it says so.
    export_delay_hours: Option<u32>,
    /// The providers it names.
    named_providers: Option<Vec<String>>,
    /// Whether its files can have others.
    other_providers: bool,
    /// The SHA-256 of the body's canonical form.
    pub sha256: String,
    pub fields: SentFields,
}

/// By what a source's export is complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Granularity {
    Hour,
    Day,
}

impl Granularity {
    const ALL: [(Granularity, &str, u32); 2] = [
        (Granularity::Hour, "hour", 3_600),
        (Granularity::Day, "day", 86_400),
    ];

    fn parse(text: &str) -> Option<Granularity> {
        let found = Self::ALL.iter().find(|(_, name, _)| *name == text)?;
        Some(found.0)
    }

    pub fn name(self) -> &'static str {
        Self::ALL[self as usize].1
    }

    pub fn seconds(self) -> u32 {
        Self::ALL[self as usize].2
    }
}

impl Manifest {
    pub fn parse(body: &[u8]) -> Result<Manifest, Refusal> {
        let (object, sha256) = checked_body(MANIFEST, body)?;
        let focus_version = declared_version(&object)?;
        let time = object.get("time");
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
            resource_id: object.get("resource_id").and_then(read_resource_id),
            conditions: texts_of(&object, "conditions"),
            scope_keys: object.get("scope_keys").and_then(list_of_texts),
            sequence_elements: object["sequence_elements"].as_array().map_or(0, Vec::len),
            granularity: time
                .and_then(|time| Granularity::parse(time["granularity"].as_str()?))
                .unwrap_or(Granularity::Day),
            export_delay_hours: time.map(|time| small_number(&time["export_delay_hours"])),
            named_providers: object.get("providers").and_then(list_of_texts),
            other_providers: object.get("other_providers") == Some(&Value::Bool(true)),
            sha256,
            fields: in_order(MANIFEST, &object),
        })
    }

    pub fn export_delay_hours(&self, registration: &Registration) -> u32 {
        self.export_delay_hours.unwrap_or(registration.within_hours)
    }

    /// Whether each delivery is for one day of one bill.
    pub fn by_day(&self) -> bool {
        let has = |key: &str| self.scope_keys.iter().flatten().any(|name| name == key);
        has(DAY_KEY) && BILL_KEYS.into_iter().any(has)
    }

    /// The providers that it names; `None` if a line can have any other.
    fn only_providers(&self) -> Option<&[String]> {
        None
    }

    /// The providers its lines can have, the empty text for lines without
    /// one; `None` for any.
    pub fn providers(&self) -> Option<Vec<String>> {
        if self.other_providers {
            return None;
        }
        let mut providers = self.named_providers.clone()?;
        if self.can_lack_provider() {
            providers.push(String::new());
        }
        Some(providers)
    }

    fn can_lack_provider(&self) -> bool {
        let mut classes = self.unsupplied.iter();
        classes.any(|class| class.column == PROVIDER)
    }

    /// Whether what the deliveries under `newest` are for stays so under this
    /// one, which comes after it.
    pub fn keeps_meaning_of(&self, newest: &Manifest) -> Result<(), Refusal> {
        let as_in = format!("as in manifest {}", newest.mapping_version);
        let refuse = |field: &str, must: String| Err(Refusal::new(field, must));
        if self.scope_keys != newest.scope_keys {
            let must = format!("must stay {as_in}; register a new source");
            return refuse("scope_keys", must);
        }
        if self.granularity != newest.granularity {
            let stays = newest.granularity.name();
            let must = format!("must stay {stays}, {as_in}; register a new source");
            return refuse("time.granularity", must);
        }
        let named = |manifest: &Manifest| {
            let names = manifest.named_providers.clone();
            names.filter(|_| !manifest.other_providers)
        };
        match (named(newest), named(self)) {
            (None, Some(_)) => {
                return refuse("providers", format!("must stay open to any, {as_in}"));
            }
            (Some(kept), Some(names)) => {
                if let Some(lost) = kept.iter().find(|name| !names.contains(name)) {
                    return refuse("providers", format!("must keep {lost}, {as_in}"));
                }
            }
            (_, None) => {}
        }
        if newest.can_lack_provider() && !self.can_lack_provider() {
            return refuse("unsupplied", format!("must keep {PROVIDER}, {as_in}"));
        }
        Ok(())
    }
}

/// The column of a line's provider.
const PROVIDER: &str = "ServiceProviderName";

/// A whole number that was checked.
fn small_number(value: &Value) -> u32 {
    let number = value.as_u64().unwrap_or_default();
    u32::try_from(number).unwrap_or(u32::MAX)
}

/// The lines on which the provider leaves `column` without a value: those
/// for which every condition of one of `rows` holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowClass {
    pub column: String,
    pub rows: Vec<Vec<Condition>>,
}

impl RowClass {
    /// Whether the provider writes an unknown value of its column so.
    pub fn is_written_as(&self, unknown: Unknown) -> bool {
        CAN_BE_UNSUPPLIED.contains(&(self.column.as_str(), unknown))
    }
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

const TIME: &[Field] = &[
    required("granularity", granularity),
    required("export_delay_hours", export_delay_hours),
];

/// Up to when a delivery's export is complete.
fn time(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_object() {
        Some(object)
            if object.len() == 2
                && object.contains_key("granularity")
                && object.contains_key("export_delay_hours") =>
        {
            check_fields(TIME, object, &place.path, place.body)
        }
        _ => place.refuse("must be an object of granularity and export_delay_hours"),
    }
}

fn granularity(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str().and_then(Granularity::parse) {
        Some(_) => Ok(()),
        None => place.refuse("must be hour or day"),
    }
}

fn export_delay_hours(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_u64() {
        Some(0..=8760) => Ok(()),
        _ => place.refuse("must be a whole number from 0 to 8760"),
    }
}

/// How long after an hour its charges are expected.
fn within_hours(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_u64() {
        Some(1..=8760) => Ok(()),
        _ => place.refuse("must be a whole number from 1 to 8760"),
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

/// The conditions a source declares, in the version whose files it sends.
fn conditions(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let version = declared_version(place.body)?;
    let has_conditions = |version| focus::conditions(version).next().is_some();
    if !has_conditions(version) {
        let with = Version::ALL
            .iter()
            .filter(|(version, _)| has_conditions(*version));
        let with: Vec<&str> = with.map(|(_, name)| *name).collect();
        return place.refuse(format!("only with focus_version {}", with.join(", ")));
    }
    let Some(declared) = list_of_texts(value) else {
        return place.refuse("must be a list of condition IDs");
    };
    for (i, id) in declared.iter().enumerate() {
        if focus::conditions(version).all(|known| known != id) {
            return place.refuse(format!(
                "{id} is not a condition of FOCUS {}",
                version.name()
            ));
        }
        if declared[..i].contains(id) {
            return place.refuse(format!("{id} is named twice"));
        }
    }
    Ok(())
}

/// The fields that can name a resource identifier's reach, widest first.
const REACH: [&str; 4] = [
    "BillingAccountId",
    "SubAccountId",
    "RegionId",
    "AvailabilityZone",
];

/// How far a resource identifier is unique.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResourceId {
    /// Everywhere.
    Unique,
    /// Within one provider and one value of each of these columns.
    Within(Vec<String>),
}

fn resource_id(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match read_resource_id(value) {
        Some(_) => Ok(()),
        None => place.refuse(format!(
            "must be {{\"unique\": true}}, or {{\"within\": […]}} with one or more of {}, in this order",
            REACH.join(", ")
        )),
    }
}

fn read_resource_id(value: &Value) -> Option<ResourceId> {
    let mut entries = value.as_object()?.iter();
    match (entries.next(), entries.next()) {
        (Some((name, Value::Bool(true))), None) if name == "unique" => Some(ResourceId::Unique),
        (Some((name, reach)), None) if name == "within" => {
            read_reach(reach).map(ResourceId::Within)
        }
        _ => None,
    }
}

/// One or more of [`REACH`], in its order, none twice.
fn read_reach(value: &Value) -> Option<Vec<String>> {
    let names = list_of_texts(value).filter(|names| !names.is_empty())?;
    let positions: Option<Vec<usize>> = names
        .iter()
        .map(|name| REACH.iter().position(|reach| reach == name))
        .collect();
    positions?
        .is_sorted_by(|left, right| left < right)
        .then_some(names)
}

/// How a provider writes that it does not know a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unknown {
    /// As a 0, which is stored as no value.
    Zero,
    /// As a null.
    Null,
}

/// The columns a provider can leave without a value on a class of lines.
const CAN_BE_UNSUPPLIED: [(&str, Unknown); 5] = [
    ("ListCost", Unknown::Zero),
    ("ContractedCost", Unknown::Zero),
    ("ServiceName", Unknown::Null),
    ("ServiceProviderName", Unknown::Null),
    ("InvoiceIssuerName", Unknown::Null),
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
    let names = CAN_BE_UNSUPPLIED.map(|(name, _)| name);
    match value.as_str() {
        Some(name) if names.contains(&name) => Ok(()),
        _ => place.refuse(format!("must be one of {}", names.join(", "))),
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

    use pulsus_delivery::fields::WHOLE_NUMBER_RULE;
    use pulsus_delivery::sources::SOURCE_ID_RULE;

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
                json!({"CREDITS": 2}),
                "currency_exponents: unknown field".into(),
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

        let whole = format!("mapping_version: {WHOLE_NUMBER_RULE}");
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
            "financial_evidence",
            "resources",
            "features",
            "quantity_tiers",
        ] {
            manifests.push((name, json!({}), format!("{name}: not accepted yet")));
        }

        let times = "time: must be an object of granularity and export_delay_hours";
        let delay = "time.export_delay_hours: must be a whole number from 0 to 8760";
        let hourly = |delay: Value| json!({"granularity": "hour", "export_delay_hours": delay});
        for (value, answer) in [
            (hourly(json!(0)), ACCEPTED),
            (hourly(json!(8760)), ACCEPTED),
            (
                json!({"granularity": "day", "export_delay_hours": 24}),
                ACCEPTED,
            ),
            (json!({}), times),
            (json!("hour"), times),
            (json!({"granularity": "hour"}), times),
            (
                json!({"granularity": "hour", "export_delay_hours": 1, "zone": "UTC"}),
                times,
            ),
            (
                json!({"granularity": "month", "export_delay_hours": 1}),
                "time.granularity: must be hour or day",
            ),
            (hourly(json!(-1)), delay),
            (hourly(json!(8761)), delay),
            (hourly(json!(1.5)), delay),
        ] {
            manifests.push(("time", value, answer.to_owned()));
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

    /// T7 of the third part.
    #[test]
    fn a_manifest_has_these_fields() {
        let must = "conditions: must be a list of condition IDs";
        for (version, value, answer) in [
            ("1.5", json!(["IncludesTags", "IncludesRegions"]), ACCEPTED),
            ("1.5", json!([]), ACCEPTED),
            (
                "1.5",
                json!(["IncludesTags", "IncludesMagic"]),
                "conditions: IncludesMagic is not a condition of FOCUS 1.5",
            ),
            (
                "1.5",
                json!(["IncludesTags", "IncludesRegions", "IncludesTags"]),
                "conditions: IncludesTags is named twice",
            ),
            ("1.5", json!({}), must),
            ("1.5", json!("IncludesTags"), must),
            ("1.5", json!([1]), must),
            (
                "1.4",
                json!(["IncludesTags"]),
                "conditions: only with focus_version 1.5",
            ),
        ] {
            let mut body = manifest();
            body["focus_version"] = json!(version);
            let body = with(body, "conditions", &value);
            assert_eq!(text(Manifest::parse(&body)), answer, "{version} {value}");
        }
        let declared = with(manifest(), "conditions", &json!(["IncludesTags"]));
        let declared = Manifest::parse(&declared).expect("accepted");
        assert_eq!(declared.conditions, ["IncludesTags"]);
        let fields = serde_json::to_string(&declared.fields).expect("JSON");
        assert!(fields.ends_with(r#","conditions":["IncludesTags"]}"#));
        let registration = with(registration(), "account_scope", &json!(["A", "B"]));
        let registration = Registration::parse(&registration).expect("accepted");
        assert_eq!(registration.account_scope, ["A", "B"]);
    }

    /// What a reader of a parsed body is given.
    #[test]
    fn a_body_reads_as_data_in_the_interfaces_order() {
        let sent = with(
            registration(),
            "expected_coverage",
            &json!({"datasets": ["CostAndUsage"], "within_hours": 24.0}),
        );
        let registration = Registration::parse(&sent).expect("accepted");
        assert_eq!(
            serde_json::to_string(&registration.fields).expect("JSON"),
            r#"{"source_id":"gcp-main","account_scope":["01AB-23CD"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}"#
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

    /// A manifest with these fields beside or in place of the agent's.
    fn manifest_with(fields: Value) -> Manifest {
        let mut body = manifest();
        for (name, value) in fields.as_object().expect("an object") {
            body[name] = value.clone();
        }
        Manifest::parse(body.to_string().as_bytes()).expect("accepted")
    }

    fn without_provider() -> Value {
        json!([{"column": "ServiceProviderName", "rows": [[{"column": "ServiceName", "is": "null"}]]}])
    }

    /// T1: what the fields mean for a source's days and providers.
    #[test]
    fn what_a_manifest_says_of_its_source() {
        let registration = json!({
            "source_id": "gcp-main",
            "account_scope": ["A"],
            "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 48},
        });
        let registration = Registration::parse(registration.to_string().as_bytes());
        let registration = registration.expect("accepted");
        let of_time = |fields: Value| {
            let manifest = manifest_with(fields);
            let delay = manifest.export_delay_hours(&registration);
            (manifest.granularity, delay)
        };
        assert_eq!(of_time(json!({})), (Granularity::Day, 48));
        let hourly = json!({"time": {"granularity": "hour", "export_delay_hours": 0}});
        assert_eq!(of_time(hourly), (Granularity::Hour, 0));

        let texts = |list: &[&str]| list.iter().map(|text| (*text).to_owned()).collect();
        for (fields, providers) in [
            (json!({}), None),
            (json!({"providers": ["P"], "other_providers": true}), None),
            (json!({"unsupplied": without_provider()}), None),
            (json!({"providers": ["P", "Q"]}), Some(texts(&["P", "Q"]))),
            (
                json!({"providers": ["P"], "other_providers": false}),
                Some(texts(&["P"])),
            ),
            (
                json!({"providers": ["P"], "unsupplied": without_provider()}),
                Some(texts(&["P", ""])),
            ),
            (
                json!({
                    "providers": ["P"],
                    "unsupplied": when(json!({"column": "ServiceName", "is": "null"})),
                }),
                Some(texts(&["P"])),
            ),
        ] {
            let manifest = manifest_with(fields.clone());
            assert_eq!(manifest.providers(), providers, "{fields}");
            let only = manifest.only_providers();
            assert_eq!(only.is_some(), providers.is_some(), "{fields}");
            let named = providers.iter().flatten().filter(|name| !name.is_empty());
            assert!(named.eq(only.into_iter().flatten()), "{fields}");
        }

        for (keys, by_day) in [
            (&["ChargePeriodStart", "invoice_month"][..], true),
            (
                &[
                    "BillingAccountId",
                    "BillingPeriodStart",
                    "ChargePeriodStart",
                ],
                true,
            ),
            (&["ChargePeriodStart"], false),
            (&["BillingAccountId", "invoice_month"], false),
            (&["BillingPeriodStart"], false),
        ] {
            let manifest = manifest_with(json!({"scope_keys": keys}));
            assert_eq!(manifest.by_day(), by_day, "{keys:?}");
        }
        assert!(!manifest_with(json!({})).by_day());
    }

    /// T19.
    #[test]
    fn a_manifest_keeps_its_meaning() {
        let keys = "scope_keys: must stay as in manifest 1; register a new source";
        let day = "time.granularity: must stay day, as in manifest 1; register a new source";
        let any = "providers: must stay open to any, as in manifest 1";
        let time = |granularity: &str, hours: u32| json!({"time": {"granularity": granularity, "export_delay_hours": hours}});
        let cases: Vec<(Value, Value, &str)> = vec![
            (json!({}), json!({}), ACCEPTED),
            (
                json!({"scope_keys": ["a", "b"]}),
                json!({"scope_keys": ["a", "b"], "connector": "gcp"}),
                ACCEPTED,
            ),
            (
                json!({"scope_keys": ["a", "b"]}),
                json!({"scope_keys": ["b", "a"]}),
                keys,
            ),
            (json!({"scope_keys": ["a"]}), json!({}), keys),
            (json!({}), json!({"scope_keys": ["a"]}), keys),
            (json!({}), time("day", 1), ACCEPTED),
            (time("day", 1), time("day", 48), ACCEPTED),
            (json!({}), time("hour", 1), day),
            (
                time("hour", 1),
                json!({}),
                "time.granularity: must stay hour, as in manifest 1; register a new source",
            ),
            (
                json!({"providers": ["AWS", "P"]}),
                json!({"providers": ["Q", "P", "AWS"]}),
                ACCEPTED,
            ),
            (
                json!({"providers": ["P", "AWS"]}),
                json!({"providers": ["P"]}),
                "providers: must keep AWS, as in manifest 1",
            ),
            (json!({"providers": ["P"]}), json!({}), ACCEPTED),
            (
                json!({"providers": ["P"]}),
                json!({"providers": [], "other_providers": true}),
                ACCEPTED,
            ),
            (json!({}), json!({"providers": ["P"]}), any),
            (
                json!({"providers": ["P"], "other_providers": true}),
                json!({"providers": ["P"]}),
                any,
            ),
            (
                json!({}),
                json!({"unsupplied": without_provider()}),
                ACCEPTED,
            ),
            (
                json!({"unsupplied": without_provider()}),
                json!({"unsupplied": [{"column": "ServiceProviderName",
                    "rows": [[{"column": "x_a", "is": "null"}]]}]}),
                ACCEPTED,
            ),
            (
                json!({"unsupplied": without_provider()}),
                json!({}),
                "unsupplied: must keep ServiceProviderName, as in manifest 1",
            ),
            (
                json!({"unsupplied": when(json!({"column": "ServiceName", "is": "null"}))}),
                json!({}),
                ACCEPTED,
            ),
            // The first that applies is the answer.
            (
                json!({"providers": ["P"], "unsupplied": without_provider()}),
                json!({"scope_keys": ["a"], "providers": []}),
                keys,
            ),
        ];
        for (newest, mut next, answer) in cases {
            next["mapping_version"] = json!(3);
            let kept = manifest_with(next.clone()).keeps_meaning_of(&manifest_with(newest.clone()));
            assert_eq!(text(kept), answer, "{newest}, then {next}");
        }
    }
}
