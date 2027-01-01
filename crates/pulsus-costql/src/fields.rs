//! A body's fields: one list for each object of a body ([`Field`]), which
//! says of each name what is accepted or why it is refused. A name outside
//! the list is refused too, so nothing that is sent is stored without effect.

use pulsus_catalogue::canonical::{NotCanonical, canonical_json, sha256_hex};
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

/// The largest whole number every JSON reader holds exactly.
pub const MAX_WHOLE_NUMBER: u64 = 9_007_199_254_740_991;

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

pub const WHOLE_NUMBER_RULE: &str = "must be a whole number from 0 to 9007199254740991";

pub(crate) type Object = Map<String, Value>;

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
pub(crate) struct Place<'a> {
    pub(crate) path: String,
    pub(crate) body: &'a Object,
}

impl<'a> Place<'a> {
    /// A field of this object, or an element of this list.
    pub(crate) fn inner(&self, path: String) -> Place<'a> {
        Place {
            path,
            body: self.body,
        }
    }

    pub(crate) fn refuse<T>(&self, must: impl Into<String>) -> Result<T, Refusal> {
        Err(Refusal::new(&self.path, must))
    }
}

pub(crate) type Check = fn(&Value, &Place<'_>) -> Result<(), Refusal>;

/// What is done with a field that is sent.
pub(crate) enum Rule {
    Required(Check),
    Optional(Check),
    Refused(&'static str),
}

pub(crate) struct Field {
    name: &'static str,
    rule: Rule,
}

pub(crate) const fn required(name: &'static str, check: Check) -> Field {
    Field {
        name,
        rule: Rule::Required(check),
    }
}

pub(crate) const fn optional(name: &'static str, check: Check) -> Field {
    Field {
        name,
        rule: Rule::Optional(check),
    }
}

pub(crate) const fn refused(name: &'static str, why: &'static str) -> Field {
    Field {
        name,
        rule: Rule::Refused(why),
    }
}

pub(crate) const NOT_YET: &str = "not accepted yet";

/// Holds `object` against its list of fields; `at` is the object's own path,
/// empty for a whole body.
pub(crate) fn check_fields(
    fields: &[Field],
    object: &Object,
    at: &str,
    body: &Object,
) -> Result<(), Refusal> {
    let path = |name: &str| match at {
        "" => name.to_owned(),
        _ => format!("{at}.{name}"),
    };
    for field in fields {
        let sent = object.get(field.name);
        match (&field.rule, sent) {
            (Rule::Required(_), None | Some(Value::Null)) => {
                return Err(Refusal::new(path(field.name), "is required"));
            }
            (Rule::Required(check) | Rule::Optional(check), Some(value)) => check(
                value,
                &Place {
                    path: path(field.name),
                    body,
                },
            )?,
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
pub(crate) fn in_order(fields: &[Field], object: &Object) -> SentFields {
    let sent = fields
        .iter()
        .filter_map(|field| Some((field.name, object.get(field.name)?.clone())))
        .collect();
    SentFields(sent)
}

/// A body that passed its list of fields, and its content's SHA-256.
pub(crate) fn checked_body(fields: &[Field], body: &[u8]) -> Result<(Object, String), Refusal> {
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

pub(crate) fn text_of(object: &Object, name: &str) -> String {
    object
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// The items of a list of texts.
pub(crate) fn list_of_texts(value: &Value) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_owned))
        .collect()
}

/// The texts of a list that has passed its check; none when it was not sent.
pub(crate) fn texts_of(object: &Object, name: &str) -> Vec<String> {
    object.get(name).and_then(list_of_texts).unwrap_or_default()
}

pub(crate) fn true_or_false(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value {
        Value::Bool(_) => Ok(()),
        _ => place.refuse("must be true or false"),
    }
}

/// A whole number that every JSON reader holds exactly.
pub(crate) fn whole_number(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_u64() {
        Some(version) if version <= MAX_WHOLE_NUMBER => Ok(()),
        _ => place.refuse(WHOLE_NUMBER_RULE),
    }
}
