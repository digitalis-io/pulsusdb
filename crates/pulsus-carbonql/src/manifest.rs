//! What a source's registration and its manifests may say.

use pulsus_delivery::fields::{
    Field, NOT_YET, Object, Place, Refusal, SentFields, check_fields, checked_body, in_order,
    list_of_texts, refused, required, text_of, texts_of, whole_number,
};
use pulsus_delivery::sources::source_id;
use serde_json::Value;

use crate::amounts::{BOTH, NOT_APPLICABLE, NOT_STATED, Publishes, ScopesIn};
use crate::row_key::{KEY_FIELDS, SCOPE};

const REGISTRATION: &[Field] = &[
    required("source_id", source_id),
    refused(
        "credentials",
        "PulsusDB holds no cloud credential; give it to the carbon agent",
    ),
];

const MANIFEST: &[Field] = &[
    required("mapping_version", whole_number),
    required("provider", provider),
    required("unit", unit),
    required("row_key", row_key),
    required("publishes", publishes),
    required("published_by_day", published_by_day),
    refused("service_match", NOT_YET),
    refused("left_out", NOT_YET),
    refused("limits", NOT_YET),
    refused("method_statements", NOT_YET),
];

const PUBLISHES: &[Field] = &[required("bases", bases), required("scopes_in", scopes_in)];

/// A source, as its sender registers it.
#[derive(Debug, Clone, PartialEq)]
pub struct Registration {
    pub source_id: String,
    /// Of the body's canonical form.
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

/// How a source's rows are to be read.
#[derive(Debug, Clone, PartialEq)]
pub struct Manifest {
    pub mapping_version: u64,
    pub provider: String,
    /// What the cloud publishes as a whole.
    pub unit: String,
    /// The fields that tell two rows apart, in the order the rows are sorted
    /// by.
    pub row_key: Vec<String>,
    pub publishes: Publishes,
    /// The day of a month by whose end the provider has published the month
    /// before.
    pub published_by_day: u32,
    /// Of the body's canonical form.
    pub sha256: String,
    pub fields: SentFields,
}

impl Manifest {
    pub fn parse(body: &[u8]) -> Result<Manifest, Refusal> {
        let (object, sha256) = checked_body(MANIFEST, body)?;
        let publishes = object["publishes"].as_object();
        Ok(Manifest {
            mapping_version: object["mapping_version"].as_u64().unwrap_or_default(),
            provider: text_of(&object, "provider"),
            unit: text_of(&object, "unit"),
            row_key: texts_of(&object, "row_key"),
            publishes: Publishes {
                bases: publishes.map_or_else(Vec::new, |publishes| texts_of(publishes, "bases")),
                scopes_in: publishes.and_then(scopes_in_of).unwrap_or(ScopesIn::OneRow),
            },
            published_by_day: day_in(&object["published_by_day"]).unwrap_or_default(),
            sha256,
            fields: in_order(MANIFEST, &object),
        })
    }

    /// Whether this may follow `newest`, the source's newest: what its
    /// figures are of has to stay.
    pub(crate) fn keeps_meaning_of(&self, newest: &Manifest) -> Result<(), Refusal> {
        for (field, sent, held) in [
            ("provider", &self.provider, &newest.provider),
            ("unit", &self.unit, &newest.unit),
        ] {
            if sent != held {
                let version = newest.mapping_version;
                let must =
                    format!("must stay {held}, as in manifest {version}; register a new source");
                return Err(Refusal::new(field, must));
            }
        }
        Ok(())
    }
}

// --- The checks ---

fn scopes_in_of(publishes: &Object) -> Option<ScopesIn> {
    scopes_in_named(publishes.get("scopes_in")?)
}

fn scopes_in_named(value: &Value) -> Option<ScopesIn> {
    match value.as_str()? {
        "one_row" => Some(ScopesIn::OneRow),
        "rows" => Some(ScopesIn::Rows),
        _ => None,
    }
}

/// Lowercase letters, digits and `_`, beginning with a letter.
fn is_name(text: &str) -> bool {
    let mut bytes = text.bytes();
    bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
        && bytes.all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

const LONGEST_PROVIDER: usize = 50;

fn provider(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if is_name(text) && text.len() <= LONGEST_PROVIDER => Ok(()),
        _ => place.refuse(
            "must be at most 50 lowercase letters, digits and '_', beginning with a letter",
        ),
    }
}

fn unit(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if !text.is_empty() => Ok(()),
        _ => place.refuse("must be a non-empty text"),
    }
}

/// The texts of a list that has one or more, none of them twice.
fn different_texts(value: &Value) -> Option<Vec<String>> {
    let texts = list_of_texts(value)?;
    let mut sorted: Vec<&String> = texts.iter().collect();
    sorted.sort();
    sorted.dedup();
    (!texts.is_empty() && sorted.len() == texts.len()).then_some(texts)
}

fn row_key(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let is_known = |name: &String| KEY_FIELDS.contains(&name.as_str());
    let Some(names) = different_texts(value).filter(|names| names.iter().all(is_known)) else {
        return place.refuse(format!(
            "must be a list of one or more of {}, none twice",
            KEY_FIELDS.join(", ")
        ));
    };
    let publishes = place.body.get("publishes").and_then(Value::as_object);
    let has_rows = publishes.and_then(scopes_in_of) == Some(ScopesIn::Rows);
    match names.iter().any(|name| name == SCOPE) && !has_rows {
        true => place.refuse("scope is accepted only when publishes.scopes_in is rows"),
        false => Ok(()),
    }
}

fn publishes(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_object() {
        Some(object) => check_fields(PUBLISHES, object, &place.path, place.body),
        None => place.refuse("must be an object"),
    }
}

fn bases(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let is_basis = |name: &String| {
        is_name(name) && ![BOTH, NOT_APPLICABLE, NOT_STATED].contains(&name.as_str())
    };
    match different_texts(value) {
        Some(names) if names.iter().all(is_basis) => Ok(()),
        _ => place.refuse(
            "must be a list of one or more names of lowercase letters, digits and '_', none \
             twice, and none of both, not_applicable, not_stated",
        ),
    }
}

fn scopes_in(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match scopes_in_named(value) {
        Some(_) => Ok(()),
        None => place.refuse("must be one_row or rows"),
    }
}

/// A day that every month has.
fn day_in(value: &Value) -> Option<u32> {
    let day = u32::try_from(value.as_u64()?).ok()?;
    (1..=28).contains(&day).then_some(day)
}

fn published_by_day(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match day_in(value) {
        Some(_) => Ok(()),
        None => place.refuse("must be a whole number from 1 to 28"),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::testing::{MANIFEST_1, with};

    fn refusal(others: Value) -> String {
        let sent = with(MANIFEST_1, others);
        match Manifest::parse(sent.to_string().as_bytes()) {
            Ok(manifest) => format!("accepted: {manifest:?}"),
            Err(refusal) => refusal.to_string(),
        }
    }

    /// T1.
    #[test]
    fn every_manifest_field() {
        let registered = |body: Value| {
            let parsed = Registration::parse(body.to_string().as_bytes());
            parsed.map(|registration| registration.source_id)
        };
        assert_eq!(
            registered(json!({"source_id": "gcp-main"})),
            Ok("gcp-main".to_owned())
        );
        for (sent, text) in [
            (json!({}), "source_id: is required"),
            (
                json!({"source_id": "a b"}),
                "source_id: must be 1 to 150 letters, digits, '_', '.' or '-'",
            ),
            (
                json!({"source_id": "gcp-main", "credentials": "x"}),
                "credentials: PulsusDB holds no cloud credential; give it to the carbon agent",
            ),
            (
                json!({"source_id": "gcp-main", "account_scope": ["A"]}),
                "account_scope: unknown field",
            ),
        ] {
            let refused = registered(sent).expect_err("refused").to_string();
            assert_eq!(refused, text);
        }

        let accepted = Manifest::parse(MANIFEST_1.as_bytes()).expect("B1's manifest");
        assert_eq!(accepted.mapping_version, 1);
        assert_eq!(accepted.provider, "gcp");
        assert_eq!(accepted.unit, "billing_account");
        let key = [
            "sub_account_id",
            "sub_account_number",
            "cloud_service",
            "place",
        ];
        assert_eq!(accepted.row_key, key);
        assert_eq!(accepted.publishes.bases, ["location", "market"]);
        assert_eq!(accepted.publishes.scopes_in, ScopesIn::OneRow);
        assert_eq!(accepted.published_by_day, 21);
        assert_eq!(
            serde_json::to_string(&accepted.fields).expect("JSON"),
            MANIFEST_1
        );
        let of_rows = json!({"row_key": ["resource_id", "scope"],
            "publishes": {"bases": ["market"], "scopes_in": "rows"}});
        let of_rows = Manifest::parse(with(MANIFEST_1, of_rows).to_string().as_bytes());
        let of_rows = of_rows.expect("accepted").publishes;
        assert_eq!(of_rows.scopes_in, ScopesIn::Rows);

        let long = "a".repeat(51);
        let name = "must be at most 50 lowercase letters, digits and '_', beginning with a letter";
        for provider in [json!("Gcp"), json!("1a"), json!("a-b"), json!(long)] {
            let text = refusal(json!({"provider": provider}));
            assert_eq!(text, format!("provider: {name}"), "{provider}");
        }
        let keys = "row_key: must be a list of one or more of sub_account_id, \
                    sub_account_number, cloud_service_id, cloud_service, place, region, zone, \
                    country, resource_id, resource_group, resource_type, method_version, scope, \
                    none twice";
        for row_key in [
            json!([]),
            json!("place"),
            json!(["city"]),
            json!(["place", "place"]),
        ] {
            assert_eq!(refusal(json!({"row_key": row_key})), keys, "{row_key}");
        }
        let bases = "publishes.bases: must be a list of one or more names of lowercase letters, \
                     digits and '_', none twice, and none of both, not_applicable, not_stated";
        for names in [
            json!([]),
            json!(["market", "market"]),
            json!(["both"]),
            json!(["not_applicable"]),
            json!(["not_stated"]),
            json!(["Market"]),
        ] {
            let publishes = json!({"bases": names, "scopes_in": "one_row"});
            assert_eq!(refusal(json!({"publishes": publishes})), bases, "{names}");
        }
        for day in [json!(0), json!(29), json!(2.5), json!("5")] {
            let text = "published_by_day: must be a whole number from 1 to 28";
            assert_eq!(refusal(json!({"published_by_day": day})), text, "{day}");
        }
        for (others, text) in [
            (
                json!({"mapping_version": null}),
                "mapping_version: is required",
            ),
            (
                json!({"mapping_version": "1"}),
                "mapping_version: must be a whole number from 0 to 9007199254740991",
            ),
            (json!({"provider": null}), "provider: is required"),
            (json!({"unit": null}), "unit: is required"),
            (json!({"unit": ""}), "unit: must be a non-empty text"),
            (json!({"row_key": null}), "row_key: is required"),
            (
                json!({"row_key": ["place", "scope"]}),
                "row_key: scope is accepted only when publishes.scopes_in is rows",
            ),
            (json!({"publishes": null}), "publishes: is required"),
            (json!({"publishes": []}), "publishes: must be an object"),
            (
                json!({"publishes": {"scopes_in": "rows"}}),
                "publishes.bases: is required",
            ),
            (
                json!({"publishes": {"bases": ["market"], "scopes_in": "row"}}),
                "publishes.scopes_in: must be one_row or rows",
            ),
            (
                json!({"published_by_day": null}),
                "published_by_day: is required",
            ),
            (
                json!({"service_match": {}}),
                "service_match: not accepted yet",
            ),
            (json!({"left_out": []}), "left_out: not accepted yet"),
            (json!({"limits": {}}), "limits: not accepted yet"),
            (
                json!({"method_statements": []}),
                "method_statements: not accepted yet",
            ),
            (json!({"colour": "red"}), "colour: unknown field"),
        ] {
            assert_eq!(refusal(others), text);
        }
    }

    /// T10a's rule, without a server.
    #[test]
    fn what_a_later_manifest_keeps() {
        let of = |others: Value| {
            let manifest = with(MANIFEST_1, others).to_string();
            Manifest::parse(manifest.as_bytes()).expect("a manifest")
        };
        let newest = of(json!({"mapping_version": 2}));
        let told = |others: Value| {
            let refused = of(others).keeps_meaning_of(&newest).err();
            refused.map(|refused| refused.to_string())
        };
        assert_eq!(told(json!({"row_key": ["place"]})), None);
        let publishes = json!({"bases": ["market"], "scopes_in": "rows"});
        assert_eq!(told(json!({"publishes": publishes})), None);
        assert_eq!(told(json!({"published_by_day": 10})), None);
        for (others, text) in [
            (json!({"provider": "aws"}), "provider: must stay gcp"),
            (
                json!({"unit": "account"}),
                "unit: must stay billing_account",
            ),
        ] {
            let text = format!("{text}, as in manifest 2; register a new source");
            assert_eq!(told(others), Some(text));
        }
    }
}
