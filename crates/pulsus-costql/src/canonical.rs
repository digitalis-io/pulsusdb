//! Canonical JSON (RFC 8785): one text for one content, whatever the order
//! of its keys, its spacing or how a number is written.

use std::fmt;

use serde::Deserialize;
use serde::de::{Deserializer, MapAccess, SeqAccess, Visitor};
use sha2::{Digest, Sha256};

/// Why a body has no canonical form.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotCanonical {
    /// Not JSON, or a number no double holds.
    #[error("must be JSON: {0}")]
    NotJson(String),
    /// One object names a field twice.
    #[error("given twice")]
    RepeatedName(String),
}

/// `body` in its canonical form.
pub fn canonical_json(body: &[u8]) -> Result<Vec<u8>, NotCanonical> {
    let value: Json = serde_json::from_slice(body)
        .map_err(|failure| NotCanonical::NotJson(failure.to_string()))?;
    let mut out = String::with_capacity(body.len());
    write_json(&mut out, value)?;
    Ok(out.into_bytes())
}

/// The SHA-256 of `bytes`, as lowercase hex.
pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// A JSON value that keeps every name an object gives, a repeated one too.
enum Json {
    Null,
    Bool(bool),
    Number(f64),
    Text(String),
    List(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl<'de> Deserialize<'de> for Json {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(JsonVisitor)
    }
}

struct JsonVisitor;

impl<'de> Visitor<'de> for JsonVisitor {
    type Value = Json;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON")
    }

    fn visit_unit<E>(self) -> Result<Json, E> {
        Ok(Json::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Json, E> {
        Ok(Json::Bool(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Json, E> {
        Ok(Json::Number(value as f64))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Json, E> {
        Ok(Json::Number(value as f64))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Json, E> {
        Ok(Json::Number(value))
    }

    fn visit_str<E>(self, value: &str) -> Result<Json, E> {
        Ok(Json::Text(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Json, E> {
        Ok(Json::Text(value))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Json, A::Error> {
        let mut list = Vec::new();
        while let Some(item) = items.next_element()? {
            list.push(item);
        }
        Ok(Json::List(list))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Json, A::Error> {
        let mut object = Vec::new();
        while let Some(entry) = entries.next_entry()? {
            object.push(entry);
        }
        Ok(Json::Object(object))
    }
}

fn write_json(out: &mut String, value: Json) -> Result<(), NotCanonical> {
    match value {
        Json::Null => out.push_str("null"),
        Json::Bool(value) => out.push_str(if value { "true" } else { "false" }),
        Json::Number(value) => out.push_str(ryu_js::Buffer::new().format_finite(value)),
        Json::Text(text) => json_text(out, &text),
        Json::List(items) => {
            out.push('[');
            for (i, item) in items.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(out, item)?;
            }
            out.push(']');
        }
        Json::Object(mut entries) => {
            // The standard orders names by their UTF-16 code units.
            entries.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
            if let Some(pair) = entries.windows(2).find(|pair| pair[0].0 == pair[1].0) {
                return Err(NotCanonical::RepeatedName(pair[0].0.clone()));
            }
            out.push('{');
            for (i, (name, item)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_text(out, &name);
                out.push(':');
                write_json(out, item)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// Appends `text` as the standard writes a string.
pub fn json_text(out: &mut String, text: &str) {
    out.push('"');
    for letter in text.chars() {
        match letter {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\0'..='\u{1f}' => out.push_str(&format!("\\u{:04x}", u32::from(letter))),
            _ => out.push(letter),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canonical(body: &str) -> Result<String, NotCanonical> {
        canonical_json(body.as_bytes()).map(|bytes| String::from_utf8(bytes).expect("UTF-8"))
    }

    /// T3.
    #[test]
    fn the_same_content_has_one_hash() {
        let sent = r#"{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}"#;
        let reordered = r#"{ "sequence_elements": ["mapping_version", "export_time_us", "row_count"],
            "datasets": ["CostAndUsage"], "mapping_version": 1.0, "focus_version": "1.5" }"#;
        for body in [sent, reordered] {
            assert_eq!(
                canonical(body).map(|text| sha256_hex(text.as_bytes())),
                Ok("32d01b6fd1587e778915240cd301cb1ebe23463f66ecf94d0deb12cee6018782".to_owned())
            );
        }

        assert_eq!(
            canonical(
                "{\"\u{20ac}\":1e21,\"b\":[-0.0,1e-7,0.1,null,true],\"a\":\"\\u0001\\n\\/\u{7f}\\\"\"}"
            ),
            Ok(
                "{\"a\":\"\\u0001\\n/\u{7f}\\\"\",\"b\":[0,1e-7,0.1,null,true],\"\u{20ac}\":1e+21}"
                    .to_owned()
            )
        );

        assert_eq!(
            canonical(r#"{"datasets":1,"a":2,"datasets":1}"#),
            Err(NotCanonical::RepeatedName("datasets".to_owned()))
        );
        assert_eq!(
            canonical(r#"{"a":[{"within":1,"within":2}]}"#),
            Err(NotCanonical::RepeatedName("within".to_owned()))
        );
        for body in [r#"{"a":1e400}"#, "", "{", "{} {}", r#""\ud800""#] {
            assert!(
                matches!(canonical(body), Err(NotCanonical::NotJson(_))),
                "{body}"
            );
        }
    }
}
