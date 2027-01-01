//! Canonical JSON (RFC 8785): one text for one content, whatever the order
//! of its keys, its spacing or how a number is written.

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

/// Not built.
pub fn canonical_json(_: &[u8]) -> Result<Vec<u8>, NotCanonical> {
    Err(NotCanonical::NotJson("not built".to_owned()))
}

/// The SHA-256 of `bytes`, as lowercase hex.
pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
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
