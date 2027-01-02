//! The order of a delivery's rows by their key, what is wrong with a row
//! that is not above the one before it, and a row's ID.

use pulsus_delivery::create::key_of;
use serde_json::json;

use crate::checks::{Check, ROW_ORDER, ROW_REPEATED};

/// The field that is not in a row itself: its amounts have it.
pub const SCOPE: &str = "scope";

/// What a manifest's `row_key` may name.
pub const KEY_FIELDS: [&str; 13] = [
    "sub_account_id",
    "sub_account_number",
    "cloud_service_id",
    "cloud_service",
    "place",
    "region",
    "zone",
    "country",
    "resource_id",
    "resource_group",
    "resource_type",
    "method_version",
    SCOPE,
];

/// The values of a row's key, in the manifest's order; `None` for one that
/// is not given. Keys are compared value by value: `None` is first, and texts
/// are by the bytes of their UTF-8 form.
pub type Key = Vec<Option<String>>;

/// What is wrong with the row of key `this` after one of key `before`: the
/// column and the check. `names` are those of the key's fields.
pub fn fault_after(names: &[String], before: &Key, this: &Key) -> Option<(String, Check)> {
    let differs = before
        .iter()
        .zip(this)
        .position(|(one, other)| one != other);
    match differs {
        None => Some(("row_key".to_owned(), ROW_REPEATED)),
        Some(i) if this[i] < before[i] => Some((names[i].clone(), ROW_ORDER)),
        Some(_) => None,
    }
}

/// What a row is found by in its month, whichever delivery it came with.
pub fn row_id(provider: &str, account: &str, month: &str, key: &Key) -> [u8; 16] {
    let of_month = [provider, account, month].map(|name| json!(name));
    let of_key = key.iter().map(|value| json!(value));
    key_of(&of_month.into_iter().chain(of_key).collect()).to_be_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(values: &[Option<&str>]) -> Key {
        values
            .iter()
            .map(|value| value.map(str::to_owned))
            .collect()
    }

    /// T6.
    #[test]
    fn the_order_of_rows() {
        let names = ["sub_account_id", "place"].map(str::to_owned);
        let in_order = [
            vec![None, Some("data"), Some("shop")],
            vec![Some("B"), Some("a"), Some("ab"), Some("z"), Some("é")],
            vec![Some("10"), Some("9")],
            vec![Some("\u{fffd}"), Some("\u{10000}")],
        ];
        for values in in_order {
            for pair in values.windows(2) {
                // The first field, and the second after one that is equal.
                for (place, at) in names.iter().zip([0, 1]) {
                    let of = |value: Option<&str>| match at {
                        0 => key(&[value, Some("x")]),
                        _ => key(&[Some("x"), value]),
                    };
                    let (lower, higher) = (of(pair[0]), of(pair[1]));
                    assert_eq!(fault_after(&names, &lower, &higher), None, "{pair:?}");
                    let below = Some((place.clone(), "row_order"));
                    assert_eq!(fault_after(&names, &higher, &lower), below, "{pair:?}");
                    let again = Some(("row_key".to_owned(), "row_repeated"));
                    assert_eq!(fault_after(&names, &lower, &lower), again, "{pair:?}");
                }
            }
        }
        // The first field that differs decides, and is the one named.
        let (one, other) = (key(&[Some("a"), Some("z")]), key(&[Some("b"), None]));
        assert_eq!(fault_after(&names, &one, &other), None);
        let below = Some(("sub_account_id".to_owned(), "row_order"));
        assert_eq!(fault_after(&names, &other, &one), below);

        for (values, digits) in [
            (
                ["data", "BigQuery", "us-central1"],
                "2f6818d14dd04352b31e3092ba0dc8cb",
            ),
            (
                ["shop", "Cloud Storage", "europe-west1"],
                "ae1609e931adcca1c2b2ef40a781f0e2",
            ),
            (
                ["shop", "Compute Engine", "europe-west1"],
                "bc63989593df3c8ce9bbd0ef8833b7ff",
            ),
        ] {
            let [sub_account, service, place] = values.map(Some);
            let key = key(&[sub_account, None, service, place]);
            let id = row_id("gcp", "GB-1", "2026-11", &key);
            let id: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(id, digits, "{values:?}");
        }
    }
}
