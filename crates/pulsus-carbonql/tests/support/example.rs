//! The example of docs/api.md §12: an account's November in three rows. This
//! crate's tests and those of the routes send the same bytes.

#![allow(dead_code)]

pub const MANIFEST_1: &str = r#"{"mapping_version":1,"provider":"gcp","unit":"billing_account","row_key":["sub_account_id","sub_account_number","cloud_service","place"],"publishes":{"bases":["location","market"],"scopes_in":"one_row"},"published_by_day":21}"#;

/// The SHA-256 of the digests of [`lines_1`], computed outside the code.
pub const HASH_1: &str = "1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b";

pub const CREATE_1: &str = r#"{"delivery_id":"gcp-GB-1-2026-11-a","scope":["GB-1","2026-11"],"cloud_time":"2026-12-16T06:00:00Z","read_at":"2026-12-16T06:05:00Z","method_version":"17","mapping_version":1,"format":"ndjson","rows_per_part":100000,"part_count":1,"row_count":3,"content_hash":"1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b"}"#;

pub const LINE_3: &str = r#"{"provider":"gcp","billing_account_id":"GB-1","sub_account_id":"shop","cloud_service":"Compute Engine","place_level":"region","place":"europe-west1","region":"europe-west1","country":"BE","period_start":"2026-11-01","period_end":"2026-12-01","method_version":"17","market_from":"data","amounts":[{"measure":"emissions","scope":"1","basis":"both","value":"2","unit":"kgCO2e"},{"measure":"emissions","scope":"2","basis":"location","value":"100","unit":"kgCO2e"},{"measure":"emissions","scope":"2","basis":"market","value":"20","unit":"kgCO2e"},{"measure":"emissions","scope":"3","basis":"both","value":"38","unit":"kgCO2e"},{"measure":"emissions","scope":"total","basis":"location","value":"140","unit":"kgCO2e"},{"measure":"emissions","scope":"total","basis":"market","value":"60","unit":"kgCO2e"}],"delivered":{"carbon_model_version":"17"}}"#;

/// The example's three lines.
pub fn lines_1() -> [String; 3] {
    let like_third = |[sub_account, service, place, country]: [&str; 4], values: [&str; 6]| {
        let line = LINE_3
            .replace("shop", sub_account)
            .replace("Compute Engine", service)
            .replace("europe-west1", place)
            .replace(r#""BE""#, &format!("\"{country}\""));
        let value = r#""value":""#;
        let mut pieces = line.split(value);
        let mut line = pieces.next().unwrap_or_default().to_owned();
        for (piece, new) in pieces.zip(values) {
            let (_, rest) = piece.split_once('"').expect("the value's end");
            line.push_str(&format!("{value}{new}\"{rest}"));
        }
        line
    };
    [
        like_third(
            ["data", "BigQuery", "us-central1", "US"],
            ["2", "60", "0", "18", "80", "20"],
        ),
        like_third(
            ["shop", "Cloud Storage", "europe-west1", "BE"],
            ["1", "10", "2", "9", "20", "12"],
        ),
        LINE_3.to_owned(),
    ]
}

/// What its sender says when it reads the same again.
pub const UNCHANGED_1: &str = r#"{"scope":["GB-1","2026-11"],"outcome":"unchanged","read_at":"2026-12-28T06:00:00Z","method_version":"17","cloud_time":"2026-12-16T06:00:00Z","mapping_version":1,"content_hash":"1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b"}"#;
