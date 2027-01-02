//! What the create of a bill may say, and which import it names.

use serde_json::json;

use pulsus_delivery::create::{Delivery, ImportId};
use pulsus_delivery::kind::DataKind;
use serde_json::Value;

use crate::bill::{self, BillTerms, delivery};
use crate::kind::CostQl;
use crate::source::{Manifest, Registration};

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
        "source_read_at": "2026-11-15T16:05:00Z",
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
        json!({"source_read_at": "absent"}),
        json!({"source_read_at": "1971-01-01T00:00:00Z"}),
        json!({"source_read_at": "2105-12-31T23:59:59Z"}),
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

    let read_at = |changes: Value| {
        let sent = delivery(&with(changes)).expect("accepted");
        sent.own.source_read_at
    };
    let second_of_december = json!({"source_read_at": "2026-12-02T06:05:00Z"});
    assert_eq!(read_at(second_of_december), Some(1_796_191_500));
    assert_eq!(read_at(json!({"source_read_at": "absent"})), None);

    let time = "must be a time in UTC such as 2026-12-02T06:05:00Z";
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
        ("source_read_at", json!("2026-12-02T06:05:00+01:00"), time),
        ("source_read_at", json!("2026-12-02T06:05:00.5Z"), time),
        ("source_read_at", json!("2026-12-02T06:05:00"), time),
        ("source_read_at", json!("2026-12-02 06:05:00Z"), time),
        ("source_read_at", json!("2026-12-02"), time),
        ("source_read_at", json!("2026-02-30T06:05:00Z"), time),
        ("source_read_at", json!("2026-12-02T24:00:00Z"), time),
        ("source_read_at", json!("2026-12-02T06:60:00Z"), time),
        ("source_read_at", json!("2026-12-02T06:05:60Z"), time),
        ("source_read_at", json!(1_796_191_500), time),
        ("source_read_at", json!(null), time),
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

    let of_manifest = |scope_keys: &[&str]| {
        let mut body = manifest();
        if !scope_keys.is_empty() {
            body["scope_keys"] = json!(scope_keys);
        }
        Manifest::parse(body.to_string().as_bytes()).expect("a manifest")
    };
    let registration = json!({
        "source_id": "gcp-main",
        "account_scope": ["A"],
        "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24},
    });
    let registration = registration.to_string();
    let registration = Registration::parse(registration.as_bytes()).expect("a registration");
    let by_day = &["BillingAccountId", "invoice_month", "ChargePeriodStart"][..];
    for (changes, scope_keys, text) in [
        (json!({}), by_day, "accepted"),
        (json!({"source_read_at": "absent"}), &[], "accepted"),
        (
            json!({"sequence": [1, 2]}),
            &[],
            "sequence: must have 3 elements, the manifest's sequence_elements",
        ),
        (
            json!({"scope": ["A", "202611"]}),
            by_day,
            "scope: must have 3 elements, the manifest's scope_keys",
        ),
        (
            json!({"scope": ["A", "202611"], "source_read_at": "absent"}),
            &[],
            "accepted",
        ),
        (
            json!({"focus_version": "1.4"}),
            &[],
            "focus_version: must be 1.5, as manifest 1 says",
        ),
        (
            json!({"focus_version": 1.5}),
            &[],
            "focus_version: must be 1.5, as manifest 1 says",
        ),
        (
            json!({}),
            &[],
            "source_read_at: only for a source sent by day",
        ),
        (
            json!({"source_read_at": "absent"}),
            by_day,
            "source_read_at: is required, as the source is sent by day",
        ),
    ] {
        let sent = delivery(&with(changes.clone())).expect("accepted by itself");
        let answer = match bill::against(&sent, &registration, &of_manifest(scope_keys)) {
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
        CostQl::scope_key(source_id, &sent, &[])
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
        own: BillTerms {
            dataset: "SkuPrice".to_owned(),
            ..sent.own.clone()
        },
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
