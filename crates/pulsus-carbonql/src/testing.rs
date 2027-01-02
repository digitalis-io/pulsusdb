//! What the tests make of the example of docs/api.md §12.

use serde_json::Value;

use crate::manifest::Manifest;
use crate::reader::Plan;
use crate::terms::{account, delivery, month_name};

#[path = "../tests/support/example.rs"]
mod example;
pub(crate) use example::*;

/// The object `text` with the fields of `others` in place of its own.
pub(crate) fn with(text: &str, others: Value) -> Value {
    let mut object: Value = serde_json::from_str(text).expect("JSON");
    for (name, value) in others.as_object().expect("an object") {
        object[name] = value.clone();
    }
    object
}

/// What the example's one part is read by.
pub(crate) fn plan_1() -> Plan {
    let delivery = delivery(CREATE_1.as_bytes()).expect("a create");
    let manifest = Manifest::parse(MANIFEST_1.as_bytes()).expect("a manifest");
    Plan {
        tenant: "t1".to_owned(),
        batch_id: (1, 2),
        provider: manifest.provider,
        account: account(&delivery).to_owned(),
        month_name: month_name(&delivery).to_owned(),
        month: delivery.own.month,
        method_version: delivery.own.method_version,
        row_key: manifest.row_key,
        publishes: manifest.publishes,
        first_row: 1,
        row_count: 3,
        stores_lines: true,
    }
}
