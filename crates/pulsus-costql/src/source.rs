//! What a source's registration and its manifests may say.
//!
//! Each object of a body has one list of its fields ([`Field`]), which says
//! of each name what is accepted or why it is refused. A name outside the
//! list is refused too, so nothing that is sent is stored without effect.

use serde::{Serialize, Serializer};
use serde_json::Value;

use crate::focus::Version;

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

/// The fields of a body that were sent, in the order the interface lists
/// them; serialised, a JSON object in that order.
#[derive(Debug, Clone, PartialEq)]
pub struct SentFields(pub Vec<(&'static str, Value)>);

impl Serialize for SentFields {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(name, value)| (name, value)))
    }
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
    pub fn parse(_: &[u8]) -> Result<Registration, Refusal> {
        Err(Refusal::new("body", "not built"))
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
    pub fn parse(_: &[u8]) -> Result<Manifest, Refusal> {
        Err(Refusal::new("body", "not built"))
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

pub const SOURCE_ID_RULE: &str = "";

pub const MAPPING_VERSION_RULE: &str = "";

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
