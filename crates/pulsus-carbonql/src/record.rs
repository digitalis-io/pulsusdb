//! A row: the one list of its fields, each with its rule and its column.

use std::fmt;

use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::amounts::{OnFault, RowAmounts};
use crate::checks::{
    Check, FORMAT, NOT_IN_DELIVERY, NOT_NULL, UNKNOWN_FIELD, VALUE, VERSION_DIFFERS,
};
use crate::reader::Plan;
use crate::row_key::{Key, SCOPE};
use crate::{terms, version};

/// What a field's value has to be.
enum Rule {
    /// A text that is not empty.
    Text(fn(&str, &Plan) -> Result<(), Check>),
    /// A day such as `2026-11-01`.
    Day(fn(u16, &Plan) -> Result<(), Check>),
    /// One of these numbers.
    Number(&'static [u16]),
    Amounts,
    /// A JSON object, which is kept as it was sent.
    Object,
}

/// A field of a row. Its column has its name, but for the amounts, whose
/// columns [`crate::encode`] lists.
pub(crate) struct RowField {
    pub(crate) name: &'static str,
    rule: Rule,
    /// What is wrong with a row that does not have it.
    when_missing: fn(&Plan) -> Option<Check>,
    /// Whether its column can say that it was not given.
    pub(crate) is_nullable: bool,
}

const fn required(name: &'static str, rule: Rule) -> RowField {
    RowField {
        name,
        rule,
        when_missing: |_| Some(NOT_NULL),
        is_nullable: false,
    }
}

const fn optional(name: &'static str, rule: Rule) -> RowField {
    RowField {
        name,
        rule,
        when_missing: |_| None,
        is_nullable: true,
    }
}

const PERIOD_START: &str = "period_start";
const PERIOD_END: &str = "period_end";
const AMOUNTS: &str = "amounts";

pub(crate) const FIELDS: [RowField; 25] = [
    required(
        "provider",
        Rule::Text(|text, plan| of_delivery(text == plan.provider)),
    ),
    required(
        "billing_account_id",
        Rule::Text(|text, plan| of_delivery(text == plan.account)),
    ),
    optional("sub_account_id", ANY_TEXT),
    optional("sub_account_number", ANY_TEXT),
    optional("sub_account_name", ANY_TEXT),
    optional("cloud_service_id", ANY_TEXT),
    optional("cloud_service", ANY_TEXT),
    required(
        "place_level",
        Rule::Text(|text, _| {
            let levels = [
                "zone",
                "region",
                "country",
                "several_countries",
                "global",
                "not_given",
            ];
            good(levels.contains(&text))
        }),
    ),
    optional("place", ANY_TEXT),
    optional("region", PLACE),
    optional("zone", PLACE),
    optional(
        "country",
        Rule::Text(|text, _| {
            good(text.len() == 2 && text.bytes().all(|byte| byte.is_ascii_uppercase()))
        }),
    ),
    optional("resource_id", LOWER_CASE),
    optional("resource_group", LOWER_CASE),
    optional("resource_type", LOWER_CASE),
    required(
        PERIOD_START,
        Rule::Day(|day, plan| of_delivery((plan.month.first..plan.month.next).contains(&day))),
    ),
    // The end is no part of the period.
    required(
        PERIOD_END,
        Rule::Day(|day, plan| of_delivery((plan.month.first + 1..=plan.month.next).contains(&day))),
    ),
    optional("method_name", ANY_TEXT),
    RowField {
        name: "method_version",
        rule: Rule::Text(|text, plan| {
            good(version::numbers(text).is_some())?;
            let is_the_one = plan.method_version.as_deref() == Some(text);
            is_the_one.then_some(()).ok_or(VERSION_DIFFERS)
        }),
        when_missing: |plan| plan.method_version.as_ref().map(|_| VERSION_DIFFERS),
        is_nullable: true,
    },
    optional(
        "calculation",
        Rule::Text(|text, _| good(["modelled", "power", "spend"].contains(&text))),
    ),
    optional("gwp_set", ANY_TEXT),
    optional("gwp_years", Rule::Number(&[20, 100])),
    optional(
        "market_from",
        Rule::Text(|text, _| good(["data", "documents", "label"].contains(&text))),
    ),
    required(AMOUNTS, Rule::Amounts),
    required("delivered", Rule::Object),
];

const ANY_TEXT: Rule = Rule::Text(|_, _| Ok(()));
const LOWER_CASE: Rule = Rule::Text(|text, _| good(!text.chars().any(char::is_uppercase)));
const PLACE: Rule = Rule::Text(|text, _| {
    good(
        !text
            .chars()
            .any(|one| one.is_uppercase() || one.is_whitespace()),
    )
});

fn good(is_good: bool) -> Result<(), Check> {
    is_good.then_some(()).ok_or(VALUE)
}

fn of_delivery(is_of_it: bool) -> Result<(), Check> {
    is_of_it.then_some(()).ok_or(NOT_IN_DELIVERY)
}

/// A value that has passed its rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cell {
    Text(String),
    /// Since 1970.
    Day(u16),
    Number(u16),
    Amounts(RowAmounts),
    /// The scope of amounts that have a fault: what the row's key needs.
    ScopeAlone(&'static str),
}

impl Rule {
    /// `fault` is told what is wrong with the field `name`. `None` when that
    /// leaves nothing of it.
    fn read(&self, name: &str, sent: &RawValue, plan: &Plan, fault: OnFault<'_>) -> Option<Cell> {
        let found = match self {
            Rule::Amounts => {
                return match plan.publishes.read(sent, fault) {
                    Ok(amounts) => Some(Cell::Amounts(amounts)),
                    Err(scope) => scope.map(Cell::ScopeAlone),
                };
            }
            Rule::Text(check) => text_in(sent)
                .ok_or(VALUE)
                .and_then(|text| check(&text, plan).map(|()| Cell::Text(text))),
            Rule::Day(check) => text_in(sent)
                .and_then(|text| terms::day(&text))
                .ok_or(VALUE)
                .and_then(|day| check(day, plan).map(|()| Cell::Day(day))),
            Rule::Number(numbers) => {
                let number = sent.get().parse().ok();
                let known = number.filter(|number| numbers.contains(number));
                known.map(Cell::Number).ok_or(VALUE)
            }
            Rule::Object => {
                let text = sent.get();
                good(fields_of(text).is_some()).map(|()| Cell::Text(text.to_owned()))
            }
        };
        found.map_err(|check| fault(name.to_owned(), check)).ok()
    }
}

/// A row that was read. A field with a fault has no value here, but for the
/// scope of its amounts.
#[derive(Debug)]
pub(crate) struct Row {
    /// Those of [`FIELDS`]; `None` for one that was not given.
    pub(crate) cells: Vec<Option<Cell>>,
    faulty: Vec<&'static str>,
}

impl Row {
    /// Reads one line, and tells `fault` all that is wrong with it. `None`
    /// when it is no row at all.
    pub(crate) fn read(line: &str, plan: &Plan, fault: OnFault<'_>) -> Option<Row> {
        let Some(sent) = fields_of(line) else {
            fault(String::new(), FORMAT);
            return None;
        };
        let mut faulty = Vec::new();
        let cells = FIELDS.iter().map(|field| {
            let value = sent.iter().find(|(name, _)| name == field.name);
            let value = value
                .map(|(_, value)| *value)
                .filter(|value| is_given(value));
            let Some(value) = value else {
                if let Some(check) = (field.when_missing)(plan) {
                    faulty.push(field.name);
                    fault(field.name.to_owned(), check);
                }
                return None;
            };
            let cell = field.rule.read(field.name, value, plan, fault);
            if cell.is_none() {
                faulty.push(field.name);
            }
            cell
        });
        let row = Row {
            cells: cells.collect(),
            faulty,
        };
        if row.ends_before_it_starts() {
            fault(PERIOD_END.to_owned(), VALUE);
        }
        for (name, _) in &sent {
            if FIELDS.iter().all(|field| field.name != name) {
                fault(cut(name).to_owned(), UNKNOWN_FIELD);
            }
        }
        Some(row)
    }

    fn cell(&self, name: &str) -> Option<&Cell> {
        let place = FIELDS.iter().position(|field| field.name == name)?;
        self.cells[place].as_ref()
    }

    /// The project or account it is of, by its ID, and by its number where it
    /// has none; `None` for a row that names neither.
    pub(crate) fn project(&self) -> Option<(String, String)> {
        let text = |name| match self.cell(name) {
            Some(Cell::Text(text)) => Some(text.clone()),
            _ => None,
        };
        let by_id = text("sub_account_id").map(|id| (id, String::new()));
        by_id.or_else(|| Some((String::new(), text("sub_account_number")?)))
    }

    fn ends_before_it_starts(&self) -> bool {
        match (self.cell(PERIOD_START), self.cell(PERIOD_END)) {
            (Some(Cell::Day(start)), Some(Cell::Day(end))) => end <= start,
            _ => false,
        }
    }

    /// Its key, of the fields `names`; `None` when one of them has a fault.
    pub(crate) fn key(&self, names: &[String]) -> Option<Key> {
        let value = |name: &String| {
            let field = match name.as_str() {
                SCOPE => AMOUNTS,
                name => name,
            };
            if self.faulty.contains(&field) {
                return None;
            }
            Some(match self.cell(field) {
                Some(Cell::Text(text)) => Some(text.clone()),
                Some(Cell::Amounts(RowAmounts { scope, .. }) | Cell::ScopeAlone(scope)) => {
                    Some((*scope).to_owned())
                }
                _ => None,
            })
        };
        names.iter().map(value).collect()
    }
}

// --- JSON as it was sent ---

/// The fields of a JSON object, each value as it was sent. `None` when
/// `text` is no object, or has a name twice.
pub(crate) fn fields_of(text: &str) -> Option<Vec<(String, &RawValue)>> {
    struct Fields;

    impl<'de> Visitor<'de> for Fields {
        type Value = Vec<(String, &'de RawValue)>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an object")
        }

        fn visit_map<Map: MapAccess<'de>>(self, mut map: Map) -> Result<Self::Value, Map::Error> {
            let mut fields = Vec::new();
            while let Some(field) = map.next_entry()? {
                fields.push(field);
            }
            Ok(fields)
        }
    }

    let mut reader = serde_json::Deserializer::from_str(text);
    let fields = reader.deserialize_map(Fields).ok()?;
    reader.end().ok()?;
    let mut names: Vec<&String> = fields.iter().map(|(name, _)| name).collect();
    names.sort_unstable();
    let is_twice = names.windows(2).any(|pair| pair[0] == pair[1]);
    (!is_twice).then_some(fields)
}

/// `null` is the same as no value.
pub(crate) fn is_given(value: &RawValue) -> bool {
    value.get() != "null"
}

/// The text in `value`, unless it is empty or no text.
pub(crate) fn text_in(value: &RawValue) -> Option<String> {
    let text: String = serde_json::from_str(value.get()).ok()?;
    (!text.is_empty()).then_some(text)
}

/// The most of an unknown name that a fault has.
const LONGEST_NAME: usize = 100;

pub(crate) fn cut(name: &str) -> &str {
    let end = name.char_indices().nth(LONGEST_NAME);
    &name[..end.map_or(name.len(), |(end, _)| end)]
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::amounts::ScopesIn;
    use crate::terms::Month;
    use crate::testing::{LINE_3, plan_1, with};

    /// The faults of B1's third line with these fields in place of its own.
    fn faults_by(plan: &Plan, others: Value) -> Vec<String> {
        faults_in(plan, &with(LINE_3, others).to_string())
    }

    fn faults_in(plan: &Plan, line: &str) -> Vec<String> {
        let mut faults = Vec::new();
        Row::read(line, plan, &mut |path, check| {
            faults.push(format!("{path} {check}"));
        });
        faults
    }

    fn faults(others: Value) -> Vec<String> {
        faults_by(&plan_1(), others)
    }

    fn amount(others: Value) -> Value {
        let amount =
            r#"{"measure":"emissions","scope":"1","basis":"both","value":"2","unit":"kgCO2e"}"#;
        with(amount, others)
    }

    /// T3.
    #[test]
    fn every_row_field() {
        assert_eq!(faults(json!({})), [""; 0]);
        let all = json!({
            "sub_account_number": "1", "sub_account_name": "Shop", "cloud_service_id": "6F81",
            "zone": "europe-west1-b", "resource_id": "vm-1", "resource_group": "a b",
            "resource_type": "disk", "method_name": "GHG", "calculation": "modelled",
            "gwp_set": "AR5", "gwp_years": 100, "place": null, "country": null,
        });
        assert_eq!(faults(all), [""; 0]);

        for name in [
            "provider",
            "billing_account_id",
            "place_level",
            "period_start",
            "period_end",
            "amounts",
            "delivered",
        ] {
            let mut without = with(LINE_3, json!({}));
            without.as_object_mut().expect("an object").remove(name);
            let missing = [format!("{name} not_null")];
            assert_eq!(faults_in(&plan_1(), &without.to_string()), missing);
            assert_eq!(faults(json!({name: null})), missing);
        }
        for (name, value, check) in [
            ("provider", json!("aws"), "not_in_delivery"),
            ("billing_account_id", json!("GB-2"), "not_in_delivery"),
            ("billing_account_id", json!(""), "value"),
            ("sub_account_id", json!(""), "value"),
            ("sub_account_id", json!(7), "value"),
            ("place_level", json!("city"), "value"),
            ("place", json!(""), "value"),
            ("region", json!("Europe"), "value"),
            ("region", json!("europe west"), "value"),
            ("zone", json!("B"), "value"),
            ("resource_id", json!("VM-1"), "value"),
            ("resource_group", json!("A"), "value"),
            ("resource_type", json!("Disk"), "value"),
            ("country", json!("be"), "value"),
            ("country", json!("BEL"), "value"),
            ("period_start", json!("2026-11-1"), "value"),
            ("period_start", json!("2026-10-31"), "not_in_delivery"),
            ("period_start", json!("2026-12-01"), "not_in_delivery"),
            ("period_end", json!("2026-12-02"), "not_in_delivery"),
            ("period_end", json!("2026-11-31"), "value"),
            ("calculation", json!("guessed"), "value"),
            ("market_from", json!("other"), "value"),
            ("gwp_years", json!(50), "value"),
            ("gwp_years", json!("100"), "value"),
            ("method_name", json!(""), "value"),
            ("method_version", json!("17.x"), "value"),
            ("gwp_set", json!(5), "value"),
            ("delivered", json!([]), "value"),
            ("delivered", json!("{}"), "value"),
            ("amounts", json!([]), "value"),
            ("amounts", json!({}), "value"),
            ("gas", json!("CO2e"), "unknown_field"),
        ] {
            let fault = [format!("{name} {check}")];
            assert_eq!(faults(json!({name: value})), fault, "{value}");
        }
        // One day, and none.
        let day = |start, end| json!({"period_start": start, "period_end": end});
        assert_eq!(faults(day("2026-11-05", "2026-11-06")), [""; 0]);
        assert_eq!(
            faults(day("2026-11-05", "2026-11-05")),
            ["period_end value"]
        );

        // A period of January that ends on 1 February.
        let of = |month: &str| Plan {
            month: Month::parse(month).expect("a month"),
            ..plan_1()
        };
        let january = || day("2026-01-01", "2026-02-01");
        assert_eq!(faults_by(&of("2026-01"), january()), [""; 0]);
        assert_eq!(
            faults_by(&of("2026-02"), january()),
            ["period_start not_in_delivery", "period_end not_in_delivery"]
        );

        // The method version is the create's, letter by letter.
        let of = |version: Option<&str>| Plan {
            method_version: version.map(str::to_owned),
            ..plan_1()
        };
        let differs = ["method_version version_differs"];
        for (create, row, expected) in [
            (Some("17"), json!("17"), &[][..]),
            (Some("17"), json!("16"), &differs),
            (Some("17"), json!("18"), &differs),
            (Some("17"), json!("v17"), &differs),
            (Some("17"), json!(null), &differs),
            (None, json!("17"), &differs),
            (None, json!(null), &[]),
        ] {
            let found = faults_by(&of(create), json!({"method_version": row}));
            assert_eq!(found, expected, "{create:?} and {row}");
        }

        let unknown = "é".repeat(101);
        let cut = format!("{} unknown_field", "é".repeat(100));
        assert_eq!(faults(json!({unknown: 1})), [cut]);

        for (amounts, expected) in [
            (json!([7]), &["amounts[0] value"][..]),
            (
                json!([amount(json!({"unit": null}))]),
                &["amounts[0].unit not_null"],
            ),
            (
                json!([amount(json!({"unit": "lbCO2e"}))]),
                &["amounts[0].unit value"],
            ),
            (
                json!([amount(json!({"scope": "1,3"}))]),
                &["amounts[0].scope value"],
            ),
            (
                json!([amount(json!({"measure": "water"}))]),
                &["amounts[0].measure value"],
            ),
            (
                json!([amount(json!({"basis": "power"}))]),
                &["amounts[0].basis value"],
            ),
            (
                json!([amount(json!({"value": 2}))]),
                &["amounts[0].value value"],
            ),
            (
                json!([amount(json!({"value": "1e26"}))]),
                &["amounts[0].value too_large"],
            ),
            (
                json!([amount(json!({"gas": "CO2"}))]),
                &["amounts[0].gas unknown_field"],
            ),
            (
                json!([
                    amount(json!({"unit": "tCO2e"})),
                    amount(json!({"scope": "2", "unit": "kgCO2"}))
                ]),
                &["amounts[1].unit one_gas"],
            ),
            (
                json!([amount(json!({})), amount(json!({}))]),
                &["amounts[1] amount_twice"],
            ),
            // What is wrong beside a faulty field does not hang on it.
            (
                json!([
                    amount(json!({})),
                    amount(json!({"value": null, "unit": "kgCO2"}))
                ]),
                &[
                    "amounts[1].value not_null",
                    "amounts[1] amount_twice",
                    "amounts[1].unit one_gas",
                ],
            ),
            (
                json!([
                    amount(json!({"value": null})),
                    amount(json!({"unit": "kgCO2"}))
                ]),
                &[
                    "amounts[0].value not_null",
                    "amounts[1] amount_twice",
                    "amounts[1].unit one_gas",
                ],
            ),
            (
                json!([
                    amount(json!({})),
                    amount(json!({"measure": "water", "unit": null}))
                ]),
                &[
                    "amounts[1].measure value",
                    "amounts[1].unit not_null",
                    "amounts[1] amount_twice",
                ],
            ),
            (
                json!([
                    amount(json!({})),
                    amount(json!({"basis": null, "unit": "kgCO2"}))
                ]),
                &["amounts[1].basis not_null", "amounts[1].unit one_gas"],
            ),
            (
                json!([
                    amount(json!({"unit": null})),
                    amount(json!({"scope": "2"})),
                    amount(json!({"scope": "3", "unit": "kgCO2"}))
                ]),
                &["amounts[0].unit not_null", "amounts[2].unit one_gas"],
            ),
        ] {
            let found = faults(json!({"amounts": amounts}));
            assert_eq!(found, expected, "{amounts}");
        }
        let mut of_rows = plan_1();
        of_rows.publishes.scopes_in = ScopesIn::Rows;
        let two = json!([amount(json!({})), amount(json!({"scope": "3"}))]);
        let found = faults_by(&of_rows, json!({"amounts": two}));
        assert_eq!(found, ["amounts[1].scope one_scope"]);
        let two = json!([
            amount(json!({"value": null})),
            amount(json!({"scope": "3"}))
        ]);
        let found = faults_by(&of_rows, json!({"amounts": two}));
        let both = ["amounts[0].value not_null", "amounts[1].scope one_scope"];
        assert_eq!(found, both);
        let total = json!([amount(json!({"scope": "total"}))]);
        let found = faults_by(&of_rows, json!({"amounts": total}));
        assert_eq!(found, ["amounts[0].scope one_scope"]);

        let four = json!({
            "provider": "aws",
            "country": "x",
            "amounts": [amount(json!({"unit": null}))],
            "colour": "red",
        });
        assert_eq!(
            faults(four),
            [
                "provider not_in_delivery",
                "country value",
                "amounts[0].unit not_null",
                "colour unknown_field",
            ]
        );

        // An object in a row that has a name twice.
        for (sent, twice, fault) in [
            (
                r#"{"carbon_model_version":"17"}"#,
                r#"{"a":1,"a":2}"#,
                "delivered value",
            ),
            (
                r#""value":"2","#,
                r#""value":"2","value":"2","#,
                "amounts[0] value",
            ),
        ] {
            let line = LINE_3.replace(sent, twice);
            assert_eq!(faults_in(&plan_1(), &line), [fault], "{twice}");
        }
        for line in ["", "[]", "{", "{} {}", r#"{"place":"a","place":"b"}"#] {
            assert_eq!(faults_in(&plan_1(), line), [" format"], "{line}");
        }
    }
}
