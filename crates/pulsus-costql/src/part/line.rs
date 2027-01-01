//! What is made from one line: its digest, the costs its provider left
//! out, the resource it is for, and the part's sums.

use std::collections::BTreeMap;
use std::fmt::Write;

use arrow_buffer::i256;
use clickhouse::types::Int256;
use pulsus_catalogue::canonical::json_text;
use sha2::{Digest, Sha256};

use super::cell::{PLACES, Value};
use super::columns::{Goes, Target, stored_at};
use crate::focus::{self, Dataset};
use crate::source::{Condition, Operand, ResourceId, RowClass, Test};

/// The values of one line, one for each [`Target`].
pub type Delivered<'a> = [Option<Value<'a>>];

/// Writes the line whose SHA-256 is its digest, its end of line included.
pub fn write_line(out: &mut String, line: &Delivered<'_>) {
    out.clear();
    out.push('[');
    for (i, value) in line.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match value {
            None => out.push_str("null"),
            Some(Value::Text(text)) => json_text(out, text),
            Some(Value::Number(number)) => write_number(out, *number),
            Some(Value::Time(seconds)) => write_time(out, *seconds),
        }
    }
    out.push_str("]\n");
}

fn write_number(out: &mut String, number: i128) {
    let in_one = 10_u128.pow(PLACES);
    let size = number.unsigned_abs();
    let sign = if number < 0 { "-" } else { "" };
    let (whole, places) = (size / in_one, size % in_one);
    let places_wide = PLACES as usize;
    // Writing to a String cannot fail.
    let _ = write!(out, "\"{sign}{whole}.{places:0places_wide$}\"");
}

fn write_time(out: &mut String, seconds: u32) {
    let (year, month, day) = date(seconds / 86_400);
    let (hour, minute, second) = (seconds / 3600 % 24, seconds / 60 % 60, seconds % 60);
    let _ = write!(
        out,
        "\"{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000000Z\""
    );
}

/// The date `days` after 1 January 1970.
fn date(days: u32) -> (u32, u32, u32) {
    // Counted in years that begin on 1 March, so that a leap day is a year's
    // last, from 1 March of the year 0.
    let days = days + 719_468;
    let in_four_centuries = days % 146_097;
    let year = (in_four_centuries - in_four_centuries / 1460 + in_four_centuries / 36_524
        - in_four_centuries / 146_096)
        / 365;
    let in_year = in_four_centuries - (365 * year + year / 4 - year / 100);
    let month = (5 * in_year + 2) / 153;
    let day = in_year - (153 * month + 2) / 5 + 1;
    let (month, next) = if month < 10 {
        (month + 3, 0)
    } else {
        (month - 9, 1)
    };
    (year + days / 146_097 * 400 + next, month, day)
}

pub fn digest(line: &str) -> [u8; 32] {
    Sha256::digest(line.as_bytes()).into()
}

/// The place of the column `name` among the delivered ones.
fn place_of(targets: &[Target], name: &str) -> Option<usize> {
    targets.iter().position(|target| target.name == name)
}

/// The costs a class of lines comes without.
pub struct Unsupplied {
    /// Of the cost among a stored line's columns.
    stored_at: usize,
    rows: Vec<Vec<PlacedCondition>>,
}

/// The columns whose delivered 0 is no cost on such a line.
const UNSUPPLIED_COSTS: [&str; 2] = ["ListCost", "ContractedCost"];

/// A condition whose columns have been looked up in the file; `None` for one
/// the file lacks.
struct PlacedCondition {
    column: Option<usize>,
    test: PlacedTest,
}

enum PlacedTest {
    Equal(PlacedOperand),
    NotEqual(PlacedOperand),
    In(Vec<String>),
    Null,
    NotNull,
}

enum PlacedOperand {
    Value(String),
    Column(Option<usize>),
}

fn text_at<'a>(line: &Delivered<'a>, column: Option<usize>) -> Option<&'a str> {
    line[column?]?.text()
}

impl PlacedCondition {
    fn of(condition: &Condition, targets: &[Target]) -> PlacedCondition {
        let operand = |operand: &Operand| match operand {
            Operand::Value(text) => PlacedOperand::Value(text.clone()),
            Operand::Column(name) => PlacedOperand::Column(place_of(targets, name)),
        };
        PlacedCondition {
            column: place_of(targets, &condition.column),
            test: match &condition.test {
                Test::Equal(with) => PlacedTest::Equal(operand(with)),
                Test::NotEqual(with) => PlacedTest::NotEqual(operand(with)),
                Test::In(texts) => PlacedTest::In(texts.clone()),
                Test::Null => PlacedTest::Null,
                Test::NotNull => PlacedTest::NotNull,
            },
        }
    }

    /// A null meets `null` alone.
    fn holds(&self, line: &Delivered<'_>) -> bool {
        let Some(text) = text_at(line, self.column) else {
            return matches!(self.test, PlacedTest::Null);
        };
        let other = |operand: &PlacedOperand| match operand {
            PlacedOperand::Value(value) => Some(value == text),
            PlacedOperand::Column(column) => text_at(line, *column).map(|other| other == text),
        };
        match &self.test {
            PlacedTest::Equal(with) => other(with) == Some(true),
            PlacedTest::NotEqual(with) => other(with) == Some(false),
            PlacedTest::In(texts) => texts.iter().any(|one| one == text),
            PlacedTest::Null => false,
            PlacedTest::NotNull => true,
        }
    }
}

impl Unsupplied {
    fn all(classes: &[RowClass], targets: &[Target]) -> Vec<Unsupplied> {
        let costs = classes
            .iter()
            .filter(|class| UNSUPPLIED_COSTS.contains(&class.column.as_str()));
        costs
            .filter_map(|class| {
                let placed = |set: &Vec<Condition>| {
                    set.iter()
                        .map(|condition| PlacedCondition::of(condition, targets))
                        .collect()
                };
                Some(Unsupplied {
                    stored_at: stored_at(&class.column)?,
                    rows: class.rows.iter().map(placed).collect(),
                })
            })
            .collect()
    }

    fn meets(&self, line: &Delivered<'_>) -> bool {
        self.rows
            .iter()
            .any(|set| set.iter().all(|condition| condition.holds(line)))
    }
}

/// What a part's lines are made into, beside their digests.
pub struct Maker {
    targets: Vec<Target>,
    unsupplied: Vec<Unsupplied>,
    /// `CommitmentDiscountStatus` among the delivered columns.
    commitment_status: Option<usize>,
    resource: Option<PlacedResource>,
    /// `BillingCurrency`, `BilledCost` and `EffectiveCost` among them.
    currency: Option<usize>,
    billed: Option<usize>,
    effective: Option<usize>,
}

struct PlacedResource {
    resource: Option<usize>,
    /// The columns it is unique within; `None` when it is everywhere.
    within: Option<Vec<Option<usize>>>,
    /// `ServiceProviderName` among a stored line's columns.
    provider: usize,
}

/// One line as it is stored.
#[derive(Debug, Default, PartialEq)]
pub struct Stored<'a> {
    /// One value for each column of the stored version.
    pub columns: Vec<Option<Value<'a>>>,
    pub extensions: Vec<(&'a str, &'a str)>,
    pub resource_key: Option<String>,
}

impl Maker {
    pub fn new(
        targets: Vec<Target>,
        unsupplied: &[RowClass],
        resource_id: Option<&ResourceId>,
    ) -> Maker {
        let place = |name| place_of(&targets, name);
        let resource = resource_id.and_then(|resource_id| {
            Some(PlacedResource {
                resource: place("ResourceId"),
                within: match resource_id {
                    ResourceId::Unique => None,
                    ResourceId::Within(names) => {
                        Some(names.iter().map(|name| place(name)).collect())
                    }
                },
                provider: stored_at("ServiceProviderName")?,
            })
        });
        Maker {
            unsupplied: Unsupplied::all(unsupplied, &targets),
            commitment_status: place("CommitmentDiscountStatus"),
            resource,
            currency: place(CURRENCY),
            billed: place("BilledCost"),
            effective: place("EffectiveCost"),
            targets,
        }
    }

    pub fn targets(&self) -> &[Target] {
        &self.targets
    }

    /// Fills `stored` from `line`.
    pub fn store<'a>(&'a self, line: &Delivered<'a>, stored: &mut Stored<'a>) {
        let columns = focus::columns(super::columns::STORED_VERSION, Dataset::CostAndUsage);
        stored.columns.clear();
        stored.columns.resize(columns.len(), None);
        stored.extensions.clear();
        for (target, value) in self.targets.iter().zip(line) {
            let (column, extension) = match target.goes {
                Goes::Column(at) => (Some(at), false),
                Goes::Extension => (None, true),
                Goes::Both(at) => (Some(at), true),
            };
            if let Some(at) = column {
                stored.columns[at] = *value;
            }
            if let (true, Some(text)) = (extension, value.and_then(Value::text)) {
                stored.extensions.push((&target.name, text));
            }
        }
        let is_unused = text_at(line, self.commitment_status) == Some("Unused");
        for cost in &self.unsupplied {
            if !is_unused && cost.meets(line) {
                stored.columns[cost.stored_at] = None;
            }
        }
        stored.resource_key = self.resource_key(line, &stored.columns);
    }

    fn resource_key(&self, line: &Delivered<'_>, stored: &[Option<Value<'_>>]) -> Option<String> {
        let placed = self.resource.as_ref()?;
        let resource = text_at(line, placed.resource).filter(|text| !text.is_empty())?;
        let Some(within) = &placed.within else {
            return Some(resource.to_owned());
        };
        let provider = stored[placed.provider].and_then(Value::text);
        let within = within.iter().map(|column| text_at(line, *column));
        let mut key = String::from("[");
        for part in std::iter::once(provider).chain(within) {
            match part {
                Some(text) => json_text(&mut key, text),
                None => key.push_str("null"),
            }
            key.push(',');
        }
        json_text(&mut key, resource);
        key.push(']');
        Some(key)
    }

    /// Adds `line`'s costs to the sums, if there is room for its currency.
    pub fn add(&self, line: &Delivered<'_>, totals: &mut Totals) -> Result<(), TooMany> {
        let cost = |column: Option<usize>| column.and_then(|at| line[at]?.number()).unwrap_or(0);
        let currency = text_at(line, self.currency).unwrap_or_default();
        totals.add(currency, cost(self.billed), cost(self.effective))
    }
}

pub(super) const CURRENCY: &str = "BillingCurrency";

/// The most currencies of one part, and the most bytes of one's text. They
/// are in memory until the part ends, and then in its one row.
const CURRENCIES: usize = 1000;
const CURRENCY_BYTES: usize = 1000;

/// A currency that is one too many, or too long.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooMany;

/// A part's sums by currency: billed and effective, in units of the 12th
/// place. A currency that is not given is `''`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Totals(pub BTreeMap<String, (i256, i256)>);

impl Totals {
    /// As a part's row holds them.
    pub fn rows(&self) -> Vec<(String, (Int256, Int256))> {
        let stored = |sum: i256| Int256::from_le_bytes(sum.to_le_bytes());
        let rows = self.0.iter().map(|(currency, (billed, effective))| {
            (currency.clone(), (stored(*billed), stored(*effective)))
        });
        rows.collect()
    }

    fn add(&mut self, currency: &str, billed: i128, effective: i128) -> Result<(), TooMany> {
        let add = |sum: &mut (i256, i256)| {
            // A part has too few lines to fill 256 bits.
            sum.0 = sum.0.wrapping_add(i256::from_i128(billed));
            sum.1 = sum.1.wrapping_add(i256::from_i128(effective));
        };
        let is_full = self.0.len() == CURRENCIES;
        match self.0.get_mut(currency) {
            Some(sum) => add(sum),
            None if is_full || currency.len() > CURRENCY_BYTES => {
                return Err(TooMany);
            }
            None => add(self.0.entry(currency.to_owned()).or_default()),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::testing::{
        CHARGED, Column, Written, each_line, file, lines_with, of_the_agent, plan, read, texts,
    };
    use super::*;
    use crate::focus::Version;
    use crate::source::Manifest;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn digests(file: std::fs::File, version: Version) -> Vec<[u8; 32]> {
        let (mut text, mut digests) = (String::new(), Vec::new());
        each_line(file, version, |_, line| {
            write_line(&mut text, line);
            digests.push(digest(&text));
        });
        digests
    }

    fn content_hash(digests: &[[u8; 32]]) -> String {
        hex(&Sha256::digest(digests.concat()))
    }

    /// T5. The files are the cost agent's; the digest of the escaped text
    /// was computed outside both programs.
    #[test]
    fn the_digest_of_a_line() {
        let first = "bd1f196c2f895c91f7e5532b3d7720418d0141199eb64fb46d399022244cac59";
        let of_design = digests(of_the_agent("design2-1.parquet"), Version::V1_5);
        assert_eq!(
            of_design.iter().map(|one| hex(one)).collect::<Vec<_>>(),
            [
                first,
                "3c05b4886401db11085a015b211699324f50e5f95edd250c6a151ae1896dbdf0"
            ]
        );
        assert_eq!(
            content_hash(&of_design),
            "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2"
        );

        let (summary, taken) = read(of_the_agent("push5-1.parquet"), &plan(5));
        assert_eq!(
            hex(&Sha256::digest(&taken.digests)),
            "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e"
        );
        assert_eq!(
            sums(&summary.totals),
            [("USD", "11691500000000", "18891500000000")].map(owned)
        );

        // Money of two places and a time in milliseconds are the same line.
        let others_types = file(&[
            ("binary x_AgentRule (STRING)", texts(&[Some("R1")])),
            (
                "binary ServiceName (STRING)",
                texts(&[Some("Compute Engine")]),
            ),
            (
                "int64 BilledCost (DECIMAL(10,2))",
                Written::Int64(vec![Some(1050)]),
            ),
            (
                "int64 ChargePeriodStart (TIMESTAMP(MILLIS,true))",
                Written::Int64(vec![Some(CHARGED * 1000)]),
            ),
        ]);
        assert_eq!(hex(&digests(others_types, Version::V1_5)[0]), first);

        let escaped = file(&[(
            "binary x_Text (STRING)",
            texts(&[Some("a\"b\\c\td\u{1}e&f\u{2028}g")]),
        )]);
        assert_eq!(
            hex(&digests(escaped, Version::V1_5)[0]),
            "ab4917d3bd7124e2210a65c111aa8434b1c9581af90381060fd51ae876e7e73b"
        );

        // The first day of March after a leap day, and the last second kept.
        let mut text = String::new();
        for (seconds, written) in [
            (0, "1970-01-01T00:00:00"),
            (1_709_164_800, "2024-02-29T00:00:00"),
            (1_709_251_200, "2024-03-01T00:00:00"),
            (1_735_689_599, "2024-12-31T23:59:59"),
            (u32::MAX, "2106-02-07T06:28:15"),
        ] {
            write_line(&mut text, &[Some(Value::Time(seconds))]);
            assert_eq!(text, format!("[\"{written}.000000Z\"]\n"));
        }
    }

    type Sum = (String, String, String);

    fn owned((currency, billed, effective): (&str, &str, &str)) -> Sum {
        (currency.to_owned(), billed.to_owned(), effective.to_owned())
    }

    fn sums(totals: &Totals) -> Vec<Sum> {
        let sums = totals.0.iter().map(|(currency, (billed, effective))| {
            (currency.clone(), billed.to_string(), effective.to_string())
        });
        sums.collect()
    }

    /// T5b. The file's seven lines: USD 10.5 and 10.5, USD -0.25 and null,
    /// EUR 3.25 and -1.25, no currency 7 and 7, EUR null and null, and twice
    /// JPY of 26 whole digits and 1.
    #[test]
    fn the_totals_of_a_part() {
        let (summary, _) = read(of_the_agent("totals7-1.parquet"), &plan(7));
        assert!(summary.faults.is_empty(), "{:?}", summary.faults);
        assert_eq!(
            sums(&summary.totals),
            [
                ("", "7000000000000", "7000000000000"),
                ("EUR", "3250000000000", "-1250000000000"),
                (
                    "JPY",
                    "199999999999999999999999999999999999998",
                    "2000000000000"
                ),
                ("USD", "10250000000000", "10500000000000"),
            ]
            .map(owned)
        );
    }

    fn manifest(unsupplied: serde_json::Value, resource_id: serde_json::Value) -> Manifest {
        let mut body = json!({
            "mapping_version": 1,
            "focus_version": "1.5",
            "datasets": ["CostAndUsage"],
            "sequence_elements": [],
            "unsupplied": unsupplied,
        });
        if !resource_id.is_null() {
            body["resource_id"] = resource_id;
        }
        Manifest::parse(body.to_string().as_bytes()).expect("a manifest")
    }

    /// What is stored of each line in the column `name`, and its resource.
    fn stored(
        file: std::fs::File,
        version: Version,
        manifest: &Manifest,
        name: &str,
    ) -> Vec<(Option<String>, Option<String>)> {
        let at = stored_at(name).expect("a stored column");
        let mut all = Vec::new();
        each_line(file, version, |targets, line| {
            let maker = Maker::new(
                targets.to_vec(),
                &manifest.unsupplied,
                manifest.resource_id.as_ref(),
            );
            let mut stored = Stored::default();
            maker.store(line, &mut stored);
            let value = stored.columns[at].map(|value| match value {
                Value::Text(text) => text.to_owned(),
                Value::Number(number) => number.to_string(),
                Value::Time(seconds) => seconds.to_string(),
            });
            all.push((value, stored.resource_key));
        });
        all
    }

    /// T8.
    #[test]
    fn what_is_made_from_a_line() {
        let in_places = |number: i64| Some(number * 1_000_000_000_000);
        let cost = "int64 ListCost (DECIMAL(18,12))";
        let nothing = json!(null);

        // A provider that writes 0 where it has no list price.
        let list_costs = || {
            lines_with(
                3,
                &[
                    (
                        cost,
                        Written::Int64(vec![in_places(10), in_places(-10), Some(0)]),
                    ),
                    (
                        "binary x_AgentRule (STRING)",
                        texts(&[Some("R1"), Some("R1"), Some("R1c")]),
                    ),
                ],
            )
        };
        let rule = |condition: serde_json::Value| {
            let class = json!([{"column": "ListCost", "rows": [[condition]]}]);
            manifest(class, json!(null))
        };
        let only_r1c = rule(json!({"column": "x_AgentRule", "is": "=", "value": "R1c"}));
        let costs: Vec<Option<String>> = stored(list_costs(), Version::V1_5, &only_r1c, "ListCost")
            .into_iter()
            .map(|(cost, _)| cost)
            .collect();
        assert_eq!(
            costs,
            [
                Some("10000000000000".to_owned()),
                Some("-10000000000000".to_owned()),
                None
            ]
        );
        // The digest is of the 0 that was delivered.
        let by_rule = plan(3).by_manifest(&only_r1c);
        let (_, taken) = read(list_costs(), &by_rule);
        assert_eq!(taken.digests, digests(list_costs(), Version::V1_5).concat());
        let mut text = String::new();
        let mut last = String::new();
        each_line(list_costs(), Version::V1_5, |_, line| {
            write_line(&mut text, line);
            last.clone_from(&text);
        });
        assert_eq!(
            last,
            "[\"2026-11-01T00:00:00.000000Z\",\"2026-11-15T10:00:00.000000Z\",\"0.000000000000\",\"R1c\"]\n"
        );

        // Each condition on a text, on a null, and on a column that is not
        // there: whether the line is meant.
        let with_service = |service: Option<&str>| {
            lines_with(
                1,
                &[
                    (cost, Written::Int64(vec![Some(0)])),
                    ("binary ServiceName (STRING)", texts(&[service])),
                    ("binary x_Same (STRING)", texts(&[Some("a")])),
                    ("binary x_Null (STRING)", texts(&[None])),
                ],
            )
        };
        let on = |is: &str, more: serde_json::Value| {
            let mut condition = json!({"column": "ServiceName", "is": is});
            for (name, value) in more.as_object().expect("an object") {
                condition[name] = value.clone();
            }
            condition
        };
        for (condition, same, other, null) in [
            (on("=", json!({"value": "a"})), true, false, false),
            (on("!=", json!({"value": "a"})), false, true, false),
            (
                on("=", json!({"other_column": "x_Same"})),
                true,
                false,
                false,
            ),
            (
                on("!=", json!({"other_column": "x_Same"})),
                false,
                true,
                false,
            ),
            (
                on("=", json!({"other_column": "x_Null"})),
                false,
                false,
                false,
            ),
            (
                on("!=", json!({"other_column": "x_Null"})),
                false,
                false,
                false,
            ),
            (
                on("!=", json!({"other_column": "x_None"})),
                false,
                false,
                false,
            ),
            (on("in", json!({"values": ["a", "c"]})), true, false, false),
            (on("null", json!({})), false, false, true),
            (on("not null", json!({})), true, true, false),
        ] {
            for (service, meant) in [(Some("a"), same), (Some("b"), other), (None, null)] {
                let found = stored(
                    with_service(service),
                    Version::V1_5,
                    &rule(condition.clone()),
                    "ListCost",
                );
                assert_eq!(found[0].0.is_none(), meant, "{condition} on {service:?}");
            }
        }
        let lacks = |is: &str| {
            let mut condition = json!({"column": "x_None", "is": is});
            if is == "!=" {
                condition["value"] = json!("a");
            }
            let found = stored(
                with_service(None),
                Version::V1_5,
                &rule(condition),
                "ListCost",
            );
            found[0].0.is_none()
        };
        assert_eq!(["null", "not null", "!="].map(lacks), [true, false, false]);

        // What is left of a commitment costs what it costs.
        let unused = lines_with(
            2,
            &[
                (cost, Written::Int64(vec![Some(0), Some(0)])),
                (
                    "binary CommitmentDiscountStatus (STRING)",
                    texts(&[Some("Unused"), Some("Used")]),
                ),
            ],
        );
        let always = rule(json!({"column": "ServiceName", "is": "null"}));
        let costs = stored(unused, Version::V1_5, &always, "ListCost");
        assert_eq!([&costs[0].0, &costs[1].0], [&Some("0".to_owned()), &None]);

        // The key of a line's resource.
        let resources = |declared: &[Column<'_>]| {
            lines_with(
                3,
                &[
                    declared,
                    &[
                        (
                            "binary ResourceId (STRING)",
                            texts(&[Some("db-prod"), None, Some("")]),
                        ),
                        (
                            "binary SubAccountId (STRING)",
                            texts(&[Some("proj-1"), Some("proj-1"), Some("proj-1")]),
                        ),
                        ("binary RegionId (STRING)", texts(&[None, None, None])),
                    ],
                ]
                .concat(),
            )
        };
        let named = |name: &'static str, provider: &str| -> Column<'static> {
            (name, texts(&[Some(provider); 3]))
        };
        let service_provider = || named("binary ServiceProviderName (STRING)", "gcp");
        let provider = || named("binary ProviderName (STRING)", "gcp old");
        let unique = json!({"unique": true});
        let in_two = json!({"within": ["SubAccountId", "RegionId"]});
        for (version, providers, resource_id, key) in [
            (
                Version::V1_5,
                vec![service_provider()],
                unique.clone(),
                Some("db-prod"),
            ),
            (
                Version::V1_5,
                vec![service_provider()],
                in_two.clone(),
                Some(r#"["gcp","proj-1",null,"db-prod"]"#),
            ),
            (
                Version::V1_5,
                vec![],
                in_two.clone(),
                Some(r#"[null,"proj-1",null,"db-prod"]"#),
            ),
            (Version::V1_5, vec![service_provider()], nothing, None),
            (
                Version::V1_2,
                vec![provider()],
                in_two.clone(),
                Some(r#"["gcp old","proj-1",null,"db-prod"]"#),
            ),
            (
                Version::V1_3,
                vec![provider(), service_provider()],
                in_two,
                Some(r#"["gcp","proj-1",null,"db-prod"]"#),
            ),
        ] {
            let manifest = manifest(json!([]), resource_id.clone());
            let found = stored(
                resources(&providers),
                version,
                &manifest,
                "ServiceProviderName",
            );
            let keys: Vec<Option<&str>> = found.iter().map(|(_, key)| key.as_deref()).collect();
            assert_eq!(keys, [key, None, None], "{version:?}, {resource_id}");
        }
    }
}
