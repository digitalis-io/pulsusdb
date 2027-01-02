//! The amounts of a row: how many kilograms each is, and of which total on
//! all scopes it is part. What a cloud calls its total is never stored as an
//! amount, so nothing is counted twice.

use std::cmp::Ordering;

use serde_json::value::RawValue;

use crate::checks::{
    AMOUNT_TWICE, Check, NOT_NULL, ONE_GAS, ONE_SCOPE, TOO_LARGE, UNKNOWN_FIELD, VALUE,
};
use crate::record::{cut, fields_of, is_given, text_in};

/// On every basis of the manifest.
pub const BOTH: &str = "both";
/// Direct emissions, which are the same on every basis.
pub const NOT_APPLICABLE: &str = "not_applicable";
/// The cloud does not say on which basis.
pub const NOT_STATED: &str = "not_stated";

/// The one thing that is measured.
pub(crate) const MEASURE: &str = "emissions";
const TOTAL: &str = "total";
const SCOPES: [&str; 4] = ["1", "2", "3", TOTAL];
/// The scope of what a total has beside the scopes that are given.
pub(crate) const NOT_SPLIT: &str = "not_split";

/// Each unit: its name, the gas it is of, and its kilograms as a power of
/// ten.
const UNITS: [(&str, &str, i32); 4] = [
    ("kgCO2e", "CO2e", 0),
    ("tCO2e", "CO2e", 3),
    ("kgCO2", "CO2", 0),
    ("tCO2", "CO2", 3),
];

/// Kilograms in units of their twelfth place.
pub type Kilograms = i128;

/// The places after the point that are kept.
const PLACES: i32 = 12;
/// The digits that are kept: 26 whole ones and the places.
const DIGITS: usize = 38;
const LONGEST_VALUE: usize = 64;

/// Whether a column holds it.
fn fits(kilograms: Kilograms) -> bool {
    kilograms.unsigned_abs() < 10_u128.pow(DIGITS as u32)
}

/// `value` times 10^`power`, rounded once, half to even.
fn kilograms(value: &str, power: i32) -> Result<Kilograms, Check> {
    let (is_negative, digits, scale) = decimal(value).ok_or(VALUE)?;
    let shift = scale + power + PLACES;
    let places = shift.unsigned_abs() as usize;
    let (kept, cut_off) = match shift >= 0 {
        true => (format!("{digits}{}", "0".repeat(places)), String::new()),
        false => {
            let mut digits = format!("{digits:0>places$}");
            let cut_off = digits.split_off(digits.len() - places);
            (digits, cut_off)
        }
    };
    let kept: Kilograms = match kept.trim_start_matches('0') {
        "" => 0,
        kept if kept.len() > DIGITS => return Err(TOO_LARGE),
        kept => kept.parse().map_err(|_| TOO_LARGE)?,
    };
    // Of one length, digits are in the order of their numbers.
    let half = format!("{:0<width$}", "5", width = cut_off.len());
    let goes_up = match cut_off.cmp(&half) {
        Ordering::Less => false,
        Ordering::Equal => kept % 2 == 1,
        Ordering::Greater => true,
    };
    let size = kept + Kilograms::from(goes_up);
    match fits(size) {
        true if is_negative => Ok(-size),
        true => Ok(size),
        false => Err(TOO_LARGE),
    }
}

/// A number such as `-1.5e-3`: whether it is negative, its digits, and the
/// power of ten they are to be multiplied by.
fn decimal(value: &str) -> Option<(bool, String, i32)> {
    if value.len() > LONGEST_VALUE {
        return None;
    }
    let (number, exponent) = match value.split_once('e') {
        Some((number, exponent)) => (number, exponent_of(exponent)?),
        None => (value, 0),
    };
    let size = number.strip_prefix('-');
    let (whole, places) = match size.unwrap_or(number).split_once('.') {
        Some((_, "")) => return None,
        Some(split) => split,
        None => (size.unwrap_or(number), ""),
    };
    let digits = format!("{whole}{places}");
    let is_number = !whole.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit());
    is_number.then(|| (size.is_some(), digits, exponent - places.len() as i32))
}

/// From -100 to 100.
fn exponent_of(text: &str) -> Option<i32> {
    let number: i32 = text.parse().ok()?;
    let is_plain = !text.starts_with('+');
    (is_plain && (-100..=100).contains(&number)).then_some(number)
}

// --- What is stored of a row's amounts ---

/// Where a cloud puts the three scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopesIn {
    /// All of them stand in one row.
    OneRow,
    /// Each has a row of its own.
    Rows,
}

/// What a manifest says of the amounts of its rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publishes {
    /// The bases that the source has figures on.
    pub bases: Vec<String>,
    pub scopes_in: ScopesIn,
}

/// One amount as it was sent. A field with a fault has no value here.
#[derive(Debug, Default)]
struct SentAmount {
    scope: Option<&'static str>,
    basis: Option<String>,
    kilograms: Option<Kilograms>,
    gas: Option<&'static str>,
}

/// One amount without a fault.
#[derive(Debug)]
struct Amount {
    scope: &'static str,
    basis: String,
    kilograms: Kilograms,
}

/// One amount as it is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredAmount {
    pub scope: &'static str,
    pub basis: String,
    pub kilograms: Kilograms,
    /// The bases whose total on all scopes it is part of.
    pub total_on: Vec<String>,
}

/// What a row's amounts become.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowAmounts {
    pub gas: &'static str,
    /// That of the first amount: of all of them, when each scope has a row of
    /// its own.
    pub scope: &'static str,
    pub stored: Vec<StoredAmount>,
    /// By basis, the cloud's total less the three scopes, where that is not 0.
    pub total_differences: Vec<(String, Kilograms)>,
    /// The field as it was sent.
    pub sent: String,
}

/// Takes each fault, with the path of its field.
pub(crate) type OnFault<'a> = &'a mut dyn FnMut(String, Check);

impl Publishes {
    /// The row's amounts as they are stored. When there is a fault, the one
    /// scope that all of them are of, if that is known.
    pub(crate) fn read(
        &self,
        field: &RawValue,
        fault: OnFault<'_>,
    ) -> Result<RowAmounts, Option<&'static str>> {
        let items: Option<Vec<&RawValue>> = serde_json::from_str(field.get()).ok();
        let Some(items) = items.filter(|items| !items.is_empty()) else {
            fault("amounts".to_owned(), VALUE);
            return Err(None);
        };
        let mut is_good = true;
        let mut note = |path: String, check| {
            is_good = false;
            fault(path, check);
        };
        let mut sent: Vec<SentAmount> = Vec::with_capacity(items.len());
        for (i, item) in items.into_iter().enumerate() {
            let path = format!("amounts[{i}]");
            let amount = self.amount(item, &path, &mut note);
            self.check_beside(&amount, &sent, &path, &mut note);
            sent.push(amount);
        }
        let first = &sent[0];
        let (gas, scope) = (first.gas, first.scope);
        // One that no row may have tells nothing of the order of the rows.
        let one_scope = scope
            .filter(|scope| *scope != TOTAL)
            .filter(|_| sent.iter().all(|amount| amount.scope == scope));
        let amounts: Option<Vec<Amount>> = sent.into_iter().map(SentAmount::complete).collect();
        let (Some(amounts), Some(gas), Some(scope), true) = (amounts, gas, scope, is_good) else {
            return Err(one_scope);
        };
        let Some((stored, total_differences)) = self.in_totals(&amounts) else {
            fault("amounts".to_owned(), TOO_LARGE);
            return Err(one_scope);
        };
        Ok(RowAmounts {
            gas,
            scope,
            stored,
            total_differences,
            sent: field.get().to_owned(),
        })
    }

    /// The amount that stands at `path`.
    fn amount(&self, item: &RawValue, path: &str, fault: OnFault<'_>) -> SentAmount {
        const NAMES: [&str; 5] = ["measure", "scope", "basis", "value", "unit"];
        let Some(fields) = fields_of(item.get()) else {
            fault(path.to_owned(), VALUE);
            return SentAmount::default();
        };
        for (name, _) in &fields {
            if !NAMES.contains(&name.as_str()) {
                fault(format!("{path}.{}", cut(name)), UNKNOWN_FIELD);
            }
        }
        let read = |name: &str| {
            let sent = fields.iter().find(|(sent, _)| sent == name);
            let sent = sent
                .map(|(_, value)| *value)
                .filter(|value| is_given(value));
            let found = match sent {
                Some(sent) => text_in(sent).ok_or(VALUE),
                None => Err(NOT_NULL),
            };
            found.map_err(|check| (name.to_owned(), check))
        };
        /// The one of `known` whose name was sent.
        fn one_of<Known>(
            sent: Result<String, (String, Check)>,
            field: &str,
            find: impl FnOnce(&str) -> Option<Known>,
        ) -> Result<Known, (String, Check)> {
            sent.and_then(|sent| find(&sent).ok_or_else(|| (field.to_owned(), VALUE)))
        }
        let scope_named = |name: &str| SCOPES.into_iter().find(|scope| *scope == name);
        let unit_named = |name: &str| UNITS.into_iter().find(|unit| unit.0 == name);
        let basis_named = |name: &str| self.is_basis(name).then(|| name.to_owned());
        let measure = one_of(read("measure"), "measure", |name| {
            (name == MEASURE).then_some(())
        });
        let scope = one_of(read("scope"), "scope", scope_named);
        let basis = one_of(read("basis"), "basis", basis_named);
        let unit = one_of(read("unit"), "unit", unit_named);
        // Without a unit, the value has still to be a number.
        let power = unit.as_ref().map_or(0, |unit| unit.2);
        let value = read("value").and_then(|value| {
            kilograms(&value, power).map_err(|check| ("value".to_owned(), check))
        });
        let mut told = |(name, check)| fault(format!("{path}.{name}"), check);
        measure.map_err(&mut told).ok();
        SentAmount {
            scope: scope.map_err(&mut told).ok(),
            basis: basis.map_err(&mut told).ok(),
            kilograms: value.map_err(&mut told).ok(),
            gas: unit.map_err(&mut told).ok().map(|unit| unit.1),
        }
    }

    fn is_basis(&self, name: &str) -> bool {
        [BOTH, NOT_APPLICABLE, NOT_STATED].contains(&name)
            || self.bases.iter().any(|basis| basis == name)
    }

    /// What `amount`, at `path`, has to be beside those before it. Each check
    /// asks only for the fields it is about.
    fn check_beside(
        &self,
        amount: &SentAmount,
        before: &[SentAmount],
        path: &str,
        fault: OnFault<'_>,
    ) {
        if before.iter().any(|other| covers_again(amount, other)) {
            fault(path.to_owned(), AMOUNT_TWICE);
        }
        let first_gas = before.iter().find_map(|other| other.gas);
        if differ(amount.gas, first_gas) {
            fault(format!("{path}.unit"), ONE_GAS);
        }
        let first_scope = before.iter().find_map(|other| other.scope);
        let is_one_of_many = amount.scope == Some(TOTAL) || differ(amount.scope, first_scope);
        if self.scopes_in == ScopesIn::Rows && is_one_of_many {
            fault(format!("{path}.scope"), ONE_SCOPE);
        }
    }

    /// The amounts with the totals they are part of, and the differences.
    /// `None` when a number grows too large.
    fn in_totals(&self, sent: &[Amount]) -> Option<(Vec<StoredAmount>, Differences)> {
        let (totals, scopes): (Vec<&Amount>, Vec<&Amount>) =
            sent.iter().partition(|amount| amount.scope == TOTAL);
        let as_given = scopes.iter().map(|amount| StoredAmount {
            scope: amount.scope,
            basis: amount.basis.clone(),
            kilograms: amount.kilograms,
            total_on: Vec::new(),
        });
        let mut stored: Vec<StoredAmount> = as_given.collect();
        let mut rests = Vec::new();
        let mut differences = Vec::new();
        let is_direct = sent.iter().all(|amount| amount.basis == NOT_APPLICABLE);
        for basis in &self.bases {
            let covering = || scopes.iter().filter(|amount| amount.covers(basis));
            let sum = covering().try_fold(0, |sum: Kilograms, amount| {
                sum.checked_add(amount.kilograms)
            })?;
            let has_all = covering().count() == 3;
            let total = totals.iter().find(|total| total.covers(basis));
            let is_whole =
                has_all || total.is_some() || is_direct || self.scopes_in == ScopesIn::Rows;
            if is_whole {
                for (amount, stored) in scopes.iter().zip(&mut stored) {
                    if amount.covers(basis) {
                        stored.total_on.push(basis.clone());
                    }
                }
            }
            let Some(total) = total else { continue };
            let rest = total
                .kilograms
                .checked_sub(sum)
                .filter(|rest| fits(*rest))?;
            match has_all {
                true if rest == 0 => {}
                true => differences.push((basis.clone(), rest)),
                false => rests.push(StoredAmount {
                    scope: NOT_SPLIT,
                    basis: basis.clone(),
                    kilograms: rest,
                    total_on: vec![basis.clone()],
                }),
            }
        }
        let not_stated = totals.iter().filter(|total| total.basis == NOT_STATED);
        rests.extend(not_stated.map(|total| StoredAmount {
            scope: NOT_SPLIT,
            basis: total.basis.clone(),
            kilograms: total.kilograms,
            total_on: Vec::new(),
        }));
        stored.extend(rests);
        Some((stored, differences))
    }
}

/// By basis, the cloud's total less its three scopes, where that is not 0.
type Differences = Vec<(String, Kilograms)>;

impl SentAmount {
    fn complete(self) -> Option<Amount> {
        Some(Amount {
            scope: self.scope?,
            basis: self.basis?,
            kilograms: self.kilograms?,
        })
    }
}

impl Amount {
    fn covers(&self, basis: &str) -> bool {
        self.basis == basis || is_on_all(&self.basis)
    }
}

/// Whether an amount on `basis` is on every basis of the manifest.
fn is_on_all(basis: &str) -> bool {
    [BOTH, NOT_APPLICABLE].contains(&basis)
}

/// Whether both are known, and are not the same.
fn differ(one: Option<&str>, other: Option<&str>) -> bool {
    one.zip(other).is_some_and(|(one, other)| one != other)
}

/// Whether two amounts are of one scope on one basis.
fn covers_again(one: &SentAmount, other: &SentAmount) -> bool {
    let (Some(basis), Some(other_basis)) = (&one.basis, &other.basis) else {
        return false;
    };
    let are_stated = basis != NOT_STATED && other_basis != NOT_STATED;
    let share_one = are_stated && (is_on_all(basis) || is_on_all(other_basis));
    one.scope.is_some() && one.scope == other.scope && (basis == other_basis || share_one)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A number of kilograms in units of their twelfth place.
    fn kg(text: &str) -> Kilograms {
        let (whole, places) = text.split_once('.').unwrap_or((text, ""));
        format!("{whole}{places:0<12}").parse().expect("a number")
    }

    /// T4.
    #[test]
    fn kilograms_of_a_value() {
        let of = |value: &str, unit: &str| {
            let unit = UNITS.iter().find(|known| known.0 == unit).expect("a unit");
            kilograms(value, unit.2)
        };
        for (value, unit, expected) in [
            ("0.029", "tCO2e", kg("29")),
            ("1.5e-3", "kgCO2e", kg("0.0015")),
            ("0.0000000000005", "kgCO2e", 0),
            ("0.0000000000015", "kgCO2e", 2),
            ("0.00000000000050001", "kgCO2e", 1),
            ("0.0000000000014999", "kgCO2e", 1),
            ("-0.0000000000015", "kgCO2e", -2),
            // Rounded after the tonnes are kilograms, and only then.
            ("0.0000000000000025", "tCO2e", 2),
            ("0.0000000000004", "tCO2e", 400),
            ("-0.5", "kgCO2e", -kg("0.5")),
            ("-0", "kgCO2e", 0),
            ("007", "kgCO2", kg("7")),
            ("0.002", "tCO2", kg("2")),
            ("1e-100", "kgCO2e", 0),
            ("0e100", "kgCO2e", 0),
            (
                "99999999999999999999999999",
                "kgCO2e",
                kg("99999999999999999999999999"),
            ),
            (
                "99999999999999999999999",
                "tCO2e",
                kg("99999999999999999999999000"),
            ),
        ] {
            assert_eq!(of(value, unit), Ok(expected), "{value} {unit}");
        }
        for (value, unit) in [
            ("1e26", "kgCO2e"),
            ("1e23", "tCO2e"),
            ("1e100", "tCO2"),
            ("99999999999999999999999999.9999999999999", "kgCO2e"),
        ] {
            assert_eq!(of(value, unit), Err("too_large"), "{value} {unit}");
        }
        let long = "1".repeat(65);
        for value in [
            "", "-", ".5", "5.", "+5", "1e", "1e1.5", "1e101", "1e-101", "1E5", "1,5", " 1", "NaN",
            "--1", "1e--1", "1e+1", &long,
        ] {
            assert_eq!(of(value, "kgCO2e"), Err("value"), "{value}");
        }
        let sum: Kilograms = ["0.1", "0.2", "0.3"]
            .iter()
            .map(|value| of(value, "kgCO2e").expect("a number"))
            .sum();
        assert_eq!(sum, kg("0.6"));
    }

    /// What a row of `amounts` becomes: each stored amount as `scope basis kg
    /// [the bases whose total it is in]`, then the differences; or its faults.
    fn stored(publishes: &Publishes, amounts: &str) -> Result<Vec<String>, Vec<String>> {
        let field = RawValue::from_string(amounts.to_owned()).expect("JSON");
        let mut faults = Vec::new();
        let read = publishes.read(&field, &mut |path, check| {
            faults.push(format!("{path} {check}"));
        });
        let Ok(read) = read else {
            return Err(faults);
        };
        assert_eq!(read.sent, amounts);
        let of_amount = |amount: &StoredAmount| {
            let (scope, basis) = (amount.scope, &amount.basis);
            let on = amount.total_on.join(",");
            format!("{scope} {basis} {} [{on}]", shown(amount.kilograms))
        };
        let difference = |(basis, kilograms): &(String, Kilograms)| {
            format!("difference {basis} {}", shown(*kilograms))
        };
        let differences = read.total_differences.iter().map(difference);
        Ok(read
            .stored
            .iter()
            .map(of_amount)
            .chain(differences)
            .collect())
    }

    fn shown(kilograms: Kilograms) -> String {
        let one = 10_i128.pow(12);
        match kilograms % one {
            0 => (kilograms / one).to_string(),
            places => {
                let text = format!("{}.{places:012}", kilograms / one);
                text.trim_end_matches('0').to_owned()
            }
        }
    }

    /// Of `scope basis value` each.
    fn sent(amounts: &[[&str; 3]]) -> String {
        in_unit(amounts, "kgCO2e")
    }

    fn in_unit(amounts: &[[&str; 3]], unit: &str) -> String {
        let item = |[scope, basis, value]: &[&str; 3]| {
            format!(
                r#"{{"measure":"emissions","scope":"{scope}","basis":"{basis}","value":"{value}","unit":"{unit}"}}"#
            )
        };
        let items: Vec<String> = amounts.iter().map(item).collect();
        format!("[{}]", items.join(",  "))
    }

    fn publishes(bases: &[&str], scopes_in: ScopesIn) -> Publishes {
        Publishes {
            bases: bases.iter().map(|name| (*name).to_owned()).collect(),
            scopes_in,
        }
    }

    /// T5.
    #[test]
    fn each_basis_of_a_row() {
        let google = publishes(&["location", "market"], ScopesIn::OneRow);
        let s5 = |total| {
            sent(&[
                ["1", "both", "1"],
                ["2", "market", "10"],
                ["3", "both", "9"],
                ["total", "market", total],
            ])
        };
        for (total, difference) in [
            ("20", None),
            ("21", Some("difference market 1")),
            ("19", Some("difference market -1")),
        ] {
            let amounts = [
                "1 both 1 [market]",
                "2 market 10 [market]",
                "3 both 9 [market]",
            ];
            let expected = amounts.into_iter().chain(difference).map(str::to_owned);
            let found = stored(&google, &s5(total));
            assert_eq!(found, Ok(expected.collect()), "S5, total {total}");
        }
        for (ctx, amounts, expected) in [
            (
                "B1's third line",
                sent(&[
                    ["1", "both", "2"],
                    ["2", "location", "100"],
                    ["2", "market", "20"],
                    ["3", "both", "38"],
                    ["total", "location", "140"],
                    ["total", "market", "60"],
                ]),
                &[
                    "1 both 2 [location,market]",
                    "2 location 100 [location]",
                    "2 market 20 [market]",
                    "3 both 38 [location,market]",
                ][..],
            ),
            (
                "S13",
                sent(&[["1", "both", "5"], ["total", "location", "90"]]),
                &["1 both 5 [location]", "not_split location 85 [location]"],
            ),
            (
                "S13 with a scope above the total",
                sent(&[["1", "both", "95"], ["total", "location", "90"]]),
                &["1 both 95 [location]", "not_split location -5 [location]"],
            ),
            (
                "S4",
                sent(&[["total", "location", "90"]]),
                &["not_split location 90 [location]"],
            ),
            (
                "B12",
                sent(&[["1", "not_applicable", "5"]]),
                &["1 not_applicable 5 [location,market]"],
            ),
            (
                "scope 1 alone",
                sent(&[["1", "both", "5"]]),
                &["1 both 5 []"],
            ),
            (
                "direct emissions beside another basis, without scope 3",
                sent(&[["1", "not_applicable", "5"], ["2", "market", "3"]]),
                &["1 not_applicable 5 []", "2 market 3 []"],
            ),
            (
                "B11",
                sent(&[["total", "not_stated", "5"]]),
                &["not_split not_stated 5 []"],
            ),
            (
                "scope 1 and a total without a stated basis",
                sent(&[["1", "not_stated", "2"], ["total", "not_stated", "10"]]),
                &["1 not_stated 2 []", "not_split not_stated 8 []"],
            ),
            (
                "the same beside a total on location",
                sent(&[
                    ["1", "both", "1"],
                    ["total", "location", "9"],
                    ["2", "not_stated", "4"],
                    ["total", "not_stated", "10"],
                ]),
                &[
                    "1 both 1 [location]",
                    "2 not_stated 4 []",
                    "not_split location 8 [location]",
                    "not_split not_stated 6 []",
                ],
            ),
            (
                "all scopes and a total without a stated basis",
                sent(&[
                    ["1", "not_stated", "2"],
                    ["2", "not_stated", "3"],
                    ["3", "not_stated", "5"],
                    ["total", "not_stated", "10"],
                ]),
                &[
                    "1 not_stated 2 []",
                    "2 not_stated 3 []",
                    "3 not_stated 5 []",
                ],
            ),
            (
                "tCO2 alone",
                in_unit(&[["total", "location", "0.002"]], "tCO2"),
                &["not_split location 2 [location]"],
            ),
        ] {
            let expected = expected.iter().map(|text| (*text).to_owned());
            assert_eq!(stored(&google, &amounts), Ok(expected.collect()), "{ctx}");
        }
        let azure = publishes(&["market"], ScopesIn::Rows);
        let found = stored(&azure, &sent(&[["1", "both", "0.5"]]));
        assert_eq!(found, Ok(vec!["1 both 0.5 [market]".to_owned()]), "Azure");

        let twice = sent(&[["1", "both", "5"], ["1", "location", "5"]]);
        let fault = vec!["amounts[1] amount_twice".to_owned()];
        assert_eq!(stored(&google, &twice), Err(fault));
        let most = "99999999999999999999999999";
        let large = sent(&[
            ["1", "both", most],
            ["3", "both", most],
            ["total", "market", "-1"],
        ]);
        let fault = vec!["amounts too_large".to_owned()];
        assert_eq!(stored(&google, &large), Err(fault));

        // B1's file: 80 + 20 + 140 kg on location, 20 + 12 + 60 on market.
        let mut sums = [0, 0];
        for [one, two_location, two_market, three, location, market] in [
            ["2", "60", "0", "18", "80", "20"],
            ["1", "10", "2", "9", "20", "12"],
            ["2", "100", "20", "38", "140", "60"],
        ] {
            let amounts = sent(&[
                ["1", "both", one],
                ["2", "location", two_location],
                ["2", "market", two_market],
                ["3", "both", three],
                ["total", "location", location],
                ["total", "market", market],
            ]);
            let field = RawValue::from_string(amounts).expect("JSON");
            let read = google.read(&field, &mut |path, check| panic!("{path} {check}"));
            let read = read.expect("amounts");
            assert_eq!(read.gas, "CO2e");
            assert_eq!(read.total_differences, []);
            for (sum, basis) in sums.iter_mut().zip(&google.bases) {
                let on_it = read
                    .stored
                    .iter()
                    .filter(|one| one.total_on.contains(basis));
                *sum += on_it.map(|amount| amount.kilograms).sum::<Kilograms>();
            }
        }
        assert_eq!(sums, [kg("240"), kg("92")]);
    }
}
