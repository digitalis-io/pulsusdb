//! The two sums of a delivery's lines, by currency.

use std::collections::BTreeMap;
use std::fmt::{Display, Write};

use arrow_buffer::i256;
use clickhouse::types::Int256;

/// The decimal places a stored number has.
pub const PLACES: u32 = 12;

/// One sum of a currency: its name in the interface, and the column whose
/// values it adds up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sum {
    pub name: &'static str,
    pub column: &'static str,
}

/// Two sums for each currency, in units of the 12th place. A currency that
/// is not given is `''`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Totals(pub BTreeMap<String, [i256; 2]>);

/// The sums of one currency as a part's row holds them.
pub type TotalsRow = (String, (Int256, Int256));

impl Totals {
    pub fn has(&self, currency: &str) -> bool {
        self.0.contains_key(currency)
    }

    /// Adds to both sums of `currency`. A delivery has too few lines to fill
    /// 256 bits.
    pub fn add(&mut self, currency: &str, amounts: [i256; 2]) {
        let add = |sums: &mut [i256; 2]| {
            for (sum, amount) in sums.iter_mut().zip(amounts) {
                *sum = sum.wrapping_add(amount);
            }
        };
        match self.0.get_mut(currency) {
            Some(sums) => add(sums),
            None => add(self.0.entry(currency.to_owned()).or_default()),
        }
    }

    pub fn rows(&self) -> Vec<TotalsRow> {
        let stored = |sum: i256| Int256::from_le_bytes(sum.to_le_bytes());
        let rows = self.0.iter();
        rows.map(|(currency, [first, second])| {
            (currency.clone(), (stored(*first), stored(*second)))
        })
        .collect()
    }

    pub fn add_rows(&mut self, rows: &[TotalsRow]) {
        let sum = |stored: &Int256| i256::from_le_bytes(stored.to_le_bytes());
        for (currency, (first, second)) in rows {
            self.add(currency, [sum(first), sum(second)]);
        }
    }

    /// For each currency its sums by name, each with 12 decimal places.
    pub fn shown(&self, sums: &[Sum; 2]) -> BTreeMap<String, BTreeMap<&'static str, String>> {
        let of_currency = |totals: &[i256; 2]| {
            let named = sums.iter().zip(totals);
            named.map(|(sum, total)| (sum.name, text(*total))).collect()
        };
        let currencies = self.0.iter();
        currencies
            .map(|(currency, totals)| (currency.clone(), of_currency(totals)))
            .collect()
    }
}

fn text(sum: i256) -> String {
    let in_one = i256::from_i128(10_i128.pow(PLACES));
    let (whole, places) = (sum.wrapping_div(in_one), sum.wrapping_rem(in_one));
    let mut out = String::new();
    write_amount(
        &mut out,
        sum.is_negative(),
        whole.wrapping_abs(),
        places.wrapping_abs().as_i128(),
    );
    out
}

/// A number with 12 decimal places, from the sizes of its whole part and of
/// its places.
pub fn write_amount(
    out: &mut String,
    is_negative: bool,
    whole: impl Display,
    places: impl Display,
) {
    let sign = if is_negative { "-" } else { "" };
    let places_wide = PLACES as usize;
    // Writing to a String cannot fail.
    let _ = write!(out, "{sign}{whole}.{places:0>places_wide$}");
}
