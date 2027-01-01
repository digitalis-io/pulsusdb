//! Money: whole numbers of a unit's 10⁻¹², and the one place that prints
//! them.

/// The decimals of a unit.
const DECIMALS: usize = 12;

const USUAL_DECIMALS: usize = 2;

/// The currencies with other decimals than the usual ones.
static OTHER_DECIMALS: &[(usize, &[&str])] = &[
    (
        0,
        &[
            "BIF", "CLP", "DJF", "GNF", "ISK", "JPY", "KMF", "KRW", "PYG", "RWF", "UGX", "UYI",
            "VND", "VUV", "XAF", "XOF", "XPF",
        ],
    ),
    (3, &["BHD", "IQD", "JOD", "KWD", "LYD", "OMR", "TND"]),
    (4, &["CLF", "UYW"]),
];

/// The number of units that `text`, a decimal number with at most twelve
/// decimals, names; `None` for one that does not fit.
pub fn units(text: &str) -> Option<i128> {
    let (whole, decimals) = text.split_once('.').unwrap_or((text, ""));
    if decimals.len() > DECIMALS {
        return None;
    }
    format!("{whole}{decimals:0<DECIMALS$}").parse().ok()
}

/// `units` as an amount in `currency`, rounded once, half to even.
pub fn print(units: i128, currency: &str) -> String {
    let decimals = decimals_of(currency).unwrap_or_else(|| {
        let decimals = format!("{:0DECIMALS$}", units.unsigned_abs() % ten_to(DECIMALS));
        decimals.trim_end_matches('0').len().max(USUAL_DECIMALS)
    });
    let step = ten_to(DECIMALS - decimals);
    let units_left = units.unsigned_abs() % step;
    let mut amount = units.unsigned_abs() / step;
    if units_left * 2 > step || (units_left * 2 == step && amount % 2 == 1) {
        amount += 1;
    }
    let sign = if units < 0 && amount > 0 { "-" } else { "" };
    let (whole, rest) = (amount / ten_to(decimals), amount % ten_to(decimals));
    match decimals {
        0 => format!("{sign}{whole}"),
        _ => format!("{sign}{whole}.{rest:0decimals$}"),
    }
}

/// The decimals that a currency is printed with; `None` for a text that is no
/// currency's code: as many as the amount has, and at least the usual ones.
fn decimals_of(currency: &str) -> Option<usize> {
    let is_code = currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_uppercase());
    let listed = || {
        OTHER_DECIMALS
            .iter()
            .find(|(_, currencies)| currencies.contains(&currency))
    };
    is_code.then(|| listed().map_or(USUAL_DECIMALS, |(decimals, _)| *decimals))
}

fn ten_to(exponent: usize) -> u128 {
    10_u128.pow(exponent as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T6.
    #[test]
    fn money_as_printed() {
        let mut cases = vec![
            ("330.012", "GBP", "330.01"),
            ("0.005", "GBP", "0.00"),
            ("0.015", "GBP", "0.02"),
            ("-0.004", "GBP", "0.00"),
            ("-0.005", "GBP", "0.00"),
            ("-0.015", "GBP", "-0.02"),
            ("-20", "GBP", "-20.00"),
            ("1234", "JPY", "1234"),
            ("0.5", "JPY", "0"),
            ("1.5", "JPY", "2"),
            ("1.234", "BHD", "1.234"),
            ("1.23455", "CLF", "1.2346"),
            ("12.5", "CREDITS", "12.50"),
            ("12.3456", "CREDITS", "12.3456"),
            (
                "170141183460469231731687303.715884105727",
                "GBP",
                "170141183460469231731687303.72",
            ),
            (
                "-170141183460469231731687303.715884105728",
                "GBP",
                "-170141183460469231731687303.72",
            ),
            (
                "-170141183460469231731687303.715884105728",
                "CREDITS",
                "-170141183460469231731687303.715884105728",
            ),
        ];
        let by_decimals = [
            (
                "1.123456",
                "BIF CLP DJF GNF ISK JPY KMF KRW PYG RWF UGX UYI VND VUV XAF XOF XPF",
                "1",
            ),
            ("1.123456", "BHD IQD JOD KWD LYD OMR TND", "1.123"),
            ("1.123456", "CLF UYW", "1.1235"),
            ("1.123456", "GBP USD EUR CNY", "1.12"),
            ("1.123456", "gbp USDT PC", "1.123456"),
        ];
        for (amount, currencies, printed) in by_decimals {
            let currencies = currencies.split(' ');
            cases.extend(currencies.map(|currency| (amount, currency, printed)));
        }
        for (amount, currency, printed) in cases {
            let units = units(amount).expect("it fits");
            assert_eq!(print(units, currency), printed, "{amount} {currency}");
        }

        for too_large in [
            "170141183460469231731687303.715884105728",
            "-170141183460469231731687303.715884105729",
            "1000000000000000000000000000000000000000000000000",
        ] {
            assert_eq!(units(too_large), None, "{too_large}");
        }
    }
}
