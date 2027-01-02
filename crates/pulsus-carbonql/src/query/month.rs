//! A month of the calendar, in UTC, as the deliveries have it.

use std::fmt;

use chrono::{DateTime, Datelike};
use pulsus_language::period::Range;
use serde::{Serialize, Serializer};

/// Months since January of the year 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Month(i32);

pub(super) const DAY_MS: i64 = 86_400_000;

/// The first and the last month that a column of days holds whole.
const EARLIEST: Month = Month(1970 * 12);
const LATEST: Month = Month(2149 * 12 + 4);

impl Month {
    /// That of a moment in Unix milliseconds; the nearest one that ClickHouse
    /// can hold.
    pub(super) fn at(moment_ms: i64) -> Month {
        let Some(moment) = DateTime::from_timestamp_millis(moment_ms) else {
            return if moment_ms < 0 { EARLIEST } else { LATEST };
        };
        let month = Month(moment.year() * 12 + moment.month0() as i32);
        month.clamp(EARLIEST, LATEST)
    }

    /// Of a number such as 202611.
    pub(super) fn numbered(number: u32) -> Month {
        let (year, month) = (number / 100, number % 100);
        Month((year * 12 + month) as i32 - 1)
    }

    pub(super) fn plus(self, months: i32) -> Month {
        Month(self.0 + months)
    }

    /// From this one to `last`.
    pub(super) fn up_to(self, last: Month) -> impl DoubleEndedIterator<Item = Month> + Clone {
        (self.0..=last.0).map(Month)
    }

    fn parts(self) -> (i32, i32) {
        (self.0.div_euclid(12), self.0.rem_euclid(12) + 1)
    }

    /// Its first day, such as `2026-11-01`.
    pub(super) fn date(self) -> String {
        format!("{self}-01")
    }

    pub(super) fn range(self) -> Range {
        Range {
            from_ms: self.start_ms(),
            until_ms: self.plus(1).start_ms(),
        }
    }

    fn start_ms(self) -> i64 {
        let (year, month) = self.parts();
        let day = chrono::NaiveDate::from_ymd_opt(year, month as u32, 1);
        day.map_or(0, |day| {
            day.and_time(chrono::NaiveTime::MIN)
                .and_utc()
                .timestamp_millis()
        })
    }
}

impl fmt::Display for Month {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (year, month) = self.parts();
        write!(f, "{year}-{month:02}")
    }
}

impl Serialize for Month {
    fn serialize<Writer: Serializer>(&self, writer: Writer) -> Result<Writer::Ok, Writer::Error> {
        writer.collect_str(self)
    }
}

/// `months`, which are in order, as `2026-01 to 2026-07, 2026-09`.
pub(super) fn text_of(months: &[Month]) -> String {
    let runs = months.chunk_by(|one, next| one.plus(1) == *next);
    let texts: Vec<String> = runs
        .filter_map(|run| {
            let (first, last) = (run.first()?, run.last()?);
            Some(match first == last {
                true => first.to_string(),
                false => format!("{first} to {last}"),
            })
        })
        .collect();
    texts.join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_month_has_one_name() {
        let november = Month::numbered(202_611);
        assert_eq!(november.to_string(), "2026-11");
        assert_eq!(november.date(), "2026-11-01");
        assert_eq!(november.plus(2).to_string(), "2027-01");
        let Range { from_ms, until_ms } = november.range();
        assert_eq!((from_ms, until_ms), (1_793_491_200_000, 1_796_083_200_000));
        for (moment, name) in [
            (from_ms, "2026-11"),
            (from_ms - 1, "2026-10"),
            (until_ms, "2026-12"),
            (i64::MIN, "1970-01"),
            (-1, "1970-01"),
            (i64::MAX, "2149-05"),
        ] {
            assert_eq!(Month::at(moment).to_string(), name, "{moment}");
        }
        for (numbers, text) in [
            (&[][..], ""),
            (&[202_611], "2026-11"),
            (&[202_612, 202_701], "2026-12 to 2027-01"),
            (
                &[202_601, 202_602, 202_603, 202_609, 202_611, 202_612],
                "2026-01 to 2026-03, 2026-09, 2026-11 to 2026-12",
            ),
        ] {
            let months: Vec<Month> = numbers
                .iter()
                .map(|number| Month::numbered(*number))
                .collect();
            assert_eq!(text_of(&months), text);
        }
    }
}
