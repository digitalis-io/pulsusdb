//! Which whole bills a time range picks, and what is known of each.
//! Times are Unix seconds.

use std::collections::{BTreeMap, BTreeSet};

use clickhouse::Row;
use pulsus_language::period::{self, mostly_held};
use serde::{Deserialize, Serialize};

use crate::coverage::{DAY_SECONDS, Source, Standing};
use crate::part::line::{date, days_to};

/// A billing period. Its end is not part of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Period {
    pub from: u32,
    pub until: u32,
}

/// What a request asks about, and when it is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    pub asked: period::Range,
    /// In Unix seconds.
    pub now: i64,
}

/// How much earlier than now a range may end that holds now, in seconds.
const NOW_IS_HELD: i64 = 300;

impl Period {
    /// The one place that decides which bills a range picks.
    pub fn counts(&self, range: &Range) -> bool {
        self.is_mostly_in(range) || self.runs_now_in(range)
    }

    /// The range holds more than half of it, or exactly its first half.
    fn is_mostly_in(&self, range: &Range) -> bool {
        let period = period::Range {
            from_ms: i64::from(self.from) * 1_000,
            until_ms: i64::from(self.until) * 1_000,
        };
        mostly_held(period, &range.asked)
    }

    /// It runs now, and the range begins on a first day, reaches into it and
    /// holds now.
    fn runs_now_in(&self, range: &Range) -> bool {
        let (from, until) = (i64::from(self.from), i64::from(self.until));
        let [asked_from, asked_until] =
            [range.asked.from_ms, range.asked.until_ms].map(|time| time.div_euclid(1_000));
        let runs_now = from <= range.now && range.now < until;
        let holds_now = asked_from <= range.now && asked_until >= range.now - NOW_IS_HELD;
        runs_now && holds_now && asked_until > from && self.begins_about(asked_from)
    }

    /// Whether `time` is less than a day before or after its beginning, or
    /// that less 1, 2, 3 … months: a month begins at another hour in each
    /// time zone.
    fn begins_about(&self, time: i64) -> bool {
        let day = i64::from(DAY_SECONDS);
        (0..)
            .map_while(|months| self.begins_months_before(months))
            .take_while(|begins| *begins > time - day)
            .any(|begins| begins < time + day)
    }

    /// Its beginning less so many calendar months, on the month's last day if
    /// that has no such day; `None` before 1970.
    fn begins_months_before(&self, months: u32) -> Option<i64> {
        let (year, month, day) = date(self.from / DAY_SECONDS);
        let number = (year * 12 + month - 1).checked_sub(months)?;
        let first_of = |number: u32| days_to((number / 12, number % 12 + 1, 1));
        if number < 1970 * 12 {
            return None;
        }
        let days = first_of(number + 1) - first_of(number);
        let begins = (first_of(number) + day.min(days) - 1) * DAY_SECONDS;
        Some(i64::from(begins + self.from % DAY_SECONDS))
    }

    /// The month that holds its middle, as `2026-11`: the earlier one if that
    /// is the midnight between two.
    pub fn month(&self) -> String {
        let twice = u64::from(self.from) + u64::from(self.until);
        let middle = u32::try_from(twice.saturating_sub(1) / 2).unwrap_or(u32::MAX);
        let (year, month, _) = date(middle / DAY_SECONDS);
        format!("{year:04}-{month:02}")
    }

    fn state(&self, standing: &Standing, now: i64) -> BillState {
        match *standing {
            Standing::Complete { until, .. } if self.until > until => BillState::Open,
            Standing::Complete { from, .. } if self.from >= from => BillState::Closed,
            Standing::Complete { .. } => BillState::Unknown,
            Standing::NothingComplete { .. } => BillState::Open,
            _ if i64::from(self.until) > now => BillState::Open,
            _ => BillState::Unknown,
        }
    }
}

/// Whether more charges can still come on a bill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BillState {
    Open,
    Closed,
    Unknown,
}

/// A published bill that meets a range, as the statement answers it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct BillRow {
    pub source_id: String,
    pub account: String,
    pub starts: u32,
    pub ends: u32,
}

/// A bill that counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Counted {
    pub source_id: String,
    pub account: String,
    pub period: Period,
    pub state: BillState,
}

/// Why an account has no bill in an answer, or not all of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lack {
    /// A bill that the range picks began before the first time kept.
    Expired,
    /// No bill of it meets the range.
    NoBill,
    /// The range holds too little of its bills, which are for these months.
    TooLittle(BTreeSet<String>),
}

/// An account of a source, and why it lacks a bill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lacking {
    pub source_id: String,
    pub account: String,
    pub why: Lack,
}

/// What a range picks of a tenant's bills.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Picked {
    /// By source, account and beginning.
    pub bills: Vec<Counted>,
    pub lacking: Vec<Lacking>,
    /// From when on the bills are all kept.
    pub kept_from: u32,
}

impl Picked {
    /// `sources` are those in scope, each with the accounts in scope. Bills
    /// of others are left out.
    pub fn of(rows: &[BillRow], sources: &[Source], range: &Range, kept_from: u32) -> Picked {
        let mut of_accounts: BTreeMap<(&str, &str), Vec<Period>> = BTreeMap::new();
        for row in rows {
            let periods = of_accounts
                .entry((&row.source_id, &row.account))
                .or_default();
            periods.push(Period {
                from: row.starts,
                until: row.ends,
            });
        }
        let mut picked = Picked {
            kept_from,
            ..Picked::default()
        };
        let delivered = sources.iter().filter(|source| source.has_delivered());
        for source in delivered {
            for account in &source.accounts {
                let mut met = of_accounts
                    .remove(&(&source.source_id, account))
                    .unwrap_or_default();
                met.sort_unstable();
                let counted = met.iter().filter(|period| period.counts(range));
                let (kept, expired): (Vec<Period>, Vec<Period>) =
                    counted.partition(|period| period.from >= kept_from);
                let why = if !expired.is_empty() {
                    Some(Lack::Expired)
                } else if !kept.is_empty() {
                    None
                } else if met.is_empty() {
                    Some(Lack::NoBill)
                } else {
                    Some(Lack::TooLittle(met.iter().map(Period::month).collect()))
                };
                picked.lacking.extend(why.map(|why| Lacking {
                    source_id: source.source_id.clone(),
                    account: account.clone(),
                    why,
                }));
                picked.bills.extend(kept.into_iter().map(|period| Counted {
                    source_id: source.source_id.clone(),
                    account: account.clone(),
                    period,
                    state: period.state(&source.standing, range.now),
                }));
            }
        }
        picked
    }

    /// The periods of the bills that count, each once, in order.
    pub fn periods(&self) -> BTreeSet<Period> {
        self.bills.iter().map(|bill| bill.period).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::time_of;

    /// A time written as `2026-12-01 08:00`.
    fn at(time: &str) -> u32 {
        let time = format!("{}:00Z", time.replace(' ', "T"));
        time_of(&time).expect("a time")
    }

    fn period(from: &str, until: &str) -> Period {
        Period {
            from: at(from),
            until: at(until),
        }
    }

    /// Times in Unix seconds.
    fn range(from: i64, until: i64, now: i64) -> Range {
        let [from_ms, until_ms] = [from, until].map(|time| time * 1_000);
        let asked = period::Range { from_ms, until_ms };
        Range { asked, now }
    }

    /// The bills that count from `from` to `until`, in Unix seconds.
    fn counted(bills: &[(&str, Period)], from: i64, until: i64, now: i64) -> String {
        let range = range(from, until, now);
        let counted = bills.iter().filter(|(_, period)| period.counts(&range));
        counted.map(|(name, _)| *name).collect::<Vec<_>>().join(" ")
    }

    /// Calendar months, and Google's: 8 hours later, in summer 7.
    fn bills() -> Vec<(&'static str, Period)> {
        vec![
            ("C01", period("2026-01-01 00:00", "2026-02-01 00:00")),
            ("C10", period("2026-10-01 00:00", "2026-11-01 00:00")),
            ("A10", period("2026-10-01 07:00", "2026-11-01 07:00")),
            ("C11", period("2026-11-01 00:00", "2026-12-01 00:00")),
            ("A11", period("2026-11-01 07:00", "2026-12-01 08:00")),
            ("C12", period("2026-12-01 00:00", "2027-01-01 00:00")),
            ("A12", period("2026-12-01 08:00", "2027-01-01 08:00")),
            ("C02", period("2027-02-01 00:00", "2027-03-01 00:00")),
            ("A02", period("2027-02-01 08:00", "2027-03-01 08:00")),
            ("C03", period("2027-03-01 00:00", "2027-04-01 00:00")),
            ("A03", period("2027-03-01 08:00", "2027-04-01 07:00")),
        ]
    }

    /// T1: what the time picker sends, and when.
    #[test]
    fn which_bills_a_range_picks() {
        let december_tenth = "2026-12-10 12:00";
        let since_october = "C10 A10 C11 A11 C12 A12";
        for (ctx, from, until, now, expected) in [
            (
                "November in London",
                "2026-11-01 00:00",
                "2026-12-01 00:00",
                december_tenth,
                "C11 A11",
            ),
            (
                "in New York",
                "2026-11-01 04:00",
                "2026-12-01 05:00",
                december_tenth,
                "C11 A11",
            ),
            (
                "in Tokyo",
                "2026-10-31 15:00",
                "2026-11-30 15:00",
                december_tenth,
                "C11 A11",
            ),
            (
                "1 to 16 November",
                "2026-11-01 00:00",
                "2026-11-16 00:00",
                december_tenth,
                "C11",
            ),
            (
                "10 to 20 November",
                "2026-11-10 00:00",
                "2026-11-20 00:00",
                december_tenth,
                "",
            ),
            (
                "16 November to 1 December",
                "2026-11-16 00:00",
                "2026-12-01 00:00",
                december_tenth,
                "",
            ),
            (
                "January, before it begins",
                "2027-01-01 00:00",
                "2027-02-01 00:00",
                december_tenth,
                "",
            ),
            (
                "the last 7 days",
                "2026-12-03 12:00",
                december_tenth,
                december_tenth,
                "",
            ),
            (
                "the last 7 days, from the 1st",
                "2026-12-01 12:00",
                "2026-12-08 12:00",
                "2026-12-08 12:00",
                "C12 A12",
            ),
            (
                "this month so far",
                "2026-12-01 00:00",
                december_tenth,
                december_tenth,
                "C12 A12",
            ),
            (
                "this month",
                "2026-12-01 00:00",
                "2027-01-01 00:00",
                december_tenth,
                "C12 A12",
            ),
            (
                "to 5 minutes ago",
                "2026-12-01 00:00",
                "2026-12-10 11:55",
                december_tenth,
                "C12 A12",
            ),
            (
                "to 6 minutes ago",
                "2026-12-01 00:00",
                "2026-12-10 11:54",
                december_tenth,
                "",
            ),
            (
                "this quarter",
                "2026-10-01 00:00",
                december_tenth,
                december_tenth,
                since_october,
            ),
            (
                "this year",
                "2026-01-01 00:00",
                december_tenth,
                december_tenth,
                "C01 C10 A10 C11 A11 C12 A12",
            ),
            (
                "the last 30 days",
                "2026-11-10 12:00",
                december_tenth,
                december_tenth,
                "C11 A11",
            ),
            (
                "the last 30 days on the 1st",
                "2026-11-01 12:00",
                "2026-12-01 12:00",
                "2026-12-01 12:00",
                "C11 A11 C12 A12",
            ),
            (
                "on the 16th",
                "2026-11-16 06:00",
                "2026-12-16 06:00",
                "2026-12-16 06:00",
                "A11",
            ),
            (
                "on the 20th",
                "2026-11-20 12:00",
                "2026-12-20 12:00",
                "2026-12-20 12:00",
                "C12 A12",
            ),
            (
                "over February",
                "2027-02-14 13:00",
                "2027-03-16 13:00",
                "2027-03-16 13:00",
                "C02 A02 C03",
            ),
            (
                "tomorrow",
                "2026-12-02 00:00",
                "2026-12-03 00:00",
                "2026-12-01 12:00",
                "",
            ),
            // A request does not say its time zone.
            (
                "this month in Tokyo, a minute before its 9 hours end",
                "2026-11-30 15:00",
                "2026-11-30 23:59",
                "2026-11-30 23:59",
                "",
            ),
            (
                "a minute after them",
                "2026-11-30 15:00",
                "2026-12-01 00:01",
                "2026-12-01 00:01",
                "C12",
            ),
            (
                "a minute before 17",
                "2026-11-30 15:00",
                "2026-12-01 07:59",
                "2026-12-01 07:59",
                "C12",
            ),
            (
                "a minute after 17",
                "2026-11-30 15:00",
                "2026-12-01 08:01",
                "2026-12-01 08:01",
                "C12 A12",
            ),
            (
                "November in New York, a minute before its last 5 hours",
                "2026-11-01 04:00",
                "2026-11-30 23:59",
                "2026-11-30 23:59",
                "C11 A11",
            ),
            (
                "a minute into them",
                "2026-11-01 04:00",
                "2026-12-01 00:01",
                "2026-12-01 00:01",
                "C11 A11 C12",
            ),
            (
                "its last minute",
                "2026-11-01 04:00",
                "2026-12-01 04:59",
                "2026-12-01 04:59",
                "C11 A11 C12",
            ),
            (
                "December's first minute there",
                "2026-12-01 05:00",
                "2026-12-01 05:01",
                "2026-12-01 05:01",
                "C12",
            ),
            (
                "a minute before 3 hours",
                "2026-12-01 05:00",
                "2026-12-01 07:59",
                "2026-12-01 07:59",
                "C12",
            ),
            (
                "a minute after them",
                "2026-12-01 05:00",
                "2026-12-01 08:01",
                "2026-12-01 08:01",
                "C12 A12",
            ),
        ] {
            let [from, until, now] = [from, until, now].map(|time| i64::from(at(time)));
            assert_eq!(counted(&bills(), from, until, now), expected, "{ctx}");
        }

        // An account that is billed from the 16th.
        let from_the_middle = [
            ("older", period("2026-11-16 00:00", "2026-12-16 00:00")),
            ("newer", period("2026-12-16 00:00", "2027-01-16 00:00")),
        ];
        let twentieth = "2026-12-20 03:00";
        for (ctx, from, until, now, expected) in [
            (
                "November",
                "2026-11-01 00:00",
                "2026-12-01 00:00",
                december_tenth,
                "older",
            ),
            (
                "December",
                "2026-12-01 00:00",
                "2027-01-01 00:00",
                december_tenth,
                "newer",
            ),
            (
                "this month",
                "2026-12-01 00:00",
                december_tenth,
                december_tenth,
                "",
            ),
            (
                "since its first day",
                "2026-11-16 00:00",
                december_tenth,
                december_tenth,
                "older",
            ),
            (
                "this month in Tokyo on the 10th",
                "2026-11-30 15:00",
                "2026-12-10 03:00",
                "2026-12-10 03:00",
                "",
            ),
            (
                "on the 20th",
                "2026-11-30 15:00",
                twentieth,
                twentieth,
                "older",
            ),
            (
                "since the newer one's first day",
                "2026-12-16 00:00",
                twentieth,
                twentieth,
                "newer",
            ),
        ] {
            let [from, until, now] = [from, until, now].map(|time| i64::from(at(time)));
            let counted = counted(&from_the_middle, from, until, now);
            assert_eq!(counted, expected, "from the 16th: {ctx}");
        }
    }

    /// T1: the rule's times, to the second.
    #[test]
    fn where_the_rule_ends() {
        const DAY: i64 = 86_400;
        let december = period("2026-12-01 00:00", "2027-01-01 00:00");
        let begins = i64::from(december.from);
        let tenth = i64::from(at("2026-12-10 12:00"));
        let counts = |period: Period, from: i64, until: i64, now: i64| {
            period.counts(&range(from, until, now))
        };
        for (from, until, now, expected) in [
            // From a first day, or not.
            (begins + DAY - 1, tenth, tenth, true),
            (begins + DAY, tenth, tenth, false),
            (begins - DAY + 1, tenth, tenth, true),
            (begins - DAY, tenth, tenth, false),
            // To now, or earlier.
            (begins, tenth - 300, tenth, true),
            (begins, tenth - 301, tenth, false),
            // Into the bill, or up to it.
            (begins - 60, begins, begins, false),
            (begins - 60, begins + 1, begins, true),
            (begins - 60, begins + 1, begins - 1, false),
            // Before 1970.
            (-3_600, tenth, tenth, true),
            (-5 * DAY, tenth, tenth, false),
            (i64::MIN / 1_000, tenth, tenth, false),
        ] {
            let found = counts(december, from, until, now);
            assert_eq!(found, expected, "{from} to {until} at {now}");
        }

        // Half of it, but for its first half second.
        let november = period("2026-11-01 00:00", "2026-12-01 00:00");
        let mut half = range(begins - 30 * DAY, begins - 15 * DAY, tenth);
        assert!(november.counts(&half));
        half.asked.from_ms += 500;
        half.asked.until_ms += 500;
        assert!(!november.counts(&half));

        // It runs no longer at its end.
        let of_a_day = period("2026-12-01 00:00", "2026-12-02 00:00");
        let (from, end) = (begins + DAY - 3_600, begins + DAY);
        assert!(counts(of_a_day, from, end - 1, end - 1));
        assert!(!counts(of_a_day, from, end, end));

        // From the 31st: the month before has 30 days.
        let from_the_31st = period("2026-12-31 00:00", "2027-01-31 00:00");
        let now = i64::from(at("2027-01-10 00:00"));
        for (from, expected) in [
            ("2026-11-30 00:00", true),
            ("2026-10-31 00:00", true),
            ("2026-11-28 00:00", false),
        ] {
            let found = counts(from_the_31st, i64::from(at(from)), now, now);
            assert_eq!(found, expected, "{from}");
        }
    }

    /// T2.
    #[test]
    fn month_and_state() {
        for (from, until, month) in [
            ("2026-11-01 07:00", "2026-12-01 08:00", "2026-11"),
            ("2026-11-20 00:00", "2026-12-20 00:00", "2026-12"),
            ("2026-11-16 00:00", "2026-12-16 00:00", "2026-11"),
            ("2026-11-15 00:00", "2026-12-15 00:00", "2026-11"),
            ("2026-12-15 00:00", "2027-01-20 00:00", "2027-01"),
        ] {
            assert_eq!(period(from, until).month(), month, "{from}");
        }

        let november = period("2026-11-01 07:00", "2026-12-01 08:00");
        let (from, until) = (november.from, november.until);
        let complete = |from, until| Standing::Complete {
            from,
            until,
            missing: None,
            held_by: Vec::new(),
        };
        let nothing = Standing::NothingComplete {
            awaited: Vec::new(),
            expired: None,
        };
        let second = at("2026-11-02 00:00");
        use BillState::{Closed, Open, Unknown};
        for (standing, now, state) in [
            (complete(from, until - 1), until, Open),
            (complete(from, until), until, Closed),
            (complete(from, until), until - 1, Closed),
            (complete(from + 1, until), until, Unknown),
            (nothing.clone(), until - 1, Open),
            (nothing, until, Open),
            (Standing::NotByDay, until - 1, Open),
            (Standing::NotByDay, until, Unknown),
            // One that began on 2 November.
            (complete(second, at("2026-11-04 00:00")), until, Open),
            (complete(second, until), until, Unknown),
        ] {
            let found = november.state(&standing, i64::from(now));
            assert_eq!(found, state, "{standing:?} at {now}");
        }
    }
}
