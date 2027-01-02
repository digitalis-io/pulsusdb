//! How far a source is complete, and which sources can be in a figure.
//! Times are Unix seconds.

use clickhouse::Row;
use pulsus_delivery::fields::Refusal;
use pulsus_model::MatchOp;
use pulsus_re2::{compile_user_regex_anchored, re2_pattern_to_rust};
use serde::{Deserialize, Serialize};

use crate::errors::CostError;
use crate::part::line::date;
use crate::source::{Granularity, Manifest, Registration};

const DAY_SECONDS: u32 = 86_400;

/// The keys of a scope that have a meaning.
pub const ACCOUNT_KEY: &str = "BillingAccountId";
pub const DAY_KEY: &str = "ChargePeriodStart";
/// Each of them says which bill a delivery is for.
pub const BILL_KEYS: [&str; 2] = ["invoice_month", "BillingPeriodStart"];

/// What a create's `scope` says, by the manifest's `scope_keys`.
#[derive(Debug, PartialEq, Eq)]
pub struct ScopeOf {
    /// Empty for every account.
    pub account: String,
    /// None if the source is not sent by day.
    pub day: Option<u32>,
}

pub fn scope_of(
    scope: &[String],
    manifest: &Manifest,
    registration: &Registration,
) -> Result<ScopeOf, Refusal> {
    let keys = manifest.scope_keys.iter().flatten();
    let named = |wanted: &str| {
        let mut texts = keys.clone().zip(scope).enumerate();
        texts.find_map(|(place, (key, text))| (key == wanted).then_some((place, text)))
    };
    let refusal = |place: usize, must: String| Refusal::new(format!("scope[{place}]"), must);
    let account = match named(ACCOUNT_KEY) {
        Some((place, account)) if !registration.account_scope.contains(account) => {
            let must = format!("{account} is not in the source's account_scope");
            return Err(refusal(place, must));
        }
        Some((_, account)) => account.clone(),
        None => String::new(),
    };
    let day = match named(DAY_KEY) {
        Some((place, text)) => {
            let must = || refusal(place, "must be a day such as 2026-11-15".to_owned());
            Some(day_of(text).ok_or_else(must)?)
        }
        None => None,
    };
    Ok(ScopeOf {
        account,
        day: day.filter(|_| manifest.by_day()),
    })
}

/// What a publication says of how far its source is reported.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reported {
    /// Empty for every account.
    pub account: String,
    /// The day, if the bill of its lines ran when the day began; else 0.
    pub day_begun: u32,
    /// The same for the day's end.
    pub day_ended: u32,
    /// Up to when its sender knew all that the days before it cost.
    pub known_until: u32,
    /// Whether it came as soon as the export delay lets it.
    pub caught_up: bool,
}

/// What a delivery says by its scope, by `bills`, the first and the last time
/// of its billing periods, and by when it was read and came: `arrived_at` is
/// in Unix milliseconds.
pub fn reported(
    scope: &ScopeOf,
    bills: Option<(u32, u32)>,
    manifest: &Manifest,
    registration: &Registration,
    read_at: Option<u32>,
    arrived_at: i64,
) -> Reported {
    let account = scope.account.clone();
    let Some(day) = scope.day else {
        return Reported {
            account,
            ..Reported::default()
        };
    };
    let day_end = day + DAY_SECONDS;
    let if_held = |is_held: bool| if is_held { day } else { 0 };
    let has_begun = bills.is_none_or(|(from, until)| from <= day && until > day);
    let has_ended = bills.is_none_or(|(from, until)| from < day_end && until >= day_end);

    let delay = i64::from(manifest.export_delay_hours(registration)) * 3_600;
    let read_at = read_at.map_or(i64::MAX, i64::from);
    let known = (read_at.min(arrived_at / 1_000) - delay).max(0);
    let known = u32::try_from(known).unwrap_or(u32::MAX);
    Reported {
        account,
        day_begun: if_held(has_begun),
        day_ended: if_held(has_ended),
        known_until: day.min(known - known % manifest.granularity.seconds()),
        caught_up: arrived_at - delay * 1_000 < i64::from(day_end) * 1_000,
    }
}

/// Whether `text` is as `example`, in which a digit stands for any.
fn is_like(text: &str, example: &str) -> bool {
    let is_as = |(byte, example): (u8, u8)| match example.is_ascii_digit() {
        true => byte.is_ascii_digit(),
        false => byte == example,
    };
    text.len() == example.len() && text.bytes().zip(example.bytes()).all(is_as)
}

/// A time of these years, written as `2026-12-02T06:05:00Z`.
pub(crate) fn time_of(text: &str) -> Option<u32> {
    if !is_like(text, "2026-12-02T06:05:00Z") {
        return None;
    }
    let number = |from: usize| text[from..from + 2].parse::<u32>().ok();
    let (hour, minute, second) = (number(11)?, number(14)?, number(17)?);
    let is_time = hour < 24 && minute < 60 && second < 60;
    let day = day_of(&text[..10]).filter(|_| is_time)?;
    Some(day + hour * 3_600 + minute * 60 + second)
}

/// The beginning of a day from 1971 to 2105, written as `2026-11-15`.
fn day_of(text: &str) -> Option<u32> {
    if !is_like(text, "2026-11-15") {
        return None;
    }
    let number = |from: usize, until: usize| text[from..until].parse::<u32>().ok();
    let asked = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    if !(1971..=2105).contains(&asked.0) {
        return None;
    }
    // In years that begin on 1 March, as `date` counts them.
    let (year, month) = match asked.1 {
        0..=2 => (asked.0 - 1, asked.1 + 9),
        month => (asked.0, month - 3),
    };
    let to_year = 365 * year + year / 4 - year / 100 + year / 400;
    let days = to_year + (153 * month + 2) / 5 + asked.2 - 719_469;
    (date(days) == asked).then_some(days * DAY_SECONDS)
}

/// How far one source has reported, as the statement answers it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct ReportedRow {
    pub source_id: String,
    /// The registration's `content`.
    pub registration: String,
    /// The newest manifest's; empty when there is none.
    pub manifest: String,
    /// 0 when nothing of it is published.
    pub last_epoch: u64,
    /// The least that the accounts asked for know.
    pub known_until: u32,
    /// The first reported day, and the end of the unbroken run from there.
    pub first_reported: u32,
    pub reported_to: u32,
    /// The first reported day after a gap.
    pub next_reported: u32,
    /// From when on the bills are all kept.
    pub kept_from: u32,
    /// The accounts asked for that have not caught up.
    pub awaited: Vec<String>,
    /// Those that know least, if others know more.
    pub slowest: Vec<String>,
}

/// What a source's costs are, as far as they are complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing {
    NeverDelivered,
    NotByDay,
    /// Its costs count as they came.
    NothingComplete {
        /// The accounts that have not caught up.
        awaited: Vec<String>,
        /// The cutoff and the first time kept, if only retention is the
        /// cause.
        expired: Option<(u32, u32)>,
    },
    Complete {
        from: u32,
        until: u32,
        /// From the cutoff to the next reported day, if it stands at a gap.
        missing: Option<(u32, u32)>,
        /// The accounts at which it stands, if others know more.
        held_by: Vec<String>,
    },
}

/// Start and cutoff of a source or of a figure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Limits {
    pub from: u32,
    pub until: u32,
}

impl Limits {
    /// Of costs that count as they came.
    pub const NONE: Limits = Limits {
        from: 0,
        until: u32::MAX,
    };

    fn earliest(self, other: Limits) -> Limits {
        Limits {
            from: self.from.min(other.from),
            until: self.until.min(other.until),
        }
    }
}

impl Standing {
    fn of(row: &ReportedRow, by_day: bool) -> Standing {
        if row.last_epoch == 0 {
            return Standing::NeverDelivered;
        }
        if !by_day {
            return Standing::NotByDay;
        }
        let from = row.first_reported.max(row.kept_from);
        let until = row.reported_to.min(row.known_until);
        if !row.awaited.is_empty() || row.first_reported == 0 || until <= from {
            let is_expired =
                row.awaited.is_empty() && row.first_reported != 0 && until > row.first_reported;
            return Standing::NothingComplete {
                awaited: row.awaited.clone(),
                expired: is_expired.then_some((until, row.kept_from)),
            };
        }
        let at_a_gap = row.next_reported != 0 && row.reported_to <= row.known_until;
        let held_by = if row.known_until < row.reported_to {
            row.slowest.clone()
        } else {
            Vec::new()
        };
        Standing::Complete {
            from,
            until,
            missing: at_a_gap.then_some((until, row.next_reported)),
            held_by,
        }
    }

    /// `None`: no line of it exists.
    fn limits(&self) -> Option<Limits> {
        match *self {
            Standing::NeverDelivered => None,
            Standing::NotByDay | Standing::NothingComplete { .. } => Some(Limits::NONE),
            Standing::Complete { from, until, .. } => Some(Limits { from, until }),
        }
    }
}

/// A source of the tenant, as far as a figure's completeness depends on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub source_id: String,
    pub granularity: Granularity,
    pub accounts: Vec<String>,
    /// `None`: any. The empty text: lines without one.
    pub providers: Option<Vec<String>>,
    pub standing: Standing,
}

impl Source {
    pub fn of(row: &ReportedRow) -> Result<Source, CostError> {
        // Only a body that passed is stored.
        let not_readable = |_: Refusal| CostError::NotReadable;
        let registration =
            Registration::parse(row.registration.as_bytes()).map_err(not_readable)?;
        let manifest = match row.manifest.as_str() {
            "" => None,
            content => Some(Manifest::parse(content.as_bytes()).map_err(not_readable)?),
        };
        let manifest = manifest.as_ref();
        Ok(Source {
            source_id: row.source_id.clone(),
            granularity: manifest.map_or(Granularity::Day, |manifest| manifest.granularity),
            accounts: registration.account_scope,
            providers: manifest.and_then(Manifest::providers),
            standing: Standing::of(row, manifest.is_some_and(Manifest::by_day)),
        })
    }
}

/// What of a source a label's value depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tells {
    Accounts,
    Providers,
}

/// A provider of a line.
#[derive(Clone, Copy)]
enum Provider<'a> {
    Named(&'a str),
    /// One that no manifest names.
    Other,
}

/// Whether the source can have a line of this account and provider, `None`
/// being any. Its lists are sorted.
fn can_be_in(source: &Source, account: Option<&str>, provider: Option<Provider<'_>>) -> bool {
    let has = |sorted: &[String], value: &str| {
        let found = sorted.binary_search_by(|one| one.as_str().cmp(value));
        found.is_ok()
    };
    account.is_none_or(|account| has(&source.accounts, account))
        && match (&source.providers, provider) {
            (None, _) | (_, None) => true,
            (Some(names), Some(Provider::Named(name))) => has(names, name),
            (Some(_), Some(Provider::Other)) => false,
        }
}

/// A filter on a label that tells of a source.
pub type SourceFilter<'a> = (Tells, MatchOp, &'a str);

/// Whether a value passes a filter.
fn test_of(operator: MatchOp, wanted: &str) -> Box<dyn Fn(&str) -> bool> {
    let text = wanted.to_owned();
    match operator {
        MatchOp::Eq => Box::new(move |value| value == text),
        MatchOp::Neq => Box::new(move |value| value != text),
        MatchOp::Re | MatchOp::Nre => {
            match compile_user_regex_anchored(&re2_pattern_to_rust(wanted)) {
                Ok(pattern) => {
                    let has_to_match = operator == MatchOp::Re;
                    Box::new(move |value| pattern.is_match(value) == has_to_match)
                }
                // One that is not read here leaves nothing out.
                Err(_) => Box::new(|_| true),
            }
        }
    }
}

/// The sources that can be in a query's answer.
#[derive(Debug)]
pub struct InScope {
    /// By `source_id`, with the accounts and providers that pass the filters.
    sources: Vec<Source>,
    /// Where among a series' labels its account and its provider stand.
    account_at: Option<usize>,
    provider_at: Option<usize>,
}

/// The one side of each figure's limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Start,
    Cutoff,
}

/// By what a line is looked up, and what is found.
#[derive(Debug, PartialEq, Eq)]
pub struct Level<Value> {
    pub by: Vec<Tells>,
    /// In the order of the keys' bytes.
    pub values: Vec<(Vec<String>, Value)>,
}

/// One side of every figure's limits: a line's is the first that is found in
/// the lists, else `other`.
#[derive(Debug, PartialEq, Eq)]
pub struct Levels<Value> {
    pub lists: Vec<Level<Value>>,
    pub other: Value,
}

impl InScope {
    /// `labels`: what each label of a series tells.
    pub fn new(
        mut sources: Vec<Source>,
        filters: &[SourceFilter<'_>],
        labels: &[Option<Tells>],
    ) -> InScope {
        let tests: Vec<(Tells, _)> = filters
            .iter()
            .map(|(tells, operator, wanted)| (*tells, test_of(*operator, wanted)))
            .collect();
        let keep = |values: &mut Vec<String>, told: Tells| {
            let of_it = tests.iter().filter(|(tells, _)| *tells == told);
            values.retain(|value| of_it.clone().all(|(_, passes)| passes(value)));
            values.sort_unstable();
            !values.is_empty()
        };
        sources.retain_mut(|source| {
            keep(&mut source.accounts, Tells::Accounts)
                && match &mut source.providers {
                    Some(providers) => keep(providers, Tells::Providers),
                    None => true,
                }
        });
        sources.sort_by(|one, other| one.source_id.cmp(&other.source_id));
        let place = |told| labels.iter().position(|label| *label == Some(told));
        InScope {
            sources,
            account_at: place(Tells::Accounts),
            provider_at: place(Tells::Providers),
        }
    }

    pub fn sources(&self) -> &[Source] {
        &self.sources
    }

    /// The least start and the least cutoff of the sources that can have such
    /// a line. Where none can, a manifest is wrong: first the provider and
    /// then the account is left out of the test.
    fn of_lines(&self, account: Option<&str>, provider: Option<Provider<'_>>) -> Option<Limits> {
        let least = |account, provider| {
            let can_be = self
                .sources
                .iter()
                .filter(|source| can_be_in(source, account, provider));
            can_be
                .filter_map(|source| source.standing.limits())
                .reduce(Limits::earliest)
        };
        least(account, provider)
            .or_else(|| least(account, None))
            .or_else(|| least(None, None))
    }

    /// Of all figures together.
    pub fn of_all(&self) -> Option<Limits> {
        self.of_lines(None, None)
    }

    /// Of a series by its labels. `None`: no source in scope has delivered.
    pub fn of_series(&self, labels: &[String]) -> Option<Limits> {
        let value = |place: Option<usize>| labels.get(place?).map(String::as_str);
        let provider = value(self.provider_at).map(Provider::Named);
        self.of_lines(value(self.account_at), provider)
    }

    /// Every figure's limits, as a line is looked up.
    pub fn figures(&self) -> Option<Levels<Limits>> {
        let delivered = || {
            let sources = self.sources.iter();
            sources.filter(|source| source.standing.limits().is_some())
        };
        let sorted = |mut values: Vec<String>| {
            values.sort_unstable();
            values.dedup();
            values
        };
        let accounts = sorted(
            delivered()
                .flat_map(|source| source.accounts.clone())
                .collect(),
        );
        let named = delivered().flat_map(|source| source.providers.clone().unwrap_or_default());
        let providers = sorted(named.collect());

        let of_accounts = |provider: Option<Provider<'_>>| {
            let values = accounts.iter().filter_map(|account| {
                let limits = self.of_lines(Some(account), provider)?;
                Some((vec![account.clone()], limits))
            });
            Level {
                by: vec![Tells::Accounts],
                values: values.collect(),
            }
        };
        let all = self.of_all()?;
        let (lists, other) = match (self.account_at, self.provider_at) {
            (None, None) => (Vec::new(), all),
            (Some(_), None) => (vec![of_accounts(None)], all),
            (None, Some(_)) => {
                let values = providers.iter().filter_map(|provider| {
                    let limits = self.of_lines(None, Some(Provider::Named(provider)))?;
                    Some((vec![provider.clone()], limits))
                });
                let by_provider = Level {
                    by: vec![Tells::Providers],
                    values: values.collect(),
                };
                let of_others = self.of_lines(None, Some(Provider::Other))?;
                (vec![by_provider], of_others)
            }
            (Some(_), Some(_)) => {
                let pairs = accounts
                    .iter()
                    .flat_map(|account| providers.iter().map(move |provider| (account, provider)));
                let values = pairs.filter_map(|(account, provider)| {
                    let limits = self.of_lines(Some(account), Some(Provider::Named(provider)))?;
                    Some((vec![account.clone(), provider.clone()], limits))
                });
                let by_pair = Level {
                    by: vec![Tells::Accounts, Tells::Providers],
                    values: values.collect(),
                };
                (vec![by_pair, of_accounts(Some(Provider::Other))], all)
            }
        };
        Some(Levels { lists, other })
    }
}

impl Levels<Limits> {
    /// Each figure's limits, some of them twice.
    pub fn all(&self) -> impl Iterator<Item = Limits> + '_ {
        let values = self.lists.iter().flat_map(|list| &list.values);
        values.map(|(_, limits)| *limits).chain([self.other])
    }

    /// The one side between two times.
    pub fn side(&self, side: Side, from: u32, until: u32) -> Levels<u32> {
        self.each(|limits| {
            let time = match side {
                Side::Start => limits.from,
                Side::Cutoff => limits.until,
            };
            time.max(from).min(until)
        })
    }

    /// What `value` says of each, and of a list only what differs from what
    /// comes after it.
    pub fn each(&self, value: impl Fn(&Limits) -> u32) -> Levels<u32> {
        let after = |place: usize, key: &[String]| {
            let found = self.lists[place + 1..].iter().find_map(|list| {
                let values = &list.values;
                let key = &key[..list.by.len()];
                let at = values.binary_search_by(|(other, _)| other[..].cmp(key));
                at.ok().map(|at| &values[at].1)
            });
            value(found.unwrap_or(&self.other))
        };
        let lists = self.lists.iter().enumerate().map(|(place, list)| Level {
            by: list.by.clone(),
            values: list
                .values
                .iter()
                .map(|(key, limits)| (key, value(limits)))
                .filter(|(key, time)| *time != after(place, key))
                .map(|(key, time)| (key.clone(), time))
                .collect(),
        });
        Levels {
            lists: lists.collect(),
            other: value(&self.other),
        }
    }
}

/// Sources as the statement answers them, for the tests of this crate.
#[cfg(test)]
pub(crate) mod testing {
    use serde_json::{Value, json};

    use super::ReportedRow;

    /// 1 November 2026, and the length of a day.
    pub const NOVEMBER: u32 = 1_793_491_200;
    pub const DAY: u32 = 86_400;

    /// A day of November, and of the months after it, at this hour.
    pub const fn day(number: u32, hour: u32) -> u32 {
        NOVEMBER + (number - 1) * DAY + hour * 3_600
    }

    pub const BY_DAY: [&str; 3] = ["BillingAccountId", "invoice_month", "ChargePeriodStart"];

    /// A source of these accounts whose manifest has these fields beside the
    /// required ones; it has delivered nothing.
    pub fn source(source_id: &str, accounts: &[&str], fields: Value) -> ReportedRow {
        let registration = json!({
            "source_id": source_id,
            "account_scope": accounts,
            "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24},
        });
        let mut manifest = json!({
            "mapping_version": 1,
            "focus_version": "1.5",
            "datasets": ["CostAndUsage"],
            "sequence_elements": [],
        });
        for (name, value) in fields.as_object().into_iter().flatten() {
            manifest[name] = value.clone();
        }
        ReportedRow {
            source_id: source_id.to_owned(),
            registration: registration.to_string(),
            manifest: manifest.to_string(),
            kept_from: day(1, 0) - 365 * DAY,
            ..ReportedRow::default()
        }
    }

    /// A source that is sent by day and is complete between two times.
    pub fn complete(
        source_id: &str,
        account: &str,
        provider: &str,
        [from, until]: [u32; 2],
    ) -> ReportedRow {
        let fields = json!({"scope_keys": BY_DAY, "providers": [provider]});
        ReportedRow {
            last_epoch: 1,
            known_until: until,
            first_reported: from,
            reported_to: until + 2 * DAY,
            ..source(source_id, &[account], fields)
        }
    }

    /// The four sources of 3 December: two that are complete to different
    /// times, one that is not sent by day, and one that has sent nothing.
    pub fn four_sources() -> Vec<ReportedRow> {
        let hourly = |source_id, account, until, last_epoch| {
            let fields = json!({
                "scope_keys": BY_DAY,
                "providers": ["Google Cloud"],
                "time": {"granularity": "hour", "export_delay_hours": 24},
            });
            ReportedRow {
                last_epoch,
                known_until: until,
                first_reported: day(2, 0),
                reported_to: day(34, 0),
                ..source(source_id, &[account], fields)
            }
        };
        vec![
            hourly("gcp-main", "A", day(32, 8), 69),
            hourly("gcp-two", "B", day(32, 0), 60),
            ReportedRow {
                last_epoch: 2,
                ..source("aws-main", &["C"], json!({"providers": ["AWS"]}))
            },
            source("azure-main", &["E"], json!({"providers": ["Azure"]})),
        ]
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::testing::{BY_DAY, DAY, complete, day, source};
    use super::*;

    /// T2, what a scope says.
    #[test]
    fn what_a_scope_says() {
        let daily = ["BillingAccountId", "invoice_month", "ChargePeriodStart"];
        let must_be_day = "scope[2]: must be a day such as 2026-11-15";
        let refused = |text: &str| Err(text.to_owned());
        let said = |account: &str, day: Option<u32>| Ok((account.to_owned(), day));
        let fifteenth = Some(day(15, 0));
        type Case<'a> = (&'a [&'a str], &'a [&'a str], Scope);
        type Scope = Result<(String, Option<u32>), String>;
        let cases: [Case<'_>; 16] = [
            (&daily, &["A", "202611", "2026-11-15"], said("A", fifteenth)),
            (
                &daily,
                &["A", "202612", "2028-02-29"],
                said("A", Some(1_835_395_200)),
            ),
            (
                &daily,
                &["A", "202612", "1971-01-01"],
                said("A", Some(31_536_000)),
            ),
            (
                &daily,
                &["A", "202612", "2105-12-31"],
                said("A", Some(4_291_660_800)),
            ),
            (
                &["ChargePeriodStart", "BillingPeriodStart"],
                &["2026-11-15", "2026-11-01"],
                said("", fifteenth),
            ),
            // No bill among the keys, no day, and no keys.
            (
                &["BillingAccountId", "ChargePeriodStart"],
                &["A", "2026-11-15"],
                said("A", None),
            ),
            (
                &["BillingAccountId", "invoice_month"],
                &["A", "202611"],
                said("A", None),
            ),
            (&[], &["A"], said("", None)),
            (
                &daily,
                &["acct-9", "202611", "2026-11-15"],
                refused("scope[0]: acct-9 is not in the source's account_scope"),
            ),
            (
                &["ChargePeriodStart", "invoice_month", "BillingAccountId"],
                &["a", "202611", "acct-9"],
                refused("scope[2]: acct-9 is not in the source's account_scope"),
            ),
            (&daily, &["A", "202611", "2026-11-31"], refused(must_be_day)),
            (&daily, &["A", "202611", "2026-1-5"], refused(must_be_day)),
            (&daily, &["A", "202611", "1970-12-31"], refused(must_be_day)),
            (&daily, &["A", "202611", "2106-01-01"], refused(must_be_day)),
            (
                &daily,
                &["A", "202611", "2026-11-15T00:00:00Z"],
                refused(must_be_day),
            ),
            (&daily, &["A", "202611", "2026-00-10"], refused(must_be_day)),
        ];
        for (keys, scope, expected) in cases {
            let fields = if keys.is_empty() {
                json!({})
            } else {
                json!({"scope_keys": keys})
            };
            let row = source("gcp-main", &["A", "B"], fields);
            let manifest = Manifest::parse(row.manifest.as_bytes()).expect("accepted");
            let registration = Registration::parse(row.registration.as_bytes());
            let scope: Vec<String> = scope.iter().map(|text| (*text).to_owned()).collect();
            let says = scope_of(&scope, &manifest, &registration.expect("accepted"));
            let says = says.map(|scope| (scope.account, scope.day));
            assert_eq!(
                says.map_err(|refused| refused.to_string()),
                expected,
                "{scope:?}"
            );
        }
    }

    /// T2, what a publication says of its day.
    #[test]
    fn what_a_delivery_says() {
        const HOUR: u32 = 3_600;
        let without_account = ["invoice_month", "ChargePeriodStart"];
        let without_bill = ["BillingAccountId", "ChargePeriodStart"];
        let without_day = ["BillingAccountId", "invoice_month"];
        let says = |keys: &[&str], day: Option<u32>, bills, time: Value, read, arrived_at| {
            let mut fields = json!({"scope_keys": keys});
            if time != Value::Null {
                fields["time"] = time;
            }
            let row = source("gcp-main", &["A", "B"], fields);
            let manifest = Manifest::parse(row.manifest.as_bytes()).expect("accepted");
            let registration = Registration::parse(row.registration.as_bytes());
            let account = match keys.contains(&ACCOUNT_KEY) {
                true => "A",
                false => "",
            };
            let scope = ScopeOf {
                account: account.to_owned(),
                day,
            };
            let registration = registration.expect("accepted");
            reported(&scope, bills, &manifest, &registration, read, arrived_at)
        };
        let ms = |time: u32| i64::from(time) * 1_000;

        // The bills: the one of November ends at 08:00 on 1 December.
        let november = Some((day(1, 7), day(31, 8)));
        let december = Some((day(31, 8), day(62, 8)));
        let both = Some((day(1, 7), day(62, 8)));
        let to_midnight = Some((day(31, 0), day(62, 0)));
        for (ctx, of_day, bills, has_begun, has_ended) in [
            ("inside its bill", day(15, 0), november, true, true),
            ("1 December, November's", day(31, 0), november, true, false),
            ("1 December, December's", day(31, 0), december, false, true),
            ("1 December, both", day(31, 0), both, true, true),
            ("1 December, no lines", day(31, 0), None, true, true),
            ("31 December to 00:00", day(61, 0), to_midnight, true, true),
            ("1 December from 00:00", day(31, 0), to_midnight, true, true),
            (
                "30 November, later bill",
                day(30, 0),
                to_midnight,
                false,
                false,
            ),
            (
                "1 January, earlier bill",
                day(62, 0),
                to_midnight,
                false,
                false,
            ),
            (
                "28 November, December's",
                day(28, 0),
                december,
                false,
                false,
            ),
        ] {
            let read = of_day + 2 * DAY;
            let found = says(
                &BY_DAY,
                Some(of_day),
                bills,
                Value::Null,
                Some(read),
                ms(read),
            );
            let held = |is_held: bool| if is_held { of_day } else { 0 };
            assert_eq!(
                (found.day_begun, found.day_ended),
                (held(has_begun), held(has_ended)),
                "{ctx}"
            );
            assert_eq!(found.account, "A", "{ctx}");
        }

        // Without one of the keys.
        let read = Some(day(16, 2));
        let fifteenth = Some(day(15, 0));
        let of_all = says(
            &without_account,
            fifteenth,
            november,
            Value::Null,
            read,
            ms(day(16, 2)),
        );
        assert_eq!(
            of_all,
            Reported {
                account: String::new(),
                day_begun: day(15, 0),
                day_ended: day(15, 0),
                known_until: day(15, 0),
                caught_up: true,
            }
        );
        for keys in [&without_bill, &without_day] {
            let found = says(keys, None, november, Value::Null, None, ms(day(16, 2)));
            let expected = Reported {
                account: "A".to_owned(),
                ..Reported::default()
            };
            assert_eq!(found, expected, "{keys:?}");
        }

        // What its sender knew, for a delivery of the 20th.
        let twentieth = Some(day(20, 0));
        let hourly = || json!({"granularity": "hour", "export_delay_hours": 24});
        let half_past_six = day(19, 6) + HOUR / 2;
        for (ctx, time, read, arrived, known_until) in [
            (
                "read before it came",
                hourly(),
                half_past_six,
                day(19, 9),
                day(18, 6),
            ),
            (
                "read as it came",
                hourly(),
                half_past_six,
                half_past_six,
                day(18, 6),
            ),
            (
                "read after it came",
                hourly(),
                day(19, 9),
                half_past_six,
                day(18, 6),
            ),
            (
                "inside a day",
                Value::Null,
                half_past_six,
                day(19, 9),
                day(18, 0),
            ),
            (
                "on the day's beginning",
                hourly(),
                day(21, 0),
                day(21, 0),
                day(20, 0),
            ),
            ("after it", hourly(), day(22, 5), day(22, 5), day(20, 0)),
            ("before 1970", hourly(), HOUR, day(22, 5), 0),
            (
                "its own delay",
                json!({"granularity": "hour", "export_delay_hours": 2}),
                half_past_six,
                day(19, 9),
                day(19, 4),
            ),
        ] {
            let found = says(&BY_DAY, twentieth, None, time, Some(read), ms(arrived));
            assert_eq!(found.known_until, known_until, "{ctx}");
        }

        // Whether it came in time: read then, or a day before.
        let limit = ms(day(22, 0));
        for read in [day(21, 0), day(22, 0), day(23, 0)] {
            for (arrived_at, is_in_time) in
                [(limit - 1_000, true), (limit - 1, true), (limit, false)]
            {
                let found = says(&BY_DAY, twentieth, None, hourly(), Some(read), arrived_at);
                assert_eq!(found.caught_up, is_in_time, "{read}, {arrived_at}");
            }
        }
        let found = says(&without_bill, None, None, Value::Null, None, 0);
        assert!(!found.caught_up);
    }

    /// T5.
    #[test]
    fn the_standing_of_a_source() {
        let row = || ReportedRow {
            known_until: day(16, 0),
            reported_to: day(15, 0),
            ..complete("gcp-main", "A", "P", [day(13, 0), 0])
        };
        let standing = |from: u32, until: u32| Standing::Complete {
            from,
            until,
            missing: None,
            held_by: Vec::new(),
        };
        let nothing = |expired| Standing::NothingComplete {
            awaited: Vec::new(),
            expired,
        };
        let slow = vec!["F".to_owned()];
        let gap = Some((day(15, 0), day(17, 0)));
        let cases: Vec<(&str, ReportedRow, Standing)> = vec![
            ("complete", row(), standing(day(13, 0), day(15, 0))),
            (
                "known before",
                ReportedRow {
                    known_until: day(14, 6),
                    next_reported: day(17, 0),
                    slowest: slow.clone(),
                    ..row()
                },
                Standing::Complete {
                    from: day(13, 0),
                    until: day(14, 6),
                    missing: None,
                    held_by: slow.clone(),
                },
            ),
            (
                "known to there",
                ReportedRow {
                    known_until: day(15, 0),
                    next_reported: day(17, 0),
                    slowest: slow.clone(),
                    ..row()
                },
                Standing::Complete {
                    from: day(13, 0),
                    until: day(15, 0),
                    missing: gap,
                    held_by: Vec::new(),
                },
            ),
            (
                "known after",
                ReportedRow {
                    next_reported: day(17, 0),
                    slowest: slow.clone(),
                    ..row()
                },
                Standing::Complete {
                    from: day(13, 0),
                    until: day(15, 0),
                    missing: gap,
                    held_by: Vec::new(),
                },
            ),
            (
                "the cutoff at the start",
                ReportedRow {
                    known_until: day(13, 0),
                    ..row()
                },
                nothing(None),
            ),
            (
                "no day",
                ReportedRow {
                    first_reported: 0,
                    reported_to: 0,
                    ..row()
                },
                nothing(None),
            ),
            (
                "kept from before the start",
                ReportedRow {
                    kept_from: day(12, 0),
                    ..row()
                },
                standing(day(13, 0), day(15, 0)),
            ),
            (
                "kept from the start",
                ReportedRow {
                    kept_from: day(13, 0),
                    ..row()
                },
                standing(day(13, 0), day(15, 0)),
            ),
            (
                "kept from after the start",
                ReportedRow {
                    kept_from: day(14, 0),
                    ..row()
                },
                standing(day(14, 0), day(15, 0)),
            ),
            (
                "kept from the cutoff",
                ReportedRow {
                    kept_from: day(15, 0),
                    ..row()
                },
                nothing(Some((day(15, 0), day(15, 0)))),
            ),
            (
                "an account that has not caught up, with a complete day",
                ReportedRow {
                    awaited: slow.clone(),
                    ..row()
                },
                Standing::NothingComplete {
                    awaited: slow,
                    expired: None,
                },
            ),
            (
                "not by day",
                ReportedRow {
                    manifest: source("gcp-main", &["A"], json!({})).manifest,
                    ..row()
                },
                Standing::NotByDay,
            ),
            (
                "no delivery",
                ReportedRow {
                    last_epoch: 0,
                    ..row()
                },
                Standing::NeverDelivered,
            ),
            (
                "no manifest and no delivery",
                ReportedRow {
                    last_epoch: 0,
                    manifest: String::new(),
                    ..row()
                },
                Standing::NeverDelivered,
            ),
        ];
        for (name, row, expected) in cases {
            let source = Source::of(&row).expect("it reads");
            assert_eq!(source.standing, expected, "{name}");
        }
    }

    const ACCOUNT: Option<Tells> = Some(Tells::Accounts);
    const PROVIDER: Option<Tells> = Some(Tells::Providers);

    fn in_scope(
        rows: &[ReportedRow],
        filters: &[SourceFilter<'_>],
        labels: &[Option<Tells>],
    ) -> InScope {
        let sources = rows.iter().map(|row| Source::of(row).expect("it reads"));
        InScope::new(sources.collect(), filters, labels)
    }

    /// The November days between which a series is complete.
    fn of_series(in_scope: &InScope, labels: &[&str]) -> Option<(u32, u32)> {
        let labels: Vec<String> = labels.iter().map(|label| (*label).to_owned()).collect();
        let days = |time: u32| match time {
            0 => 0,
            u32::MAX => u32::MAX,
            time => (time - day(1, 0)) / DAY + 1,
        };
        let limits = in_scope.of_series(&labels)?;
        Some((days(limits.from), days(limits.until)))
    }

    /// T6.
    #[test]
    fn which_sources_can_be_in_a_figure() {
        const NONE: (u32, u32) = (0, u32::MAX);
        let of_manifest = |row: ReportedRow, fields: Value| {
            let mut manifest: Value = serde_json::from_str(&row.manifest).expect("JSON");
            for (name, value) in fields.as_object().into_iter().flatten() {
                manifest[name] = value.clone();
            }
            ReportedRow {
                manifest: manifest.to_string(),
                ..row
            }
        };
        let of_p = complete("x", "A", "P", [day(2, 0), day(9, 0)]);
        let of_q = complete("y", "A", "Q", [day(3, 0), day(12, 0)]);
        let of_b = complete("of-b", "B", "P", [day(4, 0), day(15, 0)]);
        let two = [of_p.clone(), of_q.clone()];
        let never = source("never", &["A"], json!({"providers": ["P"]}));
        let any = of_manifest(
            complete("any", "A", "P", [day(1, 0), day(5, 0)]),
            json!({"other_providers": true}),
        );
        let lacks = of_manifest(
            of_p.clone(),
            json!({"unsupplied": [{"column": "ServiceProviderName",
                "rows": [[{"column": "ServiceName", "is": "null"}]]}]}),
        );

        // Neither, the account, the provider, both.
        let plain = in_scope(&two, &[], &[None]);
        assert_eq!(of_series(&plain, &["GBP"]), Some((2, 9)));
        let by_account = in_scope(&two, &[], &[ACCOUNT, None]);
        assert_eq!(of_series(&by_account, &["A", "GBP"]), Some((2, 9)));
        let by_provider = in_scope(&two, &[], &[PROVIDER]);
        assert_eq!(of_series(&by_provider, &["P"]), Some((2, 9)));
        assert_eq!(of_series(&by_provider, &["Q"]), Some((3, 12)));
        let by_both = in_scope(&two, &[], &[PROVIDER, ACCOUNT]);
        assert_eq!(of_series(&by_both, &["P", "A"]), Some((2, 9)));
        assert_eq!(of_series(&by_both, &["Q", "A"]), Some((3, 12)));

        // A provider that no manifest names: the account still counts.
        let three = [of_p.clone(), of_q.clone(), of_b.clone()];
        let by_both = in_scope(&three, &[], &[ACCOUNT, PROVIDER]);
        assert_eq!(of_series(&by_both, &["B", "R"]), Some((4, 15)));
        assert_eq!(of_series(&by_both, &["A", "R"]), Some((2, 9)));
        assert_eq!(of_series(&by_both, &["B", "Q"]), Some((4, 15)));

        // A source that can have any, and one that can lack its provider.
        let with_any = in_scope(&[of_p.clone(), of_q.clone(), any.clone()], &[], &[PROVIDER]);
        assert_eq!(of_series(&with_any, &["Q"]), Some((1, 5)));
        assert_eq!(of_series(&with_any, &["R"]), Some((1, 5)));
        let without = in_scope(&[lacks.clone(), of_q.clone()], &[], &[PROVIDER]);
        assert_eq!(of_series(&without, &[""]), Some((2, 9)));
        assert_eq!(of_series(&without, &["Q"]), Some((3, 12)));

        // The filters.
        let scoped = |rows: &[ReportedRow], filters: &[SourceFilter<'_>]| {
            let in_scope = in_scope(rows, filters, &[None]);
            let sources = in_scope.sources().iter();
            let names: Vec<String> = sources.map(|source| source.source_id.clone()).collect();
            (names.join(" "), of_series(&in_scope, &["GBP"]))
        };
        let (accounts, providers) = (Tells::Accounts, Tells::Providers);
        let both_days = Some((2, 9));
        for (filters, expected) in [
            (&[(providers, MatchOp::Eq, "P")][..], ("of-b x", both_days)),
            (&[(providers, MatchOp::Neq, "P")], ("y", Some((3, 12)))),
            (&[(providers, MatchOp::Re, "P|Q")], ("of-b x y", both_days)),
            (&[(providers, MatchOp::Re, "P.")], ("", None)),
            (&[(providers, MatchOp::Nre, "Q")], ("of-b x", both_days)),
            (&[(providers, MatchOp::Eq, "")], ("", None)),
            (&[(accounts, MatchOp::Neq, "A")], ("of-b", Some((4, 15)))),
            (&[(accounts, MatchOp::Eq, "Z")], ("", None)),
            // One that does not compile leaves nothing out.
            (&[(accounts, MatchOp::Re, "a(")], ("of-b x y", both_days)),
            (
                &[(accounts, MatchOp::Eq, "B"), (providers, MatchOp::Eq, "P")],
                ("of-b", Some((4, 15))),
            ),
        ] {
            let (names, limits) = scoped(&three, filters);
            assert_eq!((names.as_str(), limits), expected, "{filters:?}");
        }
        let not_p = [(providers, MatchOp::Neq, "P")];
        assert_eq!(
            scoped(&[lacks, of_q.clone()], &not_p),
            ("x y".to_owned(), both_days)
        );
        let none = [(providers, MatchOp::Eq, "")];
        assert_eq!(
            scoped(&[any, of_q.clone()], &none),
            ("any".to_owned(), Some((1, 5)))
        );

        // One that has sent nothing holds nothing back.
        let with_never = [never.clone(), of_q.clone()];
        assert_eq!(
            scoped(&with_never, &[]),
            ("never y".to_owned(), Some((3, 12)))
        );
        assert_eq!(scoped(&[never], &[]), ("never".to_owned(), None));

        // Nor does one that is not sent by day, or has nothing complete.
        let not_by_day = ReportedRow {
            last_epoch: 1,
            ..source("coarse", &["C"], json!({"providers": ["P"]}))
        };
        let nothing_complete = ReportedRow {
            last_epoch: 1,
            ..source(
                "new",
                &["C"],
                json!({"providers": ["P"], "scope_keys": BY_DAY}),
            )
        };
        for other in [not_by_day, nothing_complete] {
            let name = other.source_id.clone();
            let beside = [other.clone(), of_q.clone()];
            assert_eq!(scoped(&beside, &[]).1, Some((0, 12)), "{name}");
            assert_eq!(scoped(&[other], &[]).1, Some(NONE), "{name}");
        }
    }

    /// T6, the lists by which a line is looked up.
    #[test]
    fn the_levels_of_the_figures() {
        let rows = [
            complete("x", "A", "P", [day(2, 0), day(9, 0)]),
            complete("y", "A", "Q", [day(3, 0), day(12, 0)]),
            complete("z", "B", "P", [day(4, 0), day(15, 0)]),
        ];
        let listed = |labels: &[Option<Tells>], side: Side, from: u32, until: u32| {
            let figures = in_scope(&rows, &[], labels)
                .figures()
                .expect("they delivered");
            let levels = figures.side(side, day(from, 0), day(until, 0));
            let number = |time: &u32| (time - day(1, 0)) / DAY + 1;
            let lists = levels.lists.iter().map(|list| {
                let values = list.values.iter();
                let values =
                    values.map(|(key, time)| format!("{}={}", key.join("/"), number(time)));
                values.collect::<Vec<_>>().join(" ")
            });
            (lists.collect::<Vec<_>>(), number(&levels.other))
        };
        let (start, cutoff) = (Side::Start, Side::Cutoff);
        let (accounts, providers, both) = ([ACCOUNT], [PROVIDER], [ACCOUNT, PROVIDER]);
        for (labels, side, expected, other) in [
            (&[None][..], start, &[][..], 2),
            (&[None], cutoff, &[], 9),
            (&accounts, start, &["B=4"], 2),
            (&accounts, cutoff, &["B=15"], 9),
            (&providers, start, &["Q=3"], 2),
            (&providers, cutoff, &["Q=12"], 9),
            (&both, start, &["A/Q=3", "B=4"], 2),
            (&both, cutoff, &["A/Q=12", "B=15"], 9),
        ] {
            let (lists, of_others) = listed(labels, side, 1, 30);
            assert_eq!(lists, expected, "{labels:?} {side:?}");
            assert_eq!(of_others, other, "{labels:?} {side:?}");
        }
        // Between two times at which they do not differ, and do in part.
        assert_eq!(listed(&both, cutoff, 1, 8), (vec![String::new(); 2], 8));
        assert_eq!(listed(&both, start, 5, 8), (vec![String::new(); 2], 5));
        assert_eq!(
            listed(&both, cutoff, 1, 12),
            (vec!["A/Q=12".to_owned(), "B=12".to_owned()], 9)
        );
    }
}
