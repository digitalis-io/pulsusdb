//! Which months count on which basis, whose figures they are, and in what
//! state each account's month is. Nothing else looks at the times of a
//! request.

use std::collections::{BTreeMap, BTreeSet};

use clickhouse::Row;
use pulsus_language::error::{Code, LanguageError};
use pulsus_language::matches::ValueTest;
use pulsus_language::period::{Range, mostly_held};
use pulsus_model::LabelMatcher;
use serde::{Deserialize, Serialize};

use super::month::{DAY_MS, Month};
use super::registry::{BASIS, BILLING_ACCOUNT, KIND, PROVIDER, REPORTED_GROSS};
use crate::manifest::Manifest;

/// A range that ends less than this before now reaches the present.
const PRESENT_MS: i64 = 5 * 60_000;
/// How far back the last published month is looked for.
const MONTHS_BACK: i32 = 24;
/// The bases that are always asked for.
const USUAL_BASES: [&str; 2] = ["location", "market"];

/// A provider's billing account.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(into = "(String, String)")]
pub struct Account {
    pub provider: String,
    pub billing_account: String,
}

impl From<(String, String)> for Account {
    fn from((provider, billing_account): (String, String)) -> Account {
        Account {
            provider,
            billing_account,
        }
    }
}

impl From<Account> for (String, String) {
    fn from(account: Account) -> (String, String) {
        (account.provider, account.billing_account)
    }
}

/// A filter's pattern, as it was sent, and why it was not read.
#[derive(Debug)]
pub struct UnreadPattern {
    pub pattern: String,
    pub error: pulsus_re2::RegexCompileError,
}

/// The filters of a question.
#[derive(Debug, Default)]
pub struct Filters(Vec<(String, ValueTest)>);

impl Filters {
    /// An error when one is a pattern that cannot be read.
    pub fn new(matchers: &[LabelMatcher]) -> Result<Filters, UnreadPattern> {
        let tests = matchers.iter().map(|matcher| {
            let test = ValueTest::new(matcher.op, &matcher.value);
            let test = test.map_err(|error| UnreadPattern {
                pattern: matcher.value.clone(),
                error,
            })?;
            Ok((matcher.key.clone(), test))
        });
        tests.collect::<Result<_, _>>().map(Filters)
    }

    fn keep(&self, label: &str, value: Option<&str>) -> bool {
        let of_label = self.0.iter().filter(|(name, _)| name == label);
        of_label.into_iter().all(|(_, test)| test.passes(value))
    }

    fn keep_account(&self, provider: &str, billing_account: Option<&str>) -> bool {
        self.keep(PROVIDER.label, Some(provider))
            && self.keep(BILLING_ACCOUNT.label, billing_account)
    }
}

// --- The times ---

/// Why there is no value, and no other reason is given.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NoValue {
    NothingDelivered,
    NothingMatches,
    BeginsAfterNow,
    MostOfNoMonth,
}

/// What the request's times pick.
#[derive(Debug)]
pub struct Times {
    now_ms: i64,
    this_month: Month,
    /// The months that count, in order.
    picked: Vec<Month>,
    reaches_present: bool,
}

impl Times {
    pub fn of(range: Range, now_ms: i64) -> Result<Times, NoValue> {
        if range.from_ms > now_ms {
            return Err(NoValue::BeginsAfterNow);
        }
        let months = Month::at(range.from_ms).up_to(Month::at(range.until_ms));
        let times = Times {
            now_ms,
            this_month: Month::at(now_ms),
            picked: months
                .filter(|month| mostly_held(month.range(), &range))
                .collect(),
            reaches_present: range.until_ms > now_ms - PRESENT_MS,
        };
        match times.picked.is_empty() && !times.reaches_present {
            true => Err(NoValue::MostOfNoMonth),
            false => Ok(times),
        }
    }

    /// The months of which the deliveries are needed: the first and the last.
    pub fn bounds(&self) -> (Month, Month) {
        let (first, last) = (self.picked.first(), self.picked.last());
        match self.reaches_present {
            true => {
                let back = self.months_back().0;
                (
                    first.map_or(back, |first| back.min(*first)),
                    self.this_month,
                )
            }
            false => (
                *first.unwrap_or(&self.this_month),
                *last.unwrap_or(&self.this_month),
            ),
        }
    }

    /// Those in which the last published month is looked for.
    fn months_back(&self) -> (Month, Month) {
        (self.this_month.plus(-MONTHS_BACK), self.this_month)
    }
}

// --- What has been delivered ---

/// The month's number, the epoch and the bases of a delivery.
type DeliveredMonth = (u32, u64, Vec<String>);

/// The provider, the account, its first month, the bases of all its deliveries
/// that count, and those of the months asked for.
type PublishedBy = (String, String, u32, Vec<String>, Vec<DeliveredMonth>);

/// A source as `deliveries_found` gives it.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct SourceRow {
    pub source_id: String,
    /// The newest.
    pub manifest: String,
    pub published: Vec<PublishedBy>,
    /// The account and the month of each import that was begun; 0 for a month
    /// that was not asked for.
    pub begun: Vec<(String, u32)>,
}

/// What is known of an account.
#[derive(Debug)]
struct Known {
    /// Those its source or a delivery of it names.
    bases: BTreeSet<String>,
    published_by_day: i64,
    first_month: Option<Month>,
    /// The epoch and the bases of the delivery that counts.
    delivered: BTreeMap<Month, (u64, Vec<String>)>,
    begun: BTreeSet<Month>,
}

/// The state of an account's month on a basis, in the order in which they are
/// told.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Held,
    NeverPublished,
    NoTotal,
    Unfinished,
    BeforeFirst,
    NotYet,
    NotKnown,
}

/// What the deliveries alone say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    /// The epoch of one that names the basis. Not a state yet.
    Delivery(u64),
    Not(State),
}

impl Found {
    fn is_delivery(&self) -> bool {
        matches!(self, Found::Delivery(_))
    }
}

/// The months after the last published one, as far as they were picked, of
/// one basis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Waiting {
    pub months: Vec<MonthsWaiting>,
    /// The last published month, if it stands in for those picked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub showing: Option<Month>,
    /// Nothing is held of any month that was looked at.
    pub no_figures: bool,
}

/// Months in which the same accounts lack a figure for the same reasons.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MonthsWaiting {
    pub months: Vec<Month>,
    pub states: Vec<AccountsIn>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AccountsIn {
    pub state: State,
    pub accounts: Vec<Account>,
    /// Whether it is the state of every account that publishes the basis. The
    /// text names none then.
    #[serde(skip)]
    pub is_of_all: bool,
}

/// A basis that is asked for.
#[derive(Debug)]
pub struct BasisAsked {
    pub name: String,
    /// The months that count on it.
    pub months: Vec<Month>,
    pub waiting: Option<Waiting>,
    /// Whether an account publishes it.
    pub is_published: bool,
}

/// What a question is about, once the deliveries are known.
#[derive(Debug)]
pub struct Question {
    now_ms: i64,
    /// Those that pass the filters.
    accounts: BTreeMap<Account, Known>,
    pub bases: Vec<BasisAsked>,
    /// The sources that began no import and pass the filters.
    pub undelivered: Vec<String>,
    pub no_value: Option<NoValue>,
}

/// Of each basis, each account's months and their states; no month where the
/// basis was never published.
pub type States = BTreeMap<String, Vec<(Account, Option<Month>, State)>>;

/// By basis, the provider, the account and the month of each delivery whose
/// rows have no figure on it.
pub type WithoutFigure = BTreeMap<String, Vec<(String, String, u32)>>;

/// The deliveries whose rows are to be read.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Chosen {
    pub epochs: BTreeSet<u64>,
    /// The basis and the month of each figure asked for.
    pub asked: BTreeSet<(String, Month)>,
}

impl Question {
    pub fn new(
        times: &Times,
        filters: &Filters,
        rows: &[SourceRow],
    ) -> Result<Question, LanguageError> {
        let (mut accounts, mut undelivered) = known(rows)?;
        let has_no_account = accounts.is_empty();
        undelivered.retain(|(provider, _)| filters.keep_account(provider, None));
        accounts.retain(|account, _| {
            filters.keep_account(&account.provider, Some(&account.billing_account))
        });
        let is_any = !accounts.is_empty() && filters.keep(KIND, Some(REPORTED_GROSS));
        let published = accounts.values().flat_map(|known| &known.bases);
        let bases: BTreeSet<String> = published
            .map(String::as_str)
            .chain(USUAL_BASES)
            .filter(|name| is_any && filters.keep(BASIS, Some(name)))
            .map(str::to_owned)
            .collect();
        let no_value = match () {
            () if !bases.is_empty() => None,
            () if accounts.is_empty() && !undelivered.is_empty() => None,
            () if has_no_account => Some(NoValue::NothingDelivered),
            () => Some(NoValue::NothingMatches),
        };
        let mut undelivered: Vec<String> =
            undelivered.into_iter().map(|(_, source)| source).collect();
        undelivered.sort_unstable();
        let mut question = Question {
            now_ms: times.now_ms,
            accounts,
            bases: Vec::new(),
            undelivered,
            no_value,
        };
        let bases = bases.into_iter().map(|name| question.basis(times, name));
        question.bases = bases.collect();
        Ok(question)
    }

    /// What is known of `account`'s `month` on `basis`, before its rows are
    /// read.
    fn found(&self, account: &Account, month: Month, basis: &str) -> Found {
        let Some(known) = self.accounts.get(account) else {
            return Found::Not(State::NotKnown);
        };
        let delivered = known.delivered.get(&month);
        if let Some((epoch, bases)) = delivered
            && bases.iter().any(|name| name == basis)
        {
            return Found::Delivery(*epoch);
        }
        let due_ms = month.range().until_ms + known.published_by_day * DAY_MS;
        Found::Not(match () {
            () if !known.bases.contains(basis) => State::NeverPublished,
            () if delivered.is_some() => State::NoTotal,
            () if known.begun.contains(&month) => State::Unfinished,
            () if known.first_month.is_some_and(|first| month < first) => State::BeforeFirst,
            () if self.now_ms < due_ms => State::NotYet,
            () => State::NotKnown,
        })
    }

    /// The accounts that publish `basis`.
    fn publishers<'a>(&'a self, basis: &'a str) -> impl Iterator<Item = &'a Account> + Clone {
        let accounts = self.accounts.iter();
        accounts.filter_map(move |(account, known)| known.bases.contains(basis).then_some(account))
    }

    /// The months that count on the basis `name`.
    fn basis(&self, times: &Times, name: String) -> BasisAsked {
        let is_published = self.publishers(&name).next().is_some();
        if !times.reaches_present || !is_published {
            return BasisAsked {
                name,
                months: times.picked.clone(),
                waiting: None,
                is_published,
            };
        }
        let last = self.last_published(times, &name);
        let picked = times
            .picked
            .iter()
            .filter(|month| **month <= times.this_month);
        let picked: Vec<Month> = picked.copied().collect();
        let counts = |month: &&Month| last.is_some_and(|last| **month <= last);
        let mut months: Vec<Month> = picked.iter().filter(counts).copied().collect();
        let showing = last.filter(|_| months.is_empty());
        months.extend(showing);
        // Those that are picked and do not count, or stand before the present.
        let after: Vec<Month> = match (showing, last) {
            (Some(shown), _) => shown.plus(1).up_to(times.this_month).collect(),
            (None, Some(last)) => picked.into_iter().filter(|month| *month > last).collect(),
            (None, None) if picked.is_empty() => vec![times.this_month],
            (None, None) => picked,
        };
        let waiting = Waiting {
            months: self.waiting(&after, &name),
            showing,
            no_figures: last.is_none(),
        };
        let says_something = !waiting.months.is_empty() || showing.is_some() || last.is_none();
        BasisAsked {
            name,
            months,
            waiting: says_something.then_some(waiting),
            is_published,
        }
    }

    /// The newest month that an account has delivered, while no account that
    /// delivers is not yet published.
    fn last_published(&self, times: &Times, basis: &str) -> Option<Month> {
        let (first, last) = times.months_back();
        let months = first.up_to(last);
        let found: Vec<Vec<Found>> = self
            .publishers(basis)
            .map(|account| {
                let of_month = |month| self.found(account, month, basis);
                months.clone().map(of_month).collect()
            })
            .filter(|found: &Vec<Found>| found.iter().any(Found::is_delivery))
            .collect();
        let is_last = |place: usize| {
            let of_month = || found.iter().map(|found| found[place]);
            of_month().any(|found| found.is_delivery())
                && of_month().all(|found| found != Found::Not(State::NotYet))
        };
        let last = months
            .enumerate()
            .filter(|(place, _)| is_last(*place))
            .last();
        last.map(|(_, month)| month)
    }

    /// Who lacks a figure in `months`, and why; months alike together.
    fn waiting(&self, months: &[Month], basis: &str) -> Vec<MonthsWaiting> {
        let mut groups: Vec<MonthsWaiting> = Vec::new();
        for month in months {
            let mut states: BTreeMap<State, Vec<Account>> = BTreeMap::new();
            for account in self.publishers(basis) {
                let state = match self.found(account, *month, basis) {
                    Found::Delivery(_) => State::Held,
                    Found::Not(state) => state,
                };
                states.entry(state).or_default().push(account.clone());
            }
            let is_of_all = states.len() == 1;
            states.remove(&State::Held);
            let states: Vec<AccountsIn> = states
                .into_iter()
                .map(|(state, accounts)| AccountsIn {
                    state,
                    accounts,
                    is_of_all,
                })
                .collect();
            match groups.iter_mut().find(|group| group.states == states) {
                Some(group) => group.months.push(*month),
                None => groups.push(MonthsWaiting {
                    months: vec![*month],
                    states,
                }),
            }
        }
        groups
    }

    /// The deliveries whose rows have the figures.
    pub fn chosen(&self) -> Chosen {
        let mut chosen = Chosen::default();
        for basis in &self.bases {
            for account in self.publishers(&basis.name) {
                for month in &basis.months {
                    if let Found::Delivery(epoch) = self.found(account, *month, &basis.name) {
                        chosen.epochs.insert(epoch);
                        chosen.asked.insert((basis.name.clone(), *month));
                    }
                }
            }
        }
        chosen
    }

    /// The one place where a delivery becomes [`State::Held`], or
    /// [`State::NoTotal`] if it is among those of its basis
    /// `without_figure`.
    pub fn states(&self, without_figure: &WithoutFigure) -> States {
        let of_basis = |basis: &BasisAsked| {
            let without: BTreeSet<(Account, Month)> = without_figure
                .get(&basis.name)
                .into_iter()
                .flatten()
                .map(|(provider, account, month)| {
                    let account = Account::from((provider.clone(), account.clone()));
                    (account, Month::numbered(*month))
                })
                .collect();
            let state =
                |account: &Account, month: Month| match self.found(account, month, &basis.name) {
                    Found::Not(state) => state,
                    Found::Delivery(_) if without.contains(&(account.clone(), month)) => {
                        State::NoTotal
                    }
                    Found::Delivery(_) => State::Held,
                };
            let accounts = self.accounts.iter().flat_map(|(account, known)| {
                match known.bases.contains(&basis.name) {
                    false => vec![(account.clone(), None, State::NeverPublished)],
                    true => basis
                        .months
                        .iter()
                        .map(|month| (account.clone(), Some(*month), state(account, *month)))
                        .collect(),
                }
            });
            (basis.name.clone(), accounts.collect())
        };
        self.bases.iter().map(of_basis).collect()
    }
}

type Accounts = BTreeMap<Account, Known>;
/// The provider and the ID of each source that began no import.
type Undelivered = Vec<(String, String)>;

impl Known {
    /// Of an account of which nothing but its source is known.
    fn of(manifest: &Manifest) -> Known {
        Known {
            bases: manifest.publishes.bases.iter().cloned().collect(),
            published_by_day: i64::from(manifest.published_by_day),
            first_month: None,
            delivered: BTreeMap::new(),
            begun: BTreeSet::new(),
        }
    }
}

/// What `rows` say of each account.
fn known(rows: &[SourceRow]) -> Result<(Accounts, Undelivered), LanguageError> {
    let mut sources = Vec::with_capacity(rows.len());
    for row in rows {
        let manifest = Manifest::parse(row.manifest.as_bytes()).map_err(|refused| {
            let text = format!(
                "the manifest of {} cannot be read: {refused}",
                row.source_id
            );
            LanguageError::new(Code::SourceUnavailable, text)
        })?;
        sources.push((manifest, row));
    }
    let mut accounts = Accounts::new();
    for (manifest, row) in &sources {
        for (provider, account, first_month, bases, months) in &row.published {
            let account = Account::from((provider.clone(), account.clone()));
            let known = accounts
                .entry(account)
                .or_insert_with(|| Known::of(manifest));
            known.bases.extend(bases.iter().cloned());
            known.first_month = Some(Month::numbered(*first_month));
            let months = months
                .iter()
                .map(|(month, epoch, bases)| (Month::numbered(*month), (*epoch, bases.clone())));
            known.delivered.extend(months);
        }
    }
    // An account is the source's that published it.
    for (manifest, row) in &sources {
        for (account, month) in &row.begun {
            let account = Account::from((manifest.provider.clone(), account.clone()));
            let known = accounts
                .entry(account)
                .or_insert_with(|| Known::of(manifest));
            if *month != 0 {
                known.begun.insert(Month::numbered(*month));
            }
        }
    }
    let undelivered = sources
        .into_iter()
        .filter(|(_, row)| row.published.is_empty() && row.begun.is_empty())
        .map(|(manifest, row)| (manifest.provider, row.source_id.clone()));
    Ok((accounts, undelivered.collect()))
}

#[cfg(test)]
mod tests {
    use pulsus_model::MatchOp;

    use super::*;
    use crate::query::Said;
    use crate::query::figures::Figures;
    use crate::query::month::text_of;
    use crate::query::notes::{period_read, texts};
    use crate::query::testing::{BOTH_BASES, filters, ms, question, source, times};

    const NOW: &str = "2026-12-28 12:00:00";
    const SIX_MONTHS: [u32; 6] = [202_606, 202_607, 202_608, 202_609, 202_610, 202_611];

    /// The months that count on each basis, and what is said of them.
    fn period(question: &Question) -> (Vec<String>, Vec<String>) {
        let months = question
            .bases
            .iter()
            .map(|basis| format!("{}: {}", basis.name, text_of(&basis.months)));
        let notes = period_read(question);
        (months.collect(), texts(&notes))
    }

    /// T2.
    #[test]
    fn the_months_of_a_range() {
        let aws = || source("aws", BOTH_BASES, 19);
        let to_november = vec![aws().with("P", &SIX_MONTHS, BOTH_BASES)];
        let to_october = vec![aws().with("P", &SIX_MONTHS[..5], BOTH_BASES)];
        let three = vec![
            source("p", BOTH_BASES, 10).with("P", &[202_610, 202_611], BOTH_BASES),
            source("q", BOTH_BASES, 21).with("Q", &[202_610], BOTH_BASES),
            source("r", BOTH_BASES, 10).with("R", &[202_610], BOTH_BASES),
        ];
        let year: Vec<u32> = (202_601..=202_612).collect();
        let without_december = vec![
            source("gcp", BOTH_BASES, 16).with("G", &year, BOTH_BASES),
            source("azure", BOTH_BASES, 19).with("Z", &year[..11], BOTH_BASES),
        ];
        let november = "2026-12: not yet published; showing 2026-11, the last published";
        for (from, until, now, rows, months, says) in [
            (
                "2026-06-30 23:00:00",
                "2026-07-31 22:59:59",
                NOW,
                &to_november,
                "2026-07",
                "",
            ),
            (
                "2026-11-01 04:00:00",
                "2026-12-01 04:59:59",
                NOW,
                &to_november,
                "2026-11",
                "",
            ),
            (
                "2026-10-31 15:00:00",
                "2026-11-30 14:59:59",
                NOW,
                &to_november,
                "2026-11",
                "",
            ),
            (
                "2026-11-01 12:00:00",
                "2026-11-30 12:00:00",
                NOW,
                &to_november,
                "2026-11",
                "",
            ),
            ("2026-11-01", "2026-11-16", NOW, &to_november, "2026-11", ""),
            (
                "2026-11-28 12:00:00",
                NOW,
                NOW,
                &to_november,
                "2026-11",
                november,
            ),
            (
                "2026-12-21 12:00:00",
                NOW,
                NOW,
                &to_november,
                "2026-11",
                november,
            ),
            ("2026-12-01", NOW, NOW, &to_november, "2026-11", november),
            (
                "2026-11-10 12:00:00",
                "2026-12-10 12:00:00",
                "2026-12-10 12:00:00",
                &to_october,
                "2026-10",
                "2026-11 to 2026-12: not yet published; showing 2026-10, the last published",
            ),
            (
                "2026-11-20",
                "2026-12-20",
                "2026-12-20",
                &three,
                "2026-10",
                "2026-11: not yet published (q Q), not known (r R); 2026-12: not yet published; \
                 showing 2026-10, the last published",
            ),
            (
                "2026-06-28 12:00:00",
                NOW,
                NOW,
                &to_november,
                "2026-07 to 2026-11",
                "2026-12: not yet published",
            ),
            (
                "2026-01-17 12:00:00",
                "2027-01-17 12:00:00",
                "2027-01-17 12:00:00",
                &without_december,
                "2026-02 to 2026-11",
                "2026-12: not yet published (azure Z); 2027-01: not yet published",
            ),
            // Five minutes ago is the past, a second less is not.
            (
                "2026-11-10 11:55:00",
                "2026-12-10 11:55:00",
                "2026-12-10 12:00:00",
                &to_october,
                "2026-11",
                "",
            ),
            (
                "2026-11-10 11:55:01",
                "2026-12-10 11:55:01",
                "2026-12-10 12:00:00",
                &to_october,
                "2026-10",
                "2026-11 to 2026-12: not yet published; showing 2026-10, the last published",
            ),
        ] {
            let found = period(&question(&times(from, until, now), rows));
            let bases = BOTH_BASES.iter().map(|basis| format!("{basis}: {months}"));
            let says: Vec<String> = (!says.is_empty())
                .then(|| says.to_owned())
                .into_iter()
                .collect();
            assert_eq!(found, (bases.collect(), says), "{from} to {until} at {now}");
        }

        for (from, until, why) in [
            ("2026-11-16", "2026-12-01", NoValue::MostOfNoMonth),
            ("2026-11-10", "2026-11-20", NoValue::MostOfNoMonth),
            ("2027-02-01", "2027-03-01", NoValue::BeginsAfterNow),
        ] {
            let range = Range {
                from_ms: ms(from),
                until_ms: ms(until),
            };
            assert_eq!(
                Times::of(range, ms(NOW)).err(),
                Some(why),
                "{from} to {until}"
            );
        }

        // Each basis by itself.
        let uneven = [aws().with("P", &SIX_MONTHS[..5], BOTH_BASES).with(
            "P",
            &SIX_MONTHS[5..],
            &["market"],
        )];
        let range = times("2026-11-10", "2026-12-10", "2026-12-10");
        let of_october = "2026-11: no total on this basis; 2026-12: not yet published; showing \
                          2026-10, the last published";
        assert_eq!(
            period(&question(&range, &uneven)),
            (
                vec!["location: 2026-10".to_owned(), "market: 2026-11".to_owned()],
                vec![format!("location: {of_october}")]
            )
        );

        // What is asked of the server: 25 months, or those picked.
        let bounds = |from, until, now| {
            let (first, last) = times(from, until, now).bounds();
            format!("{first} {last}")
        };
        assert_eq!(bounds("2026-12-21", NOW, NOW), "2024-12 2026-12");
        assert_eq!(bounds("2023-01-01", NOW, NOW), "2023-01 2026-12");
        assert_eq!(bounds("2025-01-01", "2026-01-01", NOW), "2025-01 2025-12");
    }

    fn account(provider: &str, billing_account: &str) -> Account {
        Account::from((provider.to_owned(), billing_account.to_owned()))
    }

    /// T3.
    #[test]
    fn the_state_of_an_account() {
        let november = Month::numbered(202_611);
        let past = |now: &str| times("2026-11-01", "2026-12-01", now);
        let state_at = |now: &str, row: SourceRow, basis: &str| {
            let question = question(&past(now), &[row]);
            let (account, _) = question.accounts.first_key_value().expect("an account");
            let found = question.found(account, november, basis);
            let states = question.states(&WithoutFigure::new());
            let in_states = states[basis]
                .iter()
                .map(|(_, month, state)| (*month, *state))
                .collect::<Vec<_>>();
            (found, in_states)
        };
        let gcp = || source("gcp", &["location"], 21);
        let location: &[&str] = &["location"];
        let held = (
            Found::Delivery(202_611),
            vec![(Some(november), State::Held)],
        );
        assert_eq!(
            state_at(NOW, gcp().with("G", &[202_611], location), "location"),
            held
        );
        // A delivery's basis counts, whatever the manifest names.
        assert_eq!(
            state_at(NOW, gcp().with("G", &[202_611], BOTH_BASES), "market"),
            held
        );
        let to_october = || gcp().with("G", &[202_610], location);
        let first_later = || gcp().with("G", &[202_612], location);
        for (now, row, basis, state) in [
            (NOW, to_october(), "market", State::NeverPublished),
            // The month has a delivery, but nothing ever names the basis.
            (
                NOW,
                gcp().with("G", &[202_611], location),
                "market",
                State::NeverPublished,
            ),
            (
                NOW,
                gcp()
                    .with("G", &[202_610], BOTH_BASES)
                    .with("G", &[202_611], location),
                "market",
                State::NoTotal,
            ),
            (
                NOW,
                gcp()
                    .with("G", &[202_610], BOTH_BASES)
                    .with("G", &[202_611], location)
                    .beginning("G", 202_611),
                "market",
                State::NoTotal,
            ),
            (
                NOW,
                to_october().beginning("G", 202_611),
                "location",
                State::Unfinished,
            ),
            (
                NOW,
                first_later().beginning("G", 202_611),
                "location",
                State::Unfinished,
            ),
            (NOW, first_later(), "location", State::BeforeFirst),
            ("2026-12-10", first_later(), "location", State::BeforeFirst),
            (
                "2026-12-21 23:59:59",
                to_october(),
                "location",
                State::NotYet,
            ),
            ("2026-12-22", to_october(), "location", State::NotKnown),
            // Known from an import alone.
            (
                "2026-12-10",
                gcp().beginning("G", 202_610),
                "location",
                State::NotYet,
            ),
            (NOW, gcp().beginning("G", 0), "location", State::NotKnown),
        ] {
            let ctx = format!("{now}: {row:?} on {basis}");
            let (found, states) = state_at(now, row, basis);
            assert_eq!(found, Found::Not(state), "{ctx}");
            let month = (state != State::NeverPublished).then_some(november);
            assert_eq!(states, [(month, state)], "{ctx}");
        }

        // Only the rows tell that a delivery has no figure on a basis it names.
        let b7 = [source("gcp", BOTH_BASES, 21).with("G", &[202_212, 202_301], BOTH_BASES)];
        let b7 = question(&times("2022-12-01", "2023-02-01", NOW), &b7);
        let december = Month::numbered(202_212);
        for basis in BOTH_BASES {
            let found = b7.found(&account("gcp", "G"), december, basis);
            assert_eq!(found, Found::Delivery(202_212), "{basis}");
        }
        let without = vec![("gcp".to_owned(), "G".to_owned(), 202_212)];
        let states = b7.states(&WithoutFigure::from([("market".to_owned(), without)]));
        let of = |basis: &str| {
            states[basis]
                .iter()
                .map(|(_, _, state)| *state)
                .collect::<Vec<_>>()
        };
        assert_eq!(of("location"), [State::Held, State::Held]);
        assert_eq!(of("market"), [State::NoTotal, State::Held]);
    }

    /// The rest of T3: whose month is waited for, and who is told of.
    #[test]
    fn who_holds_a_month_back() {
        let last_30_days = || times("2026-11-10", "2026-12-10", "2026-12-10");
        let shown = |rows: &[SourceRow]| {
            let question = question(&last_30_days(), rows);
            let answer = Said::of(&question, &Figures::default(), &[]);
            (period(&question).0[0].clone(), answer.warnings)
        };
        let gcp = || source("gcp", BOTH_BASES, 21);
        let aws = || source("aws", BOTH_BASES, 21);
        let of_november = gcp().with("G", &[202_610, 202_611], BOTH_BASES);
        let november_alone = "location, market: without 1 account: not yet published for 2026-11 \
                              (aws P)";
        // One that only began an import for October holds nothing back.
        assert_eq!(
            shown(&[of_november.clone(), aws().beginning("P", 202_610)]),
            (
                "location: 2026-11".to_owned(),
                vec![november_alone.to_owned()]
            )
        );
        // So does one that has delivered before, and began November.
        let begun = aws()
            .with("P", &[202_610], BOTH_BASES)
            .beginning("P", 202_611);
        assert_eq!(
            shown(&[of_november.clone(), begun]),
            (
                "location: 2026-11".to_owned(),
                vec![
                    "location, market: without 1 account: published, not captured: delivery \
                     unfinished for 2026-11 (aws P)"
                        .to_owned()
                ]
            )
        );
        // One that has delivered does, until its day is over.
        assert_eq!(
            shown(&[of_november, aws().with("P", &[202_610], BOTH_BASES)]),
            (
                "location: 2026-10".to_owned(),
                vec![
                    "2026-11: not yet published (aws P); 2026-12: not yet published; showing \
                     2026-10, the last published"
                        .to_owned()
                ]
            )
        );
        // The last published month is looked for in 24 months.
        for (month, expected) in [(202_412, "location: 2024-12"), (202_411, "location: ")] {
            let (months, warnings) = shown(&[gcp().with("G", &[month], BOTH_BASES)]);
            assert_eq!(months, expected, "{month}");
            let nothing = warnings[0].ends_with("; no figures for the last 24 months");
            assert_eq!(nothing, month == 202_411, "{warnings:?}");
        }
        // The newest manifest no longer names what October's delivery did.
        let dropped = source("gcp", &["location"], 21)
            .with("G", &[202_610], BOTH_BASES)
            .with("G", &[202_611], &["location"]);
        let range = times("2026-11-01", "2026-12-01", NOW);
        let answer = Said::of(&question(&range, &[dropped]), &Figures::default(), &[]);
        assert_eq!(
            answer.warnings,
            ["market: without 1 account: no total on this basis for 2026-11 (gcp G)"]
        );
    }

    /// The rest of T3: a source that began no import.
    #[test]
    fn a_source_without_an_import() {
        let range = times("2026-11-01", "2026-12-01", NOW);
        let oci = || source("oci", BOTH_BASES, 12);
        let aws = source("aws", BOTH_BASES, 21).with("P-1", &[202_611], BOTH_BASES);
        let warnings = |rows: &[SourceRow], of: &[(&str, MatchOp, &str)]| {
            let question = Question::new(&range, &filters(of), rows).expect("a question");
            Said::of(&question, &Figures::default(), &[]).warnings
        };
        let told = ["nothing delivered yet: oci-main"];
        assert_eq!(warnings(&[oci()], &[]), told);
        assert_eq!(
            warnings(&[], &[]),
            ["no carbon figures have been delivered"]
        );
        let both = [aws, oci()];
        for of in [
            &[][..],
            &[("provider", MatchOp::Eq, "oci")],
            &[("billing_account", MatchOp::Neq, "P-1")],
            &[("billing_account", MatchOp::Nre, ".+")],
            &[("billing_account", MatchOp::Eq, "")],
        ] {
            assert_eq!(warnings(&both, of), told, "{of:?}");
        }
        for of in [
            &[("provider", MatchOp::Eq, "aws")][..],
            &[("billing_account", MatchOp::Eq, "P-1")],
            &[("billing_account", MatchOp::Re, ".+")],
        ] {
            assert_eq!(warnings(&both, of), [""; 0], "{of:?}");
        }
        for of in [
            ("provider", MatchOp::Eq, "gcp"),
            ("basis", MatchOp::Eq, "market_hourly"),
            ("kind", MatchOp::Eq, "x"),
        ] {
            let found = warnings(&both[..1], &[of]);
            assert_eq!(found, ["nothing matches the filters"], "{of:?}");
        }
        let kind = [("kind", MatchOp::Eq, "reported_gross")];
        assert_eq!(warnings(&both[..1], &kind), [""; 0]);
    }
}
