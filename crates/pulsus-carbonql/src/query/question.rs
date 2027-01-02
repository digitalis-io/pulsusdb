//! Which months count on which basis, whose figures they are, and in what
//! state each account's month is. Nothing else looks at the times of a
//! request.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat};
use clickhouse::Row;
use pulsus_language::error::{Code, LanguageError};
use pulsus_language::matches::ValueTest;
use pulsus_language::period::{Range, mostly_held};
use pulsus_model::{LabelMatcher, MatchOp};
use serde::{Deserialize, Serialize, Serializer};

use super::month::{DAY_MS, Month};
use super::registry::{
    BASIS, BILLING_ACCOUNT, KIND, PROVIDER, REASON, REPORTED_GROSS, STATE, SUB_ACCOUNT,
    project_label,
};
use crate::manifest::Manifest;
use crate::outcomes::Outcome;
use crate::reader::Project;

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

#[derive(Debug)]
struct Filter {
    label: String,
    test: ValueTest,
    /// The one value that passes, if it is written out.
    is: Option<String>,
}

/// The filters of a question.
#[derive(Debug, Default)]
pub struct Filters(Vec<Filter>);

impl Filters {
    /// An error when one is a pattern that cannot be read.
    pub fn new(matchers: &[LabelMatcher]) -> Result<Filters, UnreadPattern> {
        let tests = matchers.iter().map(|matcher| {
            let test = ValueTest::new(matcher.op, &matcher.value);
            let test = test.map_err(|error| UnreadPattern {
                pattern: matcher.value.clone(),
                error,
            })?;
            Ok(Filter {
                label: matcher.key.clone(),
                test,
                is: (matcher.op == MatchOp::Eq).then(|| matcher.value.clone()),
            })
        });
        tests.collect::<Result<_, _>>().map(Filters)
    }

    fn of(&self, label: &str) -> impl Iterator<Item = &Filter> {
        self.0.iter().filter(move |filter| filter.label == label)
    }

    pub(super) fn keep(&self, label: &str, value: Option<&str>) -> bool {
        self.of(label).all(|filter| filter.test.passes(value))
    }

    /// The value that a filter on `label` writes out, if all others on it let
    /// it pass.
    pub(super) fn written_out(&self, label: &str) -> Option<&str> {
        let value = self.of(label).find_map(|filter| filter.is.as_deref())?;
        (!value.is_empty() && self.keep(label, Some(value))).then_some(value)
    }

    fn keep_account(&self, provider: &str, billing_account: Option<&str>) -> bool {
        self.keep(PROVIDER.label, Some(provider))
            && self.keep(BILLING_ACCOUNT.label, billing_account)
    }

    /// Whether they keep a source of which nothing but its provider is known.
    fn keep_source(&self, provider: &str) -> bool {
        let unknown = [SUB_ACCOUNT, STATE, REASON];
        self.keep_account(provider, None) && unknown.iter().all(|label| self.keep(label, None))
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

/// The month's number, the epoch, the bases and the sub-accounts of a
/// delivery.
type DeliveredMonth = (u32, u64, Vec<String>, Vec<Project>);

/// The provider, the account, its first month, the bases of all its deliveries
/// that count, those of the months asked for, and the sub-accounts of all.
type PublishedBy = (
    String,
    String,
    u32,
    Vec<String>,
    Vec<DeliveredMonth>,
    Vec<Project>,
);

/// The provider, the account, the month, the outcome, the sender's reason,
/// when it was read, and when that outcome was first read since another one.
type ReadOf = (String, String, u32, String, String, i64, i64);

/// A source as `deliveries_found` gives it. Times are in Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct SourceRow {
    pub source_id: String,
    /// The newest.
    pub manifest: String,
    pub published: Vec<PublishedBy>,
    /// The account and the month of each import that was begun, and when the
    /// newest was read; 0 for a month that was not asked for.
    pub begun: Vec<(String, u32, i64)>,
    /// The accounts of which it ever said that a read went wrong.
    pub reported: Vec<(String, String)>,
    /// The last read of each account's month, where it went wrong.
    pub reads: Vec<ReadOf>,
}

/// A delivery that counts.
#[derive(Debug)]
struct Delivered {
    epoch: u64,
    bases: Vec<String>,
    /// As their label has them.
    sub_accounts: Vec<String>,
}

/// The last read of an account's month, which went wrong. Times are in Unix
/// milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BadRead {
    pub outcome: &'static Outcome,
    /// The sender's; empty: none.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "read_at", serialize_with = "as_time")]
    pub read_at_ms: i64,
    /// The first read with this outcome since the last one with another.
    #[serde(rename = "since", serialize_with = "as_time")]
    pub since_ms: i64,
}

/// Such as `2026-12-20T06:00:00.000Z`.
fn as_time<Writer: Serializer>(time_ms: &i64, writer: Writer) -> Result<Writer::Ok, Writer::Error> {
    let time = DateTime::from_timestamp_millis(*time_ms).unwrap_or_default();
    writer.collect_str(&time.to_rfc3339_opts(SecondsFormat::Millis, true))
}

/// What is known of an account.
#[derive(Debug)]
struct Known {
    /// Those its source or a delivery of it names.
    bases: BTreeSet<String>,
    published_by_day: i64,
    first_month: Option<Month>,
    /// The delivery that counts.
    delivered: BTreeMap<Month, Delivered>,
    /// Those that its deliveries name, of whatever month.
    sub_accounts: BTreeSet<String>,
    /// When the newest import was read.
    begun: BTreeMap<Month, i64>,
    bad_reads: BTreeMap<Month, BadRead>,
}

/// The state of an account's month on a basis, in the order in which they are
/// told.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum State {
    Held,
    NeverPublished,
    NoTotal,
    Unfinished,
    /// What its last read came to.
    Read(&'static Outcome),
    BeforeFirst,
    NotYet,
    NotKnown,
}

impl State {
    pub fn name(self) -> &'static str {
        match self {
            State::Held => "held",
            State::NeverPublished => "never_published",
            State::NoTotal => "no_total",
            State::Unfinished => "unfinished",
            State::Read(outcome) => outcome.name,
            State::BeforeFirst => "before_first",
            State::NotYet => "not_yet",
            State::NotKnown => "not_known",
        }
    }
}

impl Serialize for State {
    fn serialize<Writer: Serializer>(&self, writer: Writer) -> Result<Writer::Ok, Writer::Error> {
        writer.serialize_str(self.name())
    }
}

/// What the deliveries and the reads say, before rows are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Found {
    /// The epoch of the one that counts.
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
        undelivered.retain(|(provider, _)| filters.keep_source(provider));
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

    /// The state of `account`'s `month`, whatever the basis: the first that
    /// fits. Nothing else decides it.
    pub(super) fn month_of(&self, account: &Account, month: Month) -> Found {
        let Some(known) = self.accounts.get(account) else {
            return Found::Not(State::NotKnown);
        };
        if let Some(delivered) = known.delivered.get(&month) {
            return Found::Delivery(delivered.epoch);
        }
        let is_due = self.now_ms >= month.range().until_ms + known.published_by_day * DAY_MS;
        let bad_read = known.bad_reads.get(&month);
        let is_unfinished = known.begun.get(&month).is_some_and(|begun_ms| {
            // A failure that was read after it says more.
            bad_read.is_none_or(|read| read.read_at_ms < *begun_ms)
        });
        let told = bad_read.filter(|read| is_due || read.outcome.is_told_at_once);
        Found::Not(match told {
            _ if is_unfinished => State::Unfinished,
            Some(read) => State::Read(read.outcome),
            None if known.first_month.is_some_and(|first| month < first) => State::BeforeFirst,
            None if !is_due => State::NotYet,
            None => State::NotKnown,
        })
    }

    /// [`Question::month_of`] for a basis, which a delivery may not name.
    fn found(&self, account: &Account, month: Month, basis: &str) -> Found {
        let known = self.accounts.get(account);
        if known.is_some_and(|known| !known.bases.contains(basis)) {
            return Found::Not(State::NeverPublished);
        }
        let delivered = known.and_then(|known| known.delivered.get(&month));
        let lacks_it = |delivered: &Delivered| !delivered.bases.iter().any(|name| name == basis);
        match delivered.is_some_and(lacks_it) {
            true => Found::Not(State::NoTotal),
            false => self.month_of(account, month),
        }
    }

    pub(super) fn accounts(&self) -> impl Iterator<Item = &Account> {
        self.accounts.keys()
    }

    /// The last read of `account`'s `month`, if it went wrong.
    pub(super) fn bad_read(&self, account: &Account, month: Month) -> Option<&BadRead> {
        self.accounts.get(account)?.bad_reads.get(&month)
    }

    /// The sub-accounts that `account`'s deliveries name, of whatever month.
    pub(super) fn sub_accounts(&self, account: &Account) -> impl Iterator<Item = &String> {
        let known = self.accounts.get(account).into_iter();
        known.flat_map(|known| &known.sub_accounts)
    }

    /// Whether the delivery that counts for `account`'s `month` has a row of
    /// `sub_account`.
    pub(super) fn is_named(&self, account: &Account, month: Month, sub_account: &str) -> bool {
        let known = self.accounts.get(account);
        let delivered = known.and_then(|known| known.delivered.get(&month));
        delivered.is_some_and(|delivered| {
            let mut names = delivered.sub_accounts.iter();
            names.any(|name| name == sub_account)
        })
    }

    /// The months of any basis that is published: those that count, and those
    /// that are picked and are not published.
    pub(super) fn months(&self) -> BTreeSet<Month> {
        let published = self.bases.iter().filter(|basis| basis.is_published);
        let of_basis = |basis: &BasisAsked| {
            let waiting = basis.waiting.iter().flat_map(|waiting| &waiting.months);
            let waiting = waiting.flat_map(|group| group.months.clone());
            let months: Vec<Month> = basis.months.iter().copied().chain(waiting).collect();
            months
        };
        published.flat_map(of_basis).collect()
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
/// The provider and the ID of each source that began no import and said
/// nothing of a read.
type Undelivered = Vec<(String, String)>;

impl Known {
    /// Of an account of which nothing but its source is known.
    fn of(manifest: &Manifest) -> Known {
        Known {
            bases: manifest.publishes.bases.iter().cloned().collect(),
            published_by_day: i64::from(manifest.published_by_day),
            first_month: None,
            delivered: BTreeMap::new(),
            sub_accounts: BTreeSet::new(),
            begun: BTreeMap::new(),
            bad_reads: BTreeMap::new(),
        }
    }
}

fn labels_of(sub_accounts: &[Project]) -> impl Iterator<Item = String> {
    sub_accounts.iter().map(project_label)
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
        for (provider, account, first_month, bases, months, sub_accounts) in &row.published {
            let account = Account::from((provider.clone(), account.clone()));
            let known = accounts
                .entry(account)
                .or_insert_with(|| Known::of(manifest));
            known.bases.extend(bases.iter().cloned());
            known.first_month = Some(Month::numbered(*first_month));
            known.sub_accounts.extend(labels_of(sub_accounts));
            let months = months.iter().map(|(month, epoch, bases, sub_accounts)| {
                let delivered = Delivered {
                    epoch: *epoch,
                    bases: bases.clone(),
                    sub_accounts: labels_of(sub_accounts).collect(),
                };
                (Month::numbered(*month), delivered)
            });
            known.delivered.extend(months);
        }
    }
    // An account is the source's that published it, or else began an import of
    // it, or else said something of a read.
    for (manifest, row) in &sources {
        for (account, month, read_at_ms) in &row.begun {
            let account = Account::from((manifest.provider.clone(), account.clone()));
            let known = accounts
                .entry(account)
                .or_insert_with(|| Known::of(manifest));
            if *month != 0 {
                let newest = known.begun.entry(Month::numbered(*month));
                let newest = newest.or_insert(*read_at_ms);
                *newest = (*newest).max(*read_at_ms);
            }
        }
    }
    for (manifest, row) in &sources {
        for account in &row.reported {
            let account = Account::from(account.clone());
            accounts
                .entry(account)
                .or_insert_with(|| Known::of(manifest));
        }
        for (provider, account, month, outcome, reason, read_at_ms, since_ms) in &row.reads {
            let account = Account::from((provider.clone(), account.clone()));
            let known = accounts
                .entry(account)
                .or_insert_with(|| Known::of(manifest));
            if let Some(outcome) = Outcome::named(outcome) {
                let read = BadRead {
                    outcome,
                    reason: reason.clone(),
                    read_at_ms: *read_at_ms,
                    since_ms: *since_ms,
                };
                known.bad_reads.insert(Month::numbered(*month), read);
            }
        }
    }
    let undelivered = sources
        .into_iter()
        .filter(|(_, row)| {
            row.published.is_empty() && row.begun.is_empty() && row.reported.is_empty()
        })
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
    use crate::query::testing::{BOTH_BASES, asked, filters, ms, question, source, times};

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

    /// The state and the reason of each account's month, as
    /// `carbonql:coverage` tells them on `now` of the 30 days before `until`.
    fn told(until: &str, now: &str, rows: &[SourceRow]) -> Vec<[String; 4]> {
        let query = "sum_over_time(carbonql:coverage[30d])";
        let answer = asked(query, [until, now], 100, rows).expect("an answer");
        let series = answer.series.iter().map(|one| {
            ["billing_account", "months", "state", "reason"].map(|label| {
                let found = one.labels.iter().find(|(name, _)| name == label);
                found.map_or_else(String::new, |(_, value)| value.clone())
            })
        });
        series.collect()
    }

    /// T4.
    #[test]
    fn each_outcome_once() {
        let read = ["2026-12-20 06:00:00", "2026-12-10 06:00:00"];
        let november = |now: &str, row: SourceRow| {
            let [[_, _, state, reason]] = told("2026-12-01", now, &[row])
                .try_into()
                .expect("one account");
            (state, reason)
        };
        let not_yet = "not yet published";
        let whole = "not known: the export does not hold the whole account";
        let in_export = "not in the customer's export";
        for (outcome, without, before, beside) in [
            (
                "denied",
                "access denied",
                None,
                "access denied since 2026-12-10",
            ),
            (
                "read_failed",
                "published, not captured",
                None,
                "could not be read since 2026-12-10",
            ),
            ("not_whole", whole, None, "no whole export since 2026-12-10"),
            (
                "not_listed",
                "not known: the sign-in does not see it",
                None,
                "not seen by the sign-in since 2026-12-10",
            ),
            (
                "not_in_export",
                in_export,
                None,
                "not in the customer's export since 2026-12-10",
            ),
            ("gone", "no longer offered by the cloud", None, ""),
            (
                "empty_answer",
                "not known: the last read returned nothing",
                Some(not_yet),
                "reads return nothing since 2026-12-10",
            ),
            (
                "not_yet_published",
                "due, but not yet published",
                Some(not_yet),
                "read as not yet published since 2026-12-10",
            ),
        ] {
            let pair = |state: &str, reason: &str| (state.to_owned(), reason.to_owned());
            let missing = || {
                let row = source("gcp", BOTH_BASES, 21).with("G", &[202_610], BOTH_BASES);
                row.reading("G", 202_611, outcome, read)
            };
            let held = || missing().with("G", &[202_611], BOTH_BASES);
            let (on_the_day, after) = ("2026-12-21 23:59:59", "2026-12-22");
            assert_eq!(november(after, missing()), pair(outcome, without));
            let expected = before.map_or(pair(outcome, without), |reason| pair("not_yet", reason));
            assert_eq!(november(on_the_day, missing()), expected, "{outcome}");
            for now in [on_the_day, after] {
                assert_eq!(november(now, held()), pair("whole", beside), "{outcome}");
            }

            // The same words beside the emissions.
            let range = times("2026-11-01", "2026-12-01", after);
            let warnings = |row| {
                let question = question(&range, &[row]);
                Said::of(&question, &Figures::default(), &[]).warnings
            };
            let both = "location, market";
            let text = format!("{both}: without 1 account: {without} for 2026-11 (gcp G)");
            assert_eq!(warnings(missing()), [text]);
            let text =
                format!("{both}: 1 account shows an earlier read: gcp G for 2026-11, {beside}");
            let expected: &[String] = if beside.is_empty() { &[] } else { &[text] };
            assert_eq!(warnings(held()), expected);
        }
    }

    /// T5: which of several things that are known is the state. Which read is
    /// the last is said by ClickHouse, and tested there.
    #[test]
    fn the_last_read_speaks() {
        let gcp = || source("gcp", BOTH_BASES, 21);
        let to_october = || gcp().with("G", &[202_610], BOTH_BASES);
        let on_20 = ["2026-12-20 06:00:00"; 2];
        let state = |month: u32, now: &str, rows: &[SourceRow]| {
            let question = question(&times("2026-11-01", "2026-12-01", now), rows);
            let (account, _) = question.accounts.first_key_value().expect("an account");
            match question.month_of(account, Month::numbered(month)) {
                Found::Delivery(_) => "whole",
                Found::Not(state) => state.name(),
            }
        };
        let (before, over) = ("2026-12-21", "2026-12-22");
        let begun = |row: SourceRow, read_at| row.beginning_at("G", 202_611, read_at);
        let denied = || to_october().reading("G", 202_611, "denied", on_20);
        let to_november = || gcp().with("G", &[202_611], BOTH_BASES);
        for (now, row, expected) in [
            (over, begun(to_november(), "2026-12-21"), "whole"),
            (over, begun(denied(), "2026-12-20 05:59:59"), "denied"),
            (over, begun(denied(), "2026-12-20 06:00:00"), "denied"),
            (over, begun(denied(), "2026-12-20 06:00:01"), "unfinished"),
            (
                over,
                begun(
                    gcp().with("G", &[202_612], BOTH_BASES),
                    "2026-12-20 06:00:00",
                ),
                "unfinished",
            ),
            (
                before,
                begun(to_october(), "2026-12-20 06:00:00"),
                "unfinished",
            ),
            (before, denied(), "denied"),
            (
                over,
                gcp()
                    .with("G", &[202_612], BOTH_BASES)
                    .reading("G", 202_611, "denied", on_20),
                "denied",
            ),
            (
                before,
                gcp().with("G", &[202_612], BOTH_BASES),
                "before_first",
            ),
            (before, to_october(), "not_yet"),
            (over, to_october(), "not_known"),
            // Known from a record alone, also from an old one.
            (over, gcp().reading("G", 202_611, "gone", on_20), "gone"),
            (
                over,
                gcp().reading("G", 202_501, "denied", on_20),
                "not_known",
            ),
        ] {
            let ctx = format!("{now}: {row:?}");
            assert_eq!(state(202_611, now, &[row]), expected, "{ctx}");
        }

        // What was read goes before what other months let conclude.
        let of_june = gcp().with("G", &[202_606], BOTH_BASES).reading(
            "G",
            202_605,
            "empty_answer",
            ["2026-07-01"; 2],
        );
        let of_june = [of_june];
        assert_eq!(state(202_605, over, &of_june), "empty_answer");
        assert_eq!(state(202_604, over, &of_june), "before_first");
        assert_eq!(state(202_606, over, &of_june), "whole");

        // For a basis.
        let location: &[&str] = &["location"];
        let of_basis = |row: SourceRow| {
            let question = question(&times("2026-11-01", "2026-12-01", over), &[row]);
            let (account, _) = question.accounts.first_key_value().expect("an account");
            question.found(account, Month::numbered(202_611), "market")
        };
        let only = || source("gcp", location, 21).with("G", &[202_611], location);
        let named_before = || only().with("G", &[202_610], BOTH_BASES);
        let without_it = source("gcp", location, 21).reading("G", 202_611, "denied", on_20);
        let of_denied = Outcome::named("denied").expect("an outcome");
        for (row, expected) in [
            (to_november(), Found::Delivery(202_611)),
            (named_before(), Found::Not(State::NoTotal)),
            (only(), Found::Not(State::NeverPublished)),
            (without_it, Found::Not(State::NeverPublished)),
            (denied(), Found::Not(State::Read(of_denied))),
        ] {
            assert_eq!(of_basis(row.clone()), expected, "{row:?}");
        }

        // One account from two sources has one state.
        let mut one = gcp().reading("G", 202_611, "denied", on_20);
        one.source_id = "gcp-one".to_owned();
        one.reads.clear();
        let two = [one, to_november()];
        let range = times("2026-11-01", "2026-12-01", over);
        assert_eq!(question(&range, &two).accounts.len(), 1);
        assert_eq!(question(&range, &two).undelivered, [""; 0]);
        assert_eq!(state(202_611, over, &two), "whole");
    }

    /// The rest of T5: a cloud that could not be read holds no month back.
    #[test]
    fn who_was_read_holds_nothing_back() {
        let at = |now: &str, rows: &[SourceRow]| {
            let question = question(&times("2026-11-10", now, now), rows);
            period(&question).0[0].clone()
        };
        let published = || source("p", BOTH_BASES, 10).with("P", &[202_610, 202_611], BOTH_BASES);
        let other =
            |provider: &str| source(provider, BOTH_BASES, 21).with("A", &[202_610], BOTH_BASES);
        let read = |provider: &str, outcome: &str| {
            other(provider).reading("A", 202_611, outcome, ["2026-12-09"; 2])
        };
        let (before, over) = ("2026-12-10", "2026-12-22");
        let november = "location: 2026-11";
        let october = "location: 2026-10";
        assert_eq!(
            at(
                before,
                &[published(), read("q", "denied"), read("r", "denied")]
            ),
            november
        );
        assert_eq!(
            at(over, &[published(), read("q", "not_yet_published")]),
            november
        );
        assert_eq!(
            at(before, &[published(), read("q", "not_yet_published")]),
            october
        );
        assert_eq!(at(before, &[published(), other("q")]), october);
        assert_eq!(at(before, &[published(), read("q", "denied")]), november);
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
