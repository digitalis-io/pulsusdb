//! What the reader of an answer is told: which notes there are, their order,
//! and the text of each.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use chrono::DateTime;
use serde::{Serialize, Serializer};

use super::figures::{FigureRow, Figures};
use super::month::{Month, text_of};
use super::question::{Account, AccountsIn, BadRead, NoValue, Question, State, States, Waiting};
use super::registry::Column;
use crate::amounts::NOT_SPLIT;

/// How many accounts, or series, a text names.
const MOST_NAMED: usize = 3;
/// The bytes of a text.
const LONGEST_TEXT: usize = 1024;

/// One thing to be told. Its text is made from it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Note {
    pub code: &'static str,
    /// The bases it is about, if it is about some.
    pub basis: Vec<String>,
    #[serde(flatten)]
    about: About,
    /// Whether the text leaves the bases out, as it holds for all.
    #[serde(skip)]
    is_for_all: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
enum About {
    NoValue {
        reason: NoValue,
    },
    PeriodRead(Waiting),
    LeftOut {
        left_out: Vec<Group>,
    },
    LastRead {
        last_read: Vec<EarlierRead>,
    },
    InPart {
        in_part: Vec<Group>,
    },
    NoDelivery {
        sources: Vec<String>,
    },
    NotCounted {
        kg: String,
        reason: NotCounted,
    },
    ByLabel(Share),
    Differs {
        kg: String,
    },
    Mixed {
        methods: Vec<Methods>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        series: Vec<SeriesMethods>,
    },
    Contents {
        clouds: Vec<Scopes>,
    },
    Negative {
        providers: Vec<String>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        series: Vec<Labels>,
    },
    Gas(Share),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum NotCounted {
    BasisNotStated,
    HorizonOf20Years,
}

/// Accounts whose months are alike.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Group {
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<State>,
    /// None where it is so in every month.
    months: Vec<Month>,
    accounts: Vec<Account>,
}

/// An account's month whose figure is older than its last read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct EarlierRead {
    account: Account,
    month: Month,
    #[serde(flatten)]
    read: BadRead,
}

/// Kilograms of which something is to be said, among others.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Share {
    kg: String,
    of: String,
    providers: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    series: Vec<SeriesShare>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct SeriesShare {
    labels: Labels,
    kg: String,
    of: String,
}

/// The method versions of a provider; the empty text for none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Methods {
    pub provider: String,
    pub versions: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct SeriesMethods {
    labels: Labels,
    methods: Vec<Methods>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Scopes {
    provider: String,
    scopes: Vec<String>,
}

/// The labels of a series, in the order of the question.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Labels(Vec<(&'static str, String)>);

impl Labels {
    fn of(columns: &[&Column], row: &FigureRow) -> Labels {
        let names = columns.iter().map(|column| column.label);
        Labels(names.zip(row.labels.iter().cloned()).collect())
    }

    fn text(&self) -> String {
        let values: Vec<&str> = self.0.iter().map(|(_, value)| value.as_str()).collect();
        values.join(" ")
    }
}

impl Serialize for Labels {
    fn serialize<Writer: Serializer>(&self, writer: Writer) -> Result<Writer::Ok, Writer::Error> {
        writer.collect_map(self.0.iter().map(|(name, value)| (name, value)))
    }
}

impl State {
    fn words(self) -> &'static str {
        match self {
            State::Held => "held",
            State::NeverPublished => "never published on this basis",
            State::NoTotal => "no total on this basis",
            State::Unfinished => "published, not captured: delivery unfinished",
            State::Read(outcome) => outcome.without_figure,
            State::BeforeFirst => "before the first month held",
            State::NotYet => "not yet published",
            State::NotKnown => "not known",
        }
    }
}

/// Why an account's month is in `state`: its sender's words, if it has any.
pub(super) fn without_figure(state: State, bad_read: Option<&BadRead>) -> String {
    let own = bad_read.filter(|read| state == State::Read(read.outcome) && !read.reason.is_empty());
    own.map_or(state.words(), |read| &read.reason).to_owned()
}

/// What is said beside a figure that is older than `read`; `None`: nothing.
pub(super) fn beside_figure(read: &BadRead) -> Option<String> {
    let words = read.outcome.beside_figure;
    let day = DateTime::from_timestamp_millis(read.since_ms)?.format("%Y-%m-%d");
    (!words.is_empty()).then(|| format!("{words} since {day}"))
}

impl NoValue {
    fn words(self) -> &'static str {
        match self {
            NoValue::NothingDelivered => "no carbon figures have been delivered",
            NoValue::NothingMatches => "nothing matches the filters",
            NoValue::BeginsAfterNow => "the range begins after now",
            NoValue::MostOfNoMonth => {
                "the range holds most of no month: the clouds report whole months"
            }
        }
    }
}

// --- Which notes there are ---

impl Note {
    fn new(basis: Vec<String>, about: About) -> Note {
        Note {
            code: about.code(),
            basis,
            about,
            is_for_all: false,
        }
    }

    /// Why there is no value.
    pub fn no_value(reason: NoValue) -> Note {
        Note::new(Vec::new(), About::NoValue { reason })
    }
}

/// All that is to be told of an answer, in its order.
pub fn notes(
    question: &Question,
    states: &States,
    figures: &Figures,
    columns: &[&Column],
) -> Vec<Note> {
    let mut notes: Vec<Note> = no_value(question).collect();
    notes.extend(period_read(question));
    let asked = || question.bases.iter().map(|basis| &basis.name);
    notes.extend(by_bases(asked(), |basis| left_out(states.get(basis)?)));
    notes.extend(by_bases(asked(), |basis| {
        last_read(question, states.get(basis)?)
    }));
    notes.extend(by_bases(asked(), |basis| {
        in_part(figures.wholes.get(basis)?)
    }));
    notes.extend(no_delivery(question));
    notes.extend(of_figures(figures, columns));
    notes
}

/// What is to be told of an answer whose rows tell the rest.
pub fn notes_of_coverage(question: &Question) -> Vec<Note> {
    no_value(question).chain(no_delivery(question)).collect()
}

fn no_value(question: &Question) -> impl Iterator<Item = Note> {
    question.no_value.map(Note::no_value).into_iter()
}

fn no_delivery(question: &Question) -> Option<Note> {
    let sources = question.undelivered.clone();
    (!sources.is_empty()).then(|| Note::new(Vec::new(), About::NoDelivery { sources }))
}

/// A note for each thing there is to say, with all the bases that it is
/// about.
fn by_bases<'a>(
    bases: impl Iterator<Item = &'a String>,
    about: impl Fn(&str) -> Option<About>,
) -> Vec<Note> {
    let mut notes: Vec<Note> = Vec::new();
    for basis in bases {
        let Some(about) = about(basis) else {
            continue;
        };
        match notes.iter_mut().find(|note| note.about == about) {
            Some(note) => note.basis.push(basis.clone()),
            None => notes.push(Note::new(vec![basis.clone()], about)),
        }
    }
    notes
}

pub(super) fn period_read(question: &Question) -> Vec<Note> {
    let bases = question.bases.iter();
    let waiting = |name: &str| {
        let basis = question.bases.iter().find(|basis| basis.name == name)?;
        basis.waiting.clone().map(About::PeriodRead)
    };
    let mut notes = by_bases(bases.map(|basis| &basis.name), waiting);
    let published = question.bases.iter().filter(|basis| basis.is_published);
    let published = published.count();
    for (_, alike) in alike(&mut notes, |note| note.about.text()) {
        let bases: usize = alike.iter().map(|note| note.basis.len()).sum();
        for note in alike {
            note.is_for_all = bases == published;
        }
    }
    notes
}

/// What is alike by `key`, in the order of the first of each.
fn alike<Item, Key: PartialEq>(
    items: impl IntoIterator<Item = Item>,
    key: impl Fn(&Item) -> Key,
) -> Vec<(Key, Vec<Item>)> {
    let mut groups: Vec<(Key, Vec<Item>)> = Vec::new();
    for item in items {
        let key = key(&item);
        match groups.iter_mut().find(|(other, _)| *other == key) {
            Some((_, items)) => items.push(item),
            None => groups.push((key, vec![item])),
        }
    }
    groups
}

/// Each account with its months, as groups of accounts with the same months.
fn groups(state: Option<State>, months: BTreeMap<Account, BTreeSet<Month>>) -> Vec<Group> {
    let mut alike: BTreeMap<Vec<Month>, Vec<Account>> = BTreeMap::new();
    for (account, months) in months {
        let months = months.into_iter().collect();
        alike.entry(months).or_default().push(account);
    }
    let groups = alike.into_iter().map(|(months, accounts)| Group {
        state,
        months,
        accounts,
    });
    groups.collect()
}

fn left_out(states: &[(Account, Option<Month>, State)]) -> Option<About> {
    let mut by_state: BTreeMap<State, BTreeMap<Account, BTreeSet<Month>>> = BTreeMap::new();
    for (account, month, state) in states {
        if *state != State::Held {
            let accounts = by_state.entry(*state).or_default();
            accounts.entry(account.clone()).or_default().extend(*month);
        }
    }
    let by_state = by_state.into_iter();
    let left_out: Vec<Group> = by_state
        .flat_map(|(state, months)| groups(Some(state), months))
        .collect();
    (!left_out.is_empty()).then_some(About::LeftOut { left_out })
}

/// The figures of a basis that are older than the last read.
fn last_read(question: &Question, states: &[(Account, Option<Month>, State)]) -> Option<About> {
    let held = states.iter().filter(|(.., state)| *state == State::Held);
    let earlier = held.filter_map(|(account, month, _)| {
        let month = (*month)?;
        let read = question.bad_read(account, month)?;
        beside_figure(read)?;
        Some(EarlierRead {
            account: account.clone(),
            month,
            read: read.clone(),
        })
    });
    let last_read: Vec<EarlierRead> = earlier.collect();
    (!last_read.is_empty()).then_some(About::LastRead { last_read })
}

fn in_part(whole: &FigureRow) -> Option<About> {
    let mut months: BTreeMap<Account, BTreeSet<Month>> = BTreeMap::new();
    for (provider, account, month) in &whole.in_part {
        let account = Account::from((provider.clone(), account.clone()));
        months
            .entry(account)
            .or_default()
            .insert(Month::numbered(*month));
    }
    let in_part = groups(None, months);
    (!in_part.is_empty()).then_some(About::InPart { in_part })
}

fn is_some_kg(kilograms: &str) -> bool {
    !["", "0"].contains(&kilograms)
}

fn of_figures(figures: &Figures, columns: &[&Column]) -> Vec<Note> {
    let about_basis = |about: &dyn Fn(&str, &FigureRow) -> Option<About>| {
        by_bases(figures.wholes.keys(), |basis| {
            about(basis, figures.wholes.get(basis)?)
        })
    };
    // The series of a basis, if the answer is grouped.
    let series = |basis: &str| {
        let mut rows: Vec<&FigureRow> = figures
            .parts
            .iter()
            .filter(|row| row.basis == basis && !columns.is_empty())
            .collect();
        rows.sort_unstable_by(|one, other| one.labels.cmp(&other.labels));
        rows
    };
    let share =
        |basis: &str, whole: &FigureRow, kg: fn(&FigureRow) -> &String, providers: &[String]| {
            let parts = series(basis).into_iter().filter(|row| is_some_kg(kg(row)));
            is_some_kg(kg(whole)).then(|| Share {
                kg: kg(whole).clone(),
                of: whole.total_kg.clone(),
                providers: providers.to_vec(),
                series: parts
                    .map(|row| SeriesShare {
                        labels: Labels::of(columns, row),
                        kg: kg(row).clone(),
                        of: row.total_kg.clone(),
                    })
                    .collect(),
            })
        };

    let mut notes = Vec::new();
    if let Some(kilograms) = &figures.not_stated_kg {
        let about = About::NotCounted {
            kg: kilograms.clone(),
            reason: NotCounted::BasisNotStated,
        };
        notes.push(Note::new(Vec::new(), about));
    }
    notes.extend(about_basis(&|_, whole| {
        is_some_kg(&whole.over_20_years_kg).then(|| About::NotCounted {
            kg: whole.over_20_years_kg.clone(),
            reason: NotCounted::HorizonOf20Years,
        })
    }));
    notes.extend(about_basis(&|basis, whole| {
        share(basis, whole, |row| &row.by_label_kg, &whole.label_providers).map(About::ByLabel)
    }));
    let differing = || figures.total_differences.iter();
    notes.extend(by_bases(differing().map(|(basis, _)| basis), |basis| {
        let (_, kilograms) = differing().find(|(name, _)| name == basis)?;
        let kg = kilograms.clone();
        Some(About::Differs { kg })
    }));
    notes.extend(mixed(figures, columns));
    notes.extend(about_basis(&|_, whole| {
        let scopes = whole.provider_scopes.iter();
        let scopes = by_provider(scopes.map(|(provider, scope, _)| (provider, scope)));
        let clouds: Vec<Scopes> = scopes
            .into_iter()
            .map(|(provider, scopes)| Scopes { provider, scopes })
            .collect();
        let is_alike = clouds
            .windows(2)
            .all(|pair| pair[0].scopes == pair[1].scopes);
        (!is_alike).then_some(About::Contents { clouds })
    }));
    notes.extend(about_basis(&|basis, whole| {
        let parts = series(basis).into_iter().filter(|row| row.negatives > 0);
        (whole.negatives > 0).then(|| About::Negative {
            providers: whole.negative_providers.clone(),
            series: parts.map(|row| Labels::of(columns, row)).collect(),
        })
    }));
    notes.extend(about_basis(&|basis, whole| {
        share(
            basis,
            whole,
            |row| &row.labelled_co2_kg,
            &whole.co2_providers,
        )
        .map(About::Gas)
    }));
    notes
}

/// The different values of each provider, in order.
fn by_provider<'a>(
    pairs: impl Iterator<Item = (&'a String, &'a String)>,
) -> Vec<(String, Vec<String>)> {
    let mut values: BTreeMap<&String, BTreeSet<&String>> = BTreeMap::new();
    for (provider, value) in pairs {
        values.entry(provider).or_default().insert(value);
    }
    let owned = |(provider, values): (&String, BTreeSet<&String>)| {
        (provider.clone(), values.into_iter().cloned().collect())
    };
    values.into_iter().map(owned).collect()
}

/// The method versions of each provider among the figures of `rows`.
pub fn methods<'a>(rows: impl Iterator<Item = &'a FigureRow>) -> Vec<Methods> {
    let pairs = rows.flat_map(|row| &row.method_versions);
    let versions = by_provider(pairs.map(|(provider, version)| (provider, version)));
    versions
        .into_iter()
        .map(|(provider, versions)| Methods { provider, versions })
        .collect()
}

fn mixed(figures: &Figures, columns: &[&Column]) -> Option<Note> {
    let mut mixed = methods(figures.wholes.values());
    mixed.retain(|of_provider| of_provider.versions.len() > 1);
    if mixed.is_empty() {
        return None;
    }
    let mut parts: BTreeMap<&Vec<String>, Vec<&FigureRow>> = BTreeMap::new();
    for row in figures.parts.iter().filter(|_| !columns.is_empty()) {
        parts.entry(&row.labels).or_default().push(row);
    }
    let series = parts.into_values().filter_map(|rows| {
        let mut methods = methods(rows.iter().copied());
        methods.retain(|one| mixed.iter().any(|other| other.provider == one.provider));
        let labels = Labels::of(columns, rows[0]);
        (!methods.is_empty()).then_some(SeriesMethods { labels, methods })
    });
    let series = series.collect();
    let about = About::Mixed {
        methods: mixed,
        series,
    };
    Some(Note::new(Vec::new(), about))
}

// --- Their texts ---

/// The texts of `notes`. Notes with the same words share one, with the bases
/// of all.
pub fn texts(notes: &[Note]) -> Vec<String> {
    let alike = alike(notes, |note| (note.about.text(), note.is_for_all));
    let texts = alike.into_iter().map(|((words, is_for_all), notes)| {
        let bases = notes.iter().flat_map(|note| &note.basis);
        let bases: Vec<&str> = bases.map(String::as_str).collect();
        let mut text = match bases.is_empty() || is_for_all {
            true => words,
            false => format!("{}: {words}", bases.join(", ")),
        };
        if text.len() > LONGEST_TEXT {
            let mut end = LONGEST_TEXT;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
        }
        text
    });
    texts.collect()
}

impl About {
    fn code(&self) -> &'static str {
        match self {
            About::NoValue { .. } => "no_value",
            About::PeriodRead(_) => "period_read",
            About::LeftOut { .. } => "left_out",
            About::LastRead { .. } => "last_read",
            About::InPart { .. } => "in_part",
            About::NoDelivery { .. } => "no_delivery",
            About::NotCounted { .. } => "not_counted",
            About::ByLabel(_) => "by_label",
            About::Differs { .. } => "differs",
            About::Mixed { .. } => "mixed",
            About::Contents { .. } => "contents",
            About::Negative { .. } => "negative",
            About::Gas(_) => "gas",
        }
    }

    fn text(&self) -> String {
        match self {
            About::NoValue { reason } => reason.words().to_owned(),
            About::PeriodRead(waiting) => waiting_text(waiting),
            About::LeftOut { left_out } => left_out_text(left_out),
            About::LastRead { last_read } => last_read_text(last_read),
            About::InPart { in_part } => {
                let groups: Vec<String> = in_part
                    .iter()
                    .map(|group| format!("{} ({})", text_of(&group.months), names(&group.accounts)))
                    .collect();
                let accounts = number_of(in_part, "account");
                let groups = groups.join(", ");
                format!("without part of {accounts}: no total on this basis for {groups}")
            }
            About::NoDelivery { sources } => {
                format!("nothing delivered yet: {}", sources.join(", "))
            }
            About::NotCounted { kg, reason } => match reason {
                NotCounted::BasisNotStated => format!("without {kg} kg whose basis is not stated"),
                NotCounted::HorizonOf20Years => format!("without {kg} kg with a 20-year horizon"),
            },
            About::ByLabel(share) => {
                let Share { kg, of, .. } = share;
                share.text(&format!("{kg} of {of} kg rests on a portal label"))
            }
            About::Differs { kg } => format!(
                "the clouds' own totals differ from their scopes by {kg} kg; the scopes are counted"
            ),
            About::Mixed { methods, series } => {
                let of_all: Vec<String> = methods.iter().map(Methods::text).collect();
                let of_series = series.iter().map(|SeriesMethods { labels, methods }| {
                    let methods: Vec<String> = methods.iter().map(Methods::text).collect();
                    format!("{}: {}", labels.text(), methods.join(", "))
                });
                let text = format!("holds more than one method version: {}", of_all.join("; "));
                text + &first_few(of_series)
            }
            About::Contents { clouds } => {
                let clouds: Vec<String> = clouds.iter().map(Scopes::text).collect();
                format!("as each cloud reports it: {}", clouds.join("; "))
            }
            About::Negative { providers, series } => {
                let text = format!("holds negative figures ({})", providers.join(", "));
                text + &first_few(series.iter().map(Labels::text))
            }
            About::Gas(share) => share.text(&format!("{} kg are labelled CO2", share.kg)),
        }
    }
}

impl Methods {
    fn text(&self) -> String {
        let versions = self.versions.iter().map(|version| match version.as_str() {
            "" => "none",
            version => version,
        });
        format!("{} {}", self.provider, and_list(versions))
    }
}

impl Scopes {
    fn text(&self) -> String {
        let plural = if self.scopes.len() == 1 { "" } else { "s" };
        let scopes = self.scopes.iter().map(|scope| match scope.as_str() {
            NOT_SPLIT => "not split",
            scope => scope,
        });
        format!("{} scope{plural} {}", self.provider, and_list(scopes))
    }
}

impl Share {
    fn text(&self, says: &str) -> String {
        let series = self
            .series
            .iter()
            .map(|SeriesShare { labels, kg, of }| format!("{}: {kg} of {of} kg", labels.text()));
        format!(
            "{says} ({}){}",
            self.providers.join(", "),
            first_few(series)
        )
    }
}

fn waiting_text(waiting: &Waiting) -> String {
    let mut parts: Vec<String> = Vec::new();
    for group in &waiting.months {
        let of_state = |found: &AccountsIn| match (found.state.words(), found.is_of_all) {
            (words, true) => words.to_owned(),
            (words, false) => format!("{words} ({})", names(&found.accounts)),
        };
        let states: Vec<String> = group.states.iter().map(of_state).collect();
        let states = states.join(", ");
        parts.push(format!("{}: {states}", text_of(&group.months)));
    }
    if let Some(shown) = waiting.showing {
        parts.push(format!("showing {shown}, the last published"));
    }
    if waiting.no_figures {
        parts.push("no figures for the last 24 months".to_owned());
    }
    parts.join("; ")
}

fn left_out_text(groups: &[Group]) -> String {
    let text = |group: &Group| {
        let mut text = group.state.map_or("", State::words).to_owned();
        if !group.months.is_empty() {
            let _ = write!(text, " for {}", text_of(&group.months));
        }
        format!("{text} ({})", names(&group.accounts))
    };
    let states = match groups {
        [group] => text(group),
        groups => {
            let numbered = groups
                .iter()
                .map(|group| format!("{} {}", group.accounts.len(), text(group)));
            numbered.collect::<Vec<_>>().join(", ")
        }
    };
    format!("without {}: {states}", number_of(groups, "account"))
}

/// Each account once, with its months that are alike together.
fn last_read_text(reads: &[EarlierRead]) -> String {
    let accounts = alike(reads, |read| &read.account);
    let text = |(account, reads): &(&Account, Vec<&EarlierRead>)| {
        let of_words = alike(reads.iter().copied(), |read| beside_figure(&read.read));
        let months = of_words.iter().map(|(words, reads)| {
            let months: Vec<Month> = reads.iter().map(|read| read.month).collect();
            let words = words.as_deref().unwrap_or_default();
            format!("for {}, {words}", text_of(&months))
        });
        let months: Vec<String> = months.collect();
        let Account {
            provider,
            billing_account,
        } = account;
        format!("{provider} {billing_account} {}", months.join(", "))
    };
    let named: Vec<String> = accounts.iter().take(MOST_NAMED).map(text).collect();
    let shows = match accounts.len() {
        1 => "1 account shows".to_owned(),
        more => format!("{more} accounts show"),
    };
    let more = and_more(accounts.len());
    format!("{shows} an earlier read: {}{more}", named.join("; "))
}

/// How many different accounts `groups` have, such as `3 accounts`.
fn number_of(groups: &[Group], noun: &str) -> String {
    let accounts: BTreeSet<&Account> = groups.iter().flat_map(|group| &group.accounts).collect();
    let plural = if accounts.len() == 1 { "" } else { "s" };
    format!("{} {noun}{plural}", accounts.len())
}

/// The first of `accounts`, and how many more there are.
fn names(accounts: &[Account]) -> String {
    let named: Vec<String> = accounts
        .iter()
        .take(MOST_NAMED)
        .map(|account| format!("{} {}", account.provider, account.billing_account))
        .collect();
    named.join(", ") + &and_more(accounts.len())
}

/// The first of the texts about `series`, each after a semicolon.
fn first_few(series: impl ExactSizeIterator<Item = String>) -> String {
    let number = series.len();
    let first: String = series
        .take(MOST_NAMED)
        .map(|text| format!("; {text}"))
        .collect();
    first + &and_more(number)
}

fn and_more(number: usize) -> String {
    match number.saturating_sub(MOST_NAMED) {
        0 => String::new(),
        more => format!(" and {more} more"),
    }
}

/// Such as `1, 2 and 3`.
fn and_list<'a>(texts: impl Iterator<Item = &'a str>) -> String {
    let texts: Vec<&str> = texts.collect();
    match texts.as_slice() {
        [first @ .., last] if !first.is_empty() => format!("{} and {last}", first.join(", ")),
        texts => texts.concat(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::query::Said;
    use crate::query::question::SourceRow;
    use crate::query::registry::{Amount, BILLING_ACCOUNT, PROVIDER, USAGE_MONTH};
    use crate::query::testing::{BOTH_BASES, figures, part, question, source, times, whole};

    const NOW: &str = "2026-12-28 12:00:00";
    const NOVEMBER: [u32; 1] = [202_611];

    fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        let pairs = pairs.iter();
        pairs
            .map(|(one, other)| ((*one).to_owned(), (*other).to_owned()))
            .collect()
    }

    fn shown(note: &Note) -> String {
        texts(std::slice::from_ref(note)).concat()
    }

    fn one(text: &str) -> Vec<String> {
        vec![text.to_owned()]
    }

    /// B1's three accounts.
    fn clouds() -> Vec<SourceRow> {
        let august = 202_608;
        let of_aws: Vec<u32> = (202_601..=202_611)
            .filter(|month| *month != august)
            .collect();
        vec![
            source("aws", BOTH_BASES, 21).with("P-1", &of_aws, BOTH_BASES),
            source("azure", &["market"], 19).with("Z-1", &[202_610, 202_611], &["market"]),
            source("gcp", BOTH_BASES, 21).with("GB-1", &[202_609, 202_610, 202_611], BOTH_BASES),
        ]
    }

    fn versions() -> Vec<(String, String)> {
        pairs(&[("aws", "v3.0.1"), ("azure", ""), ("gcp", "17")])
    }

    /// Question 1, as the response has it.
    #[test]
    fn november_of_three_clouds() {
        let question = question(&times("2026-11-01", "2026-12-01", NOW), &clouds());
        let rows = vec![
            FigureRow {
                method_versions: pairs(&[("aws", "v3.0.1"), ("gcp", "17")]),
                ..whole("location", "420", &NOVEMBER)
            },
            FigureRow {
                method_versions: versions(),
                by_label_kg: "20".to_owned(),
                label_providers: one("azure"),
                ..whole("market", "147", &NOVEMBER)
            },
            part(&[], "location", "420", &NOVEMBER),
            part(&[], "market", "147", &NOVEMBER),
        ];
        let answer = Said::of(&question, &figures(rows), &[]);
        assert_eq!(
            answer.warnings,
            [
                "location: without 1 account: never published on this basis (azure Z-1)",
                "market: 20 of 147 kg rests on a portal label (azure)",
            ]
        );
        assert_eq!(
            answer.facts,
            r#"{"unit":"kgCO2e","months":{"location":["2026-11"],"market":["2026-11"]},"methods":[{"provider":"aws","versions":["v3.0.1"]},{"provider":"azure","versions":[]},{"provider":"gcp","versions":["17"]}],"notes":[{"code":"left_out","basis":["location"],"left_out":[{"state":"never_published","months":[],"accounts":[["azure","Z-1"]]}]},{"code":"by_label","basis":["market"],"kg":"20","of":"147","providers":["azure"]}]}"#
        );
    }

    /// Question 3.
    #[test]
    fn a_year_with_gaps() {
        let question = question(&times("2026-01-01", "2027-01-01", NOW), &clouds());
        let held: Vec<u32> = (202_601..=202_611)
            .filter(|month| *month != 202_608)
            .collect();
        let market = FigureRow {
            method_versions: versions(),
            by_label_kg: "20".to_owned(),
            label_providers: one("azure"),
            ..whole("market", "1147", &held)
        };
        let figures = figures(vec![whole("location", "1420", &held), market]);
        assert_eq!(
            Said::of(&question, &figures, &[]).warnings,
            [
                "2026-12: not yet published",
                "location: without 3 accounts: 1 never published on this basis (azure Z-1), 1 \
                 before the first month held for 2026-01 to 2026-08 (gcp GB-1), 1 not known for \
                 2026-08 (aws P-1)",
                "market: without 3 accounts: 1 before the first month held for 2026-01 to 2026-08 \
                 (gcp GB-1), 1 before the first month held for 2026-01 to 2026-09 (azure Z-1), 1 \
                 not known for 2026-08 (aws P-1)",
                "market: 20 of 1147 kg rests on a portal label (azure)",
            ]
        );
    }

    /// An answer with every note that figures can have, by `columns`.
    fn of_every_note(columns: &[&Column], parts: Vec<FigureRow>) -> Vec<Note> {
        let rows = [
            source("aws", BOTH_BASES, 21).with("P", &[202_610], BOTH_BASES),
            source("gcp", BOTH_BASES, 10).with("G", &[202_610, 202_611], BOTH_BASES),
            source("oci", BOTH_BASES, 10),
        ];
        let question = question(&times("2026-10-01", NOW, "2026-12-10"), &rows);
        let in_part = vec![("gcp".to_owned(), "G".to_owned(), 202_610)];
        let market = FigureRow {
            in_part,
            over_20_years_kg: "9".to_owned(),
            by_label_kg: "3".to_owned(),
            label_providers: one("aws"),
            labelled_co2_kg: "2".to_owned(),
            co2_providers: one("gcp"),
            negatives: 1,
            negative_providers: one("aws"),
            method_versions: pairs(&[("aws", ""), ("gcp", "16"), ("gcp", "17")]),
            provider_scopes: [
                ("aws", "1"),
                ("aws", "2"),
                ("gcp", "1"),
                ("gcp", "not_split"),
            ]
            .map(|(cloud, scope)| (cloud.to_owned(), scope.to_owned(), String::new()))
            .to_vec(),
            ..whole("market", "40", &[202_610])
        };
        let mut rows = vec![whole("location", "30", &[202_610]), market];
        rows.extend(parts);
        let figures = Figures {
            not_stated_kg: Some("5".to_owned()),
            total_differences: pairs(&[("market", "2")]),
            ..figures(rows)
        };
        let states = question.states(&figures.without_figure());
        notes(&question, &states, &figures, columns)
    }

    /// T6.
    #[test]
    fn each_note_has_one_text() {
        let found = of_every_note(&[], vec![part(&[], "market", "40", &[202_610])]);
        let expected = [
            (
                "period_read",
                "2026-11: not yet published (aws P); 2026-12: not yet published",
            ),
            (
                "in_part",
                "market: without part of 1 account: no total on this basis for 2026-10 (gcp G)",
            ),
            ("no_delivery", "nothing delivered yet: oci-main"),
            ("not_counted", "without 5 kg whose basis is not stated"),
            ("not_counted", "market: without 9 kg with a 20-year horizon"),
            (
                "by_label",
                "market: 3 of 40 kg rests on a portal label (aws)",
            ),
            (
                "differs",
                "market: the clouds' own totals differ from their scopes by 2 kg; the scopes are \
                 counted",
            ),
            ("mixed", "holds more than one method version: gcp 16 and 17"),
            (
                "contents",
                "market: as each cloud reports it: aws scopes 1 and 2; gcp scopes 1 and not split",
            ),
            ("negative", "market: holds negative figures (aws)"),
            ("gas", "market: 2 kg are labelled CO2 (gcp)"),
        ];
        let texts: Vec<(&str, String)> =
            found.iter().map(|note| (note.code, shown(note))).collect();
        let texts: Vec<(&str, &str)> = texts
            .iter()
            .map(|(code, text)| (*code, text.as_str()))
            .collect();
        assert_eq!(texts, expected);

        // By account and month: 7, 9, 11 and 12 name the series.
        let of = |cloud: &str, account: &str, month: &str, kg: &str| FigureRow {
            by_label_kg: if cloud == "aws" { "1" } else { "0" }.to_owned(),
            labelled_co2_kg: if cloud == "gcp" { "2" } else { "0" }.to_owned(),
            negatives: u64::from(cloud == "aws"),
            method_versions: match cloud {
                "gcp" => pairs(&[("gcp", if month == "2026-09" { "16" } else { "17" })]),
                _ => pairs(&[(cloud, "")]),
            },
            ..part(&[cloud, account, month], "market", kg, &[202_610])
        };
        let parts = vec![
            of("gcp", "G", "2026-10", "20"),
            of("aws", "P4", "2026-10", "4"),
            of("aws", "P3", "2026-10", "3"),
            of("aws", "P2", "2026-10", "2"),
            of("aws", "P1", "2026-10", "1"),
            of("gcp", "G", "2026-09", "10"),
        ];
        let found = of_every_note(&[&PROVIDER, &BILLING_ACCOUNT, &USAGE_MONTH], parts);
        let text_of = |code: &str| {
            let note = found.iter().find(|note| note.code == code);
            shown(note.expect("there is one"))
        };
        assert_eq!(
            text_of("by_label"),
            "market: 3 of 40 kg rests on a portal label (aws); aws P1 2026-10: 1 of 1 kg; aws P2 \
             2026-10: 1 of 2 kg; aws P3 2026-10: 1 of 3 kg and 1 more"
        );
        assert_eq!(
            text_of("mixed"),
            "holds more than one method version: gcp 16 and 17; gcp G 2026-09: gcp 16; gcp G \
             2026-10: gcp 17"
        );
        assert_eq!(
            text_of("negative"),
            "market: holds negative figures (aws); aws P1 2026-10; aws P2 2026-10; aws P3 2026-10 \
             and 1 more"
        );
        assert_eq!(
            text_of("gas"),
            "market: 2 kg are labelled CO2 (gcp); gcp G 2026-09: 2 of 10 kg; gcp G 2026-10: 2 of \
             20 kg"
        );
        let by_label = found.iter().find(|note| note.code == "by_label");
        let by_label: Value = serde_json::to_value(by_label).expect("JSON");
        let series = by_label["series"].as_array().expect("a list");
        assert_eq!(series.len(), 4);
        let labels = json!({"provider": "aws", "billing_account": "P1", "usage_month": "2026-10"});
        assert_eq!(series[0], json!({"labels": labels, "kg": "1", "of": "1"}));

        for (reason, text) in [
            (
                NoValue::NothingDelivered,
                "no carbon figures have been delivered",
            ),
            (NoValue::NothingMatches, "nothing matches the filters"),
            (NoValue::BeginsAfterNow, "the range begins after now"),
            (
                NoValue::MostOfNoMonth,
                "the range holds most of no month: the clouds report whole months",
            ),
        ] {
            let answer = Said::without_value(Amount::Emissions, reason);
            assert_eq!(answer.warnings, [text]);
            assert!(
                answer
                    .facts
                    .contains(r#""notes":[{"code":"no_value","basis":[],"#)
            );
        }
    }

    fn accounts(count: usize) -> Vec<Account> {
        let account = |number| Account::from(("p".to_owned(), format!("P{number}")));
        (1..=count).map(account).collect()
    }

    /// The rest of T6: how many are named, and how long a text is.
    #[test]
    fn a_text_ends() {
        for (count, text) in [
            (1, "1 account: no total on this basis for 2026-11 (p P1)"),
            (
                3,
                "3 accounts: no total on this basis for 2026-11 (p P1, p P2, p P3)",
            ),
            (
                4,
                "4 accounts: no total on this basis for 2026-11 (p P1, p P2, p P3 and 1 more)",
            ),
            (
                7,
                "7 accounts: no total on this basis for 2026-11 (p P1, p P2, p P3 and 4 more)",
            ),
        ] {
            let group = |state| Group {
                state,
                months: vec![Month::numbered(202_611)],
                accounts: accounts(count),
            };
            let left_out = vec![group(Some(State::NoTotal))];
            let bases = || vec!["location".to_owned(), "market".to_owned()];
            let note = Note::new(bases(), About::LeftOut { left_out });
            assert_eq!(shown(&note), format!("location, market: without {text}"));
            let note = Note::new(
                bases(),
                About::InPart {
                    in_part: vec![group(None)],
                },
            );
            assert_eq!(
                shown(&note),
                format!("location, market: without part of {text}")
            );
            let member = serde_json::to_value(&note).expect("JSON");
            let named = member["in_part"][0]["accounts"].as_array().expect("a list");
            assert_eq!(named.len(), count);
        }

        // P lacks August and Q September, each on both bases.
        let rows = [
            source("p", BOTH_BASES, 10).with("P", &[202_607, 202_609], BOTH_BASES),
            source("q", BOTH_BASES, 10).with("Q", &[202_607, 202_608], BOTH_BASES),
        ];
        let question = question(&times("2026-07-01", "2026-10-01", NOW), &rows);
        let answer = Said::of(&question, &figures(Vec::new()), &[]);
        let text = "location, market: without 2 accounts: 1 not known for 2026-08 (p P), 1 not \
                    known for 2026-09 (q Q)";
        assert_eq!(answer.warnings, [text]);

        // Every second month of 800.
        let first = Month::numbered(198_001);
        let months: Vec<Month> = (0..400).map(|number| first.plus(2 * number)).collect();
        let group = Group {
            state: Some(State::NotKnown),
            months,
            accounts: accounts(1),
        };
        let note = Note::new(
            Vec::new(),
            About::LeftOut {
                left_out: vec![group],
            },
        );
        assert_eq!(shown(&note).len(), 1024);
        let member = serde_json::to_value(&note).expect("JSON");
        assert_eq!(
            member["left_out"][0]["months"].as_array().map(Vec::len),
            Some(400)
        );
    }

    /// Who is waited for stands in the note, if it is everyone too. The text
    /// leaves them out then, and is told once.
    #[test]
    fn everyone_is_waited_for() {
        let of = |provider: &str, bases, account: &str| {
            let row = source(provider, bases, 10).with(account, &[202_609], bases);
            row.beginning(account, 202_611)
        };
        let rows = [of("aws", BOTH_BASES, "P"), of("gcp", BOTH_BASES, "G")];
        let said = |rows: &[SourceRow]| {
            let question = question(&times("2026-11-01", "2026-12-01", "2026-12-01"), rows);
            let answer = Said::of(&question, &figures(Vec::new()), &[]);
            let facts: Value = serde_json::from_str(&answer.facts).expect("JSON");
            (answer.warnings, facts["notes"].clone())
        };
        let waited_for = |basis: Value, accounts: Value| {
            json!({"code": "period_read", "basis": basis, "showing": "2026-09",
            "no_figures": false,
            "months": [
                {"months": ["2026-10"], "states": [
                    {"state": "not_known", "accounts": accounts}]},
                {"months": ["2026-11"], "states": [
                    {"state": "unfinished", "accounts": accounts}]},
                {"months": ["2026-12"], "states": [
                    {"state": "not_yet", "accounts": accounts}]},
            ]})
        };
        let text = "2026-10: not known; 2026-11: published, not captured: delivery unfinished; \
                    2026-12: not yet published; showing 2026-09, the last published";
        let both = json!([["aws", "P"], ["gcp", "G"]]);
        let notes = json!([waited_for(json!(["location", "market"]), both.clone())]);
        assert_eq!(said(&rows), (one(text), notes));

        // Another account on one of the bases.
        let [aws, gcp] = rows;
        let notes = json!([
            waited_for(json!(["location"]), both),
            waited_for(
                json!(["market"]),
                json!([["aws", "P"], ["azure", "Z"], ["gcp", "G"]])
            ),
        ]);
        let rows = [aws, of("azure", &["market"], "Z"), gcp];
        let (warnings, found) = said(&rows);
        let never = "location: without 1 account: never published on this basis (azure Z)";
        assert_eq!(warnings, [text, never]);
        assert_eq!(found[0], notes[0]);
        assert_eq!(found[1], notes[1]);
    }

    /// What is true of the figures on both bases is told once.
    #[test]
    fn the_same_on_both_bases() {
        let row = source("aws", BOTH_BASES, 21).with("P", &NOVEMBER, BOTH_BASES);
        let question = question(&times("2026-11-01", "2026-12-01", NOW), &[row]);
        let of_basis = |basis: &str, labelled: &str| FigureRow {
            negatives: 1,
            negative_providers: one("aws"),
            over_20_years_kg: "9".to_owned(),
            labelled_co2_kg: labelled.to_owned(),
            co2_providers: one("aws"),
            provider_scopes: [("aws", "1"), ("gcp", "2")]
                .map(|(cloud, scope)| (cloud.to_owned(), scope.to_owned(), String::new()))
                .to_vec(),
            ..whole(basis, "8", &NOVEMBER)
        };
        let figures = Figures {
            total_differences: pairs(&[("location", "2"), ("market", "2")]),
            ..figures(vec![of_basis("location", "3"), of_basis("market", "4")])
        };
        let answer = Said::of(&question, &figures, &[]);
        assert_eq!(
            answer.warnings,
            [
                "location, market: without 9 kg with a 20-year horizon",
                "location, market: the clouds' own totals differ from their scopes by 2 kg; the \
                 scopes are counted",
                "location, market: as each cloud reports it: aws scope 1; gcp scope 2",
                "location, market: holds negative figures (aws)",
                "location: 3 kg are labelled CO2 (aws)",
                "market: 4 kg are labelled CO2 (aws)",
            ]
        );
        let facts: Value = serde_json::from_str(&answer.facts).expect("JSON");
        let notes = facts["notes"].as_array().expect("a list");
        assert_eq!(notes.len(), answer.warnings.len());
        assert_eq!(notes[3]["basis"], json!(["location", "market"]));
    }

    /// Figures that are older than the last read, by account.
    #[test]
    fn an_earlier_read() {
        let on_20 = ["2026-12-27 06:00:00", "2026-12-20 06:00:00"];
        let months = [202_610, 202_611];
        let held = |account: &str| source("aws", BOTH_BASES, 21).with(account, &months, BOTH_BASES);
        let said = |rows: &[SourceRow]| {
            let question = question(&times("2026-10-01", "2026-12-01", NOW), rows);
            let answer = Said::of(&question, &figures(Vec::new()), &[]);
            let facts: Value = serde_json::from_str(&answer.facts).expect("JSON");
            (answer.warnings.concat(), facts["notes"].clone())
        };
        let both = "location, market";
        let row = held("P-1").reading("P-1", 202_610, "empty_answer", on_20);
        let of_october = "aws P-1 for 2026-10, reads return nothing since 2026-12-20";
        let (text, notes) = said(std::slice::from_ref(&row));
        assert_eq!(
            text,
            format!("{both}: 1 account shows an earlier read: {of_october}")
        );
        let expected = json!([{
            "code": "last_read", "basis": ["location", "market"],
            "last_read": [{
                "account": ["aws", "P-1"], "month": "2026-10", "outcome": "empty_answer",
                "read_at": "2026-12-27T06:00:00.000Z", "since": "2026-12-20T06:00:00.000Z",
            }],
        }]);
        assert_eq!(notes, expected);
        let row = row.reading("P-1", 202_611, "denied", on_20);
        let (text, _) = said(&[row]);
        let of_both = format!("{of_october}, for 2026-11, access denied since 2026-12-20");
        assert!(text.ends_with(&of_both), "{text}");

        // Seven accounts, each in both months: three are named.
        let names: Vec<String> = (1..=7).map(|number| format!("P-{number}")).collect();
        let rows = names.iter().fold(held("P-1"), |row, name| {
            let row = row.with(name, &months, BOTH_BASES);
            let row = row.reading(name, 202_610, "denied", on_20);
            row.reading(name, 202_611, "denied", on_20)
        });
        let of = |name: &str| {
            format!("aws {name} for 2026-10 to 2026-11, access denied since 2026-12-20")
        };
        let (text, notes) = said(&[rows]);
        assert_eq!(
            text,
            format!(
                "{both}: 7 accounts show an earlier read: {}; {}; {} and 4 more",
                of("P-1"),
                of("P-2"),
                of("P-3")
            )
        );
        assert_eq!(notes[0]["last_read"].as_array().map(Vec::len), Some(14));
    }

    /// Nothing is said of an answer that lacks nothing.
    #[test]
    fn a_whole_answer_has_no_note() {
        let row = source("gcp", BOTH_BASES, 21).with("G", &NOVEMBER, BOTH_BASES);
        let question = question(&times("2026-11-01", "2026-12-01", NOW), &[row]);
        let of_basis = |basis: &str| FigureRow {
            method_versions: pairs(&[("gcp", "17")]),
            provider_scopes: vec![("gcp".to_owned(), "1".to_owned(), "17".to_owned())],
            ..whole(basis, "10", &NOVEMBER)
        };
        let figures = figures(vec![of_basis("location"), of_basis("market")]);
        assert_eq!(Said::of(&question, &figures, &[]).warnings, [""; 0]);
    }
}
