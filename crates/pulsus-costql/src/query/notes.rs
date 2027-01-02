//! What an answer says beside its amounts: how far its costs are complete,
//! and why an amount is not there. All words and their order are here.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Serialize, Serializer};

use super::bills::{BillState, Lack, Picked};
use super::grid::{Grid, Reason, Window};
use super::question::Question;
use super::registry::{Amount, NamedLabel, Source as Of};
use super::tags::{TagPart, UNTAGGED};
use crate::catalogue::date_time;
use crate::coverage::{Limits, Source, Standing};

/// A series that was found: its labels by name, its limits, and the times
/// at which a line lacks the amount.
pub struct Found<'a> {
    pub labels: BTreeMap<&'a str, &'a str>,
    pub limits: Limits,
    /// The first of them, in Unix milliseconds.
    pub first_lacking: Option<i64>,
    /// Whether it is in the answer, and so the windows that it was shortened
    /// to.
    pub has_points: bool,
}

/// What the response's member holds, in this order.
#[derive(Serialize)]
struct Facts<'a> {
    attribution: &'static str,
    complete_until: Vec<Completeness<'a>>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    windows: BTreeSet<Shortened>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unknown: Vec<Unknown<'a>>,
}

#[derive(Serialize)]
struct Completeness<'a> {
    source_id: &'a str,
    granularity: &'static str,
    from: Option<Second>,
    until: Option<Second>,
}

/// A window that is shown in part, by its time and then by its end.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Shortened {
    time: Millisecond,
    until: Second,
    from: Second,
}

impl Serialize for Shortened {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct InOrder {
            #[serde(rename = "t")]
            time: Millisecond,
            from: Second,
            until: Second,
        }
        let Shortened { time, until, from } = *self;
        InOrder { time, from, until }.serialize(serializer)
    }
}

#[derive(Serialize, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Unknown<'a> {
    labels: BTreeMap<&'a str, &'a str>,
    #[serde(rename = "t")]
    time: Millisecond,
    reason: Reason,
}

/// A Unix second, written as `2026-12-01T00:00:00Z`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Second(u32);

impl std::fmt::Display for Second {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}Z", date_time(self.0).replace(' ', "T"))
    }
}

impl Serialize for Second {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// The time of a point, written as the points' are, in seconds.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Millisecond(i64);

impl Serialize for Millisecond {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0 % 1_000 == 0 {
            serializer.serialize_i64(self.0 / 1_000)
        } else {
            serializer.serialize_f64(self.0 as f64 / 1_000.0)
        }
    }
}

/// What an answer says beside its amounts.
pub struct Notes {
    /// JSON: what the response's member holds.
    pub facts: String,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

/// `all`: the limits of all figures together; `None` when no source in scope
/// has delivered.
pub fn notes(
    sources: &[Source],
    grid: &Grid,
    amount: &Amount,
    found: &[Found<'_>],
    all: Option<Limits>,
) -> Notes {
    // The windows are those of the series that are shown, or else of the
    // whole scope.
    let shown = found.iter().filter(|series| series.has_points);
    let mut shown: BTreeSet<Limits> = shown.map(|series| series.limits).collect();
    if shown.is_empty() {
        shown.extend(all);
    }
    let mut at_limits: BTreeMap<Limits, AtLimits> = BTreeMap::new();
    let mut windows = BTreeSet::new();
    for limits in shown {
        let mut of_these = at_windows(grid, limits);
        windows.append(&mut of_these.shortened);
        at_limits.insert(limits, of_these);
    }
    let mut unknown = Vec::new();
    let nothing = all.filter(|_| found.is_empty()).map(|limits| Found {
        labels: BTreeMap::new(),
        limits,
        first_lacking: None,
        has_points: false,
    });
    for series in found.iter().chain(&nothing) {
        let limits = series.limits;
        let AtLimits { unreported, .. } = at_limits
            .entry(limits)
            .or_insert_with(|| at_windows(grid, limits));
        let lacking = series.first_lacking.map(Millisecond);
        let lacking = lacking.map(|time| (time, Reason::BasisUnavailable));
        let reasons = unreported.iter().copied().chain(lacking);
        unknown.extend(reasons.map(|(time, reason)| Unknown {
            labels: series.labels.clone(),
            time,
            reason,
        }));
    }
    unknown.sort();
    let warnings = warnings(sources, grid, amount, &unknown);
    let facts = Facts {
        attribution: "charge_start",
        complete_until: sources.iter().map(completeness).collect(),
        windows,
        unknown,
    };
    Notes {
        facts: serde_json::to_string(&facts).unwrap_or_default(),
        warnings,
        infos: Vec::new(),
    }
}

/// For each plain label of a question, in the order of the query: that the
/// rows of its statement have no value for it.
pub fn read_as_tags<'a>(
    question: &Question,
    rows: impl Iterator<Item = &'a [String]> + Clone,
) -> Vec<String> {
    let is_plain = |named: &&NamedLabel| named.label.value.source == Of::Tag(TagPart::Plain);
    let grouped = question.labels.iter().zip(0..);
    let grouped = grouped.map(|(named, at): (_, usize)| (named, Some(at)));
    let filtered = question.filters.iter().map(|(named, ..)| (named, None));
    let mut names = BTreeSet::new();
    let without = grouped.chain(filtered).filter(|(named, at)| {
        is_plain(named)
            && names.insert(&named.name)
            && rows.clone().all(|row| {
                at.and_then(|at| row.get(at))
                    .is_some_and(|value| value == UNTAGGED)
            })
    });
    let told = without.map(|(NamedLabel { name, .. }, _)| {
        format!("{name} is read as a tag; this answer has no value for it other than {UNTAGGED}")
    });
    told.collect()
}

/// What the member holds for whole bills, in this order.
#[derive(Serialize)]
struct FactsOfBills<'a> {
    attribution: &'static str,
    complete_until: Vec<Completeness<'a>>,
    bills: Vec<Bill<'a>>,
}

/// A bill that counts.
#[derive(Serialize)]
struct Bill<'a> {
    source_id: &'a str,
    billing_account: &'a str,
    month: String,
    from: Second,
    until: Second,
    state: BillState,
}

/// What an answer says of the whole bills that it is made of.
pub fn of_bills(sources: &[Source], picked: &Picked) -> Notes {
    let facts = FactsOfBills {
        attribution: "bill",
        complete_until: sources.iter().map(completeness).collect(),
        bills: picked
            .bills
            .iter()
            .map(|bill| Bill {
                source_id: &bill.source_id,
                billing_account: &bill.account,
                month: bill.period.month(),
                from: Second(bill.period.from),
                until: Second(bill.period.until),
                state: bill.state,
            })
            .collect(),
    };
    // From the first beginning of a source's bills to their last end.
    let span_of = |source: &Source| {
        let of_source = picked.bills.iter();
        let of_source = of_source.filter(|bill| bill.source_id == source.source_id);
        of_source.fold((u32::MAX, 0), |(first, last), bill| {
            (first.min(bill.period.from), last.max(bill.period.until))
        })
    };
    let warnings = of_sources(sources, span_of);
    Notes {
        facts: serde_json::to_string(&facts).unwrap_or_default(),
        warnings: warnings.chain(bills_lacking(sources, picked)).collect(),
        infos: months_counted(picked).into_iter().collect(),
    }
}

/// Each month once, and whether one of its bills is open; `None` if no bill
/// counts.
fn months_counted(picked: &Picked) -> Option<String> {
    let mut months: BTreeMap<String, bool> = BTreeMap::new();
    for bill in &picked.bills {
        *months.entry(bill.period.month()).or_default() |= bill.state == BillState::Open;
    }
    let months: Vec<String> = months
        .into_iter()
        .map(|(month, is_open)| if is_open { month + " (open)" } else { month })
        .collect();
    (!months.is_empty()).then(|| format!("whole bills counted: {}", months.join(", ")))
}

/// Why accounts lack a bill: by kind, and in each kind by source.
fn bills_lacking(sources: &[Source], picked: &Picked) -> Vec<String> {
    let lacking_of = |source: &Source, is_kind: fn(&Lack) -> bool| {
        let source_id = source.source_id.clone();
        let of_source = picked.lacking.iter();
        of_source.filter(move |lacking| lacking.source_id == source_id && is_kind(&lacking.why))
    };
    let named = |source: &Source, is_kind: fn(&Lack) -> bool| -> Vec<String> {
        let lacking = lacking_of(source, is_kind);
        lacking.map(|lacking| lacking.account.clone()).collect()
    };
    let expired = sources.iter().filter_map(|source| {
        let accounts = accounts(&named(source, |why| *why == Lack::Expired))?;
        let (kept_from, source_id) = (Second(picked.kept_from), &source.source_id);
        Some(format!(
            "bills that began before {kept_from} are no longer all kept: not counted for \
             {accounts} ({source_id})"
        ))
    });
    let without = sources.iter().filter_map(|source| {
        let accounts = accounts(&named(source, |why| *why == Lack::NoBill))?;
        let source_id = &source.source_id;
        Some(format!(
            "{source_id} has no bill in this range for {accounts}"
        ))
    });
    let too_little = sources.iter().filter_map(|source| {
        let is_kind = |why: &Lack| matches!(why, Lack::TooLittle(_));
        let of_accounts = named(source, is_kind);
        let accounts = accounts(&of_accounts)?;
        let bills = match of_accounts.len() {
            1 => format!("bill of {accounts}"),
            _ => format!("bills of {accounts},"),
        };
        let months: BTreeSet<&str> = lacking_of(source, is_kind)
            .filter_map(|lacking| match &lacking.why {
                Lack::TooLittle(months) => Some(months.iter().map(String::as_str)),
                _ => None,
            })
            .flatten()
            .collect();
        let months = months.into_iter().collect::<Vec<_>>().join(", ");
        let source_id = &source.source_id;
        Some(format!(
            "this range does not hold most of the {bills} for {months} ({source_id})"
        ))
    });
    expired.chain(without).chain(too_little).collect()
}

/// What becomes of the windows of all series with the same limits.
struct AtLimits {
    shortened: BTreeSet<Shortened>,
    /// For each reason the first that has no point.
    unreported: Vec<(Millisecond, Reason)>,
}

fn at_windows(grid: &Grid, limits: Limits) -> AtLimits {
    let mut shortened = BTreeSet::new();
    let mut unreported: Vec<(Millisecond, Reason)> = Vec::new();
    for number in 0..=grid.last {
        let time = || {
            let mut times = grid.stamps.of_window(number.unsigned_abs());
            Millisecond(times.next().unwrap_or_default())
        };
        match grid.window(number, limits) {
            Window::Whole => {}
            Window::Shortened(from, until) => {
                shortened.insert(Shortened {
                    time: time(),
                    until: Second(until),
                    from: Second(from),
                });
            }
            Window::Unreported(reason) => {
                if unreported.iter().all(|(_, other)| *other != reason) {
                    unreported.push((time(), reason));
                }
            }
        }
    }
    AtLimits {
        shortened,
        unreported,
    }
}

fn completeness(source: &Source) -> Completeness<'_> {
    let (from, until) = match source.standing {
        Standing::Complete { from, until, .. } => (Some(Second(from)), Some(Second(until))),
        _ => (None, None),
    };
    Completeness {
        source_id: &source.source_id,
        granularity: source.granularity.name(),
        from,
        until,
    }
}

/// By kind, and in each kind by source.
fn warnings(
    sources: &[Source],
    grid: &Grid,
    amount: &Amount,
    unknown: &[Unknown<'_>],
) -> Vec<String> {
    let coarser = sources
        .iter()
        .filter_map(|source| coarser_than_range(source, grid));
    of_sources(sources, |_| grid.span())
        .chain(coarser)
        .chain(lacking(amount, unknown))
        .collect()
}

/// How far the sources are complete, each from the first to the last time
/// that an answer shows of it.
fn of_sources<'a>(
    sources: &'a [Source],
    span_of: impl Fn(&Source) -> (u32, u32) + 'a,
) -> impl Iterator<Item = String> + 'a {
    type Kind = fn(&Source, (u32, u32)) -> Option<String>;
    let of_kinds: [Kind; 5] = [
        complete_to,
        complete_from,
        never_complete,
        not_reported,
        nothing_complete,
    ];
    let pairs = of_kinds
        .into_iter()
        .flat_map(|of_kind| sources.iter().map(move |source| (of_kind, source)));
    pairs.filter_map(move |(of_kind, source)| of_kind(source, span_of(source)))
}

/// The answer ends after the cutoff.
fn complete_to(source: &Source, (_, last): (u32, u32)) -> Option<String> {
    let Standing::Complete {
        until,
        missing,
        held_by,
        ..
    } = &source.standing
    else {
        return None;
    };
    if last <= *until {
        return None;
    }
    let held_by = match accounts(held_by) {
        Some(accounts) => format!(", held back by {accounts}"),
        None => String::new(),
    };
    let missing = match missing {
        Some((from, until)) => {
            let (from, until) = (Second(*from), Second(*until));
            format!("; not fully delivered: {from} to {until}")
        }
        None => String::new(),
    };
    let (until, source_id) = (Second(*until), &source.source_id);
    Some(format!(
        "data complete to {until} ({source_id}{held_by}){missing}"
    ))
}

/// The answer begins before the start.
fn complete_from(source: &Source, (first, _): (u32, u32)) -> Option<String> {
    match source.standing {
        Standing::Complete { from, .. } if first < from => Some(format!(
            "{} is complete from {}; costs before that can be missing",
            source.source_id,
            Second(from)
        )),
        _ => None,
    }
}

fn never_complete(source: &Source, _: (u32, u32)) -> Option<String> {
    (source.standing == Standing::NotByDay).then(|| {
        let source_id = &source.source_id;
        format!("{source_id} does not state up to when it is complete; its costs can be missing")
    })
}

fn not_reported(source: &Source, _: (u32, u32)) -> Option<String> {
    (source.standing == Standing::NeverDelivered).then(|| {
        let source_id = &source.source_id;
        format!("{source_id} has not reported yet; its costs are not in this answer")
    })
}

fn nothing_complete(source: &Source, _: (u32, u32)) -> Option<String> {
    let Standing::NothingComplete { awaited, expired } = &source.standing else {
        return None;
    };
    let source_id = &source.source_id;
    Some(match (accounts(awaited), expired) {
        (Some(accounts), _) => format!(
            "{source_id} has not caught up yet; its costs can be missing; still waiting for \
             {accounts}"
        ),
        (None, Some((until, kept_from))) => format!(
            "{source_id} has nothing complete to show: it is complete to {}, and costs before \
             {} are no longer all kept; its costs can be missing",
            Second(*until),
            Second(*kept_from)
        ),
        (None, None) => {
            format!("{source_id} has no complete day yet; its costs can be missing")
        }
    })
}

fn coarser_than_range(source: &Source, grid: &Grid) -> Option<String> {
    let is_coarser = grid.range < i64::from(source.granularity.seconds()) * 1_000;
    (is_coarser && source.standing != Standing::NeverDelivered).then(|| {
        format!(
            "{} reports by {}: a charge counts in the window that holds its start",
            source.source_id,
            source.granularity.name()
        )
    })
}

/// `None` for no account.
fn accounts(accounts: &[String]) -> Option<String> {
    match accounts {
        [] => None,
        [account] => Some(format!("account {account}")),
        [first, ..] => Some(format!("{} accounts, the first {first}", accounts.len())),
    }
}

/// How many series lack a point because a line lacks the amount.
fn lacking(amount: &Amount, unknown: &[Unknown<'_>]) -> Option<String> {
    let times = || {
        let lacking = unknown.iter();
        let lacking = lacking.filter(|entry| entry.reason == Reason::BasisUnavailable);
        lacking.map(|entry| entry.time)
    };
    let first = Second(u32::try_from(times().min()?.0.div_euclid(1_000)).unwrap_or_default());
    let series = match times().count() {
        1 => "1 series lacks points".to_owned(),
        count => format!("{count} series lack points"),
    };
    let basis = amount.basis;
    Some(format!(
        "no {basis} cost on some charges: {series}, the first at {first}"
    ))
}

#[cfg(test)]
mod tests {
    use pulsus_language::period;

    use super::*;
    use crate::coverage::ReportedRow;
    use crate::coverage::testing::{complete, day, four_sources, source};
    use crate::query::bills::{BillRow, Range};
    use crate::query::registry::COST;
    use crate::query::testing::{
        DAY, DECEMBER, OCTOBER, OF_GOOGLE, OF_MONTHS, Times, bill, planned, their_bills,
        two_sources,
    };

    fn read(rows: &[ReportedRow]) -> Vec<Source> {
        let sources = rows.iter().map(|row| Source::of(row).expect("it reads"));
        sources.collect()
    }

    fn grid_of(range: &str, times: Times) -> Grid {
        let (_, plan) = planned(&format!("sum_over_time(costql:effective{range})"), times);
        Grid::new(&plan.selectors[0], &plan.params)
    }

    fn amount(name: &str) -> &'static Amount {
        let name = COST.name(name).expect("it is a cost name");
        name.here.as_ref().expect("it is answered")
    }

    const OF_A: Limits = Limits {
        from: day(2, 0),
        until: day(32, 8),
    };
    const OF_B: Limits = Limits {
        from: day(2, 0),
        until: day(32, 0),
    };
    /// 3 December, 12:00.
    const NOON: i64 = DECEMBER + 2 * DAY + DAY / 2;

    fn found(account: &str, limits: Limits, first_lacking: Option<i64>) -> Found<'_> {
        Found {
            labels: BTreeMap::from([("billing_account", account), ("currency", "GBP")]),
            limits,
            first_lacking,
            has_points: true,
        }
    }

    fn said(
        rows: &[ReportedRow],
        grid: &Grid,
        name: &str,
        series: &[Found<'_>],
    ) -> (serde_json::Value, Vec<String>) {
        let notes = notes(&read(rows), grid, amount(name), series, Some(OF_B));
        let facts = serde_json::from_str(&notes.facts).expect("JSON");
        (facts, notes.warnings)
    }

    /// T11.
    #[test]
    fn words_and_order() {
        let grid = grid_of("[84h]", Times::instant(NOON));
        let series = [
            found("A", OF_A, None),
            found("B", OF_B, None),
            found("C", Limits::NONE, None),
        ];
        let sources = read(&four_sources());
        let notes = notes(
            &sources,
            &grid,
            amount("costql:effective"),
            &series,
            Some(OF_B),
        );
        assert_eq!(
            notes.facts,
            concat!(
                r#"{"attribution":"charge_start","complete_until":["#,
                r#"{"source_id":"gcp-main","granularity":"hour","#,
                r#""from":"2026-11-02T00:00:00Z","until":"2026-12-02T08:00:00Z"},"#,
                r#"{"source_id":"gcp-two","granularity":"hour","#,
                r#""from":"2026-11-02T00:00:00Z","until":"2026-12-02T00:00:00Z"},"#,
                r#"{"source_id":"aws-main","granularity":"day","from":null,"until":null},"#,
                r#"{"source_id":"azure-main","granularity":"day","from":null,"until":null}],"#,
                r#""windows":[{"t":1796299200,"#,
                r#""from":"2026-11-30T00:00:00Z","until":"2026-12-02T00:00:00Z"},"#,
                r#"{"t":1796299200,"#,
                r#""from":"2026-11-30T00:00:00Z","until":"2026-12-02T08:00:00Z"}]}"#,
            )
        );
        assert_eq!(
            notes.warnings,
            [
                "data complete to 2026-12-02T08:00:00Z (gcp-main)",
                "data complete to 2026-12-02T00:00:00Z (gcp-two)",
                "aws-main does not state up to when it is complete; its costs can be missing",
                "azure-main has not reported yet; its costs are not in this answer",
            ]
        );
    }

    /// T11: each warning by itself.
    #[test]
    fn what_is_said_of_a_source() {
        let warnings = |row: ReportedRow, range: &str, at: u32| {
            let times = Times::instant(i64::from(at) * 1_000);
            said(&[row], &grid_of(range, times), "costql:effective", &[]).1
        };
        let days = || complete("x", "A", "P", [day(13, 0), day(15, 0)]);
        let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();

        // The end and the start, to the second.
        let to_the_end = "data complete to 2026-11-15T00:00:00Z (x)";
        let from_the_start =
            "x is complete from 2026-11-13T00:00:00Z; costs before that can be missing";
        assert_eq!(warnings(days(), "[2d]", day(15, 0)), [""; 0]);
        assert_eq!(warnings(days(), "[1d]", day(15, 0) + 1), [to_the_end]);
        assert_eq!(warnings(days(), "[1d]", day(14, 0) - 1), [from_the_start]);
        let both = warnings(days(), "[3d]", day(15, 0) + 1);
        assert_eq!(both, [to_the_end, from_the_start]);

        // A gap, and the accounts that hold the source back.
        let at_a_gap = ReportedRow {
            known_until: day(20, 0),
            reported_to: day(15, 0),
            next_reported: day(17, 0),
            ..days()
        };
        assert_eq!(
            warnings(at_a_gap, "[1d]", day(16, 0)),
            [
                "data complete to 2026-11-15T00:00:00Z (x); not fully delivered: \
                 2026-11-15T00:00:00Z to 2026-11-17T00:00:00Z"
            ]
        );
        for (slowest, held_by) in [
            (names(&["F"]), "account F"),
            (names(&["F", "G", "H"]), "3 accounts, the first F"),
        ] {
            let held = ReportedRow { slowest, ..days() };
            let text = format!("data complete to 2026-11-15T00:00:00Z (x, held back by {held_by})");
            assert_eq!(warnings(held, "[1d]", day(16, 0)), [text]);
        }

        // Nothing is complete.
        for (awaited, accounts) in [
            (names(&["E"]), "account E"),
            (names(&["E", "F", "G"]), "3 accounts, the first E"),
        ] {
            let behind = ReportedRow { awaited, ..days() };
            let text = format!(
                "x has not caught up yet; its costs can be missing; still waiting for {accounts}"
            );
            assert_eq!(warnings(behind, "[1d]", day(14, 0)), [text]);
        }
        let no_day = ReportedRow {
            first_reported: 0,
            reported_to: 0,
            ..days()
        };
        assert_eq!(
            warnings(no_day, "[1d]", day(14, 0)),
            ["x has no complete day yet; its costs can be missing"]
        );
        let expired = ReportedRow {
            known_until: day(30, 12),
            reported_to: day(31, 0),
            kept_from: day(31, 0),
            ..days()
        };
        assert_eq!(
            warnings(expired, "[1d]", day(14, 0)),
            [
                "x has nothing complete to show: it is complete to 2026-11-30T12:00:00Z, and \
                 costs before 2026-12-01T00:00:00Z are no longer all kept; its costs can be \
                 missing"
            ]
        );

        // A range shorter than what the source reports by.
        assert_eq!(
            warnings(days(), "[1h]", day(14, 0)),
            ["x reports by day: a charge counts in the window that holds its start"]
        );
        let four = four_sources();
        let at = day(14, 0);
        assert_eq!(warnings(four[0].clone(), "[1h]", at), [""; 0]);
        assert_eq!(
            warnings(four[0].clone(), "[30m]", at),
            ["gcp-main reports by hour: a charge counts in the window that holds its start"]
        );
        assert_eq!(
            warnings(four[3].clone(), "[1h]", at),
            ["azure-main has not reported yet; its costs are not in this answer"]
        );
    }

    /// T11: lines without the amount, and windows that several series share.
    #[test]
    fn what_is_said_of_the_points() {
        let days = [complete("x", "A", "P", [OF_B.from, OF_B.until])];
        let chart = grid_of("[1d]", Times::chart(DECEMBER, DECEMBER + DAY, DAY));
        let second = Some(DECEMBER + DAY);
        let of_a = [found("A", OF_B, second)];
        let (facts, warnings) = said(&days, &chart, "costql:list", &of_a);
        assert_eq!(
            warnings,
            [
                "no list cost on some charges: 1 series lacks points, the first at \
                 2026-12-02T00:00:00Z"
            ]
        );
        assert!(facts.get("windows").is_none());
        let labels = serde_json::json!({"billing_account": "A", "currency": "GBP"});
        assert_eq!(
            facts["unknown"],
            serde_json::json!([
                {"labels": labels, "t": 1_796_169_600, "reason": "basis_unavailable"}
            ])
        );
        let both = [found("B", OF_B, second), found("A", OF_B, Some(DECEMBER))];
        let (_, warnings) = said(&days, &chart, "costql:contracted", &both);
        assert_eq!(
            warnings,
            [
                "no contracted cost on some charges: 2 series lack points, the first at \
                 2026-12-01T00:00:00Z"
            ]
        );

        // One window for a chart's every time, at two cutoffs.
        let times = Times::chart(DECEMBER, DECEMBER + 2 * DAY, DAY);
        let fixed = grid_of("[84h] @ 1796299200", times);
        let window = |until: &str| {
            serde_json::json!({
                "t": 1_796_083_200, "from": "2026-11-30T00:00:00Z", "until": until,
            })
        };
        let series = [
            found("A", OF_A, None),
            found("B", OF_B, None),
            found("D", OF_B, None),
        ];
        let (facts, _) = said(&days, &fixed, "costql:effective", &series);
        let windows = [
            window("2026-12-02T00:00:00Z"),
            window("2026-12-02T08:00:00Z"),
        ];
        assert_eq!(facts["windows"], serde_json::json!(windows));

        // Without a series the whole scope's limits are told.
        let later = grid_of("[1h]", Times::instant(NOON));
        let (facts, _) = said(&days, &later, "costql:effective", &[]);
        let unknown = serde_json::json!([
            {"labels": {}, "t": 1_796_299_200, "reason": "not_yet_reported"}
        ]);
        assert_eq!(facts["unknown"], unknown);
    }

    /// 10 December, 12:00, when all of these are asked.
    const ON_THE_TENTH: u32 = day(40, 12);

    /// What is said of the bills between two times.
    fn of_range(rows: &[ReportedRow], bills: &[BillRow], [from, until]: [u32; 2]) -> Notes {
        let [from_ms, until_ms] = [from, until].map(|time| i64::from(time) * 1_000);
        let range = Range {
            asked: period::Range { from_ms, until_ms },
            now: ON_THE_TENTH.into(),
        };
        let meets = |bill: &&BillRow| bill.starts < until && bill.ends > from;
        let bills: Vec<BillRow> = bills.iter().filter(meets).cloned().collect();
        let sources = read(rows);
        let kept_from = rows.iter().map(|row| row.kept_from).max();
        let picked = Picked::of(&bills, &sources, &range, kept_from.unwrap_or_default());
        of_bills(&sources, &picked)
    }

    const NOVEMBER: [u32; 2] = [day(1, 0), day(31, 0)];

    /// T6.
    #[test]
    fn what_is_said_of_whole_bills() {
        const NOT_STATED: &str =
            "aws-main does not state up to when it is complete; its costs can be missing";
        let notes = of_range(&two_sources(), &their_bills(), NOVEMBER);
        let by_source = concat!(
            r#"{"attribution":"bill","complete_until":["#,
            r#"{"source_id":"gcp-main","granularity":"hour","#,
            r#""from":"2026-09-01T00:00:00Z","until":"2026-12-09T08:00:00Z"},"#,
            r#"{"source_id":"aws-main","granularity":"day","from":null,"until":null}],"#,
        );
        assert_eq!(
            notes.facts,
            [
                by_source,
                r#""bills":["#,
                r#"{"source_id":"gcp-main","billing_account":"A","month":"2026-11","#,
                r#""from":"2026-11-01T07:00:00Z","until":"2026-12-01T08:00:00Z","state":"closed"},"#,
                r#"{"source_id":"aws-main","billing_account":"C","month":"2026-11","#,
                r#""from":"2026-11-01T00:00:00Z","until":"2026-12-01T00:00:00Z","state":"unknown"}]}"#,
            ]
            .concat()
        );
        assert_eq!(
            notes.warnings,
            [
                NOT_STATED,
                "aws-main has no bill in this range for account D"
            ]
        );
        assert_eq!(notes.infos, ["whole bills counted: 2026-11"]);

        // This month, and since October.
        let complete_to = "data complete to 2026-12-09T08:00:00Z (gcp-main)";
        let notes = of_range(&two_sources(), &their_bills(), [day(31, 0), ON_THE_TENTH]);
        assert_eq!(notes.warnings, [complete_to, NOT_STATED]);
        assert_eq!(notes.infos, ["whole bills counted: 2026-12 (open)"]);
        let notes = of_range(&two_sources(), &their_bills(), [OCTOBER, ON_THE_TENTH]);
        assert_eq!(
            notes.infos,
            ["whole bills counted: 2026-10, 2026-11, 2026-12 (open)"]
        );

        // Of a month's two bills one is open.
        let of_c = [
            bill("aws-main", "C", [day(31, 0), day(39, 0)]),
            bill("aws-main", "C", [day(39, 0), day(62, 0)]),
        ];
        let of_aws = &two_sources()[1..];
        let notes = of_range(of_aws, &of_c, [day(31, 0), day(62, 0)]);
        assert_eq!(notes.infos, ["whole bills counted: 2026-12 (open)"]);

        // None counts: November as New York has it, and an hour.
        let warnings = |rows: &[ReportedRow], bills: &[BillRow], range| {
            let notes = of_range(rows, bills, range);
            (notes.warnings, notes.infos)
        };
        let to_new_york = [day(1, 4), day(31, 5)];
        let (said, _) = warnings(of_aws, &their_bills(), to_new_york);
        let of_d = "this range does not hold most of the bill of account D for 2026-12 (aws-main)";
        assert_eq!(said, [NOT_STATED, of_d]);
        let of_a = &two_sources()[..1];
        let (said, infos) = warnings(of_a, &their_bills(), [day(31, 7), day(31, 9)]);
        let two_months = "this range does not hold most of the bill of account A for 2026-11, \
                          2026-12 (gcp-main)";
        assert_eq!(said, [two_months]);
        assert_eq!(infos, [""; 0]);

        // Bills from before the first time kept, whatever else the account
        // has.
        let mut kept = two_sources();
        for row in &mut kept {
            row.kept_from = day(1, 0);
        }
        let (said, _) = warnings(&kept[..1], &their_bills(), [OCTOBER, day(31, 8)]);
        let expired = "bills that began before 2026-11-01T00:00:00Z are no longer all kept: not \
                       counted for account A (gcp-main)";
        assert_eq!(said, [expired]);

        // Twelve accounts.
        let twelve: Vec<String> = ('D'..='O').map(String::from).collect();
        let accounts: Vec<&str> = twelve.iter().map(String::as_str).collect();
        let of_twelve = ReportedRow {
            last_epoch: 12,
            kept_from: day(1, 0),
            ..source("aws-main", &accounts, serde_json::json!({}))
        };
        let of_twelve = [of_twelve];
        let bills = |periods: &[[u32; 2]]| -> Vec<BillRow> {
            let accounts = accounts.iter();
            let of_account = |account: &&str| {
                let periods = periods.iter();
                let bills = periods.map(|period| bill("aws-main", account, *period));
                bills.collect::<Vec<_>>()
            };
            accounts.flat_map(of_account).collect()
        };
        let (said, _) = warnings(&of_twelve, &[], NOVEMBER);
        let none = "aws-main has no bill in this range for 12 accounts, the first D";
        assert_eq!(said, [NOT_STATED, none]);
        let few_days = [day(28, 0), day(33, 0)];
        let (said, _) = warnings(&of_twelve, &bills(&OF_MONTHS), few_days);
        let too_little = "this range does not hold most of the bills of 12 accounts, the first D, \
                          for 2026-11, 2026-12 (aws-main)";
        assert_eq!(said, [NOT_STATED, too_little]);
        let (said, _) = warnings(&of_twelve, &bills(&OF_MONTHS), [OCTOBER, day(1, 0)]);
        let expired = "bills that began before 2026-11-01T00:00:00Z are no longer all kept: not \
                       counted for 12 accounts, the first D (aws-main)";
        assert_eq!(said, [NOT_STATED, expired]);

        // Google's first bill of a source that began within it.
        let first = ReportedRow {
            first_reported: day(2, 0),
            ..two_sources().swap_remove(0)
        };
        let of_google = [bill("gcp-main", "A", OF_GOOGLE[1])];
        let notes = of_range(&[first], &of_google, NOVEMBER);
        assert!(notes.facts.contains(r#""state":"unknown""#));
        assert_eq!(
            notes.warnings,
            ["gcp-main is complete from 2026-11-02T00:00:00Z; costs before that can be missing"]
        );

        // Nothing of it is complete, and nothing of it is kept.
        let main = || two_sources().swap_remove(0);
        for (row, text) in [
            (
                ReportedRow {
                    first_reported: 0,
                    reported_to: 0,
                    ..main()
                },
                "gcp-main has no complete day yet; its costs can be missing",
            ),
            (
                ReportedRow {
                    known_until: day(30, 0),
                    kept_from: day(31, 0),
                    ..main()
                },
                "gcp-main has nothing complete to show: it is complete to 2026-11-30T00:00:00Z, \
                 and costs before 2026-12-01T00:00:00Z are no longer all kept; its costs can be \
                 missing",
            ),
        ] {
            let of_google = [bill("gcp-main", "A", OF_GOOGLE[2])];
            let notes = of_range(&[row], &of_google, [day(31, 0), ON_THE_TENTH]);
            assert!(notes.facts.contains(r#""state":"open""#), "{text}");
            assert_eq!(notes.warnings, [text]);
        }

        // One that has never delivered.
        let notes = of_range(&four_sources()[3..], &[], NOVEMBER);
        assert_eq!(
            notes.warnings,
            ["azure-main has not reported yet; its costs are not in this answer"]
        );
        assert!(notes.facts.ends_with(r#""bills":[]}"#), "{}", notes.facts);
        assert_eq!(notes.infos, [""; 0]);
    }
}
