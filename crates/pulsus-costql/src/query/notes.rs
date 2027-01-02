//! What an answer says beside its amounts: how far its costs are complete,
//! and why an amount is not there. All words and their order are here.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Serialize, Serializer};

use super::grid::{Grid, Reason, Window};
use super::registry::CostName;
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
}

/// `all`: the limits of all figures together; `None` when no source in scope
/// has delivered.
pub fn notes(
    sources: &[Source],
    grid: &Grid,
    amount: &CostName,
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
    }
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
    amount: &CostName,
    unknown: &[Unknown<'_>],
) -> Vec<String> {
    let (first, last) = grid.span();
    type Kind = fn(&Source, &Grid, u32, u32) -> Option<String>;
    let of_kinds: [Kind; 6] = [
        complete_to,
        complete_from,
        never_complete,
        not_reported,
        nothing_complete,
        coarser_than_range,
    ];
    let of_sources = of_kinds.iter().flat_map(|of_kind| {
        let sources = sources.iter();
        sources.filter_map(|source| of_kind(source, grid, first, last))
    });
    of_sources.chain(lacking(amount, unknown)).collect()
}

/// The answer ends after the cutoff.
fn complete_to(source: &Source, _: &Grid, _: u32, last: u32) -> Option<String> {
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
fn complete_from(source: &Source, _: &Grid, first: u32, _: u32) -> Option<String> {
    match source.standing {
        Standing::Complete { from, .. } if first < from => Some(format!(
            "{} is complete from {}; costs before that can be missing",
            source.source_id,
            Second(from)
        )),
        _ => None,
    }
}

fn never_complete(source: &Source, _: &Grid, _: u32, _: u32) -> Option<String> {
    (source.standing == Standing::NotByDay).then(|| {
        let source_id = &source.source_id;
        format!("{source_id} does not state up to when it is complete; its costs can be missing")
    })
}

fn not_reported(source: &Source, _: &Grid, _: u32, _: u32) -> Option<String> {
    (source.standing == Standing::NeverDelivered).then(|| {
        let source_id = &source.source_id;
        format!("{source_id} has not reported yet; its costs are not in this answer")
    })
}

fn nothing_complete(source: &Source, _: &Grid, _: u32, _: u32) -> Option<String> {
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

fn coarser_than_range(source: &Source, grid: &Grid, _: u32, _: u32) -> Option<String> {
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
fn lacking(amount: &CostName, unknown: &[Unknown<'_>]) -> Option<String> {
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
    use super::*;
    use crate::coverage::ReportedRow;
    use crate::coverage::testing::{complete, day, four_sources};
    use crate::query::registry::NAMES;
    use crate::query::testing::{DAY, DECEMBER, Times, planned};

    fn read(rows: &[ReportedRow]) -> Vec<Source> {
        let sources = rows.iter().map(|row| Source::of(row).expect("it reads"));
        sources.collect()
    }

    fn grid_of(range: &str, times: Times) -> Grid {
        let (_, plan) = planned(&format!("sum_over_time(costql:effective{range})"), times);
        Grid::new(&plan.selectors[0], &plan.params)
    }

    fn amount(name: &str) -> &'static CostName {
        let mut names = NAMES.iter();
        names.find(|cost| cost.name == name).expect("it is a name")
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
}
