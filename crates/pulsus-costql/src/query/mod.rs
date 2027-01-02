//! What a cost name asked through PromQL answers: how far its sources have
//! reported, which whole bills a range picks if the name is for those, one
//! statement over the published lines, and exact money from its rows.
//!
//! | module | its one decision |
//! |---|---|
//! | [`registry`] | what a cost name and a label is |
//! | [`question`] | which plan asks what, and what is refused |
//! | [`grid`] | the windows and the times of a request, and what becomes of each |
//! | [`render`] | the statements' texts and their parameters |
//! | [`bills`] | which whole bills a range picks, and the state of each |
//! | [`lists`] | what a picker shows of the published charges |
//! | [`money`] | how money is rounded and printed |
//! | [`notes`] | what an answer says beside its amounts |
//! | [`tags`] | what a tag is: its text, its type and its state; and which plain label reaches it |

pub mod bills;
pub mod grid;
pub mod lists;
pub mod money;
pub mod notes;
pub mod question;
pub mod registry;
pub mod render;
pub mod tags;
#[cfg(test)]
pub(crate) mod testing;

use std::collections::BTreeSet;

use bills::{BillRow, Picked, Range};
use notes::{Found, Notes};
use pulsus_catalogue::claim::CatalogueTables;
use pulsus_delivery::errors::UNKNOWN_TABLE;
use pulsus_delivery::kind::DataKind;
use pulsus_language::answer::{Answer, Series};
use pulsus_language::error::{LanguageError, is_not_readable};
use pulsus_language::statement::Statement;
use pulsus_language::{form, period};
use question::Question;
use tags::TagPart;

use crate::catalogue::DateBasis;
use crate::coverage::{InScope, Limits, ReportedRow, Side, Source, SourceFilter, Tells};
use crate::errors::{not_built, not_readable, overflow, too_many_rows, too_many_series};
use crate::kind::CostQl;

/// ClickHouse's error of `max_rows_to_read`.
const TOO_MANY_ROWS: i32 = 158;

/// Where the bills are, and how much a query may take.
#[derive(Debug, Clone)]
pub struct BillTables {
    pub database: String,
    /// The cluster whose every server holds the publications.
    pub cluster: Option<String>,
    /// The line table, on a cluster the distributed one.
    pub lines: String,
    /// `PULSUS_COST_MAX_SERIES`.
    pub most_series: u64,
    /// `PULSUS_COST_MAX_ROWS_READ`.
    pub most_rows_read: u64,
}

/// Who asks, and where.
pub struct Asking<'a> {
    pub tenant: &'a str,
    pub tables: &'a BillTables,
    /// The time at which the request is answered, in Unix seconds.
    pub asked_at: i64,
}

impl BillTables {
    /// The catalogue's tables, for the text of a statement over them.
    fn catalogue(&self) -> CatalogueTables {
        CatalogueTables {
            database: self.database.clone(),
            language: CostQl::LANGUAGE,
            cluster: self.cluster.clone(),
            insert_quorum: 0,
            log_comment: None,
        }
    }

    /// What an error of ClickHouse means for any statement of a query; `None`
    /// for one that every query is answered alike.
    pub fn refusal(&self, code: i32) -> Option<LanguageError> {
        match code {
            UNKNOWN_TABLE => Some(not_built()),
            TOO_MANY_ROWS => Some(too_many_rows(self.most_rows_read)),
            _ if is_not_readable(code) => Some(not_readable()),
            _ => None,
        }
    }
}

/// A query that is accepted, before it is known how far its sources have
/// reported.
#[derive(Debug)]
pub struct Asked {
    question: Question,
    tenant: String,
    tables: BillTables,
    asked_at: i64,
    sources: Statement,
}

/// What follows once it is known.
#[derive(Debug)]
pub enum Next {
    /// The bills in its range are read first.
    Bills(BillsQuestion),
    Ready(Compiled),
}

/// A query for whole bills, before it is known which there are.
#[derive(Debug)]
pub struct BillsQuestion {
    asked: Asked,
    in_scope: InScope,
    /// The last publication that it reads.
    epoch: u64,
    /// From when on the bills are all kept.
    kept_from: u32,
    statement: Statement,
}

/// A query's statement, and what becomes of the rows.
#[derive(Debug)]
pub struct Compiled {
    question: Question,
    in_scope: InScope,
    /// Those that count, if the query is for whole bills.
    picked: Option<Picked>,
    statement: Option<Statement>,
    most_series: u64,
    /// The rows taken, each series' points by the number of their window.
    taken: Vec<TakenSeries>,
}

#[derive(Debug)]
struct TakenSeries {
    labels: Vec<String>,
    limits: Limits,
    points: Vec<(u64, i128)>,
    /// The first window in which a line lacks the amount.
    first_lacking: Option<u64>,
}

/// A question about a cost name, or why it is refused.
pub fn compile(asked: &form::Asked<'_>, tables: &BillTables) -> Result<Asked, LanguageError> {
    let question = Question::new(asked)?;
    let asking = Asking {
        tenant: asked.tenant,
        tables,
        asked_at: asked.now_ms.div_euclid(1_000),
    };
    Ok(Asked {
        sources: render::sources(&question, &asking),
        question,
        tenant: asked.tenant.to_owned(),
        tables: tables.clone(),
        asked_at: asking.asked_at,
    })
}

impl Asked {
    /// How far each source of the tenant has reported.
    pub fn sources(&self) -> &Statement {
        &self.sources
    }

    /// What follows from the rows of [`Asked::sources`].
    pub fn after_sources(self, rows: Vec<ReportedRow>) -> Result<Next, LanguageError> {
        let sources = rows.iter().map(Source::of).collect::<Result<Vec<_>, _>>()?;
        let question = &self.question;
        let filters: Vec<SourceFilter<'_>> = question
            .filters
            .iter()
            .filter_map(|(named, operator, value)| {
                Some((named.label.value.tells?, *operator, &value[..]))
            })
            .collect();
        let labels: Vec<Option<Tells>> = question
            .labels
            .iter()
            .map(|named| named.label.value.tells)
            .collect();
        let in_scope = InScope::new(sources, &filters, &labels);
        let epoch = rows.iter().map(|row| row.last_epoch).max();
        let epoch = epoch.unwrap_or_default();
        let kept_from = rows.iter().map(|row| row.kept_from).max();
        let kept_from = kept_from.unwrap_or_default();
        Ok(match question.amount.dates {
            DateBasis::Charges => Next::Ready(self.of_charges(in_scope, epoch)),
            DateBasis::Bills => self.of_bills(in_scope, epoch, kept_from),
        })
    }

    /// Which bills there are is asked first, if a source has any.
    fn of_bills(self, in_scope: InScope, epoch: u64, kept_from: u32) -> Next {
        if !in_scope.sources().iter().any(Source::has_delivered) {
            return Next::Ready(self.compiled(in_scope, Some(Picked::default()), None));
        }
        Next::Bills(BillsQuestion {
            statement: render::bills(&self.question, &self.asking(), epoch),
            asked: self,
            in_scope,
            epoch,
            kept_from,
        })
    }

    /// The question at the limits of its sources.
    fn of_charges(self, in_scope: InScope, epoch: u64) -> Compiled {
        let question = &self.question;
        let statement = in_scope
            .figures()
            .filter(|figures| {
                let limits: BTreeSet<Limits> = figures.all().collect();
                limits
                    .into_iter()
                    .any(|limits| question.grid.reaches(limits))
            })
            .map(|figures| {
                let (first, last) = question.grid.span();
                let earliest = figures.all().map(|limits| limits.from).min();
                let latest = figures.all().map(|limits| limits.until).max();
                let reported = render::Reported {
                    epoch,
                    from: first.max(earliest.unwrap_or_default()),
                    until: last.min(latest.unwrap_or_default()),
                    starts: figures.side(Side::Start, first, last),
                    cutoffs: figures.side(Side::Cutoff, first, last),
                    windows_from: figures.each(|limits| question.grid.reported(*limits).0),
                    windows_until: figures.each(|limits| question.grid.reported(*limits).1),
                };
                render::costs(question, &self.asking(), &reported)
            });
        self.compiled(in_scope, None, statement)
    }

    fn compiled(
        self,
        in_scope: InScope,
        picked: Option<Picked>,
        statement: Option<Statement>,
    ) -> Compiled {
        Compiled {
            question: self.question,
            in_scope,
            picked,
            statement,
            most_series: self.tables.most_series,
            taken: Vec::new(),
        }
    }

    fn asking(&self) -> Asking<'_> {
        Asking {
            tenant: &self.tenant,
            tables: &self.tables,
            asked_at: self.asked_at,
        }
    }
}

impl BillsQuestion {
    /// The bills that meet the range.
    pub fn statement(&self) -> &Statement {
        &self.statement
    }

    /// The question over the bills that count among `rows`, those of
    /// [`BillsQuestion::statement`].
    pub fn compiled(self, rows: Vec<BillRow>) -> Result<Compiled, LanguageError> {
        let BillsQuestion {
            asked,
            in_scope,
            epoch,
            kept_from,
            ..
        } = self;
        let end = asked.question.grid.first_end;
        let range = Range {
            asked: period::Range {
                from_ms: end.saturating_sub(asked.question.grid.range),
                until_ms: end,
            },
            now: asked.asked_at,
        };
        let picked = Picked::of(&rows, in_scope.sources(), &range, kept_from);
        let statement = (!picked.bills.is_empty())
            .then(|| render::bill_points(&asked.question, &asked.asking(), epoch, &picked));
        Ok(asked.compiled(in_scope, Some(picked), statement))
    }
}

impl Compiled {
    /// `None`: no charge can be in the answer.
    pub fn statement(&self) -> Option<&Statement> {
        self.statement.as_ref()
    }

    /// Takes a row of the statement: a series' labels, its points as the
    /// numbers of their windows and their amounts, and the first window in
    /// which a line lacks the amount. Says how many points of the answer it
    /// makes.
    pub fn take(
        &mut self,
        labels: Vec<String>,
        points: Vec<(u64, String)>,
        first_lacking: Option<u64>,
    ) -> Result<u64, LanguageError> {
        if self.taken.len() as u64 >= self.most_series {
            return Err(too_many_series(self.most_series));
        }
        // A bill counts as a whole, or as far as it has come.
        let limits = match self.picked {
            Some(_) => Limits::NONE,
            None => self.in_scope.of_series(&labels).unwrap_or(Limits::NONE),
        };
        let points = points
            .into_iter()
            .map(|(number, amount)| Some((number, money::units(&amount)?)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(overflow)?;
        let of_each = self.question.grid.stamps.of_each_window();
        let count = (points.len() as u64).saturating_mul(of_each);
        self.taken.push(TakenSeries {
            labels,
            limits,
            points,
            first_lacking,
        });
        Ok(count)
    }

    /// `limit`: how many series it may have.
    pub fn answer(mut self, limit: Option<usize>) -> Answer {
        let taken = std::mem::take(&mut self.taken);
        let question = &self.question;
        let rows = taken.iter().map(|taken| &taken.labels[..]);
        let read_as_tags = match self.statement {
            Some(_) => notes::read_as_tags(question, rows),
            None => Vec::new(),
        };
        let answered = taken.into_iter().map(|taken| answered(question, taken));
        // One without a point is told of, and is no series of the answer.
        let (mut shown, without): (Vec<Answered>, Vec<Answered>) =
            answered.partition(|answered| !answered.series.points.is_empty());
        shown.sort_by(|one, other| one.series.labels.cmp(&other.series.labels));
        let most = limit.unwrap_or(usize::MAX);
        let cut = shown.len() > most;
        shown.truncate(most);

        let told: Vec<Found<'_>> = shown.iter().chain(&without).map(Answered::found).collect();
        let Notes {
            facts,
            warnings,
            mut infos,
        } = match &self.picked {
            Some(picked) => notes::of_bills(self.in_scope.sources(), picked),
            None => notes::notes(
                self.in_scope.sources(),
                &question.grid,
                question.amount,
                &told,
                self.in_scope.of_all(),
            ),
        };
        infos.extend(read_as_tags);
        Answer {
            series: shown.into_iter().map(|answered| answered.series).collect(),
            facts,
            warnings,
            infos,
            cut,
        }
    }
}

/// A series as it is answered, and what is told of it.
struct Answered {
    series: Series,
    limits: Limits,
    /// The first time at which a line lacks the amount.
    first_lacking: Option<i64>,
}

impl Answered {
    fn found(&self) -> Found<'_> {
        let labels = self.series.labels.iter();
        Found {
            labels: labels
                .map(|(name, value)| (&name[..], &value[..]))
                .collect(),
            limits: self.limits,
            first_lacking: self.first_lacking,
            has_points: !self.series.points.is_empty(),
        }
    }
}

/// An empty label is no label.
fn answered(question: &Question, taken: TakenSeries) -> Answered {
    let TakenSeries {
        labels,
        limits,
        mut points,
        first_lacking,
    } = taken;
    let of_lines = || question.labels.iter().zip(&labels);
    let currency = of_lines()
        .find(|(named, _)| registry::is_currency(named.label))
        .map_or("", |(_, value)| value);
    // One that the query leaves out is that of a tag with a text.
    let state_of = |key: &str| {
        let is_it = |named: &registry::NamedLabel| {
            named.label.value.source == registry::Source::Tag(TagPart::State) && named.key() == key
        };
        let found = of_lines().find(|(named, _)| is_it(named));
        found.map_or("value", |(_, state)| state)
    };
    let stamps = &question.grid.stamps;
    points.sort_unstable_by_key(|(number, _)| *number);
    let first_lacking = first_lacking.and_then(|number| stamps.of_window(number).next());
    let amounts = points
        .iter()
        .map(|(number, units)| (number, money::print(*units, currency)))
        .flat_map(|(number, amount)| {
            let times = stamps.of_window(*number);
            times.map(move |time| (time, amount.clone()))
        });
    let fixed = registry::LABELS
        .iter()
        .filter_map(|label| Some((label.name, label.value.fixed(question.amount)?)));
    let mut shown: Vec<(String, String)> = of_lines()
        .map(|(named, value)| {
            let value = match named.label.value.source {
                registry::Source::Tag(TagPart::Value) => tags::shown(value, state_of(named.key())),
                _ => value,
            };
            (&named.name[..], value)
        })
        .chain(fixed)
        .filter(|(_, value)| !value.is_empty())
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    shown.sort_unstable();
    Answered {
        series: Series {
            points: amounts.collect(),
            labels: shown,
        },
        limits,
        first_lacking,
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{
        DAY, DECEMBER, OF_GOOGLE, OF_MONTHS, Times, as_they_came, bill, planned, single,
        their_bills, to_ask, two_sources,
    };
    use super::*;
    use crate::coverage::testing::{complete, day, four_sources};

    fn asked(query: &str, times: Times, most_series: u64) -> Asked {
        let (expr, plan) = planned(query, times);
        let tables = BillTables {
            most_series,
            ..single()
        };
        compile(&to_ask(&expr, &plan, &[]), &tables).expect("it is accepted")
    }

    /// What follows on `rows` for a name that goes by the charges' dates.
    fn ready(asked: Asked, rows: &[ReportedRow]) -> Compiled {
        match asked.after_sources(rows.to_vec()) {
            Ok(Next::Ready(compiled)) => compiled,
            other => panic!("{other:?}"),
        }
    }

    /// Of a source whose costs count as they came.
    fn compiled(query: &str, times: Times, most_series: u64) -> Compiled {
        ready(asked(query, times, most_series), &as_they_came())
    }

    fn take(
        compiled: &mut Compiled,
        labels: &[&str],
        points: &[(u64, &str)],
    ) -> Result<u64, String> {
        let labels = labels.iter().map(|value| (*value).to_owned()).collect();
        let (lacking, with_amount): (Vec<_>, Vec<_>) =
            points.iter().partition(|(_, amount)| *amount == "null");
        let first_lacking = lacking.iter().map(|(number, _)| *number).min();
        let with_amount = with_amount.into_iter();
        let points = with_amount.map(|(number, amount)| (number, amount.to_owned()));
        compiled
            .take(labels, points.collect(), first_lacking)
            .map_err(|refused| refused.to_string())
    }

    fn series(labels: &[(&str, &str)], points: &[(i64, &str)]) -> Series {
        let fixed = [
            ("cost_basis", "effective"),
            ("cost_origin", "provider"),
            ("cost_kind", "money"),
        ];
        let labels = labels.iter().chain(&fixed);
        let labels = labels.map(|(name, value)| ((*name).to_owned(), (*value).to_owned()));
        let mut labels: Vec<(String, String)> = labels.collect();
        labels.sort();
        Series {
            labels,
            points: points
                .iter()
                .map(|(time, amount)| (*time, (*amount).to_owned()))
                .collect(),
        }
    }

    const BY_PROVIDER: &str = "sum by (provider) (sum_over_time(costql:effective[1d]))";
    const GBP: [&str; 3] = ["GCP", "GBP", "GBP"];

    /// T7.
    #[test]
    fn rows_into_an_answer() {
        let chart = Times::chart(DECEMBER - 29 * DAY, DECEMBER, DAY);
        let of_gbp = [
            ("provider", "GCP"),
            ("currency", "GBP"),
            ("billing_currency", "GBP"),
        ];
        let of_jpy = [("currency", "JPY"), ("billing_currency", "JPY")];
        let first = DECEMBER - 29 * DAY;

        let mut two = compiled(BY_PROVIDER, chart, 2);
        let rows = [(19, "200"), (0, "-20"), (9, "130.012")];
        assert_eq!(take(&mut two, &GBP, &rows), Ok(3));
        assert_eq!(take(&mut two, &["", "JPY", "JPY"], &[(1, "1234")]), Ok(1));
        let answer = two.answer(None);
        assert_eq!(
            answer.series,
            [
                series(
                    &of_gbp,
                    &[
                        (first, "-20.00"),
                        (first + 9 * DAY, "130.01"),
                        (first + 19 * DAY, "200.00"),
                    ]
                ),
                series(&of_jpy, &[(first + DAY, "1234")]),
            ]
        );
        assert_eq!(
            answer.facts,
            concat!(
                r#"{"attribution":"charge_start","complete_until":["#,
                r#"{"source_id":"gcp-main","granularity":"day","from":null,"until":null}]}"#,
            )
        );
        assert_eq!(
            answer.warnings,
            ["gcp-main does not state up to when it is complete; its costs can be missing"]
        );

        // One window for every time of a chart.
        let fixed =
            "sum by (provider) (sum_over_time(costql:effective[30d] @ 1796083200))".to_owned();
        let three_points = Times::chart(DECEMBER, DECEMBER + 2 * DAY, DAY);
        let mut same = compiled(&fixed, three_points, 2);
        assert_eq!(take(&mut same, &GBP, &[(0, "330.012")]), Ok(3));
        let points = [0, 1, 2].map(|day| (DECEMBER + day * DAY, "330.01"));
        assert_eq!(same.answer(None).series, [series(&of_gbp, &points)]);

        // One series more than may be.
        let mut three = compiled(BY_PROVIDER, chart, 2);
        for currency in ["GBP", "USD"] {
            let taken = take(&mut three, &["GCP", currency, currency], &[(0, "1")]);
            assert_eq!(taken, Ok(1));
        }
        assert_eq!(
            take(&mut three, &["GCP", "JPY", "JPY"], &[(0, "1")]),
            Err("QUERY_LIMIT_EXCEEDED: the answer has more than 2 series \
                 (PULSUS_COST_MAX_SERIES); group by fewer labels"
                .to_owned())
        );

        for too_large in [
            "170141183460469231731687303.715884105728",
            "-170141183460469231731687303.715884105729",
        ] {
            let mut one = compiled(BY_PROVIDER, chart, 2);
            assert_eq!(
                take(&mut one, &GBP, &[(0, too_large)]),
                Err("NUMERIC_OVERFLOW: a sum is larger than money can hold".to_owned())
            );
        }
    }

    /// T8, the errors of ClickHouse.
    #[test]
    fn what_an_error_of_the_database_means() {
        let tables = single();
        let text = |code| tables.refusal(code).map(|refused| refused.to_string());
        assert_eq!(
            [60, 158, 369, 241].map(text),
            [
                Some("SOURCE_UNAVAILABLE: this database was built without CostQL".to_owned()),
                Some(
                    "QUERY_LIMIT_EXCEEDED: the query reads more than 1000000000 rows \
                     (PULSUS_COST_MAX_ROWS_READ); choose a shorter range or add a filter"
                        .to_owned()
                ),
                Some(
                    "SOURCE_UNAVAILABLE: not every bill line can be read now; send it again"
                        .to_owned()
                ),
                None,
            ]
        );
        let not_readable = text(369);
        for code in [32, 95, 96, 198, 209, 210, 265, 279, 297, 519, 904] {
            assert_eq!(text(code), not_readable, "{code}");
        }
    }

    /// The member `unknown` of an answer: of each entry the account, the day
    /// of its time counted from 1 November, and the reason.
    fn unknown(answer: &Answer) -> Vec<(String, i64, String)> {
        let facts: serde_json::Value = serde_json::from_str(&answer.facts).expect("JSON");
        let entries = facts["unknown"].as_array().cloned().unwrap_or_default();
        let entry = |entry: &serde_json::Value| {
            let text = |value: &serde_json::Value| value.as_str().unwrap_or_default().to_owned();
            let time = entry["t"].as_i64().expect("whole seconds") - i64::from(day(1, 0));
            let account = text(&entry["labels"]["billing_account"]);
            (account, time / (DAY / 1_000) + 1, text(&entry["reason"]))
        };
        entries.iter().map(entry).collect()
    }

    /// T10.
    #[test]
    fn rows_at_the_limits() {
        let (late, early) = ("not_yet_reported", "incomplete_source");
        let lacks = "basis_unavailable";
        let entry =
            |account: &str, day: i64, reason: &str| (account.to_owned(), day, reason.to_owned());
        let by_account = "sum by (billing_account) (sum_over_time(costql:list[1d]))";
        let ask = |times: Times, rows: &[ReportedRow]| ready(asked(by_account, times, 9), rows);
        // 1 to 5 December; A is complete to the 2nd, 08:00. A null in a whole
        // window, and in a shortened one.
        let chart = Times::chart(DECEMBER, DECEMBER + 4 * DAY, DAY);
        let mut of_four = ask(chart, &four_sources());
        assert!(of_four.statement().is_some());
        let of_a = [(0, "24"), (1, "1"), (2, "null")];
        assert_eq!(take(&mut of_four, &["A", "GBP", "GBP"], &of_a), Ok(2));
        let of_b = [(1, "1")];
        assert_eq!(take(&mut of_four, &["B", "GBP", "GBP"], &of_b), Ok(1));
        let of_c = [(4, "null")];
        assert_eq!(take(&mut of_four, &["C", "USD", "USD"], &of_c), Ok(0));
        let answer = of_four.answer(None);
        let shown: Vec<_> = answer
            .series
            .iter()
            .map(|series| series.points.clone())
            .collect();
        assert_eq!(
            shown,
            [
                vec![
                    (DECEMBER, "24.00".to_owned()),
                    (DECEMBER + DAY, "1.00".to_owned())
                ],
                vec![(DECEMBER + DAY, "1.00".to_owned())],
            ]
        );
        assert_eq!(
            unknown(&answer),
            [
                entry("A", 33, lacks),
                entry("A", 34, late),
                entry("B", 33, late),
                entry("C", 35, lacks),
            ]
        );

        // All three reasons for one series.
        let days = [complete("x", "A", "P", [day(3, 0), day(6, 0)])];
        let first = i64::from(day(3, 0)) * 1_000;
        let chart = Times::chart(first, first + 5 * DAY, DAY);
        let mut of_one = ask(chart, &days);
        let lacking = [(2, "null"), (3, "null")];
        assert_eq!(take(&mut of_one, &["A", "GBP", "GBP"], &lacking), Ok(0));
        let answer = of_one.answer(None);
        assert_eq!(answer.series, []);
        let expected = [
            entry("A", 3, early),
            entry("A", 5, lacks),
            entry("A", 7, late),
        ];
        assert_eq!(unknown(&answer), expected);

        // No rows: the limits of the whole scope.
        let empty = ask(chart, &days);
        assert!(empty.statement().is_some());
        assert_eq!(
            unknown(&empty.answer(None)),
            [entry("", 3, early), entry("", 7, late)]
        );

        // Nothing to read: every window is outside, no source has delivered,
        // or there is none.
        let after = Times::instant(DECEMBER + 4 * DAY);
        let outside = ask(after, &days);
        assert!(outside.statement().is_none());
        assert_eq!(unknown(&outside.answer(None)), [entry("", 35, late)]);
        for rows in [&four_sources()[3..], &[]] {
            let nothing = ask(after, rows);
            assert!(nothing.statement().is_none());
            assert_eq!(unknown(&nothing.answer(None)), []);
        }

        // One with nothing complete counts as it came, and holds nothing back.
        let nothing_complete = ReportedRow {
            first_reported: 0,
            reported_to: 0,
            ..complete("new", "E", "Q", [0, 0])
        };
        let main = four_sources().swap_remove(0);
        let until = |rows: &[ReportedRow]| {
            let sum = "sum(sum_over_time(costql:effective[30d]))";
            let compiled = ready(asked(sum, after, 9), rows);
            let statement = compiled.statement().expect("there is one");
            let mut parameters = statement.parameters.iter();
            let until = parameters.find(|(name, _)| name == "until");
            until.expect("it is sent").1.clone()
        };
        let alone = std::slice::from_ref(&nothing_complete);
        assert_eq!(until(alone), "2026-12-05 00:00:00");
        assert_eq!(
            until(&[nothing_complete.clone(), main]),
            "2026-12-02 08:00:00"
        );
    }

    /// What a query for whole bills is, once `rows` say which there are.
    fn of_bills(
        query: &str,
        times: Times,
        sources: Vec<ReportedRow>,
        rows: Vec<BillRow>,
    ) -> Compiled {
        match asked(query, times, 9).after_sources(sources) {
            Ok(Next::Bills(question)) => question.compiled(rows).expect("it reads"),
            other => panic!("{other:?}"),
        }
    }

    /// The accounts of the bills that an answer names, each with its month.
    fn bills_named(answer: &Answer) -> Vec<String> {
        let facts: serde_json::Value = serde_json::from_str(&answer.facts).expect("JSON");
        let bills = facts["bills"].as_array().expect("the bills");
        let name = |bill: &serde_json::Value| {
            let text = |field: &str| bill[field].as_str().unwrap_or_default().to_owned();
            format!("{} {}", text("billing_account"), text("month"))
        };
        bills.iter().map(name).collect()
    }

    fn sent<'a>(compiled: &'a Compiled, wanted: &str) -> &'a str {
        let statement = compiled.statement().expect("there is one");
        let mut parameters = statement.parameters.iter();
        let found = parameters.find(|(name, _)| name == wanted);
        found.map_or("", |(_, value)| value)
    }

    /// T5.
    #[test]
    fn bills_into_an_answer() {
        let by_account = "sum by (billing_account) (sum_over_time(costql:invoice[30d]))";
        let november = Times::instant(DECEMBER);
        // What the statement answers: the bills that meet November.
        let meets = |row: &BillRow| row.starts < day(31, 0) && row.ends > day(1, 0);
        let mut rows = their_bills();
        rows.retain(meets);
        // Of a source that this tenant does not have.
        rows.push(bill("other", "A", OF_MONTHS[1]));
        let mut compiled = of_bills(by_account, november, two_sources(), rows);
        let periods = "[(1793491200,1796083200),(1793516400,1796112000)]";
        assert_eq!(sent(&compiled, "periods"), periods);
        assert_eq!(
            take(&mut compiled, &["A", "GBP", "GBP"], &[(0, "342")]),
            Ok(1)
        );
        assert_eq!(
            take(&mut compiled, &["C", "USD", "USD"], &[(0, "30.5")]),
            Ok(1)
        );
        let answer = compiled.answer(None);
        let of_invoice = |account: &str, currency: &str, amount: &str| {
            let labels = [
                ("billing_account", account),
                ("currency", currency),
                ("billing_currency", currency),
            ];
            let mut series = series(&labels, &[(DECEMBER, amount)]);
            series.labels[2].1 = "billed".to_owned();
            series
        };
        assert_eq!(
            answer.series,
            [
                of_invoice("A", "GBP", "342.00"),
                of_invoice("C", "USD", "30.50")
            ]
        );
        assert_eq!(bills_named(&answer), ["C 2026-11", "A 2026-11"]);
        assert_eq!(answer.infos, ["whole bills counted: 2026-11"]);

        // From 1 October to now. Two accounts have one period, and the filter
        // leaves a source and an account out.
        let noon = Times::instant(DECEMBER + 9 * DAY + DAY / 2);
        let since_october = |filter: &str| {
            let query = format!("sum(sum_over_time(costql:invoice{filter}[1692h]))");
            of_bills(&query, noon, two_sources(), their_bills())
        };
        let of_aws = since_october(r#"{provider="AWS"}"#);
        let periods = "[(1790812800,1793491200),(1793491200,1796083200),(1796083200,1798761600)]";
        assert_eq!(sent(&of_aws, "periods"), periods);
        let of_c = ["C 2026-10", "C 2026-11", "C 2026-12"];
        let of_both = [&of_c[..], &["D 2026-12"]].concat();
        assert_eq!(bills_named(&of_aws.answer(None)), of_both);
        let of_c_alone = since_october(r#"{provider="AWS", billing_account!="D"}"#);
        assert_eq!(bills_named(&of_c_alone.answer(None)), of_c);

        // October's bills are no longer all kept.
        let mut sources = two_sources();
        for row in &mut sources {
            row.kept_from = day(1, 0);
        }
        let sum = "sum(sum_over_time(costql:invoice[1692h]))";
        let kept = of_bills(sum, noon, sources, their_bills());
        let periods = "[(1793491200,1796083200),(1793516400,1796112000),\
                       (1796083200,1798761600),(1796112000,1798790400)]";
        assert_eq!(sent(&kept, "periods"), periods);
        assert_eq!(
            bills_named(&kept.answer(None)),
            [
                "C 2026-11",
                "C 2026-12",
                "D 2026-12",
                "A 2026-11",
                "A 2026-12"
            ]
        );

        // No bill counts, and no source has delivered.
        let none = of_bills(by_account, november, two_sources(), Vec::new());
        assert!(none.statement().is_none());
        let answer = none.answer(None);
        assert_eq!((answer.series.len(), bills_named(&answer).len()), (0, 0));
        assert_eq!(answer.infos, [""; 0]);
        for sources in [four_sources().split_off(3), Vec::new()] {
            let nothing = ready(asked(by_account, november, 9), &sources);
            assert!(nothing.statement().is_none());
            assert!(bills_named(&nothing.answer(None)).is_empty());
        }
        let bill_of_october = [bill("gcp-main", "A", OF_GOOGLE[0])];
        let too_early = of_bills(by_account, november, two_sources(), bill_of_october.into());
        assert!(too_early.statement().is_none());
    }

    /// The windows are then those of the whole scope, whether no line was
    /// found or none with the amount.
    #[test]
    fn an_answer_without_a_point() {
        let by_account = "sum by (billing_account) (sum_over_time(costql:list[84h]))";
        let noon = Times::instant(DECEMBER + 2 * DAY + DAY / 2);
        let of_a = [complete("x", "A", "P", [day(1, 0), day(32, 8)])];
        let windows = r#""windows":[{"t":1796299200,"from":"2026-11-30T00:00:00Z","until":"2026-12-02T08:00:00Z"}]"#;
        let without_rows = ready(asked(by_account, noon, 9), &of_a).answer(None);
        assert!(
            without_rows.facts.contains(windows),
            "{}",
            without_rows.facts
        );
        assert_eq!(unknown(&without_rows), []);

        let mut lacking = ready(asked(by_account, noon, 9), &of_a);
        assert_eq!(
            take(&mut lacking, &["A", "GBP", "GBP"], &[(0, "null")]),
            Ok(0)
        );
        let lacking = lacking.answer(None);
        assert_eq!(lacking.series, []);
        assert!(lacking.facts.contains(windows), "{}", lacking.facts);
        let entry = ("A".to_owned(), 33, "basis_unavailable".to_owned());
        assert_eq!(unknown(&lacking), [entry]);
    }

    /// T5 of query plan 8.
    #[test]
    fn a_label_nobody_uses() {
        let note = |label: &str| {
            format!(
                "{label} is read as a tag; this answer has no value for it other than (untagged)"
            )
        };
        let infos = |query: &str, rows: &[&[&str]]| {
            let query = query.replace("SUM", "sum_over_time(costql:effective");
            let november = Times::instant(DECEMBER);
            let mut compiled = compiled(&query, november, 10_000);
            for row in rows {
                let labels = row.iter().chain(&["GBP", "GBP"]);
                let labels = labels.map(|label| (*label).to_owned()).collect();
                let taken = compiled.take(labels, vec![(0, "1".to_owned())], None);
                taken.expect("it is taken");
            }
            compiled.answer(None).infos
        };
        let (none, by_team) = (Vec::<String>::new(), "sum by (team) (SUM[30d]))");
        let filtered = r#"sum(SUM{team="data"}[30d]))"#;
        let two = r#"sum by (team) (SUM{job="api"}[30d]))"#;
        for (query, rows, expected) in [
            (filtered, &[][..], vec![note("team")]),
            (filtered, &[&[][..]], none.clone()),
            (by_team, &[], vec![note("team")]),
            (by_team, &[&["(untagged)"]], vec![note("team")]),
            (by_team, &[&["(untagged)"], &["data"]], none.clone()),
            (r#"sum(SUM{team!="data"}[30d]))"#, &[&[]], none.clone()),
            (two, &[], vec![note("team"), note("job")]),
            (two, &[&["(untagged)"]], vec![note("team")]),
            (r#"sum by ("tag:team") (SUM[30d]))"#, &[], none.clone()),
        ] {
            assert_eq!(infos(query, rows), expected, "{query}, {rows:?}");
        }
        // Nothing is reported yet, so nothing is read.
        let by_team = by_team.replace("SUM", "sum_over_time(costql:effective");
        let unread = ready(asked(&by_team, Times::instant(DECEMBER), 10_000), &[]);
        assert!(unread.statement().is_none());
        assert_eq!(unread.answer(None).infos, none);
    }

    /// What speaks of single series is that of the series that stay.
    #[test]
    fn a_limit_on_the_series() {
        let by_account = "sum by (billing_account) (sum_over_time(costql:list[84h]))";
        let noon = Times::instant(DECEMBER + 2 * DAY + DAY / 2);
        let answer = |limit: Option<usize>| {
            let mut of_four = ready(asked(by_account, noon, 9), &four_sources());
            for (account, currency, amount) in [
                ("C", "USD", "3"),
                ("B", "GBP", "2"),
                ("A", "GBP", "1"),
                ("D", "GBP", "null"),
            ] {
                let taken = take(&mut of_four, &[account, currency, currency], &[(0, amount)]);
                assert!(taken.is_ok(), "{account}");
            }
            of_four.answer(limit)
        };
        let accounts = |answer: &Answer| -> Vec<String> {
            let labels = answer
                .series
                .iter()
                .map(|series| series.labels[0].1.clone());
            labels.collect()
        };
        let until = |answer: &Answer| -> Vec<String> {
            let facts: serde_json::Value = serde_json::from_str(&answer.facts).expect("JSON");
            let windows = facts["windows"].as_array().cloned().unwrap_or_default();
            let until = windows.iter().map(|window| window["until"].as_str());
            until
                .map(|time| time.unwrap_or_default().to_owned())
                .collect()
        };
        let (of_a, of_b) = ("2026-12-02T08:00:00Z", "2026-12-02T00:00:00Z");
        for (limit, shown, windows, cut) in [
            (None, &["A", "B", "C"][..], &[of_b, of_a][..], false),
            (Some(3), &["A", "B", "C"], &[of_b, of_a], false),
            (Some(2), &["A", "B"], &[of_b, of_a], true),
            (Some(1), &["A"], &[of_a], true),
        ] {
            let answer = answer(limit);
            assert_eq!(accounts(&answer), shown, "{limit:?}");
            assert_eq!(until(&answer), windows, "{limit:?}");
            assert_eq!(answer.cut, cut, "{limit:?}");
            // One without a point was never among them.
            let of_d = ("D".to_owned(), 33, "basis_unavailable".to_owned());
            assert_eq!(unknown(&answer), [of_d], "{limit:?}");
        }
    }
}
