//! A question: what the clouds emitted in the months of a range (issue
//! #1147). It is answered by at most two statements, which the caller sends.
//!
//! | module | its one decision |
//! |---|---|
//! | [`registry`] | what a carbon name and a label is |
//! | [`question`] | which months count, and the state of each account's month |
//! | [`render`] | the two statements |
//! | [`figures`] | whether every row was read, and the series |
//! | [`notes`] | what the reader is told beside the figures |

pub mod figures;
mod month;
pub mod notes;
pub mod question;
pub mod registry;
pub mod render;

#[cfg(test)]
mod testing;

use std::collections::BTreeMap;

use pulsus_language::answer::Answer;
use pulsus_language::error::LanguageError;
use pulsus_language::form::{self, Form};
use pulsus_language::period::Range;
use pulsus_language::statement::Statement;
use serde::Serialize;

use figures::{FigureRow, Figures, months_of};
use month::Month;
use notes::{Methods, Note, methods, notes};
use question::{Chosen, Filters, NoValue, Question, SourceRow, Times};
use registry::{CARBON, Column, Value};
use render::Asking;

/// The question of `asked`, or why it is refused.
pub fn read<'a>(asked: &form::Asked<'a>) -> Result<Form<'a, (), Value>, LanguageError> {
    form::read(asked, &CARBON)
}

/// A question that is accepted, before it is known what has been delivered.
#[derive(Debug)]
pub struct Asked<'a> {
    times: Times,
    /// The time of the answer, in Unix milliseconds.
    at_ms: i64,
    filters: Filters,
    columns: Vec<&'static Column>,
    asking: Asking<'a>,
}

/// A question of which the deliveries are known.
#[derive(Debug)]
pub struct Compiled<'a> {
    asked: Asked<'a>,
    question: Question,
    chosen: Chosen,
}

impl<'a> Asked<'a> {
    /// The answer if the range picks nothing.
    pub fn new(
        asked: &form::Asked<'_>,
        form: &Form<'_, (), Value>,
        filters: Filters,
        asking: Asking<'a>,
    ) -> Result<Asked<'a>, Answer> {
        let until_ms = asked.plan.params.start_ms;
        let range = Range {
            from_ms: until_ms.saturating_sub(form.selector.range_ms.unwrap_or_default()),
            until_ms,
        };
        Ok(Asked {
            times: Times::of(range, asked.now_ms).map_err(without_value)?,
            at_ms: until_ms,
            filters,
            columns: form
                .labels
                .iter()
                .filter_map(|named| named.label.value)
                .collect(),
            asking,
        })
    }

    /// Who has delivered what.
    pub fn deliveries_found(&self) -> Statement {
        render::deliveries_found(&self.times, &self.asking)
    }

    /// The question, now that the rows of [`Asked::deliveries_found`] are
    /// known.
    pub fn compiled(self, rows: &[SourceRow]) -> Result<Compiled<'a>, LanguageError> {
        let question = Question::new(&self.times, &self.filters, rows)?;
        Ok(Compiled {
            chosen: question.chosen(),
            question,
            asked: self,
        })
    }
}

impl Compiled<'_> {
    /// The figures; `None` if nothing that was delivered can be in them.
    pub fn kilograms(&self) -> Option<Statement> {
        let Asked {
            columns, asking, ..
        } = &self.asked;
        let bases = self.question.bases.len();
        let is_any = !self.chosen.epochs.is_empty();
        is_any.then(|| render::kilograms(&self.chosen, columns, bases, asking))
    }

    /// The answer with the rows of [`Compiled::kilograms`], `None` if it was
    /// not sent, and with the first `limit` series in the order of their
    /// labels.
    pub fn answer(
        self,
        rows: Option<Vec<FigureRow>>,
        limit: Option<usize>,
    ) -> Result<Answer, LanguageError> {
        let most_series = self.asked.asking.tables.most_series;
        let checked = |rows| Figures::checked(rows, &self.chosen, most_series);
        let figures = rows.map(checked).transpose()?.unwrap_or_default();
        let series = figures.series(&self.asked.columns, self.asked.at_ms);
        let said = Said::of(&self.question, &figures, &self.asked.columns);
        let mut answer = said.beside(series);
        let most = limit.unwrap_or(usize::MAX);
        answer.cut = answer.series.len() > most;
        answer.series.truncate(most);
        Ok(answer)
    }
}

/// The answer to a question for which nothing has to be read.
fn without_value(reason: NoValue) -> Answer {
    Said::without_value(reason).beside(Vec::new())
}

/// What an answer says beside its series.
#[derive(Debug, PartialEq, Eq)]
struct Said {
    warnings: Vec<String>,
    /// JSON: the response's member.
    facts: String,
}

#[derive(Serialize)]
struct Facts<'a> {
    unit: &'static str,
    /// By basis, those with a figure.
    months: BTreeMap<&'a str, Vec<Month>>,
    methods: Vec<Methods>,
    notes: &'a [Note],
}

impl Said {
    fn without_value(reason: NoValue) -> Said {
        let note = Note::no_value(reason);
        Said::new(BTreeMap::new(), &Figures::default(), &[note])
    }

    /// Of the answer to `question`, whose figures by `columns` are `figures`.
    fn of(question: &Question, figures: &Figures, columns: &[&Column]) -> Said {
        let states = question.states(&figures.without_figure());
        let notes = notes(question, &states, figures, columns);
        let bases = question.bases.iter().map(|basis| basis.name.as_str());
        let months = bases.map(|name| {
            let whole = figures.wholes.get(name);
            (
                name,
                whole.map_or_else(Vec::new, |whole| months_of(&whole.months)),
            )
        });
        Said::new(months.collect(), figures, &notes)
    }

    fn new(months: BTreeMap<&str, Vec<Month>>, figures: &Figures, notes: &[Note]) -> Said {
        let mut methods = methods(figures.wholes.values());
        for of_provider in &mut methods {
            of_provider.versions.retain(|version| !version.is_empty());
        }
        let facts = Facts {
            unit: "kgCO2e",
            months,
            methods,
            notes,
        };
        Said {
            warnings: notes::texts(notes),
            facts: serde_json::to_string(&facts).unwrap_or_default(),
        }
    }

    fn beside(self, series: Vec<pulsus_language::answer::Series>) -> Answer {
        Answer {
            series,
            facts: self.facts,
            warnings: self.warnings,
            infos: Vec::new(),
            cut: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use pulsus_promql::QueryPlan;
    use pulsus_promql::parser::Expr;
    use pulsus_promql::plan::{DEFAULT_LOOKBACK_MS, PlanParams};

    use super::render::CarbonTables;
    use super::testing::{BOTH_BASES, ms, part, source, whole};
    use super::*;

    fn planned(query: &str, step_ms: i64) -> (Expr, QueryPlan) {
        let expr = pulsus_promql::parse(query).expect("it parses");
        let params = PlanParams {
            start_ms: ms("2026-12-01"),
            end_ms: ms("2026-12-01"),
            step_ms,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let plan = pulsus_promql::plan(&expr, params).expect("it is planned");
        (expr, plan)
    }

    fn to_ask<'a>(
        (expr, plan): &'a (Expr, QueryPlan),
        parameters: &'a [(String, String)],
    ) -> form::Asked<'a> {
        form::Asked {
            expr,
            plan,
            parameters,
            tenant: "t1",
            now_ms: ms("2026-12-28"),
            most_series: None,
        }
    }

    /// The labels of an accepted question, or the refusal.
    fn asked(query: &str, step_ms: i64, parameters: &[&str]) -> String {
        let planned = planned(query, step_ms);
        let parameters = parameters.iter();
        let parameters: Vec<(String, String)> = parameters
            .map(|name| ((*name).to_owned(), "1".to_owned()))
            .collect();
        match read(&to_ask(&planned, &parameters)) {
            Ok(form) => {
                let labels = form.labels.into_iter().map(|label| label.name);
                labels.collect::<Vec<String>>().join(" ")
            }
            Err(refused) => {
                let code = refused.code;
                format!("{} {} {refused}", code.status(), code.error_type())
            }
        }
    }

    /// `limit` leaves series out, and nothing of what is said of them.
    #[test]
    fn the_first_series() {
        const NOVEMBER: u32 = 202_611;
        let planned = planned("sum(sum_over_time(carbonql:emissions[30d]))", 0);
        let asked = to_ask(&planned, &[]);
        let tables = CarbonTables {
            database: "d".to_owned(),
            cluster: None,
            rows: "carbon_rows".to_owned(),
            most_series: 10,
            are_missing: false,
        };
        let asking = Asking {
            tenant: "t1",
            tables: &tables,
        };
        let every_row = FigureRow {
            deliveries: 1,
            ..whole("", "0", &[])
        };
        let rows = vec![
            every_row,
            whole("location", "420", &[NOVEMBER]),
            whole("market", "147", &[NOVEMBER]),
            part(&[], "market", "147", &[NOVEMBER]),
            part(&[], "location", "420", &[NOVEMBER]),
        ];
        for (limit, expected, is_cut) in [
            (None, &["420", "147"][..], false),
            (Some(2), &["420", "147"], false),
            (Some(1), &["420"], true),
        ] {
            let form = read(&asked).expect("a question");
            let question = Asked::new(&asked, &form, Filters::default(), asking);
            let delivered = source("gcp", BOTH_BASES, 21).with("G", &[NOVEMBER], BOTH_BASES);
            let compiled = question.expect("a month counts").compiled(&[delivered]);
            let answer = compiled
                .expect("the manifest is read")
                .answer(Some(rows.clone()), limit);
            let answer = answer.expect("whole figures");
            let shown = answer.series.iter();
            let shown: Vec<&str> = shown.map(|series| &series.points[0].1[..]).collect();
            assert_eq!((&shown[..], answer.cut), (expected, is_cut), "{limit:?}");
            let months = r#""months":{"location":["2026-11"],"market":["2026-11"]}"#;
            assert!(answer.facts.contains(months), "{}", answer.facts);
        }
    }

    /// T1.
    #[test]
    fn what_is_refused() {
        const SUMMED: &str = "sum_over_time(carbonql:emissions[30d])";
        let bad = |text: &str| format!("400 bad_data {text}");
        let apart = |text: &str| format!("422 execution UNIT_MISMATCH: {text}");
        let later = |what: &str| {
            bad(&format!(
                "FUNCTION_NOT_AVAILABLE: {what} on this server yet"
            ))
        };
        let form = |step: &str| {
            let text = "; it answers sum_over_time of a carbon name, and one sum, sum by or sum \
                        without of it";
            later(&format!("{step} is not available for carbon names")) + text
        };
        let moved = |by: &str| {
            later(&format!("{by} is not available for carbonql:emissions"))
                + "; the time range picks the months"
        };
        let of_filter = |label: &str| {
            bad(&format!(
                "INVALID_CONTEXT: the time range picks the months; {label} cannot stand in a \
                 filter"
            ))
        };
        let unknown = bad(
            "UNKNOWN_CARBON_NAME: carbonql:emision is not a carbon name; this server has \
             carbonql:emissions",
        );
        let without_range = bad("INVALID_CONTEXT: carbonql:emissions is read over a range: \
             sum_over_time(carbonql:emissions[$__range])");
        let pod = bad(
            "UNKNOWN_DIMENSION: pod is not a label of a carbon name; these are: provider, \
             billing_account, usage_month, basis, kind, months",
        );
        let coverage = later("carbonql:coverage is not available");
        let region = later("region is not available for carbon names");
        let mut cases: Vec<(String, String)> = [
            (
                "SUMMED",
                "provider billing_account basis kind months".to_owned(),
            ),
            ("sum(SUMMED)", "basis kind months".to_owned()),
            (
                "sum by (basis, kind, months) (SUMMED)",
                "basis kind months".to_owned(),
            ),
            (
                "sum by (usage_month, provider) (SUMMED)",
                "provider usage_month basis kind months".to_owned(),
            ),
            (
                "sum without (provider) (SUMMED)",
                "billing_account basis kind months".to_owned(),
            ),
            ("sum_over_time(carbonql:emision[30d])", unknown.clone()),
            ("carbonql:emissions", without_range.clone()),
            (
                "max_over_time(carbonql:emissions[7d:1d])",
                without_range.clone(),
            ),
            (
                "sum_over_time(carbonql:emissions[30d] offset 1d)",
                moved("offset"),
            ),
            ("sum_over_time(carbonql:emissions[30d] @ 5)", moved("@")),
            ("rate(carbonql:emissions[30d])", form("rate")),
            ("SUMMED * 2", form("*")),
            ("sum(sum(SUMMED))", form("a second sum")),
            ("up + SUMMED", form("+")),
            (
                "sum without (basis) (SUMMED)",
                apart("sum without (basis) would add figures on different bases"),
            ),
            (
                "sum without (kind) (SUMMED)",
                apart("sum without (kind) would add figures of different kinds"),
            ),
            (
                "sum without (months) (SUMMED)",
                apart("sum without (months) would add figures of different kinds"),
            ),
            // Which refusal comes first.
            ("carbonql:coverage + carbonql:emision", unknown.clone()),
            ("carbonql:emissions + carbonql:coverage", coverage),
            (
                "carbonql:emissions + rate(carbonql:emissions[30d] offset 1d)",
                without_range,
            ),
            ("rate(carbonql:emissions[30d] offset 1d)", moved("offset")),
            ("rate(carbonql:emissions{pod=\"a\"}[30d])", form("rate")),
            (
                "sum_over_time(carbonql:emissions{pod=\"a\", region=\"a\"}[30d])",
                pod.clone(),
            ),
            (
                "sum_over_time(carbonql:emissions{region=\"a\", pod=\"a\"}[30d])",
                region.clone(),
            ),
            (
                "sum by (pod) (sum_over_time(carbonql:emissions{usage_month=\"a\"}[30d]))",
                of_filter("usage_month"),
            ),
            ("sum by (pod, region) (SUMMED)", pod.clone()),
            ("sum without (region, basis) (SUMMED)", region),
        ]
        .map(|(query, text)| (query.replace("SUMMED", SUMMED), text))
        .into();
        for name in [
            "restatement",
            "coverage",
            "method_info",
            "spend",
            "list_spend",
            "consumed_quantity",
        ] {
            let text = later(&format!("carbonql:{name} is not available"));
            cases.push((format!("sum_over_time(carbonql:{name}[30d])"), text));
        }
        for label in ["usage_month", "months"] {
            let query = format!("sum_over_time(carbonql:emissions{{{label}=\"a\"}}[30d])");
            cases.push((query, of_filter(label)));
        }
        for label in [
            "cloud_service",
            "region",
            "sub_account",
            "scope",
            "team",
            "pod",
        ] {
            let text = match label {
                "pod" => pod.clone(),
                label => later(&format!("{label} is not available for carbon names")),
            };
            for query in [
                format!("sum_over_time(carbonql:emissions{{{label}=\"a\"}}[30d])"),
                format!("sum by ({label}) ({SUMMED})"),
                format!("sum without ({label}) ({SUMMED})"),
            ] {
                cases.push((query, text.clone()));
            }
        }
        for (query, text) in &cases {
            assert_eq!(&asked(query, 0, &[]), text, "{query}");
        }

        let charted = later("carbonql:emissions is not available over time")
            + "; ask for it with an instant query";
        assert_eq!(asked(SUMMED, 60_000, &[]), charted);
        assert_eq!(
            asked("rate(carbonql:emissions[30d] offset 1d)", 60_000, &[]),
            charted
        );
        let parameter = bad("INVALID_CONTEXT: carbon_x is not a parameter of this server");
        for query in [SUMMED, "sum_over_time(carbonql:emision[30d])"] {
            assert_eq!(asked(query, 0, &["carbon_x"]), parameter);
        }
    }
}
