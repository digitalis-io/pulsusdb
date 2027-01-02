//! What a cost name asked through PromQL answers: one statement over the
//! published lines, and exact money from its rows.
//!
//! | module | its one decision |
//! |---|---|
//! | [`registry`] | what a cost name and a label is |
//! | [`question`] | which plan asks what, and what is refused |
//! | [`grid`] | the windows and the times of a request |
//! | [`render`] | the statement's text and its parameters |
//! | [`money`] | how money is rounded and printed |

pub mod grid;
pub mod money;
pub mod question;
pub mod registry;
pub mod render;
#[cfg(test)]
pub(crate) mod testing;

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_delivery::errors::UNKNOWN_TABLE;
use pulsus_delivery::kind::DataKind;
use pulsus_promql::QueryPlan;
use pulsus_promql::parser::Expr;
use question::Question;
use render::Statement;

use crate::errors::CostError;
use crate::kind::CostQl;

/// ClickHouse's error of `max_rows_to_read`.
const TOO_MANY_ROWS: i32 = 158;

/// ClickHouse's errors when a server of a shard lags, cannot be reached, or
/// goes away during the read.
const NOT_READABLE: [i32; 12] = [
    32,  // ATTEMPT_TO_READ_AFTER_EOF
    95,  // CANNOT_READ_FROM_SOCKET
    96,  // CANNOT_WRITE_TO_SOCKET
    198, // DNS_ERROR
    209, // SOCKET_TIMEOUT
    210, // NETWORK_ERROR
    265, // NO_AVAILABLE_REPLICA
    279, // ALL_CONNECTION_TRIES_FAILED
    297, // SHARD_HAS_NO_CONNECTIONS
    369, // ALL_REPLICAS_ARE_STALE
    519, // NO_REMOTE_SHARD_AVAILABLE
    904, // TOO_MANY_UNAVAILABLE_SHARDS
];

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
}

/// A query that is accepted: its statement, and what becomes of the rows.
#[derive(Debug)]
pub struct Compiled {
    question: Question,
    statement: Statement,
    most_series: u64,
    most_rows_read: u64,
    /// The rows taken, each series' points by the number of their window.
    taken: Vec<TakenSeries>,
}

#[derive(Debug)]
struct TakenSeries {
    labels: Vec<String>,
    points: Vec<(u64, i128)>,
}

/// A series of an answer: its labels by name, and its points, each a time in
/// Unix milliseconds and an amount as it is printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Series {
    pub labels: Vec<(String, String)>,
    pub points: Vec<(i64, String)>,
}

/// What a query is answered.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub series: Vec<Series>,
    /// What the language's member of the response holds.
    pub facts: serde_json::Value,
    /// What the response says beside the series.
    pub infos: Vec<&'static str>,
}

/// The plan of a query with a cost name, and the parameters of its request
/// that are CostQL's, as one statement.
pub fn compile(
    expr: &Expr,
    plan: &QueryPlan,
    parameters: &[(String, String)],
    asking: &Asking<'_>,
) -> Result<Compiled, CostError> {
    let question = Question::new(expr, plan, parameters)?;
    let statement = render::statement(&question, asking);
    Ok(Compiled {
        question,
        statement,
        most_series: asking.tables.most_series,
        most_rows_read: asking.tables.most_rows_read,
        taken: Vec::new(),
    })
}

impl Compiled {
    pub fn sql(&self) -> &str {
        &self.statement.sql
    }

    pub fn parameters(&self) -> &[(String, String)] {
        &self.statement.parameters
    }

    /// Takes a row of the statement: a series' labels, and its points as the
    /// numbers of their windows and their amounts. Says how many points of
    /// the answer it makes.
    pub fn take(
        &mut self,
        labels: Vec<String>,
        points: Vec<(u64, String)>,
    ) -> Result<u64, CostError> {
        if self.taken.len() as u64 >= self.most_series {
            return Err(CostError::TooManySeries(self.most_series));
        }
        let points = points
            .into_iter()
            .map(|(number, amount)| Some((number, money::units(&amount)?)))
            .collect::<Option<Vec<_>>>()
            .ok_or(CostError::Overflow)?;
        let shown = self.question.grid.stamps.of_each_window();
        let count = (points.len() as u64).saturating_mul(shown);
        self.taken.push(TakenSeries { labels, points });
        Ok(count)
    }

    pub fn answer(self) -> Answer {
        let question = &self.question;
        Answer {
            series: self
                .taken
                .into_iter()
                .map(|taken| series(question, taken))
                .collect(),
            facts: serde_json::json!({"attribution": "charge_start"}),
            infos: vec![
                "published bills only: a day a provider has not reported yet is missing here, \
                 not zero",
            ],
        }
    }

    /// What an error of ClickHouse means for this query; `None` for one that
    /// every query is answered alike.
    pub fn refusal(&self, code: i32) -> Option<CostError> {
        match code {
            UNKNOWN_TABLE => Some(CostError::NotBuilt),
            TOO_MANY_ROWS => Some(CostError::TooManyRows(self.most_rows_read)),
            _ if NOT_READABLE.contains(&code) => Some(CostError::NotReadable),
            _ => None,
        }
    }
}

/// A series as it is answered: an empty label is no label.
fn series(question: &Question, mut taken: TakenSeries) -> Series {
    let of_lines = || question.labels.iter().zip(&taken.labels);
    let currency = of_lines()
        .find(|(label, _)| label.is_currency())
        .map_or("", |(_, value)| value);
    taken.points.sort_unstable_by_key(|(number, _)| *number);
    let stamps = &question.grid.stamps;
    let points = taken
        .points
        .iter()
        .flat_map(|(number, units)| {
            let amount = money::print(*units, currency);
            let times = stamps.of_window(*number);
            times.map(move |time| (time, amount.clone()))
        })
        .collect();
    let fixed = registry::LABELS
        .iter()
        .filter_map(|label| Some((label, label.fixed(question.amount)?)));
    Series {
        labels: of_lines()
            .map(|(label, value)| (*label, value.as_str()))
            .chain(fixed)
            .filter(|(_, value)| !value.is_empty())
            .map(|(label, value)| (label.name.to_owned(), value.to_owned()))
            .collect(),
        points,
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{DAY, DECEMBER, Times, asking, planned, single};
    use super::*;

    fn compiled(query: &str, times: Times, most_series: u64) -> Compiled {
        let (expr, plan) = planned(query, times);
        let tables = BillTables {
            most_series,
            ..single()
        };
        compile(&expr, &plan, &[], &asking(&tables)).expect("it is accepted")
    }

    fn take(
        compiled: &mut Compiled,
        labels: &[&str],
        points: &[(u64, &str)],
    ) -> Result<u64, String> {
        let labels = labels.iter().map(|value| (*value).to_owned()).collect();
        let points = points
            .iter()
            .map(|(number, amount)| (*number, (*amount).to_owned()))
            .collect();
        compiled
            .take(labels, points)
            .map_err(|refused| refused.text())
    }

    fn series(labels: &[(&str, &str)], points: &[(i64, &str)]) -> Series {
        let fixed = [
            ("cost_basis", "effective"),
            ("cost_origin", "provider"),
            ("cost_kind", "money"),
        ];
        let labels = labels.iter().chain(&fixed);
        Series {
            labels: labels
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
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
        let answer = two.answer();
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
            serde_json::json!({"attribution": "charge_start"})
        );
        assert_eq!(
            answer.infos,
            [
                "published bills only: a day a provider has not reported yet is missing here, not \
                 zero"
            ]
        );

        // One window for every time of a chart.
        let fixed =
            "sum by (provider) (sum_over_time(costql:effective[30d] @ 1796083200))".to_owned();
        let three_points = Times::chart(DECEMBER, DECEMBER + 2 * DAY, DAY);
        let mut same = compiled(&fixed, three_points, 2);
        assert_eq!(take(&mut same, &GBP, &[(0, "330.012")]), Ok(3));
        let points = [0, 1, 2].map(|day| (DECEMBER + day * DAY, "330.01"));
        assert_eq!(same.answer().series, [series(&of_gbp, &points)]);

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
        let compiled = compiled(BY_PROVIDER, Times::instant(DECEMBER), 2);
        let text = |code| compiled.refusal(code).map(|refused| refused.text());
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
}
