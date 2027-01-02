//! The languages that are asked through PromQL. Every query is planned by
//! PromQL's planner; one whose finished plan reads a name of a language here
//! is answered by that language's `answer`.

use futures::future::BoxFuture;
use pulsus_carbonql::query::render::CarbonTables;
use pulsus_costql::query::BillTables;
use pulsus_language::answer::Answer;
use pulsus_language::form::Asked;
use pulsus_promql::QueryPlan;

use crate::logql::error::ReadError;
pub use crate::metrics::language::Reading;
use crate::metrics::language::{answer_carbon, answer_cost};

/// Answers a question, or says why it is refused.
pub type AnswerIt =
    for<'a> fn(&'a Reading<'a>, &'a Asked<'a>) -> BoxFuture<'a, Result<Answer, ReadError>>;

/// A language that is asked through PromQL: the one place its names, its
/// parameters and its response member are told.
pub struct Language {
    /// How its metric names begin.
    pub prefix: &'static str,
    /// How its request parameters begin.
    pub parameters: &'static str,
    /// Its member of the response.
    pub member: &'static str,
    pub answer: AnswerIt,
}

pub static LANGUAGES: &[Language] = &[
    Language {
        prefix: pulsus_costql::query::registry::COST.prefix,
        parameters: "cost_",
        member: "cost",
        answer: |reading, asked| Box::pin(answer_cost(reading, asked)),
    },
    Language {
        prefix: pulsus_carbonql::query::registry::CARBON.prefix,
        parameters: "carbon_",
        member: "carbon",
        answer: |reading, asked| Box::pin(answer_carbon(reading, asked)),
    },
];

/// Where each language's tables are; `None` answers that there are none.
#[derive(Debug, Clone, Default)]
pub struct LanguageTables {
    pub cost: Option<BillTables>,
    pub carbon: Option<CarbonTables>,
}

/// What a request has for a language, beside its query and its times.
#[derive(Debug, Clone, Default)]
pub struct LanguageRequest {
    /// Those that [`parameters`] finds.
    pub parameters: Vec<(String, String)>,
    /// `limit`: how many series the answer may have.
    pub most_series: Option<usize>,
    /// When the request came, in Unix milliseconds.
    pub now_ms: i64,
}

impl Language {
    /// Those of `parameters` that are this language's.
    pub fn own(&self, parameters: &[(String, String)]) -> Vec<(String, String)> {
        let is_own = |(name, _): &&(String, String)| name.starts_with(self.parameters);
        parameters.iter().filter(is_own).cloned().collect()
    }
}

impl PartialEq for Language {
    fn eq(&self, other: &Language) -> bool {
        self.prefix == other.prefix
    }
}

impl std::fmt::Debug for Language {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Language").field(&self.prefix).finish()
    }
}

/// The language of a name that begins with a prefix.
pub fn of_name(name: &str) -> Option<&'static Language> {
    LANGUAGES
        .iter()
        .find(|language| name.starts_with(language.prefix))
}

/// The language of a plan: of the first selector whose `metric_name` has one.
/// `None` for every other query.
pub fn of(plan: &QueryPlan) -> Option<&'static Language> {
    plan.selectors
        .iter()
        .find_map(|selector| of_name(selector.metric_name.as_deref()?))
}

/// The parameters sent to a language: the request's pairs, then the comment
/// lines `# <name>=<value>` before the first line of the query that is
/// neither empty nor a comment, as far as the name begins with a
/// `parameters`.
pub fn parameters(pairs: &[(String, String)], query: &str) -> Vec<(String, String)> {
    let of_a_language = |name: &str| {
        let mut languages = LANGUAGES.iter();
        languages.any(|language| name.starts_with(language.parameters))
    };
    let before = query.lines().map(str::trim).map_while(|line| match line {
        "" => Some(line),
        _ => line.strip_prefix('#'),
    });
    let of_lines = before
        .filter_map(|comment| comment.split_once('='))
        .map(|(name, value)| (name.trim(), value.trim()));
    pairs
        .iter()
        .map(|(name, value)| (&name[..], &value[..]))
        .chain(of_lines)
        .filter(|(name, _)| of_a_language(name))
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

#[cfg(test)]
mod tests {
    use pulsus_promql::plan::{DEFAULT_LOOKBACK_MS, PlanParams};

    use super::*;

    /// T9.
    #[test]
    fn whose_query_it_is() {
        let prefix_of = |query: &str| {
            let expr = pulsus_promql::parse(query).expect("it parses");
            let params = PlanParams {
                start_ms: 0,
                end_ms: 0,
                step_ms: 0,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                experimental_functions: false,
            };
            let plan = pulsus_promql::plan(&expr, params).expect("it is planned");
            of(&plan).map(|language| language.prefix)
        };
        let cost = "sum_over_time(costql:effective[1d])";
        for query in [
            cost.to_owned(),
            format!("up + {cost}"),
            format!("{cost} + up"),
            "costql:efective".to_owned(),
        ] {
            assert_eq!(prefix_of(&query), Some("costql:"), "{query}");
        }
        let carbon = "sum_over_time(carbonql:emissions[1d])";
        for query in [carbon.to_owned(), format!("up + {carbon}")] {
            assert_eq!(prefix_of(&query), Some("carbonql:"), "{query}");
        }
        for query in [
            "emissions",
            "x_carbonql:emissions",
            "up",
            "{__name__=~\"costql:.*\"}",
            "1 + 1",
            "costqlx",
            "x_costql:y",
        ] {
            assert_eq!(prefix_of(query), None, "{query}");
        }

        let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
        let sent = parameters(
            &[pair("time", "1"), pair("cost_z", "3")],
            "# cost_x=1\n\n# a note\n#cost_y = 2\nup\n# cost_w=4",
        );
        assert_eq!(
            sent,
            [
                pair("cost_z", "3"),
                pair("cost_x", "1"),
                pair("cost_y", "2")
            ]
        );
        assert_eq!(parameters(&[pair("query", "up")], "up # cost_x=1"), []);

        // Each language is told its own.
        let sent = parameters(&[pair("cost_x", "1"), pair("carbon_x", "2")], "up");
        let own: Vec<Vec<(String, String)>> = LANGUAGES
            .iter()
            .map(|language| language.own(&sent))
            .collect();
        assert_eq!(own, [[pair("cost_x", "1")], [pair("carbon_x", "2")]]);
    }
}
