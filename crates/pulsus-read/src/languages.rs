//! The languages that are asked through PromQL. Every query is planned by
//! PromQL's planner; one whose finished plan reads a name of a language here
//! is answered by that language's `answer`. A dashboard's pickers show its
//! names, labels and values beside those of the metrics.

use futures::future::BoxFuture;
use pulsus_carbonql::query::figures;
use pulsus_carbonql::query::render::CarbonTables;
use pulsus_costql::query::{Asking, BillTables};
use pulsus_language::answer::Answer;
use pulsus_language::error::LanguageError;
use pulsus_language::form::Asked;
use pulsus_language::lists::{ListRead, Picked};
use pulsus_model::{MatchOp, Namespace};
use pulsus_promql::QueryPlan;

use crate::logql::error::ReadError;
use crate::metrics::MetricMeta;
pub use crate::metrics::language::Reading;
use crate::metrics::language::{accepts, answer_carbon, answer_cost};
use crate::metrics::matcher::DiscoveryFilter;

mod tenants;

pub use tenants::{TENANTS_REFRESH, Tenants, WithSource, read_tenants, spawn_tenants_loop};

/// Answers a question, or says why it is refused.
pub type AnswerIt =
    for<'a> fn(&'a Reading<'a>, &'a Asked<'a>) -> BoxFuture<'a, Result<Answer, ReadError>>;

/// A language that is asked through PromQL: the one place its parameters and
/// its response member are told.
pub struct Language {
    /// Whose names it answers.
    pub namespace: Namespace,
    /// How its request parameters begin.
    pub parameters: &'static str,
    /// Its member of the response.
    pub member: &'static str,
    pub answer: AnswerIt,
    pub pickers: Pickers,
}

/// What a language gives a dashboard's pickers.
pub struct Pickers {
    /// The table with a row for each tenant that can ask.
    pub sources: &'static str,
    /// The names that can be asked now, sorted, each with its description.
    pub names: fn() -> Vec<(&'static str, String)>,
    /// Whether a name has a label that can stand in a filter.
    pub has: fn(name: &str, label: &str) -> bool,
    /// The read for one name's list, or why it is refused; `None` if it gives
    /// nothing.
    pub list: fn(&Picked<'_>, &str, &LanguageTables) -> Result<Option<ListRead>, LanguageError>,
    /// What an error of ClickHouse means to it, by its code.
    pub refusal: fn(&LanguageTables, i32) -> Option<LanguageError>,
}

static COST: Language = Language {
    namespace: Namespace::Cost,
    parameters: "cost_",
    member: "cost",
    answer: |reading, asked| Box::pin(answer_cost(reading, asked)),
    pickers: Pickers {
        sources: "cost_sources",
        names: pulsus_costql::query::registry::described,
        has: |name, label| pulsus_costql::query::registry::COST.has(name, label),
        list: |picked, tenant, tables| {
            let asking = Asking {
                tenant,
                tables: tables.bills()?,
                asked_at: 0,
            };
            pulsus_costql::query::lists::list(picked, &asking)
        },
        refusal: |tables, code| tables.cost.as_ref()?.refusal(code),
    },
};

static CARBON: Language = Language {
    namespace: Namespace::Carbon,
    parameters: "carbon_",
    member: "carbon",
    answer: |reading, asked| Box::pin(answer_carbon(reading, asked)),
    // No list has its names yet.
    pickers: Pickers {
        sources: "carbon_sources",
        names: Vec::new,
        has: |_, _| false,
        list: |_, _, _| Ok(None),
        refusal: |_, code| figures::refusal(code),
    },
};

/// The language of a beginning of names.
pub fn language(namespace: Namespace) -> &'static Language {
    match namespace {
        Namespace::Carbon => &CARBON,
        Namespace::Cost => &COST,
    }
}

fn all() -> impl Iterator<Item = &'static Language> {
    Namespace::ALL.iter().copied().map(language)
}

/// Where each language's tables are; `None` answers that there are none.
#[derive(Debug, Clone, Default)]
pub struct LanguageTables {
    pub cost: Option<BillTables>,
    pub carbon: Option<CarbonTables>,
}

impl LanguageTables {
    pub(crate) fn bills(&self) -> Result<&BillTables, LanguageError> {
        self.cost
            .as_ref()
            .ok_or_else(pulsus_costql::errors::not_built)
    }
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
        self.namespace == other.namespace
    }
}

impl std::fmt::Debug for Language {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Language").field(&self.namespace).finish()
    }
}

/// The language of a name that begins with a prefix.
pub fn of_name(name: &str) -> Option<&'static Language> {
    Namespace::of_name(name).map(language)
}

/// The language of a plan: of the first selector whose `metric_name` has one.
/// `None` for every other query.
pub fn of(plan: &QueryPlan) -> Option<&'static Language> {
    plan.selectors
        .iter()
        .find_map(|selector| of_name(selector.metric_name.as_deref()?))
}

/// The parameters sent to a language: the request's pairs, then the comment
/// lines `# <name>=<value>` of each of its `texts`, before the text's first
/// line that is neither empty nor a comment; as far as the name begins with a
/// `parameters`.
pub fn parameters(pairs: &[(String, String)], texts: &[&str]) -> Vec<(String, String)> {
    let of_a_language = |name: &str| all().any(|language| name.starts_with(language.parameters));
    let of_lines = texts.iter().flat_map(|text| {
        let before = text.lines().map(str::trim).map_while(|line| match line {
            "" => Some(line),
            _ => line.strip_prefix('#'),
        });
        before
            .filter_map(|comment| comment.split_once('='))
            .map(|(name, value)| (name.trim(), value.trim()))
    });
    pairs
        .iter()
        .map(|(name, value)| (&name[..], &value[..]))
        .chain(of_lines)
        .filter(|(name, _)| of_a_language(name))
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

/// The names of `languages` in the list of names that `filters` ask for: those
/// that they accept and that have all of their labels, sorted. No filter asks
/// for all.
pub fn listed(
    filters: &[DiscoveryFilter],
    languages: &[&'static Language],
) -> Result<Vec<&'static str>, ReadError> {
    let mut listed = Vec::new();
    for language in languages {
        let has = language.pickers.has;
        for (name, _) in (language.pickers.names)() {
            let mut is_listed = filters.is_empty();
            for filter in filters {
                let mut labels = filter.matchers.iter().map(|matcher| &matcher.key);
                is_listed |= accepts(filter, name)? && labels.all(|label| has(name, label));
            }
            if is_listed {
                listed.push(name);
            }
        }
    }
    listed.sort_unstable();
    Ok(listed)
}

/// A name of a language that a filter of a request means.
pub type Meant<'a> = (&'static Language, &'static str, &'a DiscoveryFilter);

/// The names of `languages` whose labels and values `filters` ask for. A
/// pattern means one only if it has the beginning of such names in its text,
/// so that a list of every metric's labels reads no bill.
pub fn picked<'a>(
    filters: &'a [DiscoveryFilter],
    languages: &[&'static Language],
) -> Result<Vec<Meant<'a>>, ReadError> {
    let mut picked = Vec::new();
    for filter in filters {
        for language in languages {
            let prefix = language.namespace.prefix();
            let mut names = filter.name_matchers.iter();
            let in_text = names.any(|name| name.op == MatchOp::Re && name.value.contains(prefix));
            if filter.metric_name.is_none() && !in_text {
                continue;
            }
            for (name, _) in (language.pickers.names)() {
                if accepts(filter, name)? {
                    picked.push((*language, name, filter));
                }
            }
        }
    }
    Ok(picked)
}

/// The descriptions of the metrics and of the names of `languages`, by name;
/// of `only` that name, and of no more than `limit` names.
pub fn with_described(
    of_metrics: Vec<MetricMeta>,
    languages: &[&'static Language],
    only: Option<&str>,
    limit: Option<usize>,
) -> Vec<MetricMeta> {
    let names = languages
        .iter()
        .flat_map(|language| (language.pickers.names)());
    let names = names.filter(|(name, _)| only.is_none_or(|only| only == *name));
    let mut described = of_metrics;
    described.extend(names.map(|(name, help)| MetricMeta {
        name: name.to_owned(),
        metric_type: "unknown".to_owned(),
        help,
        unit: String::new(),
    }));
    described.sort_by(|one, other| one.name.cmp(&other.name));
    let mut by_name = described.chunk_by(|one, other| one.name == other.name);
    let within = by_name.by_ref().take(limit.unwrap_or(usize::MAX));
    let count = within.map(<[MetricMeta]>::len).sum();
    described.truncate(count);
    described
}

/// A picker's list, and whether it was cut: the entries of all reads of bills
/// together, no more than `cap` of them, then with those of the metrics, no
/// more than `limit`; each once, in their order. Entries of the metrics that
/// come in their order, as they mostly do, are only looked through.
pub fn returned<Entry: Ord>(
    of_bills: Vec<Vec<Entry>>,
    alone: Option<Entry>,
    of_metrics: Vec<Entry>,
    cap: usize,
    limit: Option<usize>,
) -> (Vec<Entry>, bool) {
    let in_order = |mut entries: Vec<Entry>, most: usize| {
        // A stable sort takes one pass over what is in order.
        entries.sort();
        entries.dedup();
        let is_cut = entries.len() > most;
        entries.truncate(most);
        (entries, is_cut)
    };
    let mut of_bills: Vec<Entry> = of_bills.into_iter().flatten().collect();
    if of_bills.iter().all(|entry| Some(entry) == alone.as_ref()) {
        of_bills.clear();
    }
    let (of_bills, is_cut) = in_order(of_bills, cap);
    let mut entries = of_metrics;
    entries.extend(of_bills);
    let (entries, is_cut_again) = in_order(entries, limit.unwrap_or(usize::MAX));
    (entries, is_cut || is_cut_again)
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
            of(&plan).map(|language| language.namespace.prefix())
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
            &["# cost_x=1\n\n# a note\n#cost_y = 2\nup\n# cost_w=4"],
        );
        assert_eq!(
            sent,
            [
                pair("cost_z", "3"),
                pair("cost_x", "1"),
                pair("cost_y", "2")
            ]
        );
        assert_eq!(parameters(&[pair("query", "up")], &["up # cost_x=1"]), []);
        let of_two = parameters(&[], &["up", "# cost_x=1\nup"]);
        assert_eq!(of_two, [pair("cost_x", "1")]);

        // Each language is told its own.
        let sent = parameters(&[pair("cost_x", "1"), pair("carbon_x", "2")], &["up"]);
        let own: Vec<Vec<(String, String)>> = all().map(|language| language.own(&sent)).collect();
        assert_eq!(own, [[pair("carbon_x", "2")], [pair("cost_x", "1")]]);
    }

    /// As a handler makes it of a `match[]`.
    fn filter_of(selector: &str) -> DiscoveryFilter {
        let expr = pulsus_promql::parse(selector).expect("it parses");
        let (metric_name, name_matchers, matchers) =
            pulsus_promql::series_selector(&expr).expect("it is a selector");
        DiscoveryFilter {
            metric_name,
            name_matchers,
            matchers,
        }
    }

    /// T1 of query plan 5.
    #[test]
    fn which_names_a_match_means() {
        const ALL_FIVE: &[&str] = &[
            "costql:billed",
            "costql:contracted",
            "costql:effective",
            "costql:invoice",
            "costql:list",
        ];
        const EFFECTIVE: &[&str] = &["costql:effective"];
        const NONE: &[&str] = &[];
        let asking: Vec<_> = all().collect();
        let names = |filters: &[DiscoveryFilter], languages: &[&'static Language]| {
            let listed = listed(filters, languages).expect("the patterns are valid");
            let picked = picked(filters, languages).expect("the patterns are valid");
            let picked: Vec<_> = picked.into_iter().map(|(_, name, _)| name).collect();
            (listed, picked)
        };
        assert_eq!(names(&[], &asking), (ALL_FIVE.to_vec(), Vec::new()));
        assert_eq!(names(&[], &[]), (Vec::new(), Vec::new()));
        for (selector, listed, picked) in [
            (r#"{__name__=~".*cost.*.*"}"#, ALL_FIVE, NONE),
            (r#"{__name__=~"(?i).*cost.*"}"#, ALL_FIVE, NONE),
            (r#"{__name__=~".*cost.*"}"#, ALL_FIVE, NONE),
            (r#"{__name__=~".*cost.*",provider="AWS"}"#, ALL_FIVE, NONE),
            (r#"{__name__="costql:effective"}"#, EFFECTIVE, EFFECTIVE),
            (
                r#"{provider="AWS",__name__="costql:effective"}"#,
                EFFECTIVE,
                EFFECTIVE,
            ),
            (
                r#"{__name__="costql:effective",region=~".*eu.*"}"#,
                EFFECTIVE,
                EFFECTIVE,
            ),
            (
                r#"{__name__=~"costql:effective|up",provider="AWS"}"#,
                EFFECTIVE,
                EFFECTIVE,
            ),
            (
                r#"{__name__=~".*costql:effective.*"}"#,
                EFFECTIVE,
                EFFECTIVE,
            ),
            ("costql:effective", EFFECTIVE, EFFECTIVE),
            (
                r#"{__name__="costql:effective","tag:team"!=""}"#,
                EFFECTIVE,
                EFFECTIVE,
            ),
            (r#"{__name__=~"costql:.*"}"#, ALL_FIVE, ALL_FIVE),
            (
                r#"{__name__=~"costql:.*",__name__!="costql:list"}"#,
                &ALL_FIVE[..4],
                &ALL_FIVE[..4],
            ),
            (r#"{__name__=~".+"}"#, ALL_FIVE, NONE),
            (r#"{__name__!=""}"#, ALL_FIVE, NONE),
            (r#"{__name__!~"costql:.*",up="1"}"#, NONE, NONE),
            (r#"{provider="AWS"}"#, ALL_FIVE, NONE),
            (r#"{job="api"}"#, ALL_FIVE, NONE),
            (r#"{Job="api"}"#, NONE, NONE),
            (
                r#"{__name__="costql:effective",job="api"}"#,
                EFFECTIVE,
                EFFECTIVE,
            ),
            (
                r#"{__name__="costql:effective",Job="api"}"#,
                NONE,
                EFFECTIVE,
            ),
            (
                r#"{__name__="costql:effective",billing_month="2026-11"}"#,
                NONE,
                EFFECTIVE,
            ),
            ("costql:invoice_list", NONE, NONE),
            ("costql:efective", NONE, NONE),
            ("up", NONE, NONE),
        ] {
            let filters = [filter_of(selector)];
            let expected = (listed.to_vec(), picked.to_vec());
            assert_eq!(names(&filters, &asking), expected, "{selector}");
            assert_eq!(names(&filters, &[]), (vec![], vec![]), "{selector}");
        }
        let two = [filter_of("up"), filter_of("costql:list")];
        let list = vec!["costql:list"];
        assert_eq!(names(&two, &asking), (list.clone(), list));
    }

    /// T3 of query plan 5.
    #[test]
    fn the_list_that_is_returned() {
        let texts = |texts: &[&str]| -> Vec<String> {
            texts.iter().map(|text| (*text).to_owned()).collect()
        };
        for (of_bills, of_metrics, cap, limit, expected, is_cut) in [
            (
                &[&["a", "b"][..], &["c", "d"]][..],
                &[][..],
                2,
                None,
                &["a", "b"][..],
                true,
            ),
            (
                &[&["a", "b"], &["a", "b"]],
                &[],
                2,
                None,
                &["a", "b"],
                false,
            ),
            (&[&["a", "b"]], &[], 2, None, &["a", "b"], false),
            (&[&["a", "b"]], &["aa", "b"], 2, Some(2), &["a", "aa"], true),
            (
                &[&["a", "b"]],
                &["aa", "b"],
                2,
                None,
                &["a", "aa", "b"],
                false,
            ),
            (&[], &["b", "a"], 2, None, &["a", "b"], false),
        ] {
            let of_bills = of_bills.iter().map(|read| texts(read)).collect();
            let found = returned(of_bills, None, texts(of_metrics), cap, limit);
            assert_eq!(found, (texts(expected), is_cut));
        }
        // What stands for the lack of a value is none by itself.
        for (of_bills, of_metrics, cap, expected, is_cut) in [
            (
                &[&["(untagged)"][..], &["data"]][..],
                &[][..],
                10,
                &["(untagged)", "data"][..],
                false,
            ),
            (
                &[&["data"], &["(untagged)"]],
                &[],
                10,
                &["(untagged)", "data"],
                false,
            ),
            (&[&["(untagged)"], &["(untagged)"]], &[], 10, &[], false),
            (&[&["(untagged)"], &[]], &["web"], 10, &["web"], false),
            (&[&["(untagged)", "data"]], &[], 1, &["(untagged)"], true),
        ] {
            let of_bills = of_bills.iter().map(|read| texts(read)).collect();
            let alone = Some("(untagged)".to_owned());
            let found = returned(of_bills, alone, texts(of_metrics), cap, None);
            assert_eq!(found, (texts(expected), is_cut));
        }
        let of_a_tag = vec![texts(&["(untagged)"])];
        let found = returned(of_a_tag, None, Vec::new(), 10, None);
        assert_eq!(found, (texts(&["(untagged)"]), false));
        let series = |account: &str, provider: &str| {
            [("billing_account", account), ("provider", provider)]
                .map(|(label, value)| (label.to_owned(), value.to_owned()))
                .to_vec()
        };
        let reads = vec![vec![series("Z", "A")], vec![series("A", "Z")]];
        let found = returned(reads, None, Vec::new(), 10, Some(1));
        assert_eq!(found, (vec![series("A", "Z")], true));
    }

    /// T5 of query plan 5.
    #[test]
    fn each_namespace_has_its_language() {
        for namespace in Namespace::ALL {
            let name = format!("{}x", namespace.prefix());
            let found = of_name(&name).expect("it has a language");
            assert_eq!(found.namespace, *namespace);
            for (name, _) in (found.pickers.names)() {
                assert_eq!(Namespace::of_name(name), Some(*namespace), "{name}");
            }
        }
    }
}
