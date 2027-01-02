//! A cost name's question: what one statement answers.

use pulsus_language::error::LanguageError;
use pulsus_language::form::{self, Filter};

use super::grid::Grid;
use super::registry::{Amount, COST, NamedLabel, Value};

/// What one statement answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Question {
    pub amount: &'static Amount,
    /// The labels the statement groups by, in the registry's order, each
    /// once, the fixed texts left out.
    pub labels: Vec<NamedLabel>,
    pub filters: Vec<Filter<Value>>,
    pub grid: Grid,
}

impl Question {
    pub fn new(asked: &form::Asked<'_>) -> Result<Question, LanguageError> {
        let form = form::read(asked, &COST)?;
        let is_of_lines = |named: &NamedLabel| named.label.value.fixed(form.amount).is_none();
        Ok(Question {
            amount: form.amount,
            labels: form.labels.into_iter().filter(is_of_lines).collect(),
            filters: form.filters,
            grid: Grid::new(form.selector, &asked.plan.params),
        })
    }
}

#[cfg(test)]
mod tests {
    use pulsus_model::MatchOp;

    use super::*;
    use crate::query::testing::{DAY, DECEMBER, Times, planned, to_ask};

    fn asked(query: &str, parameters: &[&str]) -> Result<Question, LanguageError> {
        asked_at(Times::instant(DECEMBER), query, parameters)
    }

    fn asked_at(times: Times, query: &str, parameters: &[&str]) -> Result<Question, LanguageError> {
        let (expr, plan) = planned(query, times);
        let parameters: Vec<(String, String)> = parameters
            .iter()
            .map(|name| ((*name).to_owned(), "1".to_owned()))
            .collect();
        Question::new(&to_ask(&expr, &plan, &parameters))
    }

    const CURRENCIES: [&str; 2] = ["currency", "billing_currency"];
    const DEFAULTS: [&str; 8] = [
        "provider",
        "billing_account",
        "sub_account",
        "region",
        "service_category",
        "cloud_service",
        "charge_category",
        "resource_id",
    ];

    /// T2.
    #[test]
    fn what_a_plan_asks() {
        let effective = "costql:effective";
        let summed = "sum_over_time(costql:effective[1d])";
        let without_resource = &DEFAULTS[..7];
        let with_zone = [without_resource, &["zone"]].concat();
        let with_sku = [&DEFAULTS[..], &["sku_id"]].concat();
        const OF_TEAM: [&str; 3] = ["tag:team", "tag_type:team", "tag_state:team"];
        let with_team = [&DEFAULTS[..], &OF_TEAM].concat();
        let of_pay = "sum_over_time(costql:effective{\"tag:team\"=\"pay\"}[1d])";
        let with_plain = [&DEFAULTS[..], &["team"]].concat();
        let of_plain = "sum_over_time(costql:effective{team!=\"x\"}[1d])";
        let cases: Vec<(String, &str, &[&str], &[&str])> = vec![
            (summed.to_owned(), effective, &DEFAULTS, &[]),
            (
                format!("sum by (provider) ({summed})"),
                effective,
                &["provider"],
                &[],
            ),
            (
                format!("sum by (provider, currency) ({summed})"),
                effective,
                &["provider"],
                &[],
            ),
            (
                format!("sum by (cost_kind) ({summed})"),
                effective,
                &[],
                &[],
            ),
            (
                format!("sum by (zone, provider) ({summed})"),
                effective,
                &["provider", "zone"],
                &[],
            ),
            (
                format!("sum without (resource_id) ({summed})"),
                effective,
                without_resource,
                &[],
            ),
            (
                "sum without (resource_id) (sum_over_time(costql:effective{zone=\"a\"}[1d]))"
                    .to_owned(),
                effective,
                &with_zone,
                &["zone = a"],
            ),
            (
                "sum_over_time(costql:effective{sku_id!=\"a\", region=~\"eu.*\", \
                 cost_kind!~\"b\"}[1d])"
                    .to_owned(),
                effective,
                &with_sku,
                &["sku_id != a", "region =~ eu.*", "cost_kind !~ b"],
            ),
            (format!("sum({summed})"), effective, &[], &[]),
            (
                "(sum by (region) ((sum_over_time((costql:effective[1d])))))".to_owned(),
                effective,
                &["region"],
                &[],
            ),
            (
                "sum(sum_over_time({__name__=\"costql:billed\"}[1d]))".to_owned(),
                "costql:billed",
                &[],
                &[],
            ),
            (
                "sum(sum_over_time(costql:list[1d]))".to_owned(),
                "costql:list",
                &[],
                &[],
            ),
            (
                "sum(sum_over_time(costql:contracted[1d]))".to_owned(),
                "costql:contracted",
                &[],
                &[],
            ),
            (
                "sum by (billing_month) (sum_over_time(costql:invoice[1d] offset 0s))".to_owned(),
                "costql:invoice",
                &["billing_month"],
                &[],
            ),
            (
                "sum_over_time(costql:invoice[1d])".to_owned(),
                "costql:invoice",
                &DEFAULTS,
                &[],
            ),
            (
                format!("sum by (sub_account_name, sub_account) ({summed})"),
                effective,
                &["sub_account", "sub_account_name"],
                &[],
            ),
            (
                format!("sum by (\"tag:team\") ({summed})"),
                effective,
                &OF_TEAM,
                &[],
            ),
            (
                format!("sum by (\"tag:team\", \"tag_state:team\") ({summed})"),
                effective,
                &OF_TEAM,
                &[],
            ),
            (
                format!("sum by (\"tag_state:team\") ({summed})"),
                effective,
                &["tag_state:team"],
                &[],
            ),
            (
                of_pay.to_owned(),
                effective,
                &with_team,
                &["tag:team = pay"],
            ),
            (
                format!("sum without (\"tag:team\") ({of_pay})"),
                effective,
                &DEFAULTS,
                &["tag:team = pay"],
            ),
            (
                format!("sum({of_pay})"),
                effective,
                &[],
                &["tag:team = pay"],
            ),
            (
                format!("sum by (team, provider) ({summed})"),
                effective,
                &["provider", "team"],
                &[],
            ),
            (
                format!("sum by (team, \"tag:team\") ({summed})"),
                effective,
                &["tag:team", "tag_type:team", "tag_state:team", "team"],
                &[],
            ),
            (of_plain.to_owned(), effective, &with_plain, &["team != x"]),
            (
                format!("sum without (team) ({of_plain})"),
                effective,
                &DEFAULTS,
                &["team != x"],
            ),
        ];
        for (query, name, labels, filters) in cases {
            let question = match asked(&query, &[]) {
                Ok(question) => question,
                Err(refused) => panic!("{query}: {}", refused),
            };
            let amount = COST.name(name).and_then(|name| name.here.as_ref());
            assert_eq!(Some(question.amount), amount, "{query}");
            let of_question: Vec<&str> = question
                .labels
                .iter()
                .map(|label| &label.name[..])
                .collect();
            // The month stands after the currencies.
            let (dates, others): (Vec<&str>, Vec<&str>) =
                labels.iter().partition(|label| **label == "billing_month");
            let labels = [&others[..], &CURRENCIES, &dates].concat();
            assert_eq!(of_question, labels, "{query}");
            let of_question: Vec<String> = question
                .filters
                .iter()
                .map(|(label, operator, value)| {
                    let operator = match operator {
                        MatchOp::Eq => "=",
                        MatchOp::Neq => "!=",
                        MatchOp::Re => "=~",
                        MatchOp::Nre => "!~",
                    };
                    format!("{} {operator} {value}", label.name)
                })
                .collect();
            assert_eq!(of_question, filters, "{query}");
        }
    }

    /// T3.
    #[test]
    fn what_is_refused() {
        const UNKNOWN: &str = "UNKNOWN_COST_NAME: costql:efective is not a cost name; this server \
                               has costql:billed, costql:effective, costql:list, \
                               costql:contracted, costql:invoice";
        const UNKNOWN_LABEL: &str = "UNKNOWN_DIMENSION: Service is not a label of a cost name; these are: provider, \
             billing_account, sub_account, sub_account_name, region, service_category, cloud_service, \
             charge_category, resource_id, zone, resource_type, charge_class, \
             service_subcategory, host_provider, invoice_issuer, sku_id, sku_price_id, \
             commitment_discount_id, commitment_discount_status, commitment_discount_type, \
             tag:<key>, tag_type:<key>, tag_state:<key>, focus:BillingAccountName, \
             focus:ResourceName, focus:CommitmentDiscountName, focus:ChargeDescription, \
             currency, billing_currency, cost_basis, cost_origin, cost_kind \
             and each tag by its key in small letters, such as team or cost_center";
        const PARAMETER: &str =
            "INVALID_CONTEXT: cost_fill_policy is not a parameter of this server";
        const DATE_FILTER: &str = "INVALID_CONTEXT: the time range picks the charges; \
                                   billing_month cannot stand in a filter";
        const BILL_FILTER: &str = "INVALID_CONTEXT: the time range picks the bills; \
                                   billing_month cannot stand in a filter";
        const NO_MONTH: &str = "FUNCTION_NOT_AVAILABLE: billing_month is not available for \
                                grouping on this server yet";
        let moved = |what: &str| {
            format!(
                "FUNCTION_NOT_AVAILABLE: {what} is not available for costql:invoice on this \
                 server yet; the time range picks the bills"
            )
        };
        let later = |name: &str| {
            format!("FUNCTION_NOT_AVAILABLE: {name} is not available on this server yet")
        };
        let without_range = |name: &str| {
            format!("INVALID_CONTEXT: {name} is read over a range: sum_over_time({name}[$__range])")
        };
        let form = |step: &str| {
            format!(
                "FUNCTION_NOT_AVAILABLE: {step} is not available for cost names on this server \
                 yet; it answers sum_over_time of a cost name, and one sum, sum by or sum without \
                 of it"
            )
        };
        let currency = |label: &str| {
            format!("CURRENCY_MISMATCH: sum without ({label}) would add different currencies")
        };
        let unit = |label: &str| {
            format!("UNIT_MISMATCH: sum without ({label}) would add amounts of different kinds")
        };
        const SUMMED: &str = "sum_over_time(costql:effective[1d])";

        let cases: Vec<(String, String)> = [
            ("sum_over_time(costql:efective[1d])", UNKNOWN.to_owned()),
            (
                "sum_over_time(costql:invoice_list[1d])",
                later("costql:invoice_list"),
            ),
            (
                "sum_over_time(costql:list_unit_price[1d])",
                later("costql:list_unit_price"),
            ),
            (
                "sum_over_time(costql:capacity:cpu_cores[1d])",
                later("costql:capacity:cpu_cores"),
            ),
            ("costql:effective", without_range("costql:effective")),
            ("sum(costql:billed)", without_range("costql:billed")),
            (
                "sum_over_time(costql:effective[1d:1h])",
                without_range("costql:effective"),
            ),
            ("costql:effective[1d]", form("a range without a function")),
            ("rate(costql:effective[1d])", form("rate")),
            ("avg_over_time(costql:effective[1d])", form("avg_over_time")),
            ("avg(SUMMED)", form("avg")),
            ("topk(1, SUMMED)", form("topk")),
            ("SUMMED * 2", form("*")),
            ("up + SUMMED", form("+")),
            ("-SUMMED", form("-")),
            ("sum(sum(SUMMED))", form("a second sum")),
            ("sum(avg(SUMMED))", form("avg")),
            ("abs(sum(SUMMED))", form("abs")),
            ("max_over_time(SUMMED[7d:1d])", form("a subquery")),
            (
                "sum_over_time({__name__=\"costql:effective\", __name__=~\"costql:.*\"}[1d])",
                form("a second filter on __name__"),
            ),
            (
                "sum_over_time(costql:effective{billing_month=\"2026-11\"}[1d])",
                DATE_FILTER.to_owned(),
            ),
            (
                "sum_over_time(costql:invoice{billing_month=\"2026-11\"}[1d])",
                BILL_FILTER.to_owned(),
            ),
            (
                "sum_over_time(costql:invoice{charge_month=\"2026-11\"}[1d])",
                BILL_FILTER.replace("billing_month", "charge_month"),
            ),
            (
                "sum_over_time(costql:invoice[1d] offset 1d)",
                moved("offset"),
            ),
            (
                "sum_over_time(costql:invoice[1d] offset -1d)",
                moved("offset"),
            ),
            ("sum_over_time(costql:invoice[1d] @ 1796083200)", moved("@")),
            ("sum by (billing_month) (SUMMED)", NO_MONTH.to_owned()),
            (
                "sum without (billing_month) (sum_over_time(costql:invoice[1d]))",
                NO_MONTH.to_owned(),
            ),
            (
                "sum by (charge_month) (sum_over_time(costql:invoice[1d]))",
                NO_MONTH.replace("billing_month", "charge_month"),
            ),
            (
                "sum without (charge_month) (SUMMED)",
                "FUNCTION_NOT_AVAILABLE: charge_month is not available for grouping on this \
                 server yet"
                    .to_owned(),
            ),
            (
                "sum_over_time(costql:effective{Service=\"a\"}[1d])",
                UNKNOWN_LABEL.to_owned(),
            ),
            ("sum by (Service) (SUMMED)", UNKNOWN_LABEL.to_owned()),
            (
                "sum by (\"alloc_tag:x\") (SUMMED)",
                UNKNOWN_LABEL.replace("Service is", "alloc_tag:x is"),
            ),
            (
                "sum without (_x) (SUMMED)",
                UNKNOWN_LABEL.replace("Service is", "_x is"),
            ),
            (
                "sum by (\"tag:\") (SUMMED)",
                UNKNOWN_LABEL.replace("Service is", "tag: is"),
            ),
            ("sum without (currency) (SUMMED)", currency("currency")),
            (
                "sum without (billing_currency) (SUMMED)",
                currency("billing_currency"),
            ),
            ("sum without (cost_basis) (SUMMED)", unit("cost_basis")),
            ("sum without (cost_origin) (SUMMED)", unit("cost_origin")),
            ("sum without (cost_kind) (SUMMED)", unit("cost_kind")),
            // Which refusal comes first.
            (
                "sum_over_time(costql:efective{Service=\"a\"}[1d])",
                UNKNOWN.to_owned(),
            ),
            (
                "sum_over_time(costql:invoice_list[1d]) + sum_over_time(costql:efective[1d])",
                UNKNOWN.to_owned(),
            ),
            ("avg(costql:effective)", without_range("costql:effective")),
            ("costql:invoice offset 1d", without_range("costql:invoice")),
            (
                "avg(sum_over_time(costql:invoice[1d] offset 1d))",
                moved("offset"),
            ),
            (
                "sum_over_time(costql:invoice{billing_month=\"a\"}[1d] @ 1796083200)",
                moved("@"),
            ),
            ("rate(costql:effective{Service=\"a\"}[1d])", form("rate")),
            (
                "sum without (currency) (sum_over_time(costql:effective{billing_month=\"a\"}[1d]))",
                DATE_FILTER.to_owned(),
            ),
            (
                "sum_over_time(costql:effective{Service=\"a\", billing_month=\"a\"}[1d])",
                UNKNOWN_LABEL.to_owned(),
            ),
        ]
        .into_iter()
        .map(|(query, text)| (query.replace("SUMMED", SUMMED), text))
        .collect();
        let text_of = |query: &str, parameters: &[&str]| match asked(query, parameters) {
            Ok(question) => panic!("{query} is accepted: {question:?}"),
            Err(refused) => refused.to_string(),
        };
        for (query, text) in &cases {
            assert_eq!(&text_of(query, &[]), text, "{query}");
        }
        // In a chart, before all that is refused of its text.
        let chart = Times::chart(DECEMBER, DECEMBER + DAY, DAY);
        for query in [
            "sum_over_time(costql:invoice[1d])",
            "avg(sum_over_time(costql:invoice[1d] offset 1d))",
        ] {
            let refused = asked_at(chart, query, &[]).map_err(|refused| refused.to_string());
            assert_eq!(
                refused.err().as_deref(),
                Some(
                    "FUNCTION_NOT_AVAILABLE: costql:invoice is not available over time on this \
                     server yet; ask for one figure, or sum by (billing_month)"
                )
            );
        }
        let in_chart =
            asked_at(chart, "costql:invoice", &[]).map_err(|refused| refused.to_string());
        assert_eq!(in_chart.err(), Some(without_range("costql:invoice")));
        for query in [SUMMED, "sum_over_time(costql:efective[1d])"] {
            assert_eq!(text_of(query, &["cost_fill_policy"]), PARAMETER);
        }
    }
}
