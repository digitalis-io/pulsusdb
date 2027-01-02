//! Which plan asks which question, and what is refused before any read.

use pulsus_model::MatchOp;
use pulsus_promql::parser::Expr;
use pulsus_promql::plan::RangeSource;
use pulsus_promql::{
    AggOp, KeptLabels, OverTimeFn, PlanExpr, QueryPlan, SelectorSpec, exemplar_selectors,
};

use super::grid::Grid;
use super::registry::{self, CostName, LABELS, Label, Named, Shown, named};
use crate::catalogue::DateBasis;
use crate::errors::CostError;

/// What one statement answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Question {
    pub amount: &'static CostName,
    /// The labels the statement groups by, in the registry's order, each
    /// once, the fixed texts left out.
    pub labels: Vec<&'static Label>,
    pub filters: Vec<(&'static Label, MatchOp, String)>,
    pub grid: Grid,
}

impl Question {
    /// `parameters` are those of the request that are this language's.
    pub fn new(
        expr: &Expr,
        plan: &QueryPlan,
        parameters: &[(String, String)],
    ) -> Result<Question, CostError> {
        if let Some((name, _)) = parameters.first() {
            return Err(CostError::Context(format!(
                "{name} is not a parameter of this server"
            )));
        }
        check_names(plan)?;
        let not_available = || {
            CostError::NotAvailable(
                format!("{} is not available for cost names", first_other_step(expr)),
                "; it answers sum_over_time of a cost name, and one sum, sum by or sum without \
                 of it",
            )
        };
        let (amount, selector, kept) = summed(plan).ok_or_else(not_available)?;
        let filters = selector
            .matchers
            .iter()
            .map(|matcher| {
                Ok((
                    of_filter(&matcher.key, amount)?,
                    matcher.op,
                    matcher.value.clone(),
                ))
            })
            .collect::<Result<Vec<_>, CostError>>()?;
        let (grouped, without) = match kept {
            KeptLabels::Nothing => (&[][..], false),
            KeptLabels::Only(names) => (names, false),
            KeptLabels::AllBut(names) => (names, true),
        };
        for name in grouped {
            check_grouping(name, without, amount)?;
        }
        let is_offered = |label: &Label| {
            !without
                || label.shown == Shown::Default
                || filters.iter().any(|(filtered, ..)| *filtered == label)
        };
        let is_kept = |label: &&Label| {
            label.shown == Shown::Always || (kept.keeps(label.name) && is_offered(label))
        };
        let of_lines = LABELS.iter().filter(|label| label.fixed(amount).is_none());
        Ok(Question {
            amount,
            labels: of_lines.filter(is_kept).collect(),
            filters,
            grid: Grid::new(selector, &plan.params),
        })
    }
}

/// Every cost name of the query is known, can be answered, is read over a
/// range, and is asked for one range if it goes by bills: the first of these
/// that fails is the refusal.
fn check_names(plan: &QueryPlan) -> Result<(), CostError> {
    let asked: Vec<(&String, &SelectorSpec)> = plan
        .selectors
        .iter()
        .filter_map(|selector| Some((selector.metric_name.as_ref()?, selector)))
        .filter(|(name, _)| name.starts_with(registry::PREFIX))
        .collect();
    for (name, _) in &asked {
        if named(name) == Named::Unknown {
            return Err(CostError::UnknownName((*name).clone()));
        }
    }
    for (name, _) in &asked {
        if named(name) == Named::Later {
            return Err(CostError::NotAvailable(
                format!("{name} is not available"),
                "",
            ));
        }
    }
    for (name, selector) in &asked {
        if selector.range_ms.is_none() {
            return Err(CostError::Context(format!(
                "{name} is read over a range: sum_over_time({name}[$__range])"
            )));
        }
    }
    let of_bills = || {
        let amounts = asked
            .iter()
            .filter_map(|(name, selector)| match named(name) {
                Named::Cost(amount) => Some((amount, selector)),
                _ => None,
            });
        amounts.filter(|(amount, _)| amount.dates == DateBasis::Bills)
    };
    if let Some((amount, _)) = of_bills().next()
        && plan.params.step_ms > 0
    {
        return Err(CostError::NotAvailable(
            format!("{} is not available in a chart", amount.name),
            "; ask for one figure, or sum by (billing_month)",
        ));
    }
    for (amount, selector) in of_bills() {
        let moved = match selector {
            _ if selector.offset_ms != 0 => "offset",
            _ if selector.at_ms.is_some() => "@",
            _ => continue,
        };
        return Err(CostError::NotAvailable(
            format!("{moved} is not available for {}", amount.name),
            "; the time range picks the bills",
        ));
    }
    Ok(())
}

/// The amount, the selector and the labels kept of a plan that is answered:
/// `sum_over_time` of a cost name, and at most one `sum` of it.
fn summed(plan: &QueryPlan) -> Option<(&'static CostName, &SelectorSpec, KeptLabels<'_>)> {
    let (summed, kept) = match &plan.root {
        PlanExpr::Aggregate {
            op: AggOp::Sum,
            param: None,
            expr,
            grouping,
            ..
        } => (&**expr, KeptLabels::of(grouping.as_ref())),
        root => (root, KeptLabels::AllBut(&[])),
    };
    let PlanExpr::OverTime {
        func: OverTimeFn::Sum,
        source: RangeSource::Selector(id),
        ..
    } = summed
    else {
        return None;
    };
    let selector = plan.selectors.iter().find(|selector| selector.id == *id)?;
    let Named::Cost(amount) = named(selector.metric_name.as_ref()?) else {
        return None;
    };
    selector
        .name_matchers
        .is_empty()
        .then_some((amount, selector, kept))
}

fn of_filter(name: &str, amount: &CostName) -> Result<&'static Label, CostError> {
    let label = registry::label(name).ok_or_else(|| CostError::UnknownLabel(name.to_owned()))?;
    if label.is_date() {
        let picked = match amount.dates {
            DateBasis::Charges => "charges",
            DateBasis::Bills => "bills",
        };
        return Err(CostError::Context(format!(
            "the time range picks the {picked}; {name} cannot stand in a filter"
        )));
    }
    Ok(label)
}

fn check_grouping(name: &str, without: bool, amount: &CostName) -> Result<(), CostError> {
    let label = registry::label(name).ok_or_else(|| CostError::UnknownLabel(name.to_owned()))?;
    if !label.can_group(amount) || (label.is_date() && without) {
        return Err(CostError::NotAvailable(
            format!("{name} is not available for grouping"),
            "",
        ));
    }
    match label.shown {
        Shown::Always if without && label.is_currency() => {
            Err(CostError::CurrencyMismatch(label.name))
        }
        Shown::Always if without => Err(CostError::UnitMismatch(label.name)),
        _ => Ok(()),
    }
}

/// How far an expression over a cost name has the form that is answered.
enum Form {
    Range,
    SummedOverTime,
    Summed,
    /// The first step that it does not have.
    Other(String),
}

/// The first step, from the first cost name outwards, that the form which is
/// answered does not have.
fn first_other_step(expr: &Expr) -> String {
    match form_of(expr) {
        Some(Form::Other(step)) => step,
        _ => "a range without a function".to_owned(),
    }
}

/// `None` for an expression without a cost name.
fn form_of(expr: &Expr) -> Option<Form> {
    let parts: Vec<&Expr> = match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => return form_of_selector(expr),
        Expr::Paren(parenthesised) => return form_of(&parenthesised.expr),
        Expr::Aggregate(aggregate) => std::iter::once(&aggregate.expr)
            .chain(&aggregate.param)
            .map(|part| &**part)
            .collect(),
        Expr::Unary(unary) => vec![&unary.expr],
        Expr::Binary(binary) => vec![&binary.lhs, &binary.rhs],
        Expr::Subquery(subquery) => vec![&subquery.expr],
        Expr::Call(call) => call.args.args.iter().map(|part| &**part).collect(),
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Extension(_) => Vec::new(),
    };
    let form = parts.into_iter().find_map(form_of)?;
    let other = |step: &str| Form::Other(step.to_owned());
    Some(match (form, expr) {
        (Form::Other(step), _) => Form::Other(step),
        (Form::Range, Expr::Call(call)) if call.func.name == "sum_over_time" => {
            Form::SummedOverTime
        }
        (form, Expr::Aggregate(aggregate)) => match (aggregate.op.to_string().as_str(), form) {
            ("sum", Form::SummedOverTime) => Form::Summed,
            ("sum", Form::Summed) => other("a second sum"),
            (operator, _) => other(operator),
        },
        (_, Expr::Call(call)) => other(call.func.name),
        (_, Expr::Binary(binary)) => other(&binary.op.to_string()),
        (_, Expr::Unary(_)) => other("-"),
        _ => other("a subquery"),
    })
}

fn form_of_selector(expr: &Expr) -> Option<Form> {
    let selectors = exemplar_selectors(expr).ok()?;
    let (name, name_matchers, _) = selectors.first()?;
    name.as_ref()?.strip_prefix(registry::PREFIX)?;
    Some(if name_matchers.is_empty() {
        Form::Range
    } else {
        Form::Other("a second filter on __name__".to_owned())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::testing::{DAY, DECEMBER, Times, planned};

    fn asked(query: &str, parameters: &[&str]) -> Result<Question, CostError> {
        asked_at(Times::instant(DECEMBER), query, parameters)
    }

    fn asked_at(times: Times, query: &str, parameters: &[&str]) -> Result<Question, CostError> {
        let (expr, plan) = planned(query, times);
        let parameters: Vec<(String, String)> = parameters
            .iter()
            .map(|name| ((*name).to_owned(), "1".to_owned()))
            .collect();
        Question::new(&expr, &plan, &parameters)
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
        ];
        for (query, name, labels, filters) in cases {
            let question = match asked(&query, &[]) {
                Ok(question) => question,
                Err(refused) => panic!("{query}: {}", refused.text()),
            };
            assert_eq!(question.amount.name, name, "{query}");
            let of_question: Vec<&str> = question.labels.iter().map(|label| label.name).collect();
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
        const UNKNOWN_LABEL: &str = "UNKNOWN_DIMENSION: service is not a label of a cost name; these are: provider, \
             billing_account, sub_account, region, service_category, cloud_service, \
             charge_category, resource_id, zone, resource_type, charge_class, \
             service_subcategory, host_provider, invoice_issuer, sku_id, sku_price_id, \
             commitment_discount_id, commitment_discount_status, commitment_discount_type, \
             currency, billing_currency, cost_basis, cost_origin, cost_kind";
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
                "sum_over_time(costql:effective{service=\"a\"}[1d])",
                UNKNOWN_LABEL.to_owned(),
            ),
            ("sum by (service) (SUMMED)", UNKNOWN_LABEL.to_owned()),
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
                "sum_over_time(costql:efective{service=\"a\"}[1d])",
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
            ("rate(costql:effective{service=\"a\"}[1d])", form("rate")),
            (
                "sum without (currency) (sum_over_time(costql:effective{billing_month=\"a\"}[1d]))",
                DATE_FILTER.to_owned(),
            ),
            (
                "sum_over_time(costql:effective{service=\"a\", billing_month=\"a\"}[1d])",
                UNKNOWN_LABEL.to_owned(),
            ),
        ]
        .into_iter()
        .map(|(query, text)| (query.replace("SUMMED", SUMMED), text))
        .collect();
        let text_of = |query: &str, parameters: &[&str]| match asked(query, parameters) {
            Ok(question) => panic!("{query} is accepted: {question:?}"),
            Err(refused) => refused.text(),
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
            let refused = asked_at(chart, query, &[]).map_err(|refused| refused.text());
            assert_eq!(
                refused.err().as_deref(),
                Some(
                    "FUNCTION_NOT_AVAILABLE: costql:invoice is not available in a chart on this \
                     server yet; ask for one figure, or sum by (billing_month)"
                )
            );
        }
        let in_chart = asked_at(chart, "costql:invoice", &[]).map_err(|refused| refused.text());
        assert_eq!(in_chart.err(), Some(without_range("costql:invoice")));
        for query in [SUMMED, "sum_over_time(costql:efective[1d])"] {
            assert_eq!(text_of(query, &["cost_fill_policy"]), PARAMETER);
        }
    }
}
