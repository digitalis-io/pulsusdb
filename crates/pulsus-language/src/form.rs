//! Which plan is a question of a language, and what is refused before any
//! read. The one form that is answered is `sum_over_time` of a name, and at
//! most one `sum` of it.

use pulsus_model::MatchOp;
use pulsus_promql::parser::Expr;
use pulsus_promql::plan::RangeSource;
use pulsus_promql::{
    AggOp, KeptLabels, OverTimeFn, PlanExpr, QueryPlan, SelectorSpec, exemplar_selectors,
};

use crate::error::{Code, LanguageError};
use crate::registry::{Name, NamedLabel, Registry, Shown, Use};

/// What a request asks a language.
#[derive(Debug, Clone, Copy)]
pub struct Asked<'a> {
    pub expr: &'a Expr,
    pub plan: &'a QueryPlan,
    /// Those of the request that are this language's.
    pub parameters: &'a [(String, String)],
    pub tenant: &'a str,
    /// Read once for the request.
    pub now_ms: i64,
    /// `limit`: how many series the answer may have.
    pub most_series: Option<usize>,
}

/// A question in the one form that is answered.
#[derive(Debug)]
pub struct Form<'a, Amount: 'static, Value: 'static> {
    pub name: &'static Name<Amount, Value>,
    /// What is read for the name.
    pub amount: &'static Amount,
    /// The filters, the range, `offset` and `@`, as the plan has them.
    pub selector: &'a SelectorSpec,
    /// The filters with their labels, all of them as written.
    pub filters: Vec<Filter<Value>>,
    /// Those of a series, in the registry's order, each once; of one
    /// beginning, in the order in which the query names them.
    pub labels: Vec<NamedLabel<Value>>,
}

pub type Filter<Value> = (NamedLabel<Value>, MatchOp, String);

/// The question of `asked`, or why it is refused.
pub fn read<'a, Amount, Value>(
    asked: &Asked<'a>,
    registry: &Registry<Amount, Value>,
) -> Result<Form<'a, Amount, Value>, LanguageError> {
    if let Some((name, _)) = asked.parameters.first() {
        return Err(LanguageError::new(
            Code::InvalidContext,
            format!("{name} is not a parameter of this server"),
        ));
    }
    check_names(asked.plan, registry)?;
    let (name, amount, selector, kept) = summed(asked.plan, registry).ok_or_else(|| {
        let noun = registry.noun;
        let step = first_other_step(asked.expr, registry.prefix);
        let answered = format!(
            "; it answers sum_over_time of a {noun}, and one sum, sum by or sum without of it"
        );
        not_available(&step, &format!("for {noun}s"), &answered)
    })?;
    let places = Places { registry, name };
    let filters = selector
        .matchers
        .iter()
        .map(|matcher| {
            let label = places.of_filter(&matcher.key)?;
            Ok((label, matcher.op, matcher.value.clone()))
        })
        .collect::<Result<Vec<_>, LanguageError>>()?;
    let (grouped, without) = match kept {
        KeptLabels::Nothing => (&[][..], false),
        KeptLabels::Only(names) => (names, false),
        KeptLabels::AllBut(names) => (names, true),
    };
    let grouped = grouped
        .iter()
        .map(|label| places.of_grouping(label, without))
        .collect::<Result<Vec<_>, _>>()?;
    let with_beside = |named: &NamedLabel<Value>| name.with_beside(named).collect::<Vec<_>>();
    let grouped: Vec<_> = grouped.iter().flat_map(with_beside).collect();
    let filtered = filters.iter().map(|(named, ..)| named);
    let filtered: Vec<_> = filtered.flat_map(with_beside).collect();
    let is_in = |labels: &[NamedLabel<Value>], named: &NamedLabel<Value>| {
        labels.iter().any(|label| label.name == named.name)
    };
    let is_kept = |named: &NamedLabel<Value>| match kept {
        _ if named.label.shown == Shown::Always => true,
        KeptLabels::Nothing => false,
        KeptLabels::Only(_) => is_in(&grouped, named),
        KeptLabels::AllBut(_) => {
            let is_offered = named.label.shown == Shown::Default || is_in(&filtered, named);
            is_offered && !is_in(&grouped, named)
        }
    };
    let mut labels: Vec<NamedLabel<Value>> = Vec::new();
    for label in name.labels {
        // A beginning stands for each label of it that the query names.
        let of_row = match label.is_beginning() {
            false => vec![label.named()],
            true => {
                let named = grouped.iter().chain(&filtered);
                let of_row = named.filter(|named| named.label.name == label.name);
                of_row.cloned().collect()
            }
        };
        for named in of_row {
            if is_kept(&named) && !is_in(&labels, &named) {
                labels.push(named);
            }
        }
    }
    Ok(Form {
        labels,
        name,
        amount,
        selector,
        filters,
    })
}

fn not_available(what: &str, place: &str, beside: &str) -> LanguageError {
    let place = if place.is_empty() {
        String::new()
    } else {
        format!(" {place}")
    };
    LanguageError::new(
        Code::FunctionNotAvailable,
        format!("{what} is not available{place} on this server yet{beside}"),
    )
}

/// Every name of the query is known, can be answered, is read over a range,
/// and at times that it has: the first of these that fails is the refusal.
fn check_names<Amount, Value>(
    plan: &QueryPlan,
    registry: &Registry<Amount, Value>,
) -> Result<(), LanguageError> {
    let asked = plan
        .selectors
        .iter()
        .filter_map(|selector| Some((selector.metric_name.as_deref()?, selector)))
        .filter(|(name, _)| name.starts_with(registry.prefix))
        .map(|(name, selector)| match registry.name(name) {
            Some(row) => Ok((name, row, selector)),
            None => Err(LanguageError::new(
                registry.unknown,
                format!(
                    "{name} is not a {}; this server has {}",
                    registry.noun,
                    registry.list()
                ),
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if let Some((name, ..)) = asked.iter().find(|(_, row, _)| row.here.is_none()) {
        return Err(not_available(name, "", ""));
    }
    if let Some((name, ..)) = asked.iter().find(|(.., spec)| spec.range_ms.is_none()) {
        return Err(LanguageError::new(
            Code::InvalidContext,
            format!("{name} is read over a range: sum_over_time({name}[$__range])"),
        ));
    }
    if plan.params.step_ms > 0 {
        let charted = |(name, row, _): &(&str, &Name<Amount, Value>, _)| {
            let why = row.chart?;
            Some(not_available(name, "over time", &format!("; {why}")))
        };
        if let Some(refused) = asked.iter().find_map(charted) {
            return Err(refused);
        }
    }
    let moved = |(name, row, selector): &(&str, &Name<Amount, Value>, &SelectorSpec)| {
        let why = row.moved?;
        let by = match selector.at_ms {
            _ if selector.offset_ms != 0 => "offset",
            Some(_) => "@",
            None => return None,
        };
        Some(not_available(
            by,
            &format!("for {name}"),
            &format!("; {why}"),
        ))
    };
    asked.iter().find_map(moved).map_or(Ok(()), Err)
}

type Summed<'a, Amount, Value> = (
    &'static Name<Amount, Value>,
    &'static Amount,
    &'a SelectorSpec,
    KeptLabels<'a>,
);

/// The name, the selector and the labels kept of a plan that is answered.
fn summed<'a, Amount, Value>(
    plan: &'a QueryPlan,
    registry: &Registry<Amount, Value>,
) -> Option<Summed<'a, Amount, Value>> {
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
    let name = registry.name(selector.metric_name.as_ref()?)?;
    let amount = name.here.as_ref()?;
    selector
        .name_matchers
        .is_empty()
        .then_some((name, amount, selector, kept))
}

/// Where the labels of a name may stand.
struct Places<'a, Amount: 'static, Value: 'static> {
    registry: &'a Registry<Amount, Value>,
    name: &'static Name<Amount, Value>,
}

impl<Amount, Value> Places<'_, Amount, Value> {
    fn label(&self, name: &str) -> Result<NamedLabel<Value>, LanguageError> {
        self.name.label(name).ok_or_else(|| {
            let (whose, labels) = match self.name.has_own_labels {
                true => (self.name.name.to_owned(), self.name.label_list()),
                false => (format!("a {}", self.registry.noun), self.name.label_list()),
            };
            LanguageError::new(
                Code::UnknownDimension,
                format!("{name} is not a label of {whose}; these are: {labels}"),
            )
        })
    }

    /// One that stands in no filter yet is missing everywhere.
    fn later(&self, named: &NamedLabel<Value>) -> LanguageError {
        let place = match named.label.filter {
            Use::Later => format!("for {}s", self.registry.noun),
            _ => "for grouping".to_owned(),
        };
        not_available(&named.name, &place, "")
    }

    fn of_filter(&self, name: &str) -> Result<NamedLabel<Value>, LanguageError> {
        let named = self.label(name)?;
        match named.label.filter {
            Use::Yes => Ok(named),
            Use::Later => Err(self.later(&named)),
            Use::Never(code, why) => Err(LanguageError::new(
                code,
                format!(
                    "the time range picks the {}; {name} {why}",
                    self.name.picked
                ),
            )),
        }
    }

    fn of_grouping(&self, name: &str, without: bool) -> Result<NamedLabel<Value>, LanguageError> {
        let named = self.label(name)?;
        let (operator, place) = match without {
            true => ("without", named.label.without),
            false => ("by", named.label.by),
        };
        match place {
            Use::Yes => Ok(named),
            Use::Later => Err(self.later(&named)),
            Use::Never(code, why) => Err(LanguageError::new(
                code,
                format!("sum {operator} ({name}) {why}"),
            )),
        }
    }
}

/// How far an expression over a name has the form that is answered.
enum Reached {
    Range,
    SummedOverTime,
    Summed,
    /// The first step that it does not have.
    Other(String),
}

/// The first step, from the first name outwards, that the form which is
/// answered does not have.
fn first_other_step(expr: &Expr, prefix: &str) -> String {
    match reached_by(expr, prefix) {
        Some(Reached::Other(step)) => step,
        _ => "a range without a function".to_owned(),
    }
}

/// `None` for an expression without a name.
fn reached_by(expr: &Expr, prefix: &str) -> Option<Reached> {
    let parts: Vec<&Expr> = match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => {
            return reached_by_selector(expr, prefix);
        }
        Expr::Paren(parenthesised) => return reached_by(&parenthesised.expr, prefix),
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
    let reached = parts
        .into_iter()
        .find_map(|part| reached_by(part, prefix))?;
    let other = |step: &str| Reached::Other(step.to_owned());
    Some(match (reached, expr) {
        (Reached::Other(step), _) => Reached::Other(step),
        (Reached::Range, Expr::Call(call)) if call.func.name == "sum_over_time" => {
            Reached::SummedOverTime
        }
        (reached, Expr::Aggregate(aggregate)) => match (aggregate.op.to_string().as_str(), reached)
        {
            ("sum", Reached::SummedOverTime) => Reached::Summed,
            ("sum", Reached::Summed) => other("a second sum"),
            (operator, _) => other(operator),
        },
        (_, Expr::Call(call)) => other(call.func.name),
        (_, Expr::Binary(binary)) => other(&binary.op.to_string()),
        (_, Expr::Unary(_)) => other("-"),
        _ => other("a subquery"),
    })
}

fn reached_by_selector(expr: &Expr, prefix: &str) -> Option<Reached> {
    let selectors = exemplar_selectors(expr).ok()?;
    let (name, name_matchers, _) = selectors.first()?;
    name.as_ref()?.strip_prefix(prefix)?;
    Some(if name_matchers.is_empty() {
        Reached::Range
    } else {
        Reached::Other("a second filter on __name__".to_owned())
    })
}

#[cfg(test)]
mod tests {
    use pulsus_promql::plan::{DEFAULT_LOOKBACK_MS, PlanParams};

    use super::*;
    use crate::registry::{Label, label};

    static LABELS: &[Label<&str>] = &[
        label("author", "author_id", Shown::Default),
        label("folder", "folder_id", Shown::Named),
        Label {
            filter: Use::Never(Code::InvalidContext, "cannot stand in a filter"),
            by: Use::Never(Code::UnitMismatch, "would split a day"),
            ..label("day", "", Shown::Named)
        },
        Label {
            filter: Use::Later,
            by: Use::Later,
            without: Use::Later,
            ..label("language", "", Shown::Named)
        },
        Label {
            by: Use::Later,
            without: Use::Later,
            ..label("length", "", Shown::Named)
        },
        Label {
            beside: &["mark_type:"],
            ..label("mark:", "mark", Shown::Named)
        },
        label("mark_type:", "mark_type", Shown::Named),
        Label {
            without: Use::Never(Code::UnitMismatch, "would add pages and words"),
            ..label("unit", "'pages'", Shown::Always)
        },
    ];

    static LABELS_OF_AUTHORS: &[Label<&str>] = &[
        label("author", "author_id", Shown::Default),
        label("age", "age", Shown::Named),
    ];

    const fn name(name: &'static str, here: Option<u8>) -> Name<u8, &'static str> {
        Name {
            name,
            here,
            chart: None,
            moved: None,
            picked: "days",
            labels: LABELS,
            has_own_labels: false,
        }
    }

    static NOTES: Registry<u8, &str> = Registry {
        prefix: "noteql:",
        noun: "note name",
        unknown: Code::UnknownDimension,
        names: &[
            name("noteql:pages", Some(7)),
            name("noteql:words", None),
            name("noteql:drafts:", None),
            Name {
                chart: Some("ask for one day"),
                moved: Some("the time range picks the days"),
                ..name("noteql:letters", Some(8))
            },
            Name {
                labels: LABELS_OF_AUTHORS,
                has_own_labels: true,
                ..name("noteql:authors", Some(9))
            },
        ],
    };

    /// The question of `query`, as a text: what is read, the labels and the
    /// filters.
    fn asked(query: &str, step_ms: i64, parameters: &[(String, String)]) -> String {
        let expr = pulsus_promql::parse(query).expect("it parses");
        let params = PlanParams {
            start_ms: 0,
            end_ms: 0,
            step_ms,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let plan = pulsus_promql::plan(&expr, params).expect("it is planned");
        let asked = Asked {
            expr: &expr,
            plan: &plan,
            parameters,
            tenant: "t1",
            now_ms: 0,
            most_series: None,
        };
        let shown = |named: &NamedLabel<&str>| format!("{}{}", named.label.value, named.key());
        match read(&asked, &NOTES) {
            Err(refused) => refused.to_string(),
            Ok(form) => {
                let labels: Vec<String> = form.labels.iter().map(shown).collect();
                let filters = form.filters.iter();
                let filters: Vec<String> = filters
                    .map(|(label, operator, value)| format!("{} {operator:?} {value}", label.name))
                    .collect();
                format!("{}: {labels:?} {filters:?}", form.amount)
            }
        }
    }

    /// A-T1.
    #[test]
    fn a_second_registry() {
        const PAGES: &str = "sum_over_time(noteql:pages[1d])";
        const FORM: &str = "is not available for note names on this server yet; it answers \
                            sum_over_time of a note name, and one sum, sum by or sum without of it";
        let form = |step: &str| format!("FUNCTION_NOT_AVAILABLE: {step} {FORM}");
        let text = str::to_owned;
        let unknown = text(
            "UNKNOWN_DIMENSION: noteql:page is not a note name; this server has noteql:pages, \
             noteql:letters, noteql:authors",
        );
        let without_range = text(
            "INVALID_CONTEXT: noteql:pages is read over a range: \
             sum_over_time(noteql:pages[$__range])",
        );
        let of_label = text(
            "UNKNOWN_DIMENSION: pod is not a label of a note name; these are: author, folder, \
             day, mark:<key>, mark_type:<key>, unit",
        );
        let later = |what: &str| {
            text(&format!(
                "FUNCTION_NOT_AVAILABLE: {what} on this server yet"
            ))
        };
        let moved = |by: &str| {
            text(&format!(
                "FUNCTION_NOT_AVAILABLE: {by} is not available for noteql:letters on this server \
                 yet; the time range picks the days"
            ))
        };
        let in_filter =
            text("INVALID_CONTEXT: the time range picks the days; day cannot stand in a filter");
        let words = later("noteql:words is not available");
        for (query, expected) in [
            (PAGES, text(r#"7: ["author_id", "'pages'"] []"#)),
            ("sum by (unit) (PAGES)", text(r#"7: ["'pages'"] []"#)),
            (
                "sum by (folder) (PAGES)",
                text(r#"7: ["folder_id", "'pages'"] []"#),
            ),
            ("sum without (author) (PAGES)", text(r#"7: ["'pages'"] []"#)),
            (
                "sum_over_time(noteql:pages{folder!=\"a\", unit=~\"b\"}[1d] offset 1d)",
                text(r#"7: ["author_id", "folder_id", "'pages'"] ["folder Neq a", "unit Re b"]"#),
            ),
            // A name with labels of its own.
            (
                "sum by (age) (sum_over_time(noteql:authors{author!=\"a\"}[1d]))",
                text(r#"9: ["age"] ["author Neq a"]"#),
            ),
            (
                "sum by (folder) (sum_over_time(noteql:authors[1d]))",
                text(
                    "UNKNOWN_DIMENSION: folder is not a label of noteql:authors; these are: \
                     author, age",
                ),
            ),
            ("sum_over_time(noteql:page[1d])", unknown.clone()),
            ("sum_over_time(noteql:words[1d])", words.clone()),
            (
                "sum_over_time(noteql:drafts:old[1d])",
                later("noteql:drafts:old is not available"),
            ),
            ("noteql:pages", without_range.clone()),
            ("max_over_time(PAGES[1d:1h])", form("a subquery")),
            ("rate(noteql:pages[1d])", form("rate")),
            ("up + PAGES", form("+")),
            (
                "sum_over_time(noteql:letters[1d] offset 1d)",
                moved("offset"),
            ),
            ("sum_over_time(noteql:letters[1d] @ 5)", moved("@")),
            (
                "sum_over_time(noteql:pages{pod=\"a\"}[1d])",
                of_label.clone(),
            ),
            ("sum by (pod) (PAGES)", of_label.clone()),
            (
                "sum_over_time(noteql:pages{day=\"a\"}[1d])",
                in_filter.clone(),
            ),
            (
                "sum by (day) (PAGES)",
                text("UNIT_MISMATCH: sum by (day) would split a day"),
            ),
            (
                "sum without (day) (PAGES)",
                text(r#"7: ["author_id", "'pages'"] []"#),
            ),
            (
                "sum_over_time(noteql:pages{language=\"a\"}[1d])",
                later("language is not available for note names"),
            ),
            (
                "sum without (language) (PAGES)",
                later("language is not available for note names"),
            ),
            (
                "sum by (length) (PAGES)",
                later("length is not available for grouping"),
            ),
            (
                "sum by (\"mark:a:b\") (PAGES)",
                text(r#"7: ["marka:b", "mark_typea:b", "'pages'"] []"#),
            ),
            (
                "sum by (\"mark:b\", \"mark_type:b\", \"mark:a\", \"mark:b\") (PAGES)",
                text(r#"7: ["markb", "marka", "mark_typeb", "mark_typea", "'pages'"] []"#),
            ),
            (
                "sum by (\"mark_type:a\") (PAGES)",
                text(r#"7: ["mark_typea", "'pages'"] []"#),
            ),
            (
                "sum_over_time(noteql:pages{\"mark:a\"=\"x\"}[1d])",
                text(r#"7: ["author_id", "marka", "mark_typea", "'pages'"] ["mark:a Eq x"]"#),
            ),
            (
                "sum without (\"mark:a\") (sum_over_time(noteql:pages{\"mark:a\"=\"x\"}[1d]))",
                text(r#"7: ["author_id", "'pages'"] ["mark:a Eq x"]"#),
            ),
            (
                "sum by (\"mark:\") (PAGES)",
                of_label.replace("pod is", "mark: is"),
            ),
            (
                "sum without (unit) (PAGES)",
                text("UNIT_MISMATCH: sum without (unit) would add pages and words"),
            ),
            // Which refusal comes first.
            ("noteql:words + noteql:page", unknown.clone()),
            ("noteql:pages + noteql:words", words),
            (
                "noteql:pages + sum_over_time(noteql:letters[1d] offset 1d)",
                without_range,
            ),
            ("rate(noteql:letters[1d] offset 1d)", moved("offset")),
            ("rate(noteql:pages{pod=\"a\"}[1d])", form("rate")),
            (
                "sum by (pod) (sum_over_time(noteql:pages{day=\"a\"}[1d]))",
                in_filter,
            ),
            (
                "sum_over_time(noteql:pages{pod=\"a\", day=\"a\"}[1d])",
                of_label,
            ),
        ] {
            let query = query.replace("PAGES", PAGES);
            assert_eq!(asked(&query, 0, &[]), expected, "{query}");
        }

        let letters = "sum_over_time(noteql:letters[1d] offset 1d)";
        let charted = "FUNCTION_NOT_AVAILABLE: noteql:letters is not available over time on this \
                       server yet; ask for one day";
        assert_eq!(asked(letters, 60_000, &[]), charted);
        assert_eq!(
            asked(PAGES, 60_000, &[]),
            r#"7: ["author_id", "'pages'"] []"#
        );
        let parameters = [("note_x".to_owned(), "1".to_owned())];
        for query in ["sum_over_time(noteql:page[1d])", PAGES] {
            assert_eq!(
                asked(query, 0, &parameters),
                "INVALID_CONTEXT: note_x is not a parameter of this server"
            );
        }
    }
}
