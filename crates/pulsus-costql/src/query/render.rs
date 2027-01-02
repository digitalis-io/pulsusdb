//! A question's statements: their text and their parameters.

use pulsus_language::form::Filter;
use pulsus_language::statement::Statement;
use pulsus_model::MatchOp;

use super::bills::Picked;
use super::question::Question;
use super::registry::{Amount, NamedLabel, Source, Value, telling};
use super::tags::TagPart;
use super::{Asking, BillTables, tags};
use crate::catalogue::{DateBasis, Span, bills_reported, published_batches, sources_reported};
use crate::coverage::{Levels, Side, Tells};
use crate::focus::Dataset;

const COST_POINTS: &str = "\
WITH {is_reported} AS is_reported
SELECT labels, groupArrayIf((point, assumeNotNull(toString(amount))), missing = 0 AND is_reported) AS points, minOrNullIf(point, missing > 0 AND is_reported) AS first_lacking
FROM (SELECT labels, arrayJoin(range(first_point, last_point + 1)) AS point, sum(part_amount) AS amount, sum(part_missing) AS missing
      FROM (WITH toUnixTimestamp(ChargePeriodStart) * 1000 AS start_ms{reads}
            SELECT [{labels}] AS labels,
                   toUInt32(if(start_ms < {first_end:Int64}, 0, intDiv(start_ms - {first_end:Int64}, {step:Int64}) + 1)) AS first_point,
                   toUInt32(least({last:Int64}, intDiv(start_ms + {range:Int64} - {first_end:Int64}, {step:Int64}))) AS last_point,
                   sum(toDecimal256({amount}, 12)) AS part_amount, countIf(isNull({amount})) AS part_missing
            FROM {lines}
            WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches})
              AND ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}{matchers}{bounds}
            GROUP BY labels, first_point, last_point)
      GROUP BY labels, point)
GROUP BY labels
LIMIT {series_limit:UInt64}";

/// How far each source of the tenant has reported.
pub fn sources(question: &Question, asking: &Asking<'_>) -> Statement {
    let accounts = conditions(&question.filters, " AND ", |named| {
        (named.label.value.tells == Some(Tells::Accounts)).then(|| "account".to_owned())
    });
    let is_pattern = |operator: MatchOp| matches!(operator, MatchOp::Re | MatchOp::Nre);
    let filters = question.filters.iter().enumerate();
    let patterns: String = filters
        .filter(|(_, (_, operator, _))| is_pattern(*operator))
        .map(|(i, _)| format!(" AND ignore(match('', {{match_{i}:String}})) = 0"))
        .collect();
    let statement = sources_reported(
        &asking.tables.catalogue(),
        asking.tenant,
        Dataset::CostAndUsage.name(),
        &accounts,
        &patterns,
    );
    let sent = values_sent(&question.filters, |named, operator| {
        named.label.value.tells == Some(Tells::Accounts) || is_pattern(operator)
    });
    Statement {
        sql: statement.sql,
        parameters: named(statement.parameters).chain(sent).collect(),
    }
}

/// What the second statement reads: the publications up to an epoch, and of
/// their lines those within each figure's limits.
#[derive(Debug)]
pub struct Reported {
    pub epoch: u64,
    /// In Unix seconds, the second one not in it.
    pub from: u32,
    pub until: u32,
    /// Where figures differ between them.
    pub starts: Levels<u32>,
    pub cutoffs: Levels<u32>,
    /// The windows that each figure shows, the second one not among them.
    pub windows_from: Levels<u32>,
    pub windows_until: Levels<u32>,
}

/// The costs.
pub fn costs(question: &Question, asking: &Asking<'_>, reported: &Reported) -> Statement {
    let Question { amount, grid, .. } = question;
    let bills = asking.tables;
    let span = Span {
        tenant: asking.tenant,
        dataset: Dataset::CostAndUsage.name(),
        from: reported.from,
        until: reported.until,
        epoch: reported.epoch,
    };
    let batches = published_batches(&bills.catalogue(), DateBasis::Charges, &span);
    let reads = Reads::new(amount, &question.labels, &question.filters);
    let parts = reads.parts();
    let parts: String = parts.iter().map(|part| format!("{PART}{part}")).collect();
    let labels: Vec<String> = question
        .labels
        .iter()
        .map(|named| reads.value(named))
        .collect();
    let matchers = conditions(&question.filters, LINE, |named| Some(reads.value(named)));
    let (starts, of_starts) = bounds(Side::Start, &reported.starts, &reads);
    let (cutoffs, of_cutoffs) = bounds(Side::Cutoff, &reported.cutoffs, &reads);
    // The rows of a series have its labels alone.
    let in_labels = |tells: Tells| {
        let mut labels = question.labels.iter();
        let at = labels.position(|named| named.label.value.tells == Some(tells));
        format!("labels[{}]", at.map_or(0, |at| at + 1))
    };
    let (from, mut of_windows) = level_of("reported_from", &reported.windows_from, in_labels);
    let (until, of_until) = level_of("reported_until", &reported.windows_until, in_labels);
    of_windows.extend(of_until);
    let is_reported = format!("point >= {from} AND point < {until}");
    let sql = COST_POINTS
        .replace("{is_reported}", &is_reported)
        .replace("{reads}", &parts)
        .replace("{labels}", &labels.join(", "))
        .replace("{amount}", amount.column)
        .replace("{lines}", &format!("{}.{}", bills.database, bills.lines))
        .replace("{published_batches}", &batches.sql)
        .replace("{matchers}", &matchers)
        .replace("{bounds}", &(starts + &cutoffs));

    let numbers = [
        ("first_end", grid.first_end.to_string()),
        ("step", grid.step.to_string()),
        ("last", grid.last.to_string()),
        ("range", grid.range.to_string()),
    ];
    Statement {
        sql,
        parameters: named(batches.parameters)
            .chain(named(numbers))
            .chain(of_windows)
            .chain(of_starts)
            .chain(of_cutoffs)
            .chain(named([most_series(bills)]))
            .chain(reads.parameters())
            .chain(values_sent(&question.filters, |_, _| true))
            .collect(),
    }
}

/// The bills that meet the range of a question, in the publications up to
/// `epoch`.
pub fn bills(question: &Question, asking: &Asking<'_>, epoch: u64) -> Statement {
    let (from, until) = question.grid.span();
    let span = Span {
        tenant: asking.tenant,
        dataset: Dataset::CostAndUsage.name(),
        from,
        until,
        epoch,
    };
    let statement = bills_reported(&asking.tables.catalogue(), &span);
    Statement {
        sql: statement.sql,
        parameters: named(statement.parameters).collect(),
    }
}

/// The period of a line's bill, as `periods` holds it.
const PERIOD: &str =
    "(toUnixTimestamp(BillingPeriodStart), toUnixTimestamp(assumeNotNull(BillingPeriodEnd)))";

const BILL_POINTS: &str = "\
SELECT labels, if(missing = 0, [(toUInt64(0), assumeNotNull(toString(total)))], []) AS points, if(missing > 0, toUInt64(0), NULL) AS first_lacking
FROM ({reads}SELECT [{labels}] AS labels, sum(toDecimal256({amount}, 12)) AS total, countIf(isNull({amount})) AS missing
      FROM {lines}
      WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches})
        AND BillingPeriodStart >= {from:DateTime('UTC')} AND BillingPeriodStart < {until:DateTime('UTC')}
        AND {period} IN ({periods:Array(Tuple(UInt32, UInt32))}){matchers}
      GROUP BY labels)
LIMIT {series_limit:UInt64}";

/// The sums of whole bills, those that are picked, in the publications up to
/// `epoch`.
pub fn bill_points(
    question: &Question,
    asking: &Asking<'_>,
    epoch: u64,
    picked: &Picked,
) -> Statement {
    let Question { amount, labels, .. } = question;
    let bills = asking.tables;
    let periods = picked.periods();
    let span = Span {
        tenant: asking.tenant,
        dataset: Dataset::CostAndUsage.name(),
        from: periods.iter().map(|period| period.from).min().unwrap_or(0),
        until: periods.iter().map(|period| period.until).max().unwrap_or(0),
        epoch,
    };
    let batches = published_batches(&bills.catalogue(), DateBasis::Bills, &span);
    let reads = Reads::new(amount, &question.labels, &question.filters);
    let parts = reads.before_select();
    let values: Vec<String> = labels.iter().map(|named| reads.value(named)).collect();
    let matchers = conditions(&question.filters, "\n        AND ", |named| {
        Some(reads.value(named))
    });
    let sql = BILL_POINTS
        .replace("{reads}", &parts)
        .replace("{labels}", &values.join(", "))
        .replace("{amount}", amount.column)
        .replace("{lines}", &format!("{}.{}", bills.database, bills.lines))
        .replace("{published_batches}", &batches.sql)
        .replace("{period}", PERIOD)
        .replace("{matchers}", &matchers);

    let list = |values: Vec<String>| format!("[{}]", values.join(","));
    let times = periods.iter();
    let times = times.map(|period| format!("({},{})", period.from, period.until));
    let has_month = labels
        .iter()
        .any(|named| named.label.value.source == Source::BillMonth);
    let months = has_month.then(|| {
        let months = periods.iter().map(|period| format!("'{}'", period.month()));
        ("months", list(months.collect()))
    });
    Statement {
        sql,
        parameters: named(batches.parameters)
            .chain(named([("periods", list(times.collect()))]))
            .chain(named(months))
            .chain(named([most_series(bills)]))
            .chain(reads.parameters())
            .chain(values_sent(&question.filters, |_, _| true))
            .collect(),
    }
}

/// One more than may be, which says that there are too many.
fn most_series(bills: &BillTables) -> (&'static str, String) {
    ("series_limit", (bills.most_series + 1).to_string())
}

/// What stands between the parts of a `WITH`.
const PART: &str = ",\n                 ";

/// What the labels of a question, those of its filters included, make a
/// statement read.
pub(super) struct Reads<'a> {
    amount: &'static Amount,
    /// Those of the tags, in the order of the parameters `tag_0` and so on.
    keys: Vec<&'a str>,
    /// The plain labels, in the order of `plain_0` and so on.
    plain: Vec<&'a str>,
    /// Whether the label of each key is read.
    lists_keys: bool,
}

impl<'a> Reads<'a> {
    pub(super) fn new(
        amount: &'static Amount,
        labels: &'a [NamedLabel],
        filters: &'a [Filter<Value>],
    ) -> Reads<'a> {
        let of_filters = filters.iter().map(|(named, ..)| named);
        let all = || labels.iter().chain(of_filters.clone());
        let (mut keys, mut plain) = (Vec::new(), Vec::new());
        for named in all() {
            let read = match named.label.value.source {
                Source::Tag(TagPart::Plain) => &mut plain,
                Source::Tag(_) => &mut keys,
                _ => continue,
            };
            if !read.contains(&named.key()) {
                read.push(named.key());
            }
        }
        Reads {
            amount,
            keys,
            plain,
            lists_keys: false,
        }
    }

    /// The same, and the label of each key.
    pub(super) fn with_keys(self) -> Reads<'a> {
        Reads {
            lists_keys: true,
            ..self
        }
    }

    /// The parts of its `WITH`, each once.
    fn parts(&self) -> Vec<String> {
        let read = tags::Read {
            keys: self.keys.len(),
            plain: self.plain.len(),
            labels: self.lists_keys,
        };
        read.parts()
    }

    /// The same before a `SELECT` that has no other.
    pub(super) fn before_select(&self) -> String {
        match self.parts() {
            parts if parts.is_empty() => String::new(),
            parts => format!("WITH {}\n            ", parts.join(PART)),
        }
    }

    pub(super) fn parameters(&self) -> impl Iterator<Item = (String, String)> {
        let numbered = |name: &'static str, keys: &[&str]| {
            let keys = keys.iter().enumerate();
            let keys = keys.map(move |(i, key)| (format!("{name}_{i}"), (*key).to_owned()));
            keys.collect::<Vec<_>>()
        };
        let of_keys = numbered("tag", &self.keys);
        of_keys.into_iter().chain(numbered("plain", &self.plain))
    }

    /// A label's value: the empty text where a line has none.
    pub(super) fn value(&self, named: &NamedLabel) -> String {
        match named.label.value.source {
            Source::Column(column) => format!("ifNull({column}, '')"),
            Source::Tag(part) => {
                let read = match part {
                    TagPart::Plain => &self.plain,
                    _ => &self.keys,
                };
                let number = read.iter().position(|key| *key == named.key());
                part.expression(number.unwrap_or_default())
            }
            Source::BillMonth => format!(
                "transform({PERIOD}, {{periods:Array(Tuple(UInt32, UInt32))}}, \
                 {{months:Array(String)}}, '')"
            ),
            _ => format!(
                "'{}'",
                named.label.value.fixed(self.amount).unwrap_or_default()
            ),
        }
    }
}

/// How a condition of the lines begins.
const LINE: &str = "\n              AND ";

pub(super) fn named(
    parameters: impl IntoIterator<Item = (&'static str, String)>,
) -> impl Iterator<Item = (String, String)> {
    let parameters = parameters.into_iter();
    parameters.map(|(name, value)| (name.to_owned(), value))
}

/// The filters as conditions, each on what `value_of` says of its label;
/// `None` leaves it out.
pub(super) fn conditions(
    filters: &[Filter<Value>],
    begins: &str,
    value_of: impl Fn(&NamedLabel) -> Option<String>,
) -> String {
    let filters = filters.iter().enumerate();
    filters
        .filter_map(|(i, (named, operator, _))| {
            let value = value_of(named)?;
            let condition = condition(*operator, &value, i);
            let before = match named.label.value.source {
                Source::Tag(part) => part.before_comparison(&value),
                _ => String::new(),
            };
            Some(format!("{begins}{before}{condition}"))
        })
        .collect()
}

/// The values of the filters that a statement uses.
pub(super) fn values_sent(
    filters: &[Filter<Value>],
    is_used: impl Fn(&NamedLabel, MatchOp) -> bool,
) -> Vec<(String, String)> {
    let filters = filters.iter().enumerate();
    filters
        .filter(|(_, (label, operator, _))| is_used(label, *operator))
        .map(|(i, (_, operator, value))| {
            let value = match operator {
                MatchOp::Eq | MatchOp::Neq => value.clone(),
                MatchOp::Re | MatchOp::Nre => format!("(?-s)^(?:{value})$"),
            };
            (format!("match_{i}"), value)
        })
        .collect()
}

/// One side of the figures' limits, as a condition and its parameters;
/// nothing where no figure differs from another.
fn bounds(side: Side, levels: &Levels<u32>, reads: &Reads<'_>) -> (String, Vec<(String, String)>) {
    let (name, compared) = match side {
        Side::Start => ("from", ">="),
        Side::Cutoff => ("until", "<"),
    };
    if levels.lists.iter().all(|list| list.values.is_empty()) {
        return (String::new(), Vec::new());
    }
    let in_lines = |tells: Tells| reads.value(&telling(tells));
    let (limit, parameters) = level_of(name, levels, in_lines);
    let condition = format!("{LINE}toUnixTimestamp(ChargePeriodStart) {compared} {limit}");
    (condition, parameters)
}

/// The number that `levels` gives for the figure of a row, and its
/// parameters. `column`: where the row has what a list goes by.
fn level_of(
    name: &str,
    levels: &Levels<u32>,
    column: impl Fn(Tells) -> String,
) -> (String, Vec<(String, String)>) {
    let mut limit = format!("{{{name}_other:UInt32}}");
    let mut parameters = Vec::new();
    let lists = levels.lists.iter().enumerate();
    for (i, list) in lists.clone().rev() {
        if list.values.is_empty() {
            continue;
        }
        let columns: Vec<String> = list.by.iter().map(|tells| column(*tells)).collect();
        let (key, kind) = match columns.as_slice() {
            [column] => (column.clone(), "String"),
            _ => (format!("({})", columns.join(", ")), "Tuple(String, String)"),
        };
        limit = format!(
            "transform({key}, {{{name}_keys_{i}:Array({kind})}}, \
             {{{name}_values_{i}:Array(UInt32)}}, {limit})"
        );
    }
    for (i, list) in lists.filter(|(_, list)| !list.values.is_empty()) {
        let (keys, times): (Vec<String>, Vec<String>) = list
            .values
            .iter()
            .map(|(key, time)| (quoted(key), time.to_string()))
            .unzip();
        parameters.push((format!("{name}_keys_{i}"), format!("[{}]", keys.join(","))));
        let times = format!("[{}]", times.join(","));
        parameters.push((format!("{name}_values_{i}"), times));
    }
    parameters.push((format!("{name}_other"), levels.other.to_string()));
    (limit, parameters)
}

/// A key of a list as the text of an array's element.
fn quoted(key: &[String]) -> String {
    let texts: Vec<String> = key
        .iter()
        .map(|text| format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    match texts.as_slice() {
        [text] => text.clone(),
        _ => format!("({})", texts.join(",")),
    }
}

/// That `value` passes the filter number `i`.
fn condition(operator: MatchOp, value: &str, i: usize) -> String {
    let sent = format!("{{match_{i}:String}}");
    match operator {
        MatchOp::Eq => format!("{value} = {sent}"),
        MatchOp::Neq => format!("{value} != {sent}"),
        MatchOp::Re => format!("match({value}, {sent})"),
        MatchOp::Nre => format!("NOT match({value}, {sent})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::ReportedRow;
    use crate::coverage::testing::{complete, day, four_sources};
    use crate::query::testing::{
        DAY, DECEMBER, Times, as_they_came, planned, single, their_bills, to_ask, two_sources,
    };
    use crate::query::{Asked, BillTables, Next, compile};

    const PLANNED: &str = include_str!("../../tests/files/cost_points.sql");
    const PLANNED_BY_PLAIN_LABEL: &str =
        include_str!("../../tests/files/cost_points_by_plain_label.sql");
    const PLANNED_BY_TAG: &str = include_str!("../../tests/files/cost_points_by_tag.sql");
    const REPORTED: &str = include_str!("../../tests/files/statements.sql");

    fn asked(query: &str, times: Times, tables: &BillTables) -> Asked {
        let (expr, plan) = planned(query, times);
        compile(&to_ask(&expr, &plan, &[]), tables).expect("it is accepted")
    }

    /// The second statement.
    fn costs(query: &str, times: Times, tables: &BillTables, rows: &[ReportedRow]) -> Statement {
        let Ok(Next::Ready(compiled)) = asked(query, times, tables).after_sources(rows.to_vec())
        else {
            panic!("it is not for whole bills");
        };
        compiled.statement().expect("there is one").clone()
    }

    fn texts(parameters: &[(String, String)]) -> Vec<(&str, &str)> {
        parameters
            .iter()
            .map(|(name, value)| (&name[..], &value[..]))
            .collect()
    }

    /// November's costs by provider, of the lines that pass `filters`.
    fn by_provider(filters: &str) -> String {
        format!("sum by (provider) (sum_over_time(costql:effective{filters}[30d]))")
    }

    fn cluster() -> BillTables {
        BillTables {
            cluster: Some("prod".to_owned()),
            lines: "focus_rows_CostAndUsage_dist".to_owned(),
            ..single()
        }
    }

    /// T5 of the first part.
    #[test]
    fn the_text_of_a_question() {
        let single = single();
        let planned = PLANNED.trim_end();
        let of_november = |filters: &str, tables: &BillTables| {
            let times = Times::instant(DECEMBER);
            costs(&by_provider(filters), times, tables, &as_they_came())
        };
        let plain = of_november("", &single);
        assert_eq!(plain.sql, planned);
        let parameters = [
            ("tenant", "t1"),
            ("dataset", "CostAndUsage"),
            ("epoch", "12"),
            ("from", "2026-11-01 00:00:00"),
            ("until", "2026-12-01 00:00:00"),
            ("first_end", "1796083200000"),
            ("step", "1"),
            ("last", "0"),
            ("range", "2592000000"),
            ("reported_from_other", "0"),
            ("reported_until_other", "1"),
            ("series_limit", "10001"),
        ];
        assert_eq!(texts(&plain.parameters), parameters);

        assert_eq!(
            of_november("", &cluster()).sql,
            planned
                .replace(
                    "pulsus.focus_rows_CostAndUsage",
                    "pulsus.focus_rows_CostAndUsage_dist"
                )
                .replace(
                    "pulsus.cost_publications",
                    "clusterAllReplicas('prod', pulsus.cost_publications)"
                )
        );

        // A filter is a line of the text; its value is a parameter.
        let (written, value) = (r"a'b\\.c\td?e{2}f", "a'b\\.c\td?e{2}f");
        let pattern = format!("(?-s)^(?:{value})$");
        let region = "ifNull(RegionId, '')";
        let until = "ChargePeriodStart < {until:DateTime('UTC')}\n            GROUP BY";
        for (filter, line, sent) in [
            ("region=", format!("{region} = {{match_0:String}}"), value),
            ("region!=", format!("{region} != {{match_0:String}}"), value),
            (
                "region=~",
                format!("match({region}, {{match_0:String}})"),
                &pattern,
            ),
            (
                "region!~",
                format!("NOT match({region}, {{match_0:String}})"),
                &pattern,
            ),
            ("cost_kind=", "'money' = {match_0:String}".to_owned(), value),
            (
                "cost_basis!=",
                "'effective' != {match_0:String}".to_owned(),
                value,
            ),
        ] {
            let filtered = of_november(&format!("{{{filter}\"{written}\"}}"), &single);
            let with_line = until.replace('\n', &format!("\n              AND {line}\n"));
            assert_eq!(filtered.sql, planned.replace(until, &with_line), "{line}");
            let of_filter = texts(&filtered.parameters);
            assert_eq!(of_filter[..12], parameters);
            assert_eq!(of_filter[12..], [("match_0", sent)], "{line}");
        }
        let filtered = of_november(r#"{region="a", zone!="b"}"#, &single);
        assert!(filtered.sql.contains(&format!(
            "AND {region} = {{match_0:String}}\n              \
             AND ifNull(AvailabilityZone, '') != {{match_1:String}}\n"
        )));
        assert_eq!(
            texts(&filtered.parameters)[12..],
            [("match_0", "a"), ("match_1", "b")]
        );
    }

    /// T4 of query plan 4: what the labels of tags and names read, each part once.
    #[test]
    fn the_text_of_a_question_by_tag() {
        let team = PLANNED_BY_TAG.trim_end();
        let of_november = |query: &str, tables: &BillTables| {
            costs(query, Times::instant(DECEMBER), tables, &as_they_came())
        };
        let by = |labels: &str, filters: &str| {
            format!("sum by ({labels}) (sum_over_time(costql:effective{filters}[30d]))")
        };
        let by_team = of_november(&by(r#""tag:team""#, ""), &single());
        assert_eq!(by_team.sql, team);
        assert_eq!(texts(&by_team.parameters)[12..], [("tag_0", "team")]);
        assert_eq!(
            of_november(&by(r#""tag:team""#, ""), &cluster()).sql,
            team.replace(
                "pulsus.focus_rows_CostAndUsage",
                "pulsus.focus_rows_CostAndUsage_dist"
            )
            .replace(
                "pulsus.cost_publications",
                "clusterAllReplicas('prod', pulsus.cost_publications)"
            )
        );

        // A name.
        let by_name = of_november(&by("sub_account_name", ""), &single());
        let planned = PLANNED.trim_end();
        assert_eq!(
            by_name.sql,
            planned.replace(
                "ifNull(ServiceProviderName, '')",
                "ifNull(SubAccountName, '')"
            )
        );
        assert_eq!(by_name.parameters.len(), 12);

        // Two keys, one of them in a filter and in the grouping, each read
        // once; of a key with a quote nothing is in the text.
        let two = r#"{"tag:team"!="pay", "tag_state:k'e\\y"!="value", "tag_type:team"="string"}"#;
        let two = of_november(&by(r#""tag:team", "tag_state:k'e\\y""#, two), &single());
        let read_once = |number: usize| {
            let read = format!(
                "JSONExtractRaw(ifNull(Tags, ''), {{tag_{number}:String}}) AS tag_{number}"
            );
            two.sql.matches(&read).count()
        };
        assert_eq!([0, 1, 2].map(read_once), [1, 1, 0]);
        assert_eq!(two.sql.matches("JSONExtractRaw(").count(), 2);
        assert!(!two.sql.contains("k'e"), "{}", two.sql);
        assert!(two.sql.contains(
            "SELECT [tag_value(tag_0), tag_type(tag_0), tag_state(tag_0), tag_state(tag_1), ifNull(BillingCurrency"
        ));
        assert_eq!(
            texts(&two.parameters)[12..],
            [
                ("tag_0", "team"),
                ("tag_1", r"k'e\y"),
                ("match_0", "pay"),
                ("match_1", "value"),
                ("match_2", "string"),
            ]
        );

        // A filter on a text holds for none that is untagged.
        let text = "tag_value(tag_0)";
        for (filter, line) in [
            (
                r#""tag:team"="a""#,
                format!("{text} != '' AND {text} = {{match_0:String}}"),
            ),
            (
                r#""tag:team"!="a""#,
                format!("{text} != '' AND {text} != {{match_0:String}}"),
            ),
            (
                r#""tag:team"=~"a""#,
                format!("{text} != '' AND match({text}, {{match_0:String}})"),
            ),
            (
                r#""tag:team"!~"a""#,
                format!("{text} != '' AND NOT match({text}, {{match_0:String}})"),
            ),
            (
                r#""tag_state:team"!="value""#,
                "tag_state(tag_0) != {match_0:String}".to_owned(),
            ),
        ] {
            let filtered = of_november(&by_provider(&format!("{{{filter}}}")), &single());
            let line = format!("\n              AND {line}\n            GROUP BY");
            assert!(filtered.sql.contains(&line), "{}", filtered.sql);
        }
    }

    /// T3 of query plan 8.
    #[test]
    fn the_text_of_a_question_by_plain_label() {
        let of_november = |query: &str, tables: &BillTables| {
            costs(query, Times::instant(DECEMBER), tables, &as_they_came())
        };
        let by = |labels: &str, filters: &str| {
            format!("sum by ({labels}) (sum_over_time(costql:effective{filters}[30d]))")
        };
        let planned = PLANNED_BY_PLAIN_LABEL.trim_end();
        let by_team = of_november(&by("team", ""), &single());
        assert_eq!(by_team.sql, planned);
        assert_eq!(texts(&by_team.parameters)[12..], [("plain_0", "team")]);
        let on_cluster = of_november(&by("team", ""), &cluster()).sql;
        let by_tag = |tables: &BillTables| of_november(&by(r#""tag:team""#, ""), tables).sql;
        let (_, after) = planned.split_once(" AS labels,").expect("the labels");
        let single_tail = by_tag(&single());
        assert!(single_tail.ends_with(after), "{single_tail}");
        let (_, after) = on_cluster.split_once(" AS labels,").expect("the labels");
        assert!(by_tag(&cluster()).ends_with(after));

        // Each part once, by the order in which the query names the labels.
        let two = of_november(&by(r#"team, env, "tag:Team""#, r#"{team="x"}"#), &single());
        let count = |text: &str| two.sql.matches(text).count();
        for (text, times) in [
            (" AS fold", 1),
            (" AS plain_text_0", 1),
            (" AS plain_text_1", 1),
            (" AS plain_text_2", 0),
            (" AS tag_0", 1),
            (" AS tag_value", 1),
            (" AS label_of", 0),
        ] {
            assert_eq!(count(text), times, "{text}");
        }
        let labels = "SELECT [tag_value(tag_0), tag_type(tag_0), tag_state(tag_0), plain_0, \
                      plain_1, ifNull(BillingCurrency";
        assert!(two.sql.contains(labels), "{}", two.sql);
        assert_eq!(
            texts(&two.parameters)[12..],
            [
                ("tag_0", "Team"),
                ("plain_0", "team"),
                ("plain_1", "env"),
                ("match_0", "x"),
            ]
        );
        let reads_team = [by("team", ""), by("provider", r#"{team="x"}"#)];
        for query in reads_team {
            assert!(!of_november(&query, &single()).sql.contains("team"));
        }

        // A charge always has a value, so a filter needs nothing beside it.
        for (filter, condition) in [
            (r#"team="a""#, "plain_0 = {match_0:String}"),
            (r#"team!="a""#, "plain_0 != {match_0:String}"),
            (r#"team=~"a""#, "match(plain_0, {match_0:String})"),
            (r#"team!~"a""#, "NOT match(plain_0, {match_0:String})"),
        ] {
            let filtered = of_november(&by("provider", &format!("{{{filter}}}")), &single());
            let line = format!("\n              AND {condition}\n");
            assert!(filtered.sql.contains(&line), "{filter}: {}", filtered.sql);
        }

        let invoice = of_bills(
            "sum by (team) (sum_over_time(costql:invoice[30d]))",
            &single(),
        );
        let labels = "SELECT [plain_0, ifNull(BillingCurrency, '')";
        assert!(invoice.sql.contains(labels), "{}", invoice.sql);
        assert!(texts(&invoice.parameters).contains(&("plain_0", "team")));
    }

    /// T9: how far each source has reported.
    #[test]
    fn the_text_about_the_sources() {
        let reported = REPORTED.split("-- stmt: sources_reported\n").nth(1);
        let reported = reported.and_then(|rest| rest.split("\n\n-- stmt: ").next());
        let reported = reported.expect("the file has it");
        let in_plan = |accounts: &str, patterns: &str, on_all_servers: &dyn Fn(&str) -> String| {
            let mut text = reported
                .replace("{accounts}", accounts)
                .replace("{patterns}", patterns);
            for table in ["cost_sources", "cost_manifests", "cost_publications"] {
                let reached = on_all_servers(table);
                text = text.replace(&format!("{{all_servers:{table}}}"), &reached);
            }
            text
        };
        let here = |table: &str| format!("pulsus.{table}");
        let everywhere = |table: &str| format!("clusterAllReplicas('prod', pulsus.{table})");
        let sent = [
            ("tenant", "t1"),
            ("dataset", "CostAndUsage"),
            ("database", "pulsus"),
        ];
        let compiles = |i: u32| format!(" AND ignore(match('', {{match_{i}:String}})) = 0");
        let (text, pattern) = ("B", "(?-s)^(?:B.*)$");
        for (tables, on_all_servers) in [
            (single(), &here as &dyn Fn(&str) -> String),
            (cluster(), &everywhere),
        ] {
            for (filters, accounts, patterns, values) in [
                ("", "", String::new(), None),
                (
                    r#"{billing_account="B"}"#,
                    " AND account = {match_0:String}",
                    String::new(),
                    Some(("match_0", text)),
                ),
                (
                    r#"{billing_account!="B"}"#,
                    " AND account != {match_0:String}",
                    String::new(),
                    Some(("match_0", text)),
                ),
                (
                    r#"{billing_account=~"B.*"}"#,
                    " AND match(account, {match_0:String})",
                    compiles(0),
                    Some(("match_0", pattern)),
                ),
                (
                    r#"{billing_account!~"B.*"}"#,
                    " AND NOT match(account, {match_0:String})",
                    compiles(0),
                    Some(("match_0", pattern)),
                ),
                // The number is the filter's in the second statement.
                (
                    r#"{provider="P", billing_account!="B"}"#,
                    " AND account != {match_1:String}",
                    String::new(),
                    Some(("match_1", text)),
                ),
                (
                    r#"{zone="a", region=~"B.*"}"#,
                    "",
                    compiles(1),
                    Some(("match_1", pattern)),
                ),
            ] {
                let asked = asked(&by_provider(filters), Times::instant(DECEMBER), &tables);
                let statement = asked.sources();
                let text = in_plan(accounts, &patterns, on_all_servers);
                assert_eq!(statement.sql, text, "{filters}");
                let expected: Vec<_> = sent.into_iter().chain(values).collect();
                assert_eq!(texts(&statement.parameters), expected, "{filters}");
            }
        }
    }

    /// The costs since 30 November, asked on 3 December at 12:00.
    fn at_noon(grouping: &str, rows: &[ReportedRow]) -> Statement {
        let noon = Times::instant(DECEMBER + 2 * DAY + DAY / 2);
        let query = format!("sum{grouping} (sum_over_time(costql:effective[84h]))");
        costs(&query, noon, &single(), rows)
    }

    /// The lines of a statement's limits.
    fn bounds_of(statement: &Statement) -> Vec<&str> {
        let lines = statement.sql.lines().map(str::trim_start);
        let begins = "AND toUnixTimestamp(ChargePeriodStart) ";
        lines.filter_map(|line| line.strip_prefix(begins)).collect()
    }

    /// The parameters of its limits.
    fn limits_of(statement: &Statement) -> Vec<(&str, &str)> {
        let mut parameters = texts(&statement.parameters);
        parameters.retain(|(name, _)| name.starts_with("from") || name.starts_with("until"));
        parameters
    }

    /// T9: where the figures differ.
    #[test]
    fn the_limits_of_the_figures() {
        let by_account = at_noon(" by (billing_account)", &four_sources());
        assert_eq!(
            bounds_of(&by_account),
            [
                "< transform(ifNull(BillingAccountId, ''), {until_keys_0:Array(String)}, \
                 {until_values_0:Array(UInt32)}, {until_other:UInt32})"
            ]
        );
        assert_eq!(
            texts(&by_account.parameters),
            [
                ("tenant", "t1"),
                ("dataset", "CostAndUsage"),
                ("epoch", "69"),
                ("from", "2026-11-30 00:00:00"),
                ("until", "2026-12-03 12:00:00"),
                ("first_end", "1796299200000"),
                ("step", "1"),
                ("last", "0"),
                ("range", "302400000"),
                ("reported_from_other", "0"),
                ("reported_until_other", "1"),
                ("until_keys_0", "['A','C']"),
                ("until_values_0", "[1796198400,1796299200]"),
                ("until_other", "1796169600"),
                ("series_limit", "10001"),
            ]
        );

        // One figure, and a span in which all are complete.
        let one = at_noon("", &four_sources());
        assert_eq!(bounds_of(&one), [""; 0]);
        let expected = [
            ("from", "2026-11-30 00:00:00"),
            ("until", "2026-12-02 00:00:00"),
        ];
        assert_eq!(limits_of(&one), expected);
        let query = "sum by (billing_account) (sum_over_time(costql:effective[1d]))";
        let november = Times::instant(DECEMBER);
        let early = costs(query, november, &single(), &four_sources());
        assert_eq!(bounds_of(&early), [""; 0]);

        // The starts alone.
        let rows = [
            complete("x", "A", "P", [day(29, 0), day(40, 0)]),
            complete("y", "B", "P", [day(31, 0), day(40, 0)]),
        ];
        let starts = at_noon(" by (billing_account)", &rows);
        assert_eq!(
            bounds_of(&starts),
            [
                ">= transform(ifNull(BillingAccountId, ''), {from_keys_0:Array(String)}, \
                 {from_values_0:Array(UInt32)}, {from_other:UInt32})"
            ]
        );
        assert_eq!(
            limits_of(&starts),
            [
                ("from", "2026-11-30 00:00:00"),
                ("until", "2026-12-03 12:00:00"),
                ("from_keys_0", "['B']"),
                ("from_values_0", "[1796083200]"),
                ("from_other", "1795996800"),
            ]
        );
    }

    /// A chart whose windows overlap shows the whole ones alone, which each
    /// account has up to its own cutoff.
    #[test]
    fn the_windows_that_are_reported() {
        let hour = DAY / 24;
        let chart = Times::chart(DECEMBER, DECEMBER + 5 * DAY, 4 * hour);
        let of_range = |range: &str| {
            let query = format!("sum by (billing_account) (sum_over_time(costql:list[{range}]))");
            costs(&query, chart, &single(), &four_sources())
        };
        let reported = |statement: &Statement| -> (String, Vec<(String, String)>) {
            let first_line = statement.sql.lines().next().unwrap_or_default();
            let parameters = statement.parameters.iter();
            let of_windows = parameters.filter(|(name, _)| name.starts_with("reported"));
            (first_line.to_owned(), of_windows.cloned().collect())
        };
        let owned = |sent: &[(&str, &str)]| -> Vec<(String, String)> {
            let sent = sent.iter();
            sent.map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect()
        };
        // A is complete to 2 December 08:00, B to 00:00, C's count as they
        // came.
        let until = "transform(labels[1], {reported_until_keys_0:Array(String)}, \
                     {reported_until_values_0:Array(UInt32)}, {reported_until_other:UInt32})";
        assert_eq!(
            reported(&of_range("2d")),
            (
                format!(
                    "WITH point >= {{reported_from_other:UInt32}} AND point < {until} AS is_reported"
                ),
                owned(&[
                    ("reported_from_other", "0"),
                    ("reported_until_keys_0", "['A','C']"),
                    ("reported_until_values_0", "[9,31]"),
                    ("reported_until_other", "7"),
                ])
            )
        );
        // Where they do not overlap, one that is not whole is shown in part.
        let apart = of_range("4h");
        let all = owned(&[("reported_from_other", "0"), ("reported_until_other", "31")]);
        assert_eq!(reported(&apart).1, all);
    }

    /// T9: both sides by pairs, of the starts' two lists one empty, and a
    /// text that has to be quoted.
    #[test]
    fn the_limits_of_pairs() {
        let account = r"o'x\";
        let rows = [
            complete("x", account, "P", [day(30, 0), day(31, 0)]),
            complete("y", account, "Q", [day(30, 0), day(32, 0)]),
            complete("z", "B", "P", [day(31, 0), day(31, 1)]),
        ];
        let both = at_noon(" by (billing_account, provider)", &rows);
        assert_eq!(
            bounds_of(&both),
            [
                ">= transform(ifNull(BillingAccountId, ''), {from_keys_1:Array(String)}, \
                 {from_values_1:Array(UInt32)}, {from_other:UInt32})",
                "< transform((ifNull(BillingAccountId, ''), ifNull(ServiceProviderName, '')), \
                 {until_keys_0:Array(Tuple(String, String))}, {until_values_0:Array(UInt32)}, \
                 transform(ifNull(BillingAccountId, ''), {until_keys_1:Array(String)}, \
                 {until_values_1:Array(UInt32)}, {until_other:UInt32}))",
            ]
        );
        assert_eq!(
            limits_of(&both),
            [
                ("from", "2026-11-30 00:00:00"),
                ("until", "2026-12-02 00:00:00"),
                ("from_keys_1", "['B']"),
                ("from_values_1", "[1796083200]"),
                ("from_other", "1795996800"),
                ("until_keys_0", r"[('o\'x\\','Q')]"),
                ("until_values_0", "[1796169600]"),
                ("until_keys_1", "['B']"),
                ("until_values_1", "[1796086800]"),
                ("until_other", "1796083200"),
            ]
        );
        let by_account = at_noon(" by (billing_account)", &rows[1..]);
        assert!(limits_of(&by_account).contains(&("until_keys_0", r"['o\'x\\']")));
    }

    /// The third statement of a query for whole bills, from 1 October to
    /// 10 December, 12:00.
    fn of_bills(query: &str, tables: &BillTables) -> Statement {
        let noon = Times::instant(DECEMBER + 9 * DAY + DAY / 2);
        let question = match asked(query, noon, tables).after_sources(two_sources()) {
            Ok(Next::Bills(question)) => question,
            other => panic!("{other:?}"),
        };
        let compiled = question.compiled(their_bills()).expect("it reads");
        compiled.statement().expect("there is one").clone()
    }

    /// T4: whole bills.
    #[test]
    fn the_text_about_whole_bills() {
        let planned = include_str!("../../tests/files/bill_points.sql").trim_end();
        let by_month = "sum by (billing_month) (sum_over_time(costql:invoice[1692h]))";
        let statement = of_bills(by_month, &single());
        assert_eq!(statement.sql, planned);
        let parameters = [
            ("tenant", "t1"),
            ("dataset", "CostAndUsage"),
            ("epoch", "12"),
            ("from", "2026-10-01 00:00:00"),
            ("until", "2027-01-01 08:00:00"),
            (
                "periods",
                "[(1790812800,1793491200),(1790838000,1793516400),(1793491200,1796083200),\
                 (1793516400,1796112000),(1796083200,1798761600),(1796112000,1798790400)]",
            ),
            (
                "months",
                "['2026-10','2026-10','2026-11','2026-11','2026-12','2026-12']",
            ),
            ("series_limit", "10001"),
        ];
        assert_eq!(texts(&statement.parameters), parameters);

        assert_eq!(
            of_bills(by_month, &cluster()).sql,
            planned
                .replace(
                    "pulsus.focus_rows_CostAndUsage",
                    "pulsus.focus_rows_CostAndUsage_dist"
                )
                .replace(
                    "pulsus.cost_publications",
                    "clusterAllReplicas('prod', pulsus.cost_publications)"
                )
        );

        // A filter, and no month.
        let filtered = r#"sum(sum_over_time(costql:invoice{region="a"}[1692h]))"#;
        let filtered = of_bills(filtered, &single());
        let month = planned.find(", transform(").expect("the month");
        let after = planned.find("] AS labels").expect("the labels");
        let end = "\n      GROUP BY labels)";
        let line = "\n        AND ifNull(RegionId, '') = {match_0:String}";
        assert_eq!(
            filtered.sql,
            [&planned[..month], &planned[after..]]
                .concat()
                .replace(end, &format!("{line}{end}"))
        );
        let sent = texts(&filtered.parameters);
        let names: Vec<&str> = sent.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names[5..],
            ["periods", "series_limit", "match_0"],
            "{sent:?}"
        );

        // By a tag.
        let by_team = r#"sum by ("tag:team") (sum_over_time(costql:invoice[1692h]))"#;
        let by_team = of_bills(by_team, &single());
        let parts = PLANNED_BY_TAG
            .split(" AS start_ms,\n                 ")
            .nth(1);
        let parts = parts.and_then(|rest| rest.split("\n            SELECT [").next());
        let parts = parts.expect("the parts");
        let without_month = [&planned[..month], &planned[after..]].concat();
        let labels = "SELECT [tag_value(tag_0), tag_type(tag_0), tag_state(tag_0), ";
        assert_eq!(
            by_team.sql,
            without_month.replace("SELECT [", &format!("WITH {parts}\n            {labels}"))
        );
        assert!(texts(&by_team.parameters).contains(&("tag_0", "team")));
    }

    /// T4: which bills there are.
    #[test]
    fn the_text_about_the_bills() {
        let query = "sum(sum_over_time(costql:invoice{region=\"a\"}[30d]))";
        let asked = asked(query, Times::instant(DECEMBER), &single());
        let Ok(Next::Bills(question)) = asked.after_sources(two_sources()) else {
            panic!("it is for whole bills");
        };
        let statement = question.statement();
        let reported = REPORTED.split("-- stmt: bills_reported\n").nth(1);
        let reported = reported.and_then(|rest| rest.split("\n\n-- stmt: ").next());
        let reported = reported.expect("the file has it");
        let here = reported.replace(
            "{all_servers:cost_publications}",
            "pulsus.cost_publications",
        );
        assert_eq!(statement.sql, here);
        assert_eq!(
            texts(&statement.parameters),
            [
                ("tenant", "t1"),
                ("dataset", "CostAndUsage"),
                ("epoch", "12"),
                ("from", "2026-11-01 00:00:00"),
                ("until", "2026-12-01 00:00:00"),
            ]
        );
    }
}
