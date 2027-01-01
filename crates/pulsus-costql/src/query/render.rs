//! A question's statement: its text and its parameters.

use pulsus_model::MatchOp;

use super::Asking;
use super::question::Question;
use super::registry::{CostName, Label, Source};
use crate::catalogue::{DateBasis, Span, published_batches};
use crate::focus::Dataset;

/// What is sent: no value that came with a request stands in `sql`.
#[derive(Debug, PartialEq, Eq)]
pub struct Statement {
    pub sql: String,
    pub parameters: Vec<(String, String)>,
}

const COST_POINTS: &str = "\
SELECT labels, groupArray((point, toString(assumeNotNull(amount)))) AS points
FROM (SELECT labels, arrayJoin(range(first_point, last_point + 1)) AS point, sum(part_amount) AS amount
      FROM (WITH toUnixTimestamp(ChargePeriodStart) * 1000 AS start_ms
            SELECT [{labels}] AS labels,
                   toUInt32(if(start_ms < {first_end:Int64}, 0, intDiv(start_ms - {first_end:Int64}, {step:Int64}) + 1)) AS first_point,
                   toUInt32(least({last:Int64}, intDiv(start_ms + {range:Int64} - {first_end:Int64}, {step:Int64}))) AS last_point,
                   sum(toDecimal256({amount}, 12)) AS part_amount
            FROM {lines}
            WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches})
              AND ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}{matchers}
            GROUP BY labels, first_point, last_point)
      GROUP BY labels, point)
GROUP BY labels
LIMIT {series_limit:UInt64}";

pub fn statement(question: &Question, asking: &Asking<'_>) -> Statement {
    let Question {
        amount,
        labels,
        filters,
        grid,
    } = question;
    let bills = asking.tables;
    let (from, until) = grid.span();
    let span = Span {
        tenant: asking.tenant,
        dataset: Dataset::CostAndUsage.name(),
        from,
        until,
    };
    let batches = published_batches(&bills.catalogue(), DateBasis::Charges, &span);

    let labels: Vec<String> = labels
        .iter()
        .map(|label| expression(label, amount))
        .collect();
    let matchers: String = filters
        .iter()
        .enumerate()
        .map(|(i, (label, operator, _))| {
            let condition = condition(*operator, &expression(label, amount), i);
            format!("\n              AND {condition}")
        })
        .collect();
    let sql = COST_POINTS
        .replace("{labels}", &labels.join(", "))
        .replace("{amount}", amount.column)
        .replace("{lines}", &format!("{}.{}", bills.database, bills.lines))
        .replace("{published_batches}", &batches.sql)
        .replace("{matchers}", &matchers);

    let numbers = [
        ("first_end", grid.first_end.to_string()),
        ("step", grid.step.to_string()),
        ("last", grid.last.to_string()),
        ("range", grid.range.to_string()),
        // One more than may be, which says that there are too many.
        ("series_limit", (bills.most_series + 1).to_string()),
    ];
    let values = filters.iter().enumerate().map(|(i, (_, operator, value))| {
        let value = match operator {
            MatchOp::Eq | MatchOp::Neq => value.clone(),
            MatchOp::Re | MatchOp::Nre => format!("(?-s)^(?:{value})$"),
        };
        (format!("match_{i}"), value)
    });
    Statement {
        sql,
        parameters: batches
            .parameters
            .into_iter()
            .chain(numbers)
            .map(|(name, value)| (name.to_owned(), value))
            .chain(values)
            .collect(),
    }
}

/// A label's value in the statement: the empty text where a line has none.
fn expression(label: &Label, amount: &CostName) -> String {
    match label.source {
        Source::Column(column) => format!("ifNull({column}, '')"),
        _ => format!("'{}'", label.fixed(amount).unwrap_or_default()),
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
    use crate::query::BillTables;
    use crate::query::grid::{Grid, Stamps};
    use crate::query::registry::{LABELS, NAMES};
    use crate::query::testing::{DAY, DECEMBER, asking, single};

    fn labels(names: &[&str]) -> Vec<&'static Label> {
        let named = |label: &&Label| names.contains(&label.name);
        LABELS.iter().filter(named).collect()
    }

    /// The first query of the plan, with `filters` added.
    fn by_provider(filters: &[(&str, MatchOp, &str)]) -> Question {
        let filters = filters.iter().map(|(name, operator, value)| {
            let label = labels(&[name]).first().copied();
            (label.expect("a label"), *operator, (*value).to_owned())
        });
        Question {
            amount: NAMES.last().expect("there are names"),
            labels: labels(&["provider", "currency", "billing_currency"]),
            filters: filters.collect(),
            grid: Grid {
                first_end: DECEMBER,
                step: 1,
                last: 0,
                range: 30 * DAY,
                stamps: Stamps {
                    first: DECEMBER,
                    step: 1,
                    last: 0,
                    of_one_window: false,
                },
            },
        }
    }

    const PLANNED: &str = include_str!("../../tests/files/cost_points.sql");

    /// T5.
    #[test]
    fn the_text_of_a_question() {
        let single = single();
        let planned = PLANNED.trim_end();
        let statement_of =
            |question: &Question, tables: &BillTables| super::statement(question, &asking(tables));
        let plain = statement_of(&by_provider(&[]), &single);
        assert_eq!(plain.sql, planned);
        let parameters = [
            ("tenant", "t1"),
            ("dataset", "CostAndUsage"),
            ("from", "2026-11-01 00:00:00"),
            ("until", "2026-12-01 00:00:00"),
            ("first_end", "1796083200000"),
            ("step", "1"),
            ("last", "0"),
            ("range", "2592000000"),
            ("series_limit", "10001"),
        ]
        .map(|(name, value)| (name.to_owned(), value.to_owned()));
        assert_eq!(plain.parameters, parameters);

        let cluster = BillTables {
            cluster: Some("prod".to_owned()),
            lines: "focus_rows_CostAndUsage_dist".to_owned(),
            ..single.clone()
        };
        assert_eq!(
            statement_of(&by_provider(&[]), &cluster).sql,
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
        let value = "a'b\\c\td?e{f";
        let region = "ifNull(RegionId, '')";
        let until = "ChargePeriodStart < {until:DateTime('UTC')}\n            GROUP BY";
        for (label, operator, line, sent) in [
            (
                "region",
                MatchOp::Eq,
                format!("{region} = {{match_0:String}}"),
                value.to_owned(),
            ),
            (
                "region",
                MatchOp::Neq,
                format!("{region} != {{match_0:String}}"),
                value.to_owned(),
            ),
            (
                "region",
                MatchOp::Re,
                format!("match({region}, {{match_0:String}})"),
                format!("(?-s)^(?:{value})$"),
            ),
            (
                "region",
                MatchOp::Nre,
                format!("NOT match({region}, {{match_0:String}})"),
                format!("(?-s)^(?:{value})$"),
            ),
            (
                "cost_kind",
                MatchOp::Eq,
                "'money' = {match_0:String}".to_owned(),
                value.to_owned(),
            ),
            (
                "cost_basis",
                MatchOp::Neq,
                "'effective' != {match_0:String}".to_owned(),
                value.to_owned(),
            ),
        ] {
            let filtered = statement_of(&by_provider(&[(label, operator, value)]), &single);
            let with_line = until.replace("\n", &format!("\n              AND {line}\n"));
            assert_eq!(filtered.sql, planned.replace(until, &with_line), "{line}");
            assert_eq!(filtered.parameters[..9], parameters);
            assert_eq!(
                filtered.parameters[9..],
                [("match_0".to_owned(), sent)],
                "{line}"
            );
        }
        let two = [("region", MatchOp::Eq, "a"), ("zone", MatchOp::Neq, "b")];
        let filtered = statement_of(&by_provider(&two), &single);
        assert!(filtered.sql.contains(&format!(
            "AND {region} = {{match_0:String}}\n              \
             AND ifNull(AvailabilityZone, '') != {{match_1:String}}\n"
        )));
        assert_eq!(
            filtered.parameters[9..],
            [("match_0", "a"), ("match_1", "b")]
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
        );
    }
}
