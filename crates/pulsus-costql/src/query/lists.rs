//! What a picker shows of the published charges: the keys of their tags, the
//! values of a label, and their groups.

use pulsus_language::error::LanguageError;
use pulsus_language::lists::{self, ListRead, Listed, ListedLabels, Picked};
use pulsus_language::statement::Statement;

use super::registry::{Amount, COST, NamedLabel, Source, Value};
use super::render::{Reads, conditions, named, values_sent};
use super::tags::TagPart;
use super::{Asking, tags};
use crate::catalogue::{DateBasis, Span, published_batches};
use crate::focus::Dataset;

const COST_LISTS: &str = "\
SELECT entry
FROM ({reads}SELECT arrayFilter(pair -> pair.2 != '', [{pairs}]) AS entry
      FROM {lines}
      WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches})
        AND {in_range}{matchers}
      GROUP BY entry)
WHERE notEmpty(entry)
ORDER BY entry
LIMIT {list_limit:UInt64}";

/// The lines of a list's time, by what the time range picks of a name.
const fn in_range(dates: DateBasis) -> &'static str {
    match dates {
        DateBasis::Charges => {
            "ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}"
        }
        DateBasis::Bills => {
            "BillingPeriodStart < {until:DateTime('UTC')} AND BillingPeriodEnd > {from:DateTime('UTC')}"
        }
    }
}

/// The read of one name's list, or why it is refused; `None` if it gives
/// nothing.
pub fn list(picked: &Picked<'_>, asking: &Asking<'_>) -> Result<Option<ListRead>, LanguageError> {
    let listed = lists::read(picked, &COST)?;
    Ok(listed.map(|listed| list_read(&listed, asking)))
}

fn list_read(listed: &Listed<'_, Amount, Value>, asking: &Asking<'_>) -> ListRead {
    let Listed { name, filters, .. } = listed;
    let tables = asking.tables;
    let most_entries = usize::try_from(tables.most_series).unwrap_or(usize::MAX);
    let values = |labels: &[NamedLabel]| {
        let reads = Reads::new(listed.amount, labels, filters);
        let values: Vec<String> = labels.iter().map(|label| reads.value(label)).collect();
        lists_of(listed, asking, &reads, &values, most_entries)
    };
    let read = |statement: Statement, names: Vec<String>| ListRead {
        statement,
        most_rows_read: tables.most_rows_read,
        most_entries,
        names,
        beside: Vec::new(),
        own: Vec::new(),
        alone: None,
    };
    match &listed.what {
        ListedLabels::Keys => ListRead {
            own: name.own_labels(),
            ..read(
                lists_of(
                    listed,
                    asking,
                    &Reads::new(listed.amount, &[], filters).with_keys(),
                    &[tags::EACH_KEY.to_owned()],
                    most_entries,
                ),
                Vec::new(),
            )
        },
        ListedLabels::One(label) => ListRead {
            alone: (label.label.value.source == Source::Tag(TagPart::Plain))
                .then_some(tags::UNTAGGED),
            ..read(values(std::slice::from_ref(label)), Vec::new())
        },
        ListedLabels::OfSeries(labels) => ListRead {
            beside: vec![("__name__".to_owned(), name.name.to_owned())],
            ..read(
                values(labels),
                labels.iter().map(|label| label.name.clone()).collect(),
            )
        },
    }
}

/// The statement whose rows have a pair for each of `values` that is not
/// empty, by its number from 1.
fn lists_of(
    listed: &Listed<'_, Amount, Value>,
    asking: &Asking<'_>,
    reads: &Reads<'_>,
    values: &[String],
    most_entries: usize,
) -> Statement {
    let (tables, dates) = (asking.tables, listed.amount.dates);
    let (from, until) = listed.picked.span();
    let span = Span {
        tenant: asking.tenant,
        dataset: Dataset::CostAndUsage.name(),
        from,
        until,
        // The newest bills.
        epoch: u64::MAX,
    };
    let batches = published_batches(&tables.catalogue(), dates, &span);
    let pairs = values.iter().zip(1..);
    let pairs: Vec<String> = pairs
        .map(|(value, number)| format!("({number}, {value})"))
        .collect();
    let matchers = conditions(&listed.filters, "\n        AND ", |named| {
        Some(reads.value(named))
    });
    let sql = COST_LISTS
        .replace("{reads}", &reads.before_select())
        .replace("{pairs}", &pairs.join(", "))
        .replace("{lines}", &format!("{}.{}", tables.database, tables.lines))
        .replace("{published_batches}", &batches.sql)
        .replace("{in_range}", in_range(dates))
        .replace("{matchers}", &matchers);
    let limit = listed.picked.list_limit(most_entries).to_string();
    Statement {
        sql,
        parameters: named(batches.parameters)
            .chain(named([("list_limit", limit)]))
            .chain(reads.parameters())
            .chain(values_sent(&listed.filters, |_, _| true))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use pulsus_language::lists::Wanted;
    use pulsus_model::{LabelMatcher, MatchOp};

    use super::*;
    use crate::query::BillTables;
    use crate::query::testing::{DAY, DECEMBER, single};

    const OF_KEYS: &str = include_str!("../../tests/files/cost_list_of_keys.sql");

    const NOVEMBER: Picked<'static> = Picked {
        name: "costql:effective",
        filters: &[],
        wanted: Wanted::Labels,
        from: DECEMBER - 30 * DAY,
        until: DECEMBER,
        at_most: None,
        parameters: &[],
    };

    fn list_in(picked: &Picked<'_>, tables: &BillTables) -> Option<ListRead> {
        let asking = Asking {
            tenant: "t1",
            tables,
            asked_at: 0,
        };
        list(picked, &asking).expect("it is not refused")
    }

    fn listed(picked: &Picked<'_>) -> ListRead {
        list_in(picked, &single()).expect("it reads something")
    }

    fn filter(key: &str, op: MatchOp, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_owned(),
            op,
            value: value.to_owned(),
        }
    }

    /// The pairs of a list, and its parameters behind those of its time.
    fn parts(read: &ListRead) -> (&str, Vec<(&str, &str)>) {
        let sql = &read.statement.sql;
        let (_, pairs) = sql.split_once("pair.2 != '', [").expect("there are pairs");
        let (pairs, _) = pairs.split_once("]) AS entry\n").expect("they end");
        let parameters = read.statement.parameters.iter().skip(6);
        let parameters = parameters.map(|(name, value)| (&name[..], &value[..]));
        (pairs, parameters.collect())
    }

    /// T2 of query plan 5.
    #[test]
    fn the_text_of_a_list() {
        let keys = OF_KEYS.trim_end();
        let read = listed(&NOVEMBER);
        assert_eq!(read.statement.sql, keys);
        let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
        assert_eq!(
            read.statement.parameters,
            [
                pair("tenant", "t1"),
                pair("dataset", "CostAndUsage"),
                pair("epoch", "18446744073709551615"),
                pair("from", "2026-10-31 00:00:00"),
                pair("until", "2026-12-01 00:00:00"),
                pair("list_limit", "10001"),
            ]
        );
        assert_eq!(read.most_rows_read, 1_000_000_000);
        assert_eq!(read.own.len(), 29);

        let cluster = BillTables {
            cluster: Some("prod".to_owned()),
            lines: "focus_rows_CostAndUsage_dist".to_owned(),
            ..single()
        };
        let on_cluster = list_in(&NOVEMBER, &cluster).expect("it reads something");
        let lines = "pulsus.focus_rows_CostAndUsage_dist";
        let expected = keys.replace("pulsus.focus_rows_CostAndUsage", lines);
        let publications = "clusterAllReplicas('prod', pulsus.cost_publications)";
        let expected = expected.replace("pulsus.cost_publications", publications);
        assert_eq!(on_cluster.statement.sql, expected);

        let values = |name: &'static str, label: &'static str| Picked {
            name,
            wanted: Wanted::Values(label),
            ..NOVEMBER
        };
        let providers = listed(&values("costql:effective", "provider"));
        let (_, lines) = keys.split_once("]) AS entry").expect("the pairs");
        let first = "SELECT entry\nFROM (SELECT arrayFilter(pair -> pair.2 != '', [(1, \
                     ifNull(ServiceProviderName, ''))]) AS entry";
        assert_eq!(providers.statement.sql, format!("{first}{lines}"));
        assert_eq!(providers.alone, None);
        assert_eq!(providers, listed(&values("costql:billed", "provider")));
        for (name, basis) in [
            ("costql:effective", "(1, 'effective')"),
            ("costql:billed", "(1, 'billed')"),
        ] {
            assert_eq!(parts(&listed(&values(name, "cost_basis"))).0, basis);
        }
        let owners = listed(&values("costql:effective", "tag:owner"));
        assert_eq!(
            parts(&owners),
            ("(1, tag_value(tag_0))", vec![("tag_0", "owner")])
        );
        assert!(!owners.statement.sql.contains("owner"));
        assert_eq!(owners.alone, None);
        let teams = listed(&values("costql:effective", "team"));
        assert_eq!(parts(&teams), ("(1, plain_0)", vec![("plain_0", "team")]));
        assert_eq!(teams.alone, Some("(untagged)"));
        let begins = "\nFROM (WITH raw -> ";
        assert!(teams.statement.sql.contains(begins));

        let team = [filter("tag:team", MatchOp::Re, "pay|data")];
        let series = listed(&Picked {
            filters: &team,
            wanted: Wanted::Series,
            ..NOVEMBER
        });
        let expected = "(1, ifNull(BillingAccountId, '')), (2, ifNull(BillingCurrency, '')), \
                        (3, ifNull(ChargeCategory, '')), (4, ifNull(ServiceName, '')), \
                        (5, 'effective'), (6, 'money'), (7, 'provider'), \
                        (8, ifNull(BillingCurrency, '')), (9, ifNull(ServiceProviderName, '')), \
                        (10, ifNull(RegionId, '')), (11, ifNull(ResourceId, '')), \
                        (12, ifNull(ServiceCategory, '')), (13, ifNull(SubAccountId, '')), \
                        (14, tag_value(tag_0)), (15, tag_state(tag_0)), (16, tag_type(tag_0))";
        let sent = vec![("tag_0", "team"), ("match_0", "(?-s)^(?:pay|data)$")];
        assert_eq!(parts(&series), (expected, sent));
        let condition = "\n        AND tag_value(tag_0) != '' AND \
                         match(tag_value(tag_0), {match_0:String})\n      GROUP BY entry)";
        let sql = &series.statement.sql;
        assert!(sql.contains(condition), "{sql}");
        assert!(sql.contains("\nFROM (WITH raw -> "), "{sql}");

        let invoice = listed(&values("costql:invoice", "provider")).statement.sql;
        let by_bill = "\n        AND BillingPeriodStart < {until:DateTime('UTC')} AND \
                       BillingPeriodEnd > {from:DateTime('UTC')}\n";
        assert!(invoice.contains(by_bill), "{invoice}");
        assert!(invoice.contains("billed_from < {until:DateTime('UTC')}"));

        let limited = |at_most: Option<usize>| {
            let read = listed(&Picked {
                at_most,
                ..NOVEMBER
            });
            read.statement.parameters[5].1.clone()
        };
        assert_eq!(limited(Some(5)), "6");
        assert_eq!(limited(Some(20_000)), "10001");

        let nothing = |picked: &Picked<'_>| list_in(picked, &single()).is_none();
        for label in ["billing_month", "Job"] {
            assert!(nothing(&values("costql:effective", label)), "{label}");
            let filters = [filter(label, MatchOp::Eq, "x")];
            let filtered = Picked {
                filters: &filters,
                ..NOVEMBER
            };
            assert!(nothing(&filtered), "{label}");
        }
        let parameters = [pair("cost_x", "1")];
        let refused = Picked {
            parameters: &parameters,
            ..values("costql:effective", "Job")
        };
        let asking = Asking {
            tenant: "t1",
            tables: &single(),
            asked_at: 0,
        };
        let refused = list(&refused, &asking).expect_err("it is refused");
        let message = "INVALID_CONTEXT: cost_x is not a parameter of this server";
        assert_eq!(refused.to_string(), message);
    }

    /// T3 of query plan 5.
    #[test]
    fn rows_into_entries() {
        let row = |pairs: &[(u8, &str)]| -> Vec<(u8, String)> {
            let pairs = pairs.iter();
            pairs
                .map(|(number, text)| (*number, (*text).to_owned()))
                .collect()
        };
        let set = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            let pairs = pairs.iter();
            let owned = pairs.map(|(label, text)| ((*label).to_owned(), (*text).to_owned()));
            owned.collect()
        };
        let keys = listed(&NOVEMBER).listed(&[row(&[(1, "tag:Region")]), row(&[(1, "team")])]);
        assert_eq!(keys, [set(&[("", "tag:Region")]), set(&[("", "team")])]);

        let series = listed(&Picked {
            wanted: Wanted::Series,
            ..NOVEMBER
        });
        let rows = [row(&[
            (1, "A"),
            (2, "GBP"),
            (5, "effective"),
            (6, "money"),
            (7, "provider"),
            (8, "GBP"),
            (9, "GCP"),
        ])];
        let expected = set(&[
            ("__name__", "costql:effective"),
            ("billing_account", "A"),
            ("billing_currency", "GBP"),
            ("cost_basis", "effective"),
            ("cost_kind", "money"),
            ("cost_origin", "provider"),
            ("currency", "GBP"),
            ("provider", "GCP"),
        ]);
        assert_eq!(series.listed(&rows), [expected]);
    }
}
