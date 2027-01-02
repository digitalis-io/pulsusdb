//! `carbonql:coverage`: 1 for each account and month that a question asks
//! about, with its state and why. The state is [`super::question`]'s; here it
//! is told of the projects of an account too.

use std::collections::BTreeMap;

use pulsus_language::answer::Series;
use pulsus_language::error::LanguageError;

use super::figures::too_many_series;
use super::month::Month;
use super::notes::{beside_figure, without_figure};
use super::question::{Account, Filters, Found, Question};
use super::registry::{NamedLabel, REASON, STATE, SUB_ACCOUNT, Source, Told};

/// A month is held.
const WHOLE: &str = "whole";
/// It is held, and no row in it is the project's.
const NO_ROW: &str = "no_row";

/// An account's month, or a project's in it.
struct Seen<'a> {
    account: &'a Account,
    /// Empty: the account's own.
    sub_account: &'a str,
    month: Month,
    state: &'static str,
    reason: String,
}

impl<'a> Seen<'a> {
    fn of(question: &Question, account: &'a Account, sub_account: &'a str, month: Month) -> Self {
        let bad_read = question.bad_read(account, month);
        let (state, reason) = match question.month_of(account, month) {
            Found::Delivery(_)
                if sub_account.is_empty() || question.is_named(account, month, sub_account) =>
            {
                (WHOLE, bad_read.and_then(beside_figure).unwrap_or_default())
            }
            Found::Delivery(_) => {
                let reason = format!("no row for this account; {month} was read whole");
                (NO_ROW, reason)
            }
            Found::Not(state) => (state.name(), without_figure(state, bad_read)),
        };
        Seen {
            account,
            sub_account,
            month,
            state,
            reason,
        }
    }

    /// What a label says of it.
    fn told(&self, told: Told) -> String {
        match told {
            Told::Provider => self.account.provider.clone(),
            Told::BillingAccount => self.account.billing_account.clone(),
            Told::SubAccount => self.sub_account.to_owned(),
            Told::Month => self.month.to_string(),
            Told::State => self.state.to_owned(),
            Told::Reason => self.reason.clone(),
        }
    }
}

/// The projects to tell of: those that a delivery names and the filters keep.
/// Without any, the one that a filter writes out is asked about in every
/// account. An account without a project is told of by itself.
fn sub_accounts<'a>(
    question: &'a Question,
    filters: &'a Filters,
) -> Vec<(&'a Account, Vec<&'a str>)> {
    let kept = |account: &'a Account| {
        let mut names: Vec<&str> = question.sub_accounts(account).map(String::as_str).collect();
        if names.is_empty() {
            names.push("");
        }
        names.retain(|name| filters.keep(SUB_ACCOUNT, Some(name)));
        (account, names)
    };
    let named: Vec<_> = question.accounts().map(kept).collect();
    let is_none_named = named.iter().all(|(_, names)| names.is_empty());
    match filters.written_out(SUB_ACCOUNT) {
        Some(asked) if is_none_named => {
            let accounts = question.accounts();
            accounts.map(|account| (account, vec![asked])).collect()
        }
        _ => named,
    }
}

/// The series by `labels`, in their order, each with its count at the time
/// `at_ms`; an error if there are more than `most_series`.
pub fn series(
    question: &Question,
    filters: &Filters,
    labels: &[NamedLabel],
    by_sub_account: bool,
    at_ms: i64,
    most_series: u64,
) -> Result<Vec<Series>, LanguageError> {
    let asked_about = match by_sub_account {
        true => sub_accounts(question, filters),
        false => question
            .accounts()
            .map(|account| (account, vec![""]))
            .collect(),
    };
    let months = question.months();
    let mut counts: BTreeMap<Vec<(String, String)>, u64> = BTreeMap::new();
    for (account, names) in asked_about {
        for name in names {
            for month in &months {
                let seen = Seen::of(question, account, name, *month);
                let is_kept = filters.keep(STATE, Some(seen.state))
                    && filters.keep(REASON, Some(&seen.reason));
                if is_kept {
                    *counts.entry(labels_of(&seen, labels)).or_default() += 1;
                }
            }
        }
    }
    if counts.len() as u64 > most_series {
        return Err(too_many_series(most_series));
    }
    let of_count = |(labels, count): (_, u64)| Series {
        labels,
        points: vec![(at_ms, count.to_string())],
    };
    Ok(counts.into_iter().map(of_count).collect())
}

/// An empty value is no label.
fn labels_of(seen: &Seen<'_>, labels: &[NamedLabel]) -> Vec<(String, String)> {
    let values = labels.iter().filter_map(|named| match named.label.value {
        Some(Source::Told(told)) => Some((named.name.clone(), seen.told(told))),
        _ => None,
    });
    let mut labels: Vec<(String, String)> = values.filter(|(_, value)| !value.is_empty()).collect();
    labels.sort_unstable();
    labels
}

#[cfg(test)]
mod tests {
    use crate::query::question::SourceRow;
    use crate::query::testing::{BOTH_BASES, asked, series_of, source};
    use crate::reader::Project;

    /// On 28 December, of November.
    const OF_NOVEMBER: [&str; 2] = ["2026-12-01", "2026-12-28"];
    /// On 28 January, of December.
    const OF_DECEMBER: [&str; 2] = ["2027-01-01", "2027-01-28"];
    const NOVEMBER: [u32; 1] = [202_611];
    const DECEMBER: [u32; 1] = [202_612];
    const MARKET: &[&str] = &["market"];

    fn id(id: &str) -> Project {
        (id.to_owned(), String::new())
    }

    /// The series of a question in which `COVERAGE{…}` stands for the name
    /// over 30 days, and the warnings.
    fn told(query: &str, times: [&str; 2], rows: &[SourceRow]) -> (Vec<String>, Vec<String>) {
        let (before, rest) = query.split_once("COVERAGE").expect("the name");
        let (filters, after) = match rest.split_once('}') {
            Some((filters, after)) => (format!("{filters}}}"), after),
            None => (String::new(), rest),
        };
        let query = format!("{before}sum_over_time(carbonql:coverage{filters}[30d]){after}");
        let answer = asked(&query, times, 10_000, rows).expect("an answer");
        (series_of(&answer), answer.warnings)
    }

    /// The accounts of B1, and what their senders reported.
    fn four_accounts() -> Vec<SourceRow> {
        let on_18 = ["2026-12-18 06:00:00"; 2];
        let on_20 = ["2026-12-20 06:00:00"; 2];
        let failed = "read_failed: file 2 of 3 could not be read";
        vec![
            source("aws", BOTH_BASES, 21).reading("P-1", 202_611, failed, on_18),
            source("azure", MARKET, 19)
                .with("Z-1", &NOVEMBER, MARKET)
                .reading("Z-2", 202_611, "denied", on_20),
            source("gcp", BOTH_BASES, 21).with("GB-1", &NOVEMBER, BOTH_BASES),
        ]
    }

    /// Questions 2 to 5.
    #[test]
    fn what_is_missing_and_why() {
        let of_aws = "billing_account=P-1, months=2026-11, provider=aws, reason=file 2 of 3 \
                      could not be read, state=read_failed: 1";
        let of_azure = "billing_account=Z-2, months=2026-11, provider=azure, reason=access \
                        denied, state=denied: 1";
        let rows = four_accounts();
        let query = "sum_over_time(carbonql:coverage{state!=\"whole\"}[30d])";
        let answer = asked(query, OF_NOVEMBER, 2, &rows).expect("an answer");
        assert_eq!(series_of(&answer), [of_aws, of_azure]);
        assert_eq!(answer.warnings, [""; 0]);
        assert_eq!(answer.facts, r#"{"months":["2026-11"],"notes":[]}"#);

        // Azure denies the account that is held, twice.
        let mut denied = rows.clone();
        let twice = ["2026-12-27 06:00:00", "2026-12-20 06:00:00"];
        denied[1] = denied[1].clone().reading("Z-1", 202_611, "denied", twice);
        let (series, _) = told(r#"COVERAGE{billing_account="Z-1"}"#, OF_NOVEMBER, &denied);
        let expected = "billing_account=Z-1, months=2026-11, provider=azure, reason=access \
                        denied since 2026-12-20, state=whole: 1";
        assert_eq!(series, [expected]);

        // The last 30 days: also the month that is not published yet.
        let (series, warnings) = told("COVERAGE", ["2026-12-28"; 2], &rows);
        let whole = |account: &str, cloud: &str| {
            format!("billing_account={account}, months=2026-11, provider={cloud}, state=whole: 1")
        };
        let not_yet = |account: &str, cloud: &str| {
            format!(
                "billing_account={account}, months=2026-12, provider={cloud}, reason=not yet \
                 published, state=not_yet: 1"
            )
        };
        let expected = [
            whole("GB-1", "gcp"),
            not_yet("GB-1", "gcp"),
            of_aws.to_owned(),
            not_yet("P-1", "aws"),
            whole("Z-1", "azure"),
            not_yet("Z-1", "azure"),
            of_azure.to_owned(),
            not_yet("Z-2", "azure"),
        ];
        assert_eq!(series, expected);
        assert_eq!(warnings, [""; 0]);

        // September stands in for December. The months between them, which the
        // emissions' warning names, are not asked about.
        let rows = [source("gcp", BOTH_BASES, 21).with("GB-1", &[202_609], BOTH_BASES)];
        let (series, _) = told("COVERAGE", ["2026-12-28"; 2], &rows);
        let of_gcp = |month: &str, state: &str| {
            format!("billing_account=GB-1, months={month}, provider=gcp, {state}: 1")
        };
        let not_yet = "reason=not yet published, state=not_yet";
        assert_eq!(
            series,
            [of_gcp("2026-09", "state=whole"), of_gcp("2026-12", not_yet),]
        );

        // 222 had a row in November; 333 is named by no delivery.
        let both = [id("111"), id("222")];
        let payer = || {
            let aws = source("aws", BOTH_BASES, 21).with("P-1", &NOVEMBER, BOTH_BASES);
            aws.naming("P-1", &NOVEMBER, &both)
        };
        let whole = payer()
            .with("P-1", &DECEMBER, BOTH_BASES)
            .naming("P-1", &DECEMBER, &both[..1]);
        let in_part = payer().reading("P-1", 202_612, "not_whole", ["2027-01-16"; 2]);
        let absent = "reason=no row for this account; 2026-12 was read whole, state=no_row";
        let unknown = "reason=not known: the export does not hold the whole account, \
                       state=not_whole";
        for (rows, said) in [(whole, absent), (in_part, unknown)] {
            for asked_for in ["222", "333"] {
                let query = format!("COVERAGE{{sub_account=\"{asked_for}\"}}");
                let expected = format!(
                    "billing_account=P-1, months=2026-12, provider=aws, {said}, \
                     sub_account={asked_for}: 1"
                );
                let found = told(&query, OF_DECEMBER, std::slice::from_ref(&rows));
                assert_eq!(found, (vec![expected], Vec::new()), "{asked_for}");
            }
        }
    }

    /// T6.
    #[test]
    fn one_for_each_account_and_month() {
        // G's 802583874831 has no ID. H names no project, and its November is
        // missing.
        let without_id = (String::new(), "802583874831".to_owned());
        let gcp = source("gcp", BOTH_BASES, 21)
            .with("G", &[202_610, 202_611], BOTH_BASES)
            .naming("G", &[202_610, 202_611], &[id("shop"), without_id])
            .with("H", &[202_610], BOTH_BASES);
        let rows = [gcp];
        let gone = "(id gone, number 802583874831)";
        let not_known = "reason=not known, state=not_known";
        let no_row = "reason=no row for this account; 2026-11 was read whole, state=no_row";
        let of = |query: &str| {
            let (series, warnings) = told(query, OF_NOVEMBER, &rows);
            assert_eq!(warnings, [""; 0], "{query}");
            series.join("\n")
        };
        let of_g = "billing_account=G, months=2026-11, provider=gcp";
        let of_h = "billing_account=H, months=2026-11, provider=gcp";
        let (whole, lacking) = (
            format!("{of_g}, state=whole"),
            format!("{of_h}, {not_known}"),
        );
        for (query, expected) in [
            ("COVERAGE", format!("{whole}: 1\n{lacking}: 1")),
            (r#"COVERAGE{state="whole"}"#, format!("{whole}: 1")),
            (
                r#"COVERAGE{state!~"whole|no_row"}"#,
                format!("{lacking}: 1"),
            ),
            (r#"COVERAGE{reason!=""}"#, format!("{lacking}: 1")),
            (r#"COVERAGE{reason=""}"#, format!("{whole}: 1")),
            (
                "sum by (state) (COVERAGE)",
                "months=2026-11, state=not_known: 1\nmonths=2026-11, state=whole: 1".to_owned(),
            ),
            (
                "sum by (usage_month) (COVERAGE)",
                "months=2026-11, usage_month=2026-11: 2".to_owned(),
            ),
            (
                "sum by (usage_month, state) (COVERAGE)",
                "months=2026-11, state=not_known, usage_month=2026-11: 1\n\
                 months=2026-11, state=whole, usage_month=2026-11: 1"
                    .to_owned(),
            ),
            (
                "sum by (sub_account, state) (COVERAGE)",
                format!(
                    "months=2026-11, state=not_known: 1\n\
                     months=2026-11, state=whole, sub_account={gone}: 1\n\
                     months=2026-11, state=whole, sub_account=shop: 1"
                ),
            ),
            (
                r#"COVERAGE{sub_account="shop"}"#,
                format!("{whole}, sub_account=shop: 1"),
            ),
            (
                r#"COVERAGE{sub_account!="shop"}"#,
                format!("{whole}, sub_account={gone}: 1\n{lacking}: 1"),
            ),
            (r#"COVERAGE{sub_account=""}"#, format!("{lacking}: 1")),
            // Nobody names 333, so every account is asked about it.
            (
                r#"COVERAGE{sub_account="333"}"#,
                format!(
                    "{of_g}, {no_row}, sub_account=333: 1\n{of_h}, {not_known}, sub_account=333: 1"
                ),
            ),
            (
                r#"COVERAGE{sub_account="333", billing_account="H"}"#,
                format!("{of_h}, {not_known}, sub_account=333: 1"),
            ),
            (r#"COVERAGE{sub_account=~"333"}"#, String::new()),
            (
                r#"COVERAGE{sub_account="333", sub_account!="333"}"#,
                String::new(),
            ),
        ] {
            assert_eq!(of(query), expected, "{query}");
        }

        // All is there.
        let only_g = r#"COVERAGE{billing_account="G", state!="whole"}"#;
        assert_eq!(of(only_g), "");

        // The limit is on the series, not on the accounts.
        for (query, most, is_refused) in [
            ("carbonql:coverage", 1, true),
            ("carbonql:coverage", 2, false),
            ("carbonql:coverage{billing_account=\"G\"}", 1, false),
        ] {
            let query = format!("sum_over_time({query}[30d])");
            let refused = asked(&query, OF_NOVEMBER, most, &rows).err();
            let text = "QUERY_LIMIT_EXCEEDED: the answer has more than 1 series \
                        (PULSUS_CARBON_MAX_SERIES); group by fewer labels";
            let expected = is_refused.then(|| text.to_owned());
            assert_eq!(refused.map(|refused| refused.to_string()), expected);
        }
    }

    /// What is said where nothing was delivered.
    #[test]
    fn a_source_without_an_account() {
        let oci = || source("oci", BOTH_BASES, 12);
        let gcp = source("gcp", BOTH_BASES, 21).with("G", &NOVEMBER, BOTH_BASES);
        let denied = oci().reading("O", 202_611, "denied", ["2026-12-20"; 2]);
        let empty = [""; 0];
        for (filter, rows, warnings) in [
            (
                r#"{state!="whole"}"#,
                vec![gcp.clone(), oci()],
                &["nothing delivered yet: oci-main"][..],
            ),
            (r#"{state="denied"}"#, vec![gcp.clone(), oci()], &empty),
            (r#"{reason!=""}"#, vec![gcp.clone(), oci()], &empty),
            (r#"{sub_account="1"}"#, vec![gcp.clone(), oci()], &empty),
            (r#"{state="whole"}"#, vec![gcp, denied], &empty),
            ("", Vec::new(), &["no carbon figures have been delivered"]),
            (
                r#"{provider="x"}"#,
                four_accounts(),
                &["nothing matches the filters"],
            ),
        ] {
            let (_, found) = told(&format!("COVERAGE{filter}"), OF_NOVEMBER, &rows);
            assert_eq!(found, warnings, "{filter}");
        }
        // Nothing is read for a range that holds most of no month.
        let query = "sum_over_time(carbonql:coverage[10d])";
        let answer = asked(query, ["2026-11-20", "2026-12-28"], 1, &[]).expect("an answer");
        assert_eq!(
            answer.facts,
            r#"{"months":[],"notes":[{"code":"no_value","basis":[],"reason":"most_of_no_month"}]}"#
        );
    }
}
