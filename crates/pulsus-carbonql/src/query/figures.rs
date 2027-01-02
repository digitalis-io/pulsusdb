//! Whether all figures were read, and the series they make.

use std::collections::BTreeMap;

use clickhouse::Row;
use pulsus_delivery::errors::UNKNOWN_TABLE;
use pulsus_delivery::kind::DataKind;
use pulsus_language::answer::Series;
use pulsus_language::error::{Code, LanguageError, is_not_readable};
use serde::{Deserialize, Serialize};

use super::month::{Month, text_of};
use super::question::{Chosen, WithoutFigure};
use super::registry::{BASIS, Column, KIND, MONTHS, REPORTED_GROSS};
use crate::kind::CarbonQl;

/// Without a basis: what there is to know of all rows.
const EVERY_ROW: &str = "";
/// Of kilograms whose basis the cloud does not say.
const NOT_STATED: &str = crate::amounts::NOT_STATED;

/// A row of `kilograms`, its columns in their order.
#[derive(Debug, Clone, Default, PartialEq, Row, Serialize, Deserialize)]
pub struct FigureRow {
    /// 0: a series; 1: all of the basis.
    pub whole: u64,
    pub basis: String,
    pub labels: Vec<String>,
    pub total_kg: String,
    /// Those with a figure.
    pub months: Vec<u32>,
    pub by_label_kg: String,
    pub over_20_years_kg: String,
    pub labelled_co2_kg: String,
    pub negatives: u64,
    /// The provider and the version.
    pub method_versions: Vec<(String, String)>,
    /// The provider, the scope and the version.
    pub provider_scopes: Vec<(String, String, String)>,
    pub label_providers: Vec<String>,
    pub co2_providers: Vec<String>,
    pub negative_providers: Vec<String>,
    /// The provider, the account and the month.
    pub without_figure: Vec<(String, String, u32)>,
    pub in_part: Vec<(String, String, u32)>,
    /// The basis and the kilograms.
    pub total_differences: Vec<(String, String)>,
    pub rows_read: u64,
    pub rows_stored: u64,
    pub deliveries: u64,
    pub spend_providers: Vec<String>,
}

/// Figures of which none is missing.
#[derive(Debug, Default)]
pub struct Figures {
    /// By basis, all of it.
    pub wholes: BTreeMap<String, FigureRow>,
    /// The cloud's own totals, by basis, where they differ from the scopes.
    pub total_differences: Vec<(String, String)>,
    /// Of kilograms without a stated basis; `None` if there are none.
    pub not_stated_kg: Option<String>,
    pub parts: Vec<FigureRow>,
}

impl Figures {
    /// Refuses more series than `most_series`, and figures for which not
    /// every row of `chosen` was read.
    pub fn checked(
        rows: Vec<FigureRow>,
        chosen: &Chosen,
        most_series: u64,
    ) -> Result<Figures, LanguageError> {
        let (wholes, parts): (Vec<FigureRow>, Vec<FigureRow>) =
            rows.into_iter().partition(|row| row.whole == 1);
        if parts.len() as u64 > most_series {
            return Err(too_many_series(most_series));
        }
        let wholes = wholes.into_iter().map(|row| (row.basis.clone(), row));
        let mut wholes: BTreeMap<String, FigureRow> = wholes.collect();
        let every_row = wholes.remove(EVERY_ROW).filter(|read| {
            read.rows_read == read.rows_stored && read.deliveries == chosen.epochs.len() as u64
        });
        let every_row = every_row.ok_or_else(not_readable)?;
        let not_stated = wholes.remove(NOT_STATED).map(|row| row.total_kg);
        Ok(Figures {
            wholes,
            total_differences: every_row.total_differences,
            not_stated_kg: not_stated.filter(|kilograms| kilograms != "0"),
            parts,
        })
    }

    pub fn without_figure(&self) -> WithoutFigure {
        let of_basis =
            |(basis, row): (&String, &FigureRow)| (basis.clone(), row.without_figure.clone());
        self.wholes.iter().map(of_basis).collect()
    }

    /// The series, by `columns`, in the order of their labels, each with its
    /// kilograms at the time `at_ms`.
    pub fn series(&self, columns: &[&Column], at_ms: i64) -> Vec<Series> {
        let of_part = |row: &FigureRow| {
            let own = [
                (BASIS, row.basis.clone()),
                (KIND, REPORTED_GROSS.to_owned()),
                (MONTHS, text_of(&months_of(&row.months))),
            ];
            let names = columns.iter().map(|column| column.label);
            let labels = own.into_iter().chain(names.zip(row.labels.iter().cloned()));
            let mut labels: Vec<(String, String)> = labels
                .map(|(name, value)| (name.to_owned(), value))
                .collect();
            labels.sort_unstable();
            Series {
                labels,
                points: vec![(at_ms, row.total_kg.clone())],
            }
        };
        let mut series: Vec<Series> = self.parts.iter().map(of_part).collect();
        series.sort_unstable_by(|one, other| one.labels.cmp(&other.labels));
        series
    }
}

pub(super) fn too_many_series(most_series: u64) -> LanguageError {
    let text = format!(
        "the answer has more than {most_series} series (PULSUS_CARBON_MAX_SERIES); \
         group by fewer labels"
    );
    LanguageError::new(Code::QueryLimitExceeded, text)
}

pub(super) fn months_of(numbers: &[u32]) -> Vec<Month> {
    numbers.iter().copied().map(Month::numbered).collect()
}

/// The database has no carbon tables.
pub fn not_built() -> LanguageError {
    let text = format!("this database was built without {}", CarbonQl::NAME);
    LanguageError::new(Code::SourceUnavailable, text)
}

/// What an error of ClickHouse means for either statement; `None` for one
/// that every query is answered alike.
pub fn refusal(code: i32) -> Option<LanguageError> {
    match code {
        UNKNOWN_TABLE => Some(not_built()),
        _ => is_not_readable(code).then(not_readable),
    }
}

/// A server that answered lacks a row, or none of a shard answered.
pub fn not_readable() -> LanguageError {
    LanguageError::new(
        Code::SourceUnavailable,
        "not every row of the figures can be read now; send it again",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::registry::PROVIDER;
    use crate::query::testing::{part, whole};

    /// T5.
    #[test]
    fn only_whole_figures() {
        let chosen = Chosen {
            epochs: [7, 12].into(),
            ..Chosen::default()
        };
        let every_row = |rows_read, rows_stored, deliveries| FigureRow {
            rows_read,
            rows_stored,
            deliveries,
            ..whole("", "0", &[])
        };
        let months = [202_611];
        let digits = "99999999999999999999999999.999999999999";
        let rows = |every_row: Option<FigureRow>| {
            let mut rows = vec![
                whole("location", digits, &months),
                part(&["gcp"], "location", digits, &months),
                part(&["azure"], "market", "-1.4", &months),
                part(&["aws"], "location", "0", &months),
            ];
            rows.extend(every_row);
            rows
        };
        let refusal = |rows, most| Figures::checked(rows, &chosen, most).err();
        let text =
            "SOURCE_UNAVAILABLE: not every row of the figures can be read now; send it again";
        for lacking in [Some(every_row(8, 9, 2)), Some(every_row(9, 9, 1)), None] {
            let refused = refusal(rows(lacking.clone()), 3).expect("refused");
            assert_eq!(refused.to_string(), text, "{lacking:?}");
            assert_eq!(refused.code.status(), 503);
            assert_eq!(refused.code.error_type(), "unavailable");
        }
        // The series are counted first.
        for every_row in [Some(every_row(9, 9, 2)), None] {
            let refused = refusal(rows(every_row), 2).expect("refused");
            assert_eq!(
                refused.to_string(),
                "QUERY_LIMIT_EXCEEDED: the answer has more than 2 series \
                 (PULSUS_CARBON_MAX_SERIES); group by fewer labels"
            );
            assert_eq!(refused.code.status(), 422);
            assert_eq!(refused.code.error_type(), "execution");
        }

        let figures = Figures::checked(rows(Some(every_row(9, 9, 2))), &chosen, 3);
        let series = figures.expect("whole").series(&[&PROVIDER], 5);
        let shown: Vec<String> = series
            .iter()
            .map(|one| {
                let labels = one
                    .labels
                    .iter()
                    .map(|(name, value)| format!("{name}={value}"));
                let labels = labels.collect::<Vec<_>>().join(" ");
                format!("{labels} {:?}", one.points)
            })
            .collect();
        let kind = "kind=reported_gross months=2026-11";
        assert_eq!(
            shown,
            [
                format!("basis=location {kind} provider=aws [(5, \"0\")]"),
                format!("basis=location {kind} provider=gcp [(5, \"{digits}\")]"),
                format!("basis=market {kind} provider=azure [(5, \"-1.4\")]"),
            ]
        );
    }
}
