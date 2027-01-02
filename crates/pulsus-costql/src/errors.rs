//! Why a cost query is refused, and how that is answered. The refusals of a
//! bill's routes are every delivery's ([`pulsus_delivery::errors`]).

use pulsus_delivery::errors::ErrorAnswer;
use pulsus_delivery::kind::DataKind;

use crate::kind::CostQl;
use crate::query::registry;

/// Every refusal of a query that reads bills.
#[derive(Debug, thiserror::Error)]
pub enum CostError {
    /// The database has no cost tables.
    #[error("this database was built without {name}", name = CostQl::NAME)]
    NotBuilt,
    /// A query that cost names cannot stand in like this.
    #[error("{0}")]
    Context(String),
    #[error("{0} is not a cost name; this server has {names}", names = registry::name_list())]
    UnknownName(String),
    #[error("{0} is not a label of a cost name; these are: {labels}", labels = registry::label_list())]
    UnknownLabel(String),
    /// What the design has and this server does not answer yet.
    #[error("{0} on this server yet{1}")]
    NotAvailable(String, &'static str),
    #[error("sum without ({0}) would add different currencies")]
    CurrencyMismatch(&'static str),
    #[error("sum without ({0}) would add amounts of different kinds")]
    UnitMismatch(&'static str),
    #[error("the answer has more than {0} series (PULSUS_COST_MAX_SERIES); group by fewer labels")]
    TooManySeries(u64),
    #[error(
        "the query reads more than {0} rows (PULSUS_COST_MAX_ROWS_READ); choose a shorter range \
         or add a filter"
    )]
    TooManyRows(u64),
    #[error("a sum is larger than money can hold")]
    Overflow,
    /// No server of a shard answers, or all of them lag.
    #[error("not every bill line can be read now; send it again")]
    NotReadable,
}

impl CostError {
    pub fn answer(&self) -> ErrorAnswer {
        let (code, status, error_type) = match self {
            CostError::NotBuilt | CostError::NotReadable => {
                ("SOURCE_UNAVAILABLE", 503, "unavailable")
            }
            CostError::Context(_) => ("INVALID_CONTEXT", 400, "bad_data"),
            CostError::UnknownName(_) => ("UNKNOWN_COST_NAME", 400, "bad_data"),
            CostError::UnknownLabel(_) => ("UNKNOWN_DIMENSION", 400, "bad_data"),
            CostError::NotAvailable(..) => ("FUNCTION_NOT_AVAILABLE", 400, "bad_data"),
            CostError::CurrencyMismatch(_) => ("CURRENCY_MISMATCH", 422, "execution"),
            CostError::UnitMismatch(_) => ("UNIT_MISMATCH", 422, "execution"),
            CostError::TooManySeries(_) | CostError::TooManyRows(_) => {
                ("QUERY_LIMIT_EXCEEDED", 422, "execution")
            }
            CostError::Overflow => ("NUMERIC_OVERFLOW", 422, "execution"),
        };
        ErrorAnswer {
            code: Some(code),
            status,
            error_type,
        }
    }

    /// The text a client reads.
    pub fn text(&self) -> String {
        self.answer().text(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_error_has_one_answer() {
        let cases = [
            (
                CostError::NotBuilt,
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: this database was built without CostQL",
                ),
            ),
            (
                CostError::Context("costql:billed is read over a range".to_owned()),
                (
                    400,
                    "bad_data",
                    "INVALID_CONTEXT: costql:billed is read over a range",
                ),
            ),
            (
                CostError::UnknownName("costql:a".to_owned()),
                (
                    400,
                    "bad_data",
                    "UNKNOWN_COST_NAME: costql:a is not a cost name; this server has \
                     costql:billed, costql:effective, costql:list, \
                     costql:contracted, costql:invoice",
                ),
            ),
            (
                CostError::NotAvailable("costql:list is not available".to_owned(), ""),
                (
                    400,
                    "bad_data",
                    "FUNCTION_NOT_AVAILABLE: costql:list is not available on this server yet",
                ),
            ),
            (
                CostError::CurrencyMismatch("currency"),
                (
                    422,
                    "execution",
                    "CURRENCY_MISMATCH: sum without (currency) would add different currencies",
                ),
            ),
            (
                CostError::UnitMismatch("cost_basis"),
                (
                    422,
                    "execution",
                    "UNIT_MISMATCH: sum without (cost_basis) would add amounts of different kinds",
                ),
            ),
            (
                CostError::TooManySeries(10_000),
                (
                    422,
                    "execution",
                    "QUERY_LIMIT_EXCEEDED: the answer has more than 10000 series \
                     (PULSUS_COST_MAX_SERIES); group by fewer labels",
                ),
            ),
            (
                CostError::TooManyRows(1_000_000_000),
                (
                    422,
                    "execution",
                    "QUERY_LIMIT_EXCEEDED: the query reads more than 1000000000 rows \
                     (PULSUS_COST_MAX_ROWS_READ); choose a shorter range or add a filter",
                ),
            ),
            (
                CostError::Overflow,
                (
                    422,
                    "execution",
                    "NUMERIC_OVERFLOW: a sum is larger than money can hold",
                ),
            ),
            (
                CostError::NotReadable,
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: not every bill line can be read now; send it again",
                ),
            ),
        ];
        for (error, (status, error_type, text)) in cases {
            let answer = error.answer();
            assert_eq!(
                (answer.status, answer.error_type, error.text().as_str()),
                (status, error_type, text)
            );
        }
        let unknown = CostError::UnknownLabel("service".to_owned());
        let answer = unknown.answer();
        assert_eq!((answer.status, answer.error_type), (400, "bad_data"));
        assert!(unknown.text().starts_with(
            "UNKNOWN_DIMENSION: service is not a label of a cost name; these are: provider, "
        ));
    }
}
