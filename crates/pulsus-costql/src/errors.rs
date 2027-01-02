//! Why a cost query is refused when its form is accepted
//! ([`pulsus_language::form`]). The refusals of a bill's routes are every
//! delivery's ([`pulsus_delivery::errors`]).

use pulsus_delivery::kind::DataKind;
use pulsus_language::error::{Code, LanguageError};

use crate::kind::CostQl;

/// The database has no cost tables.
pub fn not_built() -> LanguageError {
    let text = format!("this database was built without {}", CostQl::NAME);
    LanguageError::new(Code::SourceUnavailable, text)
}

/// No server of a shard answers, or all of them lag.
pub fn not_readable() -> LanguageError {
    let text = "not every bill line can be read now; send it again";
    LanguageError::new(Code::SourceUnavailable, text)
}

pub fn too_many_series(most: u64) -> LanguageError {
    let text = format!(
        "the answer has more than {most} series (PULSUS_COST_MAX_SERIES); group by fewer labels"
    );
    LanguageError::new(Code::QueryLimitExceeded, text)
}

pub fn too_many_rows(most: u64) -> LanguageError {
    let text = format!(
        "the query reads more than {most} rows (PULSUS_COST_MAX_ROWS_READ); choose a shorter \
         range or add a filter"
    );
    LanguageError::new(Code::QueryLimitExceeded, text)
}

pub fn overflow() -> LanguageError {
    let text = "a sum is larger than money can hold";
    LanguageError::new(Code::NumericOverflow, text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_error_has_one_answer() {
        let cases = [
            (
                not_built(),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: this database was built without CostQL",
                ),
            ),
            (
                too_many_series(10_000),
                (
                    422,
                    "execution",
                    "QUERY_LIMIT_EXCEEDED: the answer has more than 10000 series \
                     (PULSUS_COST_MAX_SERIES); group by fewer labels",
                ),
            ),
            (
                too_many_rows(1_000_000_000),
                (
                    422,
                    "execution",
                    "QUERY_LIMIT_EXCEEDED: the query reads more than 1000000000 rows \
                     (PULSUS_COST_MAX_ROWS_READ); choose a shorter range or add a filter",
                ),
            ),
            (
                overflow(),
                (
                    422,
                    "execution",
                    "NUMERIC_OVERFLOW: a sum is larger than money can hold",
                ),
            ),
            (
                not_readable(),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: not every bill line can be read now; send it again",
                ),
            ),
        ];
        for (error, (status, error_type, text)) in cases {
            assert_eq!(
                (
                    error.code.status(),
                    error.code.error_type(),
                    error.to_string().as_str()
                ),
                (status, error_type, text)
            );
        }
    }
}
