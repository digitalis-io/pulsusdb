//! Why a cost request is refused, and how that is answered.

use pulsus_catalogue::claim::ClaimError;

use crate::fields::Refusal;
use crate::query::registry;

/// Every refusal of a cost route behind the login.
#[derive(Debug, thiserror::Error)]
pub enum CostError {
    #[error("{0}")]
    Tenant(#[from] pulsus_model::TenantError),
    #[error("the body is over 1 MiB")]
    BodyTooLarge,
    #[error("{0}")]
    Refused(#[from] Refusal),
    #[error("no source {0}")]
    NoSource(String),
    /// The ID is registered with other content: `source <id>`, `manifest <n>`.
    #[error("{0} is registered with other content")]
    OtherContent(String),
    #[error("manifest {asked} is below the newest, {newest}")]
    BelowNewest { asked: u64, newest: u64 },
    #[error("no import {0}")]
    NoImport(String),
    #[error("import {import} is quarantined")]
    Quarantined { import: String },
    #[error("import {import} has expired; create it again")]
    Expired { import: String },
    /// A replay of an import whose load has not failed.
    #[error("import {import} is {state}; only a failed load can be replayed")]
    NotReplayable { import: String, state: &'static str },
    #[error("part {0} is held with another SHA-256")]
    OtherPart(u64),
    /// Of the parts that a commit misses, `numbers` are the first ones.
    #[error("{count} of {of} parts are missing")]
    PartsMissing {
        numbers: Vec<u64>,
        count: u64,
        of: u64,
    },
    #[error("the part is over {0} bytes; send fewer rows per part")]
    PartTooLarge(u64),
    #[error("this database was built without CostQL")]
    NotBuilt,
    #[error("the storage connection is not ready; send it again")]
    NotReady,
    /// A part that cannot be taken just now.
    #[error("{0}; send it again")]
    NotNow(String),
    #[error("{0}; send it again")]
    Unavailable(ClaimError),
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

/// The name ClickHouse gives a table that does not exist (`UNKNOWN_TABLE`).
pub(crate) const UNKNOWN_TABLE: i32 = 60;

impl From<ClaimError> for CostError {
    fn from(failure: ClaimError) -> Self {
        match failure {
            ClaimError::Server(pulsus_clickhouse::ChError::Server {
                code: UNKNOWN_TABLE,
                ..
            }) => CostError::NotBuilt,
            failure => CostError::Unavailable(failure),
        }
    }
}

/// How an error is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorAnswer {
    /// The design's own code, which begins the text.
    pub code: Option<&'static str>,
    pub status: u16,
    pub error_type: &'static str,
}

impl CostError {
    /// A stored body that no longer reads: only a body that passed is stored.
    pub fn not_readable(refusal: Refusal) -> Self {
        CostError::from(ClaimError::Server(pulsus_clickhouse::ChError::Decode(
            format!("a stored registration does not read: {refusal}"),
        )))
    }

    pub fn answer(&self) -> ErrorAnswer {
        let (code, status, error_type) = match self {
            CostError::Tenant(_) | CostError::Refused(_) => (None, 400, "bad_data"),
            CostError::BodyTooLarge | CostError::PartTooLarge(_) => (None, 413, "bad_data"),
            CostError::NoSource(_) | CostError::NoImport(_) => (None, 404, "not_found"),
            CostError::OtherContent(_) | CostError::OtherPart(_) => {
                (Some("IDEMPOTENCY_CONFLICT"), 409, "conflict")
            }
            CostError::PartsMissing { .. } => (None, 409, "conflict"),
            CostError::BelowNewest { .. }
            | CostError::Quarantined { .. }
            | CostError::Expired { .. }
            | CostError::NotReplayable { .. } => (Some("VERSION_CONFLICT"), 409, "conflict"),
            CostError::NotBuilt
            | CostError::NotReadable
            | CostError::NotReady
            | CostError::NotNow(_)
            | CostError::Unavailable(_) => (Some("SOURCE_UNAVAILABLE"), 503, "unavailable"),
            CostError::Context(_) => (Some("INVALID_CONTEXT"), 400, "bad_data"),
            CostError::UnknownName(_) => (Some("UNKNOWN_COST_NAME"), 400, "bad_data"),
            CostError::UnknownLabel(_) => (Some("UNKNOWN_DIMENSION"), 400, "bad_data"),
            CostError::NotAvailable(..) => (Some("FUNCTION_NOT_AVAILABLE"), 400, "bad_data"),
            CostError::CurrencyMismatch(_) => (Some("CURRENCY_MISMATCH"), 422, "execution"),
            CostError::UnitMismatch(_) => (Some("UNIT_MISMATCH"), 422, "execution"),
            CostError::TooManySeries(_) | CostError::TooManyRows(_) => {
                (Some("QUERY_LIMIT_EXCEEDED"), 422, "execution")
            }
            CostError::Overflow => (Some("NUMERIC_OVERFLOW"), 422, "execution"),
        };
        ErrorAnswer {
            code,
            status,
            error_type,
        }
    }

    /// The missing parts that the answer lists beside its text.
    pub fn missing_parts(&self) -> Option<&[u64]> {
        match self {
            CostError::PartsMissing { numbers, .. } => Some(numbers),
            _ => None,
        }
    }

    /// The text a client reads.
    pub fn text(&self) -> String {
        match self.answer().code {
            Some(code) => format!("{code}: {self}"),
            None => self.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use pulsus_clickhouse::ChError;

    use super::*;

    /// T7.
    #[test]
    fn each_error_has_one_answer() {
        let server = |code| {
            CostError::from(ClaimError::Server(ChError::Server {
                code,
                message: "refused".to_owned(),
            }))
        };
        let cases = [
            (
                CostError::Tenant(pulsus_model::TenantError),
                (400, "bad_data", "invalid X-Scope-OrgID"),
            ),
            (
                CostError::BodyTooLarge,
                (413, "bad_data", "the body is over 1 MiB"),
            ),
            (
                CostError::Refused(Refusal::new("source_id", "is required")),
                (400, "bad_data", "source_id: is required"),
            ),
            (
                CostError::NoSource("gcp-main".to_owned()),
                (404, "not_found", "no source gcp-main"),
            ),
            (
                CostError::OtherContent("source gcp-main".to_owned()),
                (
                    409,
                    "conflict",
                    "IDEMPOTENCY_CONFLICT: source gcp-main is registered with other content",
                ),
            ),
            (
                CostError::BelowNewest {
                    asked: 1,
                    newest: 2,
                },
                (
                    409,
                    "conflict",
                    "VERSION_CONFLICT: manifest 1 is below the newest, 2",
                ),
            ),
            (
                CostError::NoImport("40c8-1".to_owned()),
                (404, "not_found", "no import 40c8-1"),
            ),
            (
                CostError::Quarantined {
                    import: "40c8-1".to_owned(),
                },
                (
                    409,
                    "conflict",
                    "VERSION_CONFLICT: import 40c8-1 is quarantined",
                ),
            ),
            (
                CostError::Expired {
                    import: "40c8-1".to_owned(),
                },
                (
                    409,
                    "conflict",
                    "VERSION_CONFLICT: import 40c8-1 has expired; create it again",
                ),
            ),
            (
                CostError::NotReplayable {
                    import: "40c8-1".to_owned(),
                    state: "published",
                },
                (
                    409,
                    "conflict",
                    "VERSION_CONFLICT: import 40c8-1 is published; only a failed load can be \
                     replayed",
                ),
            ),
            (
                CostError::OtherPart(1),
                (
                    409,
                    "conflict",
                    "IDEMPOTENCY_CONFLICT: part 1 is held with another SHA-256",
                ),
            ),
            (
                CostError::PartsMissing {
                    numbers: vec![2, 3],
                    count: 2,
                    of: 3,
                },
                (409, "conflict", "2 of 3 parts are missing"),
            ),
            (
                CostError::PartTooLarge(1 << 31),
                (
                    413,
                    "bad_data",
                    "the part is over 2147483648 bytes; send fewer rows per part",
                ),
            ),
            (
                CostError::NotNow("the part did not arrive in time".to_owned()),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: the part did not arrive in time; send it again",
                ),
            ),
            (
                server(60),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: this database was built without CostQL",
                ),
            ),
            (
                CostError::NotReady,
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: the storage connection is not ready; send it again",
                ),
            ),
            (
                server(210),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: server [210]: refused; send it again",
                ),
            ),
            (
                CostError::from(ClaimError::NotOnEveryServer),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: the registration is not yet on every server; send it again",
                ),
            ),
            (
                CostError::from(ClaimError::TwoRows {
                    table: "cost_sources",
                    key: "t1/gcp-main".to_owned(),
                }),
                (
                    503,
                    "unavailable",
                    "SOURCE_UNAVAILABLE: two registrations stand under one key; send it again",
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
                     costql:contracted",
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
            let is_missing = matches!(error, CostError::PartsMissing { .. });
            assert_eq!(error.missing_parts(), is_missing.then_some(&[2, 3][..]));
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
