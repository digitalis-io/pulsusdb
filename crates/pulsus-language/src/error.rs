//! Why a question is refused, and how that is answered.

/// What a client reads first in a refusal's text; it alone decides the
/// status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    SourceUnavailable,
    InvalidContext,
    UnknownCostName,
    UnknownCarbonName,
    UnknownDimension,
    FunctionNotAvailable,
    CurrencyMismatch,
    UnitMismatch,
    QueryLimitExceeded,
    NumericOverflow,
}

impl Code {
    pub fn name(self) -> &'static str {
        self.answer().0
    }

    pub fn status(self) -> u16 {
        self.answer().1
    }

    /// The response's `errorType`.
    pub fn error_type(self) -> &'static str {
        self.answer().2
    }

    fn answer(self) -> (&'static str, u16, &'static str) {
        match self {
            Code::SourceUnavailable => ("SOURCE_UNAVAILABLE", 503, "unavailable"),
            Code::InvalidContext => ("INVALID_CONTEXT", 400, "bad_data"),
            Code::UnknownCostName => ("UNKNOWN_COST_NAME", 400, "bad_data"),
            Code::UnknownCarbonName => ("UNKNOWN_CARBON_NAME", 400, "bad_data"),
            Code::UnknownDimension => ("UNKNOWN_DIMENSION", 400, "bad_data"),
            Code::FunctionNotAvailable => ("FUNCTION_NOT_AVAILABLE", 400, "bad_data"),
            Code::CurrencyMismatch => ("CURRENCY_MISMATCH", 422, "execution"),
            Code::UnitMismatch => ("UNIT_MISMATCH", 422, "execution"),
            Code::QueryLimitExceeded => ("QUERY_LIMIT_EXCEEDED", 422, "execution"),
            Code::NumericOverflow => ("NUMERIC_OVERFLOW", 422, "execution"),
        }
    }
}

/// ClickHouse's errors when a server of a shard lags, cannot be reached, or
/// goes away during the read.
const NOT_READABLE: [i32; 12] = [
    32,  // ATTEMPT_TO_READ_AFTER_EOF
    95,  // CANNOT_READ_FROM_SOCKET
    96,  // CANNOT_WRITE_TO_SOCKET
    198, // DNS_ERROR
    209, // SOCKET_TIMEOUT
    210, // NETWORK_ERROR
    265, // NO_AVAILABLE_REPLICA
    279, // ALL_CONNECTION_TRIES_FAILED
    297, // SHARD_HAS_NO_CONNECTIONS
    369, // ALL_REPLICAS_ARE_STALE
    519, // NO_REMOTE_SHARD_AVAILABLE
    904, // TOO_MANY_UNAVAILABLE_SHARDS
];

/// Whether ClickHouse's error `code` says that a shard cannot be read now.
pub fn is_not_readable(code: i32) -> bool {
    NOT_READABLE.contains(&code)
}

/// A refusal, as it is shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LanguageError {
    pub code: Code,
    /// What follows the code.
    pub text: String,
}

impl LanguageError {
    pub fn new(code: Code, text: impl Into<String>) -> LanguageError {
        LanguageError {
            code,
            text: text.into(),
        }
    }
}

impl std::fmt::Display for LanguageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code.name(), self.text)
    }
}

impl std::error::Error for LanguageError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_code_has_one_answer() {
        for (code, name, status, error_type) in [
            (
                Code::SourceUnavailable,
                "SOURCE_UNAVAILABLE",
                503,
                "unavailable",
            ),
            (Code::InvalidContext, "INVALID_CONTEXT", 400, "bad_data"),
            (Code::UnknownCostName, "UNKNOWN_COST_NAME", 400, "bad_data"),
            (
                Code::UnknownCarbonName,
                "UNKNOWN_CARBON_NAME",
                400,
                "bad_data",
            ),
            (Code::UnknownDimension, "UNKNOWN_DIMENSION", 400, "bad_data"),
            (
                Code::FunctionNotAvailable,
                "FUNCTION_NOT_AVAILABLE",
                400,
                "bad_data",
            ),
            (
                Code::CurrencyMismatch,
                "CURRENCY_MISMATCH",
                422,
                "execution",
            ),
            (Code::UnitMismatch, "UNIT_MISMATCH", 422, "execution"),
            (
                Code::QueryLimitExceeded,
                "QUERY_LIMIT_EXCEEDED",
                422,
                "execution",
            ),
            (Code::NumericOverflow, "NUMERIC_OVERFLOW", 422, "execution"),
        ] {
            assert_eq!(
                (code.name(), code.status(), code.error_type()),
                (name, status, error_type)
            );
            let refused = LanguageError::new(code, "a text");
            assert_eq!(refused.to_string(), format!("{name}: a text"));
        }
    }
}
