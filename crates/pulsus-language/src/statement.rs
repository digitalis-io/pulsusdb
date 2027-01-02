//! A question's statement.

/// What is sent: no value that came with a request stands in `sql`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    pub sql: String,
    pub parameters: Vec<(String, String)>,
}
