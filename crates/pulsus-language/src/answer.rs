//! What a question is answered.

/// A series: its labels by name, in their order, and its points, each a time
/// in Unix milliseconds and a value as it is printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Series {
    pub labels: Vec<(String, String)>,
    pub points: Vec<(i64, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// In the order of their labels.
    pub series: Vec<Series>,
    /// JSON: what the language's member of the response holds.
    pub facts: String,
    /// What the response says beside the series.
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
    /// Whether `limit` has left series out.
    pub cut: bool,
}
