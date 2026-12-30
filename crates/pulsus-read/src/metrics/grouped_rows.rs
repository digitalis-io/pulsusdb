//! The result row of a pushed aggregate's statement, mirroring
//! [`super::sample_rows`]'s `#[derive(Row)]` convention: deserialized
//! straight off `ChClient::query_stream`.

use pulsus_clickhouse::Row;
use serde::{Deserialize, Serialize};

use super::render::stages::HOLDS;

/// Issue #989 step P8a: one row of an aggregate's statement
/// ([`super::render::stages`]): a number's points in step order. Number 0:
/// facts.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct RunsRow {
    pub sn: u32,
    /// `(step, value)`; with [`HOLDS`] in the step, the value before it holds
    /// up to there (step P8a2).
    pub points: Vec<(u32, f64)>,
}

impl RunsRow {
    /// The runs of consecutive steps with one value.
    pub fn runs(&self) -> impl Iterator<Item = pulsus_promql::Span> + '_ {
        let mut points = self.points.iter().peekable();
        std::iter::from_fn(move || {
            let &(start, value) = points.next()?;
            let mut end = start;
            while let Some((step, _)) = points.next_if(|(step, next)| {
                step & HOLDS != 0 || (*step == end + 1 && next.to_bits() == value.to_bits())
            }) {
                end = step & !HOLDS;
            }
            Some(pulsus_promql::Span { start, end, value })
        })
    }
}
