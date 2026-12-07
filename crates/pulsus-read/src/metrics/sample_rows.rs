//! Result-row shape for the issue #31 sample fetch, mirroring
//! `metrics/rows.rs`'s `#[derive(Row)]` convention: deserialized straight
//! off `ChClient::query_stream`.

use pulsus_clickhouse::Row;
use pulsus_model::{Fingerprint, HistogramColumns};
use serde::{Deserialize, Serialize};

/// One `metric_samples` row from [`super::sample_sql::sample_fetch`] /
/// [`super::sample_sql::sample_fetch_subquery`] (docs/schemas.md §2.3):
/// `SELECT fingerprint, unix_milli, value FROM metric_samples WHERE
/// <window> AND fingerprint IN (...) ORDER BY fingerprint, unix_milli,
/// reinterpretAsUInt64(value)`.
#[derive(Debug, Clone, Copy, PartialEq, Row, Serialize, Deserialize)]
pub struct SampleRow {
    pub fingerprint: Fingerprint,
    pub unix_milli: i64,
    pub value: f64,
}

/// One `metric_samples` row from [`super::sample_sql::sample_fetch_multi`]
/// (issue #85, M6-08c): the multi-metric fan-out fetch. The series ID
/// includes the metric name (issue #623), so rows group by ID and each
/// takes its name from the resolution; the row carries no name.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct MultiSampleRow {
    pub fingerprint: Fingerprint,
    pub unix_milli: i64,
    pub value: f64,
}

/// One `metric_hist_samples` row from
/// [`super::sample_sql::hist_sample_fetch`] /
/// [`super::sample_sql::hist_sample_fetch_subquery`] (M7-A5a dual-read):
/// `SELECT fingerprint, unix_milli, <13 histogram value columns> FROM
/// metric_hist_samples …`. The value-column order is locked to the
/// catalog `CREATE` (id-23, `schema … custom_values`) and the writer row
/// (`MetricHistSampleRow`, minus its `metric_name`) — the read row is a
/// **separate** struct (a `MetricNameRow`-vs-`SeriesRow`-style column
/// subset, never the writer struct: reusing it would couple read to
/// write). No `Copy` (it owns `Vec`s) and no `PartialEq` derive
/// (`sum`/`zero_threshold`/`custom_values` may be NaN markers). `schema`
/// is `i8` — the physical `Int8` column width, widened on decode.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct HistSampleRow {
    pub fingerprint: Fingerprint,
    pub unix_milli: i64,
    pub schema: i8,
    pub zero_threshold: f64,
    pub zero_count: u64,
    pub count: u64,
    pub sum: f64,
    pub pos_span_offsets: Vec<i32>,
    pub pos_span_lengths: Vec<u32>,
    pub pos_bucket_deltas: Vec<i64>,
    pub neg_span_offsets: Vec<i32>,
    pub neg_span_lengths: Vec<u32>,
    pub neg_bucket_deltas: Vec<i64>,
    pub custom_values: Vec<f64>,
    /// `counter_reset_hint` column (issue #125, migrations 27/28) — LAST,
    /// matching the SELECT list's trailing position (RowBinary is
    /// positional); pre-#125 rows read back the column `DEFAULT 0`
    /// (= Unknown).
    pub counter_reset_hint: u8,
}

impl HistSampleRow {
    /// Projects the value columns into [`HistogramColumns`] for
    /// `NativeHistogram::from_columns` (the trusted-storage decode; no
    /// re-validate — validation ran at the A4 ingest seam).
    pub fn to_columns(&self) -> HistogramColumns {
        HistogramColumns {
            schema: self.schema,
            zero_threshold: self.zero_threshold,
            zero_count: self.zero_count,
            count: self.count,
            sum: self.sum,
            pos_span_offsets: self.pos_span_offsets.clone(),
            pos_span_lengths: self.pos_span_lengths.clone(),
            pos_bucket_deltas: self.pos_bucket_deltas.clone(),
            neg_span_offsets: self.neg_span_offsets.clone(),
            neg_span_lengths: self.neg_span_lengths.clone(),
            neg_bucket_deltas: self.neg_bucket_deltas.clone(),
            custom_values: self.custom_values.clone(),
            counter_reset_hint: self.counter_reset_hint,
        }
    }
}

/// One `metric_hist_samples` row from
/// [`super::sample_sql::hist_sample_fetch_multi`] — the multi-metric
/// fan-out's histogram half, mirroring [`MultiSampleRow`]: rows group by
/// series ID (issue #623).
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct MultiHistSampleRow {
    pub fingerprint: Fingerprint,
    pub unix_milli: i64,
    pub schema: i8,
    pub zero_threshold: f64,
    pub zero_count: u64,
    pub count: u64,
    pub sum: f64,
    pub pos_span_offsets: Vec<i32>,
    pub pos_span_lengths: Vec<u32>,
    pub pos_bucket_deltas: Vec<i64>,
    pub neg_span_offsets: Vec<i32>,
    pub neg_span_lengths: Vec<u32>,
    pub neg_bucket_deltas: Vec<i64>,
    pub custom_values: Vec<f64>,
    /// See [`HistSampleRow::counter_reset_hint`] — LAST, matching the
    /// SELECT list (issue #125).
    pub counter_reset_hint: u8,
}

impl MultiHistSampleRow {
    /// Projects the value columns into [`HistogramColumns`] — the
    /// multi-metric counterpart of [`HistSampleRow::to_columns`].
    pub fn to_columns(&self) -> HistogramColumns {
        HistogramColumns {
            schema: self.schema,
            zero_threshold: self.zero_threshold,
            zero_count: self.zero_count,
            count: self.count,
            sum: self.sum,
            pos_span_offsets: self.pos_span_offsets.clone(),
            pos_span_lengths: self.pos_span_lengths.clone(),
            pos_bucket_deltas: self.pos_bucket_deltas.clone(),
            neg_span_offsets: self.neg_span_offsets.clone(),
            neg_span_lengths: self.neg_span_lengths.clone(),
            neg_bucket_deltas: self.neg_bucket_deltas.clone(),
            custom_values: self.custom_values.clone(),
            counter_reset_hint: self.counter_reset_hint,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_row_derives_are_usable() {
        let a = SampleRow {
            fingerprint: Fingerprint::from_raw(1),
            unix_milli: 1_000,
            value: 1.5,
        };
        let b = a;
        assert_eq!(a, b);
    }
}

/// #835 addendum: one row of a paired read ([`super::sample_sql::paired_fetch`]):
/// a float sample (`arm` 3, `v`) or a native-histogram sample (`arm` 1,
/// `h`'s one element).
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct PairedSampleRow {
    pub arm: u8,
    pub fingerprint: Fingerprint,
    pub t: i64,
    pub v: f64,
    pub h: Vec<super::rollup::HistTuple>,
}

/// Issue #904 part 4: one row of a request's merged listed read
/// ([`super::sample_sql::paired_fetch_merged`]): a [`PairedSampleRow`] and
/// `part`, the position of the read it is returned for.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct MergedPairedRow {
    pub part: u16,
    pub arm: u8,
    pub fingerprint: Fingerprint,
    pub t: i64,
    pub v: f64,
    pub h: Vec<super::rollup::HistTuple>,
}

impl MergedPairedRow {
    /// The read's position and its paired row.
    pub fn into_paired(self) -> (u16, PairedSampleRow) {
        (
            self.part,
            PairedSampleRow {
                arm: self.arm,
                fingerprint: self.fingerprint,
                t: self.t,
                v: self.v,
                h: self.h,
            },
        )
    }
}
