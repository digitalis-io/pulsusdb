//! Issue #549: the grouped instant read's result-row shapes, mirroring
//! [`super::sample_rows`]'s `#[derive(Row)]` convention — deserialized
//! straight off `ChClient::query_stream`.
//!
//! **Two shapes, not one.** `sum`/`avg`/`min`/`max` return a `Float64`
//! answer beside a `UInt8` flags byte; `count`/`group` return a `UInt32`
//! answer and no flags column at all, because they count a histogram
//! member like any other and so have nothing to report about the channel
//! a group's members came from. A single five-column struct would decode
//! a four-column result set as a column-count mismatch.

use pulsus_clickhouse::Row;
use serde::{Deserialize, Serialize};

/// One run row from [`super::render::grouped::grouped_fetch`]'s `sum`,
/// `avg`, `min` and `max` templates: `SELECT gid, min(gi) AS gi_start,
/// max(gi) AS gi_end, any(agg) AS agg, any(flags) AS flags`.
///
/// No `PartialEq` derive — `agg` is a NaN payload whenever the group's
/// members were all NaN, and a derived `==` would report two identical
/// rows unequal.
#[derive(Debug, Clone, Copy, Row, Serialize, Deserialize)]
pub struct GroupedRunRow {
    pub gid: u32,
    pub gi_start: u32,
    pub gi_end: u32,
    pub agg: f64,
    /// Bit 0: the group had a float member at this grid index. Bit 1: it
    /// had a histogram member. A plain `min`/`max` ignores histogram
    /// members, so bit 0 clear is the reference's not-seen rule and the
    /// reader drops the group there. Every other op with flags, `min`/`max`
    /// with a number applied first among them, is read again from its
    /// samples when bit 1 is set in any run.
    pub flags: u8,
}

/// One run row from the `count`/`group` templates: `SELECT gid,
/// min(gi) AS gi_start, max(gi) AS gi_end, any(agg) AS agg`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct GroupedCountRow {
    pub gid: u32,
    pub gi_start: u32,
    pub gi_end: u32,
    pub agg: u32,
}

/// Issue #579: one row of a shape-A statement
/// ([`super::render::grouped::range_aggregate_fetch`]): `SELECT gid, gi, agg`,
/// where `gid` is the group's labels (part 3). The row whose `gid` is
/// [`super::render::grouped::HISTOGRAM_SENTINEL_KEY`] carries the window's
/// histogram sample count in `agg` and is never part of the answer.
///
/// `agg` decodes as `Nullable(Float64)`: the server types the union's
/// column from the sentinel's scalar subquery, which is nullable. No row
/// carries a NULL — a count is never NULL, and an aggregate is computed
/// only over a non-empty group — and the reader refuses one if it does.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct RangeAggRow {
    pub gid: Vec<(String, String)>,
    pub gi: u32,
    pub agg: Option<f64>,
}

/// Issue #989 step P2: the verdict statement's one row
/// ([`super::grouped_sql::match_verdict_fetch`]): `e1` 1 for a duplicate
/// signature on the "one" side, with the signature and the pair.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct MatchVerdictRow {
    pub e1: u8,
    pub sig: Vec<(String, String)>,
    pub sample: Vec<(String, String)>,
    pub duplicate: Vec<(String, String)>,
}

/// Issue #989 step 1: one row of a keyed `without` level statement
/// (`level_aggregate_fetch`'s keyed form). `arm` 0: a data row, its group
/// by number `gx`, `gid` empty; 1: a sentinel, keyed by `gid` as in
/// [`RangeAggRow`]; 2: group `gx`'s key `gid`, once, `gi` 0, `agg` NULL.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct KeyedAggRow {
    pub arm: u8,
    pub gx: u32,
    pub gid: Vec<(String, String)>,
    pub gi: u32,
    pub agg: Option<f64>,
}

/// P4b: one row of a level node's statement: arm 5 a run, arm 0 the built
/// point the scan observed (in `agg`), arm 4 `hist_n` (in the column `t`).
#[derive(Debug, Clone, Copy, Row, Serialize, Deserialize)]
pub struct LevelRunRow {
    pub arm: u8,
    pub gid: u32,
    pub gi_start: u32,
    pub gi_end: u32,
    pub agg: f64,
    pub flags: u8,
    #[serde(rename = "t")]
    pub hist_n: i64,
}

/// Issue #989 step P8a: one row of an aggregate's statement
/// ([`super::render::stages`]): a number's points in step order. Number 0:
/// facts.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct RunsRow {
    pub sn: u32,
    pub points: Vec<(u32, f64)>,
}

impl RunsRow {
    /// The runs of consecutive steps with one value.
    pub fn runs(&self) -> impl Iterator<Item = pulsus_promql::Span> + '_ {
        self.points
            .chunk_by(|(step, value), (next, then)| {
                step + 1 == *next && value.to_bits() == then.to_bits()
            })
            .map(|run| pulsus_promql::Span {
                start: run[0].0,
                end: run[run.len() - 1].0,
                value: run[0].1,
            })
    }
}

impl GroupedRunRow {
    pub fn into_run(self) -> super::grouped::Run {
        super::grouped::Run {
            gid: self.gid,
            gi_start: self.gi_start,
            gi_end: self.gi_end,
            agg: self.agg,
            flags: Some(self.flags),
        }
    }
}

impl GroupedCountRow {
    pub fn into_run(self) -> super::grouped::Run {
        super::grouped::Run {
            gid: self.gid,
            gi_start: self.gi_start,
            gi_end: self.gi_end,
            agg: f64::from(self.agg),
            flags: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `count` answer reaches the fold as a float with no flags, and a
    /// `max` answer keeps the flags byte the drop rule reads.
    #[test]
    fn the_two_row_shapes_convert_into_one_run_type() {
        let counted = GroupedCountRow {
            gid: 3,
            gi_start: 0,
            gi_end: 7,
            agg: 42,
        }
        .into_run();
        assert_eq!(counted.gid, 3);
        assert_eq!(counted.agg.to_bits(), 42.0f64.to_bits());
        assert_eq!(counted.flags, None);

        let extremum = GroupedRunRow {
            gid: 1,
            gi_start: 2,
            gi_end: 2,
            agg: f64::NAN,
            flags: 1,
        }
        .into_run();
        assert!(extremum.agg.is_nan());
        assert_eq!(extremum.flags, Some(1));
    }
}
