//! Issue #917: the grouped test set of `live_metrics_grouped.rs`, shared
//! with the memory route's suite through `#[path]`. Moved without change
//! of content; the items are public so both includers read them.

#![allow(dead_code)]

use pulsus_model::STALE_NAN_BITS;

/// One fixture series: its identity and its samples, as literals.
#[derive(Debug, Clone)]
pub struct Series {
    pub fp: u64,
    pub metric: String,
    pub labels: Vec<(String, String)>,
    /// `(unix_milli, value bits)` — bits so a NaN payload is a literal.
    pub samples: Vec<(i64, u64)>,
    /// Timestamps carrying the one fixed histogram shape.
    pub hist_samples: Vec<i64>,
}

pub fn lbl(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// A distinct quiet NaN per fingerprint, so "which member's payload
/// survived" is answerable from the bits rather than from "it is a NaN".
/// Never [`STALE_NAN_BITS`], which is a different marker with a different
/// meaning on this path.
pub fn nan_bits(fp: u64) -> u64 {
    let bits = 0x7FF8_0000_0000_0000u64 | fp;
    assert_ne!(bits, STALE_NAN_BITS);
    bits
}

/// The differential corpus: 606 series over one metric.
///
/// ```text
///   fp            labels                            samples
///   1..=606       status, zone, instance, handler
///   (most)        status = ["200","404","500","503"][fp % 4]
///                 zone   = ["a","b"][fp % 2]         11 floats, 60 s apart
///   fp % 37 == 0                                     only the first 3, so
///                                                    the lookback expires
///   495..=505     status = "allnan"                  11 NaNs, a DISTINCT
///                                                    payload per fingerprint
///   601..=604     status = "hist"                    no float, 11 histograms
///   605..=606     status = "mixed"                   floats AND histograms
/// ```
///
/// `allnan` is the all-NaN extremum group; `hist` and `mixed` are the
/// groups the flags column separates.
pub const WIDE_METRIC: &str = "grouped_wide";
pub const WIDE_POINTS: i64 = 10;

pub fn wide_corpus(t: i64) -> Vec<Series> {
    let start = t - 600_000;
    let mut out = Vec::new();
    for fp in 1..=606u64 {
        let (status, samples, hist): (String, Vec<(i64, u64)>, Vec<i64>) =
            if (495..=505).contains(&fp) {
                (
                    "allnan".to_string(),
                    (0..=WIDE_POINTS)
                        .map(|k| (start + k * 60_000, nan_bits(fp)))
                        .collect(),
                    Vec::new(),
                )
            } else if (601..=604).contains(&fp) {
                (
                    "hist".to_string(),
                    Vec::new(),
                    (0..=WIDE_POINTS).map(|k| start + k * 60_000).collect(),
                )
            } else if (605..=606).contains(&fp) {
                (
                    "mixed".to_string(),
                    (0..=WIDE_POINTS)
                        .map(|k| (start + k * 60_000, (fp as f64 + k as f64 * 0.5).to_bits()))
                        .collect(),
                    // 30 s off the grid, so the float is never shadowed at the
                    // same millisecond and both channels reach the group.
                    (0..WIDE_POINTS)
                        .map(|k| start + k * 60_000 + 30_000)
                        .collect(),
                )
            } else {
                let last = if fp % 37 == 0 { 2 } else { WIDE_POINTS };
                (
                    ["200", "404", "500", "503"][(fp % 4) as usize].to_string(),
                    (0..=last)
                        .map(|k| (start + k * 60_000, (fp as f64 + k as f64 * 0.5).to_bits()))
                        .collect(),
                    Vec::new(),
                )
            };
        out.push(Series {
            fp,
            metric: WIDE_METRIC.to_string(),
            labels: lbl(&[
                ("status", &status),
                ("zone", ["a", "b"][(fp % 2) as usize]),
                ("instance", &format!("i{}", fp % 7)),
                ("handler", &format!("h{}", fp % 3)),
            ]),
            samples,
            hist_samples: hist,
        });
    }
    out
}

/// The twelve combinations: four aggregations over three grouping forms.
pub fn twelve_queries() -> Vec<String> {
    let mut out = Vec::new();
    for op in ["max", "min", "count", "group"] {
        out.push(format!("{op} by (status) ({WIDE_METRIC})"));
        out.push(format!("{op} without (instance, handler) ({WIDE_METRIC})"));
        out.push(format!("{op}({WIDE_METRIC})"));
    }
    out
}
