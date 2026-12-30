//! Issue #990: a read's rows as series, built while they arrive.
#![allow(dead_code)]

use pulsus_model::{Fingerprint, LabelSet};
use pulsus_promql::value::FetchedSeries;

use super::sample_rows::HistSampleRow;
use crate::ReadError;

/// One read's rows, each sample held once, in its series, from the moment
/// it arrives. Not built yet: it keeps nothing.
#[derive(Default)]
pub(super) struct Grouping {
    floats: Vec<FetchedSeries>,
}

impl Grouping {
    pub(super) fn float(&mut self, _fingerprint: Fingerprint, _t_ms: i64, _value: f64) {}

    pub(super) fn hist(&mut self, _row: HistSampleRow) {}

    pub(super) fn with_hists(self, _other: Self) -> Self {
        self
    }

    pub(super) fn finish<'l>(
        self,
        _of: impl Fn(Fingerprint) -> Option<(&'l str, &'l LabelSet)>,
    ) -> Result<Vec<FetchedSeries>, ReadError> {
        Ok(self.floats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn id(raw: u128) -> Fingerprint {
        Fingerprint::from_raw(raw)
    }

    fn hist_row(raw: u128, at_ms: i64, count: u64) -> HistSampleRow {
        HistSampleRow {
            fingerprint: id(raw),
            unix_milli: at_ms,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count,
            sum: count as f64,
            pos_span_offsets: vec![0],
            pos_span_lengths: vec![1],
            pos_bucket_deltas: vec![count as i64],
            neg_span_offsets: vec![],
            neg_span_lengths: vec![],
            neg_bucket_deltas: vec![],
            custom_values: vec![],
            counter_reset_hint: 0,
        }
    }

    /// Each kept sample as `id time value-bits`, a histogram's count after `h`.
    fn lines(series: &[FetchedSeries]) -> Vec<String> {
        let mut out = Vec::new();
        for one in series {
            for sample in &one.samples {
                out.push(match &sample.h {
                    Some(hist) => format!("{:?} {} h{}", one.fingerprint, sample.t_ms, hist.count),
                    None => format!(
                        "{:?} {} {:x}",
                        one.fingerprint,
                        sample.t_ms,
                        sample.v.to_bits()
                    ),
                });
            }
        }
        out
    }

    /// Floats and histograms interleaved as the two branches of one
    /// statement arrive: each series once, in ID order; a repeat dropped; at
    /// a time with a histogram no float; `0.0` and `-0.0` both kept; no
    /// series without labels.
    #[test]
    fn interleaved_parts_become_each_series_samples() {
        let labels: HashMap<Fingerprint, LabelSet> = [1u128, 2, 3, 5]
            .into_iter()
            .map(|raw| (id(raw), LabelSet::default()))
            .collect();
        let mut grouping = Grouping::default();
        grouping.hist(hist_row(2, 20, 7));
        grouping.float(id(1), 10, 1.0);
        grouping.float(id(1), 10, 1.0);
        grouping.float(id(1), 20, 0.0);
        grouping.float(id(1), 20, -0.0);
        grouping.hist(hist_row(2, 20, 7));
        grouping.hist(hist_row(2, 20, 8));
        grouping.float(id(2), 10, 3.0);
        grouping.float(id(2), 20, 4.0);
        grouping.hist(hist_row(3, 20, 9));
        grouping.float(id(2), 30, 5.0);
        grouping.float(id(4), 30, 6.0);
        grouping.float(id(5), 30, 7.0);
        let series = grouping
            .finish(|fp| labels.get(&fp).map(|set| ("m", set)))
            .unwrap();
        let of = |raw: u128, text: &str| format!("{:?} {text}", id(raw));
        assert_eq!(
            lines(&series),
            vec![
                of(1, "10 3ff0000000000000"),
                of(1, "20 0"),
                of(1, "20 8000000000000000"),
                of(2, "10 4008000000000000"),
                of(2, "20 h7"),
                of(2, "20 h8"),
                of(2, "30 4014000000000000"),
                of(3, "20 h9"),
                of(5, "30 401c000000000000"),
            ]
        );
        assert!(
            series
                .iter()
                .all(|one| one.metric_name.as_deref() == Some("m"))
        );
    }

    /// More equal-time rows than the short scan takes: a value the next
    /// series sends at the same time is its own, not a repeat.
    #[test]
    fn a_long_run_does_not_reach_into_the_next_series() {
        let labels = LabelSet::default();
        let mut grouping = Grouping::default();
        for raw in [1, 2] {
            for value in 0..20 {
                grouping.float(id(raw), 10, value as f64);
                grouping.float(id(raw), 10, value as f64);
            }
        }
        let series = grouping.finish(|_| Some(("m", &labels))).unwrap();
        let counts: Vec<usize> = series.iter().map(|one| one.samples.len()).collect();
        assert_eq!(counts, vec![20, 20]);
    }

    /// Two statements' halves, each with a histogram still arriving when it
    /// ends, are one read.
    #[test]
    fn floats_and_histograms_read_apart_are_joined() {
        let labels = LabelSet::default();
        let (mut floats, mut hists) = (Grouping::default(), Grouping::default());
        floats.float(id(1), 10, 1.0);
        floats.float(id(1), 20, 2.0);
        hists.hist(hist_row(1, 20, 7));
        hists.hist(hist_row(2, 20, 8));
        let series = floats
            .with_hists(hists)
            .finish(|_| Some(("m", &labels)))
            .unwrap();
        let of = |raw: u128, text: &str| format!("{:?} {text}", id(raw));
        assert_eq!(
            lines(&series),
            vec![of(1, "10 3ff0000000000000"), of(1, "20 h7"), of(2, "20 h8")]
        );
    }

    /// A stored histogram that cannot be decoded is an error for a series
    /// that is answered and nothing for one without labels, whichever comes
    /// first.
    #[test]
    fn an_undecodable_histogram_is_an_error_only_where_its_series_is_answered() {
        let labels = LabelSet::default();
        let finished = |broken: u128, other: u128| {
            let mut grouping = Grouping::default();
            let mut rows = [hist_row(broken, 10, 7), hist_row(other, 10, 7)];
            rows[0].pos_span_lengths.push(1);
            rows.sort_by_key(|row| row.fingerprint);
            for row in rows {
                grouping.hist(row);
            }
            grouping.finish(|fp| (fp != id(2)).then_some(("m", &labels)))
        };
        assert!(finished(1, 2).is_err());
        assert!(finished(3, 2).is_err());
        assert_eq!(lines(&finished(2, 1).unwrap()).len(), 1);
        assert_eq!(lines(&finished(2, 3).unwrap()).len(), 1);
    }

    /// 100,000 rows arriving one by one are held at 24 bytes each and what
    /// the growing series has spare, not kept as rows beside their samples.
    #[test]
    fn a_row_is_held_once_as_a_sample() {
        let mut grouping = Grouping::default();
        for at in 0..100_000i64 {
            grouping.float(id((at / 1000) as u128), at, 1.0);
        }
        let samples = grouping.floats.iter().map(|one| &one.samples);
        let held: usize = samples.clone().map(Vec::len).sum();
        assert_eq!(held, 100_000);
        let slots: usize = samples.map(Vec::capacity).sum();
        assert!(slots <= 100_024, "{slots}");
    }
}
