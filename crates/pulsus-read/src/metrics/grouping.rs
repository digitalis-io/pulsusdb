//! Issue #990: a read's rows as series, built while they arrive.

use pulsus_clickhouse::request_memory;
use pulsus_model::{Fingerprint, LabelSet};
use pulsus_promql::value::{FetchedSeries, Labels, Sample};

use super::exec::{RunDedup, emit_histogram_run, paired_hist, paired_is_hist, to_promql_labels};
use super::sample_rows::{HistSampleRow, PairedSampleRow};
use crate::ReadError;

/// One read's rows, each sample held once, in its series, from the moment
/// it arrives. Each part arrives in `(fingerprint, time)` order; the parts
/// may interleave.
#[derive(Default)]
pub(super) struct Grouping {
    floats: Vec<FetchedSeries>,
    hists: Vec<FetchedSeries>,
    run: RunDedup,
    /// The histogram rows of one series at one millisecond, until the next.
    hist_run: Vec<HistSampleRow>,
    /// Series with a stored histogram that cannot be decoded: an error for a
    /// series that has labels, as one without is left out.
    broken: Vec<(Fingerprint, ReadError)>,
}

/// The samples of `fingerprint`, the last series of `part` or a new one,
/// named and labelled at the end. `on_new` is told of a new one.
fn samples_of(
    part: &mut Vec<FetchedSeries>,
    fingerprint: Fingerprint,
    on_new: impl FnOnce(),
) -> &mut Vec<Sample> {
    if part
        .last()
        .is_none_or(|last| last.fingerprint != fingerprint)
    {
        on_new();
        if let Some(last) = part.last_mut() {
            last.samples.shrink_to_fit();
        }
        part.push(FetchedSeries {
            fingerprint,
            metric_name: None,
            labels: Labels::new(Vec::new()),
            samples: Vec::new(),
            start_ts: None,
            raw_overlay: None,
        });
    }
    &mut part.last_mut().expect("just pushed").samples
}

impl Grouping {
    pub(super) fn is_empty(&self) -> bool {
        self.floats.is_empty() && self.hists.is_empty() && self.hist_run.is_empty()
    }

    pub(super) fn float(&mut self, fingerprint: Fingerprint, t_ms: i64, value: f64) {
        let samples = samples_of(&mut self.floats, fingerprint, || self.run.end_run());
        self.run.push_float(samples, t_ms, value);
    }

    pub(super) fn hist(&mut self, row: HistSampleRow) {
        if self.hist_run.first().is_some_and(|first| {
            (first.fingerprint, first.unix_milli) != (row.fingerprint, row.unix_milli)
        }) {
            self.end_hist_run();
        }
        self.hist_run.push(row);
    }

    fn end_hist_run(&mut self) {
        if let Some(first) = self.hist_run.first() {
            let samples = samples_of(&mut self.hists, first.fingerprint, || {});
            if let Err(error) = emit_histogram_run(samples, first.unix_milli, &self.hist_run) {
                self.broken.push((first.fingerprint, error));
            }
            self.hist_run.clear();
        }
    }

    pub(super) fn paired(&mut self, row: PairedSampleRow) {
        if !paired_is_hist(&row) {
            self.float(row.fingerprint, row.unix_milli, row.value);
        } else if let Some(hist) = paired_hist(row) {
            self.hist(hist);
        }
    }

    /// `self` with the histogram samples of `other`.
    pub(super) fn with_hists(mut self, other: Self) -> Self {
        self.hists = other.hists;
        self.hist_run = other.hist_run;
        self.broken = other.broken;
        self
    }

    /// The series, in ID order. A series `of` names no labels for is left
    /// out (issue #623).
    pub(super) fn finish<'l>(
        mut self,
        of: impl Fn(Fingerprint) -> Option<(&'l str, &'l LabelSet)>,
    ) -> Result<Vec<FetchedSeries>, ReadError> {
        self.end_hist_run();
        for (fingerprint, error) in self.broken {
            if of(fingerprint).is_some() {
                return Err(error);
            }
        }
        let mut series = if self.hists.is_empty() {
            self.floats
        } else {
            both(self.floats, self.hists)
        };
        series.retain_mut(|one| {
            if request_memory::stopped() {
                return false;
            }
            let Some((name, labels)) = of(one.fingerprint) else {
                return false;
            };
            one.metric_name = Some(name.to_string());
            one.labels = to_promql_labels(labels);
            true
        });
        Ok(series)
    }
}

/// The two parts' series in ID order, a series of both once.
fn both(floats: Vec<FetchedSeries>, hists: Vec<FetchedSeries>) -> Vec<FetchedSeries> {
    let mut out = Vec::with_capacity(floats.len().max(hists.len()));
    let mut floats = floats.into_iter().peekable();
    for mut hist in hists {
        // Issue #990: a request told to stop joins no more; it goes no
        // further than its next wait, so the part is not used.
        if request_memory::stopped() {
            break;
        }
        out.extend(std::iter::from_fn(|| {
            floats.next_if(|next| next.fingerprint < hist.fingerprint)
        }));
        if let Some(own) = floats.next_if(|next| next.fingerprint == hist.fingerprint) {
            hist.samples = joined(own.samples, hist.samples);
        }
        out.push(hist);
    }
    out.extend(floats);
    out
}

/// One series' two parts as one.
fn joined(floats: Vec<Sample>, hists: Vec<Sample>) -> Vec<Sample> {
    let mut out = Vec::with_capacity(floats.len() + hists.len());
    let at = |sample: &Sample| sample.t_ms;
    let Ok(()) = hists_win(floats, at, hists, at, |kept| {
        let (Kept::Float(sample) | Kept::Hist(sample)) = kept;
        out.push(sample);
        Ok::<(), std::convert::Infallible>(())
    });
    out
}

/// What [`hists_win`] keeps.
pub(super) enum Kept<F, H> {
    Float(F),
    Hist(H),
}

/// Issue #494 §7: one series' floats and histograms, handed on in time
/// order; at a time with a histogram no float is.
pub(super) fn hists_win<F, H, E>(
    floats: impl IntoIterator<Item = F>,
    float_at: impl Fn(&F) -> i64,
    hists: impl IntoIterator<Item = H>,
    hist_at: impl Fn(&H) -> i64,
    mut keep: impl FnMut(Kept<F, H>) -> Result<(), E>,
) -> Result<(), E> {
    let mut floats = floats.into_iter().peekable();
    for hist in hists {
        let at = hist_at(&hist);
        while let Some(float) = floats.next_if(|float| float_at(float) < at) {
            keep(Kept::Float(float))?;
        }
        while floats.next_if(|float| float_at(float) == at).is_some() {}
        keep(Kept::Hist(hist))?;
    }
    floats.try_for_each(|float| keep(Kept::Float(float)))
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

    /// Issue #990: a read whose request was told to stop joins no series'
    /// floats and histograms, and names none.
    #[tokio::test]
    async fn a_stopped_read_joins_no_more_series() {
        let labels = LabelSet::default();
        let read = || {
            let mut grouping = Grouping::default();
            for raw in [1, 2] {
                grouping.float(id(raw), 10, 1.0);
                grouping.hist(hist_row(raw, 20, 3));
            }
            let series = grouping.finish(|_| Some(("m", &labels))).expect("series");
            let joined = series.iter().filter(|one| one.samples.len() == 2);
            (joined.count(), series.len())
        };
        // Each series is asked for as it is joined, then as it is named.
        for (asks, want) in [(0, (0, 0)), (3, (1, 1)), (4, (2, 2))] {
            let request = request_memory::Requests::default().enter("/q", "id");
            request.stop_after(asks);
            let read = request_memory::scope(request, async { read() }).await;
            assert_eq!(read, want, "joined, named after {asks}");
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
