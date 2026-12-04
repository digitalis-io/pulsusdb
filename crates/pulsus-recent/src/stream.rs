//! Issue #917: one series' float samples as one bit-packed stream.
//!
//! Each timestamp is written as the change in its distance from the
//! previous one (delta of delta), each value as its bits XOR the previous
//! value's bits, so every value comes back bit for bit. A flag marks a
//! stream whose samples are evenly spaced, so a read counts them without
//! decoding. A stream that is evenly spaced and whose value has never
//! changed holds no bytes at all (inline): its fixed fields describe every
//! sample until the first change.

/// One series' float samples, `(unix_milli, value bits)` ascending.
#[derive(Debug, Default, Clone)]
pub struct FloatStream {
    /// The stream, most significant bit first.
    bytes: Vec<u8>,
    /// Samples held.
    n: u32,
    /// Bits used in the last byte: 0 empty, else 1..=8.
    tail_bits: u8,
    /// XOR window: leading zeros (0xFF: none set yet).
    lead: u8,
    /// XOR window: trailing zeros.
    trail: u8,
    /// 0 while every interval after the first sample equals `last_delta`.
    irregular: u8,
    last_t: i64,
    last_delta: i64,
    last_bits: u64,
}

impl FloatStream {
    /// Appends a sample; the caller keeps `(t, bits) >= last()`.
    pub fn append(&mut self, _t: i64, _bits: u64) {}

    /// Holds samples and no bytes.
    pub fn is_inline(&self) -> bool {
        false
    }

    /// The newest sample.
    pub fn last(&self) -> Option<(i64, u64)> {
        None
    }

    /// The oldest sample's stamp.
    pub fn first_t(&self) -> Option<i64> {
        None
    }

    /// The samples with `lo < t <= hi`.
    pub fn count_in(&self, _lo: i64, _hi: i64) -> usize {
        0
    }

    /// Samples held.
    pub fn len(&self) -> u32 {
        0
    }

    /// No samples held.
    pub fn is_empty(&self) -> bool {
        true
    }

    /// The buffer's capacity in bytes.
    pub fn capacity(&self) -> usize {
        0
    }

    /// Gives back the buffer's spare capacity.
    pub fn shrink_to_fit(&mut self) {}

    /// Test only: `iter()` calls on this thread.
    #[cfg(test)]
    pub fn iter_calls() -> u64 {
        0
    }

    /// Test only: samples an inline iterator produced on this thread.
    #[cfg(test)]
    pub fn inline_steps() -> u64 {
        0
    }

    /// `(t, bits)` in stored order; allocates nothing.
    pub fn iter(&self) -> Iter<'_> {
        Iter { _buf: &self.bytes }
    }

    /// The samples with `t > lo`.
    pub fn iter_after(&self, _lo: i64) -> Iter<'_> {
        self.iter()
    }

    /// Drops the samples with `t < cutoff`; true when it re-encoded.
    pub fn trim_before(&mut self, _cutoff: i64, _scratch: &mut Vec<(i64, u64)>) -> bool {
        false
    }

    /// Clears the stream, keeping its allocation, and appends each sample.
    pub fn refill(&mut self, _samples: &[(i64, u64)]) {}

    /// The allocator's block for the buffer plus 8, or 0 with no buffer.
    pub fn block(&self) -> u64 {
        0
    }
}

/// The samples of a [`FloatStream`].
pub struct Iter<'a> {
    _buf: &'a [u8],
}

impl Iterator for Iter<'_> {
    type Item = (i64, u64);

    fn next(&mut self) -> Option<(i64, u64)> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000;
    const T0: i64 = 1_796_336_000_000;

    fn build(samples: &[(i64, u64)]) -> FloatStream {
        let mut s = FloatStream::default();
        for &(t, bits) in samples {
            s.append(t, bits);
        }
        s
    }

    fn xorshift(seed: u64) -> impl FnMut() -> u64 {
        let mut x = seed;
        move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        }
    }

    const NAN_PAYLOAD: u64 = 0x7FF8_0000_0000_0001;
    const STALE: u64 = 0x7FF0_0000_0000_0002;

    /// The X1 patterns, by name.
    fn patterns() -> Vec<(&'static str, Vec<(i64, u64)>)> {
        let constant: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 30 * S, 5.0f64.to_bits()))
            .collect();
        let mut v = 0.0f64;
        let counter: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                v += 0.5 * (1 + k % 7) as f64;
                (T0 + k * 15 * S, v.to_bits())
            })
            .collect();
        let mut next = xorshift(1);
        let gauge: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 10 * S, f64::from_bits(next()).to_bits()))
            .collect();
        let special = [
            NAN_PAYLOAD,
            STALE,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            (-0.0f64).to_bits(),
            0.0f64.to_bits(),
            u64::MAX,
        ];
        let specials: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                let bits = if k % 2 == 0 {
                    special[(k as usize / 2) % special.len()]
                } else {
                    (100.0 + k as f64 / 4.0).to_bits()
                };
                (T0 + k * 15 * S, bits)
            })
            .collect();
        let gaps = [1, 15 * S, 9 * 60 * S, 1i64 << 40];
        let mut t = T0;
        let sparse: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                if k > 0 {
                    t += gaps[k % gaps.len()];
                }
                (t, (k as f64).to_bits())
            })
            .collect();
        let repeats = vec![(T0, 9), (T0, 9), (T0 + 1, 1), (T0 + 1, 2)];
        vec![
            ("constant", constant),
            ("counter", counter),
            ("gauge", gauge),
            ("specials", specials),
            ("sparse", sparse),
            ("repeats", repeats),
        ]
    }

    /// X3's generator: `count` sorted sequences from one xorshift state.
    fn sequences(count: usize) -> Vec<Vec<(i64, u64)>> {
        let specials = [
            f64::NAN.to_bits(),
            STALE,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            (-0.0f64).to_bits(),
            0u64,
            1,
            u64::MAX,
            NAN_PAYLOAD,
        ];
        let mut next = xorshift(0x9E37_79B9_7F4A_7C15);
        (0..count)
            .map(|_| {
                let n = (next() % 200) as usize;
                let mut t = (next() as i64) >> 2;
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    let step = match next() % 6 {
                        0 => 0,
                        1 => 15 * S,
                        2 => (next() % 1_000_000) as i64,
                        3 => -((next() % 1_000) as i64),
                        4 => 8_192 * (next() % 3) as i64,
                        _ => next() as i64,
                    };
                    t = t.wrapping_add(step);
                    let bits = match next() % 6 {
                        0 => specials[(next() % specials.len() as u64) as usize],
                        1 => ((next() >> 40) as f64).to_bits(),
                        2 => (1_000.0 + (next() % 1_000) as f64 / 100.0).to_bits(),
                        _ => next(),
                    };
                    v.push((t, bits));
                }
                v.sort();
                v
            })
            .collect()
    }

    /// **X1**: every pattern reads back exactly, compared as `(i64, u64)`;
    /// evenly spaced patterns keep the flag clear, the sparse one sets it.
    #[test]
    fn x1_every_pattern_reads_back_bit_for_bit() {
        for (name, input) in patterns() {
            let s = build(&input);
            let got: Vec<(i64, u64)> = s.iter().collect();
            assert_eq!(got, input, "{name}");
            assert_eq!(s.len() as usize, input.len(), "{name}");
            match name {
                "constant" | "counter" => assert_eq!(s.irregular, 0, "{name}"),
                "sparse" => assert_eq!(s.irregular, 1, "{name}"),
                _ => {}
            }
        }
    }

    /// **X2**: a delta of delta at each edge of each time bucket.
    #[test]
    fn x2_each_time_bucket_edge_round_trips() {
        let dods: [i64; 12] = [
            -8_193, -8_192, 8_191, 8_192, -65_537, -65_536, 65_535, 65_536, -524_289, -524_288,
            524_287, 524_288,
        ];
        for dod in dods {
            let d = 1_000_000;
            let input = vec![
                (T0, 1),
                (T0 + d, 2),
                (T0 + 2 * d + dod, 3),
                (T0 + 3 * d + 2 * dod, 4),
            ];
            let s = build(&input);
            assert_eq!(s.iter().collect::<Vec<_>>(), input, "dod {dod}");
        }
        let mut t = T0;
        let mut delta = 1_000_000;
        let mut input = vec![(t, 0u64)];
        for (k, dod) in dods.iter().enumerate() {
            delta += dod;
            t += delta;
            input.push((t, k as u64));
        }
        let s = build(&input);
        assert_eq!(
            s.iter().collect::<Vec<_>>(),
            input,
            "every edge in one stream"
        );
    }

    /// **X3**: 20,000 generated sequences round-trip.
    #[test]
    fn x3_generated_sequences_round_trip() {
        let all = sequences(20_000);
        let non_empty = all.iter().filter(|v| !v.is_empty()).count();
        assert!(non_empty >= 19_000, "{non_empty} non-empty");
        let mut bad = 0;
        for v in &all {
            if build(v).iter().collect::<Vec<_>>() != *v {
                bad += 1;
            }
        }
        assert_eq!(bad, 0, "sequences that did not read back");
    }

    /// **X4**: an unchanged evenly spaced series holds no bytes; one change
    /// costs a few hundred bytes over 1,000 samples.
    #[test]
    fn x4_an_unchanged_series_is_inline_and_one_change_is_small() {
        let flat: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 30 * S, 5.0f64.to_bits()))
            .collect();
        let s = build(&flat);
        assert!(s.is_inline());
        assert!(s.bytes.is_empty());
        assert_eq!(s.bytes.capacity(), 0);
        assert_eq!(s.iter().collect::<Vec<_>>(), flat);

        let once: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                (
                    T0 + k * 30 * S,
                    if k < 500 { 5.0f64 } else { 6.0 }.to_bits(),
                )
            })
            .collect();
        let s = build(&once);
        assert!(!s.is_inline());
        assert_eq!(s.len(), 1_000);
        assert!(s.bytes.len() <= 280, "{} bytes", s.bytes.len());
        assert_eq!(s.iter().collect::<Vec<_>>(), once);
    }

    /// The `(lo, hi)` pairs X5 reads: each stamp and its neighbours, at
    /// most 400 pairs.
    fn pairs(input: &[(i64, u64)]) -> Vec<(i64, i64)> {
        let mut edges: Vec<i64> = input
            .iter()
            .flat_map(|&(t, _)| [t.saturating_sub(1), t, t.saturating_add(1)])
            .collect();
        edges.sort();
        edges.dedup();
        if edges.is_empty() {
            return Vec::new();
        }
        let pick = |k: usize| edges[k * (edges.len() - 1) / 19];
        let mut out = Vec::new();
        for a in 0..20 {
            for b in 0..20 {
                out.push((pick(a), pick(b)));
            }
        }
        out
    }

    /// **X5**: `count_in` equals the decoded count at every edge, and an
    /// evenly spaced stream is counted without decoding.
    #[test]
    fn x5_count_in_equals_the_decode_and_a_regular_stream_is_not_decoded() {
        let mut inputs: Vec<Vec<(i64, u64)>> = patterns().into_iter().map(|(_, v)| v).collect();
        inputs.extend(sequences(50));
        let mut regular = 0;
        for input in &inputs {
            let s = build(input);
            let all: Vec<(i64, u64)> = s.iter().collect();
            let cases: Vec<((i64, i64), usize)> = pairs(input)
                .into_iter()
                .map(|(lo, hi)| {
                    (
                        (lo, hi),
                        all.iter().filter(|e| lo < e.0 && e.0 <= hi).count(),
                    )
                })
                .collect();
            let before = FloatStream::iter_calls();
            for ((lo, hi), want) in cases {
                assert_eq!(s.count_in(lo, hi), want, "({lo}, {hi}]");
            }
            if s.irregular == 0 {
                regular += 1;
                assert_eq!(
                    FloatStream::iter_calls(),
                    before,
                    "a regular stream was decoded"
                );
            }
        }
        assert!(regular >= 2, "{regular} regular streams");
        for bits in [(1, 2), (1, 1)] {
            let wide = build(&[(i64::MIN, bits.0), (1, bits.1)]);
            assert_eq!(wide.count_in(0, 1), 1, "the interval past i64::MAX");
            assert_eq!(wide.count_in(i64::MIN, 1), 1);
        }
    }

    /// The X6 and X7 inline streams, by name.
    fn inline_streams() -> Vec<(&'static str, Vec<(i64, u64)>)> {
        vec![
            (
                "1,000 at 30 s",
                (0..1_000).map(|k| (T0 + k * 30 * S, 7)).collect(),
            ),
            ("one sample", vec![(T0, 7)]),
            ("five at one stamp", vec![(T0, 7); 5]),
        ]
    }

    /// **X6**: `iter_after` equals the filter; an inline read starts at its
    /// first sample after `lo` and produces nothing it does not return; a
    /// sample stamped `i64::MIN` is kept.
    #[test]
    fn x6_iter_after_starts_an_inline_read_where_it_returns() {
        let m = build(&[(i64::MIN, 1), (1, 2)]);
        assert_eq!(m.iter().collect::<Vec<_>>(), vec![(i64::MIN, 1), (1, 2)]);

        let los = [
            T0 - 1,
            T0,
            T0 + 899 * 30 * S,
            T0 + 899 * 30 * S + 1,
            T0 + 1_000 * 30 * S,
        ];
        let changed: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 30 * S, if k < 500 { 7 } else { 8 }))
            .collect();
        let encoded = build(&changed);
        assert!(!encoded.is_inline());
        for lo in los {
            let want: Vec<(i64, u64)> = changed.iter().copied().filter(|e| e.0 > lo).collect();
            assert_eq!(
                encoded.iter_after(lo).collect::<Vec<_>>(),
                want,
                "encoded, lo {lo}"
            );
        }
        for (name, input) in inline_streams() {
            let s = build(&input);
            assert!(s.is_inline(), "{name}");
            for lo in los {
                let want: Vec<(i64, u64)> = input.iter().copied().filter(|e| e.0 > lo).collect();
                let before = FloatStream::inline_steps();
                let got: Vec<(i64, u64)> = s.iter_after(lo).collect();
                let steps = FloatStream::inline_steps() - before;
                assert_eq!(got, want, "{name}, lo {lo}");
                assert_eq!(steps, got.len() as u64, "{name}, lo {lo}: samples produced");
            }
        }
        let s = build(&inline_streams()[0].1);
        let before = FloatStream::inline_steps();
        assert_eq!(s.iter_after(T0 + 899 * 30 * S).count(), 100);
        assert_eq!(FloatStream::inline_steps() - before, 100);
    }

    /// **X7**: an inline trim is arithmetic: no decode, no buffer, no
    /// re-encode.
    #[test]
    fn x7_an_inline_trim_is_arithmetic() {
        let cutoffs = [
            T0,
            T0 + 1,
            T0 + 30 * S,
            T0 + 998 * 30 * S,
            T0 + 999 * 30 * S,
            T0 + 1_000 * 30 * S,
        ];
        for (name, input) in inline_streams() {
            for cutoff in cutoffs {
                let mut s = build(&input);
                assert!(s.is_inline(), "{name}");
                let mut scratch = Vec::new();
                let before = FloatStream::iter_calls();
                let rebuilt = s.trim_before(cutoff, &mut scratch);
                let calls = FloatStream::iter_calls() - before;
                assert!(!rebuilt, "{name}, cutoff {cutoff}: re-encoded");
                assert_eq!(calls, 0, "{name}, cutoff {cutoff}: decoded");
                let want: Vec<(i64, u64)> =
                    input.iter().copied().filter(|e| e.0 >= cutoff).collect();
                assert_eq!(
                    s.iter().collect::<Vec<_>>(),
                    want,
                    "{name}, cutoff {cutoff}"
                );
                assert_eq!(s.len() as usize, want.len(), "{name}, cutoff {cutoff}");
                assert_eq!(s.is_inline(), !want.is_empty(), "{name}, cutoff {cutoff}");
                assert_eq!(s.bytes.capacity(), 0, "{name}, cutoff {cutoff}");
                if want.len() == 1 {
                    assert_eq!(s.last_delta, 0, "{name}, cutoff {cutoff}");
                }
            }
        }
    }
}
