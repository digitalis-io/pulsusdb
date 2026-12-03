//! Issue #917: the bytes one server sends another for a PromQL instant
//! query's samples. Both ends run the same build (the peer list only
//! counts a peer that reports the same one), so the layout is internal and
//! fixed only by its round-trip tests.
//!
//! **Request:** the tenant; the allowance, the most bytes the asking server
//! will hold for this answer; per read its name prefix, window and ids
//! ascending, each id as its low 96 bits (the read's prefix supplies the
//! top 32).
//!
//! **Answer:** complete or incomplete (incomplete ends it). Then three
//! sections, each over the reads in request order: (1) per read the
//! float, histogram, series and unrequested counts; (2) per read the
//! unrequested ids; (3) per read its series records: the id, its floats as
//! zigzag varint time deltas each with 8 bytes of value bits, its
//! histograms as zigzag varint time deltas with every stored column.
//!
//! Every body crosses the network gzipped at level 7.

use std::ops::ControlFlow;

use pulsus_model::{Fingerprint, HistogramColumns};

use crate::promql::{GatherCounts, Read, Value};

/// A body that does not decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("peer body: {0}")]
pub struct WireError(pub &'static str);

/// One read of a decoded request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireRead {
    pub name_prefix: u32,
    pub lo: i64,
    pub hi: i64,
    pub ids: Vec<Fingerprint>,
}

/// A decoded request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub tenant: String,
    pub allowance: u64,
    pub reads: Vec<WireRead>,
}

impl Request {
    /// The reads, as the store's gather takes them.
    pub fn reads(&self) -> Vec<Read<'_>> {
        self.reads
            .iter()
            .map(|r| Read {
                ids: &r.ids,
                name_prefix: r.name_prefix,
                lo: r.lo,
                hi: r.hi,
            })
            .collect()
    }
}

/// One read's counts, the answer's first section.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadCounts {
    pub floats: usize,
    pub hists: usize,
    pub series: usize,
    pub unrequested: usize,
}

/// How an answer ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerStatus {
    Complete,
    /// The peer does not vouch for a read's window.
    Incomplete,
}

/// What [`decode_answer`] hands its caller, in the answer's order: the
/// counts of every read first, so the caller reserves exactly.
pub trait AnswerSink {
    fn counts(&mut self, counts: &[ReadCounts]);
    fn unrequested(&mut self, read: usize, id: Fingerprint);
    fn float(&mut self, read: usize, id: Fingerprint, t: i64, bits: u64);
    fn hist(&mut self, read: usize, id: Fingerprint, t: i64, h: HistogramColumns);
}

/// The request for `reads`, unzipped.
pub fn encode_request(tenant: &str, allowance: u64, reads: &[Read<'_>]) -> Vec<u8> {
    let _ = (tenant, allowance, reads);
    Vec::new()
}

/// [`encode_request`]'s inverse.
pub fn decode_request(raw: &[u8]) -> Result<Request, WireError> {
    let _ = raw;
    Err(WireError("not built"))
}

/// The incomplete answer, unzipped.
pub fn incomplete_answer() -> Vec<u8> {
    Vec::new()
}

/// A complete answer, fed by a gather's three callbacks in their order.
#[derive(Debug, Default)]
pub struct AnswerEncoder {
    out: Vec<u8>,
}

impl AnswerEncoder {
    pub fn new() -> Self {
        AnswerEncoder::default()
    }

    /// The first section, from the gather's counts.
    pub fn counts(&mut self, c: &GatherCounts) {
        let _ = c;
    }

    /// One unrequested id of `read`.
    pub fn unrequested(&mut self, read: usize, id: Fingerprint) -> ControlFlow<()> {
        let _ = (read, id);
        ControlFlow::Continue(())
    }

    /// One sample of `read`'s series `id`.
    pub fn sample(&mut self, read: usize, id: Fingerprint, t: i64, v: Value<'_>) -> ControlFlow<()> {
        let _ = (read, id, t, v);
        ControlFlow::Continue(())
    }

    /// The answer, unzipped.
    pub fn finish(self) -> Vec<u8> {
        self.out
    }
}

/// Decodes `raw` into `sink`; `prefixes` are the request's reads' name
/// prefixes.
pub fn decode_answer(
    raw: &[u8],
    prefixes: &[u32],
    sink: &mut dyn AnswerSink,
) -> Result<AnswerStatus, WireError> {
    let _ = (raw, prefixes, sink);
    Err(WireError("not built"))
}

/// `raw` gzipped at level 7.
pub fn gzip(raw: &[u8]) -> Vec<u8> {
    raw.to_vec()
}

/// `body` gunzipped; more than `limit` bytes out is an error.
pub fn gunzip(body: &[u8], limit: u64) -> Result<Vec<u8>, WireError> {
    let _ = limit;
    Ok(body.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fp(prefix: u32, low: u128) -> Fingerprint {
        Fingerprint::from_raw((u128::from(prefix) << 96) | low)
    }

    /// Every field of a histogram, floats by their bits.
    #[derive(Debug, PartialEq)]
    struct HistBits {
        scalars: (i8, u64, u64, u64, u64, u8),
        spans: (Vec<i32>, Vec<u32>, Vec<i32>, Vec<u32>),
        deltas: (Vec<i64>, Vec<i64>),
        custom_values: Vec<u64>,
    }

    fn hist_bits(h: &HistogramColumns) -> HistBits {
        HistBits {
            scalars: (
                h.schema,
                h.zero_threshold.to_bits(),
                h.zero_count,
                h.count,
                h.sum.to_bits(),
                h.counter_reset_hint,
            ),
            spans: (
                h.pos_span_offsets.clone(),
                h.pos_span_lengths.clone(),
                h.neg_span_offsets.clone(),
                h.neg_span_lengths.clone(),
            ),
            deltas: (h.pos_bucket_deltas.clone(), h.neg_bucket_deltas.clone()),
            custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }
    }

    /// Everything a decoded answer handed its sink.
    #[derive(Debug, Default, PartialEq)]
    struct Got {
        counts: Vec<ReadCounts>,
        unrequested: Vec<(usize, Fingerprint)>,
        floats: Vec<(usize, Fingerprint, i64, u64)>,
        hists: Vec<(usize, Fingerprint, i64, HistBits)>,
    }

    impl AnswerSink for Got {
        fn counts(&mut self, counts: &[ReadCounts]) {
            self.counts = counts.to_vec();
        }
        fn unrequested(&mut self, read: usize, id: Fingerprint) {
            self.unrequested.push((read, id));
        }
        fn float(&mut self, read: usize, id: Fingerprint, t: i64, bits: u64) {
            self.floats.push((read, id, t, bits));
        }
        fn hist(&mut self, read: usize, id: Fingerprint, t: i64, h: HistogramColumns) {
            self.hists.push((read, id, t, hist_bits(&h)));
        }
    }

    fn full_hist() -> HistogramColumns {
        HistogramColumns {
            schema: -3,
            zero_threshold: 1e-128,
            zero_count: 7,
            count: u64::MAX - 1,
            sum: f64::from_bits(0x7FF8_0000_0000_0042),
            pos_span_offsets: vec![-2, 5],
            pos_span_lengths: vec![1, u32::MAX],
            pos_bucket_deltas: vec![i64::MIN, 3],
            neg_span_offsets: vec![i32::MIN],
            neg_span_lengths: vec![2],
            neg_bucket_deltas: vec![-1, i64::MAX],
            custom_values: vec![-0.0, 0.25],
            counter_reset_hint: 2,
        }
    }

    /// **U9**: a request and an answer decode to what was encoded, every
    /// float by its bits; a body cut by one byte does not decode.
    #[test]
    fn the_wire_round_trips_and_a_cut_body_does_not_decode() {
        let (p, q, r) = (0xDEAD_BEEF_u32, 7u32, u32::MAX);
        let one = [fp(q, 5)];
        let three = [fp(r, 1), fp(r, 1 << 95), fp(r, (1 << 96) - 1)];
        let reads = [
            Read {
                ids: &[],
                name_prefix: p,
                lo: -5,
                hi: i64::MAX,
            },
            Read {
                ids: &one,
                name_prefix: q,
                lo: i64::MIN,
                hi: 0,
            },
            Read {
                ids: &three,
                name_prefix: r,
                lo: 1_700_000_000_000,
                hi: 1_700_000_900_000,
            },
        ];
        let raw = encode_request("tenant-1", 33_554_432, &reads);
        let want = Request {
            tenant: "tenant-1".to_string(),
            allowance: 33_554_432,
            reads: reads
                .iter()
                .map(|r| WireRead {
                    name_prefix: r.name_prefix,
                    lo: r.lo,
                    hi: r.hi,
                    ids: r.ids.to_vec(),
                })
                .collect(),
        };
        assert_eq!(decode_request(&raw), Ok(want));
        assert!(decode_request(&raw[..raw.len() - 1]).is_err());

        // An answer over the three reads: read 1 holds one float series
        // and two unrequested ids; read 2 one series with floats and the
        // full histogram.
        let h = full_hist();
        let prefixes = [p, q, r];
        let mut enc = AnswerEncoder::new();
        enc.counts(&GatherCounts {
            floats: vec![0, 2, 1],
            hists: vec![0, 0, 1],
            hist_heap_bytes: 0,
            series: vec![0, 1, 1],
            unrequested: vec![0, 2, 0],
        });
        let _ = enc.unrequested(1, fp(q, 9));
        let _ = enc.unrequested(1, fp(q, (1 << 96) - 2));
        let nan = 0x7FF8_0000_0000_0001u64;
        let _ = enc.sample(1, fp(q, 5), -10, Value::Float(nan));
        let _ = enc.sample(1, fp(q, 5), 20, Value::Float((-0.0f64).to_bits()));
        let _ = enc.sample(2, fp(r, 1 << 95), 1_700_000_000_001, Value::Float(3.5f64.to_bits()));
        let _ = enc.sample(2, fp(r, 1 << 95), 1_700_000_000_001, Value::Hist(&h));
        let raw = enc.finish();
        let mut got = Got::default();
        assert_eq!(
            decode_answer(&raw, &prefixes, &mut got),
            Ok(AnswerStatus::Complete)
        );
        let rc = |floats, hists, series, unrequested| ReadCounts {
            floats,
            hists,
            series,
            unrequested,
        };
        assert_eq!(
            got,
            Got {
                counts: vec![rc(0, 0, 0, 0), rc(2, 0, 1, 2), rc(1, 1, 1, 0)],
                unrequested: vec![(1, fp(q, 9)), (1, fp(q, (1 << 96) - 2))],
                floats: vec![
                    (1, fp(q, 5), -10, nan),
                    (1, fp(q, 5), 20, (-0.0f64).to_bits()),
                    (2, fp(r, 1 << 95), 1_700_000_000_001, 3.5f64.to_bits()),
                ],
                hists: vec![(2, fp(r, 1 << 95), 1_700_000_000_001, hist_bits(&h))],
            }
        );
        assert!(decode_answer(&raw[..raw.len() - 1], &prefixes, &mut Got::default()).is_err());

        let raw = incomplete_answer();
        assert_eq!(
            decode_answer(&raw, &prefixes, &mut Got::default()),
            Ok(AnswerStatus::Incomplete)
        );
        assert!(decode_answer(&raw[..raw.len().saturating_sub(1)], &prefixes, &mut Got::default()).is_err());

        let body = b"a body that crosses the network".repeat(20);
        assert_eq!(gunzip(&gzip(&body), 1 << 20), Ok(body.clone()));
        assert!(gzip(&body).len() < body.len(), "the body is compressed");
        assert!(gunzip(&gzip(&body), 10).is_err(), "past the limit");
    }
}
