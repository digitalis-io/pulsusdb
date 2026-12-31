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

use pulsus_clickhouse::request_memory;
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
            .map(|read| Read {
                ids: &read.ids,
                name_prefix: read.name_prefix,
                lo: read.lo,
                hi: read.hi,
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
    /// The sink refused the counts; nothing was copied.
    Declined,
}

/// What [`decode_answer`] hands its caller, in the answer's order: the
/// counts of every read first, so the caller admits the answer and
/// reserves exactly before any row; `false` from `counts` ends the decode
/// with [`AnswerStatus::Declined`].
pub trait AnswerSink {
    fn counts(&mut self, counts: &[ReadCounts]) -> bool;
    fn unrequested(&mut self, read: usize, id: Fingerprint);
    fn float(&mut self, read: usize, id: Fingerprint, t: i64, bits: u64);
    fn hist(&mut self, read: usize, id: Fingerprint, t: i64, h: HistogramColumns);
}

/// The low 96 bits of an id; its read's prefix holds the top 32.
const LOW_MASK: u128 = (1u128 << 96) - 1;

/// The id's value, through the one route the type leaves open: `Hash`
/// hands it to a hasher as one `u128`.
pub fn raw(id: Fingerprint) -> u128 {
    use std::hash::{Hash, Hasher};
    struct Capture(u128);
    impl Hasher for Capture {
        fn write(&mut self, _: &[u8]) {
            unreachable!("a fingerprint hashes as one u128");
        }
        fn write_u128(&mut self, v: u128) {
            self.0 = v;
        }
        fn finish(&self) -> u64 {
            0
        }
    }
    let mut c = Capture(0);
    id.hash(&mut c);
    c.0
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_zigzag(out: &mut Vec<u8>, v: i64) {
    put_varint(out, ((v << 1) ^ (v >> 63)) as u64);
}

fn put_id(out: &mut Vec<u8>, id: Fingerprint) {
    out.extend_from_slice(&(raw(id) & LOW_MASK).to_le_bytes()[..12]);
}

fn put_hist(out: &mut Vec<u8>, hist: &HistogramColumns) {
    out.push(hist.schema as u8);
    out.extend_from_slice(&hist.zero_threshold.to_bits().to_le_bytes());
    put_varint(out, hist.zero_count);
    put_varint(out, hist.count);
    out.extend_from_slice(&hist.sum.to_bits().to_le_bytes());
    put_varint(out, hist.pos_span_offsets.len() as u64);
    hist.pos_span_offsets
        .iter()
        .for_each(|v| put_zigzag(out, i64::from(*v)));
    put_varint(out, hist.pos_span_lengths.len() as u64);
    hist.pos_span_lengths
        .iter()
        .for_each(|v| put_varint(out, u64::from(*v)));
    put_varint(out, hist.pos_bucket_deltas.len() as u64);
    hist.pos_bucket_deltas
        .iter()
        .for_each(|v| put_zigzag(out, *v));
    put_varint(out, hist.neg_span_offsets.len() as u64);
    hist.neg_span_offsets
        .iter()
        .for_each(|v| put_zigzag(out, i64::from(*v)));
    put_varint(out, hist.neg_span_lengths.len() as u64);
    hist.neg_span_lengths
        .iter()
        .for_each(|v| put_varint(out, u64::from(*v)));
    put_varint(out, hist.neg_bucket_deltas.len() as u64);
    hist.neg_bucket_deltas
        .iter()
        .for_each(|v| put_zigzag(out, *v));
    put_varint(out, hist.custom_values.len() as u64);
    hist.custom_values
        .iter()
        .for_each(|v| out.extend_from_slice(&v.to_bits().to_le_bytes()));
    out.push(hist.counter_reset_hint);
}

/// A cursor over a body; every read past its end is an error.
struct Cursor<'a> {
    raw: &'a [u8],
    at: usize,
}

const CUT: WireError = WireError("the body ends early");

impl<'a> Cursor<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        let end = self.at.checked_add(n).ok_or(CUT)?;
        let b = self.raw.get(self.at..end).ok_or(CUT)?;
        self.at = end;
        Ok(b)
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.bytes(1)?[0])
    }

    fn u64_le(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(
            self.bytes(8)?.try_into().expect("8 bytes"),
        ))
    }

    fn varint(&mut self) -> Result<u64, WireError> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            value |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(WireError("a varint is too long"))
    }

    fn zigzag(&mut self) -> Result<i64, WireError> {
        let v = self.varint()?;
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }

    /// A count of items each at least `min` bytes, checked against what is
    /// left so a bad count cannot reserve beyond the body.
    fn count(&mut self, min: usize) -> Result<usize, WireError> {
        let count = usize::try_from(self.varint()?).map_err(|_| CUT)?;
        if count.saturating_mul(min) > self.raw.len() - self.at {
            return Err(CUT);
        }
        Ok(count)
    }

    fn id(&mut self, prefix: u32) -> Result<Fingerprint, WireError> {
        let mut b = [0u8; 16];
        b[..12].copy_from_slice(self.bytes(12)?);
        Ok(Fingerprint::from_raw(
            (u128::from(prefix) << 96) | u128::from_le_bytes(b),
        ))
    }

    fn i32_zigzag(&mut self) -> Result<i32, WireError> {
        i32::try_from(self.zigzag()?).map_err(|_| WireError("a span offset is out of range"))
    }

    fn u32_varint(&mut self) -> Result<u32, WireError> {
        u32::try_from(self.varint()?).map_err(|_| WireError("a span length is out of range"))
    }

    fn hist(&mut self) -> Result<HistogramColumns, WireError> {
        let schema = self.u8()? as i8;
        let zero_threshold = f64::from_bits(self.u64_le()?);
        let zero_count = self.varint()?;
        let count = self.varint()?;
        let sum = f64::from_bits(self.u64_le()?);
        let items = self.count(1)?;
        let pos_span_offsets = (0..items)
            .map(|_| self.i32_zigzag())
            .collect::<Result<_, _>>()?;
        let items = self.count(1)?;
        let pos_span_lengths = (0..items)
            .map(|_| self.u32_varint())
            .collect::<Result<_, _>>()?;
        let items = self.count(1)?;
        let pos_bucket_deltas = (0..items)
            .map(|_| self.zigzag())
            .collect::<Result<_, _>>()?;
        let items = self.count(1)?;
        let neg_span_offsets = (0..items)
            .map(|_| self.i32_zigzag())
            .collect::<Result<_, _>>()?;
        let items = self.count(1)?;
        let neg_span_lengths = (0..items)
            .map(|_| self.u32_varint())
            .collect::<Result<_, _>>()?;
        let items = self.count(1)?;
        let neg_bucket_deltas = (0..items)
            .map(|_| self.zigzag())
            .collect::<Result<_, _>>()?;
        let items = self.count(8)?;
        let custom_values = (0..items)
            .map(|_| self.u64_le().map(f64::from_bits))
            .collect::<Result<_, _>>()?;
        let counter_reset_hint = self.u8()?;
        Ok(HistogramColumns {
            schema,
            zero_threshold,
            zero_count,
            count,
            sum,
            pos_span_offsets,
            pos_span_lengths,
            pos_bucket_deltas,
            neg_span_offsets,
            neg_span_lengths,
            neg_bucket_deltas,
            custom_values,
            counter_reset_hint,
        })
    }

    fn end(&self) -> Result<(), WireError> {
        if self.at == self.raw.len() {
            Ok(())
        } else {
            Err(WireError("bytes past the end"))
        }
    }
}

/// The request for `reads`, unzipped.
pub fn encode_request(tenant: &str, allowance: u64, reads: &[Read<'_>]) -> Vec<u8> {
    let ids: usize = reads.iter().map(|r| r.ids.len()).sum();
    let mut out = Vec::with_capacity(32 + tenant.len() + reads.len() * 24 + ids * 12);
    put_varint(&mut out, tenant.len() as u64);
    out.extend_from_slice(tenant.as_bytes());
    out.extend_from_slice(&allowance.to_le_bytes());
    put_varint(&mut out, reads.len() as u64);
    for read in reads {
        out.extend_from_slice(&read.name_prefix.to_le_bytes());
        put_zigzag(&mut out, read.lo);
        put_zigzag(&mut out, read.hi);
        put_varint(&mut out, read.ids.len() as u64);
        for id in read.ids {
            put_id(&mut out, *id);
        }
    }
    out
}

/// [`encode_request`]'s inverse.
pub fn decode_request(raw: &[u8]) -> Result<Request, WireError> {
    let mut cursor = Cursor { raw, at: 0 };
    let count = cursor.count(1)?;
    let tenant = std::str::from_utf8(cursor.bytes(count)?)
        .map_err(|_| WireError("the tenant is not UTF-8"))?
        .to_string();
    let allowance = cursor.u64_le()?;
    let n = cursor.count(7)?;
    let mut reads = Vec::with_capacity(n);
    for _ in 0..n {
        let name_prefix = u32::from_le_bytes(cursor.bytes(4)?.try_into().expect("4 bytes"));
        let lo = cursor.zigzag()?;
        let hi = cursor.zigzag()?;
        let k = cursor.count(12)?;
        let ids = (0..k)
            .map(|_| cursor.id(name_prefix))
            .collect::<Result<_, _>>()?;
        reads.push(WireRead {
            name_prefix,
            lo,
            hi,
            ids,
        });
    }
    cursor.end()?;
    Ok(Request {
        tenant,
        allowance,
        reads,
    })
}

const COMPLETE: u8 = 0;
const INCOMPLETE: u8 = 1;

/// The incomplete answer, unzipped.
pub fn incomplete_answer() -> Vec<u8> {
    vec![INCOMPLETE]
}

/// A complete answer, fed by a gather's three callbacks in their order;
/// one series' samples are held until its id changes, since its counts
/// come first.
#[derive(Debug)]
pub struct AnswerEncoder {
    out: Vec<u8>,
    series: Option<(usize, Fingerprint)>,
    floats: (u64, Vec<u8>, i64),
    hists: (u64, Vec<u8>, i64),
}

impl Default for AnswerEncoder {
    fn default() -> Self {
        AnswerEncoder {
            out: vec![COMPLETE],
            series: None,
            floats: (0, Vec::new(), 0),
            hists: (0, Vec::new(), 0),
        }
    }
}

impl AnswerEncoder {
    pub fn new() -> Self {
        AnswerEncoder::default()
    }

    /// The first section, from the gather's counts.
    pub fn counts(&mut self, counts: &GatherCounts) {
        for i in 0..counts.floats.len() {
            put_varint(&mut self.out, counts.floats[i] as u64);
            put_varint(&mut self.out, counts.hists[i] as u64);
            put_varint(&mut self.out, counts.series[i] as u64);
            put_varint(&mut self.out, counts.unrequested[i] as u64);
        }
    }

    /// One unrequested id of `read`.
    pub fn unrequested(&mut self, read: usize, id: Fingerprint) -> ControlFlow<()> {
        let _ = read;
        put_id(&mut self.out, id);
        ControlFlow::Continue(())
    }

    /// One sample of `read`'s series `id`.
    pub fn sample(
        &mut self,
        read: usize,
        id: Fingerprint,
        unix_milli: i64,
        value: Value<'_>,
    ) -> ControlFlow<()> {
        if self.series != Some((read, id)) {
            self.flush();
            self.series = Some((read, id));
        }
        match value {
            Value::Float(bits) => {
                let (count, buf, prev) = &mut self.floats;
                put_zigzag(buf, unix_milli.wrapping_sub(*prev));
                buf.extend_from_slice(&bits.to_le_bytes());
                *prev = unix_milli;
                *count += 1;
            }
            Value::Hist(h) => {
                let (count, buf, prev) = &mut self.hists;
                put_zigzag(buf, unix_milli.wrapping_sub(*prev));
                put_hist(buf, h);
                *prev = unix_milli;
                *count += 1;
            }
        }
        ControlFlow::Continue(())
    }

    /// Writes the held series' record.
    fn flush(&mut self) {
        let Some((_, id)) = self.series.take() else {
            return;
        };
        put_id(&mut self.out, id);
        for (n, buf, prev) in [&mut self.floats, &mut self.hists] {
            put_varint(&mut self.out, *n);
            self.out.append(buf);
            *n = 0;
            *prev = 0;
        }
    }

    /// The answer, unzipped.
    pub fn finish(mut self) -> Vec<u8> {
        self.flush();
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
    let mut cursor = Cursor { raw, at: 0 };
    match cursor.u8()? {
        INCOMPLETE => {
            cursor.end()?;
            return Ok(AnswerStatus::Incomplete);
        }
        COMPLETE => {}
        _ => return Err(WireError("an unknown status")),
    }
    let mut counts = Vec::with_capacity(prefixes.len());
    for _ in prefixes {
        let as_usize = |v: u64| usize::try_from(v).map_err(|_| CUT);
        counts.push(ReadCounts {
            floats: as_usize(cursor.varint()?)?,
            hists: as_usize(cursor.varint()?)?,
            series: as_usize(cursor.varint()?)?,
            unrequested: as_usize(cursor.varint()?)?,
        });
    }
    // Every float takes at least 9 bytes, every histogram 28, every id 12:
    // counts past what is left are refused before the caller reserves.
    let left = raw.len() - cursor.at;
    let least = counts.iter().fold(0usize, |acc, count| {
        acc.saturating_add(count.floats.saturating_mul(9))
            .saturating_add(count.hists.saturating_mul(28))
            .saturating_add(count.series.saturating_mul(14))
            .saturating_add(count.unrequested.saturating_mul(12))
    });
    if least > left {
        return Err(CUT);
    }
    if !sink.counts(&counts) {
        return Ok(AnswerStatus::Declined);
    }
    for (i, (k, prefix)) in counts.iter().zip(prefixes).enumerate() {
        for _ in 0..k.unrequested {
            sink.unrequested(i, cursor.id(*prefix)?);
        }
    }
    for (i, (count, prefix)) in counts.iter().zip(prefixes).enumerate() {
        let (mut floats, mut hists) = (0usize, 0usize);
        for _ in 0..count.series {
            if request_memory::stopped() {
                return Ok(AnswerStatus::Declined);
            }
            let id = cursor.id(*prefix)?;
            let mut unix_milli = 0i64;
            for _ in 0..cursor.count(9)? {
                unix_milli = unix_milli.wrapping_add(cursor.zigzag()?);
                sink.float(i, id, unix_milli, cursor.u64_le()?);
                floats += 1;
            }
            let mut t = 0i64;
            for _ in 0..cursor.count(28)? {
                t = t.wrapping_add(cursor.zigzag()?);
                sink.hist(i, id, t, cursor.hist()?);
                hists += 1;
            }
        }
        if (floats, hists) != (count.floats, count.hists) {
            return Err(WireError("the rows differ from the counts"));
        }
    }
    cursor.end()?;
    Ok(AnswerStatus::Complete)
}

/// `raw` gzipped at level 7, as the server's responses are.
pub fn gzip(raw: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut enc = flate2::write::GzEncoder::new(
        Vec::with_capacity(raw.len() / 2 + 64),
        flate2::Compression::new(7),
    );
    enc.write_all(raw).expect("writing to memory");
    enc.finish().expect("writing to memory")
}

/// [`gunzip`]'s refusal of a body past its limit once unzipped.
pub const PAST_LIMIT: WireError = WireError("past the limit once unzipped");

/// The working memory a gzip decoder is charged while it runs.
pub const DECODER_BYTES: u64 = 64 * 1024;

/// `body` gunzipped into one allocation of the size its trailer states.
/// In this order: [`DECODER_BYTES`] and then the trailer's size (its last 4
/// bytes, read before any format check) are taken from `reserve`, either
/// refused being [`PAST_LIMIT`]; the output is allocated once at that size
/// and filled in place; the decoder and its bytes are dropped. A bad member,
/// an output of another size, or any of `body` left unread is malformed.
pub fn gunzip_reserved(
    body: &[u8],
    reserve: &crate::peer::Reserve,
) -> Result<(Vec<u8>, crate::peer::Hold), WireError> {
    use std::io::Read as _;
    const BAD: WireError = WireError("not one gzip member of its stated size");
    let decoder_bytes = reserve.take(DECODER_BYTES).ok_or(PAST_LIMIT)?;
    let trailer: [u8; 4] = body
        .len()
        .checked_sub(4)
        .and_then(|at| body[at..].try_into().ok())
        .ok_or(BAD)?;
    let size = u64::from(u32::from_le_bytes(trailer));
    let held = reserve.take(size).ok_or(PAST_LIMIT)?;
    let size_bytes = usize::try_from(size).map_err(|_| PAST_LIMIT)?;
    let mut out = vec![0u8; size_bytes];
    let mut decoder = flate2::bufread::GzDecoder::new(body);
    let mut filled = 0;
    while filled < size_bytes {
        // Issue #990: a request told to stop does not unzip the rest.
        if request_memory::stopped() {
            return Err(PAST_LIMIT);
        }
        let end = size_bytes.min(filled + PIECE_BYTES as usize);
        match decoder.read(&mut out[filled..end]) {
            Ok(0) => return Err(BAD),
            Ok(k) => filled += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return Err(BAD),
        }
    }
    // The member ends here, its trailer checked, and nothing follows it.
    let mut past = [0u8; 1];
    loop {
        match decoder.read(&mut past) {
            Ok(0) => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Ok(_) | Err(_) => return Err(BAD),
        }
    }
    if !decoder.into_inner().is_empty() {
        return Err(BAD);
    }
    drop(decoder_bytes);
    Ok((out, held))
}

#[cfg(test)]
thread_local! {
    /// Test only: the bytes the last [`gunzip`] on this thread unzipped.
    static UNZIPPED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// What [`gunzip`] unzips between two looks at the stop signal.
const PIECE_BYTES: u64 = 1 << 20;

/// `body` gunzipped; more than `limit` bytes out is [`PAST_LIMIT`].
pub fn gunzip(body: &[u8], limit: u64) -> Result<Vec<u8>, WireError> {
    use std::io::Read as _;
    let mut out = Vec::new();
    let mut decoder = flate2::read::GzDecoder::new(body).take(limit.saturating_add(1));
    // A piece at a time, so a request told to stop does not unzip the rest.
    let read = loop {
        let read = decoder.by_ref().take(PIECE_BYTES).read_to_end(&mut out);
        #[cfg(test)]
        UNZIPPED.with(|unzipped| unzipped.set(out.len() as u64));
        match read {
            Ok(0) => break Ok(()),
            Ok(_) if request_memory::stopped() => return Err(PAST_LIMIT),
            Ok(_) => {}
            Err(error) => break Err(error),
        }
    };
    read.map_err(|_| WireError("not gzip"))?;
    if out.len() as u64 > limit {
        return Err(PAST_LIMIT);
    }
    Ok(out)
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

    fn hist_bits(hist: &HistogramColumns) -> HistBits {
        HistBits {
            scalars: (
                hist.schema,
                hist.zero_threshold.to_bits(),
                hist.zero_count,
                hist.count,
                hist.sum.to_bits(),
                hist.counter_reset_hint,
            ),
            spans: (
                hist.pos_span_offsets.clone(),
                hist.pos_span_lengths.clone(),
                hist.neg_span_offsets.clone(),
                hist.neg_span_lengths.clone(),
            ),
            deltas: (
                hist.pos_bucket_deltas.clone(),
                hist.neg_bucket_deltas.clone(),
            ),
            custom_values: hist.custom_values.iter().map(|v| v.to_bits()).collect(),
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
        fn counts(&mut self, counts: &[ReadCounts]) -> bool {
            self.counts = counts.to_vec();
            true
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
        let (first, second, third) = (0xDEAD_BEEF_u32, 7u32, u32::MAX);
        let one = [fp(second, 5)];
        let three = [fp(third, 1), fp(third, 1 << 95), fp(third, (1 << 96) - 1)];
        let reads = [
            Read {
                ids: &[],
                name_prefix: first,
                lo: -5,
                hi: i64::MAX,
            },
            Read {
                ids: &one,
                name_prefix: second,
                lo: i64::MIN,
                hi: 0,
            },
            Read {
                ids: &three,
                name_prefix: third,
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
                .map(|read| WireRead {
                    name_prefix: read.name_prefix,
                    lo: read.lo,
                    hi: read.hi,
                    ids: read.ids.to_vec(),
                })
                .collect(),
        };
        assert_eq!(decode_request(&raw), Ok(want));
        assert!(decode_request(&raw[..raw.len() - 1]).is_err());

        // An answer over the three reads: read 1 holds one float series
        // and two unrequested ids; read 2 one series with floats and the
        // full histogram.
        let hist = full_hist();
        let prefixes = [first, second, third];
        let mut enc = AnswerEncoder::new();
        enc.counts(&GatherCounts {
            floats: vec![0, 2, 1],
            hists: vec![0, 0, 1],
            hist_heap_bytes: 0,
            series: vec![0, 1, 1],
            unrequested: vec![0, 2, 0],
            unlisted: vec![0, 0, 0],
        });
        let _ = enc.unrequested(1, fp(second, 9));
        let _ = enc.unrequested(1, fp(second, (1 << 96) - 2));
        let nan = 0x7FF8_0000_0000_0001u64;
        let _ = enc.sample(1, fp(second, 5), -10, Value::Float(nan));
        let _ = enc.sample(1, fp(second, 5), 20, Value::Float((-0.0f64).to_bits()));
        let _ = enc.sample(
            2,
            fp(third, 1 << 95),
            1_700_000_000_001,
            Value::Float(3.5f64.to_bits()),
        );
        let _ = enc.sample(2, fp(third, 1 << 95), 1_700_000_000_001, Value::Hist(&hist));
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
                unrequested: vec![(1, fp(second, 9)), (1, fp(second, (1 << 96) - 2))],
                floats: vec![
                    (1, fp(second, 5), -10, nan),
                    (1, fp(second, 5), 20, (-0.0f64).to_bits()),
                    (2, fp(third, 1 << 95), 1_700_000_000_001, 3.5f64.to_bits()),
                ],
                hists: vec![(2, fp(third, 1 << 95), 1_700_000_000_001, hist_bits(&hist))],
            }
        );
        assert!(decode_answer(&raw[..raw.len() - 1], &prefixes, &mut Got::default()).is_err());

        let raw = incomplete_answer();
        assert_eq!(
            decode_answer(&raw, &prefixes, &mut Got::default()),
            Ok(AnswerStatus::Incomplete)
        );
        assert!(
            decode_answer(
                &raw[..raw.len().saturating_sub(1)],
                &prefixes,
                &mut Got::default()
            )
            .is_err()
        );

        let body = b"a body that crosses the network".repeat(20);
        assert_eq!(gunzip(&gzip(&body), 1 << 20), Ok(body.clone()));
        assert!(gzip(&body).len() < body.len(), "the body is compressed");
        assert!(gunzip(&gzip(&body), 10).is_err(), "past the limit");
    }

    /// **U9 (limit)**: a body past the limit is refused while it is
    /// unzipped, never expanded whole first.
    #[test]
    fn a_body_past_the_limit_is_refused_while_it_is_unzipped() {
        let bomb = gzip(&vec![0u8; 8 << 20]);
        assert!(bomb.len() < 64 * 1024, "{} bytes zipped", bomb.len());
        assert_eq!(gunzip(&bomb, 1_024), Err(PAST_LIMIT));
        let unzipped = UNZIPPED.with(std::cell::Cell::get);
        assert!(
            unzipped <= 1_025,
            "{unzipped} bytes unzipped before the refusal, past the 1,024-byte limit"
        );
    }

    /// Issue #990: a request told to stop unzips one piece of an answer and
    /// copies none of its series.
    #[tokio::test]
    async fn a_stopped_request_does_not_take_in_an_answer() {
        use pulsus_clickhouse::request_memory::Requests;
        let request = Requests::default().enter("/q", "id");
        request.stop();
        let zipped = gzip(&vec![0u8; 8 << 20]);
        let mut raw = vec![COMPLETE];
        for count in [1u8, 0, 1, 0] {
            raw.push(count);
        }
        raw.extend([0; 40]);
        let mut got = Got::default();
        request_memory::scope(request, async {
            assert!(gunzip(&zipped, 64 << 20).is_err());
            let unzipped = UNZIPPED.with(std::cell::Cell::get);
            assert!(unzipped <= PIECE_BYTES, "{unzipped} bytes unzipped");
            let pool = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let reserve = crate::peer::Reserve::new(pool, u64::MAX, u64::MAX);
            assert!(gunzip_reserved(&zipped, &reserve).is_err());
            assert_eq!(
                decode_answer(&raw, &[1], &mut got),
                Ok(AnswerStatus::Declined)
            );
        })
        .await;
        assert_eq!(gunzip(&zipped, 64 << 20).map(|out| out.len()), Ok(8 << 20));
    }
}
