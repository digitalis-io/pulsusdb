//! Issue #917 stage 3: the read cache shared across servers. On a miss a
//! server asks every other server of `PULSUS_PEERS` for the entry under the
//! request's key; one that keeps a usable entry sends it, and the asker
//! copies it into its own cache.
//!
//! **Ask**, raw then gzip, little-endian: the allowance (u64); the tenant
//! and the query text (each u32 length, then bytes); step, phase, lookback
//! and resolution (i64 each); the level list id (u64); the request's start
//! (i64); the database identity (u32 count, each id a u32 length and bytes).
//!
//! **Entry**, raw then gzip, little-endian: `c0`, `c1` and the first fill
//! (i64 each); the reads (u8: 0 all routed, 1 mixed, 2 unrouted); the series
//! (u32 count; per series its labels as a u32 count of u32-length key and
//! value bytes, then a kind (u8) and a u32 point count). Kind 0, floats: per
//! point the time (i64) and the value's bits (u64). Kind 1, a series with
//! native histogram points: per point the time (i64) and a tag (u8): 0, the
//! value's bits (u64); 1, a histogram: its reset hint (u8), schema (i32),
//! zero threshold, zero count, count and sum (u64 bits each), the positive
//! and the negative spans (each a u32 count of offset i32 and length u32),
//! then the positive buckets, the negative buckets and the custom values
//! (each a u32 count of u64 bits). A body cut short, with bytes left over,
//! or with a kind, tag or hint it does not know is malformed.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::StreamExt as _;
use futures::future::BoxFuture;
use pulsus_clickhouse::request_memory;
use pulsus_meter::Unowned;
use pulsus_model::Tenant;
use pulsus_recent::members::View;
use pulsus_recent::peer::{
    Bytes, CallResult, Hold, PeerClock, PeerFailure, Peers, Reserve, TokioClock,
};
use pulsus_recent::wire::{self, PAST_LIMIT, WireError};

use super::exec::ReadMix;
use super::promql_recent::PEER_DEADLINE;
use super::read_cache::{
    CacheKey, CopyPastLimit, ENTRY_MAX_AGE_MS, Entry, PeerAsk, PeerLookup, Points, ReadCache,
    entry_bytes, labels_bytes, mixed_bytes, shared_bytes,
};
use crate::logql::HistOrFloat;
use pulsus_model::{CounterResetHint, FloatHistogram, Span};

/// A decoded ask.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    /// The most raw bytes the asker accepts.
    pub allowance: u64,
    pub key: CacheKey,
    pub start_ms: i64,
    pub identity: Vec<String>,
}

const CUT: WireError = WireError("the body ends early");
const LEFT: WireError = WireError("bytes left after the body");
const NOT_UTF8: WireError = WireError("a string is not UTF-8");

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_i32(out: &mut Vec<u8>, value: i32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

/// Reads a body front to back; nothing it returns is a copy.
struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], WireError> {
        if length > self.rest.len() {
            return Err(CUT);
        }
        let (head, rest) = self.rest.split_at(length);
        self.rest = rest;
        Ok(head)
    }

    fn array<const LEN: usize>(&mut self) -> Result<[u8; LEN], WireError> {
        self.take(LEN)?.try_into().map_err(|_| CUT)
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn i32(&mut self) -> Result<i32, WireError> {
        Ok(i32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn i64(&mut self) -> Result<i64, WireError> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn count(&mut self) -> Result<usize, WireError> {
        Ok(self.u32()? as usize)
    }

    fn str(&mut self) -> Result<&'a str, WireError> {
        let count = self.count()?;
        std::str::from_utf8(self.take(count)?).map_err(|_| NOT_UTF8)
    }

    fn end(&self) -> Result<(), WireError> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(LEFT)
        }
    }
}

/// The raw ask for `key` from `start_ms`.
pub fn encode_ask(key: &CacheKey, start_ms: i64, identity: &[String], allowance: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        64 + key.tenant.as_str().len()
            + key.query.len()
            + identity.iter().map(|i| 4 + i.len()).sum::<usize>(),
    );
    put_u64(&mut out, allowance);
    put_bytes(&mut out, key.tenant.as_str().as_bytes());
    put_bytes(&mut out, key.query.as_bytes());
    for value in [
        key.step_ms,
        key.phase_ms,
        key.lookback_ms,
        key.resolution_ms,
    ] {
        put_i64(&mut out, value);
    }
    put_u64(&mut out, key.levels_id);
    put_i64(&mut out, start_ms);
    put_u32(&mut out, identity.len() as u32);
    for id in identity {
        put_bytes(&mut out, id.as_bytes());
    }
    out
}

/// A raw ask decoded; its tenant is read as the request header would be.
pub fn decode_ask(raw: &[u8]) -> Result<Ask, WireError> {
    let mut cursor = Cursor { rest: raw };
    let allowance = cursor.u64()?;
    let tenant = cursor.str()?;
    let tenant = if tenant.is_empty() {
        Tenant::from_header(None, false)
    } else {
        let value = http::HeaderValue::from_str(tenant).map_err(|_| WireError("not a tenant"))?;
        Tenant::from_header(Some(&value), false)
    }
    .map_err(|_| WireError("not a tenant"))?;
    let query = cursor.str()?;
    let (step_ms, phase_ms, lookback_ms, resolution_ms) =
        (cursor.i64()?, cursor.i64()?, cursor.i64()?, cursor.i64()?);
    let levels_id = cursor.u64()?;
    let start_ms = cursor.i64()?;
    let count = cursor.count()?;
    let mut identity = Vec::with_capacity(count.min(cursor.rest.len() / 4));
    for _ in 0..count {
        identity.push(cursor.str()?.to_owned());
    }
    cursor.end()?;
    Ok(Ask {
        allowance,
        key: CacheKey {
            tenant,
            query: Arc::from(query),
            step_ms,
            phase_ms,
            lookback_ms,
            resolution_ms,
            levels_id,
        },
        start_ms,
        identity,
    })
}

fn reads_code(reads: ReadMix) -> u8 {
    match reads {
        ReadMix::AllRouted => 0,
        ReadMix::Mixed => 1,
        ReadMix::Unrouted => 2,
    }
}

/// A series' float points; `None` for one with native histogram points.
fn floats(points: &Points) -> Option<&[(i64, f64)]> {
    match points {
        Points::Float(floats) => Some(floats),
        Points::Flat(all, r) => all.get(r.clone()),
        Points::Mixed(_) => None,
    }
}

/// A float series' kind byte; and one with native histogram points.
const KIND_FLOAT: u8 = 0;
const KIND_MIXED: u8 = 1;
/// A mixed series' point tags.
const TAG_FLOAT: u8 = 0;
const TAG_HIST: u8 = 1;

/// The raw length of one histogram point after its time and tag.
fn hist_len(hist: &FloatHistogram) -> usize {
    1 + 4
        + 32
        + 4
        + 8 * hist.positive_spans.len()
        + 4
        + 8 * hist.negative_spans.len()
        + 4
        + 8 * hist.positive_buckets.len()
        + 4
        + 8 * hist.negative_buckets.len()
        + 4
        + 8 * hist.custom_values.len()
}

fn put_hist(out: &mut Vec<u8>, hist: &FloatHistogram) {
    out.push(hist.counter_reset_hint.as_u8());
    put_i32(out, hist.schema);
    for value in [hist.zero_threshold, hist.zero_count, hist.count, hist.sum] {
        put_u64(out, value.to_bits());
    }
    for spans in [&hist.positive_spans, &hist.negative_spans] {
        put_u32(out, spans.len() as u32);
        for sp in spans {
            put_i32(out, sp.offset);
            put_u32(out, sp.length);
        }
    }
    for list in [
        &hist.positive_buckets,
        &hist.negative_buckets,
        &hist.custom_values,
    ] {
        put_u32(out, list.len() as u32);
        for item in list {
            put_u64(out, item.to_bits());
        }
    }
}

/// The raw entry. Never longer than the entry's
/// [`super::read_cache::charge`].
pub fn encode_entry(entry: &Entry) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded_len(entry));
    for value in [entry.c0_ms, entry.c1_ms, entry.first_fill_ms] {
        put_i64(&mut out, value);
    }
    out.push(reads_code(entry.reads));
    put_u32(&mut out, entry.series.len() as u32);
    for (labels, points) in &entry.series {
        put_u32(&mut out, labels.len() as u32);
        for (name, value) in labels {
            put_bytes(&mut out, name.as_bytes());
            put_bytes(&mut out, value.as_bytes());
        }
        match (floats(points), points) {
            (Some(points), _) => {
                out.push(KIND_FLOAT);
                put_u32(&mut out, points.len() as u32);
                for (at_ms, value) in points {
                    put_i64(&mut out, *at_ms);
                    put_u64(&mut out, value.to_bits());
                }
            }
            (None, Points::Mixed(points)) => {
                out.push(KIND_MIXED);
                put_u32(&mut out, points.len() as u32);
                for (at_ms, value) in points {
                    put_i64(&mut out, *at_ms);
                    match value {
                        HistOrFloat::Float(x) => {
                            out.push(TAG_FLOAT);
                            put_u64(&mut out, x.to_bits());
                        }
                        HistOrFloat::Hist(h) => {
                            out.push(TAG_HIST);
                            put_hist(&mut out, h);
                        }
                    }
                }
            }
            // A flat range past its allocation: no points.
            (None, _) => {
                out.push(KIND_FLOAT);
                put_u32(&mut out, 0);
            }
        }
    }
    out
}

/// The length of [`encode_entry`]'s output, without encoding.
fn encoded_len(entry: &Entry) -> usize {
    let mut len = 29;
    for (labels, points) in &entry.series {
        len += 9;
        len += match (floats(points), points) {
            (Some(points), _) => 16 * points.len(),
            (None, Points::Mixed(points)) => points
                .iter()
                .map(|(_, value)| match value {
                    HistOrFloat::Float(_) => 17,
                    HistOrFloat::Hist(h) => 9 + hist_len(h),
                })
                .sum(),
            (None, _) => 0,
        };
        len += labels
            .iter()
            .map(|(k, v)| 8 + k.len() + v.len())
            .sum::<usize>();
    }
    len
}

/// The fixed head of a raw entry: `c0`, `c1`, the first fill, the reads and
/// the series count.
fn entry_head(cursor: &mut Cursor<'_>) -> Result<(i64, i64, i64, ReadMix, usize), WireError> {
    let (c0, c1, first) = (cursor.i64()?, cursor.i64()?, cursor.i64()?);
    let reads = match cursor.u8()? {
        0 => ReadMix::AllRouted,
        1 => ReadMix::Mixed,
        2 => ReadMix::Unrouted,
        _ => return Err(WireError("not a read mix")),
    };
    Ok((c0, c1, first, reads, cursor.count()?))
}

/// Skips a series' labels; returns their count and their key and value
/// bytes.
fn skip_labels(cursor: &mut Cursor<'_>) -> Result<(usize, usize), WireError> {
    let count = cursor.count()?;
    let mut bytes = 0;
    for _ in 0..count {
        bytes += cursor.str()?.len() + cursor.str()?.len();
    }
    Ok((count, bytes))
}

/// A float series' point count and its points' bytes.
fn points_of<'a>(cursor: &mut Cursor<'a>) -> Result<(usize, &'a [u8]), WireError> {
    let count = cursor.count()?;
    let bytes = count.checked_mul(16).ok_or(CUT)?;
    Ok((count, cursor.take(bytes)?))
}

/// One histogram, after its point's time and tag.
fn read_hist(cursor: &mut Cursor<'_>) -> Result<FloatHistogram, WireError> {
    let hint = cursor.u8()?;
    if hint > 3 {
        return Err(WireError("not a reset hint"));
    }
    let schema = cursor.i32()?;
    let [zero_threshold, zero_count, count, sum] =
        [cursor.u64()?, cursor.u64()?, cursor.u64()?, cursor.u64()?].map(f64::from_bits);
    // Each vector built at its length: the charge counts capacity.
    let mut spans = || -> Result<Vec<Span>, WireError> {
        let count = cursor.count()?;
        let bytes = cursor.take(count.checked_mul(8).ok_or(CUT)?)?;
        let mut out = Vec::with_capacity(count);
        for chunk in bytes.chunks_exact(8) {
            out.push(Span {
                offset: i32::from_le_bytes(chunk[..4].try_into().map_err(|_| CUT)?),
                length: u32::from_le_bytes(chunk[4..].try_into().map_err(|_| CUT)?),
            });
        }
        Ok(out)
    };
    let (positive_spans, negative_spans) = (spans()?, spans()?);
    let mut values = || -> Result<Vec<f64>, WireError> {
        let count = cursor.count()?;
        let bytes = cursor.take(count.checked_mul(8).ok_or(CUT)?)?;
        let mut out = Vec::with_capacity(count);
        for chunk in bytes.chunks_exact(8) {
            out.push(f64::from_bits(u64::from_le_bytes(
                chunk.try_into().map_err(|_| CUT)?,
            )));
        }
        Ok(out)
    };
    let (positive_buckets, negative_buckets, custom_values) = (values()?, values()?, values()?);
    Ok(FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(hint),
        schema,
        zero_threshold,
        zero_count,
        count,
        sum,
        positive_spans,
        negative_spans,
        positive_buckets,
        negative_buckets,
        custom_values,
    })
}

/// Skips one histogram; returns the bytes it holds once built, as
/// [`FloatHistogram::bytes`] counts them.
fn skip_hist(cursor: &mut Cursor<'_>) -> Result<usize, WireError> {
    if cursor.u8()? > 3 {
        return Err(WireError("not a reset hint"));
    }
    cursor.take(4 + 32)?;
    let (mut spans, mut values) = (0, 0);
    for _ in 0..2 {
        let count = cursor.count()?;
        cursor.take(count.checked_mul(8).ok_or(CUT)?)?;
        spans += count;
    }
    for _ in 0..3 {
        let count = cursor.count()?;
        cursor.take(count.checked_mul(8).ok_or(CUT)?)?;
        values += count;
    }
    Ok(FloatHistogram::bytes_of(spans, values))
}

/// A mixed series' point count and the bytes its points hold once built.
fn skip_mixed(cursor: &mut Cursor<'_>) -> Result<(usize, usize), WireError> {
    let count = cursor.count()?;
    let mut histograms = 0;
    for _ in 0..count {
        cursor.i64()?;
        match cursor.u8()? {
            TAG_FLOAT => {
                cursor.u64()?;
            }
            TAG_HIST => histograms += skip_hist(cursor)?,
            _ => return Err(WireError("not a point tag")),
        }
    }
    Ok((count, mixed_bytes(count, histograms)))
}

/// A mixed series' points, each vector at its length.
fn read_mixed(cursor: &mut Cursor<'_>) -> Result<Vec<(i64, HistOrFloat)>, WireError> {
    let count = cursor.count()?;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let at_ms = cursor.i64()?;
        let value = match cursor.u8()? {
            TAG_FLOAT => HistOrFloat::Float(f64::from_bits(cursor.u64()?)),
            TAG_HIST => HistOrFloat::Hist(Box::new(read_hist(cursor)?)),
            _ => return Err(WireError("not a point tag")),
        };
        out.push((at_ms, value));
    }
    Ok(out)
}

/// A raw entry decoded under `key`. The counts and lengths are read once
/// without allocating, the entry's [`super::read_cache::charge`] is taken
/// from `reserve` (refused: [`PAST_LIMIT`]), and then the entry is built in
/// its final allocations: every point written straight into one shared
/// allocation, each series holding its range of it. `bytes` is 0: the store
/// charges it.
pub fn decode_entry(
    raw: &[u8],
    key: &CacheKey,
    reserve: &Reserve,
) -> Result<(Unowned<Entry>, Hold), WireError> {
    // Issue #990: an entry is no request's memory.
    let (entry, hold) = pulsus_meter::outside(|| decoded(raw, key, reserve))?;
    Ok((Unowned::new(|| entry), hold))
}

fn decoded(raw: &[u8], key: &CacheKey, reserve: &Reserve) -> Result<(Entry, Hold), WireError> {
    // Pass 1: the shape and the charge, nothing allocated.
    let mut cursor = Cursor { rest: raw };
    let (c0_ms, c1_ms, first_fill_ms, reads, n_series) = entry_head(&mut cursor)?;
    let mut charged = entry_bytes(key, n_series);
    let mut total = 0usize;
    let mut at_start = 0usize;
    for _ in 0..n_series {
        let (labels, label_bytes) = skip_labels(&mut cursor)?;
        charged += labels_bytes(labels, label_bytes) as u64;
        match cursor.u8()? {
            KIND_FLOAT => {
                let (count, _) = points_of(&mut cursor)?;
                // The shared allocation is charged on each series whose
                // range starts it, as `charge` counts it.
                if total == 0 {
                    at_start += 1;
                }
                total += count;
            }
            KIND_MIXED => charged += skip_mixed(&mut cursor)?.1 as u64,
            _ => return Err(WireError("not a series kind")),
        }
    }
    cursor.end()?;
    charged += (at_start * shared_bytes(total)) as u64;
    let hold = reserve.take(charged).ok_or(PAST_LIMIT)?;

    // Pass 2: the labels, and every point in place.
    let mut all = Arc::<[(i64, f64)]>::new_uninit_slice(total);
    let slots = Arc::get_mut(&mut all).expect("a new allocation");
    let mut series: Vec<(Vec<(String, String)>, Points)> = Vec::with_capacity(n_series);
    let mut cursor = Cursor { rest: raw };
    entry_head(&mut cursor)?;
    let mut at = 0usize;
    for _ in 0..n_series {
        // Issue #990: before `assume_init` below, which needs every slot.
        if request_memory::stopped() {
            return Err(PAST_LIMIT);
        }
        let count = cursor.count()?;
        let mut labels = Vec::with_capacity(count);
        for _ in 0..count {
            labels.push((cursor.str()?.to_owned(), cursor.str()?.to_owned()));
        }
        if cursor.u8()? == KIND_MIXED {
            series.push((labels, Points::Mixed(read_mixed(&mut cursor)?)));
            continue;
        }
        let (count, bytes) = points_of(&mut cursor)?;
        for (slot, pair) in slots[at..at + count].iter_mut().zip(bytes.chunks_exact(16)) {
            let at_ms = i64::from_le_bytes(pair[..8].try_into().map_err(|_| CUT)?);
            let value = u64::from_le_bytes(pair[8..].try_into().map_err(|_| CUT)?);
            slot.write((at_ms, f64::from_bits(value)));
        }
        at += count;
        series.push((labels, Points::Float(Vec::new())));
    }
    // SAFETY: pass 1 read `total` as the sum of every series' point count,
    // and pass 2 wrote each of the `total` slots once, in order.
    let all: Arc<[(i64, f64)]> = unsafe { all.assume_init() };

    // Pass 3: each series' range of the points.
    let mut cursor = Cursor { rest: raw };
    entry_head(&mut cursor)?;
    let mut at = 0usize;
    for (_, points) in series.iter_mut() {
        skip_labels(&mut cursor)?;
        if cursor.u8()? == KIND_MIXED {
            skip_mixed(&mut cursor)?;
            continue;
        }
        let (count, _) = points_of(&mut cursor)?;
        *points = Points::Flat(Arc::clone(&all), at..at + count);
        at += count;
    }
    Ok((
        Entry {
            series,
            c0_ms,
            c1_ms,
            first_fill_ms,
            bytes: 0,
            reads,
        },
        hold,
    ))
}

/// The raw entry `cache` keeps for `ask`, when the asker can use it
/// (A1-A4); `None` otherwise. An entry whose encoding is longer than `limit`,
/// this server's `PULSUS_RECENT_REQUEST_LIMIT_BYTES`, is refused before
/// it is encoded.
pub fn answer_ask(
    cache: &ReadCache,
    ask: &Ask,
    limit: u64,
) -> Result<Option<Vec<u8>>, CopyPastLimit> {
    // A1: one generation, and the same database.
    let g1 = cache.generation();
    let Some(ids) = cache.fresh_identity() else {
        return Ok(None);
    };
    if *ids != *ask.identity {
        return Ok(None);
    }
    // A2: the entry, from that generation.
    let Some((entry, g2)) = cache.lookup_at(&ask.key) else {
        return Ok(None);
    };
    if g2 != g1 {
        return Ok(None);
    }
    // A3: the request starts inside it.
    if !(entry.c0_ms <= ask.start_ms && ask.start_ms <= entry.c1_ms) {
        return Ok(None);
    }
    // A4: under an hour since its first fill.
    if cache.now_ms() - entry.first_fill_ms >= ENTRY_MAX_AGE_MS {
        return Ok(None);
    }
    let len = encoded_len(&entry);
    // Past this server's own limit: refused before it is encoded. Within
    // it, however large: the asking server holds it within its own limit or
    // refuses the request.
    if len as u64 > limit {
        return Err(CopyPastLimit { limit });
    }
    Ok(Some(encode_entry(&entry)))
}

/// The other servers, asked as a [`PeerLookup`].
pub struct PeerEntries {
    peers: Arc<Peers>,
    warn: u64,
    limit: u64,
    warnings: AtomicU64,
    clock: Arc<dyn PeerClock>,
}

impl PeerEntries {
    /// `warn` and `limit` are this server's
    /// `PULSUS_RECENT_REQUEST_WARN_BYTES` and
    /// `PULSUS_RECENT_REQUEST_LIMIT_BYTES`.
    pub fn new(peers: Arc<Peers>, warn: u64, limit: u64) -> Self {
        PeerEntries {
            peers,
            warn,
            limit,
            warnings: AtomicU64::new(0),
            clock: Arc::new(TokioClock),
        }
    }

    /// Asks that held more than `PULSUS_RECENT_REQUEST_WARN_BYTES`.
    pub fn warnings(&self) -> u64 {
        self.warnings.load(Ordering::Relaxed)
    }

    /// TEST SEAM: the clock the deadline is measured on.
    #[doc(hidden)]
    pub fn with_clock(mut self, clock: Arc<dyn PeerClock>) -> Self {
        self.clock = clock;
        self
    }
}

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Every other member of `view` whose last call answered within 5 s with
/// this build: the members a cache ask is sent to.
fn ready_members(view: &View, now_ms: i64) -> Vec<usize> {
    (0..view.asked.len())
        .filter(|&i| view.fresh_one(i, now_ms))
        .collect()
}

impl PeerLookup for PeerEntries {
    /// Issue #914: the ask's own test, with nothing sent.
    fn may_ask(&self, view: Option<&Arc<View>>) -> bool {
        let view = view.cloned().unwrap_or_else(|| self.peers.view());
        !ready_members(&view, wall_ms()).is_empty()
    }

    /// Every other server ready by its last status, asked at once under one
    /// deadline; the first reply that decodes and that `accept` takes wins.
    /// No other reply ends the search, and the calls still running when one
    /// wins are dropped uncounted.
    fn ask<'a>(&'a self, ask: PeerAsk<'a>) -> BoxFuture<'a, super::read_cache::PeerCopy> {
        Box::pin(async move {
            // Every buffer of this ask counted on its own, within this
            // server's limit; no pool is shared with other asks.
            let reserve = Arc::new(Reserve::new(
                Arc::new(AtomicU64::new(0)),
                u64::MAX,
                self.limit,
            ));
            let key = ask.key;
            let found = self.search(ask, &reserve).await;
            let peak = reserve.peak();
            if peak > self.warn {
                self.warnings.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    tenant = key.tenant.as_str(),
                    query = key.query.as_ref(),
                    step_ms = key.step_ms,
                    peak_bytes = peak,
                    warn_bytes = self.warn,
                    "read cache copy past the warning threshold"
                );
            }
            found
        })
    }
}

impl PeerEntries {
    async fn search(
        &self,
        ask: PeerAsk<'_>,
        reserve: &Arc<Reserve>,
    ) -> super::read_cache::PeerCopy {
        let past = CopyPastLimit { limit: self.limit };
        {
            let now = wall_ms();
            // The request's view, or the current one: every other member
            // whose last call answered within 5 s with this build.
            let view = ask.view.clone().unwrap_or_else(|| self.peers.view());
            let ready = ready_members(&view, now);
            if ready.is_empty() {
                return Ok(None);
            }
            let body = Bytes::from(wire::gzip(&encode_ask(
                ask.key,
                ask.start_ms,
                ask.identity,
                self.limit,
            )));
            let sent = self.clock.now();
            let mut calls = self.peers.cache(&view, body, Arc::clone(reserve), &ready);
            let mut pending = ready;
            let mut deadline = self.clock.sleep_until(sent + PEER_DEADLINE);
            loop {
                tokio::select! {
                    biased;
                    next = calls.next() => {
                        let Some((peer, reply)) = next else {
                            return Ok(None);
                        };
                        pending.retain(|p| *p != peer);
                        let result = match reply {
                            // Past this server's limit, or the peer's: the
                            // request is refused, not evaluated elsewhere.
                            Err(PeerFailure::OverLimit { .. }) => {
                                self.peers.record_cache(&view, peer, CallResult::OverLimit);
                                return Err(past);
                            }
                            Err(f) => CallResult::of_failure(f),
                            Ok(None) => CallResult::Absent,
                            Ok(Some((raw, raw_hold))) => {
                                let decoded = decode_entry(&raw, ask.key, reserve);
                                drop(raw);
                                drop(raw_hold);
                                match decoded {
                                    Ok((entry, hold)) if (ask.accept)(&entry) => {
                                        self.peers.record_cache(&view, peer, CallResult::Ok);
                                        return Ok(Some((entry, hold)));
                                    }
                                    Ok(_) => CallResult::Absent,
                                    Err(refusal) if refusal == PAST_LIMIT => {
                                        self.peers.record_cache(&view, peer, CallResult::OverLimit);
                                        return Err(past);
                                    }
                                    Err(_) => CallResult::Error,
                                }
                            }
                        };
                        self.peers.record_cache(&view, peer, result);
                    }
                    () = &mut deadline => {
                        for peer in pending {
                            self.peers.record_cache(&view, peer, CallResult::Timeout);
                        }
                        return Ok(None);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Barrier, Mutex, OnceLock};
    use std::time::{Duration, Instant};

    use pulsus_recent::peer::{CACHE_PATH, Call, MEMBERS_PATH, ManualClock, PeerConfig, pool_held};

    use super::*;
    use crate::logql::{HistMatrixSeries, HistOrFloat, MatrixSeries, QueryResult};
    use crate::metrics::exec::ReadMix;
    use crate::metrics::read_cache::{
        ENTRY_MAX_AGE_MS, Points, PollRead, ReadCacheConfig, charge, keep,
    };

    fn tenant(name: &str) -> Tenant {
        if name.is_empty() {
            return Tenant::from_header(None, false).expect("the empty tenant");
        }
        let header = http::HeaderValue::from_str(name).expect("a header value");
        Tenant::from_header(Some(&header), false).expect("a tenant")
    }

    fn key(name: &str, step_ms: i64) -> CacheKey {
        CacheKey {
            tenant: tenant(name),
            query: Arc::from("sum by (job) (rate(m[1m]))"),
            step_ms,
            phase_ms: 5_000,
            lookback_ms: 300_000,
            resolution_ms: 0,
            levels_id: 0,
        }
    }

    fn free_reserve() -> Reserve {
        Reserve::new(Arc::new(AtomicU64::new(0)), u64::MAX, u64::MAX)
    }

    /// One series' labels and its points, floats by bits: a float point is
    /// `[0, bits]`, a histogram `[1, hint, schema, ...]` with every field.
    type SeriesBits = (Vec<(String, String)>, Vec<(i64, Vec<u64>)>);

    /// A histogram's every field, its reset hint among them, floats by
    /// bits.
    fn hist_bits(hist: &pulsus_model::FloatHistogram) -> Vec<u64> {
        let mut out = vec![
            1,
            u64::from(hist.counter_reset_hint.as_u8()),
            hist.schema as u32 as u64,
            hist.zero_threshold.to_bits(),
            hist.zero_count.to_bits(),
            hist.count.to_bits(),
            hist.sum.to_bits(),
        ];
        for spans in [&hist.positive_spans, &hist.negative_spans] {
            out.push(spans.len() as u64);
            for sp in spans {
                out.extend([sp.offset as u32 as u64, u64::from(sp.length)]);
            }
        }
        for list in [
            &hist.positive_buckets,
            &hist.negative_buckets,
            &hist.custom_values,
        ] {
            out.push(list.len() as u64);
            out.extend(list.iter().map(|x| x.to_bits()));
        }
        out
    }

    /// Every field but `bytes`, floats by bits.
    #[derive(Debug, PartialEq)]
    struct EntryBits {
        series: Vec<SeriesBits>,
        c0: i64,
        c1: i64,
        first_fill: i64,
        reads: ReadMix,
    }

    fn bits(entry: &Entry) -> EntryBits {
        EntryBits {
            series: entry
                .series
                .iter()
                .map(|(labels, points)| {
                    let float = |(at_ms, sample_value): &(i64, f64)| {
                        (*at_ms, vec![0, sample_value.to_bits()])
                    };
                    let points: Vec<(i64, Vec<u64>)> = match points {
                        Points::Float(v) => v.iter().map(float).collect(),
                        Points::Flat(all, r) => all[r.clone()].iter().map(float).collect(),
                        Points::Mixed(v) => v
                            .iter()
                            .map(|(at_ms, value)| match value {
                                HistOrFloat::Float(x) => (*at_ms, vec![0, x.to_bits()]),
                                HistOrFloat::Hist(h) => (*at_ms, hist_bits(h)),
                            })
                            .collect(),
                    };
                    (labels.clone(), points)
                })
                .collect(),
            c0: entry.c0_ms,
            c1: entry.c1_ms,
            first_fill: entry.first_fill_ms,
            reads: entry.reads,
        }
    }

    /// Three float series over the grid `[start, start + 10 steps]`,
    /// unusual values among them, kept to `c1`.
    fn three_series(start: i64, step: i64, c1: i64, first_fill: i64) -> Entry {
        let odd = [f64::from_bits(0x7ff0_0000_0000_0002), -0.0, 1e308];
        let series = (0..3)
            .map(|i| MatrixSeries {
                labels: vec![
                    ("job".to_string(), format!("j{i}")),
                    ("name".to_string(), format!("caf\u{e9}-\u{2713}-{i}")),
                ],
                points: (0..=10)
                    .map(|step_index| {
                        let value = if step_index == 3 {
                            odd[i]
                        } else {
                            (i * 100 + step_index) as f64
                        };
                        (start + step_index as i64 * step, value)
                    })
                    .collect(),
            })
            .collect();
        keep(&QueryResult::Matrix(series), start, c1, first_fill).expect("an entry")
    }

    /// **E1**: the codecs round-trip; the raw entry is within its charge.
    #[test]
    fn e1_an_entry_and_an_ask_round_trip() {
        let start = 1_700_000_000_000;
        let entry = Entry {
            reads: ReadMix::AllRouted,
            ..three_series(start, 15_000, start + 120_000, start + 7)
        };
        let key = key("t1", 15_000);
        let raw = encode_entry(&entry);
        assert!(
            raw.len() as u64 <= charge(&key, &entry),
            "raw {} past the charge {}",
            raw.len(),
            charge(&key, &entry)
        );
        let (decoded, _hold) = decode_entry(&raw, &key, &free_reserve()).expect("decodes");
        assert_eq!(bits(&decoded), bits(&entry), "the entry");
        assert_eq!(charge(&key, &decoded), charge(&key, &entry), "the charge");
        let mut longer = raw.clone();
        longer.push(0);
        assert!(
            decode_entry(&raw[..raw.len() - 1], &key, &free_reserve()).is_err(),
            "one byte short"
        );
        assert!(
            decode_entry(&longer, &key, &free_reserve()).is_err(),
            "one byte long"
        );

        let key = CacheKey {
            resolution_ms: 60_000,
            levels_id: 0xdead_beef_1234,
            ..key
        };
        let ids = vec!["a1".to_string(), "b22".to_string(), "c333".to_string()];
        let raw = encode_ask(&key, start + 30_000, &ids, 123_456_789);
        let ask = decode_ask(&raw).expect("decodes");
        assert_eq!(
            ask,
            Ask {
                allowance: 123_456_789,
                key,
                start_ms: start + 30_000,
                identity: ids,
            }
        );
        let mut longer = raw.clone();
        longer.push(0);
        assert!(decode_ask(&raw[..raw.len() - 1]).is_err(), "one byte short");
        assert!(decode_ask(&longer).is_err(), "one byte long");
    }

    /// A cache on a clock the test moves, with identity `["db"]` read now.
    fn answering_cache() -> (ReadCache, Arc<AtomicI64>) {
        let clock = Arc::new(AtomicI64::new(1_700_000_000_000));
        let clock_read = Arc::clone(&clock);
        let cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: 64 << 20,
            tenant_share_pct: 100,
            clustered: false,
        })
        .with_clock(move || clock_read.load(Ordering::SeqCst));
        commit_identity(&cache, clock.load(Ordering::SeqCst), "db");
        (cache, clock)
    }

    fn commit_identity(cache: &ReadCache, at: i64, id: &str) {
        cache.commit_poll(PollRead {
            lag: None,
            watermarks: None,
            shard_watermarks: Vec::new(),
            identity: (at, vec![id.to_string()]),
        });
    }

    /// **E2**: each of A1-A6 refuses alone.
    #[test]
    fn e2_an_entry_is_sent_only_when_the_asker_can_use_it() {
        let (cache, clock) = answering_cache();
        let now = clock.load(Ordering::SeqCst);
        let start_ms = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        let c1 = start_ms + 600_000;
        let filled_ms = now - 1_000;
        let stored_key = key("", 15_000);
        let entry = three_series(start_ms, 60_000, c1, filled_ms);
        assert_eq!((entry.c0_ms, entry.c1_ms), (start_ms, c1));
        let generation = cache.generation();
        cache.store(stored_key.clone(), entry.clone(), generation);
        assert!(cache.lookup(&stored_key).is_some(), "stored");
        let ask = |start_ms: i64, ids: &[&str], allowance: u64, key: &CacheKey| Ask {
            allowance,
            key: key.clone(),
            start_ms,
            identity: ids.iter().map(|i| i.to_string()).collect(),
        };
        let some = |ask: &Ask| answer_ask(&cache, ask, u64::MAX).expect("within the limit");
        let got = some(&ask(start_ms, &["db"], u64::MAX, &stored_key)).expect("start = c0");
        let (decoded, _h) = decode_entry(&got, &stored_key, &free_reserve()).expect("decodes");
        assert_eq!(bits(&decoded), bits(&entry), "the entry sent");
        assert!(
            some(&ask(c1, &["db"], u64::MAX, &stored_key)).is_some(),
            "start = c1"
        );
        assert!(
            some(&ask(c1 + 15_000, &["db"], u64::MAX, &stored_key)).is_none(),
            "start past c1 (A3)"
        );
        assert!(
            some(&ask(start_ms, &["other"], u64::MAX, &stored_key)).is_none(),
            "another identity (A1)"
        );
        // However large, the entry is sent: the asking server holds it or
        // refuses the request.
        assert!(
            some(&ask(start_ms, &["db"], 1, &stored_key)).is_some(),
            "an entry past the asker's allowance is still sent"
        );
        assert!(
            some(&ask(start_ms, &["db"], u64::MAX, &key("", 30_000))).is_none(),
            "another step (A2)"
        );
        // A histogram point (A5).
        let hk = CacheKey {
            query: Arc::from("h"),
            ..stored_key.clone()
        };
        let mixed = keep(
            &QueryResult::MatrixHist(vec![HistMatrixSeries {
                labels: vec![("job".to_string(), "h".to_string())],
                points: vec![
                    (start_ms, HistOrFloat::Float(1.0)),
                    (start_ms + 60_000, HistOrFloat::Hist(Box::new(hist()))),
                ],
            }]),
            start_ms,
            c1,
            filled_ms,
        )
        .expect("an entry");
        assert!(matches!(mixed.series[0].1, Points::Mixed(_)));
        cache.store(hk.clone(), mixed, cache.generation());
        assert!(cache.lookup(&hk).is_some(), "stored");
        // Sent, every histogram field and its reset hint as stored.
        let got =
            some(&ask(start_ms, &["db"], u64::MAX, &hk)).expect("an entry with a histogram point");
        let (decoded, _h) = decode_entry(&got, &hk, &free_reserve()).expect("decodes");
        let kept = cache.lookup(&hk).expect("stored");
        assert_eq!(bits(&decoded), bits(&kept), "the histogram entry sent");
        // A4, with the identity fresh at each time.
        let at = filled_ms + ENTRY_MAX_AGE_MS - 1;
        clock.store(at, Ordering::SeqCst);
        commit_identity(&cache, at, "db");
        assert!(
            some(&ask(start_ms, &["db"], u64::MAX, &stored_key)).is_some(),
            "one ms inside the hour"
        );
        clock.store(at + 1, Ordering::SeqCst);
        commit_identity(&cache, at + 1, "db");
        assert!(
            some(&ask(start_ms, &["db"], u64::MAX, &stored_key)).is_none(),
            "an hour old (A4)"
        );
    }

    /// **E2 (A1, A2)**: the database is replaced, and the same key filled
    /// again, as the identity snapshot returns (its lock released): the new
    /// database's entry is not sent to an asker of the old one.
    #[test]
    fn e2b_an_entry_of_a_replaced_database_is_not_sent() {
        let (cache, clock) = answering_cache();
        let now = clock.load(Ordering::SeqCst);
        let key = key("", 15_000);
        let start_ms = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        cache.store(
            key.clone(),
            three_series(start_ms, 15_000, start_ms + 30_000, now - 1_000),
            cache.generation(),
        );
        let ask = Ask {
            allowance: u64::MAX,
            key: key.clone(),
            start_ms,
            identity: vec!["db".to_string()],
        };
        assert!(
            answer_ask(&cache, &ask, u64::MAX)
                .expect("within the limit")
                .is_some(),
            "the old database's entry, before the replacement"
        );
        let refill = key.clone();
        crate::metrics::read_cache::AFTER_IDENTITY_SNAPSHOT.set(Some(Box::new(
            move |cache: &ReadCache| {
                commit_identity(cache, now, "replacement");
                cache.store(
                    refill,
                    three_series(start_ms, 15_000, start_ms + 60_000, now - 1_000),
                    cache.generation(),
                );
            },
        )));
        let sent = answer_ask(&cache, &ask, u64::MAX)
            .expect("within the limit")
            .map(|raw| {
                decode_entry(&raw, &key, &free_reserve())
                    .expect("decodes")
                    .0
                    .c1_ms
                    - start_ms
            });
        assert_eq!(
            sent, None,
            "an asker of the old database got the replacement's entry (its end offset, ms)"
        );
        assert!(
            cache.lookup(&key).is_some(),
            "the replacement's entry is stored"
        );
    }

    /// **E4**: an entry whose encoding is longer than the answering
    /// server's limit is refused, so the asker refuses its request; one at
    /// the limit is sent.
    #[test]
    fn e4_an_entry_past_the_answering_limit_is_refused() {
        let (cache, clock) = answering_cache();
        let now = clock.load(Ordering::SeqCst);
        let key = key("", 15_000);
        let start_ms = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        let entry = three_series(start_ms, 15_000, start_ms + 600_000, now - 1_000);
        let whole = encode_entry(&entry).len() as u64;
        cache.store(key.clone(), entry, cache.generation());
        let ask = Ask {
            allowance: u64::MAX,
            key: key.clone(),
            start_ms,
            identity: vec!["db".to_string()],
        };
        assert_eq!(
            answer_ask(&cache, &ask, whole - 1).map(|r| r.map(|raw| raw.len())),
            Err(CopyPastLimit { limit: whole - 1 }),
            "{whole} encoded bytes against a limit of {}",
            whole - 1
        );
        assert_eq!(
            answer_ask(&cache, &ask, whole).map(|r| r.map(|raw| raw.len() as u64)),
            Ok(Some(whole)),
            "at the limit"
        );
    }

    /// **A-T2 (b14)**: float, mixed and flat series round trip, every
    /// histogram field and reset hint kept, the flat points in one
    /// allocation, the charge reserved exactly, and a body one byte short or
    /// long refused.
    #[test]
    fn e1b_float_mixed_flat_series_round_trip() {
        use pulsus_model::{CounterResetHint, FloatHistogram, Span};
        let h1 = FloatHistogram {
            counter_reset_hint: CounterResetHint::CounterReset,
            schema: 1,
            zero_threshold: 0.001,
            zero_count: 2.0,
            count: 9.0,
            sum: -3.25,
            positive_spans: vec![
                Span {
                    offset: -2,
                    length: 2,
                },
                Span {
                    offset: 1,
                    length: 1,
                },
            ],
            negative_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1.0, 2.5, 3.0],
            negative_buckets: vec![0.5],
            custom_values: vec![],
        };
        let h2 = FloatHistogram {
            counter_reset_hint: CounterResetHint::Gauge,
            schema: -53,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 4.0,
            sum: 10.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 3,
            }],
            negative_spans: vec![],
            positive_buckets: vec![1.0, 2.0, 1.0],
            negative_buckets: vec![],
            custom_values: vec![0.5, 1.0, 2.5],
        };
        let key = key("", 15_000);
        let label = |job: &str| vec![("job".to_string(), job.to_string())];
        let entry = Entry {
            series: vec![
                (
                    label("float"),
                    Points::Float(vec![(0, 1.0), (15_000, f64::NAN), (30_000, -0.0)]),
                ),
                (
                    label("mixed"),
                    Points::Mixed(vec![
                        (0, HistOrFloat::Float(1.5)),
                        (15_000, HistOrFloat::Hist(Box::new(h1))),
                        (30_000, HistOrFloat::Float(-0.0)),
                        (45_000, HistOrFloat::Hist(Box::new(h2))),
                    ]),
                ),
                (
                    label("flat"),
                    Points::Flat(Arc::from(vec![(0, 7.0), (15_000, 8.0)]), 0..2),
                ),
            ],
            c0_ms: 0,
            c1_ms: 45_000,
            first_fill_ms: 1,
            bytes: 0,
            reads: ReadMix::Unrouted,
        };
        let raw = encode_entry(&entry);
        let reserve = free_reserve();
        let (decoded, _hold) = decode_entry(&raw, &key, &reserve).expect("decodes");
        assert_eq!(
            bits(&decoded),
            bits(&entry),
            "every point by bits, every hint"
        );
        let hints: Vec<CounterResetHint> = match &decoded.series[1].1 {
            Points::Mixed(points) => points
                .iter()
                .filter_map(|(_, value)| match value {
                    HistOrFloat::Hist(h) => Some(h.counter_reset_hint),
                    HistOrFloat::Float(_) => None,
                })
                .collect(),
            other => panic!("series 1 is {other:?}"),
        };
        assert_eq!(
            hints,
            [CounterResetHint::CounterReset, CounterResetHint::Gauge],
            "the reset hints"
        );
        match (&decoded.series[0].1, &decoded.series[2].1) {
            (Points::Flat(first, ra), Points::Flat(second, rb)) => {
                assert_eq!((ra.clone(), rb.clone()), (0..3, 3..5), "the ranges");
                assert!(Arc::ptr_eq(first, second), "one allocation");
                assert_eq!(first.len(), 5, "of five points");
            }
            other => panic!("series 0 and 2 are {other:?}"),
        }
        assert_eq!(
            reserve.peak(),
            charge(&key, &decoded),
            "the charge reserved"
        );
        assert!(
            raw.len() as u64 <= charge(&key, &entry),
            "{} raw bytes past the charge {}",
            raw.len(),
            charge(&key, &entry)
        );
        assert!(
            decode_entry(&raw[..raw.len() - 1], &key, &free_reserve()).is_err(),
            "one byte short"
        );
        let mut long = raw.clone();
        long.push(0);
        assert!(
            decode_entry(&long, &key, &free_reserve()).is_err(),
            "one byte long"
        );
    }

    fn hist() -> pulsus_model::FloatHistogram {
        pulsus_model::NativeHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 1,
            sum: 1.0,
            positive_spans: vec![pulsus_model::Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            positive_buckets: vec![1],
            negative_buckets: vec![],
            custom_values: vec![],
        }
        .to_float()
    }

    /// Issue #990: an entry made from another server's bytes is no request's,
    /// while it is held and when it is dropped.
    #[test]
    fn an_entry_from_another_server_is_no_requests() {
        let start = 1_700_000_000_000;
        let points = (0..50_000).map(|at| (start + at * 15_000, 1.0)).collect();
        let labels = vec![("job".to_string(), "a".to_string())];
        let series = vec![MatrixSeries { labels, points }];
        let c1 = start + 50_000 * 15_000;
        let entry = keep(&QueryResult::Matrix(series), start, c1, start).expect("an entry");
        let raw = encode_entry(&entry);
        let meter = pulsus_meter::Meter::default();
        pulsus_meter::within(&meter, || {
            let made = decode_entry(&raw, &key("t1", 15_000), &free_reserve()).expect("decodes");
            let held = pulsus_meter::outside(|| meter.signed());
            assert!(held.unsigned_abs() < 4_096, "{held}");
            drop(made);
        });
        let left = meter.signed();
        assert!(left.unsigned_abs() < 4_096, "{left}");
    }

    /// Issue #990: a request told to stop builds no entry from another
    /// server's bytes, and leaves no slot unwritten.
    #[tokio::test]
    async fn a_stopped_request_builds_no_entry() {
        let start = 1_700_000_000_000;
        let entry = three_series(start, 15_000, start + 120_000, start);
        let key = key("t1", 15_000);
        let raw = encode_entry(&entry);
        assert!(decode_entry(&raw, &key, &free_reserve()).is_ok());
        let request = request_memory::Requests::default().enter("/q", "id");
        request.stop();
        request_memory::scope(request, async {
            let stopped = decode_entry(&raw, &key, &free_reserve());
            assert_eq!(stopped.err(), Some(PAST_LIMIT));
        })
        .await;
    }

    /// **E3**: one pool, each ask its own allowance, each buffer its own
    /// hold.
    #[tokio::test]
    async fn e3_the_pool_and_each_allowance_bound_every_hold() {
        let pool = Arc::new(AtomicU64::new(0));
        let one = Reserve::new(Arc::clone(&pool), 100, 80);
        let two = Reserve::new(Arc::clone(&pool), 100, 80);
        let first = one.take(60);
        assert!(first.is_some(), "the first fits");
        assert!(two.take(60).is_none(), "past the pool");
        assert!(one.take(30).is_none(), "past the first's allowance");
        assert_eq!(pool_held(&pool), 60);
        drop(first);
        assert_eq!(pool_held(&pool), 0, "released while its reserve lives");
        let hold = one.take(50).expect("fits again");
        assert_eq!(pool_held(&pool), 50);
        let mut fut = Box::pin(async move {
            let _h = hold;
            std::future::pending::<()>().await;
        });
        assert!(futures::poll!(&mut fut).is_pending());
        assert_eq!(pool_held(&pool), 50, "held inside the future");
        drop(fut);
        assert_eq!(pool_held(&pool), 0, "the dropped future released it");
        drop((one, two));
    }

    // -- stub peers ------------------------------------------------------------

    /// How a scripted reply is held back.
    enum Held {
        /// Nothing is written until the barrier is passed.
        Whole(Arc<Barrier>),
        /// All but the body's last byte is written, then the barrier, then
        /// the last byte.
        LastByte(Arc<Barrier>),
    }

    /// One scripted answer to a cache call; its `content-length` is the
    /// body's length.
    struct Scripted {
        status: u16,
        body: Vec<u8>,
        held: Held,
    }

    fn reply(status: u16, body: Vec<u8>, held: Held) -> Scripted {
        Scripted { status, body, held }
    }

    /// A stub peer: a loopback listener that answers the status call with
    /// the asker's own status body and each cache call with its script.
    struct StubPeer {
        addr: String,
        /// Its member name, set by the asker.
        summary: Arc<OnceLock<String>>,
        /// The cache calls it received.
        posts: Arc<std::sync::atomic::AtomicUsize>,
    }

    type StubBody = http_body_util::StreamBody<
        futures::channel::mpsc::Receiver<
            Result<hyper::body::Frame<bytes::Bytes>, std::convert::Infallible>,
        >,
    >;

    /// One answer of a stub: `status`, a `content-length` of `len`, and a
    /// body whose frames arrive on the returned sender.
    fn stub_response(
        status: u16,
        len: usize,
    ) -> (
        hyper::Response<StubBody>,
        futures::channel::mpsc::Sender<
            Result<hyper::body::Frame<bytes::Bytes>, std::convert::Infallible>,
        >,
    ) {
        let (tx, rx) = futures::channel::mpsc::channel(4);
        let resp = hyper::Response::builder()
            .status(status)
            .header(http::header::CONTENT_LENGTH, len)
            .body(http_body_util::StreamBody::new(rx))
            .expect("a response");
        (resp, tx)
    }

    async fn send(
        tx: &mut futures::channel::mpsc::Sender<
            Result<hyper::body::Frame<bytes::Bytes>, std::convert::Infallible>,
        >,
        bytes: &[u8],
    ) {
        use futures::SinkExt;
        if !bytes.is_empty() {
            let _ = tx
                .send(Ok(hyper::body::Frame::data(bytes::Bytes::copy_from_slice(
                    bytes,
                ))))
                .await;
        }
    }

    async fn wait(barrier: Arc<Barrier>) {
        let _ = tokio::task::spawn_blocking(move || {
            barrier.wait();
        })
        .await;
    }

    /// A stub peer: a loopback HTTP/2 listener, as this server's peer
    /// listener is, that answers the membership call with the asker's map
    /// and its own entry, under the name the asker set, and each cache call
    /// with its script. It runs on a runtime of its own.
    fn stub_peer(script: Vec<Scripted>) -> StubPeer {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        listener.set_nonblocking(true).expect("nonblocking");
        let addr = format!("127.0.0.1:{}", listener.local_addr().expect("addr").port());
        let summary: Arc<OnceLock<String>> = Arc::new(OnceLock::new());
        let script = Arc::new(Mutex::new(std::collections::VecDeque::from(script)));
        let posts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (s2, p2, a2) = (Arc::clone(&summary), Arc::clone(&posts), addr.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("a runtime");
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).expect("a listener");
                while let Ok((tcp, _)) = listener.accept().await {
                    let _ = tcp.set_nodelay(true);
                    let (summary, script, posts, addr) = (
                        Arc::clone(&s2),
                        Arc::clone(&script),
                        Arc::clone(&p2),
                        a2.clone(),
                    );
                    let service = hyper::service::service_fn(
                        move |req: hyper::Request<hyper::body::Incoming>| {
                            let (summary, script, posts, addr) = (
                                Arc::clone(&summary),
                                Arc::clone(&script),
                                Arc::clone(&posts),
                                addr.clone(),
                            );
                            async move {
                                let (method, path) =
                                    (req.method().clone(), req.uri().path().to_string());
                                if method == http::Method::POST && path == MEMBERS_PATH {
                                    let raw = http_body_util::BodyExt::collect(req.into_body())
                                        .await
                                        .map(|c| c.to_bytes())
                                        .unwrap_or_default();
                                    let name = summary.get().cloned().unwrap_or_default();
                                    let body = wire::gzip(&stub_reply(&name, &addr, &raw));
                                    let (resp, mut tx) = stub_response(200, body.len());
                                    tokio::spawn(async move { send(&mut tx, &body).await });
                                    return Ok::<_, std::convert::Infallible>(resp);
                                }
                                drop(req);
                                if method != http::Method::POST || path != CACHE_PATH {
                                    return Ok(stub_response(404, 0).0);
                                }
                                posts.fetch_add(1, Ordering::SeqCst);
                                let Some(reply) = script.lock().expect("script").pop_front() else {
                                    return Ok(stub_response(500, 0).0);
                                };
                                match reply.held {
                                    Held::Whole(barrier) => {
                                        wait(barrier).await;
                                        let (resp, mut tx) =
                                            stub_response(reply.status, reply.body.len());
                                        tokio::spawn(
                                            async move { send(&mut tx, &reply.body).await },
                                        );
                                        Ok(resp)
                                    }
                                    Held::LastByte(barrier) => {
                                        let length = reply.body.len();
                                        let (resp, mut tx) = stub_response(reply.status, length);
                                        tokio::spawn(async move {
                                            send(&mut tx, &reply.body[..length.saturating_sub(1)])
                                                .await;
                                            wait(barrier).await;
                                            send(&mut tx, &reply.body[length.saturating_sub(1)..])
                                                .await;
                                        });
                                        Ok(resp)
                                    }
                                }
                            }
                        },
                    );
                    tokio::spawn(async move {
                        let _ = hyper::server::conn::http2::Builder::new(
                            hyper_util::rt::TokioExecutor::new(),
                        )
                        .serve_connection(hyper_util::rt::TokioIo::new(tcp), service)
                        .await;
                    });
                }
            });
        });
        StubPeer {
            addr,
            summary,
            posts,
        }
    }

    /// A stub's membership reply: the caller's map, with the stub's own
    /// entry as `name` at `addr`, running `test`.
    fn stub_reply(name: &str, addr: &str, zipped: &[u8]) -> Vec<u8> {
        use pulsus_recent::members::{CallBody, Entry, Reply, State};
        let raw = wire::gunzip(zipped, 1 << 20).unwrap_or_default();
        let mut members = serde_json::from_slice::<CallBody>(&raw)
            .map(|c| c.members)
            .unwrap_or_default();
        members.retain(|e| e.name != name);
        members.push(Entry {
            name: name.to_string(),
            addr: addr.to_string(),
            build: "test".to_string(),
            incarnation: 1,
            state: State::Active,
            epoch: 1,
            removed_ms: None,
            gone_ms: None,
        });
        serde_json::to_vec(&Reply {
            name: name.to_string(),
            build: "test".to_string(),
            incarnation: 1,
            version: 0,
            accepted: true,
            store_from_ms: 0,
            unheard: Vec::new(),
            members,
        })
        .expect("a reply")
    }

    fn posts(stubs: &[StubPeer]) -> Vec<usize> {
        stubs
            .iter()
            .map(|s| s.posts.load(Ordering::SeqCst))
            .collect()
    }

    /// The asker `a` with `stubs` as its other peers, its status pull
    /// running, once every stub is ready.
    async fn asker(stubs: &[StubPeer]) -> (Arc<Peers>, tokio::task::JoinHandle<()>) {
        let mut list = vec![("a".to_string(), "127.0.0.1:1".to_string())];
        for (i, stub) in stubs.iter().enumerate() {
            list.push((format!("s{i}"), stub.addr.clone()));
        }
        let peers = Peers::new(PeerConfig::new("a", list, None, "test"));
        for (i, stub) in stubs.iter().enumerate() {
            stub.summary.set(format!("s{i}")).expect("set once");
        }
        let pull = peers.spawn_pull();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !peers.view().fresh(wall_ms()) {
            assert!(Instant::now() < deadline, "the stubs never became ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (peers, pull)
    }

    fn wall_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64)
    }

    async fn pass(barrier: &Arc<Barrier>) {
        let barrier = Arc::clone(barrier);
        tokio::task::spawn_blocking(move || {
            barrier.wait();
        })
        .await
        .expect("the barrier");
    }

    async fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// **P1**: a `404`, a `503` and an expired entry do not end the
    /// search; the usable entry after them is returned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p1_the_search_goes_on_past_unusable_replies() {
        let now = wall_ms();
        let key = key("", 15_000);
        let start = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        let aged = three_series(start, 15_000, start + 60_000, now - ENTRY_MAX_AGE_MS);
        let usable = three_series(start, 15_000, start + 90_000, now - 60_000);
        let zipped = |entry: &Entry| wire::gzip(&encode_entry(entry));
        let gates: Vec<Arc<Barrier>> = (0..4).map(|_| Arc::new(Barrier::new(2))).collect();
        // Each stub's second reply is held until the test ends: the second
        // ask can only end at its deadline.
        let later: Vec<Arc<Barrier>> = (0..4).map(|_| Arc::new(Barrier::new(2))).collect();
        let first = [
            (404, Vec::new()),
            (503, Vec::new()),
            (200, zipped(&aged)),
            (200, zipped(&usable)),
        ];
        let stubs: Vec<StubPeer> = first
            .into_iter()
            .enumerate()
            .map(|(i, (status, body))| {
                stub_peer(vec![
                    reply(status, body, Held::Whole(Arc::clone(&gates[i]))),
                    reply(404, Vec::new(), Held::Whole(Arc::clone(&later[i]))),
                ])
            })
            .collect();
        let (peers, pull) = asker(&stubs).await;
        let clock = ManualClock::new();
        let pe = Arc::new(
            PeerEntries::new(Arc::clone(&peers), 32 << 20, 32 << 20)
                .with_clock(Arc::clone(&clock) as Arc<dyn PeerClock>),
        );
        let spawn = || {
            let (pe, key) = (Arc::clone(&pe), key.clone());
            tokio::spawn(async move {
                let ids = vec!["db".to_string()];
                let accept = move |kept: &Entry| {
                    kept.c0_ms <= start
                        && start <= kept.c1_ms
                        && wall_ms() - kept.first_fill_ms < ENTRY_MAX_AGE_MS
                };
                pe.ask(PeerAsk {
                    key: &key,
                    start_ms: start,
                    identity: &ids,
                    allowance: u64::MAX,
                    accept: &accept,
                    view: None,
                })
                .await
            })
        };
        let task = spawn();
        let calls =
            |i: usize, result: CallResult| peers.calls_total(&format!("s{i}"), Call::Cache, result);
        for (i, want) in [CallResult::Absent, CallResult::Busy, CallResult::Absent]
            .into_iter()
            .enumerate()
        {
            pass(&gates[i]).await;
            wait_until(&format!("stub {i} counted {}", want.label()), || {
                calls(i, want) == 1
            })
            .await;
        }
        pass(&gates[3]).await;
        let got = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the ask ends")
            .expect("the task");
        let (entry, hold) = got.expect("not past the limit").expect("the fourth entry");
        assert_eq!(bits(&entry), bits(&usable), "the usable entry");
        assert_eq!(calls(3, CallResult::Ok), 1, "the fourth counted ok");
        for (i, result) in [CallResult::Absent, CallResult::Busy, CallResult::Absent]
            .into_iter()
            .enumerate()
        {
            let total: u64 = CallResult::ALL.iter().map(|x| calls(i, *x)).sum();
            assert_eq!((calls(i, result), total), (1, 1), "stub {i}");
        }
        assert_eq!(
            hold.bytes(),
            charge(&key, &entry),
            "the entry's charge held"
        );
        drop((entry, hold));
        // One call to each server, and no other.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            posts(&stubs),
            [1, 1, 1, 1],
            "cache calls each stub received"
        );

        // The deadline: 200 ms on the asker's clock from the send, every
        // reply still pending.
        let task = spawn();
        wait_until("the second ask's deadline", || clock.deadlines().len() == 2).await;
        assert_eq!(
            clock.deadlines()[1] - clock.now(),
            Duration::from_millis(200),
            "the deadline from the send"
        );
        wait_until("the second ask reached every stub", || {
            posts(&stubs) == [2, 2, 2, 2]
        })
        .await;
        clock.advance(Duration::from_millis(199));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!task.is_finished(), "ended before its deadline");
        clock.advance(Duration::from_millis(1));
        let got = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the ask ends at its deadline")
            .expect("the task");
        assert!(matches!(got, Ok(None)), "no entry");
        for i in 0..4 {
            assert_eq!(calls(i, CallResult::Timeout), 1, "stub {i} counted timeout");
        }
        assert_eq!(
            posts(&stubs),
            [2, 2, 2, 2],
            "cache calls each stub received"
        );
        for gate in &later {
            pass(gate).await;
        }
        pull.abort();
    }

    /// Spawns one ask on `pe` that accepts any entry.
    fn ask_any(pe: &Arc<PeerEntries>) -> tokio::task::JoinHandle<Result<bool, CopyPastLimit>> {
        let pe = Arc::clone(pe);
        tokio::spawn(async move {
            let key = key("", 15_000);
            let ids = vec!["db".to_string()];
            let accept = |_: &Entry| true;
            pe.ask(PeerAsk {
                key: &key,
                start_ms: 0,
                identity: &ids,
                allowance: u64::MAX,
                accept: &accept,
                view: None,
            })
            .await
            .map(|e| e.is_some())
        })
    }

    /// **P2**: the replies one ask receives together past
    /// `PULSUS_RECENT_REQUEST_LIMIT_BYTES` refuse the request at once
    /// (`422`), without waiting for the others and without a fallback.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p2_replies_past_the_limit_refuse_the_request() {
        const PADDING: usize = 256 << 10;
        let limit = (2 * PADDING + PADDING / 2) as u64;
        let gates: Vec<Arc<Barrier>> = (0..3).map(|_| Arc::new(Barrier::new(2))).collect();
        let stubs: Vec<StubPeer> = (0..3)
            .map(|i| {
                stub_peer(vec![reply(
                    200,
                    vec![0u8; PADDING],
                    Held::LastByte(Arc::clone(&gates[i])),
                )])
            })
            .collect();
        let (peers, pull) = asker(&stubs).await;
        let pe = Arc::new(
            PeerEntries::new(Arc::clone(&peers), limit, limit)
                .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        );
        let task = ask_any(&pe);
        let got = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the ask ends with two replies still held")
            .expect("the task");
        assert_eq!(got, Err(CopyPastLimit { limit }), "refused past the limit");
        let over: u64 = (0..3)
            .map(|i| peers.calls_total(&format!("s{i}"), Call::Cache, CallResult::OverLimit))
            .sum();
        assert_eq!(over, 1, "one reply counted over the limit");
        for gate in &gates {
            pass(gate).await;
        }
        assert_eq!(posts(&stubs), [1, 1, 1], "cache calls each stub received");
        pull.abort();
    }

    /// **P2b**: asks in flight on one server do not share a pool: two asks
    /// each hold a reply that together pass one ask's limit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p2b_two_asks_in_flight_do_not_share_a_pool() {
        const PADDING: usize = 256 << 10;
        let limit = (PADDING + PADDING / 2) as u64;
        let gates: Vec<Arc<Barrier>> = (0..2).map(|_| Arc::new(Barrier::new(2))).collect();
        let stubs = vec![stub_peer(
            gates
                .iter()
                .map(|g| reply(200, vec![0u8; PADDING], Held::LastByte(Arc::clone(g))))
                .collect(),
        )];
        let (peers, pull) = asker(&stubs).await;
        let pe = Arc::new(
            PeerEntries::new(Arc::clone(&peers), limit, limit)
                .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        );
        let over = || peers.calls_total("s0", Call::Cache, CallResult::OverLimit);
        let first = ask_any(&pe);
        wait_until("the first call", || posts(&stubs) == [1]).await;
        let second = ask_any(&pe);
        wait_until("the second call", || posts(&stubs) == [2]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(over(), 0, "the second reply is held beside the first");
        assert!(
            !second.is_finished(),
            "the second ask still reads its reply"
        );
        for gate in &gates {
            pass(gate).await;
        }
        for task in [first, second] {
            let got = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("the ask ends")
                .expect("the task");
            assert_eq!(got, Ok(false), "not an entry, and not refused");
        }
        pull.abort();
    }

    /// The warnings logged while it is the default subscriber: each one's
    /// `peak_bytes`.
    #[derive(Clone, Default)]
    struct Warnings(Arc<std::sync::Mutex<Vec<u64>>>);

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String, Option<u64>);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    }
                }
                fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                    if field.name() == "peak_bytes" {
                        self.1 = Some(value);
                    }
                }
            }
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            let mut fields = Fields(String::new(), None);
            event.record(&mut fields);
            if fields.0 == "read cache copy past the warning threshold" {
                self.0
                    .lock()
                    .expect("the warnings")
                    .push(fields.1.unwrap_or(0));
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// **P4**: an ask that holds more than `PULSUS_RECENT_REQUEST_WARN_BYTES`
    /// still copies its entry, and logs exactly one warning; an ask under it
    /// logs none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p4_an_ask_past_the_warning_copies_and_warns_once() {
        let now = wall_ms();
        let start = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        let entry = three_series(start, 15_000, start + 90_000, now - 60_000);
        let gates: Vec<Arc<Barrier>> = (0..3).map(|_| Arc::new(Barrier::new(2))).collect();
        let stubs = vec![stub_peer(
            gates
                .iter()
                .map(|gate| {
                    reply(
                        200,
                        wire::gzip(&encode_entry(&entry)),
                        Held::Whole(Arc::clone(gate)),
                    )
                })
                .collect(),
        )];
        let (peers, pull) = asker(&stubs).await;
        let warned = PeerEntries::new(Arc::clone(&peers), 1, 32 << 20)
            .with_clock(ManualClock::new() as Arc<dyn PeerClock>);
        let quiet = PeerEntries::new(Arc::clone(&peers), 32 << 20, 32 << 20)
            .with_clock(ManualClock::new() as Arc<dyn PeerClock>);
        let seen = Warnings::default();
        let _default = tracing::subscriber::set_default(seen.clone());
        let key = key("", 15_000);
        let ids = vec!["db".to_string()];
        let accept = |_: &Entry| true;
        let one = |pe: &'static str, gate_index: usize| {
            let pe = if pe == "warned" { &warned } else { &quiet };
            let gate = Arc::clone(&gates[gate_index]);
            let (key, ids) = (&key, &ids);
            async move {
                let (got, ()) = tokio::join!(
                    pe.ask(PeerAsk {
                        key,
                        start_ms: 0,
                        identity: ids,
                        allowance: u64::MAX,
                        accept: &accept,
                        view: None,
                    }),
                    pass(&gate)
                );
                got.map(|e| e.is_some())
            }
        };
        let count = || seen.0.lock().expect("the warnings").clone();
        assert_eq!(one("warned", 0).await, Ok(true), "the entry is copied");
        let after_one = count();
        assert_eq!(after_one.len(), 1, "one warning for the first ask");
        assert!(after_one[0] > 1, "its peak, {} B, past 1 B", after_one[0]);
        assert_eq!(one("warned", 1).await, Ok(true), "the entry is copied");
        assert_eq!(count().len(), 2, "one warning for the second ask");
        assert_eq!(warned.warnings(), 2, "counted once an ask");
        assert_eq!(one("quiet", 2).await, Ok(true), "the entry is copied");
        assert_eq!(count().len(), 2, "no warning under the threshold");
        assert_eq!(quiet.warnings(), 0, "none counted");
        pull.abort();
    }

    /// **P5**: a peer's `413` for the ask refuses the request (`422`); it is
    /// not evaluated elsewhere.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p5_a_peers_refusal_for_size_refuses_the_request() {
        let gate = Arc::new(Barrier::new(2));
        let stubs = vec![stub_peer(vec![reply(
            413,
            Vec::new(),
            Held::Whole(Arc::clone(&gate)),
        )])];
        let (peers, pull) = asker(&stubs).await;
        let limit = 32 << 20;
        let pe = Arc::new(
            PeerEntries::new(Arc::clone(&peers), limit, limit)
                .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        );
        let task = ask_any(&pe);
        pass(&gate).await;
        let got = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the ask ends")
            .expect("the task");
        assert_eq!(got, Err(CopyPastLimit { limit }), "refused");
        assert_eq!(
            peers.calls_total("s0", Call::Cache, CallResult::OverLimit),
            1,
            "counted over the limit"
        );
        pull.abort();
    }
}
