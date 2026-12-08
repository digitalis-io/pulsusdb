//! Issue #946: the PromQL label cache shared between servers. One server
//! of `PULSUS_PEERS` reads ClickHouse for its label cache; every other
//! server copies that server's cache, all of it or what changed since its
//! last copy, and commits it with that server's header.
//!
//! **Request**, raw then gzip, little-endian, strings as a `u32` length
//! then bytes: the tenant count (u32); the asker's cache window in
//! milliseconds (i64); per tenant the tenant (string), whether the tenant's
//! stored position names the server asked (u8: 1 or 0), the position's
//! epoch (i64, 0 without) and generation (u64, 0 without), the asker's
//! watermark (i64: its slot's opening time while cold), and whether it
//! asks for a pass started after it opened (u8: 1 when the tenant has
//! never committed and does not read ClickHouse itself, else 0).
//!
//! **Answer**, raw then gzip: the section count (u32), the source's cache
//! window in milliseconds (i64), then one section per requested tenant, in
//! request order, then nothing. A section is its
//! status (u8: 0 absent, 1 behind, 2 unchanged, 3 delta, 4 full); for 2, 3
//! and 4 the epoch (i64), the generation (u64), the watermark, the
//! covered-from edge and the source's cache window in milliseconds (i64
//! each); for 3 and 4 the record count (u32), the records, and the record
//! count again (u32). A record is a tag
//! (u8): 0, a series: its fingerprint (16 bytes), its bucket index (u32,
//! `bucket_ms / ACTIVITY_BUCKET_MS`), its metric name (string) and its
//! labels (u32 count, each key then value, strings, in stored order); 1, a
//! raise: its fingerprint (16 bytes) and bucket index (u32). A body cut
//! short, with bytes left over, or with a status or tag not listed is
//! malformed.

use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use pulsus_model::{ACTIVITY_BUCKET_MS, Fingerprint, LabelSet, Tenant};
use pulsus_recent::wire::WireError;

use super::labels::{LabelCache, Position, TenantCache};
use super::refresh::APPLY_BATCH_ROWS;

/// One tenant of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReqTenant {
    pub tenant: Tenant,
    /// The epoch and generation of the pass this tenant last copied from
    /// the server asked, when it did.
    pub position: Option<(i64, u64)>,
    /// The asker's watermark; its slot's opening time while cold.
    pub watermark_ms: i64,
    /// The asker's tenant has never committed and does not read
    /// ClickHouse itself for its window: it asks for a pass of the
    /// source started after it opened.
    pub wants_pass: bool,
}

/// A whole request: the asker's cache window and its tenants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelsRequest {
    /// The asker's `PULSUS_CACHE_WINDOW`, milliseconds.
    pub window_ms: i64,
    pub tenants: Vec<ReqTenant>,
}

/// What a copy was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Full,
    Delta,
}

/// A section's header: the source's last committed pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub epoch: i64,
    pub generation: u64,
    pub watermark_ms: i64,
    pub covered_from_ms: i64,
    /// The source's `PULSUS_CACHE_WINDOW`, milliseconds.
    pub window_ms: i64,
}

/// One record of a section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    Series {
        fp: Fingerprint,
        bucket: u32,
        metric: String,
        pairs: Vec<(String, String)>,
    },
    Raise {
        fp: Fingerprint,
        bucket: u32,
    },
}

/// One decoded section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Section {
    pub status: u8,
    pub header: Option<Header>,
    pub records: Vec<Record>,
}

pub const ABSENT: u8 = 0;
pub const BEHIND: u8 = 1;
pub const UNCHANGED: u8 = 2;
pub const DELTA: u8 = 3;
pub const FULL: u8 = 4;

/// How one section applied on the asking server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SectionOutcome {
    Absent,
    Behind,
    Unchanged,
    Copied(Kind),
    /// A delta raised a series this server does not hold: nothing was
    /// committed and the next ask is for all of it.
    Missing,
    /// The source's cache window is not this server's: the copy is not
    /// applied, and this tenant reads ClickHouse itself.
    Narrow,
    /// The section did not decode, or the answer it came in was refused.
    Failed,
}

/// Why a label call is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// `400`.
    Malformed,
    /// `413`.
    OverLimit,
}

const CUT: WireError = WireError("the body ends early");
const LEFT: WireError = WireError("bytes left after the body");
const NOT_UTF8: WireError = WireError("a string is not UTF-8");
const NOT_A_TENANT: WireError = WireError("not a tenant");
const BAD_STATUS: WireError = WireError("a status not listed");
const BAD_TAG: WireError = WireError("a record tag not listed");

/// A series record's tag.
const SERIES: u8 = 0;
/// A raise record's tag.
const RAISE: u8 = 1;

fn read_array<const N: usize>(r: &mut impl Read) -> Result<[u8; N], WireError> {
    let mut b = [0u8; N];
    r.read_exact(&mut b).map_err(|_| CUT)?;
    Ok(b)
}

fn read_u8(r: &mut impl Read) -> Result<u8, WireError> {
    Ok(read_array::<1>(r)?[0])
}

fn read_u32(r: &mut impl Read) -> Result<u32, WireError> {
    Ok(u32::from_le_bytes(read_array(r)?))
}

fn read_u64(r: &mut impl Read) -> Result<u64, WireError> {
    Ok(u64::from_le_bytes(read_array(r)?))
}

fn read_i64(r: &mut impl Read) -> Result<i64, WireError> {
    Ok(i64::from_le_bytes(read_array(r)?))
}

/// A `u32` length, then that many bytes of UTF-8. The bytes are read as
/// they come, so a length past the body allocates no more than it holds.
fn read_string(r: &mut impl Read) -> Result<String, WireError> {
    let n = u64::from(read_u32(r)?);
    let mut bytes = Vec::new();
    r.take(n).read_to_end(&mut bytes).map_err(|_| CUT)?;
    if bytes.len() as u64 != n {
        return Err(CUT);
    }
    String::from_utf8(bytes).map_err(|_| NOT_UTF8)
}

fn read_fp(r: &mut impl Read) -> Result<Fingerprint, WireError> {
    Ok(Fingerprint::from_raw(u128::from_le_bytes(read_array(r)?)))
}

/// Nothing is left to read.
fn read_end(r: &mut impl Read) -> Result<(), WireError> {
    let mut b = [0u8; 1];
    loop {
        match r.read(&mut b) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(LEFT),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return Err(CUT),
        }
    }
}

fn put_u32(out: &mut impl Write, v: u32) -> std::io::Result<()> {
    out.write_all(&v.to_le_bytes())
}

fn put_str(out: &mut impl Write, s: &str) -> std::io::Result<()> {
    put_u32(out, s.len() as u32)?;
    out.write_all(s.as_bytes())
}

fn put_fp(out: &mut impl Write, fp: Fingerprint) -> std::io::Result<()> {
    out.write_all(&pulsus_recent::wire::raw(fp).to_le_bytes())
}

/// `tenant`'s part of a request to the member named `peer`.
pub(crate) fn request_of(slot: &TenantCache, tenant: &Tenant, peer: &str) -> ReqTenant {
    let (generation, watermark_ms) = {
        let index = slot.read_index();
        (index.generation, index.watermark_ms)
    };
    ReqTenant {
        tenant: tenant.clone(),
        position: slot
            .position()
            .filter(|p| p.peer == peer)
            .map(|p| (p.epoch, p.generation)),
        watermark_ms: if generation == 0 {
            slot.opened_ms
        } else {
            watermark_ms
        },
        wants_pass: generation == 0 && !slot.own_only.load(Ordering::Relaxed),
    }
}

/// The raw request.
pub fn encode_request(req: &LabelsRequest) -> Vec<u8> {
    let tenants = &req.tenants;
    let mut out = Vec::with_capacity(12 + tenants.len() * 48);
    out.extend_from_slice(&(tenants.len() as u32).to_le_bytes());
    out.extend_from_slice(&req.window_ms.to_le_bytes());
    for t in tenants {
        let name = t.tenant.as_str();
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        let (has, (epoch, generation)) = match t.position {
            Some(p) => (1u8, p),
            None => (0u8, (0, 0)),
        };
        out.push(has);
        out.extend_from_slice(&epoch.to_le_bytes());
        out.extend_from_slice(&generation.to_le_bytes());
        out.extend_from_slice(&t.watermark_ms.to_le_bytes());
        out.push(u8::from(t.wants_pass));
    }
    out
}

/// A raw request, decoded.
pub fn decode_request(raw: &[u8]) -> Result<LabelsRequest, WireError> {
    let r = &mut &raw[..];
    let n = read_u32(r)? as usize;
    let window_ms = read_i64(r)?;
    // Each tenant takes at least 30 bytes.
    let mut out = Vec::with_capacity(n.min(raw.len() / 30));
    for _ in 0..n {
        let name = read_string(r)?;
        let tenant = if name.is_empty() {
            Tenant::from_header(None, false)
        } else {
            let value = http::HeaderValue::from_str(&name).map_err(|_| NOT_A_TENANT)?;
            Tenant::from_header(Some(&value), false)
        }
        .map_err(|_| NOT_A_TENANT)?;
        let has = read_u8(r)?;
        let (epoch, generation) = (read_i64(r)?, read_u64(r)?);
        let position = match has {
            0 => None,
            1 => Some((epoch, generation)),
            _ => return Err(WireError("a position flag not listed")),
        };
        let watermark_ms = read_i64(r)?;
        let wants_pass = match read_u8(r)? {
            0 => false,
            1 => true,
            _ => return Err(WireError("a pass flag not listed")),
        };
        out.push(ReqTenant {
            tenant,
            position,
            watermark_ms,
            wants_pass,
        });
    }
    read_end(r)?;
    Ok(LabelsRequest {
        window_ms,
        tenants: out,
    })
}

fn put_header(out: &mut impl Write, h: &Header) -> std::io::Result<()> {
    out.write_all(&h.epoch.to_le_bytes())?;
    out.write_all(&h.generation.to_le_bytes())?;
    out.write_all(&h.watermark_ms.to_le_bytes())?;
    out.write_all(&h.covered_from_ms.to_le_bytes())?;
    out.write_all(&h.window_ms.to_le_bytes())
}

fn read_header(r: &mut impl Read) -> Result<Header, WireError> {
    Ok(Header {
        epoch: read_i64(r)?,
        generation: read_u64(r)?,
        watermark_ms: read_i64(r)?,
        covered_from_ms: read_i64(r)?,
        window_ms: read_i64(r)?,
    })
}

fn put_record(out: &mut impl Write, record: &Record) -> std::io::Result<()> {
    match record {
        Record::Series {
            fp,
            bucket,
            metric,
            pairs,
        } => {
            out.write_all(&[SERIES])?;
            put_fp(out, *fp)?;
            put_u32(out, *bucket)?;
            put_str(out, metric)?;
            put_u32(out, pairs.len() as u32)?;
            for (k, v) in pairs {
                put_str(out, k)?;
                put_str(out, v)?;
            }
            Ok(())
        }
        Record::Raise { fp, bucket } => {
            out.write_all(&[RAISE])?;
            put_fp(out, *fp)?;
            put_u32(out, *bucket)
        }
    }
}

fn read_record(r: &mut impl Read) -> Result<Record, WireError> {
    match read_u8(r)? {
        SERIES => {
            let fp = read_fp(r)?;
            let bucket = read_u32(r)?;
            let metric = read_string(r)?;
            let n = read_u32(r)? as usize;
            // A pair takes at least 8 bytes; no more are reserved than a
            // small label set needs.
            let mut pairs = Vec::with_capacity(n.min(64));
            for _ in 0..n {
                pairs.push((read_string(r)?, read_string(r)?));
            }
            Ok(Record::Series {
                fp,
                bucket,
                metric,
                pairs,
            })
        }
        RAISE => Ok(Record::Raise {
            fp: read_fp(r)?,
            bucket: read_u32(r)?,
        }),
        _ => Err(BAD_TAG),
    }
}

/// Writes `section` as it crosses the network.
pub fn write_section(out: &mut impl Write, section: &Section) -> std::io::Result<()> {
    out.write_all(&[section.status])?;
    if let Some(h) = &section.header {
        put_header(out, h)?;
    }
    if matches!(section.status, DELTA | FULL) {
        put_u32(out, section.records.len() as u32)?;
        for record in &section.records {
            put_record(out, record)?;
        }
        put_u32(out, section.records.len() as u32)?;
    }
    Ok(())
}

/// Writes `sections` as a whole answer from a source with cache window
/// `window_ms`: their count, the window, then each.
pub fn write_answer(
    out: &mut impl Write,
    window_ms: i64,
    sections: &[Section],
) -> std::io::Result<()> {
    put_u32(out, sections.len() as u32)?;
    out.write_all(&window_ms.to_le_bytes())?;
    for s in sections {
        write_section(out, s)?;
    }
    Ok(())
}

/// Reads a section's status and, when it has one, its header.
fn read_head(r: &mut impl Read) -> Result<(u8, Option<Header>), WireError> {
    match read_u8(r)? {
        s @ (ABSENT | BEHIND) => Ok((s, None)),
        s @ (UNCHANGED | DELTA | FULL) => Ok((s, Some(read_header(r)?))),
        _ => Err(BAD_STATUS),
    }
}

/// Reads one section.
pub fn decode_section(r: &mut impl Read) -> Result<Section, WireError> {
    let (status, header) = read_head(r)?;
    let mut records = Vec::new();
    if matches!(status, DELTA | FULL) {
        let n = read_u32(r)?;
        for _ in 0..n {
            records.push(read_record(r)?);
        }
        if read_u32(r)? != n {
            return Err(WireError("a record count that differs from its repeat"));
        }
    }
    Ok(Section {
        status,
        header,
        records,
    })
}

/// Reads a whole answer: the section count, the source's cache window,
/// each section, then the end.
pub fn decode_answer(r: &mut impl Read) -> Result<(i64, Vec<Section>), WireError> {
    let n = read_u32(r)?;
    let window_ms = read_i64(r)?;
    let sections = (0..n)
        .map(|_| decode_section(r))
        .collect::<Result<Vec<_>, _>>()?;
    read_end(r)?;
    Ok((window_ms, sections))
}

/// Writes series `id` of `index` as a series record.
fn put_series(
    out: &mut impl Write,
    index: &super::promql_label_index::LabelIndex,
    id: u32,
) -> std::io::Result<()> {
    out.write_all(&[SERIES])?;
    put_fp(out, index.fingerprint(id))?;
    put_u32(out, index.hour(id))?;
    put_str(out, index.metric_name(id))?;
    put_u32(out, index.label_pairs(id).count() as u32)?;
    for (k, v) in index.label_pairs(id) {
        put_str(out, k)?;
        put_str(out, v)?;
    }
    Ok(())
}

/// Writes `slot`'s section for `req`, from this server's cache built at
/// `epoch`, under the index's read lock: absent while cold; behind when
/// its last committed pass started before the asker's watermark;
/// unchanged when the asker's position is that pass; a delta of every
/// series inserted or raised after the asker's position when the position
/// is an earlier pass of this cache; otherwise every series.
pub(crate) fn encode_section(
    slot: &TenantCache,
    epoch: i64,
    window_ms: i64,
    req: &ReqTenant,
    out: &mut impl Write,
) -> std::io::Result<()> {
    let index = slot.read_index();
    if index.generation == 0 {
        return out.write_all(&[ABSENT]);
    }
    if index.watermark_ms < req.watermark_ms {
        return out.write_all(&[BEHIND]);
    }
    let header = Header {
        epoch,
        generation: index.generation,
        watermark_ms: index.watermark_ms,
        covered_from_ms: index.covered_from_ms,
        window_ms,
    };
    let since = match req.position {
        Some((e, g)) if e == epoch && g == index.generation => {
            out.write_all(&[UNCHANGED])?;
            return put_header(out, &header);
        }
        Some((e, g)) if e == epoch && g < index.generation => Some(g),
        _ => None,
    };
    let n = index.len() as u32;
    match since {
        None => {
            out.write_all(&[FULL])?;
            put_header(out, &header)?;
            put_u32(out, n)?;
            for id in 0..n {
                put_series(out, &index, id)?;
            }
            put_u32(out, n)?;
        }
        Some(g) => {
            let changed = |id: u32| u64::from(index.generations(id).1) > g;
            out.write_all(&[DELTA])?;
            put_header(out, &header)?;
            let count = (0..n).filter(|&id| changed(id)).count() as u32;
            put_u32(out, count)?;
            for id in (0..n).filter(|&id| changed(id)) {
                if u64::from(index.generations(id).0) > g {
                    put_series(out, &index, id)?;
                } else {
                    out.write_all(&[RAISE])?;
                    put_fp(out, index.fingerprint(id))?;
                    put_u32(out, index.hour(id))?;
                }
            }
            put_u32(out, count)?;
        }
    }
    Ok(())
}

/// A buffer that refuses a write past `limit` bytes.
struct Capped {
    out: Vec<u8>,
    limit: u64,
}

impl Write for Capped {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if (self.out.len() + buf.len()) as u64 > self.limit {
            return Err(std::io::Error::other("past the limit"));
        }
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The gzipped answer to the raw request `raw`; past `limit` zipped bytes
/// it is refused. Each requested tenant is put in use, so a tenant this
/// server did not hold is passed from now on.
pub fn answer_labels(cache: &LabelCache, raw: &[u8], limit: u64) -> Result<Vec<u8>, Refusal> {
    let req = decode_request(raw).map_err(|_| Refusal::Malformed)?;
    let past = |_| Refusal::OverLimit;
    let mut enc = std::io::BufWriter::with_capacity(
        64 * 1024,
        flate2::write::GzEncoder::new(
            Capped {
                out: Vec::new(),
                limit,
            },
            flate2::Compression::new(7),
        ),
    );
    put_u32(&mut enc, req.tenants.len() as u32).map_err(past)?;
    enc.write_all(&cache.config.window_ms.to_le_bytes())
        .map_err(past)?;
    for t in &req.tenants {
        let slot = cache.tenant_cache(&t.tenant);
        encode_section(&slot, cache.epoch, cache.config.window_ms, t, &mut enc).map_err(past)?;
    }
    let enc = enc.into_inner().map_err(|_| Refusal::OverLimit)?;
    Ok(enc.finish().map_err(past)?.out)
}

const NOT_ASKED: WireError = WireError("a section the request did not ask for");
const COUNT: WireError = WireError("a record count that differs from its repeat");
const SECTIONS: WireError = WireError("a section count that differs from the request's");

/// What reading one section left to do: nothing, or a commit once the
/// whole answer is known to be valid.
enum Read1 {
    /// Absent, behind or unchanged.
    Done(SectionOutcome),
    /// Every record applied; the header is committed with the answer.
    Pending(Header, Kind),
    /// A delta raised a series this server does not hold.
    Missing,
    /// The source's cache window is not this server's; nothing was
    /// applied.
    Narrow,
}

/// Reads one section asked for with `asked`, checked against it, and
/// applies its records in batches of [`APPLY_BATCH_ROWS`], each decoded
/// with no lock held and applied under one write lock. Commits nothing.
///
/// With no position asked, only absent, behind or a full copy is
/// accepted; with one, an unchanged must name that pass and a delta a
/// later pass of the same epoch. A copy must start no earlier than the
/// asker's watermark. A copy from a source whose cache window is not
/// `window_ms`, this server's, is read but not applied: a narrower one
/// lacks series this server lists, and a wider one holds series it does
/// not.
fn read_section(
    slot: &TenantCache,
    asked: &ReqTenant,
    window_ms: i64,
    r: &mut impl Read,
) -> Result<Read1, WireError> {
    let (status, header) = read_head(r)?;
    match status {
        ABSENT => return Ok(Read1::Done(SectionOutcome::Absent)),
        BEHIND => return Ok(Read1::Done(SectionOutcome::Behind)),
        _ => {}
    }
    let header = header.ok_or(BAD_STATUS)?;
    if header.watermark_ms < asked.watermark_ms {
        return Err(NOT_ASKED);
    }
    let asked_ok = match (status, asked.position) {
        (FULL, _) => true,
        (UNCHANGED, Some((e, g))) => header.epoch == e && header.generation == g,
        (DELTA, Some((e, g))) => header.epoch == e && header.generation > g,
        _ => false,
    };
    if !asked_ok {
        return Err(NOT_ASKED);
    }
    if status == UNCHANGED {
        return Ok(Read1::Done(SectionOutcome::Unchanged));
    }
    let kind = if status == FULL {
        Kind::Full
    } else {
        Kind::Delta
    };
    let covers = header.window_ms == window_ms;
    let declared = read_u32(r)?;
    let mut left = declared as usize;
    let mut batch: Vec<Record> = Vec::with_capacity(left.min(APPLY_BATCH_ROWS));
    let mut missing = false;
    while left > 0 {
        let take = left.min(APPLY_BATCH_ROWS);
        left -= take;
        batch.clear();
        for _ in 0..take {
            batch.push(read_record(r)?);
        }
        if missing || !covers {
            continue;
        }
        let mut index = slot.write_index();
        for record in batch.drain(..) {
            match record {
                Record::Series {
                    fp,
                    bucket,
                    metric,
                    pairs,
                } => index.apply(
                    fp,
                    &metric,
                    i64::from(bucket) * ACTIVITY_BUCKET_MS,
                    i64::MIN,
                    || LabelSet::from_verbatim(pairs),
                ),
                Record::Raise { fp, bucket } => {
                    if !index.raise(fp, i64::from(bucket) * ACTIVITY_BUCKET_MS) {
                        missing = true;
                        break;
                    }
                }
            }
        }
    }
    if read_u32(r)? != declared {
        return Err(COUNT);
    }
    Ok(if !covers {
        Read1::Narrow
    } else if missing {
        Read1::Missing
    } else {
        Read1::Pending(header, kind)
    })
}

/// Saves what reading one section of a valid answer from the member
/// named `peer` left to do: a pending copy commits with the source's header and
/// sets the position; a missing series clears the position; a narrow copy
/// marks the tenant to read ClickHouse itself.
fn finish(slot: &TenantCache, peer: &str, read: Read1) -> SectionOutcome {
    match read {
        Read1::Done(outcome) => outcome,
        Read1::Pending(header, kind) => {
            slot.write_index()
                .commit(header.watermark_ms, header.covered_from_ms);
            slot.failed_at_ms.store(i64::MIN, Ordering::Relaxed);
            slot.own_only.store(false, Ordering::Relaxed);
            slot.set_position(Some(Position {
                peer: peer.to_string(),
                epoch: header.epoch,
                generation: header.generation,
            }));
            SectionOutcome::Copied(kind)
        }
        Read1::Missing => {
            slot.set_position(None);
            SectionOutcome::Missing
        }
        Read1::Narrow => {
            slot.own_only.store(true, Ordering::Relaxed);
            SectionOutcome::Narrow
        }
    }
}

/// One section from the member named `peer`, asked for with `asked`, read,
/// checked and saved on its own ([`read_section`], then [`finish`]): the
/// unit tests' route; a server applies a whole answer ([`apply_answer`]).
#[cfg(test)]
pub(crate) fn apply_section(
    slot: &TenantCache,
    peer: &str,
    asked: &ReqTenant,
    window_ms: i64,
    r: &mut impl Read,
) -> SectionOutcome {
    match read_section(slot, asked, window_ms, r) {
        Ok(read) => finish(slot, peer, read),
        Err(_) => SectionOutcome::Failed,
    }
}

/// Applies the zipped answer of the member named `peer` to the request `asked`,
/// encoded from `tenants`. Every section is read and its records applied
/// first; only when the section count matches the request, every section
/// decoded and passed its checks, and nothing follows the last, is each
/// saved ([`finish`]) and each copy counted; when the answer's window is
/// not this server's, every tenant is saved as narrow. Otherwise nothing is saved,
/// every outcome is `Failed`, and the records applied stay, as a failed
/// pass's rows do.
pub(crate) fn apply_answer(
    cache: &LabelCache,
    peer: &str,
    tenants: &[(Tenant, Arc<TenantCache>)],
    asked: &[ReqTenant],
    zipped: &[u8],
) -> Vec<(Tenant, SectionOutcome)> {
    let mut r = std::io::BufReader::with_capacity(64 * 1024, flate2::read::GzDecoder::new(zipped));
    let window_ms = cache.config.window_ms;
    let read = (|| -> Result<(i64, Vec<Read1>), WireError> {
        if read_u32(&mut r)? as usize != tenants.len() || asked.len() != tenants.len() {
            return Err(SECTIONS);
        }
        let source_window_ms = read_i64(&mut r)?;
        let reads = tenants
            .iter()
            .zip(asked)
            .map(|((_, slot), ask)| read_section(slot, ask, window_ms, &mut r))
            .collect::<Result<Vec<_>, _>>()?;
        read_end(&mut r)?;
        Ok((source_window_ms, reads))
    })();
    let Ok((source_window_ms, reads)) = read else {
        return tenants
            .iter()
            .map(|(t, _)| (t.clone(), SectionOutcome::Failed))
            .collect();
    };
    tenants
        .iter()
        .zip(reads)
        .map(|((tenant, slot), read)| {
            // A source with another window: whatever its sections say,
            // none can be copied, so every tenant reads ClickHouse itself
            // now, not once a copy is due.
            let read = if source_window_ms == window_ms {
                read
            } else {
                Read1::Narrow
            };
            let outcome = finish(slot, peer, read);
            if let SectionOutcome::Copied(kind) = outcome {
                let series = slot.read_index().len() as u64;
                cache
                    .metrics
                    .record_refresh(series, cache.config.cache_max_series);
                match kind {
                    Kind::Full => &cache.metrics.copies_full_total,
                    Kind::Delta => &cache.metrics.copies_delta_total,
                }
                .fetch_add(1, Ordering::Relaxed);
            }
            (tenant.clone(), outcome)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::metrics::labels::{Resolution, resolve_over};
    use crate::metrics::matcher::{DataWindow, LabelMatcher, MatchOp};
    use crate::metrics::refresh::apply_batch;
    use crate::metrics::rows::RegistrationRow;
    use crate::metrics::stats::CacheMetrics;

    const H: i64 = ACTIVITY_BUCKET_MS;
    const H0: i64 = 490_000 * H;
    const H1: i64 = H0 + H;
    const H2: i64 = H0 + 2 * H;
    const MIN: i64 = 60_000;
    /// The source's epoch.
    const L_EPOCH: i64 = 1_000;
    /// Every cache's window here: one hour, which L's lower bound of H0 at
    /// `H1 + 30 min` covers.
    const WINDOW: i64 = 3_600_000;

    fn empty() -> Tenant {
        Tenant::from_header(None, false).expect("the empty tenant")
    }

    fn named(name: &'static str) -> Tenant {
        Tenant::from_header(Some(&http::HeaderValue::from_static(name)), false).expect("a tenant")
    }

    fn slot(opened_ms: i64) -> TenantCache {
        TenantCache::new(64, opened_ms)
    }

    /// F0's series `k` of metric `m`.
    fn f0_row(m: usize, k: usize, bucket_ms: i64) -> RegistrationRow {
        let pairs = vec![
            ("env".to_string(), "prod".to_string()),
            ("instance".to_string(), format!("i{k}")),
            ("job".to_string(), format!("j{}", k % 3)),
            ("zone".to_string(), format!("z{}", k % 4)),
        ];
        RegistrationRow {
            fingerprint: Fingerprint::from_raw(((m as u128) << 32) | (k as u128 + 1)),
            metric_name: format!("m{m}"),
            bucket_ms,
            labels: LabelSet::from_verbatim(pairs).to_canonical_json(),
        }
    }

    /// F0's 1,200 rows: the first 600 at H0, the rest at H1.
    fn f0_rows() -> Vec<RegistrationRow> {
        let mut rows = Vec::new();
        for m in 0..3 {
            for k in 0..400 {
                let n = m * 400 + k;
                rows.push(f0_row(m, k, if n < 600 { H0 } else { H1 }));
            }
        }
        rows
    }

    /// A pass's rows applied to `slot`.
    fn feed(slot: &TenantCache, mut rows: Vec<RegistrationRow>, now: i64, lb: i64) {
        apply_batch(slot, &mut rows, false, now, lb);
    }

    fn commit(slot: &TenantCache, now: i64, lb: i64) {
        slot.write_index().commit(now, lb);
    }

    /// L after F0's build, committed at `H1 + 30 min` with lower bound H0.
    fn l0() -> TenantCache {
        let l = slot(0);
        let mut rows = f0_rows();
        apply_batch(&l, &mut rows, true, H1 + 30 * MIN, H0);
        commit(&l, H1 + 30 * MIN, H0);
        l
    }

    type Set = BTreeSet<(u128, String, Vec<(String, String)>, u32)>;

    fn set(slot: &TenantCache) -> Set {
        let ix = slot.read_index();
        (0..ix.len() as u32)
            .map(|id| {
                (
                    pulsus_recent::wire::raw(ix.fingerprint(id)),
                    ix.metric_name(id).to_string(),
                    ix.label_pairs(id)
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                    ix.hour(id),
                )
            })
            .collect()
    }

    fn header(slot: &TenantCache) -> (i64, i64, i64) {
        let ix = slot.read_index();
        (ix.watermark_ms, ix.sweep_time_ms, ix.covered_from_ms)
    }

    fn generation(slot: &TenantCache) -> u64 {
        slot.read_index().generation
    }

    /// F asks L (built at `epoch`) as other server 0: L's section, decoded,
    /// and how it applied on F.
    fn ask_at(l: &TenantCache, epoch: i64, f: &TenantCache) -> (Section, SectionOutcome) {
        let req = request_of(f, &empty(), "a");
        let mut out = Vec::new();
        encode_section(l, epoch, WINDOW, &req, &mut out).expect("encode");
        let section = decode_section(&mut &out[..]).expect("a section");
        let outcome = apply_section(f, "a", &req, WINDOW, &mut &out[..]);
        (section, outcome)
    }

    fn ask(l: &TenantCache, f: &TenantCache) -> (Section, SectionOutcome) {
        ask_at(l, L_EPOCH, f)
    }

    fn counts(s: &Section) -> (usize, usize) {
        let series = s
            .records
            .iter()
            .filter(|r| matches!(r, Record::Series { .. }))
            .count();
        (series, s.records.len() - series)
    }

    /// F after U1: a full copy of `l`.
    fn copied(l: &TenantCache) -> TenantCache {
        let f = slot(H0);
        let (s, outcome) = ask(l, &f);
        assert_eq!(s.status, FULL, "a full copy");
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Full));
        f
    }

    /// L's U2 pass: 10 new series at H2 and 20 of the H0 series raised to
    /// H2, committed at `H2 + 10 min`, lower bound H0.
    fn u2_pass(l: &TenantCache) {
        let mut rows: Vec<RegistrationRow> = (0..10).map(|k| f0_row(5, k, H2)).collect();
        rows.extend((0..20).map(|k| f0_row(0, k, H2)));
        feed(l, rows, H2 + 10 * MIN, H0);
        commit(l, H2 + 10 * MIN, H0);
    }

    /// **U1.**
    #[test]
    fn a_full_copy_holds_every_series_and_the_header() {
        let l = l0();
        let f = slot(H0);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, FULL);
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Full));
        assert_eq!(set(&l).len(), 1_200);
        assert_eq!(set(&f), set(&l));
        assert_eq!(header(&f), header(&l));
        assert_eq!(generation(&f), 1);
    }

    /// **U2.**
    #[test]
    fn a_delta_sends_only_what_changed_and_the_follower_stays_equal() {
        let l = l0();
        let f = copied(&l);
        u2_pass(&l);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, DELTA);
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Delta));
        assert_eq!(counts(&s), (10, 20), "10 series, 20 raises");
        assert_eq!(set(&f), set(&l));
        assert_eq!(header(&f), header(&l));
    }

    /// **U3.**
    #[test]
    fn the_sources_age_out_is_the_followers() {
        let l = l0();
        let f = copied(&l);
        u2_pass(&l);
        ask(&l, &f);
        let renumbered = f.read_index().renumbered;
        commit(&l, H2 + 11 * MIN, H1);
        assert_eq!(l.read_index().len(), 1_210 - 580);
        let (s, _) = ask(&l, &f);
        assert_eq!(s.status, DELTA);
        assert_eq!(set(&f), set(&l));
        assert_eq!(f.read_index().renumbered, renumbered + 1);
        assert_eq!(f.read_index().len(), l.read_index().len());
    }

    /// **U4.**
    #[test]
    fn an_uncommitted_pass_reaches_the_follower_once_committed() {
        let l = l0();
        let f = copied(&l);
        let before = set(&f);
        let rows: Vec<RegistrationRow> = (0..5).map(|k| f0_row(6, k, H1)).collect();
        feed(&l, rows, H1 + 35 * MIN, H0);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, UNCHANGED);
        assert_eq!(outcome, SectionOutcome::Unchanged);
        assert_eq!(set(&f), before, "F unchanged");
        commit(&l, H1 + 35 * MIN, H0);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, DELTA);
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Delta));
        assert_eq!(counts(&s), (5, 0), "exactly the 5 new series");
        let want: Vec<Fingerprint> = (0..5).map(|k| f0_row(6, k, H1).fingerprint).collect();
        let got: Vec<Fingerprint> = s
            .records
            .iter()
            .map(|r| match r {
                Record::Series { fp, .. } | Record::Raise { fp, .. } => *fp,
            })
            .collect();
        assert_eq!(got, want);
        assert_eq!(set(&f), set(&l));
        assert_eq!(header(&f), header(&l));
    }

    /// **U5.**
    #[test]
    fn a_raise_for_a_series_the_follower_lacks_commits_nothing() {
        let l = l0();
        let f = copied(&l);
        // F's own pass ages out its 600 H0 series.
        commit(&f, H1 + 40 * MIN, H1);
        assert_eq!(f.read_index().len(), 600);
        let g = generation(&f);
        feed(&l, vec![f0_row(0, 7, H2)], H2 + 5 * MIN, H0);
        commit(&l, H2 + 5 * MIN, H0);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, DELTA);
        assert_eq!(outcome, SectionOutcome::Missing);
        assert_eq!(generation(&f), g, "nothing committed");
        assert_eq!(f.position(), None);
        let req = request_of(&f, &empty(), "a");
        assert_eq!(req.position, None, "the next request carries no position");
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, FULL);
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Full));
        let (lset, fset) = (set(&l), set(&f));
        assert!(lset.is_subset(&fset), "every L series is in F");
    }

    /// **U6.**
    #[test]
    fn a_source_behind_the_follower_sends_nothing() {
        let l = l0();
        let f = copied(&l);
        f.write_index().watermark_ms += 1;
        let (before, before_header) = (set(&f), header(&f));
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, BEHIND);
        assert!(s.records.is_empty());
        assert_eq!(outcome, SectionOutcome::Behind);
        assert_eq!(set(&f), before);
        assert_eq!(header(&f), before_header);
    }

    /// **U7.**
    #[test]
    fn the_position_decides_delta_unchanged_or_full() {
        let l = l0();
        let g = generation(&l);
        for (position, want) in [
            ((L_EPOCH, g), UNCHANGED),
            ((L_EPOCH, g + 1), FULL),
            ((L_EPOCH + 1, g), FULL),
        ] {
            let req = ReqTenant {
                tenant: empty(),
                position: Some(position),
                watermark_ms: 0,
                wants_pass: false,
            };
            let mut out = Vec::new();
            encode_section(&l, L_EPOCH, WINDOW, &req, &mut out).expect("encode");
            let s = decode_section(&mut &out[..]).expect("a section");
            assert_eq!(s.status, want, "{position:?}");
        }
    }

    /// **U8.**
    #[test]
    fn the_follower_resolves_what_the_source_resolves() {
        let l = l0();
        let f = copied(&l);
        u2_pass(&l);
        ask(&l, &f);
        commit(&l, H2 + 11 * MIN, H1);
        ask(&l, &f);
        let config = crate::metrics::pass_failure_tests::cache_config();
        let metrics = CacheMetrics::default();
        let window = DataWindow {
            start_ms: H2,
            end_ms: H2 + 11 * MIN,
        };
        let m = |op, value: &str| LabelMatcher {
            key: "job".to_string(),
            op,
            value: value.to_string(),
        };
        let selectors = [
            m(MatchOp::Eq, "j1"),
            m(MatchOp::Neq, "j1"),
            m(MatchOp::Re, "j[12]"),
            m(MatchOp::Nre, "j1"),
        ];
        let mut found = 0;
        for metric in ["m0", "m1", "m2", "m5"] {
            for sel in &selectors {
                let resolve = |slot: &TenantCache| {
                    resolve_over(
                        &slot.read_index(),
                        &slot.regex_cache,
                        &metrics,
                        &config,
                        &empty(),
                        metric,
                        std::slice::from_ref(sel),
                        window,
                    )
                };
                let (on_l, on_f) = (resolve(&l), resolve(&f));
                let Resolution::Fingerprints(fps) = &on_l else {
                    panic!("L resolves {metric} {sel:?}: {on_l:?}");
                };
                found += fps.len();
                assert_eq!(on_f, on_l, "{metric} {sel:?}");
            }
        }
        assert!(found > 0, "the selectors match");
    }

    fn fp(n: u128) -> Fingerprint {
        Fingerprint::from_raw(n)
    }

    /// **U9.**
    #[test]
    fn wire_round_trips_and_refuses_malformed_bodies() {
        let req = LabelsRequest {
            window_ms: 86_400_000,
            tenants: vec![
                ReqTenant {
                    tenant: empty(),
                    position: Some((17, 4)),
                    watermark_ms: 1_234,
                    wants_pass: false,
                },
                ReqTenant {
                    tenant: named("t2"),
                    position: None,
                    watermark_ms: -5,
                    wants_pass: true,
                },
            ],
        };
        let raw = encode_request(&req);
        assert_eq!(decode_request(&raw), Ok(req.clone()));
        assert!(decode_request(&raw[..raw.len() - 1]).is_err(), "cut short");
        let mut extra = raw.clone();
        extra.push(0);
        assert!(decode_request(&extra).is_err(), "a byte extra");
        let mut bad_flag = raw.clone();
        let last = bad_flag.len() - 1;
        assert_eq!(bad_flag[last], 1, "t2's pass flag ends the body");
        bad_flag[last] = 2;
        assert!(decode_request(&bad_flag).is_err(), "pass flag 2");

        let head = Header {
            epoch: 9,
            generation: 3,
            watermark_ms: 77,
            covered_from_ms: 66,
            window_ms: 3_600_000,
        };
        let records = vec![
            Record::Series {
                fp: fp(u128::MAX - 3),
                bucket: 490_001,
                metric: "up".to_string(),
                pairs: vec![
                    ("job".to_string(), "api".to_string()),
                    ("le".to_string(), String::new()),
                ],
            },
            Record::Raise {
                fp: fp(42),
                bucket: 490_002,
            },
        ];
        let sections = vec![
            Section {
                status: ABSENT,
                header: None,
                records: Vec::new(),
            },
            Section {
                status: BEHIND,
                header: None,
                records: Vec::new(),
            },
            Section {
                status: UNCHANGED,
                header: Some(head),
                records: Vec::new(),
            },
            Section {
                status: DELTA,
                header: Some(head),
                records: records.clone(),
            },
            Section {
                status: FULL,
                header: Some(head),
                records: records[..1].to_vec(),
            },
        ];
        let mut raw = Vec::new();
        write_answer(&mut raw, 3_600_000, &sections).expect("write");
        assert_eq!(
            decode_answer(&mut &raw[..]),
            Ok((3_600_000, sections.clone()))
        );
        assert!(
            decode_answer(&mut &raw[..raw.len() - 1]).is_err(),
            "cut short"
        );
        let mut extra = raw.clone();
        extra.push(0);
        assert!(decode_answer(&mut &extra[..]).is_err(), "a byte extra");
        assert!(
            decode_answer(&mut &[1u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5][..]).is_err(),
            "status 5 is not listed"
        );
        let mut bad_tag = Vec::new();
        write_answer(
            &mut bad_tag,
            3_600_000,
            &[Section {
                status: DELTA,
                header: Some(head),
                records: vec![Record::Raise {
                    fp: fp(1),
                    bucket: 1,
                }],
            }],
        )
        .expect("write");
        // The one record's tag follows the section count, the window, the
        // status, the header and the record count.
        let at = 4 + 8 + 1 + 8 + 8 + 8 + 8 + 8 + 4;
        assert_eq!(bad_tag[at], 1, "the raise's tag");
        bad_tag[at] = 2;
        assert!(decode_answer(&mut &bad_tag[..]).is_err(), "tag 2");
    }

    /// **U10.**
    #[test]
    fn an_age_out_keeps_each_series_generation() {
        let s1 = f0_row(7, 1, H0);
        let s2 = f0_row(7, 2, H0);
        let l = slot(0);
        feed(&l, vec![s1, s2.clone()], H0 + 10 * MIN, H0);
        commit(&l, H0 + 10 * MIN, H0);
        commit(&l, H0 + 20 * MIN, H0);
        feed(&l, vec![f0_row(7, 2, H1)], H1 + 5 * MIN, H0);
        commit(&l, H1 + 5 * MIN, H0);
        commit(&l, H1 + 6 * MIN, H1);
        assert_eq!(generation(&l), 4);
        assert_eq!(
            l.read_index().find(s2.fingerprint),
            Some(0),
            "s2 moved to 0"
        );
        let req = ReqTenant {
            tenant: empty(),
            position: Some((L_EPOCH, 2)),
            watermark_ms: 0,
            wants_pass: false,
        };
        let mut out = Vec::new();
        encode_section(&l, L_EPOCH, WINDOW, &req, &mut out).expect("encode");
        let s = decode_section(&mut &out[..]).expect("a section");
        assert_eq!(s.status, DELTA);
        assert_eq!(
            s.records,
            vec![Record::Raise {
                fp: s2.fingerprint,
                bucket: (H1 / H) as u32,
            }]
        );
    }

    /// Fills `cache`'s tenant `t` with `n` series of metric `metric` at H1,
    /// committed at `H1 + 30 min`, lower bound H0.
    fn fill(cache: &LabelCache, t: &Tenant, metric: usize, n: usize) {
        let slot = cache.tenant_cache(t);
        let mut rows: Vec<RegistrationRow> = (0..n).map(|k| f0_row(metric, k, H1)).collect();
        apply_batch(&slot, &mut rows, true, H1 + 30 * MIN, H0);
        commit(&slot, H1 + 30 * MIN, H0);
    }

    /// **U12.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sections_go_to_the_tenants_the_request_named() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};
        let ch = StubServer::start(Mode::Code(60));
        let (a, b, c) = (empty(), named("b"), named("c"));
        let l = Arc::new(LabelCache::new(stub_client(&[&ch]).await, cache_config()));
        fill(&l, &a, 0, 10);
        fill(&l, &b, 1, 20);
        fill(&l, &c, 2, 30);
        let f = Arc::new(
            LabelCache::new(stub_client(&[&ch]).await, cache_config()).with_epoch_for_test(H0),
        );
        // Opened before the source's pass.
        let fc = Arc::new(TenantCache::new(64, H0));
        f.tenants
            .write()
            .expect("tenants")
            .insert(c.clone(), Arc::clone(&fc));
        let tenants: Vec<(Tenant, Arc<TenantCache>)> = f
            .tenants_in_use()
            .into_iter()
            .map(|t| {
                let slot = f.tenant_cache(&t);
                (t, slot)
            })
            .collect();
        assert_eq!(
            tenants.iter().map(|(t, _)| t.clone()).collect::<Vec<_>>(),
            vec![a.clone(), c.clone()]
        );
        let asked: Vec<ReqTenant> = tenants
            .iter()
            .map(|(t, slot)| request_of(slot, t, "a"))
            .collect();
        let raw = encode_request(&LabelsRequest {
            window_ms: WINDOW,
            tenants: asked.clone(),
        });
        let zipped = answer_labels(&l, &raw, 1 << 30).expect("an answer");
        let fb = f.tenant_cache(&b);
        let outcomes = apply_answer(&f, "a", &tenants, &asked, &zipped);
        assert_eq!(
            outcomes,
            vec![
                (a.clone(), SectionOutcome::Copied(Kind::Full)),
                (c.clone(), SectionOutcome::Copied(Kind::Full)),
            ]
        );
        assert_eq!(set(&f.tenant_cache(&a)), set(&l.tenant_cache(&a)));
        assert_eq!(set(&fc), set(&l.tenant_cache(&c)));
        assert!(set(&fb).is_empty(), "b is empty");
        assert_eq!(generation(&fb), 0, "b is cold");
    }

    /// A follower over a stub ClickHouse with window `window_ms`, built at
    /// H0, holding the empty tenant and, when `b`, tenant `b`, both opened
    /// at H0.
    async fn follower(
        ch: &crate::metrics::stub_server::StubServer,
        window_ms: i64,
        b: bool,
    ) -> Arc<LabelCache> {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        let mut config = cache_config();
        config.window_ms = window_ms;
        let f = Arc::new(LabelCache::new(stub_client(&[ch]).await, config).with_epoch_for_test(H0));
        if b {
            f.tenants
                .write()
                .expect("tenants")
                .insert(named("b"), Arc::new(TenantCache::new(64, H0)));
        }
        f
    }

    /// Every tenant of `cache` with its slot, and the request for them.
    fn asked_of(cache: &LabelCache) -> (Vec<(Tenant, Arc<TenantCache>)>, Vec<ReqTenant>) {
        let slots: Vec<(Tenant, Arc<TenantCache>)> = cache
            .tenants_in_use()
            .into_iter()
            .map(|t| {
                let slot = cache.tenant_cache(&t);
                (t, slot)
            })
            .collect();
        let asked = slots.iter().map(|(t, s)| request_of(s, t, "a")).collect();
        (slots, asked)
    }

    /// One section written by hand: `status`, `head`, the declared record
    /// count, `records` and the repeated count.
    fn raw_section(
        status: u8,
        head: &Header,
        declared: u32,
        records: &[Record],
        echo: u32,
    ) -> Vec<u8> {
        let mut out = vec![status];
        put_header(&mut out, head).expect("write");
        if matches!(status, DELTA | FULL) {
            put_u32(&mut out, declared).expect("write");
            for r in records {
                put_record(&mut out, r).expect("write");
            }
            put_u32(&mut out, echo).expect("write");
        }
        out
    }

    /// `sections` behind a section count of `count`, gzipped.
    fn raw_answer(count: u32, sections: &[Vec<u8>]) -> Vec<u8> {
        let mut raw = count.to_le_bytes().to_vec();
        raw.extend_from_slice(&WINDOW.to_le_bytes());
        for s in sections {
            raw.extend_from_slice(s);
        }
        pulsus_recent::wire::gzip(&raw)
    }

    /// Series record `k` at H1.
    fn rec(k: usize) -> Record {
        let row = f0_row(9, k, H1);
        Record::Series {
            fp: row.fingerprint,
            bucket: (H1 / H) as u32,
            metric: row.metric_name,
            pairs: vec![("job".to_string(), format!("j{k}"))],
        }
    }

    /// The source's pass L0 commits: generation 1 at `H1 + 30 min`, covered
    /// from H0.
    fn l0_head() -> Header {
        Header {
            epoch: L_EPOCH,
            generation: 1,
            watermark_ms: H1 + 30 * MIN,
            covered_from_ms: H0,
            window_ms: WINDOW,
        }
    }

    /// Each tenant's generation and position.
    fn states(
        slots: &[(Tenant, Arc<TenantCache>)],
    ) -> Vec<(u64, Option<crate::metrics::labels::Position>)> {
        slots
            .iter()
            .map(|(_, s)| (generation(s), s.position()))
            .collect()
    }

    /// **U17.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_malformed_answer_commits_no_section() {
        let ch = crate::metrics::stub_server::StubServer::start(
            crate::metrics::stub_server::Mode::Code(60),
        );
        let head = l0_head();
        let variants: [(&str, Vec<u8>); 4] = [
            (
                "b's section carries a record past its count",
                raw_answer(
                    2,
                    &[
                        raw_section(FULL, &head, 1, &[rec(0)], 1),
                        raw_section(FULL, &head, 1, &[rec(1), rec(2)], 1),
                    ],
                ),
            ),
            (
                "the first section's repeated count is one more",
                raw_answer(
                    2,
                    &[
                        raw_section(FULL, &head, 1, &[rec(0)], 2),
                        raw_section(FULL, &head, 1, &[rec(1)], 1),
                    ],
                ),
            ),
            ("a byte after a correctly counted last section", {
                let mut raw = 2u32.to_le_bytes().to_vec();
                raw.extend(raw_section(FULL, &head, 1, &[rec(0)], 1));
                raw.extend(raw_section(FULL, &head, 1, &[rec(1)], 1));
                raw.push(0);
                pulsus_recent::wire::gzip(&raw)
            }),
            (
                "the section count is 1",
                raw_answer(
                    1,
                    &[
                        raw_section(FULL, &head, 1, &[rec(0)], 1),
                        raw_section(FULL, &head, 1, &[rec(1)], 1),
                    ],
                ),
            ),
        ];
        for (what, zipped) in variants {
            let f = follower(&ch, WINDOW, true).await;
            let (slots, asked) = asked_of(&f);
            assert_eq!(slots.len(), 2);
            let outcomes = apply_answer(&f, "a", &slots, &asked, &zipped);
            assert_eq!(
                outcomes.iter().map(|(_, o)| *o).collect::<Vec<_>>(),
                vec![SectionOutcome::Failed, SectionOutcome::Failed],
                "{what}"
            );
            assert_eq!(states(&slots), vec![(0, None), (0, None)], "{what}");
        }
    }

    /// **U18.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_of_a_kind_not_asked_for_is_refused() {
        let ch = crate::metrics::stub_server::StubServer::start(
            crate::metrics::stub_server::Mode::Code(60),
        );
        let head = l0_head();
        // F cold, no position: a delta or an unchanged.
        for (what, section) in [
            ("a delta", raw_section(DELTA, &head, 1, &[rec(0)], 1)),
            ("an unchanged", raw_section(UNCHANGED, &head, 0, &[], 0)),
        ] {
            let f = follower(&ch, WINDOW, false).await;
            let (slots, asked) = asked_of(&f);
            assert_eq!(asked[0].position, None);
            let outcomes = apply_answer(&f, "a", &slots, &asked, &raw_answer(1, &[section]));
            assert_eq!(outcomes[0].1, SectionOutcome::Failed, "cold F, {what}");
            assert_eq!(states(&slots), vec![(0, None)], "cold F, {what}");
        }
        // F warm at position (L_EPOCH, 5), its watermark W.
        let w = H1 + 30 * MIN;
        let at = |epoch, generation, watermark_ms| Header {
            epoch,
            generation,
            watermark_ms,
            covered_from_ms: H0,
            window_ms: WINDOW,
        };
        for (what, section) in [
            (
                "a delta from another epoch",
                raw_section(DELTA, &at(L_EPOCH + 1, 6, w + 1), 1, &[rec(0)], 1),
            ),
            (
                "a delta of the position's own generation",
                raw_section(DELTA, &at(L_EPOCH, 5, w + 1), 1, &[rec(0)], 1),
            ),
            (
                "a full copy older than F",
                raw_section(FULL, &at(L_EPOCH, 6, w - 1), 1, &[rec(0)], 1),
            ),
        ] {
            let f = follower(&ch, WINDOW, false).await;
            let (slots, _) = asked_of(&f);
            let slot = &slots[0].1;
            commit(slot, w, H0);
            let position = crate::metrics::labels::Position {
                peer: "a".to_string(),
                epoch: L_EPOCH,
                generation: 5,
            };
            slot.set_position(Some(position.clone()));
            let asked: Vec<ReqTenant> = slots.iter().map(|(t, s)| request_of(s, t, "a")).collect();
            assert_eq!(asked[0].position, Some((L_EPOCH, 5)));
            let before = (header(slot), generation(slot));
            let outcomes = apply_answer(&f, "a", &slots, &asked, &raw_answer(1, &[section]));
            assert_eq!(outcomes[0].1, SectionOutcome::Failed, "warm F, {what}");
            assert_eq!((header(slot), generation(slot)), before, "warm F, {what}");
            assert_eq!(slot.position(), Some(position), "warm F, {what}");
        }
    }

    /// **U19.** A follower takes a copy only from a source whose cache
    /// window equals its own: a 24 h follower refuses a 1 h source, and a
    /// 1 h follower refuses a 24 h source holding a series last active six
    /// hours ago, which the follower's own build would not list. Equal
    /// windows copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_from_another_window_is_refused() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::refresh::lower_bound_ms;
        let ch = crate::metrics::stub_server::StubServer::start(
            crate::metrics::stub_server::Mode::Code(60),
        );
        let day = 24 * 3_600_000;
        // A source keeping `window_ms`, built at `H1 + 30 min`: 10 series at
        // H1 and one whose newest hour is six hours before H1.
        let source = |window_ms: i64| {
            let ch = &ch;
            async move {
                let mut config = cache_config();
                config.window_ms = window_ms;
                let l = LabelCache::new(stub_client(&[ch]).await, config);
                let slot = l.tenant_cache(&empty());
                let now = H1 + 30 * MIN;
                let lb = lower_bound_ms(now, window_ms);
                let mut rows: Vec<RegistrationRow> = (0..10).map(|k| f0_row(0, k, H1)).collect();
                rows.push(f0_row(1, 0, H1 - 6 * H));
                apply_batch(&slot, &mut rows, true, now, lb);
                commit(&slot, now, lb);
                l
            }
        };
        let copy = |l: Arc<LabelCache>, f: Arc<LabelCache>| async move {
            let (slots, asked) = asked_of(&f);
            let raw = encode_request(&LabelsRequest {
                window_ms: f.config.window_ms,
                tenants: asked.clone(),
            });
            let zipped = answer_labels(&l, &raw, 1 << 30).expect("an answer");
            let outcome = apply_answer(&f, "a", &slots, &asked, &zipped)[0].1;
            (outcome, Arc::clone(&slots[0].1))
        };
        assert_eq!(
            source(day).await.tenant_cache(&empty()).read_index().len(),
            11
        );
        assert_eq!(
            source(WINDOW)
                .await
                .tenant_cache(&empty())
                .read_index()
                .len(),
            10
        );
        for (what, l_window, f_window) in [
            ("a 24 h follower, a 1 h source", WINDOW, day),
            ("a 1 h follower, a 24 h source", day, WINDOW),
        ] {
            let f = follower(&ch, f_window, false).await;
            let (outcome, slot) = copy(Arc::new(source(l_window).await), Arc::clone(&f)).await;
            assert_eq!(outcome, SectionOutcome::Narrow, "{what}");
            assert_eq!(generation(&slot), 0, "{what}: F cold");
            assert!(slot.read_index().is_empty(), "{what}: nothing applied");
            assert!(
                slot.own_only.load(Ordering::Relaxed),
                "{what}: F reads ClickHouse itself"
            );
            assert_eq!(
                f.next_own_at(&slot, false),
                i64::MIN,
                "{what}: and builds at once"
            );
        }
        for window in [WINDOW, day] {
            let f = follower(&ch, window, false).await;
            let (outcome, slot) = copy(Arc::new(source(window).await), Arc::clone(&f)).await;
            assert_eq!(
                outcome,
                SectionOutcome::Copied(Kind::Full),
                "equal windows {window}"
            );
            assert_eq!(
                generation(&slot),
                1,
                "equal windows {window}: the copy commits"
            );
            assert!(!slot.own_only.load(Ordering::Relaxed));
        }
    }

    /// **U21 (issue #946, code review r6).** A tenant asks for a pass only
    /// while it has never committed and does not read ClickHouse itself.
    #[test]
    fn a_tenant_wants_a_pass_only_while_cold_and_copying() {
        let cold = slot(H0);
        assert!(
            request_of(&cold, &empty(), "a").wants_pass,
            "never committed"
        );
        let warm = l0();
        assert!(!request_of(&warm, &empty(), "a").wants_pass, "warm");
        let own = slot(H0);
        own.own_only.store(true, Ordering::Relaxed);
        assert!(!request_of(&own, &empty(), "a").wants_pass, "own_only");
    }

    /// **U13.**
    #[test]
    fn a_raise_reaches_the_follower_of_a_follower() {
        const B_EPOCH: i64 = 2_000;
        let l = l0();
        let b = copied(&l);
        let c = slot(H0);
        let (s, _) = ask_at(&b, B_EPOCH, &c);
        assert_eq!(s.status, FULL);
        feed(
            &l,
            (0..20).map(|k| f0_row(0, k, H2)).collect(),
            H2 + 5 * MIN,
            H0,
        );
        commit(&l, H2 + 5 * MIN, H0);
        let (s, _) = ask(&l, &b);
        assert_eq!(counts(&s), (0, 20), "B copies 20 raises");
        commit(&l, H2 + 6 * MIN, H1);
        ask(&l, &b);
        let (s, outcome) = ask_at(&b, B_EPOCH, &c);
        assert_eq!(s.status, DELTA);
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Delta));
        assert_eq!(counts(&s), (0, 20), "C's delta from B had 20 raises");
        assert_eq!(set(&b), set(&l));
        assert_eq!(set(&c), set(&b));
    }

    /// **U14.**
    #[test]
    fn a_cold_follower_copies_only_a_pass_started_after_it() {
        let w0 = H1 + 30 * MIN;
        let l = l0();
        let x = f0_row(8, 0, H1);
        feed(&l, vec![x.clone()], w0 + MIN, H0);
        let e = w0 + 2 * MIN;
        let f = slot(e);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, BEHIND);
        assert_eq!(outcome, SectionOutcome::Behind);
        assert_eq!(generation(&f), 0, "F cold");
        let w1 = e + MIN;
        commit(&l, w1, H0);
        let (s, outcome) = ask(&l, &f);
        assert_eq!(s.status, FULL);
        assert_eq!(outcome, SectionOutcome::Copied(Kind::Full));
        assert!(f.read_index().find(x.fingerprint).is_some(), "F holds X");
    }
}
