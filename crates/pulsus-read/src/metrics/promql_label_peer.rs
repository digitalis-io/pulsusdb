//! Issue #946: the PromQL label cache shared between servers. One server
//! of `PULSUS_PEERS` reads ClickHouse for its label cache; every other
//! server copies that server's cache, all of it or what changed since its
//! last copy, and commits it with that server's header.
//!
//! **Request**, raw then gzip, little-endian, strings as a `u32` length
//! then bytes: the tenant count (u32); per tenant the tenant (string),
//! whether the tenant's stored position names the server asked (u8: 1 or
//! 0), the position's epoch (i64, 0 without) and generation (u64, 0
//! without), and the asker's watermark (i64: its slot's opening time while
//! cold).
//!
//! **Answer**, raw then gzip: one section per requested tenant, in request
//! order, then nothing. A section is its status (u8: 0 absent, 1 behind, 2
//! unchanged, 3 delta, 4 full); for 2, 3 and 4 the epoch (i64), the
//! generation (u64), the watermark and the covered-from edge (i64 each);
//! for 3 and 4 the record count (u32) and the records. A record is a tag
//! (u8): 0, a series: its fingerprint (16 bytes), its bucket index (u32,
//! `bucket_ms / ACTIVITY_BUCKET_MS`), its metric name (string) and its
//! labels (u32 count, each key then value, strings, in stored order); 1, a
//! raise: its fingerprint (16 bytes) and bucket index (u32). A body cut
//! short, with bytes left over, or with a status or tag not listed is
//! malformed.

use std::io::{Read, Write};
use std::sync::Arc;

use pulsus_model::{Fingerprint, Tenant};
use pulsus_recent::wire::WireError;

use super::labels::{LabelCache, TenantCache};

/// One tenant of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReqTenant {
    pub tenant: Tenant,
    /// The epoch and generation of the pass this tenant last copied from
    /// the server asked, when it did.
    pub position: Option<(i64, u64)>,
    /// The asker's watermark; its slot's opening time while cold.
    pub watermark_ms: i64,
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
    /// The section did not decode.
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

/// `tenant`'s part of a request to other server `peer`.
pub(crate) fn request_of(slot: &TenantCache, tenant: &Tenant, peer: usize) -> ReqTenant {
    let _ = (slot, peer);
    ReqTenant {
        tenant: tenant.clone(),
        position: None,
        watermark_ms: 0,
    }
}

/// The raw request for `tenants`.
pub fn encode_request_tenants(tenants: &[ReqTenant]) -> Vec<u8> {
    let _ = tenants;
    Vec::new()
}

/// The raw request to other server `peer` for every tenant of `tenants`.
pub(crate) fn encode_request(tenants: &[(Tenant, Arc<TenantCache>)], peer: usize) -> Vec<u8> {
    let req: Vec<ReqTenant> = tenants
        .iter()
        .map(|(t, slot)| request_of(slot, t, peer))
        .collect();
    encode_request_tenants(&req)
}

/// A raw request, decoded.
pub fn decode_request(raw: &[u8]) -> Result<Vec<ReqTenant>, WireError> {
    let _ = raw;
    Err(WireError("not decoded"))
}

/// Writes `section` as it crosses the network.
pub fn write_section(out: &mut impl Write, section: &Section) -> std::io::Result<()> {
    let _ = (out, section);
    Ok(())
}

/// Reads one section.
pub fn decode_section(r: &mut impl Read) -> Result<Section, WireError> {
    let _ = r;
    Err(WireError("not decoded"))
}

/// Reads `n` sections, then the end of the answer.
pub fn decode_answer(r: &mut impl Read, n: usize) -> Result<Vec<Section>, WireError> {
    let _ = (r, n);
    Err(WireError("not decoded"))
}

/// Writes `slot`'s section for `req`, from this server's cache built at
/// `epoch`, under the index's read lock.
pub(crate) fn encode_section(
    slot: &TenantCache,
    epoch: i64,
    req: &ReqTenant,
    out: &mut impl Write,
) -> std::io::Result<()> {
    let _ = (slot, epoch, req, out);
    Ok(())
}

/// The gzipped answer to the raw request `raw`; past `limit` zipped bytes
/// it is refused.
pub fn answer_labels(cache: &LabelCache, raw: &[u8], limit: u64) -> Result<Vec<u8>, Refusal> {
    let _ = (cache, raw, limit);
    Err(Refusal::Malformed)
}

/// Applies one section from other server `i` to `slot`.
pub(crate) fn apply_section(slot: &TenantCache, i: usize, r: &mut impl Read) -> SectionOutcome {
    let _ = (slot, i, r);
    SectionOutcome::Failed
}

/// Applies the zipped answer of other server `i` to the request encoded
/// from `tenants`, section by section in their order, and counts each copy.
pub(crate) fn apply_answer(
    cache: &LabelCache,
    i: usize,
    tenants: &[(Tenant, Arc<TenantCache>)],
    zipped: &[u8],
) -> Vec<(Tenant, SectionOutcome)> {
    let _ = (cache, i, tenants, zipped);
    Vec::new()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use pulsus_model::{ACTIVITY_BUCKET_MS, LabelSet};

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
        let req = request_of(f, &empty(), 0);
        let mut out = Vec::new();
        encode_section(l, epoch, &req, &mut out).expect("encode");
        let section = decode_section(&mut &out[..]).expect("a section");
        let outcome = apply_section(f, 0, &mut &out[..]);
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
        let req = request_of(&f, &empty(), 0);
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
            };
            let mut out = Vec::new();
            encode_section(&l, L_EPOCH, &req, &mut out).expect("encode");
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
        let req = vec![
            ReqTenant {
                tenant: empty(),
                position: Some((17, 4)),
                watermark_ms: 1_234,
            },
            ReqTenant {
                tenant: named("t2"),
                position: None,
                watermark_ms: -5,
            },
        ];
        let raw = encode_request_tenants(&req);
        assert_eq!(decode_request(&raw), Ok(req.clone()));
        assert!(decode_request(&raw[..raw.len() - 1]).is_err(), "cut short");
        let mut extra = raw.clone();
        extra.push(0);
        assert!(decode_request(&extra).is_err(), "a byte extra");

        let head = Header {
            epoch: 9,
            generation: 3,
            watermark_ms: 77,
            covered_from_ms: 66,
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
        for s in &sections {
            write_section(&mut raw, s).expect("write");
        }
        assert_eq!(
            decode_answer(&mut &raw[..], sections.len()),
            Ok(sections.clone())
        );
        assert!(
            decode_answer(&mut &raw[..raw.len() - 1], sections.len()).is_err(),
            "cut short"
        );
        let mut extra = raw.clone();
        extra.push(0);
        assert!(
            decode_answer(&mut &extra[..], sections.len()).is_err(),
            "a byte extra"
        );
        assert!(
            decode_answer(&mut &[5u8][..], 1).is_err(),
            "status 5 is not listed"
        );
        let mut bad_tag = Vec::new();
        write_section(
            &mut bad_tag,
            &Section {
                status: DELTA,
                header: Some(head),
                records: vec![Record::Raise {
                    fp: fp(1),
                    bucket: 1,
                }],
            },
        )
        .expect("write");
        // The one record's tag follows the header and the count.
        let at = 1 + 8 + 8 + 8 + 8 + 4;
        assert_eq!(bad_tag[at], 1, "the raise's tag");
        bad_tag[at] = 2;
        assert!(decode_answer(&mut &bad_tag[..], 1).is_err(), "tag 2");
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
        };
        let mut out = Vec::new();
        encode_section(&l, L_EPOCH, &req, &mut out).expect("encode");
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
        let raw = encode_request(&tenants, 0);
        let zipped = answer_labels(&l, &raw, 1 << 30).expect("an answer");
        let fb = f.tenant_cache(&b);
        let outcomes = apply_answer(&f, 0, &tenants, &zipped);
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
