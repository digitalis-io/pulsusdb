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
//! value bytes, then a u32 point count and per point the time (i64) and the
//! value's bits (u64)). A body cut short or with bytes left over is
//! malformed.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use futures::future::BoxFuture;
use pulsus_recent::peer::{Hold, PeerClock, Peers, Reserve, TokioClock};
use pulsus_recent::wire::WireError;

use super::read_cache::{CacheKey, Entry, PeerAsk, PeerLookup, ReadCache};

/// A decoded ask.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    /// The most raw bytes the asker accepts.
    pub allowance: u64,
    pub key: CacheKey,
    pub start_ms: i64,
    pub identity: Vec<String>,
}

/// The raw ask for `key` from `start_ms`.
pub fn encode_ask(key: &CacheKey, start_ms: i64, identity: &[String], allowance: u64) -> Vec<u8> {
    let _ = (key, start_ms, identity, allowance);
    Vec::new()
}

/// A raw ask decoded.
pub fn decode_ask(raw: &[u8]) -> Result<Ask, WireError> {
    let _ = raw;
    Err(WireError("not built"))
}

/// The raw entry; `None` when a series holds a native histogram point.
pub fn encode_entry(e: &Entry) -> Option<Vec<u8>> {
    let _ = e;
    None
}

/// A raw entry decoded under `key`, its charge taken from `reserve` before
/// it is built. A refused reservation is [`pulsus_recent::wire::PAST_LIMIT`].
pub fn decode_entry(
    raw: &[u8],
    key: &CacheKey,
    reserve: &Reserve,
) -> Result<(Entry, Hold), WireError> {
    let _ = (raw, key, reserve);
    Err(WireError("not built"))
}

/// The raw entry `cache` keeps for `ask`, when the asker can use it.
pub fn answer_ask(cache: &ReadCache, ask: &Ask, limit: u64) -> Option<Vec<u8>> {
    let _ = (cache, ask, limit);
    None
}

/// The other servers, asked as a [`PeerLookup`].
pub struct PeerEntries {
    peers: Arc<Peers>,
    limit: u64,
    pool: Arc<AtomicU64>,
    clock: Arc<dyn PeerClock>,
}

impl PeerEntries {
    /// `limit` is this server's `PULSUS_RECENT_MAX_REQUEST_BYTES`: the pool
    /// every ask in flight shares.
    pub fn new(peers: Arc<Peers>, limit: u64) -> Self {
        PeerEntries {
            peers,
            limit,
            pool: Arc::new(AtomicU64::new(0)),
            clock: Arc::new(TokioClock),
        }
    }

    /// TEST SEAM: the clock the deadline is measured on.
    #[doc(hidden)]
    pub fn with_clock(mut self, clock: Arc<dyn PeerClock>) -> Self {
        self.clock = clock;
        self
    }
}

impl PeerLookup for PeerEntries {
    fn ask<'a>(&'a self, ask: PeerAsk<'a>) -> BoxFuture<'a, Option<(Entry, Hold)>> {
        let _ = (ask, &self.peers, self.limit, &self.pool, &self.clock);
        Box::pin(async { None })
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Write as _};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Barrier, Mutex, OnceLock};
    use std::time::{Duration, Instant};

    use pulsus_model::Tenant;
    use pulsus_recent::peer::{
        CACHE_PATH, Call, CallResult, ManualClock, PeerConfig, SUMMARY_PATH, pool_held,
    };
    use pulsus_recent::wire;

    use super::*;
    use crate::logql::{HistMatrixSeries, HistOrFloat, MatrixSeries, QueryResult};
    use crate::metrics::exec::ReadMix;
    use crate::metrics::read_cache::{
        ENTRY_MAX_AGE_MS, Points, PollRead, ReadCacheConfig, charge, keep,
    };

    fn tenant(t: &str) -> Tenant {
        if t.is_empty() {
            return Tenant::from_header(None, false).expect("the empty tenant");
        }
        let h = http::HeaderValue::from_str(t).expect("a header value");
        Tenant::from_header(Some(&h), false).expect("a tenant")
    }

    fn key(t: &str, step_ms: i64) -> CacheKey {
        CacheKey {
            tenant: tenant(t),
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

    /// Every field but `bytes`, floats by bits.
    #[derive(Debug, PartialEq)]
    struct EntryBits {
        series: Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>,
        c0: i64,
        c1: i64,
        first_fill: i64,
        reads: ReadMix,
    }

    fn bits(e: &Entry) -> EntryBits {
        EntryBits {
            series: e
                .series
                .iter()
                .map(|(labels, p)| {
                    let points: Vec<(i64, u64)> = match p {
                        Points::Float(v) => v.iter().map(|(t, x)| (*t, x.to_bits())).collect(),
                        Points::Flat(all, r) => all[r.clone()]
                            .iter()
                            .map(|(t, x)| (*t, x.to_bits()))
                            .collect(),
                        Points::Mixed(_) => panic!("a histogram point"),
                    };
                    (labels.clone(), points)
                })
                .collect(),
            c0: e.c0_ms,
            c1: e.c1_ms,
            first_fill: e.first_fill_ms,
            reads: e.reads,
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
                    .map(|k| {
                        let v = if k == 3 { odd[i] } else { (i * 100 + k) as f64 };
                        (start + k as i64 * step, v)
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
        let e = Entry {
            reads: ReadMix::AllRouted,
            ..three_series(start, 15_000, start + 120_000, start + 7)
        };
        let k = key("t1", 15_000);
        let raw = encode_entry(&e).expect("an entry with no histogram");
        assert!(
            raw.len() as u64 <= charge(&k, &e),
            "raw {} past the charge {}",
            raw.len(),
            charge(&k, &e)
        );
        let (d, _hold) = decode_entry(&raw, &k, &free_reserve()).expect("decodes");
        assert_eq!(bits(&d), bits(&e), "the entry");
        assert_eq!(charge(&k, &d), charge(&k, &e), "the charge");
        let mut longer = raw.clone();
        longer.push(0);
        assert!(
            decode_entry(&raw[..raw.len() - 1], &k, &free_reserve()).is_err(),
            "one byte short"
        );
        assert!(
            decode_entry(&longer, &k, &free_reserve()).is_err(),
            "one byte long"
        );

        let k = CacheKey {
            resolution_ms: 60_000,
            levels_id: 0xdead_beef_1234,
            ..k
        };
        let ids = vec!["a1".to_string(), "b22".to_string(), "c333".to_string()];
        let raw = encode_ask(&k, start + 30_000, &ids, 123_456_789);
        let ask = decode_ask(&raw).expect("decodes");
        assert_eq!(
            ask,
            Ask {
                allowance: 123_456_789,
                key: k,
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
        let c = Arc::clone(&clock);
        let cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: 64 << 20,
            tenant_share_pct: 100,
            clustered: false,
        })
        .with_clock(move || c.load(Ordering::SeqCst));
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
        let s = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        let c1 = s + 600_000;
        let f = now - 1_000;
        let k = key("", 15_000);
        let e = three_series(s, 60_000, c1, f);
        assert_eq!((e.c0_ms, e.c1_ms), (s, c1));
        let g = cache.generation();
        cache.store(k.clone(), e.clone(), g);
        let stored = cache.lookup(&k).expect("stored");
        let ask = |start_ms: i64, ids: &[&str], allowance: u64, k: &CacheKey| Ask {
            allowance,
            key: k.clone(),
            start_ms,
            identity: ids.iter().map(|i| i.to_string()).collect(),
        };
        let some = |a: &Ask| answer_ask(&cache, a, u64::MAX);
        let got = some(&ask(s, &["db"], u64::MAX, &k)).expect("start = c0");
        let (d, _h) = decode_entry(&got, &k, &free_reserve()).expect("decodes");
        assert_eq!(bits(&d), bits(&e), "the entry sent");
        assert!(
            some(&ask(c1, &["db"], u64::MAX, &k)).is_some(),
            "start = c1"
        );
        assert!(
            some(&ask(c1 + 15_000, &["db"], u64::MAX, &k)).is_none(),
            "start past c1 (A3)"
        );
        assert!(
            some(&ask(s, &["other"], u64::MAX, &k)).is_none(),
            "another identity (A1)"
        );
        let need = 2 * stored.bytes + 131_072;
        assert!(
            some(&ask(s, &["db"], need, &k)).is_some(),
            "the allowance at the bound (A6)"
        );
        assert!(
            some(&ask(s, &["db"], need - 1, &k)).is_none(),
            "one under the bound (A6)"
        );
        assert!(
            answer_ask(&cache, &ask(s, &["db"], u64::MAX, &k), need - 1).is_none(),
            "the answerer's own limit (A6)"
        );
        assert!(
            some(&ask(s, &["db"], u64::MAX, &key("", 30_000))).is_none(),
            "another step (A2)"
        );
        // A histogram point (A5).
        let hk = CacheKey {
            query: Arc::from("h"),
            ..k.clone()
        };
        let mixed = keep(
            &QueryResult::MatrixHist(vec![HistMatrixSeries {
                labels: vec![("job".to_string(), "h".to_string())],
                points: vec![
                    (s, HistOrFloat::Float(1.0)),
                    (s + 60_000, HistOrFloat::Hist(Box::new(hist()))),
                ],
            }]),
            s,
            c1,
            f,
        )
        .expect("an entry");
        assert!(matches!(mixed.series[0].1, Points::Mixed(_)));
        cache.store(hk.clone(), mixed, cache.generation());
        assert!(cache.lookup(&hk).is_some(), "stored");
        assert!(
            some(&ask(s, &["db"], u64::MAX, &hk)).is_none(),
            "a histogram point (A5)"
        );
        // A4, with the identity fresh at each time.
        let at = f + ENTRY_MAX_AGE_MS - 1;
        clock.store(at, Ordering::SeqCst);
        commit_identity(&cache, at, "db");
        assert!(
            some(&ask(s, &["db"], u64::MAX, &k)).is_some(),
            "one ms inside the hour"
        );
        clock.store(at + 1, Ordering::SeqCst);
        commit_identity(&cache, at + 1, "db");
        assert!(
            some(&ask(s, &["db"], u64::MAX, &k)).is_none(),
            "an hour old (A4)"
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
        let h = one.take(50).expect("fits again");
        assert_eq!(pool_held(&pool), 50);
        let mut fut = Box::pin(async move {
            let _h = h;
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
        summary: Arc<OnceLock<Vec<u8>>>,
    }

    fn read_request(s: &mut TcpStream) -> Option<(String, String)> {
        let mut buf = Vec::new();
        let mut byte = [0u8; 1];
        while !buf.ends_with(b"\r\n\r\n") {
            if s.read(&mut byte).ok()? == 0 {
                return None;
            }
            buf.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&buf).to_string();
        let mut first = head.lines().next()?.split_whitespace();
        let (method, path) = (first.next()?.to_string(), first.next()?.to_string());
        let length: usize = head
            .lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
            .and_then(|(_, v)| v.trim().parse().ok())
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        s.read_exact(&mut body).ok()?;
        Some((method, path))
    }

    fn stub_peer(script: Vec<Scripted>) -> StubPeer {
        let l = TcpListener::bind("127.0.0.1:0").expect("a port");
        let addr = format!("127.0.0.1:{}", l.local_addr().expect("addr").port());
        let summary: Arc<OnceLock<Vec<u8>>> = Arc::new(OnceLock::new());
        let script = Arc::new(Mutex::new(std::collections::VecDeque::from(script)));
        let s2 = Arc::clone(&summary);
        std::thread::spawn(move || {
            for conn in l.incoming() {
                let Ok(mut conn) = conn else { continue };
                let (summary, script) = (Arc::clone(&s2), Arc::clone(&script));
                std::thread::spawn(move || {
                    let Some((method, path)) = read_request(&mut conn) else {
                        return;
                    };
                    if method == "GET" && path == SUMMARY_PATH {
                        let body = wire::gzip(summary.get().map_or(&[][..], |b| &b[..]));
                        let _ = conn.write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                                body.len()
                            )
                            .as_bytes(),
                        );
                        let _ = conn.write_all(&body);
                        return;
                    }
                    if method != "POST" || path != CACHE_PATH {
                        let _ = conn.write_all(
                            b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        );
                        return;
                    }
                    let Some(r) = script.lock().expect("script").pop_front() else {
                        let _ = conn.write_all(
                            b"HTTP/1.1 500 Internal\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        );
                        return;
                    };
                    let head = format!(
                        "HTTP/1.1 {} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        r.status,
                        r.body.len()
                    );
                    match r.held {
                        Held::Whole(b) => {
                            b.wait();
                            let _ = conn.write_all(head.as_bytes());
                            let _ = conn.write_all(&r.body);
                        }
                        Held::LastByte(b) => {
                            let n = r.body.len();
                            let _ = conn.write_all(head.as_bytes());
                            let _ = conn.write_all(&r.body[..n.saturating_sub(1)]);
                            let _ = conn.flush();
                            b.wait();
                            let _ = conn.write_all(&r.body[n.saturating_sub(1)..]);
                        }
                    }
                    let _ = conn.flush();
                });
            }
        });
        StubPeer { addr, summary }
    }

    /// The asker `a` with `stubs` as its other peers, its status pull
    /// running, once every stub is ready.
    async fn asker(stubs: &[StubPeer]) -> (Arc<Peers>, tokio::task::JoinHandle<()>) {
        let mut list = vec![("a".to_string(), "127.0.0.1:1".to_string())];
        for (i, s) in stubs.iter().enumerate() {
            list.push((format!("s{i}"), s.addr.clone()));
        }
        let peers = Peers::new(PeerConfig {
            me: "a".to_string(),
            peers: list,
            secret: "stub-secret-0123456789".to_string(),
            tls: None,
            build: "test".to_string(),
        });
        for s in stubs {
            s.summary.set(peers.summary_body()).expect("set once");
        }
        let pull = peers.spawn_pull();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !peers.ready(wall_ms()) {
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

    async fn pass(b: &Arc<Barrier>) {
        let b = Arc::clone(b);
        tokio::task::spawn_blocking(move || {
            b.wait();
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
        let k = key("", 15_000);
        let start = (now - 1_800_000).div_euclid(15_000) * 15_000 + 5_000;
        let aged = three_series(start, 15_000, start + 60_000, now - ENTRY_MAX_AGE_MS);
        let usable = three_series(start, 15_000, start + 90_000, now - 60_000);
        let zipped = |e: &Entry| wire::gzip(&encode_entry(e).expect("raw"));
        let gates: Vec<Arc<Barrier>> = (0..4).map(|_| Arc::new(Barrier::new(2))).collect();
        let stubs = vec![
            stub_peer(vec![reply(
                404,
                Vec::new(),
                Held::Whole(Arc::clone(&gates[0])),
            )]),
            stub_peer(vec![reply(
                503,
                Vec::new(),
                Held::Whole(Arc::clone(&gates[1])),
            )]),
            stub_peer(vec![reply(
                200,
                zipped(&aged),
                Held::Whole(Arc::clone(&gates[2])),
            )]),
            stub_peer(vec![reply(
                200,
                zipped(&usable),
                Held::Whole(Arc::clone(&gates[3])),
            )]),
        ];
        let (peers, pull) = asker(&stubs).await;
        let pe = Arc::new(
            PeerEntries::new(Arc::clone(&peers), 32 << 20)
                .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        );
        let task = {
            let (pe, k) = (Arc::clone(&pe), k.clone());
            tokio::spawn(async move {
                let ids = vec!["db".to_string()];
                let accept = move |e: &Entry| {
                    e.c0_ms <= start
                        && start <= e.c1_ms
                        && wall_ms() - e.first_fill_ms < ENTRY_MAX_AGE_MS
                };
                pe.ask(PeerAsk {
                    key: &k,
                    start_ms: start,
                    identity: &ids,
                    allowance: u64::MAX,
                    accept: &accept,
                })
                .await
            })
        };
        let n = |i: usize, r: CallResult| peers.calls_total(&format!("s{i}"), Call::Cache, r);
        for (i, want) in [CallResult::Absent, CallResult::Busy, CallResult::Absent]
            .into_iter()
            .enumerate()
        {
            pass(&gates[i]).await;
            wait_until(&format!("stub {i} counted {}", want.label()), || {
                n(i, want) == 1
            })
            .await;
        }
        pass(&gates[3]).await;
        let got = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the ask ends")
            .expect("the task");
        let (e, hold) = got.expect("the fourth entry");
        assert_eq!(bits(&e), bits(&usable), "the usable entry");
        assert_eq!(n(3, CallResult::Ok), 1, "the fourth counted ok");
        for (i, r) in [CallResult::Absent, CallResult::Busy, CallResult::Absent]
            .into_iter()
            .enumerate()
        {
            let total: u64 = CallResult::ALL.iter().map(|x| n(i, *x)).sum();
            assert_eq!((n(i, r), total), (1, 1), "stub {i}");
        }
        assert_eq!(
            pool_held(&pe.pool),
            charge(&k, &e),
            "the entry's charge held"
        );
        drop((e, hold));
        assert_eq!(pool_held(&pe.pool), 0, "released");
        pull.abort();
    }

    /// **P2**: every reply an ask receives shares one pool; a reply past it
    /// is refused, and a finished or aborted ask releases every byte.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p2_replies_in_flight_share_one_pool() {
        const N: usize = 256 << 10;
        let limit = (2 * N + N / 2) as u64;
        let gates: Vec<Arc<Barrier>> = (0..6).map(|_| Arc::new(Barrier::new(2))).collect();
        let stubs: Vec<StubPeer> = (0..3)
            .map(|i| {
                stub_peer(vec![
                    reply(200, vec![0u8; N], Held::LastByte(Arc::clone(&gates[i]))),
                    reply(200, vec![0u8; N], Held::LastByte(Arc::clone(&gates[3 + i]))),
                ])
            })
            .collect();
        let (peers, pull) = asker(&stubs).await;
        let pe = Arc::new(
            PeerEntries::new(Arc::clone(&peers), limit)
                .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        );
        let spawn = || {
            let pe = Arc::clone(&pe);
            tokio::spawn(async move {
                let k = key("", 15_000);
                let ids = vec!["db".to_string()];
                let accept = |_: &Entry| true;
                pe.ask(PeerAsk {
                    key: &k,
                    start_ms: 0,
                    identity: &ids,
                    allowance: u64::MAX,
                    accept: &accept,
                })
                .await
                .is_some()
            })
        };
        let over = || {
            (0..3)
                .map(|i| peers.calls_total(&format!("s{i}"), Call::Cache, CallResult::OverLimit))
                .sum::<u64>()
        };
        let task = spawn();
        wait_until("one reply over the limit, two held", || {
            over() == 1 && pool_held(&pe.pool) == 2 * N as u64
        })
        .await;
        for g in &gates[..3] {
            pass(g).await;
        }
        let got = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the ask ends")
            .expect("the task");
        assert!(!got, "no entry");
        assert_eq!(pool_held(&pe.pool), 0, "every byte released");

        let task = spawn();
        wait_until("the second ask: one over the limit, two held", || {
            over() == 2 && pool_held(&pe.pool) == 2 * N as u64
        })
        .await;
        task.abort();
        let _ = task.await;
        assert_eq!(
            pool_held(&pe.pool),
            0,
            "the aborted ask released every byte"
        );
        for g in &gates[3..] {
            pass(g).await;
        }
        pull.abort();
    }
}
