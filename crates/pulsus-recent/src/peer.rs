//! Issue #917: the other servers of `PULSUS_PEERS`, as one server sees
//! them: whether each is ready to be asked, and the calls that ask them.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use http_body_util::{BodyExt, Full, Limited};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use tokio::task::JoinHandle;

use crate::buckets::Buckets;

/// The header every peer call carries the shared secret in.
pub const SECRET_HEADER: &str = "x-pulsus-peer-secret";
/// The status call.
pub const SUMMARY_PATH: &str = "/peer/v1/summary";
/// The samples call.
pub const SAMPLES_PATH: &str = "/peer/v1/promql/samples";
/// The read cache call (issue #917 stage 3).
pub const CACHE_PATH: &str = "/peer/v1/promql/cache";
/// How often each other peer's status is read.
pub const PULL_EVERY: Duration = Duration::from_secs(2);
/// How long one status call may take.
pub const SUMMARY_TIMEOUT: Duration = Duration::from_secs(1);
/// How old the last good status may be for a peer to be asked.
pub const READY_AGE_MS: i64 = 5_000;

/// `pulsus_peer_call_seconds`' bounds, in nanoseconds: 0.001, 0.002,
/// 0.005, 0.01, 0.02, 0.05, 0.1 and 0.2 s.
pub const CALL_SECONDS_BOUNDS_NS: [u64; 8] = [
    1_000_000,
    2_000_000,
    5_000_000,
    10_000_000,
    20_000_000,
    50_000_000,
    100_000_000,
    200_000_000,
];

/// `pulsus_peer_serve_cpu_seconds`' bounds, in nanoseconds: 0.0001,
/// 0.0005, 0.001, 0.005, 0.01, 0.05 and 0.1 s.
pub const SERVE_CPU_BOUNDS_NS: [u64; 7] = [
    100_000,
    500_000,
    1_000_000,
    5_000_000,
    10_000_000,
    50_000_000,
    100_000_000,
];

/// The client TLS settings for the peer calls: `roots`, or the public
/// roots built into the binary when `None`.
pub fn client_tls(roots: Option<rustls::RootCertStore>) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let roots = roots.unwrap_or_else(|| {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        roots
    });
    Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("the default protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

/// This server's view of the peer list.
#[derive(Clone)]
pub struct PeerConfig {
    /// This server's name in the list.
    pub me: String,
    /// Every entry, `(name, host:port)`, in list order.
    pub peers: Vec<(String, String)>,
    pub secret: String,
    /// `Some` when this server's API has TLS: the calls use `https`.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// `<version> (<git sha>)`.
    pub build: String,
}

/// Why a samples call gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerFailure {
    Unauthorized,
    Busy,
    OverLimit,
    Status(u16),
    Transport,
    Decode,
}

/// The three calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    Summary,
    Samples,
    Cache,
}

impl Call {
    pub const ALL: [Call; 3] = [Call::Summary, Call::Samples, Call::Cache];

    pub fn label(self) -> &'static str {
        match self {
            Call::Summary => "summary",
            Call::Samples => "samples",
            Call::Cache => "cache",
        }
    }
}

/// How one call ended: the `result` label of `pulsus_peer_calls_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallResult {
    Ok,
    Incomplete,
    OverLimit,
    Busy,
    Unauthorized,
    Timeout,
    Error,
    /// A cache call answered `404`, or with an entry the asker cannot use.
    Absent,
}

impl CallResult {
    pub const ALL: [CallResult; 8] = [
        CallResult::Ok,
        CallResult::Incomplete,
        CallResult::OverLimit,
        CallResult::Busy,
        CallResult::Unauthorized,
        CallResult::Timeout,
        CallResult::Error,
        CallResult::Absent,
    ];

    pub fn label(self) -> &'static str {
        match self {
            CallResult::Ok => "ok",
            CallResult::Incomplete => "incomplete",
            CallResult::OverLimit => "over_limit",
            CallResult::Busy => "busy",
            CallResult::Unauthorized => "unauthorized",
            CallResult::Timeout => "timeout",
            CallResult::Error => "error",
            CallResult::Absent => "absent",
        }
    }

    /// A failed samples call's result.
    pub fn of_failure(f: PeerFailure) -> Self {
        match f {
            PeerFailure::Unauthorized => CallResult::Unauthorized,
            PeerFailure::Busy => CallResult::Busy,
            PeerFailure::OverLimit => CallResult::OverLimit,
            PeerFailure::Status(_) | PeerFailure::Transport | PeerFailure::Decode => {
                CallResult::Error
            }
        }
    }
}

/// How one answer this server built for another ended: the `result` label
/// of `pulsus_peer_served_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServedResult {
    Ok,
    Incomplete,
    OverLimit,
    Busy,
    Unauthorized,
    Error,
    /// A cache call answered `404`.
    Absent,
}

impl ServedResult {
    pub const ALL: [ServedResult; 7] = [
        ServedResult::Ok,
        ServedResult::Incomplete,
        ServedResult::OverLimit,
        ServedResult::Busy,
        ServedResult::Unauthorized,
        ServedResult::Error,
        ServedResult::Absent,
    ];

    pub fn label(self) -> &'static str {
        match self {
            ServedResult::Ok => "ok",
            ServedResult::Incomplete => "incomplete",
            ServedResult::OverLimit => "over_limit",
            ServedResult::Busy => "busy",
            ServedResult::Unauthorized => "unauthorized",
            ServedResult::Error => "error",
            ServedResult::Absent => "absent",
        }
    }
}

/// TCP keep-alive on every peer connection: the backstop for a peer that
/// vanishes when the HTTP/2 pings below cannot run.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);
/// An idle HTTP/2 connection is pinged this often, and closed when a ping
/// is not answered within the timeout, so a peer that stops answering
/// without closing is found before a query uses the connection. Idle
/// connections are otherwise kept for good.
const H2_PING_EVERY: Duration = Duration::from_secs(10);
const H2_PING_TIMEOUT: Duration = Duration::from_secs(5);
/// The most a status body may hold.
const SUMMARY_MAX_BYTES: u64 = 64 * 1024;

type HttpClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

/// One other server: where it is, and what its last status said.
struct Other {
    name: String,
    base: String,
    /// Wall-clock milliseconds of its last status with this build and list.
    last_ok_ms: AtomicI64,
    compatible: AtomicBool,
}

/// The counters a call's future updates after the call returns.
struct Counters {
    /// Per other peer, per [`Call`], per [`CallResult`].
    calls: Vec<[[AtomicU64; 8]; 3]>,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    call_seconds: Buckets,
    served: [AtomicU64; 7],
    serve_cpu: Buckets,
}

/// The other servers, the client that calls them, and the counters of
/// both directions.
pub struct Peers {
    others: Vec<Other>,
    client: HttpClient,
    secret: String,
    summary: Vec<u8>,
    counters: Arc<Counters>,
}

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// The status body: the build and the sorted peer list.
fn summary_of(build: &str, peers: &[(String, String)]) -> String {
    let mut list: Vec<String> = peers.iter().map(|(n, a)| format!("{n}={a}")).collect();
    list.sort();
    serde_json::json!({ "build": build, "peers": list.join(",") }).to_string()
}

impl Peers {
    pub fn new(cfg: PeerConfig) -> Arc<Self> {
        let scheme = if cfg.tls.is_some() { "https" } else { "http" };
        let others: Vec<Other> = cfg
            .peers
            .iter()
            .filter(|(name, _)| *name != cfg.me)
            .map(|(name, addr)| Other {
                name: name.clone(),
                base: format!("{scheme}://{addr}"),
                last_ok_ms: AtomicI64::new(i64::MIN),
                compatible: AtomicBool::new(false),
            })
            .collect();
        let mut connector = HttpConnector::new();
        connector.set_keepalive(Some(TCP_KEEPALIVE));
        // HTTP/2 writes a call in more than one frame; with Nagle on, the
        // second waits for the peer's delayed acknowledgement (about 40 ms).
        connector.set_nodelay(true);
        connector.enforce_http(false);
        let tls = cfg.tls.clone().unwrap_or_else(|| client_tls(None));
        // HTTP/2, so concurrent calls to one peer share one connection:
        // offered by ALPN beside HTTP/1.1 over TLS, so a peer that only
        // speaks HTTP/1.1 is still reached; by prior knowledge without TLS,
        // where every listener of this server speaks it.
        let https = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config((*tls).clone())
            .https_or_http()
            .enable_all_versions()
            .wrap_connector(connector);
        let mut builder = Client::builder(TokioExecutor::new());
        builder
            .pool_idle_timeout(None::<Duration>)
            .pool_timer(TokioTimer::new())
            .timer(TokioTimer::new())
            .http2_keep_alive_interval(H2_PING_EVERY)
            .http2_keep_alive_timeout(H2_PING_TIMEOUT)
            .http2_keep_alive_while_idle(true);
        if cfg.tls.is_none() {
            builder.http2_only(true);
        }
        let client = builder.build(https);
        let counters = Arc::new(Counters {
            calls: others
                .iter()
                .map(|_| std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))))
                .collect(),
            bytes_sent: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            call_seconds: Buckets::new(&CALL_SECONDS_BOUNDS_NS),
            served: std::array::from_fn(|_| AtomicU64::new(0)),
            serve_cpu: Buckets::new(&SERVE_CPU_BOUNDS_NS),
        });
        Arc::new(Peers {
            summary: summary_of(&cfg.build, &cfg.peers).into_bytes(),
            others,
            client,
            secret: cfg.secret,
            counters,
        })
    }

    /// Reads every other peer's status every [`PULL_EVERY`].
    pub fn spawn_pull(self: &Arc<Self>) -> JoinHandle<()> {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(PULL_EVERY);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                futures::future::join_all((0..me.others.len()).map(|i| me.pull_one(i))).await;
            }
        })
    }

    /// One status call to other peer `i`, recorded.
    async fn pull_one(&self, i: usize) {
        let other = &self.others[i];
        let call = async {
            let req = http::Request::get(format!("{}{SUMMARY_PATH}", other.base))
                .header(SECRET_HEADER, &self.secret)
                .body(Full::new(Bytes::new()))
                .map_err(|_| CallResult::Error)?;
            let resp = self
                .client
                .request(req)
                .await
                .map_err(|_| CallResult::Error)?;
            match resp.status().as_u16() {
                200 => {}
                401 => return Err(CallResult::Unauthorized),
                503 => return Err(CallResult::Busy),
                _ => return Err(CallResult::Error),
            }
            let body = Limited::new(resp.into_body(), SUMMARY_MAX_BYTES as usize)
                .collect()
                .await
                .map_err(|_| CallResult::Error)?
                .to_bytes();
            self.counters
                .bytes_received
                .fetch_add(body.len() as u64, Ordering::Relaxed);
            crate::wire::gunzip(&body, SUMMARY_MAX_BYTES).map_err(|_| CallResult::Error)
        };
        let result = match tokio::time::timeout(SUMMARY_TIMEOUT, call).await {
            Err(_) => CallResult::Timeout,
            Ok(Err(r)) => r,
            Ok(Ok(body)) => {
                if body == self.summary {
                    other.last_ok_ms.store(wall_ms(), Ordering::Relaxed);
                    other.compatible.store(true, Ordering::Relaxed);
                    CallResult::Ok
                } else if serde_json::from_slice::<serde_json::Value>(&body).is_ok() {
                    other.compatible.store(false, Ordering::Relaxed);
                    CallResult::Ok
                } else {
                    CallResult::Error
                }
            }
        };
        self.count(i, Call::Summary, result);
    }

    fn count(&self, peer: usize, call: Call, result: CallResult) {
        self.counters.calls[peer][call as usize][result as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Every other peer reported this build and peer list within the last
    /// [`READY_AGE_MS`].
    pub fn ready(&self, now_ms: i64) -> bool {
        (0..self.others.len()).all(|i| self.ready_one(i, now_ms))
    }

    /// Other peer `i` reported this build and peer list within the last
    /// [`READY_AGE_MS`].
    pub fn ready_one(&self, i: usize, now_ms: i64) -> bool {
        self.others.get(i).is_some_and(|o| {
            o.compatible.load(Ordering::Relaxed)
                && now_ms.saturating_sub(o.last_ok_ms.load(Ordering::Relaxed)) <= READY_AGE_MS
        })
    }

    /// The other peers' names, in list order; a samples call's index is
    /// its place here.
    pub fn others(&self) -> Vec<&str> {
        self.others.iter().map(|o| o.name.as_str()).collect()
    }

    /// The status body this server answers.
    pub fn summary_body(&self) -> Vec<u8> {
        self.summary.clone()
    }

    /// `presented` is the shared secret, compared in constant time.
    pub fn secret_matches(&self, presented: &[u8]) -> bool {
        let secret = self.secret.as_bytes();
        presented.len() == secret.len()
            && presented
                .iter()
                .zip(secret)
                .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                == 0
    }

    /// One samples call per other peer, all sent at once, each answer read
    /// to at most `limit` bytes and gunzipped. Each future yields its
    /// peer's index in [`Peers::others`]. Nothing is recorded: the caller
    /// records each call's result with [`Peers::record`].
    pub fn samples(
        &self,
        body: Bytes,
        limit: u64,
    ) -> FuturesUnordered<BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)>> {
        self.others
            .iter()
            .enumerate()
            .map(|(i, o)| {
                let client = self.client.clone();
                let counters = Arc::clone(&self.counters);
                let uri = format!("{}{SAMPLES_PATH}", o.base);
                let secret = self.secret.clone();
                let body = body.clone();
                let call: BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)> =
                    Box::pin(async move {
                        let started = Instant::now();
                        let answer = async {
                            let sent = body.len() as u64;
                            let req = http::Request::post(uri)
                                .header(SECRET_HEADER, secret)
                                .header(http::header::CONTENT_ENCODING, "gzip")
                                .body(Full::new(body))
                                .map_err(|_| PeerFailure::Transport)?;
                            let resp = client
                                .request(req)
                                .await
                                .map_err(|_| PeerFailure::Transport)?;
                            // Sent: the peer answered, so it read the body.
                            counters.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                            match resp.status().as_u16() {
                                200 => {}
                                401 => return Err(PeerFailure::Unauthorized),
                                503 => return Err(PeerFailure::Busy),
                                413 => return Err(PeerFailure::OverLimit),
                                s => return Err(PeerFailure::Status(s)),
                            }
                            let zipped = Limited::new(resp.into_body(), limit as usize)
                                .collect()
                                .await
                                .map_err(|_| PeerFailure::Transport)?
                                .to_bytes();
                            counters
                                .bytes_received
                                .fetch_add(zipped.len() as u64, Ordering::Relaxed);
                            let raw = crate::wire::gunzip(&zipped, limit)
                                .map_err(|_| PeerFailure::Decode)?;
                            counters.call_seconds.observe(
                                u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                            );
                            Ok(Bytes::from(raw))
                        };
                        (i, answer.await)
                    });
                call
            })
            .collect()
    }

    /// Counts one samples call to `peer` with `result`.
    pub fn record(&self, peer: usize, result: CallResult) {
        self.count(peer, Call::Samples, result);
    }

    /// One cache call per index of `ready` in [`Peers::others`], all sent
    /// at once. Each future yields its peer's index and, on `200`, the
    /// unzipped entry with the [`Hold`] of its bytes; `404` is `None`. Every
    /// buffer is taken from `reserve` before it is allocated: the zipped
    /// body (its `content-length`, refused or absent: over the limit), then
    /// what [`crate::wire::gunzip_reserved`] takes. Nothing is recorded: the
    /// caller records each call with [`Peers::record_cache`].
    #[allow(clippy::type_complexity)]
    pub fn cache(
        &self,
        body: Bytes,
        reserve: Arc<Reserve>,
        ready: &[usize],
    ) -> FuturesUnordered<BoxFuture<'static, (usize, Result<Option<(Vec<u8>, Hold)>, PeerFailure>)>>
    {
        ready
            .iter()
            .filter_map(|&i| self.others.get(i).map(|o| (i, o)))
            .map(|(i, o)| {
                let client = self.client.clone();
                let counters = Arc::clone(&self.counters);
                let uri = format!("{}{CACHE_PATH}", o.base);
                let secret = self.secret.clone();
                let body = body.clone();
                let reserve = Arc::clone(&reserve);
                let call: BoxFuture<
                    'static,
                    (usize, Result<Option<(Vec<u8>, Hold)>, PeerFailure>),
                > = Box::pin(async move {
                    let started = Instant::now();
                    let observe = || {
                        counters.call_seconds.observe(
                            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                        )
                    };
                    let answer = async {
                        let sent = body.len() as u64;
                        let req = http::Request::post(uri)
                            .header(SECRET_HEADER, secret)
                            .header(http::header::CONTENT_ENCODING, "gzip")
                            .body(Full::new(body))
                            .map_err(|_| PeerFailure::Transport)?;
                        let resp = client
                            .request(req)
                            .await
                            .map_err(|_| PeerFailure::Transport)?;
                        // Sent: the peer answered, so it read the body.
                        counters.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                        match resp.status().as_u16() {
                            200 => {}
                            404 => {
                                observe();
                                return Ok(None);
                            }
                            401 => return Err(PeerFailure::Unauthorized),
                            503 => return Err(PeerFailure::Busy),
                            413 => return Err(PeerFailure::OverLimit),
                            s => return Err(PeerFailure::Status(s)),
                        }
                        let len = resp
                            .headers()
                            .get(http::header::CONTENT_LENGTH)
                            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                            .ok_or(PeerFailure::OverLimit)?;
                        let held = reserve.take(len).ok_or(PeerFailure::OverLimit)?;
                        let cap = usize::try_from(len).map_err(|_| PeerFailure::OverLimit)?;
                        let mut zipped = Vec::with_capacity(cap);
                        let mut stream = resp.into_body();
                        while let Some(frame) = stream.frame().await {
                            let frame = frame.map_err(|_| PeerFailure::Transport)?;
                            if let Ok(data) = frame.into_data() {
                                if zipped.len() + data.len() > cap {
                                    return Err(PeerFailure::OverLimit);
                                }
                                zipped.extend_from_slice(&data);
                            }
                        }
                        counters
                            .bytes_received
                            .fetch_add(zipped.len() as u64, Ordering::Relaxed);
                        let unzipped =
                            crate::wire::gunzip_reserved(&zipped, &reserve).map_err(|e| {
                                if e == crate::wire::PAST_LIMIT {
                                    PeerFailure::OverLimit
                                } else {
                                    PeerFailure::Decode
                                }
                            })?;
                        drop(zipped);
                        drop(held);
                        observe();
                        Ok(Some(unzipped))
                    };
                    (i, answer.await)
                });
                call
            })
            .collect()
    }

    /// Counts one cache call to `peer` with `result`.
    pub fn record_cache(&self, peer: usize, result: CallResult) {
        self.count(peer, Call::Cache, result);
    }

    /// `pulsus_peer_calls_total{peer, call, result}`.
    pub fn calls_total(&self, peer: &str, call: Call, result: CallResult) -> u64 {
        self.others
            .iter()
            .position(|o| o.name == peer)
            .map_or(0, |i| {
                self.counters.calls[i][call as usize][result as usize].load(Ordering::Relaxed)
            })
    }

    /// `pulsus_peer_bytes_total{direction="sent"}`.
    pub fn bytes_sent(&self) -> u64 {
        self.counters.bytes_sent.load(Ordering::Relaxed)
    }

    /// `pulsus_peer_bytes_total{direction="received"}`.
    pub fn bytes_received(&self) -> u64 {
        self.counters.bytes_received.load(Ordering::Relaxed)
    }

    /// `pulsus_peer_call_seconds`, in nanoseconds.
    pub fn call_seconds(&self) -> &Buckets {
        &self.counters.call_seconds
    }

    /// Counts one answer this server built with `result`.
    pub fn served(&self, result: ServedResult) {
        self.counters.served[result as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// `pulsus_peer_served_total{result}`.
    pub fn served_total(&self, result: ServedResult) -> u64 {
        self.counters.served[result as usize].load(Ordering::Relaxed)
    }

    /// `pulsus_peer_serve_cpu_seconds`, in nanoseconds.
    pub fn serve_cpu(&self) -> &Buckets {
        &self.counters.serve_cpu
    }
}

/// One ask's share of a pool of bytes: [`Reserve::take`] succeeds only
/// while both the ask's allowance and the pool's cap hold.
pub struct Reserve {
    pool: Arc<AtomicU64>,
    cap: u64,
    allowance: u64,
    mine: Arc<AtomicU64>,
}

impl Reserve {
    pub fn new(pool: Arc<AtomicU64>, cap: u64, allowance: u64) -> Self {
        Reserve {
            pool,
            cap,
            allowance,
            mine: Arc::new(AtomicU64::new(0)),
        }
    }

    /// `n` bytes of the allowance and the pool, released when the
    /// returned [`Hold`] is dropped.
    pub fn take(&self, n: u64) -> Option<Hold> {
        self.mine
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |m| {
                m.checked_add(n).filter(|t| *t <= self.allowance)
            })
            .ok()?;
        let pooled = self
            .pool
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |p| {
                p.checked_add(n).filter(|t| *t <= self.cap)
            });
        if pooled.is_err() {
            self.mine.fetch_sub(n, Ordering::SeqCst);
            return None;
        }
        Some(Hold {
            pool: Arc::clone(&self.pool),
            mine: Arc::clone(&self.mine),
            n,
        })
    }
}

/// Bytes taken from a [`Reserve`], given back when dropped.
pub struct Hold {
    pool: Arc<AtomicU64>,
    mine: Arc<AtomicU64>,
    n: u64,
}

impl Hold {
    /// The bytes held.
    pub fn bytes(&self) -> u64 {
        self.n
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.pool.fetch_sub(self.n, Ordering::SeqCst);
        self.mine.fetch_sub(self.n, Ordering::SeqCst);
    }
}

/// TEST SEAM: the bytes `pool` holds now.
#[doc(hidden)]
pub fn pool_held(pool: &AtomicU64) -> u64 {
    pool.load(Ordering::SeqCst)
}

/// The clock the memory route measures its peer deadline on.
pub trait PeerClock: Send + Sync {
    fn now(&self) -> Instant;
    fn sleep_until(&self, t: Instant) -> BoxFuture<'static, ()>;
}

/// Tokio's time, in production.
pub struct TokioClock;

impl PeerClock for TokioClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, t: Instant) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(t)))
    }
}

/// TEST SEAM: a clock that moves only when told; every `sleep_until` it
/// is given is listed by [`ManualClock::deadlines`].
#[doc(hidden)]
pub struct ManualClock {
    state: std::sync::Mutex<ManualState>,
}

struct ManualState {
    now: Instant,
    deadlines: Vec<Instant>,
    sleepers: Vec<(Instant, tokio::sync::oneshot::Sender<()>)>,
}

impl ManualClock {
    pub fn new() -> Arc<Self> {
        Arc::new(ManualClock {
            state: std::sync::Mutex::new(ManualState {
                now: Instant::now(),
                deadlines: Vec::new(),
                sleepers: Vec::new(),
            }),
        })
    }

    /// Every deadline a `sleep_until` registered, in order.
    pub fn deadlines(&self) -> Vec<Instant> {
        self.state.lock().expect("clock").deadlines.clone()
    }

    /// Moves the clock by `d` and wakes each sleeper whose time has come.
    pub fn advance(&self, d: Duration) {
        let mut s = self.state.lock().expect("clock");
        s.now += d;
        let now = s.now;
        let (due, waiting): (Vec<_>, Vec<_>) = s.sleepers.drain(..).partition(|(t, _)| *t <= now);
        s.sleepers = waiting;
        drop(s);
        for (_, tx) in due {
            let _ = tx.send(());
        }
    }
}

impl PeerClock for ManualClock {
    fn now(&self) -> Instant {
        self.state.lock().expect("clock").now
    }

    fn sleep_until(&self, t: Instant) -> BoxFuture<'static, ()> {
        let mut s = self.state.lock().expect("clock");
        s.deadlines.push(t);
        if t <= s.now {
            return Box::pin(std::future::ready(()));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        s.sleepers.push((t, tx));
        Box::pin(async move {
            let _ = rx.await;
        })
    }
}
