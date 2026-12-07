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

/// The status call.
pub const SUMMARY_PATH: &str = "/peer/v1/summary";
/// The samples call.
pub const SAMPLES_PATH: &str = "/peer/v1/promql/samples";
/// The read cache call (issue #917 stage 3).
pub const CACHE_PATH: &str = "/peer/v1/promql/cache";
/// The label cache call (issue #946).
pub const LABELS_PATH: &str = "/peer/v1/promql/labels";
/// Issue #917 b6: on a samples call, when the asking server stops waiting
/// for the answer, as unix milliseconds.
pub const EXPIRY_HEADER: &str = "x-pulsus-peer-expiry-ms";
/// How long before that expiry the answering server stops waiting for a
/// slot: the answer's way back, and the difference between the servers'
/// wall clocks.
pub const EXPIRY_ALLOWANCE: Duration = Duration::from_millis(20);

/// Issue #917: on a samples answer refused for its size (`413`), the bytes
/// the asking server would have held with it, when the answering server
/// counted them.
pub const WOULD_HOLD_HEADER: &str = "x-pulsus-peer-would-hold";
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
    /// `Some` when this server's API has TLS: the calls use `https`.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// `<version> (<git sha>)`.
    pub build: String,
}

/// Why a samples call gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerFailure {
    Busy,
    /// The answer was refused for its size, or was past the limit:
    /// `would_hold` is what the asking server would have held with it, when
    /// the answering server counted it.
    OverLimit {
        would_hold: Option<u64>,
    },
    Status(u16),
    Transport,
    Decode,
}

/// The four calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    Summary,
    Samples,
    Cache,
    Labels,
}

impl Call {
    pub const ALL: [Call; 4] = [Call::Summary, Call::Samples, Call::Cache, Call::Labels];

    pub fn label(self) -> &'static str {
        match self {
            Call::Summary => "summary",
            Call::Samples => "samples",
            Call::Cache => "cache",
            Call::Labels => "labels",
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
    Timeout,
    Error,
    /// A cache call answered `404`, or with an entry the asker cannot use.
    Absent,
}

impl CallResult {
    pub const ALL: [CallResult; 7] = [
        CallResult::Ok,
        CallResult::Incomplete,
        CallResult::OverLimit,
        CallResult::Busy,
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
            CallResult::Timeout => "timeout",
            CallResult::Error => "error",
            CallResult::Absent => "absent",
        }
    }

    /// A failed samples call's result.
    pub fn of_failure(f: PeerFailure) -> Self {
        match f {
            PeerFailure::Busy => CallResult::Busy,
            PeerFailure::OverLimit { .. } => CallResult::OverLimit,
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
    Error,
    /// A cache call answered `404`.
    Absent,
}

impl ServedResult {
    pub const ALL: [ServedResult; 6] = [
        ServedResult::Ok,
        ServedResult::Incomplete,
        ServedResult::OverLimit,
        ServedResult::Busy,
        ServedResult::Error,
        ServedResult::Absent,
    ];

    pub fn label(self) -> &'static str {
        match self {
            ServedResult::Ok => "ok",
            ServedResult::Incomplete => "incomplete",
            ServedResult::OverLimit => "over_limit",
            ServedResult::Busy => "busy",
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
    calls: Vec<[[AtomicU64; 8]; 4]>,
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
    /// Issue #946: how many other servers the list names before this one.
    me_at: usize,
    client: HttpClient,
    summary: Vec<u8>,
    counters: Arc<Counters>,
    /// Issue #946: set once the first round of status calls has ended.
    first_pulled: AtomicBool,
    first_pull: tokio::sync::Notify,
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
        let me_at = cfg
            .peers
            .iter()
            .position(|(name, _)| *name == cfg.me)
            .unwrap_or(others.len());
        Arc::new(Peers {
            summary: summary_of(&cfg.build, &cfg.peers).into_bytes(),
            others,
            me_at,
            client,
            counters,
            first_pulled: AtomicBool::new(false),
            first_pull: tokio::sync::Notify::new(),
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
                if !me.first_pulled.swap(true, Ordering::SeqCst) {
                    me.first_pull.notify_waiters();
                }
            }
        })
    }

    /// One status call to other peer `i`, recorded.
    async fn pull_one(&self, i: usize) {
        let other = &self.others[i];
        let call = async {
            let req = http::Request::get(format!("{}{SUMMARY_PATH}", other.base))
                .body(Full::new(Bytes::new()))
                .map_err(|_| CallResult::Error)?;
            let resp = self
                .client
                .request(req)
                .await
                .map_err(|_| CallResult::Error)?;
            match resp.status().as_u16() {
                200 => {}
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

    /// Issue #946: the server whose label cache this one copies, as its
    /// index in [`Peers::others`]: the first other server listed before
    /// this one whose status was read ready; `None` when there is none, and
    /// this server reads ClickHouse itself.
    pub fn source(&self, now_ms: i64) -> Option<usize> {
        (0..self.me_at).find(|&i| self.ready_one(i, now_ms))
    }

    /// Issue #946: returns once the first round of status calls has ended,
    /// each answered or past [`SUMMARY_TIMEOUT`].
    pub async fn wait_first_pull(&self) {
        let notified = self.first_pull.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.first_pulled.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }

    /// TEST SEAM (issue #946): other peer `i` reported this build and peer
    /// list at `now_ms`.
    #[doc(hidden)]
    pub fn set_ready_for_test(&self, i: usize, now_ms: i64) {
        if let Some(o) = self.others.get(i) {
            o.last_ok_ms.store(now_ms, Ordering::Relaxed);
            o.compatible.store(true, Ordering::Relaxed);
        }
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

    /// One samples call per other peer, all sent at once, each answer read
    /// to at most `limit` bytes and gunzipped. Each future yields its
    /// peer's index in [`Peers::others`]. Nothing is recorded: the caller
    /// records each call's result with [`Peers::record`]. Each call
    /// carries `expiry_ms`, when this server stops waiting for the answers.
    pub fn samples(
        &self,
        body: Bytes,
        limit: u64,
        expiry_ms: i64,
    ) -> FuturesUnordered<BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)>> {
        self.others
            .iter()
            .enumerate()
            .map(|(i, o)| {
                let client = self.client.clone();
                let counters = Arc::clone(&self.counters);
                let uri = format!("{}{SAMPLES_PATH}", o.base);
                let body = body.clone();
                let call: BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)> =
                    Box::pin(async move {
                        let started = Instant::now();
                        let answer = async {
                            let sent = body.len() as u64;
                            let req = http::Request::post(uri)
                                .header(http::header::CONTENT_ENCODING, "gzip")
                                .header(EXPIRY_HEADER, expiry_ms)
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
                                503 => return Err(PeerFailure::Busy),
                                413 => {
                                    let would_hold = resp
                                        .headers()
                                        .get(WOULD_HOLD_HEADER)
                                        .and_then(|v| v.to_str().ok())
                                        .and_then(|v| v.parse().ok());
                                    return Err(PeerFailure::OverLimit { would_hold });
                                }
                                s => return Err(PeerFailure::Status(s)),
                            }
                            // An answer past the limit is over it, zipped or
                            // not; only a failed read is a transport failure.
                            let zipped = Limited::new(resp.into_body(), limit as usize)
                                .collect()
                                .await
                                .map_err(|e| {
                                    if e.downcast_ref::<http_body_util::LengthLimitError>()
                                        .is_some()
                                    {
                                        PeerFailure::OverLimit { would_hold: None }
                                    } else {
                                        PeerFailure::Transport
                                    }
                                })?
                                .to_bytes();
                            counters
                                .bytes_received
                                .fetch_add(zipped.len() as u64, Ordering::Relaxed);
                            let raw = crate::wire::gunzip(&zipped, limit).map_err(|e| {
                                if e == crate::wire::PAST_LIMIT {
                                    PeerFailure::OverLimit { would_hold: None }
                                } else {
                                    PeerFailure::Decode
                                }
                            })?;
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
                            503 => return Err(PeerFailure::Busy),
                            413 => return Err(PeerFailure::OverLimit { would_hold: None }),
                            s => return Err(PeerFailure::Status(s)),
                        }
                        let len = resp
                            .headers()
                            .get(http::header::CONTENT_LENGTH)
                            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                            .ok_or(PeerFailure::OverLimit { would_hold: None })?;
                        let held = reserve
                            .take(len)
                            .ok_or(PeerFailure::OverLimit { would_hold: None })?;
                        let cap = usize::try_from(len)
                            .map_err(|_| PeerFailure::OverLimit { would_hold: None })?;
                        let mut zipped = Vec::with_capacity(cap);
                        let mut stream = resp.into_body();
                        while let Some(frame) = stream.frame().await {
                            let frame = frame.map_err(|_| PeerFailure::Transport)?;
                            if let Ok(data) = frame.into_data() {
                                if zipped.len() + data.len() > cap {
                                    return Err(PeerFailure::OverLimit { would_hold: None });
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
                                    PeerFailure::OverLimit { would_hold: None }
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

    /// Issue #946: one label cache call to other peer `i`, ended after
    /// `timeout`. On `200` the answer, read to at most `limit` bytes, is
    /// returned as it came, zipped. Nothing is recorded: the caller records
    /// the call with [`Peers::record_labels`].
    pub async fn labels(
        &self,
        i: usize,
        body: Bytes,
        limit: u64,
        timeout: Duration,
    ) -> Result<Bytes, CallResult> {
        let other = self.others.get(i).ok_or(CallResult::Error)?;
        let started = Instant::now();
        let call = async {
            let sent = body.len() as u64;
            let req = http::Request::post(format!("{}{LABELS_PATH}", other.base))
                .header(http::header::CONTENT_ENCODING, "gzip")
                .body(Full::new(body))
                .map_err(|_| CallResult::Error)?;
            let resp = self
                .client
                .request(req)
                .await
                .map_err(|_| CallResult::Error)?;
            // Sent: the peer answered, so it read the body.
            self.counters.bytes_sent.fetch_add(sent, Ordering::Relaxed);
            match resp.status().as_u16() {
                200 => {}
                404 => return Err(CallResult::Absent),
                413 => return Err(CallResult::OverLimit),
                503 => return Err(CallResult::Busy),
                _ => return Err(CallResult::Error),
            }
            let zipped = Limited::new(resp.into_body(), limit as usize)
                .collect()
                .await
                .map_err(|e| {
                    if e.downcast_ref::<http_body_util::LengthLimitError>()
                        .is_some()
                    {
                        CallResult::OverLimit
                    } else {
                        CallResult::Error
                    }
                })?
                .to_bytes();
            self.counters
                .bytes_received
                .fetch_add(zipped.len() as u64, Ordering::Relaxed);
            Ok(zipped)
        };
        let answer = tokio::time::timeout(timeout, call)
            .await
            .unwrap_or(Err(CallResult::Timeout))?;
        self.counters
            .call_seconds
            .observe(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
        Ok(answer)
    }

    /// Counts one label cache call to `peer` with `result`.
    pub fn record_labels(&self, peer: usize, result: CallResult) {
        self.count(peer, Call::Labels, result);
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
    /// The most this reserve has held at once.
    peak: AtomicU64,
}

impl Reserve {
    pub fn new(pool: Arc<AtomicU64>, cap: u64, allowance: u64) -> Self {
        Reserve {
            pool,
            cap,
            allowance,
            mine: Arc::new(AtomicU64::new(0)),
            peak: AtomicU64::new(0),
        }
    }

    /// The most this reserve has held at once.
    pub fn peak(&self) -> u64 {
        self.peak.load(Ordering::SeqCst)
    }

    /// `n` bytes of the allowance and the pool, released when the
    /// returned [`Hold`] is dropped.
    pub fn take(&self, n: u64) -> Option<Hold> {
        let before = self
            .mine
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
        self.peak.fetch_max(before + n, Ordering::SeqCst);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A server at a free port that answers every request with `status`,
    /// `headers` and `body` over HTTP/2, as a peer listener does, and the
    /// peers of a server `a` that lists it as `b`.
    async fn answering(status: &str, headers: &str, body: Vec<u8>) -> Arc<Peers> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let code: u16 = status
            .split_whitespace()
            .next()
            .and_then(|c| c.parse().ok())
            .expect("a status code");
        let extra: Vec<(String, String)> = headers
            .split("\r\n")
            .filter_map(|h| h.split_once(':'))
            .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
            .collect();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let (body, extra) = (body.clone(), extra.clone());
                let service = hyper::service::service_fn(move |_req| {
                    let (body, extra) = (body.clone(), extra.clone());
                    async move {
                        let mut resp = http::Response::builder()
                            .status(code)
                            .header(http::header::CONTENT_LENGTH, body.len());
                        for (k, v) in &extra {
                            resp = resp.header(k.as_str(), v.as_str());
                        }
                        Ok::<_, std::convert::Infallible>(
                            resp.body(Full::new(Bytes::from(body))).expect("a response"),
                        )
                    }
                });
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(hyper_util::rt::TokioIo::new(sock), service)
                        .await;
                });
            }
        });
        Peers::new(PeerConfig {
            me: "a".to_string(),
            peers: vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), addr.to_string()),
            ],
            tls: None,
            build: "test".to_string(),
        })
    }

    /// The one call's outcome, asking with `limit`.
    async fn call(peers: &Peers, limit: u64) -> Result<Bytes, PeerFailure> {
        use futures::StreamExt;
        let mut calls = peers.samples(
            Bytes::from(crate::wire::gzip(b"ask")),
            limit,
            wall_ms() + 200,
        );
        calls.next().await.expect("one call").1
    }

    /// **Review round 2**: an answer past the asking server's limit, zipped
    /// or once unzipped, is over the limit, never a transport or decoding
    /// failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_past_the_limit_is_over_the_limit() {
        // Zipped, 64 KiB of noise against a 4 KiB limit.
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let noise: Vec<u8> = (0..65_536)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        assert!(
            crate::wire::gzip(&noise).len() > 4_096,
            "the zipped answer is past it"
        );
        let peers = answering("200 OK", "", crate::wire::gzip(&noise)).await;
        let r = call(&peers, 4_096).await;
        assert_eq!(
            r.err(),
            Some(PeerFailure::OverLimit { would_hold: None }),
            "zipped"
        );
        // Unzipped: 1 MiB of zeros zips small.
        let zipped = crate::wire::gzip(&vec![0u8; 1 << 20]);
        assert!(zipped.len() < 4_096, "the zipped answer fits");
        let peers = answering("200 OK", "", zipped).await;
        let r = call(&peers, 4_096).await;
        assert_eq!(
            r.err(),
            Some(PeerFailure::OverLimit { would_hold: None }),
            "unzipped"
        );
    }

    /// **Review round 2**: a `413` carrying what the asking server would
    /// have held passes it on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refusal_carries_what_the_asker_would_hold() {
        let header = format!("{WOULD_HOLD_HEADER}: 38400\r\n");
        let peers = answering("413 Payload Too Large", &header, Vec::new()).await;
        let r = call(&peers, 1 << 20).await;
        assert_eq!(
            r.err(),
            Some(PeerFailure::OverLimit {
                would_hold: Some(38_400)
            })
        );
    }

    /// **P1 (issue #946).** The label cache's source is the first other
    /// server listed before this one whose status was read ready; with none,
    /// this server is its own.
    #[tokio::test]
    async fn the_source_is_the_first_ready_server_listed_before_this_one() {
        let list: Vec<(String, String)> = ["a", "b", "c"]
            .iter()
            .enumerate()
            .map(|(k, n)| (n.to_string(), format!("127.0.0.1:{}", k + 1)))
            .collect();
        let now = wall_ms();
        // (me, the ready others by name, the source by name)
        let rows: [(&str, &[&str], Option<&str>); 6] = [
            ("a", &["b", "c"], None),
            ("b", &["a"], Some("a")),
            ("c", &["b"], Some("b")),
            ("c", &[], None),
            ("b", &["c"], None),
            ("c", &["a", "b"], Some("a")),
        ];
        for (me, ready, want) in rows {
            let peers = Peers::new(PeerConfig {
                me: me.to_string(),
                peers: list.clone(),
                tls: None,
                build: "test".to_string(),
            });
            let names: Vec<String> = peers.others().iter().map(|n| n.to_string()).collect();
            for r in ready {
                let i = names.iter().position(|n| n == r).expect("listed");
                peers.set_ready_for_test(i, now);
            }
            let got = peers.source(now).map(|i| names[i].as_str());
            assert_eq!(got, want, "me {me}, ready {ready:?}");
        }
    }

    /// Every call to another server, status, samples and read cache, carries
    /// no shared secret: the servers rely on their private network.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_call_carries_no_secret() {
        use futures::StreamExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        // Each call's path and header names.
        type Seen = Vec<(String, Vec<String>)>;
        let seen: Arc<std::sync::Mutex<Seen>> = Arc::default();
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let log = Arc::clone(&log);
                let service = hyper::service::service_fn(move |req: http::Request<_>| {
                    let names = req.headers().keys().map(|k| k.to_string()).collect();
                    log.lock()
                        .expect("the log")
                        .push((req.uri().path().to_string(), names));
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            http::Response::builder()
                                .status(404)
                                .body(Full::new(Bytes::new()))
                                .expect("a response"),
                        )
                    }
                });
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(hyper_util::rt::TokioIo::new(sock), service)
                        .await;
                });
            }
        });
        let peers = Peers::new(PeerConfig {
            me: "a".to_string(),
            peers: vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), addr.to_string()),
            ],
            tls: None,
            build: "test".to_string(),
        });
        peers.pull_one(0).await;
        let _ = peers
            .samples(Bytes::from(crate::wire::gzip(b"ask")), 1 << 20, 0)
            .next()
            .await;
        let reserve = Arc::new(Reserve::new(
            Arc::new(AtomicU64::new(0)),
            u64::MAX,
            u64::MAX,
        ));
        let _ = peers
            .cache(Bytes::from(crate::wire::gzip(b"ask")), reserve, &[0])
            .next()
            .await;
        let seen = seen.lock().expect("the log").clone();
        let paths: Vec<&str> = seen.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(paths, [SUMMARY_PATH, SAMPLES_PATH, CACHE_PATH], "the calls");
        for (path, names) in &seen {
            assert!(
                !names.iter().any(|n| n.contains("secret")),
                "{path} carried a secret header: {names:?}"
            );
        }
    }
}
