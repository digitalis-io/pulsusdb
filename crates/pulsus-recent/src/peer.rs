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
use hyper_util::rt::TokioExecutor;
use tokio::task::JoinHandle;

use crate::buckets::Buckets;

/// The header every peer call carries the shared secret in.
pub const SECRET_HEADER: &str = "x-pulsus-peer-secret";
/// The status call.
pub const SUMMARY_PATH: &str = "/peer/v1/summary";
/// The samples call.
pub const SAMPLES_PATH: &str = "/peer/v1/promql/samples";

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

/// The two calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    Summary,
    Samples,
}

impl Call {
    pub const ALL: [Call; 2] = [Call::Summary, Call::Samples];

    pub fn label(self) -> &'static str {
        match self {
            Call::Summary => "summary",
            Call::Samples => "samples",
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
}

impl CallResult {
    pub const ALL: [CallResult; 7] = [
        CallResult::Ok,
        CallResult::Incomplete,
        CallResult::OverLimit,
        CallResult::Busy,
        CallResult::Unauthorized,
        CallResult::Timeout,
        CallResult::Error,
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
        }
    }

    /// A failed samples call's result.
    pub fn of_failure(f: PeerFailure) -> Self {
        match f {
            PeerFailure::Unauthorized => CallResult::Unauthorized,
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
    Unauthorized,
    Error,
}

impl ServedResult {
    pub const ALL: [ServedResult; 6] = [
        ServedResult::Ok,
        ServedResult::Incomplete,
        ServedResult::OverLimit,
        ServedResult::Busy,
        ServedResult::Unauthorized,
        ServedResult::Error,
    ];

    pub fn label(self) -> &'static str {
        match self {
            ServedResult::Ok => "ok",
            ServedResult::Incomplete => "incomplete",
            ServedResult::OverLimit => "over_limit",
            ServedResult::Busy => "busy",
            ServedResult::Unauthorized => "unauthorized",
            ServedResult::Error => "error",
        }
    }
}

/// The TCP keep-alive and the idle time of a pooled connection, as the
/// ClickHouse client's.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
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
    calls: Vec<[[AtomicU64; 7]; 2]>,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    call_seconds: Buckets,
    served: [AtomicU64; 6],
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
        connector.enforce_http(false);
        let tls = cfg.tls.clone().unwrap_or_else(|| client_tls(None));
        let https = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config((*tls).clone())
            .https_or_http()
            .enable_http1()
            .wrap_connector(connector);
        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build(https);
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
        self.others.iter().all(|o| {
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server at a free port that answers every request with `status`,
    /// `headers` and `body`, and the peers of a server `a` that lists it
    /// as `b`.
    async fn answering(status: &str, headers: &str, body: Vec<u8>) -> Arc<Peers> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
            body.len()
        );
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let head = head.clone();
                let body = body.clone();
                tokio::spawn(async move {
                    // Read the request: its head, then its body.
                    let mut got = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        got.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&got);
                        if let Some(end) = text.find("\r\n\r\n") {
                            let len = text[..end]
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            if got.len() >= end + 4 + len {
                                break;
                            }
                        }
                    }
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Peers::new(PeerConfig {
            me: "a".to_string(),
            peers: vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), addr.to_string()),
            ],
            secret: "peer-secret-01234567".to_string(),
            tls: None,
            build: "test".to_string(),
        })
    }

    /// The one call's outcome, asking with `limit`.
    async fn call(peers: &Peers, limit: u64) -> Result<Bytes, PeerFailure> {
        use futures::StreamExt;
        let mut calls = peers.samples(Bytes::from(crate::wire::gzip(b"ask")), limit);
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
}
