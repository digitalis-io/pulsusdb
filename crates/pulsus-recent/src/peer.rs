//! Issue #917: the other servers of `PULSUS_PEERS`, as one server sees
//! them: whether each is ready to be asked, and the calls that ask them.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use tokio::task::JoinHandle;

use crate::buckets::Buckets;

/// The header every peer call carries the shared secret in.
pub const SECRET_HEADER: &str = "x-pulsus-peer-secret";
/// The status call.
pub const SUMMARY_PATH: &str = "/peer/v1/summary";
/// The samples call.
pub const SAMPLES_PATH: &str = "/peer/v1/promql/samples";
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
    100_000, 500_000, 1_000_000, 5_000_000, 10_000_000, 50_000_000, 100_000_000,
];

/// The client TLS settings for the peer calls: `roots`, or the public
/// roots built into the binary when `None`.
pub fn client_tls(roots: Option<rustls::RootCertStore>) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let roots = roots.unwrap_or_else(rustls::RootCertStore::empty);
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

/// The other servers, the client that calls them, and the counters of
/// both directions.
pub struct Peers {
    cfg: PeerConfig,
    call_seconds: Buckets,
    serve_cpu: Buckets,
}

impl Peers {
    pub fn new(cfg: PeerConfig) -> Arc<Self> {
        Arc::new(Peers {
            cfg,
            call_seconds: Buckets::new(&CALL_SECONDS_BOUNDS_NS),
            serve_cpu: Buckets::new(&SERVE_CPU_BOUNDS_NS),
        })
    }

    /// Reads every other peer's status every [`PULL_EVERY`].
    pub fn spawn_pull(self: &Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async {})
    }

    /// Every other peer reported this build and peer list within the last
    /// [`READY_AGE_MS`].
    pub fn ready(&self, now_ms: i64) -> bool {
        let _ = now_ms;
        false
    }

    /// The other peers' names, in list order; a samples call's index is
    /// its place here.
    pub fn others(&self) -> Vec<&str> {
        self.cfg
            .peers
            .iter()
            .filter(|(name, _)| *name != self.cfg.me)
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// The status body this server answers.
    pub fn summary_body(&self) -> Vec<u8> {
        Vec::new()
    }

    /// `presented` is the shared secret.
    pub fn secret_matches(&self, presented: &[u8]) -> bool {
        let _ = presented;
        false
    }

    /// One samples call per other peer, all sent at once, each answer read
    /// to at most `limit` bytes and gunzipped. Each future yields its
    /// peer's index in [`Peers::others`].
    pub fn samples(
        &self,
        body: Bytes,
        limit: u64,
    ) -> FuturesUnordered<BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)>> {
        let _ = (body, limit);
        FuturesUnordered::new()
    }

    /// Counts one samples call to `peer` with `result`.
    pub fn record(&self, peer: usize, result: CallResult) {
        let _ = (peer, result);
    }

    /// `pulsus_peer_calls_total{peer, call, result}`.
    pub fn calls_total(&self, peer: &str, call: Call, result: CallResult) -> u64 {
        let _ = (peer, call, result);
        0
    }

    /// `pulsus_peer_bytes_total{direction="sent"}`.
    pub fn bytes_sent(&self) -> u64 {
        0
    }

    /// `pulsus_peer_bytes_total{direction="received"}`.
    pub fn bytes_received(&self) -> u64 {
        0
    }

    /// `pulsus_peer_call_seconds`, in nanoseconds.
    pub fn call_seconds(&self) -> &Buckets {
        &self.call_seconds
    }

    /// Counts one answer this server built with `result`.
    pub fn served(&self, result: ServedResult) {
        let _ = result;
    }

    /// `pulsus_peer_served_total{result}`.
    pub fn served_total(&self, result: ServedResult) -> u64 {
        let _ = result;
        0
    }

    /// `pulsus_peer_serve_cpu_seconds`, in nanoseconds.
    pub fn serve_cpu(&self) -> &Buckets {
        &self.serve_cpu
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
        let _ = d;
    }
}

impl PeerClock for ManualClock {
    fn now(&self) -> Instant {
        self.state.lock().expect("clock").now
    }

    fn sleep_until(&self, t: Instant) -> BoxFuture<'static, ()> {
        let _ = t;
        Box::pin(std::future::pending())
    }
}
