//! Issue #917: the other servers, as one server sees them, and the calls
//! that ask them. Issue #948: who they are is the live member map
//! ([`crate::members`]), spread by one call that carries it both ways.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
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
use crate::members::{CallBody, Entry, Members, Removal, Reply, State, Timings, View};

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

/// The call that carries the member map both ways (issue #948).
pub const MEMBERS_PATH: &str = "/peer/v1/members";
/// The call that asks a member to leave (issue #948).
pub const LEAVE_PATH: &str = "/peer/v1/members/leave";

/// Whether this server's writer holds no admitted block.
pub type Drained = Arc<dyn Fn() -> bool + Send + Sync>;

/// This server's membership settings.
#[derive(Clone)]
pub struct PeerConfig {
    /// This server's name in the list.
    pub me: String,
    /// Every `PULSUS_PEERS` entry, `(name, host:port)`, in list order: the
    /// servers to call and the start-up quorum.
    pub config_peers: Vec<(String, String)>,
    /// `Some` when this server's API has TLS: the calls use `https`.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// `<version> (<git sha>)`.
    pub build: String,
    /// The membership timings.
    pub timings: Timings,
    /// The recent store, for the leave rule and the start bound.
    pub store: Option<Arc<crate::promql::PromqlStore>>,
    /// Whether the writer holds no admitted block, for the leave rule.
    pub drained: Drained,
    /// TEST SEAM: the incarnation; `None` draws one at random.
    #[doc(hidden)]
    pub incarnation: Option<u64>,
}

impl PeerConfig {
    /// Production timings, no store, a writer always drained, and a random
    /// incarnation.
    pub fn new(
        me: &str,
        config_peers: Vec<(String, String)>,
        tls: Option<Arc<rustls::ClientConfig>>,
        build: &str,
    ) -> Self {
        PeerConfig {
            me: me.to_string(),
            config_peers,
            tls,
            build: build.to_string(),
            timings: Timings::production(),
            store: None,
            drained: Arc::new(|| true),
            incarnation: None,
        }
    }
}

/// What `POST /admin/api/v1/cluster/leave` and the peer leave call answer:
/// a status and a JSON body.
#[derive(Debug, Clone, PartialEq)]
pub struct LeaveAnswer {
    pub status: u16,
    pub body: serde_json::Value,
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
    /// `POST /peer/v1/members`.
    Members,
    Samples,
    Cache,
    /// `POST /peer/v1/promql/labels` (issue #946).
    Labels,
}

impl Call {
    pub const ALL: [Call; 4] = [Call::Members, Call::Samples, Call::Cache, Call::Labels];

    pub fn label(self) -> &'static str {
        match self {
            Call::Members => "members",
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
    pub fn of_failure(failure: PeerFailure) -> Self {
        match failure {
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
/// The most a membership call or reply body may hold.
pub const MEMBERS_MAX_BYTES: u64 = 64 * 1024;

/// The whole body of an answer, of at most `limit` bytes. The connection's
/// task allocated its parts, for no request, so each is copied as it comes
/// and freed for nobody: what has arrived counts for the request before the
/// last part has (issue #990).
async fn received(
    answer: http::Response<hyper::body::Incoming>,
    limit: usize,
) -> Result<Vec<u8>, PeerFailure> {
    let stated = http_body::Body::size_hint(answer.body())
        .exact()
        .unwrap_or(0);
    let mut whole = Vec::with_capacity(limit.min(usize::try_from(stated).unwrap_or(limit)));
    let mut parts = answer.into_body();
    while let Some(part) = parts.frame().await {
        let part = part.map_err(|_| PeerFailure::Transport)?;
        if let Ok(data) = part.into_data().map(pulsus_meter::arrived) {
            if data.len() > limit - whole.len() {
                return Err(PeerFailure::OverLimit { would_hold: None });
            }
            whole.extend_from_slice(&data);
        }
    }
    Ok(whole)
}

type HttpClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

/// Per [`Call`], per [`CallResult`], one member's calls.
type CallCounts = [[AtomicU64; 8]; 4];

/// The counters a call's future updates after the call returns.
struct Counters {
    /// Per member name.
    calls: Mutex<BTreeMap<String, Arc<CallCounts>>>,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    call_seconds: Buckets,
    served: [AtomicU64; 7],
    serve_cpu: Buckets,
}

impl Counters {
    fn of(&self, name: &str) -> Arc<CallCounts> {
        let mut calls = self.calls.lock().expect("call counters");
        Arc::clone(calls.entry(name.to_string()).or_insert_with(|| {
            Arc::new(std::array::from_fn(|_| {
                std::array::from_fn(|_| AtomicU64::new(0))
            }))
        }))
    }
}

type ViewHook = Arc<dyn Fn(&View) + Send + Sync>;
type RequestHook = Arc<dyn Fn() + Send + Sync>;

/// TEST SEAMS: each is off as the server runs.
#[derive(Default)]
struct Seams {
    blocked: Mutex<HashSet<String>>,
    pulls_off: AtomicBool,
    frozen: AtomicBool,
    drop_replies: Mutex<HashSet<String>>,
    /// Added to the wall clock.
    wall_step_ms: AtomicI64,
    /// Added to the steady clock.
    steady_ahead_ms: AtomicI64,
    on_view: Mutex<Option<ViewHook>>,
    on_request_view: Mutex<Option<RequestHook>>,
    /// Kept only once [`Peers::received`] has been read.
    keep_received: AtomicBool,
    received: Mutex<Vec<(String, Vec<String>)>>,
}

/// This server's membership: the member map, the client that calls the
/// other members, and the counters of both directions.
pub struct Peers {
    me: String,
    build: String,
    incarnation: u64,
    /// `PULSUS_PEERS`, `(name, host:port)`.
    config: Vec<(String, String)>,
    scheme: &'static str,
    timings: Timings,
    store: Option<Arc<crate::promql::PromqlStore>>,
    drained: Drained,
    members: Mutex<Members>,
    view: RwLock<Arc<View>>,
    /// Wakes the call loop at once: a leave began.
    wake: tokio::sync::Notify,
    client: HttpClient,
    counters: Arc<Counters>,
    seams: Seams,
    /// Issue #946: set once the first [`Peers::round`] has returned.
    first_round_done: AtomicBool,
    first_round: tokio::sync::Notify,
}

/// The wall clock as this process first read it, plus the time since: a
/// correction of the system time does not move it. The ages of the other
/// members' answers and calls are on this clock: [`Peers::now_ms`].
fn steady_ms() -> i64 {
    static FIRST: std::sync::LazyLock<(Instant, i64)> =
        std::sync::LazyLock::new(|| (Instant::now(), wall_ms()));
    let (first, wall) = *FIRST;
    wall.saturating_add(i64::try_from(first.elapsed().as_millis()).unwrap_or(i64::MAX))
}

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// A process's incarnation: the operating system's randomness, else the
/// clock.
fn draw_incarnation() -> u64 {
    getrandom::u64().unwrap_or_else(|_| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64)
    })
}

/// Why a membership call gave no reply.
enum MembersFailure {
    Result(CallResult),
}

impl Peers {
    pub fn new(cfg: PeerConfig) -> Arc<Self> {
        let scheme = if cfg.tls.is_some() { "https" } else { "http" };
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
            calls: Mutex::new(BTreeMap::new()),
            bytes_sent: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            call_seconds: Buckets::new(&CALL_SECONDS_BOUNDS_NS),
            served: std::array::from_fn(|_| AtomicU64::new(0)),
            serve_cpu: Buckets::new(&SERVE_CPU_BOUNDS_NS),
        });
        // Every configured name has its counters from the first scrape.
        for (name, _) in cfg.config_peers.iter().filter(|(n, _)| *n != cfg.me) {
            counters.of(name);
        }
        let incarnation = cfg.incarnation.unwrap_or_else(draw_incarnation);
        let addr = cfg
            .config_peers
            .iter()
            .find(|(n, _)| *n == cfg.me)
            .map(|(_, a)| a.clone())
            .unwrap_or_default();
        let mut members = Members::new(
            &cfg.me,
            &addr,
            &cfg.build,
            incarnation,
            cfg.config_peers.iter().map(|(n, _)| n.clone()).collect(),
            cfg.timings,
        );
        let view = Arc::new(members.view());
        Arc::new(Peers {
            me: cfg.me,
            build: cfg.build,
            incarnation,
            config: cfg.config_peers,
            scheme,
            timings: cfg.timings,
            store: cfg.store,
            drained: cfg.drained,
            members: Mutex::new(members),
            view: RwLock::new(view),
            wake: tokio::sync::Notify::new(),
            client,
            counters,
            seams: Seams::default(),
            first_round_done: AtomicBool::new(false),
            first_round: tokio::sync::Notify::new(),
        })
    }

    /// Runs `change` on the member map and installs the view it leaves; the
    /// view hook, when set, sees each view that differs from the last.
    fn mutate<R>(&self, change: impl FnOnce(&mut Members) -> R) -> R {
        let (result, view, changed) = {
            let mut members = self.members.lock().expect("member map");
            members.set_wall(self.wall_ms(), self.now_ms());
            let result = change(&mut members);
            let view = Arc::new(members.view());
            let mut installed = self.view.write().expect("view");
            let names = |shown: &View| -> Vec<(String, String, String)> {
                shown
                    .asked
                    .iter()
                    .map(|a| (a.name.clone(), a.addr.clone(), a.build.clone()))
                    .collect()
            };
            let changed = installed.version != view.version
                || installed.accepted != view.accepted
                || installed.floor_ms != view.floor_ms
                || names(&installed) != names(&view);
            if changed {
                *installed = Arc::clone(&view);
            }
            (result, view, changed)
        };
        if changed {
            let hook = self.seams.on_view.lock().expect("hook").clone();
            if let Some(hook) = hook {
                hook(&view);
            }
        }
        result
    }

    /// Now, on the clock that every age of a member is measured on: a
    /// correction of the system time does not move it. It is the `now_ms`
    /// of each method of the map and of a [`View`].
    pub fn now_ms(&self) -> i64 {
        steady_ms().saturating_add(self.seams.steady_ahead_ms.load(Ordering::SeqCst))
    }

    /// The wall clock, for the times other servers compare with stamps.
    fn wall_ms(&self) -> i64 {
        wall_ms().saturating_add(self.seams.wall_step_ms.load(Ordering::SeqCst))
    }

    fn base(&self, addr: &str) -> String {
        format!("{}://{addr}", self.scheme)
    }

    /// Calls every target every `pull_every`, then ticks the map; a leave
    /// wakes it at once. Once this server is `left` it calls every member
    /// one last time, then no more.
    pub fn spawn_pull(self: &Arc<Self>) -> JoinHandle<()> {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(me.timings.pull_every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    () = me.wake.notified() => {}
                }
                me.round().await;
                if !me.first_round_done.swap(true, Ordering::SeqCst) {
                    me.first_round.notify_waiters();
                }
            }
        })
    }

    /// One period: the calls, then the tick.
    async fn round(&self) {
        let calling =
            self.own().state != State::Left && !self.seams.pulls_off.load(Ordering::SeqCst);
        if calling {
            let targets = self
                .members
                .lock()
                .expect("member map")
                .targets(&self.config);
            futures::future::join_all(targets.iter().map(|(n, a)| self.call(n, a))).await;
        }
        // The writer is read before the store: a row it settles between the
        // two reads is in the store's newest stamp.
        let drained = (self.drained)();
        let newest = self.store.as_ref().and_then(|s| s.newest_ms());
        let now = self.now_ms();
        let became_left = self.mutate(|members| {
            let was = members.own().state;
            members.tick(now, newest, drained);
            was != State::Left && members.own().state == State::Left
        });
        if became_left {
            self.send_to_members("").await;
        }
    }

    /// The map, sent to every other member but `except`, at once.
    async fn send_to_members(&self, except: &str) {
        let targets = self
            .members
            .lock()
            .expect("member map")
            .fan_out_targets(except);
        futures::future::join_all(targets.iter().map(|(n, a)| self.call(n, a))).await;
    }

    /// One membership call to `name` at `addr`, its reply merged and kept
    /// as `name`'s summary.
    async fn call(&self, name: &str, addr: &str) {
        if self.seams.blocked.lock().expect("seam").contains(name) {
            return;
        }
        let body = {
            let members = self.members.lock().expect("member map");
            let call = CallBody {
                from: self.me.clone(),
                members: members.entries(),
            };
            Bytes::from(crate::wire::gzip(
                &serde_json::to_vec(&call).expect("a call serialises"),
            ))
        };
        let uri = format!("{}{MEMBERS_PATH}", self.base(addr));
        let sent = body.len() as u64;
        let exchange = async {
            let req = http::Request::post(uri)
                .header(http::header::CONTENT_ENCODING, "gzip")
                .body(Full::new(body))
                .map_err(|_| MembersFailure::Result(CallResult::Error))?;
            let resp = self
                .client
                .request(req)
                .await
                .map_err(|_| MembersFailure::Result(CallResult::Error))?;
            self.counters.bytes_sent.fetch_add(sent, Ordering::Relaxed);
            match resp.status().as_u16() {
                200 => {}
                503 => return Err(MembersFailure::Result(CallResult::Busy)),
                _ => return Err(MembersFailure::Result(CallResult::Error)),
            }
            let zipped = Limited::new(resp.into_body(), MEMBERS_MAX_BYTES as usize)
                .collect()
                .await
                .map_err(|_| MembersFailure::Result(CallResult::Error))?
                .to_bytes();
            self.counters
                .bytes_received
                .fetch_add(zipped.len() as u64, Ordering::Relaxed);
            let raw = crate::wire::gunzip(&zipped, MEMBERS_MAX_BYTES)
                .map_err(|_| MembersFailure::Result(CallResult::Error))?;
            serde_json::from_slice::<Reply>(&raw)
                .map_err(|_| MembersFailure::Result(CallResult::Error))
        };
        let result = match tokio::time::timeout(self.timings.call_timeout, exchange).await {
            Err(_) => CallResult::Timeout,
            Ok(Err(MembersFailure::Result(result))) => result,
            Ok(Ok(reply)) => {
                let now = self.now_ms();
                if self.seams.frozen.load(Ordering::SeqCst) {
                    self.mutate(|m| m.record_reply(&reply, now));
                } else {
                    self.mutate(|m| m.observe_reply(&reply, now));
                }
                CallResult::Ok
            }
        };
        self.count(name, Call::Members, result);
    }

    fn count(&self, name: &str, call: Call, result: CallResult) {
        self.counters.of(name)[call as usize][result as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Issue #946: this server's name.
    pub fn me(&self) -> &str {
        &self.me
    }

    /// Issue #946: returns once the first [`Peers::round`] has returned,
    /// each of its calls answered or past its timeout.
    pub async fn wait_first_round(&self) {
        let notified = self.first_round.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.first_round_done.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }

    /// The current view of the member map.
    pub fn view(&self) -> Arc<View> {
        Arc::clone(&self.view.read().expect("view"))
    }

    /// The view one request carries: [`Peers::view`], after which the test
    /// hook set by [`Peers::on_request_view`] runs.
    pub fn request_view(&self) -> Arc<View> {
        let view = self.view();
        let hook = self.seams.on_request_view.lock().expect("hook").clone();
        if let Some(hook) = hook {
            hook();
        }
        view
    }

    /// `/ready`'s membership rows: `None` when accepted.
    pub fn ready_reason(&self, now_ms: i64) -> Option<String> {
        self.members
            .lock()
            .expect("member map")
            .ready_reason(now_ms)
    }

    /// This server's own entry.
    pub fn own(&self) -> Entry {
        self.members.lock().expect("member map").own().clone()
    }

    /// The entry held for `name`.
    pub fn member(&self, name: &str) -> Option<Entry> {
        self.members
            .lock()
            .expect("member map")
            .entry(name)
            .cloned()
    }

    /// When `name`'s last call answered `200`, `i64::MIN` before the first.
    pub fn last_ok_ms(&self, name: &str) -> i64 {
        self.members.lock().expect("member map").last_ok_ms(name)
    }

    /// `POST /peer/v1/members`: the gzipped call merged, sent on to every
    /// other member when the map changed, and answered with the gzipped
    /// reply; `Err` is the status.
    pub async fn handle_call(&self, body: &[u8]) -> Result<Vec<u8>, u16> {
        let raw = crate::wire::gunzip(body, MEMBERS_MAX_BYTES).map_err(|failure| -> u16 {
            if failure == crate::wire::PAST_LIMIT {
                413
            } else {
                400
            }
        })?;
        let call: CallBody = serde_json::from_slice(&raw).map_err(|_| 400u16)?;
        if self.seams.keep_received.load(Ordering::SeqCst) {
            self.seams.received.lock().expect("seam").push((
                call.from.clone(),
                call.members.iter().map(|e| e.name.clone()).collect(),
            ));
        }
        let now = self.now_ms();
        let (members, changed) = if self.seams.frozen.load(Ordering::SeqCst) {
            (self.members.lock().expect("member map").entries(), false)
        } else {
            self.mutate(|m| m.on_call(&call.from, &call.members, now))
        };
        if changed {
            self.send_to_members(&call.from).await;
        }
        if self
            .seams
            .drop_replies
            .lock()
            .expect("seam")
            .contains(&call.from)
        {
            return Err(503);
        }
        let reply = {
            let own = self.members.lock().expect("member map");
            Reply {
                name: self.me.clone(),
                build: self.build.clone(),
                incarnation: self.incarnation,
                version: own.version(),
                accepted: own.accepted(),
                store_from_ms: self.store.as_ref().map_or(0, |s| s.store_from_ms()),
                unheard: own.unheard(now),
                members,
            }
        };
        Ok(crate::wire::gzip(
            &serde_json::to_vec(&reply).expect("a reply serialises"),
        ))
    }

    /// `POST /peer/v1/members/leave`: this server begins leaving.
    pub fn handle_leave(&self) -> LeaveAnswer {
        let now = self.now_ms();
        match self.mutate(|m| m.begin_leave(now)) {
            Ok(_) => {
                self.wake.notify_one();
                LeaveAnswer {
                    status: 202,
                    body: serde_json::json!({ "state": "leaving" }),
                }
            }
            Err(crate::members::AlreadyLeft) => LeaveAnswer {
                status: 409,
                body: serde_json::json!({ "state": "left" }),
            },
        }
    }

    /// `POST /admin/api/v1/cluster/leave`: `name`, defaulting to this
    /// server. Another member that answered within `suspect_ms` is asked to
    /// leave; one silent longer is removed, and must already be stopped.
    pub async fn leave(&self, name: Option<&str>) -> LeaveAnswer {
        let name = match name {
            None => return self.handle_leave(),
            Some(n) if n == self.me => return self.handle_leave(),
            Some(n) => n,
        };
        let now = self.now_ms();
        match self.mutate(|m| m.remove_stopped(name, now)) {
            Ok(()) => {
                self.send_to_members("").await;
                LeaveAnswer {
                    status: 202,
                    body: serde_json::json!({
                        "name": name,
                        "state": "left",
                        "message": format!("removed; {name} must already be stopped"),
                    }),
                }
            }
            Err(Removal::Unknown) => LeaveAnswer {
                status: 404,
                body: serde_json::json!({ "error": format!("{name} is not a member") }),
            },
            Err(Removal::Answering { retry_at_ms }) => {
                let addr = self.member(name).map(|e| e.addr).unwrap_or_default();
                let asked = async {
                    let req = http::Request::post(format!("{}{LEAVE_PATH}", self.base(&addr)))
                        .body(Full::new(Bytes::new()))
                        .ok()?;
                    let resp = self.client.request(req).await.ok()?;
                    let status = resp.status().as_u16();
                    let zipped = Limited::new(resp.into_body(), MEMBERS_MAX_BYTES as usize)
                        .collect()
                        .await
                        .ok()?
                        .to_bytes();
                    let raw = crate::wire::gunzip(&zipped, MEMBERS_MAX_BYTES).ok()?;
                    let body: serde_json::Value = serde_json::from_slice(&raw).ok()?;
                    Some((status, body))
                };
                let answered = tokio::time::timeout(self.timings.call_timeout, asked)
                    .await
                    .ok()
                    .flatten();
                // Asked to leave: `202` with its gzipped `{"state":"leaving"}`.
                if answered
                    .is_some_and(|(status, body)| status == 202 && body["state"] == "leaving")
                {
                    LeaveAnswer {
                        status: 202,
                        body: serde_json::json!({ "name": name, "state": "leaving" }),
                    }
                } else {
                    LeaveAnswer {
                        status: 409,
                        body: serde_json::json!({
                            "error": format!(
                                "{name} did not answer; if it is stopped, retry after {retry_at_ms}"
                            ),
                        }),
                    }
                }
            }
        }
    }

    /// `GET /admin/api/v1/cluster`'s body.
    pub fn cluster(&self, now_ms: i64) -> serde_json::Value {
        let known = self.members.lock().expect("member map");
        let members: Vec<serde_json::Value> = known
            .entries()
            .into_iter()
            .map(|entry| {
                let last_ok = known.last_ok_ms(&entry.name);
                let reachable = entry.name == self.me
                    || now_ms.saturating_sub(last_ok) <= self.timings.ready_age_ms;
                let mut value = serde_json::to_value(&entry).expect("an entry serialises");
                value["reachable"] = serde_json::json!(reachable);
                value["last_ok_ms"] = if last_ok == i64::MIN {
                    serde_json::Value::Null
                } else {
                    serde_json::json!(known.wall(last_ok))
                };
                value
            })
            .collect();
        serde_json::json!({
            "self": self.me,
            "state": known.own().state.label(),
            "accepted": known.accepted(),
            "ready_reason": known.ready_reason(now_ms),
            "version": known.version(),
            "store_from_ms": self.store.as_ref().map(|s| s.store_from_ms()),
            "members": members,
        })
    }

    /// The members by state, for `pulsus_cluster_members{state}`.
    pub fn member_counts(&self) -> [(State, u64); 3] {
        let members = self.members.lock().expect("member map");
        let count_in = |state: State| {
            members
                .entries()
                .iter()
                .filter(|e| e.state == state)
                .count() as u64
        };
        [
            (State::Active, count_in(State::Active)),
            (State::Leaving, count_in(State::Leaving)),
            (State::Left, count_in(State::Left)),
        ]
    }

    /// Every other name this server counts calls to.
    pub fn names(&self) -> Vec<String> {
        let mut names = self.members.lock().expect("member map").names();
        names.extend(
            self.counters
                .calls
                .lock()
                .expect("call counters")
                .keys()
                .cloned(),
        );
        names.sort();
        names.dedup();
        names
    }

    /// One samples call per member `view` asks, all sent at once, each
    /// answer read to at most `limit` bytes and gunzipped. Each future
    /// yields its member's index in `view.asked`. Nothing is recorded: the
    /// caller records each call's result with [`Peers::record`]. Each call
    /// carries `expiry_ms`, when this server stops waiting for the answers.
    pub fn samples(
        &self,
        view: &View,
        body: Bytes,
        limit: u64,
        expiry_ms: i64,
    ) -> FuturesUnordered<BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)>> {
        view.asked
            .iter()
            .enumerate()
            .map(|(i, asked)| {
                let client = self.client.clone();
                let counters = Arc::clone(&self.counters);
                let uri = format!("{}{SAMPLES_PATH}", self.base(&asked.addr));
                let body = body.clone();
                let call: BoxFuture<'static, (usize, Result<Bytes, PeerFailure>)> =
                    Box::pin(async move {
                        let started = Instant::now();
                        let answer = async {
                            let sent = body.len() as u64;
                            let req = http::Request::post(uri)
                                .header(http::header::CONTENT_ENCODING, "gzip")
                                .header(EXPIRY_HEADER, expiry_ms)
                                .body(Full::new(pulsus_meter::lent(body)))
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
                                status => return Err(PeerFailure::Status(status)),
                            }
                            // An answer past the limit is over it, zipped or
                            // not; only a failed read is a transport failure.
                            let zipped = received(resp, limit as usize).await?;
                            counters
                                .bytes_received
                                .fetch_add(zipped.len() as u64, Ordering::Relaxed);
                            let raw = crate::wire::gunzip(&zipped, limit).map_err(|failure| {
                                if failure == crate::wire::PAST_LIMIT {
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

    /// Counts one samples call to the member `view.asked[i]` with `result`.
    pub fn record(&self, view: &View, i: usize, result: CallResult) {
        if let Some(asked) = view.asked.get(i) {
            self.count(&asked.name, Call::Samples, result);
        }
    }

    /// One cache call per index of `ready` in `view.asked`, all sent at
    /// once. Each future yields its member's index and, on `200`, the
    /// unzipped entry with the [`Hold`] of its bytes; `404` is `None`. Every
    /// buffer is taken from `reserve` before it is allocated: the zipped
    /// body (its `content-length`, refused or absent: over the limit), then
    /// what [`crate::wire::gunzip_reserved`] takes. Nothing is recorded: the
    /// caller records each call with [`Peers::record_cache`].
    #[allow(clippy::type_complexity)]
    pub fn cache(
        &self,
        view: &View,
        body: Bytes,
        reserve: Arc<Reserve>,
        ready: &[usize],
    ) -> FuturesUnordered<BoxFuture<'static, (usize, Result<Option<(Vec<u8>, Hold)>, PeerFailure>)>>
    {
        ready
            .iter()
            .filter_map(|&i| view.asked.get(i).map(|o| (i, o)))
            .map(|(i, asked)| {
                let client = self.client.clone();
                let counters = Arc::clone(&self.counters);
                let uri = format!("{}{CACHE_PATH}", self.base(&asked.addr));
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
                            .body(Full::new(pulsus_meter::lent(body)))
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
                            status => return Err(PeerFailure::Status(status)),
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
                        let zipped = received(resp, cap).await?;
                        counters
                            .bytes_received
                            .fetch_add(zipped.len() as u64, Ordering::Relaxed);
                        let unzipped =
                            crate::wire::gunzip_reserved(&zipped, &reserve).map_err(|failure| {
                                if failure == crate::wire::PAST_LIMIT {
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

    /// Counts one cache call to the member `view.asked[i]` with `result`.
    pub fn record_cache(&self, view: &View, i: usize, result: CallResult) {
        if let Some(asked) = view.asked.get(i) {
            self.count(&asked.name, Call::Cache, result);
        }
    }

    /// Issue #946: one label cache call to the member `view.asked[i]`,
    /// ended after `timeout`. On `200` the answer, read to at most `limit`
    /// bytes, is returned as it came, zipped. Nothing is recorded: the
    /// caller records the call with [`Peers::record_labels`].
    pub async fn labels(
        &self,
        view: &View,
        i: usize,
        body: Bytes,
        limit: u64,
        timeout: Duration,
    ) -> Result<Bytes, CallResult> {
        let asked = view.asked.get(i).ok_or(CallResult::Error)?;
        let started = Instant::now();
        let call = async {
            let sent = body.len() as u64;
            let req = http::Request::post(format!("{}{LABELS_PATH}", self.base(&asked.addr)))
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
                .map_err(|failure| {
                    if failure
                        .downcast_ref::<http_body_util::LengthLimitError>()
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

    /// Counts one label cache call to the member `view.asked[i]` with
    /// `result`.
    pub fn record_labels(&self, view: &View, i: usize, result: CallResult) {
        if let Some(asked) = view.asked.get(i) {
            self.count(&asked.name, Call::Labels, result);
        }
    }

    /// `pulsus_peer_calls_total{peer, call, result}`.
    pub fn calls_total(&self, peer: &str, call: Call, result: CallResult) -> u64 {
        self.counters
            .calls
            .lock()
            .expect("call counters")
            .get(peer)
            .map_or(0, |c| {
                c[call as usize][result as usize].load(Ordering::Relaxed)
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

    // -- test seams ---------------------------------------------------------

    /// TEST SEAM: runs `change` on the member map, then installs the new view.
    #[doc(hidden)]
    pub fn with_members<R>(&self, change: impl FnOnce(&mut Members) -> R) -> Option<R> {
        Some(self.mutate(change))
    }

    /// TEST SEAM: no membership call goes to `name`.
    #[doc(hidden)]
    pub fn block_outbound(&self, name: &str) {
        self.seams
            .blocked
            .lock()
            .expect("seam")
            .insert(name.to_string());
    }

    /// TEST SEAM: ends [`Peers::block_outbound`].
    #[doc(hidden)]
    pub fn unblock_outbound(&self, name: &str) {
        self.seams.blocked.lock().expect("seam").remove(name);
    }

    /// TEST SEAM: `false` stops this server's own periodic calls.
    #[doc(hidden)]
    pub fn pulls(&self, on: bool) {
        self.seams.pulls_off.store(!on, Ordering::SeqCst);
    }

    /// TEST SEAM: `true` stops merging.
    #[doc(hidden)]
    pub fn freeze_map(&self, on: bool) {
        self.seams.frozen.store(on, Ordering::SeqCst);
    }

    /// TEST SEAM: a call from `name` is merged, and its reply dropped.
    #[doc(hidden)]
    pub fn drop_replies_to(&self, name: &str, on: bool) {
        let mut set = self.seams.drop_replies.lock().expect("seam");
        if on {
            set.insert(name.to_string());
        } else {
            set.remove(name);
        }
    }

    /// TEST SEAM: the wall clock is set forward by `step_ms`, or back.
    #[doc(hidden)]
    pub fn step_wall(&self, step_ms: i64) {
        self.seams.wall_step_ms.store(step_ms, Ordering::SeqCst);
    }

    /// TEST SEAM: this process started `ms` before the system clock was set
    /// back by as much, or forward when negative. Call before the first call.
    #[doc(hidden)]
    pub fn steady_ahead(&self, ms: i64) {
        self.seams.steady_ahead_ms.store(ms, Ordering::SeqCst);
    }

    /// TEST SEAM: `hook` is called with every new view.
    #[doc(hidden)]
    pub fn on_view(&self, hook: Arc<dyn Fn(&View) + Send + Sync>) {
        *self.seams.on_view.lock().expect("seam") = Some(hook);
    }

    /// TEST SEAM: `hook` runs right after a request takes its view.
    #[doc(hidden)]
    pub fn on_request_view(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.seams.on_request_view.lock().expect("seam") = Some(hook);
    }

    /// TEST SEAM: per call received since the first read, its `from` and
    /// the names in its map. The first read starts the record.
    #[doc(hidden)]
    pub fn received(&self) -> Vec<(String, Vec<String>)> {
        self.seams.keep_received.store(true, Ordering::SeqCst);
        self.seams.received.lock().expect("seam").clone()
    }

    /// TEST SEAM: marks `name` `left` at once.
    #[doc(hidden)]
    pub fn force_left(&self, name: &str) {
        let now = self.now_ms();
        self.mutate(|m| m.force_left(name, now));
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

    /// `bytes` of the allowance and the pool, released when the
    /// returned [`Hold`] is dropped.
    pub fn take(&self, bytes: u64) -> Option<Hold> {
        let before = self
            .mine
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |m| {
                m.checked_add(bytes).filter(|t| *t <= self.allowance)
            })
            .ok()?;
        let pooled = self
            .pool
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |p| {
                p.checked_add(bytes).filter(|t| *t <= self.cap)
            });
        if pooled.is_err() {
            self.mine.fetch_sub(bytes, Ordering::SeqCst);
            return None;
        }
        self.peak.fetch_max(before + bytes, Ordering::SeqCst);
        Some(Hold {
            pool: Arc::clone(&self.pool),
            mine: Arc::clone(&self.mine),
            bytes,
        })
    }
}

/// Bytes taken from a [`Reserve`], given back when dropped.
pub struct Hold {
    pool: Arc<AtomicU64>,
    mine: Arc<AtomicU64>,
    bytes: u64,
}

impl Hold {
    /// The bytes held.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.pool.fetch_sub(self.bytes, Ordering::SeqCst);
        self.mine.fetch_sub(self.bytes, Ordering::SeqCst);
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
    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()>;
}

/// Tokio's time, in production.
pub struct TokioClock;

impl PeerClock for TokioClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
            until,
        )))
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

    /// Moves the clock by `step` and wakes each sleeper whose time has come.
    pub fn advance(&self, step: Duration) {
        let mut state = self.state.lock().expect("clock");
        state.now += step;
        let now = state.now;
        let (due, waiting): (Vec<_>, Vec<_>) =
            state.sleepers.drain(..).partition(|(t, _)| *t <= now);
        state.sleepers = waiting;
        drop(state);
        for (_, tx) in due {
            let _ = tx.send(());
        }
    }
}

impl PeerClock for ManualClock {
    fn now(&self) -> Instant {
        self.state.lock().expect("clock").now
    }

    fn sleep_until(&self, deadline: Instant) -> BoxFuture<'static, ()> {
        let mut state = self.state.lock().expect("clock");
        state.deadlines.push(deadline);
        if deadline <= state.now {
            return Box::pin(std::future::ready(()));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        state.sleepers.push((deadline, tx));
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
    /// peers of a server `a` with a view that asks it as `b`.
    async fn answering(status: &str, headers: &str, body: Vec<u8>) -> (Arc<Peers>, View) {
        let stated = Some(body.len());
        answering_part(status, headers, body, stated).await
    }

    /// [`answering`], which says that its answer has `stated` bytes. Unless
    /// that is the length of `body`, the answer stays open after it.
    async fn answering_part(
        status: &str,
        headers: &str,
        body: Vec<u8>,
        stated: Option<usize>,
    ) -> (Arc<Peers>, View) {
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
                        let mut resp = http::Response::builder().status(code);
                        if let Some(stated) = stated {
                            resp = resp.header(http::header::CONTENT_LENGTH, stated);
                        }
                        for (k, v) in &extra {
                            resp = resp.header(k.as_str(), v.as_str());
                        }
                        use futures::StreamExt;
                        let open = usize::from(stated != Some(body.len()));
                        let sent = Ok::<_, std::convert::Infallible>(http_body::Frame::data(
                            Bytes::from(body),
                        ));
                        let rest = futures::stream::pending().take(open);
                        let parts = futures::stream::iter([sent]).chain(rest);
                        let body = http_body_util::StreamBody::new(parts);
                        Ok::<http::Response<_>, std::convert::Infallible>(
                            resp.body(body).expect("a response"),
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
        let peers = Peers::new(PeerConfig::new(
            "a",
            vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), addr.to_string()),
            ],
            None,
            "test",
        ));
        (peers, View::fixed("test", &[("b", &addr.to_string())]))
    }

    /// The one call's outcome, asking with `limit`.
    async fn call((peers, view): &(Arc<Peers>, View), limit: u64) -> Result<Bytes, PeerFailure> {
        use futures::StreamExt;
        let mut calls = peers.samples(
            view,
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
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let noise: Vec<u8> = (0..65_536)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        assert!(
            crate::wire::gzip(&noise).len() > 4_096,
            "the zipped answer is past it"
        );
        let peers = answering("200 OK", "", crate::wire::gzip(&noise)).await;
        let result = call(&peers, 4_096).await;
        assert_eq!(
            result.err(),
            Some(PeerFailure::OverLimit { would_hold: None }),
            "zipped"
        );
        // Unzipped: 1 MiB of zeros zips small.
        let zipped = crate::wire::gzip(&vec![0u8; 1 << 20]);
        assert!(zipped.len() < 4_096, "the zipped answer fits");
        let peers = answering("200 OK", "", zipped).await;
        let refused = call(&peers, 4_096).await;
        assert_eq!(
            refused.err(),
            Some(PeerFailure::OverLimit { would_hold: None }),
            "unzipped"
        );
    }

    /// Issue #990: what another server is sent and answers is freed for whom
    /// it was allocated: the question for the request, the answer for the
    /// connection, by either way to ask.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_question_and_its_answer_leave_nothing_on_the_count() {
        use futures::StreamExt;
        const MANY: usize = 4 << 20;
        let mut state = 1_u32;
        let mut noise = || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        };
        let noise: Vec<u8> = (0..MANY).map(|_| noise()).collect();
        for (asked, answered) in [(noise.clone(), b"few".to_vec()), (Vec::new(), noise)] {
            for by_cache in [false, true] {
                let whole = answered.len();
                let (peers, view) = answering("200 OK", "", crate::wire::gzip(&answered)).await;
                let meter = pulsus_meter::Meter::default();
                let asks = pulsus_meter::within(&meter, || asked.clone());
                let (asked_peers, asked_view) = (Arc::clone(&peers), view.clone());
                let answer = pulsus_meter::Metered::new(Arc::clone(&meter), async move {
                    let (peers, view, asks) = (asked_peers, asked_view, Bytes::from(asks));
                    if by_cache {
                        let pool = Arc::new(AtomicU64::new(0));
                        let reserve = Arc::new(Reserve::new(pool, u64::MAX, u64::MAX));
                        let mut calls = peers.cache(&view, asks, reserve, &[0]);
                        let answer = calls.next().await.expect("one call").1;
                        answer.expect("an answer").expect("an entry").0.len()
                    } else {
                        let mut calls = peers.samples(&view, asks, u64::MAX, wall_ms() + 5_000);
                        let answer = calls.next().await.expect("one call").1;
                        answer.expect("an answer").len()
                    }
                });
                assert_eq!(answer.await, whole);
                let left = async {
                    while meter.signed().unsigned_abs() > 64 << 10 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                let left = tokio::time::timeout(Duration::from_secs(2), left).await;
                assert!(left.is_ok(), "{by_cache} {whole}: {}", meter.signed());
            }
        }
    }

    /// Issue #990: an answer is the request's as it arrives, before its last
    /// part is in, so the check sees who holds it; and a request that ends
    /// there leaves nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_counts_before_its_last_part_is_in() {
        use futures::StreamExt;
        const SENT: usize = 4 << 20;
        for by_cache in [false, true] {
            // Samples may come without a length: then nothing but what has
            // arrived can be counted. A cache entry always states it.
            let stated = by_cache.then_some(SENT + 1);
            let (peers, view) = answering_part("200 OK", "", vec![7; SENT], stated).await;
            let received = Arc::clone(&peers);
            let meter = pulsus_meter::Meter::default();
            let asks = pulsus_meter::Metered::new(Arc::clone(&meter), async move {
                if by_cache {
                    let reserve = Reserve::new(Arc::default(), u64::MAX, u64::MAX);
                    let mut calls = peers.cache(&view, Bytes::new(), Arc::new(reserve), &[0]);
                    calls.next().await.is_some()
                } else {
                    let mut calls = peers.samples(&view, Bytes::new(), u64::MAX, wall_ms() + 5_000);
                    calls.next().await.is_some()
                }
            });
            let early = tokio::time::timeout(Duration::from_millis(500), asks);
            let mut early = std::pin::pin!(early);
            let mut most = 0;
            let ended = std::future::poll_fn(|context| {
                let ended = early.as_mut().poll(context);
                most = most.max(meter.bytes());
                ended
            });
            assert!(ended.await.is_err(), "the last part never comes");
            assert!(most >= SENT as u64, "{by_cache}: {most}");
            drop(received);
        }
    }

    /// **Review round 2**: a `413` carrying what the asking server would
    /// have held passes it on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refusal_carries_what_the_asker_would_hold() {
        let header = format!("{WOULD_HOLD_HEADER}: 38400\r\n");
        let peers = answering("413 Payload Too Large", &header, Vec::new()).await;
        let refused = call(&peers, 1 << 20).await;
        assert_eq!(
            refused.err(),
            Some(PeerFailure::OverLimit {
                would_hold: Some(38_400)
            })
        );
    }

    /// **P5 (issue #946, addendum 3).** The label loop's wait resolves once
    /// the first round has returned: its one call goes to a member that
    /// never answers, so not before the call's timeout, and within it and
    /// 100 ms.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_label_loop_waits_for_the_first_round() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        // Accepts and never answers.
        let held = tokio::spawn(async move {
            let mut socks = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                socks.push(sock);
            }
        });
        let mut cfg = PeerConfig::new(
            "a",
            vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), addr),
            ],
            None,
            "test",
        );
        cfg.timings = Timings::for_tests();
        let call_timeout = cfg.timings.call_timeout;
        let peers = Peers::new(cfg);
        let started = Instant::now();
        let pull = peers.spawn_pull();
        peers.wait_first_round().await;
        let took = started.elapsed();
        pull.abort();
        held.abort();
        assert!(
            took >= call_timeout,
            "resolved after {took:?}, before the round's {call_timeout:?} call ended"
        );
        assert!(
            took <= call_timeout + Duration::from_millis(100),
            "resolved after {took:?}, past the round"
        );
    }

    /// Every call to another server, membership, samples and read cache, carries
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
        let peers = Peers::new(PeerConfig::new(
            "a",
            vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), addr.to_string()),
            ],
            None,
            "test",
        ));
        let view = View::fixed("test", &[("b", &addr.to_string())]);
        peers.call("b", &addr.to_string()).await;
        let _ = peers
            .samples(&view, Bytes::from(crate::wire::gzip(b"ask")), 1 << 20, 0)
            .next()
            .await;
        let reserve = Arc::new(Reserve::new(
            Arc::new(AtomicU64::new(0)),
            u64::MAX,
            u64::MAX,
        ));
        let _ = peers
            .cache(&view, Bytes::from(crate::wire::gzip(b"ask")), reserve, &[0])
            .next()
            .await;
        let seen = seen.lock().expect("the log").clone();
        let paths: Vec<&str> = seen.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(paths, [MEMBERS_PATH, SAMPLES_PATH, CACHE_PATH], "the calls");
        for (path, names) in &seen {
            assert!(
                !names.iter().any(|n| n.contains("secret")),
                "{path} carried a secret header: {names:?}"
            );
        }
    }
}
