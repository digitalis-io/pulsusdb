//! Issue #917: where this server answers the other members, on
//! `PULSUS_PEER_LISTEN`: the member map (issue #948), the samples its
//! recent store holds for a PromQL query, the points its read cache
//! keeps for a range query, and (issue #946) its label cache.

use std::cell::RefCell;
use std::sync::{Arc, OnceLock};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use http_body_util::{BodyExt, Limited};
use pulsus_read::LabelCache;
use pulsus_read::metrics::read_cache::ReadCache;
use pulsus_recent::peer::{
    CACHE_PATH, EXPIRY_ALLOWANCE, EXPIRY_HEADER, LABELS_PATH, LEAVE_PATH, MEMBERS_MAX_BYTES,
    MEMBERS_PATH, Peers, SAMPLES_PATH, ServedResult,
};
use pulsus_recent::promql::{Gathered, PromqlStore};
use pulsus_recent::wire;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::serve::ServeError;
use pulsus_read::metrics::promql_recent::PEER_DEADLINE;

/// What the listener answers from.
#[derive(Clone)]
pub(crate) struct PeerState {
    pub store: Arc<PromqlStore>,
    pub peers: Arc<Peers>,
    /// `PULSUS_PEER_MAX_CONCURRENT`.
    pub slots: Arc<Semaphore>,
    /// This server's `PULSUS_RECENT_REQUEST_LIMIT_BYTES`: the most a request
    /// body or an answer may hold.
    pub limit: u64,
    /// TEST SEAM: a samples or cache answer waits for it before it is
    /// built. `None` in production.
    #[doc(hidden)]
    pub hold: Option<Arc<tokio::sync::Notify>>,
    /// TEST SEAM (issue #917 b6): what the samples calls did. `None` as the
    /// server runs: it keeps nothing per call.
    #[doc(hidden)]
    pub probe: Option<Arc<PeerProbe>>,
    /// Issue #917 stage 3: the read cache a cache call is answered from,
    /// set once the reconnect loop builds it.
    pub read_cache: Arc<OnceLock<Arc<ReadCache>>>,
    /// Issue #946: the label cache a labels call is answered from, set once
    /// the reconnect loop builds it.
    pub label_cache: Arc<OnceLock<Arc<LabelCache>>>,
}

/// The listener's state as the server runs it: `max_concurrent` answers at
/// once, `limit` bytes, no test seam.
pub(crate) fn listener_state(
    store: &Arc<PromqlStore>,
    peers: &Arc<Peers>,
    max_concurrent: usize,
    limit: u64,
    read_cache: &Arc<OnceLock<Arc<ReadCache>>>,
    label_cache: &Arc<OnceLock<Arc<LabelCache>>>,
) -> PeerState {
    PeerState {
        store: Arc::clone(store),
        peers: Arc::clone(peers),
        slots: Arc::new(Semaphore::new(max_concurrent)),
        limit,
        hold: None,
        probe: None,
        read_cache: Arc::clone(read_cache),
        label_cache: Arc::clone(label_cache),
    }
}

/// TEST SEAM (issue #917 b6): counts of samples calls waiting for a slot
/// and held by [`PeerState::hold`], and each call's expiry as read.
#[doc(hidden)]
#[derive(Default)]
pub(crate) struct PeerProbe {
    pub waiting: std::sync::atomic::AtomicU64,
    pub held: std::sync::atomic::AtomicU64,
    pub expiries: std::sync::Mutex<Vec<Option<i64>>>,
}

/// The listener: one handler for its five calls, so none of them is a
/// route of the API's router. No call is authenticated: the servers rely
/// on their private network.
pub(crate) fn router(state: PeerState) -> axum::Router {
    axum::Router::new().fallback(dispatch).with_state(state)
}

/// `POST /peer/v1/members`, `POST /peer/v1/members/leave`,
/// `POST /peer/v1/promql/samples`, `POST /peer/v1/promql/cache`,
/// `POST /peer/v1/promql/labels`; anything
/// else is `404`.
async fn dispatch(State(state): State<PeerState>, req: Request) -> Response {
    let (method, path) = (req.method().clone(), req.uri().path().to_string());
    match (method, path.as_str()) {
        (axum::http::Method::POST, MEMBERS_PATH) => members(&state, req.into_body()).await,
        (axum::http::Method::POST, LEAVE_PATH) => {
            let answer = state.peers.handle_leave();
            let body = serde_json::to_vec(&answer.body).expect("a JSON value serialises");
            (
                StatusCode::from_u16(answer.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                [
                    (header::CONTENT_ENCODING, "gzip"),
                    (header::CONTENT_TYPE, "application/json"),
                ],
                wire::gzip(&body),
            )
                .into_response()
        }
        (axum::http::Method::POST, SAMPLES_PATH) => {
            let (parts, body) = req.into_parts();
            samples(state, parts.headers, body).await
        }
        (axum::http::Method::POST, CACHE_PATH) => cache(state, req.into_body()).await,
        (axum::http::Method::POST, LABELS_PATH) => labels(state, req.into_body()).await,
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Binds `addr` and serves [`router`] on it, over TLS when `tls` is set.
pub(crate) async fn bind_and_serve(
    addr: &str,
    tls: Option<Arc<rustls::ServerConfig>>,
    state: PeerState,
) -> Result<JoinHandle<()>, ServeError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| ServeError::Bind {
            addr: addr.to_string(),
            source,
        })?;
    Ok(serve_on(listener, tls, state))
}

/// Serves [`router`] on `listener`, already bound, over TLS when `tls` is
/// set.
pub(crate) fn serve_on(
    listener: TcpListener,
    tls: Option<Arc<rustls::ServerConfig>>,
    state: PeerState,
) -> JoinHandle<()> {
    let app = router(state);
    // The asking servers' calls run over HTTP/2: over TLS this listener
    // prefers `h2` in ALPN, and still offers HTTP/1.1.
    let tls = tls.map(|t| {
        let mut t = (*t).clone();
        t.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Arc::new(t)
    });
    tokio::spawn(async move {
        let served = match tls {
            Some(tls) => axum::serve(no_nagle_tls(listener, tls), app).await,
            None => axum::serve(no_nagle(listener), app).await,
        };
        if let Err(err) = served {
            tracing::error!(error = %err, "the peer listener exited with an error");
        }
    })
}

/// `listener`, every accepted connection without Nagle: an HTTP/2 answer is
/// written as several frames, and a held frame waits for the asking
/// server's delayed acknowledgement (about 40 ms).
fn no_nagle(
    listener: TcpListener,
) -> impl axum::serve::Listener<Io = tokio::net::TcpStream, Addr = std::net::SocketAddr> {
    use axum::serve::ListenerExt;
    listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    })
}

/// [`no_nagle`] over TLS.
fn no_nagle_tls(
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
) -> impl axum::serve::Listener<
    Io = tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    Addr = std::net::SocketAddr,
> {
    use axum::serve::ListenerExt;
    crate::tls::TlsListener::new(listener, tls).tap_io(|io| {
        let _ = io.get_ref().0.set_nodelay(true);
    })
}

fn gzipped(body: Vec<u8>) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_ENCODING, "gzip"),
            (header::CONTENT_TYPE, "application/octet-stream"),
        ],
        body,
    )
        .into_response()
}

/// Issue #948: the member map, merged and answered.
async fn members(state: &PeerState, body: Body) -> Response {
    let body = match Limited::new(body, MEMBERS_MAX_BYTES as usize)
        .collect()
        .await
    {
        Ok(c) => c.to_bytes(),
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    match state.peers.handle_call(&body).await {
        Ok(reply) => gzipped(reply),
        Err(status) => StatusCode::from_u16(status)
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
            .into_response(),
    }
}

/// A status and a JSON body.
pub(crate) fn json_answer(status: u16, body: serde_json::Value) -> Response {
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        axum::Json(body),
    )
        .into_response()
}

/// The thread's CPU time so far, in nanoseconds.
fn thread_cpu_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec for the call's duration.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    if rc != 0 {
        return 0;
    }
    (ts.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(ts.tv_nsec as u64)
}

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Counts a samples call waiting for a slot while it lives.
struct Waiting(Arc<PeerProbe>);

impl Waiting {
    fn new(probe: &Arc<PeerProbe>) -> Self {
        probe
            .waiting
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Waiting(Arc::clone(probe))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0
            .waiting
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Issue #917 b6: how long a samples call with `expiry_ms` waits for a
/// slot: until [`EXPIRY_ALLOWANCE`] before the asking server stops
/// waiting, and never past [`PEER_DEADLINE`].
fn slot_wait(expiry_ms: i64, now_ms: i64) -> std::time::Duration {
    let left = expiry_ms
        .saturating_sub(EXPIRY_ALLOWANCE.as_millis() as i64)
        .saturating_sub(now_ms)
        .max(0) as u64;
    std::time::Duration::from_millis(left).min(PEER_DEADLINE)
}

#[cfg(test)]
thread_local! {
    /// TEST SEAM: the wall clock a samples call's wait is taken from, on
    /// this thread; `None` reads the real one.
    static FIXED_WALL_MS: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
}

/// The wall clock, in unix milliseconds, a samples call's wait is taken
/// from.
fn listener_wall_ms() -> i64 {
    #[cfg(test)]
    if let Some(t) = FIXED_WALL_MS.with(std::cell::Cell::get) {
        return t;
    }
    wall_ms()
}

async fn samples(state: PeerState, headers: axum::http::HeaderMap, body: Body) -> Response {
    // A call carrying when the asking server stops waiting waits for a slot
    // until shortly before then; one without is refused at once.
    let expiry = headers
        .get(EXPIRY_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<i64>().ok());
    if let Some(probe) = &state.probe {
        probe.expiries.lock().expect("the probe").push(expiry);
    }
    let slot = match expiry.map(|e| slot_wait(e, listener_wall_ms())) {
        Some(wait) if !wait.is_zero() => {
            let _waiting = state.probe.as_ref().map(Waiting::new);
            tokio::time::timeout(wait, Arc::clone(&state.slots).acquire_owned())
                .await
                .ok()
                .and_then(Result::ok)
        }
        _ => Arc::clone(&state.slots).try_acquire_owned().ok(),
    };
    let Some(permit) = slot else {
        state.peers.served(ServedResult::Busy);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let body = match Limited::new(body, state.limit as usize).collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => {
            state.peers.served(ServedResult::OverLimit);
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
    };
    if let Some(hold) = &state.hold {
        if let Some(probe) = &state.probe {
            probe.held.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        hold.notified().await;
    }
    let st = state.clone();
    let built = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let cpu = thread_cpu_ns();
        let built = answer(&st, &body);
        st.peers
            .serve_cpu()
            .observe(thread_cpu_ns().saturating_sub(cpu));
        built
    })
    .await;
    let (result, response) = match built {
        Ok(Ok((result, body))) => (result, gzipped(body)),
        Ok(Err((result, status, None))) => (result, status.into_response()),
        // A refusal for the size says what the asking server would have
        // held, so it can record a crossing of its own threshold.
        Ok(Err((result, status, Some(would_hold)))) => (
            result,
            (
                status,
                [(
                    pulsus_recent::peer::WOULD_HOLD_HEADER,
                    would_hold.to_string(),
                )],
            )
                .into_response(),
        ),
        Err(_) => (
            ServedResult::Error,
            StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        ),
    };
    state.peers.served(result);
    response
}

/// An answer, or a refusal with what the asking server would have held
/// when that was counted.
type Built = Result<(ServedResult, Vec<u8>), (ServedResult, StatusCode, Option<u64>)>;

/// Issue #917 stage 3: the points the read cache keeps under the ask's key,
/// when the asking server can use them; otherwise `404`.
async fn cache(state: PeerState, body: Body) -> Response {
    // A call that finds every slot taken waits for one up to the asking
    // server's deadline, past which it no longer waits for this answer.
    let slot = tokio::time::timeout(PEER_DEADLINE, Arc::clone(&state.slots).acquire_owned()).await;
    let Ok(Ok(permit)) = slot else {
        state.peers.served(ServedResult::Busy);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let body = match Limited::new(body, state.limit as usize).collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => {
            state.peers.served(ServedResult::OverLimit);
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
    };
    if let Some(hold) = &state.hold {
        hold.notified().await;
    }
    let st = state.clone();
    let built = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let cpu = thread_cpu_ns();
        let built = cache_answer(&st, &body);
        st.peers
            .serve_cpu()
            .observe(thread_cpu_ns().saturating_sub(cpu));
        built
    })
    .await;
    let (result, response) = match built {
        Ok(Ok((result, body))) => (result, gzipped(body)),
        Ok(Err((result, status))) => (result, status.into_response()),
        Err(_) => (
            ServedResult::Error,
            StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        ),
    };
    state.peers.served(result);
    response
}

/// Issue #946: this server's label cache, for each tenant of the request,
/// as the asking server can use it.
async fn labels(state: PeerState, body: Body) -> Response {
    // A call that finds every slot taken waits for one up to the peer
    // deadline.
    let slot = tokio::time::timeout(PEER_DEADLINE, Arc::clone(&state.slots).acquire_owned()).await;
    let Ok(Ok(permit)) = slot else {
        state.peers.served(ServedResult::Busy);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let body = match Limited::new(body, state.limit as usize).collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => {
            state.peers.served(ServedResult::OverLimit);
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
    };
    let (raw, req) = match labels_request(&state, &body) {
        Ok(asked) => asked,
        Err((result, status)) => {
            state.peers.served(result);
            return status.into_response();
        }
    };
    // A tenant the asker opened after this server's last pass gets a pass
    // of its own first, while the call holds its slot.
    if let Some(cache) = state.label_cache.get() {
        cache.pass_for_cold_askers(&req).await;
    }
    let st = state.clone();
    let built = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let cpu = thread_cpu_ns();
        let built = labels_answer(&st, &raw);
        st.peers
            .serve_cpu()
            .observe(thread_cpu_ns().saturating_sub(cpu));
        built
    })
    .await;
    let (result, response) = match built {
        Ok(Ok((result, body))) => (result, gzipped(body)),
        Ok(Err((result, status))) => (result, status.into_response()),
        Err(_) => (
            ServedResult::Error,
            StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        ),
    };
    state.peers.served(result);
    response
}

/// A labels call's request: unzipped and decoded, `400` when it does not
/// decode, `413` past this server's limit.
type LabelsRequest = (
    Vec<u8>,
    pulsus_read::metrics::promql_label_peer::LabelsRequest,
);

fn labels_request(
    state: &PeerState,
    body: &[u8],
) -> Result<LabelsRequest, (ServedResult, StatusCode)> {
    use pulsus_read::metrics::promql_label_peer::decode_request;
    let bad = (ServedResult::Error, StatusCode::BAD_REQUEST);
    let past = (ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE);
    let raw = wire::gunzip(body, state.limit)
        .map_err(|e| if e == wire::PAST_LIMIT { past } else { bad })?;
    let req = decode_request(&raw).map_err(|_| bad)?;
    Ok((raw, req))
}

/// One labels answer to the unzipped request `raw`, gzipped as it is
/// built; `404` while the label cache is not built.
fn labels_answer(state: &PeerState, raw: &[u8]) -> CacheBuilt {
    use pulsus_read::metrics::promql_label_peer::{Refusal, answer_labels};
    let bad = (ServedResult::Error, StatusCode::BAD_REQUEST);
    let past = (ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE);
    let Some(cache) = state.label_cache.get() else {
        return Err((ServedResult::Absent, StatusCode::NOT_FOUND));
    };
    let zipped = answer_labels(cache, raw, state.limit).map_err(|r| match r {
        Refusal::Malformed => bad,
        Refusal::OverLimit => past,
    })?;
    Ok((ServedResult::Ok, zipped))
}

/// A cache answer, or a refusal.
type CacheBuilt = Result<(ServedResult, Vec<u8>), (ServedResult, StatusCode)>;

/// One cache answer, gzipped: the ask decoded, then answered from the read
/// cache.
fn cache_answer(state: &PeerState, body: &[u8]) -> CacheBuilt {
    use pulsus_read::metrics::promql_cache_peer::{answer_ask, decode_ask};
    let bad = (ServedResult::Error, StatusCode::BAD_REQUEST);
    let raw = wire::gunzip(body, state.limit).map_err(|e| {
        if e == wire::PAST_LIMIT {
            (ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE)
        } else {
            bad
        }
    })?;
    let ask = decode_ask(&raw).map_err(|_| bad)?;
    let absent = (ServedResult::Absent, StatusCode::NOT_FOUND);
    let cache = state.read_cache.get().ok_or(absent)?;
    let entry = answer_ask(cache, &ask, state.limit)
        .map_err(|_| (ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE))?
        .ok_or(absent)?;
    Ok((ServedResult::Ok, wire::gzip(&entry)))
}

/// One samples answer, gzipped: decoded, gathered under the store's lock
/// and encoded as the gather visits.
fn answer(state: &PeerState, body: &[u8]) -> Built {
    let bad = (ServedResult::Error, StatusCode::BAD_REQUEST, None);
    let raw = wire::gunzip(body, state.limit).map_err(|e| {
        if e == wire::PAST_LIMIT {
            (ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE, None)
        } else {
            bad
        }
    })?;
    let req = wire::decode_request(&raw).map_err(|_| bad)?;
    let reads = req.reads();
    let cap = req.allowance.min(state.limit);
    let enc = RefCell::new(wire::AnswerEncoder::new());
    let over = std::cell::Cell::new(None);
    let gathered = state.store.gather(
        &req.tenant,
        wall_ms(),
        &reads,
        |counts| {
            let bytes = pulsus_read::gather_bytes(counts);
            if bytes > cap {
                over.set(Some(bytes));
                return false;
            }
            enc.borrow_mut().counts(counts);
            true
        },
        |i, id| enc.borrow_mut().unrequested(i, id),
        |i, id, t, v| enc.borrow_mut().sample(i, id, t, v),
    );
    match gathered {
        Gathered::Done => Ok((ServedResult::Ok, wire::gzip(&enc.into_inner().finish()))),
        Gathered::Incomplete => Ok((
            ServedResult::Incomplete,
            wire::gzip(&wire::incomplete_answer()),
        )),
        Gathered::Declined => Err((
            ServedResult::OverLimit,
            StatusCode::PAYLOAD_TOO_LARGE,
            over.get(),
        )),
        Gathered::Stopped => Err((ServedResult::Error, StatusCode::INTERNAL_SERVER_ERROR, None)),
    }
}

/// The stub ClickHouse the label call's tests run a pass against, and
/// the explain-only tests count requests on (issue #914).
#[cfg(test)]
#[path = "../../pulsus-clickhouse/tests/common/stub_server.rs"]
pub(crate) mod stub_server;

#[cfg(test)]
mod tests {
    use super::*;
    use pulsus_recent::members::View;
    use pulsus_recent::peer::PeerConfig;
    use pulsus_recent::promql::StoreConfig;
    use tower::ServiceExt;

    fn state(limit: u64) -> PeerState {
        PeerState {
            store: Arc::new(PromqlStore::new(StoreConfig {
                budget_bytes: 1 << 20,
                started_ms: 0,
            })),
            peers: Peers::new(PeerConfig::new(
                "b",
                vec![
                    ("a".to_string(), "127.0.0.1:1".to_string()),
                    ("b".to_string(), "127.0.0.1:2".to_string()),
                ],
                None,
                "test",
            )),
            slots: Arc::new(Semaphore::new(1)),
            limit,
            hold: None,
            probe: Some(Default::default()),
            read_cache: Arc::new(OnceLock::new()),
            label_cache: Arc::new(OnceLock::new()),
        }
    }

    /// **S2 (issue #946, addendum 6).** With two slots, one labels call
    /// runs a pass that ClickHouse never answers; four more labels calls
    /// wanting a pass and one cache call each return within 300 ms, the
    /// labels calls behind and the cache call `404`, none `503`: no call
    /// waits for the pass in flight while holding a slot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pass_in_flight_does_not_take_every_slot() {
        use pulsus_read::metrics::promql_cache_peer::encode_ask;
        use pulsus_read::metrics::promql_label_peer::{
            BEHIND, LabelsRequest, ReqTenant, decode_answer, encode_request,
        };
        use pulsus_read::metrics::read_cache::CacheKey;
        use stub_server::{Mode, StubServer};

        let ch = StubServer::start(Mode::Silent);
        let client = pulsus_clickhouse::ChClient::new(pulsus_clickhouse::ChConnConfig {
            endpoints: vec![pulsus_clickhouse::ChEndpoint {
                host: "127.0.0.1".to_string(),
                http_port: ch.addr.port(),
                zone: None,
            }],
            database: "default".to_string(),
            pool_size: 4,
            query_timeout: std::time::Duration::from_secs(30),
            ..pulsus_clickhouse::ChConnConfig::default()
        })
        .await
        .expect("connect to the stub");
        let day = 86_400_000;
        let cache = LabelCache::new(
            client,
            pulsus_read::LabelCacheConfig {
                db: "default".to_string(),
                series_table: "metric_series".to_string(),
                labels_table: "metric_labels".to_string(),
                window_ms: day,
                cache_max_series: 1_000,
                ttl: std::time::Duration::from_secs(60),
                staleness_multiplier: pulsus_read::DEFAULT_STALENESS_MULTIPLIER,
                read_max_memory_bytes: 1 << 30,
                landing_table: "metric_landing".to_string(),
                feed_overlap_ms: 300_000,
            },
        );
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        let now = wall_ms();
        cache.warm_for_test(&tenant, now - 30_000);
        let mut st = state(1 << 20);
        st.slots = Arc::new(Semaphore::new(2));
        let _ = st.label_cache.set(Arc::new(cache));

        let labels = || {
            let raw = encode_request(&LabelsRequest {
                window_ms: day,
                tenants: vec![ReqTenant {
                    tenant: tenant.clone(),
                    position: None,
                    watermark_ms: now - 1_000,
                    wants_pass: true,
                }],
            });
            axum::http::Request::post(LABELS_PATH)
                .header(header::CONTENT_ENCODING, "gzip")
                .body(Body::from(wire::gzip(&raw)))
                .expect("a request")
        };
        let first = tokio::spawn(router(st.clone()).oneshot(labels()));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while ch.answered() == 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(ch.answered(), 1, "the first call's pass is running");

        let key = CacheKey {
            tenant: tenant.clone(),
            query: Arc::from("sum(m)"),
            step_ms: 15_000,
            phase_ms: 0,
            lookback_ms: 300_000,
            resolution_ms: 0,
            levels_id: 0,
        };
        let cache_call = axum::http::Request::post(CACHE_PATH)
            .header(header::CONTENT_ENCODING, "gzip")
            .body(Body::from(wire::gzip(&encode_ask(
                &key,
                now - 600_000,
                &["db".to_string()],
                u64::MAX,
            ))))
            .expect("a request");
        let mut calls: Vec<(&str, axum::http::Request<Body>)> =
            (0..4).map(|_| ("labels", labels())).collect();
        calls.push(("cache", cache_call));
        let answers = futures::future::join_all(calls.into_iter().map(|(what, req)| {
            let st = st.clone();
            async move {
                let started = std::time::Instant::now();
                let resp = router(st).oneshot(req).await.expect("a response");
                let took = started.elapsed();
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .expect("the body");
                (what, took, status, body)
            }
        }))
        .await;
        first.abort();
        for (what, took, status, body) in answers {
            assert!(
                took <= std::time::Duration::from_millis(300),
                "{what} took {took:?} ({status})"
            );
            assert_ne!(status, StatusCode::SERVICE_UNAVAILABLE, "{what}");
            if what == "labels" {
                assert_eq!(status, StatusCode::OK, "{what}");
                let raw = wire::gunzip(&body, 1 << 30).expect("gzip");
                let (_, sections) = decode_answer(&mut &raw[..]).expect("an answer");
                assert_eq!(sections[0].status, BEHIND, "{what}");
            } else {
                assert_eq!(status, StatusCode::NOT_FOUND, "{what}");
            }
        }
    }

    /// **S1 (issue #946).** A labels call is answered `404` until the label
    /// cache exists, counted `absent`; a malformed one is `400`.
    #[tokio::test]
    async fn a_labels_call_is_404_until_the_label_cache_exists() {
        use pulsus_read::metrics::promql_label_peer::{LabelsRequest, ReqTenant, encode_request};
        let st = state(1 << 20);
        let call = |raw: Vec<u8>| {
            axum::http::Request::post(LABELS_PATH)
                .header(header::CONTENT_ENCODING, "gzip")
                .body(Body::from(wire::gzip(&raw)))
                .expect("a request")
        };
        let good = encode_request(&LabelsRequest {
            window_ms: 86_400_000,
            tenants: vec![ReqTenant {
                tenant: pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
                position: None,
                watermark_ms: 1,
                wants_pass: true,
            }],
        });
        let resp = router(st.clone())
            .oneshot(call(good))
            .await
            .expect("a response");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "no label cache yet");
        assert_eq!(st.peers.served_total(ServedResult::Absent), 1);
        let resp = router(st.clone())
            .oneshot(call(vec![1, 2, 3]))
            .await
            .expect("a response");
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "malformed");
    }

    /// A request body within the limit zipped and past it unzipped is
    /// refused as over the limit (`413`), counted `over_limit`.
    #[tokio::test]
    async fn a_body_past_the_limit_unzipped_is_413() {
        let st = state(4_096);
        let body = wire::gzip(&vec![0u8; 1 << 20]);
        assert!((body.len() as u64) < st.limit, "the zipped body fits");
        let req = axum::http::Request::post(SAMPLES_PATH)
            .header(header::CONTENT_ENCODING, "gzip")
            .body(Body::from(body))
            .expect("a request");
        let resp = router(st.clone()).oneshot(req).await.expect("a response");
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(st.peers.served_total(ServedResult::OverLimit), 1);
    }

    /// **L1**: a cache call is answered `404` until the read cache exists,
    /// then with the entry it keeps.
    #[tokio::test]
    async fn l1_a_cache_call_is_answered_from_the_read_cache() {
        use pulsus_read::metrics::exec::ReadMix;
        use pulsus_read::metrics::promql_cache_peer::{decode_entry, encode_ask};
        use pulsus_read::metrics::read_cache::{
            CacheKey, Entry, Points, PollRead, ReadCacheConfig,
        };
        use pulsus_recent::peer::{CACHE_PATH, Reserve};

        let st = state(1 << 20);
        let now = wall_ms();
        let start = (now - 1_800_000).div_euclid(15_000) * 15_000;
        let key = CacheKey {
            tenant: pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            query: Arc::from("sum by (job) (rate(m[1m]))"),
            step_ms: 15_000,
            phase_ms: 0,
            lookback_ms: 300_000,
            resolution_ms: 0,
            levels_id: 0,
        };
        let call = || {
            let body = wire::gzip(&encode_ask(&key, start, &["db".to_string()], u64::MAX));
            axum::http::Request::post(CACHE_PATH)
                .header(header::CONTENT_ENCODING, "gzip")
                .body(Body::from(body))
                .expect("a request")
        };
        let resp = router(st.clone())
            .oneshot(call())
            .await
            .expect("a response");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "no read cache yet");
        assert_eq!(st.peers.served_total(ServedResult::Absent), 1);

        let cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: 1 << 20,
            tenant_share_pct: 100,
            clustered: false,
        });
        cache.commit_poll(PollRead {
            lag: None,
            watermarks: None,
            shard_watermarks: Vec::new(),
            identity: (now, vec!["db".to_string()]),
        });
        let all: Arc<[(i64, f64)]> = Arc::from(
            (0..5)
                .map(|k| (start + 15_000 * k, k as f64 + 0.5))
                .collect::<Vec<_>>(),
        );
        let entry = Entry {
            series: vec![(
                vec![("job".to_string(), "j0".to_string())],
                Points::Flat(all, 0..5),
            )],
            c0_ms: start,
            c1_ms: start + 60_000,
            first_fill_ms: now - 1_000,
            bytes: 0,
            reads: ReadMix::Unrouted,
        };
        cache.store(key.clone(), entry.clone(), cache.generation());
        assert!(cache.lookup(&key).is_some(), "stored");
        let _ = st.read_cache.set(Arc::new(cache));
        let resp = router(st.clone())
            .oneshot(call())
            .await
            .expect("a response");
        assert_eq!(resp.status(), StatusCode::OK);
        let zipped = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("the body");
        let raw = wire::gunzip(&zipped, 1 << 20).expect("gzip");
        let reserve = Reserve::new(
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            u64::MAX,
            u64::MAX,
        );
        let (got, _hold) = decode_entry(&raw, &key, &reserve).expect("an entry");
        assert_eq!(*got, entry, "the entry sent");
        assert_eq!(st.peers.served_total(ServedResult::Ok), 1);
    }

    // -- the peer client's connections (issue #917 stage 3) ----------------

    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// One connection through the relay.
    #[derive(Default)]
    struct Conn {
        frozen: AtomicBool,
        /// What the asker sent on it after the freeze.
        after_freeze: std::sync::Mutex<Vec<u8>>,
        /// The asker closed it.
        closed: AtomicBool,
    }

    impl Conn {
        /// The HTTP/2 frame types the asker sent after the freeze, read
        /// frame by frame from the bytes.
        fn frame_types_after_freeze(&self) -> Vec<u8> {
            let bytes = self.after_freeze.lock().expect("bytes");
            let (mut at, mut out) = (0usize, Vec::new());
            while at + 9 <= bytes.len() {
                let len = (usize::from(bytes[at]) << 16)
                    | (usize::from(bytes[at + 1]) << 8)
                    | usize::from(bytes[at + 2]);
                out.push(bytes[at + 3]);
                at += 9 + len;
            }
            out
        }
    }

    /// A TCP relay in front of a peer listener: it counts the connections
    /// it accepts, and [`Relay::freeze`] makes the ones it holds stop
    /// answering without closing them.
    struct Relay {
        addr: String,
        accepts: Arc<AtomicUsize>,
        held: Arc<std::sync::Mutex<Vec<Arc<Conn>>>>,
    }

    impl Relay {
        fn accepts(&self) -> usize {
            self.accepts.load(Ordering::SeqCst)
        }

        fn freeze(&self) {
            for c in self.held.lock().expect("held").iter() {
                c.frozen.store(true, Ordering::SeqCst);
            }
        }

        fn first(&self) -> Arc<Conn> {
            Arc::clone(&self.held.lock().expect("held")[0])
        }
    }

    /// Copies `from` to `to`; once frozen, reads and drops, keeping what the
    /// asker sends.
    async fn pump(
        mut from: tokio::net::tcp::OwnedReadHalf,
        mut to: tokio::net::tcp::OwnedWriteHalf,
        conn: Arc<Conn>,
        from_asker: bool,
    ) {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let count = match from.read(&mut buf).await {
                Ok(0) | Err(_) => {
                    if from_asker {
                        conn.closed.store(true, Ordering::SeqCst);
                    }
                    return;
                }
                Ok(n) => n,
            };
            if conn.frozen.load(Ordering::SeqCst) {
                if from_asker {
                    conn.after_freeze
                        .lock()
                        .expect("bytes")
                        .extend_from_slice(&buf[..count]);
                }
                continue;
            }
            if to.write_all(&buf[..count]).await.is_err() {
                return;
            }
        }
    }

    async fn relay(backend: String) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let addr = format!("127.0.0.1:{}", listener.local_addr().expect("addr").port());
        let accepts = Arc::new(AtomicUsize::new(0));
        let held: Arc<std::sync::Mutex<Vec<Arc<Conn>>>> = Arc::default();
        let (accepts_in, held_in) = (Arc::clone(&accepts), Arc::clone(&held));
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                accepts_in.fetch_add(1, Ordering::SeqCst);
                let Ok(server) = tokio::net::TcpStream::connect(&backend).await else {
                    continue;
                };
                // The relay adds no delay of its own.
                let _ = client.set_nodelay(true);
                let _ = server.set_nodelay(true);
                let conn = Arc::new(Conn::default());
                held_in.lock().expect("held").push(Arc::clone(&conn));
                let (cr, cw) = client.into_split();
                let (sr, sw) = server.into_split();
                tokio::spawn(pump(cr, sw, Arc::clone(&conn), true));
                tokio::spawn(pump(sr, cw, conn, false));
            }
        });
        Relay {
            addr,
            accepts,
            held,
        }
    }

    /// A peer listener with no read cache (every cache call `404`), behind
    /// a relay; and an asker whose one other peer is the relay.
    async fn listener_and_asker(
        tls: Option<(Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>)>,
    ) -> (Relay, Asker, JoinHandle<()>) {
        let backend = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
            format!("127.0.0.1:{}", l.local_addr().expect("addr").port())
        };
        // Room for every call at once: these tests count connections.
        let mut st = state(1 << 20);
        st.slots = Arc::new(Semaphore::new(16));
        let server = bind_and_serve(&backend, tls.as_ref().map(|(s, _)| Arc::clone(s)), st)
            .await
            .expect("the listener binds");
        let relay_to = relay(backend).await;
        let peers = Peers::new(PeerConfig::new(
            "a",
            vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), relay_to.addr.clone()),
            ],
            tls.map(|(_, c)| c),
            "test",
        ));
        let view = View::fixed("test", &[("b", &relay_to.addr)]);
        (relay_to, (peers, view), server)
    }

    /// An asker and the view it asks through.
    type Asker = (Arc<Peers>, View);

    /// One cache call to the relay's peer.
    async fn one_call(
        (peers, view): &Asker,
    ) -> Result<Option<(Vec<u8>, pulsus_recent::peer::Hold)>, pulsus_recent::peer::PeerFailure>
    {
        use futures::StreamExt;
        use pulsus_read::metrics::promql_cache_peer::encode_ask;
        use pulsus_read::metrics::read_cache::CacheKey;
        let key = CacheKey {
            tenant: pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            query: Arc::from("up"),
            step_ms: 15_000,
            phase_ms: 0,
            lookback_ms: 300_000,
            resolution_ms: 0,
            levels_id: 0,
        };
        let body = bytes::Bytes::from(wire::gzip(&encode_ask(&key, 0, &[], u64::MAX)));
        let reserve = Arc::new(pulsus_recent::peer::Reserve::new(
            Arc::new(AtomicU64::new(0)),
            u64::MAX,
            u64::MAX,
        ));
        let mut calls = peers.cache(view, body, reserve, &[0]);
        calls.next().await.expect("one call").1
    }

    fn tls_pair() -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>) {
        let (server, pem) = crate::tls::test_server_config();
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
            roots.add(cert.expect("a certificate")).expect("a root");
        }
        (server, pulsus_recent::peer::client_tls(Some(roots)))
    }

    /// **R1**: two calls to one peer 16 s apart, longer than a ping and
    /// its timeout, share one connection: an answering peer's connection is
    /// kept however long it is idle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn r1_two_calls_sixteen_seconds_apart_share_one_connection() {
        let (relay, peers, _server) = listener_and_asker(None).await;
        assert!(matches!(one_call(&peers).await, Ok(None)), "a 404");
        tokio::time::sleep(std::time::Duration::from_secs(16)).await;
        assert!(matches!(one_call(&peers).await, Ok(None)), "a 404");
        assert_eq!(relay.accepts(), 1, "connections opened");
    }

    async fn four_at_once(tls: Option<(Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>)>) {
        let (relay, peers, _server) = listener_and_asker(tls).await;
        // The first call opens the connection; four then run on it at once.
        assert!(matches!(one_call(&peers).await, Ok(None)), "a 404");
        let got = futures::future::join_all((0..4).map(|_| one_call(&peers))).await;
        assert!(got.iter().all(|r| matches!(r, Ok(None))), "four 404s");
        assert_eq!(relay.accepts(), 1, "connections opened");
    }

    /// **R2**: four concurrent calls to one peer run over one HTTP/2
    /// connection, plain (prior knowledge) and over TLS (ALPN `h2`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn r2_four_concurrent_calls_share_one_connection() {
        four_at_once(None).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn r2_four_concurrent_calls_share_one_connection_over_tls() {
        four_at_once(Some(tls_pair())).await;
    }

    /// **R3**: a connection whose peer stops answering without closing it
    /// is replaced within the ping interval plus its timeout (10 s + 5 s):
    /// the next call opens a fresh connection and answers well inside the
    /// 200 ms deadline instead of waiting on the silent one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn r3_a_silent_connection_is_replaced_within_the_ping_bounds() {
        let (relay, peers, _server) = listener_and_asker(None).await;
        assert!(matches!(one_call(&peers).await, Ok(None)), "a 404");
        let silent = relay.first();
        relay.freeze();
        // Still open before a ping could have gone unanswered (10 s + 5 s):
        // it is not dropped for being idle.
        tokio::time::sleep(std::time::Duration::from_secs(9)).await;
        assert!(
            !silent.closed.load(Ordering::SeqCst),
            "the silent connection was closed at 9 s, before any ping timed out"
        );
        tokio::time::sleep(std::time::Duration::from_secs(7)).await;
        assert!(
            silent.closed.load(Ordering::SeqCst),
            "the silent connection is still open at 16 s"
        );
        assert!(
            silent.frame_types_after_freeze().contains(&0x6),
            "no PING reached the silent connection: frame types {:?}",
            silent.frame_types_after_freeze()
        );
        let next =
            tokio::time::timeout(std::time::Duration::from_millis(200), one_call(&peers)).await;
        assert!(
            matches!(next, Ok(Ok(None))),
            "the call after the silent connection waited past 200 ms or failed: {:?}",
            next.as_ref().map(|r| r.as_ref().map(|o| o.is_some()))
        );
        assert_eq!(relay.accepts(), 2, "a fresh connection");
    }

    async fn quick_calls(tls: Option<(Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>)>) {
        let (relay, peers, _server) = listener_and_asker(tls).await;
        assert!(matches!(one_call(&peers).await, Ok(None)), "a 404");
        let mut ms = Vec::new();
        for _ in 0..10 {
            let at = std::time::Instant::now();
            assert!(matches!(one_call(&peers).await, Ok(None)), "a 404");
            ms.push(at.elapsed().as_secs_f64() * 1000.0);
        }
        ms.sort_by(f64::total_cmp);
        assert!(
            ms[5] < 25.0,
            "median call {:.1} ms on a warm connection: {ms:.1?}",
            ms[5]
        );
        assert_eq!(relay.accepts(), 1, "connections opened");
    }

    /// **R4**: a call on a warm connection is not held back by the TCP
    /// stack: HTTP/2 writes a request in more than one frame, and a held
    /// second frame waits for the peer's delayed acknowledgement (about
    /// 40 ms).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn r4_a_call_on_a_warm_connection_is_not_held_back() {
        quick_calls(None).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn r4_a_call_on_a_warm_connection_is_not_held_back_over_tls() {
        quick_calls(Some(tls_pair())).await;
    }

    /// **R5**: every connection the peer listener accepts, plain or over
    /// TLS, has Nagle off. With it on, a samples answer of several HTTP/2
    /// frames to askers reading at once waited for their delayed
    /// acknowledgement: 56 ms a call against 16 ms in a debug build here.
    /// That wait comes and goes with the timing of the acknowledgements, so
    /// this checks the socket option itself.
    /// Whether the socket this process accepted on `port` from `client`
    /// has Nagle off; `None` until it is accepted. Every open descriptor is
    /// looked at, so this sees what [`bind_and_serve`] accepted.
    fn accepted_nodelay(port: u16, client: std::net::SocketAddr) -> Option<bool> {
        use std::os::fd::FromRawFd;
        for entry in std::fs::read_dir("/proc/self/fd").ok()?.flatten() {
            let Ok(fd) = entry.file_name().to_string_lossy().parse::<i32>() else {
                continue;
            };
            let is_socket = std::fs::read_link(entry.path())
                .is_ok_and(|l| l.to_string_lossy().starts_with("socket:"));
            if !is_socket {
                continue;
            }
            // Borrowed, never closed here.
            let socket =
                std::mem::ManuallyDrop::new(unsafe { std::net::TcpStream::from_raw_fd(fd) });
            let mine = socket.local_addr().is_ok_and(|a| a.port() == port)
                && socket.peer_addr().is_ok_and(|a| a == client);
            if mine {
                return socket.nodelay().ok();
            }
        }
        None
    }

    /// `accepted_nodelay`, waited for up to 2 s: over TLS the option is set
    /// once the server's side of the handshake ends, which can be after the
    /// client's.
    async fn nodelay_once_accepted(port: u16, client: std::net::SocketAddr) -> bool {
        let mut seen = None;
        for _ in 0..200 {
            seen = accepted_nodelay(port, client);
            if seen == Some(true) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        seen.unwrap_or_else(|| panic!("no socket accepted on {port} from {client}"))
    }

    /// **R5**: every connection the peer listener accepts, plain or over
    /// TLS, has Nagle off. With it on, an answer's last frame waits for the
    /// asking server's delayed acknowledgement: 56 ms a call against 16 ms
    /// in a debug build here. That wait comes and goes with the timing of
    /// the acknowledgements, so this checks the socket option itself, on
    /// the sockets [`bind_and_serve`] accepts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn r5_the_peer_listener_accepts_with_nagle_off() {
        let free = || {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
            l.local_addr().expect("addr").port()
        };
        let at = free();
        let plain = bind_and_serve(&format!("127.0.0.1:{at}"), None, state(1 << 20))
            .await
            .expect("binds");
        let client = tokio::net::TcpStream::connect(("127.0.0.1", at))
            .await
            .expect("connects");
        let me = client.local_addr().expect("addr");
        assert!(nodelay_once_accepted(at, me).await, "plain: Nagle is on");
        plain.abort();

        let (server, tls_client) = tls_pair();
        let at = free();
        let tls = bind_and_serve(&format!("127.0.0.1:{at}"), Some(server), state(1 << 20))
            .await
            .expect("binds");
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", at))
            .await
            .expect("connects");
        let me = tcp.local_addr().expect("addr");
        let name = rustls_pki_types::ServerName::try_from("localhost").expect("a name");
        let _stream = tokio_rustls::TlsConnector::from(tls_client)
            .connect(name, tcp)
            .await
            .expect("a handshake");
        assert!(nodelay_once_accepted(at, me).await, "TLS: Nagle is on");
        tls.abort();
        drop(client);
    }

    /// **L2**: a cache call that finds every slot taken waits for one, up to
    /// the asking server's 200 ms deadline, instead of being refused; at the
    /// deadline it is refused, `503`.
    #[tokio::test(start_paused = true)]
    async fn l2_a_cache_call_waits_for_a_slot_within_the_deadline() {
        use pulsus_read::metrics::promql_cache_peer::encode_ask;
        use pulsus_read::metrics::read_cache::CacheKey;
        use pulsus_recent::peer::CACHE_PATH;
        use std::time::Duration;
        let st = state(1 << 20);
        let key = CacheKey {
            tenant: pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            query: Arc::from("up"),
            step_ms: 15_000,
            phase_ms: 0,
            lookback_ms: 300_000,
            resolution_ms: 0,
            levels_id: 0,
        };
        let call = || {
            let body = wire::gzip(&encode_ask(&key, 0, &[], u64::MAX));
            axum::http::Request::post(CACHE_PATH)
                .header(header::CONTENT_ENCODING, "gzip")
                .body(Body::from(body))
                .expect("a request")
        };
        // Whether `task` ends while the clock stands still.
        async fn ends<T>(task: &tokio::task::JoinHandle<T>) -> bool {
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            task.is_finished()
        }
        // The only slot is taken, and freed at 50 ms: answered then.
        let slot = Arc::clone(&st.slots).try_acquire_owned().expect("the slot");
        let task = tokio::spawn(router(st.clone()).oneshot(call()));
        assert!(!ends(&task).await, "waits for the slot");
        tokio::time::advance(Duration::from_millis(49)).await;
        assert!(!ends(&task).await, "waits for the slot");
        drop(slot);
        let resp = task.await.expect("the task").expect("a response");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "answered once the slot is free"
        );
        assert_eq!(st.peers.served_total(ServedResult::Busy), 0, "not refused");
        // Taken throughout: still waiting at 199 ms, refused at 200 ms.
        let _held = Arc::clone(&st.slots).try_acquire_owned().expect("the slot");
        let task = tokio::spawn(router(st.clone()).oneshot(call()));
        assert!(!ends(&task).await, "waits for the slot");
        tokio::time::advance(Duration::from_millis(199)).await;
        assert!(!ends(&task).await, "refused before the deadline");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(ends(&task).await, "still waiting at the 200 ms deadline");
        let resp = task.await.expect("the task").expect("a response");
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "busy");
        assert_eq!(st.peers.served_total(ServedResult::Busy), 1, "counted busy");
    }

    /// **L3**: an entry whose encoding is longer than this server's limit
    /// is refused, `413`, counted `over_limit`: the asking server refuses
    /// its request.
    #[tokio::test]
    async fn l3_an_entry_past_the_limit_is_413() {
        use pulsus_read::metrics::exec::ReadMix;
        use pulsus_read::metrics::promql_cache_peer::encode_ask;
        use pulsus_read::metrics::read_cache::{
            CacheKey, Entry, Points, PollRead, ReadCache, ReadCacheConfig,
        };
        use pulsus_recent::peer::CACHE_PATH;
        let st = state(4_096);
        let cache = Arc::new(ReadCache::new(ReadCacheConfig {
            budget_bytes: 1 << 22,
            tenant_share_pct: 100,
            clustered: false,
        }));
        let now = cache.now_ms();
        let key = CacheKey {
            tenant: pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            query: Arc::from("up"),
            step_ms: 15_000,
            phase_ms: 0,
            lookback_ms: 300_000,
            resolution_ms: 0,
            levels_id: 0,
        };
        let ids = vec!["db".to_string()];
        cache.commit_poll(PollRead {
            lag: None,
            watermarks: None,
            shard_watermarks: vec![],
            identity: (now, ids.clone()),
        });
        // 1,024 points: 16 KiB encoded, past the 4 KiB limit.
        let points = (0..1024).map(|i| (i * 15_000, i as f64)).collect();
        cache.store(
            key.clone(),
            Entry {
                series: vec![(vec![], Points::Float(points))],
                c0_ms: 0,
                c1_ms: 1023 * 15_000,
                first_fill_ms: now,
                bytes: 0,
                reads: ReadMix::Unrouted,
            },
            cache.generation(),
        );
        assert!(st.read_cache.set(cache).is_ok());
        let req = axum::http::Request::post(CACHE_PATH)
            .header(header::CONTENT_ENCODING, "gzip")
            .body(Body::from(wire::gzip(&encode_ask(&key, 0, &ids, 1 << 20))))
            .expect("a request");
        let resp = router(st.clone()).oneshot(req).await.expect("a response");
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(st.peers.served_total(ServedResult::OverLimit), 1);
    }

    /// Every route answers a call that carries no secret: the servers rely
    /// on their private network.
    #[tokio::test]
    async fn the_listener_answers_without_a_secret() {
        use pulsus_recent::peer::CACHE_PATH;
        let st = state(1 << 20);
        let call = pulsus_recent::members::CallBody {
            from: "a".to_string(),
            members: Vec::new(),
        };
        let post = axum::http::Request::post(MEMBERS_PATH)
            .header(header::CONTENT_ENCODING, "gzip")
            .body(Body::from(wire::gzip(
                &serde_json::to_vec(&call).expect("serialises"),
            )))
            .expect("a request");
        let resp = router(st.clone()).oneshot(post).await.expect("a response");
        assert_eq!(resp.status(), StatusCode::OK, "members");
        for path in [SAMPLES_PATH, CACHE_PATH] {
            let post = axum::http::Request::post(path)
                .header(header::CONTENT_ENCODING, "gzip")
                .body(Body::from(wire::gzip(b"not an ask")))
                .expect("a request");
            let resp = router(st.clone()).oneshot(post).await.expect("a response");
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{path}: answered");
        }
    }

    /// The peer leave answer is gzipped JSON with `Content-Encoding`: `202`
    /// `{"state":"leaving"}`, then `409` `{"state":"left"}` once left.
    #[tokio::test]
    async fn the_leave_answer_is_gzipped_json() {
        use pulsus_recent::peer::LEAVE_PATH;
        let st = state(1 << 20);
        let post = || {
            axum::http::Request::post(LEAVE_PATH)
                .body(Body::empty())
                .expect("a request")
        };
        let read = |resp: Response| async move {
            let status = resp.status();
            let encoding = resp.headers().get(header::CONTENT_ENCODING).cloned();
            let zipped = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .expect("the body");
            let raw = wire::gunzip(&zipped, 1 << 20).expect("gzip");
            let json: serde_json::Value = serde_json::from_slice(&raw).expect("JSON");
            (status, encoding, json)
        };
        let (status, encoding, json) = read(
            router(st.clone())
                .oneshot(post())
                .await
                .expect("a response"),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(
            encoding.as_ref().and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        assert_eq!(json, serde_json::json!({"state": "leaving"}));
        let later = wall_ms() + 60_000;
        st.peers
            .with_members(|m| m.tick(later, None, true))
            .expect("seam");
        let (status, encoding, json) = read(
            router(st.clone())
                .oneshot(post())
                .await
                .expect("a response"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            encoding.as_ref().and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        assert_eq!(json, serde_json::json!({"state": "left"}));
    }

    /// A samples call with `expiry` as its header, when given.
    fn samples_call(expiry: Option<&str>) -> axum::http::Request<Body> {
        let mut req =
            axum::http::Request::post(SAMPLES_PATH).header(header::CONTENT_ENCODING, "gzip");
        if let Some(v) = expiry {
            req = req.header(pulsus_recent::peer::EXPIRY_HEADER, v);
        }
        req.body(Body::from(wire::gzip(&wire::encode_request(
            "",
            u64::MAX,
            &[],
        ))))
        .expect("a request")
    }

    /// Whether `task` ends while the clock stands still.
    async fn ends_now<T>(task: &tokio::task::JoinHandle<T>) -> bool {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        task.is_finished()
    }

    /// **A-T1 (b6)**: a samples call that finds every slot taken waits for
    /// one until 20 ms before the asking server's expiry; with no expiry, or
    /// one it cannot read, it is refused at once as before.
    #[tokio::test(start_paused = true)]
    async fn l4_a_samples_call_waits_for_a_slot_until_its_expiry() {
        use std::time::Duration;
        let st = state(1 << 20);
        // The handlers run on this thread: their wall clock stands still.
        let now = wall_ms();
        FIXED_WALL_MS.with(|c| c.set(Some(now)));
        let expiry = || (now + 140).to_string();
        // Freed at 49 ms: answered then.
        let slot = Arc::clone(&st.slots).try_acquire_owned().expect("the slot");
        let task = tokio::spawn(router(st.clone()).oneshot(samples_call(Some(&expiry()))));
        assert!(!ends_now(&task).await, "waits for the slot");
        tokio::time::advance(Duration::from_millis(49)).await;
        assert!(!ends_now(&task).await, "waits for the slot");
        drop(slot);
        let resp = task.await.expect("the task").expect("a response");
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "answered once the slot is free"
        );
        assert_eq!(st.peers.served_total(ServedResult::Busy), 0, "not refused");
        // Held throughout: waiting at 115 ms, refused by 121 ms.
        let held = Arc::clone(&st.slots).try_acquire_owned().expect("the slot");
        let task = tokio::spawn(router(st.clone()).oneshot(samples_call(Some(&expiry()))));
        assert!(!ends_now(&task).await, "waits for the slot");
        tokio::time::advance(Duration::from_millis(115)).await;
        assert!(
            !ends_now(&task).await,
            "refused before 20 ms short of its expiry"
        );
        tokio::time::advance(Duration::from_millis(6)).await;
        assert!(
            ends_now(&task).await,
            "still waiting 20 ms short of its expiry"
        );
        let resp = task.await.expect("the task").expect("a response");
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "busy");
        assert_eq!(st.peers.served_total(ServedResult::Busy), 1, "counted busy");
        // No expiry, or one that does not parse: refused at once.
        for header in [None, Some("x")] {
            let task = tokio::spawn(router(st.clone()).oneshot(samples_call(header)));
            assert!(ends_now(&task).await, "{header:?}: refused at once");
            let resp = task.await.expect("the task").expect("a response");
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{header:?}");
        }
        drop(held);
        for header in [None, Some("x")] {
            let resp = router(st.clone())
                .oneshot(samples_call(header))
                .await
                .expect("a response");
            assert_eq!(resp.status(), StatusCode::OK, "{header:?}: answered");
        }
    }

    /// **A-T1c (b6)**: a call that arrives late waits only for what is left
    /// of its expiry, less 20 ms.
    #[tokio::test(start_paused = true)]
    async fn l6_a_call_received_late_waits_only_for_what_is_left() {
        use std::time::Duration;
        let st = state(1 << 20);
        let _held = Arc::clone(&st.slots).try_acquire_owned().expect("the slot");
        let now = wall_ms();
        FIXED_WALL_MS.with(|c| c.set(Some(now)));
        let expiry = (now + 40).to_string();
        let task = tokio::spawn(router(st.clone()).oneshot(samples_call(Some(&expiry))));
        assert!(!ends_now(&task).await, "waits for the slot");
        tokio::time::advance(Duration::from_millis(15)).await;
        assert!(
            !ends_now(&task).await,
            "refused before 20 ms short of its expiry"
        );
        tokio::time::advance(Duration::from_millis(6)).await;
        assert!(
            ends_now(&task).await,
            "still waiting 20 ms short of its expiry"
        );
        let resp = task.await.expect("the task").expect("a response");
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "busy");
    }

    /// **A-T1b (b6)**: over a real connection, (a) the asking server's
    /// samples call is refused busy near its expiry, not at once; (b) a call
    /// the asking server drops stops waiting while the slot is still taken,
    /// and is counted as nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn l5_a_dropped_samples_call_stops_waiting() {
        use futures::StreamExt;
        use std::time::{Duration, Instant};
        let backend = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
            format!("127.0.0.1:{}", l.local_addr().expect("addr").port())
        };
        let st = state(1 << 20);
        let (slots, probe, served) = (
            Arc::clone(&st.slots),
            st.probe.clone().expect("the test probe"),
            Arc::clone(&st.peers),
        );
        let server = bind_and_serve(&backend, None, st).await.expect("binds");
        let asker = Peers::new(PeerConfig::new(
            "a",
            vec![
                ("a".to_string(), "127.0.0.1:1".to_string()),
                ("b".to_string(), backend.clone()),
            ],
            None,
            "test",
        ));
        let body = || bytes::Bytes::from(wire::gzip(&wire::encode_request("", u64::MAX, &[])));
        let _held = Arc::clone(&slots).try_acquire_owned().expect("the slot");
        // (a)
        let at = Instant::now();
        let supplied = wall_ms() + 170;
        let view = View::fixed("test", &[("b", &backend)]);
        let (_, got) = asker
            .samples(&view, body(), 1 << 20, supplied)
            .next()
            .await
            .expect("one call");
        let took = at.elapsed();
        assert_eq!(
            got.err(),
            Some(pulsus_recent::peer::PeerFailure::Busy),
            "busy"
        );
        assert_eq!(
            expiries(&probe),
            [Some(supplied)],
            "the expiry the listener read is the one the caller supplied"
        );
        assert!(
            took >= Duration::from_millis(140) && took < Duration::from_millis(500),
            "refused after {took:?}"
        );
        // (b)
        let before: Vec<u64> = [
            ServedResult::Ok,
            ServedResult::Busy,
            ServedResult::OverLimit,
        ]
        .iter()
        .map(|r| served.served_total(*r))
        .collect();
        let a2 = Arc::clone(&asker);
        let v2 = view.clone();
        let call = tokio::spawn(async move {
            a2.samples(&v2, body(), 1 << 20, wall_ms() + 1_000)
                .next()
                .await
        });
        let waiting = || probe.waiting.load(std::sync::atomic::Ordering::SeqCst);
        let until = Instant::now() + Duration::from_secs(2);
        while waiting() != 1 && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(waiting(), 1, "the call waits for the slot");
        call.abort();
        let _ = call.await;
        let until = Instant::now() + Duration::from_millis(100);
        while waiting() != 0 && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            waiting(),
            0,
            "the dropped call stopped waiting, the slot still taken"
        );
        assert_eq!(slots.available_permits(), 0, "the slot still taken");
        let after: Vec<u64> = [
            ServedResult::Ok,
            ServedResult::Busy,
            ServedResult::OverLimit,
        ]
        .iter()
        .map(|r| served.served_total(*r))
        .collect();
        assert_eq!(
            after, before,
            "(ok, busy, over_limit): the dropped call counted nothing"
        );
        server.abort();
    }

    /// Every expiry the listener read, in order.
    fn expiries(probe: &Arc<PeerProbe>) -> Vec<Option<i64>> {
        probe.expiries.lock().expect("the probe").clone()
    }

    /// What the listener keeps from its samples calls.
    fn kept(st: &PeerState) -> usize {
        st.probe
            .as_ref()
            .map_or(0, |p| p.expiries.lock().expect("the probe").len())
    }

    /// The listener as the server runs it keeps nothing per samples call.
    #[tokio::test]
    async fn the_production_listener_keeps_nothing_per_call() {
        let unit = state(1 << 20);
        let st = listener_state(
            &unit.store,
            &unit.peers,
            4,
            1 << 20,
            &Arc::new(OnceLock::new()),
            &Arc::new(OnceLock::new()),
        );
        let expiry = (wall_ms() + 200).to_string();
        for _ in 0..50 {
            let resp = router(st.clone())
                .oneshot(samples_call(Some(&expiry)))
                .await
                .expect("a response");
            assert_eq!(resp.status(), StatusCode::OK);
        }
        assert_eq!(kept(&st), 0, "records kept after 50 calls");
    }
}
