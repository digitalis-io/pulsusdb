//! Issue #917: where this server answers the other servers of
//! `PULSUS_PEERS`, on `PULSUS_PEER_LISTEN`: its status, the samples its
//! recent store holds for a PromQL query, and the points its read cache
//! keeps for a range query.

use std::cell::RefCell;
use std::sync::{Arc, OnceLock};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use http_body_util::{BodyExt, Limited};
use pulsus_read::metrics::read_cache::ReadCache;
use pulsus_recent::peer::{
    CACHE_PATH, Peers, SAMPLES_PATH, SECRET_HEADER, SUMMARY_PATH, ServedResult,
};
use pulsus_recent::promql::{Gathered, PromqlStore};
use pulsus_recent::wire;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::serve::ServeError;

/// What the listener answers from.
#[derive(Clone)]
pub(crate) struct PeerState {
    pub store: Arc<PromqlStore>,
    pub peers: Arc<Peers>,
    /// `PULSUS_PEER_MAX_CONCURRENT`.
    pub slots: Arc<Semaphore>,
    /// This server's `PULSUS_RECENT_MAX_REQUEST_BYTES`: the most a request
    /// body or an answer may hold.
    pub limit: u64,
    /// TEST SEAM: a samples answer waits for it before it is built. `None`
    /// in production.
    #[doc(hidden)]
    pub hold: Option<Arc<tokio::sync::Notify>>,
    /// Issue #917 stage 3: the read cache a cache call is answered from,
    /// set once the reconnect loop builds it.
    pub read_cache: Arc<OnceLock<Arc<ReadCache>>>,
}

/// The listener: one handler for its three calls, so none of them is a
/// route of the API's router. Every call must carry the shared secret.
pub(crate) fn router(state: PeerState) -> axum::Router {
    axum::Router::new()
        .fallback(dispatch)
        .layer(axum::middleware::from_fn_with_state(state.clone(), secret))
        .with_state(state)
}

/// `GET /peer/v1/summary`, `POST /peer/v1/promql/samples`,
/// `POST /peer/v1/promql/cache`; anything else is `404`.
async fn dispatch(State(state): State<PeerState>, req: Request) -> Response {
    let (method, path) = (req.method().clone(), req.uri().path().to_string());
    match (method, path.as_str()) {
        (axum::http::Method::GET, SUMMARY_PATH) => summary(&state),
        (axum::http::Method::POST, SAMPLES_PATH) => samples(state, req.into_body()).await,
        (axum::http::Method::POST, CACHE_PATH) => cache(state, req.into_body()).await,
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
    let app = router(state);
    Ok(tokio::spawn(async move {
        let served = match tls {
            Some(tls) => axum::serve(crate::tls::TlsListener::new(listener, tls), app).await,
            None => axum::serve(listener, app).await,
        };
        if let Err(err) = served {
            tracing::error!(error = %err, "the peer listener exited with an error");
        }
    }))
}

/// A call without the shared secret is refused.
async fn secret(State(state): State<PeerState>, req: Request, next: Next) -> Response {
    let presented = req
        .headers()
        .get(SECRET_HEADER)
        .is_some_and(|v| state.peers.secret_matches(v.as_bytes()));
    if !presented {
        state.peers.served(ServedResult::Unauthorized);
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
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

fn summary(state: &PeerState) -> Response {
    gzipped(wire::gzip(&state.peers.summary_body()))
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

async fn samples(state: PeerState, body: Body) -> Response {
    let Ok(permit) = Arc::clone(&state.slots).try_acquire_owned() else {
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
        let built = answer(&st, &body);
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

type Built = Result<(ServedResult, Vec<u8>), (ServedResult, StatusCode)>;

/// Issue #917 stage 3: the points the read cache keeps under the ask's key,
/// when the asking server can use them; otherwise `404`.
async fn cache(state: PeerState, body: Body) -> Response {
    let Ok(permit) = Arc::clone(&state.slots).try_acquire_owned() else {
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

/// One cache answer, gzipped: the ask decoded, then answered from the read
/// cache.
fn cache_answer(state: &PeerState, body: &[u8]) -> Built {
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
    let entry = answer_ask(cache, &ask, state.limit).ok_or(absent)?;
    Ok((ServedResult::Ok, wire::gzip(&entry)))
}

/// One samples answer, gzipped: decoded, gathered under the store's lock
/// and encoded as the gather visits.
fn answer(state: &PeerState, body: &[u8]) -> Built {
    let bad = (ServedResult::Error, StatusCode::BAD_REQUEST);
    let raw = wire::gunzip(body, state.limit).map_err(|e| {
        if e == wire::PAST_LIMIT {
            (ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE)
        } else {
            bad
        }
    })?;
    let req = wire::decode_request(&raw).map_err(|_| bad)?;
    let reads = req.reads();
    let cap = req.allowance.min(state.limit);
    let enc = RefCell::new(wire::AnswerEncoder::new());
    let gathered = state.store.gather(
        &req.tenant,
        wall_ms(),
        &reads,
        |c| {
            if pulsus_read::gather_bytes(c) > cap {
                return false;
            }
            enc.borrow_mut().counts(c);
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
        Gathered::Declined => Err((ServedResult::OverLimit, StatusCode::PAYLOAD_TOO_LARGE)),
        Gathered::Stopped => Err((ServedResult::Error, StatusCode::INTERNAL_SERVER_ERROR)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulsus_recent::peer::PeerConfig;
    use pulsus_recent::promql::StoreConfig;
    use tower::ServiceExt;

    const SECRET: &str = "peer-secret-01234567";

    fn state(limit: u64) -> PeerState {
        PeerState {
            store: Arc::new(PromqlStore::new(StoreConfig {
                budget_bytes: 1 << 20,
                started_ms: 0,
            })),
            peers: Peers::new(PeerConfig {
                me: "b".to_string(),
                peers: vec![
                    ("a".to_string(), "127.0.0.1:1".to_string()),
                    ("b".to_string(), "127.0.0.1:2".to_string()),
                ],
                secret: SECRET.to_string(),
                tls: None,
                build: "test".to_string(),
            }),
            slots: Arc::new(Semaphore::new(1)),
            limit,
            hold: None,
            read_cache: Arc::new(OnceLock::new()),
        }
    }

    /// A request body within the limit zipped and past it unzipped is
    /// refused as over the limit (`413`), counted `over_limit`.
    #[tokio::test]
    async fn a_body_past_the_limit_unzipped_is_413() {
        let st = state(4_096);
        let body = wire::gzip(&vec![0u8; 1 << 20]);
        assert!((body.len() as u64) < st.limit, "the zipped body fits");
        let req = axum::http::Request::post(SAMPLES_PATH)
            .header(SECRET_HEADER, SECRET)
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
                .header(SECRET_HEADER, SECRET)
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
        let e = Entry {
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
        cache.store(key.clone(), e.clone(), cache.generation());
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
        assert_eq!(got, e, "the entry sent");
        assert_eq!(st.peers.served_total(ServedResult::Ok), 1);
    }
}
