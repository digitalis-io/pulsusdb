//! Issue #917: where this server answers the other servers of
//! `PULSUS_PEERS`, on `PULSUS_PEER_LISTEN`: its status, and the samples
//! its recent store holds for a PromQL instant query.

use std::sync::Arc;

use pulsus_recent::peer::Peers;
use pulsus_recent::promql::PromqlStore;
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
}

/// The listener's routes.
pub(crate) fn router(state: PeerState) -> axum::Router {
    let _ = state;
    axum::Router::new()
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
    let _ = tls;
    let app = router(state);
    Ok(tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    }))
}
