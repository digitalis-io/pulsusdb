//! `serve::run`: process entry point for every mode (`all`, `writer`,
//! `reader`: every mode serves; the binary creates no schema, issue #619,
//! so no mode exits before reaching this module).
//! Initializes tracing, installs the Prometheus recorder, spawns the
//! background ClickHouse reconnect loop, builds the router, and serves it
//! with graceful shutdown.
//!
//! Data flow: req → CORS → gzip → TraceLayer(span) → [ops-authed group:
//! RequestDeadlineLayer(query_timeout) → auth(opt) → subsystem/compat routes], with
//! `/ready`/`/metrics` mounted outside the bracketed group entirely (see
//! `app::build_router`).

use std::process::ExitCode;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use pulsus_clickhouse::{Attempt, ChClient, ChError, ChPool, run_read_request, spawn_reprobe_loop};
use pulsus_config::{Config, LogLevel, Mode};
use pulsus_costql::kind::CostQl;
use pulsus_read::LabelCache;
use pulsus_recent::peer::{PeerConfig, Peers, client_tls};
use pulsus_recent::promql::{EXPIRY_EVERY, PromqlStore, StoreConfig};
use pulsus_schema::{NameCatalogue, REQUIRED_SERVER_NAMES, SchemaError};
use pulsus_write::ingest::delivery::removing::{Times, spawn_removal};
use pulsus_write::{LogWriter, MetricWriter, ProfileWriter, TraceWriter};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing_subscriber::EnvFilter;

use crate::app::{self, AppState, BuildInfo};
use crate::chconfig::{
    NameCheckError, bootstrap_conn_config_from, build_label_cache, check_server_names,
    conn_config_from, consistency_from, metric_writer_tables_from, profile_writer_tables_from,
    read_schema_retention, trace_writer_tables_from, writer_tables_from,
};
use crate::delivery_api::{Storage, storage_over};
use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

/// Startup-time failures specific to the HTTP server layer (config-load
/// failures are handled separately, in `main.rs`, before this module is
/// reached; a missing schema is `StartupError`, retried).
#[derive(Debug, Error)]
pub(crate) enum ServeError {
    #[error("PULSUS_CORS_ORIGIN {0:?} is not a valid HTTP header value")]
    InvalidCorsOrigin(String),
    #[error("failed to bind {addr}: {source}")]
    Bind {
        addr: String,
        source: std::io::Error,
    },
    #[error("failed to initialize TLS: {0}")]
    Tls(#[from] crate::tls::TlsError),
}

/// The bound on [`LogWriter::shutdown`]'s drain, run between graceful HTTP
/// shutdown and background-task/pool teardown (issue #15 architect plan).
/// A documented constant for now, not a `PULSUS_*` var (task-manager
/// resolution: promote to config only when a deployment needs to tune it —
/// the same precedent `writer::config::WriterRuntime`'s own documented
/// constants set).
const WRITER_DRAIN_DEADLINE: Duration = Duration::from_secs(10);

/// Runs one serving process (`all`/`writer`/`reader`) to completion: init
/// tracing, install the metrics recorder, spawn the reconnect loop, build
/// the router, and serve with graceful shutdown. Shutdown ordering
/// (architect plan amendment, extended to the writer by issue #15):
/// graceful stop (accept loop drains in-flight requests — including a
/// sync-ingest request's held-open `FlushWait`) → drain the writer
/// (`LogWriter::shutdown`, bounded by [`WRITER_DRAIN_DEADLINE`]) → abort
/// the reconnect task, then join it → abort the label cache refresh and
/// re-probe tasks (if either was ever started), then join them → only then
/// does `pool_slot` (and the `ChPool` it may hold) drop, so pool teardown
/// never races an in-flight `connect`/`ping` *or* a still-draining writer
/// flush.
pub async fn run(config: Config) -> ExitCode {
    init_tracing(config.log_level);
    // Issue #311: the LogQL template zone comes from configuration, before
    // any query can compile a pipeline. Nothing downstream reads `$TZ` or
    // `/etc/localtime`, so this is the only thing that decides it — and
    // every node sharing this configuration renders identically.
    install_template_timezone(&config);

    // Issue #746 part D: the ClickHouse CA file is read before anything
    // starts, so one that cannot be read stops startup rather than failing
    // every connection attempt after it.
    if let Some(path) = &config.clickhouse.tls_ca_file
        && let Err(err) = pulsus_clickhouse::ca_root_store(path)
    {
        eprintln!("pulsusdb: {err}");
        return ExitCode::FAILURE;
    }
    // Issue #917: the peer CA file likewise, read once, here.
    let peer_roots = match config
        .peer_tls_ca_file
        .as_deref()
        .map(pulsus_clickhouse::ca_root_store)
        .transpose()
    {
        Ok(roots) => roots,
        Err(err) => {
            eprintln!("pulsusdb: PULSUS_PEER_TLS_CA_FILE: {err}");
            return ExitCode::FAILURE;
        }
    };
    // Inbound TLS (issue #174): load the cert/key pair *before* any bind,
    // the peer listener's included (issue #948), so a
    // missing/unreadable/malformed pair is a clean pre-listen startup
    // failure — never a half-started server. `pulsus_config::validate`
    // already rejected any one-sided config (Rule 16), so `tls_paths` is
    // all-or-nothing here.
    let tls_config = match tls_paths(&config) {
        Some((cert_path, key_path)) => match crate::tls::load_server_config(cert_path, key_path) {
            Ok(tls_config) => Some(tls_config),
            Err(source) => {
                eprintln!("pulsusdb: {}", ServeError::Tls(source));
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };
    let metrics = install_metrics_recorder();
    let config = Arc::new(config);
    let pool_slot: Arc<RwLock<Option<Arc<ChPool>>>> = Arc::new(RwLock::new(None));
    // Async-filled at most once by the reconnect loop, same shape as
    // `pool_slot` but a `OnceLock` (no readers before the first write ever
    // race a write — `WriterSink::admit`/`admit_flush` just see `None` and
    // return `Backpressure`, no lock needed) — set *before* `pool_slot` so
    // `/ready`=200 implies the ingest route is live too (issue #15
    // architect plan).
    let writer_slot: Arc<OnceLock<Arc<LogWriter>>> = Arc::new(OnceLock::new());
    // `MetricWriter`'s lifecycle-parity counterpart (issue #26 architect
    // plan): constructed + shutdown-drained alongside `LogWriter`. Wired
    // into `AppState` (via `MetricWriterSink`) and `/v1/metrics` below
    // (issue #27); `/api/v1/write` (Prometheus remote write) still lands
    // in #28. Its flush tasks simply idle (never admitted to) until this
    // slot is filled by the reconnect loop.
    let metric_writer_slot: Arc<OnceLock<Arc<MetricWriter>>> = Arc::new(OnceLock::new());
    // `TraceWriter`'s slot (issue #54): same lifecycle as the other two
    // writer slots — constructed by the reconnect loop in writer-enabled
    // modes, drained alongside them at shutdown.
    let trace_writer_slot: Arc<OnceLock<Arc<TraceWriter>>> = Arc::new(OnceLock::new());
    // `ProfileWriter`'s slot (issue #817), the same lifecycle again.
    let profile_writer_slot: Arc<OnceLock<Arc<ProfileWriter>>> = Arc::new(OnceLock::new());
    // The label cache's async-filled slot (issue #30 architect plan): same
    // shape as `writer_slot`/`metric_writer_slot`, constructed by the
    // reconnect loop only in reader-enabled modes (see `reader_enabled`).
    // `ops::ready` gates on `label_cache.get().is_some_and(|c| c.is_warm())`.
    let label_cache_slot: Arc<OnceLock<Arc<LabelCache>>> = Arc::new(OnceLock::new());
    // Issue #18 part B: the rollup levels the database holds, refreshed
    // every 60 s by a loop the reconnect loop starts beside the label
    // cache's; its handle comes back the same way.
    let rollup_levels_slot = Arc::new(pulsus_read::metrics::rollup::LevelSlot::new());
    let (rollup_levels_tx, rollup_levels_rx) = oneshot::channel();
    let (bill_removal_tx, bill_removal_rx) = oneshot::channel::<JoinHandle<()>>();
    // Issue #778: the read cache, built by the reconnect loop beside the
    // level loop on the reader and `all` roles.
    let read_cache_slot: Arc<OnceLock<Arc<pulsus_read::metrics::read_cache::ReadCache>>> =
        Arc::new(OnceLock::new());
    // The label cache's refresh-loop handle, handed back over a oneshot
    // channel so `run` can abort and join it at shutdown. The reconnect
    // loop is a one-shot bootstrap (see its own doc comment): it runs
    // exactly once per process and spawns at most one of each task, so no
    // duplication or leak risk follows.
    let (label_cache_refresh_tx, label_cache_refresh_rx) = oneshot::channel();
    // The background ClickHouse-endpoint re-probe task's handle, handed back
    // the same way (issue #43 re-probe plan: spawned unconditionally right
    // after `pool_slot` is published — every serving mode holds a pool —
    // and abort+joined in shutdown ordering after the refresh handle).
    let (reprobe_tx, reprobe_rx) = oneshot::channel();
    // Issue #497: the retention the database states, set by the reconnect
    // loop before `pool_slot` publishes.
    let retention_slot: Arc<OnceLock<u32>> = Arc::new(OnceLock::new());
    // Issue #990: the check of the process's memory runs before the listener
    // takes the first request.
    crate::memory_limit::start(config.memory_limit_bytes.map(|limit| limit.0));
    // Issue #917: the recent store, on the `all` role with `PULSUS_PEERS`
    // set and a budget above 0, built before the writer so it holds every
    // sample the writer commits; its expiry loop starts with it.
    let recent_store = recent_store_for(&config);
    // Issue #948: membership, whenever the store is on, a single entry
    // included: the peers this route asks, their call loop and the
    // listener the other members call. A port that cannot be bound stops
    // startup, as the API's does.
    let drained: pulsus_recent::peer::Drained = {
        let slot = Arc::clone(&metric_writer_slot);
        Arc::new(move || slot.get().is_none_or(|writer| writer.queued_bytes() == 0))
    };
    let (peers, membership_tasks) = match start_membership(
        &config,
        recent_store.as_ref(),
        peer_roots,
        tls_config.clone(),
        drained,
        &read_cache_slot,
        &label_cache_slot,
    )
    .await
    {
        Ok(Some((peers, tasks))) => (Some(peers), tasks),
        Ok(None) => (None, Vec::new()),
        Err(err) => {
            eprintln!("pulsusdb: {err}");
            return ExitCode::FAILURE;
        }
    };
    let recent_route = recent_store.as_ref().map(|store| {
        Arc::new(pulsus_read::RecentRoute::new(
            Arc::clone(store),
            config.reader.recent_max_concurrent,
            config.reader.recent_request_warn_bytes.0,
            config.reader.recent_request_limit_bytes.0,
            peers.clone(),
        ))
    });
    let mut recent_tasks: Vec<JoinHandle<()>> = recent_store
        .as_ref()
        .map(|store| spawn_recent_expiry(Arc::clone(store)))
        .into_iter()
        .collect();
    recent_tasks.extend(membership_tasks);
    let reconnect_handle = spawn_reconnect_loop(
        Arc::clone(&pool_slot),
        Arc::clone(&retention_slot),
        WriterSlots {
            log: Arc::clone(&writer_slot),
            metric: Arc::clone(&metric_writer_slot),
            trace: Arc::clone(&trace_writer_slot),
            profile: Arc::clone(&profile_writer_slot),
            recent: recent_store,
        },
        Arc::clone(&label_cache_slot),
        Arc::clone(&config),
        BackgroundHandoff {
            label_cache_refresh: label_cache_refresh_tx,
            reprobe: reprobe_tx,
            rollup_levels: rollup_levels_tx,
            bill_removal: bill_removal_tx,
            rollup_slot: Arc::clone(&rollup_levels_slot),
            read_cache_slot: Arc::clone(&read_cache_slot),
            peers: peers.clone(),
        },
        REQUIRED_SERVER_NAMES,
    );

    // The live-tail shutdown signal (issue #74): fired inside the
    // graceful-shutdown future below so every tail poll/send loop breaks
    // BEFORE `axum::serve` waits on in-flight connections — a long-lived
    // WebSocket can never wedge the shutdown ordering that follows
    // (writer drain, background-task teardown).
    let (tail_shutdown_tx, tail_shutdown_rx) = tokio::sync::watch::channel(false);

    let state = AppState {
        pool: Arc::clone(&pool_slot),
        retention_days: Arc::clone(&retention_slot),
        config: Arc::clone(&config),
        metrics,
        build: BuildInfo::from_build_env(),
        writer: Arc::new(WriterSink::new(Arc::clone(&writer_slot))),
        metric_writer: Arc::new(MetricWriterSink::new(Arc::clone(&metric_writer_slot))),
        trace_writer: Arc::new(TraceWriterSink::new(Arc::clone(&trace_writer_slot))),
        profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::clone(
            &profile_writer_slot,
        ))),
        label_cache: Arc::clone(&label_cache_slot),
        rollup_levels: Arc::clone(&rollup_levels_slot),
        graph_target: pulsus_read::GraphTargetCache::default(),
        read_cache: Arc::clone(&read_cache_slot),
        eval_gate: Arc::new(pulsus_read::EvalGate::new(
            config.reader.query_eval_concurrency,
        )),
        started_at: std::time::SystemTime::now(),
        tail: Arc::new(crate::app::TailRuntime::new(
            tail_shutdown_rx,
            config.reader.tail_max_connections,
        )),
        request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
        recent: recent_route,
    };

    let router = match app::build_router(state, &config) {
        Ok(router) => router,
        Err(err) => {
            eprintln!("pulsusdb: {err}");
            shutdown_background_tasks(
                reconnect_handle,
                label_cache_refresh_rx,
                reprobe_rx,
                rollup_levels_rx,
                bill_removal_rx,
            )
            .await;
            stop_recent_tasks(recent_tasks).await;
            return ExitCode::FAILURE;
        }
    };

    let addr = format!("{}:{}", config.host, config.port);
    let listener = match TcpListener::bind(&addr).await {
        Ok(listener) => listener,
        Err(source) => {
            eprintln!("pulsusdb: {}", ServeError::Bind { addr, source });
            shutdown_background_tasks(
                reconnect_handle,
                label_cache_refresh_rx,
                reprobe_rx,
                rollup_levels_rx,
                bill_removal_rx,
            )
            .await;
            stop_recent_tasks(recent_tasks).await;
            return ExitCode::FAILURE;
        }
    };

    let proto = if tls_config.is_some() {
        "https"
    } else {
        "http"
    };
    log_listening(&addr, &config, proto);

    // Both arms share the identical graceful-shutdown future and ordering
    // contract; only the listener differs. The `None` arm is today's
    // plaintext path, unchanged. Both serve the router with each
    // connection's address, which a refused push's log line names (issue
    // #901).
    let service = crate::refused_push::with_peer(router);
    let serve_result = match tls_config {
        Some(tls_config) => {
            axum::serve(crate::tls::TlsListener::new(listener, tls_config), service)
                .with_graceful_shutdown(async move {
                    shutdown_signal().await;
                    // Break every live-tail loop first (issue #74): axum's
                    // graceful stop waits for in-flight connections, and an
                    // upgraded WebSocket is in-flight until its handler
                    // returns.
                    let _ = tail_shutdown_tx.send(true);
                })
                .await
        }
        None => {
            axum::serve(listener, service)
                .with_graceful_shutdown(async move {
                    shutdown_signal().await;
                    // Break every live-tail loop first (issue #74): axum's
                    // graceful stop waits for in-flight connections, and an
                    // upgraded WebSocket is in-flight until its handler
                    // returns.
                    let _ = tail_shutdown_tx.send(true);
                })
                .await
        }
    };
    if let Err(err) = serve_result {
        tracing::error!(error = %err, "server exited with an error");
    }

    // Drain any still-buffered/in-flight writer generations (async-mode
    // admits that never had a request-scoped `FlushWait` to hold graceful
    // shutdown open for) before the background tasks stop and
    // `pool_slot` drops (issue #15 architect plan). A no-op when this
    // process never mounted the writer (`writer_slot` stays empty).
    if let Some(writer) = writer_slot.get() {
        writer.shutdown(WRITER_DRAIN_DEADLINE).await;
    }
    // Same drain, same deadline, for `MetricWriter` (issue #26) — a no-op
    // when this process never mounted the writer subsystem.
    if let Some(metric_writer) = metric_writer_slot.get() {
        metric_writer.shutdown(WRITER_DRAIN_DEADLINE).await;
    }
    // And for `TraceWriter` (issue #54), same contract.
    if let Some(trace_writer) = trace_writer_slot.get() {
        trace_writer.shutdown(WRITER_DRAIN_DEADLINE).await;
    }
    // And for `ProfileWriter` (issue #817).
    if let Some(profile_writer) = profile_writer_slot.get() {
        profile_writer.shutdown(WRITER_DRAIN_DEADLINE).await;
    }

    shutdown_background_tasks(
        reconnect_handle,
        label_cache_refresh_rx,
        reprobe_rx,
        rollup_levels_rx,
        bill_removal_rx,
    )
    .await;

    stop_recent_tasks(recent_tasks).await;

    ExitCode::SUCCESS
}

/// Stops the reconnect task, then (if one was ever spawned) the label cache
/// refresh task, then (if one was ever spawned) the background re-probe
/// task — in that order, and always joined (never just
/// aborted-and-dropped) so callers never race `pool_slot`'s teardown
/// against an in-flight `connect`/`ping`/refresh sweep/re-probe pass.
/// Shared by the two pre-listen startup failure paths above and the normal
/// end-of-`run` shutdown path, so the ordering contract lives in exactly
/// one place.
async fn shutdown_background_tasks(
    reconnect_handle: JoinHandle<()>,
    label_cache_refresh_rx: oneshot::Receiver<JoinHandle<()>>,
    reprobe_rx: oneshot::Receiver<JoinHandle<()>>,
    rollup_levels_rx: oneshot::Receiver<[JoinHandle<()>; 2]>,
    bill_removal_rx: oneshot::Receiver<JoinHandle<()>>,
) {
    reconnect_handle.abort();
    let _ = reconnect_handle.await;

    // By now the reconnect task's fate (finished, or aborted mid-flight) is
    // sealed, so the sender side of `label_cache_refresh_rx`/`reprobe_rx`
    // has either already sent (task running) or been dropped
    // (writer-only/no-reader mode, or aborted before its first successful
    // pass) — these `.await`s therefore resolve immediately either way,
    // never hanging.
    if let Ok(refresh_handle) = label_cache_refresh_rx.await {
        refresh_handle.abort();
        let _ = refresh_handle.await;
    }
    // The re-probe task is spawned unconditionally the instant `pool_slot`
    // is published (issue #43 re-probe plan), so `reprobe_rx` only ever
    // fails to resolve here if the reconnect loop was aborted before its
    // first successful pass — same "never started" case the refresh
    // receiver above already handles.
    if let Ok(reprobe_handle) = reprobe_rx.await {
        reprobe_handle.abort();
        let _ = reprobe_handle.await;
    }
    // Issue #18 part B: the rollup level loop, started beside the label
    // cache's refresh loop and stopped as it is.
    // So is the loop that reads who has a source of bills.
    if let Ok(handles) = rollup_levels_rx.await {
        for handle in handles {
            handle.abort();
            let _ = handle.await;
        }
    }
    // Issue #1043: stopped between a look and its removal, it sends nothing.
    if let Ok(removal_handle) = bill_removal_rx.await {
        removal_handle.abort();
        let _ = removal_handle.await;
    }
}

/// Issue #917: the recent store this process keeps — on the `all` role,
/// with `PULSUS_PEERS` set and `PULSUS_RECENT_METRICS_BYTES` above 0 — or
/// `None`. A writer-only process has no reader to use one, and a
/// reader-only one commits nothing it could vouch for.
pub(crate) fn recent_store_for(config: &Config) -> Option<Arc<PromqlStore>> {
    (config.mode == Mode::All
        && !config.peers.is_empty()
        && config.reader.recent_metrics_bytes.0 > 0)
        .then(|| {
            Arc::new(PromqlStore::new(StoreConfig {
                budget_bytes: config.reader.recent_metrics_bytes.0,
                started_ms: wall_ms(),
            }))
        })
}

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Issue #917: drops what has left the recent store's window, every
/// [`EXPIRY_EVERY`].
fn spawn_recent_expiry(store: Arc<PromqlStore>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(EXPIRY_EVERY);
        loop {
            tick.tick().await;
            store.expire(wall_ms());
        }
    })
}

/// Stops the recent store's expiry loop, and with other servers listed
/// the status pull and the peer listener, as the label cache's refresh
/// loop is stopped: aborted, then joined.
async fn stop_recent_tasks(handles: Vec<JoinHandle<()>>) {
    for handle in handles {
        handle.abort();
        let _ = handle.await;
    }
}

/// Issue #917: this server's view of `PULSUS_PEERS`. The calls use TLS
/// exactly when the API does, trusting `roots` (`PULSUS_PEER_TLS_CA_FILE`,
/// read at startup) or, with no file set, the public roots.
fn peer_config(config: &Config, roots: Option<rustls::RootCertStore>) -> PeerConfig {
    let tls = tls_paths(config).map(|_| client_tls(roots));
    PeerConfig::new(
        config.peer_self.as_deref().unwrap_or_default(),
        config
            .peers
            .iter()
            .filter_map(|e| e.split_once('='))
            .map(|(name, address)| (name.to_string(), address.to_string()))
            .collect(),
        tls,
        concat!(env!("PULSUS_VERSION"), " (", env!("PULSUS_GIT_SHA"), ")"),
    )
}

/// The membership one process runs: its peers, and the tasks of its call
/// loop and listener.
pub(crate) type Membership = (Arc<Peers>, Vec<JoinHandle<()>>);

/// Issue #948: membership, on whenever the recent store is (the `all`
/// role, `PULSUS_PEERS` set and a store budget above 0), a single entry
/// included: builds the peers, starts their call loop, and binds the
/// listener on `PULSUS_PEER_LISTEN`, else this server's own entry, with
/// `read_cache` as the slot its cache calls are answered from. `None` with
/// no store.
pub(crate) async fn start_membership(
    config: &Config,
    store: Option<&Arc<PromqlStore>>,
    roots: Option<rustls::RootCertStore>,
    tls: Option<Arc<rustls::ServerConfig>>,
    drained: pulsus_recent::peer::Drained,
    read_cache: &Arc<OnceLock<Arc<pulsus_read::metrics::read_cache::ReadCache>>>,
    label_cache: &Arc<OnceLock<Arc<LabelCache>>>,
) -> Result<Option<Membership>, ServeError> {
    start_membership_with(
        config,
        store,
        roots,
        tls,
        drained,
        read_cache,
        label_cache,
        pulsus_recent::members::Timings::production(),
        None,
    )
    .await
}

/// [`start_membership`] with `timings` and, when set, `incarnation`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_membership_with(
    config: &Config,
    store: Option<&Arc<PromqlStore>>,
    roots: Option<rustls::RootCertStore>,
    tls: Option<Arc<rustls::ServerConfig>>,
    drained: pulsus_recent::peer::Drained,
    read_cache: &Arc<OnceLock<Arc<pulsus_read::metrics::read_cache::ReadCache>>>,
    label_cache: &Arc<OnceLock<Arc<LabelCache>>>,
    timings: pulsus_recent::members::Timings,
    incarnation: Option<u64>,
) -> Result<Option<Membership>, ServeError> {
    start_membership_on(
        config,
        store,
        roots,
        tls,
        drained,
        read_cache,
        label_cache,
        timings,
        incarnation,
        None,
    )
    .await
}

/// [`start_membership_with`] serving on `listener` when one is given,
/// already bound, else binding the configured address.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_membership_on(
    config: &Config,
    store: Option<&Arc<PromqlStore>>,
    roots: Option<rustls::RootCertStore>,
    tls: Option<Arc<rustls::ServerConfig>>,
    drained: pulsus_recent::peer::Drained,
    read_cache: &Arc<OnceLock<Arc<pulsus_read::metrics::read_cache::ReadCache>>>,
    label_cache: &Arc<OnceLock<Arc<LabelCache>>>,
    timings: pulsus_recent::members::Timings,
    incarnation: Option<u64>,
    listener: Option<TcpListener>,
) -> Result<Option<Membership>, ServeError> {
    let Some(store) = store else {
        return Ok(None);
    };
    let mut cfg = peer_config(config, roots);
    cfg.timings = timings;
    cfg.store = Some(Arc::clone(store));
    cfg.drained = drained;
    cfg.incarnation = incarnation;
    let peers = Peers::new(cfg);
    let state = crate::peer_api::listener_state(
        store,
        &peers,
        config.reader.peer_max_concurrent,
        config.reader.recent_request_limit_bytes.0,
        read_cache,
        label_cache,
    );
    let listener = match listener {
        Some(listener) => crate::peer_api::serve_on(listener, tls, state),
        None => crate::peer_api::bind_and_serve(&peer_listen(config), tls, state).await?,
    };
    Ok(Some((
        Arc::clone(&peers),
        vec![peers.spawn_pull(), listener],
    )))
}

/// Issue #917: `PULSUS_PEER_LISTEN`, or this server's own `PULSUS_PEERS`
/// entry.
fn peer_listen(config: &Config) -> String {
    config.peer_listen.clone().unwrap_or_else(|| {
        let me = config.peer_self.as_deref().unwrap_or_default();
        config
            .peers
            .iter()
            .filter_map(|e| e.split_once('='))
            .find(|(name, _)| *name == me)
            .map(|(_, address)| address.to_string())
            .unwrap_or_default()
    })
}

/// Initial backoff before retrying a failed `ChPool::connect`.
const INITIAL_BACKOFF: Duration = Duration::from_millis(500);
/// Cap on the reconnect backoff so a persistently-unreachable ClickHouse
/// still gets retried at a bounded interval.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// A failure from either half of [`ensure_schema_then_connect`] — the
/// reconnect loop only needs to log and retry the whole sequence, never
/// branch on kind.
#[derive(Debug, Error)]
enum StartupError {
    #[error("bootstrap connect failed: {0}")]
    Bootstrap(ChError),
    #[error("schema check failed: {0}")]
    Schema(SchemaError),
    #[error("clickhouse pool connect failed: {0}")]
    Pool(ChError),
    /// Issue #603: the server does not have a setting or function this build
    /// sends. **Terminal, not transient**: a name the server lacks is not
    /// going to appear, so the bootstrap task returns, nothing publishes, and
    /// `/ready` stays `503` — the same treatment the consistency-config
    /// violation gets.
    #[error("clickhouse is missing required names: {0:?}")]
    MissingServerNames(Vec<&'static str>),
    /// The configured database does not exist and this process does not
    /// create it — `schema/schema.sh` does.
    ///
    /// **Retried, unlike [`StartupError::MissingServerNames`].** A missing
    /// name will not appear; a schema will, the moment someone runs the
    /// script. The chart's init Job and the serving Deployments carry no
    /// ordering between them, so a server that started first must converge
    /// rather than need a restart. The retry warning carries this message,
    /// so every attempt says which command to run.
    #[error(
        "clickhouse database {0:?} does not exist: build it with \
         `schema/schema.sh` (set PULSUS_RETENTION_DAYS, and PULSUS_CLUSTER for \
         the clustered variant)"
    )]
    SchemaAbsent(String),
    /// Issue #497: the configured database states no retention. Retried, for
    /// [`StartupError::SchemaAbsent`]'s reason: a run of the script fixes it.
    #[error(
        "clickhouse database {db:?} states no retention (its comment is {comment:?}, \
         not `retention_days=<N>`): rebuild it with `schema/schema.sh` and \
         PULSUS_RETENTION_DAYS set"
    )]
    RetentionAbsent { db: String, comment: String },
    /// Issue #497: the cluster's hosts do not state one retention. Retried:
    /// a host coming back, or a rebuild, fixes it.
    #[error(
        "clickhouse database {db:?} does not state one retention on every host \
         of the cluster ({detail}): rebuild it with `schema/schema.sh` and \
         PULSUS_RETENTION_DAYS set"
    )]
    RetentionDisagrees { db: String, detail: String },
}

/// The transient halves of a name check map onto the failures the reconnect
/// loop already retries; a missing name does not (issue #603).
impl From<NameCheckError> for StartupError {
    fn from(err: NameCheckError) -> Self {
        match err {
            NameCheckError::Connect(error) => StartupError::Bootstrap(error),
            NameCheckError::Statement(error) => StartupError::Schema(error),
            NameCheckError::Missing(names) => StartupError::MissingServerNames(names),
            NameCheckError::SchemaAbsent(db) => StartupError::SchemaAbsent(db),
            NameCheckError::RetentionAbsent { db, comment } => {
                StartupError::RetentionAbsent { db, comment }
            }
            NameCheckError::RetentionDisagrees { db, detail } => {
                StartupError::RetentionDisagrees { db, detail }
            }
        }
    }
}

/// The per-signal writer slots the reconnect loop fills (all three
/// together, before `pool_slot` — see [`spawn_reconnect_loop`]) in
/// writer-enabled modes. A bundling struct rather than three loose
/// parameters: the slots share one lifecycle and always travel together
/// (and clippy's `too_many_arguments` agrees).
struct WriterSlots {
    log: Arc<OnceLock<Arc<LogWriter>>>,
    metric: Arc<OnceLock<Arc<MetricWriter>>>,
    trace: Arc<OnceLock<Arc<TraceWriter>>>,
    profile: Arc<OnceLock<Arc<ProfileWriter>>>,
    /// Issue #917: the recent store the metric writer fills, when this
    /// process keeps one.
    recent: Option<Arc<PromqlStore>>,
}

/// The one-shot channels the reconnect loop hands its spawned background
/// tasks back over, so `run` can abort and join them at shutdown. A bundling
/// struct rather than two loose parameters, for [`WriterSlots`]' reason:
/// they share one lifecycle and always travel together.
struct BackgroundHandoff {
    label_cache_refresh: oneshot::Sender<JoinHandle<()>>,
    reprobe: oneshot::Sender<JoinHandle<()>>,
    /// Issue #18 part B: the handles of the rollup level loop, and of the one
    /// that reads who has a source of bills.
    rollup_levels: oneshot::Sender<[JoinHandle<()>; 2]>,
    /// Issue #1043: the daily removal of old bill lines.
    bill_removal: oneshot::Sender<JoinHandle<()>>,
    /// Issue #18 part B: the slot that loop fills.
    rollup_slot: Arc<pulsus_read::metrics::rollup::LevelSlot>,
    /// Issue #778: the read cache's slot, set beside the level loop.
    read_cache_slot: Arc<OnceLock<Arc<pulsus_read::metrics::read_cache::ReadCache>>>,
    /// Issue #917 stage 3: the other servers the read cache asks on a miss,
    /// when `PULSUS_PEERS` names any.
    peers: Option<Arc<Peers>>,
}

/// Reads who has a source of bills, on a client over the shared pool.
fn spawn_tenants_loop(
    pool: &Arc<ChPool>,
    config: &Config,
    slot: &pulsus_read::metrics::rollup::LevelSlot,
) -> Result<JoinHandle<()>, pulsus_clickhouse::ChError> {
    use pulsus_read::languages;
    let client = ChClient::from_shared_pool(Arc::clone(pool), config.query_timeout.0)
        .with_consistency(consistency_from(config))?;
    let (client, database) = (Arc::new(client), config.clickhouse.database.clone());
    let read = move || {
        let (client, database) = (Arc::clone(&client), database.clone());
        async move { languages::read_tenants(&client, &database).await }
    };
    Ok(languages::spawn_tenants_loop(
        Arc::clone(&slot.language_tenants),
        read,
        languages::TENANTS_REFRESH,
    ))
}

/// Background task: repeatedly checks the server's preconditions and then
/// connects the serving `ChPool`, retrying the whole sequence with capped
/// exponential backoff until it succeeds, then stores the pool and exits.
/// `ChPool::connect` pings fail-fast on any failure, so a cold or
/// unreachable ClickHouse must never block startup — `/ready` reports 503
/// while `pool_slot` is `None` and reflects live ping results once this
/// loop's first successful pass lands.
fn spawn_reconnect_loop(
    pool_slot: Arc<RwLock<Option<Arc<ChPool>>>>,
    retention_slot: Arc<OnceLock<u32>>,
    writer_slots: WriterSlots,
    label_cache_slot: Arc<OnceLock<Arc<LabelCache>>>,
    config: Arc<Config>,
    handoff: BackgroundHandoff,
    required: &'static [(&'static str, NameCatalogue)],
) -> JoinHandle<()> {
    let BackgroundHandoff {
        label_cache_refresh: label_cache_refresh_tx,
        reprobe: reprobe_tx,
        rollup_levels: rollup_levels_tx,
        bill_removal: bill_removal_tx,
        rollup_slot,
        read_cache_slot,
        peers,
    } = handoff;
    tokio::spawn(async move {
        let mut backoff = INITIAL_BACKOFF;
        // Issue #803: the bootstrap pool the startup checks read over, kept
        // across iterations so each one's binding is the next server in the
        // pool's rotation, and a server failure demotes that server for the
        // next attempt. Dropped once the serving pool is published.
        let mut bootstrap: Option<Arc<ChPool>> = None;
        loop {
            match ensure_schema_then_connect(&config, required, &mut bootstrap).await {
                Ok((pool, retention_days)) => {
                    drop(bootstrap.take());
                    tracing::info!(
                        retention_days,
                        "clickhouse schema ready; pool established; retention read from the database"
                    );
                    // Issue #497: set before any slot below publishes, so a
                    // handler that sees the pool sees the retention too.
                    let _ = retention_slot.set(retention_days);
                    let pool = Arc::new(pool);
                    // Construct and store the writer(s) *before* the pool
                    // (issue #15 architect plan): `/ready`=200 (which gates
                    // on `pool_slot`) must imply the ingest route is live
                    // too, not just that the reader's pool exists.
                    if writer_enabled(&config) {
                        // Issue #114: install the consistency policy on the
                        // shared writer client (fallible — validates the
                        // quorum/deadline invariant). A config-invariant
                        // violation is non-self-healing (unlike the transient
                        // connect/schema failures that log-and-backoff), so
                        // it terminates the bootstrap task: the writer/cache
                        // never publish and `/ready` stays 503. In the real
                        // binary this is unreachable — `pulsus_config::load`
                        // already rejected it — but the type enforces it.
                        let client = match ChClient::from_shared_pool(
                            Arc::clone(&pool),
                            config.query_timeout.0,
                        )
                        .with_consistency(consistency_from(&config))
                        {
                            Ok(client) => Arc::new(client),
                            Err(error) => {
                                tracing::error!(
                                    error = %error,
                                    "invalid clickhouse consistency config"
                                );
                                return;
                            }
                        };
                        let writer = Arc::new(LogWriter::new_with_tables(
                            client.clone(),
                            &config.writer,
                            writer_tables_from(&config),
                        ));
                        // `spawn_reconnect_loop` is a one-shot bootstrap
                        // that `return`s on this, its first successful
                        // pass (see this fn's own doc comment) — the slot
                        // can therefore never already be set, so a `set`
                        // failure is unreachable.
                        let _ = writer_slots.log.set(writer);

                        // `MetricWriter` (issue #26 architect plan): same
                        // client, same lifecycle gate — shares one
                        // ClickHouse connection pool with `LogWriter`
                        // rather than opening a second one.
                        let metric_writer = Arc::new(match &writer_slots.recent {
                            Some(store) => MetricWriter::new_with_recent(
                                client.clone(),
                                &config.writer,
                                pulsus_model::ACTIVITY_BUCKET_MS,
                                metric_writer_tables_from(&config),
                                Arc::clone(store),
                            ),
                            None => MetricWriter::new_with_tables(
                                client.clone(),
                                &config.writer,
                                pulsus_model::ACTIVITY_BUCKET_MS,
                                metric_writer_tables_from(&config),
                            ),
                        });
                        let _ = writer_slots.metric.set(metric_writer);

                        // `TraceWriter` (issue #54): same shared client,
                        // same lifecycle gate as the other two writers.
                        let trace_writer = Arc::new(TraceWriter::new_with_tables(
                            client.clone(),
                            &config.writer,
                            trace_writer_tables_from(&config),
                        ));
                        let _ = writer_slots.trace.set(trace_writer);

                        // `ProfileWriter` (issue #817): the same again.
                        let profile_writer = Arc::new(ProfileWriter::new_with_tables(
                            client,
                            &config.writer,
                            profile_writer_tables_from(&config),
                        ));
                        let _ = writer_slots.profile.set(profile_writer);

                        // Issue #1043: the bill lines that no report can
                        // read any more.
                        match storage_over::<CostQl>(Arc::clone(&pool), &config, None) {
                            Ok(Storage { client, tables }) => {
                                let removal =
                                    spawn_removal::<CostQl>(client, tables, Times::default());
                                let _ = bill_removal_tx.send(removal);
                            }
                            Err(error) => {
                                tracing::error!(%error, "invalid clickhouse consistency config");
                                return;
                            }
                        }
                    }
                    // The label cache (issue #30 architect plan; code-review
                    // round-1 fix): built and stored *before* `pool_slot` is
                    // published, mirroring the writer-before-pool precedent
                    // above (issue #15) for the identical reason —
                    // `/ready`'s pool check runs first, but on the
                    // multi-threaded runtime another task can observe
                    // `pool_slot = Some` the instant this line below runs,
                    // with nothing forcing it to also observe
                    // `label_cache_slot` already set; `label_cache_ready`
                    // maps an unset slot to 200 (the correct behavior for
                    // writer mode), so a `None` slot here would let a
                    // concurrent `/ready` probe pass before the cache even
                    // exists. Publishing the slot first closes that window:
                    // `pool_slot = Some` now implies `label_cache_slot =
                    // Some(cache)` by construction, so `/ready` only ever
                    // needs `label_cache_ready` + `LabelCache::is_warm` to
                    // gate the rest (cold-cache "label cache warming" 503
                    // for the whole first sweep).
                    if reader_enabled(&config) {
                        // Issue #114: the label cache's shared client also
                        // installs the consistency policy (fallible). Same
                        // non-self-healing termination as the writer above.
                        let cache = match build_label_cache(Arc::clone(&pool), &config) {
                            // Issue #946: with membership on, the label
                            // cache copies its source's
                            // (`members::label_source`).
                            Ok(cache) => Arc::new(match &peers {
                                Some(peers) => cache.with_peers(
                                    Arc::clone(peers),
                                    config.reader.recent_request_limit_bytes.0,
                                    config.query_timeout.0,
                                ),
                                None => cache,
                            }),
                            Err(error) => {
                                tracing::error!(
                                    error = %error,
                                    "invalid clickhouse consistency config"
                                );
                                return;
                            }
                        };
                        let _ = label_cache_slot.set(Arc::clone(&cache));
                        let refresh_handle =
                            pulsus_read::spawn_refresh_loop(cache, config.reader.cache_ttl.0);
                        let _ = label_cache_refresh_tx.send(refresh_handle);
                        // Issue #18 part B: the rollup level loop, on a
                        // client over the same shared pool.
                        match ChClient::from_shared_pool(Arc::clone(&pool), config.query_timeout.0)
                            .with_consistency(consistency_from(&config))
                        {
                            Ok(client) => {
                                // Issue #778: the read cache and its 5 s
                                // poll, when its budget is above 0 and the
                                // allocator took the settings it needs.
                                if pulsus_server::allocator::prepare_read_cache(
                                    config.reader.read_cache_bytes.0,
                                ) && let Ok(poll_client) = ChClient::from_shared_pool(
                                    Arc::clone(&pool),
                                    config.query_timeout.0,
                                )
                                .with_consistency(consistency_from(&config))
                                {
                                    use pulsus_read::metrics::read_cache;
                                    let mut cache =
                                        read_cache::ReadCache::new(read_cache::ReadCacheConfig {
                                            budget_bytes: config.reader.read_cache_bytes.0,
                                            tenant_share_pct: config.reader.read_cache_tenant_share,
                                            clustered: config.cluster.is_some(),
                                        });
                                    // Issue #917 stage 3: a miss asks the
                                    // other servers for their entry.
                                    if let Some(peers) = &peers {
                                        cache = cache.with_peers(Arc::new(
                                            pulsus_read::metrics::promql_cache_peer::PeerEntries::new(
                                                Arc::clone(peers),
                                                config.reader.recent_request_warn_bytes.0,
                                                config.reader.recent_request_limit_bytes.0,
                                            ),
                                        ));
                                    }
                                    let cache = Arc::new(cache);
                                    let _ = read_cache_slot.set(Arc::clone(&cache));
                                    // Detached: it holds no connection
                                    // between polls and ends with the
                                    // process.
                                    let _poll = read_cache::spawn_poll_loop(
                                        cache,
                                        poll_client,
                                        config.clickhouse.database.clone(),
                                        config.cluster.clone(),
                                        Arc::clone(&rollup_slot),
                                    );
                                }
                                let tenants_handle =
                                    match spawn_tenants_loop(&pool, &config, &rollup_slot) {
                                        Ok(handle) => handle,
                                        Err(error) => {
                                            tracing::error!(
                                                error = %error,
                                                "invalid clickhouse consistency config"
                                            );
                                            return;
                                        }
                                    };
                                let levels_handle = pulsus_read::metrics::rollup::spawn_level_loop(
                                    rollup_slot,
                                    client,
                                    config.clickhouse.database.clone(),
                                    config.dist_suffix.clone(),
                                    config.cluster.clone(),
                                );
                                let _ = rollup_levels_tx.send([levels_handle, tenants_handle]);
                            }
                            Err(error) => {
                                tracing::error!(
                                    error = %error,
                                    "invalid clickhouse consistency config"
                                );
                                return;
                            }
                        }
                    }
                    *pool_slot.write().await = Some(Arc::clone(&pool));
                    // Issue #43 re-probe: spawned unconditionally right
                    // after `pool_slot` publication — every serving mode
                    // (`all`/`writer`/`reader`) holds a pool, so demoted
                    // endpoints must recover in all of them, not just when
                    // reader-specific features are enabled.
                    let reprobe_handle = spawn_reprobe_loop(Arc::clone(&pool));
                    // The receiver may already be gone (e.g. `run` is tearing
                    // down after a pre-listen failure); in that case there is
                    // nothing left to hand the handle to, so drop it — the
                    // task itself keeps running detached until the process
                    // exits. Same reasoning as `label_cache_refresh_tx` above.
                    let _ = reprobe_tx.send(reprobe_handle);
                    return;
                }
                // Issue #603: a name the server does not have is terminal,
                // not transient. Log it naming every absent name and return:
                // no writer or pool slot publishes and `/ready` stays `503`,
                // exactly as a consistency-config violation is treated.
                Err(StartupError::MissingServerNames(names)) => {
                    tracing::error!(
                        missing = ?names,
                        "clickhouse is missing names this build sends; refusing to serve"
                    );
                    return;
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        backoff_ms = backoff.as_millis() as u64,
                        "clickhouse startup step failed; retrying"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = std::cmp::min(backoff * 2, MAX_BACKOFF);
                }
            }
        }
    })
}

/// Whether this process mounts the writer subsystem (`docs/architecture.md
/// §1`'s mode table: `all`/`writer` mount ingestion APIs, `reader` does
/// not) — the reconnect loop's gate on constructing a `LogWriter` at all
/// (issue #15 architect plan). Pure so the gate is unit-tested without
/// touching the network.
fn writer_enabled(cfg: &Config) -> bool {
    matches!(cfg.mode, Mode::All | Mode::Writer)
}

/// `Some((cert, key))` iff BOTH `tls_cert` and `tls_key` are set — the
/// inbound-TLS selection rule (issue #174): both set ⇒ the one listener is
/// TLS-only, both unset ⇒ plaintext. One-sided configs never reach here
/// (`pulsus_config::validate` Rule 16 rejects them at startup), so mapping
/// them to `None` is defensive, not a reachable third mode. Pure so the
/// selection is unit-tested, mirroring [`writer_enabled`]'s idiom.
fn tls_paths(cfg: &Config) -> Option<(&str, &str)> {
    match (cfg.tls_cert.as_deref(), cfg.tls_key.as_deref()) {
        (Some(cert), Some(key)) => Some((cert, key)),
        _ => None,
    }
}

/// Whether this process mounts the reader subsystem (`docs/architecture.md
/// §1`'s mode table: `all`/`reader` mount query APIs, `writer` does not) —
/// the reconnect loop's gate on constructing a [`LabelCache`] at all (issue
/// #30 architect plan). Pure so the gate is unit-tested without touching
/// the network, mirroring [`writer_enabled`]'s idiom.
pub(crate) fn reader_enabled(cfg: &Config) -> bool {
    matches!(cfg.mode, Mode::All | Mode::Reader)
}

/// One attempt at "check the preconditions, then connect the serving pool"
/// — the unit the reconnect loop retries as a whole. Retrying the pair
/// together (rather than caching a one-off "checked" flag) keeps this
/// self-healing: a pool connect that fails after a successful check is
/// simply checked again, and both checks are reads.
///
/// **The checks are one read request (issue #803)**, over `bootstrap`, the
/// loop's bootstrap pool, connected here when it is `None`. A server that
/// fails them is demoted and the checks run once more at once on another;
/// any other error goes to the loop's backoff, and the next iteration's
/// binding is the next server in the pool's rotation.
///
/// **This process creates no schema.** `schema/schema.sh` does. An absent
/// database is reported as such, naming the script, rather than becoming
/// `UNKNOWN_DATABASE` out of the pool connect.
async fn ensure_schema_then_connect(
    config: &Config,
    required: &'static [(&'static str, NameCatalogue)],
    bootstrap: &mut Option<Arc<ChPool>>,
) -> Result<(ChPool, u32), StartupError> {
    let pool = match bootstrap {
        Some(pool) => Arc::clone(pool),
        None => {
            let pool = Arc::new(
                ChPool::connect(bootstrap_conn_config_from(config))
                    .await
                    .map_err(StartupError::Bootstrap)?,
            );
            *bootstrap = Some(Arc::clone(&pool));
            pool
        }
    };
    let retention_days = startup_checks(&pool, config, required).await?;
    let pool = ChPool::connect(conn_config_from(config))
        .await
        .map_err(StartupError::Pool)?;
    Ok((pool, retention_days))
}

/// The startup checks as one read request (issue #803): one client of the
/// bootstrap pool, bound to one server, runs the version gate, the name
/// check, the retention read and the look for the emissions' tables; when
/// that server fails, the whole sequence runs once more on another healthy
/// one.
async fn startup_checks(
    pool: &Arc<ChPool>,
    config: &Config,
    required: &'static [(&'static str, NameCatalogue)],
) -> Result<u32, NameCheckError> {
    run_read_request(
        pool,
        |avoid| async move {
            let client = match ChClient::from_shared_pool_avoiding(
                Arc::clone(pool),
                config.query_timeout.0,
                avoid,
            )
            .with_consistency(consistency_from(config))
            {
                Ok(client) => client,
                Err(error) => return Attempt::failed_to_start(NameCheckError::Connect(error)),
            };
            let result = async {
                // Issue #603: FIRST — no name is sent before it is known to
                // exist.
                check_server_names(&client, required).await?;
                // Issue #497: the retention comes from the database, never
                // a setting.
                let retention_days = read_schema_retention(&client, config).await?;
                crate::chconfig::look_for_carbon_tables(&client, config).await?;
                Ok(retention_days)
            }
            .await;
            Attempt {
                result,
                failure: client.server_failure(),
            }
        },
        |f| NameCheckError::Connect(ChError::from(f)),
    )
    .await
}

/// Initializes the global `tracing` subscriber from `cfg.log_level`
/// (`PULSUS_LOG_LEVEL`, already parsed by `pulsus-config` — the single
/// source for that env var). `tracing`'s global subscriber is a
/// process-global singleton, so a second call (e.g. across tests in one
/// binary) is expected to fail; that failure is ignored rather than
/// propagated, matching the metrics recorder's same caveat below.
fn init_tracing(log_level: LogLevel) {
    let directive = match log_level {
        LogLevel::Error => "error",
        LogLevel::Warn => "warn",
        LogLevel::Info => "info",
        LogLevel::Debug => "debug",
        LogLevel::Trace => "trace",
    };
    let filter = EnvFilter::try_new(directive).unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

/// Installs the process-global Prometheus recorder. The recorder is a
/// process-global singleton (`metrics::set_global_recorder`); a second
/// install attempt within the same process is expected to fail (multiple
/// tests in one binary), in which case a standalone, unlinked handle is
/// returned instead of a hard startup error — `/metrics` still renders
/// (empty) rather than the process refusing to start.
fn install_metrics_recorder() -> PrometheusHandle {
    match PrometheusBuilder::new().install_recorder() {
        Ok(handle) => handle,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "prometheus recorder already installed for this process; using a standalone handle"
            );
            PrometheusBuilder::new().build_recorder().handle()
        }
    }
}

/// Installs `reader.template_timezone` as the process's LogQL template
/// zone (issue #311). The zone is process-global — server configuration,
/// fixed for the process lifetime — so, exactly like the Prometheus
/// recorder above, a second install within one process (several tests in
/// one binary) is expected rather than fatal. It is only *reported* when
/// the second install disagrees with the first, since a real process
/// installs one configuration once.
fn install_template_timezone(config: &Config) {
    let tz = config.reader.template_timezone;
    match pulsus_read::logql::template::install_template_timezone(tz.tz()) {
        Ok(()) => tracing::info!(
            template_timezone = tz.name(),
            "LogQL template time functions render in the configured timezone"
        ),
        Err(err) if err.installed != err.attempted => tracing::warn!(
            error = %err,
            "LogQL template timezone left at the already-installed zone"
        ),
        Err(_) => {}
    }
}

/// Waits for SIGINT (Ctrl+C) or, on Unix, SIGTERM — whichever arrives
/// first. `axum::serve(...).with_graceful_shutdown` awaits this future
/// before draining in-flight requests and returning.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    tracing::info!("shutdown signal received; draining in-flight requests");
}

/// The startup line, and (issue #746) a warning while the admin password is
/// the default `admin`.
fn log_listening(addr: &str, config: &Config, proto: &str) {
    tracing::info!(%addr, mode = ?config.mode, proto, "pulsusdb listening");
    if config.admin_password_is_default() {
        tracing::warn!(
            "the admin password is the default `admin`: set PULSUS_ADMIN_PASSWORD to change it"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #603: the two transient halves of a name check map onto the
    /// failures the reconnect loop already retries, and only a missing name
    /// is terminal. Pure, so nothing here depends on server behaviour.
    #[test]
    fn a_name_check_failure_maps_to_the_startup_error_that_matches_it() {
        assert!(matches!(
            StartupError::from(NameCheckError::Statement(SchemaError::Version(
                "nonsense".to_string()
            ))),
            StartupError::Schema(_),
        ));
        assert!(matches!(
            StartupError::from(NameCheckError::Missing(vec!["pulsus_not_a_setting"])),
            StartupError::MissingServerNames(names) if names == vec!["pulsus_not_a_setting"],
        ));
    }

    /// Issue #603: a name the server does not have is TERMINAL. The bootstrap
    /// task returns rather than backing off, and neither the retention, a
    /// writer nor the pool slot publishes, so `/ready` stays `503`. The name
    /// check runs before the database is read, so the built-in `default`
    /// database serves. That a complete server publishes is what every live
    /// suite that reaches `/ready` shows.
    #[tokio::test]
    async fn a_missing_server_name_publishes_nothing() {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: PULSUS_TEST_CLICKHOUSE is not set");
            return;
        }
        const MADE_UP: &[(&str, NameCatalogue)] =
            &[("pulsus_not_a_setting", NameCatalogue::Setting)];

        let base = Config::default();
        let cfg = Arc::new(Config {
            mode: Mode::Writer,
            clickhouse: pulsus_config::ClickHouseConfig {
                database: "default".to_string(),
                http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
                    .ok()
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(19123),
                server: std::env::var("PULSUS_TEST_CH_HOST")
                    .unwrap_or_else(|_| "localhost".to_string()),
                ..base.clickhouse.clone()
            },
            ..base
        });

        let pool_slot: Arc<RwLock<Option<Arc<ChPool>>>> = Arc::new(RwLock::new(None));
        let retention_slot: Arc<OnceLock<u32>> = Arc::new(OnceLock::new());
        let slots = WriterSlots {
            log: Arc::new(OnceLock::new()),
            metric: Arc::new(OnceLock::new()),
            trace: Arc::new(OnceLock::new()),
            profile: Arc::new(OnceLock::new()),
            recent: None,
        };
        let (refresh_tx, _refresh_rx) = oneshot::channel();
        let (reprobe_tx, _reprobe_rx) = oneshot::channel();
        let handle = spawn_reconnect_loop(
            Arc::clone(&pool_slot),
            Arc::clone(&retention_slot),
            WriterSlots {
                log: Arc::clone(&slots.log),
                metric: Arc::clone(&slots.metric),
                trace: Arc::clone(&slots.trace),
                profile: Arc::clone(&slots.profile),
                recent: None,
            },
            Arc::new(OnceLock::new()),
            Arc::clone(&cfg),
            BackgroundHandoff {
                label_cache_refresh: refresh_tx,
                reprobe: reprobe_tx,
                rollup_levels: oneshot::channel().0,
                bill_removal: oneshot::channel().0,
                rollup_slot: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
                read_cache_slot: Arc::new(OnceLock::new()),
                peers: None,
            },
            MADE_UP,
        );
        tokio::time::timeout(Duration::from_secs(30), handle)
            .await
            .expect("the bootstrap task must finish, not back off forever")
            .expect("it does not panic");

        assert!(pool_slot.read().await.is_none(), "no pool publishes");
        assert!(retention_slot.get().is_none(), "no retention publishes");
        assert!(slots.log.get().is_none());
        assert!(slots.metric.get().is_none());
        assert!(slots.trace.get().is_none());
        assert!(slots.profile.get().is_none());
    }

    #[tokio::test]
    async fn reconnect_loop_handle_is_abortable_before_it_ever_connects() {
        let mut cfg = Config::default();
        cfg.clickhouse.http_port = 1; // nothing listens here
        cfg.clickhouse.pool_size = 1;
        let (label_cache_refresh_tx, _label_cache_refresh_rx) = oneshot::channel();
        let (reprobe_tx, _reprobe_rx) = oneshot::channel();
        let handle = spawn_reconnect_loop(
            Arc::new(RwLock::new(None)),
            Arc::new(OnceLock::new()),
            WriterSlots {
                log: Arc::new(OnceLock::new()),
                metric: Arc::new(OnceLock::new()),
                trace: Arc::new(OnceLock::new()),
                profile: Arc::new(OnceLock::new()),
                recent: None,
            },
            Arc::new(OnceLock::new()),
            Arc::new(cfg),
            BackgroundHandoff {
                label_cache_refresh: label_cache_refresh_tx,
                reprobe: reprobe_tx,
                rollup_levels: oneshot::channel().0,
                bill_removal: oneshot::channel().0,
                rollup_slot: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
                read_cache_slot: Arc::new(OnceLock::new()),
                peers: None,
            },
            REQUIRED_SERVER_NAMES,
        );
        assert!(!handle.is_finished());
        handle.abort();
        let result = handle.await;
        assert!(result.is_err_and(|e| e.is_cancelled()));
    }

    #[test]
    fn writer_enabled_follows_the_mode_table() {
        use pulsus_config::Mode;

        for mode in [Mode::All, Mode::Writer] {
            let cfg = Config {
                mode,
                ..Config::default()
            };
            assert!(writer_enabled(&cfg), "{mode:?} must mount the writer");
        }
        let cfg = Config {
            mode: Mode::Reader,
            ..Config::default()
        };
        assert!(!writer_enabled(&cfg), "reader must not mount the writer");
    }

    #[test]
    fn reader_enabled_follows_the_mode_table() {
        use pulsus_config::Mode;

        for mode in [Mode::All, Mode::Reader] {
            let cfg = Config {
                mode,
                ..Config::default()
            };
            assert!(reader_enabled(&cfg), "{mode:?} must mount the reader");
        }
        let cfg = Config {
            mode: Mode::Writer,
            ..Config::default()
        };
        assert!(!reader_enabled(&cfg), "writer must not mount the reader");
    }

    /// Issue #174: the plaintext-selection pin — a default config (no TLS
    /// keys) must resolve to `None`, keeping today's raw-`TcpListener`
    /// branch, and only a complete pair selects TLS.
    #[test]
    fn tls_paths_selects_tls_only_when_both_fields_are_set() {
        assert_eq!(tls_paths(&Config::default()), None);

        let both = Config {
            tls_cert: Some("/etc/pulsus/server.crt".to_string()),
            tls_key: Some("/etc/pulsus/server.key".to_string()),
            ..Config::default()
        };
        assert_eq!(
            tls_paths(&both),
            Some(("/etc/pulsus/server.crt", "/etc/pulsus/server.key"))
        );

        // One-sided configs are rejected by `pulsus_config::validate`
        // (Rule 16) before `run()` is ever reached; the `None` mapping
        // here is defensive, never a reachable third mode.
        let cert_only = Config {
            tls_cert: Some("/etc/pulsus/server.crt".to_string()),
            ..Config::default()
        };
        assert_eq!(tls_paths(&cert_only), None);
        let key_only = Config {
            tls_key: Some("/etc/pulsus/server.key".to_string()),
            ..Config::default()
        };
        assert_eq!(tls_paths(&key_only), None);
    }

    /// Codex re-review finding (issue #174): branch *selection* alone is
    /// not a plaintext regression proof — with no TLS configured, the raw
    /// `TcpListener` path must still actually serve an HTTP request end
    /// to end. Hermetic: the same `build_router` + `axum::serve(listener,
    /// router)` shape `run()`'s `None` arm uses, driven by a bare
    /// loopback HTTP/1.1 GET against `/buildinfo` (a route that is 200
    /// with no ClickHouse behind it).
    #[tokio::test]
    async fn plaintext_listener_still_serves_http_when_tls_is_unset() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let config = Config::default();
        assert_eq!(
            tls_paths(&config),
            None,
            "the default config must select the plaintext branch"
        );

        let (addr, server) = serve_plaintext(config).await;

        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(b"GET /buildinfo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write request");
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .expect("a response within 5s")
            .expect("read response");
        let text = String::from_utf8_lossy(&response);
        assert!(
            text.starts_with("HTTP/1.1 200"),
            "the plaintext listener must serve /buildinfo with 200, got: {text}"
        );
        assert!(
            text.contains("version"),
            "the /buildinfo body must arrive intact over plaintext, got: {text}"
        );

        server.abort();
        let _ = server.await;
    }

    /// `run()`'s plaintext arm in miniature: the same `build_router` and
    /// `axum::serve(listener, router)`, on a loopback port, with no pool.
    async fn serve_plaintext(
        config: Config,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let router = test_router(&config);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (addr, server)
    }

    /// `run()`'s TLS arm in miniature: [`serve_plaintext`]'s shape behind
    /// the `TlsListener`, with the production ALPN. Also returns the
    /// certificate's PEM, for a client's trust store.
    async fn serve_tls(
        config: Config,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>, String) {
        let router = test_router(&config);
        let (tls_config, pem) = crate::tls::test_server_config();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(crate::tls::TlsListener::new(listener, tls_config), router).await;
        });
        (addr, server, pem)
    }

    /// The full router over a state with no pool and every writer slot
    /// empty, so every admitted push answers `429`: the refusal a full
    /// writer queue gives.
    fn test_router(config: &Config) -> axum::Router {
        let (_tail_tx, tail_rx) = tokio::sync::watch::channel(false);
        let state = AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(config.clone()),
            // A standalone handle, not the process-global recorder — this
            // test must not fight `install_metrics_recorder`'s singleton.
            metrics: PrometheusBuilder::new().build_recorder().handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(OnceLock::new()))),
            label_cache: Arc::new(OnceLock::new()),
            rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
            graph_target: pulsus_read::GraphTargetCache::default(),
            read_cache: Default::default(),
            eval_gate: Arc::new(pulsus_read::EvalGate::new(
                config.reader.query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: Arc::new(crate::app::TailRuntime::new(
                tail_rx,
                config.reader.tail_max_connections,
            )),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        };
        app::build_router(state, config).expect("router builds")
    }

    /// Issue #816: the OTLP gRPC export paths over HTTP/2, through tonic's
    /// generated clients.
    mod grpc {
        use super::*;

        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
        use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
        use opentelemetry_proto::tonic::collector::profiles::v1development::profiles_service_client::ProfilesServiceClient;
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use opentelemetry_proto::tonic::profiles::v1development::ProfilesDictionary;
        use prost::Message;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tonic::Code;
        use tonic::codec::CompressionEncoding;
        use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

        const BACKPRESSURE: &str = "sink is applying backpressure: buffers are full";
        const RETRY_INFO: &str = "type.googleapis.com/google.rpc.RetryInfo";

        /// `google.rpc.Status`, read from `grpc-status-details-bin`.
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct RpcStatus {
            #[prost(int32, tag = "1")]
            code: i32,
            #[prost(string, tag = "2")]
            message: String,
            #[prost(message, repeated, tag = "3")]
            details: Vec<RpcAny>,
        }

        /// `google.protobuf.Any`.
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct RpcAny {
            #[prost(string, tag = "1")]
            type_url: String,
            #[prost(bytes = "vec", tag = "2")]
            value: Vec<u8>,
        }

        /// A channel that connects at the first call, so a transport
        /// failure is the call's status.
        fn h2c_channel(addr: std::net::SocketAddr) -> Channel {
            Endpoint::from_shared(format!("http://{addr}"))
                .expect("an endpoint")
                .connect_lazy()
        }

        fn tls_channel(addr: std::net::SocketAddr, pem: &str) -> Channel {
            Endpoint::from_shared(format!("https://127.0.0.1:{}", addr.port()))
                .expect("an endpoint")
                .tls_config(
                    ClientTlsConfig::new()
                        .ca_certificate(Certificate::from_pem(pem))
                        .domain_name("localhost"),
                )
                .expect("a TLS config")
                .connect_lazy()
        }

        /// The call's error status, or `None` when it succeeded. Bounded,
        /// so a server that never answers fails the test.
        async fn status_of<T>(
            call: impl std::future::Future<Output = Result<T, tonic::Status>>,
        ) -> Option<tonic::Status> {
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("an answer within 10s")
                .err()
        }

        fn code_and_message(status: &Option<tonic::Status>) -> Option<(Code, String)> {
            status
                .as_ref()
                .map(|status| (status.code(), status.message().to_string()))
        }

        /// One log record timed now, body `x`.
        fn one_log_record() -> ExportLogsServiceRequest {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("after 1970")
                .as_nanos() as u64;
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![LogRecord {
                            time_unix_nano: now,
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue("x".to_string())),
                            }),
                            ..LogRecord::default()
                        }],
                        ..ScopeLogs::default()
                    }],
                    ..ResourceLogs::default()
                }],
            }
        }

        fn with_tenant<T>(message: T, tenant: &str) -> tonic::Request<T> {
            let mut request = tonic::Request::new(message);
            request
                .metadata_mut()
                .insert("x-scope-orgid", tenant.parse().expect("ASCII metadata"));
            request
        }

        #[tokio::test]
        async fn h2c_logs_export_reaches_the_handler() {
            let (addr, server) = serve_plaintext(Config::default()).await;
            let mut client = LogsServiceClient::new(h2c_channel(addr))
                .send_compressed(CompressionEncoding::Gzip);
            let status = status_of(client.export(one_log_record())).await;
            assert_eq!(
                code_and_message(&status),
                Some((Code::ResourceExhausted, BACKPRESSURE.to_string())),
                "{status:?}"
            );
            let details = status
                .as_ref()
                .map(|status| RpcStatus::decode(status.details()).expect("a google.rpc.Status"));
            assert_eq!(
                details.map(|status| status
                    .details
                    .into_iter()
                    .map(|detail| detail.type_url)
                    .collect::<Vec<_>>()),
                Some(vec![RETRY_INFO.to_string()])
            );
            server.abort();
        }

        #[tokio::test]
        async fn tls_h2_reaches_each_export_handler() {
            let (addr, server, pem) = serve_tls(Config::default()).await;
            let channel = tls_channel(addr, &pem);
            let expected = Some((Code::InvalidArgument, "invalid X-Scope-OrgID".to_string()));

            let mut logs = LogsServiceClient::new(channel.clone());
            let status =
                status_of(logs.export(with_tenant(ExportLogsServiceRequest::default(), "a|b")))
                    .await;
            assert_eq!(code_and_message(&status), expected, "logs: {status:?}");

            let mut metrics = MetricsServiceClient::new(channel.clone());
            let status = status_of(
                metrics.export(with_tenant(ExportMetricsServiceRequest::default(), "a|b")),
            )
            .await;
            assert_eq!(code_and_message(&status), expected, "metrics: {status:?}");

            let mut traces = TraceServiceClient::new(channel.clone());
            let status =
                status_of(traces.export(with_tenant(ExportTraceServiceRequest::default(), "a|b")))
                    .await;
            assert_eq!(code_and_message(&status), expected, "traces: {status:?}");

            let mut profiles = ProfilesServiceClient::new(channel);
            let status = status_of(
                profiles.export(with_tenant(ExportProfilesServiceRequest::default(), "a|b")),
            )
            .await;
            assert_eq!(code_and_message(&status), expected, "profiles: {status:?}");
            server.abort();
        }

        #[tokio::test]
        async fn h2c_tenant_sent_twice_is_invalid_argument() {
            let (addr, server) = serve_plaintext(Config::default()).await;
            let mut client = LogsServiceClient::new(h2c_channel(addr));
            let mut request = tonic::Request::new(one_log_record());
            for _ in 0..2 {
                request
                    .metadata_mut()
                    .append("x-scope-orgid", "t1".parse().expect("ASCII metadata"));
            }
            let status = status_of(client.export(request)).await;
            assert_eq!(
                code_and_message(&status),
                Some((Code::InvalidArgument, "invalid X-Scope-OrgID".to_string())),
                "{status:?}"
            );
            server.abort();
        }

        #[tokio::test]
        async fn h2c_profiles_over_the_body_cap_is_invalid_argument() {
            let mut config = Config::default();
            config.writer.profile_max_body_bytes = pulsus_config::ByteSize(1000);
            let (addr, server) = serve_plaintext(config).await;
            let mut client = ProfilesServiceClient::new(h2c_channel(addr));
            let request = ExportProfilesServiceRequest {
                dictionary: Some(ProfilesDictionary {
                    string_table: vec!["a".repeat(2000)],
                    ..ProfilesDictionary::default()
                }),
                ..ExportProfilesServiceRequest::default()
            };
            let status = status_of(client.export(request)).await;
            assert_eq!(
                code_and_message(&status),
                Some((
                    Code::InvalidArgument,
                    "profile payload size exceeds limit of 1.0 kB".to_string()
                )),
                "{status:?}"
            );
            server.abort();
        }

        #[tokio::test]
        async fn h2c_without_credentials_is_unauthenticated() {
            let config = Config {
                auth_user: Some("u".to_string()),
                auth_password: Some(pulsus_config::Secret::new("p")),
                ..Config::default()
            };
            let (addr, server) = serve_plaintext(config).await;
            let mut client = LogsServiceClient::new(h2c_channel(addr));

            let status = status_of(client.export(one_log_record())).await;
            assert_eq!(
                status.as_ref().map(|status| status.code()),
                Some(Code::Unauthenticated),
                "{status:?}"
            );

            let mut request = tonic::Request::new(one_log_record());
            request
                .metadata_mut()
                .insert("authorization", "Basic dTpw".parse().expect("ASCII"));
            let status = status_of(client.export(request)).await;
            assert_eq!(
                status.as_ref().map(|status| status.code()),
                Some(Code::ResourceExhausted),
                "{status:?}"
            );
            server.abort();
        }

        /// A regression check, green before issue #816 too: a client
        /// offering both protocols stays on HTTP/1.1. With the server's
        /// ALPN order reversed it fails.
        #[tokio::test]
        async fn tls_client_offering_both_protocols_gets_http11() {
            let (addr, server, pem) = serve_tls(Config::default()).await;
            let mut roots = rustls::RootCertStore::empty();
            for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
                roots.add(cert.expect("a PEM certificate")).expect("a root");
            }
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let mut client = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("safe default protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
            client.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
            let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
            let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
            let name = rustls_pki_types::ServerName::try_from("localhost").expect("a name");
            let mut tls = connector.connect(name, tcp).await.expect("a handshake");
            assert_eq!(tls.get_ref().1.alpn_protocol(), Some(&b"http/1.1"[..]));

            tls.write_all(
                b"GET /buildinfo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await
            .expect("write request");
            let mut response = Vec::new();
            let mut buf = [0u8; 4096];
            let _ = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    match tls.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(length) => response.extend_from_slice(&buf[..length]),
                    }
                }
            })
            .await;
            let text = String::from_utf8_lossy(&response);
            assert!(text.starts_with("HTTP/1.1 200"), "got: {text}");
            server.abort();
        }
    }

    /// A background task that was never started: its sender is dropped, so
    /// the receiver resolves at once.
    fn no_task<Task>() -> oneshot::Receiver<Task> {
        let (tx, rx) = oneshot::channel();
        drop(tx);
        rx
    }

    /// The label cache refresh task is aborted and joined at shutdown
    /// (issue #30 architect plan).
    #[tokio::test]
    async fn shutdown_background_tasks_stops_a_pending_label_cache_refresh_task_too() {
        let reconnect_handle = tokio::spawn(async {});
        let (label_cache_refresh_tx, label_cache_refresh_rx) = oneshot::channel();
        let refresh_handle = tokio::spawn(std::future::pending::<()>());
        label_cache_refresh_tx
            .send(refresh_handle)
            .unwrap_or_else(|_| panic!("receiver must still be open"));
        // No re-probe task in this scenario: drop the sender immediately.
        let (reprobe_tx, reprobe_rx) = oneshot::channel::<JoinHandle<()>>();
        drop(reprobe_tx);

        tokio::time::timeout(
            Duration::from_secs(5),
            shutdown_background_tasks(
                reconnect_handle,
                label_cache_refresh_rx,
                reprobe_rx,
                no_task(),
                no_task(),
            ),
        )
        .await
        .expect("shutdown_background_tasks must not hang on a pending label cache refresh task");
    }

    /// The background re-probe task is aborted and joined after the refresh
    /// handle (issue #43 re-probe plan).
    #[tokio::test]
    async fn shutdown_background_tasks_stops_a_pending_reprobe_task_too() {
        let reconnect_handle = tokio::spawn(async {});
        // No label cache refresh task in this scenario (same reasoning as
        // the mirrored fix above).
        let (label_cache_refresh_tx, label_cache_refresh_rx) = oneshot::channel::<JoinHandle<()>>();
        drop(label_cache_refresh_tx);
        let (reprobe_tx, reprobe_rx) = oneshot::channel();
        let reprobe_handle = tokio::spawn(std::future::pending::<()>());
        reprobe_tx
            .send(reprobe_handle)
            .unwrap_or_else(|_| panic!("receiver must still be open"));

        tokio::time::timeout(
            Duration::from_secs(5),
            shutdown_background_tasks(
                reconnect_handle,
                label_cache_refresh_rx,
                reprobe_rx,
                no_task(),
                no_task(),
            ),
        )
        .await
        .expect("shutdown_background_tasks must not hang on a pending reprobe task");
    }

    /// A reconnect loop aborted before its first successful pass started
    /// nothing, so shutdown must be a clean no-op rather than hanging on an
    /// empty channel. Same for the label cache refresh task in a
    /// writer-only process.
    #[tokio::test]
    async fn shutdown_background_tasks_is_a_no_op_when_nothing_was_ever_started() {
        let reconnect_handle = tokio::spawn(async {});
        let (label_cache_refresh_tx, label_cache_refresh_rx) = oneshot::channel::<JoinHandle<()>>();
        drop(label_cache_refresh_tx);
        let (reprobe_tx, reprobe_rx) = oneshot::channel::<JoinHandle<()>>();
        drop(reprobe_tx);

        tokio::time::timeout(
            Duration::from_secs(5),
            shutdown_background_tasks(
                reconnect_handle,
                label_cache_refresh_rx,
                reprobe_rx,
                no_task(),
                no_task(),
            ),
        )
        .await
        .expect("shutdown_background_tasks must not hang when nothing was started");
    }

    /// Load-bearing regression test for the review finding: startup must
    /// attempt the schema-bootstrap connection first, not jump straight to the serving pool — otherwise a
    /// fresh ClickHouse (missing database) never becomes ready.
    #[tokio::test]
    async fn ensure_schema_then_connect_checks_the_server_first_by_default() {
        let mut cfg = Config::default();
        cfg.clickhouse.http_port = 1; // nothing listens here
        // `ChPool` is not `Debug` (pulsus-clickhouse), so match manually
        // instead of `.expect_err`/`.unwrap_err`.
        let err = match ensure_schema_then_connect(&cfg, REQUIRED_SERVER_NAMES, &mut None).await {
            Err(err) => err,
            Ok(_) => panic!("nothing listens on port 1"),
        };
        assert!(matches!(err, StartupError::Bootstrap(_)));
    }

    #[test]
    fn install_metrics_recorder_does_not_panic_when_called_twice() {
        let _ = install_metrics_recorder();
        // Second call in the same process: must fall back gracefully
        // ("ignore already-set in tests" per the architect plan), not panic.
        let _ = install_metrics_recorder();
    }

    #[test]
    fn init_tracing_does_not_panic_when_called_twice() {
        init_tracing(LogLevel::Debug);
        init_tracing(LogLevel::Debug);
    }

    /// Issue #311: the wiring test — the value in `reader.template_timezone`
    /// really reaches the read path's process setting, rather than being a
    /// config field nothing consumes.
    ///
    /// Scope, stated exactly: this covers `Config → process setting`. That
    /// `serve::run` invokes it is a single unconditional line at the top of
    /// `run`, not covered here (no test boots `run`); an end-to-end check
    /// belongs in the e2e harness, which drives the real binary.
    ///
    /// The zone slot is process-wide and install-once, so this is the ONLY
    /// installer in this test binary (`serve::run` is never called from a
    /// test) — the assertion is exact, and a second installer appearing
    /// here later would redden it rather than weaken it.
    #[test]
    fn install_template_timezone_wires_the_configured_zone_into_the_read_path() {
        use pulsus_read::logql::template::template_timezone;

        let mut cfg = Config::default();
        assert_eq!(
            cfg.reader.template_timezone,
            pulsus_config::TemplateTimezone::UTC,
            "the shipped default is UTC"
        );
        cfg.reader.template_timezone = "Europe/London".parse().expect("known zone");

        install_template_timezone(&cfg);
        assert_eq!(
            template_timezone().name(),
            "Europe/London",
            "the configured zone must reach the read path's process setting"
        );

        // Idempotent: a repeat install in the same process must not panic.
        install_template_timezone(&cfg);
        assert_eq!(template_timezone().name(), "Europe/London");
    }
}
