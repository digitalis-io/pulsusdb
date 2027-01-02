//! The one place a metrics handler gets a [`MetricsEngine`] (issue #803).
//!
//! A read request is one engine: its client is bound to one ClickHouse
//! server when the engine is built, and every statement of the request goes
//! there. [`with_engine`] builds the engine, runs the handler's engine calls
//! on it, and — when the server fails during the request — drops that run
//! and everything it built and runs it once more from the start on another
//! healthy server. The handler encodes the response after `with_engine`
//! returns, from the accepted run's result only.
//!
//! `tests/read_request_sites.rs` holds the handlers to this: none of them
//! reaches the pool or builds an engine itself.

use std::future::Future;
use std::sync::{Arc, Mutex};

use pulsus_clickhouse::{Attempt, ChClient, ChError, ChPool, run_read_request};
use pulsus_config::Config;
use pulsus_read::languages::LanguageRequest;
use pulsus_read::{LabelCache, MetricsEngine, ReadError};

use crate::app::AppState;
use crate::chconfig;

use super::error::ApiError;

/// The serving pool, `503` before it is established.
async fn serving_pool(state: &AppState) -> Result<Arc<ChPool>, ApiError> {
    let pool = {
        let guard = state.pool.read().await;
        guard.clone()
    };
    pool.ok_or(ApiError::Unavailable)
}

/// A [`MetricsEngine`] over the serving pool and the constructed label
/// cache (clone each slot out, never hold a lock across an `.await`) —
/// `503 unavailable` before either exists, matching `/ready` — with the
/// request's `lookback_delta` when it set one.
async fn engine_for(
    state: &AppState,
    options: EngineOptions,
    avoid: Option<usize>,
) -> Result<MetricsEngine, ApiError> {
    let pool = serving_pool(state).await?;
    let label_cache = state
        .label_cache
        .get()
        .cloned()
        .ok_or(ApiError::Unavailable)?;
    // Issue #114: the consistency-config invariant is already enforced at
    // config load, so this is unreachable in the shipped binary; a failure maps
    // to the existing 503 "not serving" semantics.
    let engine = metrics_engine(
        pool,
        label_cache,
        &state.config,
        state.eval_gate.clone(),
        Arc::clone(&state.rollup_levels),
        avoid,
        options.explain_only,
    )
    .map(crate::request_id::tag)
    .map_err(|_| ApiError::Unavailable)?
    .with_language_request(options.language_request);
    let engine = match options.lookback_ms {
        Some(ms) => engine.with_lookback_ms(ms),
        None => engine,
    };
    let engine = match options.expiry_ms {
        Some(ms) => engine.with_request_expiry(ms),
        None => engine,
    };
    // Issue #917: an instant request or range evaluation that may be answered
    // from memory.
    Ok(match &state.recent {
        Some(route) if options.recent => engine.with_recent(Arc::clone(route)),
        _ => engine,
    })
}

/// What a request sets on its engine beyond the defaults: its
/// `lookback_delta`, and the switches below.
#[derive(Debug, Clone, Default)]
pub(super) struct EngineOptions {
    pub(super) lookback_ms: Option<i64>,
    /// Issue #917: the request may be answered from this server's memory.
    pub(super) recent: bool,
    /// Issue #917: when the request's deadline passes, in unix
    /// milliseconds.
    pub(super) expiry_ms: Option<i64>,
    /// Issue #914: `X-Pulsus-Explain: only`: the engine withholds every
    /// statement and reads the label cache without registering anything.
    pub(super) explain_only: bool,
    /// What the request has for a language that is asked through PromQL.
    pub(super) language_request: LanguageRequest,
}

impl From<Option<i64>> for EngineOptions {
    /// A request's `lookback_delta` alone.
    fn from(lookback_ms: Option<i64>) -> Self {
        EngineOptions {
            lookback_ms,
            recent: false,
            expiry_ms: None,
            explain_only: false,
            language_request: LanguageRequest::default(),
        }
    }
}

/// Builds a [`MetricsEngine`] over `pool` and the already-constructed
/// `label_cache` — the same `Arc<ChPool>`/`Arc<LabelCache>` `AppState`
/// already holds, so a request never opens a second connection pool
/// (issue #32).
fn metrics_engine(
    pool: Arc<ChPool>,
    label_cache: Arc<LabelCache>,
    config: &Config,
    eval_gate: Arc<pulsus_read::EvalGate>,
    rollup_levels: Arc<pulsus_read::metrics::rollup::LevelSlot>,
    avoid: Option<usize>,
    explain_only: bool,
) -> Result<MetricsEngine, ChError> {
    // Issue #914: an explain-only request's client is bound where the next
    // read would bind, without moving the read rotation, and sends nothing.
    let client = if explain_only {
        ChClient::withholding_from_shared_pool(pool, config.query_timeout.0)
    } else {
        ChClient::from_shared_pool_avoiding(pool, config.query_timeout.0, avoid)
    }
    .with_consistency(chconfig::consistency_from(config))?;
    let engine = MetricsEngine::new(client, label_cache, chconfig::metrics_config_from(config))
        .with_eval_gate(eval_gate)
        .with_language_tenants(Arc::clone(&rollup_levels.language_tenants))
        .with_rollup_levels(rollup_levels)
        .with_language_tables(chconfig::language_tables_from(config));
    Ok(if explain_only {
        engine.explain_only()
    } else {
        engine
    })
}

/// Runs one metrics read request: builds the engine (with `options`
/// when the request set one), then `run(engine)`, which makes the engine
/// calls and returns their materialised result. When the engine's server
/// fails during the run and another server is healthy, the run and its
/// engine are dropped and both happen once more. The accepted engine is
/// committed and `run`'s result returned.
pub(super) async fn with_engine<T, F, Fut>(
    state: &AppState,
    options: impl Into<EngineOptions>,
    mut run: F,
) -> Result<T, ApiError>
where
    F: FnMut(Arc<MetricsEngine>) -> Fut,
    Fut: Future<Output = Result<T, ApiError>>,
{
    let options = options.into();
    // Issue #914: on a route that answers `X-Pulsus-Explain: only`, one
    // run on an engine that withholds every statement; what it withheld is
    // deposited for the answer. No second attempt, no commit.
    if crate::explain_only::active() {
        let options = EngineOptions {
            explain_only: true,
            recent: false,
            ..options
        };
        let engine = Arc::new(engine_for(state, options, None).await?);
        let result = run(Arc::clone(&engine)).await;
        crate::explain_only::deposit(engine.take_explain_only());
        return result;
    }
    let pool = serving_pool(state).await?;
    // `run` is called once per attempt from a closure that returns a
    // future; the lock only spans the call that makes `run`'s future.
    let run = Mutex::new(run);
    let run = &run;
    run_read_request(
        &pool,
        move |avoid| {
            let options = options.clone();
            async move {
                let engine = match engine_for(state, options, avoid).await {
                    Ok(engine) => Arc::new(engine),
                    Err(e) => return Attempt::failed_to_start(e),
                };
                let fut = {
                    let mut run = run.lock().unwrap_or_else(|p| p.into_inner());
                    (*run)(Arc::clone(&engine))
                };
                let result = fut.await;
                Attempt {
                    failure: engine.server_failure(),
                    result: result.map(|t| (t, engine)),
                }
            }
        },
        |f| ApiError::Read(ReadError::Clickhouse(ChError::from(f))),
    )
    .await
    .map(|(t, engine)| {
        engine.commit();
        t
    })
}
