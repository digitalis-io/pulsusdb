//! The T9 Tempo-compat handlers that are NOT pure route bindings (issue
//! #61, docs/api.md §8.1): the v1 flat (`/api/search/tags`,
//! `/api/search/tag/{tag}/values`) and v2 scoped/typed
//! (`/api/v2/search/tags`, `/api/v2/search/tag/{tag}/values`)
//! tag-discovery reshapings, plus the constant `/api/echo`. The
//! reshapings are in-memory projections over the SAME single
//! catalog read the native §4.3 handlers perform
//! (`engine_for` + `list_tag_names`/`list_tag_values` — zero extra query
//! work); param parsing is shared with the native handlers
//! (`params.rs`), so alias error behavior (bogus scope 400, empty key
//! 400, no-pool 503) is native-identical — only the success body shape
//! differs, per renderer (`tags_response.rs`). Mounting is
//! `compat_router()`'s job (`mod.rs`), gated by `crate::compat`.

use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use pulsus_model::{Tenant, tenant_from_headers};
use pulsus_read::{TagNames, TagValues};

use crate::app::AppState;

use super::engine::with_engine;
use super::error::ApiError;
use super::params::TagScope;
use super::tags::{self, attribute_scope, ok_json};
use super::tags_response::TagNamesAnswer;
use super::{params, tags_response};

/// What a names alias must render: either a static answer that issued no
/// query, or the catalog rows plus the scope that selected them.
enum NamesSource {
    Static(TagScope),
    Catalog { names: TagNames, scope: TagScope },
}

/// Shared fetch for both tag-name reshapings — parse-before-pool, then
/// the exact catalog read `tags::tags` performs, EXCEPT for the two
/// static scopes, which return without touching the pool (issue #475).
async fn tag_names_for(
    state: AppState,
    tenant: Tenant,
    raw: &str,
) -> Result<NamesSource, ApiError> {
    let params = params::parse_tags_params(raw)?;
    match params.scope {
        scope @ (TagScope::Intrinsic | TagScope::NoTags) => Ok(NamesSource::Static(scope)),
        scope => {
            let state_ref = &state;
            let names = with_engine(&state, &tenant, None, |engine| async move {
                Ok(engine
                    .list_tag_names(attribute_scope(scope), tags::catalog_floor_ns(state_ref)?)
                    .await?)
            })
            .await?;
            Ok(NamesSource::Catalog { names, scope })
        }
    }
}

impl NamesSource {
    /// `with_intrinsic` is the caller's, because the two scoped aliases
    /// carry the intrinsic scope on an unscoped listing and the v1 flat
    /// alias never does.
    fn answer(&self, with_intrinsic: bool) -> TagNamesAnswer<'_> {
        match self {
            Self::Static(TagScope::Intrinsic) => TagNamesAnswer::IntrinsicOnly,
            Self::Static(_) => TagNamesAnswer::NoTags,
            Self::Catalog { names, scope } => TagNamesAnswer::Catalog {
                names,
                with_intrinsic: with_intrinsic && matches!(scope, TagScope::All),
            },
        }
    }
}

/// The v1 FLAT values alias keeps the attribute-only reading
/// (`parse_tag_path`): it serves no static values, matching the
/// reference, which answers the same lookup differently on its v1 and v2
/// routes (ledger row `traceql-v1-tag-values-statics-unimplemented`).
///
/// **Issue #478 deliberately left two halves of this route alone**:
/// measured, the reference ignores `q` here and serves span names here,
/// and we do neither — both are ledgered, and "fixing" either would break
/// the v1 row rather than close a gap. What DID change is the range
/// contract: a range fault is a `400` on all six §4.3 routes, so the same
/// malformed input is answered the same way everywhere. A well-formed
/// range is still ignored here, because this route's read is the
/// catalog one, bounded by the retention floor alone.
async fn tag_values_v1_for(
    state: AppState,
    tenant: Tenant,
    raw_tag: &str,
    raw_query: &str,
) -> Result<TagValues, ApiError> {
    let (scope, key) = params::parse_tag_path(raw_tag)?;
    let params = params::parse_tag_values_params(
        raw_query,
        tags::now_unix_nanos(),
        tags::tag_lookback_ns(&state),
    )?;
    let (key, scope, state_ref) = (&key, scope.as_deref(), &state);
    with_engine(&state, &tenant, None, |engine| async move {
        Ok(engine
            .list_tag_values(
                key,
                scope,
                pulsus_read::TagValuesRequest {
                    // `q` is dropped rather than threaded: this route does
                    // not narrow, by ledger.
                    q: None,
                    start_ns: params.start_ns,
                    end_ns: params.end_ns,
                    floor_ns: tags::catalog_floor_ns(state_ref)?,
                },
            )
            .await?)
    })
    .await
}

/// `GET /api/search/tags` — Tempo v1 flat `{"tagNames":[…]}`.
pub(crate) async fn tags_v1(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    let raw = raw.as_deref().unwrap_or("");
    match tag_names_for(state, tenant, raw).await {
        Ok(source) => ok_json(tags_response::render_tag_names_flat(
            &source.answer(false),
            limit_of(raw),
        )),
        Err(e) => e.into_response(),
    }
}

/// The request's tag `limit` (`params::parse_tag_limit`).
fn limit_of(raw_query: &str) -> Option<usize> {
    params::parse_tag_limit(&params::parse_pairs(raw_query))
}

/// `GET /api/search/tag/{tag}/values` — Tempo v1 flat
/// `{"tagValues":[…]}` (bare strings).
pub(crate) async fn tag_values_v1(
    State(state): State<AppState>,
    Path(tag): Path<String>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    let raw = raw.as_deref().unwrap_or("");
    match tag_values_v1_for(state, tenant, &tag, raw).await {
        Ok(values) => ok_json(tags_response::render_tag_values_flat(
            &values,
            limit_of(raw),
        )),
        Err(e) => e.into_response(),
    }
}

/// `GET /api/v2/search/tags` — the native scoped shape minus
/// `truncated`.
pub(crate) async fn tags_v2(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    let raw = raw.as_deref().unwrap_or("");
    match tag_names_for(state, tenant, raw).await {
        Ok(source) => ok_json(tags_response::render_tag_names_scoped_v2(
            &source.answer(true),
            limit_of(raw),
        )),
        Err(e) => e.into_response(),
    }
}

/// `GET /api/v2/search/tag/{tag}/values` — the native typed shape minus
/// `truncated`. Shares `tags::values_for` with the native route, so the
/// two cannot answer the same request from different sources.
pub(crate) async fn tag_values_v2(
    State(state): State<AppState>,
    Path(tag): Path<String>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    let raw = raw.as_deref().unwrap_or("");
    match tags::values_for(&state, tenant, &tag, raw).await {
        Ok(source) => ok_json(tags_response::render_tag_values_typed_v2(
            &source.answer(),
            limit_of(raw),
        )),
        Err(e) => e.into_response(),
    }
}

/// `GET /api/echo` — Tempo's constant liveness echo: `200` with the
/// exact body `echo`. No I/O, no pool.
pub(crate) async fn echo() -> impl IntoResponse {
    (StatusCode::OK, "echo")
}

#[cfg(test)]
mod tests {
    use super::super::error::testutil::error_body;
    use super::*;

    use axum::body::to_bytes;
    use pulsus_config::Config;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    use crate::app::BuildInfo;
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

    fn test_state() -> AppState {
        AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(Config::default()),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            label_cache: Arc::new(std::sync::OnceLock::new()),
            rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
            graph_target: pulsus_read::GraphTargetCache::default(),
            read_cache: Default::default(),
            eval_gate: Arc::new(pulsus_read::EvalGate::new(
                pulsus_config::Config::default()
                    .reader
                    .query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: std::sync::Arc::new(crate::app::TailRuntime::for_tests()),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        }
    }

    // The reshaping handlers share the native parse-before-pool ordering:
    // a param failure resolves 400 without ClickHouse; a well-formed
    // request against the no-pool test state stops at 503.

    #[tokio::test]
    async fn a_well_formed_v1_tags_request_without_a_pool_is_503() {
        let res = tags_v1(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        // `error_body` asserts Tempo's container on the way through, so
        // the §8.1 aliases are not a hole in the #384 check.
        let (status, body) = error_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
    }

    #[tokio::test]
    async fn a_well_formed_v1_values_request_without_a_pool_is_503() {
        let res = tag_values_v1(
            State(test_state()),
            Path("service.name".to_string()),
            HeaderMap::new(),
            RawQuery(None),
        )
        .await;
        let (status, body) = error_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
    }

    #[tokio::test]
    async fn a_well_formed_v2_tags_request_without_a_pool_is_503() {
        let res = tags_v2(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, body) = error_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
    }

    #[tokio::test]
    async fn a_well_formed_v2_values_request_without_a_pool_is_503() {
        let res = tag_values_v2(
            State(test_state()),
            Path("service.name".to_string()),
            HeaderMap::new(),
            RawQuery(None),
        )
        .await;
        let (status, body) = error_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
    }

    #[tokio::test]
    async fn a_bogus_scope_on_the_v1_tags_alias_is_400_before_the_pool() {
        let res = tags_v1(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some("scope=bogus".to_string())),
        )
        .await;
        let (status, body) = error_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("bogus"), "body {body}");
    }

    #[tokio::test]
    async fn an_empty_tag_key_on_the_v2_values_alias_is_400_before_the_pool() {
        let res = tag_values_v2(
            State(test_state()),
            Path("resource.".to_string()),
            HeaderMap::new(),
            RawQuery(None),
        )
        .await;
        let (status, _) = error_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn echo_returns_200_with_the_constant_body() {
        let res = echo().await.into_response();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), usize::MAX).await.expect("body");
        assert_eq!(&bytes[..], b"echo");
    }
}
