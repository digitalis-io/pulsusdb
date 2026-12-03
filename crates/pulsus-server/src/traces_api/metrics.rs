//! `GET /api/traces/v1/metrics/{query_range,query}` (issue #59/#182;
//! docs/api.md §4.4): parse params (`params.rs`) → `pulsus_traceql::parse`
//! → `pulsus_read::plan_trace_metrics_routed` — all **before** the pool,
//! same discipline as `search.rs`, so every 400/422-class failure resolves
//! without ClickHouse — → `TraceEngine::metrics_range_routed`/
//! `metrics_instant_routed`
//! → the Tempo-native metrics encoders (`metrics_response::encode_metrics`
//! for the range route, `::encode_metrics_instant` for the instant one —
//! issue #464 wave 2: they are different `tempopb` messages).
//! Thin by design: SQL/execution stays in `pulsus-read`. Issue #182
//! replaced the Prometheus matrix/vector envelope with the Tempo-native
//! `{series, metrics}` body (a documented breaking change — these
//! endpoints are Tempo-datasource-only).

use axum::extract::{RawQuery, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use pulsus_model::{Tenant, tenant_from_headers};

use crate::app::AppState;

use super::engine::with_engine;
use super::error::ApiError;
use super::params::{self, MetricsForm};

/// `GET /api/traces/v1/metrics/query_range`.
pub(crate) async fn metrics_query_range(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    match metrics_impl(
        state,
        tenant,
        raw.as_deref().unwrap_or(""),
        MetricsForm::Range,
    )
    .await
    {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

/// `GET /api/traces/v1/metrics/query`.
pub(crate) async fn metrics_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    match metrics_impl(
        state,
        tenant,
        raw.as_deref().unwrap_or(""),
        MetricsForm::Instant,
    )
    .await
    {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

async fn metrics_impl(
    state: AppState,
    tenant: Tenant,
    raw: &str,
    form: MetricsForm,
) -> Result<Response, ApiError> {
    let now_ns = super::tags::now_unix_nanos();
    let params = params::parse_metrics_params(raw, now_ns, form)?;
    // Issue #596 part 1: the reference's step limit, on the range route
    // only; the instant route reads no step.
    if form == MetricsForm::Range {
        params::check_range_intervals(&params)?;
    }
    let query = pulsus_traceql::parse(params.q.as_str()).map_err(ApiError::Query)?;
    // Issue #328: the reference's route-independent semantic validation
    // (`traceql.Validate`), after parse and before planning — the
    // metrics pipelines carry the same query-frontend middleware as
    // search (`frontend.go:215,229`).
    super::querytext::validate_semantics(&query)?;

    // Plan BEFORE acquiring the pool: planning needs only config-derived
    // table names/budgets, so parse/param/plan failures (including the
    // static 422 point-cap rejection) resolve without ClickHouse.
    let read_config = crate::chconfig::trace_read_config_from(&state.config);
    let ctx = pulsus_read::MetricsCtx {
        scan_budget_rows: read_config.scan_budget_rows,
        max_series: read_config.max_series,
        distributed: read_config.distributed,
        skip_unavailable_shards: read_config.skip_unavailable_shards,
    };
    let metrics_params = pulsus_read::MetricsParams {
        start_ns: params.start_ns,
        end_ns: params.end_ns,
        step_ms: params.step_ms,
        exemplars: params.exemplars,
        // docs/api.md §4, "Retention": no statement reads a span older
        // than the retention cutoff, whether or not storage still holds it.
        floor_ns: params::retention_floor_ns(
            state.retention_days().ok_or(ApiError::PoolUnavailable)?,
            now_ns,
        ),
    };
    // Issue #596 part 1: the statement on `spans` answers every query
    // (issue #602 part 3a).
    let indexed = pulsus_read::traces::spans::attr_index::IndexedAttr::from_config(
        &state.config.traceql_indexed_attributes,
    );
    let term = pulsus_read::traces::tenant_scope::TenantTerm::of(&tenant);
    let tables = pulsus_read::StatementTables {
        spans: &read_config.spans_table,
        error_spans: &read_config.error_spans_table,
        resources: &read_config.resources_table,
        traces: &read_config.traces_table,
        indexed: &indexed,
        tenant: &term,
    };
    let plan = pulsus_read::plan_trace_metrics_routed(&query, &metrics_params, &ctx, &tables)
        .map_err(ApiError::Plan)?;

    let plan = &plan;
    let result = with_engine(&state, &tenant, None, |engine| async move {
        Ok(match form {
            MetricsForm::Range => engine.metrics_range_routed(plan).await?,
            MetricsForm::Instant => engine.metrics_instant_routed(plan).await?,
        })
    })
    .await?;
    // Issue #464 wave 2: the two routes return DIFFERENT proto messages —
    // `query_range` is `tempopb.QueryRangeResponse`, `query` is
    // `tempopb.QueryInstantResponse` (`pkg/tempopb/tempo.proto:339-355` @
    // v3.0.2), whose series carry a scalar `value` and no `samples`. One
    // encoder for both emitted the range body on the instant route, which
    // the datasource's bare `jsonpb.Unmarshal` rejects outright.
    Ok(match form {
        MetricsForm::Range => super::metrics_response::encode_metrics(&result),
        MetricsForm::Instant => super::metrics_response::encode_metrics_instant(&result),
    })
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::super::error::testutil::error_body;
    use super::*;
    use crate::app::BuildInfo;
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};
    use pulsus_config::Config;
    use std::sync::Arc;
    use tokio::sync::RwLock;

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

    /// Every case below is an ERROR response, so it goes through
    /// `error::testutil::error_body`, which asserts Tempo's container
    /// (`text/plain; charset=utf-8`, exactly once, NO `nosniff`) on the
    /// way through — this module is not a hole in that check (#384).
    async fn run_range(query: &str) -> (StatusCode, String) {
        let res = metrics_query_range(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(query.to_string())),
        )
        .await;
        error_body(res).await
    }

    async fn run_instant(query: &str) -> (StatusCode, String) {
        let res = metrics_query(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(query.to_string())),
        )
        .await;
        error_body(res).await
    }

    // Param/parse/plan failures resolve BEFORE the pool is consulted, so
    // the no-pool test state exercises them end to end; a well-formed
    // request stops at 503 (no pool), proving plan precedes execution.

    const RATE_Q: &str = "q=%7B%7D%20%7C%20rate()";

    #[tokio::test]
    async fn a_malformed_traceql_expression_is_400_naming_its_byte_offset() {
        let (status, body) = run_range("q=%7B&start=1700000000&end=1700003600").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("byte 1"), "body {body}");
    }

    /// No window is the last hour (the reference's `determineBounds`):
    /// the request is well formed and stops at the pool, on both forms.
    #[tokio::test]
    async fn a_missing_window_is_the_last_hour_not_an_error() {
        let (status, body) = run_range(RATE_Q).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
        let (status, body) = run_instant(RATE_Q).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
    }

    /// Issue #477 (d): `500ms` moved from this list to the accepted
    /// grammar. `1.5ms` is the whole-millisecond bound that replaces it,
    /// and `30S` is the case-sensitivity one. The instant route reads no
    /// `step` at all, so the same request stops at the pool there.
    #[tokio::test]
    async fn a_bad_step_is_400_on_the_range_route_and_ignored_on_the_instant_route() {
        for step in ["1.5ms", "30S", "5e2ms", "0s", "500us"] {
            let query = format!("{RATE_Q}&start=1700000000&end=1700003600&step={step}");
            let (status, body) = run_range(&query).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "range {step}: body {body}");
            let (status, body) = run_instant(&query).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "instant {step}: body {body}"
            );
        }
    }

    #[tokio::test]
    async fn a_search_only_pipeline_on_metrics_is_400() {
        // `{} | count() > 2` parses but the metrics planner rejects it.
        let (status, body) =
            run_range("q=%7B%7D%20%7C%20count()%20%3E%202&start=1700000000&end=1700003600").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
    }

    /// Issue #328 (AC 7): `topk(0)` parses and the metrics PLANNER used
    /// to accept it — the semantic validator now rejects it before
    /// planning, with the reference's `invalid TraceQL query: ` wrapping
    /// and no position, on both metrics forms.
    #[tokio::test]
    async fn a_non_positive_topk_limit_is_400_with_the_validate_wrapping() {
        let q = "q=%7B%7D%20%7C%20rate()%20%7C%20topk(0)&start=1700000000&end=1700003600";
        for (form, (status, body)) in [
            ("range", run_range(q).await),
            ("instant", run_instant(q).await),
        ] {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{form}: body {body}");
            assert!(
                body.starts_with("invalid TraceQL query: ")
                    && body.contains("limit must be greater than 0"),
                "{form}: body {body}"
            );
            assert!(!body.contains("byte "), "{form}: body {body}");
        }
    }

    #[tokio::test]
    async fn a_missing_metric_stage_is_400() {
        let (status, body) = run_range("q=%7B%7D&start=1700000000&end=1700003600").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
    }

    #[tokio::test]
    async fn a_cross_spanset_metrics_query_is_400() {
        let q = "q=%7B%7D%20%26%26%20%7B%7D%20%7C%20rate()&start=1700000000&end=1700003600";
        let (status, body) = run_range(q).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
    }

    #[tokio::test]
    async fn exceeding_the_point_cap_is_refused_before_execution() {
        // 1,000,000 seconds at step=1 → 1M buckets: on the range route the
        // reference's step limit refuses it first (issue #596 part 1), at
        // plan time — no pool needed, so this no-pool state proves the
        // rejection is pre-execution. The instant route reads no `step`,
        // so its point cap cannot be reached and it has no case here.
        let (status, body) =
            run_range(&format!("{RATE_Q}&start=1700000000&end=1701000000&step=1")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
        assert_eq!(
            body,
            "step of 1s is too small, minimum step for given range is 1m40s"
        );
    }

    /// D13: a range of more than 10,000 steps answers `400` in the
    /// reference's words; exactly 10,000 is served, and the instant route
    /// reads no step.
    #[tokio::test]
    async fn a_range_over_ten_thousand_intervals_is_the_reference_400() {
        let window = "start=1700000000&end=1700010800";
        let (status, body) = run_range(&format!("{RATE_Q}&{window}&step=1s")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
        assert_eq!(
            body,
            "step of 1s is too small, minimum step for given range is 1.08s"
        );
        let (status, body) = run_range(&format!("{RATE_Q}&{window}&step=1080ms")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
        let (status, body) = run_instant(&format!("{RATE_Q}&{window}&step=1s")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
        let (status, body) =
            run_range(&format!("{RATE_Q}&start=1700000000&end=1701000000&step=1")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
        assert_eq!(
            body,
            "step of 1s is too small, minimum step for given range is 1m40s"
        );
    }

    #[tokio::test]
    async fn a_well_formed_request_without_a_pool_is_503_on_both_forms() {
        let query = format!("{RATE_Q}&start=1700000000&end=1700003600&step=60");
        let (status, body) = run_range(&query).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
        let (status, body) = run_instant(&query).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
    }

    #[tokio::test]
    async fn nanosecond_and_rfc3339_timestamps_are_accepted_on_both_forms() {
        // docs/api.md §1/§4.4 (code review round 1): the metrics
        // endpoints accept unix s / ns / RFC3339. A well-formed request
        // in either form reaches the pool gate (503 here), never a 400.
        let query =
            format!("{RATE_Q}&start=1700000000000000000&end=2023-11-14T23%3A13%3A20Z&step=60");
        let (status, body) = run_range(&query).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
        let (status, body) = run_instant(&query).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
    }

    #[tokio::test]
    async fn extreme_ns_endpoints_are_a_static_refusal_never_a_panic_or_500() {
        // Full-i64-range endpoints: the i128 arithmetic resolves this
        // before any pool/SQL work (code review round 1's overflow class,
        // proven end to end through the handler) — on the range route the
        // step limit's 400 (issue #596 part 1); on the instant route,
        // which reads no step, the planner's out-of-range 400.
        let query = format!("{RATE_Q}&start={}&end={}&step=1", i64::MIN, i64::MAX);
        let (status, body) = run_range(&query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
        let (status, body) = run_instant(&query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
    }

    #[tokio::test]
    async fn a_missing_query_string_entirely_is_400() {
        let res = metrics_query_range(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, _) = error_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}
