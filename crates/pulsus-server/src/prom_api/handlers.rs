//! The `/api/v1/*` handlers (docs/api.md §3): parse params → parse PromQL
//! (`pulsus-promql`) → dispatch to `MetricsEngine` (`pulsus-read`) → encode
//! the envelope (`encode.rs`). Thin by design — all planning/SQL/execution
//! stays in `pulsus-read`/`pulsus-promql` (issue #32 architect plan,
//! mirroring `logs_api::handlers`'s own contract).

use axum::Extension;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, header};
use axum::response::{IntoResponse, Response};

use pulsus_model::Tenant;
use pulsus_promql::parser::Expr;
use pulsus_read::languages::LanguageRequest;
use pulsus_read::metrics::WholeRequest;
use pulsus_read::metrics::read_cache;
use pulsus_read::{Access, DataWindow, DiscoveryFilter, MetricQueryParams, MetricsEngine};

use crate::app::AppState;
use crate::middleware::{ExplainMode, RequestDeadlineAt};

use super::encode;
use super::engine::{EngineOptions, with_engine};
use super::error::{ApiError, DeadlineProducer};
use super::params::{self, ParamError};

/// Issue #635 part 4: the request's tenant, from its `X-Scope-OrgID`,
/// read before anything else a metrics route does. An invalid value is
/// `400 bad_data`, and nothing is read.
fn tenant_of(headers: &HeaderMap) -> Result<Tenant, ApiError> {
    pulsus_model::tenant_from_headers(headers)
        .map_err(|_| ApiError::Param(ParamError::InvalidTenant))
}

/// Issue #471 M1: a POST's parameters are read from a MERGED view of the
/// form body and the URL query string, body values first.
///
/// The four POST handlers used to read the body alone, so a parameterised
/// POST whose parameters live in the URL was answered as if it had none —
/// a well-formed `200` with the wrong answer and no warning. That request
/// shape is not hypothetical: a client that builds a resource request
/// carrying a URL and no body sends it under its configured HTTP method,
/// and POST is the default when that method is unset, so the parameters
/// are all in the URL, the body is empty, and the content type is still
/// `application/x-www-form-urlencoded`.
///
/// The order is the reference's: body pairs before URL pairs, so
/// [`params::get`] yields the BODY value for a key present in both and
/// [`params::get_all`] yields body matches followed by URL matches.
///
/// The content-type check is unchanged — a non-form POST is still `400`.
async fn read_form_pairs(
    headers: &HeaderMap,
    raw_query: Option<&str>,
    body: Bytes,
) -> Result<Vec<(String, String)>, ApiError> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type.starts_with("application/x-www-form-urlencoded") {
        return Err(ApiError::Param(ParamError::UnsupportedContentType(
            content_type.to_string(),
        )));
    }
    // Issue #956: shared with the slow query log, which reads the query
    // text from it only when the request is logged.
    crate::slow_query::note_form(&body);
    let text =
        std::str::from_utf8(&body).map_err(|_| ApiError::Param(ParamError::InvalidFormBody))?;
    let mut pairs = params::parse_pairs(text);
    pairs.extend(params::parse_pairs(raw_query.unwrap_or("")));
    Ok(pairs)
}

/// The reference's `MinTime`/`MaxTime` (api.go:951-967) in milliseconds:
/// a discovery request's or an exemplar request's absent `start` and `end`
/// (issue #499).
pub(crate) const DISCOVERY_MIN_MS: i64 = pulsus_read::metrics::exemplars::ALL_TIME_START_MS;
pub(crate) const DISCOVERY_MAX_MS: i64 = pulsus_read::metrics::exemplars::ALL_TIME_END_MS;

/// Parses `start`/`end` for the discovery endpoints. An absent or empty
/// bound is the reference's own, [`DISCOVERY_MIN_MS`] or
/// [`DISCOVERY_MAX_MS`]: all time, bounded in practice by retention
/// (issue #499).
fn parse_bounds(pairs: &[(String, String)]) -> Result<(i64, i64), ParamError> {
    let end_ms = match params::nonempty(pairs, "end") {
        Some(v) => params::parse_time(v)?,
        None => DISCOVERY_MAX_MS,
    };
    let start_ms = match params::nonempty(pairs, "start") {
        Some(v) => params::parse_time(v)?,
        None => DISCOVERY_MIN_MS,
    };
    Ok((start_ms, end_ms))
}

/// Parses every `match[]` value into a [`DiscoveryFilter`] (issue #32,
/// code-review round-1 fix): `pulsus_promql::parse` ->
/// `pulsus_promql::series_selector` — **not** `pulsus_promql::plan`, whose
/// #31 structural contract requires a concrete metric name and therefore
/// rejects Prometheus's own matcher-only `match[]` selectors (e.g.
/// `{job="api"}`). `series_selector` permits a missing metric name
/// (`DiscoveryFilter::metric_name = None`, routing to
/// `discovery_query`'s already-existing unscoped branch — see that
/// function's own doc comment) and, since issue #89, extracts a
/// `__name__` regex/negative matcher into `DiscoveryFilter::name_matchers`
/// rather than rejecting it: the outcome is now the read path's to decide
/// (cache-resolved flat IN×IN fetch; a degraded cache is a bounded probe).
/// A non-vector-selector `match[]` value (e.g. `sum(up)`) remains
/// `PromqlError::Unsupported` -> `422 execution`.
fn parse_match_selectors(raw_matches: &[&str]) -> Result<Vec<DiscoveryFilter>, ApiError> {
    let mut filters = Vec::with_capacity(raw_matches.len());
    for raw in raw_matches {
        let expr = pulsus_promql::parse(raw)?;
        let (metric_name, name_matchers, matchers) = pulsus_promql::series_selector(&expr)?;
        filters.push(DiscoveryFilter {
            metric_name,
            name_matchers,
            matchers,
        });
    }
    Ok(filters)
}

// ---------------------------------------------------------------------
// GET|POST /api/v1/query
// ---------------------------------------------------------------------

pub(crate) async fn query(
    State(state): State<AppState>,
    deadline: Option<Extension<RequestDeadlineAt>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    let pairs = params::parse_pairs(raw.as_deref().unwrap_or(""));
    match query_impl(state, &tenant, &headers, pairs, deadline.map(|d| d.0.0)).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

pub(crate) async fn query_post(
    State(state): State<AppState>,
    deadline: Option<Extension<RequestDeadlineAt>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match read_form_pairs(&headers, raw.as_deref(), body).await {
        Ok(pairs) => {
            match query_impl(state, &tenant, &headers, pairs, deadline.map(|d| d.0.0)).await {
                Ok(res) => res,
                Err(e) => e.into_response(),
            }
        }
        Err(e) => e.into_response(),
    }
}

pub(super) async fn query_impl(
    state: AppState,
    tenant: &Tenant,
    headers: &HeaderMap,
    pairs: Vec<(String, String)>,
    deadline_at: Option<i64>,
) -> Result<Response, ApiError> {
    let query = params::get(&pairs, "query").ok_or(ParamError::MissingQuery)?;
    let expr = pulsus_promql::parse(query)?;
    let now_ms = params::now_ms();
    let at_ms = match params::nonempty(&pairs, "time") {
        Some(v) => params::parse_time(v)?,
        None => now_ms,
    };
    // Issue #471 M2: the `timeout` request parameter, read on `/query`
    // and `/query_range` only. Parsed here, before any engine work, so an
    // unparseable value is a `400 bad_data` rather than a slow query.
    let requested = match params::nonempty(&pairs, "timeout") {
        Some(v) => Some(params::parse_timeout(v)?),
        None => None,
    };
    let (lookback_ms, opts) = query_options(&pairs, query, headers, now_ms)?;
    let query_params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: request_view(&state),
    };
    let server_deadline = state.config.query_timeout.0;
    // Issue #917: when the request's deadline passes, for the memory route's
    // calls to other servers.
    let expiry_ms = expiry_of(requested, server_deadline, deadline_at);
    // Issue #914: explain-only touches no cache and counts nothing.
    if opts.explain == ExplainMode::Only {
        let work = run_explain_only(
            &state,
            lookback_ms,
            tenant,
            &expr,
            query,
            &query_params,
            opts,
            expiry_ms,
        );
        return match params::run_under_request_deadline(requested, server_deadline, work).await {
            Ok(res) => res,
            Err(expired) => Err(ApiError::Deadline(DeadlineProducer::RequestedTimeout(
                expired,
            ))),
        };
    }
    if let Some(cache) = state.read_cache.get() {
        cache.record_bypass(read_cache::BypassReason::Instant);
    }
    // Issue #917: explain and `stats` are answered by ClickHouse.
    let recent = opts.explain == ExplainMode::Off && !opts.stats_requested;
    let work = run_query(
        &state,
        lookback_ms,
        tenant,
        &expr,
        query,
        &query_params,
        opts,
        at_ms,
        recent,
        expiry_ms,
    );
    // `run_under_request_deadline` owns the strictly-shorter rule; the
    // handler cannot read a `Duration` out of a `RequestedTimeout`, so it
    // cannot install one itself.
    match params::run_under_request_deadline(requested, server_deadline, work).await {
        Ok(res) => res,
        Err(expired) => Err(ApiError::Deadline(DeadlineProducer::RequestedTimeout(
            expired,
        ))),
    }
}

// ---------------------------------------------------------------------
// GET|POST /api/v1/query_range
// ---------------------------------------------------------------------

pub(crate) async fn query_range(
    State(state): State<AppState>,
    deadline: Option<Extension<RequestDeadlineAt>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    let pairs = params::parse_pairs(raw.as_deref().unwrap_or(""));
    match query_range_impl(state, &tenant, &headers, pairs, deadline.map(|d| d.0.0)).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

pub(crate) async fn query_range_post(
    State(state): State<AppState>,
    deadline: Option<Extension<RequestDeadlineAt>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match read_form_pairs(&headers, raw.as_deref(), body).await {
        Ok(pairs) => {
            match query_range_impl(state, &tenant, &headers, pairs, deadline.map(|d| d.0.0)).await {
                Ok(res) => res,
                Err(e) => e.into_response(),
            }
        }
        Err(e) => e.into_response(),
    }
}

pub(super) async fn query_range_impl(
    state: AppState,
    tenant: &Tenant,
    headers: &HeaderMap,
    pairs: Vec<(String, String)>,
    deadline_at: Option<i64>,
) -> Result<Response, ApiError> {
    let query = params::get(&pairs, "query").ok_or(ParamError::MissingQuery)?;
    let expr = pulsus_promql::parse(query)?;
    let start_ms =
        params::parse_time(params::get(&pairs, "start").ok_or(ParamError::MissingParam("start"))?)?;
    let end_ms =
        params::parse_time(params::get(&pairs, "end").ok_or(ParamError::MissingParam("end"))?)?;
    let step_ms =
        params::parse_step(params::get(&pairs, "step").ok_or(ParamError::MissingParam("step"))?)?;
    // Checked before any engine/ClickHouse call (architect plan AC).
    params::check_range(start_ms, end_ms, step_ms)?;
    crate::slow_query::note_range(end_ms.saturating_sub(start_ms), step_ms);
    // Issue #471 M2 — see `query_impl` for why this is parsed here.
    let requested = match params::nonempty(&pairs, "timeout") {
        Some(v) => Some(params::parse_timeout(v)?),
        None => None,
    };
    let (lookback_ms, opts) = query_options(&pairs, query, headers, params::now_ms())?;
    // Issue #948: one membership view for the whole request, its copy and
    // its tails included.
    let query_params = MetricQueryParams {
        start_ms,
        end_ms,
        step_ms,
        peer_view: request_view(&state),
    };
    let server_deadline = state.config.query_timeout.0;
    let expiry_ms = expiry_of(requested, server_deadline, deadline_at);
    // Issue #914: explain-only follows the read cache's decision and sends
    // nothing.
    if opts.explain == ExplainMode::Only {
        let work = run_explain_only(
            &state,
            lookback_ms,
            tenant,
            &expr,
            query,
            &query_params,
            opts,
            expiry_ms,
        );
        return match params::run_under_request_deadline(requested, server_deadline, work).await {
            Ok(res) => res,
            Err(expired) => Err(ApiError::Deadline(DeadlineProducer::RequestedTimeout(
                expired,
            ))),
        };
    }
    let work = run_range_query(
        &state,
        lookback_ms,
        tenant,
        &expr,
        query,
        &query_params,
        opts,
        end_ms,
        expiry_ms,
    );
    match params::run_under_request_deadline(requested, server_deadline, work).await {
        Ok(res) => res,
        Err(expired) => Err(ApiError::Deadline(DeadlineProducer::RequestedTimeout(
            expired,
        ))),
    }
}

/// Issue #948: the membership view a PromQL request takes once, when this
/// server runs membership.
fn request_view(state: &AppState) -> Option<std::sync::Arc<pulsus_recent::members::View>> {
    state
        .recent
        .as_ref()
        .and_then(|route| route.peers())
        .map(|peers| peers.request_view())
}

/// How a `query`/`query_range` answer is asked for beyond its expression
/// and range (issue #499).
#[derive(Debug, Clone)]
struct ResponseOptions {
    explain: ExplainMode,
    limit: Option<usize>,
    stats_requested: bool,
    /// What there is for a language that is asked through PromQL.
    language_request: LanguageRequest,
}

/// The parameters `query` and `query_range` share beyond their range
/// (issue #499): `lookback_delta`, `limit` and `stats`, all parsed before
/// any engine work, so an invalid value is a `400 bad_data`; and those of a
/// language, which alone knows whether they are valid.
fn query_options(
    pairs: &[(String, String)],
    query: &str,
    headers: &HeaderMap,
    now_ms: i64,
) -> Result<(Option<i64>, ResponseOptions), ParamError> {
    let lookback_ms = params::parse_lookback_delta(params::nonempty(pairs, "lookback_delta"))?;
    let limit = params::parse_truncation_limit(params::get(pairs, "limit"))?;
    Ok((
        lookback_ms,
        ResponseOptions {
            explain: crate::middleware::explain_mode(headers),
            limit,
            stats_requested: params::nonempty(pairs, "stats").is_some(),
            language_request: LanguageRequest {
                parameters: pulsus_read::languages::parameters(pairs, query),
                most_series: limit,
                now_ms,
            },
        },
    ))
}

/// Shared success path for `query`/`query_range`: one read request (issue
/// #803), with the request's `lookback_delta` when it set one, runs the
/// query with or without the explain side channel (single execution either
/// way), then the accepted result is encoded. `query` is the raw query text
/// the caller parsed `expr` from — the annotations' position offsets index
/// into exactly this string (issue #128, upstream
/// `AsStrings(r.FormValue("query"), 10, 10)`).
#[allow(clippy::too_many_arguments)]
async fn run_query(
    state: &AppState,
    lookback_ms: Option<i64>,
    tenant: &Tenant,
    expr: &Expr,
    query: &str,
    query_params: &MetricQueryParams,
    opts: ResponseOptions,
    at_ms: i64,
    recent: bool,
    expiry_ms: i64,
) -> Result<Response, ApiError> {
    // Issue #917: an instant request on a server with a memory route that
    // may not use it is counted here; one that may is counted by the route.
    // A range request is counted once its engine evaluated.
    if !recent
        && query_params.step_ms == 0
        && let Some(route) = &state.recent
    {
        route.count(pulsus_read::Outcome::Request);
    }
    let engine_options = EngineOptions {
        lookback_ms,
        recent,
        expiry_ms: Some(expiry_ms),
        explain_only: false,
        language_request: opts.language_request,
    };
    // Issue #68 (M6-05): a sort-rooted INSTANT query's wire order is the
    // evaluator's own (that ordering is the function's whole point);
    // everything else — every non-sort query, and every range query
    // (upstream's own "sort is ineffective for range queries") — keeps
    // the encoder's deterministic label sort.
    let ordered = query_params.step_ms == 0 && pulsus_promql::expr_is_sort_root(expr);
    let shape = encode::ResponseShape {
        ordered,
        limit: opts.limit,
        stats_requested: opts.stats_requested,
    };
    let explain = opts.explain == ExplainMode::On;
    let (result, annotations, plan_explain, outcome, evaluated) =
        with_engine(state, engine_options, |engine| async move {
            engine.set_query_text(query);
            if explain {
                let (result, annotations, plan_explain) =
                    engine.query_explained(tenant, expr, query_params).await?;
                Ok((
                    result,
                    annotations,
                    Some(plan_explain),
                    engine.recent_outcome(),
                    engine.evaluated(),
                ))
            } else {
                let (result, annotations) = engine.query(tenant, expr, query_params).await?;
                Ok((
                    result,
                    annotations,
                    None,
                    engine.recent_outcome(),
                    engine.evaluated(),
                ))
            }
        })
        .await?;
    if query_params.step_ms > 0 {
        count_range_request(state, recent, evaluated);
    }
    let res =
        encode::query_response_annotated(result, plan_explain, at_ms, query, annotations, shape);
    Ok(with_recent_header(
        state, res, outcome, recent, expr, evaluated,
    ))
}

/// Issue #917: a range request on a server with a memory route that may not
/// use it, whose engine evaluated, is counted `request`; one that may is
/// counted by the route, and one answered from kept points alone is not
/// counted.
fn count_range_request(state: &AppState, recent: bool, evaluated: bool) {
    if !recent
        && evaluated
        && let Some(route) = &state.recent
    {
        route.count_range(pulsus_read::Outcome::Request);
    }
}

/// Issue #917: `X-Pulsus-Recent`, on a server with a memory route: how the
/// route ended, or `request` when the request may not use it, its engine
/// evaluated and the query reads a selector; absent otherwise.
fn with_recent_header(
    state: &AppState,
    mut res: Response,
    outcome: Option<pulsus_read::Outcome>,
    recent: bool,
    expr: &Expr,
    evaluated: bool,
) -> Response {
    if state.recent.is_none() {
        return res;
    }
    let outcome = outcome.or_else(|| {
        (!recent && evaluated && reads_a_selector(expr)).then_some(pulsus_read::Outcome::Request)
    });
    if let Some(outcome) = outcome {
        res.headers_mut().insert(
            axum::http::HeaderName::from_static("x-pulsus-recent"),
            axum::http::HeaderValue::from_static(outcome.label()),
        );
    }
    res
}

/// Issue #917: `expr` holds a vector selector. The parser caps the depth,
/// so the recursion is bounded.
fn reads_a_selector(expr: &Expr) -> bool {
    match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => true,
        Expr::Aggregate(aggregate) => {
            reads_a_selector(&aggregate.expr)
                || aggregate.param.as_deref().is_some_and(reads_a_selector)
        }
        Expr::Unary(u) => reads_a_selector(&u.expr),
        Expr::Binary(b) => reads_a_selector(&b.lhs) || reads_a_selector(&b.rhs),
        Expr::Paren(p) => reads_a_selector(&p.expr),
        Expr::Subquery(s) => reads_a_selector(&s.expr),
        Expr::Call(c) => c.args.args.iter().any(|a| reads_a_selector(a)),
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Extension(_) => false,
    }
}

/// Issue #778: `X-Pulsus-Read-Cache`, and with `hit` or `miss` the last
/// point kept.
fn with_read_cache_headers(
    mut res: Response,
    header: read_cache::Header,
    through_ms: Option<i64>,
) -> Response {
    let headers = res.headers_mut();
    headers.insert(
        axum::http::HeaderName::from_static("x-pulsus-read-cache"),
        axum::http::HeaderValue::from_static(header.as_str()),
    );
    if let Some(ms) = through_ms.filter(|_| header != read_cache::Header::Bypass)
        && let Ok(value) = axum::http::HeaderValue::from_str(&ms.to_string())
    {
        headers.insert(
            axum::http::HeaderName::from_static("x-pulsus-read-cache-through"),
            value,
        );
    }
    res
}

/// Issue #778: the read cache's view of the range request `whole`, compiled
/// once (issue #989 step 2.2), with the label cache read with `access`
/// (issue #914: `Preview` registers no tenant).
fn range_request<'a>(
    state: &AppState,
    engine: &MetricsEngine,
    cache: &read_cache::ReadCache,
    tenant: &Tenant,
    query: &'a str,
    whole: &WholeRequest,
    access: Access,
) -> Result<read_cache::RangeRequest<'a>, ApiError> {
    let params = whole.params();
    let facts = whole.facts()?;
    let key = read_cache::CacheKey::new(
        tenant.clone(),
        query,
        params,
        engine.lookback_ms(),
        whole.resolution_ms(),
    )
    .with_levels_id(whole.levels_id());
    let now = cache.now_ms();
    Ok(read_cache::RangeRequest {
        key,
        query,
        params: params.clone(),
        facts,
        retention_floor_ms: state
            .retention_days()
            .map(|d| now - i64::from(d) * 86_400_000 + 86_400_000),
        sweep_time_ms: state
            .label_cache
            .get()
            .and_then(|c| c.sweep_time_ms_in(access, tenant)),
    })
}

/// Issue #914: `X-Pulsus-Explain: only`: the statements the request would
/// send first, none sent, nothing counted, kept or evicted. A range request
/// takes the read cache's own decision: a range its kept points cover
/// evaluates nothing, a hit evaluates only the steps after them.
#[allow(clippy::too_many_arguments)]
async fn run_explain_only(
    state: &AppState,
    lookback_ms: Option<i64>,
    tenant: &Tenant,
    expr: &Expr,
    query: &str,
    params: &MetricQueryParams,
    opts: ResponseOptions,
    expiry_ms: i64,
) -> Result<Response, ApiError> {
    let range = params.step_ms > 0;
    let engine_options = EngineOptions {
        lookback_ms,
        recent: false,
        expiry_ms: Some(expiry_ms),
        explain_only: true,
        language_request: opts.language_request,
    };
    let stats = opts.stats_requested;
    let cache = state.read_cache.get().cloned().filter(|_| range);
    let (answer, read_cache_label) = with_engine(state, engine_options, |engine| {
        let cache = cache.clone();
        async move {
            let whole = engine.compile_whole(expr, params);
            let mut eval_p = params.clone();
            let mut label = None;
            let mut peer_miss = false;
            if let Some(cache) = cache {
                let req = range_request(
                    state,
                    &engine,
                    &cache,
                    tenant,
                    query,
                    &whole,
                    Access::Preview,
                )?;
                let preview = read_cache::preview_range(&cache, &req);
                label = Some(preview.label());
                match preview {
                    read_cache::RangePreview::Covered => {
                        let memory = if state.recent.is_some() {
                            pulsus_read::Memory::NoSelector
                        } else {
                            pulsus_read::Memory::Off
                        };
                        let empty = pulsus_read::ExplainOnly {
                            explain: pulsus_read::PlanExplain::new("metrics"),
                            statements: Vec::new(),
                            memory,
                        };
                        return Ok((empty, label));
                    }
                    read_cache::RangePreview::Hit { tail } => eval_p = tail,
                    read_cache::RangePreview::Miss => peer_miss = cache.may_ask_peers(params),
                    read_cache::RangePreview::Bypass(_) => {}
                }
            }
            let mut answer = engine
                .query_explain_only_whole(
                    tenant,
                    expr,
                    &whole,
                    &eval_p,
                    state.recent.as_ref(),
                    stats,
                )
                .await?;
            if peer_miss {
                answer
                    .explain
                    .undetermined
                    .push(read_cache::PEER_ENTRY.to_string());
            }
            Ok((answer, label))
        }
    })
    .await?;
    Ok(encode::explain_only_response(
        &answer,
        read_cache_label.as_deref(),
    ))
}

/// Issue #778: a range query through the read cache when it is built and
/// the request carries no explain header; otherwise [`run_query`].
#[allow(clippy::too_many_arguments)]
async fn run_range_query(
    state: &AppState,
    lookback_ms: Option<i64>,
    tenant: &Tenant,
    expr: &Expr,
    query: &str,
    params: &MetricQueryParams,
    opts: ResponseOptions,
    at_ms: i64,
    expiry_ms: i64,
) -> Result<Response, ApiError> {
    let cache = state.read_cache.get().cloned();
    let cache = match cache {
        Some(c) if opts.explain == ExplainMode::Off => c,
        other => {
            if let Some(cache) = other {
                cache.record_bypass(read_cache::BypassReason::Explain);
            }
            let recent = opts.explain == ExplainMode::Off && !opts.stats_requested;
            let res = run_query(
                state,
                lookback_ms,
                tenant,
                expr,
                query,
                params,
                opts,
                at_ms,
                recent,
                expiry_ms,
            )
            .await?;
            return Ok(with_read_cache_headers(
                res,
                read_cache::Header::Bypass,
                None,
            ));
        }
    };
    // Issue #803: the read cache runs inside the request's attempt, on the
    // attempt's one engine; the answer is encoded after the request is
    // accepted.
    let recent = !opts.stats_requested;
    let engine_options = EngineOptions {
        lookback_ms,
        recent,
        expiry_ms: Some(expiry_ms),
        explain_only: false,
        language_request: opts.language_request,
    };
    let (answer, outcome, evaluated) = with_engine(state, engine_options, |engine| {
        let cache = std::sync::Arc::clone(&cache);
        async move {
            engine.set_query_text(query);
            let whole = engine.compile_whole(expr, params);
            let req = range_request(state, &engine, &cache, tenant, query, &whole, Access::Serve)?;
            let answer =
                read_cache::answer_range_on(&cache, &engine, tenant, expr, &whole, req).await?;
            Ok((answer, engine.recent_outcome(), engine.evaluated()))
        }
    })
    .await?;
    count_range_request(state, recent, evaluated);
    let shape = encode::ResponseShape {
        ordered: false,
        limit: opts.limit,
        stats_requested: opts.stats_requested,
    };
    let res = encode::query_response_annotated(
        answer.result,
        None,
        at_ms,
        query,
        answer.annotations,
        shape,
    );
    let res = with_recent_header(state, res, outcome, recent, expr, evaluated);
    Ok(with_read_cache_headers(
        res,
        answer.header,
        answer.through_ms,
    ))
}

// ---------------------------------------------------------------------
// GET|POST /api/v1/labels
// ---------------------------------------------------------------------

pub(crate) async fn labels(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    let pairs = params::parse_pairs(raw.as_deref().unwrap_or(""));
    match labels_impl(state, &tenant, pairs).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

pub(crate) async fn labels_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match read_form_pairs(&headers, raw.as_deref(), body).await {
        Ok(pairs) => match labels_impl(state, &tenant, pairs).await {
            Ok(res) => res,
            Err(e) => e.into_response(),
        },
        Err(e) => e.into_response(),
    }
}

async fn labels_impl(
    state: AppState,
    tenant: &Tenant,
    pairs: Vec<(String, String)>,
) -> Result<Response, ApiError> {
    let (start_ms, end_ms) = parse_bounds(&pairs)?;
    let window = DataWindow { start_ms, end_ms };
    // Issue #471 M4: parsed before the engine call so an invalid value is
    // a `400 bad_data` rather than a served-then-discarded answer.
    let limit = params::parse_truncation_limit(params::get(&pairs, "limit"))?;
    let matches = params::get_all(&pairs, "match[]");
    let filters = parse_match_selectors(&matches)?;
    let filters = &filters;
    let names = with_engine(&state, None, |engine| async move {
        Ok(engine.label_names(tenant, filters, window).await?)
    })
    .await?;
    let warn = truncated(&names, limit);
    Ok(encode::string_array_response(
        truncate(names, limit),
        warning_for(warn),
    ))
}

/// Issue #471 M4. `true` iff the discovery `limit` actually cut the
/// result, which is the only case the reference warns in.
fn truncated<T>(items: &[T], limit: Option<usize>) -> bool {
    matches!(limit, Some(n) if items.len() > n)
}

/// Truncation is applied **last**, to the already-sorted, already-deduped
/// result: the ordering is the engine's `BTreeSet`/`sort`+`dedup` order,
/// not the SQL's, so "the first N" only means anything after that ordering
/// exists. It is a response-size cap, never a scan bound.
fn truncate<T>(mut items: Vec<T>, limit: Option<usize>) -> Vec<T> {
    if let Some(most) = limit {
        items.truncate(most);
    }
    items
}

fn warning_for(truncated: bool) -> Option<&'static str> {
    truncated.then_some(encode::TRUNCATION_WARNING)
}

// ---------------------------------------------------------------------
// GET /api/v1/label/{name}/values
// ---------------------------------------------------------------------

pub(crate) async fn label_values(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    let pairs = params::parse_pairs(raw.as_deref().unwrap_or(""));
    // Issue #471 M6: unescape the path segment BEFORE any storage lookup,
    // exactly as the reference does. Without this a `U__`-escaped
    // non-legacy label name never matched a stored key and the endpoint
    // silently returned the empty list.
    let name = params::unescape_label_name(&name);
    if name.is_empty() {
        return ApiError::Param(ParamError::EmptyLabelName).into_response();
    }
    match label_values_impl(state, &tenant, &name, pairs).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

async fn label_values_impl(
    state: AppState,
    tenant: &Tenant,
    name: &str,
    pairs: Vec<(String, String)>,
) -> Result<Response, ApiError> {
    let (start_ms, end_ms) = parse_bounds(&pairs)?;
    let window = DataWindow { start_ms, end_ms };
    let limit = params::parse_truncation_limit(params::get(&pairs, "limit"))?;
    let matches = params::get_all(&pairs, "match[]");
    let filters = parse_match_selectors(&matches)?;
    let filters = &filters;
    let values = with_engine(&state, None, |engine| async move {
        Ok(engine.label_values(tenant, name, filters, window).await?)
    })
    .await?;
    let warn = truncated(&values, limit);
    Ok(encode::string_array_response(
        truncate(values, limit),
        warning_for(warn),
    ))
}

// ---------------------------------------------------------------------
// GET|POST /api/v1/series
// ---------------------------------------------------------------------

pub(crate) async fn series(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    let pairs = params::parse_pairs(raw.as_deref().unwrap_or(""));
    match series_impl(state, &tenant, pairs).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

pub(crate) async fn series_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match read_form_pairs(&headers, raw.as_deref(), body).await {
        Ok(pairs) => match series_impl(state, &tenant, pairs).await {
            Ok(res) => res,
            Err(e) => e.into_response(),
        },
        Err(e) => e.into_response(),
    }
}

async fn series_impl(
    state: AppState,
    tenant: &Tenant,
    pairs: Vec<(String, String)>,
) -> Result<Response, ApiError> {
    let matches = params::get_all(&pairs, "match[]");
    if matches.is_empty() {
        return Err(ApiError::Param(ParamError::MissingMatch));
    }
    let (start_ms, end_ms) = parse_bounds(&pairs)?;
    let window = DataWindow { start_ms, end_ms };
    let limit = params::parse_truncation_limit(params::get(&pairs, "limit"))?;
    let filters = parse_match_selectors(&matches)?;
    let filters = &filters;
    let data = with_engine(&state, None, |engine| async move {
        Ok(engine.series(tenant, filters, window).await?)
    })
    .await?;
    let warn = truncated(&data, limit);
    Ok(encode::series_response(
        truncate(data, limit),
        warning_for(warn),
    ))
}

// ---------------------------------------------------------------------
// GET /api/v1/metadata
// ---------------------------------------------------------------------

pub(crate) async fn metadata(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match metadata_impl(
        state,
        &tenant,
        params::parse_pairs(raw.as_deref().unwrap_or("")),
    )
    .await
    {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

async fn metadata_impl(
    state: AppState,
    tenant: &Tenant,
    pairs: Vec<(String, String)>,
) -> Result<Response, ApiError> {
    let metric = params::metric(&pairs);
    let limit = params::parse_limit(params::get(&pairs, "limit"))?;
    let limit_per_metric = params::parse_limit_per_metric(params::get(&pairs, "limit_per_metric"))?;
    let items = with_engine(&state, None, |engine| async move {
        Ok(engine
            .metadata(tenant, metric, limit, limit_per_metric)
            .await?)
    })
    .await?;
    Ok(encode::metadata_response(items))
}

// ---------------------------------------------------------------------
// GET|POST /api/v1/query_exemplars (issue #501 part 2)
// ---------------------------------------------------------------------

/// Refuses an invalid `X-Scope-OrgID` (issue #635 part 4), as every
/// metrics route does, validates its parameters as the reference does
/// (issue #499), and answers from the exemplars `metric_exemplars` holds
/// for every vector selector of `query`.
pub(crate) async fn query_exemplars(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match exemplars_impl(
        state,
        &tenant,
        &params::parse_pairs(raw.as_deref().unwrap_or("")),
    )
    .await
    {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

pub(crate) async fn query_exemplars_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    match read_form_pairs(&headers, raw.as_deref(), body).await {
        Ok(pairs) => match exemplars_impl(state, &tenant, &pairs).await {
            Ok(res) => res,
            Err(e) => e.into_response(),
        },
        Err(e) => e.into_response(),
    }
}

/// `/query_exemplars` (issues #499, #501 part 2): `start` and `end`, absent
/// or empty meaning all time, `end` not before `start`, then the query.
/// A query with no vector selector reads nothing and answers
/// `{"status":"success"}`; otherwise every selector is a filter, matched
/// as `/series` matches `match[]`.
async fn exemplars_impl(
    state: AppState,
    tenant: &Tenant,
    pairs: &[(String, String)],
) -> Result<Response, ApiError> {
    let start_ms = match params::nonempty(pairs, "start") {
        Some(v) => params::parse_time(v)?,
        None => DISCOVERY_MIN_MS,
    };
    let end_ms = match params::nonempty(pairs, "end") {
        Some(v) => params::parse_time(v)?,
        None => DISCOVERY_MAX_MS,
    };
    if end_ms < start_ms {
        return Err(ApiError::Param(ParamError::ExemplarsEndBeforeStart));
    }
    let expr = pulsus_promql::parse(params::get(pairs, "query").unwrap_or(""))?;
    let selectors = pulsus_promql::exemplar_selectors(&expr)?;
    if selectors.is_empty() {
        return Ok(encode::query_exemplars_response(None));
    }
    let filters: Vec<DiscoveryFilter> = selectors
        .into_iter()
        .map(|(metric_name, name_matchers, matchers)| DiscoveryFilter {
            metric_name,
            name_matchers,
            matchers,
        })
        .collect();
    let filters = &filters;
    let answer = with_engine(&state, None, |engine| async move {
        Ok(engine
            .exemplars(tenant, filters, DataWindow { start_ms, end_ms })
            .await?)
    })
    .await?;
    Ok(encode::query_exemplars_response(Some(answer)))
}

// ---------------------------------------------------------------------
// GET /api/v1/status/*
// ---------------------------------------------------------------------

pub(crate) async fn status_buildinfo(State(state): State<AppState>) -> Response {
    encode::status_buildinfo_response(&state.build)
}

pub(crate) async fn status_config(State(state): State<AppState>) -> Response {
    match state.config.to_redacted_yaml() {
        Ok(yaml) => encode::status_config_response(&yaml),
        Err(err) => {
            tracing::error!(error = %err, "failed to render redacted config for status/config");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "failed to render configuration",
            )
                .into_response()
        }
    }
}

pub(crate) async fn status_flags() -> Response {
    encode::status_flags_response()
}

pub(crate) async fn status_runtimeinfo(State(state): State<AppState>) -> Response {
    let Some(retention_days) = state.retention_days() else {
        return ApiError::Unavailable.into_response();
    };
    let start_time = chrono::DateTime::<chrono::Utc>::from(state.started_at).to_rfc3339();
    let rollup_levels = state
        .rollup_levels
        .get()
        .map(|levels| {
            levels
                .levels
                .iter()
                .map(|level| pulsus_read::metrics::rollup::duration_text(level.res_ms))
                .collect()
        })
        .unwrap_or_default();
    encode::status_runtimeinfo_response(start_time, retention_days, rollup_levels)
}

pub(crate) async fn status_tsdb(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let tenant = match tenant_of(&headers) {
        Ok(t) => t,
        Err(e) => return e.into_response(),
    };
    let pairs = params::parse_pairs(raw.as_deref().unwrap_or(""));
    match status_tsdb_impl(state, &tenant, &pairs).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

async fn status_tsdb_impl(
    state: AppState,
    tenant: &Tenant,
    pairs: &[(String, String)],
) -> Result<Response, ApiError> {
    let limit = params::parse_tsdb_limit(params::get(pairs, "limit"))?;
    let status = with_engine(&state, None, |engine| async move {
        Ok(engine.tsdb_status(tenant, limit).await?)
    })
    .await?;
    Ok(encode::status_tsdb_response(status))
}

/// Issue #917: when the request passes its deadline, in unix milliseconds.
/// The server's `PULSUS_QUERY_TIMEOUT` runs from when the request entered
/// (`deadline_at`, set before its body was read); a shorter `timeout`
/// parameter runs from now, where its own timer starts.
fn expiry_of(
    requested: Option<params::RequestedTimeout>,
    server: std::time::Duration,
    deadline_at: Option<i64>,
) -> i64 {
    let ms = |d: std::time::Duration| i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
    let now = params::now_ms();
    let server_at = deadline_at.unwrap_or_else(|| now.saturating_add(ms(server)));
    let expiry = match requested {
        Some(r) => server_at.min(now.saturating_add(ms(r.effective(server)))),
        None => server_at,
    };
    #[cfg(test)]
    LAST_EXPIRY.set(Some(expiry));
    expiry
}

#[cfg(test)]
thread_local! {
    /// TEST SEAM (issue #917): the last expiry [`expiry_of`] computed on
    /// this thread.
    static LAST_EXPIRY: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) use tests::test_state;

#[cfg(test)]
mod tests {
    /// Issue #917: the server deadline set at entry is the expiry, however
    /// late the handler computes it; a shorter `timeout` runs from now.
    #[test]
    fn the_expiry_keeps_the_entry_deadline() {
        // The server deadline is 10 s from entry, far from the 80 ms the
        // request asks for, so only the requested expiry passes the second
        // assertion.
        let server = std::time::Duration::from_secs(10);
        let entered = params::now_ms() - 66;
        assert_eq!(
            expiry_of(None, server, Some(entered + 10_000)),
            entered + 10_000
        );
        let short = params::parse_timeout("80ms").expect("a timeout");
        let now = params::now_ms();
        let got = expiry_of(Some(short), server, Some(entered + 10_000));
        assert!(
            (now + 80..=now + 1_000).contains(&got),
            "{got} is not the requested 80 ms from {now}"
        );
        let long = params::parse_timeout("20s").expect("a timeout");
        assert_eq!(
            expiry_of(Some(long), server, Some(entered + 10_000)),
            entered + 10_000
        );
    }

    /// Issue #917: through the mounted router and the request-deadline
    /// layer, a POST whose body arrives 66 ms late, to `query` and to
    /// `query_range`, gets the expiry its server deadline set at entry:
    /// 150 ms from entry, not 150 ms from when the body was read.
    #[tokio::test]
    async fn a_late_post_body_keeps_the_entry_deadline() {
        use tower::ServiceExt;
        let timeout = std::time::Duration::from_millis(150);
        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(timeout),
            ..Config::default()
        };
        for (path, form) in [
            ("/api/v1/query", "query=up&time=1000"),
            (
                "/api/v1/query_range",
                "query=up&start=1000&end=2000&step=10",
            ),
        ] {
            let mut state = test_state();
            state.config = Arc::new(cfg.clone());
            let router = super::super::router()
                .with_state(state)
                .layer(crate::middleware::timeout_layer(&cfg));
            let body = axum::body::Body::from_stream(futures::stream::once(async move {
                tokio::time::sleep(std::time::Duration::from_millis(66)).await;
                Ok::<_, std::io::Error>(Bytes::from(form))
            }));
            let request = axum::http::Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(body)
                .expect("a request");
            LAST_EXPIRY.set(None);
            let entered = params::now_ms();
            let _ = router.oneshot(request).await.expect("a response");
            let got = LAST_EXPIRY
                .get()
                .unwrap_or_else(|| panic!("{path}: no expiry"));
            assert!(
                got <= entered + 150 + 30,
                "{path}: expiry {} ms after entry, past the 150 ms deadline",
                got - entered
            );
        }
    }

    use super::*;

    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use pulsus_config::Config;
    use pulsus_promql::MAX_EXPR_DEPTH;
    use serde_json::Value as JsonValue;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use tokio::sync::RwLock;

    use crate::app::BuildInfo;
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

    pub(in crate::prom_api) fn test_state() -> AppState {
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

    async fn status_and_body(res: Response) -> (StatusCode, serde_json::Value) {
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.expect("body");
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        (status, json)
    }

    // -----------------------------------------------------------------
    // Issue #262 — the depth cap at every PromQL entry point (AC 6/11)
    // -----------------------------------------------------------------

    /// Every `(path, method)` pair [`crate::prom_api::router`] mounts,
    /// extracted from `mod.rs`'s own `.route(` calls at test time — so a
    /// route added to `router()` is driven by the gate below
    /// automatically, rather than being copied into a hand list that
    /// goes stale.
    ///
    /// **Per route CALL, never per line.** `mod.rs`'s route calls are
    /// rustfmt-wrapped, so a line-based pair extractor lands on **6**
    /// (the six single-line `get(` routes, none of which carries a
    /// `post(`) rather than 17. The pinned counts below are what redden
    /// that implementation.
    ///
    /// Hard-fails on any fragment whose path or methods it cannot
    /// classify, so a silent extraction failure cannot pass vacuously.
    fn mounted_route_pairs() -> Vec<(String, &'static str)> {
        const MOD_RS: &str = include_str!("mod.rs");
        let body_start = MOD_RS
            .find("pub(crate) fn router()")
            .expect("mod.rs must declare `pub(crate) fn router()`");
        let body_end = MOD_RS[body_start..]
            .find("\n}\n")
            .expect("router()'s body must end at a column-0 brace")
            + body_start;
        let body = &MOD_RS[body_start..body_end];

        let mut pairs = Vec::new();
        for fragment in body.split(".route(").skip(1) {
            let open = fragment
                .find('"')
                .unwrap_or_else(|| panic!("unclassifiable .route( fragment: {fragment:?}"));
            let close = fragment[open + 1..]
                .find('"')
                .unwrap_or_else(|| panic!("unterminated route path in: {fragment:?}"))
                + open
                + 1;
            let path = fragment[open + 1..close].to_string();
            let mut methods: Vec<&'static str> = Vec::new();
            if fragment.contains("get(") {
                methods.push("GET");
            }
            if fragment.contains("post(") {
                methods.push("POST");
            }
            assert!(
                !methods.is_empty(),
                "no method could be classified for route {path}: {fragment:?}"
            );
            for method in methods {
                pairs.push((path.clone(), method));
            }
        }
        pairs
    }

    /// Percent-encodes every byte outside the unreserved set — `+` and
    /// space included, because a `+` in a form value decodes to a space
    /// and would silently change the query.
    fn urlencode(text: &str) -> String {
        let mut out = String::with_capacity(text.len() * 3);
        for byte in text.bytes() {
            match byte {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(byte as char)
                }
                _ => out.push_str(&format!("%{byte:02X}")),
            }
        }
        out
    }

    /// One PromQL expression, sent as BOTH `query` and `match[]`, with
    /// every range parameter every handler might want. Extra parameters
    /// are ignored by `params::get`, so one string drives all 17 pairs.
    fn every_param(expr: &str) -> String {
        let encoded = urlencode(expr);
        format!(
            "query={encoded}&match%5B%5D={encoded}&start=1700000000&end=1700000060&step=10&time=1700000000"
        )
    }

    /// Drives one `(path, method)` pair through the REAL router with the
    /// hermetic `test_state()` (`pool: None`).
    async fn drive(path: &str, method: &str, params: &str) -> (StatusCode, String, JsonValue) {
        use axum::Router;
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let uri = path.replace("{name}", "job");
        let app: Router = crate::prom_api::router().with_state(test_state());
        let request = if method == "GET" {
            Request::builder()
                .method("GET")
                .uri(format!("{uri}?{params}"))
                .body(Body::empty())
                .expect("GET request")
        } else {
            Request::builder()
                .method("POST")
                .uri(uri)
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(params.to_string()))
                .expect("POST request")
        };
        let res = app.oneshot(request).await.expect("router response");
        let content_type = res
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|v| v.to_str().expect("ascii content-type").to_string())
            .unwrap_or_default();
        let (status, json) = status_and_body(res).await;
        (status, content_type, json)
    }

    /// A left-deep `+` chain of `terms` terms — tree depth `terms`.
    /// Generated, never retyped.
    fn bin_chain(terms: usize) -> String {
        format!("1{}", " + 1".repeat(terms - 1))
    }

    /// **AC 6/11.** Every entry point `router()` mounts, driven with an
    /// over-deep expression in both `query` and `match[]`, against a
    /// pinned `(path, method) -> status` map.
    ///
    /// **The 503 leg is what makes the 400 leg mean something.** With
    /// `pool: None`, anything that gets PAST parse answers `503
    /// unavailable` and only a parse-time rejection answers `400` — the
    /// tree's own `query_without_a_pool_is_503_unavailable` and
    /// `query_malformed_promql_is_400_bad_data` are the standing proof
    /// of that split. So each PromQL-reading pair is asserted twice: the
    /// over-deep expression is a 400, and a well-formed `up` on the same
    /// pair is a 503. A handler answering 400 unconditionally fails.
    #[tokio::test]
    async fn every_mounted_promql_entry_point_rejects_an_over_deep_expression() {
        let pairs = mounted_route_pairs();
        let paths: BTreeSet<&str> = pairs.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(pairs.len(), 17, "extracted (path, method) pairs: {pairs:?}");
        assert_eq!(paths.len(), 12, "extracted paths: {paths:?}");

        // The eleven PromQL-reading pairs. Every one parses BEFORE
        // `engine_for`, which is why a pool-less state answers 400 here
        // and 503 on the control leg. Issue #501 part 2: `query_exemplars`
        // reads the store for a query with a selector.
        let reading: BTreeSet<(&str, &str)> = [
            ("/api/v1/query_exemplars", "GET"),
            ("/api/v1/query_exemplars", "POST"),
            ("/api/v1/query", "GET"),
            ("/api/v1/query", "POST"),
            ("/api/v1/query_range", "GET"),
            ("/api/v1/query_range", "POST"),
            ("/api/v1/labels", "GET"),
            ("/api/v1/labels", "POST"),
            ("/api/v1/label/{name}/values", "GET"),
            ("/api/v1/series", "GET"),
            ("/api/v1/series", "POST"),
        ]
        .into_iter()
        .collect();
        assert_eq!(reading.len(), 11);

        // The eight that never reach the guard. `metadata` and
        // `status/tsdb` call `engine_for` themselves, so hermetically
        // they are 503 — their `200`s in the plan's query set are LIVE
        // answers from a server that has a pool.
        let expected: BTreeMap<(&str, &str), StatusCode> = [
            ("/api/v1/metadata", StatusCode::SERVICE_UNAVAILABLE),
            ("/api/v1/status/tsdb", StatusCode::SERVICE_UNAVAILABLE),
            ("/api/v1/status/buildinfo", StatusCode::OK),
            ("/api/v1/status/config", StatusCode::OK),
            ("/api/v1/status/flags", StatusCode::OK),
            ("/api/v1/status/runtimeinfo", StatusCode::OK),
        ]
        .into_iter()
        .flat_map(|(path, status)| [(path, "GET"), (path, "POST")].map(|k| (k, status)))
        .collect();

        let over_deep = every_param(&bin_chain(MAX_EXPR_DEPTH + 1));
        let too_many_operators = every_param(&format!("1{}", "+1".repeat(2_001)));
        let well_formed = every_param("up");
        let mut observed: BTreeMap<(String, &'static str), u16> = BTreeMap::new();

        for (path, method) in &pairs {
            let key = (path.as_str(), *method);
            let (status, content_type, json) = drive(path, method, &over_deep).await;
            observed.insert((path.clone(), method), status.as_u16());

            if reading.contains(&key) {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {method}");
                assert_eq!(json["errorType"], "bad_data", "{path} {method}");
                assert_eq!(
                    json["error"], "query expression nesting depth 251 exceeds the 250 level limit",
                    "{path} {method}"
                );
                assert_eq!(content_type, "application/json", "{path} {method}");

                let (status, _, json) = drive(path, method, &too_many_operators).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {method}");
                assert_eq!(json["errorType"], "bad_data", "{path} {method}");
                assert_eq!(
                    json["error"], "the query has more than 2000 operators and brackets",
                    "{path} {method}"
                );

                // The control leg: the SAME pair, a well-formed query,
                // no pool.
                let (status, _, json) = drive(path, method, &well_formed).await;
                assert_eq!(
                    status,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{path} {method} control leg"
                );
                assert_eq!(json["errorType"], "unavailable", "{path} {method}");
            } else {
                let want = expected
                    .get(&key)
                    .unwrap_or_else(|| panic!("unpinned non-reading pair {path} {method}"));
                assert_eq!(status, *want, "{path} {method}");
            }
        }

        // The whole map as one artifact, so a pair that quietly stops
        // being driven cannot pass by being absent from the loop above.
        let pinned: BTreeMap<(String, &'static str), u16> = pairs
            .iter()
            .map(|(path, method)| {
                let code = if reading.contains(&(path.as_str(), *method)) {
                    400
                } else {
                    expected[&(path.as_str(), *method)].as_u16()
                };
                ((path.clone(), *method), code)
            })
            .collect();
        assert_eq!(observed, pinned);
    }

    /// **AC 11.** The plan's eleven literal queries, driven through the
    /// real router.
    ///
    /// **What the hermetic form can and cannot pin.** With `pool: None`
    /// an ACCEPTED query cannot reach an engine, so where the plan's
    /// query set records a live `200` this asserts the `503
    /// unavailable` that the same input produces here — which is the
    /// discriminator that matters: past parse is 503, a parse-time
    /// rejection is 400, and the guard sits inside parse. The `400`
    /// rows are byte-for-byte what a live server answers, because they
    /// never reach the pool.
    ///
    /// Q5 and Q7 are the non-vacuity legs: a cap implemented on query
    /// BYTES or token count refuses a 2,001-byte unary chain that folds
    /// to depth 1, or a 2,541-byte 177-term `or` chain that a dashboard
    /// could plausibly emit. Q8 is the query this issue exists for, and
    /// its depth field is asserted at **1,221** so the message is proved
    /// to carry the measured depth and not `limit + 1`.
    #[tokio::test]
    async fn the_plans_eleven_queries_answer_exactly_as_written() {
        let paren = |levels: usize| format!("{}1{}", "(".repeat(levels), ")".repeat(levels));
        let unary = |ops: usize| format!("{}1", "- ".repeat(ops));
        let sum_chain = |terms: usize| {
            let mut query = "sum(m0)".to_string();
            for i in 1..terms {
                query.push_str(&format!(" + sum(m{i})"));
            }
            query
        };
        let or_chain = |terms: usize| {
            let mut query = r#"up{i="0"}"#.to_string();
            for i in 1..terms {
                query.push_str(&format!(r#" or up{{i="{i}"}}"#));
            }
            query
        };
        let label_replace = |levels: usize| {
            format!(
                "{}up{}",
                "label_replace(".repeat(levels),
                r#", "d", "$1", "s", "(.*)")"#.repeat(levels)
            )
        };

        const TOO_DEEP_251: &str = "query expression nesting depth 251 exceeds the 250 level limit";
        const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
        const BAD: StatusCode = StatusCode::BAD_REQUEST;

        // Byte lengths are pinned so a generator edited into a
        // paraphrase reddens rather than quietly measuring something
        // else.
        struct Case {
            id: &'static str,
            path: &'static str,
            method: &'static str,
            query: String,
            bytes: usize,
            status: StatusCode,
            error_type: &'static str,
            error: Option<&'static str>,
        }
        let case = |id, path, method, query: String, bytes, status, error_type, error| Case {
            id,
            path,
            method,
            query,
            bytes,
            status,
            error_type,
            error,
        };

        let cases: Vec<Case> = vec![
            // id, path, method, query, bytes, status, errorType, error
            case(
                "Q1 boundary accepted",
                "/api/v1/query",
                "GET",
                bin_chain(250),
                997,
                UNAVAILABLE,
                "unavailable",
                None,
            ),
            case(
                "Q2 one level deeper",
                "/api/v1/query",
                "GET",
                bin_chain(251),
                1001,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q3 terms are not depth",
                "/api/v1/query",
                "POST",
                sum_chain(249),
                2875,
                UNAVAILABLE,
                "unavailable",
                None,
            ),
            case(
                "Q3 one term more",
                "/api/v1/query",
                "POST",
                sum_chain(250),
                2887,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q4 parens cost a level",
                "/api/v1/query",
                "GET",
                paren(249),
                499,
                UNAVAILABLE,
                "unavailable",
                None,
            ),
            case(
                "Q4 one paren more",
                "/api/v1/query",
                "GET",
                paren(250),
                501,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q5 2001 bytes, depth 1",
                "/api/v1/query",
                "GET",
                unary(1000),
                2001,
                UNAVAILABLE,
                "unavailable",
                None,
            ),
            case(
                "Q6 least-headroom shape",
                "/api/v1/query",
                "POST",
                label_replace(249),
                9713,
                UNAVAILABLE,
                "unavailable",
                None,
            ),
            case(
                "Q6 one level more",
                "/api/v1/query",
                "POST",
                label_replace(250),
                9752,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q7 the #255 datapoint",
                "/api/v1/query",
                "GET",
                or_chain(177),
                2541,
                UNAVAILABLE,
                "unavailable",
                None,
            ),
            case(
                "Q8 the issue's own query",
                "/api/v1/query",
                "GET",
                bin_chain(1221),
                4881,
                BAD,
                "bad_data",
                Some("query expression nesting depth 1221 exceeds the 250 level limit"),
            ),
            case(
                "Q9 series",
                "/api/v1/series",
                "POST",
                bin_chain(251),
                1001,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q9 labels",
                "/api/v1/labels",
                "GET",
                bin_chain(251),
                1001,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q9 label values",
                "/api/v1/label/{name}/values",
                "GET",
                bin_chain(251),
                1001,
                BAD,
                "bad_data",
                Some(TOO_DEEP_251),
            ),
            case(
                "Q11 empty query",
                "/api/v1/query",
                "POST",
                String::new(),
                0,
                BAD,
                "bad_data",
                Some("no expression found in input"),
            ),
        ];

        for Case {
            id,
            path,
            method,
            query,
            bytes,
            status,
            error_type,
            error,
        } in cases
        {
            assert_eq!(query.len(), bytes, "{id}: generated query length");
            let (got, content_type, json) = drive(path, method, &every_param(&query)).await;
            assert_eq!(got, status, "{id}: {json}");
            assert_eq!(json["errorType"], error_type, "{id}");
            if let Some(error) = error {
                assert_eq!(json["error"], error, "{id}");
            }
            assert_eq!(json["status"], "error", "{id}");
            assert_eq!(
                json.as_object().expect("object").len(),
                3,
                "{id}: the envelope is exactly three fields"
            );
            assert_eq!(content_type, "application/json", "{id}");
        }

        // Q10 — driven with the same over-deep `query`. Since issue #499
        // `query_exemplars` parses its `query`, so the depth guard refuses
        // it; `metadata` calls `engine_for` itself, so its plan-set `200`
        // is a LIVE answer and 503 is the hermetic one.
        let over_deep = every_param(&bin_chain(251));
        let (status, content_type, json) =
            drive("/api/v1/query_exemplars", "POST", &over_deep).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            json["error"],
            "query expression nesting depth 251 exceeds the 250 level limit"
        );
        assert_eq!(content_type, "application/json");
        let (status, _, json) = drive("/api/v1/metadata", "GET", &over_deep).await;
        assert_eq!(status, UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn query_without_a_pool_is_503_unavailable() {
        let res = query(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn query_missing_query_param_is_400_bad_data() {
        let res = query(State(test_state()), None, HeaderMap::new(), RawQuery(None)).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    #[tokio::test]
    async fn query_malformed_promql_is_400_bad_data() {
        let res = query(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up{".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
        // Envelope has exactly 3 fields — no `position`.
        assert_eq!(json.as_object().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn query_post_rejects_a_non_form_content_type() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        let res = query_post(
            State(test_state()),
            None,
            headers,
            RawQuery(None),
            Bytes::from_static(b"{}"),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    #[tokio::test]
    async fn query_range_missing_start_is_400_bad_data() {
        let res = query_range(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up&end=100&step=10".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    /// Issue #471 M3: the boundary moved by one step. `end=11001` is
    /// 11,001 step intervals — one past the cap — and the `error` string
    /// is asserted byte-for-byte against the metrics reference's own
    /// sentence, not by a `contains` over the bare number, which is what
    /// let the old point-rule wording look right while the predicate was
    /// wrong.
    #[tokio::test]
    async fn query_range_rejects_one_interval_past_the_cap_before_any_pool_check() {
        // No pool established at all — if this were 503 instead of 400, the
        // cap would not be "checked before any engine/DB call".
        let res = query_range(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up&start=0&end=11001&step=1".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
        assert_eq!(
            json["error"],
            "exceeded maximum resolution of 11,000 points per timeseries. \
             Try decreasing the query resolution (?step=XX)"
        );
    }

    #[tokio::test]
    async fn query_range_at_exactly_the_cap_passes_param_validation() {
        // Issue #471 M3: 11,000 step INTERVALS exactly — (11000-0)/1 ==
        // 11000, 11,001 grid points — must pass `check_range` and reach
        // the (missing) pool -> 503, not 400. This is the request the
        // reference serves and we used to reject.
        let res = query_range(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up&start=0&end=11000&step=1".to_string())),
        )
        .await;
        let (status, _) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn query_range_end_before_start_is_400_bad_data() {
        let res = query_range(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up&start=1000&end=0&step=1".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    /// Code-review round-1 fix: extreme (but individually parseable)
    /// `start`/`end` timestamps must resolve to a clean `400`, never a
    /// panic from `check_range`'s internal arithmetic.
    #[tokio::test]
    async fn query_range_with_extreme_timestamps_is_400_not_a_panic() {
        let res = query_range(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up&start=-1e300&end=1e300&step=1".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    #[tokio::test]
    async fn labels_without_a_pool_is_503_unavailable() {
        let res = labels(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn labels_with_no_match_params_still_reaches_the_pool_check() {
        // Optional match[] (Prometheus's own "no filter" contract) must not
        // be rejected as a param error.
        let res = labels(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, _) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Code-review round-1 fix: `{job="x"}` is a valid Prometheus `match[]`
    /// selector (matcher-only, no concrete metric name) — must reach the
    /// pool check (503), never `422` from the PromQL planner's stricter
    /// query-path contract.
    #[tokio::test]
    async fn labels_with_a_matcher_only_selector_reaches_the_pool_check() {
        let res = labels(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(r#"match[]=%7Bjob%3D%22x%22%7D"#.to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn label_values_with_a_matcher_only_selector_reaches_the_pool_check() {
        let res = label_values(
            State(test_state()),
            HeaderMap::new(),
            Path("job".to_string()),
            RawQuery(Some(r#"match[]=%7Bjob%3D%22x%22%7D"#.to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn series_with_a_matcher_only_selector_reaches_the_pool_check() {
        let res = series(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(r#"match[]=%7Bjob%3D%22x%22%7D"#.to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    /// Issue #89: a `__name__` regex matcher in `match[]` is no longer a
    /// parse-time rejection — it reaches the read path (here: the pool
    /// check) carrying its name matchers, exactly as the matcher-only
    /// selector above does.
    #[tokio::test]
    async fn labels_with_a_name_regex_matcher_reaches_the_pool_check() {
        let res = labels(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(
                r#"match[]=%7B__name__%3D~%22up.%2A%22%7D"#.to_string(),
            )),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    /// A non-vector-selector `match[]` value stays `422 execution` — the
    /// remaining, deterministic `series_selector` rejection (the
    /// conformance manifest's retargeted `unsupported-selector` pin).
    #[tokio::test]
    async fn labels_with_a_non_selector_match_is_422_execution() {
        let res = labels(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(r#"match[]=sum(up)"#.to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(json["errorType"], "execution");
    }

    /// AC2: the parse layer populates the `name_matchers` channel.
    #[test]
    fn parse_match_selectors_extracts_a_name_regex_into_the_name_channel() {
        let filters = parse_match_selectors(&[r#"{__name__=~"up.*",job="api"}"#]).unwrap();
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].metric_name, None);
        assert_eq!(filters[0].name_matchers.len(), 1);
        assert_eq!(filters[0].name_matchers[0].key, "__name__");
        assert_eq!(filters[0].matchers.len(), 1);
        assert_eq!(filters[0].matchers[0].key, "job");
    }

    /// The common cases keep an empty name channel (no fan-out routing).
    #[test]
    fn parse_match_selectors_leaves_the_name_channel_empty_for_ordinary_selectors() {
        let filters = parse_match_selectors(&[r#"up{job="api"}"#, r#"{job="api"}"#]).unwrap();
        assert_eq!(filters[0].metric_name, Some("up".to_string()));
        assert!(filters[0].name_matchers.is_empty());
        assert_eq!(filters[1].metric_name, None);
        assert!(filters[1].name_matchers.is_empty());
    }

    #[tokio::test]
    async fn label_values_without_a_pool_is_503_unavailable() {
        let res = label_values(
            State(test_state()),
            HeaderMap::new(),
            Path("job".to_string()),
            RawQuery(None),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn series_without_any_match_param_is_400_bad_data() {
        let res = series(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    #[tokio::test]
    async fn series_with_a_match_param_reaches_the_pool_check() {
        let res = series(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some("match[]=up".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn series_post_rejects_a_non_form_content_type() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        let res = series_post(
            State(test_state()),
            headers,
            RawQuery(None),
            Bytes::from_static(b"{}"),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    #[tokio::test]
    async fn metadata_without_a_pool_is_503_unavailable() {
        let res = metadata(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    #[tokio::test]
    async fn metadata_invalid_limit_is_400_bad_data() {
        let res = metadata(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some("limit=abc".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    /// Issue #501 part 2: a query with no selector reads nothing — no
    /// pool established at all, and the answer is the bare success, with
    /// no `data`.
    #[tokio::test]
    async fn query_exemplars_without_a_selector_is_a_bare_success_with_no_engine_call() {
        let (status, json) = get_status("/api/v1/query_exemplars", "query=1").await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json, serde_json::json!({"status": "success"}));
    }

    #[tokio::test]
    async fn query_exemplars_post_without_a_selector_is_a_bare_success() {
        let (status, _, json) = drive("/api/v1/query_exemplars", "POST", "query=1").await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json, serde_json::json!({"status": "success"}));
    }

    #[tokio::test]
    async fn status_buildinfo_has_the_documented_fields() {
        let res = status_buildinfo(State(test_state())).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::OK);
        for field in [
            "version",
            "revision",
            "branch",
            "buildUser",
            "buildDate",
            "goVersion",
        ] {
            assert!(
                json["data"].get(field).is_some(),
                "missing field {field:?} in {json}"
            );
        }
    }

    #[tokio::test]
    async fn status_config_redacts_the_password() {
        let mut cfg = Config::default();
        cfg.clickhouse.auth.password = pulsus_config::Secret::new("s3cret");
        let state = AppState {
            config: Arc::new(cfg),
            ..test_state()
        };
        let res = status_config(State(state)).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!json["data"]["yaml"].as_str().unwrap().contains("s3cret"));
    }

    #[tokio::test]
    async fn status_flags_is_ok_with_no_pool_needed() {
        let res = status_flags().await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["data"], serde_json::json!({}));
    }

    #[tokio::test]
    async fn status_runtimeinfo_reports_retention_and_a_parseable_start_time() {
        let res = status_runtimeinfo(State(test_state())).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["data"]["storageRetention"], "7d");
        let start_time = json["data"]["startTime"].as_str().unwrap();
        assert!(chrono::DateTime::parse_from_rfc3339(start_time).is_ok());
        assert_eq!(json["data"]["rollupLevels"], serde_json::json!([]));
    }

    /// **B6 (issue #18 part B): `runtimeinfo` lists the rollup levels the
    /// slot holds, smallest first, as durations**; an empty slot is `[]`.
    #[tokio::test]
    async fn b6_runtimeinfo_lists_the_rollup_levels() {
        use pulsus_read::metrics::rollup::{Level, Levels};
        let levels = |secs: &[i64]| Levels {
            levels: secs
                .iter()
                .map(|seconds| Level {
                    res_ms: seconds * 1000,
                    table: format!("metric_samples_{seconds}s"),
                    from_ms: 0,
                })
                .collect(),
            shards: 1,
            counter_buckets: 5,
        };
        for (secs, want) in [
            (
                &[60, 720, 7200, 86400][..],
                serde_json::json!(["1m", "12m", "2h", "1d"]),
            ),
            (&[720, 86400][..], serde_json::json!(["12m", "1d"])),
            (&[][..], serde_json::json!([])),
        ] {
            let state = test_state();
            if !secs.is_empty() {
                state.rollup_levels.set(levels(secs));
            }
            let res = status_runtimeinfo(State(state)).await;
            let (status, json) = status_and_body(res).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(json["data"]["rollupLevels"], want, "{secs:?}");
        }
    }

    #[tokio::test]
    async fn status_tsdb_without_a_pool_is_503_unavailable() {
        let res = status_tsdb(State(test_state()), HeaderMap::new(), RawQuery(None)).await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    // -----------------------------------------------------------------
    // Issue #471 M1 — a POST reads the URL query string too
    // -----------------------------------------------------------------

    fn form_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "application/x-www-form-urlencoded".parse().unwrap(),
        );
        headers
    }

    /// The merge order is the reference's: body pairs first, then URL
    /// pairs. That is what makes `get` yield the BODY value for a key
    /// present in both, and `get_all` yield body matches before URL
    /// matches.
    #[tokio::test]
    async fn read_form_pairs_orders_body_before_url() {
        let pairs = read_form_pairs(
            &form_headers(),
            Some("match%5B%5D=b&time=200"),
            Bytes::from_static(b"match%5B%5D=a&time=100"),
        )
        .await
        .expect("form pairs");
        assert_eq!(
            pairs,
            vec![
                ("match[]".to_string(), "a".to_string()),
                ("time".to_string(), "100".to_string()),
                ("match[]".to_string(), "b".to_string()),
                ("time".to_string(), "200".to_string()),
            ]
        );
        assert_eq!(params::get(&pairs, "time"), Some("100"));
        assert_eq!(params::get_all(&pairs, "match[]"), vec!["a", "b"]);
    }

    /// The shape the defect was about: an empty body with every parameter
    /// in the URL. Before M1 this produced an empty pair vector.
    #[tokio::test]
    async fn read_form_pairs_reads_the_url_when_the_body_is_empty() {
        let pairs = read_form_pairs(
            &form_headers(),
            Some("match%5B%5D=up%7Bjob%3D%22api%22%7D&start=1&end=2"),
            Bytes::new(),
        )
        .await
        .expect("form pairs");
        assert_eq!(params::get_all(&pairs, "match[]"), vec![r#"up{job="api"}"#]);
        assert_eq!(params::get(&pairs, "start"), Some("1"));
    }

    /// The URL half must not defeat the content-type rejection: a
    /// non-form POST is still `400`, parameters in the URL or not.
    #[tokio::test]
    async fn a_non_form_post_is_still_rejected_even_with_url_parameters() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        let res = query_post(
            State(test_state()),
            None,
            headers,
            RawQuery(Some("query=up".to_string())),
            Bytes::from_static(b"{}"),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
    }

    /// A POST whose parameters live in the URL now reaches the same
    /// parameter validation a GET does: `query` is found, and the request
    /// gets as far as the (missing) pool. Before M1 it was
    /// `400 missing required parameter 'query'`.
    #[tokio::test]
    async fn a_post_with_url_only_parameters_reaches_the_pool_check() {
        let res = query_post(
            State(test_state()),
            None,
            form_headers(),
            RawQuery(Some("query=up".to_string())),
            Bytes::new(),
        )
        .await;
        let (status, _) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// `/series` requires `match[]`; supplying it in the URL alone is now
    /// enough, on every one of the four POST routes' shared reader.
    #[tokio::test]
    async fn a_series_post_with_a_url_only_match_reaches_the_pool_check() {
        let res = series_post(
            State(test_state()),
            form_headers(),
            RawQuery(Some("match%5B%5D=up".to_string())),
            Bytes::new(),
        )
        .await;
        let (status, _) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    // -----------------------------------------------------------------
    // Issue #471 M2 — the `timeout` request parameter's rejections
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn an_unparseable_timeout_is_400_bad_data_before_any_pool_check() {
        for raw in ["abc", "1ns", "0", "-1"] {
            let res = query(
                State(test_state()),
                None,
                HeaderMap::new(),
                RawQuery(Some(format!("query=up&timeout={raw}"))),
            )
            .await;
            let (status, json) = status_and_body(res).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "timeout={raw}");
            assert_eq!(json["errorType"], "bad_data", "timeout={raw}");
        }
        for raw in ["abc", "1ns"] {
            let res = query_range(
                State(test_state()),
                None,
                HeaderMap::new(),
                RawQuery(Some(format!(
                    "query=up&start=0&end=100&step=1&timeout={raw}"
                ))),
            )
            .await;
            let (status, json) = status_and_body(res).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "timeout={raw}");
            assert_eq!(json["errorType"], "bad_data", "timeout={raw}");
        }
    }

    /// A well-formed `timeout` is not itself an error: the request gets as
    /// far as the (missing) pool, so an implementation that answers the
    /// requested-timeout envelope eagerly whenever the parameter is
    /// present reddens here without needing a live server.
    #[tokio::test]
    async fn a_valid_timeout_does_not_short_circuit_the_request() {
        let res = query(
            State(test_state()),
            None,
            HeaderMap::new(),
            RawQuery(Some("query=up&timeout=0.001".to_string())),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["errorType"], "unavailable");
    }

    // -----------------------------------------------------------------
    // Issue #471 M4/M6 — `limit` and `U__` rejections at the boundary
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn an_invalid_discovery_limit_is_400_before_any_pool_check() {
        for (path_pairs, want) in [
            (
                "limit=-1",
                "invalid parameter \"limit\": limit must be non-negative",
            ),
            (
                "limit=abc",
                "invalid parameter \"limit\": cannot parse \"abc\" to an integer",
            ),
        ] {
            let res = labels(
                State(test_state()),
                HeaderMap::new(),
                RawQuery(Some(path_pairs.to_string())),
            )
            .await;
            let (status, json) = status_and_body(res).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path_pairs}");
            assert_eq!(json["errorType"], "bad_data", "{path_pairs}");
            assert_eq!(json["error"], want, "{path_pairs}");

            let res = label_values(
                State(test_state()),
                HeaderMap::new(),
                Path("job".to_string()),
                RawQuery(Some(path_pairs.to_string())),
            )
            .await;
            let (status, json) = status_and_body(res).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path_pairs}");
            assert_eq!(json["error"], want, "{path_pairs}");

            let res = series(
                State(test_state()),
                HeaderMap::new(),
                RawQuery(Some(format!("match%5B%5D=up&{path_pairs}"))),
            )
            .await;
            let (status, json) = status_and_body(res).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path_pairs}");
            assert_eq!(json["error"], want, "{path_pairs}");
        }
    }

    /// A valid `limit` reaches the (missing) pool rather than being an
    /// error in itself — including `limit=0`, which means *no limit* on
    /// these three routes.
    #[tokio::test]
    async fn a_valid_discovery_limit_reaches_the_pool_check() {
        for raw in ["limit=0", "limit=1", "limit=%2B2", "limit="] {
            let res = labels(
                State(test_state()),
                HeaderMap::new(),
                RawQuery(Some(raw.to_string())),
            )
            .await;
            let (status, _) = status_and_body(res).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{raw}");
        }
    }

    /// Issue #471 M6: `U__` alone unescapes to the empty string, which is
    /// `400 bad_data` with the reference's own literal — and it is decided
    /// before the pool is ever consulted.
    #[tokio::test]
    async fn an_empty_unescaped_label_name_is_400_bad_data() {
        let res = label_values(
            State(test_state()),
            HeaderMap::new(),
            Path("U__".to_string()),
            RawQuery(None),
        )
        .await;
        let (status, json) = status_and_body(res).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["errorType"], "bad_data");
        assert_eq!(json["error"], "invalid label name: \"\"");
    }

    /// A name that is merely not legacy-legal is not rejected at all — it
    /// reaches the engine unchanged, exactly as on the reference.
    #[tokio::test]
    async fn a_non_legacy_label_name_without_the_prefix_is_not_rejected() {
        for name in ["a-b", "U__bad_zz"] {
            let res = label_values(
                State(test_state()),
                HeaderMap::new(),
                Path(name.to_string()),
                RawQuery(None),
            )
            .await;
            let (status, _) = status_and_body(res).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{name}");
        }
    }

    // -----------------------------------------------------------------
    // Issue #499 — every query API parameter honoured, rejected or warned
    // -----------------------------------------------------------------

    fn pairs_of(raw: &str) -> Vec<(String, String)> {
        params::parse_pairs(raw)
    }

    /// P6: a discovery request with no range, or an empty one, reads all
    /// time.
    #[test]
    fn a_discovery_with_no_range_reads_all_time() {
        let all_time = (DISCOVERY_MIN_MS, DISCOVERY_MAX_MS);
        assert_eq!(
            all_time,
            (-9_223_309_901_257_974_000, 9_223_309_901_257_974_999)
        );
        assert_eq!(parse_bounds(&[]).unwrap(), all_time);
        assert_eq!(parse_bounds(&pairs_of("start=&end=")).unwrap(), all_time);
        assert_eq!(
            parse_bounds(&pairs_of("start=10")).unwrap(),
            (10_000, DISCOVERY_MAX_MS)
        );
    }

    /// One `(status, error)` through the real router, GET.
    async fn get_status(path: &str, params: &str) -> (StatusCode, JsonValue) {
        let (status, _, json) = drive(path, "GET", params).await;
        (status, json)
    }

    const LOOKBACK_ABC: &str =
        "error parsing lookback delta duration: cannot parse \"abc\" to a valid duration";
    const LOOKBACK_1E300: &str = "error parsing lookback delta duration: cannot parse \"1e300\" \
                                  to a valid duration. It overflows int64";

    /// H1: an invalid `lookback_delta` is a 400 on both query routes,
    /// before any engine.
    #[tokio::test]
    async fn an_invalid_lookback_delta_is_400_on_both_query_routes() {
        for (path, base) in [
            ("/api/v1/query", "query=up"),
            ("/api/v1/query_range", "query=up&start=0&end=100&step=1"),
        ] {
            for (raw, want) in [("abc", LOOKBACK_ABC), ("1e300", LOOKBACK_1E300)] {
                let (status, json) =
                    get_status(path, &format!("{base}&lookback_delta={raw}")).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {raw}: {json}");
                assert_eq!(json["errorType"], "bad_data", "{path} {raw}");
                assert_eq!(json["error"], want, "{path} {raw}");
            }
        }
    }

    /// H3: `limit` on the query routes is read by the discovery parser.
    #[tokio::test]
    async fn the_query_routes_read_limit() {
        for (path, base) in [
            ("/api/v1/query", "query=up"),
            ("/api/v1/query_range", "query=up&start=0&end=100&step=1"),
        ] {
            let (status, json) = get_status(path, &format!("{base}&limit=-1")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {json}");
            assert_eq!(
                json["error"], "invalid parameter \"limit\": limit must be non-negative",
                "{path}"
            );
            let (status, json) = get_status(path, &format!("{base}&limit=abc")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {json}");
            assert_eq!(
                json["error"], "invalid parameter \"limit\": cannot parse \"abc\" to an integer",
                "{path}"
            );
            let (status, json) = get_status(path, &format!("{base}&limit=2")).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {json}");
        }
    }

    /// H4: an empty `time`, `timeout`, `start` or `end` means absent.
    #[tokio::test]
    async fn an_empty_value_means_absent() {
        for (path, params) in [
            ("/api/v1/query", "query=up&time="),
            ("/api/v1/query", "query=up&timeout="),
            ("/api/v1/labels", "start=&end="),
            ("/api/v1/series", "match%5B%5D=up&start="),
        ] {
            let (status, json) = get_status(path, params).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{path}?{params}: {json}"
            );
        }
    }

    /// H6: `/status/tsdb`'s `limit`.
    #[tokio::test]
    async fn the_tsdb_limit_is_checked() {
        for (raw, want) in [
            ("0", "limit must be a positive number"),
            ("10001", "limit must not exceed 10000"),
        ] {
            let (status, json) = get_status("/api/v1/status/tsdb", &format!("limit={raw}")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{raw}: {json}");
            assert_eq!(json["error"], want, "{raw}");
        }
        let (status, json) = get_status("/api/v1/status/tsdb", "limit=5").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{json}");
    }

    /// H7: `/query_exemplars` validates as the reference does, and a query
    /// with no selector answers the bare success.
    #[tokio::test]
    async fn query_exemplars_validates_its_parameters() {
        let path = "/api/v1/query_exemplars";
        let (status, json) = get_status(path, "").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(json["error"], "no expression found in input");
        for params in ["query=up%7B", "query=up&start=abc"] {
            let (status, json) = get_status(path, params).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{params}: {json}");
        }
        let (status, json) = get_status(path, "query=up&start=10&end=5").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(
            json["error"],
            "end timestamp must not be before start timestamp"
        );
        let (status, json) = get_status(path, "query=1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json, serde_json::json!({"status": "success"}));
        let (status, _, json) = drive(path, "POST", "query=up%7B").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
    }
}
