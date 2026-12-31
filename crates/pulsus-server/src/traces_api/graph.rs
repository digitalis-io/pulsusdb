//! `GET /api/traces/v1/service_graph` (issue #173, M7-E1; docs/api.md
//! §4.5): parse the window and the optional `step` (`params.rs`) — all
//! **before** the pool, same discipline as `search.rs`/`metrics.rs`, so
//! every 400-class failure resolves without ClickHouse — →
//! `TraceEngine::service_graph`, or `service_graph_steps` with a step
//! (issue #870) → shape the documented JSON envelope here. Thin by design:
//! the two-level pushed-down aggregation and its 422 scan-budget throw stay
//! in `pulsus-read`. There is no Tempo-compat alias: the interop reference
//! has no service-graph HTTP endpoint (its panels read the edge metrics as
//! Prometheus series), so this is a PulsusDB-native surface only.

use axum::Json;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Serialize, Serializer};
use serde_json::{Value, json};

use pulsus_model::{Tenant, tenant_from_headers};
use pulsus_read::{GraphStepValues, GraphStepsRow, GraphWindow, ServiceGraph};

use crate::app::AppState;

use super::engine::with_engine;
use super::error::ApiError;
use super::params;

/// `GET /api/traces/v1/service_graph`.
pub(crate) async fn service_graph(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    match graph_impl(state, tenant, raw.as_deref().unwrap_or("")).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

async fn graph_impl(state: AppState, tenant: Tenant, raw: &str) -> Result<Response, ApiError> {
    let now_ns = super::tags::now_unix_nanos();
    let params = params::parse_graph_params(raw, now_ns)?;
    let retention_days = state.retention_days().ok_or(ApiError::PoolUnavailable)?;
    // docs/api.md §4, "Retention": the window starts at the cutoff.
    let window = GraphWindow {
        start_ns: params::floored_start(
            params.start_ns,
            params.end_ns,
            params::retention_floor_ns(retention_days, now_ns),
        ),
        end_ns: params.end_ns,
    };

    let Some(step) = params.step else {
        let graph = with_engine(&state, &tenant, None, |engine| async move {
            Ok(engine.service_graph(window).await?)
        })
        .await?;
        return Ok((StatusCode::OK, Json(render(&graph))).into_response());
    };
    let graph = with_engine(&state, &tenant, None, |engine| async move {
        Ok(engine.service_graph_steps(window, step).await?)
    })
    .await?;
    Ok((StatusCode::OK, Json(SteppedGraph::of(&graph))).into_response())
}

/// The stepped answer (issue #870), written straight to the body: its
/// steps can number 100,000, and a [`Value`] of each costs many times its
/// text. Fields are in the order [`render`]'s are written.
#[derive(Serialize)]
struct SteppedGraph<'a> {
    edges: Vec<SteppedEdge<'a>>,
    truncated: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SteppedEdge<'a> {
    client: &'a str,
    connection_type: &'a str,
    server: &'a str,
    #[serde(serialize_with = "write_steps")]
    steps: &'a [GraphStepValues],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Step {
    calls: u64,
    failed: u64,
    p50_ns: f64,
    p95_ns: f64,
    p99_ns: f64,
    start_ms: i64,
}

impl<'a> SteppedGraph<'a> {
    fn of(graph: &'a ServiceGraph<GraphStepsRow>) -> Self {
        let edges = graph.edges.iter().map(|edge| SteppedEdge {
            client: &edge.client,
            connection_type: &edge.conn_type,
            server: &edge.server,
            steps: &edge.steps,
        });
        Self {
            edges: edges.collect(),
            truncated: graph.truncated,
        }
    }
}

fn write_steps<S: Serializer>(
    steps: &&[GraphStepValues],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(steps.iter().map(|step| Step {
        calls: step.calls,
        failed: step.failed,
        p50_ns: quantile(&step.quantiles_ns, 0),
        p95_ns: quantile(&step.quantiles_ns, 1),
        p99_ns: quantile(&step.quantiles_ns, 2),
        start_ms: step.start_ms,
    }))
}

/// `quantiles_ns` is `[p50, p95, p99]` by construction
/// (`quantilesTDigest(0.5, 0.95, 0.99)`); read defensively so a
/// pathologically short array can never panic the handler.
fn quantile(quantiles_ns: &[f64], index: usize) -> f64 {
    quantiles_ns.get(index).copied().unwrap_or(0.0)
}

/// Shapes the documented docs/api.md §4.5 envelope: one object per
/// `(client, server, connectionType)` edge with its replay-deduped `calls`,
/// `failed` count, and the three TDigest latency quantiles as `p50Ns`/
/// `p95Ns`/`p99Ns` (nanoseconds, `f64`). `truncated` is the non-silent cap
/// indicator.
fn render(graph: &ServiceGraph) -> Value {
    let edges: Vec<Value> = graph
        .edges
        .iter()
        .map(|edge| {
            json!({
                "client": edge.client,
                "server": edge.server,
                "connectionType": edge.conn_type,
                "calls": edge.calls,
                "failed": edge.failed,
                "p50Ns": quantile(&edge.quantiles_ns, 0),
                "p95Ns": quantile(&edge.quantiles_ns, 1),
                "p99Ns": quantile(&edge.quantiles_ns, 2),
            })
        })
        .collect();
    json!({ "edges": edges, "truncated": graph.truncated })
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::error::testutil::error_body;
    use super::*;
    use crate::app::BuildInfo;
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};
    use pulsus_config::Config;
    use pulsus_read::GraphEdgeRow;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    pub(in super::super) fn test_state() -> AppState {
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
    /// `error::testutil::error_body`, which asserts Tempo's container on
    /// the way through (#384).
    async fn run(query: &str) -> (StatusCode, String) {
        let res = service_graph(
            State(test_state()),
            HeaderMap::new(),
            RawQuery(Some(query.to_string())),
        )
        .await;
        error_body(res).await
    }

    // Param failures resolve BEFORE the pool is consulted, so the no-pool
    // test state exercises them end to end; a well-formed request stops at
    // 503 (no pool), proving parse precedes execution.

    /// No window is the last hour, the metrics routes' rule (§4.4).
    #[tokio::test]
    async fn a_missing_window_is_the_last_hour_not_an_error() {
        let (status, body) = run("").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
    }

    #[tokio::test]
    async fn an_inverted_range_is_400() {
        let (status, body) = run("start=200&end=100").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {body}");
    }

    /// `since` is read only when `start` is absent, so sending it beside
    /// both bounds is not an error.
    #[tokio::test]
    async fn since_beside_absolute_bounds_is_not_an_error() {
        let (status, body) = run("since=1h&start=1700000000&end=1700003600").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body {body}");
    }

    /// Issue #870: every `step` fault is a `400` before the pool, with its
    /// message; the window's own fault comes first.
    #[tokio::test]
    async fn a_step_fault_is_400_with_its_message() {
        let whole = "expected a positive whole number of minutes (e.g. 60, 1m, 5m, 1h30m)";
        for step in ["90s", "500ms", "0", "-60", "abc", "1d"] {
            let (status, body) = run(&format!("start=1700000000&end=1700003600&step={step}")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{step}");
            assert_eq!(body, format!("invalid 'step' {step:?}: {whole}"));
        }
        let (status, body) = run("start=1700000000&end=1700172800&step=1m").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body,
            "step of 1m0s is too small, minimum step for given range is 2m0s"
        );
        let (_, body) = run("start=200&end=100&step=abc").await;
        assert_eq!(
            body,
            "invalid range: end (100) must be greater than start (200)"
        );
        let (status, _) = run("start=1700000000&end=1700172800&step=2m0s").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn a_well_formed_request_without_a_pool_is_503() {
        let (status, body) = run("start=1700000000&end=1700003600").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse pool not yet established");
    }

    #[test]
    fn render_shapes_the_documented_envelope() {
        let graph = ServiceGraph {
            edges: vec![GraphEdgeRow {
                client: "checkout".to_string(),
                server: "payments".to_string(),
                conn_type: "rpc".to_string(),
                calls: 123,
                failed: 4,
                quantiles_ns: vec![1_200_000.0, 3_400_000.0, 9_900_000.0],
            }],
            truncated: false,
        };
        let json = render(&graph);
        assert_eq!(json["truncated"], false);
        let edge = &json["edges"][0];
        assert_eq!(edge["client"], "checkout");
        assert_eq!(edge["server"], "payments");
        assert_eq!(edge["connectionType"], "rpc");
        assert_eq!(edge["calls"], 123);
        assert_eq!(edge["failed"], 4);
        assert_eq!(edge["p50Ns"], 1_200_000.0);
        assert_eq!(edge["p95Ns"], 3_400_000.0);
        assert_eq!(edge["p99Ns"], 9_900_000.0);
        assert_eq!(
            serde_json::to_string(&json).expect("serializes"),
            concat!(
                r#"{"edges":[{"calls":123,"client":"checkout","connectionType":"rpc","failed":4,"#,
                r#""p50Ns":1200000.0,"p95Ns":3400000.0,"p99Ns":9900000.0,"server":"payments"}],"#,
                r#""truncated":false}"#
            )
        );
    }

    /// Issue #870: the stepped body, byte for byte.
    #[test]
    fn the_stepped_body_is_the_documented_one() {
        let step = |start_ms, calls, failed, latency: f64| GraphStepValues {
            start_ms,
            calls,
            failed,
            quantiles_ns: vec![latency, latency * 2.0, latency * 3.0],
        };
        let graph = ServiceGraph {
            edges: vec![GraphStepsRow {
                client: "checkout".to_string(),
                server: "payments".to_string(),
                conn_type: "rpc".to_string(),
                steps: vec![
                    step(1_700_000_100_000, 123, 4, 1_200_000.0),
                    step(1_700_000_700_000, 1, 0, 1.5),
                ],
            }],
            truncated: true,
        };
        assert_eq!(
            serde_json::to_string(&SteppedGraph::of(&graph)).expect("serializes"),
            concat!(
                r#"{"edges":[{"client":"checkout","connectionType":"rpc","server":"payments","steps":["#,
                r#"{"calls":123,"failed":4,"p50Ns":1200000.0,"p95Ns":2400000.0,"p99Ns":3600000.0,"startMs":1700000100000},"#,
                r#"{"calls":1,"failed":0,"p50Ns":1.5,"p95Ns":3.0,"p99Ns":4.5,"startMs":1700000700000}"#,
                r#"]}],"truncated":true}"#
            )
        );
        let empty: ServiceGraph<GraphStepsRow> = ServiceGraph {
            edges: vec![],
            truncated: false,
        };
        assert_eq!(
            serde_json::to_string(&SteppedGraph::of(&empty)).expect("serializes"),
            r#"{"edges":[],"truncated":false}"#
        );
    }

    #[test]
    fn render_of_an_empty_graph_is_the_empty_envelope() {
        let json = render(&ServiceGraph {
            edges: vec![],
            truncated: false,
        });
        assert_eq!(json, json!({ "edges": [], "truncated": false }));
    }
}
