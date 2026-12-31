//! Trace read path: the docs/schemas.md §4.2 trace-by-ID point read
//! (issue #55) and the TraceQL search, metrics and tag reads. Deliberately
//! **OTLP-agnostic** (task-manager adjudication on issue #55, open
//! question 1): this module speaks SQL and streamed rows only — no
//! `prost`/`opentelemetry-proto` dependency enters this crate. Decoding
//! stored per-span payloads and shaping API responses live server-side
//! (`pulsus-server/src/traces_api`), mirroring the logs layering.
//!
//! **Module layout** mirrors [`crate::logql`]'s plan/execute split:
//! [`spans`] (the search, fetch, metrics, tag and service-graph statements
//! over the `spans` design), `sql_text` (the SQL text helpers those
//! statements share), [`values`] (the response value types the decode
//! builds), [`metrics_plan`] (the shell planner: a metrics request's
//! window, axis, pipeline and exemplar budget), [`log2_histogram`] (the reference's
//! pure `histogram_over_time` bucket rule, issue #252), [`window_sql`] (the issue #525 shared
//! time-window bound conventions — the one place a window's row bound
//! and its day-partition bound are rendered from, so the two cannot
//! disagree), [`spans`] (the issue #587 trace fetch on the span,
//! per-trace and resource tables — three pure SQL builders and their
//! row shapes), [`rows`]
//! (the `ChClient` result-row shapes), `dispatch` (the
//! private issue #509 choke point that owns the `ChClient` and is the
//! only place a `?` in query text is doubled), and [`exec`]
//! (`TraceEngine`, which plans and frames every read but reaches
//! ClickHouse only through `dispatch`).

// Issue #509: private to `traces`. The whole point is that `exec.rs`
// cannot obtain the `ChClient` any other way, so this must not be `pub`.
mod dispatch;

pub mod exec;
pub mod log2_histogram;
pub mod metrics_plan;
pub mod metrics_result;
pub mod rows;

// Issue #282 deleted this module's `TraceqlPrevalidated` capability token
// (issue #240). `sql_text.rs` renders every user regex through
// `logql::escape::ch_regex_anchored_checked`, which compiles the exact
// string it escapes, so nothing in `traces/` needs — or can obtain —
// access to the raw escapers: they are private to `logql::escape` and a
// call from here is an `E0603`. The exemption list is PromQL only, and
// that one is permanent by design.

mod read_config;
pub mod spans;
mod sql_text;
pub mod tenant_scope;
pub mod values;
pub mod window_sql;

pub use exec::{
    ErrorOrigins, HYDRATION_BYTE_BUDGET, RETAINED_ENTRY_OVERHEAD, RootSummary,
    SPAN_NAME_VALUE_TYPE, SearchOutput, ServiceGraph, TAG_NAMES_MAX, TAG_VALUES_MAX,
    TRACE_METRICS_MAX_SET_BYTES, TRACE_METRICS_MAX_SET_ROWS, TRACE_SEARCH_MAX_BLOCK_ROWS, TagNames,
    TagValue, TagValues, TagValuesRequest, TraceEngine, TraceReadConfig, TraceSearchResult,
};
pub use exec::{GraphTarget, GraphTargetCache, graph_target_from_engine};
pub use metrics_plan::{
    MAX_METRICS_POINTS, MetricsCtx, MetricsParams, TraceMetricsPlan, plan_trace_metrics,
};
pub use metrics_result::{
    MetricExemplar, MetricLabel, MetricLabelValue, TraceMetricSeries, TraceMetricsResult,
};
pub use rows::{
    ErrorOriginsRow, GraphEdgeRow, GraphStepValues, GraphStepsRow, SpanNameRow, TagNameRow,
    TagValueRow,
};
pub use spans::error_origins::{ErrorGroup, ErrorOriginsRequest, error_origins_sql};
pub use spans::graph::{
    GraphStep, GraphWindow, SERVICE_GRAPH_MAX_EDGES, SERVICE_GRAPH_MAX_POINTS, spans_graph_sql,
    spans_graph_steps_sql,
};
pub use spans::metrics::{RoutedMetricsPlan, StatementTables, plan_trace_metrics_routed};
pub use spans::rows::{
    FallbackFetchRow, FetchRoute, FetchWindow, FetchedEventTuple, FetchedLinkTuple,
    FetchedResource, FetchedResourceTuple, FetchedSpan, FetchedSpanTuple, FetchedTrace,
    IndexedFetchRow, WideFetchRow,
};
pub use spans::search::{SearchParams, SearchRequest, plan_search_request};
pub use sql_text::PlanError;
pub use values::{
    GroupValue, ProjectedAttribute, SpanSetGroup, SpanSummary, WireKey, go_duration_string,
    non_finite_double_spelling, wire_arm,
};
