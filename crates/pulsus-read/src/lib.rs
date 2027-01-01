//! Query HTTP APIs, response encoders, and live tail. See
//! docs/architecture.md §5.

/// The one decoder of the canonical flat-label JSON the writer stores
/// (issue #539). Private: nothing outside this crate reads those columns.
mod canonical_labels;
mod compare;
pub mod compile;
pub mod eval_gate;
pub mod languages;
pub mod logql;
pub mod metrics;
pub mod profiles;
pub mod querytext;
pub mod traces;

pub use eval_gate::{DEFAULT_EVAL_CONCURRENCY, EvalGate, EvalGateSnapshot};
pub use logql::{
    CatchUpPage, DEFAULT_NARROW_ABOVE_STREAMS, DetectedFieldOut, DetectedFieldValues,
    DetectedFields, DetectedLabelOut, Direction, DiscoveryAnswer, EngineConfig, EntryCategories,
    ExactAnswer, ExplainStage, HistMatrixSeries, HistOrFloat, HistVectorSample, LogQlEngine,
    LogStats, MatrixSeries, PatternSeries, PlanCtx, PlanExplain, QueryParams, QueryResult,
    QuerySpec, ReadError, ResponseOptions, RouteChoice, RoutingDecision, StreamResult,
    TAIL_CATCH_UP_RECHECK_NS, TAIL_REGISTRATION_GRACE_NS, TailAttempt, TailCeiling, TailCursor,
    TailLower, TailPage, TailSetup, TimeBounds, VectorSample, VolumeAggregateBy, VolumeEntry,
    VolumeQuery, Warnings, WireArity, WithheldRun, commit_tail_attempt,
};
pub use metrics::{
    Access, CacheMetricsSnapshot, DEFAULT_STALENESS_MULTIPLIER, DataWindow, DiscoveryFilter,
    EvalPhase, ExemplarSeries, ExplainOnly, FallbackReason, FetchProbe, LabelCache,
    LabelCacheConfig, LabelMatcher, LabelledResolution, MatchOp, Memory, MetricMeta,
    MetricQueryParams, MetricsConfig, MetricsEngine, Outcome, PEER_DEADLINE, PeerEvent,
    RecentEvalHook, RecentRoute, Resolution, SeriesResolver, StatementProbe, StoredExemplar,
    TSDB_TOP_METRIC_NAMES, TsdbCacheSnapshot, TsdbStatus, gather_bytes, spawn_refresh_loop,
};
pub use querytext::{MAX_QUERY_TEXT_BYTES, ensure_query_text_fits};
pub use traces::{
    ErrorGroup, ErrorOrigins, ErrorOriginsRequest, ErrorOriginsRow, FetchRoute, FetchWindow,
    FetchedResource, FetchedSpan, FetchedTrace, GraphEdgeRow, GraphStep, GraphStepValues,
    GraphStepsRow, GraphTarget, GraphTargetCache, GraphWindow, GroupValue, HYDRATION_BYTE_BUDGET,
    MAX_METRICS_POINTS, MetricExemplar, MetricLabel, MetricLabelValue, MetricsCtx, MetricsParams,
    PlanError as TracePlanError, ProjectedAttribute, RETAINED_ENTRY_OVERHEAD, RootSummary,
    RoutedMetricsPlan, SERVICE_GRAPH_MAX_EDGES, SERVICE_GRAPH_MAX_POINTS, SPAN_NAME_VALUE_TYPE,
    SearchOutput, SearchParams, SearchRequest, ServiceGraph, SpanSetGroup, SpanSummary,
    StatementTables, TAG_NAMES_MAX, TAG_VALUES_MAX, TRACE_METRICS_MAX_SET_BYTES,
    TRACE_METRICS_MAX_SET_ROWS, TRACE_SEARCH_MAX_BLOCK_ROWS, TagNames, TagValue, TagValues,
    TagValuesRequest, TraceEngine, TraceMetricSeries, TraceMetricsPlan, TraceMetricsResult,
    TraceReadConfig, TraceSearchResult, WireKey, error_origins_sql, go_duration_string,
    graph_target_from_engine, non_finite_double_spelling, plan_search_request, plan_trace_metrics,
    plan_trace_metrics_routed, spans_graph_sql, spans_graph_steps_sql, wire_arm,
};

#[cfg(test)]
mod tests {
    #[test]
    fn crate_compiles() {}
}
