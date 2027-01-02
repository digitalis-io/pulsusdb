//! Request counts and request durations per route (issue #838):
//! `pulsus_http_requests_total{route, status}` and
//! `pulsus_http_request_duration_seconds{route}`, rendered onto `/metrics`
//! by [`RequestMetrics::render_into`].
//!
//! The table is fixed atomics: one row per route template plus
//! `unmatched`, each with 24 status cells, an `other` cell, 14 duration
//! buckets and a microsecond sum. A request takes no lock, never waits,
//! and allocates nothing here. [`RequestMetricsLayer`] starts the clock in
//! `call` and records when the response body is dropped, or with `499`
//! when the request future is dropped before a response exists.

use std::convert::Infallible;
use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicU16, AtomicU64};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::BoxError;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::MatchedPath;
use axum::http::{Request, Response};
use tower::Service;

const REQUESTS_TOTAL: &str = "pulsus_http_requests_total";
const REQUEST_DURATION: &str = "pulsus_http_request_duration_seconds";
const BOUNDS_NS: [u64; 13] = [
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
    30_000_000_000,
    120_000_000_000,
];
const BOUNDS_TEXT: [&str; 13] = [
    "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "120",
];
pub(crate) const UNMATCHED: &str = "unmatched";
const CANCELLED: u16 = 499;
const STATUS_CELLS: usize = 24;

/// Every mounted route template, in byte order (binary-searched).
/// Equal to the manifest's `Mounted` set: tests/route_inventory.rs check 4.
pub(crate) const ROUTE_TEMPLATES: &[&str] = &[
    "/adhocprofiles.v1.AdHocProfileService/Diff",
    "/adhocprofiles.v1.AdHocProfileService/Get",
    "/adhocprofiles.v1.AdHocProfileService/List",
    "/adhocprofiles.v1.AdHocProfileService/Upload",
    "/admin/",
    "/admin/admin.css",
    "/admin/api/v1/cluster",
    "/admin/api/v1/cluster/leave",
    "/admin/api/v1/config",
    "/admin/api/v1/database",
    "/admin/api/v1/setup/bundle",
    "/admin/api/v1/setup/validate",
    "/admin/api/v1/status",
    "/admin/config",
    "/admin/database",
    "/admin/setup",
    "/admin/setup/file",
    "/api/echo",
    "/api/logs/v1/detected_field/{name}/values",
    "/api/logs/v1/detected_fields",
    "/api/logs/v1/detected_labels",
    "/api/logs/v1/label/{name}/values",
    "/api/logs/v1/labels",
    "/api/logs/v1/patterns",
    "/api/logs/v1/query",
    "/api/logs/v1/query_range",
    "/api/logs/v1/series",
    "/api/logs/v1/stats",
    "/api/logs/v1/tail",
    "/api/logs/v1/volume",
    "/api/metrics/query",
    "/api/metrics/query_range",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
    "/api/profiles/v1/export",
    "/api/profiles/v1/ingest",
    "/api/profiles/v1/label-values",
    "/api/profiles/v1/label/{name}/values",
    "/api/profiles/v1/labels",
    "/api/profiles/v1/merge",
    "/api/profiles/v1/pyroscope/label-values",
    "/api/profiles/v1/pyroscope/render",
    "/api/profiles/v1/pyroscope/render-diff",
    "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
    "/api/profiles/v1/querier.v1.QuerierService/Diff",
    "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
    "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
    "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
    "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
    "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
    "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
    "/api/profiles/v1/querier.v1.QuerierService/Series",
    "/api/profiles/v1/render",
    "/api/profiles/v1/render-diff",
    "/api/profiles/v1/select_series",
    "/api/profiles/v1/series",
    "/api/profiles/v1/settings.v1.RecordingRulesService/{name}",
    "/api/profiles/v1/settings.v1.SettingsService/Delete",
    "/api/profiles/v1/settings.v1.SettingsService/Get",
    "/api/profiles/v1/settings.v1.SettingsService/Set",
    "/api/profiles/v1/stats",
    "/api/profiles/v1/types",
    "/api/profiles/v1/vcs.v1.VCSService/{name}",
    "/api/search",
    "/api/search/tag/{tag}/values",
    "/api/search/tags",
    "/api/traces/v1/error_origins",
    "/api/traces/v1/metrics/query",
    "/api/traces/v1/metrics/query_range",
    "/api/traces/v1/search",
    "/api/traces/v1/service_graph",
    "/api/traces/v1/tag/{tag}/values",
    "/api/traces/v1/tags",
    "/api/traces/v1/trace/{traceId}",
    "/api/traces/v1/trace/{traceId}/json",
    "/api/traces/{traceId}",
    "/api/traces/{traceId}/json",
    "/api/v1/carbon/imports/{import_id}",
    "/api/v1/carbon/imports/{import_id}/commit",
    "/api/v1/carbon/imports/{import_id}/parts/{part}",
    "/api/v1/carbon/imports/{import_id}/replay",
    "/api/v1/carbon/sources",
    "/api/v1/carbon/sources/{source_id}/held",
    "/api/v1/carbon/sources/{source_id}/imports",
    "/api/v1/carbon/sources/{source_id}/manifests/{mapping_version}",
    "/api/v1/carbon/sources/{source_id}/reads",
    "/api/v1/cost/imports/{import_id}",
    "/api/v1/cost/imports/{import_id}/commit",
    "/api/v1/cost/imports/{import_id}/parts/{part}",
    "/api/v1/cost/imports/{import_id}/replay",
    "/api/v1/cost/sources",
    "/api/v1/cost/sources/{source_id}/imports",
    "/api/v1/cost/sources/{source_id}/manifests/{mapping_version}",
    "/api/v1/label/{name}/values",
    "/api/v1/labels",
    "/api/v1/metadata",
    "/api/v1/query",
    "/api/v1/query_exemplars",
    "/api/v1/query_range",
    "/api/v1/series",
    "/api/v1/status/buildinfo",
    "/api/v1/status/config",
    "/api/v1/status/flags",
    "/api/v1/status/runtimeinfo",
    "/api/v1/status/tsdb",
    "/api/v1/write",
    "/api/v2/search/tag/{tag}/values",
    "/api/v2/search/tags",
    "/api/v2/spans",
    "/api/v2/traces/{traceId}",
    "/buildinfo",
    "/config",
    "/ingest",
    "/loki/api/v1/detected_field/{name}/values",
    "/loki/api/v1/detected_fields",
    "/loki/api/v1/detected_labels",
    "/loki/api/v1/index/stats",
    "/loki/api/v1/index/volume",
    "/loki/api/v1/label/{name}/values",
    "/loki/api/v1/labels",
    "/loki/api/v1/patterns",
    "/loki/api/v1/push",
    "/loki/api/v1/query",
    "/loki/api/v1/query_range",
    "/loki/api/v1/series",
    "/loki/api/v1/tail",
    "/metrics",
    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
    "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    "/push.v1.PusherService/Push",
    "/pyroscope/ingest",
    "/pyroscope/label-values",
    "/pyroscope/render",
    "/pyroscope/render-diff",
    "/querier.v1.QuerierService/AnalyzeQuery",
    "/querier.v1.QuerierService/Diff",
    "/querier.v1.QuerierService/GetProfileStats",
    "/querier.v1.QuerierService/LabelNames",
    "/querier.v1.QuerierService/LabelValues",
    "/querier.v1.QuerierService/ProfileTypes",
    "/querier.v1.QuerierService/SelectHeatmap",
    "/querier.v1.QuerierService/SelectMergeProfile",
    "/querier.v1.QuerierService/SelectMergeStacktraces",
    "/querier.v1.QuerierService/SelectSeries",
    "/querier.v1.QuerierService/Series",
    "/ready",
    "/settings.v1.RecordingRulesService/{name}",
    "/settings.v1.SettingsService/Delete",
    "/settings.v1.SettingsService/Get",
    "/settings.v1.SettingsService/Set",
    "/tempo/api/metrics/query",
    "/tempo/api/metrics/query_range",
    "/tempo/api/traces/{traceId}",
    "/tempo/spans",
    "/v1/logs",
    "/v1/metrics",
    "/v1/traces",
    "/v1development/profiles",
    "/vcs.v1.VCSService/{name}",
];

/// One status code's count. `code` 0 means the cell is free.
struct StatusCell {
    code: AtomicU16,
    count: AtomicU64,
}

struct RouteCells {
    statuses: [StatusCell; STATUS_CELLS],
    /// Statuses past the 24th distinct one.
    other: AtomicU64,
    /// Per bucket, NOT cumulative; `[13]` is above 120 s.
    buckets: [AtomicU64; 14],
    /// Whole microseconds; wraps after 2^64 µs.
    sum_us: AtomicU64,
}

impl RouteCells {
    const fn empty() -> Self {
        RouteCells {
            statuses: [const {
                StatusCell {
                    code: AtomicU16::new(0),
                    count: AtomicU64::new(0),
                }
            }; STATUS_CELLS],
            other: AtomicU64::new(0),
            buckets: [const { AtomicU64::new(0) }; 14],
            sum_us: AtomicU64::new(0),
        }
    }
}

/// The table: one row per [`ROUTE_TEMPLATES`] entry, then [`UNMATCHED`].
pub(crate) struct RequestMetrics {
    routes: [RouteCells; ROUTE_TEMPLATES.len() + 1],
}

impl RequestMetrics {
    /// One table per AppState, leaked so the per-request handle is a plain `&'static`.
    pub(crate) fn leak_new() -> &'static Self {
        Box::leak(Box::new(RequestMetrics {
            routes: [const { RouteCells::empty() }; ROUTE_TEMPLATES.len() + 1],
        }))
    }

    fn route_cells(&'static self, matched: Option<&MatchedPath>) -> &'static RouteCells {
        let i = matched
            .and_then(|m| ROUTE_TEMPLATES.binary_search(&m.as_str()).ok())
            .unwrap_or(ROUTE_TEMPLATES.len());
        &self.routes[i]
    }

    /// Appends both families; writes nothing for a family with no request yet.
    pub(crate) fn render_into(&self, out: &mut String) {
        let label = |i: usize| ROUTE_TEMPLATES.get(i).copied().unwrap_or(UNMATCHED);
        let mut typed = false;
        let mut type_line = |out: &mut String| {
            if !typed {
                out.push_str("# TYPE pulsus_http_requests_total counter\n");
                typed = true;
            }
        };
        for (i, route) in self.routes.iter().enumerate() {
            let route_label = label(i);
            for cell in &route.statuses {
                let count = cell.count.load(Relaxed);
                if count == 0 {
                    continue;
                }
                let code = cell.code.load(Relaxed);
                type_line(out);
                let _ = writeln!(
                    out,
                    "{REQUESTS_TOTAL}{{route=\"{route_label}\",status=\"{code}\"}} {count}"
                );
            }
            let other = route.other.load(Relaxed);
            if other > 0 {
                type_line(out);
                let _ = writeln!(
                    out,
                    "{REQUESTS_TOTAL}{{route=\"{route_label}\",status=\"other\"}} {other}"
                );
            }
        }

        let mut typed = false;
        for (i, route) in self.routes.iter().enumerate() {
            let buckets: [u64; 14] = std::array::from_fn(|b| route.buckets[b].load(Relaxed));
            let total = buckets.iter().fold(0u64, |a, &b| a.wrapping_add(b));
            if total == 0 {
                continue;
            }
            if !typed {
                out.push_str("# TYPE pulsus_http_request_duration_seconds histogram\n");
                typed = true;
            }
            let route_label = label(i);
            let mut cumulative = 0u64;
            for (le, count) in BOUNDS_TEXT.iter().zip(buckets) {
                cumulative = cumulative.wrapping_add(count);
                let _ = writeln!(
                    out,
                    "{REQUEST_DURATION}_bucket{{route=\"{route_label}\",le=\"{le}\"}} {cumulative}"
                );
            }
            let _ = writeln!(
                out,
                "{REQUEST_DURATION}_bucket{{route=\"{route_label}\",le=\"+Inf\"}} {total}"
            );
            let sum_us = route.sum_us.load(Relaxed);
            let _ = writeln!(
                out,
                "{REQUEST_DURATION}_sum{{route=\"{route_label}\"}} {}.{:06}",
                sum_us / 1_000_000,
                sum_us % 1_000_000
            );
            let _ = writeln!(
                out,
                "{REQUEST_DURATION}_count{{route=\"{route_label}\"}} {total}"
            );
        }
    }
}

impl RouteCells {
    fn record(&self, status: u16, elapsed: Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let bucket = BOUNDS_NS.iter().position(|&le| ns <= le).unwrap_or(13);
        self.buckets[bucket].fetch_add(1, Relaxed);
        self.sum_us.fetch_add(
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            Relaxed,
        );
        // Cells are claimed in order. A scanner meeting a free cell either
        // claims it or reads who did, and never passes a free cell, so one
        // status never takes two cells.
        for cell in &self.statuses {
            match cell.code.load(Relaxed) {
                held if held == status => {
                    cell.count.fetch_add(1, Relaxed);
                    return;
                }
                0 => match cell.code.compare_exchange(0, status, Relaxed, Relaxed) {
                    Ok(_) => {
                        cell.count.fetch_add(1, Relaxed);
                        return;
                    }
                    Err(held) if held == status => {
                        cell.count.fetch_add(1, Relaxed);
                        return;
                    }
                    Err(_) => continue,
                },
                _ => continue,
            }
        }
        self.other.fetch_add(1, Relaxed);
    }

    #[cfg(test)]
    fn set_sum_us(&self, value: u64) {
        self.sum_us.store(value, Relaxed);
    }
}

/// Records every request through the service it wraps into one
/// [`RequestMetrics`] table.
#[derive(Clone, Copy)]
pub(crate) struct RequestMetricsLayer {
    table: &'static RequestMetrics,
}

impl RequestMetricsLayer {
    pub(crate) fn new(table: &'static RequestMetrics) -> Self {
        Self { table }
    }
}

impl<S> tower::Layer<S> for RequestMetricsLayer {
    type Service = RequestMetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestMetricsService {
            inner,
            table: self.table,
        }
    }
}

#[derive(Clone)]
pub(crate) struct RequestMetricsService<S> {
    inner: S,
    table: &'static RequestMetrics,
}

impl<S, B> Service<Request<Body>> for RequestMetricsService<S>
where
    S: Service<Request<Body>, Response = Response<B>, Error = Infallible>,
    B: HttpBody<Data = Bytes>,
    B::Error: Into<BoxError>,
{
    type Response = Response<TimedBody<B>>;
    type Error = Infallible;
    type Future = Timed<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<Body>) -> Self::Future {
        // Before the inner call: CORS and the other inner layers do
        // synchronous work in their own `call`.
        let start = Instant::now();
        let route = self
            .table
            .route_cells(req.extensions().get::<MatchedPath>());
        let inner = self.inner.call(req);
        Timed {
            inner,
            pending: Some((route, start)),
        }
    }
}

pin_project_lite::pin_project! {
    /// The inner future; dropped before it answers, it records `499`.
    pub(crate) struct Timed<F> {
        #[pin]
        inner: F,
        pending: Option<(&'static RouteCells, Instant)>,
    }
    impl<F> PinnedDrop for Timed<F> {
        fn drop(this: Pin<&mut Self>) {
            if let Some((route, start)) = this.project().pending.take() {
                route.record(CANCELLED, start.elapsed());
            }
        }
    }
}

impl<F, B> Future for Timed<F>
where
    F: Future<Output = Result<Response<B>, Infallible>>,
{
    type Output = Result<Response<TimedBody<B>>, Infallible>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match std::task::ready!(this.inner.poll(cx)) {
            Ok(res) => {
                let (route, start) = this.pending.take().expect("Timed polled after completion");
                let status = res.status().as_u16();
                Poll::Ready(Ok(res.map(|inner| TimedBody {
                    inner,
                    route,
                    start,
                    status,
                })))
            }
            Err(never) => match never {},
        }
    }
}

pin_project_lite::pin_project! {
    /// The response body; the request is recorded when it is dropped.
    pub(crate) struct TimedBody<B> {
        #[pin]
        inner: B,
        route: &'static RouteCells,
        start: Instant,
        status: u16,
    }
    impl<B> PinnedDrop for TimedBody<B> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            this.route.record(*this.status, this.start.elapsed());
        }
    }
}

impl<B: HttpBody> HttpBody for TimedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        self.project().inner.poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::to_bytes;
    use axum::extract::Query;
    use axum::extract::ws::WebSocketUpgrade;
    use axum::http::StatusCode;
    use axum::routing::get;
    use futures::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tower::ServiceExt;

    use super::*;

    fn render(metrics: &RequestMetrics) -> String {
        let mut text = String::new();
        metrics.render_into(&mut text);
        text
    }

    fn has_line(text: &str, line: &str) -> bool {
        text.lines().any(|l| l == line)
    }

    /// The number after `<series> ` on the line that starts with it.
    fn value_of(text: &str, series: &str) -> Option<f64> {
        text.lines()
            .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
            .map(|v| v.parse().expect("a number"))
    }

    /// Sends one request and reads its body to the end.
    async fn send(router: &Router, method: &str, uri: &str) -> StatusCode {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let res = router.clone().oneshot(req).await.unwrap();
        let status = res.status();
        to_bytes(res.into_body(), usize::MAX).await.unwrap();
        status
    }

    fn unmatched_route(metrics: &'static RequestMetrics) -> &'static RouteCells {
        &metrics.routes[ROUTE_TEMPLATES.len()]
    }

    #[tokio::test]
    async fn counts_each_request_by_route_template_and_status() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route("/api/v1/query", get(|| async { "ok" }))
            .route(
                "/api/v1/label/{name}/values",
                get(|| async { StatusCode::BAD_REQUEST }),
            )
            .layer(RequestMetricsLayer::new(metrics));
        for _ in 0..3 {
            send(&app, "GET", "/api/v1/query").await;
        }
        for _ in 0..2 {
            send(&app, "GET", "/api/v1/label/job/values").await;
        }
        send(&app, "GET", "/api/v1/label/instance/values").await;
        let rendered = render(metrics);
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="/api/v1/query",status="200"} 3"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="/api/v1/label/{name}/values",status="400"} 3"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_count{route="/api/v1/query"} 3"#
            ),
            "{rendered}"
        );
        assert!(
            !rendered.contains("label/job") && !rendered.contains("label/instance"),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn unmatched_paths_count_under_one_value_whatever_answers_them() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route("/api/v1/query", get(|| async { "ok" }))
            .layer(crate::middleware::cors_layer(&pulsus_config::Config::default()).unwrap())
            .layer(RequestMetricsLayer::new(metrics));
        for path in ["/nope/1", "/nope/2", "/api/v1/querry"] {
            assert_eq!(send(&app, "GET", path).await, StatusCode::NOT_FOUND);
        }
        let preflight = Request::builder()
            .method("OPTIONS")
            .uri("/nope/3")
            .header("Origin", "http://a.test")
            .header("Access-Control-Request-Method", "GET")
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(preflight).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let rendered = render(metrics);
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="unmatched",status="404"} 3"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="unmatched",status="200"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            !rendered.contains(r#"route="/nope"#) && !rendered.contains("querry"),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn a_method_the_route_lacks_counts_under_its_template() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route("/api/v1/query", get(|| async { "ok" }))
            .layer(RequestMetricsLayer::new(metrics));
        assert_eq!(
            send(&app, "POST", "/api/v1/query").await,
            StatusCode::METHOD_NOT_ALLOWED
        );
        let rendered = render(metrics);
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="/api/v1/query",status="405"} 1"#
            ),
            "{rendered}"
        );
        assert!(!rendered.contains(UNMATCHED), "{rendered}");
    }

    #[test]
    fn templates_are_byte_ordered_and_need_no_escaping() {
        assert!(
            ROUTE_TEMPLATES.windows(2).all(|w| w[0] < w[1]),
            "{ROUTE_TEMPLATES:?}"
        );
        assert_eq!(ROUTE_TEMPLATES.len(), 165);
        assert!(
            ROUTE_TEMPLATES
                .iter()
                .all(|t| !t.contains('"') && !t.contains('\\'))
        );
    }

    #[tokio::test]
    async fn a_streamed_body_is_timed_until_it_is_produced() {
        let metrics = RequestMetrics::leak_new();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let rx = Arc::new(Mutex::new(Some(rx)));
        let app = Router::new()
            .route(
                "/api/v1/query_range",
                get(move || {
                    let rx = rx.lock().unwrap().take().expect("one request");
                    async move {
                        let first = futures::stream::once(async {
                            Ok::<_, Infallible>(Bytes::from_static(b"a"))
                        });
                        let rest = futures::stream::once(async move {
                            let _ = rx.await;
                            Ok::<_, Infallible>(Bytes::from_static(b"b"))
                        });
                        Body::from_stream(first.chain(rest))
                    }
                }),
            )
            .layer(RequestMetricsLayer::new(metrics));
        let req = Request::builder()
            .uri("/api/v1/query_range")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        let rendered = render(metrics);
        assert!(
            !rendered.contains("pulsus_http_"),
            "recorded at the head:\n{rendered}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        tx.send(()).unwrap();
        to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let rendered = render(metrics);
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="/api/v1/query_range",status="200"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_bucket{route="/api/v1/query_range",le="0.1"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_count{route="/api/v1/query_range"} 1"#
            ),
            "{rendered}"
        );
        let sum = value_of(
            &rendered,
            r#"pulsus_http_request_duration_seconds_sum{route="/api/v1/query_range"}"#,
        );
        assert!(sum.is_some_and(|v| v >= 0.2), "{rendered}");
    }

    #[tokio::test]
    async fn a_request_cancelled_before_its_response_counts_as_499() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route("/api/v1/query", get(std::future::pending::<&'static str>))
            .layer(RequestMetricsLayer::new(metrics));
        let req = Request::builder()
            .uri("/api/v1/query")
            .body(Body::empty())
            .unwrap();
        let cancelled = tokio::time::timeout(Duration::from_millis(50), app.oneshot(req)).await;
        assert!(cancelled.is_err(), "the handler never answers");
        let rendered = render(metrics);
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="/api/v1/query",status="499"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_count{route="/api/v1/query"} 1"#
            ),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn a_websocket_upgrade_is_timed_to_the_101_not_the_session() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route(
                "/api/logs/v1/tail",
                get(|ws: WebSocketUpgrade| async move {
                    ws.on_upgrade(|_s| std::future::pending::<()>())
                }),
            )
            .layer(RequestMetricsLayer::new(metrics));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        sock.write_all(
            b"GET /api/logs/v1/tail HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\n\
              Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        )
        .await
        .unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            assert_eq!(sock.read(&mut byte).await.unwrap(), 1, "connection closed");
            head.push(byte[0]);
        }
        assert!(
            head.starts_with(b"HTTP/1.1 101"),
            "{}",
            String::from_utf8_lossy(&head)
        );
        let line = r#"pulsus_http_requests_total{route="/api/logs/v1/tail",status="101"} 1"#;
        let mut rendered = render(metrics);
        for _ in 0..200 {
            if has_line(&rendered, line) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            rendered = render(metrics);
        }
        assert!(has_line(&rendered, line), "{rendered}");
        let sum = value_of(
            &rendered,
            r#"pulsus_http_request_duration_seconds_sum{route="/api/logs/v1/tail"}"#,
        );
        assert!(sum.is_some_and(|v| v < 1.0), "{rendered}");
        // The socket stays open until here: the session is still running.
        drop(sock);
        server.abort();
    }

    #[test]
    fn render_writes_cumulative_buckets_and_skips_empty_families() {
        let metrics = RequestMetrics::leak_new();
        assert_eq!(render(metrics), "");
        let route = unmatched_route(metrics);
        route.record(200, Duration::from_millis(30));
        route.record(200, Duration::from_secs(3));
        route.record(500, Duration::from_secs(200));
        let rendered = render(metrics);
        let bucket = |le: &str| {
            format!(r#"pulsus_http_request_duration_seconds_bucket{{route="unmatched",le="{le}"}}"#)
        };
        for le in ["0.005", "0.01", "0.025"] {
            assert!(
                has_line(&rendered, &format!("{} 0", bucket(le))),
                "{le}\n{rendered}"
            );
        }
        for le in ["0.05", "0.1", "0.25", "0.5", "1", "2.5"] {
            assert!(
                has_line(&rendered, &format!("{} 1", bucket(le))),
                "{le}\n{rendered}"
            );
        }
        for le in ["5", "10", "30", "120"] {
            assert!(
                has_line(&rendered, &format!("{} 2", bucket(le))),
                "{le}\n{rendered}"
            );
        }
        assert!(
            has_line(&rendered, &format!("{} 3", bucket("+Inf"))),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_count{route="unmatched"} 3"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_sum{route="unmatched"} 203.030000"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="unmatched",status="200"} 2"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_requests_total{route="unmatched",status="500"} 1"#
            ),
            "{rendered}"
        );
        let types: Vec<&str> = rendered
            .lines()
            .filter(|l| l.starts_with("# TYPE"))
            .collect();
        assert_eq!(
            types,
            [
                "# TYPE pulsus_http_requests_total counter",
                "# TYPE pulsus_http_request_duration_seconds histogram",
            ],
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn statuses_past_the_24th_count_as_other() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route(
                "/api/v1/query",
                get(|Query(asked): Query<HashMap<String, String>>| async move {
                    StatusCode::from_u16(asked["s"].parse().unwrap()).unwrap()
                }),
            )
            .layer(RequestMetricsLayer::new(metrics));
        for code in 200..=224 {
            send(&app, "GET", &format!("/api/v1/query?s={code}")).await;
        }
        let rendered = render(metrics);
        let counters: Vec<&str> = rendered
            .lines()
            .filter(|l| l.starts_with("pulsus_http_requests_total{"))
            .collect();
        let mut expected: Vec<String> = (200..224)
            .map(|c| {
                format!(r#"pulsus_http_requests_total{{route="/api/v1/query",status="{c}"}} 1"#)
            })
            .collect();
        expected
            .push(r#"pulsus_http_requests_total{route="/api/v1/query",status="other"} 1"#.into());
        assert_eq!(counters, expected, "{rendered}");
    }

    #[test]
    fn concurrent_first_use_of_one_status_takes_one_cell() {
        let metrics = RequestMetrics::leak_new();
        let route = unmatched_route(metrics);
        // All eight start together, and half of them record `404` first, so
        // the first cell is contended by both codes at once.
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for thread in 0..8 {
                let start = &start;
                scope.spawn(move || {
                    let codes = if thread % 2 == 0 {
                        [200, 404]
                    } else {
                        [404, 200]
                    };
                    start.wait();
                    for _ in 0..1_000 {
                        for code in codes {
                            route.record(code, Duration::from_millis(1));
                        }
                    }
                });
            }
        });
        let rendered = render(metrics);
        let mut counters: Vec<&str> = rendered
            .lines()
            .filter(|l| l.starts_with("pulsus_http_requests_total{"))
            .collect();
        counters.sort_unstable();
        assert_eq!(
            counters,
            [
                r#"pulsus_http_requests_total{route="unmatched",status="200"} 8000"#,
                r#"pulsus_http_requests_total{route="unmatched",status="404"} 8000"#,
            ],
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_count{route="unmatched"} 16000"#
            ),
            "{rendered}"
        );
    }

    #[test]
    fn the_sum_is_whole_microseconds_rendered_exactly_up_to_its_bound() {
        let metrics = RequestMetrics::leak_new();
        let first = unmatched_route(metrics);
        first.record(200, Duration::from_nanos(999));
        first.record(200, Duration::from_nanos(1_000));
        first.record(200, Duration::from_nanos(1_999));
        first.record(200, Duration::from_secs(120));
        let second = &metrics.routes[0];
        second.record(200, Duration::from_millis(1));
        second.set_sum_us(u64::MAX);
        let second_label = ROUTE_TEMPLATES.first().copied().unwrap_or(UNMATCHED);
        let rendered = render(metrics);
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_sum{route="unmatched"} 120.000002"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_bucket{route="unmatched",le="120"} 4"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_bucket{route="unmatched",le="30"} 3"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                &format!(
                    r#"pulsus_http_request_duration_seconds_sum{{route="{second_label}"}} 18446744073709.551615"#
                )
            ),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn the_clock_starts_before_the_inner_call() {
        let metrics = RequestMetrics::leak_new();
        let svc = tower::service_fn(|_req: Request<Body>| {
            std::thread::sleep(Duration::from_millis(100));
            std::future::ready(Ok::<_, Infallible>(Response::new(Body::empty())))
        });
        let svc = tower::Layer::layer(&RequestMetricsLayer::new(metrics), svc);
        let req = Request::builder().uri("/x").body(Body::empty()).unwrap();
        let res = svc.oneshot(req).await.unwrap();
        to_bytes(Body::new(res.into_body()), usize::MAX)
            .await
            .unwrap();
        let rendered = render(metrics);
        let sum = value_of(
            &rendered,
            r#"pulsus_http_request_duration_seconds_sum{route="unmatched"}"#,
        );
        assert!(sum.is_some_and(|v| v >= 0.1), "{rendered}");
        assert!(
            has_line(
                &rendered,
                r#"pulsus_http_request_duration_seconds_bucket{route="unmatched",le="0.05"} 0"#
            ),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn the_wrapper_keeps_the_body_size() {
        let metrics = RequestMetrics::leak_new();
        let app = Router::new()
            .route("/x", get(|| async { "ok" }))
            .layer(RequestMetricsLayer::new(metrics));
        let req = Request::builder().uri("/x").body(Body::empty()).unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.body().size_hint().exact(), Some(2));
    }
}
