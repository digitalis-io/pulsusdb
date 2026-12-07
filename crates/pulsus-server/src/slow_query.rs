//! The slow query log (issue #956): a read request on a query route that
//! takes at least `PULSUS_SLOW_QUERY_THRESHOLD` writes one `slow_query` log
//! line saying where its time went, and counts once in
//! `pulsus_slow_queries_total{cause}`.
//!
//! [`apply`] wraps each query route. A request on one runs inside a
//! [`RequestRecord`], which the places that already measure something write
//! to (`pulsus_clickhouse::request_record`). Its response body counts its
//! bytes, and when the body is dropped the request's time is compared with
//! the threshold; only then is anything read back or formatted. With the log
//! `off`, no route is wrapped.
//!
//! The line's fields:
//!
//! - `total_ms`: from the request reaching the layer to its body's end.
//! - `route`, `status`, `tenant`, `query_id` (the request's id).
//! - `range`, `step`: where the handler noted them (PromQL and LogQL
//!   `query_range`), else `-`.
//! - `query`: the handler's query text, else the URL's `query` or `q`,
//!   else `-`.
//! - `read_cache`: `hit`, `miss` or `bypass(<reason>)`; `memory`: `served`
//!   or `declined(<outcome>)`; `peers`: `<answered>/<asked> <ending>` or
//!   `not_ready`, with `peers_ms`; each `-` when not reached.
//! - `eval_slot_ms`, `memory_slot_ms`: the waits for the two slots.
//! - `ch_statements`, `ch_ms` (summed), `ch_rows` (rows returned),
//!   `ch_bytes` (response bytes received) and `ch_query_ids`: each
//!   statement's `query_id`, at most [`MAX_QUERY_IDS`] of them.
//! - `eval_ms`: PromQL evaluation on the blocking pool.
//! - `encode_ms`: from the handler's answer to the body's end, which takes
//!   in compression and the client reading it.
//! - `other_ms`: the total less every measured part.
//! - `series`, `points`, `response_bytes` (before compression).
//! - `cause`: the largest part ([`cause`]).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{MatchedPath, Request};
use axum::http::{HeaderValue, Uri};
use axum::middleware::Next;
use axum::response::Response;
use pulsus_clickhouse::request_record::{self, Decision, Notes, RequestRecord};
use pulsus_read::QueryResult;

use crate::app::AppState;

/// The query routes the log covers, in byte order (binary-searched).
pub(crate) const QUERY_ROUTES: &[&str] = &[
    "/api/logs/v1/query",
    "/api/logs/v1/query_range",
    "/api/metrics/query",
    "/api/metrics/query_range",
    "/api/profiles/v1/merge",
    "/api/profiles/v1/querier.v1.QuerierService/Diff",
    "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
    "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
    "/api/profiles/v1/render",
    "/api/profiles/v1/render-diff",
    "/api/profiles/v1/select_series",
    "/api/search",
    "/api/traces/v1/metrics/query",
    "/api/traces/v1/metrics/query_range",
    "/api/traces/v1/search",
    "/api/traces/v1/trace/{traceId}",
    "/api/traces/{traceId}",
    "/api/v1/query",
    "/api/v1/query_range",
    "/api/v2/traces/{traceId}",
    "/loki/api/v1/query",
    "/loki/api/v1/query_range",
    "/pyroscope/render",
    "/pyroscope/render-diff",
    "/querier.v1.QuerierService/Diff",
    "/querier.v1.QuerierService/SelectHeatmap",
    "/querier.v1.QuerierService/SelectMergeProfile",
    "/querier.v1.QuerierService/SelectMergeStacktraces",
    "/querier.v1.QuerierService/SelectSeries",
    "/tempo/api/metrics/query",
    "/tempo/api/metrics/query_range",
    "/tempo/api/traces/{traceId}",
];

/// The most bytes of query text one line carries; past it, the text is
/// cut and ends with `…`.
const MAX_QUERY_BYTES: usize = 1024;

/// The most statement ids one line lists; past it, `+<n>`.
const MAX_QUERY_IDS: usize = 32;

/// `router` with the slow query log on its query routes, unless
/// `threshold` is `None`.
pub(crate) fn apply(router: Router<AppState>, threshold: Option<Duration>) -> Router<AppState> {
    match threshold {
        None => router,
        Some(t) => router.layer(axum::middleware::from_fn(move |req, next| {
            observe(t, req, next)
        })),
    }
}

/// Runs a query route's request inside a record and wraps its body.
async fn observe(threshold: Duration, req: Request, next: Next) -> Response {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .and_then(|m| QUERY_ROUTES.binary_search(&m.as_str()).ok())
        .map(|i| QUERY_ROUTES[i]);
    let Some(route) = route else {
        return next.run(req).await;
    };
    let start = Instant::now();
    let record = Arc::new(RequestRecord::new(crate::request_id::current_or_new()));
    let tenant = req.headers().get(pulsus_model::TENANT_HEADER).cloned();
    let uri = req.uri().clone();
    let res = request_record::scope(Arc::clone(&record), next.run(req)).await;
    let seen = Seen {
        threshold,
        start,
        answered: Instant::now(),
        record,
        route,
        status: res.status().as_u16(),
        tenant,
        uri,
    };
    res.map(|inner| {
        Body::new(SlowBody {
            inner,
            bytes: 0,
            seen: Some(seen),
        })
    })
}

/// Notes the request's query text and, for a range request, its range and
/// step in milliseconds.
pub(crate) fn note_query(query: &str, range_ms: Option<(i64, i64)>) {
    request_record::note(|n| {
        n.query = Some(query.to_string());
        n.range_ms = range_ms;
    });
}

/// Notes the answer's series and points.
pub(crate) fn note_answer(result: &QueryResult) {
    if !request_record::active() {
        return;
    }
    let (series, points) = match result {
        QueryResult::Streams { items, .. } => {
            (items.len(), items.iter().map(|s| s.entries.len()).sum())
        }
        QueryResult::Vector(v) => (v.len(), v.len()),
        QueryResult::VectorHist(v) => (v.len(), v.len()),
        QueryResult::Matrix(m) => (m.len(), m.iter().map(|s| s.points.len()).sum()),
        QueryResult::MatrixHist(m) => (m.len(), m.iter().map(|s| s.points.len()).sum()),
        QueryResult::Scalar(_) | QueryResult::String(_) => (1, 1),
    };
    request_record::note(|n| {
        n.series = Some(series as u64);
        n.points = Some(points as u64);
    });
}

/// What the layer saw of a request before its body.
struct Seen {
    threshold: Duration,
    start: Instant,
    /// When the handler answered.
    answered: Instant,
    record: Arc<RequestRecord>,
    route: &'static str,
    status: u16,
    tenant: Option<HeaderValue>,
    uri: Uri,
}

pin_project_lite::pin_project! {
    /// The response body: counts its bytes, and checks the request's time
    /// when it is dropped.
    struct SlowBody {
        #[pin]
        inner: Body,
        bytes: u64,
        seen: Option<Seen>,
    }
    impl PinnedDrop for SlowBody {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            if let Some(seen) = this.seen.take() {
                seen.finish(*this.bytes);
            }
        }
    }
}

impl HttpBody for SlowBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        let frame = std::task::ready!(this.inner.poll_frame(cx));
        if let Some(Ok(f)) = &frame
            && let Some(data) = f.data_ref()
        {
            *this.bytes += data.len() as u64;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// The measured parts of one request's time.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Parts {
    pub(crate) total: Duration,
    pub(crate) clickhouse: Duration,
    pub(crate) eval: Duration,
    pub(crate) encode: Duration,
    pub(crate) eval_slot: Duration,
    pub(crate) memory_slot: Duration,
    pub(crate) peers: Duration,
}

impl Parts {
    /// The total less every measured part, at least 0.
    fn other(&self) -> Duration {
        self.total
            .saturating_sub(self.clickhouse)
            .saturating_sub(self.eval)
            .saturating_sub(self.encode)
            .saturating_sub(self.eval_slot)
            .saturating_sub(self.memory_slot)
            .saturating_sub(self.peers)
    }
}

/// The `cause` label: the largest part of the request's time, the
/// unmeasured rest counting as `other`. Bounded: seven values.
pub(crate) fn cause(parts: &Parts) -> &'static str {
    [
        (parts.clickhouse, "clickhouse"),
        (parts.eval, "eval"),
        (parts.encode, "encode"),
        (parts.eval_slot, "eval_slot"),
        (parts.memory_slot, "memory_slot"),
        (parts.peers, "peers"),
        (parts.other(), "other"),
    ]
    .into_iter()
    .fold((Duration::ZERO, "other"), |best, (d, name)| {
        if d > best.0 { (d, name) } else { best }
    })
    .1
}

impl Seen {
    /// Writes the line and counts the request when it took at least the
    /// threshold; nothing otherwise.
    fn finish(self, response_bytes: u64) {
        let total = self.start.elapsed();
        if total < self.threshold {
            return;
        }
        let notes = self.record.notes();
        let peers = notes.peers.map_or(Duration::ZERO, |p| p.wait);
        let parts = Parts {
            total,
            clickhouse: notes.statements.iter().map(|s| s.elapsed).sum(),
            eval: notes.eval,
            encode: self.answered.elapsed(),
            eval_slot: notes.eval_slot_wait,
            memory_slot: notes.memory_slot_wait,
            peers,
        };
        let cause = cause(&parts);
        let tenant = self
            .tenant
            .as_ref()
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
            .unwrap_or_default();
        let query = notes
            .query
            .clone()
            .or_else(|| url_query(&self.uri))
            .unwrap_or_else(|| "-".to_string());
        let (range, step) = notes
            .range_ms
            .map_or(("-".to_string(), "-".to_string()), |(r, s)| {
                (duration_text(r), duration_text(s))
            });
        tracing::warn!(
            total_ms = ms(total),
            route = %self.route,
            status = self.status,
            tenant = ?tenant,
            query_id = %self.record.id(),
            range = %range,
            step = %step,
            query = ?query,
            read_cache = %decision_text(notes.read_cache),
            memory = %decision_text(notes.memory),
            peers = ?peers_text(&notes),
            peers_ms = ms(peers),
            eval_slot_ms = ms(parts.eval_slot),
            memory_slot_ms = ms(parts.memory_slot),
            ch_statements = notes.statements.len(),
            ch_ms = ms(parts.clickhouse),
            ch_rows = notes.statements.iter().map(|s| s.rows).sum::<u64>(),
            ch_bytes = notes.statements.iter().map(|s| s.bytes).sum::<u64>(),
            ch_query_ids = %query_ids_text(&notes),
            eval_ms = ms(parts.eval),
            encode_ms = ms(parts.encode),
            other_ms = ms(parts.other()),
            series = %count_text(notes.series),
            points = %count_text(notes.points),
            response_bytes,
            cause = %cause,
            "slow_query"
        );
        metrics::counter!("pulsus_slow_queries_total", "cause" => cause).increment(1);
    }
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// `ms` in the largest of `h`, `m`, `s` and `ms` that divides it.
fn duration_text(ms: i64) -> String {
    match ms {
        0 => "0s".to_string(),
        m if m % 3_600_000 == 0 => format!("{}h", m / 3_600_000),
        m if m % 60_000 == 0 => format!("{}m", m / 60_000),
        m if m % 1_000 == 0 => format!("{}s", m / 1_000),
        m => format!("{m}ms"),
    }
}

fn decision_text(d: Option<Decision>) -> String {
    match d {
        None => "-".to_string(),
        Some(Decision {
            outcome,
            reason: None,
        }) => outcome.to_string(),
        Some(Decision {
            outcome,
            reason: Some(r),
        }) => format!("{outcome}({r})"),
    }
}

fn peers_text(notes: &Notes) -> String {
    match notes.peers {
        None => "-".to_string(),
        Some(p) if p.ending == "not_ready" => p.ending.to_string(),
        Some(p) => format!("{}/{} {}", p.answered, p.asked, p.ending),
    }
}

fn query_ids_text(notes: &Notes) -> String {
    if notes.statements.is_empty() {
        return "-".to_string();
    }
    let mut out: Vec<&str> = notes
        .statements
        .iter()
        .take(MAX_QUERY_IDS)
        .map(|s| s.query_id.as_str())
        .collect();
    let more = notes.statements.len().saturating_sub(MAX_QUERY_IDS);
    let extra = format!("+{more}");
    if more > 0 {
        out.push(&extra);
    }
    out.join(",")
}

fn count_text(n: Option<u64>) -> String {
    n.map_or_else(|| "-".to_string(), |n| n.to_string())
}

/// The URL's `query` or `q` parameter, decoded.
fn url_query(uri: &Uri) -> Option<String> {
    let pairs = crate::prom_api::params::parse_pairs(uri.query()?);
    pairs
        .into_iter()
        .find(|(k, v)| (k == "query" || k == "q") && !v.is_empty())
        .map(|(_, v)| v)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use pulsus_config::{Config, HumanDuration};
    use tokio::sync::RwLock;
    use tower::ServiceExt;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::app::{BuildInfo, build_router};
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl Captured {
        /// Every captured `slow_query` line.
        fn slow_lines(&self) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .expect("the log is text")
                .lines()
                .filter(|l| l.contains("slow_query"))
                .map(str::to_string)
                .collect()
        }
    }

    fn capture() -> (Captured, tracing::subscriber::DefaultGuard) {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
            .with_writer(captured.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (captured, guard)
    }

    /// The `key=value` fields of one log line; a quoted value is read to
    /// its closing quote, with `\"` and `\\` unescaped.
    fn fields(line: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let b = line.as_bytes();
        let mut i = 0;
        while i < b.len() {
            let Some(eq) = line[i..].find('=') else { break };
            let key_start = line[..i + eq].rfind(' ').map_or(0, |s| s + 1);
            let key = line[key_start..i + eq].to_string();
            let mut j = i + eq + 1;
            let mut value: Vec<u8> = Vec::new();
            if b.get(j) == Some(&b'"') {
                j += 1;
                while j < b.len() && b[j] != b'"' {
                    if b[j] == b'\\' && j + 1 < b.len() {
                        j += 1;
                    }
                    value.push(b[j]);
                    j += 1;
                }
                j += 1;
            } else {
                while j < b.len() && b[j] != b' ' {
                    value.push(b[j]);
                    j += 1;
                }
            }
            out.insert(key, String::from_utf8_lossy(&value).into_owned());
            i = j;
        }
        out
    }

    fn test_state(config: &Config) -> AppState {
        AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(config.clone()),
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
                Config::default().reader.query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: Arc::new(crate::app::TailRuntime::for_tests()),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        }
    }

    fn router(threshold: Option<Duration>) -> Router {
        let config = Config {
            slow_query_threshold: threshold.map(HumanDuration),
            ..Config::default()
        };
        build_router(test_state(&config), &config).expect("the router builds")
    }

    /// Sends `req`, reads its body to the end and drops it; returns the
    /// status, the request id and the body's length.
    async fn send(router: &Router, req: Request<Body>) -> (StatusCode, String, usize) {
        let res = router.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let id = res
            .headers()
            .get("x-pulsus-query-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        (status, id, body.len())
    }

    fn get(uri: &str) -> Request<Body> {
        Request::get(uri)
            .header("X-Scope-OrgID", "team-a")
            .body(Body::empty())
            .unwrap()
    }

    /// At a threshold of 0 a query request writes one line naming its
    /// route, tenant, status, query, request id and response size. With no
    /// pool it answers `503` and sends no statement.
    #[tokio::test]
    async fn a_query_request_at_the_threshold_logs_one_line() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let (status, id, len) = send(&app, get("/api/v1/query?query=up")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let f = fields(&lines[0]);
        assert_eq!(f.get("route").map(String::as_str), Some("/api/v1/query"));
        assert_eq!(f.get("tenant").map(String::as_str), Some("team-a"));
        assert_eq!(f.get("status").map(String::as_str), Some("503"));
        assert_eq!(f.get("query").map(String::as_str), Some("up"));
        assert_eq!(f.get("query_id"), Some(&id));
        assert_eq!(f.get("ch_statements").map(String::as_str), Some("0"));
        assert_eq!(f.get("response_bytes"), Some(&len.to_string()));
        assert!(f.contains_key("total_ms"), "{f:?}");
        assert!(f.contains_key("cause"), "{f:?}");
    }

    /// A form POST's query, range and step are on the line: the handler
    /// reads them from the body, which the layer never sees.
    #[tokio::test]
    async fn a_form_post_logs_its_query_range_and_step() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let req = Request::post("/api/v1/query_range")
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(Body::from(
                "query=rate%28x%5B5m%5D%29&start=0&end=21600&step=15",
            ))
            .unwrap();
        let (status, _, _) = send(&app, req).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let f = fields(&lines[0]);
        assert_eq!(
            f.get("route").map(String::as_str),
            Some("/api/v1/query_range")
        );
        assert_eq!(f.get("query").map(String::as_str), Some("rate(x[5m])"));
        assert_eq!(f.get("range").map(String::as_str), Some("6h"));
        assert_eq!(f.get("step").map(String::as_str), Some("15s"));
    }

    /// Below the threshold, and with the log off, nothing is written; the
    /// same request at 0 writes its line, so the silence is the threshold's.
    #[tokio::test]
    async fn below_the_threshold_nothing_is_logged() {
        let (captured, _guard) = capture();
        send(
            &router(Some(Duration::from_secs(3600))),
            get("/api/v1/query?query=up"),
        )
        .await;
        send(&router(None), get("/api/v1/query?query=up")).await;
        assert_eq!(captured.slow_lines(), Vec::<String>::new());
        send(&router(Some(Duration::ZERO)), get("/api/v1/query?query=up")).await;
        assert_eq!(captured.slow_lines().len(), 1);
    }

    /// A route that is not a query route writes nothing at 0.
    #[tokio::test]
    async fn a_discovery_route_is_not_logged() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        send(&app, get("/api/v1/labels")).await;
        send(&app, get("/api/v1/query?query=up")).await;
        assert_eq!(captured.slow_lines().len(), 1);
    }

    /// Every listed route is a mounted template.
    #[test]
    fn every_query_route_is_a_mounted_template() {
        assert!(QUERY_ROUTES.len() >= 30, "{}", QUERY_ROUTES.len());
        assert!(
            QUERY_ROUTES.windows(2).all(|w| w[0] < w[1]),
            "in byte order, for the binary search"
        );
        for r in QUERY_ROUTES {
            assert!(
                crate::request_metrics::ROUTE_TEMPLATES.contains(r),
                "{r} is not a mounted template"
            );
        }
    }

    /// `s` percent-encoded for a URL.
    fn enc(s: &str) -> String {
        s.bytes()
            .map(|b| {
                if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                    (b as char).to_string()
                } else {
                    format!("%{b:02X}")
                }
            })
            .collect()
    }

    /// Issue #956 review: every query route, the compatibility paths
    /// included, writes its line when reached through the router; and the
    /// trace lookups under `/json` and the profile renders under
    /// `/pyroscope/` are listed.
    #[tokio::test]
    async fn every_query_route_logs_through_the_router() {
        for r in [
            "/api/traces/v1/trace/{traceId}/json",
            "/api/traces/{traceId}/json",
            "/api/profiles/v1/pyroscope/render",
            "/api/profiles/v1/pyroscope/render-diff",
        ] {
            assert!(QUERY_ROUTES.contains(&r), "{r} is listed");
        }
        let (captured, _guard) = capture();
        let config = Config {
            slow_query_threshold: Some(HumanDuration(Duration::ZERO)),
            compat_endpoints: true,
            ..Config::default()
        };
        let app = build_router(test_state(&config), &config).expect("the router builds");
        for route in QUERY_ROUTES {
            let path = route.replace("{traceId}", "0123456789abcdef0123456789abcdef");
            let uri = format!("{path}?query=up");
            let before = captured.slow_lines().len();
            send(&app, get(&uri)).await;
            if captured.slow_lines().len() == before {
                let post = Request::post(&uri)
                    .header("X-Scope-OrgID", "team-a")
                    .body(Body::empty())
                    .unwrap();
                send(&app, post).await;
            }
            let lines = captured.slow_lines();
            assert_eq!(lines.len(), before + 1, "{route}: {lines:?}");
            let f = fields(&lines[before]);
            assert_eq!(f.get("route").map(String::as_str), Some(*route), "{f:?}");
        }
    }

    /// Issue #956 review: credentials in the query text are not logged.
    #[tokio::test]
    async fn credentials_in_the_query_are_redacted() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let query = r#"{job="a"} |= "Authorization: Bearer sekret-token-123" |= "password=hunter2""#;
        let uri = format!(
            "/api/logs/v1/query_range?query={}&start=0&end=60000000000",
            enc(query)
        );
        send(&app, get(&uri)).await;
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(!lines[0].contains("sekret-token-123"), "{}", lines[0]);
        assert!(!lines[0].contains("hunter2"), "{}", lines[0]);
        let f = fields(&lines[0]);
        let logged = f.get("query").expect("a query field");
        assert!(logged.contains("<redacted>"), "{logged}");
        assert!(logged.starts_with(r#"{job="a"} |= "#), "{logged}");
    }

    /// Issue #956 review: a long query is cut to a fixed length, ends with
    /// an ellipsis, and the line gives its length.
    #[tokio::test]
    async fn a_long_query_is_cut_and_its_length_given() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let query = format!("up{{a=\"{}\"}}", "x".repeat(5_000));
        let uri = format!(
            "/api/v1/query?query={}",
            enc(&query)
        );
        send(&app, get(&uri)).await;
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1);
        let f = fields(&lines[0]);
        let logged = f.get("query").expect("a query field");
        assert!(logged.ends_with('…'), "{}", &logged[logged.len() - 20..]);
        assert!(
            logged.len() <= MAX_QUERY_BYTES + '…'.len_utf8(),
            "{}",
            logged.len()
        );
        assert!(logged.starts_with("up{a=\"xxx"), "{}", &logged[..20]);
        assert_eq!(f.get("query_bytes"), Some(&query.len().to_string()));
    }

    /// Issue #956 review: a tenant that fails validation is logged as `-`.
    #[tokio::test]
    async fn an_invalid_tenant_is_logged_as_a_dash() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let req = Request::get("/api/v1/query?query=up")
            .header("X-Scope-OrgID", "bad tenant!")
            .body(Body::empty())
            .unwrap();
        send(&app, req).await;
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1);
        assert!(!lines[0].contains("bad tenant"), "{}", lines[0]);
        assert_eq!(fields(&lines[0]).get("tenant").map(String::as_str), Some("-"));
    }

    /// Issue #956 review: time spent waiting for a slow client is
    /// `client_ms`, not `encode_ms`, and is the cause when it is the
    /// largest part.
    #[tokio::test]
    async fn a_slow_client_is_client_time_not_encode_time() {
        let (captured, _guard) = capture();
        let config = Config::default();
        let app = apply(
            Router::new().route(
                "/api/v1/query",
                axum::routing::get(|| async {
                    let chunks = [&b"a"[..], &b"b"[..], &b"c"[..]]
                        .map(|c| Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(c)));
                    Body::from_stream(futures::stream::iter(chunks))
                }),
            ),
            Some(Duration::ZERO),
        )
        .with_state(test_state(&config));
        let res = app.oneshot(get("/api/v1/query?query=up")).await.unwrap();
        let mut body = res.into_body().into_data_stream();
        use futures::StreamExt;
        while body.next().await.is_some() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(body);
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let f = fields(&lines[0]);
        let ms = |k: &str| -> u64 { f.get(k).unwrap_or_else(|| panic!("{k}: {f:?}")).parse().unwrap() };
        assert!(ms("client_ms") >= 250, "{f:?}");
        assert!(ms("encode_ms") < 100, "{f:?}");
        assert_eq!(f.get("cause").map(String::as_str), Some("client"), "{f:?}");
    }

    /// The cause is the largest part; the unmeasured rest is `other`.
    #[test]
    fn the_cause_is_the_largest_part() {
        let ms = Duration::from_millis;
        let base = Parts {
            total: ms(1000),
            ..Parts::default()
        };
        let cases = [
            (
                Parts {
                    clickhouse: ms(600),
                    ..base
                },
                "clickhouse",
            ),
            (
                Parts {
                    eval: ms(600),
                    ..base
                },
                "eval",
            ),
            (
                Parts {
                    encode: ms(600),
                    ..base
                },
                "encode",
            ),
            (
                Parts {
                    eval_slot: ms(600),
                    ..base
                },
                "eval_slot",
            ),
            (
                Parts {
                    memory_slot: ms(600),
                    ..base
                },
                "memory_slot",
            ),
            (
                Parts {
                    peers: ms(600),
                    ..base
                },
                "peers",
            ),
            (
                Parts {
                    clickhouse: ms(200),
                    encode: ms(300),
                    ..base
                },
                "other",
            ),
        ];
        for (parts, want) in cases {
            assert_eq!(cause(&parts), want, "{parts:?}");
        }
    }
}
