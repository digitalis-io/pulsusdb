//! The slow query log (issue #956): a read request on a query route that
//! takes at least `PULSUS_SLOW_QUERY_THRESHOLD` writes one `slow_query` log
//! line saying where its time went, and counts once in
//! `pulsus_slow_queries_total{cause}`.

use std::time::Duration;

use axum::Router;

use crate::app::AppState;

/// The query routes the log covers, one per template.
pub(crate) const QUERY_ROUTES: &[&str] = &[];

/// `router` with the slow query log on its query routes, unless
/// `threshold` is `None`.
pub(crate) fn apply(router: Router<AppState>, threshold: Option<Duration>) -> Router<AppState> {
    let _ = threshold;
    router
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

/// The `cause` label: the largest part of the request's time.
pub(crate) fn cause(parts: &Parts) -> &'static str {
    let _ = parts;
    "other"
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
            let mut value = String::new();
            if b.get(j) == Some(&b'"') {
                j += 1;
                while j < b.len() && b[j] != b'"' {
                    if b[j] == b'\\' && j + 1 < b.len() {
                        j += 1;
                    }
                    value.push(b[j] as char);
                    j += 1;
                }
                j += 1;
            } else {
                while j < b.len() && b[j] != b' ' {
                    value.push(b[j] as char);
                    j += 1;
                }
            }
            out.insert(key, value);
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
        for r in QUERY_ROUTES {
            assert!(
                crate::request_metrics::ROUTE_TEMPLATES.contains(r),
                "{r} is not a mounted template"
            );
        }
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
