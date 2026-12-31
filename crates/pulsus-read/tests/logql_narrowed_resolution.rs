//! Issue #1025: no LogQL route refuses a query for its stream count. Past
//! `narrow_above_streams` streams of the month, each route keeps only the
//! streams with a log line in the window its reads cover; at or under it,
//! every route sends today's statements.
//!
//! Five streams `p1`..`p5` of `{app="cap"}`, one month, the same label sets
//! and fingerprints for two tenants, `narrow_above_streams = 3`. `W` is
//! 2030-01-15 10:00-10:10 UTC.
//!
//! ```text
//!   stream  tenant t1025a                tenant t1025b
//!   p1      1 line  at W+1m              1 line  at W+1m
//!   p2      2 lines at W+2m              2 lines at W+2m
//!   p3      4 lines at W-2h              4 lines at W+3m
//!   p4      registered, no line          8 lines at W+4m
//!   p5      1 line  at W+10m+8s          registered, no line
//! ```
//!
//! Both tenants match 5 streams in the month, past the point, so on the
//! base every `C` case is `422 StreamCap`. Line counts are powers of two,
//! so every sum names one set of streams.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test logql_narrowed_resolution
//! ```

use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings};
use pulsus_logql::{Expr, LogExpr, parse, parse_selector};
use pulsus_model::Tenant;
use pulsus_read::logql::{
    Direction, EngineConfig, LogQlEngine, QueryParams, QueryResult, QuerySpec, TailLower,
    TimeBounds, VolumeAggregateBy, VolumeEntry, VolumeQuery,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

const SEC_NS: i64 = 1_000_000_000;
const MINUTE_NS: i64 = 60 * SEC_NS;
/// 2030-01-15 10:00:00 UTC: a fixed anchor, so nothing reads the clock.
const W_NS: i64 = 1_894_701_600 * SEC_NS;
const W_END_NS: i64 = W_NS + 10 * MINUTE_NS;
const ABOVE: usize = 3;

/// A series' labels and its points as `(t, f64 bits)`.
type SeriesBits = (Vec<(String, String)>, Vec<(i64, u64)>);
/// A pattern, its level and its samples.
type PatternRow = (String, String, Vec<(i64, u64)>);

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

fn conn(database: &str) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string()),
        http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(19123),
        database: database.to_string(),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(30),
        ..ChConnConfig::default()
    }
}

async fn execute(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

fn engine_config(db: &str, narrow_above_streams: usize) -> EngineConfig {
    EngineConfig {
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        streams_idx: "log_streams_idx".to_string(),
        streams: "log_streams".to_string(),
        samples: "log_samples".to_string(),
        rollup_table: "log_metrics_5s".to_string(),
        patterns_table: "log_patterns".to_string(),
        rollup_res_ns: 5_000_000_000,
        scan_budget_bytes: 50 * 1024 * 1024 * 1024,
        narrow_above_streams,
        pipeline_scan_factor: 10,
        distributed: false,
    }
}

fn tenant(name: &str) -> Tenant {
    Tenant::from_header(
        Some(&http::HeaderValue::from_str(name).expect("a value")),
        false,
    )
    .expect("a valid tenant")
}

fn selector(src: &str) -> Expr {
    Expr::Log(LogExpr {
        selector: parse_selector(src).expect("parse selector"),
        pipeline: Vec::new(),
    })
}

fn labels_of(pod: u32) -> String {
    format!(r#"{{"app":"cap","pod":"p{pod}","service_name":"s"}}"#)
}

/// `(pod, first line offset from W, lines)` per tenant; `None` = registered only.
fn layout(org: &str) -> [(u32, Option<i64>, i64); 5] {
    match org {
        "t1025a" => [
            (1, Some(MINUTE_NS), 1),
            (2, Some(2 * MINUTE_NS), 2),
            (3, Some(-120 * MINUTE_NS), 4),
            (4, None, 0),
            (5, Some(10 * MINUTE_NS + 8 * SEC_NS), 1),
        ],
        _ => [
            (1, Some(MINUTE_NS), 1),
            (2, Some(2 * MINUTE_NS), 2),
            (3, Some(3 * MINUTE_NS), 4),
            (4, Some(4 * MINUTE_NS), 8),
            (5, None, 0),
        ],
    }
}

async fn seed(client: &ChClient) {
    let month = format!("toStartOfMonth(fromUnixTimestamp64Nano(toInt64({W_NS})))");
    let mut rows = Vec::new();
    for org in ["t1025a", "t1025b"] {
        for (pod, first, n) in layout(org) {
            let fp = 0x1025_0000 + u64::from(pod);
            rows.push(format!(
                "('{org}', 0, 1, 's', {fp}, 0, '', {month}, '{}', {W_NS}, '', 0, '')",
                labels_of(pod)
            ));
            if let Some(first) = first {
                for i in 0..n {
                    rows.push(format!(
                        "('{org}', 0, 0, 's', {fp}, {}, 'pod=p{pod} k={}', toDate(0), '', 0, '', 0, '')",
                        W_NS + first + i * SEC_NS,
                        i + 1
                    ));
                }
                rows.push(format!(
                    "('{org}', 0, 2, 's', {fp}, {}, '', toDate(0), '', 0, 'pod=<_> k=<_>', {n}, 'info')",
                    (W_NS + first) / (10 * SEC_NS) * (10 * SEC_NS)
                ));
            }
        }
    }
    execute(
        client,
        &format!(
            "INSERT INTO log_landing (org_id, received_ms, kind, service, fingerprint, \
             timestamp_ns, body, month, labels, updated_ns, pattern, pattern_count, \
             pattern_level) VALUES {}",
            rows.join(", ")
        ),
    )
    .await;
}

fn range(start_ns: i64, end_ns: i64) -> QueryParams {
    QueryParams {
        spec: QuerySpec::Range {
            start_ns,
            end_ns,
            step_ns: 5 * MINUTE_NS as u64,
        },
        limit: 100,
        direction: Direction::Backward,
    }
}

fn w() -> TimeBounds {
    TimeBounds {
        start_ns: W_NS,
        end_ns: W_END_NS,
    }
}

fn bits(points: &[(i64, f64)]) -> Vec<(i64, u64)> {
    points.iter().map(|(t, v)| (*t, v.to_bits())).collect()
}

/// **Issue #1025.** Each case is one route over 5 streams matched in the
/// month, past the point of 3: it answers from the streams with data in
/// its window. On the base every case is `422 StreamCap`.
#[tokio::test]
async fn every_route_past_the_point_answers_from_the_streams_in_its_window() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
        return;
    }
    let db = &pulsus_testkit::test_db("pulsus_read_it_logql_narrowed");
    let bootstrap = ChClient::new(conn("default")).await.expect("connect");
    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    seed(&ChClient::new(conn(db)).await.expect("connect")).await;
    let a = LogQlEngine::new(
        ChClient::new(conn(db)).await.expect("connect"),
        engine_config(db, ABOVE),
        tenant("t1025a"),
    );
    let b = LogQlEngine::new(
        ChClient::new(conn(db)).await.expect("connect"),
        engine_config(db, ABOVE),
        tenant("t1025b"),
    );
    let all = selector(r#"{app="cap"}"#);

    // C1: a log query returns the two active streams, entries newest first.
    {
        let (r, _) = a
            .query(&all, &range(W_NS, W_END_NS))
            .await
            .unwrap_or_else(|e| panic!("C1: {e}"));
        let QueryResult::Streams { items, partial } = r else {
            panic!("C1: a streams result")
        };
        assert!(!partial, "C1: not partial");
        // The engine's stream order follows the hash map it builds and is
        // not part of its contract (the same on the base); entry order is.
        let mut got: Vec<(String, Vec<(i64, String)>)> = items
            .into_iter()
            .map(|s| (s.labels_json, s.entries))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                (
                    labels_of(1),
                    vec![(W_NS + MINUTE_NS, "pod=p1 k=1".to_string())]
                ),
                (
                    labels_of(2),
                    vec![
                        (W_NS + 2 * MINUTE_NS + SEC_NS, "pod=p2 k=2".to_string()),
                        (W_NS + 2 * MINUTE_NS, "pod=p2 k=1".to_string()),
                    ]
                ),
            ],
            "C1"
        );
    }

    // C2: a range metric query, by pod.
    {
        let q = r#"sum by (pod) (count_over_time({app="cap"}[5m]))"#;
        let (r, _) = a
            .query(&parse(q).expect("parse"), &range(W_NS, W_END_NS))
            .await
            .unwrap_or_else(|e| panic!("C2: {e}"));
        let QueryResult::Matrix(series) = r else {
            panic!("C2: a matrix")
        };
        // Series order, like stream order, is the encoder's to fix.
        let mut got: Vec<SeriesBits> = series
            .into_iter()
            .map(|s| (s.labels, bits(&s.points)))
            .collect();
        got.sort();
        let p = |n: &str| vec![("pod".to_string(), n.to_string())];
        assert_eq!(
            got,
            vec![
                (p("p1"), bits(&[(W_NS + 5 * MINUTE_NS, 1.0)])),
                (p("p2"), bits(&[(W_NS + 5 * MINUTE_NS, 2.0)])),
            ],
            "C2"
        );
    }

    // C3: the range widens the window. A one-point range query at W+10m
    // with [3h] reads back to W-2h50m, so p3's four lines (at W-2h, before
    // the grid starts) count. A window taken from the grid alone keeps
    // none of them.
    {
        let q = r#"sum by (pod) (count_over_time({app="cap"}[3h]))"#;
        let (r, _) = a
            .query(&parse(q).expect("parse"), &range(W_END_NS, W_END_NS))
            .await
            .unwrap_or_else(|e| panic!("C3: {e}"));
        let QueryResult::Matrix(series) = r else {
            panic!("C3: a matrix")
        };
        let mut got: Vec<SeriesBits> = series
            .into_iter()
            .map(|s| (s.labels, bits(&s.points)))
            .collect();
        got.sort();
        let p = |n: &str| vec![("pod".to_string(), n.to_string())];
        assert_eq!(
            got,
            vec![
                (p("p1"), bits(&[(W_END_NS, 1.0)])),
                (p("p2"), bits(&[(W_END_NS, 2.0)])),
                (p("p3"), bits(&[(W_END_NS, 4.0)])),
            ],
            "C3"
        );
    }

    // C4: nothing active an hour later: absent_over_time answers 1.
    {
        let q = r#"absent_over_time({app="cap"}[10m])"#;
        let params = QueryParams {
            spec: QuerySpec::Instant {
                at_ns: W_END_NS + 60 * MINUTE_NS,
            },
            limit: 100,
            direction: Direction::Backward,
        };
        let (r, _) = a
            .query(&parse(q).expect("parse"), &params)
            .await
            .unwrap_or_else(|e| panic!("C4: {e}"));
        let QueryResult::Vector(v) = r else {
            panic!("C4: a vector")
        };
        let got: Vec<(Vec<(String, String)>, u64)> = v
            .into_iter()
            .map(|s| (s.labels, s.value.to_bits()))
            .collect();
        assert_eq!(
            got,
            vec![(
                vec![("app".to_string(), "cap".to_string())],
                1.0f64.to_bits()
            )],
            "C4"
        );
    }

    // C5: series.
    assert_eq!(
        a.series(std::slice::from_ref(&all), w())
            .await
            .unwrap_or_else(|e| panic!("C5: {e}")),
        vec![labels_of(1), labels_of(2)],
        "C5"
    );

    // C6: volume.
    assert_eq!(
        a.volume(
            &all,
            &VolumeQuery {
                bounds: w(),
                limit: 100,
                aggregate_by: VolumeAggregateBy::Series,
                target_labels: Vec::new(),
            },
        )
        .await
        .unwrap_or_else(|e| panic!("C6: {e}")),
        vec![VolumeEntry {
            labels: vec![("app".to_string(), "cap".to_string())],
            bytes: 30,
        }],
        "C6"
    );

    // C7: stats.
    {
        let st = a
            .stats(&all, w())
            .await
            .unwrap_or_else(|e| panic!("C7: {e}"));
        assert_eq!((st.streams, st.entries, st.bytes), (2, 3, 30), "C7");
    }

    // C8: patterns.
    {
        let got: Vec<PatternRow> = a
            .patterns(&all, w(), 60 * SEC_NS as u64)
            .await
            .unwrap_or_else(|e| panic!("C8: {e}"))
            .into_iter()
            .map(|p| (p.pattern, p.level, p.samples))
            .collect();
        assert_eq!(
            got,
            vec![(
                "pod=<_> k=<_>".to_string(),
                "info".to_string(),
                vec![(W_NS / SEC_NS + 60, 1), (W_NS / SEC_NS + 120, 2)]
            )],
            "C8"
        );
    }

    // C9: detected fields over the two active streams' lines.
    {
        let logfmt = parse(r#"{app="cap"} | logfmt"#).expect("parse");
        let got: Vec<(String, u64)> = a
            .detected_fields(&logfmt, w(), 1000, 100)
            .await
            .unwrap_or_else(|e| panic!("C9: {e}"))
            .fields
            .into_iter()
            .map(|f| (f.label, f.cardinality))
            .collect();
        assert_eq!(
            got,
            vec![
                ("k".to_string(), 2),
                ("pod".to_string(), 2),
                ("pod_extracted".to_string(), 2)
            ],
            "C9"
        );
    }

    // C15: detected field values, from the same scan as C9.
    {
        let logfmt = parse(r#"{app="cap"} | logfmt"#).expect("parse");
        let mut got = a
            .detected_field_values("k", &logfmt, w(), 1000, 100)
            .await
            .unwrap_or_else(|e| panic!("C15: {e}"))
            .values;
        got.sort();
        assert_eq!(got, vec!["1".to_string(), "2".to_string()], "C15");
    }

    // C10: the tail's first poll over W.
    {
        let mut setup = a
            .tail_setup(&all, &range(W_NS, W_END_NS))
            .expect("C10: a tail setup");
        let page = a
            .tail_poll(
                &mut setup,
                TailLower::Start { start_ns: W_NS },
                W_END_NS,
                100,
            )
            .await
            .unwrap_or_else(|e| panic!("C10: {e}"));
        let mut got: Vec<(String, usize)> = page
            .streams
            .into_iter()
            .map(|s| (s.labels_json, s.entries.len()))
            .collect();
        got.sort();
        assert_eq!(got, vec![(labels_of(1), 1), (labels_of(2), 2)], "C10");
    }

    // C17: the tail's second poll finds p4 (t1025b), first active after poll
    // one: it is hydrated and joins.
    {
        let mut setup = b
            .tail_setup(&all, &range(W_NS, W_END_NS))
            .expect("C17: a tail setup");
        let first = b
            .tail_poll(
                &mut setup,
                TailLower::Start { start_ns: W_NS },
                W_NS + 3 * MINUTE_NS + 30 * SEC_NS,
                100,
            )
            .await
            .unwrap_or_else(|e| panic!("C17: {e}"));
        let mut got: Vec<String> = first
            .streams
            .iter()
            .map(|s| s.labels_json.clone())
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![labels_of(1), labels_of(2), labels_of(3)],
            "C17: poll one"
        );
        let cursor = first.next.expect("C17: a cursor");
        let second = b
            .tail_poll(&mut setup, TailLower::After(cursor), W_END_NS, 100)
            .await
            .unwrap_or_else(|e| panic!("C17: {e}"));
        assert_eq!(
            second.joined,
            vec![pulsus_model::Fingerprint::from_raw(0x1025_0000 + 4)],
            "C17: p4 joins on poll two"
        );
    }

    // C16: a pattern bucket selected by its start holds a line after `end`:
    // p5's line at W+10m+8s is in the bucket at W+10m, which an end of
    // W+10m+4s selects.
    {
        let got: Vec<PatternRow> = a
            .patterns(
                &all,
                TimeBounds {
                    start_ns: W_NS,
                    end_ns: W_END_NS + 4 * SEC_NS,
                },
                60 * SEC_NS as u64,
            )
            .await
            .unwrap_or_else(|e| panic!("C16: {e}"))
            .into_iter()
            .map(|p| (p.pattern, p.level, p.samples))
            .collect();
        assert_eq!(got.len(), 1, "C16: one pattern");
        let total: u64 = got[0].2.iter().map(|(_, n)| *n).sum();
        assert_eq!(total, 4, "C16: p1 1, p2 2 and p5 1");
        assert_eq!(
            got[0].2.last(),
            Some(&(W_END_NS / SEC_NS, 1)),
            "C16: the last bucket"
        );
    }

    // C14: variants, one scan for both, over the same widened window as C3.
    {
        let q = r#"variants(count_over_time({app="cap"}[3h]), bytes_over_time({app="cap"}[3h])) of ({app="cap"}[3h])"#;
        let (r, _) = a
            .query(&parse(q).expect("parse"), &range(W_END_NS, W_END_NS))
            .await
            .unwrap_or_else(|e| panic!("C14: {e}"));
        let QueryResult::Matrix(series) = r else {
            panic!("C14: a matrix")
        };
        let mut got: Vec<SeriesBits> = series
            .into_iter()
            .map(|s| (s.labels, bits(&s.points)))
            .collect();
        got.sort();
        let l = |v: &str, pod: &str| {
            vec![
                ("__variant__".to_string(), v.to_string()),
                ("app".to_string(), "cap".to_string()),
                ("pod".to_string(), pod.to_string()),
                ("service_name".to_string(), "s".to_string()),
            ]
        };
        let at = W_END_NS;
        assert_eq!(
            got,
            vec![
                (l("0", "p1"), bits(&[(at, 1.0)])),
                (l("0", "p2"), bits(&[(at, 2.0)])),
                (l("0", "p3"), bits(&[(at, 4.0)])),
                (l("1", "p1"), bits(&[(at, 10.0)])),
                (l("1", "p2"), bits(&[(at, 20.0)])),
                (l("1", "p3"), bits(&[(at, 40.0)])),
            ],
            "C14"
        );
    }

    // C11-C13: t1025b has 4 streams with data in W: all four answer.
    {
        let q = r#"sum by (pod) (count_over_time({app="cap"}[5m]))"#;
        let (r, _) = b
            .query(&parse(q).expect("parse"), &range(W_NS, W_END_NS))
            .await
            .unwrap_or_else(|e| panic!("C11: {e}"));
        let QueryResult::Matrix(series) = r else {
            panic!("C11: a matrix")
        };
        let mut got: Vec<SeriesBits> = series
            .into_iter()
            .map(|s| (s.labels, bits(&s.points)))
            .collect();
        got.sort();
        let p = |n: &str| vec![("pod".to_string(), n.to_string())];
        assert_eq!(
            got,
            vec![
                (p("p1"), bits(&[(W_NS + 5 * MINUTE_NS, 1.0)])),
                (p("p2"), bits(&[(W_NS + 5 * MINUTE_NS, 2.0)])),
                (p("p3"), bits(&[(W_NS + 5 * MINUTE_NS, 4.0)])),
                (p("p4"), bits(&[(W_NS + 5 * MINUTE_NS, 8.0)])),
            ],
            "C11"
        );
        let (r, _) = b
            .query(&all, &range(W_NS, W_END_NS))
            .await
            .unwrap_or_else(|e| panic!("C12: {e}"));
        let QueryResult::Streams { items, .. } = r else {
            panic!("C12")
        };
        let mut got: Vec<String> = items.into_iter().map(|s| s.labels_json).collect();
        got.sort();
        assert_eq!(
            got,
            vec![labels_of(1), labels_of(2), labels_of(3), labels_of(4)],
            "C12"
        );
        let got = b
            .series(std::slice::from_ref(&all), w())
            .await
            .unwrap_or_else(|e| panic!("C13: {e}"));
        assert_eq!(got.len(), 4, "C13");
    }

    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **Issue #1025: a selection at or under the point sends what it sends
/// today.** `{app="cap", pod=~"p[123]"}` matches 3 streams in the month (the
/// point): no narrowed statement. `{app="cap"}` matches 5: the narrowed
/// statement runs, and the trace names it `stage1_active_streams`.
#[tokio::test]
async fn the_narrowed_statement_runs_only_past_the_point() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
        return;
    }
    let db = &pulsus_testkit::test_db("pulsus_read_it_logql_narrowed_explain");
    let bootstrap = ChClient::new(conn("default")).await.expect("connect");
    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    seed(&ChClient::new(conn(db)).await.expect("connect")).await;
    let a = LogQlEngine::new(
        ChClient::new(conn(db)).await.expect("connect"),
        engine_config(db, ABOVE),
        tenant("t1025a"),
    );
    let names = |e: &pulsus_read::logql::PlanExplain| -> Vec<String> {
        e.stages.iter().map(|s| s.name.to_string()).collect()
    };

    let (_, _, at_point) = a
        .query_explained(
            &selector(r#"{app="cap", pod=~"p[123]"}"#),
            &range(W_NS, W_END_NS),
        )
        .await
        .unwrap_or_else(|e| panic!("E1: {e}"));
    assert_eq!(
        names(&at_point),
        vec![
            "stage1_stream_resolution",
            "selectivity_probe",
            "stage2_hydration",
            "stage3_samples"
        ],
        "E1: at the point, today's stages"
    );

    let (_, _, past) = a
        .query_explained(&selector(r#"{app="cap"}"#), &range(W_NS, W_END_NS))
        .await
        .unwrap_or_else(|e| panic!("E2: {e}"));
    assert_eq!(
        names(&past),
        vec![
            "stage1_stream_resolution",
            "stage1_active_streams",
            "stage2_hydration",
            "stage3_samples"
        ],
        "E2: past the point, the narrowed statement follows stage 1"
    );
    let only = a
        .explain(
            &parse(r#"sum by (pod) (count_over_time({app="cap"}[3h]))"#).expect("parse"),
            &range(W_END_NS, W_END_NS),
        )
        .await
        .unwrap_or_else(|e| panic!("E4: {e}"));
    let lower = W_END_NS - 180 * MINUTE_NS;
    assert!(
        only.stages.iter().any(|s| s.name == "stage1_active_streams"
            && s.sql
                .contains(&format!("bucket_ns >= {lower} AND bucket_ns <= {W_END_NS}"))),
        "E4: the explain-only route names the narrowed statement over the widened window: {:?}",
        only.stages
    );
    // E5: /series at the point keeps its activity filter. E6: past the
    // point the selector's set already comes from the narrowed read over
    // the same window, so the filter is not sent again, and the answer is
    // the month build's (the same engine that never narrows).
    let (got, at_point) = a
        .series_explained(&[selector(r#"{app="cap", pod=~"p[123]"}"#)], w())
        .await
        .unwrap_or_else(|e| panic!("E5: {e}"));
    assert_eq!(got, vec![labels_of(1), labels_of(2)], "E5: the answer");
    assert_eq!(
        names(&at_point),
        vec![
            "stage1_stream_resolution",
            "series_activity_filter",
            "stage2_hydration"
        ],
        "E5: at the point, today's stages"
    );
    let (got, past_series) = a
        .series_explained(&[selector(r#"{app="cap"}"#)], w())
        .await
        .unwrap_or_else(|e| panic!("E6: {e}"));
    assert_eq!(got, vec![labels_of(1), labels_of(2)], "E6: the answer");
    assert_eq!(
        names(&past_series),
        vec![
            "stage1_stream_resolution",
            "stage1_active_streams",
            "stage2_hydration"
        ],
        "E6: /series narrows past the point and sends no activity filter"
    );
    let month = LogQlEngine::new(
        ChClient::new(conn(db)).await.expect("connect"),
        engine_config(db, usize::MAX),
        tenant("t1025a"),
    );
    let (month_got, month_series) = month
        .series_explained(&[selector(r#"{app="cap"}"#)], w())
        .await
        .unwrap_or_else(|e| panic!("E6 month build: {e}"));
    assert_eq!(
        names(&month_series),
        vec![
            "stage1_stream_resolution",
            "series_activity_filter",
            "stage2_hydration"
        ],
        "E6: the month build filters the month set"
    );
    assert_eq!(got, month_got, "E6: the answer is the month build's");
    // E9: a mixed pair, in both orders. `{app="cap"}` is past the point and
    // narrowed (p1, p2); `{app="cap", pod="p4"}` is under it and adds p4,
    // which has no line. The union is filtered, so p4 is not answered.
    for (order, pair) in [
        (
            "narrowed first",
            [r#"{app="cap"}"#, r#"{app="cap", pod="p4"}"#],
        ),
        (
            "narrowed last",
            [r#"{app="cap", pod="p4"}"#, r#"{app="cap"}"#],
        ),
    ] {
        let (got, mixed) = a
            .series_explained(&[selector(pair[0]), selector(pair[1])], w())
            .await
            .unwrap_or_else(|e| panic!("E9 {order}: {e}"));
        assert_eq!(
            got,
            vec![labels_of(1), labels_of(2)],
            "E9 {order}: the inactive p4 is not answered"
        );
        assert!(
            names(&mixed).iter().any(|n| n == "series_activity_filter"),
            "E9 {order}: a set under the point keeps the activity filter: {:?}",
            names(&mixed)
        );
    }
    // E7: the explain helper of a log query, past the point.
    let only_streams = a
        .explain(&selector(r#"{app="cap"}"#), &range(W_NS, W_END_NS))
        .await
        .unwrap_or_else(|e| panic!("E7: {e}"));
    assert_eq!(
        names(&only_streams),
        vec![
            "stage1_stream_resolution",
            "stage1_active_streams",
            "stage2_hydration",
            "stage3_samples"
        ],
        "E7"
    );
    // E8: /patterns past the point narrows too.
    let (_, pat) = a
        .patterns_explained(&selector(r#"{app="cap"}"#), w(), 60 * SEC_NS as u64)
        .await
        .unwrap_or_else(|e| panic!("E8: {e}"));
    assert_eq!(
        names(&pat),
        vec![
            "stage1_stream_resolution",
            "stage1_active_streams",
            "patterns_read"
        ],
        "E8: /patterns narrows past the point"
    );
    let active = &past.stages[1].sql;
    assert!(
        active.ends_with(&format!("bucket_ns <= {W_END_NS} GROUP BY fingerprint"))
            && active.contains("org_id = 't1025a'")
            && active.contains(&format!("bucket_ns >= {W_NS} AND bucket_ns <= {W_END_NS}"))
            && active.contains(&format!(
                "fingerprint GLOBAL IN (\n{}\n)",
                past.stages[0].sql
            )),
        "E3: the narrowed statement nests stage 1 and reads the tenant's window: {active}"
    );

    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}
