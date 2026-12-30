//! Issue #999: a LogQL read over more than 512 resolved streams sends the set
//! beside the statement, as the external table `_streams`, instead of listing
//! every fingerprint in the text.
//!
//! The fixture, on the 2-shard cluster with split placement (lines landed
//! through each shard's own `log_landing`): tenants `''` and `acme` with the
//! same 610 label sets and fingerprints and different bodies.
//!
//! ```text
//!   stream i < 600   {app="p999", host="h<i mod 3>", pod="p<iii>", service_name="svc<i mod 4>"}
//!   stream i >= 600  {app="p999", pod="nohost<i-600>", service_name="svc0"}
//!   fingerprint      1000003 * (i + 1), plus 2^100 when i is even
//!   window w (0, 1)  (T0 + 30w min, T0 + 30w min + 15 min]
//!   lines            1 + i mod 3 + w per stream in window w, at T0 + 30w min + 1 min + i ms + k us
//!   body             msg=<tenant or "default">-s<i>-w<w>-k<k> n=<k+1>
//!   shard            1 when i + k is even, else 2
//! ```
//!
//! Every expectation is computed from that formula, never from the code under
//! test. Gated behind `PULSUS_TEST_CLICKHOUSE=1` with the 2-shard fixture:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_CLUSTER=pulsus_test_cluster \
//!   cargo test -p pulsus-read --test live_logql_stream_table
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::collections::BTreeMap;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_logql::{Expr, parse};
use pulsus_model::{Fingerprint, Tenant};
use pulsus_read::logql::exec::KeyRouteTestHooks;
use pulsus_read::logql::{
    Direction, PlanExplain, QueryParams, QueryResult, QuerySpec, ReadError, TailCeiling, TailLower,
    TimeBounds, TooBroadReason, VolumeAggregateBy, VolumeQuery,
};
use pulsus_read::{EngineConfig, LogQlEngine};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use query_log_wait::settle_query_log;

const CLUSTER_NAME: &str = "pulsus_test_cluster";
/// 2030-01-15T10:00:00Z.
const T0: i64 = 1_894_701_600_000_000_000;
const MINUTE: i64 = 60_000_000_000;
const STREAMS: usize = 610;
const DEFAULT_BUDGET: u64 = 50 * 1024 * 1024 * 1024;
const TENANTS: [&str; 2] = ["", "acme"];

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up \
                 (see crates/pulsus-read/tests/live_logql_stream_table.rs)"
            );
            return;
        }
    };
}

// ---------------------------------------------------------------------------
// The fixture's own formula.

/// The label set of stream `i`, sorted by name.
fn labels(i: usize) -> Vec<(&'static str, String)> {
    if i < 600 {
        vec![
            ("app", "p999".to_string()),
            ("host", format!("h{}", i % 3)),
            ("pod", format!("p{i:03}")),
            ("service_name", format!("svc{}", i % 4)),
        ]
    } else {
        vec![
            ("app", "p999".to_string()),
            ("pod", format!("nohost{}", i - 600)),
            ("service_name", "svc0".to_string()),
        ]
    }
}

fn label(i: usize, name: &str) -> Option<String> {
    labels(i)
        .into_iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
}

fn fp(i: usize) -> u128 {
    let base = if i.is_multiple_of(2) { 1u128 << 100 } else { 0 };
    base + 1_000_003 * (i as u128 + 1)
}

/// Window `w`, as the request bounds `(start, end]`.
fn window(w: usize) -> TimeBounds {
    let start_ns = T0 + 30 * MINUTE * w as i64;
    TimeBounds {
        start_ns,
        end_ns: start_ns + 15 * MINUTE,
    }
}

fn whole_hour() -> TimeBounds {
    TimeBounds {
        start_ns: T0,
        end_ns: T0 + 60 * MINUTE,
    }
}

/// One fixture line.
#[derive(Debug, Clone)]
struct Line {
    stream: usize,
    ts: i64,
    body: String,
    /// The line's index within its stream and window.
    k: usize,
    /// The value `| logfmt | unwrap n` reads.
    n: u64,
}

fn prefix(tenant: &str) -> &str {
    if tenant.is_empty() { "default" } else { tenant }
}

/// Every line of `tenant` in window `w`.
fn lines_in(tenant: &str, w: usize) -> Vec<Line> {
    let mut out = Vec::new();
    for i in 0..STREAMS {
        for k in 0..(1 + i % 3 + w) {
            out.push(Line {
                stream: i,
                ts: T0 + 30 * MINUTE * w as i64 + MINUTE + i as i64 * 1_000_000 + k as i64 * 1_000,
                body: format!("msg={}-s{i}-w{w}-k{k} n={}", prefix(tenant), k + 1),
                k,
                n: k as u64 + 1,
            });
        }
    }
    out
}

fn all_lines(tenant: &str) -> Vec<Line> {
    let mut out = lines_in(tenant, 0);
    out.extend(lines_in(tenant, 1));
    out
}

/// The members of each matcher case.
struct Case {
    name: &'static str,
    selector: &'static str,
    member: fn(usize) -> bool,
}

const F1: Case = Case {
    name: "F1",
    selector: r#"{app="p999", namespace=~".*"}"#,
    member: |_| true,
};
const F3: Case = Case {
    name: "F3",
    selector: r#"{app="p999", host=~".+"}"#,
    member: |i| i < 600,
};
const F6: Case = Case {
    name: "F6",
    selector: r#"{app=~".+", host="h1", pod=~".*"}"#,
    member: |i| i < 600 && i % 3 == 1,
};
const F7: Case = Case {
    name: "F7",
    selector: r#"{app="p999", host=~".*"}"#,
    member: |_| true,
};
const F8: &str = r#"{app=~".*", host=~".*"}"#;

// ---------------------------------------------------------------------------
// The cluster.

fn shard_config(host_env: &str, default_host: &str, port_env: &str, db: &str) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var(host_env).unwrap_or_else(|_| default_host.to_string()),
        http_port: std::env::var(port_env)
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8123),
        database: db.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(60),
        ..ChConnConfig::default()
    }
}

fn shard1_config(db: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD1_HOST",
        "172.28.0.11",
        "PULSUS_TEST_CH_SHARD1_HTTP_PORT",
        db,
    )
}

fn shard2_config(db: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD2_HOST",
        "172.28.0.12",
        "PULSUS_TEST_CH_SHARD2_HTTP_PORT",
        db,
    )
}

fn engine_config(db: &str, scan_budget_bytes: u64) -> EngineConfig {
    EngineConfig {
        skip_unavailable_shards: false,
        db: db.to_string(),
        streams_idx: "log_streams_idx_dist".to_string(),
        streams: "log_streams_dist".to_string(),
        samples: "log_samples_dist".to_string(),
        rollup_table: "log_metrics_5s_dist".to_string(),
        patterns_table: "log_patterns_dist".to_string(),
        rollup_res_ns: 5_000_000_000,
        scan_budget_bytes,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        narrow_above_streams: 100_000,
        pipeline_scan_factor: 10,
        distributed: true,
    }
}

fn tenant(name: &str) -> Tenant {
    if name.is_empty() {
        Tenant::from_header(None, false).expect("the empty tenant")
    } else {
        Tenant::from_header(
            Some(&http::HeaderValue::from_str(name).expect("a header value")),
            false,
        )
        .expect("a valid tenant")
    }
}

async fn exec_on(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|e| panic!("execute failed: {e}\nSQL:\n{}", &sql[..sql.len().min(500)]));
}

/// The fixture on its own database, and the two shard clients.
struct Fixture {
    db: String,
    bootstrap: ChClient,
    shard1: ChClient,
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn labels_json(i: usize) -> String {
    let mut out = String::from("{");
    for (n, (k, v)) in labels(i).into_iter().enumerate() {
        if n > 0 {
            out.push(',');
        }
        out.push_str(&format!("\"{k}\":\"{v}\""));
    }
    out.push('}');
    out
}

const LANDING_COLS: &str = "(org_id, received_ms, kind, service, fingerprint, timestamp_ns, severity, \
     body, structured_metadata, month, labels, updated_ns, pattern, pattern_count, pattern_level)";

/// A stream row of `log_landing`.
fn stream_row(tenant: &str, service: &str, fp: u128, labels_json: &str) -> String {
    format!(
        "({}, {}, 1, {}, {fp}, 0, 0, '', '', toDate('2030-01-01'), {}, {T0}, '', 0, '')",
        quote(tenant),
        T0 / 1_000_000,
        quote(service),
        quote(labels_json)
    )
}

/// A line row of `log_landing`.
fn line_row(tenant: &str, service: &str, fp: u128, ts: i64, body: &str) -> String {
    format!(
        "({}, {}, 0, {}, {fp}, {ts}, 0, {}, '', toDate('2030-01-01'), '', 0, '', 0, '')",
        quote(tenant),
        T0 / 1_000_000,
        quote(service),
        quote(body)
    )
}

async fn insert_landing(client: &ChClient, db: &str, rows: &[String]) {
    for chunk in rows.chunks(2_000) {
        exec_on(
            client,
            &format!(
                "INSERT INTO {db}.log_landing {LANDING_COLS} VALUES {}",
                chunk.join(", ")
            ),
        )
        .await;
    }
}

async fn fixture(db: String) -> Fixture {
    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("connect shard 1 (bootstrap)");
    exec_on(
        &bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
    run_init(
        &bootstrap,
        &RenderCtx {
            cluster: Some(CLUSTER_NAME.to_string()),
            ..RenderCtx::for_tests(&db, 7)
        },
    )
    .await
    .expect("run_init (clustered)");
    let shard1 = ChClient::new(shard1_config(&db))
        .await
        .expect("connect shard 1");
    let shard2 = ChClient::new(shard2_config(&db))
        .await
        .expect("connect shard 2");

    let mut rows: [Vec<String>; 2] = [Vec::new(), Vec::new()];
    for t in TENANTS {
        for i in 0..STREAMS {
            let svc = label(i, "service_name").expect("every stream has a service");
            let srow = stream_row(t, &svc, fp(i), &labels_json(i));
            rows[0].push(srow.clone());
            rows[1].push(srow);
        }
        for w in 0..2 {
            for line in lines_in(t, w) {
                let svc = label(line.stream, "service_name").expect("a service");
                let shard = (line.stream + line.k) % 2;
                rows[shard].push(line_row(t, &svc, fp(line.stream), line.ts, &line.body));
            }
        }
    }
    insert_landing(&shard1, &db, &rows[0]).await;
    insert_landing(&shard2, &db, &rows[1]).await;
    Fixture {
        db,
        bootstrap,
        shard1,
    }
}

impl Fixture {
    async fn engine(&self, tenant_name: &str, comment: &str, budget: u64) -> LogQlEngine {
        LogQlEngine::new(
            ChClient::new(shard1_config(&self.db))
                .await
                .expect("connect the engine's client"),
            engine_config(&self.db, budget),
            tenant(tenant_name),
        )
        .with_query_log_comment(comment)
    }

    async fn drop(self) {
        exec_on(
            &self.bootstrap,
            &format!(
                "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
                self.db
            ),
        )
        .await;
    }

    /// The statements the engine sent under `comment`, in the order they
    /// started.
    async fn sent(&self, comment: &str) -> Vec<Sent> {
        let filter = format!("log_comment = '{comment}' AND is_initial_query");
        settle_query_log(&[&self.shard1], &filter, 0).await;
        let sql = format!(
            "SELECT query, toString(type) AS kind, \
                    toUInt64OrZero(Settings['max_bytes_to_read']) AS max_bytes_to_read, \
                    read_bytes \
             FROM system.query_log \
             WHERE {filter} AND type != 'QueryStart' AND query NOT LIKE '%system.query_log%' \
             ORDER BY query_start_time_microseconds, event_time_microseconds"
        );
        let mut stream = self
            .shard1
            .query_stream::<Sent>(&sql, &QuerySettings::new())
            .await
            .expect("read system.query_log");
        let mut out = Vec::new();
        while let Some(row) = stream.next().await {
            out.push(row.expect("decode a query_log row"));
        }
        out
    }
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct Sent {
    query: String,
    kind: String,
    max_bytes_to_read: u64,
    read_bytes: u64,
}

impl Sent {
    /// The text the engine rendered: the driver adds the output format.
    fn text(&self) -> &str {
        match self.query.rfind("\nFORMAT ") {
            Some(at) => &self.query[..at],
            None => match self.query.rfind(" FORMAT ") {
                Some(at) => &self.query[..at],
                None => &self.query,
            },
        }
    }

    fn names_the_table(&self) -> bool {
        self.query.contains("SELECT fingerprint FROM _streams")
    }

    /// A statement over a resolved set reads one of these tables by
    /// fingerprint; stage 1 reads the index and lists no set.
    fn reads_a_set(&self) -> bool {
        let q = &self.query;
        !q.contains("log_streams_idx")
            && [
                "log_streams_dist",
                "log_samples_dist",
                "log_metrics_5s_dist",
                "log_patterns_dist",
            ]
            .iter()
            .any(|t| q.contains(t))
    }
}

/// `true` when `text` lists two of the fixture's fingerprints side by side,
/// the form a listed set takes.
fn lists_fixture_fingerprints(text: &str) -> bool {
    (0..STREAMS).any(|i| text.contains(&format!("'{}', '{}'", fp(i), fp(i + 1))))
}

fn unique(tag: &str) -> String {
    pulsus_testkit::test_ident(&format!(
        "logql_stream_table_{tag}_{}",
        uuid::Uuid::new_v4().simple()
    ))
}

fn expr(src: &str) -> Expr {
    parse(src).unwrap_or_else(|e| panic!("{src}: {e}"))
}

fn range(b: TimeBounds, step_s: u64, limit: u32) -> QueryParams {
    QueryParams {
        spec: QuerySpec::Range {
            start_ns: b.start_ns,
            end_ns: b.end_ns,
            step_ns: step_s * 1_000_000_000,
        },
        limit,
        direction: Direction::Backward,
    }
}

fn instant(at_ns: i64) -> QueryParams {
    QueryParams {
        spec: QuerySpec::Instant { at_ns },
        limit: 100,
        direction: Direction::Backward,
    }
}

/// A streams answer as `(labels, [(ts, body)])`: the streams sorted by
/// labels (the engine holds them in a hash map; the order between streams
/// is the encoder's), each stream's entries in returned order.
type Streams = Vec<(String, Vec<(i64, String)>)>;

fn streams_of(result: QueryResult) -> (Streams, bool) {
    let QueryResult::Streams { items, partial } = result else {
        panic!("a streams result");
    };
    let mut out: Streams = items
        .into_iter()
        .map(|s| (s.labels_json, s.entries))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    (out, partial)
}

/// Lines grouped by stream, newest first within each, streams sorted by
/// labels.
fn group(lines: Vec<Line>) -> Streams {
    let mut by: BTreeMap<String, Vec<(i64, String)>> = BTreeMap::new();
    for l in lines {
        by.entry(labels_json(l.stream))
            .or_default()
            .push((l.ts, l.body));
    }
    by.into_iter()
        .map(|(k, mut v)| {
            v.sort_by(|a, b| b.0.cmp(&a.0));
            (k, v)
        })
        .collect()
}

/// One series: its labels and `(step, value bits)` points.
type Series = (Vec<(String, String)>, Vec<(i64, u64)>);

/// A vector or matrix answer, floats by bits, series sorted by labels.
fn samples_of(result: QueryResult) -> Vec<Series> {
    let mut out: Vec<Series> = match result {
        QueryResult::Vector(v) => v
            .into_iter()
            .map(|s| (s.labels, vec![(0, s.value.to_bits())]))
            .collect(),
        QueryResult::Matrix(m) => m
            .into_iter()
            .map(|s| {
                (
                    s.labels,
                    s.points
                        .into_iter()
                        .map(|(t, v)| (t, v.to_bits()))
                        .collect(),
                )
            })
            .collect(),
        other => panic!("a vector or matrix, got {other:?}"),
    };
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// The expected log-lines answer over `members`: every line of window `w`.
fn expected_lines(tenant: &str, w: usize, member: fn(usize) -> bool) -> Streams {
    group(
        lines_in(tenant, w)
            .into_iter()
            .filter(|l| member(l.stream))
            .collect(),
    )
}

/// `sum by (host) (count_over_time(... [15m]))` at the end of window `w`.
fn expected_count_by_host(w: usize, member: fn(usize) -> bool) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for l in lines_in("", w).into_iter().filter(|l| member(l.stream)) {
        *out.entry(label(l.stream, "host").unwrap_or_default())
            .or_insert(0.0) += 1.0;
    }
    out
}

fn expected_bytes(tenant: &str, w: usize, member: fn(usize) -> bool) -> f64 {
    lines_in(tenant, w)
        .into_iter()
        .filter(|l| member(l.stream))
        .map(|l| l.body.len() as f64)
        .sum()
}

fn vector_by(result: QueryResult, name: &str) -> BTreeMap<String, u64> {
    samples_of(result)
        .into_iter()
        .map(|(labels, points)| {
            let key = labels
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            assert_eq!(points.len(), 1, "an instant vector");
            (key, points[0].1)
        })
        .collect()
}

fn bits(m: &BTreeMap<String, f64>) -> BTreeMap<String, u64> {
    m.iter().map(|(k, v)| (k.clone(), v.to_bits())).collect()
}

/// Every statement over the set names `_streams` and lists no set; a
/// statement lists the set only where `allow_listed` says.
fn assert_table_form(what: &str, sent: &[Sent], allow_listed: impl Fn(&Sent) -> bool) {
    let over_set: Vec<&Sent> = sent.iter().filter(|s| s.reads_a_set()).collect();
    assert!(
        !over_set.is_empty(),
        "{what}: no statement over the set was sent"
    );
    for s in over_set {
        if allow_listed(s) {
            continue;
        }
        assert!(
            s.names_the_table(),
            "{what}: a statement over the set does not name _streams:\n{}",
            s.query
        );
        assert!(
            !lists_fixture_fingerprints(&s.query),
            "{what}: a statement lists the set:\n{}",
            &s.query[..s.query.len().min(2_000)]
        );
    }
}

/// Each explain stage that names the table and was sent is the sent text.
fn assert_explain_matches_sent(what: &str, explain: &PlanExplain, sent: &[Sent], skip: &[&str]) {
    let texts: Vec<&str> = sent.iter().map(Sent::text).collect();
    let mut checked = 0;
    for stage in &explain.stages {
        if !stage.sql.contains("SELECT fingerprint FROM _streams") || skip.contains(&stage.name) {
            continue;
        }
        assert!(
            texts.contains(&stage.sql.as_str()),
            "{what}: explain stage {} records a text that was not sent:\n{}\nsent:\n{}",
            stage.name,
            stage.sql,
            texts.join("\n---\n")
        );
        checked += 1;
    }
    assert!(checked > 0, "{what}: no explain stage names _streams");
}

// ---------------------------------------------------------------------------
// T5.

/// **T5.** The matcher cases answer as the fixture's formula says, and a set
/// of more than 512 streams travels as the table: log lines, `sum by (host)`
/// and the ungrouped `sum(bytes_over_time(…))`, for both tenants and both
/// windows.
#[tokio::test]
async fn matcher_cases_answer_from_the_fixture_and_send_a_large_set_as_the_table() {
    skip_unless_live!();
    let fx = fixture(pulsus_testkit::test_db("logql_stream_table_t5")).await;
    for case in [F1, F3, F6, F7] {
        let large = (0..STREAMS).filter(|i| (case.member)(*i)).count() > 512;
        for t in TENANTS {
            for w in 0..2 {
                let b = window(w);
                let at = format!("{} tenant {t:?} w{w}", case.name);

                // Log lines.
                let id = unique("t5_lines");
                let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
                let (result, _) = engine
                    .query(&expr(case.selector), &range(b, 60, 5_000))
                    .await
                    .unwrap_or_else(|e| panic!("{at} lines: {e}"));
                let (got, partial) = streams_of(result);
                assert!(!partial, "{at}: lines partial");
                assert_eq!(got, expected_lines(t, w, case.member), "{at}: lines");
                let sent = fx.sent(&id).await;
                assert_eq!(sent.len(), 3, "{at}: lines statements {sent:#?}");
                check_set_texts(&at, &sent[1..], large);

                // `sum by (host)`.
                let id = unique("t5_by_host");
                let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
                let q = format!("sum by (host) (count_over_time({} [15m]))", case.selector);
                let (result, _) = engine
                    .query(&expr(&q), &instant(b.end_ns))
                    .await
                    .unwrap_or_else(|e| panic!("{at} by host: {e}"));
                assert_eq!(
                    vector_by(result, "host"),
                    bits(&expected_count_by_host(w, case.member)),
                    "{at}: sum by (host)"
                );
                let sent = fx.sent(&id).await;
                assert_eq!(sent.len(), 3, "{at}: sum by (host) statements {sent:#?}");
                check_set_texts(&at, &sent[1..], large);

                // The ungrouped bytes sum: one statement, stage 1 nested.
                let id = unique("t5_bytes");
                let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
                let q = format!("sum(bytes_over_time({} [15m]))", case.selector);
                let (result, _) = engine
                    .query(&expr(&q), &instant(b.end_ns))
                    .await
                    .unwrap_or_else(|e| panic!("{at} bytes: {e}"));
                assert_eq!(
                    vector_by(result, "-"),
                    BTreeMap::from([(String::new(), expected_bytes(t, w, case.member).to_bits())]),
                    "{at}: sum(bytes_over_time)"
                );
                assert_eq!(fx.sent(&id).await.len(), 1, "{at}: bytes statements");
            }
        }
    }

    // F8: every matcher matches everything, refused before any statement.
    let id = unique("t5_f8");
    let engine = fx.engine("acme", &id, DEFAULT_BUDGET).await;
    let err = engine
        .query(&expr(F8), &range(window(0), 60, 100))
        .await
        .expect_err("F8 is refused");
    assert!(
        err.to_string().contains("selector matches everything"),
        "F8: {err}"
    );
    assert!(fx.sent(&id).await.is_empty(), "F8 sends no statement");
    fx.drop().await;
}

/// Hydration and the read: over the table and under 1 KB for a large set,
/// listed for a small one.
fn check_set_texts(at: &str, set_statements: &[Sent], large: bool) {
    for s in set_statements {
        if large {
            assert!(s.names_the_table(), "{at}: no table in\n{}", s.query);
            assert!(s.query.len() < 1_024, "{at}: {} bytes", s.query.len());
        } else {
            assert!(
                !s.names_the_table(),
                "{at}: a small set listed, got\n{}",
                s.query
            );
            // Stream 1 is a member of F6 (host h1): fingerprint 2,000,006.
            assert!(
                s.query.contains("'2000006'"),
                "{at}: the list in\n{}",
                s.query
            );
        }
    }
}

// ---------------------------------------------------------------------------
// T6.

/// Runs `f` once plain and once explained under fresh comments; returns the
/// plain answer, the explained answer, the explain and what each sent.
macro_rules! both {
    ($fx:expr, $t:expr, $tag:expr, |$e:ident| $plain:expr, |$x:ident| $explained:expr) => {{
        let id = unique($tag);
        let $e = $fx.engine($t, &id, DEFAULT_BUDGET).await;
        let plain = $plain;
        let plain_sent = $fx.sent(&id).await;
        let xid = unique($tag);
        let $x = $fx.engine($t, &xid, DEFAULT_BUDGET).await;
        let (explained, explain) = $explained;
        let explained_sent = $fx.sent(&xid).await;
        (plain, explained, explain, plain_sent, explained_sent)
    }};
}

/// **T6.** Every other route over F1 (610 streams), both tenants: each
/// answers as the fixture says, every statement over the set names `_streams`
/// and lists no set (the reduced statement's per-stream mapping excepted),
/// and each recorded set-carrying stage that was sent is the sent text.
#[tokio::test]
async fn every_route_over_a_large_set_sends_the_table() {
    skip_unless_live!();
    let fx = fixture(pulsus_testkit::test_db("logql_stream_table_t6")).await;
    let sel = F1.selector;
    let hour = whole_hour();
    for t in TENANTS {
        let at = |route: &str| format!("{route}, tenant {t:?}");
        let lines = all_lines(t);

        // /series.
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_series",
            |e| e.series(&[expr(sel)], hour).await.expect("series"),
            |x| x
                .series_explained(&[expr(sel)], hour)
                .await
                .expect("series explained")
        );
        assert_eq!(plain.len(), STREAMS, "{}", at("series"));
        assert_eq!(plain, explained, "{}", at("series"));
        assert_table_form(&at("series"), &sent, |_| false);
        assert_table_form(&at("series explained"), &xsent, |_| false);
        assert_explain_matches_sent(&at("series"), &explain, &xsent, &[]);

        // /volume, by series.
        let q = VolumeQuery {
            bounds: hour,
            limit: 100,
            aggregate_by: VolumeAggregateBy::Series,
            target_labels: Vec::new(),
        };
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_volume",
            |e| e.volume(&expr(sel), &q).await.expect("volume"),
            |x| x
                .volume_explained(&expr(sel), &q)
                .await
                .expect("volume explained")
        );
        let total: u64 = lines.iter().map(|l| l.body.len() as u64).sum();
        assert_eq!(
            plain.iter().map(|v| v.bytes).sum::<u64>(),
            total,
            "{}",
            at("volume")
        );
        assert_eq!(plain, explained, "{}", at("volume"));
        assert_table_form(&at("volume"), &sent, |_| false);
        assert_explain_matches_sent(&at("volume"), &explain, &xsent, &[]);

        // /stats from the rollup, and raw with a line filter.
        let entries = lines.len() as u64;
        for (route, q, want_entries, want_bytes) in [
            ("stats rollup", sel.to_string(), entries, total),
            (
                "stats raw",
                format!(r#"{sel} |= "-w0-""#),
                lines_in(t, 0).len() as u64,
                lines_in(t, 0).iter().map(|l| l.body.len() as u64).sum(),
            ),
        ] {
            let (plain, explained, explain, sent, xsent) = both!(
                fx,
                t,
                "t6_stats",
                |e| e.stats(&expr(&q), hour).await.expect("stats"),
                |x| x
                    .stats_explained(&expr(&q), hour)
                    .await
                    .expect("stats explained")
            );
            assert_eq!(
                (plain.streams, plain.chunks, plain.entries, plain.bytes),
                (STREAMS as u64, 1, want_entries, want_bytes),
                "{}",
                at(route)
            );
            assert_eq!(
                (plain.streams, plain.entries, plain.bytes),
                (explained.streams, explained.entries, explained.bytes),
                "{}",
                at(route)
            );
            assert_table_form(&at(route), &sent, |_| false);
            assert_explain_matches_sent(&at(route), &explain, &xsent, &[]);
        }

        // /patterns: the fixture writes no pattern, so none is answered.
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_patterns",
            |e| e
                .patterns(&expr(sel), hour, 60_000_000_000)
                .await
                .expect("patterns"),
            |x| x
                .patterns_explained(&expr(sel), hour, 60_000_000_000)
                .await
                .expect("patterns explained")
        );
        assert!(
            plain.is_empty() && explained.is_empty(),
            "{}",
            at("patterns")
        );
        assert_table_form(&at("patterns"), &sent, |_| false);
        assert_explain_matches_sent(&at("patterns"), &explain, &xsent, &[]);

        // /detected_fields, plain (one scan) and paged (an unpushed label
        // filter): `msg` (a string per line) and `n` (an int, 1 to 3 or 4).
        for (route, q, want) in [
            (
                "detected fields",
                sel.to_string(),
                // The newest 1,000 lines (line_limit): all in window 1.
                vec![("msg", "string", 1_000u64), ("n", "int", 4)],
            ),
            (
                "detected fields paged",
                format!(r#"{sel} | logfmt | pod=~"p0[0-4].*""#),
                // Streams p000..p049, every line: 100 + 150 + 2 = ... see below.
                Vec::new(),
            ),
        ] {
            let (plain, explained, explain, sent, xsent) = both!(
                fx,
                t,
                "t6_detected",
                |e| e
                    .detected_fields(&expr(&q), hour, 1_000, 100)
                    .await
                    .expect("detected"),
                |x| x
                    .detected_fields_explained(&expr(&q), hour, 1_000, 100)
                    .await
                    .expect("detected explained")
            );
            let got: Vec<(String, &str, u64)> = plain
                .fields
                .iter()
                .map(|f| (f.label.clone(), f.field_type, f.cardinality))
                .collect();
            let want: Vec<(String, &str, u64)> = if want.is_empty() {
                let paged: Vec<&Line> = lines.iter().filter(|l| l.stream < 50).collect();
                vec![
                    ("msg".to_string(), "string", paged.len() as u64),
                    ("n".to_string(), "int", 4),
                ]
            } else {
                want.into_iter()
                    .map(|(a, b, c)| (a.to_string(), b, c))
                    .collect()
            };
            assert_eq!(got, want, "{}", at(route));
            assert!(!plain.truncated, "{}", at(route));
            assert_eq!(plain, explained, "{}", at(route));
            assert_table_form(&at(route), &sent, |_| false);
            assert_explain_matches_sent(&at(route), &explain, &xsent, &[]);
        }

        // A paged log query: the label filter is not pushed down.
        let q = format!(r#"{sel} | pod=~"p0[0-4].*""#);
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_paged",
            |e| e
                .query(&expr(&q), &range(hour, 60, 100))
                .await
                .expect("paged"),
            |x| {
                let (r, _, ex) = x
                    .query_explained(&expr(&q), &range(hour, 60, 100))
                    .await
                    .expect("paged explained");
                (r, ex)
            }
        );
        let (got, partial) = streams_of(plain.0);
        assert!(!partial, "{}", at("paged"));
        assert_eq!(
            got,
            newest_lines(all_lines(t), |i| i < 50, 100),
            "{}",
            at("paged")
        );
        assert_eq!(streams_of(explained).0, got, "{}", at("paged"));
        assert!(
            sent.iter()
                .filter(|s| s.query.contains("body_hash"))
                .count()
                > 1,
            "{}: pages",
            at("paged")
        );
        assert_table_form(&at("paged"), &sent, |_| false);
        // A paged log query records the single-scan text, which is not sent
        // (plan §7): only hydration is compared.
        assert_explain_matches_sent(&at("paged"), &explain, &xsent, &["stage3_samples"]);

        // Metric routes over a one-minute grid.
        let grid: Vec<i64> = (0..=60).map(|m| T0 + m * MINUTE).collect();
        let per_host = |value: fn(&Line) -> f64| -> Vec<Series> {
            let mut by: BTreeMap<String, BTreeMap<i64, f64>> = BTreeMap::new();
            for l in &lines {
                for &p in &grid {
                    if l.ts > p - MINUTE && l.ts <= p {
                        *by.entry(label(l.stream, "host").unwrap_or_default())
                            .or_default()
                            .entry(p)
                            .or_insert(0.0) += value(l);
                    }
                }
            }
            by.into_iter()
                .map(|(h, pts)| {
                    let labels = if h.is_empty() {
                        Vec::new()
                    } else {
                        vec![("host".to_string(), h)]
                    };
                    (
                        labels,
                        pts.into_iter().map(|(p, v)| (p, v.to_bits())).collect(),
                    )
                })
                .collect()
        };
        for (route, q, value, reduced) in [
            (
                "logfmt count",
                format!("sum by (host) (count_over_time({sel} | logfmt [1m]))"),
                (|_: &Line| 1.0) as fn(&Line) -> f64,
                false,
            ),
            (
                "reduced unwrap",
                format!("sum by (host) (sum_over_time({sel} | logfmt | unwrap n [1m]))"),
                (|l: &Line| l.n as f64) as fn(&Line) -> f64,
                true,
            ),
        ] {
            let (plain, explained, explain, sent, xsent) = both!(
                fx,
                t,
                "t6_metric",
                |e| e
                    .query(&expr(&q), &range(hour, 60, 100))
                    .await
                    .expect("metric"),
                |x| {
                    let (r, _, ex) = x
                        .query_explained(&expr(&q), &range(hour, 60, 100))
                        .await
                        .expect("metric explained");
                    (r, ex)
                }
            );
            let got = samples_of(plain.0);
            assert_eq!(got, per_host(value), "{}", at(route));
            assert_eq!(samples_of(explained), got, "{}", at(route));
            // The reduced statement carries a per-stream mapping (plan §9).
            let mapping = |s: &Sent| reduced && s.query.contains("transform(fingerprint");
            assert_table_form(&at(route), &sent, mapping);
            assert_explain_matches_sent(&at(route), &explain, &xsent, &[]);
            if reduced {
                assert!(
                    sent.iter().any(mapping),
                    "{}: the reduced statement",
                    at(route)
                );
            }
        }

        // variants: a count and a bytes series per host (per stream, 610
        // series pass the variant's 500-series cap and are skipped).
        let q = format!(
            "variants(sum by (host) (count_over_time({sel} [1m])), \
             sum by (host) (bytes_over_time({sel} [1m]))) of ({sel} [1m])"
        );
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_variants",
            |e| e
                .query(&expr(&q), &range(hour, 60, 100))
                .await
                .expect("variants"),
            |x| {
                let (r, _, ex) = x
                    .query_explained(&expr(&q), &range(hour, 60, 100))
                    .await
                    .expect("variants explained");
                (r, ex)
            }
        );
        let got = samples_of(plain.0);
        let count_total: f64 = got
            .iter()
            .filter(|(l, _)| l.iter().any(|(k, v)| k == "__variant__" && v == "0"))
            .flat_map(|(_, p)| p.iter().map(|(_, b)| f64::from_bits(*b)))
            .sum();
        let bytes_total: f64 = got
            .iter()
            .filter(|(l, _)| l.iter().any(|(k, v)| k == "__variant__" && v == "1"))
            .flat_map(|(_, p)| p.iter().map(|(_, b)| f64::from_bits(*b)))
            .sum();
        // Each line lies in exactly one one-minute window of the grid.
        assert_eq!(
            (count_total, bytes_total),
            (lines.len() as f64, total as f64),
            "{}",
            at("variants")
        );
        assert_eq!(samples_of(explained), got, "{}", at("variants"));
        assert_table_form(&at("variants"), &sent, |_| false);
        assert_explain_matches_sent(&at("variants"), &explain, &xsent, &[]);

        // topk over pods in window 0: every pod with i mod 3 = 2 has 3 lines.
        let q = format!("topk(5, sum by (pod) (count_over_time({sel} [15m])))");
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_topk",
            |e| e
                .query(&expr(&q), &instant(window(0).end_ns))
                .await
                .expect("topk"),
            |x| {
                let (r, _, ex) = x
                    .query_explained(&expr(&q), &instant(window(0).end_ns))
                    .await
                    .expect("topk explained");
                (r, ex)
            }
        );
        let got = samples_of(plain.0);
        assert_eq!(got.len(), 5, "{}", at("topk"));
        for (labels, points) in &got {
            let pod = &labels.iter().find(|(k, _)| k == "pod").expect("a pod").1;
            let i: usize = match pod.strip_prefix("nohost") {
                Some(n) => 600 + n.parse::<usize>().expect("a stream pod"),
                None => pod[1..].parse().expect("a stream pod"),
            };
            assert_eq!(
                (i % 3, f64::from_bits(points[0].1)),
                (2, 3.0),
                "{}",
                at("topk")
            );
        }
        assert_eq!(samples_of(explained), got, "{}", at("topk"));
        assert_table_form(&at("topk"), &sent, |_| false);
        assert_explain_matches_sent(&at("topk"), &explain, &xsent, &[]);

        // The client route: one series, stream p001's window-1 lines n = 1, 2, 3.
        let q = format!(
            r#"quantile_over_time(0.5, {sel} | logfmt | pod="p001" | drop msg | unwrap n [1m])"#
        );
        let at_ns = T0 + 31 * MINUTE + 30_000_000_000;
        let (plain, explained, explain, sent, xsent) = both!(
            fx,
            t,
            "t6_client",
            |e| e.query(&expr(&q), &instant(at_ns)).await.expect("client"),
            |x| {
                let (r, _, ex) = x
                    .query_explained(&expr(&q), &instant(at_ns))
                    .await
                    .expect("client explained");
                (r, ex)
            }
        );
        let got = samples_of(plain.0);
        assert_eq!(got.len(), 1, "{}: one series {got:?}", at("client"));
        assert_eq!(f64::from_bits(got[0].1[0].1), 2.0, "{}", at("client"));
        assert_eq!(samples_of(explained), got, "{}", at("client"));
        assert_table_form(&at("client"), &sent, |_| false);
        assert_explain_matches_sent(&at("client"), &explain, &xsent, &[]);

        // A bucketed range under the test memory cap: the cap's suffix is in
        // the text the table decision measured, and the answer holds.
        let q = format!("sum by (host) (count_over_time({sel} [1m]))");
        let id = unique("t6_bucketed");
        let engine = fx
            .engine(t, &id, DEFAULT_BUDGET)
            .await
            .with_key_route_test_hooks(KeyRouteTestHooks {
                bucketed_statement_max_memory_bytes: Some(4 * 1024 * 1024 * 1024),
                ..KeyRouteTestHooks::default()
            });
        let (result, _) = engine
            .query(&expr(&q), &range(hour, 60, 100))
            .await
            .expect("bucketed");
        assert_eq!(samples_of(result), per_host(|_| 1.0), "{}", at("bucketed"));
        let sent = fx.sent(&id).await;
        assert!(
            sent.iter()
                .any(|s| s.names_the_table() && s.query.contains("max_memory_usage")),
            "{}: the capped statement over the table {sent:#?}",
            at("bucketed")
        );
        assert_table_form(&at("bucketed"), &sent, |_| false);

        // LogQlEngine::explain: what it records names the table.
        for (route, q, params) in [
            ("explain lines", sel.to_string(), range(hour, 60, 100)),
            (
                "explain instant count",
                format!("sum by (host) (count_over_time({sel} [15m]))"),
                instant(window(0).end_ns),
            ),
            (
                "explain bucketed",
                format!("sum by (host) (count_over_time({sel} [1m]))"),
                range(hour, 60, 100),
            ),
            (
                "explain reduced",
                format!("sum by (host) (sum_over_time({sel} | logfmt | unwrap n [1m]))"),
                range(hour, 60, 100),
            ),
            (
                "explain client",
                format!(
                    r#"quantile_over_time(0.5, {sel} | logfmt | pod="p001" | drop msg | unwrap n [1m])"#
                ),
                instant(at_ns),
            ),
        ] {
            let id = unique("t6_explain");
            let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
            let explain = engine.explain(&expr(&q), &params).await.expect("explain");
            let over_set: Vec<_> = explain
                .stages
                .iter()
                .filter(|s| s.name != "stage1_resolve" && !s.sql.contains("log_streams_idx"))
                .collect();
            assert!(!over_set.is_empty(), "{}", at(route));
            for s in over_set {
                assert!(
                    s.sql.contains("SELECT fingerprint FROM _streams"),
                    "{}: stage {} has no table:\n{}",
                    at(route),
                    s.name,
                    s.sql
                );
                if !s.sql.contains("transform(fingerprint") {
                    assert!(
                        !lists_fixture_fingerprints(&s.sql),
                        "{}: {}",
                        at(route),
                        s.name
                    );
                }
            }
        }

        // The reduced route refused: `host` is not a number. Explain shows
        // the raw fallback; executed, every line fails its extraction.
        let q = format!(r#"sum_over_time({sel} | logfmt host="n" | unwrap host [1m])"#);
        let id = unique("t6_refused");
        let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
        let explain = engine
            .explain(&expr(&q), &range(hour, 60, 100))
            .await
            .expect("explain refused");
        assert!(
            explain
                .stages
                .iter()
                .any(|s| s.sql.contains("SELECT fingerprint FROM _streams")
                    && !s.sql.contains("transform(fingerprint")),
            "{}: the raw fallback over the table {explain:#?}",
            at("refused")
        );
        let id = unique("t6_refused_run");
        let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
        let run = engine.query(&expr(&q), &range(hour, 60, 100)).await;
        let refused = match run {
            Err(e) => e.to_string().contains("SampleExtractionErr"),
            Ok((r, _)) => samples_of(r).iter().all(|(l, _)| {
                l.iter()
                    .any(|(k, v)| k == "__error__" && v == "SampleExtractionErr")
            }),
        };
        assert!(refused, "{}: every line fails extraction", at("refused"));

        // A live tail: two polls, then 513 new streams land behind the
        // cursor; their first lines and catch-up read them over the table.
        tail_case(&fx, t).await;
    }
    fx.drop().await;
}

/// The newest `limit` lines of the members in `b`.
fn newest_lines(lines: Vec<Line>, member: fn(usize) -> bool, limit: usize) -> Streams {
    let mut lines: Vec<Line> = lines.into_iter().filter(|l| member(l.stream)).collect();
    lines.sort_by(|a, b| b.ts.cmp(&a.ts));
    lines.truncate(limit);
    group(lines)
}

const NEW_STREAMS: usize = 513;

fn new_fp(j: usize) -> u128 {
    (1u128 << 101) + 1_000_003 * (j as u128 + 1)
}

fn new_ts(j: usize) -> i64 {
    T0 + 5 * MINUTE + j as i64 * 1_000_000
}

async fn tail_case(fx: &Fixture, t: &str) {
    let at = format!("tail, tenant {t:?}");
    let id = unique("t6_tail");
    let engine = fx.engine(t, &id, DEFAULT_BUDGET).await;
    let hour = whole_hour();
    let mut setup = engine
        .tail_setup(&expr(F1.selector), &range(hour, 60, 5_000))
        .expect("tail setup");
    let upper = hour.end_ns;
    let first = engine
        .tail_poll(&mut setup, TailLower::Start { start_ns: T0 }, upper, 5_000)
        .await
        .expect("poll 1");
    let delivered: usize = first.streams.iter().map(|s| s.entries.len()).sum();
    assert_eq!(
        delivered,
        all_lines(t).len(),
        "{at}: poll 1 delivers every line"
    );
    let cursor = first.next.expect("a cursor after poll 1");
    let second = engine
        .tail_poll(&mut setup, TailLower::After(cursor), upper, 5_000)
        .await
        .expect("poll 2");
    assert_eq!(second.fetched, 0, "{at}: nothing new for poll 2");
    let cursor = second.next.unwrap_or(cursor);

    // 513 new streams, one line each, behind the cursor.
    let mut rows = Vec::new();
    for j in 0..NEW_STREAMS {
        let lj = format!(
            "{{\"app\":\"p999\",\"host\":\"h9\",\"pod\":\"t{j:03}\",\"service_name\":\"svc9\"}}"
        );
        rows.push(stream_row(t, "svc9", new_fp(j), &lj));
        rows.push(line_row(
            t,
            "svc9",
            new_fp(j),
            new_ts(j),
            &format!("msg={}-t{j} n=1", prefix(t)),
        ));
    }
    insert_landing(&fx.shard1, &fx.db, &rows).await;

    let lower = TailLower::After(cursor);
    let third = engine
        .tail_poll(&mut setup, lower, upper, 5_000)
        .await
        .expect("poll 3");
    let mut want: Vec<Fingerprint> = (0..NEW_STREAMS)
        .map(|j| Fingerprint::from_raw(new_fp(j)))
        .collect();
    want.sort_unstable();
    assert_eq!(third.joined, want, "{at}: the new streams join");
    let ceiling = TailCeiling::of(lower);
    let first_lines = engine
        .tail_first_lines(&setup, &third.joined, T0, ceiling)
        .await
        .expect("first lines");
    let mut want_first: Vec<(Fingerprint, i64)> = (0..NEW_STREAMS)
        .map(|j| (Fingerprint::from_raw(new_fp(j)), new_ts(j)))
        .collect();
    want_first.sort_unstable();
    assert_eq!(first_lines, want_first, "{at}: first lines");
    let caught = engine
        .tail_catch_up(
            &setup,
            &third.joined,
            TailLower::Start {
                start_ns: new_ts(0) - 1,
            },
            ceiling.ts(),
            ceiling,
            5_000,
        )
        .await
        .expect("catch-up");
    let caught_lines: usize = caught.page.streams.iter().map(|s| s.entries.len()).sum();
    assert_eq!(
        caught_lines, NEW_STREAMS,
        "{at}: catch-up reads every new line"
    );
    let sent = fx.sent(&id).await;
    assert_table_form(&at, &sent, |_| false);
    assert!(
        sent.iter()
            .any(|s| s.names_the_table() && s.query.contains("min(timestamp_ns) AS first_ns")),
        "{at}: the first-lines statement over the table"
    );
}

// ---------------------------------------------------------------------------
// T7 and T7b.

/// The keyset pages of a request, in order.
fn pages(sent: &[Sent]) -> Vec<&Sent> {
    sent.iter()
        .filter(|s| s.query.contains("body_hash"))
        .collect()
}

/// The budget each page was sent equals the budget less the pages so far,
/// and each page names the table.
fn assert_page_caps(what: &str, pages: &[&Sent], budget: u64) {
    assert!(
        pages.len() > 1,
        "{what}: more than one page, got {}",
        pages.len()
    );
    let mut spent = 0u64;
    for (k, p) in pages.iter().enumerate() {
        assert!(p.names_the_table(), "{what}: page {} lists the set", k + 1);
        assert_eq!(
            p.max_bytes_to_read,
            budget - spent,
            "{what}: page {} is sent the budget less pages 1..{k}",
            k + 1
        );
        spent += p.read_bytes;
    }
}

/// **T7.** A paged log query over F1, tenant `acme`: each later page is sent
/// the budget less the pages so far; one byte short of page 1 refuses after
/// one page, one byte over answers partial with page 2 sent 1.
#[tokio::test]
async fn a_paged_log_query_over_the_table_charges_each_page() {
    skip_unless_live!();
    let fx = fixture(pulsus_testkit::test_db("logql_stream_table_t7")).await;
    let q = expr(r#"{app="p999", namespace=~".*"} | pod=~"p0[0-4].*""#);
    let params = range(window(0), 60, 5);

    let id = unique("t7_default");
    let engine = fx.engine("acme", &id, DEFAULT_BUDGET).await;
    let (result, _) = engine.query(&q, &params).await.expect("paged");
    let (got, partial) = streams_of(result);
    assert!(!partial);
    assert_eq!(got, newest_lines(lines_in("acme", 0), |i| i < 50, 5));
    let sent = fx.sent(&id).await;
    let p = pages(&sent);
    assert_page_caps("T7 default budget", &p, DEFAULT_BUDGET);
    let page1 = p[0].read_bytes;

    let id = unique("t7_short");
    let engine = fx.engine("acme", &id, page1 - 1).await;
    let err = engine.query(&q, &params).await.expect_err("refused");
    assert!(
        matches!(
            err,
            ReadError::QueryTooBroad(TooBroadReason::ScanBudgetBytes { .. })
        ),
        "T7 one byte short: {err:?}"
    );
    assert_eq!(
        pages(&fx.sent(&id).await).len(),
        1,
        "T7: refused after one page"
    );

    let id = unique("t7_over");
    let engine = fx.engine("acme", &id, page1 + 1).await;
    let (result, _) = engine.query(&q, &params).await.expect("partial");
    assert!(streams_of(result).1, "T7 one byte over: partial");
    let sent = fx.sent(&id).await;
    let p = pages(&sent);
    assert_eq!(p.len(), 2, "T7 one byte over: two pages");
    assert_eq!(p[1].max_bytes_to_read, 1, "T7: page 2 is sent 1");
    fx.drop().await;
}

/// **T7b.** The detected-fields paged read charges its pages the same way.
#[tokio::test]
async fn paged_detected_fields_over_the_table_charge_each_page() {
    skip_unless_live!();
    let fx = fixture(pulsus_testkit::test_db("logql_stream_table_t7b")).await;
    let q = expr(r#"{app="p999", namespace=~".*"} | logfmt | pod=~"p0[0-4].*""#);
    let b = window(0);

    let id = unique("t7b_default");
    let engine = fx.engine("acme", &id, DEFAULT_BUDGET).await;
    let fields = engine.detected_fields(&q, b, 5, 100).await.expect("paged");
    assert!(!fields.truncated);
    let sent = fx.sent(&id).await;
    let p = pages(&sent);
    assert_page_caps("T7b default budget", &p, DEFAULT_BUDGET);
    let page1 = p[0].read_bytes;

    let id = unique("t7b_short");
    let engine = fx.engine("acme", &id, page1 - 1).await;
    let err = engine
        .detected_fields(&q, b, 5, 100)
        .await
        .expect_err("refused");
    assert!(
        matches!(
            err,
            ReadError::QueryTooBroad(TooBroadReason::ScanBudgetBytes { .. })
        ),
        "T7b one byte short: {err:?}"
    );

    let id = unique("t7b_over");
    let engine = fx.engine("acme", &id, page1 + 1).await;
    let fields = engine
        .detected_fields(&q, b, 5, 100)
        .await
        .expect("partial");
    assert!(fields.truncated, "T7b one byte over: partial");
    let sent = fx.sent(&id).await;
    let p = pages(&sent);
    assert_eq!(p.len(), 2, "T7b one byte over: two pages");
    assert_eq!(p[1].max_bytes_to_read, 1, "T7b: page 2 is sent 1");
    fx.drop().await;
}
