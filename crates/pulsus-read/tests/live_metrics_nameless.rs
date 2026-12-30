//! Issue #635 part 3: PromQL selectors with no metric name and no
//! `__name__` matcher, answered through the label index, against a live
//! ClickHouse.
//!
//! The corpus is part 2's statement at 2,000 series (`pod` modulo 40),
//! anchored at the current minute: every series active in the window holds
//! one float sample a minute for 30 minutes, valued `30 - k` at `k` minutes
//! before the anchor. Two series are added: `h_0{job="hist",
//! status="503"}`, holding only native-histogram samples (one a minute for
//! 30 minutes, count `30 - k`), and `l_0{job="edge"}`, whose one sample lies
//! two minutes before the range start. The engines scan at most 1,000 cache
//! entries, so the label cache refuses the name-less selectors here with
//! `CacheScan`.
//!
//! Every expected answer is computed here from the generator's own label
//! arrays and the sample rule above — never from either route.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test live_metrics_nameless
//! ```

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_promql::parser::parse;
use pulsus_read::{
    HistOrFloat, LabelCache, LabelCacheConfig, MatchOp, MetricQueryParams, MetricsConfig,
    MetricsEngine, QueryResult, ReadError,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pushed_rate_corpus::{
    LoggedStatement, canonical, canonical_ordered, drop_database, server_marker, statements_since,
    test_config,
};

const DAY_MS: i64 = 86_400_000;
const MINUTE_MS: i64 = 60_000;
/// The range every range query here asks: 15 minutes at 60 s.
const RANGE_MS: i64 = 15 * MINUTE_MS;
/// The scan budget every engine here carries unless a test raises it.
const SCAN_BUDGET: u64 = 1_000;

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
            return;
        }
    };
}

fn engine_config(db: &str) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples".to_string(),
        hist_samples_table: "metric_hist_samples".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        label_index_table: "metric_label_index".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: false,
        max_metric_fanout: 1_000,
        max_cache_scan: SCAN_BUDGET,
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: false,
    }
}

/// Six hours: wide enough for every query here, narrow enough that the
/// series active only the day before are not resident.
fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 6 * 3_600_000,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(3_600),
        staleness_multiplier: 3,
    }
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

async fn strings(client: &ChClient, sql: &str) -> Vec<String> {
    client
        .query_strings(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"))
}

/// The ID rule of the design's corpus, over `metric_name` and `buf`.
const FINGERPRINT: &str =
    "bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric_name), 32)), 96),
             bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))),
                    toUInt128('79228162514264337593543950335')))";

/// Part 2's corpus statement at 2,000 series, `pod` modulo 40, each series
/// registered at `t_end`, or a day before for `s % 10 = 3` and `m_old`.
fn corpus_sql(t_end: i64) -> String {
    format!(
        "CREATE TABLE gen ENGINE = Memory AS
SELECT s, metric_name, ks, vs, {FINGERPRINT} AS fingerprint,
       {t_end} - if(s % 10 = 3 OR metric_name = 'm_old', {DAY_MS}, 0) AS unix_milli
FROM (
    SELECT s, metric_name, ks, vs,
           concat(metric_name, unhex('FF'), arrayStringConcat(arrayMap((k, v) -> concat(k, unhex('FF'), v, unhex('FF')), ks, vs), '')) AS buf
    FROM (
        SELECT number AS s,
               concat('m_', toString(intDiv(s, 1000))) AS metric_name,
               cityHash64(s, 'j') % 100 AS rj,
               cityHash64(s, 'st') % 100 AS rs,
               cityHash64(s, 'e') % 10 AS re,
               [['eu-1a', 'eu-1b', 'eu-1c'][s % 3 + 1],
                multiIf(re < 6, 'prod', re < 8, 'staging', re < 9, 'dev', s % 2 = 0, '', '~'),
                concat('host-', toString(cityHash64(s, 'i') % 5000)),
                multiIf(rj < 40, 'api', rj < 80, concat('api-', toString(rj % 20)), rj < 90, 'db', rj < 95, 'cache', 'worker'),
                concat('pod-', toString(cityHash64(s, 'p') % 40)),
                if(intDiv(s, 1000) % 4 = 0,
                   multiIf(rs < 60, '200', rs < 70, '201', rs < 75, '204', rs < 78, '301', rs < 80, '304', rs < 85, '400',
                           rs < 88, '401', rs < 90, '403', rs < 95, '404', rs < 97, '500', rs < 99, '502', '503'), '~'),
                concat('z', leftPad(toString(cityHash64(s, 'z') % 100), 2, '0'))] AS all_vs,
               arrayFilter((k, v) -> v != '~', ['az', 'env', 'instance', 'job', 'pod', 'status', 'zone'], all_vs) AS ks,
               arrayFilter(v -> v != '~', all_vs) AS vs
        FROM numbers(2000)
        UNION ALL
        SELECT 100000000 + number AS s, 'm_old', 0, 0, 0, [], ['job', 'old_key', 'status', 'zone'],
               ['api', concat('x', toString(number)), '503', 'z07']
        FROM numbers(7)
    )
)"
    )
}

/// P7's corpus: 20,000 series of one metric, all `job="big"`.
fn big_corpus_sql(t_end: i64) -> String {
    format!(
        "CREATE TABLE gen ENGINE = Memory AS
SELECT s, metric_name, ks, vs, {FINGERPRINT} AS fingerprint, {t_end} AS unix_milli
FROM (
    SELECT s, metric_name, ks, vs,
           concat(metric_name, unhex('FF'), arrayStringConcat(arrayMap((k, v) -> concat(k, unhex('FF'), v, unhex('FF')), ks, vs), '')) AS buf
    FROM (
        SELECT number AS s, 'big' AS metric_name, ['i', 'job'] AS ks, [toString(number), 'big'] AS vs
        FROM numbers(20000)
    )
)"
    )
}

const LANDING_FROM_GEN: &str = "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type)
SELECT toUnixTimestamp64Milli(now64(3)), 2, metric_name, fingerprint, unix_milli,
       concat('{', arrayStringConcat(arrayMap((k, v) -> concat('\"', k, '\":\"', v, '\"'), ks, vs), ','), '}'),
       0
FROM gen";

/// `h_0` and `l_0`, registered and sampled through `metric_landing` as a
/// push writes them.
fn extra_series_sql(t_end: i64) -> Vec<String> {
    let edge = t_end - RANGE_MS - 2 * MINUTE_MS;
    vec![
        format!(
            "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) VALUES \
             (toUnixTimestamp64Milli(now64(3)), 2, 'h_0', 900001, {t_end}, '{{\"job\":\"hist\",\"status\":\"503\"}}', 1), \
             (toUnixTimestamp64Milli(now64(3)), 2, 'l_0', 900002, {edge}, '{{\"job\":\"edge\"}}', 0)"
        ),
        format!(
            "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, \
               hist_schema, hist_zero_threshold, hist_zero_count, hist_count, hist_sum, \
               hist_pos_span_offsets, hist_pos_span_lengths, hist_pos_bucket_deltas, hist_counter_reset_hint) \
             SELECT toUnixTimestamp64Milli(now64(3)), 1, 'h_0', 900001, {t_end} - number * {MINUTE_MS}, \
               0, 0, 0, 30 - number, 2 * (30 - number), [0], [1], [toInt64(30 - number)], 0 \
             FROM numbers(30)"
        ),
        format!(
            "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             VALUES (toUnixTimestamp64Milli(now64(3)), 0, 'l_0', 900002, {edge}, 7)"
        ),
    ]
}

/// How a generated series holds its samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// One float a minute for 30 minutes, `30 - k` at `k` minutes back.
    Floats,
    /// One histogram a minute for 30 minutes, count `30 - k`.
    Histograms,
    /// One float, 7, two minutes before the range start.
    OneEarlyFloat,
    /// Nothing: registered only the day before.
    Nothing,
}

#[derive(Debug, Clone)]
struct Generated {
    metric_name: String,
    labels: Vec<(String, String)>,
    holds: Holds,
}

/// One value as the comparison reads it.
#[derive(Debug, Clone, PartialEq)]
enum Val {
    Float(u64),
    Hist {
        count: f64,
        sum: f64,
        buckets: Vec<f64>,
    },
}

/// Series labels (sorted, `__name__` included) to their points.
type Answer = BTreeMap<Vec<(String, String)>, Vec<(i64, Val)>>;

struct Fixture {
    admin: ChClient,
    bootstrap: ChClient,
    db: String,
    cache: Arc<LabelCache>,
    /// The push on.
    pushed: MetricsEngine,
    /// The push off.
    unpushed: MetricsEngine,
    t_end: i64,
    series: Vec<Generated>,
}

async fn engine(db: &str, cache: &Arc<LabelCache>, config: MetricsConfig) -> MetricsEngine {
    MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        Arc::clone(cache),
        config,
    )
}

/// `db` is composed by `pulsus_testkit::test_db` at the call site, where
/// the naming guards read it. `big` builds P7's corpus instead of the
/// design's.
async fn fixture(db: &str, big: bool) -> Fixture {
    let db = db.to_string();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let admin = ChClient::new(test_config(&db)).await.expect("connect");
    let t_end = (chrono::Utc::now().timestamp_millis() / MINUTE_MS) * MINUTE_MS;
    if big {
        exec(&admin, &big_corpus_sql(t_end)).await;
    } else {
        exec(&admin, &corpus_sql(t_end)).await;
    }
    exec(&admin, LANDING_FROM_GEN).await;
    let samples = if big { 1 } else { 30 };
    exec(
        &admin,
        &format!(
            "INSERT INTO metric_samples (fingerprint, unix_milli, value) \
             SELECT fingerprint, {t_end} - k * {MINUTE_MS}, toFloat64(30 - k) \
             FROM gen ARRAY JOIN range({samples}) AS k WHERE unix_milli = {t_end}"
        ),
    )
    .await;
    if !big {
        for sql in extra_series_sql(t_end) {
            exec(&admin, &sql).await;
        }
    }
    let mut series: Vec<Generated> = strings(
        &admin,
        &format!(
            "SELECT concat(metric_name, '\\t', toString(unix_milli = {t_end}), '\\t', \
             arrayStringConcat(arrayMap((k, v) -> concat(k, '=', v), ks, vs), '\\x01')) AS s FROM gen"
        ),
    )
    .await
    .into_iter()
    .map(|line| {
        let mut parts = line.splitn(3, '\t');
        let metric_name = parts.next().expect("name").to_string();
        let active = parts.next().expect("flag") == "1";
        let labels = parts
            .next()
            .unwrap_or("")
            .split('\x01')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (key_text, value_text) = p.split_once('=').expect("k=v");
                (key_text.to_string(), value_text.to_string())
            })
            .collect();
        Generated {
            metric_name,
            labels,
            holds: if active { Holds::Floats } else { Holds::Nothing },
        }
    })
    .collect();
    if !big {
        series.push(Generated {
            metric_name: "h_0".to_string(),
            labels: vec![
                ("job".to_string(), "hist".to_string()),
                ("status".to_string(), "503".to_string()),
            ],
            holds: Holds::Histograms,
        });
        series.push(Generated {
            metric_name: "l_0".to_string(),
            labels: vec![("job".to_string(), "edge".to_string())],
            holds: Holds::OneEarlyFloat,
        });
    }
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let pushed = engine(&db, &cache, engine_config(&db)).await;
    let unpushed = engine(&db, &cache, engine_config(&db)).await.without_push();
    Fixture {
        admin,
        bootstrap,
        db,
        cache,
        pushed,
        unpushed,
        t_end,
        series,
    }
}

impl Fixture {
    async fn finish(self) {
        drop_database(&self.bootstrap, &self.db).await;
    }

    fn range(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.t_end - RANGE_MS,
            end_ms: self.t_end,
            step_ms: MINUTE_MS,
            peer_view: None,
        }
    }

    fn instant(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.t_end,
            end_ms: self.t_end,
            step_ms: 0,
            peer_view: None,
        }
    }

    /// The steps of `params`, ascending.
    fn steps(&self, params: &MetricQueryParams) -> Vec<i64> {
        if params.step_ms == 0 {
            return vec![params.start_ms];
        }
        (0..)
            .map(|i| params.start_ms + i * params.step_ms)
            .take_while(|t| *t <= params.end_ms)
            .collect()
    }

    /// The answer `matchers` should give over `params`, from the generator.
    fn expected(&self, matchers: &[(&str, MatchOp, &str)], params: &MetricQueryParams) -> Answer {
        let mut out = Answer::new();
        for one in self
            .series
            .iter()
            .filter(|g| g.holds != Holds::Nothing && satisfies(&g.labels, matchers))
        {
            let mut points = Vec::new();
            for at in self.steps(params) {
                let back = (self.t_end - at) / MINUTE_MS;
                let value = match one.holds {
                    Holds::Floats => Some(Val::Float((30.0 - back as f64).to_bits())),
                    Holds::Histograms => {
                        let height = 30.0 - back as f64;
                        Some(Val::Hist {
                            count: height,
                            sum: 2.0 * height,
                            buckets: vec![height],
                        })
                    }
                    Holds::OneEarlyFloat => {
                        let sample = self.t_end - RANGE_MS - 2 * MINUTE_MS;
                        (sample > at - 5 * MINUTE_MS && sample <= at)
                            .then(|| Val::Float(7.0f64.to_bits()))
                    }
                    Holds::Nothing => None,
                };
                if let Some(v) = value {
                    points.push((at, v));
                }
            }
            if points.is_empty() {
                continue;
            }
            let mut labels = one.labels.clone();
            labels.push(("__name__".to_string(), one.metric_name.clone()));
            labels.sort();
            out.insert(labels, points);
        }
        out
    }

    /// The number of series the generator gives `matchers` in the window.
    fn count(&self, matchers: &[(&str, MatchOp, &str)]) -> usize {
        self.series
            .iter()
            .filter(|g| g.holds != Holds::Nothing && satisfies(&g.labels, matchers))
            .count()
    }

    async fn marker(&self) -> String {
        server_marker(&self.admin).await
    }

    async fn statements_since(&self, marker: &str) -> Vec<LoggedStatement> {
        statements_since(&self.admin, &self.db, marker).await
    }
}

/// One label matcher as the expectations read it.
type Matcher = (&'static str, MatchOp, &'static str);

/// Whether `labels` satisfy every matcher, an absent key read as `""`.
fn satisfies(labels: &[(String, String)], matchers: &[(&str, MatchOp, &str)]) -> bool {
    matchers.iter().all(|(key, op, value)| {
        let have = labels
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
            .unwrap_or("");
        let re = || regex::Regex::new(&format!("^(?:{value})$")).expect("a test regex");
        match op {
            MatchOp::Eq => have == *value,
            MatchOp::Neq => have != *value,
            MatchOp::Re => re().is_match(have),
            MatchOp::Nre => !re().is_match(have),
        }
    })
}

fn val(held: &HistOrFloat) -> Val {
    match held {
        HistOrFloat::Float(f) => Val::Float(f.to_bits()),
        HistOrFloat::Hist(h) => Val::Hist {
            count: h.count,
            sum: h.sum,
            buckets: h.positive_buckets.clone(),
        },
    }
}

fn sorted(labels: &[(String, String)]) -> Vec<(String, String)> {
    let mut sorted = labels.to_vec();
    sorted.sort();
    sorted
}

/// `outcome` as an [`Answer`]; an instant result's points carry `at`.
fn answer(outcome: &QueryResult, at: i64) -> Answer {
    match outcome {
        QueryResult::Vector(v) => v
            .iter()
            .map(|s| (sorted(&s.labels), vec![(at, Val::Float(s.value.to_bits()))]))
            .collect(),
        QueryResult::VectorHist(v) => v
            .iter()
            .map(|s| (sorted(&s.labels), vec![(at, val(&s.value))]))
            .collect(),
        QueryResult::Matrix(matrix) => matrix
            .iter()
            .map(|one| {
                (
                    sorted(&one.labels),
                    one.points
                        .iter()
                        .map(|(t, v)| (*t, Val::Float(v.to_bits())))
                        .collect(),
                )
            })
            .collect(),
        QueryResult::MatrixHist(matrix) => matrix
            .iter()
            .map(|one| {
                (
                    sorted(&one.labels),
                    one.points.iter().map(|(t, v)| (*t, val(v))).collect(),
                )
            })
            .collect(),
        other => panic!("unexpected result shape: {other:?}"),
    }
}

/// One query's result, its annotations as `(warnings, infos)` and its
/// explain stages, or the error it answered.
struct Ran {
    result: QueryResult,
    annotations: (Vec<String>, Vec<String>),
    stages: Vec<(String, String)>,
}

async fn run(
    engine: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
) -> Result<Ran, ReadError> {
    run_as(engine, "", query, params).await
}

/// [`run`] in `tenant`.
async fn run_as(
    engine: &MetricsEngine,
    tenant: &str,
    query: &str,
    params: &MetricQueryParams,
) -> Result<Ran, ReadError> {
    let expr = parse(query).expect("parse");
    let (result, annotations, explain) = engine
        .query_explained(&tenant_named(tenant), &expr, params)
        .await?;
    Ok(Ran {
        result,
        annotations: annotations.as_strings(query, 0, 0),
        stages: explain
            .stages
            .into_iter()
            .map(|s| (s.name.to_string(), s.sql))
            .collect(),
    })
}

/// Asserts `query` answers over `params` exactly as the generator says
/// `matchers` should.
async fn assert_answers(
    fx: &Fixture,
    engine: &MetricsEngine,
    query: &str,
    matchers: &[(&str, MatchOp, &str)],
    params: &MetricQueryParams,
) {
    let want = fx.expected(matchers, params);
    assert!(!want.is_empty(), "{query}: the corpus selects something");
    let got = run(engine, query, params)
        .await
        .unwrap_or_else(|e| panic!("{query} at step {}: {e:?}", params.step_ms));
    let got = answer(&got.result, params.start_ms);
    assert_eq!(
        got.len(),
        want.len(),
        "{query} at step {}: series count",
        params.step_ms
    );
    assert_eq!(got, want, "{query} at step {}", params.step_ms);
}

fn reads_label_index(statement: &LoggedStatement) -> bool {
    statement.query.contains("metric_label_index")
}

const EXAMPLE: &str = r#"{job="api", status=~"5.."}"#;

fn example() -> Vec<Matcher> {
    vec![("job", MatchOp::Eq, "api"), ("status", MatchOp::Re, "5..")]
}

/// **P1 and P2: the name-less selectors answer, each in one statement.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p1_p2_name_less_selectors_answer_through_the_label_index() {
    skip_unless_live!();
    let fx = fixture(
        &pulsus_testkit::test_db("pulsus_read_it_nameless_p1"),
        false,
    )
    .await;
    let cases: [(&str, Vec<Matcher>); 4] = [
        (EXAMPLE, example()),
        (r#"{status=~"5.."}"#, vec![("status", MatchOp::Re, "5..")]),
        (
            r#"{zone="z07", env=""}"#,
            vec![("zone", MatchOp::Eq, "z07"), ("env", MatchOp::Eq, "")],
        ),
        (
            r#"{zone="z07", env!~".+"}"#,
            vec![("zone", MatchOp::Eq, "z07"), ("env", MatchOp::Nre, ".+")],
        ),
    ];
    for (query, matchers) in &cases {
        for params in [fx.range(), fx.instant()] {
            assert_answers(&fx, &fx.pushed, query, matchers, &params).await;
        }
    }

    // P2: exactly one statement: samples and labels (issue #904 part 5).
    let marker = fx.marker().await;
    run(&fx.pushed, EXAMPLE, &fx.range())
        .await
        .expect("the example");
    let statements = fx.statements_since(&marker).await;
    let queries: Vec<&str> = statements.iter().map(|s| s.query.as_str()).collect();
    assert_eq!(statements.len(), 1, "{queries:#?}");
    for statement in &statements {
        assert!(
            reads_label_index(statement)
                && statement.query.contains("LIMIT 50001")
                && statement.query.contains("FROM metric_samples")
                && statement.query.contains("FROM metric_hist_samples")
                && statement.query.contains("toUInt8(2)"),
            "the one statement: {queries:#?}"
        );
        assert!(
            statement
                .query
                .contains("fingerprint IN (\nSELECT fingerprint\n"),
            "{}",
            statement.query
        );
        // No ID literal in any spelling (issue #399).
        assert!(
            !statement.query.contains("toUInt128(")
                && !statement.query.contains("fingerprint IN ('")
                && !statement.query.contains("'Array(UInt128)')"),
            "{}",
            statement.query
        );
    }
    fx.finish().await;
}

/// **P3: before the cache's first sweep, the example answers**, and an
/// aggregate over a name regex answers as over a warm cache, its lookup sent
/// first (T-P8a-5, #988).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p3_a_cold_cache_does_not_stop_a_name_less_selector() {
    skip_unless_live!();
    let fx = fixture(
        &pulsus_testkit::test_db("pulsus_read_it_nameless_p3"),
        false,
    )
    .await;
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&fx.db)).await.expect("connect"),
        cache_config(&fx.db),
    ));
    assert!(!cold.is_warm());
    let fresh = engine(&fx.db, &cold, engine_config(&fx.db)).await;
    for params in [fx.range(), fx.instant()] {
        assert_answers(&fx, &fresh, EXAMPLE, &example(), &params).await;
        let query = r#"sum by (job) (rate({__name__=~"m_1.*"}[5m]))"#;
        let marker = fx.marker().await;
        let got = run(&fresh, query, &params).await.expect("answers");
        let sent = started_since(&fx, &marker).await;
        assert_eq!(sent.len(), 2, "{query}: {sent:#?}");
        let warm = run(&fx.pushed, query, &params).await.expect("answers");
        assert_eq!(told(&got), told(&warm), "{query}");
    }
    fx.finish().await;
}

/// An answer whole: values, order and annotations, each float by its digits.
fn told(ran: &Ran) -> String {
    format!("{:?} {:?}", ran.result, ran.annotations)
}

/// **#988: a window that starts before the label cache's is answered** for a
/// selector by a match on its name as it is from a warm cache, each tenant's
/// own, and as the plain name is where the match fits one name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p11_a_window_older_than_the_cache_is_looked_up() {
    skip_unless_live!();
    let fx = p6_fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p988")).await;
    // Two series a tenant that the names match: one last seen three days ago,
    // one in an hour just before the first that the queries read.
    for tenant in P6_TENANTS {
        for (one, minutes) in [(20, 3 * 24 * 60), (21, 120 + 80)] {
            let seen = fx.t_end - minutes * MINUTE_MS;
            let sql = format!(
                "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
                 unix_milli, labels, value_type) VALUES ('{tenant}', \
                 toUnixTimestamp64Milli(now64(3)), 2, 'p6_old', {}, {seen}, \
                 '{{\"grp\":\"0\",\"job\":\"p6\",\"s\":\"old{one}\"}}', 0)",
                p6_fingerprint(one)
            );
            exec(&fx.admin, &sql).await;
        }
    }
    let short = Arc::new(LabelCache::new(
        ChClient::new(test_config(&fx.db)).await.expect("connect"),
        LabelCacheConfig {
            window_ms: 5 * MINUTE_MS,
            ..cache_config(&fx.db)
        },
    ));
    let at_most = |series| MetricsConfig {
        cache_max_series: series,
        ..engine_config(&fx.db)
    };
    // 11 and 12 series are active: in `t2` either old one would be too many.
    let pushed = engine(&fx.db, &short, at_most(12)).await;
    let unpushed = engine(&fx.db, &short, at_most(12)).await.without_push();
    let too_few = engine(&fx.db, &short, at_most(10)).await;
    // A tenant's first read has its series cached by the next pass.
    for engine in [&fx.pushed, &pushed] {
        run_as(engine, "t2", "p6_m", &fx.range())
            .await
            .expect("answers");
    }
    fx.cache.refresh().await.expect("refresh");
    short.refresh().await.expect("refresh");

    // The cache begins on an hour, so two hours back is before it.
    let params = MetricQueryParams {
        start_ms: fx.t_end - 120 * MINUTE_MS,
        ..fx.range()
    };
    // Each query, how many statements it sends, how many of them are lookups,
    // and the same by plain name.
    let cases = [
        (r#"{__name__=~"p6_.*", job="p6"}"#, 2, 1, None),
        (r#"{__name__!="p6_h", job="p6"}"#, 2, 1, Some("p6_m")),
        (r#"{__name__=~"none.*"}"#, 1, 1, None),
        (r#"count by (grp) ({__name__=~"p6_.*"})"#, 2, 1, None),
        (r#"count by (grp) ({__name__=~"p6_m|p6_h"})"#, 2, 1, None),
        // Its histogram is read in.
        (r#"sum by (s) ({__name__=~"p6_.*"})"#, 3, 1, None),
        (
            r#"sum by (grp) (rate({__name__=~"p6_m"}[5m]))"#,
            2,
            1,
            Some("sum by (grp) (rate(p6_m[5m]))"),
        ),
        // No series has the label `none`.
        (
            r#"{__name__!~"p6_h", job="p6", none!~"x.*"}"#,
            2,
            1,
            Some("p6_m"),
        ),
        // Each selector in its own window.
        (
            r#"{__name__=~"p6_m"} - {__name__=~"p6_m"} offset 10m"#,
            3,
            2,
            Some("p6_m - p6_m offset 10m"),
        ),
    ];
    for tenant in P6_TENANTS {
        let mut answers = Vec::new();
        for (query, statements, looked_up, by_name) in cases {
            let marker = fx.marker().await;
            let got = run_as(&pushed, tenant, query, &params).await;
            let got = got.unwrap_or_else(|e| panic!("{query}: {e:?}"));
            let sent = started_since(&fx, &marker).await;
            assert_eq!(sent.len(), statements, "{tenant} {query}: {sent:#?}");
            let lookups = sent.iter().filter(|sql| {
                sql.starts_with("SELECT fingerprint, ") && sql.contains("\nLIMIT 13")
            });
            assert_eq!(lookups.count(), looked_up, "{tenant} {query}: {sent:#?}");
            let got = told(&got);
            let warm = run_as(&fx.pushed, tenant, query, &params).await;
            assert_eq!(got, told(&warm.expect("answers")), "{tenant} {query}");
            let raw = run_as(&unpushed, tenant, query, &params).await;
            assert_eq!(got, told(&raw.expect("answers")), "{tenant} {query}");
            if let Some(by_name) = by_name {
                let plain = run_as(&pushed, tenant, by_name, &params).await;
                assert_eq!(got, told(&plain.expect("answers")), "{tenant} {by_name}");
            }
            answers.push(got);
        }
        // Over the limit an aggregate is refused before its samples are read.
        let marker = fx.marker().await;
        let refused = run_as(&too_few, tenant, cases[3].0, &params).await;
        let refused = refused.err().expect("refused").to_string();
        assert!(refused.contains("OverCardinality"), "{refused}");
        let sent = started_since(&fx, &marker).await;
        assert_eq!(sent.len(), 1, "{tenant}: {sent:#?}");
        // All but the empty one hold something.
        for (at, answer) in answers.iter().enumerate() {
            assert_eq!(
                answer.contains("points: [("),
                at != 2,
                "{tenant} {at}: {answer}"
            );
        }
    }
    fx.finish().await;
}

/// **#988: `info()` over a matched name is looked up**, its own limit checked
/// on what the lookup found, before a sample is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p13_info_over_a_matched_name_is_looked_up() {
    skip_unless_live!();
    let fx = p6_fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p13")).await;
    for (one, name, labels) in [
        (40, "i_m", r#"{"instance":"i0","job":"j"}"#),
        (
            41,
            "a_info",
            r#"{"instance":"i0","job":"j","version":"v1"}"#,
        ),
        (42, "b_info", r#"{"instance":"i0","job":"j","zone":"z1"}"#),
        (43, "b_info", r#"{"instance":"i9","job":"j","zone":"z9"}"#),
    ] {
        let fingerprint = p6_fingerprint(one);
        for sql in [
            format!(
                "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
                 unix_milli, labels, value_type) VALUES ('', toUnixTimestamp64Milli(now64(3)), \
                 2, '{name}', {fingerprint}, {}, '{labels}', 0)",
                fx.t_end
            ),
            format!(
                "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
                 unix_milli, value) SELECT '', toUnixTimestamp64Milli(now64(3)), 0, '{name}', \
                 {fingerprint}, {} - number * {MINUTE_MS}, 1 FROM numbers(3)",
                fx.t_end
            ),
        ] {
            exec(&fx.admin, &sql).await;
        }
    }
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&fx.db)).await.expect("connect"),
        cache_config(&fx.db),
    ));
    let at_most = |series| MetricsConfig {
        experimental_functions: true,
        max_info_series: series,
        ..engine_config(&fx.db)
    };
    let params = fx.range();
    let within = engine(&fx.db, &cold, at_most(3)).await;
    let preview = engine(&fx.db, &cold, at_most(3)).await.explain_only();
    let marker = fx.marker().await;
    let query = r#"info(i_m, {__name__=~".+_info"})"#;
    let expr = parse(query).expect("parse");
    let preview = preview
        .query_explain_only(&tenant_named(""), &expr, &params, None, false)
        .await
        .expect("lists");
    // Both lookups listed; nothing sent or counted.
    assert_eq!(preview.statements.len(), 2);
    for name in [
        "metric_name = 'i_m'",
        "match(metric_name, '(?-s)^(?:.+_info)$')",
    ] {
        let naming = |sql: &str| sql.contains(name) && sql.contains("\nLIMIT ");
        let listed = preview.statements.iter().filter(|one| naming(&one.sql));
        assert_eq!(listed.count(), 1, "{name}");
        let staged = preview.explain.stages.iter().filter(|stage| {
            stage.name == "series_resolution" && naming(&stage.sql) && stage.note.is_none()
        });
        assert_eq!(staged.count(), 1, "{name}");
    }
    assert_eq!(
        preview.explain.undetermined,
        ["statements after these depend on their rows"]
    );
    let sent = started_since(&fx, &marker).await;
    assert!(sent.is_empty(), "{sent:#?}");
    let counted = cold.metrics();
    assert_eq!((counted.hits_total, counted.miss_cold_total), (0, 0));

    let marker = fx.marker().await;
    let (result, annotations, explain) = within
        .query_explained(&tenant_named(""), &expr, &params)
        .await
        .expect("answers");
    let got = Ran {
        result,
        annotations: annotations.as_strings(query, 0, 0),
        stages: Vec::new(),
    };
    let answered = started_since(&fx, &marker).await;
    let told_labels = told(&got);
    assert!(told_labels.contains("v1"), "{told_labels}");
    assert!(told_labels.contains("z1"), "{told_labels}");
    assert!(!told_labels.contains("z9"), "{told_labels}");
    let is_lookup = |sql: &&String| sql.contains("any(label_text) AS labels");
    assert_eq!(
        answered.iter().filter(is_lookup).count(),
        2,
        "{answered:#?}"
    );
    // Then one read for both selectors.
    assert_eq!(answered.len(), 3, "{answered:#?}");
    let notes: Vec<&str> = explain
        .stages
        .iter()
        .filter_map(|stage| stage.note.as_deref())
        .filter(|note| note.contains("label lookup"))
        .collect();
    assert_eq!(
        notes,
        [
            "ColdCache; label lookup: 1 series",
            "ColdCache; label lookup: 3 series"
        ]
    );
    let counted = cold.metrics();
    assert_eq!((counted.hits_total, counted.miss_cold_total), (0, 2));
    // The same as from a cache that holds them.
    fx.cache.refresh().await.expect("refresh");
    let warm = engine(&fx.db, &fx.cache, at_most(3)).await;
    let warm = run_as(&warm, "", query, &params).await.expect("answers");
    assert_eq!(told_labels, told(&warm));

    let over = engine(&fx.db, &cold, at_most(2)).await;
    let marker = fx.marker().await;
    let refused = run_as(&over, "", query, &params).await;
    let refused = refused.err().expect("refused");
    assert!(
        matches!(
            refused,
            ReadError::QueryTooBroad(pulsus_read::logql::TooBroadReason::InfoCardinality {
                matched: 3,
                cap: 2
            })
        ),
        "{refused:?}"
    );
    let sent = started_since(&fx, &marker).await;
    assert_eq!(sent.iter().filter(is_lookup).count(), 2, "{sent:#?}");
    assert_eq!(sent.len(), 2, "{sent:#?}");
    fx.finish().await;
}

/// **P4: past `cache_max_series` the selector answers the label cache's
/// own error for the case.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_more_series_than_the_cap_answers_over_cardinality() {
    skip_unless_live!();
    let fx = fixture(
        &pulsus_testkit::test_db("pulsus_read_it_nameless_p4"),
        false,
    )
    .await;
    let job_api = [("job", MatchOp::Eq, "api")];
    assert!(
        fx.count(&job_api) > 100,
        "{} series carry job=\"api\"",
        fx.count(&job_api)
    );
    assert!(
        fx.count(&example()) <= 100,
        "{} series match the example",
        fx.count(&example())
    );
    let capped = engine(
        &fx.db,
        &fx.cache,
        MetricsConfig {
            cache_max_series: 100,
            ..engine_config(&fx.db)
        },
    )
    .await;
    match run(&capped, r#"{job="api"}"#, &fx.range()).await {
        Err(ReadError::NamelessSelectorUnresolvable { reason }) => {
            assert!(reason.contains("OverCardinality"), "{reason}");
        }
        Err(other) => panic!("expected NamelessSelectorUnresolvable, got {other:?}"),
        Ok(_) => panic!("expected NamelessSelectorUnresolvable, got an answer"),
    }
    assert_answers(&fx, &capped, EXAMPLE, &example(), &fx.range()).await;
    fx.finish().await;
}

/// The tenants of [`p6_corpus`].
const P6_TENANTS: [&str; 2] = ["", "t2"];

/// The series ID of `p6_m{s}` (`s` < 10) or `p6_h` (`s` = 10).
fn p6_fingerprint(series: u64) -> u64 {
    960_000 + series
}

/// Issue #904 part 6: tenants `''` and `t2` each register `p6_m{job="p6",
/// grp="<s % 2>", s="<s>"}`, `s` = 0 to 9, one float a minute for 30
/// minutes ending at `t_end`, and `p6_h{job="p6", grp="0", s="h"}`, one
/// native histogram a minute over the same minutes, count `30 - k`.
fn p6_corpus(t_end: i64) -> Vec<String> {
    let mut out = Vec::new();
    for tenant in P6_TENANTS {
        let mut series: Vec<String> = (0..10u64)
            .map(|one| {
                format!(
                    "('{tenant}', toUnixTimestamp64Milli(now64(3)), 2, 'p6_m', {}, {t_end}, \
                     '{{\"grp\":\"{}\",\"job\":\"p6\",\"s\":\"{one}\"}}', 0)",
                    p6_fingerprint(one),
                    one % 2
                )
            })
            .collect();
        series.push(format!(
            "('{tenant}', toUnixTimestamp64Milli(now64(3)), 2, 'p6_h', {}, {t_end}, \
             '{{\"grp\":\"0\",\"job\":\"p6\",\"s\":\"h\"}}', 1)",
            p6_fingerprint(10)
        ));
        out.push(format!(
            "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
             unix_milli, labels, value_type) VALUES {}",
            series.join(", ")
        ));
        let (slope, base) = if tenant.is_empty() {
            (1, 0)
        } else {
            (2, 10_000)
        };
        out.push(format!(
            "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
             unix_milli, value) \
             SELECT '{tenant}', toUnixTimestamp64Milli(now64(3)), 0, 'p6_m', {} + s, \
               {t_end} - k * {MINUTE_MS}, toFloat64(100 * s + {slope} * (s + 1) * (30 - k) + {base}) \
             FROM (SELECT number AS s FROM numbers(10)) ARRAY JOIN range(30) AS k",
            p6_fingerprint(0)
        ));
        out.push(format!(
            "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, \
               hist_schema, hist_zero_threshold, hist_zero_count, hist_count, hist_sum, \
               hist_pos_span_offsets, hist_pos_span_lengths, hist_pos_bucket_deltas, hist_counter_reset_hint) \
             SELECT '{tenant}', toUnixTimestamp64Milli(now64(3)), 1, 'p6_h', {}, {t_end} - number * {MINUTE_MS}, \
               0, 0, 0, 30 - number, 2 * (30 - number), [0], [1], [toInt64(30 - number)], 0 \
             FROM numbers(30)",
            p6_fingerprint(10)
        ));
        // Addendum 4: tenant `t2` alone holds `p6_m{grp="2", s="t2only"}`,
        // with `s = 0`'s floats, so each tenant's members are its own.
        if !tenant.is_empty() {
            out.push(format!(
                "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
                 unix_milli, labels, value_type) VALUES ('{tenant}', toUnixTimestamp64Milli(now64(3)), \
                 2, 'p6_m', {}, {t_end}, '{{\"grp\":\"2\",\"job\":\"p6\",\"s\":\"t2only\"}}', 0)",
                p6_fingerprint(11)
            ));
            out.push(format!(
                "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
                 unix_milli, value) \
                 SELECT '{tenant}', toUnixTimestamp64Milli(now64(3)), 0, 'p6_m', {}, \
                   {t_end} - k * {MINUTE_MS}, toFloat64({slope} * (30 - k) + {base}) \
                 FROM (SELECT arrayJoin(range(30)) AS k)",
                p6_fingerprint(11)
            ));
        }
    }
    // A writer registers a series in every hour it has samples in: the first
    // sample's hour may be the one before `t_end`'s.
    let first = t_end - 29 * MINUTE_MS;
    let registered: Vec<String> = out
        .iter()
        .filter(|sql| sql.contains("labels, value_type"))
        .map(|sql| sql.replace(&t_end.to_string(), &first.to_string()))
        .collect();
    out.extend(registered);
    out
}

/// `p6_m{series}`'s value `step` minutes before the anchor, in `tenant`.
fn p6_value(tenant: &str, series: u64, step: i64) -> f64 {
    let (series, step) = (series as f64, step as f64);
    if tenant.is_empty() {
        100.0 * series + (series + 1.0) * (30.0 - step)
    } else {
        100.0 * series + 2.0 * (series + 1.0) * (30.0 - step) + 10_000.0
    }
}

/// The fixture over [`p6_corpus`]; `series` is empty.
async fn p6_fixture(db: &str) -> Fixture {
    let db = db.to_string();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let admin = ChClient::new(test_config(&db)).await.expect("connect");
    let t_end = (chrono::Utc::now().timestamp_millis() / MINUTE_MS) * MINUTE_MS;
    for sql in p6_corpus(t_end) {
        exec(&admin, &sql).await;
    }
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    let pushed = engine(&db, &cache, engine_config(&db)).await;
    let unpushed = engine(&db, &cache, engine_config(&db)).await.without_push();
    Fixture {
        admin,
        bootstrap,
        db,
        cache,
        pushed,
        unpushed,
        t_end,
        series: Vec::new(),
    }
}

/// A float answer: series labels (sorted) to their points.
type Floats = BTreeMap<Vec<(String, String)>, Vec<(i64, f64)>>;

/// `outcome` as [`Floats`]; an instant result's points carry `at`.
fn floats(outcome: &QueryResult, at: i64) -> Floats {
    match outcome {
        QueryResult::Vector(v) => v
            .iter()
            .map(|s| (sorted(&s.labels), vec![(at, s.value)]))
            .collect(),
        QueryResult::Matrix(m) => m
            .iter()
            .map(|s| (sorted(&s.labels), s.points.clone()))
            .collect(),
        other => panic!("unexpected result shape: {other:?}"),
    }
}

/// One series' labels from `pairs`.
fn labels_of(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    sorted(
        &pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<Vec<_>>(),
    )
}

/// The groups of `p6_m` by `grp`: the even and the odd `s`.
fn p6_grp(group: u64) -> impl Iterator<Item = u64> {
    (0..10u64).filter(move |s| s % 2 == group)
}

/// L1's expected answer of `query` in `tenant` at each step `step` minutes
/// before the anchor.
fn p6_expected(query: &str, tenant: &str, ks: &[(i64, i64)]) -> Floats {
    let mut out = Floats::new();
    for &(at, step) in ks {
        let values: Vec<(Vec<(String, String)>, f64)> = match query {
            "count_by_s" => (0..10u64)
                .map(|s| s.to_string())
                .chain(["h".to_string()])
                .map(|s| (labels_of(&[("s", &s)]), 1.0))
                .collect(),
            // The histogram-only group has no float, so no value.
            "max_by_s" => (0..10u64)
                .map(|series| {
                    (
                        labels_of(&[("s", &series.to_string())]),
                        p6_value(tenant, series, step),
                    )
                })
                .collect(),
            "count_by_grp" => vec![
                (labels_of(&[("grp", "0")]), 6.0),
                (labels_of(&[("grp", "1")]), 5.0),
            ],
            "max_by_grp" | "min_by_grp" => [0u64, 1]
                .iter()
                .map(|&group| {
                    let vs = p6_grp(group).map(|s| p6_value(tenant, s, step));
                    let value = if query == "max_by_grp" {
                        vs.fold(f64::MIN, f64::max)
                    } else {
                        vs.fold(f64::MAX, f64::min)
                    };
                    (labels_of(&[("grp", &group.to_string())]), value)
                })
                .collect(),
            "count_by_name" => vec![
                (labels_of(&[("__name__", "p6_h")]), 1.0),
                (labels_of(&[("__name__", "p6_m")]), 10.0),
            ],
            "count_without_s" => vec![
                (labels_of(&[("grp", "0"), ("job", "p6")]), 6.0),
                (labels_of(&[("grp", "1"), ("job", "p6")]), 5.0),
            ],
            "group" => vec![(Vec::new(), 1.0)],
            "rate_by_grp" => [0u64, 1]
                .iter()
                .map(|&grp| {
                    let per_s: f64 = p6_grp(grp).map(|s| (s + 1) as f64 / 60.0).sum();
                    let scale = if tenant.is_empty() { 1.0 } else { 2.0 };
                    (labels_of(&[("grp", &grp.to_string())]), per_s * scale)
                })
                .collect(),
            other => panic!("{other}"),
        };
        // Addendum 4: `t2`'s own series, `p6_m{grp="2", s="t2only"}`,
        // valued as `s = 0`; the rate's `s=~"[0-9]"` leaves it out.
        let mut values = values;
        if !tenant.is_empty() {
            let own = p6_value(tenant, 0, step);
            match query {
                "count_by_s" => values.push((labels_of(&[("s", "t2only")]), 1.0)),
                "max_by_s" => values.push((labels_of(&[("s", "t2only")]), own)),
                "count_by_grp" => values.push((labels_of(&[("grp", "2")]), 1.0)),
                "max_by_grp" | "min_by_grp" => values.push((labels_of(&[("grp", "2")]), own)),
                "count_by_name" => {
                    for (labels, value) in &mut values {
                        if labels == &labels_of(&[("__name__", "p6_m")]) {
                            *value += 1.0;
                        }
                    }
                }
                "count_without_s" => values.push((labels_of(&[("grp", "2"), ("job", "p6")]), 1.0)),
                _ => {}
            }
        }
        for (labels, value) in values {
            out.entry(labels).or_default().push((at, value));
        }
    }
    out
}

/// `(step time, minutes before the anchor)` of each step of `params`.
fn p6_steps(fx: &Fixture, params: &MetricQueryParams) -> Vec<(i64, i64)> {
    fx.steps(params)
        .into_iter()
        .map(|t| (t, (fx.t_end - t) / MINUTE_MS))
        .collect()
}

/// The tenant named `name`, as a request's header builds it.
fn tenant_named(name: &str) -> pulsus_model::Tenant {
    if name.is_empty() {
        return no_tenant();
    }
    let header = http::HeaderValue::from_str(name).expect("a header value");
    pulsus_model::Tenant::from_header(Some(&header), false).expect("a valid tenant")
}

/// **P5 (issue #904 part 6): the pushed aggregates over a name-less
/// selector are two statements each, its lookup and the fold**, in each
/// tenant, and answer as the evaluator does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p5_pushed_aggregates_over_a_name_less_selector() {
    skip_unless_live!();
    let fx = p6_fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p5")).await;
    let cases = [
        ("count_by_grp", r#"count by (grp) ({job="p6"})"#),
        ("max_by_grp", r#"max by (grp) ({job="p6"})"#),
        ("min_by_grp", r#"min by (grp) ({job="p6"})"#),
        ("count_by_name", r#"count by (__name__) ({job="p6"})"#),
        ("count_without_s", r#"count without (s) ({job="p6"})"#),
        ("group", r#"group({job="p6"})"#),
        // Addendum 1, F2: one series per group, on the runs route.
        ("count_by_s", r#"count by (s) ({job="p6"})"#),
        ("max_by_s", r#"max by (s) ({job="p6"})"#),
        (
            "rate_by_grp",
            r#"sum by (grp) (rate({job="p6", s=~"[0-9]"}[5m]))"#,
        ),
    ];
    for tenant in P6_TENANTS {
        for (case, query) in cases {
            for params in [fx.range(), fx.instant()] {
                let what = format!("tenant {tenant:?}, {query} at step {}", params.step_ms);
                let marker = fx.marker().await;
                let on = run_as(&fx.pushed, tenant, query, &params)
                    .await
                    .unwrap_or_else(|e| panic!("{what}: {e:?}"));
                let statements = fx.statements_since(&marker).await;
                let off = run_as(&fx.unpushed, tenant, query, &params)
                    .await
                    .unwrap_or_else(|e| panic!("{what}: {e:?}"));
                let queries: Vec<&str> = statements.iter().map(|s| s.query.as_str()).collect();
                // The series are looked up first, then folded.
                assert_eq!(statements.len(), 2, "{what}: {queries:#?}");
                assert!(
                    statements[0].query.contains("\nLIMIT 50001\n")
                        && statements[1].query.contains(" AS grouped"),
                    "{what}: {queries:#?}"
                );
                assert_eq!(
                    canonical_ordered(&on.result),
                    canonical_ordered(&off.result),
                    "{what}: the push on and off differ"
                );
                assert_eq!(on.annotations, off.annotations, "{what}");
                let got = floats(&on.result, params.start_ms);
                let want = p6_expected(case, tenant, &p6_steps(&fx, &params));
                assert_eq!(
                    got.keys().collect::<Vec<_>>(),
                    want.keys().collect::<Vec<_>>(),
                    "{what}"
                );
                for (labels, points) in &want {
                    let have = &got[labels];
                    assert_eq!(have.len(), points.len(), "{what}: {labels:?}");
                    for ((got_at, got_value), (wt, wv)) in have.iter().zip(points) {
                        assert_eq!(got_at, wt, "{what}: {labels:?}");
                        if case == "rate_by_grp" {
                            assert!(
                                ((got_value - wv) / wv).abs() <= 1e-9,
                                "{what}: {labels:?} at {got_at}: {got_value} against {wv}"
                            );
                        } else {
                            assert_eq!(
                                got_value.to_bits(),
                                wv.to_bits(),
                                "{what}: {labels:?} at {got_at}"
                            );
                        }
                    }
                }
                // Addendum 4: `grp="2"` is `t2`'s alone.
                let grp2 = got
                    .keys()
                    .filter(|l| l.contains(&("grp".to_string(), "2".to_string())))
                    .count();
                if tenant.is_empty() {
                    assert_eq!(grp2, 0, "{what}: another tenant's member");
                } else if case == "count_by_grp" {
                    assert_eq!(grp2, 1, "{what}");
                    assert_eq!(got[&labels_of(&[("grp", "2")])][0].1, 1.0, "{what}");
                }
                if let Some(op) = case
                    .strip_suffix("_by_grp")
                    .filter(|op| *op != "count" && *op != "rate")
                {
                    let info = format!("PromQL info: ignored histogram in {op} aggregation");
                    assert!(
                        on.annotations.1.iter().any(|i| i.starts_with(&info)),
                        "{what}: {:?}",
                        on.annotations
                    );
                }
            }
        }
    }
    // Review r2, finding 3: at a series cap of 11, tenant `''`'s 11
    // members answer, and `t2`'s 12 (its own `t2only` included) refuse.
    // Either tenant's members resolved from the other's changes the result.
    let capped = engine(
        &fx.db,
        &fx.cache,
        MetricsConfig {
            cache_max_series: 11,
            ..engine_config(&fx.db)
        },
    )
    .await;
    let query = r#"count by (grp) ({job="p6"})"#;
    for params in [fx.range(), fx.instant()] {
        run_as(&capped, "", query, &params)
            .await
            .unwrap_or_else(|e| panic!("tenant '' at cap 11: {e:?}"));
        match run_as(&capped, "t2", query, &params).await {
            Err(ReadError::NamelessSelectorUnresolvable { reason }) => assert!(
                reason.contains("OverCardinality { matched: 12, cap: 11 }"),
                "{reason}"
            ),
            Err(other) => panic!("t2 at cap 11: {other:?}"),
            Ok(_) => panic!("t2 at cap 11: answered"),
        }
    }
    fx.finish().await;
}

/// The statements started in `db` since `marker`, refused or not.
async fn started_since(fx: &Fixture, marker: &str) -> Vec<String> {
    let sql = format!(
        "SELECT query AS s FROM system.query_log \
         WHERE current_database = '{}' AND type = 'QueryStart' AND query_kind = 'Select' \
           AND query_start_time_microseconds >= toDateTime64('{marker}', 6) \
           AND query NOT LIKE '%system.query_log%' AND query NOT LIKE '%now64(6)%' \
         ORDER BY query_start_time_microseconds",
        fx.db
    );
    let mut previous: Option<usize> = None;
    loop {
        exec(&fx.admin, "SYSTEM FLUSH LOGS").await;
        let got = strings(&fx.admin, &sql).await;
        if previous == Some(got.len()) {
            return got;
        }
        previous = Some(got.len());
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// **P5b (issue #904 part 6): past the cap, each pushed aggregate answers
/// `OverCardinality` from its one statement**, not the sample cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p6b_pushed_aggregates_over_the_cap() {
    skip_unless_live!();
    let fx = p6_fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p6b")).await;
    let capped = engine(
        &fx.db,
        &fx.cache,
        MetricsConfig {
            cache_max_series: 5,
            max_samples: 1,
            ..engine_config(&fx.db)
        },
    )
    .await;
    // The lookup refuses, so no aggregate is sent.
    for (query, params) in [
        (r#"count by (grp) ({job="p6"})"#, fx.range()),
        (r#"count by (s) ({job="p6"})"#, fx.instant()),
        (r#"sum(rate({job="p6", s=~"[0-9]"}[5m]))"#, fx.instant()),
    ] {
        let marker = fx.marker().await;
        match run(&capped, query, &params).await {
            Err(ReadError::NamelessSelectorUnresolvable { reason }) => assert!(
                reason.contains("OverCardinality { matched: 6, cap: 5 }"),
                "{query}: {reason}"
            ),
            Err(other) => panic!("{query}: expected OverCardinality, got {other:?}"),
            Ok(_) => panic!("{query}: expected OverCardinality, got an answer"),
        }
        let statements = started_since(&fx, &marker).await;
        assert_eq!(statements.len(), 1, "{query}: {statements:#?}");
        assert!(
            statements[0].contains("\nLIMIT 6\n") && statements[0].contains("AS key"),
            "{query}: {statements:#?}"
        );
    }
    fx.finish().await;
}

/// **P5c (issue #904 part 6): the rows charged are today's**: a pushed
/// node is charged its runs, one unit a run, whatever its series per
/// group (issue #989 step P4a-2: no node is declined for few series a
/// group). Each answers at its count and refuses one below, in two
/// statements; a declined node's charge equals the unpushed read's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p6c_charges_are_todays() {
    skip_unless_live!();
    let fx = p6_fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p6c")).await;
    let end_ms = fx.t_end;
    // The float and histogram rows of `fps`, tenant `''`, in `(lo, t]`.
    let admin = &fx.admin;
    let rows_in = |fps: Vec<u64>, lo: i64| async move {
        let list = fps
            .iter()
            .map(|f| f.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT toString(ifNull((SELECT count() FROM metric_samples WHERE org_id = '' \
               AND fingerprint IN ({list}) AND unix_milli > {lo} AND unix_milli <= {end_ms}), 0) \
             + ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' \
               AND fingerprint IN ({list}) AND unix_milli > {lo} AND unix_milli <= {end_ms}), 0)) AS s"
        );
        strings(admin, &sql).await[0]
            .parse::<u64>()
            .expect("a count")
    };
    let every: Vec<u64> = (0..=10).map(p6_fingerprint).collect();
    let range = MetricQueryParams {
        start_ms: end_ms - 30 * MINUTE_MS,
        end_ms,
        step_ms: MINUTE_MS,
        peer_view: None,
    };
    let row_count = rows_in(every, end_ms - 5 * MINUTE_MS).await;
    assert_eq!(row_count, 55, "the instant's raw rows");
    for (query, params, answers, series, declined) in [
        (r#"count by (s) ({job="p6"})"#, fx.instant(), 11, 11, false),
        (r#"count by (s) ({job="p6"})"#, range.clone(), 11, 11, false),
        (r#"count by (grp) ({job="p6"})"#, fx.instant(), 2, 2, false),
        (
            r#"sum by (grp) (rate({job="p6", s=~"[0-9]"}[5m]))"#,
            fx.instant(),
            2,
            2,
            false,
        ),
        (r#"count({job="p6",s="5"})"#, fx.instant(), 1, 1, false),
    ] {
        for cap in [answers, answers - 1] {
            // A declined node is charged as the unpushed read is; a pushed
            // one its runs, which the unpushed read does not have.
            let pushes: &[bool] = if declined { &[true, false] } else { &[true] };
            for &push in pushes {
                let what = format!("{query} at step {}, cap {cap}, push {push}", params.step_ms);
                let capped = engine(
                    &fx.db,
                    &fx.cache,
                    MetricsConfig {
                        max_samples: cap,
                        ..engine_config(&fx.db)
                    },
                )
                .await;
                let capped = if push { capped } else { capped.without_push() };
                let marker = fx.marker().await;
                let got = run(&capped, query, &params).await;
                if cap == answers {
                    let got = got.unwrap_or_else(|e| panic!("{what}: {e:?}"));
                    assert_eq!(floats(&got.result, end_ms).len(), series, "{what}");
                } else {
                    match got {
                        Err(e) => assert!(
                            format!("{e:?}").contains(&format!("MetricSamples {{ cap: {cap} }}")),
                            "{what}: {e:?}"
                        ),
                        Ok(_) => panic!("{what}: answered"),
                    }
                }
                if push {
                    let statements = started_since(&fx, &marker).await;
                    assert_eq!(statements.len(), 2, "{what}: {statements:#?}");
                }
            }
        }
    }
    // Review r3: a run spans many points. `count by (grp)` is constant in
    // each of its two groups (6 and 5) over the range's 30 steps with data,
    // so the node is two runs: admitted at a sample cap of 2, refused at 1,
    // however many points the runs cover.
    let query = r#"count by (grp) ({job="p6"})"#;
    let all = run(&fx.pushed, query, &range)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    let points = floats(&all.result, end_ms);
    assert_eq!(points.len(), 2, "{query}: two groups");
    assert!(
        points.values().all(|p| p.len() == 30),
        "{query}: 30 steps each: {points:?}"
    );
    for (cap, admitted) in [(2u64, true), (1, false)] {
        let capped = engine(
            &fx.db,
            &fx.cache,
            MetricsConfig {
                max_samples: cap,
                ..engine_config(&fx.db)
            },
        )
        .await;
        let marker = fx.marker().await;
        let got = run(&capped, query, &range).await;
        if admitted {
            let got = got.unwrap_or_else(|e| panic!("{query} at {cap}: {e:?}"));
            assert_eq!(
                canonical_ordered(&got.result),
                canonical_ordered(&all.result),
                "{query} at {cap}"
            );
        } else {
            match got {
                Err(e) => assert!(
                    format!("{e:?}").contains("MetricSamples { cap: 1 }"),
                    "{query} at {cap}: {e:?}"
                ),
                Ok(_) => panic!("{query} at {cap}: answered"),
            }
        }
        let statements = started_since(&fx, &marker).await;
        // The lookup, then the fold.
        assert_eq!(statements.len(), 2, "{query} at {cap}: {statements:#?}");
    }

    // Review r2, note 1: over a range, a pushed node of multi-series groups
    // is charged one unit a run; `max` changes every step, so each point is
    // a run of its own.
    let query = r#"max by (grp) ({job="p6"})"#;
    let all = run(&fx.pushed, query, &range)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    let runs: usize = floats(&all.result, end_ms).values().map(Vec::len).sum();
    assert!(runs > 2, "{runs} runs");
    for cap in [runs as u64, runs as u64 - 1] {
        let capped = engine(
            &fx.db,
            &fx.cache,
            MetricsConfig {
                max_samples: cap,
                ..engine_config(&fx.db)
            },
        )
        .await;
        let marker = fx.marker().await;
        let got = run(&capped, query, &range).await;
        if cap == runs as u64 {
            let got = got.unwrap_or_else(|e| panic!("{query} at {cap}: {e:?}"));
            assert_eq!(
                canonical_ordered(&got.result),
                canonical_ordered(&all.result),
                "{query} at {cap}"
            );
        } else {
            match got {
                Err(e) => assert!(
                    format!("{e:?}").contains(&format!("MetricSamples {{ cap: {cap} }}")),
                    "{query} at {cap}: {e:?}"
                ),
                Ok(_) => panic!("{query} at {cap}: answered"),
            }
        }
        let statements = started_since(&fx, &marker).await;
        // The lookup, then the fold.
        assert_eq!(statements.len(), 2, "{query} at {cap}: {statements:#?}");
    }
    fx.finish().await;
}

/// **P11 (issue #904 part 6, addendum 2): an instant run ends at a stale
/// marker.** `p6_m{s="8"}` (`grp="0"`) takes a stale marker 30 s after its
/// sample at one minute before the anchor; the instant 15 s before the
/// anchor then finds the marker as that series' last sample, and drops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p11_an_instant_run_ends_at_a_stale_marker() {
    skip_unless_live!();
    let fx = p6_fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p11")).await;
    exec(
        &fx.admin,
        &format!(
            "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
             unix_milli, value) VALUES ('', toUnixTimestamp64Milli(now64(3)), 0, 'p6_m', {}, {}, \
             reinterpretAsFloat64(toUInt64(9218868437227405314)))",
            p6_fingerprint(8),
            fx.t_end - 30_000
        ),
    )
    .await;
    let at = fx.t_end - 15_000;
    let params = MetricQueryParams {
        start_ms: at,
        end_ms: at,
        step_ms: 0,
        peer_view: None,
    };
    for query in [
        r#"count by (grp) ({job="p6"})"#,
        r#"max by (grp) ({job="p6"})"#,
    ] {
        let marker = fx.marker().await;
        let on = run(&fx.pushed, query, &params)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        let statements = fx.statements_since(&marker).await;
        let off = run(&fx.unpushed, query, &params)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        assert_eq!(statements.len(), 2, "{query}");
        assert_eq!(
            canonical_ordered(&on.result),
            canonical_ordered(&off.result),
            "{query}: the push on and off differ"
        );
        let got = floats(&on.result, at);
        let grp0 = &got[&labels_of(&[("grp", "0")])][0].1;
        if query.starts_with("count") {
            let want = p6_expected("count_by_grp", "", &[(at, 1)]);
            let want0 = want[&labels_of(&[("grp", "0")])][0].1;
            assert_eq!(*grp0, want0 - 1.0, "{query}");
        } else {
            // `s="8"` is gone: the group's largest is `s="6"`'s.
            assert_eq!(grp0.to_bits(), p6_value("", 6, 1).to_bits(), "{query}");
        }
    }
    fx.finish().await;
}

/// **P6: a selector with a `__name__` matcher keeps the label cache.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p6_a_name_matcher_keeps_the_label_cache() {
    skip_unless_live!();
    let fx = fixture(
        &pulsus_testkit::test_db("pulsus_read_it_nameless_p6"),
        false,
    )
    .await;
    let query = r#"{__name__=~"m_1.*", job="api"}"#;
    let marker = fx.marker().await;
    let got = run(&fx.pushed, query, &fx.range())
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    let statements = fx.statements_since(&marker).await;
    let queries: Vec<&str> = statements.iter().map(|s| s.query.as_str()).collect();
    assert!(
        !statements.iter().any(reads_label_index),
        "a statement read the label index: {queries:#?}"
    );
    let want: Answer = fx
        .expected(&[("job", MatchOp::Eq, "api")], &fx.range())
        .into_iter()
        .filter(|(labels, _)| labels.contains(&("__name__".to_string(), "m_1".to_string())))
        .collect();
    assert!(!want.is_empty());
    assert_eq!(answer(&got.result, fx.t_end - RANGE_MS), want);
    fx.finish().await;
}

/// **P7: 20,000 series of one name-less selector, more than a literal ID
/// list can carry.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p7_twenty_thousand_series_answer() {
    skip_unless_live!();
    let fx = fixture(&pulsus_testkit::test_db("pulsus_read_it_nameless_p7"), true).await;
    let raised = engine(
        &fx.db,
        &fx.cache,
        MetricsConfig {
            max_cache_scan: 100_000_000,
            ..engine_config(&fx.db)
        },
    )
    .await;
    let got = run(&raised, r#"{job="big"}"#, &fx.instant())
        .await
        .unwrap_or_else(|e| panic!("{{job=\"big\"}}: {e:?}"));
    let got = answer(&got.result, fx.t_end);
    assert_eq!(got.len(), 20_000);
    assert_eq!(
        got,
        fx.expected(&[("job", MatchOp::Eq, "big")], &fx.instant())
    );
    fx.finish().await;
}

/// **P8, P9 and P10: a histogram-only series, a sample inside the lookback
/// before the range, and the pushed rate's histogram fallback.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p8_p9_p10_histograms_the_lookback_and_the_fallback() {
    skip_unless_live!();
    let fx = fixture(
        &pulsus_testkit::test_db("pulsus_read_it_nameless_p8"),
        false,
    )
    .await;

    // P8: the histogram-only series, at every step.
    let hist = [("job", MatchOp::Eq, "hist")];
    for params in [fx.range(), fx.instant()] {
        assert_answers(&fx, &fx.pushed, r#"{job="hist"}"#, &hist, &params).await;
    }
    assert_eq!(
        fx.expected(&hist, &fx.range())
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        16,
        "the expectation covers every step"
    );

    // P9: the sample two minutes before the range start, at three steps.
    let edge = [("job", MatchOp::Eq, "edge")];
    let want = fx.expected(&edge, &fx.range());
    let start = fx.t_end - RANGE_MS;
    assert_eq!(
        want.values()
            .next()
            .map(|pts| pts.iter().map(|(t, _)| *t).collect::<Vec<_>>()),
        Some(vec![start, start + MINUTE_MS, start + 2 * MINUTE_MS]),
        "the expectation"
    );
    assert_answers(&fx, &fx.pushed, r#"{job="edge"}"#, &edge, &fx.range()).await;

    // P10: the pushed rate declines on the histogram samples and the
    // fallback reads them.
    let query = r#"sum(rate({job="hist"}[5m]))"#;
    let on = run(&fx.pushed, query, &fx.range())
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    let off = run(&fx.unpushed, query, &fx.range())
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    assert!(
        on.stages
            .iter()
            .any(|(name, sql)| name == "pushed_aggregate" && sql.contains("HistogramSamples")),
        "{:#?}",
        on.stages
    );
    assert_eq!(canonical(&on.result), canonical(&off.result));
    match &on.result {
        QueryResult::MatrixHist(matrix) => {
            assert_eq!(matrix.len(), 1, "{matrix:?}");
            assert!(!matrix[0].points.is_empty());
            assert!(
                matrix[0]
                    .points
                    .iter()
                    .all(|(_, v)| matches!(v, HistOrFloat::Hist(_))),
                "{matrix:?}"
            );
        }
        other => panic!("expected a histogram rate, got {other:?}"),
    }
    fx.finish().await;
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
