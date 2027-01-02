//! Issue #873: `compare(<input>, <selection>)` over metrics.
//!
//! The fixture stands on the 2-shard cluster, a series' samples on the shard
//! its ID hashes to and its 60 s level built by that shard. Each case has
//! metrics of its own, so one database holds them all. A second database has
//! one shard's level complete to minute 165 of three hours and the other's to
//! minute 170.
//!
//! Counters rise evenly with a sample every 15 s, so that a rate is the number
//! of the fixture. The answers are typed in, as fractions of those numbers and
//! in the order they are sent: no test sorts an instant answer. Gated behind
//! `PULSUS_TEST_CLICKHOUSE=1` with the 2-shard fixture:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_promql_compare
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::Tenant;
use pulsus_promql::parser::parse;
use pulsus_read::metrics::rollup::{LevelSlot, refresh_levels};
use pulsus_read::{
    LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine, QueryResult,
    ReadError,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init_on_nodes;
use query_log_wait::settle_query_log;

const CLUSTER_NAME: &str = "pulsus_test_cluster";
const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;
const SCRAPE: i64 = 15_000;

/// How far an answer may be from its typed fraction: the database adds the
/// values of a step in no fixed order.
const NEAR: f64 = 1e-9;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up \
                 (see crates/pulsus-read/tests/live_promql_compare.rs)"
            );
            return;
        }
    };
}

// ------------------------------------------------------------- the series

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// The number is how much it rises a second.
    Counter,
    Gauge,
    Histogram,
}

/// One series: what it is from each minute of the fixture on.
#[derive(Debug, Clone)]
struct Made {
    org: &'static str,
    metric: String,
    labels: Vec<(String, String)>,
    kind: Kind,
    parts: Vec<(i64, f64)>,
    /// How long after minute 0 its last sample is, where that is before the
    /// fixture's end, in milliseconds.
    until_ms: Option<i64>,
}

/// A series of the metric `metric`; `labels` are written `a=b c=d`.
fn series(kind: Kind, metric: &str, labels: &str, parts: &[(i64, f64)]) -> Made {
    let pairs = labels.split_whitespace().map(|pair| {
        let (name, value) = pair.split_once('=').expect("name=value");
        (name.to_string(), value.to_string())
    });
    Made {
        org: "",
        metric: metric.to_string(),
        labels: pairs.collect(),
        kind,
        parts: parts.to_vec(),
        until_ms: None,
    }
}

fn counter(metric: &str, labels: &str, rate: f64) -> Made {
    series(Kind::Counter, metric, labels, &[(0, rate)])
}

fn gauge(metric: &str, labels: &str, value: f64) -> Made {
    series(Kind::Gauge, metric, labels, &[(0, value)])
}

fn histogram(metric: &str, labels: &str) -> Made {
    series(Kind::Histogram, metric, labels, &[])
}

/// The six series of the case list, under `metric`: what each of pods a, b
/// and c fails a second.
fn requests(metric: &str, failing: [f64; 3]) -> Vec<Made> {
    vec![
        counter(metric, "pod=a zone=z1 status=200", 400.),
        counter(metric, "pod=b zone=z1 status=200", 300.),
        counter(metric, "pod=c zone=z2 status=200", 300.),
        counter(metric, "pod=a zone=z1 status=500", failing[0]),
        counter(metric, "pod=b zone=z1 status=500", failing[1]),
        counter(metric, "pod=c zone=z2 status=500", failing[2]),
    ]
}

/// The 10,001 series of M10. They take three times as long to land and to
/// build as all the others, so only the test that asks it has them.
fn wide_series() -> Vec<Made> {
    let ok = (0..10_000).map(|pod| counter("wide", &format!("pod=p{pod} status=200"), 1.));
    ok.chain([counter("wide", "pod=p7 status=500", 1.)])
        .collect()
}

/// Every case's series but M10's, over the hour before the fixture's end.
fn case_series() -> Vec<Made> {
    let mut made = requests("requests", [0.5, 0.5, 9.]);
    // A second tenant, in which pod a fails as often as pod c does here.
    made.extend(
        requests("requests", [9., 0.5, 0.5])
            .into_iter()
            .map(|one| Made {
                org: "other",
                ..one
            }),
    );
    for (pod, node, gib) in [
        ("a", "n1", 9.),
        ("b", "n1", 12.),
        ("c", "n2", 3.),
        ("d", "n2", 4.),
        ("e", "n1", 2.),
    ] {
        made.push(gauge("memory_gib", &format!("pod={pod} node={node}"), gib));
    }
    for target in 0..20 {
        let rack = match target {
            0..4 => "r7",
            4..12 => "r8",
            _ => "r9",
        };
        let down = matches!(target, 0 | 1 | 2 | 7);
        made.push(gauge(
            "up",
            &format!("instance=i{target} rack={rack}"),
            if down { 0. } else { 1. },
        ));
    }
    for (metric, labels, rate) in [
        ("a8", "pod=p1 zone=z1", 4.),
        ("a8", "pod=p2 zone=z2", 6.),
        ("b8", "pod=p1 zone=z1", 4.),
        ("b8", "pod=p3 zone=z2", 5.),
        ("b8h", "pod=p1 zone=z1", 4.),
    ] {
        made.push(counter(metric, labels, rate));
        made.push(gauge(&format!("{metric}_gauge"), labels, rate));
    }
    made.push(histogram("b8h", "pod=p3 zone=z2"));
    made.push(histogram("b8h_gauge", "pod=p3 zone=z2"));
    let mut canary = requests("canary", [0.5, 0.5, 9.]);
    canary[5]
        .labels
        .push(("canary".to_string(), "true".to_string()));
    made.extend(canary);
    let mut moving = requests("moving", [0.5, 0.5, 9.]);
    moving[5].parts = vec![(0, 1.), (40, 9.)];
    made.extend(moving);
    made.extend([
        gauge("m", "pod=a zone=z1", 3.),
        gauge("m", "pod=b zone=z2", 1.),
        histogram("m", "pod=c zone=z2"),
        gauge("below", "pod=a side=in", 2.),
        gauge("below", "pod=b side=in", -1.),
        gauge("below", "pod=c side=out", 5.),
        gauge("endless", "pod=a side=in", f64::INFINITY),
        gauge("endless", "pod=b side=out", 2.),
        gauge("dips", "pod=a side=in", 2.),
        series(
            Kind::Gauge,
            "dips",
            "pod=b side=in",
            &[(0, 1.), (46, -1.), (54, 1.)],
        ),
        gauge("dips", "pod=c side=out", 5.),
    ]);
    for number in 0..10 {
        let fields: String = (0..11)
            .map(|field| format!(" f{field:02}=v{number}"))
            .collect();
        made.push(gauge("hundred", &format!("level=error{fields}"), 1.));
    }
    made.push(gauge("hundred", "level=info", 1.));
    for number in 0..50 {
        let labels = format!("zone=z1 instance=i{number:02} node=n{number:02} pod=p{number:02}");
        made.push(gauge("three", &labels, 1.));
    }
    made.push(gauge("three", "zone=z2", 1.));
    for (pod, zone, running, waiting) in [
        ("a", "z1", 3., 9.),
        ("b", "z1", 4., 1.),
        ("c", "z2", 4., 1.),
    ] {
        let labels = format!("job=api pod={pod} zone={zone}");
        made.push(gauge("requests_running", &labels, running));
        made.push(gauge("requests_waiting", &labels, waiting));
    }
    made.extend([
        counter("a25", "pod=p1 zone=z1", 4.),
        counter("a25", "pod=p2 zone=z2", 6.),
        gauge("b25", "pod=p1 zone=z1", 4.),
        histogram("b25", "pod=p2 zone=z2"),
        counter("h25", "pod=p1 zone=z1", 4.),
        histogram("h25", "pod=p2 zone=z2"),
        gauge("alone", "pod=p1 zone=z1", 4.),
        // Over three samples its average is just above 0.1 in the database.
        gauge("tenth", "pod=p1 zone=z1", 0.1),
        gauge("tenth", "pod=p2 zone=z2", 0.),
    ]);
    made.extend(added_up());
    made
}

/// What the cases of aggregations read.
fn added_up() -> Vec<Made> {
    let mut made = Vec::new();
    for (labels, rate) in [
        ("route=/pay zone=z1 pod=a", 120.),
        ("route=/pay zone=z1 pod=b", 80.),
        ("route=/pay zone=z2 pod=c", 90.),
        ("route=/cart zone=z1 pod=a", 60.),
        ("route=/cart zone=z2 pod=c", 50.),
    ] {
        made.push(counter("routed", labels, rate));
    }
    // The same groups from other series, and one more before them all.
    for (labels, rate) in [
        ("zone=z2 route=/cart pod=x", 10.),
        ("zone=z9 route=/about pod=x", 500.),
        ("zone=z1 route=/pay pod=x", 200.),
        ("zone=z2 route=/pay pod=y", 20.),
        ("zone=z1 route=/cart pod=y", 10.),
    ] {
        made.push(counter("routed_other", labels, rate));
    }
    for (labels, used) in [
        ("service=a zone=z1", 90.),
        ("service=b zone=z1", 20.),
        ("service=b zone=z2", 30.),
    ] {
        made.push(gauge("used", labels, used));
        made.push(gauge("capacity", labels, 100.));
    }
    for (pod, service, zone) in [
        (1, "a", "z1"),
        (2, "a", "z1"),
        (3, "a", "z1"),
        (4, "b", "z1"),
        (5, "b", "z2"),
    ] {
        let labels = format!("service={service} zone={zone} pod=p{pod}");
        made.push(gauge("counted", &labels, 1.));
    }
    made.push(histogram("counted", "service=b zone=z2 pod=p6"));
    for (pod, zone, work) in [("p1", "z1", 5.), ("p2", "z2", 1.), ("p3", "z2", 2.)] {
        made.push(gauge("work", &format!("pod={pod}"), work));
        made.push(gauge("place", &format!("pod={pod} zone={zone}"), 1.));
    }
    // From minute 45 pods a and b change places.
    for (pod, before, after) in [("a", 1., 9.), ("b", 9., 1.)] {
        let parts = [(0, before), (45, after)];
        made.push(series(
            Kind::Gauge,
            "changing",
            &format!("pod={pod}"),
            &parts,
        ));
    }
    for (pod, over, under) in [("p1", 6., 2.), ("p2", 2., 2.)] {
        made.push(gauge("over", &format!("pod={pod}"), over));
        made.push(gauge("under", &format!("pod={pod}"), under));
    }
    // Two ratios over four metrics, others for the second tenant.
    for (org, first, second) in [
        ("", [6., 2., 2.], [8., 8., 2.]),
        ("other", [2., 6., 2.], [2., 8., 8.]),
    ] {
        for (at, pod) in ["p1", "p2", "p3"].into_iter().enumerate() {
            for (metric, value) in [
                ("ratio_a", first[at] * 2.),
                ("ratio_b", 2.),
                ("ratio_c", second[at] * 2.),
                ("ratio_d", 2.),
            ] {
                let one = gauge(metric, &format!("pod={pod}"), value);
                made.push(Made { org, ..one });
            }
        }
    }
    made.extend(matched_wrong(&[
        ("wrong_at_57", &[(0, 0.), (57, 1.)]),
        ("wrong_at_54", &[(0, 0.), (54, 1.)]),
    ]));
    made.extend([
        gauge("one_pod", "pod=p3", 4.),
        gauge("mixed", "pod=p1", 4.),
        histogram("mixed", "pod=p2"),
        gauge("copied", "pod=p1 node=n1", 1.),
        gauge("copied", "pod=p1 node=n2", 0.),
    ]);
    // Labels that arithmetic takes off its result, as a sender can put them.
    for (pod, first) in [("p1", 6.), ("p2", 2.)] {
        let typed = format!("__type__=gauge pod={pod}");
        made.push(gauge("typed_a", &typed, first));
        made.push(gauge("typed_b", &typed, 2.));
        let labels = format!("__unit__=bytes pod={pod}");
        made.push(gauge("with_unit", &labels, 1.));
    }
    made
}

/// `matches`, which each pod has once, and for each of `metrics` two series
/// of pod p1: the second is above 0, and so a second match, as its `parts`
/// say.
fn matched_wrong(metrics: &[(&str, &[(i64, f64)])]) -> Vec<Made> {
    let mut made = vec![
        gauge("matches", "pod=p1", 4.),
        gauge("matches", "pod=p2", 6.),
    ];
    for (metric, parts) in metrics {
        made.push(gauge(metric, "pod=p1 i=1", 1.));
        made.push(series(Kind::Gauge, metric, "pod=p1 i=2", parts));
        made.push(gauge(metric, "pod=p2 i=1", 1.));
    }
    made
}

/// The series of the three hours whose level ends apart.
fn long_series() -> Vec<Made> {
    let mut made = requests("requests", [0.5, 0.5, 9.]);
    // Minute 125 is the first of the windows whose ends stand 40 and 45
    // minutes in. From minute 43 of them pods a and b change places.
    for (pod, side, before, after) in [
        ("a", "in", 9., 1.),
        ("b", "in", 1., 9.),
        ("c", "out", 5., 5.),
        ("d", "out", 5., 5.),
    ] {
        let labels = format!("pod={pod} side={side}");
        // The bucket that ends at minute 62: what nobody asks for.
        let parts = [(0, before), (62, after), (63, before)];
        made.push(series(Kind::Gauge, "between", &labels, &parts));
        // Every second series is on the server that is complete to minute
        // 170, and these have to be: it has what stands past the end.
        let parts = [(0, before), (125 + 43, after)];
        made.push(series(Kind::Gauge, "turns", &labels, &parts));
        let value = if pod == "a" { 9. } else { before };
        for (metric, from) in [("below_two", 62), ("below_three", 63)] {
            let parts = match pod {
                "c" => vec![(0, value), (from, -1.), (from + 1, value)],
                _ => vec![(0, value)],
            };
            made.push(series(Kind::Gauge, metric, &labels, &parts));
        }
    }
    made.extend([
        gauge("late", "pod=a side=in", 2.),
        series(
            Kind::Gauge,
            "late",
            "pod=b side=out",
            &[(0, 3.), (168, -3.)],
        ),
        gauge("m", "pod=a zone=z1", 3.),
        gauge("m", "pod=b zone=z2", 1.),
        histogram("m", "pod=c zone=z2"),
        gauge("plain", "pod=a zone=z1", 4.),
        gauge("plain", "pod=b zone=z2", 4.),
        counter("rising", "pod=a zone=z1", 3.),
        counter("rising", "pod=b zone=z2", 1.),
        counter("rising_other", "pod=a zone=z1", 3.),
        series(
            Kind::Counter,
            "stopping",
            "pod=a zone=z1",
            &[(0, 3.), (61, 0.)],
        ),
        series(
            Kind::Counter,
            "stopping",
            "pod=b zone=z2",
            &[(0, 1.), (61, 0.)],
        ),
        gauge("alone", "pod=a zone=z1", 4.),
        Made {
            until_ms: Some(164 * MINUTE + SCRAPE),
            ..gauge("brief", "pod=a zone=z1", 1.)
        },
    ]);
    made.extend(matched_wrong(&[
        ("wrong_late", &[(0, 0.), (168, 1.)]),
        // Ten minutes back, an argument built to minute 175 is wrong at 168.
        ("wrong_back", &[(0, 0.), (158, 1.)]),
        // The buckets that end at minutes 62, nobody's, and 63.
        ("wrong_between", &[(0, 0.), (62, 1.), (63, 0.)]),
        ("wrong_asked", &[(0, 0.), (63, 1.), (64, 0.)]),
    ]));
    made
}

// ------------------------------------------------------------ the fixture

fn shard_config(number: &str, default_host: &str, database: &str) -> ChConnConfig {
    let told = |what: &str| std::env::var(format!("PULSUS_TEST_CH_SHARD{number}_{what}")).ok();
    ChConnConfig {
        server: told("HOST").unwrap_or_else(|| default_host.to_string()),
        http_port: told("HTTP_PORT")
            .and_then(|port| port.parse().ok())
            .unwrap_or(8123),
        database: database.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(120),
        ..ChConnConfig::default()
    }
}

/// The three nodes: each shard's builder, and the first shard's second
/// replica.
fn nodes(database: &str) -> [ChConnConfig; 3] {
    [
        shard_config("1", "172.28.0.11", database),
        shard_config("2", "172.28.0.12", database),
        shard_config("1B", "172.28.0.13", database),
    ]
}

async fn connect(config: ChConnConfig) -> ChClient {
    ChClient::new(config).await.expect("connect")
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{}", &sql[..sql.len().min(4_000)]));
}

fn tenant(org: &'static str) -> Tenant {
    let header = (!org.is_empty()).then(|| http::HeaderValue::from_static(org));
    Tenant::from_header(header.as_ref(), false).expect("a tenant")
}

/// The 60 s level's own statement over `(lo, hi]`, its plan replaced.
fn first_level_insert(ctx: &RenderCtx, lo: i64, hi: i64) -> String {
    let head = format!("CREATE MATERIALIZED VIEW {}.metric_samples_60s_mv", ctx.db);
    let view = pulsus_schema::rendered_statements(ctx)
        .into_iter()
        .find(|statement| statement.starts_with(&head))
        .expect("the first level's view");
    let body = &view[view.find("AS WITH ").expect("AS WITH") + 3..];
    let start = body
        .find("(SELECT (lo, hi, lo < hi) FROM (")
        .expect("the plan scalar");
    let end = body[start..].find(") AS plan,").expect("the plan alias") + start;
    format!(
        "INSERT INTO {}.metric_samples_60s\n{}(toInt64({lo}), toInt64({hi}), true{}",
        ctx.db,
        &body[..start],
        &body[end..]
    )
}

struct Fixture {
    db: String,
    ctx: RenderCtx,
    nodes: [ChClient; 3],
    cache: Arc<LabelCache>,
    slot: Arc<LevelSlot>,
    /// The fixture's minute 0 and its end.
    from: i64,
    end: i64,
    asked: AtomicU32,
}

/// How an engine reads.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Reads {
    Raw,
    Level,
}

const BOTH: [Reads; 2] = [Reads::Raw, Reads::Level];

impl Fixture {
    /// `made` over the `hours` before the last whole hour, the level of each
    /// shard built for `built` minutes, `None` for all.
    async fn new(tag: &str, made: &[Made], hours: i64, built: [Option<i64>; 2]) -> Self {
        let db = pulsus_testkit::test_db(&format!(
            "promql_compare_{tag}_{}",
            uuid::Uuid::new_v4().simple()
        ));
        let ctx = RenderCtx {
            cluster: Some(CLUSTER_NAME.to_string()),
            dist_suffix: "_dist".to_string(),
            rollup_levels: vec![60, 300],
            // From a minute on a range query reads the 60 s level, and from a
            // day on that of 300 s.
            rollup_ranges: vec![60, 86_400],
            ..RenderCtx::for_tests(&db, 30)
        };
        let [first, second, replica] = nodes("default").map(connect);
        let (first, second, replica) = tokio::join!(first, second, replica);
        run_init_on_nodes(&[&first, &second, &replica], &ctx)
            .await
            .expect("the schema on every node");
        let [first, second, replica] = nodes(&db).map(connect);
        let (first, second, replica) = tokio::join!(first, second, replica);
        let nodes = [first, second, replica];
        for node in &nodes {
            for level in &ctx.rollup_levels {
                let view = format!("{db}.metric_samples_{level}s_mv");
                exec(node, &format!("SYSTEM WAIT VIEW {view}")).await;
                exec(node, &format!("SYSTEM STOP VIEW {view}")).await;
            }
        }
        for node in &nodes[..2] {
            for level in &ctx.rollup_levels {
                let table = format!("{db}.metric_samples_{level}s");
                exec(node, &format!("TRUNCATE TABLE {table}")).await;
            }
        }
        let end = chrono::Utc::now().timestamp_millis().div_euclid(HOUR) * HOUR;
        let from = end - hours * HOUR;
        for statement in landing(made, from, end) {
            exec(&nodes[0], &statement).await;
        }
        for (node, minutes) in nodes.iter().zip(built) {
            let until = minutes.map_or(end, |minutes| from + minutes * MINUTE);
            // A quarter of an hour before, so that no series' first sample is
            // in a bucket a case reads.
            let mut lo = from - 15 * MINUTE;
            while lo < until {
                let hi = (lo + HOUR).min(until);
                exec(node, &first_level_insert(&ctx, lo, hi)).await;
                lo = hi;
            }
        }
        exec(
            &nodes[2],
            &format!("SYSTEM SYNC REPLICA {db}.metric_samples_60s"),
        )
        .await;
        let cache = Arc::new(cold_cache(&db).await);
        cache.refresh().await.expect("refresh");
        cache
            .refresh_tenant(&tenant("other"))
            .await
            .expect("refresh the second tenant");
        let slot = Arc::new(LevelSlot::new());
        refresh_levels(&slot, &nodes[0], &db, "_dist", Some(CLUSTER_NAME))
            .await
            .expect("level discovery");
        Fixture {
            db,
            ctx,
            nodes,
            cache,
            slot,
            from,
            end,
            asked: AtomicU32::new(0),
        }
    }

    async fn cases() -> Self {
        Self::new("cases", &case_series(), 1, [None, None]).await
    }

    /// Those of [`Self::cases`], and M10's.
    async fn catalogue() -> Self {
        let made = [case_series(), wide_series()].concat();
        Self::new("catalogue", &made, 1, [None, None]).await
    }

    async fn apart() -> Self {
        Self::new("apart", &long_series(), 3, [Some(165), Some(170)]).await
    }

    async fn engine(&self, reads: Reads, change: impl FnOnce(&mut MetricsConfig)) -> MetricsEngine {
        let mut config = engine_config(&self.db);
        change(&mut config);
        let client = connect(nodes(&self.db)[0].clone()).await;
        let engine = MetricsEngine::new(client, Arc::clone(&self.cache), config);
        match reads {
            Reads::Raw => engine,
            Reads::Level => engine.with_rollup_levels(Arc::clone(&self.slot)),
        }
    }

    /// An instant query at the fixture's end.
    fn instant(&self) -> MetricQueryParams {
        params(self.end, self.end, 0)
    }

    /// The minutes `first` to `last` of the fixture, a step each `every`.
    fn minutes(&self, first: i64, last: i64, every: i64) -> MetricQueryParams {
        let at = |minute: i64| self.from + minute * MINUTE;
        params(at(first), at(last), every * MINUTE)
    }

    async fn ask(&self, reads: Reads, query: &str, params: &MetricQueryParams) -> Reply {
        let engine = self.engine(reads, |_| ()).await;
        self.ask_as(engine, "", query, params).await
    }

    /// The answer of `engine`, and the statements it took.
    async fn ask_as(
        &self,
        engine: MetricsEngine,
        org: &'static str,
        query: &str,
        params: &MetricQueryParams,
    ) -> Reply {
        let number = self.asked.fetch_add(1, Ordering::Relaxed);
        let comment = format!("{}_{number}", self.db);
        let engine = engine.with_query_log_comment(comment.as_str());
        let mut placed = Vec::new();
        let answer = match parse(query) {
            Ok(expr) => engine
                .query(&tenant(org), &expr, params)
                .await
                .map_err(told),
            Err(e) => Err(e.to_string()),
        };
        Reply {
            answer: answer.map(|(result, annotations)| {
                let (warnings, infos) = annotations.base_messages();
                assert_eq!(warnings, Vec::<String>::new(), "{query}: warnings");
                (_, placed) = annotations.as_strings(query, 0, 0);
                (values_of(result), infos)
            }),
            placed,
            comment,
        }
    }

    /// The statements of `reply`: how many looked series up, how many read a
    /// level, how many read samples and how many of those gave them to this
    /// process.
    async fn sent(&self, reply: &Reply, at_least: u64) -> Sent {
        let filter = format!("is_initial_query AND log_comment = '{}'", reply.comment);
        settle_query_log(&[&self.nodes[0]], &filter, at_least).await;
        let mut stream = self.nodes[0]
            .query_stream::<Logged>(
                &format!(
                    "SELECT query FROM system.query_log \
                     WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing') AND {filter} \
                     ORDER BY query_start_time_microseconds"
                ),
                &QuerySettings::new(),
            )
            .await
            .expect("query_log");
        let mut sent = Sent::default();
        while let Some(row) = stream.next().await {
            let text = row.expect("decode").query;
            let compares = text.contains("AS first_place");
            let level = text.contains("metric_samples_60s") || text.contains("metric_samples_300s");
            let samples = text.contains("metric_samples_dist");
            match (compares, level, samples) {
                (true, true, false) => sent.level += 1,
                (true, false, true) => sent.raw += 1,
                (false, false, false) => sent.lookups += 1,
                _ => sent.other += 1,
            }
            sent.texts.push(text);
        }
        sent
    }

    /// One native histogram at the time `at` for each series of `metric`.
    async fn histograms_at(&self, metric: &str, at: i64) {
        let sample = format!(
            "INSERT INTO metric_hist_samples_dist (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
               count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, neg_span_offsets, \
               neg_span_lengths, neg_bucket_deltas, custom_values) \
             SETTINGS insert_distributed_sync = 1 \
             SELECT '', fingerprint, toInt64({at}), 0, 0., 0, 4, 5., [0], [3], [1, 1, -1], [], [], [], [] \
             FROM (SELECT DISTINCT fingerprint FROM metric_series_dist WHERE metric_name = '{metric}' AND org_id = '')"
        );
        exec(&self.nodes[0], &sample).await;
    }

    async fn finish(self) {
        exec(
            &self.nodes[0],
            &format!(
                "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
                self.ctx.db
            ),
        )
        .await;
    }
}

#[derive(Row, serde::Serialize, serde::Deserialize)]
struct Logged {
    query: String,
}

/// A request's statements, by what they are.
#[derive(Debug, Default)]
struct Sent {
    lookups: usize,
    /// Comparisons over a level alone, and over raw samples alone.
    level: usize,
    raw: usize,
    /// Anything else: samples read into this process, or both kinds of read
    /// in one statement.
    other: usize,
    texts: Vec<String>,
}

impl Sent {
    fn told(&self) -> [usize; 4] {
        [self.lookups, self.level, self.raw, self.other]
    }
}

fn params(start_ms: i64, end_ms: i64, step_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms,
        end_ms,
        step_ms,
        peer_view: None,
    }
}

fn engine_config(db: &str) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples_dist".to_string(),
        hist_samples_table: "metric_hist_samples_dist".to_string(),
        series_table: "metric_series_dist".to_string(),
        labels_table: "metric_labels_dist".to_string(),
        label_index_table: "metric_label_index_dist".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars_dist".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: true,
        max_metric_fanout: 1_000,
        max_cache_scan: 200_000,
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: true,
    }
}

async fn cold_cache(db: &str) -> LabelCache {
    LabelCache::new(
        connect(nodes(db)[0].clone()).await,
        LabelCacheConfig {
            landing_table: "metric_landing_dist".to_string(),
            feed_overlap_ms: 300_000,
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            db: db.to_string(),
            series_table: "metric_series_dist".to_string(),
            labels_table: "metric_labels_dist".to_string(),
            window_ms: 24 * HOUR,
            cache_max_series: 50_000,
            ttl: Duration::from_secs(600),
            staleness_multiplier: 3,
        },
    )
}

/// The statements that land `made` between `from` and `end`, and half an hour
/// before: a series' labels for each hour, its samples, its histograms.
fn landing(made: &[Made], from: i64, end: i64) -> Vec<String> {
    let first = from - 30 * MINUTE;
    let hours = (end - first).div_euclid(HOUR) + 1;
    let samples = (end - first) / SCRAPE + 1;
    let mut out = Vec::new();
    for (part, chunk) in made.chunks(500).enumerate() {
        let rows: Vec<String> = chunk
            .iter()
            .enumerate()
            .map(|(at, one)| {
                let number = (part * 500 + at) as u128;
                // Every second series in the other half of the ID space.
                let id = (number % 2) << 127 | (1_000_000 + number);
                let labels: BTreeMap<&str, &str> = one
                    .labels
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect();
                let labels = serde_json::to_string(&labels).expect("labels");
                // What it changes by, and when: both kinds are sums of these.
                let mut before = 0.;
                let changes: Vec<String> = one
                    .parts
                    .iter()
                    .map(|(minute, value)| {
                        let at = match *minute {
                            0 => first,
                            minute => from + minute * MINUTE,
                        };
                        let by = if value.is_infinite() {
                            "inf".to_string()
                        } else {
                            format!("{:?}", value - before)
                        };
                        before = *value;
                        format!("(toInt64({at}), toFloat64({by}))")
                    })
                    .collect();
                format!(
                    "('{}', '{}', toUInt128('{id}'), '{labels}', {}, CAST([{}], 'Array(Tuple(Int64, Float64))'), toInt64({}))",
                    one.org,
                    one.metric,
                    one.kind as u8,
                    changes.join(", "),
                    one.until_ms.map_or(end, |until_ms| from + until_ms)
                )
            })
            .collect();
        let made = format!(
            "(SELECT row.1 AS org, row.2 AS metric, row.3 AS id, row.4 AS labels, row.5 AS kind, row.6 AS changes, row.7 AS until \
             FROM (SELECT arrayJoin([{}]) AS row))",
            rows.join(",\n")
        );
        let settings = "SETTINGS insert_distributed_sync = 1, max_query_size = 10000000, max_ast_elements = 1000000, max_expanded_ast_elements = 1000000";
        out.push(format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             {settings} SELECT org, toUnixTimestamp64Milli(now64(3)), 2, metric, id, toInt64({first}) + arrayJoin(range({hours})) * {HOUR}, labels, 0 \
             FROM {made}"
        ));
        out.push(format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             {settings} SELECT org, toUnixTimestamp64Milli(now64(3)), 0, metric, id, at, \
               if(kind = {gauge}, arraySum(change -> if(at >= change.1, change.2, 0.), changes), \
                  1000. + arraySum(change -> change.2 * greatest(at - change.1, 0) / 1000., changes)) AS value \
             FROM (SELECT *, toInt64({first}) + arrayJoin(range({samples})) * {SCRAPE} AS at FROM {made} WHERE kind != {histogram}) \
             WHERE at <= until",
            gauge = Kind::Gauge as u8,
            histogram = Kind::Histogram as u8,
        ));
        if chunk.iter().any(|one| one.kind == Kind::Histogram) {
            out.push(format!(
                "INSERT INTO metric_hist_samples_dist (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, neg_span_offsets, \
                   neg_span_lengths, neg_bucket_deltas, custom_values) \
                 {settings} SELECT org, id, toInt64({first}) + arrayJoin(range({samples})) * {SCRAPE}, 0, 0., 0, 4, 5., [0], [3], [1, 1, -1], [], [], [], [] \
                 FROM {made} WHERE kind = {}",
                Kind::Histogram as u8
            ));
        }
    }
    out
}

// ------------------------------------------------------------- the answers

/// One series of an answer: label, value, side, and its points.
type Told = (String, String, String, Points);
type Labels = Vec<(String, String)>;
type Points = Vec<(i64, f64)>;

struct Reply {
    answer: Result<(Vec<Told>, Vec<String>), String>,
    /// The notices again, each with where in the query it points.
    placed: Vec<String>,
    comment: String,
}

fn values_of(result: QueryResult) -> Vec<Told> {
    let series: Vec<(Labels, Points)> = match result {
        QueryResult::Vector(samples) => samples
            .into_iter()
            .map(|one| (one.labels, vec![(0, one.value)]))
            .collect(),
        QueryResult::Matrix(series) => series
            .into_iter()
            .map(|one| (one.labels, one.points))
            .collect(),
        other => panic!("unexpected result: {other:?}"),
    };
    series
        .into_iter()
        .map(|(labels, points)| {
            let side = labels
                .iter()
                .find(|(name, _)| name == "__meta_type")
                .map(|(_, side)| side.clone())
                .unwrap_or_default();
            let others: Vec<_> = labels
                .into_iter()
                .filter(|(name, _)| name != "__meta_type")
                .collect();
            let [(label, value)] = &others[..] else {
                panic!("one label beside the side: {others:?}");
            };
            (label.clone(), value.clone(), side, points)
        })
        .collect()
}

/// A label, its value, its share of the selection and of the others.
type Row4 = (&'static str, &'static str, f64, f64);

/// M1's answer.
const M1: &[Row4] = &[
    ("status", "200", 0., 1.),
    ("status", "500", 1., 0.),
    ("pod", "c", 0.9, 0.3),
    ("zone", "z1", 0.1, 0.7),
    ("zone", "z2", 0.9, 0.3),
    ("pod", "a", 0.05, 0.4),
    ("pod", "b", 0.05, 0.3),
];

/// M2's: one series selected, 1,001 a second in the others.
const M2: &[Row4] = &[
    ("status", "200", 0., 1000. / 1001.),
    ("status", "500", 1., 1. / 1001.),
    ("pod", "c", 1., 300. / 1001.),
    ("zone", "z1", 0., 701. / 1001.),
    ("zone", "z2", 1., 300. / 1001.),
    ("pod", "a", 0., 400.5 / 1001.),
    ("pod", "b", 0., 300.5 / 1001.),
];

/// Pod a against pod b, each alone in its zone.
const A_AND_B: &[Row4] = &[
    ("pod", "a", 1., 0.),
    ("pod", "b", 0., 1.),
    ("zone", "z1", 1., 0.),
    ("zone", "z2", 0., 1.),
];

/// The same of p1 and p2.
const P1_AND_P2: &[Row4] = &[
    ("pod", "p1", 1., 0.),
    ("pod", "p2", 0., 1.),
    ("zone", "z1", 1., 0.),
    ("zone", "z2", 0., 1.),
];

/// The three series `topk` leaves of M1's, those of zone z1 selected.
const M23: &[Row4] = &[
    ("pod", "c", 0., 1.),
    ("zone", "z1", 1., 0.),
    ("zone", "z2", 0., 1.),
    ("pod", "a", 4. / 7., 0.),
    ("pod", "b", 3. / 7., 0.),
];

/// Pod p1 against p2, which have no other label.
const P1_ALONE: &[Row4] = &[("pod", "p1", 1., 0.), ("pod", "p2", 0., 1.)];

/// Two zones, one of them selected.
const ZONES: &[Row4] = &[("zone", "z1", 1., 0.), ("zone", "z2", 0., 1.)];

const LEFT_OUT: &str = "PromQL info: ignored histogram in compare aggregation";
const NOT_FINITE: &str = "PromQL info: compare() needs finite values of 0 or more in its first \
                          argument: steps with others have no answer";

/// What is different between `got` and `want` at the step `at`, the values in
/// the order `want` has them in.
fn differs(got: &[Told], want: &[Row4], at: i64) -> Option<String> {
    let want: Vec<(&str, &str, &str, f64)> = want
        .iter()
        .flat_map(|(label, value, selected, others)| {
            [
                (*label, *value, "selection", *selected),
                (*label, *value, "baseline", *others),
            ]
        })
        .collect();
    let got: Vec<(&str, &str, &str, f64)> = got
        .iter()
        .filter_map(|(label, value, side, points)| {
            let (_, share) = points.iter().find(|(time, _)| *time == at)?;
            Some((label.as_str(), value.as_str(), side.as_str(), *share))
        })
        .collect();
    let alike = got.len() == want.len()
        && got.iter().zip(&want).all(|(told, wanted)| {
            (told.0, told.1, told.2) == (wanted.0, wanted.1, wanted.2)
                && (told.3 - wanted.3).abs() <= NEAR
        });
    (!alike).then(|| format!("  got  {got:?}\n  want {want:?}"))
}

/// What a refused query says, as the metrics API tells it.
fn told(refused: ReadError) -> String {
    match refused {
        ReadError::Promql(refused) => refused.to_string(),
        other => other.to_string(),
    }
}

/// The steps of `params`.
fn steps(params: &MetricQueryParams) -> Vec<i64> {
    match params.step_ms {
        0 => vec![0],
        step => (0..)
            .map(|number| params.start_ms + number * step)
            .take_while(|at| *at <= params.end_ms)
            .collect(),
    }
}

/// Collects what fails, so that one run tells all.
#[derive(Default)]
struct Failures(Vec<String>);

impl Failures {
    fn note(&mut self, what: impl std::fmt::Display, wrong: Option<String>) {
        if let Some(wrong) = wrong {
            self.0.push(format!("{what}:\n{wrong}"));
        }
    }

    /// Whether `reply` answers each step of `params` with what `want` gives
    /// for it, and tells `infos`. Only an instant answer has an order.
    fn answer(
        &mut self,
        what: &str,
        reply: &Reply,
        params: &MetricQueryParams,
        want: impl Fn(usize) -> &'static [Row4],
        infos: &[&str],
    ) {
        let (told, notes) = match &reply.answer {
            Ok(answer) => answer,
            Err(refused) => return self.0.push(format!("{what}: refused: {refused}")),
        };
        if notes != infos {
            self.0
                .push(format!("{what}: told {notes:?}, not {infos:?}"));
        }
        let instant = params.step_ms == 0;
        let mut told = told.clone();
        let sorted = |mut rows: Vec<Row4>| {
            rows.sort_by_key(|(label, value, ..)| (*label, *value));
            rows
        };
        if !instant {
            told.sort_by(|one, other| {
                // The selection first, as it is typed.
                (&one.0, &one.1, &other.2).cmp(&(&other.0, &other.1, &one.2))
            });
        }
        for (step, at) in steps(params).into_iter().enumerate() {
            let want = match instant {
                true => want(step).to_vec(),
                false => sorted(want(step).to_vec()),
            };
            self.note(format!("{what}, step {step}"), differs(&told, &want, at));
        }
    }

    /// Whether the one notice of `reply` points at `place`, a part of `query`
    /// that it has once.
    fn points_at(&mut self, what: &str, reply: &Reply, query: &str, place: &str) {
        let at: Vec<usize> = query.match_indices(place).map(|(at, _)| at).collect();
        let [at] = at[..] else {
            panic!("{query} has {place} at {at:?}");
        };
        let want = format!("(1:{})", at + 1);
        let right = matches!(&reply.placed[..], [one] if one.ends_with(&want));
        self.note(
            what,
            (!right).then(|| format!("  {:?}, not {want}", reply.placed)),
        );
    }

    fn refused(&mut self, what: &str, reply: &Reply, text: &str) {
        match &reply.answer {
            Err(refused) if refused == text => {}
            Err(refused) => self
                .0
                .push(format!("{what}:\n  got  {refused}\n  want {text}")),
            Ok(answer) => self.0.push(format!("{what}: answered {answer:?}")),
        }
    }

    fn sent(&mut self, what: &str, sent: &Sent, want: [usize; 4]) {
        let wrong = (sent.told() != want).then(|| {
            format!(
                "  sent {:?}, not {want:?} (lookups, level, raw, other)\n{}",
                sent.told(),
                sent.texts.join("\n---\n")
            )
        });
        self.note(what, wrong);
    }

    fn end(self) {
        assert!(self.0.is_empty(), "{}", self.0.join("\n"));
    }
}

fn of(metric: &str) -> String {
    format!("compare(rate({metric}[5m]), rate({metric}{{status=~\"5..\"}}[5m]))")
}

// ---------------------------------------------------------------- the tests

/// M1 to M4, M6 to M12, M16, M17 and M22 of the case list, raw and at the
/// 60 s level, as an instant query, whose order is held, and over a range.
#[tokio::test(flavor = "multi_thread")]
async fn compare_answers_the_catalogue() {
    skip_unless_live!();
    let fixture = Fixture::catalogue().await;
    let m4: &[Row4] = &[
        ("rack", "r7", 0.75, 0.0625),
        ("rack", "r9", 0., 0.5),
        ("instance", "i0", 0.25, 0.),
        ("instance", "i1", 0.25, 0.),
        ("instance", "i2", 0.25, 0.),
        ("instance", "i7", 0.25, 0.),
        ("rack", "r8", 0.25, 0.4375),
        ("instance", "i10", 0., 0.0625),
        ("instance", "i11", 0., 0.0625),
        ("instance", "i12", 0., 0.0625),
        ("instance", "i13", 0., 0.0625),
        ("instance", "i14", 0., 0.0625),
        ("instance", "i15", 0., 0.0625),
    ];
    let m9: &[Row4] = &[
        ("status", "200", 0., 1.),
        ("status", "500", 1., 0.),
        ("canary", "true", 0.9, 0.),
        ("pod", "c", 0.9, 0.3),
        ("zone", "z1", 0.1, 0.7),
        ("zone", "z2", 0.9, 0.3),
        ("pod", "a", 0.05, 0.4),
        ("pod", "b", 0.05, 0.3),
    ];
    // Ten values of each label, and a hundred in all: the last label kept has
    // eight of them.
    let mut hundred: Vec<Row4> = vec![("level", "error", 1., 0.), ("level", "info", 0., 1.)];
    let mut three: Vec<Row4> = vec![("zone", "z1", 1., 0.), ("zone", "z2", 0., 1.)];
    let text = |made: String| -> &'static str { Box::leak(made.into_boxed_str()) };
    for number in 0..98 {
        let field = text(format!("f{:02}", number / 10));
        hundred.push((field, text(format!("v{}", number % 10)), 0.1, 0.));
    }
    for label in ["instance", "node", "pod"] {
        for number in 0..10 {
            three.push((label, text(format!("{}{number:02}", &label[..1])), 0.02, 0.));
        }
    }
    let m3: &[Row4] = &[
        ("node", "n1", 1., 2. / 9.),
        ("node", "n2", 0., 7. / 9.),
        ("pod", "b", 12. / 21., 0.),
        ("pod", "d", 0., 4. / 9.),
        ("pod", "a", 9. / 21., 0.),
        ("pod", "c", 0., 3. / 9.),
        ("pod", "e", 0., 2. / 9.),
    ];
    let m10: &[Row4] = &[
        ("status", "200", 0., 1.),
        ("status", "500", 1., 0.),
        ("pod", "p7", 1., 0.0001),
    ];
    let m22: &[Row4] = &[
        ("pod", "a", 1., 0.),
        ("pod", "b", 0., 0.5),
        ("pod", "c", 0., 0.5),
        ("zone", "z1", 1., 0.5),
        ("zone", "z2", 0., 0.5),
    ];
    let hundred: &'static [Row4] = hundred.leak();
    let three: &'static [Row4] = three.leak();
    let above = |metric: &str, bound: u32| {
        format!("compare(rate({metric}[5m]), rate({metric}{{status=~\"5..\"}}[5m]) > {bound})")
    };
    let cases: Vec<(&str, String, &'static [Row4])> = vec![
        ("M1", of("requests"), M1),
        ("M2", above("requests", 5), M2),
        ("M3", "compare(memory_gib, memory_gib > 8)".to_string(), m3),
        ("M4", "compare(up >= bool 0, up == 0)".to_string(), m4),
        (
            "M4, its values as read",
            "compare(up, up == 0)".to_string(),
            &[],
        ),
        ("M6", above("requests", 50), &[]),
        ("M7", "compare(up, up)".to_string(), &[]),
        (
            "M8",
            "compare(rate(a8[5m]), rate(b8[5m]))".to_string(),
            P1_AND_P2,
        ),
        ("M9", of("canary"), m9),
        ("M10", of("wide"), m10),
        (
            "M16",
            "compare(hundred, hundred{level=\"error\"})".to_string(),
            hundred,
        ),
        (
            "M17",
            "compare(three, three{zone=\"z1\"})".to_string(),
            three,
        ),
        (
            "M22",
            "compare({job=\"api\"}, requests_waiting{job=\"api\"} > 5)".to_string(),
            m22,
        ),
        // A function of each value, as an aggregate takes it.
        (
            "M3 of a function",
            "compare(abs(-1 * memory_gib), ceil(memory_gib) > 8)".to_string(),
            m3,
        ),
    ];
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for reads in BOTH {
        for (name, query, want) in &cases {
            let name = format!("{name}, {reads:?}");
            let instant = fixture.instant();
            let reply = fixture.ask(reads, query, &instant).await;
            failures.answer(&format!("{name}, instant"), &reply, &instant, |_| want, &[]);
            let reply = fixture.ask(reads, query, &range).await;
            failures.answer(&format!("{name}, range"), &reply, &range, |_| want, &[]);
        }
        // M12: pod c fails 1 a second to minute 40 and then 9.
        let query = above("moving", 5);
        let moving = fixture.minutes(35, 50, 5);
        let reply = fixture.ask(reads, &query, &moving).await;
        let want = |step| if step < 2 { &[][..] } else { M2 };
        failures.answer(&format!("M12, {reads:?}"), &reply, &moving, want, &[]);
    }
    fixture.finish().await;
    failures.end();
}

/// M15: a value no share can be taken of leaves its step without an answer,
/// and the reply says so once; the other steps are answered.
#[tokio::test(flavor = "multi_thread")]
async fn compare_tells_values_it_cannot_divide() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let a_and_c: &[Row4] = &[
        ("pod", "a", 1., 0.),
        ("pod", "c", 0., 1.),
        ("side", "in", 1., 0.),
        ("side", "out", 0., 1.),
    ];
    let dips: &[Row4] = &[
        ("pod", "c", 0., 1.),
        ("side", "in", 1., 0.),
        ("side", "out", 0., 1.),
        ("pod", "a", 2. / 3., 0.),
        ("pod", "b", 1. / 3., 0.),
    ];
    let mut failures = Failures::default();
    for reads in BOTH {
        let instant = fixture.instant();
        for (query, want, infos) in [
            (
                "compare(below, below{side=\"in\"})",
                &[][..],
                &[NOT_FINITE][..],
            ),
            ("compare(endless, endless{side=\"in\"})", &[], &[NOT_FINITE]),
            ("compare(below >= 0, below{side=\"in\"})", a_and_c, &[]),
        ] {
            let reply = fixture.ask(reads, query, &instant).await;
            failures.answer(
                &format!("{query}, {reads:?}"),
                &reply,
                &instant,
                |_| want,
                infos,
            );
        }
        // Below 0 from minute 46 to 54.
        let range = fixture.minutes(40, 60, 10);
        let query = "compare(dips, dips{side=\"in\"})";
        let reply = fixture.ask(reads, query, &range).await;
        let want = |step| if step == 1 { &[][..] } else { dips };
        failures.answer(
            &format!("{query}, {reads:?}"),
            &reply,
            &range,
            want,
            &[NOT_FINITE],
        );
    }
    fixture.finish().await;
    failures.end();
}

/// M14, M18, M25 and M26: a native histogram in either argument, in both, and
/// in a series of the second alone; and how many statements each takes.
#[tokio::test(flavor = "multi_thread")]
async fn compare_and_histograms() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let refused = |over: &str| format!("not yet supported: compare() over {over}");
    // The query, its answer and notices, or the refusal.
    type Want = Result<(&'static [Row4], &'static [&'static str]), String>;
    let cases: Vec<(&str, &str, Want)> = vec![
        (
            "M14",
            "compare(m, m{zone=\"z1\"})",
            Ok((A_AND_B, &[LEFT_OUT])),
        ),
        (
            "in a series both arguments have",
            "compare(m, m{pod!=\"b\"})",
            Ok((A_AND_B, &[LEFT_OUT])),
        ),
        (
            "M25",
            "compare(rate(a25[5m]), b25)",
            Ok((P1_AND_P2, &[LEFT_OUT])),
        ),
        (
            "M25 turned round",
            "compare(rate(h25[5m]), alone)",
            Err(refused("rate() of native histograms")),
        ),
        (
            "M25, in the second argument",
            "compare(a25, rate(h25[5m]))",
            Err(refused("rate() of native histograms")),
        ),
        (
            "M18",
            "compare(count_over_time(m[5m]), count_over_time(m{zone=\"z1\"}[5m]))",
            Err(refused("count_over_time() of native histograms")),
        ),
        (
            "M8, in p3 alone, under a function",
            "compare(rate(a8[5m]), rate(b8h[5m]))",
            Err(refused("rate() of native histograms")),
        ),
        (
            "M8, in p3 alone, as read",
            "compare(a8_gauge, b8h_gauge)",
            Ok((P1_AND_P2, &[LEFT_OUT])),
        ),
        (
            "a number applied",
            "compare(m, m > 2)",
            Err(refused(
                "a metric with a number applied, of native histograms",
            )),
        ),
    ];
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for reads in BOTH {
        for (name, query, want) in &cases {
            let name = format!("{name}, {reads:?}");
            let reply = fixture.ask(reads, query, &range).await;
            // At a level the histograms are met there; the samples then say
            // what comes of it.
            let sent = match reads == Reads::Level && !query.contains("count_over_time") {
                false => [0, 0, 1, 0],
                true => [0, 1, 1, 0],
            };
            match want {
                Ok((want, infos)) => failures.answer(&name, &reply, &range, |_| want, infos),
                Err(text) => failures.refused(&name, &reply, text),
            }
            let statements = fixture.sent(&reply, 1).await;
            failures.sent(&name, &statements, sent);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// One statement for a `compare` of cached labels, and one lookup more for
/// each selector whose labels are not cached; none where an argument has no
/// series.
#[tokio::test(flavor = "multi_thread")]
async fn compare_sends_one_statement() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let range = fixture.minutes(50, 60, 5);
    let m1 = of("requests");
    let m22 = "compare({job=\"api\"}, requests_waiting{job=\"api\"} > 5)";
    let none = "compare(rate(requests[5m]), rate(requests{status=\"none\"}[5m]))";
    let mut failures = Failures::default();
    for (name, reads, query, want) in [
        ("M1", Reads::Raw, m1.as_str(), [0, 0, 1, 0]),
        ("M1", Reads::Level, m1.as_str(), [0, 1, 0, 0]),
        ("M22", Reads::Raw, m22, [1, 0, 1, 0]),
        ("M22", Reads::Level, m22, [1, 0, 1, 0]),
        ("no series", Reads::Raw, none, [0, 0, 0, 0]),
        ("no series", Reads::Level, none, [0, 0, 0, 0]),
    ] {
        let reply = fixture.ask(reads, query, &range).await;
        assert!(reply.answer.is_ok(), "{name}: {:?}", reply.answer);
        let sent = fixture
            .sent(&reply, want.iter().sum::<usize>() as u64)
            .await;
        failures.sent(&format!("{name}, {reads:?}"), &sent, want);
    }
    for (reads, want) in [(Reads::Raw, [2, 0, 1, 0]), (Reads::Level, [2, 1, 0, 0])] {
        let client = connect(nodes(&fixture.db)[0].clone()).await;
        let cache = Arc::new(cold_cache(&fixture.db).await);
        let mut engine = MetricsEngine::new(client, cache, engine_config(&fixture.db));
        if reads == Reads::Level {
            engine = engine.with_rollup_levels(Arc::clone(&fixture.slot));
        }
        let reply = fixture.ask_as(engine, "", &m1, &range).await;
        let name = format!("M1, labels not cached, {reads:?}");
        failures.answer(&name, &reply, &range, |_| M1, &[]);
        let sent = fixture.sent(&reply, 3).await;
        failures.sent(&name, &sent, want);
    }
    fixture.finish().await;
    failures.end();
}

/// An argument the database does not work out is refused with its name, first
/// or second, and nothing is sent.
#[tokio::test(flavor = "multi_thread")]
async fn compare_is_refused_before_it_reads() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let mut failures = Failures::default();
    let instant = fixture.instant();
    for (argument, text) in [
        (
            "label_replace(up, \"a\", \"$1\", \"rack\", \"(.*)\")",
            "label_replace()",
        ),
        ("up or memory_gib", "\"or\" between two vectors"),
        ("up / memory_gib", "\"/\" between two vectors"),
        ("mad_over_time(up[5m])", "mad_over_time()"),
        (
            "max_over_time(rate(requests[5m])[1h:1m])",
            "max_over_time() of a subquery",
        ),
        // A window long enough to be read as a chart, without a `compare`.
        (
            "max_over_time(rate(requests[5m])[1d:5m])",
            "max_over_time() of a subquery",
        ),
        ("info(up)", "info()"),
        ("rate(requests[5m] anchored)", "rate() of an anchored range"),
        (
            "{__name__=\"up\", __name__!=\"b\"}",
            "a metric name with a second matcher on the name",
        ),
        ("sum(max by (rack) (up))", "sum() of max()"),
        ("count_values(\"v\", up)", "count_values()"),
        (
            "sum by (__name__) (rate(requests[5m]))",
            "sum() by the metric's name",
        ),
        ("sum(up + fill(0) memory_gib)", "sum() of \"+\" with fill"),
        (
            "sum(label_replace(up, \"a\", \"$1\", \"rack\", \"(.*)\") / up) * 2",
            "sum() of \"/\" of label_replace()",
        ),
        ("up * scalar(memory_gib)", "a number that a function gives"),
        ("compare(up, up == 0)", "compare()"),
        ("up ^ 2", "\"^\" with a number"),
    ] {
        for query in [
            format!("compare({argument}, up)"),
            format!("compare(up, {argument})"),
        ] {
            let reply = fixture.ask(Reads::Raw, &query, &instant).await;
            let want = format!("not yet supported: compare() over {text}");
            failures.refused(&query, &reply, &want);
            let sent = fixture.sent(&reply, 0).await;
            failures.sent(&query, &sent, [0; 4]);
        }
    }
    let inside = "max_over_time(compare(up, up == 0)[1h:1m])";
    let reply = fixture.ask(Reads::Raw, inside, &instant).await;
    let want = "not yet supported: compare() inside a subquery";
    failures.refused(inside, &reply, want);
    fixture.finish().await;
    failures.end();
}

/// The explain reply has one stage for the comparison, whose text is the
/// statement sent, and none for a read of samples.
#[tokio::test(flavor = "multi_thread")]
async fn compare_is_explained() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let engine = fixture.engine(Reads::Raw, |_| ()).await;
    let comment = format!("{}_explained", fixture.db);
    let engine = engine.with_query_log_comment(comment.as_str());
    let explained = match parse(&of("requests")) {
        Ok(expr) => engine
            .query_explained(&tenant(""), &expr, &fixture.instant())
            .await
            .map_err(told),
        Err(e) => Err(e.to_string()),
    };
    let answer = Ok((Vec::new(), Vec::new()));
    let reply = Reply {
        answer,
        placed: Vec::new(),
        comment,
    };
    let sent = fixture.sent(&reply, 0).await;
    fixture.finish().await;
    let (_, _, explain) = explained.expect("compare is answered");
    let stages: Vec<_> = explain
        .stages
        .iter()
        .filter(|stage| stage.name == "pushed_aggregate")
        .collect();
    let [stage] = &stages[..] else {
        panic!("one stage: {stages:?}");
    };
    let note = stage.note.as_deref().unwrap_or_default();
    assert!(note.contains("compare"), "the note names it: {note}");
    assert_eq!(sent.texts.len(), 1, "one statement");
    assert!(
        sent.texts[0].starts_with(stage.sql.trim_end()),
        "the statement told is the one sent"
    );
    assert!(
        !explain
            .stages
            .iter()
            .any(|stage| stage.name == "sample_fetch"),
        "no samples are read in"
    );
}

/// A `compare` reads each argument at a level or each raw: one that has no
/// level takes the other with it, which then reads the range it asked for.
#[tokio::test(flavor = "multi_thread")]
async fn compare_is_read_at_one_place() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let mut failures = Failures::default();
    let range = fixture.minutes(40, 60, 5);
    for query in [
        "compare(rate(requests[90s]), irate(requests{status=~\"5..\"}[5m]) > 0)",
        "compare(irate(requests[5m]), rate(requests{status=~\"5..\"}[90s]) > 0)",
    ] {
        let reply = fixture.ask(Reads::Level, query, &range).await;
        failures.answer(query, &reply, &range, |_| M1, &[]);
        let sent = fixture.sent(&reply, 1).await;
        failures.sent(query, &sent, [0, 0, 1, 0]);
        let raw = fixture.ask(Reads::Raw, query, &range).await;
        failures.answer(&format!("{query}, raw"), &raw, &range, |_| M1, &[]);
    }
    // The steps of a range that no bucket ends at: read raw whole.
    let shifted = "compare(requests_waiting offset 90s, requests_waiting > 5)";
    let reply = fixture.ask(Reads::Level, shifted, &range).await;
    let sent = fixture.sent(&reply, 1).await;
    failures.sent(shifted, &sent, [0, 0, 1, 0]);
    fixture.finish().await;
    failures.end();
}

/// The labels of an answer over a range in the node's own order, asked by
/// how few of them are kept: a range is sent sorted by its labels.
async fn order_of(
    fixture: &Fixture,
    reads: Reads,
    query: &str,
    params: &MetricQueryParams,
    values: usize,
) -> Vec<String> {
    let mut order: Vec<String> = Vec::new();
    for kept in 1..=values {
        let query = format!("limitk({}, {query})", 2 * kept);
        let reply = fixture.ask(reads, &query, params).await;
        let (told, _) = reply.answer.unwrap_or_else(|e| panic!("{query}: {e}"));
        for (label, value, ..) in told {
            let name = format!("{label}={value}");
            if !order.contains(&name) {
                order.push(name);
            }
        }
    }
    order
}

/// Only the steps that are answered say which value comes first, and whether
/// there is a notice: not those after the end every server has built to, nor
/// a minute between two steps.
#[tokio::test(flavor = "multi_thread")]
async fn compare_orders_by_the_steps_it_answers() {
    skip_unless_live!();
    let fixture = Fixture::apart().await;
    let pods = |order: Vec<String>| -> Vec<String> {
        let pods = order.into_iter().filter(|name| name.starts_with("pod="));
        pods.collect()
    };
    let ask = |metric: &str| format!("compare({metric}, {metric}{{side=\"in\"}})");
    // `side` comes first, then the pods.
    let whole = fixture.minutes(125, 125 + 55, 1);
    let to_forty = fixture.minutes(125, 125 + 40, 1);
    let between = params(
        fixture.from + 60 * MINUTE + MINUTE / 2,
        fixture.from + 64 * MINUTE + MINUTE / 2,
        2 * MINUTE,
    );
    let edge = params(
        fixture.from + 61 * MINUTE,
        fixture.from + 64 * MINUTE,
        MINUTE + MINUTE / 2,
    );
    let acdb = ["pod=a", "pod=c", "pod=d", "pod=b"];
    let abcd = ["pod=a", "pod=b", "pod=c", "pod=d"];
    let mut failures = Failures::default();
    for (name, reads, metric, params, want) in [
        ("to minute 40", Reads::Level, "turns", &to_forty, acdb),
        ("past the end", Reads::Level, "turns", &whole, acdb),
        ("raw to the end", Reads::Raw, "turns", &whole, abcd),
        ("a minute between", Reads::Level, "between", &between, acdb),
        // Steps at 61:00, 62:30 and 64:00: the bucket that ends at 62 is
        // nobody's, and begins where a step stands.
        ("a step on an edge", Reads::Level, "between", &edge, acdb),
    ] {
        let order = pods(order_of(&fixture, reads, &ask(metric), params, 6).await);
        let wrong = (order != want).then(|| format!("  got {order:?}, want {want:?}"));
        failures.note(name, wrong);
    }
    for (metric, missing, infos) in [
        ("below_two", None, &[][..]),
        ("below_three", Some(1), &[NOT_FINITE][..]),
    ] {
        let reply = fixture.ask(Reads::Level, &ask(metric), &between).await;
        let (told, notes) = reply.answer.unwrap_or_else(|e| panic!("{metric}: {e}"));
        let wrong = (notes != infos).then(|| format!("  told {notes:?}, not {infos:?}"));
        failures.note(metric, wrong);
        for (step, at) in steps(&between).into_iter().enumerate() {
            let has = told
                .iter()
                .any(|(.., points)| points.iter().any(|(time, _)| *time == at));
            let wrong = (has == (missing == Some(step))).then(|| format!("  answered: {has}"));
            failures.note(format!("{metric}, step {step}"), wrong);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// The last step that has a point, in minutes of `params`.
fn last_minute(reply: &Reply, params: &MetricQueryParams) -> Option<i64> {
    let (told, _) = reply.answer.as_ref().ok()?;
    let times = told.iter().flat_map(|(.., points)| points);
    let last = times.map(|(time, _)| *time).max()?;
    Some((last - params.start_ms) / MINUTE)
}

/// Read at a level, a `compare` ends at the newest minute every server has
/// built, whichever leaf tells it; raw it goes to the end.
#[tokio::test(flavor = "multi_thread")]
async fn compare_keeps_the_built_end() {
    skip_unless_live!();
    let fixture = Fixture::apart().await;
    let mut failures = Failures::default();
    let hour = fixture.minutes(125, 180, 1);
    let m1 = of("requests");
    for (name, query) in [
        ("plain metrics", "compare(plain, plain{zone=\"z1\"})"),
        ("rates", m1.as_str()),
        ("plain and rate", "compare(plain, rate(rising[5m]) > 2)"),
        ("rate and plain", "compare(rate(rising[5m]), alone)"),
        (
            "two rates",
            "compare(rate(rising[5m]), rate(rising_other[5m]))",
        ),
    ] {
        for (reads, want) in [(Reads::Level, 40), (Reads::Raw, 55)] {
            let reply = fixture.ask(reads, query, &hour).await;
            let last = last_minute(&reply, &hour);
            let wrong = (last != Some(want))
                .then(|| format!("  to minute {last:?}, not {want}: {:?}", reply.answer));
            failures.note(format!("{name}, {reads:?}"), wrong);
        }
    }
    // M20, and its values at each step.
    let hours = fixture.minutes(0, 180, 1);
    let reply = fixture.ask(Reads::Level, &m1, &hours).await;
    let want = |step| if step <= 165 { M1 } else { &[][..] };
    failures.answer("M20", &reply, &hours, want, &[]);
    // Below 0 from minute 168: after the end at the level, not raw.
    for (reads, infos) in [(Reads::Level, &[][..]), (Reads::Raw, &[NOT_FINITE][..])] {
        let query = "compare(late, late{side=\"in\"})";
        let reply = fixture.ask(reads, query, &hours).await;
        let (_, notes) = reply.answer.unwrap_or_else(|e| panic!("{query}: {e}"));
        let wrong = (notes != infos).then(|| format!("  told {notes:?}"));
        failures.note(format!("{query}, {reads:?}"), wrong);
    }
    // A shard without a run has built nothing.
    exec(
        &fixture.nodes[1],
        &format!("TRUNCATE TABLE {}.metric_samples_60s", fixture.db),
    )
    .await;
    for query in ["compare(plain, plain{zone=\"z1\"})", m1.as_str()] {
        let reply = fixture.ask(Reads::Level, query, &hour).await;
        let wrong = match &reply.answer {
            Ok((told, _)) if told.is_empty() => None,
            other => Some(format!("  {other:?}")),
        };
        failures.note(format!("{query}, a shard without a run"), wrong);
    }
    fixture.finish().await;
    failures.end();
}

/// What comes of a request, a row for each: an argument without series, with
/// a histogram, or both, in turn, where one server's level ends before the
/// other's.
#[tokio::test(flavor = "multi_thread")]
async fn compare_has_one_outcome() {
    skip_unless_live!();
    let fixture = Fixture::apart().await;
    let mut failures = Failures::default();
    let hour = fixture.minutes(125, 180, 1);
    let refused = "not yet supported: compare() over rate() of native histograms";
    // What is answered, to which minute at a level, and the statements it
    // takes there and raw.
    enum Want {
        Nothing,
        Empty,
        Told(i64, &'static [&'static str]),
        Refused,
    }
    use Want::{Empty, Nothing, Refused, Told};
    for (query, want) in [
        ("compare(none, plain)", Nothing),
        ("compare(plain, none)", Nothing),
        ("compare(none, rate(m[5m]))", Nothing),
        ("compare(rate(m[5m]), none)", Nothing),
        ("compare(none, none)", Nothing),
        ("compare(plain, plain{zone=\"z1\"})", Told(40, &[])),
        ("compare(plain, plain > 100)", Empty),
        ("compare(plain, turns)", Empty),
        ("compare(rate(m[5m]), plain)", Refused),
        ("compare(plain, rate(m[5m]))", Refused),
        // Read again raw, so to the end.
        ("compare(m, alone)", Told(55, &[LEFT_OUT])),
        ("compare(plain, m{pod!=\"b\"})", Told(55, &[LEFT_OUT])),
    ] {
        for reads in BOTH {
            let name = format!("{query}, {reads:?}");
            let reply = fixture.ask(reads, query, &hour).await;
            let raw = reads == Reads::Raw;
            let one = if raw { [0, 0, 1, 0] } else { [0, 1, 0, 0] };
            let sent = match &want {
                Nothing => [0; 4],
                Empty => one,
                Told(_, []) => one,
                Refused | Told(..) if raw => one,
                Refused | Told(..) => [0, 1, 1, 0],
            };
            match &want {
                Nothing | Empty => failures.answer(&name, &reply, &hour, |_| &[], &[]),
                Refused => failures.refused(&name, &reply, refused),
                Told(level_end, infos) => {
                    let end = if raw { 55 } else { *level_end };
                    let want = |step| {
                        if step as i64 <= end { A_AND_B } else { &[][..] }
                    };
                    failures.answer(&name, &reply, &hour, want, infos);
                }
            }
            let statements = fixture
                .sent(&reply, sent.iter().sum::<usize>() as u64)
                .await;
            failures.sent(&name, &statements, sent);
        }
    }
    // M26.
    let hours = fixture.minutes(0, 180, 1);
    let reply = fixture
        .ask(Reads::Level, "compare(m, m{zone=\"z1\"})", &hours)
        .await;
    failures.answer("M26", &reply, &hours, |_| A_AND_B, &[LEFT_OUT]);
    let sent = fixture.sent(&reply, 2).await;
    failures.sent("M26", &sent, [0, 1, 1, 0]);
    fixture.finish().await;
    failures.end();
}

/// The sample limit counts the series of the answer, not its points; memory
/// the database runs out of is refused as for every query.
#[tokio::test(flavor = "multi_thread")]
async fn compare_limits() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let range = fixture.minutes(55, 60, 5);
    let query = of("requests");
    let mut replies = Vec::new();
    for change in [
        (|config| config.max_samples = 14) as fn(&mut MetricsConfig),
        |config| config.max_samples = 13,
        |config| config.read_max_memory_bytes = 1_000_000,
    ] {
        let engine = fixture.engine(Reads::Raw, change).await;
        replies.push(fixture.ask_as(engine, "", &query, &range).await);
    }
    fixture.finish().await;
    let mut failures = Failures::default();
    failures.answer("M21, 14 samples", &replies[0], &range, |_| M1, &[]);
    for (reply, part) in [(&replies[1], "samples"), (&replies[2], "memory")] {
        let wrong = match &reply.answer {
            Err(refused) if refused.contains(part) => None,
            other => Some(format!("  {other:?}")),
        };
        failures.note(format!("M21, {part}"), wrong);
    }
    failures.end();
}

/// Each tenant is answered from its own samples.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_two_tenants() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let other: &[Row4] = &[
        ("status", "200", 0., 1.),
        ("status", "500", 1., 0.),
        ("pod", "a", 0.9, 0.4),
        ("pod", "b", 0.05, 0.3),
        ("pod", "c", 0.05, 0.3),
        ("zone", "z1", 0.95, 0.7),
        ("zone", "z2", 0.05, 0.3),
    ];
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for reads in BOTH {
        for (org, want) in [("", M1), ("other", other)] {
            let name = format!("'{org}', {reads:?}");
            for params in [fixture.instant(), range.clone()] {
                let engine = fixture.engine(reads, |_| ()).await;
                let reply = fixture.ask_as(engine, org, &of("requests"), &params).await;
                failures.answer(&name, &reply, &params, |_| want, &[]);
            }
        }
    }
    fixture.finish().await;
    failures.end();
}

/// Around a `compare` the query goes on as around any other.
#[tokio::test(flavor = "multi_thread")]
async fn compare_inside_other_queries() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let instant = fixture.instant();
    let m1 = of("requests");
    let mut answers = Vec::new();
    for query in [
        format!("sum by (__meta_type) ({m1})"),
        format!("{m1} * 100"),
        format!("topk(1, {m1})"),
    ] {
        let engine = fixture.engine(Reads::Raw, |_| ()).await;
        let result = match parse(&query) {
            Ok(expr) => engine
                .query(&tenant(""), &expr, &instant)
                .await
                .map(|(result, _)| result)
                .map_err(told),
            Err(e) => Err(e.to_string()),
        };
        let values: Result<Vec<f64>, String> = result.map(|result| match result {
            QueryResult::Vector(samples) => samples.iter().map(|one| one.value).collect(),
            other => panic!("unexpected result: {other:?}"),
        });
        answers.push((query, values));
    }
    fixture.finish().await;
    // The shares of `status` add up to 1 on either side, as those of `pod`
    // and `zone` do.
    let shares: Vec<f64> = M1.iter().flat_map(|row| [row.2, row.3]).collect();
    let hundredfold: Vec<f64> = shares.iter().map(|share| share * 100.).collect();
    for ((query, got), want) in answers
        .into_iter()
        .zip([vec![3., 3.], hundredfold, vec![1.]])
    {
        let mut got = got.unwrap_or_else(|e| panic!("{query}: {e}"));
        let mut want = want;
        got.sort_by(f64::total_cmp);
        want.sort_by(f64::total_cmp);
        let alike = got.len() == want.len()
            && got
                .iter()
                .zip(&want)
                .all(|(one, other)| (one - other).abs() <= 1e-7);
        assert!(alike, "{query}: {got:?}, want {want:?}");
    }
}

// ------------------------------------------------- arguments added up first

/// An aggregation is compared by its results, in either argument: M5, M19,
/// M23 and M24, one over its least members, one over a copied label.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_aggregations() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let m5: &[Row4] = &[
        ("zone", "z1", 1., 0.3),
        ("zone", "z2", 0., 0.7),
        ("route", "/cart", 0., 0.55),
        ("route", "/pay", 1., 0.45),
    ];
    let m19: &[Row4] = &[
        ("service", "a", 1., 0.),
        ("service", "b", 0., 1.),
        ("zone", "z1", 1., 0.4),
        ("zone", "z2", 0., 0.6),
    ];
    let m24: &[Row4] = &[
        ("service", "a", 1., 0.),
        ("service", "b", 0., 1.),
        ("zone", "z1", 1., 1. / 3.),
        ("zone", "z2", 0., 2. / 3.),
    ];
    let least: &[Row4] = &[
        ("zone", "z1", 0., 140. / 190.),
        ("zone", "z2", 1., 50. / 190.),
        ("route", "/cart", 0., 110. / 190.),
        ("route", "/pay", 1., 80. / 190.),
    ];
    let over = |inner: &str, bound: &str| format!("compare({inner}, {inner} > {bound})");
    let copied = "sum by (zone) (work * on (pod) group_left (zone) place)";
    let cases: Vec<(&str, String, &'static [Row4])> = vec![
        (
            "M5",
            over("sum by (route, zone) (rate(routed[5m]))", "100"),
            m5,
        ),
        (
            "M19",
            over("sum by (service, zone) (used / capacity)", "0.8"),
            m19,
        ),
        (
            "M23",
            "compare(topk(3, rate(requests[5m])), rate(requests{zone=\"z1\"}[5m]))".to_string(),
            M23,
        ),
        ("M24", over("count by (service, zone) (counted)", "2"), m24),
        (
            "min",
            over("min by (route, zone) (rate(routed[5m]))", "85"),
            least,
        ),
        ("copied, in both", over(copied, "4"), ZONES),
        (
            "copied, in the first",
            format!("compare({copied}, count by (zone) (place) < 2)"),
            ZONES,
        ),
        (
            "copied, in the second",
            format!("compare(count by (zone) (place), {copied} > 4)"),
            ZONES,
        ),
        // What decides is an average, whose last digit is the database's.
        (
            "an average",
            "compare(1 + 0 * sum by (pod) (tenth), \
             sum by (pod) (floor(avg_over_time(tenth[3m]) * 20)) > 1)"
                .to_string(),
            P1_ALONE,
        ),
        // Numbers applied to what is added up, and to each value before.
        (
            "M5, numbers applied",
            "compare(2 * sum by (route, zone) (rate(routed[5m]) / 2), \
             abs(sum by (route, zone) (rate(routed[5m]))) > bool 100 > 0)"
                .to_string(),
            m5,
        ),
    ];
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for reads in BOTH {
        for (name, query, want) in &cases {
            let name = format!("{name}, {reads:?}");
            let instant = fixture.instant();
            let reply = fixture.ask(reads, query, &instant).await;
            failures.answer(&format!("{name}, instant"), &reply, &instant, |_| want, &[]);
            let reply = fixture.ask(reads, query, &range).await;
            failures.answer(&format!("{name}, range"), &reply, &range, |_| want, &[]);
            let want = match (reads, name.starts_with("M24")) {
                (Reads::Raw, _) => [0, 0, 1, 0],
                (Reads::Level, false) => [0, 1, 0, 0],
                // Its histogram is met at the level.
                (Reads::Level, true) => [0, 1, 1, 0],
            };
            let sent = fixture.sent(&reply, 1).await;
            failures.sent(&name, &sent, want);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// An aggregation at another time, and at a fixed one: each step has the
/// values of its own time, and the last step is the one both are built to.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_aggregations_at_other_times() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let a_alone: &[Row4] = &[("pod", "a", 1., 0.), ("pod", "b", 0., 1.)];
    let b_alone: &[Row4] = &[("pod", "a", 0., 1.), ("pod", "b", 1., 0.)];
    let mut failures = Failures::default();
    let range = fixture.minutes(40, 60, 5);
    let fixed = (fixture.from + 40 * MINUTE) / 1000;
    let sum = "sum by (pod) (changing";
    for reads in BOTH {
        for (name, query, a_from) in [
            (
                "offset, second",
                format!("compare({sum}), {sum} offset 10m) > 5)"),
                3,
            ),
            (
                "offset, first",
                format!("compare({sum} offset 10m), {sum}) > 5)"),
                1,
            ),
            (
                "fixed, second",
                format!("compare({sum}), {sum} @ {fixed}) > 5)"),
                9,
            ),
            (
                "fixed, first",
                format!("compare({sum} @ {fixed}), {sum}) > 5)"),
                1,
            ),
            (
                "fixed, both",
                format!("compare({sum} @ {fixed}), {sum} @ {fixed}) > 5)"),
                9,
            ),
        ] {
            let name = format!("{name}, {reads:?}");
            let reply = fixture.ask(reads, &query, &range).await;
            let want = |step| if step < a_from { b_alone } else { a_alone };
            failures.answer(&name, &reply, &range, want, &[]);
            let sent = fixture.sent(&reply, 1).await;
            let one = match reads {
                Reads::Raw => [0, 0, 1, 0],
                Reads::Level => [0, 1, 0, 0],
            };
            failures.sent(&name, &sent, one);
        }
    }
    fixture.finish().await;

    // M20 over sums, the servers complete to minutes 165 and 170: an argument
    // ten minutes back is built ten minutes longer.
    let fixture = Fixture::apart().await;
    let hours = fixture.minutes(0, 180, 1);
    let sum = |offset: &str| format!("sum by (pod, zone) (rate(rising[5m]{offset}))");
    let (now, back) = (sum(""), sum(" offset 10m"));
    let b_and_a: &[Row4] = &[
        ("pod", "a", 0., 1.),
        ("pod", "b", 1., 0.),
        ("zone", "z1", 0., 1.),
        ("zone", "z2", 1., 0.),
    ];
    for (first, second, last) in [
        (&now, &now, 165),
        (&now, &back, 165),
        (&back, &now, 165),
        (&back, &back, 175),
    ] {
        // Pod a is on one server, pod b on the other.
        for (bound, want) in [("> 2", A_AND_B), ("< 2", b_and_a)] {
            let query = format!("compare({first}, {second} {bound})");
            let reply = fixture.ask(Reads::Level, &query, &hours).await;
            let want = |step| if step <= last { want } else { &[][..] };
            failures.answer(&query, &reply, &hours, want, &[]);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// Two arguments that are not the same aggregation are two: each has its own
/// groups and its own series.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_two_different_aggregations() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let m5: &[Row4] = &[
        ("zone", "z1", 1., 0.3),
        ("zone", "z2", 0., 0.7),
        ("route", "/cart", 0., 0.55),
        ("route", "/pay", 1., 0.45),
    ];
    let default: &[Row4] = &[
        ("pod", "p3", 0., 1.),
        ("pod", "p1", 0.75, 0.),
        ("pod", "p2", 0.25, 0.),
    ];
    let other: &[Row4] = &[
        ("pod", "p1", 0., 1.),
        ("pod", "p2", 0.75, 0.),
        ("pod", "p3", 0.25, 0.),
    ];
    let of_three: &[Row4] = &[
        ("pod", "p1", 1., 0.),
        ("pod", "p2", 0., 0.5),
        ("pod", "p3", 0., 0.5),
    ];
    // The divisor is read otherwise, so each side has a table of its own.
    let two_ratios = "compare(sum by (pod) (ratio_a / max_over_time(ratio_b[5m])), \
                      sum by (pod) (ratio_c / max_over_time(ratio_d[5m])) > 5)";
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for reads in BOTH {
        for (name, org, query, want) in [
            (
                "other groups",
                "",
                "compare(sum by (route, zone) (rate(routed[5m])), \
                 sum by (route, zone) (rate(routed_other[5m])) > 100)",
                m5,
            ),
            (
                "a count and a sum",
                "",
                "compare(count by (pod) (over), sum by (pod) (over) > 5)",
                P1_ALONE,
            ),
            (
                "a sum and a count",
                "",
                "compare(sum by (pod) (over > 5), count by (pod) (under))",
                &[],
            ),
            (
                "a ratio and a product",
                "",
                "compare(sum by (pod) (over / under), sum by (pod) (over * under) > 10)",
                P1_ALONE,
            ),
            ("two ratios", "", two_ratios, default),
            ("two ratios, the other tenant", "other", two_ratios, other),
            (
                "a type among the labels",
                "",
                "compare(sum by (pod) (typed_a / typed_b), \
                 sum by (pod) (typed_a or typed_b) > 3)",
                P1_ALONE,
            ),
            (
                "more than two selectors",
                "",
                "compare(sum by (pod) (ratio_a or ratio_c), \
                 sum by (pod) (ratio_a + ratio_b + ratio_c) > 25)",
                of_three,
            ),
        ] {
            for params in [fixture.instant(), range.clone()] {
                let name = format!("{name}, {reads:?}, step {}", params.step_ms);
                let engine = fixture.engine(reads, |_| ()).await;
                let reply = fixture.ask_as(engine, org, query, &params).await;
                failures.answer(&name, &reply, &params, |_| want, &[]);
            }
        }
    }
    let reply = fixture.ask(Reads::Raw, two_ratios, &range).await;
    let sent = fixture.sent(&reply, 1).await;
    failures.sent("two ratios", &sent, [0, 0, 1, 0]);
    let tables = [
        "ids_lhs",
        "ids_rhs",
        "first_lhs",
        "first_rhs",
        "second_lhs",
        "second_rhs",
    ];
    for table in tables {
        let named = sent.texts.iter().any(|text| text.contains(table));
        failures.note(
            table,
            (!named).then(|| "  not in the statement".to_string()),
        );
    }
    fixture.finish().await;

    // At the level, the servers complete to minutes 40 and 45 of the hour.
    let fixture = Fixture::apart().await;
    let hour = fixture.minutes(125, 180, 1);
    let largest: &[Row4] = &[
        ("pod", "a", 1., 0.),
        ("pod", "b", 0., 0.5),
        ("pod", "c", 0., 0.5),
        ("zone", "z1", 1., 0.5),
        ("zone", "z2", 0., 0.5),
    ];
    for (query, want) in [
        (
            "compare(sum by (pod, zone) (plain), sum by (pod, zone) (rate(rising[5m])) > 2)",
            A_AND_B,
        ),
        (
            "compare(sum by (pod, zone) (rate(rising[5m])), sum by (pod, zone) (plain{zone=\"z1\"}))",
            A_AND_B,
        ),
        ("compare(sum by (pod, zone) (plain), alone)", A_AND_B),
        (
            "compare(plain, sum by (pod, zone) (rate(rising[5m])) > 2)",
            A_AND_B,
        ),
        (
            "compare(topk(3, rate(requests[5m])), rate(requests{zone=\"z1\"}[5m]))",
            M23,
        ),
        (
            "compare(rate(requests{status=\"200\"}[5m]), topk(1, rate(requests[5m])))",
            largest,
        ),
    ] {
        let reply = fixture.ask(Reads::Level, query, &hour).await;
        let want = |step| if step <= 40 { want } else { &[][..] };
        failures.answer(query, &reply, &hour, want, &[]);
        let sent = fixture.sent(&reply, 1).await;
        failures.sent(query, &sent, [0, 1, 0, 0]);
    }
    fixture.finish().await;
    failures.end();
}

/// A native histogram does to an argument what it does to its aggregation:
/// refused where that needs the samples, else left out or counted.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_aggregations_and_histograms() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let left_out: &[&str] = &["PromQL info: ignored histogram in max aggregation"];
    type Want = Result<&'static [Row4], &'static str>;
    let largest = "max by (zone) (m)";
    let cases: Vec<(String, Want)> = vec![
        (
            "compare(sum by (zone) (m), alone)".to_string(),
            Err("sum()"),
        ),
        (
            "compare(alone, sum by (zone) (m))".to_string(),
            Err("sum()"),
        ),
        (
            "compare(alone, sum by (zone) (rate(m[5m])))".to_string(),
            Err("sum() of rate()"),
        ),
        (
            "compare(sum by (pod) (mixed / over), over)".to_string(),
            Err("sum() of \"/\""),
        ),
        (format!("compare({largest}, {largest} > 2)"), Ok(ZONES)),
        (
            format!("compare(count by (zone) (place), {largest} > 2)"),
            Ok(ZONES),
        ),
        // The same, read for each argument by itself.
        (
            format!("compare({largest}, max by (zone) (m{{pod!=\"b\"}}) > 2)"),
            Ok(ZONES),
        ),
    ];
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for reads in BOTH {
        for (query, want) in &cases {
            let name = format!("{query}, {reads:?}");
            let reply = fixture.ask(reads, query, &range).await;
            match want {
                // Both arguments tell of it, and the notice is the second's,
                // whether one read gives both or not.
                Ok(want) => {
                    failures.answer(&name, &reply, &range, |_| want, left_out);
                    let second = &query[query.rfind("m").expect("a metric")..];
                    let second = match query.contains("pod!=") {
                        true => "m{",
                        false => second,
                    };
                    failures.points_at(&name, &reply, query, second);
                }
                Err(over) => {
                    let text =
                        format!("not yet supported: compare() over {over} of native histograms");
                    failures.refused(&name, &reply, &text);
                }
            }
            let sent = fixture.sent(&reply, 1).await;
            let want = match reads {
                Reads::Raw => [0, 0, 1, 0],
                Reads::Level => [0, 1, 1, 0],
            };
            failures.sent(&name, &sent, want);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// A native histogram that no step asked for reads is nobody's: the answer is
/// the one without it, as it is for the same aggregation by itself. One that a
/// step reads is refused.
#[tokio::test(flavor = "multi_thread")]
async fn compare_and_a_histogram_between_the_steps() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    // One sample for each series of them, at minute 30.
    for metric in ["requests", "routed", "over", "under"] {
        let at = fixture.from + 30 * MINUTE;
        fixture.histograms_at(metric, at).await;
    }
    let m5: &[Row4] = &[
        ("zone", "z1", 1., 0.3),
        ("zone", "z2", 0., 0.7),
        ("route", "/cart", 0., 0.55),
        ("route", "/pay", 1., 0.45),
    ];
    let sum = |of: &str| format!("sum by (route, zone) (rate(routed[5m]{of}))");
    let ratio = "sum by (pod) (rate(requests[5m]) / rate(requests[5m] offset 1m))";
    // What a step that reads the histogram is refused for; of a plain metric
    // the number after it is what a step reads.
    let cases: Vec<(String, &[Row4], Option<&str>)> = vec![
        (of("requests"), M1, Some("rate()")),
        (
            format!("compare({sum}, {sum} > 100)", sum = sum("")),
            m5,
            Some("sum() of rate()"),
        ),
        (
            format!("compare({}, {} > 100)", sum(""), sum(" offset 1m")),
            m5,
            Some("sum() of rate()"),
        ),
        (
            "compare(sum by (pod) (over / under), max by (pod) (over) > 5)".to_string(),
            P1_ALONE,
            None,
        ),
        ("compare(over, over > 5)".to_string(), P1_ALONE, None),
    ];
    let mut failures = Failures::default();
    // Each step reads five or six minutes, ten apart from the next or more.
    let half = MINUTE / 2;
    let between = fixture.minutes(25, 60, 15);
    let unaligned = params(
        fixture.from + 25 * MINUTE + half,
        fixture.from + 56 * MINUTE,
        15 * MINUTE,
    );
    let read = fixture.minutes(18, 60, 15);
    let read_unaligned = params(
        fixture.from + 17 * MINUTE + half,
        fixture.from + 56 * MINUTE,
        15 * MINUTE,
    );
    for reads in BOTH {
        let twice = match reads {
            Reads::Raw => [0, 0, 1, 0],
            Reads::Level => [0, 1, 1, 0],
        };
        for (query, want, over) in &cases {
            for (name, asked) in [("between", &between), ("between, apart", &unaligned)] {
                let name = format!("{query}, {name}, {reads:?}");
                let reply = fixture.ask(reads, query, asked).await;
                failures.answer(&name, &reply, asked, |_| want, &[]);
                let sent = fixture.sent(&reply, 1).await;
                let one = match reads {
                    Reads::Raw => [0, 0, 1, 0],
                    Reads::Level => [0, 1, 0, 0],
                };
                failures.sent(&name, &sent, one);
            }
            let Some(over) = over else { continue };
            for (name, asked) in [("read", &read), ("read, apart", &read_unaligned)] {
                let name = format!("{query}, {name}, {reads:?}");
                let reply = fixture.ask(reads, query, asked).await;
                let text = format!("not yet supported: compare() over {over} of native histograms");
                failures.refused(&name, &reply, &text);
                let sent = fixture.sent(&reply, 1).await;
                failures.sent(&name, &sent, twice);
            }
        }
        // A level tells of the histogram, but not that an ordinary sample came
        // after it, nor that the query reads less than a level does.
        for (query, want) in [
            ("compare(over * 1, over * 1 > 5)", P1_ALONE),
            (
                "compare(rate(requests[1m]), rate(requests{status=~\"5..\"}[1m]))",
                M1,
            ),
            (
                "compare(sum by (pod) (over * 1), sum by (pod) (over) > 5)",
                P1_ALONE,
            ),
        ] {
            for (name, asked) in [("read", &read), ("read, apart", &read_unaligned)] {
                let name = format!("{query}, {name}, {reads:?}");
                let reply = fixture.ask(reads, query, asked).await;
                failures.answer(&name, &reply, asked, |_| want, &[]);
                let sent = fixture.sent(&reply, 1).await;
                failures.sent(&name, &sent, twice);
            }
        }
        // By itself the aggregation answers every step too.
        for (alone, series) in [("sum by (route) (rate(routed[5m]))", 2), (ratio, 3)] {
            let reply = fixture.ask(reads, alone, &between).await;
            let whole = matches!(&reply.answer, Ok((told, notes)) if notes.is_empty()
                && told.len() == series && told.iter().all(|one| one.3.len() == 3));
            let wrong = (!whole).then(|| format!("  {:?}", reply.answer));
            failures.note(format!("{alone}, {reads:?}"), wrong);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// At a level the histograms that count are those of the windows it reads: from
/// the start of the first, which can be before the request's own, to the last
/// step, which can be before the request's end.
#[tokio::test(flavor = "multi_thread")]
async fn compare_and_a_histogram_at_the_ends() {
    skip_unless_live!();
    let fixture = Fixture::apart().await;
    let half = MINUTE / 2;
    let at = |minute: i64| fixture.from + minute * MINUTE;
    fixture.histograms_at("stopping", at(60) + half).await;
    fixture.histograms_at("rising", at(175)).await;
    let mut failures = Failures::default();
    // The counters stand still from minute 61. The step at 63:30 reads the
    // minute before it, and at the level the five before 64, among them the
    // histogram's, which sends it to the samples. A short lookback, for a range
    // is fetched from a lookback before its start.
    let from_within = params(at(63) + half, at(93) + half, 10 * MINUTE);
    // Steps at 132, 144, 156 and 168. After them is a histogram that only one
    // at 180 would read. The level is built to minute 165.
    let past_the_last = fixture.minutes(132, 179, 12);
    let past_the_last_apart = params(at(132) + half, at(179), 12 * MINUTE);
    for (metric, range, asked, [raw_points, level_points], at_level) in [
        ("stopping", "1m", &from_within, [0, 0], [0, 1, 1, 0]),
        ("rising", "10m", &past_the_last, [4, 3], [0, 1, 0, 0]),
        ("rising", "10m", &past_the_last_apart, [4, 3], [0, 1, 0, 0]),
    ] {
        for (before, after) in [("", ""), ("sum by (pod, zone) (", ")")] {
            let rate = |of: &str| format!("{before}rate({metric}{of}[{range}]){after}");
            let query = format!("compare({}, {})", rate(""), rate("{zone=\"z1\"}"));
            for (reads, points, statements) in [
                (Reads::Raw, raw_points, [0, 0, 1, 0]),
                (Reads::Level, level_points, at_level),
            ] {
                let name = format!("{query}, from {}, {reads:?}", asked.start_ms - fixture.from);
                let engine = fixture.engine(reads, |_| ()).await;
                let engine = engine.with_lookback_ms(SCRAPE);
                let reply = fixture.ask_as(engine, "", &query, asked).await;
                let want = |step| if step < points { A_AND_B } else { &[][..] };
                failures.answer(&name, &reply, asked, want, &[]);
                let sent = fixture.sent(&reply, 1).await;
                failures.sent(&name, &sent, statements);
            }
        }
    }
    fixture.finish().await;
    failures.end();
}

/// At one fixed time a level is read up to the minute it is built to. All of
/// the first bucket read counts, the part before the start of the read too: a
/// float and then a histogram in it send the query to the samples.
#[tokio::test(flavor = "multi_thread")]
async fn compare_at_a_fixed_time_and_a_histogram_in_the_first_bucket() {
    skip_unless_live!();
    let fixture = Fixture::apart().await;
    let mut failures = Failures::default();
    // At minute 179 the 60 s level is read from 164:30 on, 14 and a half
    // minutes before, and is built to 165. The last float of `brief` is at
    // 164:15, so the samples of the five minutes before 179 have none.
    let fixed = (fixture.from + 179 * MINUTE) / 1000;
    let asked = fixture.minutes(170, 179, 3);
    let queries = [
        ("plain @ T", "brief @ T"),
        (
            "sum by (pod, zone) (plain @ T)",
            "sum by (pod, zone) (brief @ T)",
        ),
    ]
    .map(|(first, second)| format!("compare({first}, {second})").replace('T', &fixed.to_string()));
    for query in &queries {
        let reply = fixture.ask(Reads::Level, query, &asked).await;
        failures.answer(query, &reply, &asked, |_| A_AND_B, &[]);
        let sent = fixture.sent(&reply, 1).await;
        failures.sent(query, &sent, [0, 1, 0, 0]);
    }
    let at = fixture.from + 164 * MINUTE + SCRAPE + 5_000;
    fixture.histograms_at("brief", at).await;
    for query in &queries {
        for (reads, statements) in [(Reads::Raw, [0, 0, 1, 0]), (Reads::Level, [0, 1, 1, 0])] {
            let name = format!("{query}, a histogram, {reads:?}");
            let reply = fixture.ask(reads, query, &asked).await;
            failures.answer(&name, &reply, &asked, |_| &[], &[]);
            let sent = fixture.sent(&reply, 1).await;
            failures.sent(&name, &sent, statements);
        }
    }
    fixture.finish().await;
    failures.end();
}

/// What a wrong match in an argument says, `at` being a time of the request.
fn doubled(argument: &str, at: i64) -> String {
    let time = chrono::DateTime::from_timestamp_millis(at).expect("a time");
    format!(
        "compare(): the {argument} argument has more than one series for the same match group of \
         \"/\" at {}; ask it alone to see which",
        time.format("%Y-%m-%dT%H:%M:%SZ")
    )
}

/// A vector match with two series for one is told, with its argument and its
/// first step, and never read again to be told.
#[tokio::test(flavor = "multi_thread")]
async fn compare_tells_a_wrong_match() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let mut failures = Failures::default();
    let ratio = |by: &str| format!("sum by (pod) (matches / on (pod) ({by} > 0))");
    let (seventh, fourth) = (ratio("wrong_at_57"), ratio("wrong_at_54"));
    let none = "sum by (pod) (one_pod / on (pod) wrong_at_54)";
    let fixed = (fixture.from + 56 * MINUTE) / 1000;
    let at_fixed =
        format!("sum by (pod) (matches @ {fixed} / on (pod) (wrong_at_54 @ {fixed} > 0))");
    let instant = fixture.instant();
    let range = fixture.minutes(50, 59, 1);
    let minute = |minute: i64| fixture.from + minute * MINUTE;
    let sum = "sum by (pod) (matches)";
    let largest = "max by (pod) (m)";
    for reads in BOTH {
        for (name, query, argument, first) in [
            (
                "both",
                format!("compare({seventh}, {fourth})"),
                "second",
                54,
            ),
            (
                "the first",
                format!("compare({seventh}, {sum})"),
                "first",
                57,
            ),
            (
                "the second",
                format!("compare({sum}, {fourth})"),
                "second",
                54,
            ),
            (
                "both the same",
                format!("compare({fourth}, {fourth} > 1)"),
                "first",
                54,
            ),
            (
                "without a group",
                format!("compare({none}, {sum})"),
                "first",
                50,
            ),
            (
                "without a group, both",
                format!("compare({none}, {none})"),
                "first",
                50,
            ),
            (
                "at a fixed time",
                format!("compare({sum}, {at_fixed})"),
                "second",
                50,
            ),
            (
                "beside a histogram left out",
                format!("compare({largest}, {fourth})"),
                "second",
                54,
            ),
        ] {
            let name = format!("{name}, {reads:?}");
            let reply = fixture.ask(reads, &query, &range).await;
            failures.refused(&name, &reply, &doubled(argument, minute(first)));
            let sent = fixture.sent(&reply, 1).await;
            let want = match (reads, name.contains("histogram")) {
                (Reads::Raw, _) => [0, 0, 1, 0],
                (Reads::Level, false) => [0, 1, 0, 0],
                (Reads::Level, true) => [0, 1, 1, 0],
            };
            failures.sent(&name, &sent, want);
            let reply = fixture.ask(reads, &query, &instant).await;
            // At one step, the first argument's is told.
            let argument = if name.starts_with("both") {
                "first"
            } else {
                argument
            };
            let text = doubled(argument, fixture.end);
            failures.refused(&format!("{name}, instant"), &reply, &text);
        }
        let met = "sum by (pod) (mixed / on (pod) wrong_at_54)";
        for query in [
            format!("compare({met}, {sum})"),
            format!("compare({sum}, {met})"),
        ] {
            let reply = fixture.ask(reads, &query, &range).await;
            let text = "not yet supported: compare() over sum() of \"/\" of native histograms";
            failures.refused(&format!("{query}, {reads:?}"), &reply, text);
        }
        for alone in [&seventh, &fourth, &none.to_string(), &at_fixed] {
            let reply = fixture.ask(reads, alone, &range).await;
            let wrong = reply.answer.is_ok().then(|| "  answered alone".to_string());
            failures.note(format!("{alone}, {reads:?}"), wrong);
        }
    }
    fixture.finish().await;

    let fixture = Fixture::apart().await;
    let minute = |minute: i64| fixture.from + minute * MINUTE;
    let hours = fixture.minutes(0, 180, 1);
    let both = |metric: &str| {
        let ratio = ratio(metric);
        [
            (format!("compare({sum}, {ratio})"), "second"),
            (format!("compare({ratio}, {sum} > 5)"), "first"),
        ]
    };
    // After the end every server has built to, and between two steps, it is
    // nobody's.
    let between = params(minute(60) + MINUTE / 2, minute(64) + MINUTE / 2, 2 * MINUTE);
    let late = [both("wrong_late"), both("wrong_back offset 10m")];
    for (query, argument) in late.into_iter().flatten() {
        let reply = fixture.ask(Reads::Level, &query, &hours).await;
        let last = last_minute(&reply, &hours).or(reply.answer.is_ok().then_some(165));
        let wrong = (last != Some(165)).then(|| format!("  {last:?}: {:?}", reply.answer));
        failures.note(&query, wrong);
        let reply = fixture.ask(Reads::Raw, &query, &hours).await;
        failures.refused(&query, &reply, &doubled(argument, minute(168)));
    }
    for (query, _) in both("wrong_between") {
        let reply = fixture.ask(Reads::Level, &query, &between).await;
        let wrong = reply
            .answer
            .as_ref()
            .err()
            .map(|e| format!("  refused: {e}"));
        failures.note(&query, wrong);
    }
    for (query, argument) in both("wrong_asked") {
        let reply = fixture.ask(Reads::Level, &query, &between).await;
        let text = doubled(argument, minute(62) + MINUTE / 2);
        failures.refused(&query, &reply, &text);
        // Four steps are of the bucket that ends at minute 63: the first of
        // them is told.
        let quarters = params(minute(60) + MINUTE / 4, minute(64), MINUTE / 4);
        let reply = fixture.ask(Reads::Level, &query, &quarters).await;
        let text = doubled(argument, minute(62) + MINUTE / 4);
        failures.refused(&format!("{query}, quarters"), &reply, &text);
    }
    fixture.finish().await;
    failures.end();
}

const TYPE_OR_UNIT: &str = "sum() of this match of series with the label __type__ or __unit__";

/// What the database does not work out of an aggregation is refused before
/// its data is asked for.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_aggregations_is_refused() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    for (argument, text) in [
        ("sum(max by (rack) (up))", "sum() of max()"),
        ("count_values(\"v\", up)", "count_values()"),
        (
            "sum by (__name__) (rate(requests[5m]))",
            "sum() by the metric's name",
        ),
        ("sum(up + fill(0) memory_gib)", "sum() of \"+\" with fill"),
        (
            "sum by (node) (over * on (pod) group_left (node) (copied > 0))",
            "sum() with a copied label that changes within the range",
        ),
        (
            "topk(2, over * on (pod) group_left (node) copied)",
            "topk() with a copied label that changes within the range",
        ),
        ("sum by (pod) ((typed_a + typed_b) / matches)", TYPE_OR_UNIT),
        ("sum by (pod) (with_unit + matches + one_pod)", TYPE_OR_UNIT),
        ("sum by (__type__) (typed_a or typed_b)", TYPE_OR_UNIT),
    ] {
        for query in [
            format!("compare({argument}, sum(up))"),
            format!("compare(sum(up), {argument})"),
        ] {
            for reads in BOTH {
                let reply = fixture.ask(reads, &query, &range).await;
                let want = format!("not yet supported: compare() over {text}");
                failures.refused(&query, &reply, &want);
                let sent = fixture.sent(&reply, 0).await;
                failures.sent(&query, &sent, [0; 4]);
            }
        }
    }
    fixture.finish().await;
    failures.end();
}

/// An average is compared as the database works it out, raw and at the level,
/// in one statement. Three samples of 0.1 have an average just above 0.1 there,
/// by itself and in an argument, as `docs/api.md` §3.8 says.
#[tokio::test(flavor = "multi_thread")]
async fn compare_of_an_average() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let mut failures = Failures::default();
    let range = fixture.minutes(50, 60, 5);
    let average = "avg_over_time(tenth[3m])";
    let p1_is_selected: &[Row4] = &[
        ("pod", "p1", 1., 0.),
        ("pod", "p2", 0., 1.),
        ("zone", "z1", 1., 0.),
        ("zone", "z2", 0., 1.),
    ];
    let p2_is_selected: &[Row4] = &[
        ("pod", "p1", 0., 1.),
        ("pod", "p2", 1., 0.),
        ("zone", "z1", 0., 1.),
        ("zone", "z2", 1., 0.),
    ];
    let above = format!("{average} > 0.1");
    let over_all = "1 + 0 * tenth";
    for reads in BOTH {
        for (query, want) in [
            (
                format!("compare({over_all}, {average} > 0.05)"),
                p1_is_selected,
            ),
            (
                format!("compare({over_all}, {average} < 0.05)"),
                p2_is_selected,
            ),
            (
                format!("compare({over_all}, floor({average} * 20) > 1)"),
                p1_is_selected,
            ),
            // The documented case.
            (format!("compare({over_all}, {above})"), p1_is_selected),
            // By other readings than the average it is: p2 is selected by them.
            (
                format!("compare(1 + 0 * {average}, tenth < 0.05)"),
                p2_is_selected,
            ),
        ] {
            let name = format!("{query}, {reads:?}");
            let reply = fixture.ask(reads, &query, &range).await;
            failures.answer(&name, &reply, &range, |_| want, &[]);
            if reply.answer.is_err() {
                continue;
            }
            let sent = fixture.sent(&reply, 1).await;
            let one = match reads {
                Reads::Raw => [0, 0, 1, 0],
                Reads::Level => [0, 1, 0, 0],
            };
            failures.sent(&name, &sent, one);
        }
        // Alone it has the same last digit.
        let counted = format!("count({above})");
        let engine = fixture.engine(reads, |_| ()).await;
        let expr = parse(&counted).expect("a query");
        let told = engine.query(&tenant(""), &expr, &range).await;
        let (answer, _) = told.unwrap_or_else(|e| panic!("{counted}: {e}"));
        let QueryResult::Matrix(series) = answer else {
            panic!("{counted}: a range");
        };
        let counts: Vec<Vec<f64>> = series
            .iter()
            .map(|one| one.points.iter().map(|(_, count)| *count).collect())
            .collect();
        let wrong = (counts != [[1.; 3]]).then(|| format!("  {counts:?}"));
        failures.note(format!("{counted}, {reads:?}"), wrong);
    }
    fixture.finish().await;
    failures.end();
}

// ------------------------------------- windows over aggregates (issue #1171)

/// The stage of a window read as a chart.
const INNER_CHART: &str = "inner_chart";

/// Beside a `compare` a window is not read as a chart: the answer and the
/// statements are those of an engine that makes none. The windows here are
/// shorter than a day, from which on the level of 300 s is read, which this
/// fixture does not build.
#[tokio::test(flavor = "multi_thread")]
async fn compare_beside_a_window() {
    skip_unless_live!();
    let fixture = Fixture::cases().await;
    let instant = fixture.instant();
    let window = "max_over_time(sum(up)[5h:5m])";
    let query = format!("{} * on () group_left () {window}", of("requests"));
    let mut replies = Vec::new();
    for charts in [false, true] {
        let engine = fixture.engine(Reads::Level, |_| ()).await;
        let engine = match charts {
            true => engine,
            false => engine.without_charts(),
        };
        let reply = fixture.ask_as(engine, "", &query, &instant).await;
        let sent = fixture.sent(&reply, 2).await;
        replies.push((reply.answer, sent.told()));
    }
    // The window alone is read as a chart, so that its range is one of those
    // that are.
    let engine = fixture.engine(Reads::Level, |_| ()).await;
    let expr = parse(window).expect("parse");
    let alone = engine
        .query_explained(&tenant(""), &expr, &instant)
        .await
        .expect("the window alone")
        .2;
    fixture.finish().await;
    let [(before, sent_before), (now, sent_now)] = &replies[..] else {
        unreachable!("two engines");
    };
    let told = before.as_ref().expect("an answer");
    assert!(!told.0.is_empty(), "{told:?}");
    assert_eq!(now.as_ref().expect("an answer"), told);
    assert_eq!(sent_now, sent_before);
    let charts = alone
        .stages
        .iter()
        .filter(|stage| stage.name == INNER_CHART);
    assert_eq!(charts.count(), 1, "{:?}", alone.stages);
}

/// **T7**: a window over an aggregate whose series are on both shards gives
/// the whole sum from each server, for both tenants. Four series of 0.1 cores
/// and 1 GB each have 0.3 and 1.5 GB for five minutes, three hours before the
/// end; the second tenant's are twice that.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_is_the_same_from_each_server() {
    skip_unless_live!();
    let peak = 3 * 60;
    let mut made = Vec::new();
    for (org, scale) in [("", 1.), ("other", 2.)] {
        for number in 0..4 {
            let labels = format!("s=s{number}");
            let parts = |usual: f64, high: f64| {
                [
                    (0, usual * scale),
                    (peak, high * scale),
                    (peak + 5, usual * scale),
                ]
            };
            for one in [
                series(Kind::Counter, "cpu_total", &labels, &parts(0.1, 0.3)),
                series(Kind::Gauge, "mem_bytes", &labels, &parts(1e9, 1.5e9)),
            ] {
                made.push(Made { org, ..one });
            }
        }
    }
    let fixture = Fixture::new("window", &made, 6, [None, None]).await;
    let mut failures = Vec::new();
    for (server, config) in nodes(&fixture.db).into_iter().enumerate() {
        let engine = MetricsEngine::new(
            connect(config).await,
            Arc::clone(&fixture.cache),
            engine_config(&fixture.db),
        )
        .with_rollup_levels(Arc::clone(&fixture.slot));
        for (query, want) in [
            ("max_over_time(sum(rate(cpu_total[5m]))[5h:5m])", 1.2),
            ("max_over_time(sum(mem_bytes)[5h:5m])", 6e9),
        ] {
            for (org, scale) in [("", 1.), ("other", 2.)] {
                let expr = parse(query).expect("parse");
                let answer = engine
                    .query_explained(&tenant(org), &expr, &fixture.instant())
                    .await;
                let (result, _, explain) = answer.expect("an answer");
                let QueryResult::Vector(vector) = result else {
                    panic!("{query}: {result:?}");
                };
                let got: Vec<f64> = vector.iter().map(|one| one.value).collect();
                let want = want * scale;
                let right = matches!(got[..], [got] if (got - want).abs() <= NEAR * want);
                let stages: Vec<&str> = explain.stages.iter().map(|stage| stage.name).collect();
                let pushed = stages.contains(&INNER_CHART) && stages.contains(&"pushed_aggregate");
                if !right || !pushed {
                    failures.push(format!(
                        "server {server}, {org:?}, {query}: {got:?}, want {want}, by {stages:?}"
                    ));
                }
            }
        }
    }
    fixture.finish().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
