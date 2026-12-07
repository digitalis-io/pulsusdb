//! Issue #494 part 1: on a cluster a log or trace landing insert goes through
//! its table's `Distributed` wrapper, keyed on `cityHash64(received_ms)`, so a
//! push and every resend the writer makes of that block reach one shard
//! whichever server receives them. The metrics landing insert names the bare
//! `metric_landing` and is not exercised here.
//!
//! Against the 2-shard fixture at `ci/clickhouse-cluster/compose.yaml`: shard
//! 1 has two replicas, shard 2 one. Each server is dialled directly, through
//! the variables `crates/pulsus-schema/tests/live_cluster.rs` reads, and each
//! case builds its own database with `schema/schema.sh` and `PULSUS_CLUSTER`.
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! docker compose -f ci/clickhouse-cluster/compose.yaml up -d
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-write --test live_cluster_landing
//! docker compose -f ci/clickhouse-cluster/compose.yaml down -v
//! ```
//!
//! Every case names its landing table with `landing_for(Some("_dist"))`, so
//! where the wrapper is absent it inserts into the bare table and fails on
//! the duplicate rather than on a missing table.
//!
//! **A push keyed to a shard.** The writer stamps `received_ms` from its own
//! clock, so a case that needs a push on a chosen shard sends it through
//! [`RecordingForwarder`], which stamps every row with [`SHARD1_MS`] or
//! [`SHARD2_MS`] before forwarding. Each case first asks the server which
//! shard the stamp selects: `cityHash64(toInt64(4102444800000)) % 2` is `0`,
//! the fixture's first shard, and `cityHash64(toInt64(4102444800001)) % 2` is
//! `1`, its second (measured on 26.8.21.10; both shards weigh 1).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{
    ChClient, ChConnConfig, ChEndpoint, ChError, ChProto, ChRow, Idempotency, QuerySettings, Row,
};
use pulsus_model::{ACTIVITY_BUCKET_MS, Date, Fingerprint, LabelSet, UnixNano};
use pulsus_write::writer::{
    BlockInserter, ChBlockInserter, LogLandingRow, LogPatternRow, LogWriter, MetricLandingRow,
    MetricWriter, MetricWriterTables, TraceLandingRow, TraceWriter, TraceWriterTables,
    WriterRuntime, WriterTables,
};
use pulsus_write::{
    ExemplarPoint, HistogramPoint, LogRow, LogSink, MetricPoint, MetricSink, ParsedLogs,
    ParsedMetrics, PushHeaders, SeriesRef, StreamRow, TraceSink,
};

const CLUSTER: &str = "pulsus_test_cluster";
const SUFFIX: &str = "_dist";

/// A stamp `cityHash64` sends to the fixture's first shard (2100-01-01, far
/// enough ahead that the landing table's TTL is not due).
const SHARD1_MS: i64 = 4_102_444_800_000;
/// A stamp `cityHash64` sends to the fixture's second shard.
const SHARD2_MS: i64 = 4_102_444_800_001;

static DB_POISON_LOGS: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_poison_logs");
static DB_POISON_TRACES: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_poison_traces");
static DB_POISON_METRICS: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_poison_metrics");
static DB_SPLIT_RESEND: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_split_resend");
static DB_SPLIT_OTHER_WRITER: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_split_other_writer");
static DB_CROSS_HOUR: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_cross_hour");
static DB_CROSS_HOUR_CONTROL: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_cross_hour_control");
static DB_REPLICA_FAILOVER: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_replica_failover");
static DB_SHARD_MISSING: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_shard_missing");
static DB_ZONE: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_write_it_routed_zone");
static DB_RESEND: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_resend");
static DB_RESEND_CONTROL: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_resend_control");
static DB_BATCH_POISON: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_batch_poison");
static DB_DROP_REPLICA: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_drop_replica");
static DB_METRICS_BATCH: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_write_it_routed_metrics_batch");

/// One case at a time: each builds a clustered database through the
/// cluster's DDL queue, and 1-L6 reads the servers' query logs.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up to \
                 run this test (see crates/pulsus-write/tests/live_cluster_landing.rs for setup)"
            );
            return;
        }
    };
}

// -- the fixture --------------------------------------------------------

/// One server of the fixture: its host and HTTP port.
#[derive(Clone)]
struct Server {
    host: String,
    port: u16,
}

fn server(host_env: &str, default_host: &str, port_env: &str) -> Server {
    Server {
        host: std::env::var(host_env).unwrap_or_else(|_| default_host.to_string()),
        port: std::env::var(port_env)
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8123),
    }
}

/// Shard 1's first replica.
fn shard1() -> Server {
    server(
        "PULSUS_TEST_CH_SHARD1_HOST",
        "172.28.0.11",
        "PULSUS_TEST_CH_SHARD1_HTTP_PORT",
    )
}

/// Shard 1's second replica.
fn shard1b() -> Server {
    server(
        "PULSUS_TEST_CH_SHARD1B_HOST",
        "172.28.0.13",
        "PULSUS_TEST_CH_SHARD1B_HTTP_PORT",
    )
}

/// Shard 2's only replica.
fn shard2() -> Server {
    server(
        "PULSUS_TEST_CH_SHARD2_HOST",
        "172.28.0.12",
        "PULSUS_TEST_CH_SHARD2_HTTP_PORT",
    )
}

fn config(servers: &[(&Server, Option<&str>)], db: &str) -> ChConnConfig {
    let first = servers[0].0;
    ChConnConfig {
        server: first.host.clone(),
        http_port: first.port,
        database: db.to_string(),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(30),
        endpoints: if servers.len() > 1 || servers[0].1.is_some() {
            servers
                .iter()
                .map(|(s, zone)| ChEndpoint {
                    host: s.host.clone(),
                    http_port: s.port,
                    zone: zone.map(str::to_string),
                })
                .collect()
        } else {
            Vec::new()
        },
        ..ChConnConfig::default()
    }
}

async fn client(servers: &[(&Server, Option<&str>)], db: &str) -> ChClient {
    ChClient::new(config(servers, db))
        .await
        .expect("connect to the fixture")
}

/// One client per server of the fixture, each bound to `db`.
struct Nodes {
    s1a: ChClient,
    s1b: ChClient,
    s2: ChClient,
}

impl Nodes {
    async fn of(db: &str) -> Self {
        Nodes {
            s1a: client(&[(&shard1(), None)], db).await,
            s1b: client(&[(&shard1b(), None)], db).await,
            s2: client(&[(&shard2(), None)], db).await,
        }
    }

    fn all(&self) -> [(&'static str, &ChClient); 3] {
        [
            ("shard 1, first replica", &self.s1a),
            ("shard 1, second replica", &self.s1b),
            ("shard 2", &self.s2),
        ]
    }
}

/// Builds `db` with `schema/schema.sh` and `PULSUS_CLUSTER`, through shard
/// 1's first replica, as `crates/pulsus-schema/tests/live_cluster.rs` does.
/// The script drops the database before it builds it.
fn build_schema(db: &str) {
    build_schema_at(db, &shard1(), true);
}

/// [`build_schema`] at `at`, clustered or single-node.
fn build_schema_at(db: &str, at: &Server, clustered: bool) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut cmd = std::process::Command::new("sh");
    cmd.arg(root.join("schema/schema.sh")).current_dir(&root);
    for (var, _) in std::env::vars() {
        if var.starts_with("PULSUS_") || var.starts_with("CLICKHOUSE_") {
            cmd.env_remove(var);
        }
    }
    cmd.env("CLICKHOUSE_SERVER", &at.host)
        .env("CLICKHOUSE_HTTP_PORT", at.port.to_string())
        .env("PULSUS_SCHEMA_WAIT_SECONDS", "30")
        .env("CLICKHOUSE_DB", db)
        .env("PULSUS_RETENTION_DAYS", "7");
    if clustered {
        cmd.env("PULSUS_CLUSTER", CLUSTER);
    }
    let out = cmd.output().expect("run schema.sh");
    assert_eq!(
        out.status.code(),
        Some(0),
        "schema.sh built {db}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

async fn drop_db(nodes: &Nodes, db: &str) {
    exec(
        &nodes.s1a,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER}' SYNC"),
    )
    .await;
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|e| panic!("execute failed: {e}\nSQL:\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct NumRow {
    n: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct TextRow {
    s: String,
}

/// The one `UInt64` `sql` answers, as column `n`.
async fn num(client: &ChClient, sql: &str) -> u64 {
    let mut stream = client
        .query_stream::<NumRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let row = stream
        .next()
        .await
        .unwrap_or_else(|| panic!("one row: {sql}"))
        .unwrap_or_else(|e| panic!("decode: {e}\nSQL:\n{sql}"));
    row.n
}

/// Every `String` `sql` answers, as column `s`.
async fn texts(client: &ChClient, sql: &str) -> Vec<String> {
    let mut stream = client
        .query_stream::<TextRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.unwrap_or_else(|e| panic!("decode: {e}\nSQL:\n{sql}")).s);
    }
    out
}

/// Two shards in the cluster as both shards' servers see it, and two
/// different servers answering: every claim here is about two shards.
async fn require_two_shards(nodes: &Nodes) {
    let mut hosts = Vec::new();
    for (name, client) in [("shard 1", &nodes.s1a), ("shard 2", &nodes.s2)] {
        let shards = num(
            client,
            &format!(
                "SELECT toUInt64(count(DISTINCT shard_num)) AS n FROM system.clusters \
                 WHERE cluster = '{CLUSTER}'"
            ),
        )
        .await;
        assert_eq!(shards, 2, "{name} reports {shards} shards in '{CLUSTER}'");
        hosts.extend(texts(client, "SELECT hostName() AS s").await);
    }
    assert_ne!(hosts[0], hosts[1], "one server answered for both shards");
}

/// Asserts that `fingerprint` selects the shard at `index` (0 is shard 1, 1
/// is shard 2): the key of `metric_landing`'s wrapper.
async fn assert_fingerprint_selects(client: &ChClient, fingerprint: u128, index: u64) {
    let got = num(
        client,
        &format!("SELECT toUInt64(cityHash64(toUInt128({fingerprint})) % 2) AS n"),
    )
    .await;
    assert_eq!(got, index, "cityHash64(toUInt128({fingerprint})) % 2");
}

/// The smallest fingerprint that selects the shard at `index`.
async fn fingerprint_on(client: &ChClient, index: u64) -> u128 {
    u128::from(
        num(
            client,
            &format!(
                "SELECT toUInt64(number) AS n FROM numbers(1000) \
                 WHERE cityHash64(toUInt128(number)) % 2 = {index} ORDER BY n LIMIT 1"
            ),
        )
        .await,
    )
}

/// The server's clock now, in microseconds since the epoch: the scale of
/// `system.query_log.query_start_time_microseconds`.
async fn server_now_us(client: &ChClient) -> u64 {
    num(
        client,
        "SELECT toUInt64(toUnixTimestamp64Micro(now64(6))) AS n",
    )
    .await
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy)]
struct LogCounts {
    ended: u64,
    pending: u64,
}

/// Waits until every statement `filter` selects in `client`'s
/// `system.query_log` has its ending row, and at least `at_least` have ended.
///
/// One `SYSTEM FLUSH LOGS` is not a barrier: a statement's `QueryFinish` row
/// can be queued after its client has the answer. Its `QueryStart` row is
/// queued before it runs, so once flushed it names every statement sent; an
/// execution is a `query_id` with its `query_start_time_microseconds`, which
/// both rows share. `filter` must not name `type`. Fails after 60 s.
async fn settle_query_log(client: &ChClient, filter: &str, at_least: u64) {
    let sql = format!(
        "SELECT toUInt64(countIf(e)) AS ended, toUInt64(countIf(s AND NOT e)) AS pending \
         FROM (SELECT query_id, max(type = 'QueryStart') AS s, \
                 max(type IN ('QueryFinish', 'ExceptionWhileProcessing', \
                              'ExceptionBeforeStart')) AS e \
               FROM system.query_log \
               WHERE ({filter}) AND query NOT LIKE '%system.query_log%' \
               GROUP BY query_id, query_start_time_microseconds)"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        exec(client, "SYSTEM FLUSH LOGS").await;
        let mut stream = client
            .query_stream::<LogCounts>(&sql, &QuerySettings::new())
            .await
            .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
        let counts = stream
            .next()
            .await
            .expect("one row")
            .expect("decode LogCounts");
        drop(stream);
        if counts.ended >= at_least && counts.pending == 0 {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "system.query_log did not settle within 60 s for {filter}: {counts:?}, \
             at least {at_least} expected"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Asserts that `ms` selects the shard at `index` (0 is shard 1, 1 is shard 2).
async fn assert_stamp_selects(client: &ChClient, ms: i64, index: u64) {
    let got = num(
        client,
        &format!("SELECT toUInt64(cityHash64(toInt64({ms})) % 2) AS n"),
    )
    .await;
    assert_eq!(got, index, "cityHash64({ms}) % 2");
}

/// Waits for every replicated table of `db` on `client` to catch up with its
/// replica set.
async fn sync_replicas(client: &ChClient, db: &str) {
    for table in texts(
        client,
        &format!("SELECT table AS s FROM system.replicas WHERE database = '{db}' ORDER BY s"),
    )
    .await
    {
        exec(client, &format!("SYSTEM SYNC REPLICA {db}.{table}")).await;
    }
}

async fn sync_everywhere(nodes: &Nodes, db: &str) {
    for (_, client) in nodes.all() {
        sync_replicas(client, db).await;
    }
}

// -- the writers' spool ------------------------------------------------

/// A spool root of this case's own, under the build's temporary directory.
fn spool_root(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "routed-landing-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("create the spool root");
    dir
}

/// How many record files the writer filed under `kind` (`uncertain`,
/// `poison`), in any table's directory.
fn spooled(root: &Path, kind: &str) -> usize {
    let Ok(tables) = std::fs::read_dir(root.join(kind)) else {
        return 0;
    };
    tables
        .flatten()
        .filter(|e| e.path().is_dir())
        .map(|t| {
            std::fs::read_dir(t.path())
                .map(|files| {
                    files
                        .flatten()
                        .filter(|f| f.path().extension().and_then(|x| x.to_str()) == Some("json"))
                        .count()
                })
                .unwrap_or(0)
        })
        .sum()
}

fn runtime(root: &Path, retries: u32) -> WriterRuntime {
    let mut runtime = WriterRuntime::from_config(&unbatched_config());
    runtime.spool_dir = root.to_path_buf();
    runtime.log_landing_retries = retries;
    runtime.metrics_landing_retries = retries;
    runtime.trace_landing_retries = retries;
    runtime.log_landing_inserters = 1;
    runtime.metrics_landing_inserters = 1;
    runtime.trace_landing_inserters = 1;
    runtime
}

fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

// -- the forwarding inserter -------------------------------------------

/// A landing row whose receive stamp a test may set.
trait Stamped: ChRow + Clone + Send + Sync + 'static {
    fn stamp(&mut self, ms: i64);
}

impl Stamped for LogLandingRow {
    fn stamp(&mut self, ms: i64) {
        self.received_ms = ms;
    }
}

impl Stamped for MetricLandingRow {
    fn stamp(&mut self, ms: i64) {
        self.received_ms = ms;
    }
}

impl Stamped for TraceLandingRow {
    fn stamp(&mut self, ms: i64) {
        self.received_ms = ms;
    }
}

/// One forwarded call: its table, the rows sent and the settings, token
/// included.
type Forwarded<R> = (String, Vec<R>, QuerySettings);

/// A `BlockInserter` over a `ChBlockInserter` that, when given a stamp, sets
/// every row's `received_ms` to it, then records each call's rows and
/// settings before forwarding them. Every attempt of one push carries the
/// stamp in force when it was sent, so a resend keeps its push's shard.
struct RecordingForwarder<R> {
    inner: ChBlockInserter,
    stamp: Mutex<Option<i64>>,
    sent: Mutex<Vec<Forwarded<R>>>,
}

impl<R: Stamped> RecordingForwarder<R> {
    fn new(client: Arc<ChClient>) -> Arc<Self> {
        Arc::new(RecordingForwarder {
            inner: ChBlockInserter::new(client),
            stamp: Mutex::new(None),
            sent: Mutex::new(Vec::new()),
        })
    }

    fn set_stamp(&self, ms: i64) {
        *self.stamp.lock().expect("stamp mutex") = Some(ms);
    }

    fn calls(&self) -> usize {
        self.sent.lock().expect("sent mutex").len()
    }

    fn last(&self) -> Forwarded<R> {
        self.sent
            .lock()
            .expect("sent mutex")
            .last()
            .cloned()
            .expect("at least one forwarded call")
    }
}

impl<R: Stamped> BlockInserter<R> for RecordingForwarder<R> {
    fn insert<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [R],
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        let empty = QuerySettings::new();
        let mut rows = rows.to_vec();
        if let Some(ms) = *self.stamp.lock().expect("stamp mutex") {
            rows.iter_mut().for_each(|r| r.stamp(ms));
        }
        self.sent.lock().expect("sent mutex").push((
            table.to_string(),
            rows.clone(),
            empty.clone(),
        ));
        Box::pin(async move { self.inner.insert_with(table, &rows, &empty).await })
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        rows: &'a [R],
        extra: &'a QuerySettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), ChError>> + Send + 'a>> {
        let mut rows = rows.to_vec();
        if let Some(ms) = *self.stamp.lock().expect("stamp mutex") {
            rows.iter_mut().for_each(|r| r.stamp(ms));
        }
        self.sent.lock().expect("sent mutex").push((
            table.to_string(),
            rows.clone(),
            extra.clone(),
        ));
        Box::pin(async move { self.inner.insert_with(table, &rows, extra).await })
    }
}

// -- fixtures ------------------------------------------------------------

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the clock is past the epoch")
            .as_millis(),
    )
    .expect("a representable millisecond stamp")
}

const SERVICE: &str = "checkout-api";

fn log_line(fingerprint: u128, ts_ns: i64, body: &str) -> LogRow {
    LogRow {
        service: SERVICE.to_string(),
        fingerprint: Fingerprint::from_raw(fingerprint),
        timestamp_ns: UnixNano(ts_ns),
        severity: 0,
        body: body.to_string(),
        structured_metadata: String::new(),
    }
}

fn log_stream(fingerprint: u128, ts_ns: i64) -> StreamRow {
    StreamRow {
        month: Date::start_of_month_utc(ts_ns).expect("a representable month"),
        fingerprint: Fingerprint::from_raw(fingerprint),
        service: SERVICE.to_string(),
        labels: LabelSet::from_normalized([
            ("service_name".to_string(), SERVICE.to_string()),
            ("env".to_string(), "production".to_string()),
        ])
        .0,
        updated_ns: ts_ns,
    }
}

/// One push of the given lines, all of one stream, with its registration.
fn log_push(fingerprint: u128, bodies: &[&str]) -> ParsedLogs {
    let ts_ns = now_ms() * 1_000_000;
    ParsedLogs {
        rows: bodies
            .iter()
            .map(|b| log_line(fingerprint, ts_ns, b))
            .collect(),
        streams: vec![log_stream(fingerprint, ts_ns)],
        ..Default::default()
    }
}

/// An OTLP span.
fn otlp_span(
    trace_id: u8,
    span_id: u8,
    name: &str,
    start_ns: u64,
    error: bool,
) -> opentelemetry_proto::tonic::trace::v1::Span {
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
    use opentelemetry_proto::tonic::trace::v1::{Span, Status};
    Span {
        trace_id: vec![trace_id; 16],
        span_id: vec![span_id; 8],
        name: name.to_string(),
        start_time_unix_nano: start_ns,
        end_time_unix_nano: start_ns + 1_000_000,
        attributes: vec![KeyValue {
            key: "http.method".to_string(),
            value: Some(AnyValue {
                value: Some(Value::StringValue("GET".to_string())),
            }),
            key_strindex: 0,
        }],
        status: error.then(|| Status {
            message: "failed".to_string(),
            code: 2,
        }),
        ..Default::default()
    }
}

/// One trace push of `spans`, under one resource whose `service.name` is a
/// string, decoded as a handler decodes it.
fn trace_push(
    spans: Vec<opentelemetry_proto::tonic::trace::v1::Span>,
) -> pulsus_write::ParsedTraceLanding {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue(SERVICE.to_string())),
                    }),
                    key_strindex: 0,
                }],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    pulsus_write::parse_trace_landing(&req).expect("the landing decode")
}

// -- 1-L1 and 1-L2: every attempt throws after the send -----------------

/// The scratch target a throwing view would write, and the view itself, on
/// every server: it throws on a marked row, so every insert carrying one
/// fails after the block was sent (code 395).
async fn throwing_view(nodes: &Nodes, db: &str, landing: &str, column: &str) {
    exec(
        &nodes.s1a,
        &format!(
            "CREATE TABLE {db}.poison_seen ON CLUSTER '{CLUSTER}' ({column} String) \
             ENGINE = MergeTree ORDER BY tuple()"
        ),
    )
    .await;
    exec(
        &nodes.s1a,
        &format!(
            "CREATE MATERIALIZED VIEW {db}.poison_mv ON CLUSTER '{CLUSTER}' TO {db}.poison_seen \
             AS SELECT {column} FROM {db}.{landing} \
             WHERE throwIf({column} = 'poison', 'a poison row') = 0"
        ),
    )
    .await;
}

/// The landing rows of `table` on shard 1 and on shard 2: what a push's
/// placement is read from. Shard 1 is read on its first replica after its
/// second has been synced into it.
async fn landing_per_shard(nodes: &Nodes, db: &str, table: &str) -> (u64, u64) {
    sync_everywhere(nodes, db).await;
    let sql = format!("SELECT count() AS n FROM {db}.{table}");
    (num(&nodes.s1a, &sql).await, num(&nodes.s2, &sql).await)
}

/// The push's landing rows are on at most one shard, and there once.
fn assert_once_on_one_shard(what: &str, per_shard: (u64, u64), rows: u64) {
    assert!(
        matches!(per_shard, (0, 0)) || per_shard == (rows, 0) || per_shard == (0, rows),
        "{what}: the push's {rows} landing rows must be on at most one shard, once; \
         shard 1 holds {}, shard 2 holds {}",
        per_shard.0,
        per_shard.1
    );
}

async fn assert_scratch_empty(nodes: &Nodes, db: &str) {
    for (name, client) in nodes.all() {
        assert_eq!(
            num(
                client,
                &format!("SELECT count() AS n FROM {db}.poison_seen")
            )
            .await,
            0,
            "{name}: the throwing view wrote nothing"
        );
    }
}

/// **1-L1.** A logs push whose every attempt throws after the send settles
/// `uncertain/`, and its landing block is on one shard, once — whichever
/// endpoint each attempt reached.
#[tokio::test]
async fn a_log_push_that_throws_on_every_attempt_lands_on_one_shard_once() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_POISON_LOGS.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    throwing_view(&nodes, db, "log_landing", "body").await;

    let root = spool_root("poison-logs");
    let both = Arc::new(client(&[(&shard1(), None), (&shard2(), None)], db).await);
    let forwarder = RecordingForwarder::<LogLandingRow>::new(both);
    let writer = LogWriter::with_landing_inserter_and_runtime(
        forwarder.clone(),
        runtime(&root, 2),
        WriterTables::landing_for(Some(SUFFIX)),
    );
    let answer = writer
        .admit_flush(
            &no_tenant(),
            log_push(
                11,
                &["request 1 completed", "poison", "request 2 completed"],
            ),
            PushHeaders::default(),
        )
        .expect("the queue has room")
        .await;
    writer.shutdown(Duration::from_secs(10)).await;

    assert!(answer.is_err(), "every attempt threw: {answer:?}");
    assert_eq!(forwarder.calls(), 3, "one send and two resends");
    assert_eq!(spooled(&root, "uncertain"), 1, "the push settled uncertain");
    let rows = forwarder.last().1.len() as u64;
    let per_shard = landing_per_shard(&nodes, db, "log_landing").await;
    assert_once_on_one_shard("log_landing", per_shard, rows);
    assert_scratch_empty(&nodes, db).await;
    let repeated = texts(
        &nodes.s1a,
        &format!("SELECT body AS s FROM {db}.log_samples{SUFFIX} GROUP BY body HAVING count() > 1"),
    )
    .await;
    assert!(repeated.is_empty(), "lines stored twice: {repeated:?}");

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

/// **1-L2.** As 1-L1, for a trace push of four spans, one named `poison`.
#[tokio::test]
async fn a_trace_push_that_throws_on_every_attempt_lands_on_one_shard_once() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_POISON_TRACES.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    throwing_view(&nodes, db, "trace_landing", "name").await;

    let root = spool_root("poison-traces");
    let both = Arc::new(client(&[(&shard1(), None), (&shard2(), None)], db).await);
    let forwarder = RecordingForwarder::<TraceLandingRow>::new(both);
    let writer = TraceWriter::with_inserters_and_runtime(
        forwarder.clone(),
        runtime(&root, 2),
        TraceWriterTables::landing_for(Some(SUFFIX)),
    );
    let start = u64::try_from(now_ms() - 60_000).expect("a positive stamp") * 1_000_000;
    let push = trace_push(vec![
        otlp_span(0xa1, 1, "GET /a", start, false),
        otlp_span(0xa1, 2, "GET /b", start, false),
        otlp_span(0xa1, 3, "poison", start, false),
        otlp_span(0xa1, 4, "GET /c", start, false),
    ]);
    let answer = writer
        .admit_flush(&no_tenant(), push, PushHeaders::default())
        .expect("the queue has room")
        .await;
    writer.shutdown(Duration::from_secs(10)).await;

    assert!(answer.is_err(), "every attempt threw: {answer:?}");
    assert_eq!(forwarder.calls(), 3, "one send and two resends");
    assert_eq!(spooled(&root, "uncertain"), 1, "the push settled uncertain");
    let rows = forwarder.last().1.len() as u64;
    let per_shard = landing_per_shard(&nodes, db, "trace_landing").await;
    assert_once_on_one_shard("trace_landing", per_shard, rows);
    assert_scratch_empty(&nodes, db).await;
    let spans = num(
        &nodes.s1a,
        &format!("SELECT count() AS n FROM {db}.spans{SUFFIX}"),
    )
    .await;
    assert!(spans <= 4, "the push has four spans and {spans} are stored");

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

// -- 2-L1, 2-L3, 2-L4: metrics placed by fingerprint (issue #494 part 1b) --

/// One metrics push: one float sample at `ms` per `(fingerprint, value)`, each
/// its own series named `name`.
fn metric_push_of(name: &str, series: &[(u128, f64)], ms: i64) -> ParsedMetrics {
    let mut batch = ParsedMetrics::default();
    for (i, (fingerprint, value)) in series.iter().enumerate() {
        let metric_name: Arc<str> = Arc::from(if series.len() > 1 && i > 0 {
            format!("{name}_{i}")
        } else {
            name.to_string()
        });
        let fingerprint = Fingerprint::from_raw(*fingerprint);
        batch.samples.push(MetricPoint {
            metric_name: metric_name.clone(),
            fingerprint,
            unix_milli: ms,
            value: *value,
        });
        batch.series.push(SeriesRef {
            metric_name,
            fingerprint,
            labels: LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]).0,
        });
    }
    batch
}

/// The metrics landing rows on each shard that are not on the shard their
/// fingerprint selects, and the rows stored more than once there: both must
/// be zero.
async fn assert_metrics_placed_by_fingerprint(nodes: &Nodes, db: &str) {
    sync_everywhere(nodes, db).await;
    for (index, (name, client)) in [("shard 1", &nodes.s1a), ("shard 2", &nodes.s2)]
        .into_iter()
        .enumerate()
    {
        let misplaced = num(
            client,
            &format!(
                "SELECT count() AS n FROM {db}.metric_landing \
                 WHERE cityHash64(fingerprint) % 2 != {index}"
            ),
        )
        .await;
        assert_eq!(
            misplaced, 0,
            "{name}: rows on a shard their fingerprint does not select"
        );
        let repeated = num(
            client,
            &format!(
                "SELECT count() AS n FROM (SELECT fingerprint, kind, unix_milli, count() AS c \
                 FROM {db}.metric_landing GROUP BY fingerprint, kind, unix_milli HAVING c > 1)"
            ),
        )
        .await;
        assert_eq!(repeated, 0, "{name}: a landing row stored twice");
    }
}

/// **2-L1.** As 1-L1, for a metrics push carrying a series named `poison`:
/// each of its landing rows at most once, on the shard its fingerprint
/// selects, and no sample twice.
#[tokio::test]
async fn a_metric_push_that_throws_on_every_attempt_is_placed_by_fingerprint() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_POISON_METRICS.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    throwing_view(&nodes, db, "metric_landing", "metric_name").await;

    let root = spool_root("poison-metrics");
    let both = Arc::new(client(&[(&shard1(), None), (&shard2(), None)], db).await);
    let forwarder = RecordingForwarder::<MetricLandingRow>::new(both);
    let writer = MetricWriter::with_landing_inserter_and_runtime(
        forwarder.clone(),
        runtime(&root, 2),
        ACTIVITY_BUCKET_MS,
        MetricWriterTables::landing_for(Some(SUFFIX)),
    );
    let ms = now_ms() - 60_000;
    let mut push = metric_push_of("up", &[(100, 1.0), (101, 1.0), (102, 1.0)], ms);
    push.samples[1].metric_name = Arc::from("poison");
    push.series[1].metric_name = Arc::from("poison");
    let answer = writer
        .admit_flush(&no_tenant(), push, PushHeaders::default())
        .expect("the queue has room")
        .await;
    writer.shutdown(Duration::from_secs(10)).await;

    assert!(answer.is_err(), "every attempt threw: {answer:?}");
    assert_eq!(forwarder.calls(), 3, "one send and two resends");
    assert_eq!(
        forwarder.last().0,
        format!("metric_landing{SUFFIX}"),
        "the writer names the wrapper"
    );
    // The scratch table is not asserted empty, as 1-L1's is: the push is one
    // block per shard, and the block on the shard without the poison row
    // commits, its view writing its rows there.
    assert_metrics_placed_by_fingerprint(&nodes, db).await;
    let repeated = texts(
        &nodes.s1a,
        &format!(
            "SELECT toString(fingerprint) AS s FROM {db}.metric_samples{SUFFIX} \
             GROUP BY fingerprint, unix_milli HAVING count() > 1"
        ),
    )
    .await;
    assert!(repeated.is_empty(), "samples stored twice: {repeated:?}");

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

/// A metrics push of two series, one per shard, each sample at the marked
/// value `13`, and a view on shard 2's server alone that throws on that
/// value. Returns the push and the two fingerprints, shard 1's first.
async fn split_push_with_a_refusing_shard(nodes: &Nodes, db: &str) -> (ParsedMetrics, u128, u128) {
    let on_shard1 = fingerprint_on(&nodes.s1a, 0).await;
    let on_shard2 = fingerprint_on(&nodes.s1a, 1).await;
    assert_fingerprint_selects(&nodes.s1a, on_shard1, 0).await;
    assert_fingerprint_selects(&nodes.s1a, on_shard2, 1).await;
    exec(
        &nodes.s2,
        &format!(
            "CREATE TABLE {db}.marked_seen (value Float64) ENGINE = MergeTree ORDER BY tuple()"
        ),
    )
    .await;
    exec(
        &nodes.s2,
        &format!(
            "CREATE MATERIALIZED VIEW {db}.marked_mv TO {db}.marked_seen \
             AS SELECT value FROM {db}.metric_landing \
             WHERE throwIf(value = 13, 'a marked value') = 0"
        ),
    )
    .await;
    let push = metric_push_of(
        "split_total",
        &[(on_shard1, 13.0), (on_shard2, 13.0)],
        now_ms() - 60_000,
    );
    (push, on_shard1, on_shard2)
}

/// Each fingerprint's samples, counted through `metric_samples`' wrapper.
async fn samples_of(nodes: &Nodes, db: &str, fingerprint: u128) -> u64 {
    sync_everywhere(nodes, db).await;
    num(
        &nodes.s1a,
        &format!(
            "SELECT count() AS n FROM {db}.metric_samples{SUFFIX} \
             WHERE fingerprint = toUInt128({fingerprint})"
        ),
    )
    .await
}

/// A `MetricWriter` over `servers`, inserting through `metric_landing`'s
/// wrapper.
async fn metric_writer_over(
    servers: &[(&Server, Option<&str>)],
    db: &str,
    root: &Path,
) -> MetricWriter {
    MetricWriter::with_landing_inserter_and_runtime(
        Arc::new(ChBlockInserter::new(Arc::new(client(servers, db).await))),
        runtime(root, 2),
        ACTIVITY_BUCKET_MS,
        MetricWriterTables::landing_for(Some(SUFFIX)),
    )
}

/// **2-L3.** A push whose series span both shards, shard 2 refusing its
/// block: answered the failure, shard 1's sample kept once, shard 2's not
/// stored. With the refusing view dropped, the same push sent again to the
/// same writer is admitted and answered `Ok`, and each series holds its
/// sample once.
#[tokio::test]
async fn a_split_push_resent_to_its_writer_stores_each_sample_once() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_SPLIT_RESEND.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    let (push, on_shard1, on_shard2) = split_push_with_a_refusing_shard(&nodes, db).await;

    let root = spool_root("split-resend");
    let writer = metric_writer_over(&[(&shard1(), None), (&shard2(), None)], db, &root).await;
    let answer = writer
        .admit_flush(&no_tenant(), push.clone(), PushHeaders::default())
        .expect("the queue has room")
        .await;
    assert!(answer.is_err(), "shard 2 refused its block: {answer:?}");
    assert_eq!(
        samples_of(&nodes, db, on_shard1).await,
        1,
        "shard 1 kept its sample"
    );
    assert_eq!(
        samples_of(&nodes, db, on_shard2).await,
        0,
        "shard 2 stored none"
    );

    exec(&nodes.s2, &format!("DROP TABLE {db}.marked_mv SYNC")).await;
    writer
        .admit_flush(&no_tenant(), push, PushHeaders::default())
        .expect("the retry is admitted")
        .await
        .expect("the retry is answered Ok");
    writer.shutdown(Duration::from_secs(10)).await;
    assert_eq!(
        samples_of(&nodes, db, on_shard1).await,
        1,
        "shard 1's sample once"
    );
    assert_eq!(
        samples_of(&nodes, db, on_shard2).await,
        1,
        "shard 2's sample once"
    );

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

/// **2-L4.** As 2-L3 to the drop; then the same push to a second writer, over
/// shard 2's endpoint alone: answered `Ok`, and each series holds its sample
/// once, since the token comes from the content and not from the writer.
#[tokio::test]
async fn a_split_push_resent_to_another_writer_stores_each_sample_once() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_SPLIT_OTHER_WRITER.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    let (push, on_shard1, on_shard2) = split_push_with_a_refusing_shard(&nodes, db).await;

    let root = spool_root("split-first-writer");
    let first = metric_writer_over(&[(&shard1(), None), (&shard2(), None)], db, &root).await;
    let answer = first
        .admit_flush(&no_tenant(), push.clone(), PushHeaders::default())
        .expect("the queue has room")
        .await;
    first.shutdown(Duration::from_secs(10)).await;
    assert!(answer.is_err(), "shard 2 refused its block: {answer:?}");
    exec(&nodes.s2, &format!("DROP TABLE {db}.marked_mv SYNC")).await;

    let other_root = spool_root("split-second-writer");
    let second = metric_writer_over(&[(&shard2(), None)], db, &other_root).await;
    second
        .admit_flush(&no_tenant(), push, PushHeaders::default())
        .expect("the queue has room")
        .await
        .expect("the second writer's push is answered Ok");
    second.shutdown(Duration::from_secs(10)).await;
    assert_eq!(
        samples_of(&nodes, db, on_shard1).await,
        1,
        "shard 1's sample once"
    );
    assert_eq!(
        samples_of(&nodes, db, on_shard2).await,
        1,
        "shard 2's sample once"
    );

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
    std::fs::remove_dir_all(&other_root).ok();
}

// -- 3a-L2: a metrics batch on two shards (issue #913 part 3a) -----------

/// Every `UInt64` `sql` answers, as column `n`.
async fn nums(client: &ChClient, sql: &str) -> Vec<u64> {
    let mut stream = client
        .query_stream::<NumRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.unwrap_or_else(|e| panic!("decode: {e}\nSQL:\n{sql}")).n);
    }
    out
}

/// The first `n` fingerprints that select the shard at `index`.
async fn fingerprints_on(client: &ChClient, index: u64, n: usize) -> Vec<u128> {
    let found = nums(
        client,
        &format!(
            "SELECT toUInt64(number) AS n FROM numbers(1000) \
             WHERE cityHash64(toUInt128(number)) % 2 = {index} ORDER BY n LIMIT {n}"
        ),
    )
    .await;
    assert_eq!(found.len(), n, "{n} fingerprints on shard index {index}");
    found.into_iter().map(u128::from).collect()
}

/// One push of the case: its name, and its two series, the first on shard
/// 1 and the second on shard 2, each one float sample at the case's stamp.
struct CasePush {
    name: &'static str,
    series: [(u128, f64); 2],
}

impl CasePush {
    fn parsed(&self, ms: i64) -> ParsedMetrics {
        metric_push_of(self.name, &self.series, ms)
    }
}

/// A `MetricWriter` over `server` alone, with a 1 s batch window, the
/// suppression index on and no resends: the case's writers A and B.
async fn batched_metric_writer(server: &Server, db: &str, root: &Path) -> MetricWriter {
    let mut runtime = runtime(root, 0);
    runtime.landing_batch = Duration::from_millis(1_000);
    runtime.ingest_dedup = true;
    MetricWriter::with_landing_inserter_and_runtime(
        Arc::new(ChBlockInserter::new(Arc::new(
            client(&[(server, None)], db).await,
        ))),
        runtime,
        ACTIVITY_BUCKET_MS,
        MetricWriterTables::landing_for(Some(SUFFIX)),
    )
}

/// Admits every push to `writer` before awaiting any answer, so they are
/// queued before a worker takes the first.
async fn admit_together(
    writer: &MetricWriter,
    tenant: &pulsus_model::Tenant,
    pushes: &[&CasePush],
    ms: i64,
) -> Vec<Result<(), String>> {
    let waits: Vec<_> = pushes
        .iter()
        .map(|p| {
            writer
                .admit_flush(tenant, p.parsed(ms), PushHeaders::default())
                .expect("the queue has room")
        })
        .collect();
    let mut out = Vec::new();
    for wait in waits {
        out.push(
            tokio::time::timeout(Duration::from_secs(60), wait)
                .await
                .expect("the push is answered")
                .map_err(|e| e.to_string()),
        );
    }
    out
}

/// For each push's two samples, as (copies on shard 1, copies on shard 2)
/// of the exact (fingerprint, timestamp, value bits).
async fn sample_copies(nodes: &Nodes, db: &str, push: &CasePush, ms: i64) -> [(u64, u64); 2] {
    sync_everywhere(nodes, db).await;
    let mut out = [(0, 0); 2];
    for (slot, (fingerprint, value)) in push.series.iter().enumerate() {
        let sql = format!(
            "SELECT toUInt64(count()) AS n FROM {db}.metric_samples \
             WHERE fingerprint = toUInt128('{fingerprint}') AND unix_milli = {ms} \
             AND reinterpretAsUInt64(value) = {}",
            value.to_bits()
        );
        out[slot] = (num(&nodes.s1a, &sql).await, num(&nodes.s2, &sql).await);
    }
    out
}

/// Asserts a push's copies: `on_own` of each sample on the shard its
/// fingerprint selects, and none on the other.
async fn assert_copies(
    nodes: &Nodes,
    db: &str,
    what: &str,
    push: &CasePush,
    ms: i64,
    on_own: (u64, u64),
) {
    let copies = sample_copies(nodes, db, push, ms).await;
    assert_eq!(
        copies,
        [(on_own.0, 0), (0, on_own.1)],
        "{what}: {}'s copies, as (shard 1, shard 2) for its shard-1 sample, then its shard-2 sample",
        push.name
    );
}

/// Each `metric_samples` part on `client`, as its fingerprints, sorted as
/// numbers and joined with commas; the parts sorted as text.
async fn part_fingerprints(client: &ChClient, db: &str) -> Vec<String> {
    let mut parts = texts(
        client,
        &format!(
            "SELECT arrayStringConcat(arrayMap(f -> toString(f), arraySort(groupArray(fingerprint))), ',') \
                    AS s \
             FROM {db}.metric_samples GROUP BY _part"
        ),
    )
    .await;
    parts.sort();
    parts
}

/// Every sample `metric_samples` on `client` holds, as
/// `org_id|fingerprint|unix_milli|value bits`, sorted, each copy its own
/// entry.
async fn sample_tuples(client: &ChClient, db: &str) -> Vec<String> {
    texts(
        client,
        &format!(
            "SELECT concat(org_id, '|', toString(fingerprint), '|', toString(unix_milli), '|', \
                    toString(reinterpretAsUInt64(value))) AS s \
             FROM {db}.metric_samples ORDER BY s"
        ),
    )
    .await
}

/// The initial `metric_landing_dist` inserts `client` started since
/// `since_us`, each settled: their distinct `query_id`s, and how many ended
/// in `ExceptionWhileProcessing`.
async fn initial_landing_inserts(client: &ChClient, db: &str, since_us: u64) -> (u64, u64) {
    let filter = format!(
        "is_initial_query AND current_database = '{db}' \
         AND startsWith(query, 'INSERT INTO `metric_landing{SUFFIX}`') \
         AND query_start_time_microseconds >= fromUnixTimestamp64Micro(toInt64({since_us}))"
    );
    settle_query_log(client, &filter, 1).await;
    let started = num(
        client,
        &format!(
            "SELECT toUInt64(uniqExact(query_id)) AS n FROM system.query_log \
             WHERE {filter} AND type = 'QueryStart'"
        ),
    )
    .await;
    let failed = num(
        client,
        &format!(
            "SELECT toUInt64(uniqExact(query_id)) AS n FROM system.query_log \
             WHERE {filter} AND type = 'ExceptionWhileProcessing'"
        ),
    )
    .await;
    (started, failed)
}

/// A metrics reader over the cluster's wrappers, through shard 1.
async fn cluster_reader(db: &str) -> (Arc<pulsus_read::LabelCache>, pulsus_read::MetricsEngine) {
    let cache = Arc::new(pulsus_read::LabelCache::new(
        client(&[(&shard1(), None)], db).await,
        pulsus_read::LabelCacheConfig {
            landing_table: format!("metric_landing{SUFFIX}"),
            feed_overlap_ms: 300_000,
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            db: db.to_string(),
            series_table: format!("metric_series{SUFFIX}"),
            labels_table: format!("metric_labels{SUFFIX}"),
            window_ms: 24 * 3_600_000,
            cache_max_series: 50_000,
            ttl: Duration::from_secs(60),
            staleness_multiplier: 3,
        },
    ));
    let engine = pulsus_read::MetricsEngine::new(
        client(&[(&shard1(), None)], db).await,
        Arc::clone(&cache),
        pulsus_read::MetricsConfig {
            max_replica_delay_secs: 5,
            skip_unavailable_shards: false,
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            db: db.to_string(),
            samples_table: format!("metric_samples{SUFFIX}"),
            hist_samples_table: format!("metric_hist_samples{SUFFIX}"),
            series_table: format!("metric_series{SUFFIX}"),
            labels_table: format!("metric_labels{SUFFIX}"),
            label_index_table: format!("metric_label_index{SUFFIX}"),
            label_values_table: "metric_label_values".to_string(),
            exemplars_table: format!("metric_exemplars{SUFFIX}"),
            metadata_table: "metric_metadata".to_string(),
            experimental_functions: false,
            max_metric_fanout: 1_000,
            max_cache_scan: 200_000,
            cache_max_series: 50_000,
            max_info_series: 100_000,
            max_samples: 50_000_000,
            distributed: true,
            grouped_push: true,
        },
    );
    (cache, engine)
}

/// Asserts `count_over_time` and `sum_over_time` over 5 m of each of the
/// push's series, read at `ms + 1 s`, are their one-copy values: one sample,
/// and its value.
async fn assert_one_copy_answers(
    reader: &(Arc<pulsus_read::LabelCache>, pulsus_read::MetricsEngine),
    tenant: &pulsus_model::Tenant,
    push: &CasePush,
    ms: i64,
) {
    let (cache, engine) = reader;
    cache
        .refresh_tenant(tenant)
        .await
        .expect("the label cache refreshes");
    let params = pulsus_read::MetricQueryParams {
        start_ms: ms + 1_000,
        end_ms: ms + 1_000,
        step_ms: 0,
        peer_view: None,
    };
    for (i, (_, value)) in push.series.iter().enumerate() {
        let name = if i == 0 {
            push.name.to_string()
        } else {
            format!("{}_{i}", push.name)
        };
        for (function, want) in [("count_over_time", 1.0), ("sum_over_time", *value)] {
            let query = format!("{function}({name}[5m])");
            let expr = pulsus_promql::parser::parse(&query).expect("parse");
            let (result, _) = engine
                .query(tenant, &expr, &params)
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            let got: Vec<f64> = match result {
                pulsus_read::QueryResult::Vector(v) => v.iter().map(|s| s.value).collect(),
                other => panic!("{query}: expected a vector, got {other:?}"),
            };
            assert_eq!(got, vec![want], "{query}: its one-copy value");
        }
    }
}

/// A push sent through the writer's remote-write handler: a [`CasePush`]
/// whose two series carry the `job` labels that place them, the first on
/// shard 1 and the second on shard 2.
struct HttpPush {
    push: CasePush,
    jobs: [String; 2],
}

impl HttpPush {
    /// The push `name` of value `value`: for each of its two series, the
    /// first `job` label whose fingerprint selects that series' shard, as
    /// `client` computes it.
    async fn on_both_shards(client: &ChClient, name: &'static str, value: f64) -> Self {
        let mut series = [(0u128, value); 2];
        let mut jobs = [String::new(), String::new()];
        for (slot, metric) in [name.to_string(), format!("{name}_1")].iter().enumerate() {
            for i in 0.. {
                let job = format!("j{i}");
                let fingerprint = pulsus_model::series_fingerprint(
                    metric,
                    &LabelSet::from_verbatim([("job".to_string(), job.clone())]),
                );
                let shard = num(
                    client,
                    &format!(
                        "SELECT toUInt64(cityHash64({}) % 2) AS n",
                        fingerprint.sql_literal()
                    ),
                )
                .await;
                // The value itself: `Fingerprint` serialises as its decimal.
                let fingerprint: u128 = serde_json::to_string(&fingerprint)
                    .expect("serialise")
                    .parse()
                    .expect("a decimal");
                if shard == slot as u64 {
                    series[slot] = (fingerprint, value + slot as f64 / 4.0);
                    jobs[slot] = job;
                    break;
                }
            }
        }
        HttpPush {
            push: CasePush { name, series },
            jobs,
        }
    }

    /// The remote-write body: each series one sample at `ms`.
    fn body(&self, ms: i64) -> Vec<u8> {
        use prost::Message;
        use pulsus_write::protocols::remote_write::{Label, Sample, TimeSeries, WriteRequest};
        let label = |name: &str, value: &str| Label {
            name: name.to_string(),
            value: value.to_string(),
        };
        let timeseries = self
            .push
            .series
            .iter()
            .zip(&self.jobs)
            .enumerate()
            .map(|(slot, ((_, value), job))| {
                let metric = if slot == 0 {
                    self.push.name.to_string()
                } else {
                    format!("{}_{slot}", self.push.name)
                };
                TimeSeries {
                    labels: vec![label("__name__", &metric), label("job", job)],
                    samples: vec![Sample {
                        value: *value,
                        timestamp: ms,
                    }],
                    histograms: vec![],
                    exemplars: vec![],
                }
            })
            .collect();
        let req = WriteRequest {
            timeseries,
            metadata: vec![],
        };
        snap::raw::Encoder::new()
            .compress_vec(&req.encode_to_vec())
            .expect("snappy")
    }
}

/// Sends every push to `writer`'s remote-write handler at once, under
/// tenant `org`, so all are queued before a worker takes the first, and
/// returns their HTTP statuses.
async fn post_together(
    writer: &MetricWriter,
    org: &str,
    pushes: &[&HttpPush],
    ms: i64,
) -> Vec<u16> {
    let posts = pushes.iter().map(|p| {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("Content-Encoding", "snappy".parse().expect("a header"));
        headers.insert(
            "Content-Type",
            "application/x-protobuf".parse().expect("a header"),
        );
        headers.insert("X-Scope-OrgID", org.parse().expect("a header"));
        let body = axum::body::Body::from(p.body(ms));
        async move {
            tokio::time::timeout(
                Duration::from_secs(60),
                pulsus_write::ingest_remote_write(writer, headers, body),
            )
            .await
            .expect("the push is answered")
            .status()
            .as_u16()
        }
    });
    futures::future::join_all(posts).await
}

/// **3a-L2.** On two shards, with writers A (over shard 1's server) and B
/// (over shard 2's), a 1 s window, the suppression index on and no resends:
/// (a) with merges stopped, four pushes admitted together are two initial
/// inserts and two `metric_samples` parts on each shard, each part holding
/// exactly P1 and P2 or P3 and P4, and every sample once on the shard its
/// fingerprint selects; (b) a push alone at A and again alone at B is stored
/// once; (c) alone at A then sharing a batch at B, twice, and sharing at A
/// instead, once, the suppression index answering it; (d) sharing at A then
/// alone at B, twice; (e) no read answer changes; (f) through A's
/// remote-write handler, a batch that one shard stores and the other
/// refuses is answered `500` and, sent again to A, `204`: stored twice on
/// the shard that kept it, once on the other, and no read answer changes.
#[tokio::test]
async fn a_metrics_batch_is_one_block_per_shard_and_a_lone_push_keeps_its_guard() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_METRICS_BATCH.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    let s1 = fingerprints_on(&nodes.s1a, 0, 13).await;
    let s2 = fingerprints_on(&nodes.s1a, 1, 13).await;
    let push = |name: &'static str, i: usize| CasePush {
        name,
        series: [(s1[i], 10.0 + i as f64), (s2[i], 100.0 + i as f64)],
    };
    let ms = now_ms() - 60_000;
    let root_a = spool_root("metrics-batch-a");
    let root_b = spool_root("metrics-batch-b");
    let a = batched_metric_writer(&shard1(), db, &root_a).await;
    let b = batched_metric_writer(&shard2(), db, &root_b).await;
    let none = no_tenant();

    // (a)
    for (_, server) in nodes.all() {
        exec(server, &format!("SYSTEM STOP MERGES {db}.metric_samples")).await;
    }
    let p_a = [
        push("l2a_0", 0),
        push("l2a_1", 1),
        push("l2a_2", 2),
        push("l2a_3", 3),
    ];
    let since = server_now_us(&nodes.s1a).await;
    let answers = admit_together(&a, &none, &p_a.iter().collect::<Vec<_>>(), ms).await;
    assert!(
        answers.iter().all(Result::is_ok),
        "(a) answered: {answers:?}"
    );
    assert_eq!(
        initial_landing_inserts(&nodes.s1a, db, since).await,
        (2, 0),
        "(a) four pushes admitted together are two initial inserts"
    );
    sync_everywhere(&nodes, db).await;
    for (slot, shard, server) in [(0, "shard 1", &nodes.s1a), (1, "shard 2", &nodes.s2)] {
        let pair = |i: usize, j: usize| {
            let mut fps = [p_a[i].series[slot].0, p_a[j].series[slot].0];
            fps.sort_unstable();
            format!("{},{}", fps[0], fps[1])
        };
        let mut want = vec![pair(0, 1), pair(2, 3)];
        want.sort();
        assert_eq!(
            part_fingerprints(server, db).await,
            want,
            "(a) {shard}: two parts, each exactly P1 and P2 or P3 and P4"
        );
        let mut want: Vec<String> = p_a
            .iter()
            .map(|p| {
                let (fingerprint, value) = p.series[slot];
                format!("|{fingerprint}|{ms}|{}", value.to_bits())
            })
            .collect();
        want.sort();
        assert_eq!(
            sample_tuples(server, db).await,
            want,
            "(a) {shard}: each of its samples once, under the suite's tenant, and no other"
        );
    }
    // A merge the servers queued while stopped would hold every later
    // `SYSTEM SYNC REPLICA` until it ran.
    for (_, server) in nodes.all() {
        exec(server, &format!("SYSTEM START MERGES {db}.metric_samples")).await;
    }

    // (b)
    let x_b = push("l2b", 4);
    assert!(admit_together(&a, &none, &[&x_b], ms).await[0].is_ok());
    assert!(admit_together(&b, &none, &[&x_b], ms).await[0].is_ok());
    assert_copies(&nodes, db, "(b) alone at A, alone at B", &x_b, ms, (1, 1)).await;

    // (c)
    let (x_c, y_c) = (push("l2c", 5), push("l2c_y", 6));
    assert!(admit_together(&a, &none, &[&x_c], ms).await[0].is_ok());
    let answers = admit_together(&b, &none, &[&x_c, &y_c], ms).await;
    assert!(
        answers.iter().all(Result::is_ok),
        "(c) answered: {answers:?}"
    );
    assert_copies(&nodes, db, "(c) alone at A, shared at B", &x_c, ms, (2, 2)).await;
    let (x_c2, y_c2) = (push("l2c2", 7), push("l2c2_y", 8));
    assert!(admit_together(&a, &none, &[&x_c2], ms).await[0].is_ok());
    let answers = admit_together(&a, &none, &[&x_c2, &y_c2], ms).await;
    assert!(
        answers.iter().all(Result::is_ok),
        "(c) answered: {answers:?}"
    );
    assert_copies(&nodes, db, "(c) alone at A, shared at A", &x_c2, ms, (1, 1)).await;

    // (d)
    let (x_d, y_d) = (push("l2d", 9), push("l2d_y", 10));
    let answers = admit_together(&a, &none, &[&x_d, &y_d], ms).await;
    assert!(
        answers.iter().all(Result::is_ok),
        "(d) answered: {answers:?}"
    );
    assert!(admit_together(&b, &none, &[&x_d], ms).await[0].is_ok());
    assert_copies(&nodes, db, "(d) shared at A, alone at B", &x_d, ms, (2, 2)).await;

    // (e)
    let reader = cluster_reader(db).await;
    assert_one_copy_answers(&reader, &none, &x_c, ms).await;
    assert_one_copy_answers(&reader, &none, &x_d, ms).await;

    // (f)
    let tenant = pulsus_model::Tenant::from_header(
        Some(&axum::http::HeaderValue::from_static("l2f")),
        false,
    )
    .expect("tenant l2f");
    exec(
        &nodes.s2,
        &format!("CREATE TABLE {db}.l2f_seen (org_id String) ENGINE = MergeTree ORDER BY tuple()"),
    )
    .await;
    exec(
        &nodes.s2,
        &format!(
            "CREATE MATERIALIZED VIEW {db}.l2f_mv TO {db}.l2f_seen \
             AS SELECT org_id FROM {db}.metric_landing \
             WHERE throwIf(org_id = 'l2f', 'a refused tenant') = 0"
        ),
    )
    .await;
    let x_f = HttpPush::on_both_shards(&nodes.s1a, "l2f", 11.0).await;
    let y_f = HttpPush::on_both_shards(&nodes.s1a, "l2f_y", 12.0).await;
    let since = server_now_us(&nodes.s1a).await;
    assert_eq!(
        post_together(&a, "l2f", &[&x_f, &y_f], ms).await,
        vec![500, 500],
        "(f) both answered a failure"
    );
    assert_eq!(
        initial_landing_inserts(&nodes.s1a, db, since).await,
        (1, 1),
        "(f) X and Y travel in one initial insert, which shard 2 refuses"
    );
    assert_copies(&nodes, db, "(f) after the failure", &x_f.push, ms, (1, 0)).await;
    assert_copies(&nodes, db, "(f) after the failure", &y_f.push, ms, (1, 0)).await;
    exec(&nodes.s2, &format!("DROP TABLE {db}.l2f_mv SYNC")).await;
    assert_eq!(
        post_together(&a, "l2f", &[&x_f, &y_f], ms).await,
        vec![204, 204],
        "(f) the retry is answered"
    );
    assert_copies(&nodes, db, "(f) after the retry", &x_f.push, ms, (2, 1)).await;
    assert_copies(&nodes, db, "(f) after the retry", &y_f.push, ms, (2, 1)).await;
    assert_one_copy_answers(&reader, &tenant, &x_f.push, ms).await;
    assert_one_copy_answers(&reader, &tenant, &y_f.push, ms).await;

    a.shutdown(Duration::from_secs(10)).await;
    b.shutdown(Duration::from_secs(10)).await;
    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root_a).ok();
    std::fs::remove_dir_all(&root_b).ok();
}

// -- 1-L4 to 1-L6: where the block goes ---------------------------------

/// The `kind = 0` rows `client` holds for `body` in `db.log_landing`.
async fn lines_with_body(client: &ChClient, db: &str, body: &str) -> u64 {
    num(
        client,
        &format!("SELECT count() AS n FROM {db}.log_landing WHERE kind = 0 AND body = '{body}'"),
    )
    .await
}

/// **1-L4.** With `log_landing` detached on shard 1's second replica alone,
/// pushes keyed to shard 1 through that replica are stored on its peer:
/// the coordinator's own replica is not special.
#[tokio::test]
async fn a_push_through_a_replica_without_the_table_is_stored_on_its_peer() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_REPLICA_FAILOVER.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    assert_stamp_selects(&nodes.s1a, SHARD1_MS, 0).await;
    exec(&nodes.s1b, &format!("DETACH TABLE {db}.log_landing")).await;

    let root = spool_root("replica-failover");
    let only_1b = Arc::new(client(&[(&shard1b(), None)], db).await);
    let forwarder = RecordingForwarder::<LogLandingRow>::new(only_1b);
    forwarder.set_stamp(SHARD1_MS);
    let writer = LogWriter::with_landing_inserter_and_runtime(
        forwarder.clone(),
        runtime(&root, 3),
        WriterTables::landing_for(Some(SUFFIX)),
    );
    let bodies: Vec<String> = (0..4).map(|i| format!("failover push {i}")).collect();
    let mut answers = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        answers.push(
            writer
                .admit_flush(
                    &no_tenant(),
                    log_push(20 + i as u128, &[body.as_str()]),
                    PushHeaders::default(),
                )
                .expect("the queue has room")
                .await,
        );
    }
    writer.shutdown(Duration::from_secs(10)).await;
    exec(&nodes.s1b, &format!("ATTACH TABLE {db}.log_landing")).await;

    for (body, answer) in bodies.iter().zip(&answers) {
        assert!(answer.is_ok(), "{body}: answered {answer:?}");
    }
    sync_everywhere(&nodes, db).await;
    for (name, client) in [
        ("shard 1, first replica", &nodes.s1a),
        ("shard 1, second replica", &nodes.s1b),
    ] {
        for body in &bodies {
            assert_eq!(
                lines_with_body(client, db, body).await,
                1,
                "{name} holds {body} once"
            );
        }
    }

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

/// **1-L5.** A push keyed to shard 2, whose only replica lacks
/// `log_landing`, is not stored anywhere else: every attempt fails, it
/// settles `uncertain/`, and once the table is back its recorded block and
/// token, resent, are stored once on shard 2.
#[tokio::test]
async fn a_push_keyed_to_a_shard_without_the_table_is_stored_nowhere_else() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_SHARD_MISSING.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    assert_stamp_selects(&nodes.s1a, SHARD2_MS, 1).await;
    exec(&nodes.s2, &format!("DETACH TABLE {db}.log_landing")).await;

    let root = spool_root("shard-missing");
    let only_1a = Arc::new(client(&[(&shard1(), None)], db).await);
    let forwarder = RecordingForwarder::<LogLandingRow>::new(only_1a.clone());
    forwarder.set_stamp(SHARD2_MS);
    let table = WriterTables::landing_for(Some(SUFFIX));
    let landing = table.landing.clone();
    let writer =
        LogWriter::with_landing_inserter_and_runtime(forwarder.clone(), runtime(&root, 2), table);
    let answer = writer
        .admit_flush(
            &no_tenant(),
            log_push(30, &["missing shard push"]),
            PushHeaders::default(),
        )
        .expect("the queue has room")
        .await;
    writer.shutdown(Duration::from_secs(10)).await;

    assert!(
        answer.is_err(),
        "a push keyed to a shard without the table must fail: {answer:?}"
    );
    assert_eq!(spooled(&root, "uncertain"), 1, "the push settled uncertain");
    let on_shard1 = num(
        &nodes.s1a,
        &format!("SELECT count() AS n FROM {db}.log_landing"),
    )
    .await;
    assert_eq!(on_shard1, 0, "nothing is stored on the receiving shard");
    exec(&nodes.s2, &format!("ATTACH TABLE {db}.log_landing")).await;
    sync_everywhere(&nodes, db).await;
    assert_eq!(
        num(
            &nodes.s2,
            &format!("SELECT count() AS n FROM {db}.log_landing")
        )
        .await,
        0,
        "nothing is stored on shard 2"
    );

    let (sent_to, rows, settings) = forwarder.last();
    assert_eq!(sent_to, &*landing);
    assert!(
        rows.iter().all(|r| r.received_ms == SHARD2_MS),
        "the recorded rows carry shard 2's stamp"
    );
    only_1a
        .insert_block_with(&landing, &rows, &settings)
        .await
        .expect("the resend is stored");
    sync_everywhere(&nodes, db).await;
    let landing_sql = format!("SELECT count() AS n FROM {db}.log_landing");
    assert_eq!(
        num(&nodes.s2, &landing_sql).await,
        rows.len() as u64,
        "the resend is on shard 2, once"
    );
    assert_eq!(num(&nodes.s1a, &landing_sql).await, 0, "and not on shard 1");
    assert_eq!(
        num(
            &nodes.s1a,
            &format!(
                "SELECT count() AS n FROM {db}.log_samples{SUFFIX} \
                 WHERE body = 'missing shard push'"
            )
        )
        .await,
        1,
        "its line is stored once"
    );

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

/// **1-L6.** With the zone preferring shard 1's endpoint, every insert is
/// coordinated by shard 1, and the pushes keyed to shard 2 are stored on
/// shard 2: the shard follows the key, not the zone.
#[tokio::test]
async fn the_shard_follows_the_key_and_not_the_zone() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_ZONE.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    assert_stamp_selects(&nodes.s1a, SHARD1_MS, 0).await;
    assert_stamp_selects(&nodes.s1a, SHARD2_MS, 1).await;

    // This run's own inserts: the query log keeps earlier runs' rows, under
    // this same database name.
    let since_s1 = server_now_us(&nodes.s1a).await;
    let since_s2 = server_now_us(&nodes.s2).await;

    let root = spool_root("zone");
    let mut cfg = config(&[(&shard1(), Some("a")), (&shard2(), Some("b"))], db);
    cfg.local_zone = Some("a".to_string());
    let zoned = Arc::new(ChClient::new(cfg).await.expect("connect"));
    let forwarder = RecordingForwarder::<LogLandingRow>::new(zoned);
    let writer = LogWriter::with_landing_inserter_and_runtime(
        forwarder.clone(),
        runtime(&root, 3),
        WriterTables::landing_for(Some(SUFFIX)),
    );
    let pushes = [
        ("zone push s1 0", SHARD1_MS),
        ("zone push s2 0", SHARD2_MS),
        ("zone push s1 1", SHARD1_MS),
        ("zone push s2 1", SHARD2_MS),
    ];
    for (i, (body, stamp)) in pushes.iter().enumerate() {
        forwarder.set_stamp(*stamp);
        writer
            .admit_flush(
                &no_tenant(),
                log_push(40 + i as u128, &[body]),
                PushHeaders::default(),
            )
            .expect("the queue has room")
            .await
            .unwrap_or_else(|e| panic!("{body}: {e:?}"));
    }
    writer.shutdown(Duration::from_secs(10)).await;

    // The landing inserts alone: the refreshable views' runs are initial
    // inserts in this database too, and name no landing table. Each node is
    // read for the inserts that started on it since this run began, once
    // each of them has its ending row in the log.
    let landing_inserts = |since: u64| {
        format!(
            "is_initial_query AND query_kind = 'Insert' \
             AND arrayExists(t -> startsWith(t, '{db}.log_landing'), tables) \
             AND toUInt64(toUnixTimestamp64Micro(query_start_time_microseconds)) >= {since}"
        )
    };
    for (name, client, since, want) in [
        ("shard 1 coordinated every insert", &nodes.s1a, since_s1, 4),
        ("shard 2 coordinated none", &nodes.s2, since_s2, 0),
    ] {
        let filter = landing_inserts(since);
        settle_query_log(client, &filter, want).await;
        assert_eq!(
            num(
                client,
                &format!(
                    "SELECT count() AS n FROM system.query_log \
                     WHERE type = 'QueryFinish' AND {filter}"
                ),
            )
            .await,
            want,
            "{name}"
        );
    }
    sync_everywhere(&nodes, db).await;
    for (body, stamp) in pushes {
        let (here, there) = if stamp == SHARD1_MS {
            (&nodes.s1a, &nodes.s2)
        } else {
            (&nodes.s2, &nodes.s1a)
        };
        assert_eq!(
            lines_with_body(here, db, body).await,
            1,
            "{body} on its shard"
        );
        assert_eq!(
            lines_with_body(there, db, body).await,
            0,
            "{body} not on the other"
        );
    }

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

// -- 1-L7: one block, one token, three servers --------------------------

/// The series 2-L2 and 2-L7 send: its fingerprint selects shard 2.
const METRIC_SERIES: u128 = 2004;

/// 2-L2's metrics block: two float samples and the registration of
/// [`METRIC_SERIES`], every row stamped `received_ms`.
fn metric_block(received_ms: i64) -> Vec<MetricLandingRow> {
    let org: Arc<str> = Arc::from("");
    let now = now_ms() - 60_000;
    let name: Arc<str> = Arc::from("http_requests_total");
    let fingerprint = Fingerprint::from_raw(METRIC_SERIES);
    let series = SeriesRef {
        metric_name: name.clone(),
        fingerprint,
        labels: LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]).0,
    };
    vec![
        MetricLandingRow::float_sample(
            &org,
            received_ms,
            &MetricPoint {
                metric_name: name.clone(),
                fingerprint,
                unix_milli: now,
                value: 1.0,
            },
        ),
        MetricLandingRow::float_sample(
            &org,
            received_ms,
            &MetricPoint {
                metric_name: name.clone(),
                fingerprint,
                unix_milli: now + 1_000,
                value: 2.0,
            },
        ),
        MetricLandingRow::series(
            &org,
            received_ms,
            &series,
            now - now % ACTIVITY_BUCKET_MS,
            0,
        ),
    ]
}

/// The two blocks 1-L7 sends, every row stamped [`SHARD1_MS`].
struct Blocks {
    logs: Vec<LogLandingRow>,
    traces: Vec<TraceLandingRow>,
}

fn blocks() -> Blocks {
    let org: Arc<str> = Arc::from("");
    let ms = SHARD1_MS;
    let now = now_ms() - 60_000;
    let ts_ns = now * 1_000_000;

    // Logs: three lines of one stream, its registration, one pattern of 3.
    let fingerprint = 7u128;
    let mut logs: Vec<LogLandingRow> = [
        "request 1 completed",
        "request 2 completed",
        "request 3 completed",
    ]
    .iter()
    .map(|b| LogLandingRow::line(&org, ms, &log_line(fingerprint, ts_ns, b)))
    .collect();
    logs.push(LogLandingRow::stream(
        &org,
        ms,
        &log_stream(fingerprint, ts_ns),
    ));
    logs.push(LogLandingRow::pattern(
        &org,
        ms,
        LogPatternRow {
            fingerprint: Fingerprint::from_raw(fingerprint),
            bucket_ns: ts_ns - ts_ns % 60_000_000_000,
            pattern: "request <_> completed".to_string(),
            level: pulsus_write::patterns::PatternLevel("info"),
            count: 3,
        },
    ));

    // Traces: two spans of one trace, one with status error, under one
    // resource whose service name is a string, each span carrying one string
    // attribute, so `service_bucket_resources` and `tag_bucket_values` are
    // written: one resource, and a tag name and a tag value for each of the
    // span attribute and the resource's `service.name`.
    let start = u64::try_from(ts_ns).expect("a positive stamp");
    let parsed = trace_push(vec![
        otlp_span(0xb7, 1, "GET /a", start, false),
        otlp_span(0xb7, 2, "GET /b", start + 1_000, true),
    ]);
    let mut traces: Vec<TraceLandingRow> = Vec::new();
    traces.extend(
        parsed
            .spans
            .into_iter()
            .map(|s| TraceLandingRow::span(&org, ms, s)),
    );
    traces.extend(
        parsed
            .resources
            .into_iter()
            .map(|r| TraceLandingRow::resource(&org, ms, r)),
    );
    traces.extend(
        parsed
            .tag_names
            .into_iter()
            .map(|t| TraceLandingRow::tag_name(&org, ms, t)),
    );
    traces.extend(
        parsed
            .tag_values
            .into_iter()
            .map(|t| TraceLandingRow::tag_value(&org, ms, t)),
    );
    Blocks { logs, traces }
}

/// How 1-L7 reads a derived table: through its wrapper, or bare on one
/// server once every replica is synced.
#[derive(Clone, Copy, Debug)]
enum Read {
    Wrapper,
    ClusterWide,
}

/// Every table each landing table's views write, and how 1-L7 reads it.
const DERIVED: &[(&str, Read)] = &[
    ("log_metrics_5s", Read::Wrapper),
    ("log_patterns", Read::Wrapper),
    ("log_samples", Read::Wrapper),
    ("log_streams", Read::Wrapper),
    ("log_streams_idx", Read::Wrapper),
    ("spans", Read::Wrapper),
    ("traces", Read::Wrapper),
    ("error_spans", Read::Wrapper),
    ("resources", Read::ClusterWide),
    ("tag_names", Read::ClusterWide),
    ("tag_values", Read::ClusterWide),
    ("tag_bucket_values", Read::ClusterWide),
    ("service_bucket_resources", Read::ClusterWide),
];

/// What `table` holds in `db`, read as `how` says: `sum(count)` for the two
/// tables that aggregate a count, `count()` for every other, with `FINAL`
/// where the engine replaces or aggregates.
async fn derived_count(nodes: &Nodes, db: &str, table: &str, how: Read) -> u64 {
    let engine = texts(
        &nodes.s1a,
        &format!(
            "SELECT engine AS s FROM system.tables WHERE database = '{db}' AND name = '{table}'"
        ),
    )
    .await
    .pop()
    .unwrap_or_else(|| panic!("{db}.{table} exists"));
    let final_ = if ["Replacing", "Aggregating", "Summing", "Collapsing"]
        .iter()
        .any(|e| engine.contains(e))
    {
        " FINAL"
    } else {
        ""
    };
    let measure = if table.starts_with("log_metrics_") || table == "log_patterns" {
        "toUInt64(sum(count))"
    } else {
        "count()"
    };
    match how {
        Read::Wrapper => {
            num(
                &nodes.s1a,
                &format!("SELECT {measure} AS n FROM {db}.{table}{SUFFIX}{final_}"),
            )
            .await
        }
        Read::ClusterWide => {
            num(
                &nodes.s1a,
                &format!("SELECT {measure} AS n FROM {db}.{table}{final_}"),
            )
            .await
        }
    }
}

/// Sends `rows` under `settings` to `table` through each of `clients`.
async fn send_through<R: ChRow>(
    clients: &[(&str, &ChClient)],
    table: &str,
    rows: &[R],
    settings: &QuerySettings,
) {
    for (name, client) in clients {
        client
            .insert_block_with(table, rows, settings)
            .await
            .unwrap_or_else(|e| panic!("{table} through {name}: {e}"));
    }
}

fn kinds<T>(rows: &[T], kind: impl Fn(&T) -> u8) -> Vec<u8> {
    let mut out: Vec<u8> = rows.iter().map(kind).collect();
    out.sort_unstable();
    out
}

/// **1-L7.** One block under one token, sent through shard 1's first
/// replica, then shard 1's second, then shard 2's server, is stored once,
/// on shard 1, and every table its views write holds exactly what one insert
/// of the same block into a fresh control database holds.
#[tokio::test]
async fn one_block_resent_through_every_server_is_stored_once_on_its_shard() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_RESEND.name();
    let control = DB_RESEND_CONTROL.name();
    build_schema(db);
    build_schema(control);
    let nodes = Nodes::of(db).await;
    let controls = Nodes::of(control).await;
    require_two_shards(&nodes).await;
    assert_stamp_selects(&nodes.s1a, SHARD1_MS, 0).await;

    let blocks = blocks();
    // 2-L2 (issue #494 part 1b): the metrics block's series selects shard 2
    // by fingerprint while its stamp selects shard 1.
    assert_fingerprint_selects(&nodes.s1a, METRIC_SERIES, 1).await;
    let metrics = metric_block(SHARD1_MS);
    assert_eq!(
        kinds(&metrics, |r| r.kind),
        vec![0, 0, 2],
        "the metrics block"
    );
    assert_eq!(
        kinds(&blocks.logs, |r| r.kind),
        vec![0, 0, 0, 1, 2],
        "the logs block"
    );
    assert_eq!(
        kinds(&blocks.traces, |r| r.row_kind),
        vec![0, 0, 1, 2, 2, 3, 3],
        "the traces block"
    );
    let max_rows = 1_048_576;
    let log_settings = QuerySettings::landing_insert("routed-l7-logs", max_rows);
    let trace_settings = QuerySettings::trace_landing_insert("routed-l7-traces", max_rows);
    let log_table = WriterTables::landing_for(Some(SUFFIX)).landing;
    let trace_table = TraceWriterTables::landing_for(Some(SUFFIX)).landing;

    let order = [
        ("shard 1, first replica", &nodes.s1a),
        ("shard 1, second replica", &nodes.s1b),
        ("shard 2", &nodes.s2),
    ];
    send_through(&order, &log_table, &blocks.logs, &log_settings).await;
    send_through(&order, &trace_table, &blocks.traces, &trace_settings).await;
    let metric_table = MetricWriterTables::landing_for(Some(SUFFIX)).landing;
    let metric_settings = QuerySettings::landing_insert("routed-l7-metrics", max_rows);
    send_through(&order, &metric_table, &metrics, &metric_settings).await;
    let once = [("control, shard 1", &controls.s1a)];
    send_through(&once, "log_landing", &blocks.logs, &log_settings).await;
    send_through(&once, "trace_landing", &blocks.traces, &trace_settings).await;

    sync_everywhere(&nodes, db).await;
    sync_everywhere(&controls, control).await;

    for (landing, rows) in [
        ("log_landing", blocks.logs.len() as u64),
        ("trace_landing", blocks.traces.len() as u64),
    ] {
        let sql = format!("SELECT count() AS n FROM {db}.{landing}");
        for (name, client) in [
            ("shard 1, first replica", &nodes.s1a),
            ("shard 1, second replica", &nodes.s1b),
        ] {
            assert_eq!(num(client, &sql).await, rows, "{name} holds {landing} once");
        }
        assert_eq!(
            num(&nodes.s2, &sql).await,
            0,
            "shard 2 holds none of {landing}"
        );
    }

    // 2-L2: the metrics rows sit on the shard their fingerprint selects,
    // once, whichever server received them.
    let sql = format!("SELECT count() AS n FROM {db}.metric_landing");
    for (name, client) in [
        ("shard 1, first replica", &nodes.s1a),
        ("shard 1, second replica", &nodes.s1b),
    ] {
        assert_eq!(
            num(client, &sql).await,
            0,
            "{name} holds none of metric_landing"
        );
    }
    assert_eq!(
        num(&nodes.s2, &sql).await,
        metrics.len() as u64,
        "shard 2 holds the metrics block once"
    );

    let mut want = std::collections::BTreeMap::new();
    for (table, how) in DERIVED {
        let got = derived_count(&nodes, db, table, *how).await;
        let expected = derived_count(&controls, control, table, *how).await;
        assert_eq!(got, expected, "{table} ({how:?}) against the control");
        want.insert(*table, expected);
    }
    for (table, n) in [
        ("log_samples", 3),
        ("spans", 2),
        ("error_spans", 1),
        ("resources", 1),
    ] {
        assert_eq!(want[table], n, "the control's {table}");
    }
    for table in ["tag_bucket_values", "service_bucket_resources"] {
        assert!(
            want[table] > 0,
            "the control's {table} is compared, not empty"
        );
    }

    drop_db(&nodes, db).await;
    drop_db(&controls, control).await;
}

// -- 2-L7: a resend in another landing hour (issue #494 part 1b) ---------

/// The seven tables a metrics content block's views write.
const CONTENT_TABLES: [&str; 7] = [
    "metric_samples",
    "metric_hist_samples",
    "metric_exemplars",
    "metric_series",
    "metric_labels",
    "metric_label_index",
    "metric_label_values",
];

/// 2-L7's block: [`METRIC_SERIES`]'s registration with two labels, two float
/// samples, one histogram sample and one exemplar, every row stamped
/// `received_ms`.
fn cross_hour_block(received_ms: i64, now: i64) -> Vec<MetricLandingRow> {
    let org: Arc<str> = Arc::from("");
    let name: Arc<str> = Arc::from("http_requests_total");
    let fingerprint = Fingerprint::from_raw(METRIC_SERIES);
    let series = SeriesRef {
        metric_name: name.clone(),
        fingerprint,
        labels: LabelSet::from_normalized([
            ("job".to_string(), "checkout".to_string()),
            ("instance".to_string(), "a".to_string()),
        ])
        .0,
    };
    let sample = |unix_milli: i64, value: f64| {
        MetricLandingRow::float_sample(
            &org,
            received_ms,
            &MetricPoint {
                metric_name: name.clone(),
                fingerprint,
                unix_milli,
                value,
            },
        )
    };
    vec![
        MetricLandingRow::series(
            &org,
            received_ms,
            &series,
            now - now % ACTIVITY_BUCKET_MS,
            0,
        ),
        sample(now, 1.0),
        sample(now + 1_000, 2.0),
        MetricLandingRow::hist_sample(
            &org,
            received_ms,
            &HistogramPoint {
                metric_name: name.clone(),
                fingerprint,
                unix_milli: now,
                histogram: pulsus_model::NativeHistogram {
                    counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                    schema: 0,
                    zero_threshold: 0.0,
                    zero_count: 0,
                    count: 3,
                    sum: 1.5,
                    positive_spans: vec![pulsus_model::Span {
                        offset: 1,
                        length: 3,
                    }],
                    negative_spans: vec![],
                    positive_buckets: vec![1, -1, 2],
                    negative_buckets: vec![],
                    custom_values: vec![],
                },
            },
        ),
        MetricLandingRow::exemplar(
            &org,
            received_ms,
            &ExemplarPoint {
                metric_name: name,
                fingerprint,
                unix_milli: now,
                value: 0.25,
                trace_id: std::array::from_fn(|i| i as u8 + 1),
                span_id: std::array::from_fn(|i| i as u8 + 17),
                labels: LabelSet::from_normalized([("a".to_string(), "b".to_string())]).0,
                histogram: false,
            },
        ),
    ]
}

/// Stops or starts merges of every content table of `db` on `client`.
async fn content_merges(client: &ChClient, db: &str, verb: &str) {
    for table in CONTENT_TABLES {
        exec(client, &format!("SYSTEM {verb} MERGES {db}.{table}")).await;
    }
}

/// **2-L7.** One content block under one token, sent through shard 1's first
/// replica, then two hours later — another landing partition — through
/// shard 2's server: `metric_landing` on shard 2 holds it twice, every table
/// the block's views write holds what one insert of it holds, counted raw
/// with merges stopped, and shard 1 holds nothing of the series.
#[tokio::test]
async fn a_resend_in_another_landing_hour_stores_no_derived_row_twice() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_CROSS_HOUR.name();
    let control = DB_CROSS_HOUR_CONTROL.name();
    build_schema(db);
    build_schema_at(control, &shard2(), false);
    let nodes = Nodes::of(db).await;
    let control_client = client(&[(&shard2(), None)], control).await;
    require_two_shards(&nodes).await;
    assert_fingerprint_selects(&nodes.s1a, METRIC_SERIES, 1).await;

    for (_, node) in nodes.all() {
        content_merges(node, db, "STOP").await;
    }
    content_merges(&control_client, control, "STOP").await;

    let now = now_ms() - 60_000;
    let first = cross_hour_block(4_102_444_800_000, now);
    let later = cross_hour_block(4_102_452_000_000, now);
    let table = MetricWriterTables::landing_for(Some(SUFFIX)).landing;
    let settings = QuerySettings::landing_insert("cross-hour-1", 1_048_576);
    send_through(
        &[("shard 1, first replica", &nodes.s1a)],
        &table,
        &first,
        &settings,
    )
    .await;
    send_through(&[("shard 2", &nodes.s2)], &table, &later, &settings).await;
    send_through(
        &[("control", &control_client)],
        "metric_landing",
        &first,
        &settings,
    )
    .await;
    sync_everywhere(&nodes, db).await;

    assert_eq!(
        num(
            &nodes.s2,
            &format!("SELECT count() AS n FROM {db}.metric_landing")
        )
        .await,
        2 * first.len() as u64,
        "shard 2's metric_landing holds the block twice, one per landing hour"
    );
    for table in CONTENT_TABLES {
        let got = if table == "metric_label_values" {
            num(&nodes.s2, &format!("SELECT count() AS n FROM {db}.{table}")).await
        } else {
            num(
                &nodes.s1a,
                &format!("SELECT count() AS n FROM {db}.{table}{SUFFIX}"),
            )
            .await
        };
        let want = num(
            &control_client,
            &format!("SELECT count() AS n FROM {control}.{table}"),
        )
        .await;
        assert!(want > 0, "the control's {table} is compared, not empty");
        assert_eq!(
            got, want,
            "{table}: raw rows against one insert of the block"
        );
    }
    for (name, client) in [
        ("shard 1, first replica", &nodes.s1a),
        ("shard 1, second replica", &nodes.s1b),
    ] {
        assert_eq!(
            num(
                client,
                &format!(
                    "SELECT count() AS n FROM {db}.metric_landing \
                     WHERE fingerprint = toUInt128({METRIC_SERIES})"
                ),
            )
            .await,
            0,
            "{name} holds nothing of the series"
        );
    }

    for (_, node) in nodes.all() {
        content_merges(node, db, "START").await;
    }
    content_merges(&control_client, control, "START").await;
    drop_db(&nodes, db).await;
    exec(
        &control_client,
        &format!("DROP DATABASE IF EXISTS {control} SYNC"),
    )
    .await;
}

/// The receive stamp the batch case's writer gives the next push it admits.
static RECEIVE_MS: AtomicI64 = AtomicI64::new(0);

/// The batch case's receive clock: [`RECEIVE_MS`].
fn chosen_receive_ms() -> i64 {
    RECEIVE_MS.load(Ordering::SeqCst)
}

/// **2-L2 (issue #494 part 2).** Pushes `A` and `B`, admitted inside one
/// window with receive stamps that select different shards, are one batch:
/// `B`'s poison line makes the batch throw on every attempt, so both are
/// answered the failure and filed `uncertain/`, and the batch is on one
/// shard, once — the first member's — with no line stored twice.
#[tokio::test]
async fn a_batch_whose_member_throws_fails_every_member_on_one_shard() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_BATCH_POISON.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;
    require_two_shards(&nodes).await;
    throwing_view(&nodes, db, "log_landing", "body").await;

    let root = spool_root("batch-poison");
    let both = Arc::new(client(&[(&shard1(), None), (&shard2(), None)], db).await);
    let forwarder = RecordingForwarder::<LogLandingRow>::new(both);
    let mut rt = runtime(&root, 2);
    rt.landing_batch = Duration::from_millis(1_000);
    rt.log_receive_clock = chosen_receive_ms;
    let writer = LogWriter::with_landing_inserter_and_runtime(
        forwarder.clone(),
        rt,
        WriterTables::landing_for(Some(SUFFIX)),
    );

    // The writer's clock gives `A` the stamp `a_ms`, a second before now so
    // the system clock never gives it, and `B` the first later millisecond
    // that selects the other shard.
    let a_ms = now_ms() - 1_000;
    let shard_of = |ms: i64| {
        let nodes = &nodes;
        async move {
            num(
                &nodes.s1a,
                &format!("SELECT toUInt64(cityHash64(toInt64({ms})) % 2) AS n"),
            )
            .await
        }
    };
    let a_shard = shard_of(a_ms).await;
    let mut b_ms = a_ms + 1;
    while shard_of(b_ms).await == a_shard {
        b_ms += 1;
    }
    assert!(
        b_ms < a_ms + 500,
        "a millisecond on the other shard inside the window"
    );
    RECEIVE_MS.store(a_ms, Ordering::SeqCst);
    let a = writer
        .admit_flush(
            &no_tenant(),
            log_push(21, &["batch A line 1", "batch A line 2"]),
            PushHeaders::default(),
        )
        .expect("the queue has room");
    RECEIVE_MS.store(b_ms, Ordering::SeqCst);
    let b = writer
        .admit_flush(
            &no_tenant(),
            log_push(22, &["batch B line 1", "poison"]),
            PushHeaders::default(),
        )
        .expect("the queue has room");
    let (a, b) = (a.await, b.await);
    writer.shutdown(Duration::from_secs(10)).await;

    assert!(
        a.is_err() && b.is_err(),
        "both are answered the failure: {a:?} {b:?}"
    );
    assert_eq!(
        forwarder.calls(),
        3,
        "one send and two resends of the batch"
    );
    assert_eq!(
        spooled(&root, "uncertain"),
        2,
        "one uncertain/ file per member"
    );
    let (_, rows, _) = forwarder.last();
    let bodies: Vec<&str> = rows
        .iter()
        .filter(|r| r.kind == LogLandingRow::KIND_LINE)
        .map(|r| r.body.as_str())
        .collect();
    assert_eq!(
        bodies,
        vec![
            "batch A line 1",
            "batch A line 2",
            "batch B line 1",
            "poison"
        ],
        "every attempt carries both members"
    );
    assert!(
        rows.iter().all(|r| r.received_ms == a_ms),
        "every row carries A's stamp"
    );
    let per_shard = landing_per_shard(&nodes, db, "log_landing").await;
    let want = rows.len() as u64;
    let on_a = if a_shard == 0 { (want, 0) } else { (0, want) };
    assert_eq!(
        per_shard, on_a,
        "log_landing holds A and B once each, all on A's shard"
    );
    assert_scratch_empty(&nodes, db).await;
    let repeated = texts(
        &nodes.s1a,
        &format!("SELECT body AS s FROM {db}.log_samples{SUFFIX} GROUP BY body HAVING count() > 1"),
    )
    .await;
    assert!(repeated.is_empty(), "lines stored twice: {repeated:?}");

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
}

/// The one-shard cluster whose first replica no host answers (issue #888),
/// defined beside `pulsus_test_cluster` in the fixture's `remote_servers.xml`.
const DROP_CLUSTER: &str = "pulsus_test_cluster_drop";

/// T9's P2 bound on the time a landing insert spends on the coordinator
/// outside the replica's own insert: one 100 ms try at the unreachable
/// replica fits well inside it.
const T9_HELD_MS: u64 = 1_000;

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct PollLagRow {
    lag_s: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct PollIdentityRow {
    ids: Vec<String>,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct FailedTriesRow {
    insert_tries: u64,
    polls_tried: u64,
    not_pinned: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct HeldInsertsRow {
    inserts: u64,
    unmatched: u64,
    tried: u64,
    held: u64,
    worst_hold_ms: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct InsertTimesRow {
    n: u64,
    p50_ms: u64,
    max_ms: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SlowestInsertRow {
    started: String,
    ms: u64,
    fail_tries: u64,
    replica_ms: u64,
    keeper_tx: u64,
}

/// The one row `sql` answers.
async fn one_row<R: ChRow>(client: &ChClient, sql: &str) -> R {
    let mut stream = client
        .query_stream::<R>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    stream
        .next()
        .await
        .expect("one row")
        .unwrap_or_else(|e| panic!("decode: {e}\nSQL:\n{sql}"))
}

/// Runs `sql` through `client.query_stream` and reads the stream to its
/// end, as the read cache's `fetch` does: the elapsed time and one result
/// cover the call, every row and the end of the stream.
async fn timed_poll<R: ChRow>(client: &ChClient, sql: &str) -> (Duration, Result<(), ChError>) {
    let start = std::time::Instant::now();
    let result = async {
        let mut stream = client.query_stream::<R>(sql, &QuerySettings::new()).await?;
        while let Some(row) = stream.next().await {
            row?;
        }
        Ok(())
    }
    .await;
    (start.elapsed(), result)
}

/// **T9 (issue #888).** With the first replica of the landing table's
/// shard an address no host answers, one pool of four keeps answering for
/// 20 s: 200 pushes at 10 a second through the writer, the read cache's
/// two every-replica poll statements every 5 s and a `/ready` probe every
/// second, all beside each other. No push fails, no landing insert spends
/// 1 s on the coordinator outside the replica's own insert, no probe fails,
/// and every connection try to the unreachable replica, by an insert or a
/// poll statement, waits 100 ms. Every push is stored once on both replicas
/// of the shard.
///
/// P2 subtracts the replica's own insert, not the gap between
/// acknowledgements: every landing insert makes about a dozen Keeper
/// transactions, so a Keeper or disk stall silences every push for its
/// length whether or not a replica is down.
#[tokio::test]
async fn pushes_keep_being_answered_while_a_replica_is_unreachable() {
    skip_unless_live!();
    let _serial = SERIAL.lock().await;
    let db = DB_DROP_REPLICA.name();
    build_schema(db);
    let nodes = Nodes::of(db).await;

    // The unanswered address, as the fixture's cluster names it.
    let drop_host = texts(
        &nodes.s1a,
        &format!(
            "SELECT host_address AS s FROM system.clusters \
             WHERE cluster = '{DROP_CLUSTER}' AND replica_num = 1"
        ),
    )
    .await
    .pop()
    .unwrap_or_else(|| panic!("the fixture defines no '{DROP_CLUSTER}'"));

    // S2: a connect to it times out inside the fixture's network.
    let probe = nodes
        .s1a
        .execute(
            &format!(
                "SELECT 1 FROM remote('{drop_host}:9000', system.one) \
                 SETTINGS connections_with_failover_max_tries = 1"
            ),
            &QuerySettings::new(),
            Idempotency::NonIdempotent,
        )
        .await;
    match probe {
        Err(err)
            if err
                .to_string()
                .contains("Timeout exceeded while connecting") => {}
        Err(err) => panic!("DROP did not time out on the fixture network: {err}"),
        Ok(()) => panic!("DROP did not time out on the fixture network: it answered"),
    }

    // S3: no error remembered for it, so the first inserts try it first.
    let deadline = std::time::Instant::now() + Duration::from_secs(130);
    loop {
        let errors = num(
            &nodes.s1a,
            &format!(
                "SELECT toUInt64(errors_count) AS n FROM system.clusters \
                 WHERE cluster = '{DROP_CLUSTER}' AND host_address = '{drop_host}'"
            ),
        )
        .await;
        if errors == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{drop_host}'s errors_count stayed at {errors} for 130 s"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    // S4, S5, S6.
    exec(
        &nodes.s1a,
        &format!(
            "CREATE TABLE {db}.log_landing_drop AS {db}.log_landing \
             ENGINE = Distributed('{DROP_CLUSTER}', '{db}', 'log_landing', cityHash64(received_ms))"
        ),
    )
    .await;
    let client = Arc::new(client(&[(&shard1(), None)], db).await);
    let root = spool_root("drop-replica");
    let mut rt = runtime(&root, 3);
    rt.log_landing_inserters = 4;
    let writer = Arc::new(LogWriter::with_landing_inserter_and_runtime(
        Arc::new(ChBlockInserter::new(client.clone())),
        rt,
        WriterTables::landing_for(Some("_drop")),
    ));

    let since = server_now_us(&nodes.s1a).await;
    let tail = pulsus_clickhouse::replica_connect_timeout_clause();
    let lag_sql = format!(
        "SELECT max(absolute_delay) AS lag_s FROM clusterAllReplicas('{DROP_CLUSTER}', system.replicas) \
         WHERE database = '{db}' AND startsWith(table, 'metric_') \
         SETTINGS skip_unavailable_shards = 1, {tail}"
    );
    let identity_sql = format!(
        "SELECT arraySort(groupUniqArray(toString(uuid))) AS ids \
         FROM clusterAllReplicas('{DROP_CLUSTER}', system.databases) WHERE name = '{db}' \
         SETTINGS skip_unavailable_shards = 1, {tail}"
    );

    type PushOutcome = (Duration, Result<(), String>);
    let pushes = {
        let writer = writer.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            let mut handles = Vec::with_capacity(200);
            for i in 0..200u32 {
                tick.tick().await;
                let writer = writer.clone();
                handles.push(tokio::spawn(async move {
                    let sent = std::time::Instant::now();
                    let body = format!("sustained {i}");
                    let result = match writer.admit_flush(
                        &no_tenant(),
                        log_push(1000 + u128::from(i), &[body.as_str()]),
                        PushHeaders::default(),
                    ) {
                        Ok(wait) => wait.await.map_err(|e| format!("{e:?}")),
                        Err(refusal) => Err(format!("refused at admission: {refusal:?}")),
                    };
                    (sent.elapsed(), result)
                }));
            }
            let mut out: Vec<PushOutcome> = Vec::with_capacity(200);
            for h in handles {
                out.push(h.await.expect("a push task panicked"));
            }
            out
        })
    };
    let poll = {
        let client = client.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(5));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut out = Vec::new();
            for _ in 0..4 {
                tick.tick().await;
                out.push(("lag", timed_poll::<PollLagRow>(&client, &lag_sql).await));
                out.push((
                    "identity",
                    timed_poll::<PollIdentityRow>(&client, &identity_sql).await,
                ));
            }
            out
        })
    };
    let ready = {
        let client = client.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            let mut out = Vec::new();
            for _ in 0..20 {
                tick.tick().await;
                let start = std::time::Instant::now();
                let answer = tokio::time::timeout(Duration::from_secs(2), client.ping()).await;
                out.push((start.elapsed(), answer));
            }
            out
        })
    };
    let pushes = pushes.await.expect("the push task");
    let poll = poll.await.expect("the poll task");
    let ready = ready.await.expect("the ready task");
    writer.shutdown(Duration::from_secs(10)).await;
    sync_everywhere(&nodes, db).await;

    let inserts = format!(
        "is_initial_query AND query_kind = 'Insert' AND has(tables, '{db}.log_landing_drop') \
         AND toUInt64(toUnixTimestamp64Micro(query_start_time_microseconds)) >= {since}"
    );
    let polls = format!(
        "is_initial_query AND query_kind = 'Select' \
         AND query LIKE '%clusterAllReplicas(''{DROP_CLUSTER}''%' \
         AND query NOT LIKE '%system.query_log%' \
         AND toUInt64(toUnixTimestamp64Micro(query_start_time_microseconds)) >= {since}"
    );
    settle_query_log(&nodes.s1a, &inserts, 200).await;
    settle_query_log(&nodes.s1a, &polls, 8).await;
    exec(&nodes.s1a, "SYSTEM FLUSH LOGS").await;

    let mut failures = Vec::new();
    // P1.
    for (i, (elapsed, result)) in pushes.iter().enumerate() {
        if let Err(e) = result {
            failures.push(format!("P1: push {i} failed after {elapsed:?}: {e}"));
        }
    }
    if pushes.len() != 200 {
        failures.push(format!("P1: {} pushes, 200 expected", pushes.len()));
    }
    // P2.
    let held: HeldInsertsRow = one_row(
        &nodes.s1a,
        &format!(
            "SELECT toUInt64(count()) AS inserts, \
                    toUInt64(countIf(c.n != 1)) AS unmatched, \
                    toUInt64(countIf(p.fail_tries > 0)) AS tried, \
                    toUInt64(countIf(c.n = 1 AND p.d_ms >= c.d_ms + {T9_HELD_MS})) AS held, \
                    toUInt64(max(if(c.n = 1, toUInt64(p.d_ms - least(p.d_ms, c.d_ms)), p.d_ms))) AS worst_hold_ms \
             FROM (SELECT query_id, query_duration_ms AS d_ms, \
                          ProfileEvents['DistributedConnectionFailTry'] AS fail_tries \
                   FROM system.query_log WHERE type = 'QueryFinish' AND {inserts}) AS p \
             LEFT JOIN (SELECT initial_query_id, count() AS n, max(query_duration_ms) AS d_ms \
                        FROM system.query_log \
                        WHERE type = 'QueryFinish' AND NOT is_initial_query AND query_kind = 'Insert' \
                          AND has(tables, '{db}.log_landing') \
                          AND event_time_microseconds >= fromUnixTimestamp64Micro(toInt64({since})) \
                        GROUP BY initial_query_id) AS c \
               ON c.initial_query_id = p.query_id \
             SETTINGS join_use_nulls = 0"
        ),
    )
    .await;
    if held.inserts != 200 {
        failures.push(format!(
            "P2: {} finished landing inserts, 200 expected",
            held.inserts
        ));
    }
    if held.unmatched != 0 {
        failures.push(format!(
            "P2: {} landing inserts have no single replica-side insert",
            held.unmatched
        ));
    }
    if held.tried == 0 {
        failures.push("P2: no insert tried the unreachable replica".to_string());
    }
    if held.held != 0 {
        failures.push(format!(
            "P2: {} of {} landing inserts spent {T9_HELD_MS} ms or more on the coordinator \
             outside the replica's insert, worst {} ms",
            held.held, held.inserts, held.worst_hold_ms
        ));
    }
    // P3.
    if ready.len() < 20 {
        failures.push(format!("P3: {} probes, at least 20 expected", ready.len()));
    }
    for (i, (elapsed, answer)) in ready.iter().enumerate() {
        if !matches!(answer, Ok(Ok(()))) {
            failures.push(format!("P3: probe {i} after {elapsed:?}: {answer:?}"));
        }
    }
    // P4.
    if poll.len() < 8 {
        failures.push(format!(
            "P4: {} poll statements, at least 8 expected",
            poll.len()
        ));
    }
    for (i, (name, (elapsed, result))) in poll.iter().enumerate() {
        if let Err(e) = result {
            failures.push(format!(
                "P4: poll {i} ({name}) failed after {elapsed:?}: {e}"
            ));
        }
    }
    // P6.
    let tries: FailedTriesRow = one_row(
        &nodes.s1a,
        &format!(
            "SELECT toUInt64(countIf(l.query_kind = 'Insert')) AS insert_tries, \
                    toUInt64(uniqExactIf(t.query_id, l.query_kind = 'Select')) AS polls_tried, \
                    toUInt64(countIf(t.message NOT LIKE '%connection timeout 100 ms)%')) AS not_pinned \
             FROM system.text_log AS t \
             INNER JOIN (SELECT DISTINCT query_id, query_kind FROM system.query_log \
                         WHERE ({inserts}) OR ({polls})) AS l ON t.query_id = l.query_id \
             WHERE t.event_time_microseconds >= fromUnixTimestamp64Micro(toInt64({since})) \
               AND t.message LIKE 'Connection failed at try%'"
        ),
    )
    .await;
    if tries.insert_tries == 0 {
        failures.push("P6: no insert tried the unreachable replica".to_string());
    }
    if tries.polls_tried != 8 {
        failures.push(format!(
            "P6: {} of 8 poll statements tried the unreachable replica",
            tries.polls_tried
        ));
    }
    if tries.not_pinned != 0 {
        failures.push(format!(
            "P6: {} failed connection tries did not use the 100 ms timeout",
            tries.not_pinned
        ));
    }
    // P5.
    let mut want: Vec<String> = (0..200).map(|i| format!("sustained {i}")).collect();
    want.sort();
    for (name, node) in [
        ("shard 1, first replica", &nodes.s1a),
        ("shard 1, second replica", &nodes.s1b),
    ] {
        let got = texts(
            node,
            &format!("SELECT body AS s FROM {db}.log_landing WHERE kind = 0 ORDER BY body"),
        )
        .await;
        if got != want {
            let mut diff = std::collections::BTreeMap::<&str, i64>::new();
            for body in &want {
                *diff.entry(body.as_str()).or_default() += 1;
            }
            for body in &got {
                *diff.entry(body.as_str()).or_default() -= 1;
            }
            let missing: std::collections::BTreeMap<&str, i64> = diff
                .iter()
                .filter(|(_, n)| **n > 0)
                .map(|(b, n)| (*b, *n))
                .collect();
            let extra: std::collections::BTreeMap<&str, i64> = diff
                .iter()
                .filter(|(_, n)| **n < 0)
                .map(|(b, n)| (*b, *n))
                .collect();
            failures.push(format!(
                "P5: {name} holds {} lines; missing {missing:?}; unexpected or repeated {extra:?}",
                got.len()
            ));
        }
    }
    if !failures.is_empty() {
        let times: InsertTimesRow = one_row(
            &nodes.s1a,
            &format!(
                "SELECT toUInt64(count()) AS n, toUInt64(quantile(0.5)(query_duration_ms)) AS p50_ms, \
                        toUInt64(max(query_duration_ms)) AS max_ms \
                 FROM system.query_log WHERE type = 'QueryFinish' AND {inserts}"
            ),
        )
        .await;
        failures.push(format!(
            "server: {} landing inserts, median {} ms, slowest {} ms",
            times.n, times.p50_ms, times.max_ms
        ));
        let slowest: SlowestInsertRow = one_row(
            &nodes.s1a,
            &format!(
                "SELECT toString(i.query_start_time_microseconds, 'UTC') AS started, \
                        toUInt64(i.query_duration_ms) AS ms, \
                        toUInt64(i.ProfileEvents['DistributedConnectionFailTry']) AS fail_tries, \
                        toUInt64(r.query_duration_ms) AS replica_ms, \
                        toUInt64(r.ProfileEvents['ZooKeeperTransactions']) AS keeper_tx \
                 FROM (SELECT query_id, query_start_time_microseconds, query_duration_ms, ProfileEvents \
                       FROM system.query_log WHERE type = 'QueryFinish' AND {inserts} \
                       ORDER BY query_duration_ms DESC LIMIT 1) AS i \
                 LEFT JOIN (SELECT initial_query_id, query_duration_ms, ProfileEvents \
                            FROM system.query_log \
                            WHERE type = 'QueryFinish' AND NOT is_initial_query \
                              AND query_kind = 'Insert' \
                              AND toUInt64(toUnixTimestamp64Micro(query_start_time_microseconds)) >= {since}) AS r \
                   ON r.initial_query_id = i.query_id"
            ),
        )
        .await;
        failures.push(format!(
            "slowest landing insert: started {} UTC, {} ms on the coordinator, {} failed connection tries; \
             {} ms on the replica, {} Keeper transactions",
            slowest.started, slowest.ms, slowest.fail_tries, slowest.replica_ms, slowest.keeper_tx
        ));
    }

    drop_db(&nodes, db).await;
    std::fs::remove_dir_all(&root).ok();
    assert!(
        failures.is_empty(),
        "{} conditions failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// `WriterConfig::default()` with log and trace batching off (issue #494
/// part 2), so each case here keeps meaning one push per insert.
#[allow(dead_code)]
fn unbatched_config() -> pulsus_config::WriterConfig {
    pulsus_config::WriterConfig {
        landing_batch_ms: 0,
        ..pulsus_config::WriterConfig::default()
    }
}
