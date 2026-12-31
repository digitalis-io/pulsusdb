//! Issue #873, part 1: `compare(<range>, <selection>)` over the labels a
//! line is stored with.
//!
//! The fixture stands on the 2-shard cluster with split placement: lines
//! land through each shard's own `log_landing`, those with an even number on
//! the first shard and those with an odd one on the second. Each case has its
//! own `service` label, so one database holds them all. The ten minutes the
//! cases ask for are 14:20 to 14:30 UTC on 2030-01-15.
//!
//! The cases' answers are typed in as counts of lines. The made lines'
//! answers are counted here, line by line, over the labels
//! [`CompiledPipeline`] gives each line; never by the code under test.
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1` with the 2-shard fixture:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_CLUSTER=pulsus_test_cluster \
//!   cargo test -p pulsus-read --test live_logql_compare
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{
    ChClient, ChConnConfig, ChError, ChProto, Idempotency, QuerySettings, Row,
};
use pulsus_logql::{Expr, parse};
use pulsus_model::{Fingerprint, Tenant};
use pulsus_read::logql::exec::run_pipeline_rows;
use pulsus_read::logql::pipeline::CompiledPipeline;
use pulsus_read::logql::rows::{SampleRow, StreamMetaRow};
use pulsus_read::logql::{
    Direction, QueryParams, QueryResult, QuerySpec, ReadError, TooBroadReason,
};
use pulsus_read::{EngineConfig, LogQlEngine};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use query_log_wait::settle_query_log;

const CLUSTER_NAME: &str = "pulsus_test_cluster";
const SECOND: i64 = 1_000_000_000;
const HOUR: i64 = 3_600 * SECOND;
/// 2030-01-15T14:20:00Z.
const BASE: i64 = 1_894_717_200 * SECOND;
const DEFAULT_BUDGET: u64 = 50 * 1024 * 1024 * 1024;
const DEFAULT_MEMORY: u64 = 8 * 1024 * 1024 * 1024;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up \
                 (see crates/pulsus-read/tests/live_logql_compare.rs)"
            );
            return;
        }
    };
}

// ---------------------------------------------------------------------------
// The lines.

type Labels = BTreeMap<String, String>;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

#[derive(Debug, Clone)]
struct Line {
    ts: i64,
    stream: Labels,
    metadata: Labels,
    body: String,
}

fn line(second: i64, stream: &[(&str, &str)], metadata: &[(&str, &str)], body: &str) -> Line {
    Line {
        ts: BASE + second * SECOND,
        stream: labels(stream),
        metadata: labels(metadata),
        body: body.to_string(),
    }
}

/// The five kinds of line of the thousand, and how many of each.
const KINDS: [(char, usize); 5] = [('A', 84), ('B', 16), ('C', 216), ('D', 594), ('E', 90)];

/// One line of a kind, a minute into the ten.
fn of_kind(kind: char) -> Line {
    let (region, level, version) = match kind {
        'A' => ("eu-west-1", "error", "2.4.1"),
        'B' => ("us-east-1", "error", "2.4.1"),
        'C' => ("eu-west-1", "info", "2.4.0"),
        'D' => ("us-east-1", "info", "2.4.0"),
        _ => ("us-east-1", "info", "2.4.1"),
    };
    line(
        60,
        &[("cluster", "prod"), ("region", region)],
        &[("level", level), ("version", version)],
        if kind == 'A' { "bank timeout" } else { "ok" },
    )
}

/// The thousand lines, each changed by `change(kind, number within it)`.
fn thousand(change: impl Fn(char, usize, &mut Line)) -> Vec<Line> {
    let mut out = Vec::new();
    for (kind, count) in KINDS {
        for number in 0..count {
            let mut made = of_kind(kind);
            change(kind, number, &mut made);
            out.push(made);
        }
    }
    out
}

/// The thousand lines over both halves of the ten minutes: 20 errors and 450
/// others in the first, 80 and 450 in the second.
fn over_two_steps() -> Vec<Line> {
    thousand(|kind, number, made| {
        let early = match kind {
            'A' => 5,
            'B' => 15,
            'C' => 110,
            'D' => 297,
            _ => 43,
        };
        if number >= early {
            made.ts = BASE + 400 * SECOND;
        }
    })
}

fn set(made: &mut Line, name: &str, value: &str) {
    made.metadata.insert(name.to_string(), value.to_string());
}

/// `count` lines of level `info`, or `error` below `errors`, each changed by
/// `change(number)`.
fn levels(count: usize, errors: usize, change: impl Fn(usize, &mut Line)) -> Vec<Line> {
    (0..count)
        .map(|number| {
            let level = if number < errors { "error" } else { "info" };
            let mut made = line(60, &[], &[("level", level)], "x");
            change(number, &mut made);
            made
        })
        .collect()
}

/// Every case's lines, by its `service`.
fn case_lines() -> Vec<(&'static str, Vec<Line>)> {
    let repeat = |kind: char, count: usize| vec![of_kind(kind); count];
    let at = |mut lines: Vec<Line>, second: i64| {
        for made in &mut lines {
            made.ts = BASE + second * SECOND;
        }
        lines
    };
    let one_side_first = |first: char| {
        [
            at(repeat(first, 5), 60),
            at(repeat('D', 6), 400),
            at(repeat('A', 2), 400),
        ]
        .concat()
    };
    let mut address = [repeat('A', 10), repeat('D', 10)].concat();
    for (number, made) in address.iter_mut().enumerate() {
        set(made, "n", "2");
        let value = match number {
            0..10 => "2001:db8::1",
            10..15 => "2001:db8::2",
            _ => "10.1.2.3",
        };
        set(made, "addr", value);
    }
    let mut peer = [repeat('A', 10), repeat('D', 10), repeat('E', 10)].concat();
    for (number, made) in peer.iter_mut().enumerate() {
        made.body = match number {
            0..10 => format!("refused from 2001:db8::{}", number % 2 + 1),
            10..15 => "refused from 10.1.2.3:443".to_string(),
            15..19 => "refused from 11.0.0.1 and 10.1.2.8".to_string(),
            19 => "at 12:30:45".to_string(),
            _ => "refused from 192.0.2.7".to_string(),
        };
    }
    let took = (0..16)
        .map(|number| {
            let region = if number < 6 { "eu" } else { "us" };
            let took = match number {
                0..4 => "1m30s",
                4..6 => "2s",
                6..14 => "250ms",
                _ => "n/a",
            };
            line(60, &[("region", region)], &[("took", took)], "x")
        })
        .collect();
    let mut an_hour_back = over_two_steps();
    for made in &mut an_hour_back {
        made.ts -= HOUR;
    }
    an_hour_back.extend(at(repeat('D', 5), 60));
    an_hour_back.extend(at(repeat('D', 5), 400));
    vec![
        ("checkout", thousand(|_, _, _| {})),
        ("when", over_two_steps()),
        (
            "same",
            levels(200, 0, |number, made| {
                set(made, "level", if number % 8 < 4 { "error" } else { "info" });
                let region = if number % 4 == 0 {
                    "eu-west-1"
                } else {
                    "us-east-1"
                };
                made.stream.insert("region".to_string(), region.to_string());
            }),
        ),
        (
            "sides",
            thousand(|kind, number, made| match kind {
                'A' if number < 80 => set(made, "code", "E42"),
                'A' | 'B' => set(made, "code", "E7"),
                'D' if number < 450 => set(made, "coupon", "SPRING"),
                _ => {}
            }),
        ),
        (
            "many",
            levels(6_000, 5_000, |number, made| {
                set(made, "trace_id", &format!("t{number}"));
            }),
        ),
        (
            "few",
            levels(1_020, 20, |number, made| {
                set(made, "trace_id", &format!("t{number:03}"));
            }),
        ),
        (
            "tie",
            levels(112, 12, |number, made| {
                if number < 12 {
                    let pod = format!("pod-{:02}", 12 - number);
                    made.stream.insert("pod".to_string(), pod);
                }
            }),
        ),
        ("alone", one_side_first('A')),
        ("alone-other", one_side_first('D')),
        (
            "cut",
            levels(200, 100, |number, made| {
                if number < 100 {
                    for field in 0..11 {
                        set(made, &format!("f{field:02}"), &format!("v{}", number % 10));
                    }
                }
            }),
        ),
        (
            "half",
            levels(20, 10, |number, made| {
                if number % 10 < (if number < 10 { 8 } else { 2 }) {
                    set(made, "canary", "true");
                }
            }),
        ),
        (
            "wide",
            levels(51, 50, |number, made| {
                if number < 50 {
                    for name in ["instance", "node", "pod"] {
                        set(made, name, &format!("{}{number:02}", &name[..1]));
                    }
                }
            }),
        ),
        ("address", address),
        ("peer", peer),
        ("took", took),
        (
            "near",
            levels(200, 100, |number, made| {
                let within = number % 100;
                if within < 5 || number == 5 {
                    set(made, "canary", "true");
                }
                if within < 6 {
                    set(made, "zone", "a");
                }
            }),
        ),
        ("off", an_hour_back),
    ]
}

// ---------------------------------------------------------------------------
// Answers.

/// One series of an answer: which side, the label and value it is of, and its
/// points. An instant answer's one point stands at 0.
#[derive(Debug, Clone, PartialEq)]
struct Series {
    side: String,
    label: String,
    value: String,
    points: Vec<(i64, f64)>,
}

const SIDES: [&str; 2] = ["selection", "baseline"];

fn both_sides(label: &str, value: &str, shares: Vec<(i64, [f64; 2])>) -> Vec<Series> {
    SIDES
        .iter()
        .enumerate()
        .map(|(side, name)| Series {
            side: name.to_string(),
            label: label.to_string(),
            value: value.to_string(),
            points: shares
                .iter()
                .map(|(ts, share)| (*ts, share[side]))
                .collect(),
        })
        .collect()
}

/// An instant answer typed as counts: of `totals` lines each side, the lines
/// with each `label value` as `selected others`, the rows in the answer's
/// order.
fn answer(totals: [u32; 2], rows: &str) -> Vec<Series> {
    stepped(&[(0, totals)], rows)
}

/// A range answer typed likewise: `(point, totals)` for each step, and after
/// each `label value` one `selected others` a step.
fn stepped(steps: &[(i64, [u32; 2])], rows: &str) -> Vec<Series> {
    rows.split(';')
        .map(str::trim)
        .filter(|row| !row.is_empty())
        .flat_map(|row| {
            let words: Vec<&str> = row.split(' ').collect();
            assert_eq!(words.len(), 2 + 2 * steps.len(), "{row}");
            let count = |at: usize| words[at].parse::<u32>().expect("a count");
            let shares = steps
                .iter()
                .enumerate()
                .map(|(step, (ts, totals))| {
                    let share = |side: usize| {
                        f64::from(count(2 + 2 * step + side)) / f64::from(totals[side])
                    };
                    (*ts, [share(0), share(1)])
                })
                .collect();
            both_sides(words[0], words[1], shares)
        })
        .collect()
}

fn series(labels: Vec<(String, String)>, points: Vec<(i64, f64)>) -> Series {
    assert_eq!(labels.len(), 2, "{labels:?}");
    let (sides, values): (Vec<_>, Vec<_>) = labels
        .into_iter()
        .partition(|(name, _)| name == "__meta_type");
    Series {
        side: sides[0].1.clone(),
        label: values[0].0.clone(),
        value: values[0].1.clone(),
        points,
    }
}

fn read(result: QueryResult) -> Vec<Series> {
    match result {
        QueryResult::Vector(samples) => samples
            .into_iter()
            .map(|sample| series(sample.labels, vec![(0, sample.value)]))
            .collect(),
        QueryResult::Matrix(matrix) => matrix
            .into_iter()
            .map(|one| series(one.labels, one.points))
            .collect(),
        other => panic!("a vector or a matrix, not {other:?}"),
    }
}

/// Whether two answers are the same series in the same order, the shares by
/// their bits; the first difference otherwise.
fn difference(got: &[Series], want: &[Series]) -> Option<String> {
    let bits = |one: &Series| {
        let points: Vec<(i64, u64)> = one
            .points
            .iter()
            .map(|(ts, v)| (*ts, v.to_bits()))
            .collect();
        (
            one.side.clone(),
            one.label.clone(),
            one.value.clone(),
            points,
        )
    };
    if got.len() != want.len() {
        return Some(format!(
            "{} series, not {}:\n  got  {got:?}\n  want {want:?}",
            got.len(),
            want.len()
        ));
    }
    got.iter()
        .zip(want)
        .position(|(one, other)| bits(one) != bits(other))
        .map(|at| format!("series {at}:\n  got  {:?}\n  want {:?}", got[at], want[at]))
}

// ---------------------------------------------------------------------------
// The cluster.

fn shard_config(shard: usize, db: &str) -> ChConnConfig {
    let var = |what: &str| std::env::var(format!("PULSUS_TEST_CH_SHARD{shard}_{what}")).ok();
    ChConnConfig {
        server: var("HOST").unwrap_or_else(|| format!("172.28.0.1{shard}")),
        http_port: var("HTTP_PORT")
            .and_then(|port| port.parse().ok())
            .unwrap_or(8123),
        database: db.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(60),
        ..ChConnConfig::default()
    }
}

fn tenant(name: &str) -> Tenant {
    let header = http::HeaderValue::from_str(name).expect("a header value");
    Tenant::from_header((!name.is_empty()).then_some(&header), false).expect("a valid tenant")
}

async fn connect(shard: usize, db: &str) -> ChClient {
    ChClient::new(shard_config(shard, db))
        .await
        .unwrap_or_else(|error| panic!("connect shard {shard}: {error}"))
}

async fn send(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|error| {
            panic!(
                "execute failed: {error}\nSQL:\n{}",
                &sql[..sql.len().min(500)]
            )
        });
}

async fn rows_of<R: pulsus_clickhouse::ChRow>(client: &ChClient, sql: &str) -> Vec<R> {
    // The client reads a `?` as a place for an argument, and `??` as a `?`.
    let mut stream = client
        .query_stream::<R>(&sql.replace('?', "??"), &QuerySettings::new())
        .await
        .unwrap_or_else(|error| panic!("{error}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.unwrap_or_else(|error| panic!("{error}\nSQL:\n{sql}")));
    }
    out
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn json(pairs: &Labels) -> String {
    serde_json::to_string(pairs).expect("labels as JSON")
}

/// A stream's fingerprint: a hash of its labels alone, so two tenants with
/// the same labels have the same one.
fn fingerprint(stream: &Labels) -> u128 {
    json(stream)
        .bytes()
        .fold(0x6c62272e07bb014262b821756295c58d, |hash, byte| {
            (hash ^ u128::from(byte)).wrapping_mul(0x1000000000000000000013b)
        })
}

/// A database of this run's own, over both shards or on the first alone.
struct Fixture {
    db: String,
    clustered: bool,
    shards: Vec<ChClient>,
}

impl Fixture {
    async fn new(tag: &str, clustered: bool) -> Self {
        let db = pulsus_testkit::test_ident(&format!(
            "logql_compare_{tag}_{}",
            uuid::Uuid::new_v4().simple()
        ));
        run_init(
            &connect(1, "default").await,
            &RenderCtx {
                cluster: clustered.then(|| CLUSTER_NAME.to_string()),
                ..RenderCtx::for_tests(&db, 7)
            },
        )
        .await
        .expect("run_init");
        let mut shards = vec![connect(1, &db).await];
        if clustered {
            shards.push(connect(2, &db).await);
        }
        Self {
            db,
            clustered,
            shards,
        }
    }

    /// Lands `lines` for `tenant` under the label `service`, line `n` on
    /// shard `n mod <shards>`, its stream's row on each.
    async fn land(&self, tenant: &str, service: &str, lines: &[Line]) {
        let mut rows: Vec<Vec<String>> = vec![Vec::new(); self.shards.len()];
        let mut streams: BTreeMap<u128, String> = BTreeMap::new();
        let received = BASE / 1_000_000;
        for (number, made) in lines.iter().enumerate() {
            let mut stream = made.stream.clone();
            stream.insert("service".to_string(), service.to_string());
            let id = fingerprint(&stream);
            streams.entry(id).or_insert_with(|| json(&stream));
            rows[number % self.shards.len()].push(format!(
                "({}, {received}, 0, {}, {id}, {}, 0, {}, {}, toDate('2030-01-01'), '', 0)",
                quote(tenant),
                quote(service),
                made.ts,
                quote(&made.body),
                quote(&json(&made.metadata)),
            ));
        }
        for (client, mut rows) in self.shards.iter().zip(rows) {
            rows.extend(streams.iter().map(|(id, labels)| {
                format!(
                    "({}, {received}, 1, {}, {id}, 0, 0, '', '', toDate('2030-01-01'), {}, {BASE})",
                    quote(tenant),
                    quote(service),
                    quote(labels),
                )
            }));
            for chunk in rows.chunks(2_000) {
                let sql = format!(
                    "INSERT INTO {}.log_landing (org_id, received_ms, kind, service, fingerprint, \
                     timestamp_ns, severity, body, structured_metadata, month, labels, updated_ns) \
                     VALUES {}",
                    self.db,
                    chunk.join(", ")
                );
                send(client, &sql).await;
            }
        }
    }

    fn config(&self, scan_budget_bytes: u64, read_max_memory_bytes: u64) -> EngineConfig {
        let table = |name: &str| {
            let suffix = if self.clustered { "_dist" } else { "" };
            format!("{name}{suffix}")
        };
        EngineConfig {
            skip_unavailable_shards: false,
            db: self.db.clone(),
            streams_idx: table("log_streams_idx"),
            streams: table("log_streams"),
            samples: table("log_samples"),
            rollup_table: table("log_metrics_5s"),
            patterns_table: table("log_patterns"),
            rollup_res_ns: 5 * SECOND as u64,
            scan_budget_bytes,
            read_max_memory_bytes,
            narrow_above_streams: 100_000,
            pipeline_scan_factor: 10,
            distributed: self.clustered,
        }
    }

    async fn engine_within(&self, name: &str, comment: &str, budget: [u64; 2]) -> LogQlEngine {
        LogQlEngine::new(
            connect(1, &self.db).await,
            self.config(budget[0], budget[1]),
            tenant(name),
        )
        .with_query_log_comment(comment)
    }

    async fn engine(&self, name: &str, comment: &str) -> LogQlEngine {
        self.engine_within(name, comment, [DEFAULT_BUDGET, DEFAULT_MEMORY])
            .await
    }

    async fn drop(self) {
        let on_cluster = if self.clustered {
            format!(" ON CLUSTER '{CLUSTER_NAME}'")
        } else {
            String::new()
        };
        let sql = format!("DROP DATABASE IF EXISTS {}{on_cluster} SYNC", self.db);
        send(&connect(1, "default").await, &sql).await;
    }

    /// The statements sent under `comment`, in the order they started.
    async fn sent(&self, comment: &str) -> Vec<Sent> {
        let filter = format!("log_comment = '{comment}' AND is_initial_query");
        settle_query_log(&[&self.shards[0]], &filter, 0).await;
        rows_of(
            &self.shards[0],
            &format!(
                "SELECT query, result_rows, \
                        toString(mapFilter((name, value) -> name != 'log_comment', Settings)) AS settings \
                 FROM system.query_log \
                 WHERE {filter} AND type != 'QueryStart' AND query NOT LIKE '%system.query_log%' \
                 ORDER BY query_start_time_microseconds, event_time_microseconds"
            ),
        )
        .await
    }
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct Sent {
    query: String,
    result_rows: u64,
    settings: String,
}

impl Sent {
    /// The text the engine rendered: the driver adds the output format.
    fn text(&self) -> &str {
        self.query
            .rfind("FORMAT ")
            .map_or(self.query.as_str(), |at| self.query[..at].trim_end())
    }
}

// ---------------------------------------------------------------------------
// Asking.

fn expr(query: &str) -> Expr {
    parse(query).unwrap_or_else(|error| panic!("{query}: {error}"))
}

fn params(spec: QuerySpec) -> QueryParams {
    QueryParams {
        spec,
        limit: 100,
        direction: Direction::Backward,
    }
}

/// The end of the ten minutes.
fn now() -> QueryParams {
    params(QuerySpec::Instant {
        at_ns: BASE + 600 * SECOND,
    })
}

const STEP: i64 = 300 * SECOND;

/// 14:25 and 14:30.
fn two_steps() -> QueryParams {
    params(QuerySpec::Range {
        start_ns: BASE + STEP,
        end_ns: BASE + 2 * STEP,
        step_ns: STEP as u64,
    })
}

async fn ask(engine: &LogQlEngine, query: &str, at: &QueryParams) -> Vec<Series> {
    let (result, warnings) = engine
        .query(&expr(query), at)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    assert!(warnings.is_empty(), "{query}: {warnings:?}");
    read(result)
}

// ---------------------------------------------------------------------------
// The cases.

const L1: &str = "level error 100 0;level info 0 900;version 2.4.0 0 810;version 2.4.1 100 90;\
                  region eu-west-1 84 216;region us-east-1 16 684";
const L1_NO_VERSION: &str =
    "level error 100 0;level info 0 900;region eu-west-1 84 216;region us-east-1 16 684";
const L5: &str = "level error 20 0 80 0;level info 0 450 0 450;version 2.4.0 0 407 0 403;\
                  version 2.4.1 20 43 80 47;region eu-west-1 5 110 79 106;\
                  region us-east-1 15 340 1 344";

fn l5() -> Vec<Series> {
    stepped(
        &[(BASE + STEP, [20, 450]), (BASE + 2 * STEP, [80, 450])],
        L5,
    )
}

struct Case {
    name: &'static str,
    query: &'static str,
    at: QueryParams,
    want: Vec<Series>,
}

fn cases() -> Vec<Case> {
    let mut out = Vec::new();
    let mut add = |name, query, at, want| {
        out.push(Case {
            name,
            query,
            at,
            want,
        });
    };
    let l1 = answer([100, 900], L1);
    add(
        "L1",
        r#"compare({service="checkout"}[10m], level="error")"#,
        now(),
        l1.clone(),
    );
    let l3 = "level error 84 16;level info 0 900;version 2.4.0 0 810;version 2.4.1 84 106;\
              region eu-west-1 84 216;region us-east-1 0 700";
    for (name, query) in [
        (
            "L3",
            r#"compare({service="checkout"}[10m], |= "bank timeout")"#,
        ),
        (
            "L3 by word",
            r#"compare({service="checkout"}[10m], |= word("bank", "TIMEOUT"))"#,
        ),
        (
            "L3 by expression",
            r#"compare({service="checkout"}[10m], |~ "bank t[a-z]+")"#,
        ),
    ] {
        add(name, query, now(), answer([84, 916], l3));
    }
    add(
        "L3 the other way",
        r#"compare({service="checkout"}[10m], != "bank timeout")"#,
        now(),
        answer(
            [916, 84],
            "level error 16 84;level info 900 0;version 2.4.0 810 0;version 2.4.1 106 84;\
             region eu-west-1 216 84;region us-east-1 700 0",
        ),
    );
    add(
        "L5",
        r#"compare({service="when"}[5m], level="error")"#,
        two_steps(),
        l5(),
    );
    add(
        "L6",
        r#"compare({service="checkout"}[10m], level="fatal")"#,
        now(),
        Vec::new(),
    );
    add(
        "L7",
        r#"compare({service="checkout"}[10m], level=~"error|info")"#,
        now(),
        Vec::new(),
    );
    add(
        "L8",
        r#"compare({service="same"}[10m], level="error")"#,
        now(),
        answer([100, 100], "level error 100 0;level info 0 100"),
    );
    add(
        "L9",
        r#"compare({service="sides"}[10m], level="error")"#,
        now(),
        answer(
            [100, 900],
            "level error 100 0;level info 0 900;version 2.4.0 0 810;version 2.4.1 100 90;\
             code E42 80 0;region eu-west-1 84 216;region us-east-1 16 684;coupon SPRING 0 450;\
             code E7 20 0",
        ),
    );
    add(
        "L10",
        r#"compare({service="many"}[10m], level="error")"#,
        now(),
        answer([5_000, 1_000], "level error 5000 0;level info 0 1000"),
    );
    add(
        "L11",
        r#"compare({service="few"}[10m], level="error")"#,
        now(),
        answer(
            [20, 1_000],
            "level error 20 0;level info 0 1000;trace_id t000 1 0;trace_id t001 1 0;\
             trace_id t002 1 0;trace_id t003 1 0;trace_id t004 1 0;trace_id t005 1 0;\
             trace_id t006 1 0;trace_id t007 1 0;trace_id t008 1 0;trace_id t009 1 0",
        ),
    );
    add(
        "L12",
        r#"compare({service="tie"}[10m], level="error")"#,
        now(),
        answer(
            [12, 100],
            "level error 12 0;level info 0 100;pod pod-01 1 0;pod pod-02 1 0;pod pod-03 1 0;\
             pod pod-04 1 0;pod pod-05 1 0;pod pod-06 1 0;pod pod-07 1 0;pod pod-08 1 0;\
             pod pod-09 1 0;pod pod-10 1 0",
        ),
    );
    for (name, query) in [
        (
            "L18, the first step all selected",
            r#"compare({service="alone"}[5m], level="error")"#,
        ),
        (
            "L18, the first step none selected",
            r#"compare({service="alone-other"}[5m], level="error")"#,
        ),
    ] {
        add(
            name,
            query,
            two_steps(),
            stepped(
                &[(BASE + 2 * STEP, [2, 6])],
                "level error 2 0;level info 0 6;region eu-west-1 2 0;region us-east-1 0 6;\
                 version 2.4.0 0 6;version 2.4.1 2 0",
            ),
        );
    }
    let cut: String = (0..10)
        .flat_map(|field| (0..10).map(move |value| (field, value)))
        .take(98)
        .map(|(field, value)| format!(";f{field:02} v{value} 10 0"))
        .collect();
    add(
        "L19",
        r#"compare({service="cut"}[10m], level="error")"#,
        now(),
        answer(
            [100, 100],
            &format!("level error 100 0;level info 0 100{cut}"),
        ),
    );
    add(
        "L20",
        r#"compare({service="checkout"} | drop version [10m], level="error")"#,
        now(),
        answer([100, 900], L1_NO_VERSION),
    );
    add(
        "L21",
        r#"compare({service="checkout"} | keep level, region [10m], level="error")"#,
        now(),
        answer([100, 900], L1_NO_VERSION),
    );
    add(
        "L25",
        r#"compare({service="half"}[10m], level="error")"#,
        now(),
        answer([10, 10], "level error 10 0;level info 0 10;canary true 8 2"),
    );
    let wide: String = ["instance", "node", "pod"]
        .iter()
        .flat_map(|name| (0..10).map(move |number| (name, number)))
        .map(|(name, number)| format!(";{name} {}{number:02} 1 0", &name[..1]))
        .collect();
    add(
        "L27",
        r#"compare({service="wide"}[10m], level="error")"#,
        now(),
        answer([50, 1], &format!("level error 50 0;level info 0 1{wide}")),
    );
    add(
        "L30",
        r#"compare({service="checkout"} | drop version="2.4.1" [10m], level="error")"#,
        now(),
        answer(
            [100, 900],
            "level error 100 0;level info 0 900;version 2.4.0 0 810;region eu-west-1 84 216;\
             region us-east-1 16 684",
        ),
    );
    add(
        "L31",
        r#"compare({service="checkout"} | keep version="2.4.1", region, level [10m], level="error")"#,
        now(),
        answer(
            [100, 900],
            "level error 100 0;level info 0 900;version 2.4.1 100 90;region eu-west-1 84 216;\
             region us-east-1 16 684",
        ),
    );
    add(
        "L38",
        r#"compare({service="address"} | n > 1 and addr=ip("2001:db8::/32") [10m], level="error")"#,
        now(),
        answer(
            [10, 5],
            "addr 2001:db8::1 10 0;addr 2001:db8::2 0 5;level error 10 0;level info 0 5;\
             region eu-west-1 10 0;region us-east-1 0 5;version 2.4.0 0 5;version 2.4.1 10 0",
        ),
    );
    add(
        "P1, an address of version 6 in the line",
        r#"compare({service="peer"}[10m], |= ip("2001:db8::/32"))"#,
        now(),
        answer(
            [10, 20],
            "level error 10 0;level info 0 20;region eu-west-1 10 0;region us-east-1 0 20;\
             version 2.4.0 0 10;version 2.4.1 10 10",
        ),
    );
    add(
        "P2, the same in the input",
        r#"compare({service="peer"} |= ip("10.0.0.0/8") or ip("2001:db8::/32") [10m], level="error")"#,
        now(),
        answer(
            [10, 9],
            "level error 10 0;level info 0 9;region eu-west-1 10 0;region us-east-1 0 9;\
             version 2.4.0 0 9;version 2.4.1 10 0",
        ),
    );
    add(
        "P3, a duration as the selection",
        r#"compare({service="took"}[10m], took > 1s)"#,
        now(),
        answer(
            [6, 10],
            "region eu 6 0;region us 0 10;took 250ms 0 8;took 1m30s 4 0;took 2s 2 0;took n/a 0 2",
        ),
    );
    let p4 = "region eu 6 0;region us 0 2;took n/a 0 2;took 1m30s 4 0;took 2s 2 0";
    add(
        "P4, a duration in the input",
        r#"compare({service="took"} | took > 1s [10m], region="eu")"#,
        now(),
        answer([6, 2], p4),
    );
    add(
        "P5, the mark filtered out",
        r#"compare({service="took"} | took > 1s | __error__="" [10m], region="eu")"#,
        now(),
        Vec::new(),
    );
    add(
        "P5, the mark dropped",
        r#"compare({service="took"} | took > 1s | drop __error__ | __error__="" [10m], region="eu")"#,
        now(),
        answer([6, 2], p4),
    );
    add(
        "P6, just at the limit",
        r#"compare({service="near"}[10m], level="error")"#,
        now(),
        answer(
            [100, 100],
            "level error 100 0;level info 0 100;canary true 6 5",
        ),
    );
    add(
        "P7, an hour back",
        r#"compare({service="off"}[5m] offset 1h, level="error")"#,
        two_steps(),
        l5(),
    );
    out
}

/// T4: each case's answer, as typed.
#[tokio::test(flavor = "multi_thread")]
async fn the_cases_have_the_answers_typed_for_them() {
    skip_unless_live!();
    let fixture = Fixture::new("cases", true).await;
    for (service, lines) in case_lines() {
        fixture.land("", service, &lines).await;
    }
    let engine = fixture.engine("", "compare_cases").await;
    let mut wrong = Vec::new();
    for case in cases() {
        match engine.query(&expr(case.query), &case.at).await {
            Err(error) => wrong.push(format!("{}: {error}", case.name)),
            Ok((result, warnings)) => {
                if !warnings.is_empty() {
                    wrong.push(format!("{}: {warnings:?}", case.name));
                }
                if let Some(told) = difference(&read(result), &case.want) {
                    wrong.push(format!("{}: {told}", case.name));
                }
            }
        }
    }
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// T5, case L17: two tenants with the same streams and fingerprints. Each
/// reads its own lines, so the one without an error line gets nothing.
#[tokio::test(flavor = "multi_thread")]
async fn each_tenant_compares_its_own_lines() {
    skip_unless_live!();
    let fixture = Fixture::new("tenants", true).await;
    let without_errors = thousand(|_, _, made| set(made, "level", "info"));
    fixture.land("", "checkout", &thousand(|_, _, _| {})).await;
    fixture.land("acme", "checkout", &without_errors).await;
    let query = r#"compare({service="checkout"}[10m], level="error")"#;
    let mut got = Vec::new();
    for name in ["", "acme"] {
        let engine = fixture.engine(name, "compare_tenants").await;
        got.push(ask(&engine, query, &now()).await);
    }
    fixture.drop().await;
    assert_eq!(difference(&got[0], &answer([100, 900], L1)), None);
    assert_eq!(difference(&got[1], &[]), None);
}

// ---------------------------------------------------------------------------
// Made lines.

/// A splitmix64 generator: the made lines are the same in every run.
struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit as u64) as usize
    }

    /// Each name in one line of two, with one of its values.
    fn some_of(&mut self, choices: &[(&str, &[&str])]) -> Labels {
        let mut out = Labels::new();
        for (name, values) in choices {
            if self.below(2) == 0 {
                let value = values[self.below(values.len())];
                out.insert(name.to_string(), value.to_string());
            }
        }
        out
    }
}

const BODIES: [&str; 20] = [
    "bank timeout after 3s",
    "TIMEOUT",
    "connection refused from 10.1.2.3:443",
    "timeouts_bank",
    "peer 2001:db8::1 gone at 12:30:45",
    "[2001:db9::1]:80 refused",
    "1.10.1.2.3 timed",
    "010.1.2.3",
    "host 10.1.2.300",
    "x::ffff:10.1.2.3y",
    "a\nb",
    "aXb",
    "100%_\\ it's",
    "",
    "mac 01:23:45:67:89:ab",
    "1:2:3:4:5:6:7:8:9",
    "2001:db8::12345",
    "10.1.2.8 and 11.0.0.1",
    "11.0.0.1 and 10.1.2.8",
    "Bank: timeout!",
];

/// Metadata that collides with stream labels, is empty, or stands beside a
/// number, a duration, a size or an address without being one.
const METADATA: &[(&str, &[&str])] = &[
    ("level", &["error", "error", "info", "warn", ""]),
    ("version", &["2.4.0", "2.4.1"]),
    ("region", &["m", ""]),
    (
        "n",
        &[
            "0", "5", "5", "-3", "1e3", ".5", "5.", "bad", "", " 5", "5 ",
        ],
    ),
    (
        "took",
        &["250ms", "1m30s", "3s", "5", "-2h", "x", "1d", "0"],
    ),
    (
        "size",
        &["5KB", "4999", "1.5MiB", "5 kb", "KB", "-5", "7xb"],
    ),
    (
        "addr",
        &[
            "10.1.2.3",
            "1.1.1.1",
            "x",
            "2001:db8::1",
            "2001:db9::1",
            "10.01.2.3",
            "",
        ],
    ),
];

/// `count` lines a millisecond apart, over streams of every mixture.
fn made_lines(count: usize) -> Vec<Line> {
    let mut dice = Dice(5);
    (0..count)
        .map(|number| {
            let mut metadata = dice.some_of(METADATA);
            metadata.extend(dice.some_of(&[("pod", &["x"]), ("__error_count", &["3"])]));
            Line {
                ts: BASE + SECOND + number as i64 * 1_000_000,
                stream: dice.some_of(&[
                    ("region", &["eu-1", "us-1"]),
                    ("pod", &["p1"]),
                    ("region_extracted", &["own"]),
                ]),
                metadata,
                body: BODIES[dice.below(BODIES.len())].to_string(),
            }
        })
        .collect()
}

/// The labels [`CompiledPipeline`] gives each line after `stages`, `None`
/// where it drops the line.
fn labels_after(stages: &str, service: &str, lines: &[Line]) -> Vec<Option<Labels>> {
    let query = format!("{{service=\"{service}\"}} {stages}");
    let Expr::Log(log) = expr(&query) else {
        panic!("{query}: a log query")
    };
    let compiled = CompiledPipeline::compile_client_side(&log.pipeline)
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    lines
        .iter()
        .map(|made| {
            let mut stream = made.stream.clone();
            stream.insert("service".to_string(), service.to_string());
            let id = Fingerprint::from_raw(1);
            let hydrated = StreamMetaRow {
                fingerprint: id,
                service: service.to_string(),
                labels: json(&stream),
            };
            let row = SampleRow {
                fingerprint: id,
                timestamp_ns: made.ts,
                body: made.body.clone(),
                structured_metadata: json(&made.metadata),
                rx: Vec::new(),
            };
            let kept = run_pipeline_rows(vec![row], &compiled, &HashMap::from([(id, hydrated)]), 1)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
            kept.first()
                .map(|stream| serde_json::from_str(&stream.labels_json).expect("labels"))
        })
        .collect()
}

/// The stages of the reader test, each form alone in the input.
const LINE_FORMS: [&str; 23] = [
    r#"|= "timeout""#,
    r#"!= "timeout""#,
    r#"|~ "time(out|d)""#,
    r#"!~ "(?i)TIMEOUT""#,
    r#"|= "bank" or "refused""#,
    r#"!= "bank" or "refused""#,
    r#"|= word("timeout", "bank")"#,
    r#"!= word("timeout")"#,
    r#"|~ "a.b""#,
    r#"|= "100%_\\ it's""#,
    r#"|= ip("10.0.0.0/8")"#,
    r#"!= ip("10.0.0.0/8")"#,
    r#"|= ip("10.1.2.3")"#,
    r#"|= ip("10.1.2.0-10.1.2.9")"#,
    r#"|= ip("2001:db8::/32")"#,
    r#"!= ip("2001:db8::1")"#,
    r#"|= ip("::/0")"#,
    r#"|= ip("0.0.0.0/0")"#,
    r#"|= "refused" or ip("10.1.2.3")"#,
    r#"!= word("refused") or ip("10.1.2.3")"#,
    r#"|= ip("10.0.0.0/8") or ip("2001:db8::/32")"#,
    r#"!= ip("2001:db8::/32")"#,
    r#"|= ip("2001:db8::1-2001:db8::ffff")"#,
];

const STAGE_FORMS: [&str; 39] = [
    "",
    r#"| level="error""#,
    r#"| level!="error""#,
    r#"| level=~"err.*|warn""#,
    r#"| level!~"err.*""#,
    r#"| region!~"eu.*""#,
    r#"| absent="""#,
    r#"| n > 1"#,
    r#"| n == 5"#,
    r#"| n != 5"#,
    r#"| n < -1"#,
    r#"| took > 1s"#,
    r#"| took <= 250ms"#,
    r#"| size >= 5KB"#,
    r#"| n > 1 | __error__="""#,
    r#"| n > 1 and took > 1s"#,
    r#"| n > 1 or took > 1s"#,
    r#"| (level="error" or size >= 5KB) and __error__="""#,
    r#"| n > 1 and addr=ip("10.0.0.0/8")"#,
    r#"| addr!=ip("10.0.0.0/8")"#,
    r#"| addr=ip("2001:db8::/32") or level="error""#,
    r#"| drop version"#,
    r#"| drop version, region="m""#,
    r#"| drop version=~"2.*""#,
    r#"| drop version!="2.4.1""#,
    r#"| drop version!~"2.*0""#,
    r#"| keep level, region"#,
    r#"| keep version="2.4.1", level!~"i.*""#,
    r#"| n > 1 | drop __error__"#,
    r#"| n > 1 | drop __error__="LabelFilterErr""#,
    r#"| n > 1 | drop __error__=~"JSON.*""#,
    r#"| n > 1 | drop __error__, version | __error__="""#,
    r#"| drop __error_count"#,
    r#"| keep n | n > 1 | took > 1s"#,
    r#"| drop region | region_extracted="m""#,
    r#"|= "refused""#,
    r#"|= "refused" | n > 1 or took > 1s"#,
    r#"| n > 1 and addr=ip("nope")"#,
    r#"|= "refused" | drop version, region="m""#,
];

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct Told {
    at: i64,
    pairs: String,
    err: String,
}

/// The rows of `statement` before its counting, each with its line's time.
fn before_counting(statement: &str) -> String {
    let (streams, rest) = statement
        .split_once("\nSELECT place,")
        .expect("the streams first");
    let (_, rest) = rest
        .split_once("AS every\n          FROM (\n")
        .expect("the rows' beginning");
    let (rows, _) = rest
        .split_once("\n          )\n        ) ARRAY JOIN every")
        .expect("the rows' end");
    let rows = rows
        .replacen("SELECT lo, hi, ", "SELECT at, lo, hi, ", 1)
        .replacen(
            "SELECT fingerprint, ",
            "SELECT fingerprint, timestamp_ns AS at, ",
            1,
        );
    format!(
        "{streams}\nSELECT at, toJSONString(labels) AS pairs, err FROM (\n{rows}\n)\n\
         SETTINGS precise_float_parsing = 1"
    )
}

async fn statement_of(engine: &LogQlEngine, query: &str, at: &QueryParams) -> Vec<String> {
    let (_, _, explain) = engine
        .query_explained(&expr(query), at)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    explain
        .stages
        .into_iter()
        .map(|stage| {
            assert_eq!(stage.name, "metric_read", "{query}");
            stage.sql
        })
        .collect()
}

/// T3: after every form of stage the statement's labels and error of each
/// line are the ones [`CompiledPipeline`] gives it, and the same lines are
/// dropped.
#[tokio::test(flavor = "multi_thread")]
async fn each_line_has_the_labels_the_pipeline_gives_it() {
    skip_unless_live!();
    let fixture = Fixture::new("labels", true).await;
    let lines = made_lines(400);
    fixture.land("", "made", &lines).await;
    let engine = fixture.engine("", "compare_labels").await;
    let mut wrong = Vec::new();
    let mut kept = 0;
    for stages in LINE_FORMS.into_iter().chain(STAGE_FORMS) {
        let query = format!("compare({{service=\"made\"}} {stages} [10m], level=\"error\")");
        let statement = statement_of(&engine, &query, &now()).await.remove(0);
        let told: Vec<Told> = rows_of(&fixture.shards[0], &before_counting(&statement)).await;
        let told: HashMap<i64, Told> = told.into_iter().map(|row| (row.at, row)).collect();
        for (made, want) in lines.iter().zip(labels_after(stages, "made", &lines)) {
            let got = told.get(&made.ts).map(|row| {
                let pairs: Vec<(String, String)> = serde_json::from_str(&row.pairs).expect("pairs");
                let count = pairs.len();
                (
                    pairs.into_iter().collect::<Labels>(),
                    count,
                    row.err.clone(),
                )
            });
            let want = want.map(|mut labels| {
                let error = labels.remove("__error__").unwrap_or_default();
                labels.remove("__error_details__");
                (labels.clone(), labels.len(), error)
            });
            kept += usize::from(want.is_some());
            if got != want {
                wrong.push(format!(
                    "{stages}: {made:?}\n  statement {got:?}\n  pipeline  {want:?}"
                ));
                break;
            }
        }
    }
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        kept > 5_000,
        "only {kept} lines were compared by their labels"
    );
}

/// The hour of the whole answers, and its lines: 2,500 made ones over six
/// streams, and four that stand on both ends of the hour and a nanosecond
/// after them.
const FROM: i64 = BASE - 1_200 * SECOND;

fn an_hour_of_lines(seed: u64) -> Vec<Line> {
    let mut dice = Dice(seed);
    let streams: Vec<Labels> = (0..6)
        .map(|number| {
            let region = ["eu-1", "us-1"][dice.below(2)];
            let mut stream = labels(&[("pod", &format!("p{number}")), ("region", region)]);
            if number == 2 {
                stream.insert("region_extracted".to_string(), "own".to_string());
            }
            stream
        })
        .collect();
    let mut out: Vec<Line> = (0..2_500)
        .map(|number| {
            let mut metadata = dice.some_of(METADATA);
            metadata.insert("trace_id".to_string(), format!("t{}", number / 3));
            if dice.below(5) == 0 {
                metadata.insert("pod".to_string(), "m".to_string());
            }
            Line {
                ts: FROM + (dice.next() % HOUR as u64) as i64,
                stream: streams[dice.below(6)].clone(),
                metadata,
                body: BODIES[dice.below(BODIES.len())].to_string(),
            }
        })
        .collect();
    for ts in [FROM, FROM + 1, FROM + HOUR, FROM + HOUR + 1] {
        let mut on_the_end = out[0].clone();
        on_the_end.ts = ts;
        out.push(on_the_end);
    }
    out
}

/// Which side a line with these labels, of this body, is on.
enum Select {
    ByLabels(fn(&Labels) -> bool),
    /// By the line: the lines `CompiledPipeline` keeps through the filter.
    ByLine,
}

/// The durations among `METADATA`'s texts that are above a second.
fn over_a_second(labels: &Labels) -> bool {
    matches!(labels.get("took").map(String::as_str), Some("1m30s" | "3s"))
}

fn is_error(labels: &Labels) -> bool {
    labels.get("level").map(String::as_str) == Some("error")
}

/// The answer counted line by line: `steps` are windows `(open, closed]`,
/// each with the time of its point.
fn counted(lines: &[(i64, bool, Labels)], steps: &[(i64, i64, i64)]) -> Vec<Series> {
    type Counts = [u64; 2];
    let mut totals: Vec<Counts> = vec![[0; 2]; steps.len()];
    let mut values: BTreeMap<(&str, &str), Vec<Counts>> = BTreeMap::new();
    for (ts, selected, labels) in lines {
        let side = usize::from(!selected);
        for (step, (open, closed, _)) in steps.iter().enumerate() {
            if !(open < ts && ts <= closed) {
                continue;
            }
            totals[step][side] += 1;
            for (name, value) in labels.iter().filter(|(_, value)| !value.is_empty()) {
                values
                    .entry((name, value))
                    .or_insert_with(|| vec![[0; 2]; steps.len()])[step][side] += 1;
            }
        }
    }
    let over = |counts: &[Counts], side: usize| counts.iter().map(|step| step[side]).sum::<u64>();
    let whole = [over(&totals, 0), over(&totals, 1)];
    if whole.contains(&0) {
        return Vec::new();
    }
    // |a/A - b/B| of every value has the denominator A * B.
    let mut ranked: Vec<_> = values
        .into_iter()
        .map(|(pair, counts)| {
            let across = (over(&counts, 0) * whole[1]).abs_diff(over(&counts, 1) * whole[0]);
            (across, pair, counts)
        })
        .filter(|(across, _, _)| across * 100 >= whole[0] * whole[1])
        .collect();
    ranked.sort_by(|one, other| other.0.cmp(&one.0).then(one.1.cmp(&other.1)));
    let mut of_a_label: HashMap<&str, usize> = HashMap::new();
    ranked.retain(|(_, (name, _), _)| {
        let seen = of_a_label.entry(name).or_default();
        *seen += 1;
        *seen <= 10
    });
    ranked.truncate(100);
    ranked
        .into_iter()
        .flat_map(|(_, (name, value), counts)| {
            let shares = steps
                .iter()
                .enumerate()
                .filter(|(step, _)| !totals[*step].contains(&0))
                .map(|(step, (_, _, point))| {
                    let share = |side: usize| counts[step][side] as f64 / totals[step][side] as f64;
                    (*point, [share(0), share(1)])
                })
                .collect();
            both_sides(name, value, shares)
        })
        .collect()
}

/// T6: whole answers over made lines, for two tenants, eleven forms and five
/// kinds of window, against counts made line by line.
#[tokio::test(flavor = "multi_thread")]
async fn whole_answers_are_the_counts_of_the_lines() {
    skip_unless_live!();
    let forms: [(&str, &str, Select); 11] = [
        ("", r#"level="error""#, Select::ByLabels(is_error)),
        (
            r#"|= "refused""#,
            r#"level="error""#,
            Select::ByLabels(is_error),
        ),
        (
            r#"|= ip("0.0.0.0/0")"#,
            r#"level="error""#,
            Select::ByLabels(is_error),
        ),
        ("| n != 5", r#"|= "refused""#, Select::ByLine),
        ("", r#"|= ip("10.0.0.0/8")"#, Select::ByLine),
        ("", r#"!= ip("2001:db8::/32")"#, Select::ByLine),
        ("| drop trace_id", r#"|= word("bank")"#, Select::ByLine),
        ("", "took > 1s", Select::ByLabels(over_a_second)),
        (
            "| n > 1",
            r#"took > 1s or level="error""#,
            Select::ByLabels(|labels| over_a_second(labels) || is_error(labels)),
        ),
        (
            r#"| n > 1 | __error__="" | keep level, region"#,
            r#"level="error""#,
            Select::ByLabels(is_error),
        ),
        (
            r#"| drop region, n="5""#,
            r#"level="error""#,
            Select::ByLabels(is_error),
        ),
    ];
    let instant = |at_ns: i64| params(QuerySpec::Instant { at_ns });
    let grid = |first: i64, step: i64, points: i64| {
        params(QuerySpec::Range {
            start_ns: FROM + first * SECOND,
            end_ns: FROM + (first + step * (points - 1)) * SECOND,
            step_ns: (step * SECOND) as u64,
        })
    };
    let windows = [
        ("the hour", "1h", HOUR, instant(FROM + HOUR)),
        (
            "a part of it",
            "1439999999992ns",
            1_440 * SECOND - 8,
            instant(FROM + 1_860 * SECOND + 5),
        ),
        ("end to end", "10m", 600 * SECOND, grid(600, 600, 6)),
        ("overlapping", "15m", 900 * SECOND, grid(900, 300, 9)),
        ("with gaps", "1m", 60 * SECOND, grid(60, 1_140, 4)),
    ];
    let fixture = Fixture::new("whole", true).await;
    let mut wrong = Vec::new();
    let mut points = 0;
    for (name, seed) in [("", 11), ("acme", 12)] {
        let lines = an_hour_of_lines(seed);
        fixture.land(name, "made", &lines).await;
        let engine = fixture.engine(name, "compare_whole").await;
        for (stages, selection, select) in &forms {
            let after = labels_after(stages, "made", &lines);
            let by_line = match select {
                Select::ByLine => labels_after(selection, "made", &lines),
                Select::ByLabels(_) => Vec::new(),
            };
            let told: Vec<(i64, bool, Labels)> = after
                .into_iter()
                .enumerate()
                .filter_map(|(number, labels)| {
                    let mut labels = labels?;
                    labels.retain(|name, _| !name.starts_with("__error"));
                    let selected = match select {
                        Select::ByLine => by_line[number].is_some(),
                        Select::ByLabels(holds) => holds(&labels),
                    };
                    Some((lines[number].ts, selected, labels))
                })
                .collect();
            for (window, range, width, at) in &windows {
                let steps: Vec<(i64, i64, i64)> = match at.spec {
                    QuerySpec::Instant { at_ns } => vec![(at_ns - width, at_ns, 0)],
                    QuerySpec::Range {
                        start_ns,
                        end_ns,
                        step_ns,
                    } => (start_ns..=end_ns)
                        .step_by(step_ns as usize)
                        .map(|point| (point - width, point, point))
                        .collect(),
                };
                let query =
                    format!("compare({{service=\"made\"}} {stages} [{range}], {selection})");
                let want = counted(&told, &steps);
                assert!(!want.is_empty(), "{query}: nothing to compare");
                points += want.iter().map(|one| one.points.len()).sum::<usize>();
                if let Some(told) = difference(&ask(&engine, &query, at).await, &want) {
                    wrong.push(format!("{name:?}, {window}, {query}: {told}"));
                }
            }
        }
    }
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(points > 10_000, "only {points} points were compared");
}

// ---------------------------------------------------------------------------
// What is sent.

/// T7: one statement for each `compare`, whatever stands around it, sent as
/// the other log queries are and shown by the explain.
#[tokio::test(flavor = "multi_thread")]
async fn each_compare_sends_one_statement() {
    skip_unless_live!();
    let fixture = Fixture::new("sent", true).await;
    fixture.land("", "checkout", &over_two_steps()).await;
    let one = r#"compare({service="checkout"}[10m], level="error")"#;
    let stepwise = r#"compare({service="checkout"}[5m], level="error")"#;
    let two = format!(r#"{one} or compare({{service="checkout"}}[10m], |= "bank timeout")"#);
    let cases = [
        ("instant", one.to_string(), now(), 1),
        ("range", stepwise.to_string(), two_steps(), 1),
        ("topk", format!("topk(1, {one})"), now(), 1),
        ("above", format!("{one} > 0.5"), now(), 1),
        ("two", two, now(), 2),
        (
            "off the axis",
            r#"compare({service="checkout"}[10m] offset -1h, level="error")"#.to_string(),
            params(QuerySpec::Instant {
                at_ns: i64::MAX - HOUR + 1,
            }),
            0,
        ),
    ];
    let run = uuid::Uuid::new_v4().simple().to_string();
    let mut settings = Vec::new();
    for (tag, query, at, count) in cases {
        let comment = format!("compare_sent_{run}_{}", tag.replace(' ', "_"));
        let engine = fixture.engine("", &comment).await;
        let parsed = expr(&query);
        let (result, _, explain) = engine
            .query_explained(&parsed, &at)
            .await
            .unwrap_or_else(|error| panic!("{tag}: {error}"));
        assert_eq!(read(result).is_empty(), count == 0, "{tag}");
        let sent = if count == 0 {
            // Another statement under the same comment, so that the log is
            // known to be written; it must be the only one.
            ask_count(&engine).await;
            let sent = fixture.sent(&comment).await;
            assert_eq!(sent.len(), 1, "{tag}: {sent:?}");
            Vec::new()
        } else {
            fixture.sent(&comment).await
        };
        let steps = if tag == "range" { 2 } else { 1 };
        let stages: Vec<(&str, &str)> = explain
            .stages
            .iter()
            .map(|stage| (stage.name, stage.sql.as_str()))
            .collect();
        let want: Vec<(&str, &str)> = sent.iter().map(|one| ("metric_read", one.text())).collect();
        assert_eq!(sent.len(), count, "{tag}: {sent:?}");
        assert_eq!(stages, want, "{tag}: the explain");
        for one in &sent {
            assert!(one.result_rows <= 101 * steps, "{tag}: {}", one.result_rows);
        }
        settings.extend(sent.first().map(|one| (tag, one.settings.clone())));

        // Asked for its explain only, it lists the same and sends nothing.
        let comment = format!("{comment}_only");
        let only = LogQlEngine::new(
            connect(1, &fixture.db).await.withhold(),
            fixture.config(DEFAULT_BUDGET, DEFAULT_MEMORY),
            tenant(""),
        )
        .with_query_log_comment(comment.as_str());
        let withheld = only.query_explained(&parsed, &at).await;
        if count > 0 {
            assert!(
                matches!(withheld, Err(ReadError::Clickhouse(ChError::NotSent))),
                "{tag}: {withheld:?}"
            );
        }
        let kept = only.take_explain_only().explain.expect("an explain");
        assert_eq!(kept.stages, explain.stages, "{tag}: explain only");
        ask_count(&fixture.engine("", &comment).await).await;
        assert_eq!(fixture.sent(&comment).await.len(), 1, "{tag}: explain only");
    }
    let comment = format!("compare_sent_{run}_count");
    ask_count(&fixture.engine("", &comment).await).await;
    let beside = fixture.sent(&comment).await.remove(0).settings;
    fixture.drop().await;
    for (tag, got) in settings {
        assert_eq!(got, beside, "{tag}: the settings");
    }
}

/// The instant sum of the lines, one statement of its own.
async fn ask_count(engine: &LogQlEngine) {
    let query = r#"sum(count_over_time({service="checkout"}[10m]))"#;
    let counted = engine.query(&expr(query), &now()).await;
    assert!(counted.is_ok(), "{query}: {counted:?}");
}

/// T8: the byte budget and the memory limit refuse a `compare` as they
/// refuse any log query.
#[tokio::test(flavor = "multi_thread")]
async fn a_compare_keeps_to_the_byte_budget_and_the_memory_limit() {
    skip_unless_live!();
    let fixture = Fixture::new("limits", true).await;
    fixture.land("", "checkout", &thousand(|_, _, _| {})).await;
    let query = expr(r#"compare({service="checkout"}[10m], level="error")"#);
    let within = |bytes: u64, memory: u64| {
        let (fixture, query) = (&fixture, &query);
        async move {
            let engine = fixture
                .engine_within("", "compare_limits", [bytes, memory])
                .await;
            engine.query(query, &now()).await
        }
    };
    let bytes = within(1_000, DEFAULT_MEMORY).await;
    let memory = within(DEFAULT_BUDGET, 1_000_000).await;
    fixture.drop().await;
    assert!(
        matches!(
            bytes,
            Err(ReadError::QueryTooBroad(
                TooBroadReason::ScanBudgetBytes { .. }
            ))
        ),
        "{bytes:?}"
    );
    assert!(
        matches!(
            memory,
            Err(ReadError::QueryTooBroad(
                TooBroadReason::LogqlReadMemory { .. }
            ))
        ),
        "{memory:?}"
    );
}

/// T11: one server and two give the same answer over the same lines.
#[tokio::test(flavor = "multi_thread")]
async fn one_server_answers_as_two_do() {
    skip_unless_live!();
    let lines = over_two_steps();
    let queries = [
        (
            r#"compare({service="checkout"}[10m], level="error")"#,
            now(),
        ),
        (
            r#"compare({service="checkout"}[10m], |= "bank timeout")"#,
            now(),
        ),
        (
            r#"compare({service="checkout"}[5m], level="error")"#,
            two_steps(),
        ),
    ];
    let mut answers = Vec::new();
    for (tag, clustered) in [("one", false), ("two", true)] {
        let fixture = Fixture::new(tag, clustered).await;
        fixture.land("", "checkout", &lines).await;
        let engine = fixture.engine("", "compare_servers").await;
        let mut told = Vec::new();
        for (query, at) in &queries {
            told.push(ask(&engine, query, at).await);
        }
        fixture.drop().await;
        answers.push(told);
    }
    for (number, (query, _)) in queries.iter().enumerate() {
        assert!(!answers[0][number].is_empty(), "{query}");
        assert_eq!(
            difference(&answers[0][number], &answers[1][number]),
            None,
            "{query}"
        );
    }
}
