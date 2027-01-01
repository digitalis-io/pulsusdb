//! Issue #873: `compare(<range>, <selection>)` over the labels a line is
//! stored with and the fields a parser takes out of it.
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

/// The thousand lines as JSON: kinds A and B are server errors, of 502 and
/// 500, and A, B and E are payments.
fn thousand_of_json() -> Vec<Line> {
    thousand(|kind, _, made| {
        let (status, route) = match kind {
            'A' => (502, "/pay"),
            'B' => (500, "/pay"),
            'E' => (200, "/pay"),
            _ => (200, "/cart"),
        };
        made.body = format!(r#"{{"status":{status},"route":"{route}"}}"#);
    })
}

/// Lines of these kinds and texts.
fn told(groups: &[(char, usize, &str)]) -> Vec<Line> {
    groups
        .iter()
        .flat_map(|(kind, count, body)| {
            let mut made = of_kind(*kind);
            made.body = body.to_string();
            vec![made; *count]
        })
        .collect()
}

const Q3: [&str; 2] = [
    r#"{"a":{"b":{"c":{"d":{"e":{"f":"x"}}}}},"user-id":"u1","9th":true,"ratio":12.0,"tags":["t"],"none":null}"#,
    r#"{"ratio":12}"#,
];
const Q4: [&str; 2] = [
    r#"url=/pay?id=7&x=1 code=502 msg="bank \"b\" is down" "stray"#,
    r#"code=200 msg="ok""#,
];

/// The lines of the cases with a parser, by their `service`.
fn case_lines_with_fields() -> Vec<(&'static str, Vec<Line>)> {
    let ten_each = |texts: [&str; 2]| told(&[('A', 10, texts[0]), ('D', 10, texts[1])]);
    let mut three = ten_each(["region=p", "x=1"]);
    for made in &mut three {
        set(made, "region", "m");
    }
    let many_fields: String = (0..1_200)
        .map(|number| format!("f{number}=1 "))
        .chain(["code=502".to_string()])
        .collect();
    vec![
        ("fields", thousand_of_json()),
        (
            "plain",
            [thousand_of_json(), told(&[('D', 100, "starting up")])].concat(),
        ),
        (
            "named",
            thousand(|kind, _, made| {
                made.body = match kind {
                    'A' => r#"{"status":502,"region":"local"}"#,
                    'B' => r#"{"status":500}"#,
                    _ => r#"{"status":200}"#,
                }
                .to_string();
            }),
        ),
        (
            "na",
            thousand(|kind, number, made| {
                made.body = match kind {
                    'A' => r#"{"status":502}"#,
                    'B' => r#"{"status":500}"#,
                    'E' if number < 10 => r#"{"status":"n/a"}"#,
                    _ => r#"{"status":200}"#,
                }
                .to_string();
            }),
        ),
        ("twice", ten_each(["code=A code=B", "code=B"])),
        ("three", three),
        ("words", ten_each(["GET /pay 502", "GET /cart 200"])),
        ("twice-asked", ten_each(["code=A code=B", "code=A"])),
        (
            "absent",
            told(&[
                ('A', 10, "code=502"),
                ('D', 10, "code=200"),
                ('D', 5, "x=1"),
                ('E', 5, "code="),
            ]),
        ),
        (
            "q1",
            ten_each([
                r#"{"http":{"status":502},"items":[{"sku":"a1"},{"sku":"b2"}]}"#,
                r#"{"http":{"status":200},"items":[{"sku":"b2"}]}"#,
            ]),
        ),
        (
            "q2",
            told(&[
                ('A', 10, r#"{"code":502}"#),
                ('D', 10, r#"{"code":200}"#),
                ('D', 5, r#"{"x":1}"#),
                ('E', 5, r#"{"code":null}"#),
            ]),
        ),
        ("q3", ten_each(Q3)),
        ("q4", ten_each(Q4)),
        ("q6", ten_each(["code= canary", "code=200"])),
        (
            "q7",
            told(&[
                ('A', 10, "GET /pay eu"),
                ('D', 10, "GET /cart"),
                ('E', 5, "-"),
            ]),
        ),
        (
            "q9",
            ten_each([r#"{"list":["x"]}"#, r#"{"list":{"k":"y"}}"#]),
        ),
        (
            "q10",
            ten_each([r#"{"":"x"," code ":1,"a":{"":7}}"#, r#"{"code":2}"#]),
        ),
        ("q11", ten_each([many_fields.as_str(), "code=200 url=a=b"])),
        ("q12", ten_each([r#"{"n":1}"#, r#"{"n":2}"#])),
        (
            "q13",
            thousand(|kind, _, made| match kind {
                'A' => set(made, "", ""),
                'D' => set(made, "", "x"),
                _ => {}
            }),
        ),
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
    // The client reads a `?` as a place for an argument, and `??` as a `?`.
    client
        .execute(
            &sql.replace('?', "??"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "execute failed: {error}\nSQL:\n{}",
                &sql[..sql.len().min(500)]
            )
        });
}

async fn rows_of<R: pulsus_clickhouse::ChRow>(client: &ChClient, sql: &str) -> Vec<R> {
    // As in `send`.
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

    /// An engine that sends nothing and keeps what it would send.
    async fn withheld(&self) -> LogQlEngine {
        LogQlEngine::new(
            connect(1, &self.db).await.withhold(),
            self.config(DEFAULT_BUDGET, DEFAULT_MEMORY),
            tenant(""),
        )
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
                        toString(mapFilter((name, value) -> name NOT IN ('log_comment', \
                                 'precise_float_parsing', 'extract_key_value_pairs_max_pairs_per_row'), \
                                 Settings)) AS settings \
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
    /// What it was sent with, but for its comment and the settings a
    /// `compare` writes in its own text.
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
    /// The labels `want` is about, all when empty.
    of: &'static [&'static str],
}

fn cases() -> Vec<Case> {
    let mut out = Vec::new();
    let mut add = |name, query, at, want| {
        out.push(Case {
            name,
            query,
            at,
            want,
            of: &[],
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

const L2: &str = "level error 100 0;level info 0 900;status 200 0 900;route /cart 0 810;\
                  route /pay 100 90;version 2.4.0 0 810;version 2.4.1 100 90;status 502 84 0;\
                  region eu-west-1 84 216;region us-east-1 16 684;status 500 16 0";
/// The answer where `code` is a label with no value on half of the others.
const L37: &str = "code 502 10 0;level error 10 0;level info 0 10;region eu-west-1 10 0;\
                   region us-east-1 0 10;version 2.4.0 0 5;version 2.4.1 10 5";

/// The cases with a parser, and one with a metadata pair without a name.
fn cases_with_fields() -> Vec<Case> {
    let mut out = Vec::new();
    let mut add = |name, query, of: &'static [&'static str], totals, rows: &str| {
        out.push(Case {
            name,
            query,
            at: now(),
            want: answer(totals, rows),
            of,
        });
    };
    let status: &[&str] = &["status"];
    let region: &[&str] = &["region", "region_extracted"];
    let code: &[&str] = &["code"];
    let words: &[&str] = &["verb", "path", "reply"];
    add(
        "L2",
        r#"compare({service="fields"} | json [10m], status >= 500)"#,
        &[],
        [100, 900],
        L2,
    );
    add(
        "L4",
        r#"compare({service="fields"} | json | level="error" [10m], status="502")"#,
        &[],
        [84, 16],
        "region eu-west-1 84 0;region us-east-1 0 16;status 500 0 16;status 502 84 0",
    );
    let l13 = "status 200 0 900;status 502 84 0;status 500 16 0";
    add(
        "L13",
        r#"compare({service="plain"} | json [10m], status >= 500)"#,
        status,
        [100, 1_000],
        l13,
    );
    add(
        "L14",
        r#"compare({service="named"} | json [10m], status >= 500)"#,
        region,
        [100, 900],
        "region_extracted local 84 0;region eu-west-1 84 216;region us-east-1 16 684",
    );
    add(
        "L15",
        r#"compare({service="na"} | json [10m], status >= 500)"#,
        status,
        [100, 900],
        "status 200 0 890;status 502 84 0;status 500 16 0;status n/a 0 10",
    );
    add(
        "L22",
        r#"compare({service="twice"} | logfmt [10m], level="error")"#,
        code,
        [10, 10],
        "code A 10 0;code B 0 10",
    );
    add(
        "L23",
        r#"compare({service="three"} | logfmt [10m], level="error")"#,
        region,
        [10, 10],
        "region eu-west-1 10 0;region us-east-1 0 10;region_extracted m 0 10;\
         region_extracted p 10 0",
    );
    add(
        "L24",
        r#"compare({service="three"} | drop region | logfmt [10m], level="error")"#,
        region,
        [10, 10],
        "region_extracted m 0 10;region_extracted p 10 0",
    );
    add(
        "L26",
        r#"compare({service="plain"} | json | __error__="" [10m], status >= 500)"#,
        &[],
        [100, 900],
        L2,
    );
    for (name, query) in [
        (
            "L28",
            r#"compare({service="words"} | regexp "(?P<verb>[A-Z]+) (?P<path>[^ ]+) (?P<reply>[0-9]+)" [10m], level="error")"#,
        ),
        (
            "L29",
            r#"compare({service="words"} | pattern "<verb> <path> <reply>" [10m], level="error")"#,
        ),
    ] {
        add(
            name,
            query,
            words,
            [10, 10],
            "path /cart 0 10;path /pay 10 0;reply 200 0 10;reply 502 10 0",
        );
    }
    for (name, query) in [
        (
            "L32",
            r#"compare({service="twice-asked"} | logfmt code [10m], level="error")"#,
        ),
        (
            "L36",
            r#"compare({service="twice-asked"} | logfmt --keep-empty code [10m], level="error")"#,
        ),
    ] {
        add(name, query, code, [10, 10], "code A 0 10;code B 10 0");
    }
    add(
        "L32, without the name",
        r#"compare({service="twice-asked"} | logfmt [10m], level="error")"#,
        code,
        [10, 10],
        "",
    );
    add(
        "L33",
        r#"compare({service="plain"} | json | drop __error__ | __error__="" [10m], status >= 500)"#,
        status,
        [100, 1_000],
        l13,
    );
    let marked = "status 502 84 0;status 500 0 16;status n/a 0 10";
    let unmarked = "status 500 0 16;status 502 84 0";
    for (name, query, totals, want) in [
        (
            "L34",
            r#"compare({service="na"} | json | status >= 500 [10m], status="502")"#,
            [84, 26],
            marked,
        ),
        (
            "L34, without the marked",
            r#"compare({service="na"} | json | status >= 500 | __error__="" [10m], status="502")"#,
            [84, 16],
            unmarked,
        ),
        (
            "L35",
            r#"compare({service="na"} | json | status >= 500 and __error__="" [10m], status="502")"#,
            [84, 16],
            unmarked,
        ),
        (
            "L35, the other way round",
            r#"compare({service="na"} | json | __error__="" and status >= 500 [10m], status="502")"#,
            [84, 26],
            marked,
        ),
    ] {
        add(name, query, status, totals, want);
    }
    add(
        "L37",
        r#"compare({service="absent"} | logfmt code | code >= 500 [10m], level="error")"#,
        &[],
        [10, 10],
        L37,
    );
    add(
        "L37, without the name",
        r#"compare({service="absent"} | logfmt | code >= 500 [10m], level="error")"#,
        &[],
        [10, 10],
        "",
    );
    add(
        "Q1",
        r#"compare({service="q1"} | json reply="http.status", first="items[0].sku" [10m], level="error")"#,
        &["reply", "first"],
        [10, 10],
        "first a1 10 0;first b2 0 10;reply 200 0 10;reply 502 10 0",
    );
    add(
        "Q2",
        r#"compare({service="q2"} | json code | code >= 500 [10m], level="error")"#,
        &[],
        [10, 10],
        L37,
    );
    add(
        "Q2, without the name",
        r#"compare({service="q2"} | json | code >= 500 [10m], level="error")"#,
        &[],
        [10, 10],
        "",
    );
    add(
        "Q3",
        r#"compare({service="q3"} | json [10m], level="error")"#,
        &["_9th", "a_b_c_d_e_f", "ratio", "user_id", "tags", "none"],
        [10, 10],
        "_9th true 10 0;a_b_c_d_e_f x 10 0;ratio 12 0 10;ratio 12.0 10 0;user_id u1 10 0",
    );
    let q5 = "code 200 0 10;msg ok 0 10";
    add(
        "Q5",
        r#"compare({service="q4"} | logfmt --strict [10m], level="error")"#,
        &["code", "msg", "url", "x"],
        [10, 10],
        q5,
    );
    add(
        "Q5, without the marked",
        r#"compare({service="q4"} | logfmt --strict | __error__="" [10m], level="error")"#,
        &[],
        [10, 10],
        "",
    );
    add(
        "Q6",
        r#"compare({service="q6"} | logfmt --keep-empty | code >= 100 [10m], level="error")"#,
        &["code", "canary"],
        [10, 10],
        "code 200 0 10",
    );
    add(
        "Q6, without the flag",
        r#"compare({service="q6"} | logfmt | code >= 100 [10m], level="error")"#,
        &[],
        [10, 10],
        "",
    );
    add(
        "Q7",
        r#"compare({service="q7"} | regexp "(?P<verb>[A-Z]+) (?P<path>[^ ]+)(?: (?P<zone>[a-z]+))?" [10m], level="error")"#,
        &["verb", "path", "zone"],
        [10, 15],
        "path /pay 10 0;zone eu 10 0;path /cart 0 10;verb GET 10 10",
    );
    add(
        "Q9",
        r#"compare({service="q9"} | json first="list[0]" [10m], level="error")"#,
        &["first"],
        [10, 10],
        "first x 10 0",
    );
    add(
        "Q10",
        r#"compare({service="q10"} | json [10m], level="error")"#,
        &["", "_", "a", "a_", "code", "_code_"],
        [10, 10],
        "a 7 10 0;code 1 10 0;code 2 0 10",
    );
    add(
        "Q11",
        r#"compare({service="q11"} | logfmt code [10m], level="error")"#,
        code,
        [10, 10],
        "code 200 0 10;code 502 10 0",
    );
    add(
        "Q12",
        r#"compare({service="q12"} | drop region | json region, n | region >= 5 [10m], level="error")"#,
        &[],
        [10, 10],
        "level error 10 0;level info 0 10;n 1 10 0;n 2 0 10;version 2.4.0 0 10;\
         version 2.4.1 10 0",
    );
    add(
        "Q13",
        r#"compare({service="q13"}[10m], level="error")"#,
        &[],
        [100, 900],
        L1,
    );
    out.push(Case {
        name: "Q4",
        query: r#"compare({service="q4"} | logfmt [10m], level="error")"#,
        at: now(),
        want: q4(),
        of: &["code", "msg", "url", "x"],
    });
    out
}

/// The fields of `Q4`'s lines. One has blanks in its value.
fn q4() -> Vec<Series> {
    [
        answer([10, 10], "code 200 0 10;code 502 10 0"),
        both_sides("msg", r#"bank "b" is down"#, vec![(0, [1.0, 0.0])]),
        answer([10, 10], "msg ok 0 10"),
    ]
    .concat()
}

/// T4: each case's answer, as typed.
#[tokio::test(flavor = "multi_thread")]
async fn the_cases_have_the_answers_typed_for_them() {
    skip_unless_live!();
    let fixture = Fixture::new("cases", true).await;
    for (service, lines) in case_lines().into_iter().chain(case_lines_with_fields()) {
        fixture.land("", service, &lines).await;
    }
    let engine = fixture.engine("", "compare_cases").await;
    let mut wrong = Vec::new();
    for case in cases().into_iter().chain(cases_with_fields()) {
        match engine.query(&expr(case.query), &case.at).await {
            Err(error) => wrong.push(format!("{}: {error}", case.name)),
            Ok((result, warnings)) => {
                if !warnings.is_empty() {
                    wrong.push(format!("{}: {warnings:?}", case.name));
                }
                let mut got = read(result);
                got.retain(|one| case.of.is_empty() || case.of.contains(&one.label.as_str()));
                if let Some(told) = difference(&got, &case.want) {
                    wrong.push(format!("{}: {told}", case.name));
                }
            }
        }
    }
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// T5, case L17: two tenants with the same streams and fingerprints. Each
/// reads its own lines, so the one without an error line gets nothing, in
/// its metadata or in a field of the line.
#[tokio::test(flavor = "multi_thread")]
async fn each_tenant_compares_its_own_lines() {
    skip_unless_live!();
    let fixture = Fixture::new("tenants", true).await;
    let without_errors = thousand(|_, _, made| set(made, "level", "info"));
    fixture.land("", "checkout", &thousand(|_, _, _| {})).await;
    fixture.land("acme", "checkout", &without_errors).await;
    let all_well = thousand(|_, _, made| made.body = r#"{"status":200}"#.to_string());
    fixture.land("", "fields", &thousand_of_json()).await;
    fixture.land("acme", "fields", &all_well).await;
    let queries = [
        (r#"compare({service="checkout"}[10m], level="error")"#, L1),
        (
            r#"compare({service="fields"} | json [10m], status >= 500)"#,
            L2,
        ),
    ];
    let mut got = Vec::new();
    for name in ["", "acme"] {
        let engine = fixture.engine(name, "compare_tenants").await;
        for (query, want) in queries {
            let want = if name.is_empty() { want } else { "" };
            got.push((
                name,
                query,
                ask(&engine, query, &now()).await,
                answer([100, 900], want),
            ));
        }
    }
    fixture.drop().await;
    for (name, query, got, want) in got {
        assert_eq!(difference(&got, &want), None, "{name:?}: {query}");
    }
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
        .split_once("AS every\n              FROM (\n")
        .expect("the rows' beginning");
    let (rows, _) = rest
        .split_once("\n              )\n            ) ARRAY JOIN every")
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
         SETTINGS precise_float_parsing = 1, extract_key_value_pairs_max_pairs_per_row = 100000"
    )
}

/// The one statement of a `compare`, which `only` withholds.
async fn statement_of(only: &LogQlEngine, query: &str, at: &QueryParams) -> String {
    let withheld = only.query_explained(&expr(query), at).await;
    assert!(
        matches!(withheld, Err(ReadError::Clickhouse(ChError::NotSent))),
        "{query}: {withheld:?}"
    );
    let explain = only.take_explain_only().explain.expect("an explain");
    let [stage] = explain.stages.as_slice() else {
        panic!("{query}: one statement, not {:?}", explain.stages);
    };
    assert_eq!(stage.name, "metric_read", "{query}");
    stage.sql.clone()
}

/// The statement's labels and error of each line against the ones
/// [`CompiledPipeline`] gives it: how many lines both keep, and the first
/// line they differ on.
async fn against_the_reader(
    fixture: &Fixture,
    only: &LogQlEngine,
    service: &str,
    lines: &[Line],
    stages: &str,
) -> (usize, Option<String>) {
    let query = format!("compare({{service=\"{service}\"}} {stages} [10m], level=\"error\")");
    let statement = statement_of(only, &query, &now()).await;
    let told: Vec<Told> = rows_of(&fixture.shards[0], &before_counting(&statement)).await;
    let told: HashMap<i64, Told> = told.into_iter().map(|row| (row.at, row)).collect();
    let mut kept = 0;
    for (made, want) in lines.iter().zip(labels_after(stages, service, lines)) {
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
        if got != want {
            let told = format!("{stages}: {made:?}\n  statement {got:?}\n  pipeline  {want:?}");
            return (kept, Some(told));
        }
        kept += usize::from(want.is_some());
    }
    (kept, None)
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
    let only = fixture.withheld().await;
    let mut wrong = Vec::new();
    let mut kept = 0;
    for stages in LINE_FORMS.into_iter().chain(STAGE_FORMS) {
        let (same, told) = against_the_reader(&fixture, &only, "made", &lines, stages).await;
        kept += same;
        wrong.extend(told);
    }
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        kept > 5_000,
        "only {kept} lines were compared by their labels"
    );
}

// ---------------------------------------------------------------------------
// Made lines with fields.

/// A parser, and the paths a `json` with names asks for: a line with a list
/// or an object there is refused, so the forms are not asked over it.
struct ParserForm {
    stage: &'static str,
    asks: &'static [&'static str],
}

const fn form(stage: &'static str) -> ParserForm {
    ParserForm { stage, asks: &[] }
}

const fn by_name(stage: &'static str, asks: &'static [&'static str]) -> ParserForm {
    ParserForm { stage, asks }
}

/// The forms that also have other stages before and after them.
const MAIN_PARSERS: [ParserForm; 4] = [
    form("| json"),
    by_name("| json code, n", &["code", "n"]),
    form("| logfmt"),
    form("| logfmt code"),
];

const OTHER_PARSERS: [ParserForm; 10] = [
    by_name(
        r#"| json code, kind="status", region="pod", name="user.plan.name", first="list[0]", deep="a[1].b""#,
        &[
            "code",
            "status",
            "pod",
            "user.plan.name",
            "list[0]",
            "a[1].b",
        ],
    ),
    form("| logfmt --keep-empty"),
    form("| logfmt --strict"),
    form("| logfmt --strict --keep-empty"),
    form("| logfmt --keep-empty code"),
    form(r#"| logfmt code, kind="status", region="pod", n"#),
    form(r#"| logfmt --strict code, region="pod""#),
    form(r#"| regexp "(?P<verb>[A-Z]+) (?P<path>[^ ]+)( (?P<region>[a-z]+))?""#),
    form(r#"| pattern "<verb> <path> <_> took <ms>ms""#),
    form(r#"| pattern "<ip> - <user> \"<code> <path>\" <pod>""#),
];

/// Parsers whose names are those of the labels.
const PARSERS_OF_LABELS: [ParserForm; 5] = [
    by_name(
        r#"| json region, pod, version, code, status, user_id="user.plan.name""#,
        &[
            "region",
            "pod",
            "version",
            "code",
            "status",
            "user.plan.name",
        ],
    ),
    by_name("| json region", &["region"]),
    form("| logfmt region, pod, version, code, status, user_id"),
    form(r#"| logfmt region="pod", pod="region", code="status", kind="status""#),
    form(r#"| regexp "(?P<region>[A-Z]+) (?P<code>[^ ]+)""#),
];

const AFTER_A_PARSER: [&str; 5] = [
    "| n > 1",
    r#"| n > 1 or code="A" | __error__="""#,
    r#"| code >= 500 | __error__="""#,
    "| drop code, pod",
    "| keep code, region",
];

const BEFORE_A_PARSER: [&str; 3] = ["| drop region", "| keep region", "| n > 1"];

/// Stages that take labels away before the parser, and whether the forms are
/// also asked with a filter behind them.
const LABELS_TAKEN_AWAY: [(&str, bool); 7] = [
    ("| drop region, pod", true),
    ("| drop code, version, status", true),
    ("| drop code_extracted, region_extracted, user_id", false),
    ("| keep service", false),
    ("| keep region, code", false),
    (r#"| drop region="m", status="502""#, false),
    ("| code >= 500 | drop code", true),
];

const FIELD_NAMES: [&str; 18] = [
    "status",
    "code",
    "n",
    "region",
    "pod",
    "version",
    "user-id",
    "http.status",
    "@t",
    "9lives",
    "é",
    "msg",
    "level",
    "a",
    "kind",
    "trace_id",
    "list",
    "user",
];

const FIELD_TEXTS: [&str; 19] = [
    "200",
    "502",
    "n/a",
    "",
    "x y",
    "A",
    "a\"b",
    "back\\slash",
    "tab\there",
    "nl\nx",
    "é",
    "it's",
    "{",
    "a=b",
    "[1]",
    "null",
    "true",
    "12.0,",
    "%",
];

const FIELD_NUMBERS: [&str; 13] = [
    "0",
    "1",
    "500",
    "-7",
    "1099511627776",
    "9223372036854775808",
    "-9223372036854775808",
    "12.5",
    "12.0",
    "12.00",
    "-3.0",
    "100.0",
    "0.001",
];

impl Dice {
    fn one_of<'t>(&mut self, choices: &[&'t str]) -> &'t str {
        choices[self.below(choices.len())]
    }

    /// Whether something that happens `part` times in a hundred does.
    fn happens(&mut self, part: usize) -> bool {
        self.below(100) < part
    }

    /// A text as JSON, its letters beyond ASCII escaped or not.
    fn json_text(&mut self, text: &str) -> String {
        let plain = serde_json::to_string(text).expect("a text as JSON");
        if self.happens(50) {
            plain.replace('é', "\\u00e9")
        } else {
            plain
        }
    }

    /// A value, an object at most seven deep.
    fn json_value(&mut self, depth: usize, [comma, colon]: [&str; 2]) -> String {
        match self.below(100) {
            0..45 => {
                let text = self.one_of(&FIELD_TEXTS);
                self.json_text(text)
            }
            45..62 => self.one_of(&FIELD_NUMBERS).to_string(),
            62..72 => self.one_of(&["true", "false", "null"]).to_string(),
            72..82 => {
                let list = self.one_of(&[
                    "[]",
                    r#"[1,"a"]"#,
                    r#"[{"b":1},{"b":"x"}]"#,
                    r#"["x",{"b":12.0}]"#,
                ]);
                list.replace(',', comma).replace(':', colon)
            }
            _ if depth < 7 => {
                let count = self.below(4);
                self.json_object(count, depth + 1, [comma, colon])
            }
            _ => "\"deep\"".to_string(),
        }
    }

    fn json_object(&mut self, count: usize, depth: usize, [comma, colon]: [&str; 2]) -> String {
        let fields: Vec<String> = (0..count)
            .map(|_| {
                let name = if depth > 0 && self.happens(20) {
                    self.one_of(&["plan", "name"])
                } else {
                    self.one_of(&FIELD_NAMES)
                };
                let name = self.json_text(name);
                format!("{name}{colon}{}", self.json_value(depth, [comma, colon]))
            })
            .collect();
        format!("{{{}}}", fields.join(comma))
    }

    /// The text without its end, from some letter on.
    fn cut_off(&mut self, text: String) -> String {
        let letters = text.chars().count();
        let kept = self.below(letters + 1);
        text.chars().take(kept).collect()
    }

    fn json_line(&mut self) -> String {
        let spacing = [[",", ":"], [", ", ": "], [" , ", " : "]][self.below(3)];
        let count = self.below(8);
        let mut text = self.json_object(count, 0, spacing);
        if self.happens(20) {
            let name = self.one_of(&FIELD_TEXTS);
            let name = self.json_text(name);
            let [comma, colon] = spacing;
            let user = format!(r#""user"{colon}{{"plan"{colon}{{"name"{colon}{name}}}}}"#);
            let end = if count == 0 { "" } else { comma };
            text = format!("{{{user}{end}{}", &text[1..]);
        }
        if self.happens(12) {
            text = self.cut_off(text);
        }
        if self.happens(6) {
            text = match self.below(6) {
                0 => format!(" {text}"),
                1 => format!("{text}\n"),
                2 => format!("{text}x"),
                3 => format!("[{text}]"),
                4 => format!("{text}{text}"),
                _ => format!("\u{feff}{text}"),
            };
        }
        text
    }

    fn logfmt_piece(&mut self) -> String {
        let key = self.one_of(&FIELD_NAMES);
        match self.below(100) {
            0..40 => {
                let value = self.one_of(&[
                    "200", "502", "n/a", "A", "x", "é", "//h/p?q", "{", "1.0", "a,b",
                ]);
                format!("{key}={value}")
            }
            40..60 => {
                let text = self.one_of(&FIELD_TEXTS);
                let mut value = text.replace('\\', "\\\\").replace('"', "\\\"");
                if self.happens(50) {
                    value = value.replace('\n', "\\n").replace('\t', "\\t");
                }
                format!("{key}=\"{value}\"")
            }
            60..68 => key.to_string(),
            68..76 => format!("{key}="),
            _ => {
                let piece = self.one_of(&[
                    "=",
                    "=x",
                    "k==x",
                    "k=a=b",
                    "url=http://h/p?x=1&y=2",
                    r#"k="open"#,
                    r#"k="x"y"#,
                    r#"k="x"="y z""#,
                    r#""quoted text""#,
                    r#"k=a"b c""#,
                    r#"k="\q""#,
                    r#"k="it\'s \u00e9 \/""#,
                    r#"k="x"y"z code=9" code=8"#,
                    "\"",
                    r#"k"=x"#,
                    "free text here:",
                    r#"k="a\"#,
                    "\u{a0}",
                    r#"k="\u12""#,
                ]);
                match piece.strip_prefix('k') {
                    Some(rest) => format!("{key}{rest}"),
                    None => piece.to_string(),
                }
            }
        }
    }

    fn logfmt_line(&mut self) -> String {
        let count = self.below(9);
        let pieces: Vec<String> = (0..count).map(|_| self.logfmt_piece()).collect();
        let between = self.one_of(&[" ", " ", "  ", "\t", "\n", "\x01"]);
        let text = format!("{}{}", self.one_of(&["", "", " "]), pieces.join(between));
        if self.happens(10) {
            self.cut_off(text)
        } else {
            text
        }
    }

    /// What `regexp` and `pattern` find wholly, in part and not at all.
    fn text_line(&mut self) -> String {
        match self.below(15) {
            0..3 => format!(
                "{} /r{} {} took {}ms",
                self.one_of(&["GET", "PUT", "x"]),
                self.below(3),
                self.one_of(&["eu", "US", ""]),
                self.below(90)
            ),
            3..5 => format!(
                r#"10.0.0.{} - bob "GET /x" p{}"#,
                self.below(9),
                self.below(3)
            ),
            _ => self
                .one_of(&[
                    "GET",
                    "GET /x",
                    "",
                    " ",
                    "starting up",
                    "[1,2]",
                    "7",
                    "\"s\"",
                    "null",
                    "a - b \"c",
                    "PUT /y eu",
                    "xx GET /q us zz",
                ])
                .to_string(),
        }
    }
}

/// `count` lines a millisecond apart: two of five JSON, two of five `logfmt`
/// and the rest texts, malformed ones among them, over labels whose names
/// some of the fields have.
fn lines_with_fields(count: usize, seed: u64) -> Vec<Line> {
    let mut dice = Dice(seed);
    (0..count)
        .map(|number| {
            let mut made = line(1, &[], &[], "");
            made.ts += number as i64 * 1_000_000;
            for (name, value) in [
                ("region", "eu-1"),
                ("pod", "p1"),
                ("code_extracted", "own"),
                ("user_id", "u"),
            ] {
                if dice.happens(40) {
                    made.stream.insert(name.to_string(), value.to_string());
                }
            }
            for (name, values) in [
                ("version", ["2.4.0", "2.4.0"]),
                ("code", ["E1", ""]),
                ("region", ["m", "m"]),
                ("status", ["502", "502"]),
                ("region_extracted", ["mm", "mm"]),
            ] {
                if dice.happens(40) {
                    let value = dice.one_of(&values);
                    set(&mut made, name, value);
                }
            }
            made.body = match dice.below(5) {
                0 | 1 => dice.json_line(),
                2 | 3 => dice.logfmt_line(),
                _ => dice.text_line(),
            };
            made
        })
        .collect()
}

/// A JSON value with its fields in the order of the line, each as often as
/// it is there.
#[derive(Debug)]
enum Doc {
    Single,
    List(Vec<Doc>),
    Object(Vec<(String, Doc)>),
}

impl<'de> serde::Deserialize<'de> for Doc {
    fn deserialize<D: serde::Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Doc;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON value")
            }
            fn visit_unit<E>(self) -> Result<Doc, E> {
                Ok(Doc::Single)
            }
            fn visit_bool<E>(self, _: bool) -> Result<Doc, E> {
                Ok(Doc::Single)
            }
            fn visit_i64<E>(self, _: i64) -> Result<Doc, E> {
                Ok(Doc::Single)
            }
            fn visit_u64<E>(self, _: u64) -> Result<Doc, E> {
                Ok(Doc::Single)
            }
            fn visit_f64<E>(self, _: f64) -> Result<Doc, E> {
                Ok(Doc::Single)
            }
            fn visit_str<E>(self, _: &str) -> Result<Doc, E> {
                Ok(Doc::Single)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut list: A) -> Result<Doc, A::Error> {
                let mut out = Vec::new();
                while let Some(one) = list.next_element()? {
                    out.push(one);
                }
                Ok(Doc::List(out))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut fields: A,
            ) -> Result<Doc, A::Error> {
                let mut out = Vec::new();
                while let Some(one) = fields.next_entry()? {
                    out.push(one);
                }
                Ok(Doc::Object(out))
            }
        }
        from.deserialize_any(Visitor)
    }
}

/// Whether a form that asks for `path`, as in `a[1].b`, is not asked over
/// this line: it has a list or an object there, or one parent twice, of
/// which the reader and the database take different ones.
fn left_out(body: &str, path: &str) -> bool {
    let Ok(doc) = serde_json::from_str::<Doc>(body.trim_start_matches('\u{feff}')) else {
        return false;
    };
    let mut at = &doc;
    let mut steps = path.split(['.', '[']).peekable();
    while let Some(step) = steps.next() {
        let next = match at {
            Doc::List(list) => step
                .strip_suffix(']')
                .and_then(|index| list.get(index.parse::<usize>().expect("an index"))),
            Doc::Object(fields) => {
                let mut named = fields.iter().filter(|(name, _)| name == step);
                let first = named.next();
                if steps.peek().is_some() && named.next().is_some() {
                    return true;
                }
                first.map(|(_, value)| value)
            }
            Doc::Single => None,
        };
        match next {
            Some(value) => at = value,
            None => return false,
        }
    }
    !matches!(at, Doc::Single)
}

/// Each form of `forms` with each of `around`, the stages before and after
/// it, over `lines`, without those the form is not asked over.
async fn parsers_against_the_reader(
    fixture: &Fixture,
    lines: &[Line],
    forms: &[(&ParserForm, Vec<String>)],
) -> (usize, Vec<String>) {
    let only = fixture.withheld().await;
    let mut wrong = Vec::new();
    let mut kept = 0;
    for (number, (form, queries)) in forms.iter().enumerate() {
        let service = format!("made-{number}");
        let lines: Vec<Line> = lines
            .iter()
            .filter(|made| !form.asks.iter().any(|path| left_out(&made.body, path)))
            .cloned()
            .collect();
        fixture.land("", &service, &lines).await;
        for stages in queries {
            let (same, told) = against_the_reader(fixture, &only, &service, &lines, stages).await;
            kept += same;
            wrong.extend(told);
        }
    }
    (kept, wrong)
}

/// T3 for the parsers: every form alone, and the main ones between other
/// stages.
#[tokio::test(flavor = "multi_thread")]
async fn each_line_has_the_fields_the_pipeline_gives_it() {
    skip_unless_live!();
    let fixture = Fixture::new("fields", true).await;
    let forms: Vec<(&ParserForm, Vec<String>)> = MAIN_PARSERS
        .iter()
        .map(|form| {
            let after = AFTER_A_PARSER.map(|stages| format!("{} {stages}", form.stage));
            let before = BEFORE_A_PARSER.map(|stages| format!("{stages} {}", form.stage));
            let alone = form.stage.to_string();
            (
                form,
                [vec![alone], after.to_vec(), before.to_vec()].concat(),
            )
        })
        .chain(
            OTHER_PARSERS
                .iter()
                .map(|form| (form, vec![form.stage.to_string()])),
        )
        .collect();
    let lines = lines_with_fields(600, 21);
    let (kept, wrong) = parsers_against_the_reader(&fixture, &lines, &forms).await;
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        kept > 15_000,
        "only {kept} lines were compared by their labels"
    );
}

/// T3 for a stage before the parser that takes labels away: a field is named
/// beside the labels as that stage leaves them.
#[tokio::test(flavor = "multi_thread")]
async fn a_field_is_named_beside_the_labels_that_are_left() {
    skip_unless_live!();
    let fixture = Fixture::new("taken", true).await;
    let forms: Vec<(&ParserForm, Vec<String>)> = MAIN_PARSERS
        .iter()
        .chain(&OTHER_PARSERS)
        .chain(&PARSERS_OF_LABELS)
        .map(|form| {
            let queries = LABELS_TAKEN_AWAY
                .iter()
                .flat_map(|(before, filtered)| {
                    let behind: &[&str] = if *filtered {
                        &["", " | code >= 500", r#" | region="""#]
                    } else {
                        &[""]
                    };
                    behind
                        .iter()
                        .map(move |after| format!("{before} {}{after}", form.stage))
                })
                .collect();
            (form, queries)
        })
        .collect();
    let lines = lines_with_fields(300, 22);
    let (kept, wrong) = parsers_against_the_reader(&fixture, &lines, &forms).await;
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        kept > 20_000,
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

/// The lines of an hour with fields in them, as JSON or as `logfmt`, some of
/// them under the names of labels and some under no name at all.
fn an_hour_of_fields(seed: u64, json: bool) -> Vec<Line> {
    let mut lines = an_hour_of_lines(seed);
    let mut dice = Dice(seed + 100);
    for made in &mut lines {
        let mut fields: Vec<(&str, &str)> = Vec::new();
        for (name, values) in [
            ("code", ["200", "502", "n/a"]),
            ("route", ["/pay", "/cart", "/"]),
            ("region", ["eu", "us", "local"]),
            ("n", ["1", "5", "x"]),
            ("level", ["error", "info", "info"]),
            ("note", ["refused", "timeout", ""]),
        ] {
            if dice.happens(70) {
                fields.push((name, dice.one_of(&values)));
            }
        }
        let texts: Vec<String> = fields
            .iter()
            .map(|(name, value)| match (json, value.parse::<u32>()) {
                (true, Ok(number)) => format!(r#""{name}":{number}"#),
                (true, Err(_)) => format!(r#""{name}":"{value}""#),
                (false, _) => format!("{name}={value}"),
            })
            .collect();
        made.body = if json {
            format!("{{{}}}", texts.join(","))
        } else {
            texts.join(" ")
        };
    }
    lines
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

/// The stages of a range, the selection, and how its lines are found.
type Form = (&'static str, &'static str, Select);

fn is_server_error(labels: &Labels) -> bool {
    labels.get("code").map(String::as_str) == Some("502")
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

/// T6: whole answers over made lines, for two tenants and five kinds of
/// window, against counts made line by line: eleven forms over the labels the
/// lines are stored with, and twelve with a parser.
#[tokio::test(flavor = "multi_thread")]
async fn whole_answers_are_the_counts_of_the_lines() {
    skip_unless_live!();
    let forms: [Form; 11] = [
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
    let by_code = || Select::ByLabels(is_server_error);
    let by_level = || Select::ByLabels(is_error);
    let of_json: [Form; 7] = [
        ("| json", "code >= 500", by_code()),
        ("| json", r#"|= "refused""#, Select::ByLine),
        (r#"| level="error" | json"#, r#"code="502""#, by_code()),
        (
            r#"| json | n > 1 | __error__="""#,
            r#"code="502""#,
            by_code(),
        ),
        ("| drop region, level | json", "code >= 500", by_code()),
        (
            "| json | drop trace_id, note",
            r#"level="error""#,
            by_level(),
        ),
        (
            "| json code, n | keep code, level",
            "code >= 500",
            by_code(),
        ),
    ];
    let of_logfmt: [Form; 5] = [
        ("| logfmt", "code >= 500", by_code()),
        ("| logfmt code", r#"|= "refused""#, Select::ByLine),
        ("| keep level, region | logfmt", "code >= 500", by_code()),
        (r#"| logfmt | n > 1"#, r#"level="error""#, by_level()),
        (
            "| n != 5 | logfmt | keep code, route",
            "code >= 500",
            by_code(),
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
        let services: [(&str, Vec<Line>, &[Form]); 3] = [
            ("made", an_hour_of_lines(seed), &forms),
            ("made-json", an_hour_of_fields(seed, true), &of_json),
            ("made-logfmt", an_hour_of_fields(seed, false), &of_logfmt),
        ];
        for (service, lines, _) in &services {
            fixture.land(name, service, lines).await;
        }
        let engine = fixture.engine(name, "compare_whole").await;
        let asked = services.iter().flat_map(|(service, lines, forms)| {
            forms.iter().map(move |form| (service, lines, form))
        });
        for (service, lines, (stages, selection, select)) in asked {
            let after = labels_after(stages, service, lines);
            let by_line = match select {
                Select::ByLine => labels_after(selection, service, lines),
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
                    format!("compare({{service=\"{service}\"}} {stages} [{range}], {selection})");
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
    fixture.land("", "fields", &thousand_of_json()).await;
    let logfmt = told(&[('A', 10, Q4[0]), ('D', 10, Q4[1])]);
    fixture.land("", "q4", &logfmt).await;
    let one = r#"compare({service="checkout"}[10m], level="error")"#;
    let stepwise = r#"compare({service="checkout"}[5m], level="error")"#;
    let two = format!(r#"{one} or compare({{service="checkout"}}[10m], |= "bank timeout")"#);
    let with_json = r#"compare({service="fields"} | json [10m], status >= 500)"#;
    let two_parsers =
        format!(r#"{with_json} or compare({{service="q4"}} | logfmt [10m], code >= 500)"#);
    let (numbers, pairs) = (
        "SETTINGS precise_float_parsing = 1",
        ", extract_key_value_pairs_max_pairs_per_row = 100000",
    );
    let cases = [
        ("instant", one.to_string(), now(), 1),
        ("range", stepwise.to_string(), two_steps(), 1),
        ("topk", format!("topk(1, {one})"), now(), 1),
        ("above", format!("{one} > 0.5"), now(), 1),
        ("two", two, now(), 2),
        ("json", with_json.to_string(), now(), 1),
        ("json range", with_json.to_string(), two_steps(), 1),
        ("two parsers", two_parsers, now(), 2),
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
        let ends: Vec<String> = match tag {
            "json" | "json range" => vec![numbers.to_string()],
            "two parsers" => vec![numbers.to_string(), format!("{numbers}{pairs}")],
            _ => vec!["ORDER BY place, gi".to_string(); count],
        };
        for (one, end) in sent.iter().zip(&ends) {
            let last = one.text().lines().last();
            assert_eq!(last, Some(end.as_str()), "{tag}: the statement's end");
        }
        let steps = if at.spec == now().spec { 1 } else { 2 };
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
        let only = fixture
            .withheld()
            .await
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

/// T8, case Q8: a field asked for by name that holds a list stops the
/// statement, over the lines that reach the parser. They are those the
/// stages before it keep, and of the line filters all, wherever they stand.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_asked_for_by_name_is_refused_while_reading() {
    skip_unless_live!();
    let fixture = Fixture::new("lists", true).await;
    let lines = told(&[
        ('A', 10, Q3[0]),
        ('D', 10, r#"{"tags":"plain"}"#),
        ('E', 10, r#"{"tags":"plain"}"#),
    ]);
    fixture.land("", "lists", &lines).await;
    let ask = |stages: &str| {
        let query = format!(r#"compare({{service="lists"}} {stages} [10m], version="2.4.1")"#);
        expr(&query)
    };
    let engine = fixture.engine("", "compare_lists").await;
    let mut wrong = Vec::new();
    for stages in [
        "| json tags",
        r#"| json tags | level="info""#,
        r#"| json tags | tags="plain""#,
        r#"| json tags | __error__="""#,
        "| json tags | drop tags",
        "| json tags | keep level, version",
        "| drop level | json tags",
    ] {
        match engine.query(&ask(stages), &now()).await {
            Err(ReadError::PipelineInvalid { reason }) if reason == NOT_A_SINGLE_VALUE => {}
            other => wrong.push(format!("{stages}: {other:?}")),
        }
    }
    let want = answer([10, 10], "version 2.4.0 0 10;version 2.4.1 10 0");
    for stages in [
        r#"| level="info" | json tags"#,
        r#"|= "plain" | json tags"#,
        r#"| json tags |= "plain""#,
    ] {
        match engine.query(&ask(stages), &now()).await {
            Ok((result, _)) => wrong
                .extend(difference(&read(result), &want).map(|told| format!("{stages}: {told}"))),
            Err(error) => wrong.push(format!("{stages}: {error}")),
        }
    }
    // Nothing is sent for the explain alone, so nothing stops it.
    let query = r#"compare({service="lists"} | json tags [10m], version="2.4.1")"#;
    let statement = statement_of(&fixture.withheld().await, query, &now()).await;
    fixture.drop().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(statement.contains("throwIf("), "{statement}");
}

const NOT_A_SINGLE_VALUE: &str = "compare() compares single values, and a field asked for by name \
                                  holds a list or an object. Ask for a value inside it, or write \
                                  \"| json\" without names";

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
        (
            r#"compare({service="fields"} | json [10m], status >= 500)"#,
            now(),
        ),
        (
            r#"compare({service="q4"} | logfmt [10m], level="error")"#,
            now(),
        ),
    ];
    let logfmt = told(&[('A', 10, Q4[0]), ('D', 10, Q4[1])]);
    let mut answers = Vec::new();
    for (tag, clustered) in [("one", false), ("two", true)] {
        let fixture = Fixture::new(tag, clustered).await;
        fixture.land("", "checkout", &lines).await;
        fixture.land("", "fields", &thousand_of_json()).await;
        fixture.land("", "q4", &logfmt).await;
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
