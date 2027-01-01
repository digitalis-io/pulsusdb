//! The statement of an aggregate over a range function, read at a rollup
//! level, against a live ClickHouse, on a fixture shaped for the counter's
//! edges:
//!
//! - T-P8a-3 `t_p8a_3_the_fold_answers_as_the_level_statement`: 69 cases'
//!   rows, against those recorded of the statement it replaced;
//! - L4 `l4_every_statement_folds_its_members_in_id_order`: the order a
//!   `sum` adds its series in.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test promql_rollup_statement
//! ```

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings, Row};
use pulsus_model::{Fingerprint, Tenant};
use pulsus_promql::Grouping;
use pulsus_read::metrics::grouped::{
    BuiltLeaves, Grid, Leaf, LeafShape, LeafValue, OnHistogram, OverGroup, PushedRangeFn,
    RangeAggOp,
};
use pulsus_read::metrics::render::grouped::{BuiltCut, LevelRead, SideSql, range_agg_expression};
use pulsus_read::metrics::render::names::{self, Set};
use pulsus_read::metrics::render::routed::hist_part;
use pulsus_read::metrics::render::stages;
use pulsus_read::metrics::series_table::{Numbering, SeriesTable};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pushed_rate_corpus::{drop_database, now_ms, test_config};

const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;
const TWELVE_MIN: i64 = 720_000;
const TWO_HOURS: i64 = 7_200_000;

static DB: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_promql_rollup_statement");
/// The same rows in several active parts per partition, merges stopped.
static DB_PARTS: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_promql_rollup_statement_parts");

/// How many inserts write each level's data rows in the unmerged state.
const PARTS: u64 = 4;

/// Each level's fixture rows: `(resolution, rows a series, run-row lag)`.
/// Its one run row ends `lag` before the fixture's end and starts
/// `rows × resolution` before it.
const LEVEL_ROWS: [(i64, i64, i64); 3] = [
    (60_000, 4_320, 600_000),
    (TWELVE_MIN, 3_600, 1_440_000),
    (TWO_HOURS, 720, 7_200_000),
];

/// The two fixtures, merged and unmerged, built once.
static FIXTURE: tokio::sync::Mutex<Vec<Fixture>> = tokio::sync::Mutex::const_new(Vec::new());

const MODES: [&str; 8] = [
    "idle", "iowait", "irq", "nice", "softirq", "steal", "system", "user",
];

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-read/tests/promql_rollup_statement.rs)"
            );
            return;
        }
    };
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("execute failed: {e}\nSQL:\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct FpRow {
    #[serde(rename = "n")]
    number: u64,
    fp: String,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct StrRow {
    #[serde(rename = "s")]
    text: String,
}

async fn rows<R>(client: &ChClient, sql: &str) -> Vec<R>
where
    R: pulsus_clickhouse::ChRow,
{
    rows_beside(client, sql, None).await
}

/// [`rows`] of a statement that reads its series from `lists`, sent with it.
async fn rows_beside<R>(client: &ChClient, sql: &str, lists: Option<&SeriesTable>) -> Vec<R>
where
    R: pulsus_clickhouse::ChRow,
{
    let name = names::TableName::Lhs.as_str();
    let tables = lists
        .map(|table| table.external(name))
        .into_iter()
        .collect();
    let mut stream = client
        .query_stream_with_tables::<R>(sql, &QuerySettings::new(), tables)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode"));
    }
    out
}

/// The database with the plan's fixture (section 5.5) and `_dist` tables
/// over the server's one-shard `default` cluster.
struct Fixture {
    /// `merged` (each level `OPTIMIZE`d to one part per partition) or
    /// `parts` ([`PARTS`] active parts per partition, merges stopped).
    state: &'static str,
    db: String,
    client: ChClient,
    end: i64,
    /// Series `n`'s fingerprint.
    fps: std::collections::BTreeMap<u64, u128>,
}

/// The rows of one level, the plan's section 5.5. Merged: one insert,
/// then `OPTIMIZE … FINAL`. Unmerged: merges stopped, then [`PARTS`]
/// inserts, each of every `PARTS`-th row, so every partition holds
/// `PARTS` active parts.
fn level_insert(db: &str, res: i64, n_rows: i64, lag: i64, end: i64, merged: bool) -> Vec<String> {
    let table = format!("metric_samples_{}s", res / 1000);
    let jitter = (res - 1).min(15_000);
    let scale = res / 60_000;
    let slices: Vec<String> = if merged {
        vec![String::new()]
    } else {
        (0..PARTS)
            .map(|i| format!(" AND k % {PARTS} = {i}"))
            .collect()
    };
    let mut out = Vec::new();
    if !merged {
        out.push(format!("SYSTEM STOP MERGES {db}.{table}"));
    }
    for slice in slices {
        out.push(format!(
            "INSERT INTO {db}.{table}
SELECT 0 AS kind, '' AS org_id, fp, t_end, t_last, last, 0., 0., 0., toUInt32(1), inc, flags, toInt64(0)
FROM (
 SELECT n, k, j, bitShiftLeft(toUInt128(cityHash64(n)), 64) + toUInt128(cityHash64(n, 1)) AS fp,
   intDiv(n, 128) = 15 AS edge, intDiv(n, 8) % 16 AS cpu,
   toInt64({end}) - toInt64(j) * {res} AS t_end,
   edge AND (cpu = 1 AND j = 200 OR cpu = 2 AND j = 300) AS empty_row,
   edge AND cpu = 3 AND (j IN (150, 151) OR k IN (0, 1)) AS nan_row,
   multiIf(empty_row, toInt64(0), edge AND cpu = 6 AND j % 5 = 0, t_end - {res} + 1,
           t_end - 1 - toInt64(cityHash64(n, k, 7) % {jitter})) AS t_last,
   multiIf(nan_row, nan, edge AND cpu = 5 AND k = 0, -3., empty_row, 0., toFloat64(n * 1000 + k * 30)) AS last,
   multiIf(edge AND cpu = 4 AND j = 120, -5., edge AND cpu = 5 AND j BETWEEN 60 AND 119, 0.,
           edge AND cpu = 6 AND j % 5 = 0, 0., empty_row OR nan_row, 0.,
           toFloat64(cityHash64(n, k) % 60000) / 1000. * {scale}) AS inc,
   toUInt8(multiIf(empty_row, 1, nan_row, 2, 0)) AS flags
 FROM (SELECT number AS n FROM numbers(2048)) AS s
 CROSS JOIN (SELECT number AS k, toUInt64({n_rows} - 1) - number AS j FROM numbers({n_rows})) AS t
 WHERE NOT (edge AND (cpu = 0 AND j BETWEEN 100 AND 119 OR cpu = 1 AND j < 200 OR cpu = 2 AND j > 300 OR cpu = 7 AND j % 7 != 0)){slice}
)"
        ));
    }
    out.push(format!(
        "INSERT INTO {db}.{table} SELECT 1, '', toUInt128(0), toInt64({end}) - {lag}, toInt64({end}) - {n_rows} * {res}, \
         0., 0., 0., 0., toUInt32(0), 0., toUInt8(0), toInt64(0)"
    ));
    if merged {
        out.push(format!("OPTIMIZE TABLE {db}.{table} FINAL"));
    }
    out
}

async fn build_fixture(merged: bool) -> Fixture {
    let db = if merged { DB.name() } else { DB_PARTS.name() }.to_string();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let ctx = RenderCtx {
        rollup_levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS.to_vec(),
        rollup_ranges: pulsus_schema::DEFAULT_ROLLUP_RANGES.to_vec(),
        // The 7200 s rows span 60 days.
        ..RenderCtx::for_tests(&db, 70)
    };
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &ctx).await.expect("run_init");
    for level in &ctx.rollup_levels {
        let view = format!("{db}.metric_samples_{level}s_mv");
        exec(&bootstrap, &format!("SYSTEM WAIT VIEW {view}")).await;
        exec(&bootstrap, &format!("SYSTEM STOP VIEW {view}")).await;
        exec(
            &bootstrap,
            &format!("TRUNCATE TABLE {db}.metric_samples_{level}s"),
        )
        .await;
        exec(
            &bootstrap,
            &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{level}s_stage"),
        )
        .await;
    }
    let client = ChClient::new(test_config(&db)).await.expect("connect");
    let clusters: Vec<StrRow> = rows(
        &client,
        "SELECT cluster AS s FROM system.clusters WHERE cluster = 'default'",
    )
    .await;
    assert!(
        !clusters.is_empty(),
        "the server's built-in `default` cluster"
    );
    for table in [
        "metric_samples_60s",
        "metric_samples_720s",
        "metric_samples_7200s",
        "metric_samples",
        "metric_hist_samples",
    ] {
        exec(
            &client,
            &format!("CREATE TABLE {db}.{table}_dist AS {db}.{table} ENGINE = Distributed('default', '{db}', '{table}')"),
        )
        .await;
    }
    let end = now_ms().div_euclid(DAY) * DAY;
    for (res, n_rows, lag) in LEVEL_ROWS {
        for sql in level_insert(&db, res, n_rows, lag, end, merged) {
            exec(&client, &sql).await;
        }
    }
    // The fewest active parts in any partition of the three level tables.
    let fewest = rows::<StrRow>(
        &client,
        &format!(
            "SELECT toString(min(c)) AS s FROM (SELECT table, partition, count() AS c FROM system.parts \
             WHERE database = '{db}' AND active AND table IN ('metric_samples_60s', 'metric_samples_720s', 'metric_samples_7200s') \
             GROUP BY table, partition)"
        ),
    )
    .await
    .remove(0)
    .text;
    let want = if merged { 1 } else { PARTS };
    assert!(
        fewest.parse::<u64>().expect("a count") >= want,
        "{db}: a partition with {fewest} active parts, at least {want} expected"
    );
    let fp_of = |number: &str| {
        format!(
            "bitShiftLeft(toUInt128(cityHash64({number})), 64) + toUInt128(cityHash64({number}, 1))"
        )
    };
    // Issue #989 step 1: every series' labels in the label table, as the
    // keyed `without` form reads them: the labels `level_statement` lists.
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_labels (org_id, metric_name, fingerprint, labels, first_seen, last_seen) \
             SELECT '', 'node_cpu_seconds_total', {}, \
                    concat('{{\"cpu\":\"', toString(intDiv(number, 8) % 16), '\",\"instance\":\"i', \
                           toString(intDiv(number, 128)), '\",\"job\":\"node\",\"mode\":\"', \
                           ['{}'][number % 8 + 1], '\"}}'), \
                    toInt64({end}), toInt64({end}) FROM numbers(2048)",
            fp_of("number"),
            MODES.join("', '")
        ),
    )
    .await;
    // Case 68: series 5000 has no float row and one histogram sample.
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, count) \
             SELECT '', {}, toInt64({end}) - {} - 7000, 1",
            fp_of("toUInt64(5000)"),
            3 * HOUR
        ),
    )
    .await;
    let fps = rows::<FpRow>(
        &client,
        &format!(
            "SELECT n, toString({}) AS fp FROM (SELECT number AS n FROM numbers(2048) UNION ALL SELECT toUInt64(5000))",
            fp_of("n")
        ),
    )
    .await
    .into_iter()
    .map(|r| (r.number, r.fp.parse::<u128>().expect("a fingerprint")))
    .collect();
    eprintln!("{db}: at least {fewest} active parts in every level partition");
    Fixture {
        state: if merged { "merged" } else { "parts" },
        db,
        client,
        end,
        fps,
    }
}

/// Both fixtures, built on first use, each with a client of the calling
/// test's own: every test has its own runtime, and a client's connections end
/// with the runtime that opened them.
async fn fixtures() -> tokio::sync::MutexGuard<'static, Vec<Fixture>> {
    let mut guard = FIXTURE.lock().await;
    if guard.is_empty() {
        guard.push(build_fixture(true).await);
        guard.push(build_fixture(false).await);
    }
    for fixture in guard.iter_mut() {
        fixture.client = ChClient::new(test_config(&fixture.db))
            .await
            .expect("connect");
    }
    guard
}

/// The 128 series of instance 15, which carries the edges.
fn edge() -> Vec<u64> {
    (15 * 128..16 * 128).collect()
}

/// The 128 series of instance 3.
fn instance3() -> Vec<u64> {
    (0..16)
        .flat_map(|c| (0..8).map(move |m| 3 * 128 + c * 8 + m))
        .collect()
}

/// One pushed level statement's inputs.
#[derive(Clone)]
struct Case {
    series: Vec<u64>,
    res: i64,
    range: i64,
    back: i64,
    step: i64,
    points: u32,
    func: PushedRangeFn,
    op: RangeAggOp,
    grouping: Option<Grouping>,
    dist: bool,
    scale: Option<f64>,
}

impl Case {
    fn new(series: Vec<u64>, res: i64, range: i64, back: i64, step: i64, points: u32) -> Self {
        Case {
            series,
            res,
            range,
            back,
            step,
            points,
            func: PushedRangeFn::Rate,
            op: RangeAggOp::Sum,
            grouping: Some(Grouping {
                without: false,
                labels: vec!["mode".to_string()],
            }),
            dist: true,
            scale: None,
        }
    }
}

/// Issue #967's 68 cases and #983's one, with the rows of groups each has.
fn cases() -> Vec<(Case, usize)> {
    let mut out = Vec::new();
    let with = |mut case: Case, func: PushedRangeFn| {
        case.func = func;
        case
    };
    let funcs = [PushedRangeFn::Rate, PushedRangeFn::Increase];
    // 1-27: the 60 s level, three ranges.
    for range in [2 * MIN, 5 * MIN, HOUR] {
        for (step, points, back, rows) in [
            (MIN, 361, 6 * HOUR, 2_808),
            (2 * MIN, 16, 40 * MIN, 128),
            (5 * MIN, 289, 25 * HOUR, 2_312),
            (MIN, 1, 120 * MIN, 8),
        ] {
            for func in funcs {
                out.push((
                    with(Case::new(edge(), 60_000, range, back, step, points), func),
                    rows,
                ));
            }
        }
        out.push((Case::new(edge(), 60_000, range, 4349 * MIN, MIN, 120), 712));
    }
    // 28-33.
    out.push((
        Case::new(instance3(), 60_000, 5 * MIN, 6 * HOUR, MIN, 361),
        2_808,
    ));
    out.push((
        Case {
            op: RangeAggOp::Max,
            grouping: None,
            ..Case::new(instance3(), 60_000, 5 * MIN, 6 * HOUR, MIN, 361)
        },
        351,
    ));
    out.push((
        Case {
            op: RangeAggOp::Count,
            grouping: Some(Grouping {
                without: true,
                labels: vec!["cpu".to_string()],
            }),
            ..Case::new(instance3(), 60_000, 5 * MIN, 6 * HOUR, MIN, 361)
        },
        2_808,
    ));
    out.push((
        Case {
            grouping: None,
            ..Case::new(edge(), 60_000, 5 * MIN, 6 * HOUR, MIN, 361)
        },
        351,
    ));
    out.push((
        Case {
            dist: false,
            ..Case::new(edge(), 60_000, 5 * MIN, 6 * HOUR, MIN, 361)
        },
        2_808,
    ));
    out.push((
        Case {
            func: PushedRangeFn::Increase,
            scale: Some(0.75),
            ..Case::new(edge(), 60_000, 3 * MIN, 6 * HOUR, MIN, 361)
        },
        2_808,
    ));
    // 34-54: the 720 s level, three ranges.
    for range in [TWELVE_MIN, 5 * TWELVE_MIN, 10 * TWELVE_MIN] {
        for (step, points, back, rows) in [
            (TWELVE_MIN, 241, 48 * HOUR, 1_912),
            (2 * TWELVE_MIN, 120, 72 * HOUR, 960),
            (TWELVE_MIN, 1, 30 * HOUR, 8),
        ] {
            for func in funcs {
                out.push((
                    with(
                        Case::new(edge(), TWELVE_MIN, range, back, step, points),
                        func,
                    ),
                    rows,
                ));
            }
        }
        out.push((
            Case::new(edge(), TWELVE_MIN, range, 3604 * TWELVE_MIN, TWELVE_MIN, 50),
            360,
        ));
    }
    // 55.
    out.push((
        Case::new(
            instance3(),
            TWELVE_MIN,
            5 * TWELVE_MIN,
            48 * HOUR,
            TWELVE_MIN,
            241,
        ),
        1_912,
    ));
    // 56-67: the 7200 s level, two ranges.
    for range in [TWO_HOURS, 3 * TWO_HOURS] {
        for (step, points, back, rows) in [
            (TWO_HOURS, 169, 14 * DAY, 1_344),
            (TWO_HOURS, 360, 30 * DAY, 2_880),
            (TWO_HOURS, 1, 26 * DAY, 8),
        ] {
            for func in funcs {
                out.push((
                    with(
                        Case::new(edge(), TWO_HOURS, range, back, step, points),
                        func,
                    ),
                    rows,
                ));
            }
        }
    }
    // 68: a series with only a histogram sample, so `hist_n` is not 0.
    let mut with_hist = edge();
    with_hist.push(5000);
    out.push((Case::new(with_hist, 60_000, 5 * MIN, 6 * HOUR, MIN, 361), 0));
    // 69: an `increase` whose range is no whole number of 720 s buckets,
    // `[30m]` read as 36 min.
    out.push((
        Case {
            func: PushedRangeFn::Increase,
            scale: Some(30.0 * MIN as f64 / (3 * TWELVE_MIN) as f64),
            ..Case::new(
                edge(),
                TWELVE_MIN,
                3 * TWELVE_MIN,
                48 * HOUR,
                TWELVE_MIN,
                241,
            )
        },
        1_912,
    ));
    out
}

/// What numbers the series of an aggregate of `grouping`.
fn numbered(grouping: Option<Grouping>) -> LeafShape {
    LeafShape {
        op: OverGroup::Fold(RangeAggOp::Sum),
        grouping,
        leaf: Leaf {
            value: LeafValue::Window(PushedRangeFn::Rate),
            steps: pulsus_read::metrics::grouped::ScalarSteps::NONE,
            selector: 0,
            metric_name: None,
            range_ms: 0,
            scale: None,
            grid: Grid {
                start_ms: 0,
                step_ms: 1,
                points: 1,
                later_ms: Some(0),
                one_window: true,
            },
            arm: pulsus_read::metrics::grouped::Arm::Raw,
        },
        noted_at: 0,
    }
}

/// One case as stages (issue #989 step P8a), and its series.
fn staged(fx: &Fixture, case: &Case) -> (String, SeriesTable) {
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let shape = numbered(case.grouping.clone());
    let mut table = Numbering::new(&shape, 0);
    for &number in &case.series {
        let values = [
            ((number / 8) % 16).to_string(),
            format!("i{}", number / 128),
            "node".to_string(),
            MODES[(number % 8) as usize].to_string(),
        ];
        let names = ["cpu", "instance", "job", "mode"];
        table.meet(
            "",
            Fingerprint::from_raw(fx.fps[&number]),
            names.into_iter().zip(values.iter().map(String::as_str)),
        );
    }
    let table = table.finish();
    let start = fx.end - case.back;
    let window = (
        start - case.range,
        start + i64::from(case.points - 1) * case.step,
    );
    let suffix = if case.dist { "_dist" } else { "" };
    let level = format!("metric_samples_{}s{suffix}", case.res / 1000);
    let hist_parts = hist_part(Set::Table(names::TableName::Lhs), window);
    let grid = Grid {
        start_ms: start,
        step_ms: case.step,
        points: case.points,
        later_ms: Some(0),
        one_window: case.points == 1,
    };
    let text = stages::fold_statement(&stages::FoldSql {
        leaves: stages::LeavesSql {
            grid,
            side: SideSql {
                tenant: &tenant,
                samples_table: "metric_samples",
                table: names::TableName::Lhs,
                value: LeafValue::Window(case.func),
                range_ms: case.range,
                scale: case.scale,
                grid,
                window,
                level: Some(LevelRead {
                    use_: pulsus_promql::RollupUse::Counter,
                    table: &level,
                    res_ms: case.res,
                    served: window,
                    built: BuiltCut {
                        shard: if case.dist { "_shard_num" } else { "1" },
                        shards: 1,
                    },
                    markers_hi: window.1,
                }),
            },
            hist_samples_table: &format!("metric_hist_samples{suffix}"),
            built: BuiltLeaves::of([window.0].into_iter().filter(|_| case.points > 1)),
            others: vec![],
        },
        pair: None,
        op: OverGroup::Fold(case.op),
        steps: &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        hist_parts: Some(&hist_parts),
        on_histogram: OnHistogram::ReadIn,
        sent: true,
    });
    assert!(
        text.contains("FROM ids_lhs"),
        "the fold reads its series from the table beside it: {text:?}"
    );
    (text, table)
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct NumberRow {
    sn: u32,
    points: Vec<(u32, u64)>,
}

/// An answer of a case as T-P8a-3 records it: a group's label pairs, or a
/// fact's name, the step and the value's bits.
type Told = Vec<(String, u32, u64)>;

/// A group's labels as [`Told`] names them.
fn group_text(labels: &[(String, String)]) -> String {
    let pairs: Vec<String> = labels
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    pairs.join(",")
}

/// The answer's line: how many rows it has and the digest of them, sorted.
fn told_line(case: usize, mut told: Told) -> String {
    use sha2::Digest;
    told.sort();
    let rows = told.len();
    let mut digest = sha2::Sha256::new();
    for (what, step, bits) in told {
        digest.update(format!("{what}\t{step}\t{bits:016x}\n"));
    }
    let hash: String = digest
        .finalize()
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{case}\t{rows}\t{hash}")
}

/// Fact `what`, of the value `bits`: the built time as its distance from the
/// fixture's end, so the day it is made on does not show; a count of no
/// histograms left out, which the aggregate's statement does not send.
fn fact(fx: &Fixture, what: &str, bits: u64) -> Option<(String, u32, u64)> {
    let bits = match what {
        "built" => (fx.end - f64::from_bits(bits) as i64) as u64,
        _ if f64::from_bits(bits) == 0.0 => return None,
        _ => bits,
    };
    Some((what.to_string(), 0, bits))
}

/// **T-P8a-3: the aggregate's statement answers as the level statement it
/// replaced.** Each case, on both fixtures: its groups, steps and values by
/// their bits, and its facts, against what the first commit's `write_p8a_rows`
/// recorded of that statement; each series' steps rise as they are sent.
#[tokio::test(flavor = "multi_thread")]
async fn t_p8a_3_the_fold_answers_as_the_level_statement() {
    skip_unless_live!();
    let recorded: Vec<&str> = include_str!("golden/promql_compiler/p8a_level_rows.tsv")
        .lines()
        .collect();
    let guard = fixtures().await;
    let all = cases();
    assert_eq!((all.len(), recorded.len()), (69, 69), "the cases");
    let mut failures = Vec::new();
    for fx in guard.iter() {
        for (at, ((case, want_rows), want)) in all.iter().zip(&recorded).enumerate() {
            let tag = format!("{} case {}", fx.state, at + 1);
            let (text, table) = staged(fx, case);
            let sql = format!(
                "SELECT sn, arrayMap(p -> (p.1, reinterpretAsUInt64(p.2)), points) AS points \
                 FROM (\n{text}\n)"
            );
            let mut told = Told::new();
            let mut group_rows = 0;
            for row in rows_beside::<NumberRow>(&fx.client, &sql, Some(&table)).await {
                if !row.points.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    failures.push(format!("{tag}: points out of order"));
                }
                if row.sn > 0 {
                    let group = group_text(&table.told(row.sn).0.0);
                    group_rows += row.points.len();
                    told.extend(
                        row.points
                            .into_iter()
                            .map(|(gi, bits)| (group.clone(), gi, bits)),
                    );
                    continue;
                }
                for (gi, bits) in row.points {
                    let what = match gi.wrapping_sub(case.points) {
                        0 => "built",
                        1 => "own",
                        2 => "scope",
                        _ => "a fact of no name",
                    };
                    told.extend(fact(fx, what, bits));
                }
            }
            if group_rows != *want_rows {
                failures.push(format!(
                    "{tag}: {group_rows} rows of groups, want {want_rows}"
                ));
            }
            let got = told_line(at + 1, told);
            if got != *want {
                failures.push(format!("{tag}: {got}, want {want}"));
            }
        }
    }
    assert!(failures.is_empty(), "T-P8a-3:\n{}", failures.join("\n"));
}

// ------------------------------------------- issue #983, L4: the fold order

static DB_L4: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_promql_rollup_statement_l4");

/// The first level's view statement as an insert over `(lo, hi]`: its
/// `plan` scalar replaced by the literal interval (`live_metrics_rollup.rs`).
fn l4_first_level_insert(ctx: &RenderCtx, lo: i64, hi: i64) -> String {
    let first = ctx.rollup_levels[0];
    let head = format!(
        "CREATE MATERIALIZED VIEW {}.metric_samples_{first}s_mv",
        ctx.db
    );
    let view = pulsus_schema::rendered_statements(ctx)
        .into_iter()
        .find(|s| s.starts_with(&head))
        .expect("the first level's view");
    let body = &view[view.find("AS WITH ").expect("AS WITH") + 3..];
    let start = body
        .find("(SELECT (lo, hi, lo < hi) FROM (")
        .expect("the plan scalar");
    let end = body[start..].find(") AS plan,").expect("the plan alias") + start;
    format!(
        "INSERT INTO {}.metric_samples_{first}s\n{}(toInt64({lo}), toInt64({hi}), true{}",
        ctx.db,
        &body[..start],
        &body[end..]
    )
}

/// Level `level`'s view statement as an insert, its run capped at the end of
/// the day rather than ten buckets on (`live_metrics_rollup.rs`).
fn l4_later_level_insert(ctx: &RenderCtx, level: u32) -> String {
    let head = format!(
        "CREATE MATERIALIZED VIEW {}.metric_samples_{level}s_mv",
        ctx.db
    );
    let view = pulsus_schema::rendered_statements(ctx)
        .into_iter()
        .find(|s| s.starts_with(&head))
        .expect("the level's view");
    let body = &view[view.find("AS WITH ").expect("AS WITH") + 3..];
    let cap = format!(", b + 9 * {level}000)");
    assert_eq!(body.matches(&cap).count(), 1, "the 10-bucket cap, once");
    format!(
        "INSERT INTO {}.metric_samples_{level}s\n{}",
        ctx.db,
        body.replacen(&cap, ", (intDiv(b - 1, 86400000) + 1) * 86400000)", 1)
    )
}

/// Level `level`'s run rows.
async fn l4_runs(client: &ChClient, db: &str, level: u32) -> String {
    rows::<StrRow>(
        client,
        &format!("SELECT toString(count()) AS s FROM {db}.metric_samples_{level}s WHERE kind = 1"),
    )
    .await
    .remove(0)
    .text
}

/// **L4 (issue #983): the fold order.** Six series rising `i × 60` a
/// sample, and 300 with samples only before the window; the 720 s level
/// built, and the series met in reverse (T-P8a-4). The statement has its
/// `sum` replaced by a fold that writes each member's rounded rate as one
/// decimal digit, in the order the statement folds them. Every step must
/// read 526341: the members in ID order, `i` = 1, 4, 3, 6, 2, 5. Rank by
/// label gives 654321, reverse ID order 143625.
#[tokio::test(flavor = "multi_thread")]
async fn l4_every_statement_folds_its_members_in_id_order() {
    skip_unless_live!();
    let db = DB_L4.name().to_string();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let ctx = RenderCtx {
        rollup_levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS.to_vec(),
        rollup_ranges: pulsus_schema::DEFAULT_ROLLUP_RANGES.to_vec(),
        ..RenderCtx::for_tests(&db, 30)
    };
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &ctx).await.expect("run_init");
    for level in &ctx.rollup_levels {
        let view = format!("{db}.metric_samples_{level}s_mv");
        exec(&bootstrap, &format!("SYSTEM WAIT VIEW {view}")).await;
        exec(&bootstrap, &format!("SYSTEM STOP VIEW {view}")).await;
        exec(
            &bootstrap,
            &format!("TRUNCATE TABLE {db}.metric_samples_{level}s"),
        )
        .await;
        exec(
            &bootstrap,
            &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{level}s_stage"),
        )
        .await;
    }
    let client = ChClient::new(test_config(&db)).await.expect("connect");
    // `anchor_ms`: the database clock floored to the hour, minus 1 h.
    let anchor_ms: i64 = rows::<StrRow>(
        &client,
        &format!(
            "SELECT toString(intDiv(toUnixTimestamp64Milli(now64(3)), {HOUR}) * {HOUR} - {HOUR}) AS s"
        ),
    )
    .await
    .remove(0)
    .text
    .parse()
    .expect("the anchor");
    let lo = anchor_ms - 32 * HOUR;
    // L1's fingerprint rule (`d983_land`). Samples at lo + 60 s × n,
    // n in (n0, n1]: the six over (anchor − 26 h, anchor], the 300 over
    // (anchor − 32 h, anchor − 28 h].
    let fp = "bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
              bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                     toUInt128('79228162514264337593543950335')))";
    exec(
        &client,
        &format!(
            "CREATE TABLE {db}.o983 ENGINE = Memory AS \
             SELECT metric, i, rise, n0, n1, concat('{{\"i\":\"', i, '\"}}') AS labels, \
                    concat(metric, unhex('FF'), 'i', unhex('FF'), i, unhex('FF')) AS buf, {fp} AS fp FROM ( \
               SELECT 'o983_total' AS metric, toString(number + 1) AS i, toFloat64(60 * (number + 1)) AS rise, \
                      toInt64(360) AS n0, toInt64(1920) AS n1 FROM numbers(6) \
               UNION ALL SELECT 'o983_total', concat('f', toString(number + 1)), 1., toInt64(0), toInt64(240) \
                 FROM numbers(300))"
        ),
    )
    .await;
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                    toInt64({lo}) + toInt64(h.number) * {HOUR} + 1000, labels, 0 \
             FROM {db}.o983, numbers(32) AS h \
             WHERE (toInt64(h.number) + 1) * {HOUR} > n0 * 60000 AND toInt64(h.number) * {HOUR} < n1 * 60000"
        ),
    )
    .await;
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, toInt64({lo}) + n * 60000, rise * toFloat64(n) \
             FROM {db}.o983, (SELECT toInt64(number) + 1 AS n FROM numbers(1920)) AS s \
             WHERE n > n0 AND n <= n1"
        ),
    )
    .await;
    let mut from_ms = lo;
    while from_ms < anchor_ms {
        exec(
            &client,
            &l4_first_level_insert(&ctx, from_ms, from_ms + HOUR),
        )
        .await;
        from_ms += HOUR;
    }
    let later = l4_later_level_insert(&ctx, 720);
    let mut before = l4_runs(&client, &db, 720).await;
    for _ in 0..100 {
        exec(&client, &later).await;
        let now = l4_runs(&client, &db, 720).await;
        if now == before {
            break;
        }
        before = now;
    }

    // The 306 series, by ID.
    let ids: Vec<(u128, String)> = rows::<FpRow>(
        &client,
        &format!("SELECT toUInt64(0) AS n, concat(toString(fp), ' ', i) AS fp FROM {db}.o983"),
    )
    .await
    .into_iter()
    .map(|r| {
        let (fp, i) = r.fp.split_once(' ').expect("fp and i");
        (fp.parse::<u128>().expect("an ID"), i.to_string())
    })
    .collect::<std::collections::BTreeMap<_, _>>()
    .into_iter()
    .collect();
    assert_eq!(ids.len(), 306, "306 series");
    let six: Vec<&str> = ids
        .iter()
        .filter(|(_, i)| !i.starts_with('f'))
        .map(|(_, i)| i.as_str())
        .collect();
    assert_eq!(six, ["1", "4", "3", "6", "2", "5"], "the six, by ID");
    assert!(
        ids.iter()
            .find(|(_, i)| i == "1")
            .is_some_and(|(fp, _)| fp.to_string().starts_with("32948318")),
        "the plan's IDs: {ids:?}"
    );
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let step = 1_440_000;
    let start = anchor_ms - 20 * HOUR;
    let window = (start - step, anchor_ms);
    let grid = Grid {
        start_ms: start,
        step_ms: step,
        points: 51,
        later_ms: Some(0),
        one_window: false,
    };
    let fold =
        "  arraySum(arrayMap((x, j) -> round(x) * pow(10, j - 1), vs, arrayEnumerate(vs))) AS agg";
    let sum = range_agg_expression(RangeAggOp::Sum);
    let shape = numbered(None);
    let mut table = Numbering::new(&shape, ids.len());
    for (fp, i) in ids.iter().rev() {
        table.meet(
            "",
            Fingerprint::from_raw(*fp),
            [("i", i.as_str())].into_iter(),
        );
    }
    let table = table.finish();
    let hist_parts = hist_part(Set::Table(names::TableName::Lhs), window);
    let sql = stages::fold_statement(&stages::FoldSql {
        leaves: stages::LeavesSql {
            grid,
            side: SideSql {
                tenant: &tenant,
                samples_table: "metric_samples",
                table: names::TableName::Lhs,
                value: LeafValue::Window(PushedRangeFn::Rate),
                range_ms: step,
                scale: None,
                grid,
                window,
                level: Some(LevelRead {
                    use_: pulsus_promql::RollupUse::Counter,
                    table: "metric_samples_720s",
                    res_ms: 720_000,
                    served: window,
                    built: BuiltCut {
                        shard: "1",
                        shards: 1,
                    },
                    markers_hi: window.1,
                }),
            },
            hist_samples_table: "metric_hist_samples",
            built: BuiltLeaves::of([window.0].into_iter()),
            others: vec![],
        },
        pair: None,
        op: OverGroup::Fold(RangeAggOp::Sum),
        steps: &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        hist_parts: Some(&hist_parts),
        on_histogram: OnHistogram::ReadIn,
        sent: true,
    });
    let sum = format!("{sum}0");
    assert_eq!(sql.matches(&sum).count(), 1, "the sum, once");
    let sql = sql.replacen(&sum, &format!("{fold}0"), 1);
    let got: StrRow = rows_beside(
        &client,
        &format!(
            "SELECT concat(toString(count()), ' ', toString(countIf(point.2 = 526341)), ' ', \
                    toString(groupUniqArray(toString(point.2)))) AS s \
             FROM (SELECT arrayJoin(points) AS point FROM (\n{sql}\n) WHERE sn = 1)"
        ),
        Some(&table),
    )
    .await
    .remove(0);
    drop_database(&bootstrap, &db).await;
    assert!(
        got.text.starts_with("51 51 "),
        "L4: steps, steps at 526341, values: {}",
        got.text
    );
}
