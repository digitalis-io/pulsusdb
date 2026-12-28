//! Issue #967: a level side's statement works on the level rows directly
//! instead of rebuilding a sample stream from them. Against a live
//! ClickHouse, the new statement is held to today's (`before.rs`, copied
//! from 636f1136) on a fixture shaped for the counter's edges:
//!
//! - D1 `the_level_statement_answers_as_before`: the same bytes from both,
//!   whole statement and level steps, for each of the 68 cases of the
//!   plan's section 5.5;
//! - C1 `the_level_statement_spends_less_cpu`: less planning and no more
//!   CPU, rows or bytes, from `system.query_log`.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test promql_rollup_statement
//! ```

#[path = "promql_rollup_statement/before.rs"]
mod before;
#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;
#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings, Row};
use pulsus_model::{Fingerprint, FpLiteral, LabelSet, Tenant};
use pulsus_promql::{CancelToken, Grouping};
use pulsus_read::metrics::grouped::{Grid, PushedRangeFn, RangeAggOp};
use pulsus_read::metrics::grouped::{RangeOutcome, RangePush, RangeRows, range_rows_node};
use pulsus_read::metrics::grouped_rows::KeyedAggRow;
use pulsus_read::metrics::render::grouped::{
    BuiltCut, Counts, LevelRead, RowFormat, SideSeries, SideSql, level_aggregate_fetch,
    level_aggregate_statement, level_members, members_known, range_agg_expression, series_steps,
};
use pulsus_read::metrics::render::names::{self, Set};
use pulsus_read::metrics::render::routed::hist_part;
use pulsus_read::metrics::render::sample::render_fingerprint_list;
use pulsus_read::metrics::render::stages;
use pulsus_read::metrics::series_table::{Numbering, SeriesTable};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pushed_rate_corpus::{drop_database, now_ms, test_config};
use query_log_wait::settle_query_log;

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

/// The two fixtures, merged and unmerged, built once; held for the whole
/// of each test so the CPU gate never runs beside the differential.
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

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct AggRow {
    gid: Vec<(String, String)>,
    gi: u32,
    bits: Option<u64>,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct StepRow {
    fp: String,
    gi: u32,
    bits: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LogRow {
    log_comment: String,
    cpu: u64,
    parse: u64,
    analysis: u64,
    build: u64,
    optimize: u64,
    read_rows: u64,
    read_bytes: u64,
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
    let mut stream = client
        .query_stream::<R>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode"));
    }
    out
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

/// [`rows`], an error returned rather than raised, so a statement the
/// server refuses is one failure among the rest.
async fn try_rows<R>(client: &ChClient, sql: &str) -> Result<Vec<R>, String>
where
    R: pulsus_clickhouse::ChRow,
{
    let mut stream = client
        .query_stream::<R>(sql, &QuerySettings::new())
        .await
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.map_err(|e| e.to_string())?);
    }
    Ok(out)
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

/// Instance 3's eight `iowait` series, CPUs 0-7: the findings' panel.
fn iowait8() -> Vec<u64> {
    (0..8).map(|c| 3 * 128 + c * 8 + 1).collect()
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

/// Issue #983: one case's level statement, with its IDs named once
/// (`ids_once`) or as today: the members, the list and `hist_n`'s names as
/// the engine gives them for each.
fn level_statement(
    fx: &Fixture,
    case: &Case,
    ids_once: bool,
) -> pulsus_read::metrics::render::grouped::Rendered {
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let mut known: Vec<(u128, LabelSet)> = case
        .series
        .iter()
        .map(|&number| {
            let (inst, cpu, mode) = (number / 128, (number / 8) % 16, (number % 8) as usize);
            (
                fx.fps[&number],
                LabelSet::from_verbatim([
                    ("cpu".to_string(), cpu.to_string()),
                    ("instance".to_string(), format!("i{inst}")),
                    ("job".to_string(), "node".to_string()),
                    ("mode".to_string(), MODES[mode].to_string()),
                ]),
            )
        })
        .collect();
    known.sort_by_key(|(fp, _)| *fp);
    let lits: Vec<FpLiteral> = known
        .iter()
        .map(|(fp, _)| Fingerprint::from_raw(*fp).sql_literal())
        .collect();
    let pairs: Vec<(FpLiteral, &LabelSet)> = lits
        .iter()
        .cloned()
        .zip(known.iter().map(|(_, l)| l))
        .collect();
    let members = if ids_once {
        level_members(&pairs, case.grouping.as_ref())
    } else {
        members_known(&pairs)
    };
    let list = render_fingerprint_list(&lits);
    let start = fx.end - case.back;
    let (lo, hi) = (
        start - case.range,
        start + i64::from(case.points - 1) * case.step,
    );
    let suffix = if case.dist { "_dist" } else { "" };
    let table = format!("metric_samples_{}s{suffix}", case.res / 1000);
    let hist_table = format!("metric_hist_samples{suffix}");
    let names = if ids_once {
        Set::SeriesIds
    } else {
        Set::List(&list)
    };
    let hist_parts = hist_part(names, (lo, hi));
    let grid = Grid {
        start_ms: start,
        step_ms: case.step,
        points: case.points,
        lookback_ms: 300_000,
        later_ms: Some(0),
    };
    let side = SideSql {
        tenant: &tenant,
        samples_table: "metric_samples",
        labels_table: "metric_labels",
        series: SideSeries::Known {
            list: &list,
            members: &members,
        },
        metric_name: "node_cpu_seconds_total",
        func: case.func,
        range_ms: case.range,
        scale: case.scale,
        grid,
        window: (lo, hi),
        level: Some(LevelRead {
            table: &table,
            res_ms: case.res,
            served: (lo, hi),
            built: (case.points > 1).then_some(BuiltCut {
                shard: if case.dist { "_shard_num" } else { "1" },
                shards: 1,
            }),
            markers_hi: hi,
        }),
    };
    level_aggregate_statement(
        &side,
        &hist_table,
        case.grouping.as_ref(),
        grid,
        case.op,
        &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        &Counts {
            hist_parts: Some(&hist_parts),
        },
        ids_once,
    )
}

/// The two statements of one case: `(before, after)`, the whole statement
/// and the level side's steps of each.
struct Rendered {
    before: String,
    after: String,
    steps_before: String,
    steps_after: String,
}

fn render(fx: &Fixture, case: &Case) -> Rendered {
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let mut known: Vec<(u128, LabelSet)> = case
        .series
        .iter()
        .map(|&number| {
            let (inst, cpu, mode) = (number / 128, (number / 8) % 16, (number % 8) as usize);
            (
                fx.fps[&number],
                LabelSet::from_verbatim([
                    ("cpu".to_string(), cpu.to_string()),
                    ("instance".to_string(), format!("i{inst}")),
                    ("job".to_string(), "node".to_string()),
                    ("mode".to_string(), MODES[mode].to_string()),
                ]),
            )
        })
        .collect();
    known.sort_by_key(|(fp, _)| *fp);
    let lits: Vec<FpLiteral> = known
        .iter()
        .map(|(fp, _)| Fingerprint::from_raw(*fp).sql_literal())
        .collect();
    let pairs: Vec<(FpLiteral, &LabelSet)> = lits
        .iter()
        .cloned()
        .zip(known.iter().map(|(_, l)| l))
        .collect();
    let members = members_known(&pairs);
    let list = render_fingerprint_list(&lits);
    let start = fx.end - case.back;
    let (lo, hi) = (
        start - case.range,
        start + i64::from(case.points - 1) * case.step,
    );
    let suffix = if case.dist { "_dist" } else { "" };
    let table = format!("metric_samples_{}s{suffix}", case.res / 1000);
    let hist_table = format!("metric_hist_samples{suffix}");
    let hist_parts = hist_part(Set::List(&list), (lo, hi));
    let grid = Grid {
        start_ms: start,
        step_ms: case.step,
        points: case.points,
        lookback_ms: 300_000,
        later_ms: Some(0),
    };
    let side = SideSql {
        tenant: &tenant,
        samples_table: "metric_samples",
        labels_table: "metric_labels",
        series: SideSeries::Known {
            list: &list,
            members: &members,
        },
        metric_name: "node_cpu_seconds_total",
        func: case.func,
        range_ms: case.range,
        scale: case.scale,
        grid,
        window: (lo, hi),
        level: Some(LevelRead {
            table: &table,
            res_ms: case.res,
            served: (lo, hi),
            built: (case.points > 1).then_some(BuiltCut {
                shard: if case.dist { "_shard_num" } else { "1" },
                shards: 1,
            }),
            markers_hi: hi,
        }),
    };
    let after = level_aggregate_fetch(
        &side,
        &hist_table,
        case.grouping.as_ref(),
        grid,
        case.op,
        &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        &Counts {
            hist_parts: Some(&hist_parts),
        },
        false,
    );
    let steps_after = series_steps(&side, grid).to_string();
    let steps_before = before::series_steps(&side, grid);
    assert_eq!(
        after.matches(&steps_after).count(),
        1,
        "the level steps, once, in the statement"
    );
    let before = after.replace(&steps_after, &steps_before);
    let with = format!(
        "WITH {start} AS grid_start, {} AS grid_step, {} AS grid_n, 0 AS hist_n\n",
        case.step, case.points
    );
    let steps = |s: &str| {
        format!(
            "{with}SELECT toString(fingerprint) AS fp, gi, reinterpretAsUInt64(v) AS bits FROM (\n{s}\n) ORDER BY fingerprint, gi"
        )
    };
    Rendered {
        steps_before: steps(&steps_before),
        steps_after: steps(&steps_after),
        before,
        after,
    }
}

/// Plan section 5.5's 68 cases, in its order, with each one's data rows.
fn cases() -> Vec<(Case, usize)> {
    let mut out = Vec::new();
    let with = |mut c: Case, func: PushedRangeFn| {
        c.func = func;
        c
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
    out
}

/// T-Pcut-5: whether `gid` is the carrier's key, `('', 'built')`.
fn carrier(gid: &[(String, String)]) -> bool {
    matches!(gid, [(k, v)] if k.is_empty() && v == "built")
}

/// T-Pcut-5: the point a case's carrier holds, `rollup::built_point` over
/// the fixture's run rows its statement reads (`t_end > lo`, `t_last <`
/// the window's end, one shard); `None` for a case that reads no point
/// (one step).
fn built_point_of(fx: &Fixture, case: &Case) -> Option<i64> {
    if case.points <= 1 {
        return None;
    }
    let start = fx.end - case.back;
    let (lo, hi) = (
        start - case.range,
        start + i64::from(case.points - 1) * case.step,
    );
    let (res, n_rows, lag) = LEVEL_ROWS
        .into_iter()
        .find(|(res, _, _)| *res == case.res)
        .expect("a fixture level");
    let (t_end, t_last) = (fx.end - lag, fx.end - n_rows * res);
    let runs: Vec<(u32, i64)> = if t_end > lo && t_last < hi {
        vec![(1, t_end)]
    } else {
        Vec::new()
    };
    Some(pulsus_read::metrics::rollup::built_point(&runs, 1, lo))
}

/// Whether `gid` is a sentinel row's key: one pair with an empty name.
fn sentinel(gid: &[(String, String)]) -> bool {
    gid.len() == 1 && gid[0].0.is_empty()
}

/// **D1 (issue #967): the level statement answers as before.** For each
/// case, (a) the whole statements' rows, ordered, the same values to the
/// bit; (b) the level steps' `fingerprint, gi, v` the same; (c) the data
/// rows the plan's count; (d) the new statement is the rows form. Each on
/// both fixtures: merged, and in several active parts per partition.
#[tokio::test(flavor = "multi_thread")]
async fn the_level_statement_answers_as_before() {
    skip_unless_live!();
    let guard = fixtures().await;
    let all = cases();
    assert_eq!(all.len(), 68, "the plan's 68 cases");
    let mut failures = Vec::new();
    for fx in guard.iter() {
        let state = fx.state;
        let mut data_rows = 0;
        for (i, (spec, want)) in all.iter().enumerate() {
            let case = i + 1;
            let rendered = render(fx, spec);
            let ordered = |s: &str| {
                format!(
                    "SELECT gid, gi, reinterpretAsUInt64(agg) AS bits FROM (\n{s}\n) ORDER BY gid, gi"
                )
            };
            let rows_before: Vec<AggRow> = rows(&fx.client, &ordered(&rendered.before)).await;
            let rows_after: Vec<AggRow> = rows(&fx.client, &ordered(&rendered.after)).await;
            // T-Pcut-5: the carrier row, at `gi = grid_n`, checked apart.
            let (carried, rows_after): (Vec<AggRow>, Vec<AggRow>) =
                rows_after.into_iter().partition(|x| carrier(&x.gid));
            // A statement that counts a histogram sample (`hist_n > 0`)
            // reads no level row, so no run row either: no carrier.
            let hist_n = rows_after.iter().any(|x| {
                matches!(&x.gid[..], [(k, v)] if k.is_empty() && v == "hist_n")
                    && x.bits.is_some_and(|v| f64::from_bits(v) > 0.0)
            });
            let point = built_point_of(fx, spec).filter(|_| !hist_n);
            // The steps alone are read with `hist_n` 0, so they carry it.
            let steps_point = built_point_of(fx, spec);
            let got: Vec<(u32, Option<i64>)> = carried
                .iter()
                .map(|x| (x.gi, x.bits.map(|v| f64::from_bits(v) as i64)))
                .collect();
            let want_rows: Vec<(u32, Option<i64>)> =
                point.map(|b| (spec.points, Some(b))).into_iter().collect();
            if got != want_rows {
                failures.push(format!(
                    "{state} case {case} (a): carrier rows {got:?}, want {want_rows:?}"
                ));
            }
            if rows_before != rows_after {
                let first = rows_before
                    .iter()
                    .zip(&rows_after)
                    .position(|(x, y)| x != y)
                    .unwrap_or(rows_before.len().min(rows_after.len()));
                failures.push(format!(
                "{state} case {case} (a): {} rows before, {} after; first difference at row {first}: {:?} / {:?}",
                rows_before.len(),
                rows_after.len(),
                rows_before.get(first),
                rows_after.get(first)
            ));
            }
            let sa: Vec<StepRow> = rows(&fx.client, &rendered.steps_before).await;
            let sb: Vec<StepRow> = rows(&fx.client, &rendered.steps_after).await;
            // T-Pcut-5: the steps with `gi < grid_n` compared as before; the
            // one step at `gi = grid_n` is the carrier, its value the point.
            let (carried, sb): (Vec<StepRow>, Vec<StepRow>) =
                sb.into_iter().partition(|x| x.gi == spec.points);
            let got: Vec<(String, i64)> = carried
                .iter()
                .map(|x| (x.fp.clone(), f64::from_bits(x.bits) as i64))
                .collect();
            let want_rows: Vec<(String, i64)> = steps_point
                .map(|b| ("0".to_string(), b))
                .into_iter()
                .collect();
            if got != want_rows {
                failures.push(format!(
                    "{state} case {case} (b): carrier steps {got:?}, want {want_rows:?}"
                ));
            }
            if sa != sb {
                failures.push(format!(
                    "{state} case {case} (b): {} steps before, {} after",
                    sa.len(),
                    sb.len()
                ));
            }
            let data = rows_after.iter().filter(|x| !sentinel(&x.gid)).count();
            data_rows += data;
            if data != *want {
                failures.push(format!(
                    "{state} case {case} (c): {data} data rows, {want} expected"
                ));
            }
            if !rendered.after.contains("AS ft") {
                failures.push(format!(
                    "{state} case {case} (d): the new statement has no `AS ft`"
                ));
            }
        }
        eprintln!("D1 {state}: 68 cases, {data_rows} data rows");
    }
    assert!(failures.is_empty(), "D1:\n{}", failures.join("\n"));
}

/// **Issue #983 (plan section 7.2): the statement that names its IDs
/// once answers as today's.** Each fixed case, and an `increase` whose
/// range is not a whole number of 720 s buckets (`[30m]` read as 36 min,
/// so `scale` is set), runs whole on both texts: the same rows, ordered,
/// the same values to the bit. Both fixtures.
#[tokio::test(flavor = "multi_thread")]
async fn the_level_statement_answers_the_same_with_its_ids_once() {
    skip_unless_live!();
    let guard = fixtures().await;
    let mut all: Vec<Case> = cases().into_iter().map(|(c, _)| c).collect();
    all.push(Case {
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
    });
    let mut failures = Vec::new();
    for fx in guard.iter() {
        let state = fx.state;
        for (i, spec) in all.iter().enumerate() {
            let case = i + 1;
            let ordered = |s: &str| {
                format!(
                    "SELECT gid, gi, reinterpretAsUInt64(agg) AS bits FROM (\n{s}\n) ORDER BY gid, gi"
                )
            };
            let mut today: Vec<AggRow> =
                rows(&fx.client, &ordered(&level_statement(fx, spec, false).sql)).await;
            today.sort_by(|a, b| (&a.gid, a.gi).cmp(&(&b.gid, b.gi)));
            let once = level_statement(fx, spec, true);
            let once: Vec<AggRow> = match once.rows {
                RowFormat::Plain => match try_rows::<AggRow>(&fx.client, &ordered(&once.sql)).await
                {
                    Ok(mut r) => {
                        r.sort_by(|a, b| (&a.gid, a.gi).cmp(&(&b.gid, b.gi)));
                        r
                    }
                    Err(e) => {
                        failures.push(format!("{state} case {case}: with the IDs once: {e}"));
                        continue;
                    }
                },
                // Issue #989 step 1: the keyed form's rows, read through
                // the reader's own decoder (`push_keyed`, `seal`,
                // `range_rows_node`), as `gid, gi, bits` rows.
                RowFormat::Keyed => match keyed(&fx.client, spec, fx.end, &once.sql).await {
                    Ok(r) => r,
                    Err(e) => {
                        failures.push(format!("{state} case {case}: keyed: {e}"));
                        continue;
                    }
                },
            };
            if today != once {
                let first = today
                    .iter()
                    .zip(&once)
                    .position(|(x, y)| x != y)
                    .unwrap_or(today.len().min(once.len()));
                failures.push(format!(
                    "{state} case {case}: {} rows today, {} with the IDs once; first difference at row {first}: {:?} / {:?}",
                    today.len(),
                    once.len(),
                    today.get(first),
                    once.get(first)
                ));
            }
            if case == all.len() && today.iter().filter(|x| !sentinel(&x.gid)).count() == 0 {
                failures.push(format!(
                    "{state} case {case}: the increase case has no data row"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "IDs once:\n{}", failures.join("\n"));
}

/// A keyed statement's rows read through the reader's own decoder
/// (`RangeRows::push_keyed`, `seal`, `range_rows_node`), as the plain
/// statement's rows: each output sample as `gid, gi, bits`, its labels
/// and step from the node; the two sentinels as their counts. Ordered by
/// `gid, gi`.
async fn keyed(client: &ChClient, case: &Case, end: i64, sql: &str) -> Result<Vec<AggRow>, String> {
    let mut rows = RangeRows::default();
    for row in try_rows::<KeyedAggRow>(
        client,
        &format!("SELECT arm, gx, gid, gi, agg FROM (\n{sql}\n)"),
    )
    .await?
    {
        rows.push_keyed(row);
    }
    let rows = rows.seal().map_err(|e| format!("{e:?}"))?;
    let start = end - case.back;
    let mut out = vec![
        AggRow {
            gid: vec![(String::new(), String::new())],
            gi: 0,
            bits: Some(rows.histograms().to_bits()),
        },
        AggRow {
            gid: vec![(String::new(), "hist_n".to_string())],
            gi: 0,
            bits: Some(rows.hist_n().to_bits()),
        },
    ];
    // P3-cut: the carrier's point, as the decoder read it.
    if let Some(built) = rows.built() {
        out.push(AggRow {
            gid: vec![(String::new(), "built".to_string())],
            gi: case.points,
            bits: Some((built as f64).to_bits()),
        });
    }
    let push = RangePush {
        op: case.op,
        func: case.func,
        selector: 0,
        metric_name: Some("node_cpu_seconds_total".to_string()),
        grouping: case.grouping.clone(),
        grid: Grid {
            start_ms: start,
            step_ms: case.step,
            points: case.points,
            lookback_ms: 300_000,
            later_ms: Some(0),
        },
        range_ms: case.range,
        table: None,
    };
    match range_rows_node(&push, rows, true, &CancelToken::never()).map_err(|e| format!("{e:?}"))? {
        RangeOutcome::Node(node) => {
            for step in &node.vectors() {
                for sample in step {
                    out.push(AggRow {
                        gid: sample.labels.0.to_vec(),
                        gi: ((sample.t_ms - start) / case.step) as u32,
                        bits: Some(sample.v.to_bits()),
                    });
                }
            }
        }
        // The histogram count is already in the sentinel row.
        RangeOutcome::Histograms(_) => {}
    }
    out.sort_by(|a, b| (&a.gid, a.gi).cmp(&(&b.gid, b.gi)));
    Ok(out)
}

/// The named queries of the plan's section 5.1, on local tables (`dist`
/// false) or through `_dist`.
fn named(name: &str, dist: bool) -> Case {
    let case = match name {
        "Q1" => Case::new(iowait8(), 60_000, 5 * MIN, 30 * MIN, 2 * MIN, 5),
        "Q2" => Case::new(instance3(), 60_000, 5 * MIN, 6 * HOUR + 10 * MIN, MIN, 361),
        "Q3" => Case::new(instance3(), TWELVE_MIN, HOUR, 24 * HOUR, TWELVE_MIN, 121),
        "Q4" => Case::new(instance3(), TWO_HOURS, 2 * HOUR, 7 * DAY, TWO_HOURS, 85),
        "Q5" => Case::new(iowait8(), 60_000, 5 * MIN, 2 * HOUR, MIN, 1),
        "Q7" => Case::new(instance3(), TWELVE_MIN, HOUR, 7 * DAY, TWELVE_MIN, 841),
        "Q8" => Case::new(
            instance3(),
            60_000,
            5 * MIN,
            24 * HOUR + 10 * MIN,
            MIN,
            1441,
        ),
        other => panic!("no query {other}"),
    };
    Case { dist, ..case }
}

fn median(xs: &[u64]) -> f64 {
    let mut xs = xs.to_vec();
    xs.sort_unstable();
    let count = xs.len();
    if count % 2 == 1 {
        xs[count / 2] as f64
    } else {
        (xs[count / 2 - 1] + xs[count / 2]) as f64 / 2.0
    }
}

/// The rounds whose bytes are compared: the first nine pairs, addendum 1's
/// rule, which addendum 2 keeps. More pairs would widen before's spread and
/// let a steady increase through.
const BYTE_ROUNDS: usize = 9;

/// Whether `pairs` of `(before, after)` bytes, in round order, show an
/// increase: over the first [`BYTE_ROUNDS`] pairs, the median after above
/// the median before plus before's own spread (max − min).
fn bytes_grew(pairs: &[(u64, u64)]) -> bool {
    let first = &pairs[..BYTE_ROUNDS];
    let before: Vec<u64> = first.iter().map(|(b, _)| *b).collect();
    let after: Vec<u64> = first.iter().map(|(_, a)| *a).collect();
    let spread = before.iter().max().unwrap() - before.iter().min().unwrap();
    median(&after) > median(&before) + spread as f64
}

/// A steady +8 bytes fails although a later before round read
/// `BASE_BYTES` + 8: the first nine before readings are `BASE_BYTES`, one of
/// the next six is 8 more, and every after reading is its paired before plus 8 (code review fix2 r1).
#[test]
fn a_steady_increase_fails_the_bytes_rule() {
    const BASE_BYTES: u64 = 41_217_860;
    let before: Vec<u64> = (0..15)
        .map(|i| if i == 11 { BASE_BYTES + 8 } else { BASE_BYTES })
        .collect();
    let pairs: Vec<(u64, u64)> = before.iter().map(|b| (*b, b + 8)).collect();
    assert!(bytes_grew(&pairs), "a steady +8 must fail: {pairs:?}");
    let same: Vec<(u64, u64)> = before.iter().map(|b| (*b, *b)).collect();
    assert!(!bytes_grew(&same), "equal bytes must pass: {same:?}");
}

/// Rounds of (before, after) per query; a row the first rounds leave
/// undecided is measured again alone at [`RERUN_ROUNDS`] (addendum 2).
const ROUNDS: usize = 15;
const RERUN_ROUNDS: usize = 30;

/// The timed rows of the gate, both states together: per state the pooled
/// planning row, 7 local CPU rows and Q1 `_dist`'s CPU (addendum 2).
const TIMED_ROWS: u64 = 18;

/// The local queries and Q1 through `_dist`, the gate's named queries.
const LOCAL: [&str; 7] = ["Q1", "Q2", "Q3", "Q4", "Q5", "Q7", "Q8"];

/// Each named query's after statement has at most these `SELECT`s and
/// `->` (addendum 2): what the builder renders, so a statement that grows
/// fails without timing.
fn shape_ceiling(query: &str) -> (usize, usize) {
    match query {
        "Q1" | "Q2" | "Q8" => (20, 16),
        "Q3" | "Q4" | "Q7" => (20, 19),
        "Q5" => (17, 14),
        other => panic!("no query {other}"),
    }
}

/// The interval rank of addendum 2: the largest `rank` with
/// `P(Binomial(pairs, ½) ≤ rank − 1) ≤ 0.05 / (2 × TIMED_ROWS)`, so that
/// equal statements put any one row's interval wholly on one side of 1 with
/// probability at most 0.05 / 18.
fn interval_rank(pairs: usize) -> usize {
    let pairs = pairs as u32;
    let choose = |n: u32, i: u32| -> u128 {
        (0..i).fold(1u128, |c, j| c * u128::from(n - j) / u128::from(j + 1))
    };
    let total = 1u128 << pairs;
    let mut rank = 0;
    for j in 1..=pairs / 2 {
        let below: u128 = (0..j).map(|i| choose(pairs, i)).sum();
        // below / total <= 0.05 / (2 m), in integers.
        if below * 2 * u128::from(TIMED_ROWS) * 100 <= 5 * total {
            rank = j as usize;
        }
    }
    rank
}

/// One timed row's verdict over its paired ratios `after_i / before_i`.
enum Verdict {
    Pass,
    Fail,
    Undecided,
}

/// The sorted ratios' interval `(k-th smallest, k-th largest)` and its
/// verdict against `ceiling`.
fn decide(ratios: &[f64], ceiling: f64) -> (Verdict, usize, f64, f64) {
    let mut sorted = ratios.to_vec();
    sorted.sort_by(f64::total_cmp);
    let rank = interval_rank(sorted.len());
    let (lo, hi) = (sorted[rank - 1], sorted[sorted.len() - rank]);
    let verdict = if hi <= ceiling {
        Verdict::Pass
    } else if lo > ceiling {
        Verdict::Fail
    } else {
        Verdict::Undecided
    };
    (verdict, rank, lo, hi)
}

fn median_f(xs: &[f64]) -> f64 {
    let mut sorted = xs.to_vec();
    sorted.sort_by(f64::total_cmp);
    let count = sorted.len();
    if count % 2 == 1 {
        sorted[count / 2]
    } else {
        (sorted[count / 2 - 1] + sorted[count / 2]) / 2.0
    }
}

/// The interval ranks addendum 2 names.
#[test]
fn the_interval_rank_is_the_addendums() {
    assert_eq!(interval_rank(15), 2);
    assert_eq!(interval_rank(30), 7);
}

/// **C1 (issue #967): the level statement spends less CPU**, and reads no
/// more (plan 6.3, addenda 1 and 2). Each fixture, merged and in several
/// active parts per partition with merges stopped:
///
/// - every run, no timing: each named query's after statement has at most
///   the `SELECT`s and `->` the builder renders ([`shape_ceiling`]);
/// - 15 rounds of (before, after) alternating per query after one warm-up
///   each, read back from `system.query_log`. `read_rows` the same in every
///   round; `read_bytes`, over the first nine pairs (addendum 1's nine-round
///   rule): the median after at most the median before plus before's own
///   spread, exact wherever the unchanged statement read the
///   same bytes every round (addendum 1). The plan's r1 text, with
///   `t_last > 0` in the instant scan's `WHERE`, read 323,993 bytes on Q5
///   against today's 287,561 (+12.7 %); a steady increase like that moves
///   the median and fails;
/// - the timed rows, each judged on its own paired ratios `after_i /
///   before_i`: pooled planning (the four phase counters summed over the 7
///   local queries, per round) at most 0.85; CPU per local query at most
///   1.00; Q1 `_dist` CPU at most 0.80. A row passes when its interval's top
///   ([`decide`]) is at most its ceiling and fails when its bottom is above
///   it; otherwise that row alone is measured again at 30 rounds, and if
///   still undecided its median decides.
#[tokio::test(flavor = "multi_thread")]
async fn the_level_statement_spends_less_cpu() {
    skip_unless_live!();
    let guard = fixtures().await;
    let mut failures = Vec::new();
    let mut tables = Vec::new();
    for fx in guard.iter() {
        let (failed, table) = gate(fx).await;
        failures.extend(failed);
        tables.extend(table);
    }
    eprintln!("C1:\n{}", tables.join("\n"));
    assert!(
        failures.is_empty(),
        "C1:\n{}\n\n{}",
        failures.join("\n"),
        tables.join("\n")
    );
}

/// One named query's (before, after) log rows, paired by round.
type Paired = Vec<(LogRow, LogRow)>;

/// Runs `queries` for `rounds` rounds of (before, after) alternating, after
/// one warm-up each, and reads their log rows back, paired by round.
async fn measure(
    fx: &Fixture,
    queries: &[(&str, bool)],
    rounds: usize,
    tag: &str,
) -> std::collections::BTreeMap<(String, bool), Paired> {
    let db = &fx.db;
    let state = fx.state;
    let since = rows::<StrRow>(&fx.client, "SELECT toString(now64(6)) AS s")
        .await
        .remove(0)
        .text;
    let comment = |q: &str, path: &str, side: &str, round: usize| {
        format!("967_cpu_{state}_{tag}_{q}_{path}_{side}_{round}")
    };
    let mut sent = 0;
    for (query, dist) in queries {
        let path = if *dist { "dist" } else { "local" };
        let rendered = render(fx, &named(query, *dist));
        let run = |sql: &str, comment: String| {
            let sql = format!("{sql}\nFORMAT Null");
            let client = &fx.client;
            async move {
                client
                    .execute(
                        &sql,
                        &QuerySettings::new().set("log_comment", comment),
                        Idempotency::Idempotent,
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{e}"));
            }
        };
        run(
            &rendered.before,
            format!("967_warm_{state}_{tag}_{query}_{path}_before"),
        )
        .await;
        run(
            &rendered.after,
            format!("967_warm_{state}_{tag}_{query}_{path}_after"),
        )
        .await;
        for round in 0..rounds {
            run(&rendered.before, comment(query, path, "before", round)).await;
            run(&rendered.after, comment(query, path, "after", round)).await;
            sent += 2;
        }
    }
    let filter = format!(
        "startsWith(log_comment, '967_cpu_{state}_{tag}_') AND current_database = '{db}' \
         AND is_initial_query AND query_start_time_microseconds >= toDateTime64('{since}', 6)"
    );
    settle_query_log(&[&fx.client], &filter, sent).await;
    let log: Vec<LogRow> = rows(
        &fx.client,
        &format!(
            "SELECT log_comment, ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu, \
               ProfileEvents['QueryParseMicroseconds'] AS parse, \
               ProfileEvents['QueryAnalysisMicroseconds'] AS analysis, \
               ProfileEvents['QueryPlanBuildMicroseconds'] AS build, \
               ProfileEvents['QueryPlanOptimizeMicroseconds'] AS optimize, \
               read_rows, read_bytes \
             FROM system.query_log WHERE type = 'QueryFinish' AND {filter}"
        ),
    )
    .await;
    assert_eq!(log.len() as u64, sent, "one finished row per statement");
    let find = |stamp: String| -> LogRow {
        log.iter()
            .find(|r| r.log_comment == stamp)
            .unwrap_or_else(|| panic!("no row for {stamp}"))
            .clone()
    };
    queries
        .iter()
        .map(|(query, dist)| {
            let path = if *dist { "dist" } else { "local" };
            let pairs = (0..rounds)
                .map(|round| {
                    (
                        find(comment(query, path, "before", round)),
                        find(comment(query, path, "after", round)),
                    )
                })
                .collect();
            ((query.to_string(), *dist), pairs)
        })
        .collect()
}

fn planning(row: &LogRow) -> u64 {
    row.parse + row.analysis + row.build + row.optimize
}

/// A timed row of addendum 2.
#[derive(Clone, Copy)]
enum Timed {
    /// The four phase counters summed over the 7 local queries, per round.
    PooledPlanning,
    /// One query's CPU.
    Cpu(&'static str, bool),
}

impl Timed {
    fn name(self) -> String {
        match self {
            Timed::PooledPlanning => "pooled planning".to_string(),
            Timed::Cpu(q, dist) => format!("{q} {} CPU", if dist { "dist" } else { "local" }),
        }
    }

    fn ceiling(self) -> f64 {
        match self {
            Timed::PooledPlanning => 0.85,
            Timed::Cpu(_, true) => 0.80,
            Timed::Cpu(_, false) => 1.00,
        }
    }

    /// The queries this row is measured from.
    fn queries(self) -> Vec<(&'static str, bool)> {
        match self {
            Timed::PooledPlanning => LOCAL.iter().map(|q| (*q, false)).collect(),
            Timed::Cpu(q, dist) => vec![(q, dist)],
        }
    }

    /// The row's paired ratios `after_i / before_i`.
    fn ratios(
        self,
        measured: &std::collections::BTreeMap<(String, bool), Paired>,
        rounds: usize,
    ) -> Vec<f64> {
        match self {
            Timed::PooledPlanning => (0..rounds)
                .map(|i| {
                    let (before, after) = LOCAL.iter().fold((0u64, 0u64), |(b, a), q| {
                        let (pb, pa) = &measured[&(q.to_string(), false)][i];
                        (b + planning(pb), a + planning(pa))
                    });
                    after as f64 / before as f64
                })
                .collect(),
            Timed::Cpu(q, dist) => measured[&(q.to_string(), dist)]
                .iter()
                .map(|(b, a)| a.cpu as f64 / b.cpu as f64)
                .collect(),
        }
    }
}

/// One verdict's line: the ratios, interval, rank and ceiling.
fn verdict_line(ratios: &[f64], ceiling: f64) -> (Verdict, String) {
    let (verdict, rank, lo, hi) = decide(ratios, ceiling);
    let mut sorted = ratios.to_vec();
    sorted.sort_by(f64::total_cmp);
    let text: Vec<String> = sorted.iter().map(|r| format!("{r:.2}")).collect();
    let word = match verdict {
        Verdict::Pass => "pass",
        Verdict::Fail => "FAIL",
        Verdict::Undecided => "undecided",
    };
    (
        verdict,
        format!(
            "{word}: n {}, k {rank}, interval [{lo:.2}, {hi:.2}], median {:.2}, ceiling {ceiling:.2}; ratios {}",
            ratios.len(),
            median_f(ratios),
            text.join(" ")
        ),
    )
}

/// C1's rules on one fixture: the failures and the table.
async fn gate(fx: &Fixture) -> (Vec<String>, Vec<String>) {
    let state = fx.state;
    let queries: Vec<(&str, bool)> = LOCAL
        .iter()
        .map(|q| (*q, false))
        .chain([("Q1", true)])
        .collect();
    let mut failures = Vec::new();
    let mut table = vec![format!("{state}: shape, rows and bytes")];
    // Every run, no timing: the statement's size.
    for (query, dist) in &queries {
        let after = render(fx, &named(query, *dist)).after;
        let (selects, lambdas) = (after.matches("SELECT").count(), after.matches("->").count());
        let (s_max, l_max) = shape_ceiling(query);
        let path = if *dist { "dist" } else { "local" };
        table.push(format!(
            "{state} | {query} | {path} | {selects} SELECTs, {lambdas} lambdas (at most {s_max}, {l_max})"
        ));
        if selects > s_max || lambdas > l_max {
            failures.push(format!(
                "{state} {query} {path}: {selects} SELECTs and {lambdas} lambdas, at most {s_max} and {l_max}"
            ));
        }
    }
    let measured = measure(fx, &queries, ROUNDS, "main").await;
    for (query, dist) in &queries {
        let path = if *dist { "dist" } else { "local" };
        let pairs = &measured[&(query.to_string(), *dist)];
        // Bytes: the first nine pairs (addendum 1's rule, kept by
        // addendum 2); timing uses all 15.
        let bytes_b: Vec<u64> = pairs[..BYTE_ROUNDS]
            .iter()
            .map(|(b, _)| b.read_bytes)
            .collect();
        let bytes_a: Vec<u64> = pairs[..BYTE_ROUNDS]
            .iter()
            .map(|(_, a)| a.read_bytes)
            .collect();
        let rows_b: Vec<u64> = pairs.iter().map(|(b, _)| b.read_rows).collect();
        let rows_a: Vec<u64> = pairs.iter().map(|(_, a)| a.read_rows).collect();
        let spread = bytes_b.iter().max().unwrap() - bytes_b.iter().min().unwrap();
        let bytes_pairs: Vec<(u64, u64)> = pairs
            .iter()
            .map(|(b, a)| (b.read_bytes, a.read_bytes))
            .collect();
        let line = format!(
            "{state} | {query} | {path} | read_rows {:?} → {:?} | read_bytes median {} → {} (before's spread {spread})",
            rows_b.iter().collect::<std::collections::BTreeSet<_>>(),
            rows_a.iter().collect::<std::collections::BTreeSet<_>>(),
            median(&bytes_b),
            median(&bytes_a),
        );
        table.push(line.clone());
        if rows_a.iter().chain(&rows_b).any(|r| *r != rows_b[0]) {
            failures.push(format!("read_rows differ: {line}"));
        }
        // The spread rule on every query and path, in both states
        // (addendum 1 and its note): which statements vary depends on how
        // the rows sit in parts.
        if bytes_grew(&bytes_pairs) {
            failures.push(format!(
                "read_bytes median above before's spread: {line}; before {bytes_b:?}, after {bytes_a:?}"
            ));
        }
    }
    table.push(format!("{state}: timed rows (addendum 2)"));
    let timed: Vec<Timed> = [Timed::PooledPlanning]
        .into_iter()
        .chain(LOCAL.iter().map(|q| Timed::Cpu(q, false)))
        .chain([Timed::Cpu("Q1", true)])
        .collect();
    for row in timed {
        let ceiling = row.ceiling();
        let (verdict, first) = verdict_line(&row.ratios(&measured, ROUNDS), ceiling);
        let mut line = format!("{state} | {} | {first}", row.name());
        let failed = match verdict {
            Verdict::Pass => false,
            Verdict::Fail => true,
            Verdict::Undecided => {
                // One confirmatory rerun of this row alone.
                let again = measure(fx, &row.queries(), RERUN_ROUNDS, "rerun").await;
                let ratios = row.ratios(&again, RERUN_ROUNDS);
                let (v2, second) = verdict_line(&ratios, ceiling);
                line.push_str(&format!(" | rerun {second}"));
                match v2 {
                    Verdict::Pass => false,
                    Verdict::Fail => true,
                    Verdict::Undecided => {
                        let pass = median_f(&ratios) <= ceiling;
                        line.push_str(if pass {
                            " | median decides: pass"
                        } else {
                            " | median decides: FAIL"
                        });
                        !pass
                    }
                }
            }
        };
        if failed {
            failures.push(line.clone());
        }
        table.push(line);
    }
    (failures, table)
}

/// One case as stages (issue #989 step P8a), and its series.
fn staged(fx: &Fixture, case: &Case) -> (String, SeriesTable) {
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let mut table = Numbering::new(case.grouping.as_ref(), 0);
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
    let hist_parts = hist_part(Set::SeriesIds, window);
    let text = stages::fold_statement(&stages::FoldSql {
        side: SideSql {
            tenant: &tenant,
            samples_table: "metric_samples",
            labels_table: "",
            series: SideSeries::Ids {
                ids: names::SERIES_IDS_SELECT,
            },
            metric_name: "node_cpu_seconds_total",
            func: case.func,
            range_ms: case.range,
            scale: case.scale,
            grid: Grid {
                start_ms: start,
                step_ms: case.step,
                points: case.points,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            window,
            level: Some(LevelRead {
                table: &level,
                res_ms: case.res,
                served: window,
                built: (case.points > 1).then_some(BuiltCut {
                    shard: if case.dist { "_shard_num" } else { "1" },
                    shards: 1,
                }),
                markers_hi: window.1,
            }),
        },
        lists: names::TableName::Lhs,
        op: case.op,
        steps: &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        hist_samples_table: &format!("metric_hist_samples{suffix}"),
        hist_parts: Some(&hist_parts),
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

/// Issue #967's 68 cases and #983's `increase`, each with its rows of groups.
fn p8a_cases() -> Vec<(Case, usize)> {
    let mut all = cases();
    all.push((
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
    all
}

/// Writes T-P8a-3's expected answers to `P8A_WRITE`, from the level statement
/// the aggregate's replaces: a line a case, the same on both fixtures.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the expected answers"]
async fn write_p8a_rows() {
    let guard = fixtures().await;
    let mut written: Vec<String> = Vec::new();
    for fx in guard.iter() {
        let mut lines = String::new();
        for (at, (case, _)) in p8a_cases().iter().enumerate() {
            let sql = format!(
                "SELECT gid, gi, reinterpretAsUInt64(agg) AS bits FROM (\n{}\n)",
                level_statement(fx, case, false).sql
            );
            let mut told = Told::new();
            for row in rows::<AggRow>(&fx.client, &sql).await {
                let bits = row.bits.expect("a value");
                match &row.gid[..] {
                    [(name, what)] if name.is_empty() => {
                        let what = match what.as_str() {
                            "" => "own",
                            "hist_n" => "scope",
                            "built" => "built",
                            other => panic!("a row of no name: {other}"),
                        };
                        told.extend(fact(fx, what, bits));
                    }
                    labels => told.push((group_text(labels), row.gi, bits)),
                }
            }
            lines.push_str(&told_line(at + 1, told));
            lines.push('\n');
        }
        written.push(lines);
    }
    assert_eq!(written[0], written[1], "merged and unmerged parts");
    std::fs::write(std::env::var("P8A_WRITE").expect("P8A_WRITE"), &written[0]).expect("write");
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
    let all = p8a_cases();
    assert_eq!((all.len(), recorded.len()), (69, 69), "the cases");
    let mut failures = Vec::new();
    for fx in guard.iter() {
        for (at, ((case, want_rows), want)) in all.iter().zip(&recorded).enumerate() {
            let tag = format!("{} case {}", fx.state, at + 1);
            let (text, table) = staged(fx, case);
            let groups: Vec<String> = table.groups().map(|labels| group_text(&labels.0)).collect();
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
                    let group = &groups[row.sn as usize - 1];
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
        lookback_ms: 300_000,
        later_ms: Some(0),
    };
    let fold =
        "  arraySum(arrayMap((x, j) -> round(x) * pow(10, j - 1), vs, arrayEnumerate(vs))) AS agg";
    let sum = range_agg_expression(RangeAggOp::Sum);
    let mut table = Numbering::new(None, ids.len());
    for (fp, i) in ids.iter().rev() {
        table.meet(
            "",
            Fingerprint::from_raw(*fp),
            [("i", i.as_str())].into_iter(),
        );
    }
    let table = table.finish();
    let hist_parts = hist_part(Set::SeriesIds, window);
    let sql = stages::fold_statement(&stages::FoldSql {
        side: SideSql {
            tenant: &tenant,
            samples_table: "metric_samples",
            labels_table: "",
            series: SideSeries::Ids {
                ids: names::SERIES_IDS_SELECT,
            },
            metric_name: "o983_total",
            func: PushedRangeFn::Rate,
            range_ms: step,
            scale: None,
            grid,
            window,
            level: Some(LevelRead {
                table: "metric_samples_720s",
                res_ms: 720_000,
                served: window,
                built: Some(BuiltCut {
                    shard: "1",
                    shards: 1,
                }),
                markers_hi: window.1,
            }),
        },
        lists: names::TableName::Lhs,
        op: RangeAggOp::Sum,
        steps: &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        hist_samples_table: "metric_hist_samples",
        hist_parts: Some(&hist_parts),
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
