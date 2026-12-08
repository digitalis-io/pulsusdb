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
use pulsus_promql::Grouping;
use pulsus_read::metrics::grouped::{Grid, PushedRangeFn, RangeAggOp};
use pulsus_read::metrics::grouped_sql::{
    BuiltCut, Counts, LevelRead, SideSeries, SideSql, level_aggregate_fetch, members_known,
    series_steps,
};
use pulsus_read::metrics::rollup::hist_part;
use pulsus_read::metrics::sample_sql::render_fingerprint_list;
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pushed_rate_corpus::{drop_database, now_ms, test_config};
use query_log_wait::settle_query_log;

const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;
const T: i64 = 720_000;
const W: i64 = 7_200_000;

static DB: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_promql_rollup_statement");
/// The same rows in several active parts per partition, merges stopped.
static DB_PARTS: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_promql_rollup_statement_parts");

/// How many inserts write each level's data rows in the unmerged state.
const PARTS: u64 = 4;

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
    n: u64,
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
    s: String,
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
    for r in &ctx.rollup_levels {
        let view = format!("{db}.metric_samples_{r}s_mv");
        exec(&bootstrap, &format!("SYSTEM WAIT VIEW {view}")).await;
        exec(&bootstrap, &format!("SYSTEM STOP VIEW {view}")).await;
        exec(
            &bootstrap,
            &format!("TRUNCATE TABLE {db}.metric_samples_{r}s"),
        )
        .await;
        exec(
            &bootstrap,
            &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{r}s_stage"),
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
    for t in [
        "metric_samples_60s",
        "metric_samples_720s",
        "metric_samples_7200s",
        "metric_samples",
        "metric_hist_samples",
    ] {
        exec(
            &client,
            &format!("CREATE TABLE {db}.{t}_dist AS {db}.{t} ENGINE = Distributed('default', '{db}', '{t}')"),
        )
        .await;
    }
    let end = now_ms().div_euclid(DAY) * DAY;
    for (res, n_rows, lag) in [
        (60_000, 4_320, 600_000),
        (T, 3_600, 1_440_000),
        (W, 720, 7_200_000),
    ] {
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
    .s;
    let want = if merged { 1 } else { PARTS };
    assert!(
        fewest.parse::<u64>().expect("a count") >= want,
        "{db}: a partition with {fewest} active parts, at least {want} expected"
    );
    let fp_of = |n: &str| {
        format!("bitShiftLeft(toUInt128(cityHash64({n})), 64) + toUInt128(cityHash64({n}, 1))")
    };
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
    .map(|r| (r.n, r.fp.parse::<u128>().expect("a fingerprint")))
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

/// Both fixtures, built on first use.
async fn fixtures() -> tokio::sync::MutexGuard<'static, Vec<Fixture>> {
    let mut guard = FIXTURE.lock().await;
    if guard.is_empty() {
        guard.push(build_fixture(true).await);
        guard.push(build_fixture(false).await);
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
    n: u32,
    func: PushedRangeFn,
    op: RangeAggOp,
    grouping: Option<Grouping>,
    dist: bool,
    scale: Option<f64>,
}

impl Case {
    fn new(series: Vec<u64>, res: i64, range: i64, back: i64, step: i64, n: u32) -> Self {
        Case {
            series,
            res,
            range,
            back,
            step,
            n,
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

/// The two statements of one case: `(before, after)`, the whole statement
/// and the level side's steps of each.
struct Rendered {
    before: String,
    after: String,
    steps_before: String,
    steps_after: String,
}

fn render(fx: &Fixture, c: &Case) -> Rendered {
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let mut known: Vec<(u128, LabelSet)> = c
        .series
        .iter()
        .map(|&n| {
            let (inst, cpu, mode) = (n / 128, (n / 8) % 16, (n % 8) as usize);
            (
                fx.fps[&n],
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
    let start = fx.end - c.back;
    let (lo, hi) = (start - c.range, start + i64::from(c.n - 1) * c.step);
    let suffix = if c.dist { "_dist" } else { "" };
    let table = format!("metric_samples_{}s{suffix}", c.res / 1000);
    let hist_table = format!("metric_hist_samples{suffix}");
    let hist_where = format!("org_id = '' AND ({})", hist_part(&list, (lo, hi)));
    let side = SideSql {
        tenant: &tenant,
        samples_table: "metric_samples",
        labels_table: "metric_labels",
        series: SideSeries::Known {
            list: &list,
            members: &members,
        },
        metric_name: "node_cpu_seconds_total",
        func: c.func,
        range_ms: c.range,
        scale: c.scale,
        window: (lo, hi),
        level: Some(LevelRead {
            table: &table,
            res_ms: c.res,
            served: (lo, hi),
            built: (c.n > 1).then_some(BuiltCut {
                shard: if c.dist { "_shard_num" } else { "1" },
                shards: 1,
            }),
        }),
    };
    let grid = Grid {
        start_ms: start,
        step_ms: c.step,
        points: c.n,
        lookback_ms: 300_000,
    };
    let after = level_aggregate_fetch(
        &side,
        &hist_table,
        c.grouping.as_ref(),
        grid,
        c.op,
        &Counts {
            hist_where: Some(&hist_where),
        },
    );
    let steps_after = series_steps(&side, grid);
    let steps_before = before::series_steps(&side, grid);
    assert_eq!(
        after.matches(&steps_after).count(),
        1,
        "the level steps, once, in the statement"
    );
    let before = after.replace(&steps_after, &steps_before);
    let with = format!(
        "WITH {start} AS grid_start, {} AS grid_step, {} AS grid_n, 0 AS hist_n\n",
        c.step, c.n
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
        for (step, n, back, rows) in [
            (MIN, 361, 6 * HOUR, 2_808),
            (2 * MIN, 16, 40 * MIN, 128),
            (5 * MIN, 289, 25 * HOUR, 2_312),
            (MIN, 1, 120 * MIN, 8),
        ] {
            for f in funcs {
                out.push((
                    with(Case::new(edge(), 60_000, range, back, step, n), f),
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
    for range in [T, 5 * T, 10 * T] {
        for (step, n, back, rows) in [
            (T, 241, 48 * HOUR, 1_912),
            (2 * T, 120, 72 * HOUR, 960),
            (T, 1, 30 * HOUR, 8),
        ] {
            for f in funcs {
                out.push((with(Case::new(edge(), T, range, back, step, n), f), rows));
            }
        }
        out.push((Case::new(edge(), T, range, 3604 * T, T, 50), 360));
    }
    // 55.
    out.push((Case::new(instance3(), T, 5 * T, 48 * HOUR, T, 241), 1_912));
    // 56-67: the 7200 s level, two ranges.
    for range in [W, 3 * W] {
        for (step, n, back, rows) in [
            (W, 169, 14 * DAY, 1_344),
            (W, 360, 30 * DAY, 2_880),
            (W, 1, 26 * DAY, 8),
        ] {
            for f in funcs {
                out.push((with(Case::new(edge(), W, range, back, step, n), f), rows));
            }
        }
    }
    // 68: a series with only a histogram sample, so `hist_n` is not 0.
    let mut with_hist = edge();
    with_hist.push(5000);
    out.push((Case::new(with_hist, 60_000, 5 * MIN, 6 * HOUR, MIN, 361), 0));
    out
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
        for (i, (c, want)) in all.iter().enumerate() {
            let case = i + 1;
            let r = render(fx, c);
            let ordered = |s: &str| {
                format!(
                    "SELECT gid, gi, reinterpretAsUInt64(agg) AS bits FROM (\n{s}\n) ORDER BY gid, gi"
                )
            };
            let a: Vec<AggRow> = rows(&fx.client, &ordered(&r.before)).await;
            let b: Vec<AggRow> = rows(&fx.client, &ordered(&r.after)).await;
            if a != b {
                let first = a
                    .iter()
                    .zip(&b)
                    .position(|(x, y)| x != y)
                    .unwrap_or(a.len().min(b.len()));
                failures.push(format!(
                "{state} case {case} (a): {} rows before, {} after; first difference at row {first}: {:?} / {:?}",
                a.len(),
                b.len(),
                a.get(first),
                b.get(first)
            ));
            }
            let sa: Vec<StepRow> = rows(&fx.client, &r.steps_before).await;
            let sb: Vec<StepRow> = rows(&fx.client, &r.steps_after).await;
            if sa != sb {
                failures.push(format!(
                    "{state} case {case} (b): {} steps before, {} after",
                    sa.len(),
                    sb.len()
                ));
            }
            let data = b.iter().filter(|x| !sentinel(&x.gid)).count();
            data_rows += data;
            if data != *want {
                failures.push(format!(
                    "{state} case {case} (c): {data} data rows, {want} expected"
                ));
            }
            if !r.after.contains("AS ft") {
                failures.push(format!(
                    "{state} case {case} (d): the new statement has no `AS ft`"
                ));
            }
        }
        eprintln!("D1 {state}: 68 cases, {data_rows} data rows");
    }
    assert!(failures.is_empty(), "D1:\n{}", failures.join("\n"));
}

/// The named queries of the plan's section 5.1, on local tables (`dist`
/// false) or through `_dist`.
fn named(name: &str, dist: bool) -> Case {
    let c = match name {
        "Q1" => Case::new(iowait8(), 60_000, 5 * MIN, 30 * MIN, 2 * MIN, 5),
        "Q2" => Case::new(instance3(), 60_000, 5 * MIN, 6 * HOUR + 10 * MIN, MIN, 361),
        "Q3" => Case::new(instance3(), T, HOUR, 24 * HOUR, T, 121),
        "Q4" => Case::new(instance3(), W, 2 * HOUR, 7 * DAY, W, 85),
        "Q5" => Case::new(iowait8(), 60_000, 5 * MIN, 2 * HOUR, MIN, 1),
        "Q7" => Case::new(instance3(), T, HOUR, 7 * DAY, T, 841),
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
    Case { dist, ..c }
}

fn median(xs: &[u64]) -> f64 {
    let mut xs = xs.to_vec();
    xs.sort_unstable();
    let n = xs.len();
    if n % 2 == 1 {
        xs[n / 2] as f64
    } else {
        (xs[n / 2 - 1] + xs[n / 2]) as f64 / 2.0
    }
}

const ROUNDS: usize = 9;

/// **C1 (issue #967): the level statement spends less CPU**, and reads no
/// more. Each named query, 9 rounds of (before, after) alternating after one
/// warm-up each, read back from `system.query_log`. On every query, local:
/// median planning (the four phase counters' medians, summed) after at most
/// 0.85 of before, median total CPU after at most before. Q1 through
/// `_dist`: median total CPU after at most 0.80 of before. `read_rows` the
/// same on every round. `read_bytes` the same on every round for Q1, Q2,
/// Q4, Q5 and Q7 local and Q1 `_dist`: the plan's r1 text, with `t_last > 0`
/// in the instant scan's `WHERE`, read 323,993 bytes on Q5 against today's
/// 287,561 (+12.7 %), and this check is what catches such a read. Q3 and Q8
/// local, whose bytes vary from run to run on an unchanged statement: the
/// median after at most the median before plus before's own spread. Each
/// on both fixtures: merged, and in several active parts per partition with
/// merges stopped, the layout recent data is read in. In the unmerged state
/// every query and path takes the spread rule for bytes.
#[tokio::test(flavor = "multi_thread")]
async fn the_level_statement_spends_less_cpu() {
    skip_unless_live!();
    let guard = fixtures().await;
    let mut failures = Vec::new();
    let mut tables = Vec::new();
    for fx in guard.iter() {
        let (f, t) = gate(fx).await;
        failures.extend(f);
        tables.extend(t);
    }
    eprintln!("C1:\n{}", tables.join("\n"));
    assert!(
        failures.is_empty(),
        "C1:\n{}\n\n{}",
        failures.join("\n"),
        tables.join("\n")
    );
}

/// C1's rules on one fixture: the failures and the table.
async fn gate(fx: &Fixture) -> (Vec<String>, Vec<String>) {
    let db = &fx.db;
    let state = fx.state;
    let since = rows::<StrRow>(&fx.client, "SELECT toString(now64(6)) AS s")
        .await
        .remove(0)
        .s;
    let queries: Vec<(&str, bool)> = ["Q1", "Q2", "Q3", "Q4", "Q5", "Q7", "Q8"]
        .iter()
        .map(|q| (*q, false))
        .chain([("Q1", true)])
        .collect();
    let mut sent = 0;
    for (q, dist) in &queries {
        let path = if *dist { "dist" } else { "local" };
        let r = render(fx, &named(q, *dist));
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
        run(&r.before, format!("967_warm_{state}_{q}_{path}_before")).await;
        run(&r.after, format!("967_warm_{state}_{q}_{path}_after")).await;
        for round in 0..ROUNDS {
            run(
                &r.before,
                format!("967_cpu_{state}_{q}_{path}_before_{round}"),
            )
            .await;
            run(
                &r.after,
                format!("967_cpu_{state}_{q}_{path}_after_{round}"),
            )
            .await;
            sent += 2;
        }
    }
    let filter = format!(
        "startsWith(log_comment, '967_cpu_') AND current_database = '{db}' \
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
    assert_eq!(log.len(), sent as usize, "one finished row per statement");
    let mut failures = Vec::new();
    let mut table = vec![
        "state | query | path | CPU ms before → after (ratio) | planning ms before → after (ratio) | read_rows | read_bytes median before → after (before's spread)".to_string(),
    ];
    for (q, dist) in &queries {
        let path = if *dist { "dist" } else { "local" };
        let of = |side: &str| -> Vec<&LogRow> {
            (0..ROUNDS)
                .map(|round| {
                    let c = format!("967_cpu_{state}_{q}_{path}_{side}_{round}");
                    log.iter()
                        .find(|r| r.log_comment == c)
                        .unwrap_or_else(|| panic!("no row for {c}"))
                })
                .collect()
        };
        let (b, a) = (of("before"), of("after"));
        let col = |xs: &[&LogRow], f: fn(&LogRow) -> u64| -> Vec<u64> {
            xs.iter().map(|r| f(r)).collect()
        };
        let (cpu_b, cpu_a) = (median(&col(&b, |r| r.cpu)), median(&col(&a, |r| r.cpu)));
        // Planning: the four phase counters' medians, summed (plan 5.1).
        let planning = |xs: &[&LogRow]| -> f64 {
            median(&col(xs, |r| r.parse))
                + median(&col(xs, |r| r.analysis))
                + median(&col(xs, |r| r.build))
                + median(&col(xs, |r| r.optimize))
        };
        let (plan_b, plan_a) = (planning(&b), planning(&a));
        let (bytes_b, bytes_a) = (col(&b, |r| r.read_bytes), col(&a, |r| r.read_bytes));
        let spread = bytes_b.iter().max().unwrap() - bytes_b.iter().min().unwrap();
        let (rows_b, rows_a) = (col(&b, |r| r.read_rows), col(&a, |r| r.read_rows));
        table.push(format!(
            "{state} | {q} | {path} | {:.1} → {:.1} ({:.2}) | {:.1} → {:.1} ({:.2}) | {:?} → {:?} | {} → {} ({spread})",
            cpu_b / 1000.0,
            cpu_a / 1000.0,
            cpu_a / cpu_b,
            plan_b / 1000.0,
            plan_a / 1000.0,
            plan_a / plan_b,
            rows_b.iter().collect::<std::collections::BTreeSet<_>>(),
            rows_a.iter().collect::<std::collections::BTreeSet<_>>(),
            median(&bytes_b),
            median(&bytes_a),
        ));
        let line = table.last().expect("a line").clone();
        if !*dist {
            if plan_a > 0.85 * plan_b {
                failures.push(format!("planning after > 0.85 × before: {line}"));
            }
            if cpu_a > cpu_b {
                failures.push(format!("CPU after > before: {line}"));
            }
        }
        if *q == "Q1" && *dist && cpu_a > 0.80 * cpu_b {
            failures.push(format!("CPU after > 0.80 × before: {line}"));
        }
        if rows_a.iter().chain(&rows_b).any(|r| *r != rows_b[0]) {
            failures.push(format!("read_rows differ: {line}"));
        }
        // The merged state: exact bytes except Q3 and Q8 local, whose bytes
        // vary on an unchanged statement (plan 6.3). The unmerged state:
        // the spread rule on every query and path (addendum 1), since which
        // statements vary depends on the part layout.
        let exact = state == "merged" && (*dist || !matches!(*q, "Q3" | "Q8"));
        if exact {
            if bytes_a != bytes_b {
                failures.push(format!(
                    "read_bytes differ in a round: {line}; before {bytes_b:?}, after {bytes_a:?}"
                ));
            }
        } else if median(&bytes_a) > median(&bytes_b) + spread as f64 {
            failures.push(format!("read_bytes median above before's spread: {line}"));
        }
    }
    (failures, table)
}
