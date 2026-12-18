//! Issue #18 part A: the rollup levels, built by their timed views, on one
//! node. Each case builds its own database, then drives the views itself:
//! after the build every level view's creation run is waited for, the view
//! stopped and its table emptied, and a run is `SYSTEM REFRESH VIEW`,
//! `SYSTEM START VIEW`, `SYSTEM WAIT VIEW`, `SYSTEM STOP VIEW`: a refresh
//! asked for while the view is stopped runs once when it starts, whether or
//! not its scheduled minute passed meanwhile. Started first, a view whose
//! minute passed runs at once for it, and the refresh adds a second run.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`, like `live_schema.rs`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-schema --test live_rollup_levels
//! ```
//!
//! The expected rows are computed here, in plain Rust, from the samples the
//! server stores (the first level) or the rows of the level below (every
//! other level). Floats are compared as bits, except `sum` and `inc`, which
//! differ in addition order and are compared within 1e-9 relative.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, ChRow, Idempotency, QuerySettings, Row};
use pulsus_read::metrics::render::routed::{RoutedTables, RoutedWindow, routed_fetch};
use pulsus_read::metrics::rollup::RoutedRow;
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;
/// The first level's lookback for each series' previous sample.
const LOOKBACK: i64 = 120_000;

static DB_AGGREGATES: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_aggregates");
static DB_EMPTY: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_empty");
static DB_HOLE_LANDING: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_hole_landing");
static DB_HOLE_SOURCE: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_hole_source");
static DB_WINDOW: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_window");
static DB_WINDOW_UP: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_window_up");
static DB_WAITS: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_waits");
static DB_PLAN: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_plan");
static DB_MIDNIGHT: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_midnight");
static DB_EXPIRY: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_expiry");
static DB_DISCOVERY: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_discovery");
static DB_STAGE: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_stage");
static DB_STAGE_MISS: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_stage_miss");

/// Part A's levels, 60 s first, which these cases were written for, the
/// 60 s level the resolution from a range of 60 s.
fn part_a(db: &str, retention_days: u32) -> RenderCtx {
    RenderCtx {
        rollup_levels: vec![60, 720, 7200, 86400],
        rollup_ranges: vec![60, 86400, 604800, 7776000],
        ..RenderCtx::for_tests(db, retention_days)
    }
}

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

fn test_config() -> ChConnConfig {
    ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string()),
        http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(19123),
        database: std::env::var("PULSUS_TEST_CH_DATABASE")
            .unwrap_or_else(|_| "default".to_string()),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(60),
        ..ChConnConfig::default()
    }
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-schema/tests/live_rollup_levels.rs)"
            );
            return;
        }
    };
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|e| panic!("execute failed: {e}\nSQL:\n{sql}"));
}

async fn rows<R: ChRow>(client: &ChClient, sql: &str) -> Vec<R> {
    let mut stream = client
        .query_stream::<R>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.unwrap_or_else(|e| panic!("decode failed: {e}\nSQL:\n{sql}")));
    }
    out
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct IntRow {
    v: i64,
}

async fn int(client: &ChClient, sql: &str) -> i64 {
    rows::<IntRow>(client, sql)
        .await
        .first()
        .unwrap_or_else(|| panic!("no row: {sql}"))
        .v
}

/// The server's clock, in milliseconds.
async fn now_ms(client: &ChClient) -> i64 {
    int(
        client,
        "SELECT toInt64(toUnixTimestamp64Milli(now64())) AS v",
    )
    .await
}

async fn drop_db(client: &ChClient, db: &str) {
    exec(client, &format!("DROP DATABASE IF EXISTS {db} SYNC")).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct NameRow {
    name: String,
}

/// Builds `ctx` fresh and readies its levels for the test's own runs: the
/// level views must exist, each one's creation run is waited for, the view
/// is stopped, and its table and its stage, where it has one, emptied.
async fn fresh(client: &ChClient, ctx: &RenderCtx) {
    let db = &ctx.db;
    drop_db(client, db).await;
    run_init(client, ctx).await.expect("run_init");
    let got: Vec<String> = rows::<NameRow>(
        client,
        &format!(
            "SELECT name FROM system.tables WHERE database = '{db}' \
             AND match(name, '^metric_samples_[0-9]+s_mv$') ORDER BY name"
        ),
    )
    .await
    .into_iter()
    .map(|r| r.name)
    .collect();
    let mut want: Vec<String> = ctx
        .rollup_levels
        .iter()
        .map(|r| format!("metric_samples_{r}s_mv"))
        .collect();
    want.sort();
    assert_eq!(got, want, "one view per rollup level");
    for r in &ctx.rollup_levels {
        exec(
            client,
            &format!("SYSTEM WAIT VIEW {db}.metric_samples_{r}s_mv"),
        )
        .await;
        exec(
            client,
            &format!("SYSTEM STOP VIEW {db}.metric_samples_{r}s_mv"),
        )
        .await;
    }
    for r in &ctx.rollup_levels {
        exec(client, &format!("TRUNCATE TABLE {db}.metric_samples_{r}s")).await;
        // Issue #800: the level's stage holds the creation run's run row.
        exec(
            client,
            &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{r}s_stage"),
        )
        .await;
    }
}

/// One run of level `r`'s view.
async fn run(client: &ChClient, db: &str, r: u32) {
    let view = format!("{db}.metric_samples_{r}s_mv");
    exec(client, &format!("SYSTEM REFRESH VIEW {view}")).await;
    exec(client, &format!("SYSTEM START VIEW {view}")).await;
    exec(client, &format!("SYSTEM WAIT VIEW {view}")).await;
    exec(client, &format!("SYSTEM STOP VIEW {view}")).await;
}

#[derive(
    Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord,
)]
struct RunRow {
    t_last: i64,
    t_end: i64,
    built_at: i64,
}

/// Level `r`'s run rows, oldest first.
async fn run_rows(client: &ChClient, db: &str, r: u32) -> Vec<RunRow> {
    rows(
        client,
        &format!(
            "SELECT t_last, t_end, built_at FROM {db}.metric_samples_{r}s \
             WHERE kind = 1 ORDER BY t_last, t_end, built_at"
        ),
    )
    .await
}

/// The union of `(t_last, t_end]` intervals, adjacent ones merged.
fn union(intervals: impl IntoIterator<Item = (i64, i64)>) -> Vec<(i64, i64)> {
    let mut all: Vec<(i64, i64)> = intervals.into_iter().collect();
    all.sort();
    let mut out: Vec<(i64, i64)> = Vec::new();
    for (lo, hi) in all {
        match out.last_mut() {
            Some(last) if lo <= last.1 => last.1 = last.1.max(hi),
            _ => out.push((lo, hi)),
        }
    }
    out
}

/// What one run of a level did: its run-row count and largest `t_end`
/// after the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AfterRun {
    run_rows: usize,
    watermark: i64,
}

/// Runs level `r` until a run leaves its count of run rows unchanged, at
/// most `max` times, and returns what each run left.
async fn until_idle(client: &ChClient, db: &str, r: u32, max: usize) -> Vec<AfterRun> {
    let mut before = run_rows(client, db, r).await.len();
    let mut history = Vec::new();
    for _ in 0..max {
        run(client, db, r).await;
        let now = run_rows(client, db, r).await;
        let after = AfterRun {
            run_rows: now.len(),
            watermark: now.iter().map(|x| x.t_end).max().unwrap_or(0),
        };
        history.push(after);
        if after.run_rows == before {
            return history;
        }
        before = after.run_rows;
    }
    panic!("level {r}s still writes run rows after {max} runs: {history:?}");
}

/// One data row of a level, floats as bits where they compare as bits.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct LevelRow {
    fingerprint: u128,
    t_end: i64,
    t_last: i64,
    last_bits: u64,
    min_bits: u64,
    max_bits: u64,
    sum: f64,
    count: u32,
    inc: f64,
}

/// Level `r`'s data rows, by series and bucket.
async fn data_rows(client: &ChClient, db: &str, r: u32) -> Vec<LevelRow> {
    rows(
        client,
        &format!(
            "SELECT fingerprint, t_end, t_last, reinterpretAsUInt64(last) AS last_bits, \
             reinterpretAsUInt64(min) AS min_bits, reinterpretAsUInt64(max) AS max_bits, \
             sum, count, inc FROM {db}.metric_samples_{r}s WHERE kind = 0 \
             ORDER BY fingerprint, t_end"
        ),
    )
    .await
}

/// `a` and `b` within 1e-9 of the larger.
fn close(a: f64, b: f64) -> bool {
    a == b || (a - b).abs() <= 1e-9 * a.abs().max(b.abs())
}

/// `got` against `want`, row by row: every field as bits, `sum` and `inc`
/// within 1e-9 relative.
fn assert_rows_match(got: &[LevelRow], want: &[LevelRow], what: &str) {
    let key = |r: &LevelRow| (r.fingerprint, r.t_end);
    let got_keys: Vec<_> = got.iter().map(key).collect();
    let want_keys: Vec<_> = want.iter().map(key).collect();
    assert_eq!(got_keys, want_keys, "{what}: the series and buckets");
    for (g, w) in got.iter().zip(want) {
        let same = g.t_last == w.t_last
            && g.last_bits == w.last_bits
            && g.min_bits == w.min_bits
            && g.max_bits == w.max_bits
            && g.count == w.count
            && close(g.sum, w.sum)
            && close(g.inc, w.inc);
        assert!(same, "{what}: got {g:?}, want {w:?}");
    }
}

/// One stored sample: series, time, value bits.
type Sample = (u128, i64, u64);

/// The first level's rows for `(lo, hi]`, from `samples`: exact repeats
/// dropped; each series sorted by `(time, value bits)`; per bucket of
/// `level_ms`, `count`, `sum`, `min` and `max` over the non-NaN values,
/// `last` the last value and `t_last` its time, and `inc` the sum over the
/// bucket's samples of `v − q` when `v ≥ q`, else `v`, where `q` is the
/// series' previous sample, taken only when it is no more than 120,000 ms
/// before `lo` (no term for the first sample of a window otherwise).
fn expected_first(samples: &[Sample], lo: i64, hi: i64, level_ms: i64) -> Vec<LevelRow> {
    let distinct: BTreeSet<Sample> = samples.iter().copied().collect();
    let mut by_series: BTreeMap<u128, Vec<(i64, u64)>> = BTreeMap::new();
    for (fp, t, bits) in distinct {
        by_series.entry(fp).or_default().push((t, bits));
    }
    let mut out = Vec::new();
    for (fp, mut series) in by_series {
        series.sort();
        let mut buckets: BTreeMap<i64, LevelRow> = BTreeMap::new();
        for (i, &(t, bits)) in series.iter().enumerate() {
            if t <= lo || t > hi {
                continue;
            }
            let v = f64::from_bits(bits);
            let q = i
                .checked_sub(1)
                .map(|p| series[p])
                .filter(|&(tq, _)| tq > lo - LOOKBACK)
                .map(|(_, b)| f64::from_bits(b));
            let d = match q {
                Some(q) if !v.is_nan() && !q.is_nan() => {
                    if v >= q {
                        v - q
                    } else {
                        v
                    }
                }
                _ => 0.0,
            };
            let t_end = ((t - 1).div_euclid(level_ms) + 1) * level_ms;
            let row = buckets.entry(t_end).or_insert(LevelRow {
                fingerprint: fp,
                t_end,
                t_last: t,
                last_bits: bits,
                min_bits: 0f64.to_bits(),
                max_bits: 0f64.to_bits(),
                sum: 0.0,
                count: 0,
                inc: 0.0,
            });
            row.t_last = t;
            row.last_bits = bits;
            row.inc += d;
            if !v.is_nan() {
                if row.count == 0 {
                    row.min_bits = bits;
                    row.max_bits = bits;
                } else {
                    if v < f64::from_bits(row.min_bits) {
                        row.min_bits = bits;
                    }
                    if v > f64::from_bits(row.max_bits) {
                        row.max_bits = bits;
                    }
                }
                row.sum += v;
                row.count += 1;
            }
        }
        out.extend(buckets.into_values());
    }
    out
}

/// A coarser level's rows from `rows` of the level below: per series and
/// bucket of `level_ms`, `count`, `sum` and `inc` summed, `min` and `max`
/// over the rows with `count > 0`, and `last` of the row with the largest
/// `t_last`.
fn expected_up(rows: &[LevelRow], level_ms: i64) -> Vec<LevelRow> {
    let mut buckets: BTreeMap<(u128, i64), LevelRow> = BTreeMap::new();
    for r in rows {
        let t_end = ((r.t_end - 1).div_euclid(level_ms) + 1) * level_ms;
        let row = buckets.entry((r.fingerprint, t_end)).or_insert(LevelRow {
            fingerprint: r.fingerprint,
            t_end,
            t_last: r.t_last,
            last_bits: r.last_bits,
            min_bits: 0f64.to_bits(),
            max_bits: 0f64.to_bits(),
            sum: 0.0,
            count: 0,
            inc: 0.0,
        });
        if r.t_last >= row.t_last {
            row.t_last = r.t_last;
            row.last_bits = r.last_bits;
        }
        if r.count > 0 {
            let (mn, mx) = (f64::from_bits(r.min_bits), f64::from_bits(r.max_bits));
            let first = row.count == 0;
            if first || mn < f64::from_bits(row.min_bits) {
                row.min_bits = r.min_bits;
            }
            if first || mx > f64::from_bits(row.max_bits) {
                row.max_bits = r.max_bits;
            }
        }
        row.sum += r.sum;
        row.count += r.count;
        row.inc += r.inc;
    }
    buckets.into_values().collect()
}

/// The samples `metric_landing` stores, as the first level reads them.
async fn landed(client: &ChClient, db: &str) -> Vec<Sample> {
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct LandedRow {
        fingerprint: u128,
        unix_milli: i64,
        bits: u64,
    }
    rows::<LandedRow>(
        client,
        &format!(
            "SELECT fingerprint, unix_milli, reinterpretAsUInt64(value) AS bits \
             FROM {db}.metric_landing WHERE kind = 0"
        ),
    )
    .await
    .into_iter()
    .map(|r| (r.fingerprint, r.unix_milli, r.bits))
    .collect()
}

/// One `metric_landing` insert of `samples`, each received five seconds
/// after its time. The value goes in as its bits, so it lands exactly.
fn landing_insert(db: &str, samples: &[Sample]) -> String {
    let tuples: Vec<String> = samples
        .iter()
        .map(|(fp, t, bits)| format!("({fp}, {t}, {bits})"))
        .collect();
    format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', t + 5000, 0, '', fp, t, reinterpretAsFloat64(b) \
         FROM values('fp UInt128, t Int64, b UInt64', {})",
        tuples.join(", ")
    )
}

/// Hand-made rows into level `r`: data rows as given, floats as bits, and
/// run rows `(t_last, t_end]`, in statements of at most 300 rows, each well
/// inside the server's query size.
async fn insert_level(client: &ChClient, db: &str, r: u32, data: &[LevelRow], runs: &[(i64, i64)]) {
    let mut tuples: Vec<String> = data
        .iter()
        .map(|d| {
            format!(
                "(0, {}, {}, {}, {}, {}, {}, {}, {}, {}, 0)",
                d.fingerprint,
                d.t_end,
                d.t_last,
                d.last_bits,
                d.min_bits,
                d.max_bits,
                d.sum.to_bits(),
                d.count,
                d.inc.to_bits()
            )
        })
        .collect();
    tuples.extend(
        runs.iter()
            .map(|(lo, hi)| format!("(1, 0, {hi}, {lo}, 0, 0, 0, 0, 0, 0, 0)")),
    );
    for chunk in tuples.chunks(300) {
        exec(
            client,
            &format!(
                "INSERT INTO {db}.metric_samples_{r}s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, built_at) \
                 SELECT k, '', fp, te, tl, reinterpretAsFloat64(lb), reinterpretAsFloat64(nb), reinterpretAsFloat64(xb), \
                        reinterpretAsFloat64(sb), c, reinterpretAsFloat64(ib), ba \
                 FROM values('k UInt8, fp UInt128, te Int64, tl Int64, lb UInt64, nb UInt64, xb UInt64, sb UInt64, c UInt32, ib UInt64, ba Int64', {})",
                chunk.join(", ")
            ),
        )
        .await;
    }
}

/// A plain data row: `count` samples of `v` ending at `t_end`.
fn flat_row(fp: u128, t_end: i64, v: f64, count: u32) -> LevelRow {
    LevelRow {
        fingerprint: fp,
        t_end,
        t_last: t_end - 1_000,
        last_bits: v.to_bits(),
        min_bits: v.to_bits(),
        max_bits: v.to_bits(),
        sum: v * f64::from(count),
        count,
        inc: 1.0,
    }
}

/// Four series' rows for every bucket of level `r` in `(lo, hi]`, and one
/// run row per bucket.
fn covered(r: u32, lo: i64, hi: i64) -> (Vec<LevelRow>, Vec<(i64, i64)>) {
    let w = i64::from(r) * 1000;
    let mut data = Vec::new();
    let mut runs = Vec::new();
    let mut t = lo + w;
    while t <= hi {
        for fp in 1..=4u128 {
            data.push(flat_row(fp, t, (fp as f64) * 2.0, 4));
        }
        runs.push((t - w, t));
        t += w;
    }
    (data, runs)
}

/// Samples every 15 s over `(start, start + minutes]` for four kinds of
/// series: a counter resetting every 7 samples (fingerprint 1), a gauge
/// (2), and two counters of other periods (3 and 4). Values are small
/// multiples of a quarter, so each is exact as text and as a double.
fn day_samples(start: i64, minutes: i64) -> Vec<Sample> {
    let mut out = Vec::new();
    for k in 1..=minutes * 4 {
        let t = start + k * 15_000;
        let values = [
            (1u128, (k % 7) as f64 * 3.0 + 1.0),
            (2, ((k * 37) % 101) as f64 / 4.0),
            (3, (k % 13) as f64 * 0.5 + 2.0),
            (4, (k % 29) as f64 * 1.25),
        ];
        for (fp, v) in values {
            out.push((fp, t, v.to_bits()));
        }
    }
    out
}

/// **A4 (issue #18 part A): a level is its aggregates.** (i) Four series
/// over 40 minutes ending 3 minutes ago land at 15 s: a counter resetting
/// every 7 samples, a gauge, a series stored twice (a second insert of the
/// same rows) and a series with a second value at one millisecond every
/// 10th sample. With a first-level run row seeded at the window start, the
/// 60 s level runs until idle: its rows equal [`expected_first`] over the
/// runs' window, and its run rows' union is that window. (ii) For the UTC
/// day `T−2`, 60 s rows the test builds from its own 15 s samples and one
/// run row for the day are inserted by hand; the 720 s, 7200 s and 86400 s
/// levels then run until idle, and every row of each equals
/// [`expected_up`] of the level below in its bucket, with every bucket of
/// the day built for every series.
#[tokio::test]
async fn a_level_is_its_aggregates() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_AGGREGATES.name();
    let ctx = part_a(db, 7);
    fresh(&client, &ctx).await;

    // (i)
    let now = now_ms(&client).await;
    let end = now / MINUTE * MINUTE - 3 * MINUTE;
    let start = end - 40 * MINUTE;
    let mut first = Vec::new();
    let mut twice = Vec::new();
    for k in 1..=160i64 {
        let t = start + k * 15_000;
        let counter = (k % 7) as f64 * 2.0 + 1.0;
        let gauge = ((k * 53) % 97) as f64 / 4.0;
        let doubled = (k % 11) as f64 + 0.5;
        let pair = (k % 5) as f64 * 1.5 + 3.0;
        first.push((11u128, t, counter.to_bits()));
        first.push((12, t, gauge.to_bits()));
        first.push((13, t, doubled.to_bits()));
        twice.push((13, t, doubled.to_bits()));
        first.push((14, t, pair.to_bits()));
        if k % 10 == 0 {
            first.push((14, t, (pair + 0.25).to_bits()));
        }
    }
    exec(&client, &landing_insert(db, &first)).await;
    exec(&client, &landing_insert(db, &twice)).await;
    let doubled = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_landing WHERE fingerprint = 13"),
    )
    .await;
    assert_eq!(doubled, 320, "the doubled series is stored twice");
    insert_level(&client, db, 60, &[], &[(start - MINUTE, start)]).await;

    until_idle(&client, db, 60, 20).await;
    let runs = run_rows(&client, db, 60).await;
    let window = union(runs.iter().map(|r| (r.t_last, r.t_end)));
    let hi = window.last().expect("run rows").1;
    assert_eq!(
        window,
        vec![(start - MINUTE, hi)],
        "the 60 s run rows cover the seed and every run after it, without a gap"
    );
    assert!(hi >= end, "the runs reached the last sample: {hi} < {end}");
    let samples = landed(&client, db).await;
    let want = expected_first(&samples, start, hi, MINUTE);
    assert_eq!(want.len(), 4 * 40, "every series has a row per minute");
    let got = data_rows(&client, db, 60).await;
    assert_rows_match(&got, &want, "(i) the 60 s level");

    // (ii)
    let day = (now / DAY - 2) * DAY;
    let generated = day_samples(day, 1440);
    let built = expected_first(&generated, day, day + DAY, MINUTE);
    assert_eq!(built.len(), 4 * 1440);
    insert_level(&client, db, 60, &built, &[]).await;
    insert_level(&client, db, 60, &[], &[(day, day + DAY)]).await;
    for (r, max) in [(720u32, 30usize), (7200, 30), (86400, 30)] {
        until_idle(&client, db, r, max).await;
    }
    let mut below = data_rows(&client, db, 60).await;
    for (r, per_day) in [(720u32, 120usize), (7200, 12), (86400, 1)] {
        let level_ms = i64::from(r) * 1000;
        let got = data_rows(&client, db, r).await;
        let up: BTreeMap<(u128, i64), LevelRow> = expected_up(&below, level_ms)
            .into_iter()
            .map(|x| ((x.fingerprint, x.t_end), x))
            .collect();
        let want: Vec<LevelRow> = got
            .iter()
            .map(|g| {
                up.get(&(g.fingerprint, g.t_end))
                    .unwrap_or_else(|| panic!("{r}s: a row with no rows below it: {g:?}"))
                    .clone()
            })
            .collect();
        assert_rows_match(&got, &want, &format!("(ii) the {r}s level"));
        for fp in 1..=4u128 {
            let in_day = got
                .iter()
                .filter(|g| g.fingerprint == fp && g.t_end > day && g.t_end <= day + DAY)
                .count();
            assert_eq!(in_day, per_day, "{r}s: series {fp}'s buckets of T−2");
        }
        below = got;
    }

    drop_db(&client, db).await;
}

/// **A5 (issue #18 part A): an empty window moves the watermark.** No
/// samples; a first-level run row seeded 3 minutes before the run's
/// `ready`; one 60 s run. Its run rows cover `(seed, ready]` and it writes
/// no data row.
#[tokio::test]
async fn an_empty_window_moves_the_watermark() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_EMPTY.name();
    fresh(&client, &part_a(db, 7)).await;
    let ready = |now: i64| (now - 150_000).div_euclid(MINUTE) * MINUTE;
    let before = ready(now_ms(&client).await);
    let seed = before - 3 * MINUTE;
    insert_level(&client, db, 60, &[], &[(seed - MINUTE, seed)]).await;
    run(&client, db, 60).await;
    let after = ready(now_ms(&client).await);
    let runs = run_rows(&client, db, 60).await;
    let new = union(
        runs.iter()
            .filter(|r| r.t_end > seed)
            .map(|r| (r.t_last, r.t_end)),
    );
    assert_eq!(new.len(), 1, "one interval after the seed: {runs:?}");
    let (lo, hi) = new[0];
    assert_eq!(lo, seed, "the run starts at the seed: {runs:?}");
    assert!(
        hi >= before && hi <= after,
        "the run ends at its ready, {before} to {after}: {runs:?}"
    );
    let data = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_60s WHERE kind = 0"),
    )
    .await;
    assert_eq!(data, 0, "an empty window writes no data row");
    drop_db(&client, db).await;
}

/// **A6 (issue #18 part A): a hole is skipped at every level.** (i) With
/// landing kept one hour and the first level's run row seeded two hours
/// ago, one 60 s run starts no earlier than landing allows, at
/// `⌈now − 3600 s + 720 s⌉` to the minute, and leaves the time after the
/// seed without a run row. (ii) With levels `60, 720, 7200` and the 60 s
/// level covering `(B, B + 40 min]` and `(B + 60 min, B + 3 h]` by hand,
/// the 720 s level builds up to `B + 36 min`, skips the buckets the hole
/// touches, resumes with the first bucket wholly covered after it and
/// reaches `B + 3 h`; every run moved its watermark or wrote nothing, and
/// the last wrote nothing. The 7200 s level, whose buckets the 720 s run
/// rows never wholly cover here, writes nothing.
#[tokio::test]
async fn a_hole_is_skipped_at_every_level() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");

    // (i)
    let db = DB_HOLE_LANDING.name();
    let ctx = RenderCtx {
        metrics_landing_retention_hours: 1,
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    let oldest = |now: i64| (now - HOUR + 12 * MINUTE + MINUTE - 1).div_euclid(MINUTE) * MINUTE;
    let now = now_ms(&client).await;
    let seed = now / MINUTE * MINUTE - 2 * HOUR;
    insert_level(&client, db, 60, &[], &[(seed - MINUTE, seed)]).await;
    let before = oldest(now_ms(&client).await);
    run(&client, db, 60).await;
    let after = oldest(now_ms(&client).await);
    let runs = run_rows(&client, db, 60).await;
    let new: Vec<&RunRow> = runs.iter().filter(|r| r.t_end > seed).collect();
    let starts = new
        .iter()
        .map(|r| r.t_last)
        .min()
        .expect("the run wrote a run row");
    assert!(
        starts >= before && starts <= after,
        "the run starts at ⌈now − 3600 s + 720 s⌉, {before} to {after}: {runs:?}"
    );
    assert!(
        new.iter().all(|r| r.t_last >= starts),
        "(seed, {starts}] has no run row: {runs:?}"
    );
    drop_db(&client, db).await;

    // (ii)
    let db = DB_HOLE_SOURCE.name();
    let ctx = RenderCtx {
        rollup_levels: vec![60, 720, 7200],
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    let now = now_ms(&client).await;
    let b = (now - 4 * HOUR).div_euclid(2 * HOUR) * 2 * HOUR;
    for (lo, hi) in [(b, b + 40 * MINUTE), (b + 60 * MINUTE, b + 3 * HOUR)] {
        let (data, runs) = covered(60, lo, hi);
        insert_level(&client, db, 60, &data, &runs).await;
    }
    let history = until_idle(&client, db, 720, 20).await;
    let mut previous = AfterRun {
        run_rows: 0,
        watermark: 0,
    };
    for after in &history {
        assert!(
            after.run_rows == previous.run_rows || after.watermark > previous.watermark,
            "a 720 s run wrote a run row without moving its watermark: {history:?}"
        );
        previous = *after;
    }
    let runs = run_rows(&client, db, 720).await;
    assert_eq!(
        union(runs.iter().map(|r| (r.t_last, r.t_end))),
        vec![(b, b + 36 * MINUTE), (b + 60 * MINUTE, b + 3 * HOUR)],
        "the 720 s level skips the buckets the hole touches and resumes after it: {runs:?}"
    );
    let in_hole = int(
        &client,
        &format!(
            "SELECT toInt64(count()) AS v FROM {db}.metric_samples_720s \
             WHERE kind = 0 AND t_end > {} AND t_end <= {}",
            b + 36 * MINUTE,
            b + 60 * MINUTE
        ),
    )
    .await;
    assert_eq!(in_hole, 0, "no 720 s data row in the hole");
    until_idle(&client, db, 7200, 20).await;
    let written = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_7200s"),
    )
    .await;
    assert_eq!(
        written, 0,
        "no 7200 s bucket is wholly covered by the 720 s run rows"
    );
    drop_db(&client, db).await;
}

/// **A7 (issue #18 part A): each run reads its window.** (i) In its own
/// database, 400 series at 15 s over 40 minutes ending 3 minutes ago land
/// (64,000 rows), a first-level run row is seeded at the window start, and
/// the 60 s level runs until idle. Landing also holds three hours ending
/// ten minutes before those 40, which no run's window or lookback
/// reaches, landed in the same part: 352,000 rows. A first-level run reads
/// landing twice (its window, and the series lacking a lookback sample),
/// so without the block condition it reads at least 704,000 rows. With
/// it, each read covers the run's window and lookback: at most 5 minutes
/// plus 2, so at most 3 of the 5-minute blocks of 8,000 rows, plus the
/// granules (8,192 rows) at each block's edge — about 40,000 rows per
/// read, 80,000 for the two. Every run must read at most half of landing,
/// 176,000 rows: twice that estimate, and a quarter of the unpruned
/// reading. (ii) In another database, one UTC day `T−2` of 60 s rows for 400
/// series and one run row for the day, built by the test; the 720 s, 7200 s
/// and 86400 s levels run until idle. Every 720 s and 7200 s run that wrote
/// data read no projection and read its source's stage (issue #800), at
/// least 12 and 2 of them, and read at most `(R ÷ R_source) × written + 2 ×
/// 1024 × P + 1024 × P_level + 1024 + 1` rows: the source rows of what it
/// wrote, a granule at each end of the window in each of the stage's `P`
/// active parts, a granule of run rows in each of the source level's
/// `P_level`, its own watermark scan and the run-row branch, counted from
/// `system.parts` before the runs. A 720 s run that read the 60 s level's
/// data would read its 576,000-row day partition and fail the bound.
/// `written` counts a run's rows once per table they reach (the level, and
/// its stage when it has one), so the bound is loose: at the 7200 s level it
/// exceeds the 720 s level's 48,000-row day partition, and there the runs
/// are held to `projections = []` and `tables` only. The 86400 s level's
/// source has no stage (a day-long run reads its source's day partition),
/// and its data run reads at most `S + 2 × Σ_p min(rows_p, 1024) + O + 1`,
/// taken from `system.parts` before it: the 7200 s table's rows in the
/// day's partition, two scans of one granule of run rows per source part
/// (the plan's and the `staged` scalar's), its own table's watermark scan,
/// and the run-row branch.
#[tokio::test]
async fn each_run_reads_its_window() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    // The query log is read from this case's start: a database of the same
    // name from an earlier run left its own runs there.
    let since = now_ms(&client).await;
    let db = DB_WINDOW.name();
    fresh(&client, &part_a(db, 7)).await;
    let now = now_ms(&client).await;
    let end = now / MINUTE * MINUTE - 3 * MINUTE;
    let start = end - 40 * MINUTE;
    // One insert, so one part: the 40 minutes, and three hours ending ten
    // minutes before them that no run's window or lookback reaches.
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '', toUInt128(number % 400 + 1), t, \
                    toFloat64(number % 97) \
             FROM (SELECT number, if(number < 64000, {start} + (intDiv(number, 400) + 1) * 15000, \
                                    {start} - 3 * 3600000 - 600000 + intDiv(number - 64000, 400) * 15000) AS t \
                   FROM numbers(352000))"
        ),
    )
    .await;
    let landing = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_landing"),
    )
    .await;
    assert_eq!(landing, 352_000);
    insert_level(&client, db, 60, &[], &[(start - MINUTE, start)]).await;
    until_idle(&client, db, 60, 20).await;
    let built = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_60s WHERE kind = 0"),
    )
    .await;
    assert_eq!(built, 400 * 40, "every series has a row per minute");

    exec(&client, "SYSTEM FLUSH LOGS").await;
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct ReadLog {
        read_rows: u64,
        written_rows: u64,
    }
    let logged = rows::<ReadLog>(
        &client,
        &format!(
            "SELECT read_rows, written_rows FROM system.query_log \
             WHERE type = 'QueryFinish' AND event_time_microseconds >= fromUnixTimestamp64Milli({since}) \
             AND query LIKE 'INSERT INTO {db}.metric_samples_60s (%' \
             AND query LIKE '%builder%'"
        ),
    )
    .await;
    assert!(
        logged.iter().filter(|l| l.written_rows > 1).count() >= 8,
        "the runs that built 40 minutes are in the query log: {logged:?}"
    );
    for l in &logged {
        assert!(
            l.read_rows <= landing as u64 / 2,
            "a first-level run read {} rows, more than half the {landing} landing holds: {logged:?}",
            l.read_rows
        );
    }
    println!(
        "A7 (i): first-level reads {:?}",
        logged.iter().map(|l| l.read_rows).collect::<Vec<_>>()
    );
    drop_db(&client, db).await;

    // (ii)
    let db = DB_WINDOW_UP.name();
    fresh(&client, &part_a(db, 7)).await;
    let day = (now_ms(&client).await / DAY - 2) * DAY;
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, built_at) \
             SELECT 0, '', toUInt128(number % 400 + 1), {day} + (intDiv(number, 400) + 1) * 60000 AS te, te - 1000, \
                    toFloat64(number % 89), toFloat64(number % 89), toFloat64(number % 89), toFloat64(number % 89) * 4, 4, 1., 0 \
             FROM numbers(400 * 1440)"
        ),
    )
    .await;
    insert_level(&client, db, 60, &[], &[(day, day + DAY)]).await;
    // Issue #800: the active parts of each source's stage and of the source
    // level itself, before the runs that read them.
    let active_parts = |table: String| {
        format!(
            "SELECT toInt64(count()) AS v FROM system.parts \
             WHERE database = '{db}' AND table = '{table}' AND active"
        )
    };
    let mut parts_before = BTreeMap::new();
    for (r, source) in [(720u32, 60u32), (7200, 720)] {
        let p = int(
            &client,
            &active_parts(format!("metric_samples_{source}s_stage")),
        )
        .await as u64;
        let p_level = int(&client, &active_parts(format!("metric_samples_{source}s"))).await as u64;
        parts_before.insert(r, (p, p_level));
        until_idle(&client, db, r, 30).await;
    }
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct PartRow {
        rows: u64,
    }
    let parts = rows::<PartRow>(
        &client,
        &format!(
            "SELECT rows FROM system.parts WHERE database = '{db}' AND table = 'metric_samples_7200s' \
             AND active AND partition = concat('(\\'', toString(toDate(fromUnixTimestamp64Milli({day}), 'UTC')), '\\',0)')"
        ),
    )
    .await;
    let own = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_86400s"),
    )
    .await as u64;
    let ceiling = parts.iter().map(|p| p.rows).sum::<u64>()
        + 2 * parts.iter().map(|p| p.rows.min(1024)).sum::<u64>()
        + own
        + 1;
    until_idle(&client, db, 86400, 30).await;
    let built = int(
        &client,
        &format!(
            "SELECT toInt64(count()) AS v FROM {db}.metric_samples_86400s \
             WHERE kind = 0 AND t_end = {}",
            day + DAY
        ),
    )
    .await;
    assert_eq!(
        built, 400,
        "the 86400 s level built the day for every series"
    );

    exec(&client, "SYSTEM FLUSH LOGS").await;
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct RunLog {
        read_rows: u64,
        written_rows: u64,
        projections: Vec<String>,
        tables: Vec<String>,
    }
    let runs_of = |r: u32| {
        format!(
            "SELECT read_rows, written_rows, projections, tables FROM system.query_log \
             WHERE type = 'QueryFinish' AND event_time_microseconds >= fromUnixTimestamp64Milli({since}) \
             AND query LIKE 'INSERT INTO {db}.metric_samples_{r}s (%' \
             AND query LIKE '%builder%' AND written_rows > 1"
        )
    };
    for (r, source, at_least) in [(720u32, 60u32, 12usize), (7200, 720, 2)] {
        let logged = rows::<RunLog>(&client, &runs_of(r)).await;
        assert!(
            logged.len() >= at_least,
            "{r}s: {} runs wrote data, want at least {at_least}: {logged:?}",
            logged.len()
        );
        let stage = format!("{db}.metric_samples_{source}s_stage");
        let (p, p_level) = parts_before[&r];
        let ratio = u64::from(r / source);
        for l in &logged {
            assert!(
                l.projections.is_empty(),
                "{r}s: a run read through a projection: {logged:?}"
            );
            assert!(
                l.tables.contains(&stage),
                "{r}s: a run that wrote {} rows did not read {stage}: {logged:?}",
                l.written_rows
            );
            let bound = ratio * l.written_rows + 2 * 1024 * p + 1024 * p_level + 1024 + 1;
            assert!(
                l.read_rows <= bound,
                "{r}s: a run that wrote {} rows read {}, above {bound} \
                 ({p} stage parts, {p_level} level parts): {logged:?}",
                l.written_rows,
                l.read_rows
            );
        }
    }
    let logged = rows::<RunLog>(&client, &runs_of(86400)).await;
    assert!(
        !logged.is_empty(),
        "86400s: the run that wrote the day is in the query log"
    );
    for l in &logged {
        assert!(
            l.read_rows <= ceiling,
            "86400s: a run read {} rows, above the day partition's {ceiling}: {logged:?}",
            l.read_rows
        );
    }
    drop_db(&client, db).await;
}

/// The names in `db` that contain `stage`, sorted.
async fn stage_names(client: &ChClient, db: &str) -> Vec<String> {
    rows::<NameRow>(
        client,
        &format!(
            "SELECT name FROM system.tables WHERE database = '{db}' \
             AND name LIKE '%stage%' ORDER BY name"
        ),
    )
    .await
    .into_iter()
    .map(|r| r.name)
    .collect()
}

/// The `kind = 0` rows of `a` not in `b` and of `b` not in `a`, counted
/// with their repeats, on every column but `built_at` and `staged_at`,
/// floats as bits.
async fn except_both_ways(client: &ChClient, db: &str, a: &str, b: &str) -> (i64, i64) {
    let cols = "kind, org_id, fingerprint, t_end, t_last, reinterpretAsUInt64(last) AS lb, \
                reinterpretAsUInt64(min) AS nb, reinterpretAsUInt64(max) AS xb, \
                reinterpretAsUInt64(sum) AS sb, count, reinterpretAsUInt64(inc) AS ib, flags";
    let one_way = |x: &str, y: &str| {
        format!(
            "SELECT toInt64(count()) AS v FROM (SELECT {cols} FROM {db}.{x} WHERE kind = 0 \
             EXCEPT ALL SELECT {cols} FROM {db}.{y} WHERE kind = 0)"
        )
    };
    (
        int(client, &one_way(a, b)).await,
        int(client, &one_way(b, a)).await,
    )
}

/// The `(t_last, t_end)` of `table`'s run rows, sorted.
async fn run_pairs(client: &ChClient, db: &str, table: &str) -> Vec<(i64, i64)> {
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct PairRow {
        t_last: i64,
        t_end: i64,
    }
    rows::<PairRow>(
        client,
        &format!("SELECT t_last, t_end FROM {db}.{table} WHERE kind = 1 ORDER BY t_last, t_end"),
    )
    .await
    .into_iter()
    .map(|r| (r.t_last, r.t_end))
    .collect()
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct IntsRow {
    v: Vec<i64>,
}

/// **L2 (issue #800): a run stages what the next level reads.** 400 series
/// land at 15 s over 40 minutes ending 3 minutes ago, a first-level run row
/// is seeded at the window start, and the 60 s and then the 720 s level run
/// until idle. The default levels carry two stages, on 60 s and 720 s, each
/// with its view, and no projection. The 60 s stage holds the 60 s level's
/// data rows, every column but `built_at` equal as bits, and its run rows;
/// data rows carry `built_at` 0 and run rows a clock; each stage part is due
/// 9 h (60 s) and 11 h (720 s) after it was staged; and the 720 s level's
/// rows are its stage's too, one per series for every 720 s bucket wholly
/// inside the 60 s coverage.
#[tokio::test]
async fn a_run_stages_what_the_next_level_reads() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_STAGE.name();
    fresh(&client, &part_a(db, 7)).await;
    let now = now_ms(&client).await;
    let end = now / MINUTE * MINUTE - 3 * MINUTE;
    let start = end - 40 * MINUTE;
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '', toUInt128(number % 400 + 1), \
                    {start} + (intDiv(number, 400) + 1) * 15000, toFloat64(number % 97) \
             FROM numbers(64000)"
        ),
    )
    .await;
    // The seed is a run row like any other, with a clock.
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, built_at) \
             VALUES (1, '', 0, {start}, {}, 1)",
            start - MINUTE
        ),
    )
    .await;
    until_idle(&client, db, 60, 20).await;
    until_idle(&client, db, 720, 20).await;

    // (1)
    assert_eq!(
        stage_names(&client, db).await,
        vec![
            "metric_samples_60s_stage",
            "metric_samples_60s_stage_mv",
            "metric_samples_720s_stage",
            "metric_samples_720s_stage_mv",
        ],
        "(1) the stages and their views"
    );
    // (2)
    let projections = int(
        &client,
        &format!(
            "SELECT toInt64(count()) AS v FROM system.projections \
             WHERE database = '{db}' AND startsWith(table, 'metric_samples_')"
        ),
    )
    .await;
    assert_eq!(projections, 0, "(2) no projection");
    // (3)
    assert_eq!(
        except_both_ways(
            &client,
            db,
            "metric_samples_60s",
            "metric_samples_60s_stage"
        )
        .await,
        (0, 0),
        "(3) the 60 s stage's data rows are the level's"
    );
    let data_60 = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_60s WHERE kind = 0"),
    )
    .await;
    assert_eq!(data_60, 400 * 40, "(3) every series has a row per minute");
    // (4)
    let runs_60 = run_pairs(&client, db, "metric_samples_60s").await;
    assert_eq!(
        run_pairs(&client, db, "metric_samples_60s_stage").await,
        runs_60,
        "(4) the 60 s stage's run rows are the level's"
    );
    // (5)
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
    struct ClockRow {
        data_with_clock: u64,
        runs_without: u64,
    }
    for r in [60u32, 720] {
        let got = rows::<ClockRow>(
            &client,
            &format!(
                "SELECT countIf(kind = 0 AND built_at != 0) AS data_with_clock, \
                        countIf(kind = 1 AND built_at <= 0) AS runs_without \
                 FROM {db}.metric_samples_{r}s"
            ),
        )
        .await;
        assert_eq!(
            got,
            vec![ClockRow {
                data_with_clock: 0,
                runs_without: 0
            }],
            "(5) the {r}s level's data rows carry 0 and its run rows a clock"
        );
    }
    // (6)
    for (r, due) in [(60u32, 32_400i64), (720, 39_600)] {
        let got = rows::<IntsRow>(
            &client,
            &format!(
                "SELECT groupUniqArray(toInt64(delete_ttl_info_max) - toInt64(max_time)) AS v \
                 FROM system.parts WHERE database = '{db}' \
                 AND table = 'metric_samples_{r}s_stage' AND active"
            ),
        )
        .await;
        assert_eq!(
            got.first().map(|g| g.v.clone()),
            Some(vec![due]),
            "(6) every {r}s stage part is due {due} s after it was staged"
        );
    }
    // (7)
    assert_eq!(
        except_both_ways(
            &client,
            db,
            "metric_samples_720s",
            "metric_samples_720s_stage"
        )
        .await,
        (0, 0),
        "(7) the 720 s stage's data rows are the level's"
    );
    let buckets: i64 = union(runs_60.iter().copied())
        .iter()
        .map(|&(lo, hi)| {
            // The first bucket end with its whole bucket after `lo`.
            let first = (lo + 12 * MINUTE - 1).div_euclid(12 * MINUTE) + 1;
            let last = hi.div_euclid(12 * MINUTE);
            (last - first + 1).max(0)
        })
        .sum();
    assert!(buckets > 0, "(7) the 60 s coverage holds a 720 s bucket");
    let data_720 = int(
        &client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_720s WHERE kind = 0"),
    )
    .await;
    assert_eq!(
        data_720,
        400 * buckets,
        "(7) one 720 s row per series for each bucket wholly inside the 60 s coverage"
    );
    drop_db(&client, db).await;
}

/// One insert into `db`'s 60 s level, one statement and so one block: 10
/// series `s = 1..10` × 60 rows over `(lo, lo + 1 h]` (`last = min = max =
/// s`, `count = 4`, `sum = 4 × s`, `inc = 0`, `flags = 0`) and one run row
/// `(lo, lo + 1 h]`.
fn hour_insert(db: &str, lo: i64) -> String {
    format!(
        "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, flags, built_at) \
         SELECT toUInt8(n = 600) AS k, '', if(k = 1, toUInt128(0), toUInt128(intDiv(n, 60) + 1)) AS s, \
                if(k = 1, toInt64({lo} + {HOUR}), toInt64({lo} + (n % 60 + 1) * 60000)) AS te, \
                if(k = 1, toInt64({lo}), te - 1000), if(k = 1, 0., toFloat64(s)) AS v, v, v, 4 * v, \
                toUInt32(if(k = 1, 0, 4)), 0., toUInt8(0), \
                if(k = 1, toInt64(toUnixTimestamp64Milli(now64())), toInt64(0)) \
         FROM (SELECT number AS n FROM numbers(601))"
    )
}

/// **L3 (issue #800): a run the stage missed is built from the level.**
/// Levels `60, 720`; `h` the start of the current UTC hour less 5 h. Five
/// one-statement inserts write hours `0..4` into the 60 s level, 10 series
/// each and one run row. Hour 1's stage write is refused by a constraint on
/// the stage, so its insert fails after the level kept its rows. After hour
/// 4, hour 3's rows, data and run row, are deleted from the stage. This
/// simulates expiry by deleting one source-time hour, where the server's
/// expiry drops a part by its hour of staging; both leave the stage
/// without rows the level holds. The 720 s level then runs until idle and
/// covers all five hours, 25 buckets × 10 series with `count = 48` and `sum
/// = 48 × s`: hours 1 and 3 read from the level itself. With the 60 s level
/// and its stage emptied afterwards, as their expiry would leave them, the
/// 720 s level is unchanged.
#[tokio::test]
async fn a_run_the_stage_missed_is_built_from_the_level() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_STAGE_MISS.name();
    let ctx = RenderCtx {
        rollup_levels: vec![60, 720],
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    // (1), before any statement names the stage.
    assert_eq!(
        stage_names(&client, db).await,
        vec!["metric_samples_60s_stage", "metric_samples_60s_stage_mv"],
        "(1) the 60 s level's stage and its view"
    );
    let h = now_ms(&client).await / HOUR * HOUR - 5 * HOUR;
    let stage = format!("{db}.metric_samples_60s_stage");
    for k in 0..5i64 {
        let insert = hour_insert(db, h + k * HOUR);
        if k == 1 {
            exec(
                &client,
                &format!("ALTER TABLE {stage} ADD CONSTRAINT refuse CHECK kind > 1"),
            )
            .await;
            let refused = client
                .execute(&insert, &QuerySettings::new(), Idempotency::NonIdempotent)
                .await;
            assert!(
                refused.is_err(),
                "hour 1's insert fails on the stage's constraint"
            );
            exec(
                &client,
                &format!("ALTER TABLE {stage} DROP CONSTRAINT refuse"),
            )
            .await;
        } else {
            exec(&client, &insert).await;
        }
    }
    exec(
        &client,
        &format!(
            "ALTER TABLE {stage} DELETE WHERE t_end > {} AND t_end <= {} SETTINGS mutations_sync = 2",
            h + 3 * HOUR,
            h + 4 * HOUR
        ),
    )
    .await;

    // (2)
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
    struct Held {
        data: u64,
        runs: u64,
        in_missed: u64,
    }
    let held = |table: &str| {
        format!(
            "SELECT countIf(kind = 0) AS data, countIf(kind = 1) AS runs, \
                    countIf((t_end > {h1} AND t_end <= {h2}) OR (t_end > {h3} AND t_end <= {h4})) AS in_missed \
             FROM {db}.{table}",
            h1 = h + HOUR,
            h2 = h + 2 * HOUR,
            h3 = h + 3 * HOUR,
            h4 = h + 4 * HOUR
        )
    };
    assert_eq!(
        rows::<Held>(&client, &held("metric_samples_60s")).await,
        vec![Held {
            data: 3_000,
            runs: 5,
            in_missed: 1_200 + 2
        }],
        "(2) the 60 s level holds all five hours"
    );
    assert_eq!(
        rows::<Held>(&client, &held("metric_samples_60s_stage")).await,
        vec![Held {
            data: 1_800,
            runs: 3,
            in_missed: 0
        }],
        "(2) the stage holds hours 0, 2 and 4"
    );

    until_idle(&client, db, 720, 20).await;
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
    struct Built {
        fingerprint: u128,
        count: u32,
        sum: f64,
        min: f64,
        max: f64,
        last: f64,
    }
    let check = |stage: &str, runs: Vec<RunRow>, built: Vec<Built>| {
        assert_eq!(
            union(runs.iter().map(|r| (r.t_last, r.t_end))),
            vec![(h, h + 5 * HOUR)],
            "(3) {stage}: the 720 s run rows cover the five hours: {runs:?}"
        );
        assert_eq!(built.len(), 250, "(4) {stage}: 25 buckets × 10 series");
        for b in &built {
            let s = b.fingerprint as f64;
            assert!(
                b.count == 48 && b.sum == 48.0 * s && b.min == s && b.max == s && b.last == s,
                "(4) {stage}: each 720 s row aggregates 12 rows of the 60 s level: {b:?}"
            );
        }
    };
    let built_sql = format!(
        "SELECT fingerprint, count, sum, min, max, last FROM {db}.metric_samples_720s \
         WHERE kind = 0 ORDER BY fingerprint, t_end"
    );
    check(
        "after the runs",
        run_rows(&client, db, 720).await,
        rows::<Built>(&client, &built_sql).await,
    );
    // (5)
    exec(&client, &format!("TRUNCATE TABLE {db}.metric_samples_60s")).await;
    exec(&client, &format!("TRUNCATE TABLE {stage}")).await;
    check(
        "with nothing finer left",
        run_rows(&client, db, 720).await,
        rows::<Built>(&client, &built_sql).await,
    );
    drop_db(&client, db).await;
}

/// **A8 (issue #18 part A): a level waits for its source.** Levels `60,
/// 720, 7200`; the 720 s level covers `(B, B + 2 h]` and the 60 s level
/// `(B + 2 h, B + 4 h]`, with no 720 s rows there. Two 7200 s runs build
/// `(B, B + 2 h]` and nothing after it.
#[tokio::test]
async fn a_level_waits_for_its_source() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_WAITS.name();
    let ctx = RenderCtx {
        rollup_levels: vec![60, 720, 7200],
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    let now = now_ms(&client).await;
    let b = (now - 6 * HOUR).div_euclid(2 * HOUR) * 2 * HOUR;
    let (data, runs) = covered(720, b, b + 2 * HOUR);
    insert_level(&client, db, 720, &data, &runs).await;
    let (data, runs) = covered(60, b + 2 * HOUR, b + 4 * HOUR);
    insert_level(&client, db, 60, &data, &runs).await;
    run(&client, db, 7200).await;
    run(&client, db, 7200).await;
    let runs = run_rows(&client, db, 7200).await;
    assert_eq!(
        union(runs.iter().map(|r| (r.t_last, r.t_end))),
        vec![(b, b + 2 * HOUR)],
        "the 7200 s run rows end where the 720 s ones do: {runs:?}"
    );
    drop_db(&client, db).await;
}

/// **Every level's plan analyses without a NULL window.** For each level,
/// a view over the level statement's own `WITH` list and the `range` call
/// its data part makes over `lo` and `hi`. Creating a view analyses its
/// statement without running the nested scalars, as a refresh's check
/// does, where the window `w0` is NULL; with no `if(work, …)` guard around
/// it, a NULL `lo` or `hi` fails the creation.
#[tokio::test]
async fn every_level_plan_analyses_without_a_null_window() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_PLAN.name();
    let ctx = part_a(db, 7);
    fresh(&client, &ctx).await;
    let statements = pulsus_schema::rendered_statements(&ctx);
    let mut failed = Vec::new();
    for r in &ctx.rollup_levels {
        let head = format!("CREATE MATERIALIZED VIEW {db}.metric_samples_{r}s_mv");
        let view = statements
            .iter()
            .find(|s| s.starts_with(&head))
            .unwrap_or_else(|| panic!("the {r} s level's view"));
        let body = &view[view.find("AS WITH ").expect("AS WITH") + 3..];
        // Issue #931: the first level's data part names its kind `k`.
        let w = &body[..body
            .find("\nSELECT toUInt8(0) AS kind")
            .or_else(|| body.find("\nSELECT k AS kind"))
            .expect("the data part")];
        let probe = format!(
            "CREATE VIEW {db}.plan_probe_{r} AS {w}\nSELECT range(toUInt64(intDiv(lo, 86400000)), \
             toUInt64(intDiv(hi - 1, 86400000) + 1)) AS r"
        );
        match client
            .execute(&probe, &QuerySettings::new(), Idempotency::Idempotent)
            .await
        {
            Ok(_) => exec(&client, &format!("DROP VIEW {db}.plan_probe_{r}")).await,
            Err(e) => failed.push(format!("{r} s: {e}")),
        }
    }
    assert!(
        failed.is_empty(),
        "a level's plan failed analysis:\n{}",
        failed.join("\n")
    );
    drop_db(&client, db).await;
}

/// **A9 (issue #18 part A): runs split at midnight and expire by day.** (i)
/// Levels `60, 720`; the 60 s level covers `(M − 1 h, M + 2 h]`, `M`
/// yesterday's midnight; one 720 s run writes two run rows, `(M − 1 h, M]`
/// and `(M, M + 1 h]`, one per day. (ii) Retention rendered 4; rows of every
/// level for the UTC days `T−5` and `T−4`; after `OPTIMIZE … FINAL`, no row
/// of `T−5` is left and every row of `T−4` is.
#[tokio::test]
async fn runs_split_at_midnight_and_expire_by_day() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");

    // (i)
    let db = DB_MIDNIGHT.name();
    let ctx = RenderCtx {
        rollup_levels: vec![60, 720],
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    let m = (now_ms(&client).await / DAY - 1) * DAY;
    let (data, runs) = covered(60, m - HOUR, m + 2 * HOUR);
    insert_level(&client, db, 60, &data, &runs).await;
    run(&client, db, 720).await;
    let runs = run_rows(&client, db, 720).await;
    let first_run = runs.iter().map(|r| r.built_at).min().expect("a run row");
    let rows_of_first: Vec<(i64, i64)> = runs
        .iter()
        .filter(|r| r.built_at == first_run)
        .map(|r| (r.t_last, r.t_end))
        .collect();
    assert_eq!(
        rows_of_first,
        vec![(m - HOUR, m), (m, m + HOUR)],
        "one run across midnight writes one run row per day: {runs:?}"
    );
    drop_db(&client, db).await;

    // (ii)
    let db = DB_EXPIRY.name();
    let ctx = part_a(db, 4);
    fresh(&client, &ctx).await;
    let t = now_ms(&client).await / DAY;
    for r in ctx.rollup_levels.clone() {
        for day in [t - 5, t - 4] {
            let (data, _) = covered(r, day * DAY, (day + 1) * DAY);
            insert_level(&client, db, r, &data, &[(day * DAY, (day + 1) * DAY)]).await;
        }
        exec(
            &client,
            &format!("OPTIMIZE TABLE {db}.metric_samples_{r}s FINAL"),
        )
        .await;
        let per_day = |day: i64| {
            format!(
                "SELECT toInt64(count()) AS v FROM {db}.metric_samples_{r}s \
                 WHERE intDiv(t_end - 1, {DAY}) = {day}"
            )
        };
        let kept = 4 * (86_400 / i64::from(r)) + 1;
        assert_eq!(int(&client, &per_day(t - 5)).await, 0, "{r}s: T−5 is gone");
        assert_eq!(
            int(&client, &per_day(t - 4)).await,
            kept,
            "{r}s: T−4 is kept"
        );
    }
    drop_db(&client, db).await;
}

static DB_SPARSE: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_sparse");

/// The first-level view's statement as an insert over `(lo, hi]`: its
/// `plan` scalar replaced by the literal interval (issue #18 part B's
/// method for building a level in a test).
fn first_level_insert(ctx: &RenderCtx, lo: i64, hi: i64) -> String {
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

/// One stored sample of a tenant: tenant, series, time, value bits.
type TenantSample = (String, u128, i64, u64);

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct TenantLanded {
    org_id: String,
    fingerprint: u128,
    unix_milli: i64,
    bits: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct TenantInc {
    org_id: String,
    fingerprint: u128,
    t_end: i64,
    inc: f64,
}

/// Per tenant, series and 60 s bucket of `(lo, hi]`, the increase computed
/// from every landed sample: each step `v − p`, or `v` on a drop, `p` the
/// series' previous sample when it is no more than 86,400,000 ms before
/// (no term otherwise).
fn expected_inc(samples: &[TenantSample], lo: i64, hi: i64) -> BTreeMap<(String, u128, i64), f64> {
    let distinct: BTreeSet<TenantSample> = samples.iter().cloned().collect();
    let mut by_series: BTreeMap<(String, u128), Vec<(i64, u64)>> = BTreeMap::new();
    for (org, fp, t, bits) in distinct {
        by_series.entry((org, fp)).or_default().push((t, bits));
    }
    let mut out = BTreeMap::new();
    for ((org, fp), series) in by_series {
        for (i, &(t, bits)) in series.iter().enumerate() {
            if t <= lo || t > hi {
                continue;
            }
            let v = f64::from_bits(bits);
            let d = match i.checked_sub(1).map(|p| series[p]) {
                Some((tp, pb)) if t - tp <= DAY => {
                    let p = f64::from_bits(pb);
                    if v >= p { v - p } else { v }
                }
                _ => 0.0,
            };
            let t_end = ((t - 1).div_euclid(MINUTE) + 1) * MINUTE;
            *out.entry((org.clone(), fp, t_end)).or_insert(0.0) += d;
        }
    }
    out
}

/// **B10, schema twin (issue #18 part B): a sparse counter keeps its
/// steps at the first level.** Tenant `a`: 200 counters at a 60 s scrape,
/// 30 % of scrapes missing and a 20-minute gap on every tenth series;
/// tenant `b`: the same 200 series IDs at 15 s with no gap; three hours,
/// built by 180 separate one-minute runs. Tenant `c`, in one 26-hour run
/// whose samples start 30 s after its `lo`: two series whose only earlier
/// row is a hand-made last-sample row (`kind = 2`, issue #931) exactly
/// 86,400,000 ms and 86,400,001 ms before that sample, and two series
/// with two samples inside the run, 25 h and 23 h apart. Every 60 s row's `inc` equals the increase from
/// every landed sample of its tenant and series; tenant `c`'s four steps
/// count 30, 0, 0 and 30.
#[tokio::test]
async fn a_sparse_counter_keeps_its_steps() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_SPARSE.name();
    // Issue #931: the hand-made last-sample rows are about 55 hours old;
    // 72 landing hours keep them for four days after their day.
    let ctx = RenderCtx {
        metrics_landing_retention_hours: 72,
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    let now = now_ms(&client).await;
    let t0 = (now / HOUR) * HOUR - 4 * HOUR;
    let fp = "bitOr(toUInt128('24100000000000000000000000000000000000'), toUInt128(s))";
    for (org, scrape, keep) in [
        (
            "a",
            60_000i64,
            "cityHash64(s, i, 3) % 10 >= 3 AND NOT (s % 10 = 0 AND i BETWEEN 60 AND 79)",
        ),
        ("b", 15_000, "1"),
    ] {
        exec(
            &client,
            &format!(
                "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'rollup_b10', {fp}, t, v FROM ( \
                   SELECT toUInt32(a.number) AS s, toInt64(b.number) AS i, \
                          toInt64({t0}) + i * {scrape} + toInt64(cityHash64(s, i) % 1000) + 1 AS t, \
                          toFloat64(i % 37) * 3 + toFloat64(cityHash64(s, i, 1) % 3) AS v \
                   FROM numbers(200) AS a, numbers({}) AS b) \
                 WHERE {keep}",
                3 * HOUR / scrape
            ),
        )
        .await;
    }
    // Tenant `c`, a run of 26 hours ending an hour before `t0`.
    let lo_c = t0 - 27 * HOUR;
    let first_c = lo_c + 30_000;
    let mut c_samples = vec![
        (1u128, first_c, 130.0f64),
        (2, first_c, 130.0),
        (3, first_c, 100.0),
        (3, first_c + 25 * HOUR, 130.0),
        (4, first_c, 100.0),
        (4, first_c + 23 * HOUR, 130.0),
    ];
    let values: Vec<String> = c_samples
        .iter()
        .map(|(fp, t, v)| format!("({fp}, {t}, {v})"))
        .collect();
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT 'c', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'rollup_b10', fp, t, v \
             FROM values('fp UInt128, t Int64, v Float64', {})",
            values.join(", ")
        ),
    )
    .await;
    // The hand-made last-sample rows (issue #931): series 1's 86,400,000
    // ms and series 2's 86,400,001 ms before the first sample, each with
    // the `t_end` of the run that would have written it, the first minute
    // at least 120,000 ms after it, `last` 100.
    for (fp, before) in [(1u128, DAY), (2, DAY + 1)] {
        let t_last = first_c - before;
        let t_end = ((t_last + LOOKBACK - 1).div_euclid(MINUTE) + 1) * MINUTE;
        assert!(t_end <= lo_c && t_end > lo_c - DAY);
        exec(
            &client,
            &format!(
                "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, built_at) \
                 VALUES (2, 'c', {fp}, {t_end}, {t_last}, 100, 100, 100, 100, 1, 0, 0)"
            ),
        )
        .await;
        c_samples.push((fp, t_last, 100.0));
    }
    exec(&client, &first_level_insert(&ctx, lo_c, lo_c + 26 * HOUR)).await;
    for k in 0..180 {
        let a = t0 + k * MINUTE;
        exec(&client, &first_level_insert(&ctx, a, a + MINUTE)).await;
    }

    let samples: Vec<TenantSample> = rows::<TenantLanded>(
        &client,
        &format!(
            "SELECT org_id, fingerprint, unix_milli, reinterpretAsUInt64(value) AS bits \
             FROM {db}.metric_landing WHERE kind = 0 AND org_id IN ('a', 'b')"
        ),
    )
    .await
    .into_iter()
    .map(|r| (r.org_id, r.fingerprint, r.unix_milli, r.bits))
    .chain(
        c_samples
            .iter()
            .map(|(fp, t, v)| ("c".to_string(), *fp, *t, v.to_bits())),
    )
    .collect();
    let mut want = expected_inc(&samples, t0, t0 + 3 * HOUR);
    want.extend(
        expected_inc(&samples, lo_c, lo_c + 26 * HOUR)
            .into_iter()
            .filter(|((org, ..), _)| org == "c"),
    );
    let got: BTreeMap<(String, u128, i64), f64> = rows::<TenantInc>(
        &client,
        &format!(
            "SELECT org_id, fingerprint, t_end, inc FROM {db}.metric_samples_60s \
             WHERE kind = 0 AND (org_id IN ('a', 'b') AND t_end > {t0} OR org_id = 'c' AND t_end > {lo_c})"
        ),
    )
    .await
    .into_iter()
    .map(|r| ((r.org_id, r.fingerprint, r.t_end), r.inc))
    .collect();

    for org in ["a", "b", "c"] {
        let keys = |m: &BTreeMap<(String, u128, i64), f64>| -> Vec<(u128, i64)> {
            m.keys()
                .filter(|(o, ..)| o == org)
                .map(|(_, fp, t)| (*fp, *t))
                .collect()
        };
        assert_eq!(
            keys(&got),
            keys(&want),
            "tenant {org}: the series and buckets"
        );
        let total = keys(&want).len();
        let equal = want
            .iter()
            .filter(|((o, ..), _)| o == org)
            .filter(|(k, w)| got.get(*k).is_some_and(|g| close(*g, **w)))
            .count();
        println!("B10 tenant {org}: {equal} of {total} buckets equal");
        assert!(total > 0);
        assert_eq!(
            equal, total,
            "tenant {org}: buckets whose inc differs from the samples'"
        );
    }
    let c_inc = |fp: u128, t: i64| {
        got[&(
            "c".to_string(),
            fp,
            ((t - 1).div_euclid(MINUTE) + 1) * MINUTE,
        )]
    };
    assert_eq!(
        c_inc(1, first_c),
        30.0,
        "a predecessor exactly 86,400,000 ms before"
    );
    assert_eq!(c_inc(2, first_c), 0.0, "a predecessor 86,400,001 ms before");
    assert_eq!(c_inc(3, first_c + 25 * HOUR), 0.0, "two samples 25 h apart");
    assert_eq!(
        c_inc(4, first_c + 23 * HOUR),
        30.0,
        "two samples 23 h apart"
    );

    drop_db(&client, db).await;
}

static DB_STALE: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_stale");

/// The stale marker's bits.
const STALE: u64 = 9_218_868_437_227_405_314;
/// Two ordinary NaNs with different payloads.
const NAN_A: u64 = 9_221_120_237_041_090_561;
const NAN_B: u64 = 9_221_120_237_041_090_562;

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct FlagRow {
    fingerprint: u128,
    t_end: i64,
    t_last: i64,
    last_bits: u64,
    max_bits: u64,
    count: u32,
    inc: f64,
    flags: u8,
}

/// **S1 (issue #18 part B, plan r9 to r11): stale markers and NaN values
/// at the levels.** `g1` 5 then a stale marker in one bucket; `g2` a
/// bucket of a stale marker only; `g3` two NaNs with different payloads;
/// `g4` 3, NaN, 7; `c1` 100, stale, 130 in one bucket; `c2` 100 ending a
/// bucket, a stale marker, 130 first in the next, inside one 720 s
/// bucket; `c3` 100 150 s before a run's `lo`, a stale marker 30 s before
/// it, 130 after it, in separate runs; `c4` 100 at `D − 86,430,000` ms, a
/// stale marker at `D − 15,000` ms, 130 at `D`, one run holding all
/// three.
#[tokio::test]
async fn stale_markers_and_nan_at_the_levels() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_STALE.name();
    // Issue #931: `c3`'s first run ends 60 to under 84 hours ago, its second
    // 24 to under 48. A view run starts at most `H` hours back and a
    // last-sample row lives `⌈H ÷ 24⌉ + 1` days past its day, so 72 landing
    // hours keep the row the second run needs.
    let ctx = RenderCtx {
        metrics_landing_retention_hours: 72,
        ..part_a(db, 7)
    };
    fresh(&client, &ctx).await;
    let now = now_ms(&client).await;
    let d = (now / DAY) * DAY - DAY;
    let l = d - 36 * HOUR;
    let hh = d - 12 * HOUR;
    let s = 1_000;
    let samples: Vec<Sample> = vec![
        (1, hh + 20 * MINUTE + 10 * s, 5f64.to_bits()),
        (1, hh + 20 * MINUTE + 40 * s, STALE),
        (2, hh + 30 * MINUTE + 30 * s, STALE),
        (3, hh + 40 * MINUTE + 10 * s, NAN_A),
        (3, hh + 40 * MINUTE + 40 * s, NAN_B),
        (4, hh + 50 * MINUTE + 10 * s, 3f64.to_bits()),
        (4, hh + 50 * MINUTE + 25 * s, f64::NAN.to_bits()),
        (4, hh + 50 * MINUTE + 40 * s, 7f64.to_bits()),
        (11, hh + 10 * MINUTE + 5 * s, 100f64.to_bits()),
        (11, hh + 10 * MINUTE + 20 * s, STALE),
        (11, hh + 10 * MINUTE + 35 * s, 130f64.to_bits()),
        (12, hh + 3 * MINUTE + 50 * s, 100f64.to_bits()),
        (12, hh + 3 * MINUTE + 55 * s, STALE),
        (12, hh + 4 * MINUTE + 5 * s, 130f64.to_bits()),
        (13, l - 150 * s, 100f64.to_bits()),
        (13, l - 30 * s, STALE),
        (13, l + 15 * s, 130f64.to_bits()),
        (14, d - 86_430_000, 100f64.to_bits()),
        (14, d - 15_000, STALE),
        (14, d, 130f64.to_bits()),
    ];
    let tuples: Vec<String> = samples
        .iter()
        .map(|(fp, t, bits)| format!("({fp}, {t}, {bits})"))
        .collect();
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '', fp, t, reinterpretAsFloat64(b) \
             FROM values('fp UInt128, t Int64, b UInt64', {})",
            tuples.join(", ")
        ),
    )
    .await;
    exec(&client, &first_level_insert(&ctx, d - 2 * DAY, l)).await;
    // Issue #931: `c3`'s previous sample reaches the second run only as
    // the first run's last-sample row. Merging here applies its expiry
    // now, as a background merge may at any time.
    exec(
        &client,
        &format!("OPTIMIZE TABLE {db}.metric_samples_60s FINAL"),
    )
    .await;
    exec(&client, &first_level_insert(&ctx, l, d)).await;
    for r in [720u32, 7200, 86400] {
        until_idle(&client, db, r, 400).await;
    }

    let level = |r: u32| {
        let client = &client;
        async move {
            rows::<FlagRow>(
                client,
                &format!(
                    "SELECT fingerprint, t_end, t_last, reinterpretAsUInt64(last) AS last_bits, \
                     reinterpretAsUInt64(max) AS max_bits, count, inc, flags \
                     FROM {db}.metric_samples_{r}s WHERE kind = 0 ORDER BY fingerprint, t_end"
                ),
            )
            .await
        }
    };
    let of = |rows: &[FlagRow], fp: u128| -> Vec<FlagRow> {
        rows.iter()
            .filter(|x| x.fingerprint == fp)
            .cloned()
            .collect()
    };
    let bucket = |rows: &[FlagRow], fp: u128, t: i64, res: i64| -> FlagRow {
        let t_end = ((t - 1).div_euclid(res) + 1) * res;
        rows.iter()
            .find(|x| x.fingerprint == fp && x.t_end == t_end)
            .unwrap_or_else(|| panic!("series {fp}: no row ending {t_end}"))
            .clone()
    };
    let m = level(60).await;
    let g1 = of(&m, 1);
    assert_eq!(
        (g1.len(), g1[0].last_bits, g1[0].flags),
        (1, 5f64.to_bits(), 1),
        "g1: {g1:?}"
    );
    let g2 = of(&m, 2);
    assert_eq!((g2[0].t_last, g2[0].flags), (0, 1), "g2: {g2:?}");
    let g3 = of(&m, 3);
    assert_eq!(
        (g3[0].count, g3[0].flags, g3[0].last_bits),
        (0, 2, NAN_B),
        "g3: {g3:?}"
    );
    let g4 = of(&m, 4);
    assert_eq!(
        (g4[0].max_bits, g4[0].count, g4[0].flags),
        (7f64.to_bits(), 2, 2),
        "g4: {g4:?}"
    );
    for (fp, t) in [
        (11u128, hh + 10 * MINUTE + 35 * s),
        (12, hh + 4 * MINUTE + 5 * s),
        (13, l + 15 * s),
    ] {
        let row = bucket(&m, fp, t, MINUTE);
        assert_eq!(
            row.inc, 30.0,
            "series {fp}: the bucket of 130 counts the step past the stale marker: {row:?}"
        );
    }
    let c2: Vec<u8> = of(&m, 12).iter().map(|x| x.flags).collect();
    assert_eq!(c2, vec![1, 0], "c2's 60 s rows");
    assert_eq!(
        bucket(&m, 14, d, MINUTE).inc,
        0.0,
        "c4: the step from 100 is over a day"
    );

    for r in [720u32, 7200, 86400] {
        let res = i64::from(r) * 1000;
        let rows = level(r).await;
        for (fp, from) in [(1u128, &g1[0]), (2, &g2[0]), (3, &g3[0]), (4, &g4[0])] {
            let got = of(&rows, fp);
            assert_eq!(got.len(), 1, "{r}s, series {fp}: {got:?}");
            assert_eq!(
                (got[0].t_last, got[0].last_bits, got[0].flags),
                (from.t_last, from.last_bits, from.flags),
                "{r}s, series {fp}"
            );
        }
        let c2 = of(&rows, 12);
        assert_eq!(c2.len(), 1, "{r}s: c2 in one bucket: {c2:?}");
        assert_eq!(c2[0].flags, 0, "{r}s: c2 resumed, so its flag 1 is clear");
        assert_eq!(
            bucket(&rows, 14, d, res).inc,
            0.0,
            "{r}s: c4's bucket of 130"
        );
    }

    drop_db(&client, db).await;
}

/// **T7 (issue #18 follow-up): the discovery reads the switch points.** A
/// database built with the default levels: the level discovery returns the
/// four levels, 60 s first, each with the query range from which it is the
/// resolution, the first level's included (issue #746), and the counter
/// bucket count.
#[tokio::test]
async fn the_discovery_reads_the_switch_points() {
    use pulsus_read::metrics::rollup::{LevelSlot, refresh_levels};
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_DISCOVERY.name();
    drop_db(&client, db).await;
    run_init(&client, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let slot = LevelSlot::new();
    refresh_levels(&slot, &client, db, "_dist", None)
        .await
        .expect("the level discovery");
    let levels = slot.get().expect("the levels");
    let got: Vec<(i64, String, u64)> = levels
        .levels
        .iter()
        .map(|l| (l.res_ms, l.table.clone(), l.from_ms))
        .collect();
    let want: Vec<(i64, String, u64)> = [
        (60_000, 10_800_000),
        (720_000, 57_600_000),
        (7_200_000, 604_800_000),
        (86_400_000, 7_776_000_000),
    ]
    .into_iter()
    .map(|(ms, from)| (ms, format!("metric_samples_{}s", ms / 1000), from))
    .collect();
    assert_eq!(got, want, "the levels and their switch points");
    assert_eq!(levels.counter_buckets, 5, "the counter bucket count");
    drop_db(&client, db).await;
}

static DB_KEPT: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_kept");

/// **B3 (issue #743 part B): a level and its series outlive raw.** Levels
/// `60, 720`, `R` = 2, the levels kept `2` and `10` days. For the UTC days
/// `T−5` and `T−12`: raw samples, every bucket of both levels with one run
/// row for the day, and four series in `metric_series` and
/// `metric_labels`. After `OPTIMIZE … FINAL`, only the 720 s level and the
/// catalogue keep `T−5`, and nothing keeps `T−12`.
#[tokio::test]
async fn a_level_and_its_series_outlive_raw() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_KEPT.name();
    let ctx = RenderCtx {
        rollup_levels: vec![60, 720],
        rollup_ranges: vec![60, 86400],
        rollup_retention_days: vec![2, 10],
        ..RenderCtx::for_tests(db, 2)
    };
    fresh(&client, &ctx).await;
    let t = now_ms(&client).await / DAY;
    let day_of = |d0: i64| format!("toDate(fromUnixTimestamp64Milli(toInt64({d0})), 'UTC')");
    for day in [t - 5, t - 12] {
        let d0 = day * DAY;
        exec(
            &client,
            &format!(
                "INSERT INTO {db}.metric_samples (org_id, fingerprint, unix_milli, value) \
                 SELECT '', toUInt128(1 + number % 4), {d0} + 1000 + intDiv(number, 4) * 60000, \
                        toFloat64(number) FROM numbers(240)"
            ),
        )
        .await;
        for r in [60, 720] {
            let (data, _) = covered(r, d0, d0 + DAY);
            insert_level(&client, db, r, &data, &[(d0, d0 + DAY)]).await;
        }
        exec(
            &client,
            &format!(
                "INSERT INTO {db}.metric_series (org_id, day, fingerprint, metric_name, hours) \
                 SELECT '', {}, toUInt128(number + 1), 'm', toUInt32(16777215) FROM numbers(4)",
                day_of(d0)
            ),
        )
        .await;
        exec(
            &client,
            &format!(
                "INSERT INTO {db}.metric_labels (org_id, metric_name, fingerprint, labels, first_seen, last_seen) \
                 SELECT '', 'm', toUInt128(number + 1), concat('{{\"s\":\"', toString(number + 1), '\"}}'), \
                        toInt64({d0} + 1000), toInt64({d0} + 1000) FROM numbers(4)"
            ),
        )
        .await;
    }
    for table in [
        "metric_samples",
        "metric_samples_60s",
        "metric_samples_720s",
        "metric_series",
        "metric_labels",
    ] {
        exec(&client, &format!("OPTIMIZE TABLE {db}.{table} FINAL")).await;
    }

    // (table, the predicate of day `day`, the rows kept of T−5 and T−12)
    type DayCheck = (&'static str, fn(i64) -> String, [i64; 2]);
    let checks: [DayCheck; 5] = [
        (
            "metric_samples",
            |day| format!("intDiv(unix_milli, {DAY}) = {day}"),
            [0, 0],
        ),
        (
            "metric_samples_60s",
            |day| format!("intDiv(t_end - 1, {DAY}) = {day}"),
            [0, 0],
        ),
        (
            "metric_samples_720s",
            |day| format!("intDiv(t_end - 1, {DAY}) = {day}"),
            [4 * 120 + 1, 0],
        ),
        (
            "metric_series",
            |day| {
                format!(
                    "day = toDate(fromUnixTimestamp64Milli(toInt64({})), 'UTC')",
                    day * DAY
                )
            },
            [4, 0],
        ),
        (
            "metric_labels",
            |day| format!("intDiv(last_seen, {DAY}) = {day}"),
            [4, 0],
        ),
    ];
    for (table, predicate, want) in checks {
        for (day, want) in [t - 5, t - 12].into_iter().zip(want) {
            let got = int(
                &client,
                &format!(
                    "SELECT toInt64(count()) AS v FROM {db}.{table} WHERE {}",
                    predicate(day)
                ),
            )
            .await;
            assert_eq!(got, want, "{table}: the rows of day T−{}", t - day);
        }
    }
    drop_db(&client, db).await;
}

static DB_ONE_PART: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_one_part");

/// **T9 (issue #810, D2): every bucket is one part with its run row.** The
/// default levels, merges stopped on every level and stage table. 70,000
/// series every 15 s, so a first-level bucket is 70,000 rows, over one
/// output block (65,409): ten minutes landed, one first-level run, five
/// more minutes landed, the first level until idle, then the later levels
/// until idle. In every level table no part holds data rows without a run
/// row, no bucket is in two parts, and every data row is inside a run row
/// of its own part.
#[tokio::test]
async fn every_bucket_is_one_part_with_its_run_row() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_ONE_PART.name();
    let ctx = RenderCtx::for_tests(db, 7);
    fresh(&client, &ctx).await;
    let tables: Vec<String> = rows::<NameRow>(
        &client,
        &format!(
            "SELECT name FROM system.tables WHERE database = '{db}' \
             AND (match(name, '^metric_samples_[0-9]+s$') OR match(name, '^metric_samples_[0-9]+s_stage$')) ORDER BY name"
        ),
    )
    .await
    .into_iter()
    .map(|r| r.name)
    .collect();
    for t in &tables {
        exec(&client, &format!("SYSTEM STOP MERGES {db}.{t}")).await;
    }
    let now = now_ms(&client).await;
    let start = now / MINUTE * MINUTE - 20 * MINUTE;
    let land = |from: i64, minutes: i64| {
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '', toUInt128(number % 70000 + 1), \
                    {from} + (intDiv(number, 70000) + 1) * 15000, toFloat64(number % 97) \
             FROM numbers({})",
            70_000 * minutes * 4
        )
    };
    exec(&client, &land(start, 10)).await;
    // The seed is a run row like any other, with a clock.
    exec(
        &client,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, built_at) \
             VALUES (1, '', 0, {start}, {}, 1)",
            start - MINUTE
        ),
    )
    .await;
    run(&client, db, 60).await;
    exec(&client, &land(start + 10 * MINUTE, 5)).await;
    until_idle(&client, db, 60, 20).await;
    for r in &ctx.rollup_levels[1..] {
        until_idle(&client, db, *r, 20).await;
    }
    let mut failures = Vec::new();
    for r in &ctx.rollup_levels {
        let t = format!("{db}.metric_samples_{r}s");
        let orphans = int(
            &client,
            &format!(
                "SELECT toInt64(count()) AS v FROM (SELECT _part FROM {t} GROUP BY _part \
                 HAVING countIf(kind = 0) > 0 AND countIf(kind = 1) = 0)"
            ),
        )
        .await;
        let split = int(
            &client,
            &format!(
                "SELECT toInt64(count()) AS v FROM (SELECT t_end FROM {t} WHERE kind = 0 \
                 GROUP BY t_end HAVING uniqExact(_part) > 1)"
            ),
        )
        .await;
        let outside = int(
            &client,
            &format!(
                "SELECT toInt64(count()) AS v FROM (\
                   SELECT groupArrayIf((t_last, t_end), kind = 1) AS runs, \
                          groupArrayIf(t_end, kind = 0) AS ends \
                   FROM {t} GROUP BY _part) ARRAY JOIN ends AS e \
                 WHERE NOT arrayExists(x -> e > x.1 AND e <= x.2, runs)"
            ),
        )
        .await;
        let data = int(
            &client,
            &format!("SELECT toInt64(countIf(kind = 0)) AS v FROM {t}"),
        )
        .await;
        println!(
            "{t}: {data} data rows; {orphans} parts without a run row, {split} split buckets, {outside} rows outside"
        );
        if orphans != 0 || split != 0 || outside != 0 {
            failures.push(format!(
                "{t}: {orphans} parts without a run row, {split} buckets in two parts, {outside} rows outside their part's runs"
            ));
        }
    }
    let first = int(
        &client,
        &format!("SELECT toInt64(countIf(kind = 0)) AS v FROM {db}.metric_samples_60s"),
    )
    .await;
    drop_db(&client, db).await;
    assert!(
        first >= 70_000 * 10,
        "T9: the first level holds {first} rows"
    );
    assert!(failures.is_empty(), "T9:\n{}", failures.join("\n"));
}

// ------------------------------------------------------------- issue #931

static DB_MASS_RETURN: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_mass_return");
static DB_MASS_RETURN_5M: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_mass_return_5m");
static DB_ROUTED_SKIP: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_schema_it_levels_routed_skip");

/// 5,000 series IDs sampled from a production `metric_series`, one decimal
/// `UInt128` per line.
const PRODUCTION_FINGERPRINTS: &str = include_str!("data/promql_production_fingerprints.txt");

/// The fixture's returning series: lines `0..RETURNING`, 92 %.
const RETURNING: usize = 4_600;

/// The mass-return fixture's times (issue #931): `l` the return run's `lo`,
/// `g` the gap's start, `r` the first run's `lo`, `e` the last run's `hi`.
struct MassReturn {
    fps: Vec<u128>,
    r: i64,
    g: i64,
    l: i64,
    e: i64,
}

impl MassReturn {
    fn new(now: i64, s: i64) -> Self {
        let fps: Vec<u128> = PRODUCTION_FINGERPRINTS
            .lines()
            .map(|l| l.trim().parse().expect("a decimal UInt128"))
            .collect();
        assert_eq!(fps.len(), 5_000);
        assert_eq!(fps.iter().collect::<BTreeSet<_>>().len(), 5_000);
        let l = now / MINUTE * MINUTE - 10 * MINUTE;
        MassReturn {
            fps,
            r: l - 90 * MINUTE,
            g: l - 30 * MINUTE + s,
            l,
            e: l + 5 * MINUTE,
        }
    }

    /// The SQL value of series `i` at `t`, an integer, so sums are exact.
    fn value_sql(&self, i: &str, t: &str) -> String {
        format!(
            "toFloat64(2 * intDiv({t} - {}, 30000) + {i} % 997)",
            self.r - DAY - 600_000
        )
    }
}

/// Builds the mass-return fixture in `ctx`'s database: the series IDs in
/// `fps`, their landed samples, and a day of the 60 s level before `r`,
/// one insert per UTC day.
async fn mass_return_fixture(client: &ChClient, ctx: &RenderCtx, m: &MassReturn) {
    let db = &ctx.db;
    exec(
        client,
        &format!("CREATE TABLE {db}.fps (i UInt32, fp UInt128) ENGINE = MergeTree ORDER BY i"),
    )
    .await;
    let tuples: Vec<String> = m
        .fps
        .iter()
        .enumerate()
        .map(|(i, fp)| format!("({i}, {fp})"))
        .collect();
    for chunk in tuples.chunks(1_000) {
        exec(
            client,
            &format!("INSERT INTO {db}.fps (i, fp) VALUES {}", chunk.join(", ")),
        )
        .await;
    }
    let offset = "((toInt64(i) * 6007) % 30000 + 1)";
    let n = (m.e - m.r + 240_000) / 30_000 + 1;
    exec(
        client,
        &format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', t + 5000, 0, '', fp, t, {} \
             FROM (SELECT i, fp, toInt64({}) + toInt64(j) * 30000 + {offset} AS t \
                   FROM {db}.fps ARRAY JOIN range({n}) AS j) \
             WHERE t <= {} AND NOT (i < {RETURNING} AND t > {} AND t <= {})",
            m.value_sql("i", "t"),
            m.r - 240_000,
            m.e,
            m.g,
            m.l
        ),
    )
    .await;
    for day in (m.r - DAY).div_euclid(DAY)..=(m.r - 1).div_euclid(DAY) {
        exec(
            client,
            &format!(
                "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, flags, built_at) \
                 SELECT 0, '', fp, te, te - 30000 + o, v1, v0, v1, v0 + v1, 2, 4., 0, 0 \
                 FROM (SELECT fp, toInt64({}) + toInt64(k) * 60000 AS te, {offset} AS o, \
                              {} AS v0, {} AS v1 \
                       FROM {db}.fps ARRAY JOIN range(1, 1441) AS k) \
                 WHERE intDiv(te - 1, {DAY}) = {day}",
                m.r - DAY,
                m.value_sql("i", "(te - 60000 + o)"),
                m.value_sql("i", "(te - 30000 + o)"),
            ),
        )
        .await;
    }
    assert_eq!(
        int(
            client,
            &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_60s WHERE kind = 0")
        )
        .await,
        7_200_000,
        "the day of history"
    );
}

/// What a statement read, from `system.query_log`, by its `log_comment`.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
struct ReadStats {
    read_rows: u64,
    duration_ms: u64,
    parts: u64,
    marks: u64,
}

async fn read_stats(client: &ChClient, comment: &str) -> ReadStats {
    let sql = format!(
        "SELECT read_rows, query_duration_ms AS duration_ms, \
                ProfileEvents['SelectedParts'] AS parts, ProfileEvents['SelectedMarks'] AS marks \
         FROM system.query_log WHERE type = 'QueryFinish' AND log_comment = '{comment}' \
         ORDER BY event_time_microseconds DESC LIMIT 1"
    );
    for _ in 0..60 {
        exec(client, "SYSTEM FLUSH LOGS").await;
        if let Some(s) = rows::<ReadStats>(client, &sql).await.first() {
            return *s;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("no QueryFinish row for {comment:?}");
}

/// The first level built over `(r, e]` by its own statement in runs of
/// `w`, each with a `log_comment` naming its `lo`; returns what the run
/// whose `lo` is `l` read, after checking it wrote its run row.
async fn mass_return_runs(client: &ChClient, ctx: &RenderCtx, m: &MassReturn, w: i64) -> ReadStats {
    let db = &ctx.db;
    let started = now_ms(client).await;
    let mut lo = m.r;
    let mut ran_return = false;
    while lo + w <= m.e {
        let comment = format!("{db} {started} lo={lo}");
        client
            .execute(
                &first_level_insert(ctx, lo, lo + w),
                &QuerySettings::new().set("log_comment", &comment),
                Idempotency::Idempotent,
            )
            .await
            .unwrap_or_else(|e| panic!("the run from {lo} failed: {e}"));
        ran_return |= lo == m.l;
        lo += w;
    }
    assert!(ran_return, "a run starts at the return");
    let run_row = int(
        client,
        &format!(
            "SELECT toInt64(count()) AS v FROM {db}.metric_samples_60s \
             WHERE kind = 1 AND t_last = {} AND t_end = {}",
            m.l,
            m.l + w
        ),
    )
    .await;
    assert_eq!(run_row, 1, "the return run wrote its run row");
    read_stats(client, &format!("{db} {started} lo={}", m.l)).await
}

/// Check A (issue #931): every data row of `(r, e]` equals the rows the
/// landed samples give, `inc` stepping from each series' previous sample
/// up to a day back, `flags` and `built_at` 0, one row per series and
/// bucket. Returns the landed samples.
async fn check_a(client: &ChClient, db: &str, table: &str, m: &MassReturn) -> Vec<Sample> {
    let samples = landed_from(client, &format!("{db}.metric_landing")).await;
    check_a_on(client, table, m, &samples).await;
    samples
}

/// The distinct samples `source` stores.
async fn landed_from(client: &ChClient, source: &str) -> Vec<Sample> {
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct LandedRow {
        fingerprint: u128,
        unix_milli: i64,
        bits: u64,
    }
    rows::<LandedRow>(
        client,
        &format!(
            "SELECT DISTINCT fingerprint, unix_milli, reinterpretAsUInt64(value) AS bits \
             FROM {source} WHERE kind = 0"
        ),
    )
    .await
    .into_iter()
    .map(|r| (r.fingerprint, r.unix_milli, r.bits))
    .collect()
}

async fn check_a_on(client: &ChClient, table: &str, m: &MassReturn, samples: &[Sample]) {
    let tenant: Vec<TenantSample> = samples
        .iter()
        .map(|(fp, t, b)| (String::new(), *fp, *t, *b))
        .collect();
    let inc = expected_inc(&tenant, m.r, m.e);
    let mut want = expected_first(samples, m.r, m.e, MINUTE);
    for row in &mut want {
        row.inc = inc[&(String::new(), row.fingerprint, row.t_end)];
    }
    let got: Vec<LevelRow> = rows(
        client,
        &format!(
            "SELECT fingerprint, t_end, t_last, reinterpretAsUInt64(last) AS last_bits, \
             reinterpretAsUInt64(min) AS min_bits, reinterpretAsUInt64(max) AS max_bits, \
             sum, count, inc FROM {table} WHERE kind = 0 AND t_end > {} AND t_end <= {} \
             ORDER BY fingerprint, t_end",
            m.r, m.e
        ),
    )
    .await;
    let returned = got.iter().filter(|r| r.t_end == m.l + MINUTE).count();
    assert_eq!(
        returned, 5_000,
        "check A: the bucket after the return has every series"
    );
    assert_rows_match(&got, &want, "check A");
    // The fixture's values are integers, so every sum is exact: `sum` and
    // `inc` compare as bits.
    let inexact: Vec<(&LevelRow, &LevelRow)> = got
        .iter()
        .zip(&want)
        .filter(|(g, w)| g.sum.to_bits() != w.sum.to_bits() || g.inc.to_bits() != w.inc.to_bits())
        .collect();
    assert!(
        inexact.is_empty(),
        "check A: {} rows whose sum or inc differ as bits, first {:?}",
        inexact.len(),
        inexact.first()
    );
    let odd = int(
        client,
        &format!(
            "SELECT toInt64(countIf(flags != 0 OR built_at != 0)) AS v FROM {table} \
             WHERE kind = 0 AND t_end > {} AND t_end <= {}",
            m.r, m.e
        ),
    )
    .await;
    assert_eq!(odd, 0, "check A: flags and built_at are 0");
}

/// Each returning series' last landed sample at or before the gap.
fn last_before_gap(m: &MassReturn, samples: &[Sample]) -> Vec<(u128, i64, u64)> {
    let returning: BTreeSet<u128> = m.fps[..RETURNING].iter().copied().collect();
    let mut last: BTreeMap<u128, (i64, u64)> = BTreeMap::new();
    for &(fp, t, bits) in samples {
        if returning.contains(&fp) && t <= m.g && last.get(&fp).is_none_or(|x| t > x.0) {
            last.insert(fp, (t, bits));
        }
    }
    last.into_iter().map(|(fp, (t, b))| (fp, t, b)).collect()
}

#[derive(
    Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord,
)]
struct LastSampleRow {
    fingerprint: u128,
    t_last: i64,
    last_bits: u64,
    t_end: i64,
}

async fn last_sample_rows(client: &ChClient, table: &str, until: i64) -> Vec<LastSampleRow> {
    rows(
        client,
        &format!(
            "SELECT fingerprint, t_last, reinterpretAsUInt64(last) AS last_bits, t_end FROM {table} \
             WHERE kind = 2 AND t_end <= {until} ORDER BY fingerprint, t_last, t_end"
        ),
    )
    .await
}

/// **Issue #931, test 1: a mass return reads only last-sample rows.** The
/// mass-return fixture, the gap starting at `l − 30 min`, built by 95
/// one-minute runs. The return run completes under the view's own settings
/// and writes its run row; it reads fewer than 1,000,000 rows, where the
/// lookup of each returning series' history inside the day reads over
/// 6,210,000; the level answers check A; and the rows of `kind = 2` up to
/// `l` are exactly one per returning series, its last landed sample at or
/// before the gap.
#[tokio::test]
async fn a_mass_return_reads_only_last_sample_rows() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_MASS_RETURN.name();
    let ctx = part_a(db, 7);
    fresh(&client, &ctx).await;
    let m = MassReturn::new(now_ms(&client).await, 0);
    mass_return_fixture(&client, &ctx, &m).await;
    let stats = mass_return_runs(&client, &ctx, &m, MINUTE).await;
    println!(
        "#931 test 1, single node: the return run read {} rows in {} ms",
        stats.read_rows, stats.duration_ms
    );
    assert!(
        stats.read_rows < 1_000_000,
        "the return run read {} rows",
        stats.read_rows
    );
    let samples = check_a(&client, db, &format!("{db}.metric_samples_60s"), &m).await;
    let got = last_sample_rows(&client, &format!("{db}.metric_samples_60s"), m.l).await;
    let got: Vec<(u128, i64, u64)> = got
        .iter()
        .map(|r| (r.fingerprint, r.t_last, r.last_bits))
        .collect();
    assert_eq!(
        got,
        last_before_gap(&m, &samples),
        "one last-sample row per returning series, its last sample before the gap"
    );
    drop_db(&client, db).await;
}

/// **Issue #931, test 2: a mass return in five-minute runs.** The fixture
/// with the gap starting two minutes into the run `(r + 60 min, r + 65
/// min]`, built by 19 five-minute runs: the level answers check A, each
/// returning series' last-sample row was written by the run that read its
/// last sample inside its window (`t_end − 300000 < t_last ≤ t_end −
/// 120000`), and the return run reads fewer than 1,500,000 rows.
#[tokio::test]
async fn a_mass_return_in_five_minute_runs() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_MASS_RETURN_5M.name();
    let ctx = part_a(db, 7);
    fresh(&client, &ctx).await;
    let m = MassReturn::new(now_ms(&client).await, 2 * MINUTE);
    mass_return_fixture(&client, &ctx, &m).await;
    let stats = mass_return_runs(&client, &ctx, &m, 5 * MINUTE).await;
    println!(
        "#931 test 2, single node: the return run read {} rows in {} ms",
        stats.read_rows, stats.duration_ms
    );
    assert!(
        stats.read_rows < 1_500_000,
        "the return run read {} rows",
        stats.read_rows
    );
    check_a(&client, db, &format!("{db}.metric_samples_60s"), &m).await;
    let got = last_sample_rows(&client, &format!("{db}.metric_samples_60s"), m.l).await;
    let fps: Vec<u128> = got.iter().map(|r| r.fingerprint).collect();
    let want: Vec<u128> = m.fps[..RETURNING]
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    assert_eq!(fps, want, "one last-sample row per returning series");
    let outside: Vec<&LastSampleRow> = got
        .iter()
        .filter(|r| !(r.t_end - 300_000 < r.t_last && r.t_last <= r.t_end - LOOKBACK))
        .collect();
    assert!(
        outside.is_empty(),
        "{} last-sample rows not written by the run that read the sample: {:?}",
        outside.len(),
        outside.iter().take(3).collect::<Vec<_>>()
    );
    drop_db(&client, db).await;
}

/// **Issue #931, test 5: a routed read skips the last-sample rows.** After
/// test 1's runs, a control table made by the level's own DDL holds the
/// level's `kind < 2` rows; both are merged. Every last-sample row is in a
/// partition whose second element is 1, and no other row is; the routed
/// statement the reader sends (`routed_fetch`) for one series over eight
/// hours answers the same rows from both, reading the same rows, parts and
/// marks.
#[tokio::test]
async fn a_routed_read_skips_last_sample_rows() {
    skip_unless_live!();
    let client = ChClient::new(test_config()).await.expect("connect");
    let db = DB_ROUTED_SKIP.name();
    let ctx = part_a(db, 7);
    fresh(&client, &ctx).await;
    let m = MassReturn::new(now_ms(&client).await, 0);
    mass_return_fixture(&client, &ctx, &m).await;
    mass_return_runs(&client, &ctx, &m, MINUTE).await;
    let level = format!("{db}.metric_samples_60s");
    let ctl = format!("{db}.ctl");
    let head = format!("CREATE TABLE IF NOT EXISTS {level}\n");
    let ddl = pulsus_schema::rendered_statements(&ctx)
        .into_iter()
        .find(|s| s.starts_with(&head))
        .expect("the level's DDL");
    exec(
        &client,
        &format!("CREATE TABLE IF NOT EXISTS {ctl}\n{}", &ddl[head.len()..]),
    )
    .await;
    exec(
        &client,
        &format!("INSERT INTO {ctl} SELECT * FROM {level} WHERE kind < 2"),
    )
    .await;
    for t in [&level, &ctl] {
        exec(&client, &format!("OPTIMIZE TABLE {t} FINAL")).await;
    }

    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
    struct Placement {
        apart: u64,
        mixed: u64,
        stray: u64,
    }
    let placed = rows::<Placement>(
        &client,
        &format!(
            "SELECT countIf(kind = 2 AND tupleElement(_partition_value, 2, 0) = 1) AS apart, \
                    countIf(kind = 2 AND tupleElement(_partition_value, 2, 0) = 0) AS mixed, \
                    countIf(kind < 2 AND tupleElement(_partition_value, 2, 0) = 1) AS stray \
             FROM {level}"
        ),
    )
    .await;

    let fp = m.fps[0];
    let (lo, hi) = (m.e - 8 * HOUR, m.e);
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
    let mut answers = Vec::new();
    for (name, t) in [("level", &level), ("control", &ctl)] {
        let comment = format!("{db} {} routed {name}", now_ms(&client).await);
        let samples = format!("{db}.metric_samples");
        let hist = format!("{db}.metric_hist_samples");
        let labels = format!("{db}.metric_labels");
        let tables = RoutedTables {
            level: t,
            samples: &samples,
            hist: &hist,
            labels: &labels,
            shard: "1",
        };
        let list = format!("toUInt128('{fp}')");
        let routed = routed_fetch(
            &tenant,
            &tables,
            "m",
            &RoutedWindow {
                level: (lo, hi),
                raw: (lo, hi),
            },
            &[],
            Some(list),
            "SELECT toUInt128(0) WHERE 0".to_string(),
            pulsus_read::MAX_QUERY_TEXT_BYTES,
        );
        assert_eq!(
            routed.named.as_ref().labels_from(),
            pulsus_read::metrics::render::names::LabelSource::List,
            "the statement names its one series by the list"
        );
        let sql = routed.sql;
        let mut stream = client
            .query_stream::<RoutedRow>(&sql, &QuerySettings::new().set("log_comment", &comment))
            .await
            .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
        let mut got = Vec::new();
        while let Some(row) = stream.next().await {
            let r = row.expect("decode");
            got.push((
                r.arm,
                r.fingerprint,
                r.t,
                r.t_last,
                r.last.to_bits(),
                r.min.to_bits(),
                r.max.to_bits(),
                r.sum.to_bits(),
                r.count,
                r.inc.to_bits(),
                r.flags,
            ));
        }
        let stats = read_stats(&client, &comment).await;
        println!(
            "#931 test 5, routed read on the {name}: {} rows answered; read {} rows, {} parts, {} marks, {} ms",
            got.len(),
            stats.read_rows,
            stats.parts,
            stats.marks,
            stats.duration_ms
        );
        answers.push((got, stats));
    }
    let series_rows = answers[0]
        .0
        .iter()
        .filter(|r| r.0 == 0 && r.1 == pulsus_model::Fingerprint::from_raw(fp))
        .count();
    assert!(
        series_rows > 400,
        "the routed read answers the series' eight hours: {series_rows} rows"
    );
    assert_eq!(
        answers[0].0, answers[1].0,
        "the same rows from the level and the control"
    );
    assert_eq!(
        placed,
        vec![Placement {
            apart: RETURNING as u64,
            mixed: 0,
            stray: 0
        }],
        "the last-sample rows, and only they, sit in their own partition"
    );
    let reads = |s: &ReadStats| (s.read_rows, s.parts, s.marks);
    assert_eq!(
        reads(&answers[0].1),
        reads(&answers[1].1),
        "rows, parts and marks read from the level and the control"
    );
    drop_db(&client, db).await;
}
