//! Issue #18 part B: reading the rollup levels, against a live ClickHouse.
//!
//! Each case builds or leases a database with `run_init`, every level view
//! stopped right after (part A's driving runs). Samples land through
//! `metric_landing`; the first level is built by the first-level view's own
//! statement with its `plan` scalar replaced by a literal interval, an hour
//! a statement; every later level by its own view's statement run as an
//! insert, a day at most a statement, until one writes no run row. Cases
//! that only read a corpus share one database per corpus. Two engines read
//! it over one label cache: one with the rollup levels (routing on) and one
//! without (routing off).
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test live_metrics_rollup
//! ```

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;
#[path = "query_log_wait/mod.rs"]
mod query_log_wait;
#[path = "side_by_side/mod.rs"]
mod side_by_side;

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings, Row};
use pulsus_model::Tenant;
use pulsus_promql::parser::parse;
use pulsus_read::logql::PlanExplain;
use pulsus_read::metrics::rollup::{LevelSlot, refresh_levels};
use pulsus_read::{HistOrFloat, LabelCache, MetricQueryParams, MetricsEngine, QueryResult};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pushed_rate_corpus::{
    cache_config, canonical, drop_database, engine_config, now_ms, test_config,
};
use query_log_wait::settle_query_log;
use side_by_side::side_by_side;

const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;
const SCRAPE: i64 = 15_000;

static DB_B1F: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_b1f");
static DB_B7: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_b7");
static DB_B10: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_b10");
static DB_S2: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_s2");
static DB_B2E: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_b2e");
static DB_T10: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t10");
static DB_L1: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_l1");
static DB_L7: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_l7");
static DB_P5: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p5");
static DB_P22: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p22");
static DB_P64: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p64");
static DB_P31: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p31");
static DB_P33: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p33");
static DB_Q12: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_q12");
static DB_Q13: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_q13");
static DB_Q14: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_q14");
static DB_Q15: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_q15");
static DB_Q18: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_q18");
static DB_P8B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8b");
static DB_P6B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p6b");
static DB_P8B2: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8b2");
static DB_W904: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_w904");
static DB_O904: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_o904");

/// The default levels and their switch points: 60 s first, the resolution
/// from 3 h; a shorter range reads raw (owner, 2026-10-31).
const DEFAULTS: (&[u32], &[u32]) = (
    pulsus_schema::DEFAULT_ROLLUP_LEVELS,
    pulsus_schema::DEFAULT_ROLLUP_RANGES,
);

/// The five levels most of these cases were written for, 5 s first, with
/// the switch points that make each the resolution from 5 s, 1 h, 24 h, 7
/// days and 90 days.
const FIVE: (&[u32], &[u32]) = (
    &[5, 60, 720, 7200, 86400],
    &[5, 3600, 86400, 604800, 7776000],
);

/// Part B's levels, 60 s first, with the switch points that make each the
/// resolution from 60 s, 24 h, 7 days and 90 days.
const PART_B: (&[u32], &[u32]) = (&[60, 720, 7200, 86400], &[60, 86400, 604800, 7776000]);

/// The shortest query range that selects the level `secs` of [`FIVE`].
fn band(secs: i64) -> i64 {
    match secs {
        5 => 5_000,
        60 => HOUR,
        720 => DAY,
        7200 => 7 * DAY,
        _ => 90 * DAY,
    }
}

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-read/tests/live_metrics_rollup.rs)"
            );
            return;
        }
    };
}

fn no_tenant() -> Tenant {
    Tenant::from_header(None, false).expect("the empty tenant")
}

fn tenant(name: &str) -> Tenant {
    let header = http::HeaderValue::from_str(name).expect("a header value");
    Tenant::from_header(Some(&header), false).expect("a valid tenant")
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("execute failed: {e}\nSQL:\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct IntRow {
    #[serde(rename = "v")]
    value: i64,
}

async fn ints(client: &ChClient, sql: &str) -> Vec<i64> {
    let mut stream = client
        .query_stream::<IntRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").value);
    }
    out
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct RunPair {
    t_last: i64,
    t_end: i64,
}

/// Today's UTC midnight.
fn today() -> i64 {
    now_ms().div_euclid(DAY) * DAY
}

// ------------------------------------------------------------ building

/// The first-level view's statement as an insert over `(lo, hi]`: its
/// `plan` scalar replaced by the literal interval.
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

/// Builds `ctx` fresh with every level view stopped and its table and its
/// stage, where it has one, emptied.
async fn fresh(bootstrap: &ChClient, ctx: &RenderCtx) {
    drop_database(bootstrap, &ctx.db).await;
    run_init(bootstrap, ctx).await.expect("run_init");
    for level in &ctx.rollup_levels {
        let view = format!("{}.metric_samples_{level}s_mv", ctx.db);
        exec(bootstrap, &format!("SYSTEM WAIT VIEW {view}")).await;
        exec(bootstrap, &format!("SYSTEM STOP VIEW {view}")).await;
    }
    for level in &ctx.rollup_levels {
        exec(
            bootstrap,
            &format!("TRUNCATE TABLE {}.metric_samples_{level}s", ctx.db),
        )
        .await;
        // Issue #800: the level's stage holds the creation run's run row.
        exec(
            bootstrap,
            &format!(
                "TRUNCATE TABLE IF EXISTS {}.metric_samples_{level}s_stage",
                ctx.db
            ),
        )
        .await;
    }
}

/// The first level over `(lo, hi]`, one statement per `piece` ms.
async fn build_first(client: &ChClient, ctx: &RenderCtx, lo: i64, hi: i64, piece: i64) {
    let mut from = lo;
    while from < hi {
        let until = (from + piece).min(hi);
        exec(client, &first_level_insert(ctx, from, until)).await;
        from = until;
    }
}

/// Level `level`'s run rows.
async fn run_count(client: &ChClient, db: &str, level: u32) -> i64 {
    ints(
        client,
        &format!("SELECT toInt64(count()) AS v FROM {db}.metric_samples_{level}s WHERE kind = 1"),
    )
    .await[0]
}

/// Runs level `level`'s view until a run writes no run row. A level after the
/// first catches up 10 of its buckets a run, so the 60 s level built from
/// the 5 s level takes 144 runs a day: 15 days is 2,160.
async fn until_idle(client: &ChClient, db: &str, level: u32) {
    let view = format!("{db}.metric_samples_{level}s_mv");
    let mut before = run_count(client, db, level).await;
    for _ in 0..4000 {
        for verb in ["START", "REFRESH", "WAIT", "STOP"] {
            exec(client, &format!("SYSTEM {verb} VIEW {view}")).await;
        }
        let now = run_count(client, db, level).await;
        if now == before {
            return;
        }
        before = now;
    }
    panic!("level {level}s still writes run rows after 4000 runs");
}

/// Every level after the first, in order, each by its view until idle.
async fn build_later_by_view(client: &ChClient, ctx: &RenderCtx) {
    for level in &ctx.rollup_levels[1..] {
        until_idle(client, &ctx.db, *level).await;
    }
}

/// Level `level`'s view statement (a level after the first) as an insert: the
/// view's own plan, watermark and hole rule, a run capped at the end of the
/// UTC day its first bucket ends in instead of 10 buckets on.
fn later_level_insert(ctx: &RenderCtx, level: u32) -> String {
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
    assert_eq!(
        body.matches(&cap).count(),
        1,
        "the 10-bucket cap, once:\n{body}"
    );
    format!(
        "INSERT INTO {}.metric_samples_{level}s\n{}",
        ctx.db,
        body.replacen(&cap, ", (intDiv(b - 1, 86400000) + 1) * 86400000)", 1)
    )
}

/// Every level after the first, in order: its statement until one writes no run row.
async fn build_later_by_statement(client: &ChClient, ctx: &RenderCtx) {
    for &level in &ctx.rollup_levels[1..] {
        let sql = later_level_insert(ctx, level);
        let mut before = run_count(client, &ctx.db, level).await;
        let mut idle = false;
        for _ in 0..1000 {
            exec(client, &sql).await;
            let now = run_count(client, &ctx.db, level).await;
            if now == before {
                idle = true;
                break;
            }
            before = now;
        }
        assert!(
            idle,
            "level {level}s still writes run rows after 1000 statements"
        );
    }
}

/// Removes level `level`'s coverage of `(from, until]`: the run rows overlapping it
/// are deleted and their parts outside it written back. Data rows stay.
async fn cut_runs(client: &ChClient, db: &str, level: u32, from: i64, until: i64) {
    // The builder writes run rows only on bucket ends, so a cut anywhere
    // else leaves coverage that no level row stands for.
    assert!(
        from.rem_euclid(i64::from(level) * 1000) == 0
            && until.rem_euclid(i64::from(level) * 1000) == 0,
        "a cut ends on bucket ends of the {level} s level: ({from}, {until}]"
    );
    let table = format!("{db}.metric_samples_{level}s");
    let mut stream = client
        .query_stream::<RunPair>(
            &format!(
                "SELECT t_last, t_end FROM {table} WHERE kind = 1 AND t_end > {from} AND t_last < {until}"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("read the run rows");
    let mut overlapping = Vec::new();
    while let Some(row) = stream.next().await {
        overlapping.push(row.expect("decode"));
    }
    exec(
        client,
        &format!(
            "ALTER TABLE {table} DELETE WHERE kind = 1 AND t_end > {from} AND t_last < {until} \
             SETTINGS mutations_sync = 2"
        ),
    )
    .await;
    for run in overlapping {
        for (lo, hi) in [
            (run.t_last, from.min(run.t_end)),
            (until.max(run.t_last), run.t_end),
        ] {
            if lo < hi {
                exec(
                    client,
                    &format!(
                        "INSERT INTO {table} (kind, org_id, fingerprint, t_end, t_last, built_at) \
                         VALUES (1, '', 0, {hi}, {lo}, 0)"
                    ),
                )
                .await;
            }
        }
    }
}

/// Corpus D's metric of series `s` (plan section 9).
const CORPUS_D_METRIC: &str =
    "multiIf(s < 100, 'c_normal', s < 120, 'c_fast', s < 140, 'c_stop', s < 160, 'c_sparse', 'g')";

/// Corpus D's series table, in the database: `s`, its metric, its labels
/// and its series ID (the scale corpus's ID formula).
fn corpus_d_series(db: &str) -> String {
    format!(
        "CREATE TABLE {db}.rd_series ENGINE = Memory AS \
         SELECT toUInt32(number) AS s, {CORPUS_D_METRIC} AS metric, \
                concat('{{\"s\":\"', toString(s), '\"}}') AS labels, \
                concat(metric, unhex('FF'), 's', unhex('FF'), toString(s), unhex('FF')) AS buf, \
                bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                      bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                             toUInt128('79228162514264337593543950335'))) AS fp \
         FROM numbers(260)"
    )
}

/// Corpus D's sample time, phase and jitter, as SQL over `s` and `i`
/// (plan section 9).
fn corpus_d_time(day0: i64) -> String {
    format!(
        "toInt64({day0}) + 15000 * i + (100 + (7919 * s) % 14800) + (toInt64((7 * s + 13 * i) % 201) - 100)"
    )
}

/// Corpus D's value of series `s` at sample `i`, as SQL (plan section 9).
const CORPUS_D_VALUE: &str = "multiIf(metric = 'c_fast', toFloat64(i % 2) + 1, \
     metric = 'g', sin(i / 50) * 100, \
     toFloat64(i % (500 + (37 * s) % 300)))";

/// Corpus D, day `day` (0 to 7) after `day0`, exactly as plan section 9
/// defines it: every sample of the day, the stopping counters cut at
/// `day0 + 7 d 18 h 7 min 30 s` and the sparse ones keeping
/// `(3 s + 7 i) mod 10 ≥ 3`. Sample `i` of a day starting at `i = 5760 d`
/// lands inside that day, its phase and jitter keeping it within its
/// scrape interval.
fn corpus_d_day(db: &str, day0: i64, day: i64) -> String {
    let per_day = DAY / SCRAPE;
    let stop = day0 + 7 * DAY + 18 * HOUR + 450_000;
    format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, t, v FROM ( \
           SELECT s, metric, fp, toInt64(n.number) AS i, {} AS t, {CORPUS_D_VALUE} AS v \
           FROM {db}.rd_series, numbers({}, {per_day}) AS n) \
         WHERE NOT (metric = 'c_stop' AND t > {stop}) \
           AND NOT (metric = 'c_sparse' AND (3 * s + 7 * i) % 10 < 3)",
        corpus_d_time(day0),
        day * per_day,
    )
}

/// Corpus D's series registrations: one per series and hour of `days`.
fn corpus_d_registrations(db: &str, from: i64, hours: i64) -> String {
    format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({from}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
         FROM {db}.rd_series, numbers({hours}) AS n"
    )
}

/// Corpus D's five metrics and the kind each one's bounds are read by.
const CORPUS_D_METRICS: [(&str, &str); 5] = [
    ("c_normal", "normal"),
    ("c_fast", "fast"),
    ("c_stop", "stop"),
    ("c_sparse", "sparse"),
    ("g", "gauge"),
];

/// One built database and its two engines.
struct Built {
    bootstrap: ChClient,
    admin: ChClient,
    ctx: RenderCtx,
    cache: Arc<LabelCache>,
    slot: Arc<LevelSlot>,
    /// The shared corpus this database belongs to, if leased.
    lease: Option<&'static Shared>,
}

impl Built {
    fn db(&self) -> &str {
        &self.ctx.db
    }

    async fn client(&self) -> ChClient {
        ChClient::new(test_config(self.db()))
            .await
            .expect("connect")
    }

    /// The engine with the levels (`routed`) or without.
    async fn engine(&self, routed: bool, comment: Option<&str>) -> MetricsEngine {
        let mut built_engine = MetricsEngine::new(
            self.client().await,
            Arc::clone(&self.cache),
            engine_config(self.db()),
        )
        .without_push();
        if routed {
            built_engine = built_engine.with_rollup_levels(Arc::clone(&self.slot));
        }
        if let Some(c) = comment {
            built_engine = built_engine.with_query_log_comment(c);
        }
        built_engine
    }

    /// Issue #579 part 4: the engine with the levels and the pushed nodes.
    async fn pushed_engine(&self, comment: Option<&str>) -> MetricsEngine {
        let mut built_engine = MetricsEngine::new(
            self.client().await,
            Arc::clone(&self.cache),
            engine_config(self.db()),
        )
        .with_rollup_levels(Arc::clone(&self.slot));
        if let Some(c) = comment {
            built_engine = built_engine.with_query_log_comment(c);
        }
        built_engine
    }

    async fn finish(self) {
        let Some(shared) = self.lease else {
            drop_database(&self.bootstrap, &self.ctx.db).await;
            return;
        };
        let mut state = shared.state.lock().await;
        let writes = writes_since(&self.admin, &self.ctx.db, state.since_us).await;
        assert!(
            writes.is_empty(),
            "a member of the shared corpus {} wrote to it:\n{}",
            self.ctx.db,
            writes.join("\n")
        );
        state.released += 1;
        if state.released == shared.members.len() {
            drop_database(&self.bootstrap, &self.ctx.db).await;
            *state = SharedState::EMPTY;
        }
    }
}

/// Creates `db` with `levels`, runs `land` in it and builds the first level
/// over `(lo, hi]` one hour at a time: the bootstrap and admin clients and
/// the database's context.
async fn first_only(
    db: &str,
    (levels, ranges): (&[u32], &[u32]),
    land: &[String],
    lo: i64,
    hi: i64,
) -> (ChClient, ChClient, RenderCtx) {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let ctx = RenderCtx {
        rollup_levels: levels.to_vec(),
        rollup_ranges: ranges.to_vec(),
        ..RenderCtx::for_tests(db, 30)
    };
    fresh(&bootstrap, &ctx).await;
    let admin = ChClient::new(test_config(db)).await.expect("connect");
    for sql in land {
        exec(&admin, sql).await;
    }
    build_first(&admin, &ctx, lo, hi, HOUR).await;
    (bootstrap, admin, ctx)
}

/// Creates `db` with `levels`, runs `land` in it, builds the first level
/// over `(lo, hi]` one hour at a time and every later level until idle,
/// and warms one label cache for `tenants` (the empty tenant always).
async fn build(
    db: &str,
    levels: (&[u32], &[u32]),
    land: &[String],
    lo: i64,
    hi: i64,
    tenants: &[Tenant],
) -> Built {
    let (bootstrap, admin, ctx) = first_only(db, levels, land, lo, hi).await;
    build_later_by_statement(&admin, &ctx).await;
    warm(bootstrap, admin, ctx, tenants).await
}

/// The label cache and the level slot over a database already built.
async fn warm(bootstrap: ChClient, admin: ChClient, ctx: RenderCtx, tenants: &[Tenant]) -> Built {
    let mut cfg = cache_config(&ctx.db);
    // Wide enough for S2's oldest 86400 s window, 13 days back.
    cfg.window_ms = 16 * DAY;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&ctx.db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    for tenant in tenants {
        cache
            .refresh_tenant(tenant)
            .await
            .expect("refresh the tenant");
    }
    assert!(cache.is_warm());
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &admin, &ctx.db, &ctx.dist_suffix, None)
        .await
        .expect("level discovery");
    Built {
        bootstrap,
        admin,
        ctx,
        cache,
        slot,
        lease: None,
    }
}

/// Corpus D's landing statements over days `days` after `day0`.
fn corpus_d_land(db: &str, day0: i64, days: std::ops::Range<i64>) -> Vec<String> {
    let mut land = vec![corpus_d_series(db)];
    land.push(corpus_d_registrations(
        db,
        day0 + days.start * DAY,
        (days.end - days.start) * 24,
    ));
    for day in days {
        land.push(corpus_d_day(db, day0, day));
    }
    land
}

/// Corpus D over days `days` after `day0`, built at `levels`.
async fn corpus_d(
    db: &str,
    levels: (&[u32], &[u32]),
    day0: i64,
    days: std::ops::Range<i64>,
) -> Built {
    let land = corpus_d_land(db, day0, days.clone());
    build(
        db,
        levels,
        &land,
        day0 + days.start * DAY,
        day0 + days.end * DAY,
        &[],
    )
    .await
}

// ------------------------------------------------------ shared corpora

/// A corpus only its `members` read: built once per test process by the
/// first member to lease it, dropped when every member has finished.
struct Shared {
    db: pulsus_testkit::TestDb,
    corpus: Corpus,
    members: &'static [&'static str],
    state: tokio::sync::Mutex<SharedState>,
}

struct SharedState {
    /// The database's context and its anchor.
    built: Option<(RenderCtx, i64)>,
    released: usize,
    /// The server's clock, in µs, when the build finished.
    since_us: i64,
}

impl SharedState {
    const EMPTY: Self = Self {
        built: None,
        released: 0,
        since_us: 0,
    };
}

enum Corpus {
    /// `corpus_d` at these levels over these days, `day0 = today() − 8 d`.
    LevelBuilt((&'static [u32], &'static [u32]), std::ops::Range<i64>),
    /// `corpus_p(db, p_end())`.
    Panel,
    /// `corpus_p2(db, p_end())`.
    P2,
    /// `corpus_h(db, p_end())` (issue #810).
    Histograms,
    /// `windows_corpus` to `today()`, its peak 26 hours before (issue #1171).
    Windows,
}

impl Corpus {
    /// The corpus built into `db`, and its anchor.
    async fn build(&self, db: &str) -> (Built, i64) {
        match self {
            Corpus::LevelBuilt(levels, days) => {
                let day0 = today() - 8 * DAY;
                (corpus_d(db, *levels, day0, days.clone()).await, day0)
            }
            Corpus::Panel => {
                let end = p_end();
                (corpus_p(db, end).await, end)
            }
            Corpus::P2 => {
                let end = p_end();
                (corpus_p2(db, end).await, end)
            }
            Corpus::Histograms => {
                let end = p_end();
                (corpus_h(db, end).await, end)
            }
            Corpus::Windows => {
                let end = today();
                (windows_corpus(db, end, end - PEAK_BEFORE).await, end)
            }
        }
    }
}

impl Shared {
    const fn new(
        db: pulsus_testkit::TestDb,
        corpus: Corpus,
        members: &'static [&'static str],
    ) -> Self {
        Self {
            db,
            corpus,
            members,
            state: tokio::sync::Mutex::const_new(SharedState::EMPTY),
        }
    }

    /// The corpus for member `test`, built by the first member to ask, and
    /// its anchor. Under the process-per-test harness each member builds a
    /// private database instead.
    async fn lease(&'static self, test: &str) -> (Built, i64) {
        let position = self
            .members
            .iter()
            .position(|m| *m == test)
            .unwrap_or_else(|| panic!("{test} is not a member of {}", self.db.name()));
        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test") {
            let db = format!("{}_{position}", self.db.name());
            println!("{test}: private database {db}");
            return self.corpus.build(&db).await;
        }
        let (ctx, anchor) = {
            let mut state = self.state.lock().await;
            if state.built.is_none() {
                let (built, anchor) = self.corpus.build(self.db.name()).await;
                state.since_us = server_now_us(&built.admin).await;
                state.released = 0;
                state.built = Some((built.ctx.clone(), anchor));
            }
            state.built.clone().expect("built above")
        };
        let bootstrap = ChClient::new(test_config("default"))
            .await
            .expect("connect (bootstrap)");
        let admin = ChClient::new(test_config(&ctx.db)).await.expect("connect");
        let mut built = warm(bootstrap, admin, ctx, &[]).await;
        built.lease = Some(self);
        (built, anchor)
    }
}

static D5_8: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_d5_8"),
    Corpus::LevelBuilt(FIVE, 0..8),
    &[
        "each_served_function_is_within_its_distance_at_60s",
        "each_served_function_is_within_its_distance_at_720s",
        "each_served_function_is_within_its_distance_at_7200s",
        "each_served_function_is_within_its_distance_at_86400s",
        "a_week_reads_two_hour_rows",
        "a_raw_only_query_keeps_its_grid",
        "a_pushed_aggregate_beside_a_routed_selector",
        "a_cold_cache_routed_read_answers_as_the_warm_one",
    ],
);
static D60_8: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_d60_8"),
    Corpus::LevelBuilt(DEFAULTS, 0..8),
    &[
        "a_week_and_three_hours_fill_from_their_levels",
        "a_rounded_range_is_within_its_distance",
    ],
);
static D60_2: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_d60_2"),
    Corpus::LevelBuilt(DEFAULTS, 6..8),
    &[
        "a_range_below_the_first_level_reads_raw",
        "queries_off_the_lattice_keep_the_request_grid",
        "a_query_that_reads_the_step_time_keeps_its_steps",
        "explain_only_lists_the_level_read_and_its_routing",
    ],
);
static PANEL_DATA: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p"),
    Corpus::Panel,
    &[
        "pushdown_on_the_request_grid_and_when_filled",
        "a_level_rate_aggregate_answers_as_in_process",
        "a_shifted_selector_answers_as_in_process",
        "the_panel_sends_groups_not_level_rows",
        "a_vector_match_under_an_aggregate_answers_as_in_process",
        "t_p7a_l4_a_level_answers_each_function_as_in_process",
        "unpushed_shapes_take_todays_route",
        "a_filled_request_pushes_both_reads",
        "a_panel_at_a_level_is_one_statement",
        "an_in_process_routed_selector_is_one_statement",
        "a_node_the_cache_cannot_list_is_one_statement",
        "a_listed_and_an_unlisted_side_are_one_statement",
    ],
);
static HISTOGRAM_DATA: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_h810"),
    Corpus::Histograms,
    &[
        "a_query_over_native_histograms_reads_raw",
        "the_histogram_count_spans_the_query",
        "a_pushed_node_over_histograms_reads_raw",
        "a_shifted_window_counts_its_own_histograms",
        "a_raw_tail_answers_its_tail",
        "a_count_past_the_text_cap_drops_other_lists",
        "a_kept_node_is_read_again_raw",
        "a_kept_node_is_read_again_over_its_tail",
        "a_kept_node_is_refused_as_before",
        "an_unrouted_join_over_histograms_falls_back",
        "a_mixed_join_falls_back_on_its_raw_side",
        "t8_j_a_mixed_node_at_fixed_caps",
        "a_level_node_is_read_again_on_another_selectors_histograms",
        "a_mixed_node_is_read_again_one_statement_a_side",
        "a_raw_only_node_stays_pushed_in_a_raw_query",
    ],
);
static P2: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p2"),
    Corpus::P2,
    &[
        "a_coarse_level_aggregate_answers_as_in_process",
        "a_week_reads_the_two_hour_level_pushed",
        "a_pushed_node_reads_no_more_than_in_process",
        "a_side_the_cache_cannot_answer_keeps_its_series_statement",
        "an_empty_cold_side_is_charged_nothing",
        "the_lag_guard_reaches_every_statement",
        "a_statement_with_its_series_beside_is_pushed_at_any_cap",
    ],
);

static WINDOW_DATA: Shared = Shared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_windows"),
    Corpus::Windows,
    &[
        "a_peak_over_days_is_not_flattened",
        "a_window_gives_what_it_gave",
        "beside_a_window",
        "one_limit_for_all_charts",
    ],
);

/// The groups, by their statics' names.
fn groups() -> [(&'static str, &'static Shared); 7] {
    [
        ("D5_8", &D5_8),
        ("D60_8", &D60_8),
        ("D60_2", &D60_2),
        ("PANEL_DATA", &PANEL_DATA),
        ("P2", &P2),
        ("HISTOGRAM_DATA", &HISTOGRAM_DATA),
        ("WINDOW_DATA", &WINDOW_DATA),
    ]
}

/// The server's clock, in µs.
async fn server_now_us(client: &ChClient) -> i64 {
    ints(client, "SELECT toUnixTimestamp64Micro(now64(6)) AS v").await[0]
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LoggedWrite {
    kind: String,
    query_kind: String,
    query: String,
}

/// Every statement other than a `Select` that touched `db` after
/// `since_us` on the server's clock, each of its query-log rows, start
/// rows included, once the log has every one of them that has started.
async fn writes_since(admin: &ChClient, db: &str, since_us: i64) -> Vec<String> {
    let cutoff_us = server_now_us(admin).await;
    let filter = format!(
        "has(databases, '{db}') AND query_kind != 'Select' \
         AND client_name != 'refreshable materialized view' \
         AND toUnixTimestamp64Micro(query_start_time_microseconds) > {since_us} \
         AND toUnixTimestamp64Micro(query_start_time_microseconds) <= {cutoff_us}"
    );
    settle_query_log(&[admin], &filter, 0).await;
    let sql = format!(
        "SELECT DISTINCT toString(type) AS kind, toString(query_kind) AS query_kind, query \
         FROM system.query_log \
         WHERE {filter} AND query_kind != 'Select' AND query NOT LIKE '%system.query_log%'"
    );
    let mut stream = admin
        .query_stream::<LoggedWrite>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.push(format!("{} {}: {}", row.kind, row.query_kind, row.query));
    }
    out
}

// ------------------------------------------------------------- reading

/// One route's answer and its explain trace.
struct Answer {
    result: QueryResult,
    explain: PlanExplain,
    /// Issue #967: the answer's annotations, empty where none was kept.
    annotations: pulsus_promql::Annotations,
}

impl Answer {
    /// `(stage, note)` of every stage named `name`.
    fn stages(&self, name: &str) -> Vec<String> {
        self.explain
            .stages
            .iter()
            .filter(|s| s.name == name)
            .map(|s| s.note.clone().unwrap_or_default())
            .collect()
    }

    /// Issue #579 part 4: the statements of the pushed nodes, without the
    /// declines that share their stage name.
    fn pushed(&self) -> Vec<&str> {
        self.explain
            .stages
            .iter()
            .filter(|s| s.name == "pushed_aggregate" && !s.sql.starts_with("declined:"))
            // Issue #989 step P9: a node pushed again raw is not a first push.
            .filter(|s| !s.note.as_ref().is_some_and(|note| note.ends_with(P9_NOTE)))
            .map(|s| s.sql.as_str())
            .collect()
    }

    /// Issue #579 part 4: every `declined: …` the pushed nodes report.
    fn declines(&self) -> Vec<&str> {
        self.explain
            .stages
            .iter()
            .filter(|s| s.name == "pushed_aggregate" && s.sql.starts_with("declined:"))
            .map(|s| s.sql.as_str())
            .collect()
    }

    /// Every series' points, by labels then time.
    fn points(&self) -> BTreeMap<(String, i64), f64> {
        let mut out = BTreeMap::new();
        match &self.result {
            QueryResult::Matrix(series_list) => {
                for series in series_list {
                    let mut labels = series.labels.clone();
                    labels.sort();
                    let key = format!("{labels:?}");
                    for (time, value) in &series.points {
                        out.insert((key.clone(), *time), *value);
                    }
                }
            }
            QueryResult::Vector(samples) => {
                for series in samples {
                    let mut labels = series.labels.clone();
                    labels.sort();
                    out.insert((format!("{labels:?}"), 0), series.value);
                }
            }
            other => panic!("unexpected result shape: {other:?}"),
        }
        out
    }

    /// Every series' points, floats as their bits and histograms by their
    /// `Debug` text, by labels then time.
    fn cells(&self) -> BTreeMap<(String, i64), String> {
        fn key(labels: &[(String, String)]) -> String {
            let mut sorted_labels = labels.to_vec();
            sorted_labels.sort();
            format!("{sorted_labels:?}")
        }
        let mut out = BTreeMap::new();
        match &self.result {
            QueryResult::Matrix(series_list) => {
                for series in series_list {
                    for (time, value) in &series.points {
                        out.insert(
                            (key(&series.labels), *time),
                            format!("{:016x}", value.to_bits()),
                        );
                    }
                }
            }
            QueryResult::MatrixHist(series_list) => {
                for series in series_list {
                    for (time, value) in &series.points {
                        let text = match value {
                            HistOrFloat::Float(f) => format!("{:016x}", f.to_bits()),
                            HistOrFloat::Hist(h) => format!("{h:?}"),
                        };
                        out.insert((key(&series.labels), *time), text);
                    }
                }
            }
            other => panic!("unexpected result shape: {other:?}"),
        }
        out
    }
}

async fn ask(
    engine: &MetricsEngine,
    tenant: &Tenant,
    query: &str,
    params: &MetricQueryParams,
) -> Answer {
    let expr = parse(query).expect("parse");
    let (result, annotations, explain) = engine
        .query_explained(tenant, &expr, params)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    Answer {
        result,
        explain,
        annotations,
    }
}

fn range(start: i64, end: i64, step: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: start,
        end_ms: end,
        step_ms: step,
        peer_view: None,
    }
}

/// The distance of plan section 9 between a routed answer `answered` and the
/// routing-off answer `expected`, one per series and step present on either.
fn distances(
    answered: &BTreeMap<(String, i64), f64>,
    expected: &BTreeMap<(String, i64), f64>,
) -> Vec<f64> {
    let keys: std::collections::BTreeSet<&(String, i64)> =
        answered.keys().chain(expected.keys()).collect();
    keys.into_iter()
        .filter_map(|key| d_of(answered.get(key), expected.get(key)))
        .collect()
}

/// Plan section 9's `d` of one series and step: 0 when both are NaN, 1
/// when only one is (plan r9 section 5).
fn d_of(answered: Option<&f64>, expected: Option<&f64>) -> Option<f64> {
    match (answered, expected) {
        (Some(x), Some(y)) if x.is_nan() && y.is_nan() => Some(0.0),
        (Some(x), Some(y)) if x.is_nan() || y.is_nan() => Some(1.0),
        (Some(x), Some(y)) if *y == 0.0 => Some(x.abs()),
        (Some(x), Some(y)) => Some((x - y).abs() / y.abs()),
        (Some(_), None) | (None, Some(_)) => Some(1.0),
        (None, None) => None,
    }
}

/// Nearest-rank p99 and the maximum.
fn p99_max(distances: &[f64]) -> (f64, f64) {
    let mut sorted = distances.to_vec();
    sorted.sort_by(f64::total_cmp);
    let count = sorted.len();
    let rank = ((0.99 * count as f64).ceil() as usize).max(1) - 1;
    (sorted[rank], sorted[count - 1])
}

/// `true` when both answers are equal as bits, presence included.
fn bit_equal(
    answered: &BTreeMap<(String, i64), f64>,
    expected: &BTreeMap<(String, i64), f64>,
) -> bool {
    answered.len() == expected.len()
        && answered
            .iter()
            .zip(expected)
            .all(|((ka, va), (kb, vb))| ka == kb && va.to_bits() == vb.to_bits())
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ReadRowsRow {
    log_comment: String,
    rows: u64,
}

/// `read_rows` per `log_comment`, for the comments `prefix` starts, once
/// every statement under them has finished in the log.
async fn read_rows(admin: &ChClient, prefix: &str) -> BTreeMap<String, u64> {
    settle_query_log(&[admin], &format!("startsWith(log_comment, '{prefix}')"), 1).await;
    let mut stream = admin
        .query_stream::<ReadRowsRow>(
            &format!(
                "SELECT log_comment, toUInt64(sum(read_rows)) AS rows FROM system.query_log \
                 WHERE type = 'QueryFinish' AND startsWith(log_comment, '{prefix}') \
                 GROUP BY log_comment"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut out = BTreeMap::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.insert(row.log_comment, row.rows);
    }
    out
}

// --------------------------------------------------------------- cases

/// The bound of plan section 9 for `function` on `kind` at the level of
/// `secs` (5 s, 60 s, 720 s, 7200 s, 86400 s); `None` for bit-equal. At
/// 5 s, on corpus E, a bucket holds one sample: 1e-12 for every function
/// that is not bit-equal.
fn bound(function: &str, kind: &str, secs: i64) -> Option<f64> {
    if secs == 5 {
        return match (function, kind) {
            ("rate" | "increase" | "sum_over_time", _) | ("avg_over_time", "gauge") => Some(1e-12),
            _ => None,
        };
    }
    let li = match secs {
        60 => 0,
        720 => 1,
        7200 => 2,
        _ => 3,
    };
    let row: [f64; 4] = match (function, kind) {
        ("rate" | "increase", "normal") => [0.0218, 0.00828, 0.000826, 0.0000684],
        ("rate" | "increase", "fast") => [0.2, 0.00826, 0.000822, 0.0000686],
        ("rate" | "increase", "stop") => [0.0218, 0.141, 1.0, 1.0],
        ("rate" | "increase", "sparse") => [0.42, 0.049, 0.00494, 0.000368],
        ("sum_over_time", _) => [1e-12; 4],
        ("avg_over_time", "gauge") => [0.0057, 0.0214, 0.0214, 0.0214],
        _ => return None,
    };
    Some(row[li])
}

/// One query sent with routing on and off, concurrently, each with its
/// own query-log comment, both on the request's grid.
async fn both(
    built: &Built,
    query: &str,
    params: &MetricQueryParams,
    comments: Option<(&str, &str)>,
) -> (Answer, Answer) {
    let routed = built.engine(true, comments.map(|c| c.0)).await;
    let raw = built.engine(false, comments.map(|c| c.1)).await;
    let tenant = no_tenant();
    futures::join!(
        ask(&routed, &tenant, query, params),
        ask(&raw, &tenant, query, params)
    )
}

/// One level's column of B2: per function and range, the query over
/// `(start, end]` with routing on and off; the points at or after
/// `from` are compared.
struct Column<'a> {
    built: &'a Built,
    secs: i64,
    start: i64,
    end: i64,
    from: i64,
    run: &'a str,
}

/// B2's query pairs in flight at once: half the 16 cores of the database
/// machine the suite runs on, each pair two statements.
const B2_PAIRS: usize = 8;

/// B2's pairs in flight across every level test in this process: the
/// level tests run side by side, and 8 pairs each overran the CI runner's
/// 4 cores, so the client stopped reading a body for the server's 30 s.
static B2_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(B2_PAIRS);

/// Runs one B2 column, pushing its failures, its report lines and its
/// query-log comments.
async fn b2_column(
    column: Column<'_>,
    failures: &mut Vec<String>,
    report: &mut Vec<String>,
    comments: &mut Vec<(String, i64, String, String)>,
) {
    let secs = column.secs;
    let params = range(column.start, column.end, secs * 1000);
    // (function, kind, query)
    let mut queries: Vec<(&str, &str, String)> = Vec::new();
    for (metric, kind) in CORPUS_D_METRICS {
        if kind != "gauge" {
            for function in ["rate", "increase"] {
                queries.push((
                    function,
                    kind,
                    format!("{function}({metric}[{}s])", 5 * secs),
                ));
            }
        }
        for function in [
            "max_over_time",
            "min_over_time",
            "sum_over_time",
            "last_over_time",
            "present_over_time",
            "absent_over_time",
        ] {
            for range_secs in [secs, 5 * secs] {
                queries.push((
                    function,
                    kind,
                    format!("{function}({metric}[{range_secs}s])"),
                ));
            }
        }
        if kind == "gauge" {
            for range_secs in [secs, 5 * secs] {
                queries.push((
                    "avg_over_time",
                    kind,
                    format!("avg_over_time({metric}[{range_secs}s])"),
                ));
            }
        }
    }
    let kept = |points: BTreeMap<(String, i64), f64>| -> BTreeMap<(String, i64), f64> {
        points
            .into_iter()
            .filter(|((_, t), _)| *t >= column.from)
            .collect()
    };
    let numbered: Vec<(usize, &String)> = queries
        .iter()
        .map(|(.., query)| query)
        .enumerate()
        .collect();
    let answers = side_by_side(&numbered, B2_PAIRS, async |(number, query)| {
        let on_c = format!("{}_{secs}_{number}_on", column.run);
        let off_c = format!("{}_{secs}_{number}_off", column.run);
        let _slot = B2_SLOTS
            .acquire()
            .await
            .expect("the semaphore is never closed");
        let ab = both(column.built, query, &params, Some((&on_c, &off_c))).await;
        (on_c, off_c, ab)
    })
    .await;
    assert_eq!(answers.len(), queries.len(), "one answer pair a query");
    for ((function, kind, query), (on_c, off_c, (routed_answer, raw_answer))) in
        queries.iter().zip(answers)
    {
        comments.push((query.clone(), secs, on_c, off_c));
        let route = routed_answer.stages("rollup_route");
        let table = format!("metric_samples_{secs}s,");
        if !route.iter().any(|n| n.starts_with(&table)) || !routed_answer.explain.rollup {
            failures.push(format!(
                "{query} at {secs}s: not served from {table} (route {route:?}, rollup {})",
                routed_answer.explain.rollup
            ));
            continue;
        }
        let (pa, pb) = (kept(routed_answer.points()), kept(raw_answer.points()));
        let apart = distances(&pa, &pb);
        if apart.is_empty() {
            report.push(format!(
                "{function:<18} {query:<40} {secs:>6}s (no points on either route)"
            ));
            continue;
        }
        let (p99, max) = p99_max(&apart);
        report.push(format!(
            "{function:<18} {query:<40} {secs:>6}s {kind:<7} n {:>7} p99 {p99:.6e} max {max:.6e}",
            apart.len()
        ));
        match bound(function, kind, secs) {
            Some(limit) if p99 > limit => failures.push(format!(
                "{query} at {secs}s, {kind}: p99 {p99:e} above the bound {limit:e}"
            )),
            Some(_) => {}
            None if !matches!(
                *function,
                "rate" | "increase" | "avg_over_time" | "sum_over_time"
            ) && !bit_equal(&pa, &pb) =>
            {
                failures.push(format!("{query} at {secs}s: not bit-equal"))
            }
            None => {}
        }
    }
}

/// Corpus E (issue #18 follow-up): corpus D's formulas at a 5 s scrape,
/// over the 2 hours ending at `end`, the phase `100 + (7919 s) mod 4800`
/// and `c_stop` stopping 1 h 30 min 7.5 s after the start.
fn corpus_e(db: &str, end: i64) -> Vec<String> {
    let start = end - 2 * HOUR;
    let stop = start + HOUR + 30 * MIN + 7_500;
    vec![
        corpus_d_series(db),
        corpus_d_registrations(db, start, 2),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, t, v FROM ( \
               SELECT s, metric, fp, toInt64(n.number) AS i, \
                      toInt64({start}) + 5000 * i + (100 + (7919 * s) % 4800) + (toInt64((7 * s + 13 * i) % 201) - 100) AS t, \
                      {CORPUS_D_VALUE} AS v \
               FROM {db}.rd_series, numbers({}) AS n) \
             WHERE NOT (metric = 'c_stop' AND t > {stop}) \
               AND NOT (metric = 'c_sparse' AND (3 * s + 7 * i) % 10 < 3)",
            2 * HOUR / 5_000
        ),
    ]
}

/// **B2 (issue #18 part B; follow-up): each served function is within its
/// distance from raw.** Corpus D at every level; per level `res`, a query
/// range inside that level's band: `rate` and `increase` over `5 × res` on
/// each counter metric, `avg_over_time` on the gauges, every other served
/// function on every metric; each sent with routing on and off, compared
/// at the steps from `day0 + 5 res`. The 5 s column runs on corpus E,
/// over 30 minutes. The routed explain names the level and reads
/// `exactness` `"rollup"`; each function is within the bound of plan
/// section 9 (bit-equal where it says so). One test per level, so the
/// levels run side by side and a failure names its level.
///
/// Runs one level's column on `built` over `(start, end]`, comparing the
/// steps from `from`; prints the report and each query's rows read, drops
/// or releases the corpus, and asserts the column's failures.
async fn b2_level(built: Built, secs: i64, start: i64, end: i64, from: i64) {
    let mut failures = Vec::new();
    let mut report = Vec::new();
    let mut comments = Vec::new();
    // Each run's statements carry their own comment, so the query log's
    // rows of an earlier run, or of another level's test running beside
    // this one on the same corpus, are not summed into this one's.
    let run = format!("b2_{}_{secs}_{}", built.db(), now_ms());
    b2_column(
        Column {
            built: &built,
            secs,
            start,
            end,
            from,
            run: &run,
        },
        &mut failures,
        &mut report,
        &mut comments,
    )
    .await;
    let rows = read_rows(&built.admin, &format!("{run}_")).await;
    for (query, secs, on_c, off_c) in &comments {
        report.push(format!(
            "read_rows {query:<40} {secs:>6}s routed {:>10} raw {:>10}",
            rows.get(on_c).copied().unwrap_or(0),
            rows.get(off_c).copied().unwrap_or(0)
        ));
    }
    for line in &report {
        println!("{line}");
    }
    built.finish().await;
    assert!(
        failures.is_empty(),
        "B2 failures at {secs}s:\n{}",
        failures.join("\n")
    );
}

/// B2's column on corpus D5_8 at level `secs`, over the range inside its
/// band that ends at `day0 + 8 d`.
async fn b2_d5_8(built: Built, day0: i64, secs: i64) {
    let end = day0 + 8 * DAY;
    let span = match secs {
        60 => DAY - HOUR,
        720 => 3 * DAY,
        7200 => 8 * DAY,
        _ => band(secs),
    };
    b2_level(built, secs, end - span, end, day0 + 5 * secs * 1000).await;
}

/// B2 at 5 s: corpus E over the 2 hours ending at D5_8's end,
/// `today() = day0 + 8 d`, compared over the last 30 minutes.
#[tokio::test(flavor = "multi_thread")]
async fn each_served_function_is_within_its_distance_at_5s() {
    skip_unless_live!();
    let end = today();
    let e_land = corpus_e(DB_B2E.name(), end);
    let built_e = build(DB_B2E.name(), FIVE, &e_land, end - 2 * HOUR, end, &[]).await;
    b2_level(built_e, 5, end - 30 * MIN, end, end - 30 * MIN).await;
}

/// B2 at 60 s, on corpus D5_8.
#[tokio::test(flavor = "multi_thread")]
async fn each_served_function_is_within_its_distance_at_60s() {
    skip_unless_live!();
    let (built, day0) = D5_8
        .lease("each_served_function_is_within_its_distance_at_60s")
        .await;
    let levels = built.slot.get().expect("the levels are read");
    assert_eq!(levels.levels.len(), 5, "{levels:?}");
    b2_d5_8(built, day0, 60).await;
}

/// B2 at 720 s, on corpus D5_8.
#[tokio::test(flavor = "multi_thread")]
async fn each_served_function_is_within_its_distance_at_720s() {
    skip_unless_live!();
    let (built, day0) = D5_8
        .lease("each_served_function_is_within_its_distance_at_720s")
        .await;
    let levels = built.slot.get().expect("the levels are read");
    assert_eq!(levels.levels.len(), 5, "{levels:?}");
    b2_d5_8(built, day0, 720).await;
}

/// B2 at 7200 s, on corpus D5_8.
#[tokio::test(flavor = "multi_thread")]
async fn each_served_function_is_within_its_distance_at_7200s() {
    skip_unless_live!();
    let (built, day0) = D5_8
        .lease("each_served_function_is_within_its_distance_at_7200s")
        .await;
    let levels = built.slot.get().expect("the levels are read");
    assert_eq!(levels.levels.len(), 5, "{levels:?}");
    b2_d5_8(built, day0, 7200).await;
}

/// B2 at 86400 s, on corpus D5_8.
#[tokio::test(flavor = "multi_thread")]
async fn each_served_function_is_within_its_distance_at_86400s() {
    skip_unless_live!();
    let (built, day0) = D5_8
        .lease("each_served_function_is_within_its_distance_at_86400s")
        .await;
    let levels = built.slot.get().expect("the levels are read");
    assert_eq!(levels.levels.len(), 5, "{levels:?}");
    b2_d5_8(built, day0, 86400).await;
}

/// **B1f, live half (issue #18 part B): the unrouted classes read raw.**
/// A selector with no name, each `__name__` matcher form beside the name,
/// and one under `histogram_count`: no `rollup_route` stage and bit-equal
/// to routing off. A selector the cache cannot answer (`SqlFallback`) is
/// routed and answers as the warm cache's route does (issue #18
/// follow-up). A metric with one float and one native-histogram series
/// reads its float series from a level (`exactness` `"rollup"`) and its
/// histogram series bit-equal to routing off; a histogram-only metric is
/// routed but `"raw-exact"`.
#[tokio::test(flavor = "multi_thread")]
async fn the_unrouted_classes_read_raw() {
    skip_unless_live!();
    let db = DB_B1F.name();
    let end = (now_ms() / HOUR) * HOUR - HOUR;
    let lo = end - 13 * HOUR;
    let mixed_hist = "toUInt128('24000000000000000000000000000000000102')";
    let mut land = Vec::new();
    // `rollup_f`: four counters; `rollup_mixed`: one float counter and one
    // native-histogram series; `rollup_hist`: one native-histogram series.
    for (name, fp, labels) in [
        (
            "rollup_f",
            "toUInt128('24000000000000000000000000000000000001')",
            r#"{"job":"f","s":"1"}"#,
        ),
        (
            "rollup_f",
            "toUInt128('24000000000000000000000000000000000002')",
            r#"{"job":"f","s":"2"}"#,
        ),
        (
            "rollup_f",
            "toUInt128('24000000000000000000000000000000000003')",
            r#"{"job":"f","s":"3"}"#,
        ),
        (
            "rollup_f",
            "toUInt128('24000000000000000000000000000000000004')",
            r#"{"job":"f","s":"4"}"#,
        ),
        (
            "rollup_mixed",
            "toUInt128('24000000000000000000000000000000000101')",
            r#"{"s":"float"}"#,
        ),
        ("rollup_mixed", mixed_hist, r#"{"s":"hist"}"#),
        (
            "rollup_hist",
            "toUInt128('24000000000000000000000000000000000201')",
            r#"{"s":"hist"}"#,
        ),
    ] {
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{name}', {fp}, \
                    toInt64({lo}) + toInt64(number) * {HOUR} + 1000, '{labels}', 0 FROM numbers(14)"
        ));
        if !labels.contains("hist") {
            land.push(format!(
                "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{name}', {fp}, \
                        toInt64({lo}) + toInt64(number) * {SCRAPE} + 3000, \
                        toFloat64(number % 400) * 7 + toFloat64(cityHash64(number, {fp}) % 5) \
                 FROM numbers(1, {})",
                13 * HOUR / SCRAPE - 1
            ));
        } else {
            land.push(format!(
                "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                       count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                       neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
                 SELECT '', {fp}, toInt64({lo}) + toInt64(number) * {SCRAPE} + 4000, 0, 0., 0, 4 + number, \
                        5. + toFloat64(number), [0], [3], [1, 1, -1], [], [], [], [] \
                 FROM numbers(1, {})",
                13 * HOUR / SCRAPE - 1
            ));
        }
    }
    let built = build(db, FIVE, &land, lo, end, &[]).await;
    let params = range(end - 6 * HOUR, end, 12 * MIN);
    let routed = built.engine(true, None).await;
    let raw = built.engine(false, None).await;

    for query in [
        r#"rate({job="f"}[1h])"#,
        r#"rate({__name__="rollup_f",__name__=~"rollup_f.*"}[1h])"#,
        r#"rate({__name__="rollup_f",__name__!~"x"}[1h])"#,
        r#"rate({__name__="rollup_f",__name__!="x"}[1h])"#,
        r#"rate({__name__="rollup_f",__name__="rollup_f"}[1h])"#,
        "histogram_count(rate(rollup_mixed[1h]))",
    ] {
        let routed_answer = ask(&routed, &no_tenant(), query, &params).await;
        let raw_answer = ask(&raw, &no_tenant(), query, &params).await;
        assert!(
            routed_answer.stages("rollup_route").is_empty(),
            "{query}: routed"
        );
        assert_eq!(
            canonical(&routed_answer.result),
            canonical(&raw_answer.result),
            "{query}"
        );
        assert!(
            !canonical(&raw_answer.result).is_empty(),
            "{query}: an empty answer proves nothing"
        );
    }

    // The cache cannot answer: a cold cache resolves by SQL.
    let cold = Arc::new(LabelCache::new(built.client().await, cache_config(db)));
    let cold_routed =
        MetricsEngine::new(built.client().await, Arc::clone(&cold), engine_config(db))
            .without_push()
            .with_rollup_levels(Arc::clone(&built.slot));
    let cold_raw = MetricsEngine::new(built.client().await, cold, engine_config(db)).without_push();
    let routed_answer = ask(&cold_routed, &no_tenant(), "rate(rollup_f[1h])", &params).await;
    let warm = ask(&routed, &no_tenant(), "rate(rollup_f[1h])", &params).await;
    let raw_answer = ask(&cold_raw, &no_tenant(), "rate(rollup_f[1h])", &params).await;
    assert!(
        !routed_answer.stages("rollup_route").is_empty(),
        "SqlFallback: routed"
    );
    assert!(
        !canonical(&raw_answer.result).is_empty(),
        "SqlFallback: an answer"
    );
    assert_eq!(
        canonical(&routed_answer.result),
        canonical(&warm.result),
        "SqlFallback: the warm cache's route"
    );

    // The mixed metric (issue #810, D9): a routed selector meets a
    // native-histogram sample, so the whole query is read raw.
    let routed_answer = ask(&routed, &no_tenant(), "rate(rollup_mixed[1h])", &params).await;
    let raw_answer = ask(&raw, &no_tenant(), "rate(rollup_mixed[1h])", &params).await;
    assert!(
        !routed_answer.explain.rollup,
        "the mixed metric is read raw"
    );
    assert!(
        routed_answer
            .stages("rollup_piece")
            .iter()
            .any(|n| n.starts_with("native histograms: read raw")),
        "{:?}",
        routed_answer.stages("rollup_piece")
    );
    assert!(!canonical(&raw_answer.result).is_empty());
    assert_eq!(
        canonical(&routed_answer.result),
        canonical(&raw_answer.result),
        "the whole answer"
    );

    // The histogram-only metric: routed, served by nothing.
    let routed_answer = ask(&routed, &no_tenant(), "rate(rollup_hist[1h])", &params).await;
    let raw_answer = ask(&raw, &no_tenant(), "rate(rollup_hist[1h])", &params).await;
    assert!(
        !routed_answer.stages("rollup_route").is_empty(),
        "the histogram-only metric is routed"
    );
    assert!(
        !routed_answer.explain.rollup,
        "nothing was served from a level: raw-exact"
    );
    assert_eq!(
        canonical(&routed_answer.result),
        canonical(&raw_answer.result)
    );

    // T11 (issue #810, D9): a pushed node over the mixed metric is its own
    // statement, which reads no level, then one statement read raw.
    let comment = format!("{db}_t11_{}", now_ms());
    let pushed = MetricsEngine::new(
        built.client().await,
        Arc::clone(&built.cache),
        engine_config(db),
    )
    .with_rollup_levels(Arc::clone(&built.slot))
    .with_query_log_comment(&comment);
    let query = "sum by (s) (rate(rollup_mixed[1h]))";
    let answer = ask(&pushed, &no_tenant(), query, &params).await;
    let raw_answer = ask(&raw, &no_tenant(), query, &params).await;
    let sent = logged(&built.admin, &comment).await;
    let tables: Vec<&Vec<String>> = sent.iter().map(|r| &r.tables).collect();
    assert_eq!(sent.len(), 2, "T11: statements {tables:?}");
    assert!(
        sent[1].tables.contains(&format!("{db}.metric_samples"))
            && sent[1]
                .tables
                .contains(&format!("{db}.metric_hist_samples")),
        "T11: the second reads raw: {tables:?}"
    );
    assert!(!vector_or_matrix(&raw_answer).is_empty(), "T11: an answer");
    assert_eq!(
        vector_or_matrix(&answer),
        vector_or_matrix(&raw_answer),
        "T11: as raw"
    );
    built.finish().await;
}

/// **B7 (issue #18 part B): a level added later is used.** A database
/// built with the levels 60, 300, 7200 and 86400 and the ranges 60, 3600,
/// 86400 and 7776000: `max_over_time` over 5 m on a 6-hour range reads
/// `metric_samples_300s`.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_added_later_is_used() {
    skip_unless_live!();
    let day0 = today() - 8 * DAY;
    let end = day0 + 8 * DAY;
    let built = corpus_d(
        DB_B7.name(),
        (&[60, 300, 7200, 86400], &[60, 3600, 86400, 7776000]),
        day0,
        7..8,
    )
    .await;
    let params = range(end - 6 * HOUR, end, 5 * MIN);
    let query = "max_over_time(c_normal[5m])";
    let routed_answer = ask(
        &built.engine(true, None).await,
        &no_tenant(),
        query,
        &params,
    )
    .await;
    let raw_answer = ask(
        &built.engine(false, None).await,
        &no_tenant(),
        query,
        &params,
    )
    .await;
    assert!(
        routed_answer
            .stages("rollup_route")
            .iter()
            .any(|n| n.starts_with("metric_samples_300s,")),
        "{:?}",
        routed_answer.stages("rollup_route")
    );
    assert!(
        bit_equal(&routed_answer.points(), &raw_answer.points()),
        "max_over_time is bit-equal"
    );
    built.finish().await;
}

/// B10's corpus: tenant `a`, 200 counters at a 60 s scrape with 30 % of
/// scrapes missing and a 20-minute gap on every tenth series; tenant `b`,
/// the same 200 series IDs at 15 s with no gap; three hours from `t0`.
fn b10_land(db: &str, t0: i64) -> Vec<String> {
    let fp = "bitOr(toUInt128('24100000000000000000000000000000000000'), toUInt128(s))";
    let mut out = Vec::new();
    for (org, scrape, keep) in [
        (
            "a",
            60_000,
            "cityHash64(s, i, 3) % 10 >= 3 AND NOT (s % 10 = 0 AND i BETWEEN 60 AND 79)",
        ),
        ("b", 15_000, "1"),
    ] {
        let scrapes = 3 * HOUR / scrape;
        out.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'rollup_b10', {fp}, \
                    toInt64({t0}) + toInt64(h) * {HOUR} + 1000, concat('{{\"s\":\"', toString(s), '\"}}'), 0 \
             FROM (SELECT toUInt32(number) AS s FROM numbers(200)) ARRAY JOIN [0, 1, 2] AS h"
        ));
        out.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'rollup_b10', {fp}, t, v FROM ( \
               SELECT toUInt32(a.number) AS s, toInt64(b.number) AS i, \
                      toInt64({t0}) + i * {scrape} + toInt64(cityHash64(s, i) % 1000) + 1 AS t, \
                      toFloat64(i % 37) * 3 + toFloat64(cityHash64(s, i, 1) % 3) AS v \
               FROM numbers(200) AS a, numbers({scrapes}) AS b) \
             WHERE {keep}"
        ));
    }
    out
}

/// **B10, read half (issue #18 part B): a sparse counter keeps its
/// steps.** Part B's levels, 60 s first; the first level built by 180
/// separate one-minute runs; `increase` over 5 m, over 2 h 50 min (the
/// 60 s level's band), is within the sparse 60 s bound, per tenant.
#[tokio::test(flavor = "multi_thread")]
async fn a_sparse_counter_keeps_its_steps() {
    skip_unless_live!();
    let db = DB_B10.name();
    let t0 = (now_ms() / HOUR) * HOUR - 4 * HOUR;
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    let ctx = RenderCtx {
        rollup_levels: PART_B.0.to_vec(),
        rollup_ranges: PART_B.1.to_vec(),
        ..RenderCtx::for_tests(db, 30)
    };
    fresh(&bootstrap, &ctx).await;
    let admin = ChClient::new(test_config(db)).await.expect("connect");
    for sql in b10_land(db, t0) {
        exec(&admin, &sql).await;
    }
    build_first(&admin, &ctx, t0, t0 + 3 * HOUR, MIN).await;
    let built = warm(bootstrap, admin, ctx, &[tenant("a"), tenant("b")]).await;

    let params = range(t0 + 10 * MIN, t0 + 3 * HOUR, MIN);
    for org in ["a", "b"] {
        let routed_answer = ask(
            &built.engine(true, None).await,
            &tenant(org),
            "increase(rollup_b10[5m])",
            &params,
        )
        .await;
        let raw_answer = ask(
            &built.engine(false, None).await,
            &tenant(org),
            "increase(rollup_b10[5m])",
            &params,
        )
        .await;
        assert!(
            routed_answer.explain.rollup,
            "tenant {org}: served from the level"
        );
        let apart = distances(&routed_answer.points(), &raw_answer.points());
        assert!(!apart.is_empty());
        let (p99, max) = p99_max(&apart);
        println!(
            "B10 tenant {org}: n {} p99 {p99:e} max {max:e}",
            apart.len()
        );
        assert!(
            p99 <= 0.42,
            "tenant {org}: p99 {p99:e} above the sparse 60 s bound"
        );
    }
    built.finish().await;
}

/// The stale marker's bits.
const STALE_BITS: u64 = 9_218_868_437_227_405_314;
/// Two ordinary NaNs with different payloads.
const NAN_A: u64 = 9_221_120_237_041_090_561;
const NAN_B: u64 = 9_221_120_237_041_090_562;

/// S2's samples for one level `res`: `(metric, t, value bits)`, each
/// series labelled with the level. Bucket `B = (b − res, b]`, `b = E −
/// 3 res`, holds S1's shapes, the stale marker in its last 5 minutes;
/// every gauge resumes two buckets later. `s2_c` is a counter rising by
/// 10 a scrape from `b − 11 res`, with a stale marker in `B` and its next
/// sample 15 s after it, 30 higher: S1's `c1` shape.
fn s2_series(end_s: i64, res: i64) -> Vec<(&'static str, i64, u64)> {
    let start_s = end_s - 3 * res;
    let st = start_s - (res / 3).min(150_000);
    let resume = start_s + 2 * res - res / 2;
    let mut out = vec![
        ("s2_g1", st - 15_000, 5f64.to_bits()),
        ("s2_g1", st, STALE_BITS),
        ("s2_g2", st, STALE_BITS),
        ("s2_g3", st - 15_000, NAN_A),
        ("s2_g3", st, NAN_B),
        ("s2_g4", st - 30_000, 3f64.to_bits()),
        ("s2_g4", st - 15_000, f64::NAN.to_bits()),
        ("s2_g4", st, 7f64.to_bits()),
    ];
    for metric in ["s2_g1", "s2_g2", "s2_g3", "s2_g4"] {
        out.push((metric, resume, 9f64.to_bits()));
    }
    let mut time = start_s - 11 * res + 7_000;
    let mut value = 0.0f64;
    while time < st {
        out.push(("s2_c", time, value.to_bits()));
        value += 10.0;
        time += SCRAPE;
    }
    out.push(("s2_c", st, STALE_BITS));
    let mut value = value - 10.0 + 30.0;
    let mut time = st + SCRAPE;
    while time <= end_s {
        out.push(("s2_c", time, value.to_bits()));
        value += 10.0;
        time += SCRAPE;
    }
    out
}

/// **S2 (issue #18 part B, plan r9 to r11): stale markers and NaN values
/// read as raw.** Per level, S1's shapes in one of its buckets: the
/// functions that are bit-equal stay bit-equal, NaN bits and presence
/// included; `sum_` and `avg_over_time` are NaN where raw is; a counter
/// resuming after a stale marker stays within the normal-counter bound;
/// `c4`'s step of more than a day reads each route's exact value. Each
/// level is asked over the shortest range of its band, ending at `E`, and
/// `c4` over the same range ending at `D`; the earlier times read nothing
/// on either route (issue #18 follow-up).
#[tokio::test(flavor = "multi_thread")]
async fn stale_and_nan_read_as_raw() {
    skip_unless_live!();
    let db = DB_S2.name();
    let end_s = today();
    let day = end_s - DAY;
    let levels = [60i64, 720, 7200, 86400];
    let mut land = vec![format!(
        "CREATE TABLE {db}.rd_s2 ENGINE = Memory AS \
         SELECT metric, lvl, concat('{{\"lvl\":\"', lvl, '\"}}') AS labels, \
                concat(metric, unhex('FF'), 'lvl', unhex('FF'), lvl, unhex('FF')) AS buf, \
                bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                      bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                             toUInt128('79228162514264337593543950335'))) AS fp \
         FROM (SELECT arrayJoin(['s2_g1', 's2_g2', 's2_g3', 's2_g4', 's2_c']) AS metric) \
         ARRAY JOIN ['60', '720', '7200', '86400', 'c4'] AS lvl \
         WHERE NOT (lvl = 'c4' AND metric != 's2_c')"
    )];
    // Registrations: every hour of the 15 days.
    land.push(format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
         FROM {db}.rd_s2, numbers({}) AS n",
        end_s - 15 * DAY,
        15 * 24
    ));
    let mut samples: Vec<(String, String, i64, u64)> = Vec::new();
    for res in levels {
        for (metric, time, value) in s2_series(end_s, res * 1000) {
            samples.push((metric.to_string(), (res).to_string(), time, value));
        }
    }
    // `c4`: 100 at `D − 86,430,000`, a stale marker at `D − 15 s`, 130 at `D`.
    for (time, value) in [
        (day - 86_430_000, 100f64.to_bits()),
        (day - 15_000, STALE_BITS),
        (day, 130f64.to_bits()),
    ] {
        samples.push(("s2_c".to_string(), "c4".to_string(), time, value));
    }
    for chunk in samples.chunks(2_000) {
        let values: Vec<String> = chunk
            .iter()
            .map(|(m, l, t, v)| format!("('{m}', '{l}', {t}, {v})"))
            .collect();
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, r.metric, r.fp, x.t, reinterpretAsFloat64(x.v) \
             FROM (SELECT * FROM values('m String, l String, t Int64, v UInt64', {})) AS x \
             JOIN {db}.rd_s2 AS r ON r.metric = x.m AND r.lvl = x.l",
            values.join(", ")
        ));
    }
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    // The switch points this case was written for: the 60 s level from
    // 1 h, so `band(60)` reads it (issue #18 moved the default to 3 h).
    let ctx = RenderCtx {
        rollup_ranges: vec![3600, 86400, 604800, 7776000],
        ..RenderCtx::for_tests(db, 30)
    };
    fresh(&bootstrap, &ctx).await;
    let admin = ChClient::new(test_config(db)).await.expect("connect");
    for sql in &land {
        exec(&admin, sql).await;
    }
    // The first level by one run over the whole corpus.
    build_first(&admin, &ctx, end_s - 15 * DAY, end_s, 15 * DAY).await;
    build_later_by_statement(&admin, &ctx).await;
    let built = warm(bootstrap, admin, ctx, &[]).await;

    let mut failures = Vec::new();
    for secs in levels {
        let res = secs * 1000;
        let band_start = end_s - 3 * res;
        let params = range(end_s - band(secs), end_s, res);
        let sel = |m: &str| format!("{m}{{lvl=\"{secs}\"}}");
        for metric in ["s2_g1", "s2_g2", "s2_g3", "s2_g4"] {
            let mut bit_equal_queries = vec![sel(metric), format!("timestamp({})", sel(metric))];
            for function in [
                "last_over_time",
                "present_over_time",
                "absent_over_time",
                "max_over_time",
                "min_over_time",
            ] {
                for range_secs in [secs, 5 * secs] {
                    bit_equal_queries.push(format!("{function}({}[{range_secs}s])", sel(metric)));
                }
            }
            for query in &bit_equal_queries {
                let (routed_answer, raw) = both(&built, query, &params, None).await;
                if routed_answer.stages("rollup_route").is_empty() {
                    failures.push(format!("{query} at {secs}s: not routed"));
                }
                let (ca, cb) = (vector_or_matrix(&routed_answer), vector_or_matrix(&raw));
                if ca != cb {
                    failures.push(format!("{query} at {secs}s: routed {ca:?}, raw {cb:?}"));
                }
            }
            for function in ["sum_over_time", "avg_over_time"] {
                for range_secs in [secs, 5 * secs] {
                    let query = format!("{function}({}[{range_secs}s])", sel(metric));
                    let (routed_answer, raw) = both(&built, &query, &params, None).await;
                    let (pa, pb) = (routed_answer.points(), raw.points());
                    let limit = if function == "sum_over_time" {
                        1e-12
                    } else {
                        bound("avg_over_time", "gauge", secs).expect("avg bound")
                    };
                    let keys: std::collections::BTreeSet<_> = pa.keys().chain(pb.keys()).collect();
                    for key in keys {
                        let dk = d_of(pa.get(key), pb.get(key)).unwrap_or(0.0);
                        if dk > limit {
                            failures.push(format!(
                                "{query} at {secs}s {key:?}: routed {:?}, raw {:?}",
                                pa.get(key),
                                pb.get(key)
                            ));
                        }
                    }
                }
            }
        }
        let query = format!("increase({}[{}s])", sel("s2_c"), 5 * secs);
        let (routed_answer, raw) = both(&built, &query, &params, None).await;
        // The steps from `b − 5 res`, part B's range: an earlier window
        // holds the counter's first sample, which part B never compared.
        let from = band_start - 5 * res;
        let kept = |points: BTreeMap<(String, i64), f64>| -> BTreeMap<(String, i64), f64> {
            points
                .into_iter()
                .filter(|((_, t), _)| *t >= from)
                .collect()
        };
        let (pa, pb) = (kept(routed_answer.points()), kept(raw.points()));
        let dist = distances(&pa, &pb);
        assert!(!dist.is_empty(), "{query}: no points on either route");
        let (p99, max) = p99_max(&dist);
        let limit = bound("increase", "normal", secs).expect("a counter bound");
        println!(
            "S2 {query}: n {} p99 {p99:e} max {max:e} bound {limit:e}",
            dist.len()
        );
        let keys: std::collections::BTreeSet<_> = pa.keys().chain(pb.keys()).collect();
        for key in keys {
            if d_of(pa.get(key), pb.get(key)).is_some_and(|x| x > limit) {
                println!(
                    "S2 {query} step b{:+}s: routed {:?}, raw {:?}",
                    (key.1 - band_start) / 1000,
                    pa.get(key),
                    pb.get(key)
                );
            }
        }
        if p99 > limit {
            failures.push(format!("{query}: p99 {p99:e} above {limit:e}"));
        }
        if secs == 60 {
            // The step whose window holds the first sample after the
            // marker counts the 30 step, as raw does.
            let st = band_start - (res / 3).min(150_000);
            let step_time = ((st + SCRAPE - 1).div_euclid(res) + 1) * res;
            let at = pa
                .iter()
                .find(|((_, s), _)| *s == step_time)
                .map(|(_, v)| *v);
            let raw_at = pb
                .iter()
                .find(|((_, s), _)| *s == step_time)
                .map(|(_, v)| *v);
            println!("S2 60 s step holding the resumed sample: routed {at:?}, raw {raw_at:?}");
            let close = match (at, raw_at) {
                (Some(x), Some(y)) => (x - y).abs() / y.abs() <= limit && x >= 30.0,
                _ => false,
            };
            if !close {
                failures.push(format!(
                    "{query}: at the resumed step routed {at:?}, raw {raw_at:?}"
                ));
            }
        }
        // `c4`, at `D`, the last time of a range in the level's band.
        let query = format!("increase(s2_c{{lvl=\"c4\"}}[{}s])", 5 * secs);
        let (routed_answer, raw) =
            both(&built, &query, &range(day - band(secs), day, res), None).await;
        let value = |answer: &Answer| {
            answer
                .points()
                .into_iter()
                .find(|((_, t), _)| *t == day)
                .map(|(_, v)| v.to_bits())
        };
        let want: (Option<u64>, Option<u64>) = match secs {
            60 => (None, None),
            720 | 7200 => (Some(0f64.to_bits()), None),
            _ => (Some(0f64.to_bits()), Some(45f64.to_bits())),
        };
        let got = (value(&routed_answer), value(&raw));
        println!(
            "S2 c4 at {secs}s: routed {:?}, raw {:?}",
            got.0.map(f64::from_bits),
            got.1.map(f64::from_bits)
        );
        if got != want {
            failures.push(format!(
                "{query}: routed {:?}, raw {:?}, want {:?}",
                got.0.map(f64::from_bits),
                got.1.map(f64::from_bits),
                (want.0.map(f64::from_bits), want.1.map(f64::from_bits))
            ));
        }
    }
    // **T-P7a-L5** (issue #989 step P7a): the same shapes under an aggregate,
    // computed from the level's rows, are the evaluator's over those rows.
    let pushed = built.pushed_engine(None).await;
    let routed = built.engine(true, None).await;
    for secs in levels {
        let params = range(end_s - band(secs), end_s, secs * 1000);
        for metric in ["s2_g1", "s2_g2", "s2_g3", "s2_g4", "s2_c"] {
            for (function, exact) in LEVEL_FUNCTIONS {
                for range_secs in [secs, 5 * secs] {
                    let query = format!(
                        "max by (lvl) ({function}({metric}{{lvl=\"{secs}\"}}[{range_secs}s]))"
                    );
                    failures.extend(
                        level_against_in_process(&pushed, &routed, &query, &params, exact).await,
                    );
                }
            }
        }
    }
    // The size of the flags column, plan r9 section 6.
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug)]
    struct ColRow {
        table: String,
        name: String,
        compressed: u64,
        uncompressed: u64,
    }
    for range_secs in [60, 720, 7200, 86400] {
        exec(
            &built.admin,
            &format!(
                "CREATE TABLE {db}.size_{range_secs} ENGINE = MergeTree ORDER BY (org_id, fingerprint, t_end) \
                 SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0 \
                 AS SELECT * FROM {db}.metric_samples_{range_secs}s"
            ),
        )
        .await;
    }
    let mut stream = built
        .admin
        .query_stream::<ColRow>(
            &format!(
                "SELECT table, column AS name, toUInt64(sum(column_data_compressed_bytes)) AS compressed, \
                        toUInt64(sum(column_data_uncompressed_bytes)) AS uncompressed \
                 FROM system.parts_columns WHERE database = '{db}' AND active \
                 AND match(table, '^size_[0-9]+$') AND column IN ('flags', 'inc', 'last') \
                 GROUP BY table, column ORDER BY table, column"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("columns");
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        println!(
            "S2 column {}.{}: {} compressed, {} uncompressed bytes",
            row.table, row.name, row.compressed, row.uncompressed
        );
    }
    drop(stream);
    built.finish().await;
    assert!(failures.is_empty(), "S2 failures:\n{}", failures.join("\n"));
}

/// An answer's cells, a vector's samples at time 0, floats as their bits.
fn vector_or_matrix(answer: &Answer) -> BTreeMap<(String, i64), String> {
    match &answer.result {
        QueryResult::Vector(samples) => samples
            .iter()
            .map(|sample| {
                let mut labels = sample.labels.clone();
                labels.sort();
                (
                    (format!("{labels:?}"), 0),
                    format!("{:016x}", sample.value.to_bits()),
                )
            })
            .collect(),
        _ => answer.cells(),
    }
}

/// **T4 (issue #18 follow-up, plan r16): a week reads two-hour rows.**
/// Corpus D at every level; a label cache whose window is 24 hours, so a
/// 7-day selector resolves by SQL. `end` 2 hours before the corpus's end
/// and `start` 7 days before it, both on 2 h boundaries, asked at step
/// 2 h: `max_over_time(g[2h])` and `rate(c_normal[10h])` have 85 points
/// per series at `start + k × 2 h`; explain resolves the series by SQL,
/// reads their labels in its one `rollup_piece` statement and routes to
/// `metric_samples_7200s` at step 2 h. `max_over_time` is bit-equal and
/// `rate` within its level's bound against the unrouted engine asked at
/// step 2 h from the same `start`. With both ends 5 minutes later, the
/// points read `metric_samples_7200s` at its bucket ends: the first 84
/// take the unrouted engine at the bucket end that holds each; the 85th
/// has no value (issue #810: nothing after the last step is read).
#[tokio::test(flavor = "multi_thread")]
async fn a_week_reads_two_hour_rows() {
    skip_unless_live!();
    let (built, day0) = D5_8.lease("a_week_reads_two_hour_rows").await;
    let db = built.db().to_string();
    let mut cfg = cache_config(&db);
    cfg.window_ms = DAY;
    let cache = Arc::new(LabelCache::new(built.client().await, cfg));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let run = format!("t4_{db}_{}", now_ms());
    let engine = |routed: bool, comment: String| {
        let cache = Arc::clone(&cache);
        let slot = Arc::clone(&built.slot);
        let db = db.clone();
        async move {
            let mut engine = MetricsEngine::new(
                ChClient::new(test_config(&db)).await.expect("connect"),
                cache,
                engine_config(&db),
            )
            .without_push()
            .with_query_log_comment(&comment);
            if routed {
                engine = engine.with_rollup_levels(slot);
            }
            engine
        }
    };

    let res = 2 * HOUR;
    // Both ends on 2 h boundaries, then both 5 minutes later: the times are
    // `start + k × 2 h` either way; the second reads the 60 s level (G2).
    for (shift, table, level) in [
        (0, "metric_samples_7200s", 7200),
        (5 * MIN, "metric_samples_7200s", 7200),
    ] {
        let end = day0 + 8 * DAY - 2 * HOUR + shift;
        let start = end - 7 * DAY;
        let params = range(start, end, res);
        let times: Vec<i64> = (0..85).map(|k| start + k * res).collect();
        for (qi, (query, kind)) in [
            ("max_over_time(g[2h])", None),
            ("rate(c_normal[10h])", Some("normal")),
        ]
        .into_iter()
        .enumerate()
        {
            let answer = ask(
                &engine(true, format!("{run}_{shift}_{qi}_on")).await,
                &no_tenant(),
                query,
                &params,
            )
            .await;
            let series = per_series(&answer);
            assert!(!series.is_empty(), "{query} +{shift}: no series");
            // Issue #810 (§3): shifted, the 85th point is in the 2 h bucket
            // after `end`, which nothing after the last step reads:
            // `max_over_time(g[2h])` has no built bucket in its window there
            // and no value; `rate(c_normal[10h])` has, and a value.
            let want_times = if shift == 0 || kind.is_some() {
                &times[..]
            } else {
                &times[..84]
            };
            for (labels, ts) in &series {
                assert_eq!(ts, want_times, "{query} +{shift} {labels}: start + k × 2 h");
            }
            let stages = &answer.explain.stages;
            let resolved = stages
                .iter()
                .find(|s| s.name == "series_resolution")
                .expect("series_resolution");
            // Issue #980 part 2: the series and their labels resolve by
            // their own lookup; the `rollup_piece` statement names them.
            assert!(
                is_lookup(&resolved.sql),
                "{query}: the series resolve by the lookup: {resolved:?}"
            );
            let hydrated = stages
                .iter()
                .find(|s| s.name == "rollup_piece")
                .unwrap_or_else(|| panic!("{query}: no rollup_piece stage: {stages:?}"));
            assert!(
                !hydrated.sql.contains("FROM metric_labels")
                    && !hydrated.sql.contains("FROM metric_series"),
                "{query}: the rollup_piece statement names the looked-up series: {}",
                hydrated.sql
            );
            let route = answer.stages("rollup_route");
            assert!(
                route
                    .iter()
                    .any(|n| n.starts_with(&format!("{table},")) && n.contains(", step 2h,")),
                "{query} +{shift}: {route:?}"
            );

            let off = engine(false, format!("{run}_{shift}_{qi}_off")).await;
            // Shifted, the 85th point is the newest step answered: no step
            // after the newest built bucket is
            // (`a_panel_at_a_level_ends_at_the_newest_built_bucket`).
            let pa = only(&answer.points(), |x| shift == 0 || x <= times[83]);
            let pb = if shift == 0 {
                ask(&off, &no_tenant(), query, &range(start, end, res))
                    .await
                    .points()
            } else {
                let ends = ask(
                    &off,
                    &no_tenant(),
                    query,
                    &range(start - shift + res, end - shift, res),
                )
                .await;
                spread(&ends.points(), &times[..84], res, 1.0)
            };
            match kind {
                None => assert!(bit_equal(&pa, &pb), "{query} +{shift}: bit-equal"),
                Some(kind) => {
                    let apart = distances(&pa, &pb);
                    let (p99, max) = p99_max(&apart);
                    let limit = bound("rate", kind, level).expect("a counter kind");
                    println!(
                        "T4 {query} +{shift}: n {} p99 {p99:e} max {max:e}",
                        apart.len()
                    );
                    assert!(
                        p99 <= limit,
                        "{query} +{shift}: p99 {p99:e} above {limit:e}"
                    );
                }
            }
        }
    }
    for (comment, rows) in read_rows(&built.admin, &format!("{run}_")).await {
        println!("T4 read_rows {comment}: {rows}");
    }
    built.finish().await;
}

/// The answer's points per series label set.
fn per_series(answer: &Answer) -> BTreeMap<String, Vec<i64>> {
    let mut out: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for (labels, time) in answer.points().keys() {
        out.entry(labels.clone()).or_default().push(*time);
    }
    out
}

/// **T9 (issue #18 follow-up, r11): a raw-only query keeps its grid.**
/// Corpus D at every level; `irate(c_normal[5m])` and `deriv(g[10m])`
/// over 7 days at step 5 m from `day0 + 10 min + 7.123 s`, an engine with
/// the levels against the same engine without them: bit-equal, 2,017
/// points for each of the 100 series.
#[tokio::test(flavor = "multi_thread")]
async fn a_raw_only_query_keeps_its_grid() {
    skip_unless_live!();
    let (built, day0) = D5_8.lease("a_raw_only_query_keeps_its_grid").await;
    assert!(built.slot.get().is_some_and(|l| l.levels.len() == 5));
    let start = day0 + 10 * MIN + 7_123;
    let params = range(start, start + 7 * DAY, 5 * MIN);
    for query in ["irate(c_normal[5m])", "deriv(g[10m])"] {
        let routed_answer = ask(
            &built.engine(true, None).await,
            &no_tenant(),
            query,
            &params,
        )
        .await;
        let raw_answer = ask(
            &built.engine(false, None).await,
            &no_tenant(),
            query,
            &params,
        )
        .await;
        assert!(
            routed_answer.stages("rollup_route").is_empty(),
            "{query}: no route"
        );
        let series = per_series(&routed_answer);
        assert_eq!(series.len(), 100, "{query}: the series");
        for (labels, ts) in &series {
            assert_eq!(ts.len(), 2_017, "{query} {labels}: the points");
            assert_eq!(ts[0], start, "{query} {labels}: the request's first time");
        }
        assert_eq!(
            routed_answer.cells(),
            raw_answer.cells(),
            "{query}: bit-equal to no levels"
        );
    }
    built.finish().await;
}

/// **T10 (issue #18 follow-up, plan r16): a grid from `start` routes
/// where its times fit.** Corpus D at every level, against the engine
/// without levels. `rate(c_normal[5m] offset 1s)` over 1 h at step 5 m
/// from `day0 + 7 d + 1 s`: `S` = 300 s = the step, so the request's own
/// 13 times; each time less 1 s is a minute boundary, so it reads
/// `metric_samples_60s`, within the 60 s bound. The instant
/// `rate(c_normal[5m])` at `day0 + 7 d` reads the 5 s level. The range
/// query with `start = end` is shorter than the 5 s level's switch point,
/// so it keeps its own one-point grid and reads raw (issue #746).
#[tokio::test(flavor = "multi_thread")]
async fn a_grid_from_start_routes_where_the_times_fit() {
    skip_unless_live!();
    let day0 = today() - 8 * DAY;
    let built = corpus_d(DB_T10.name(), FIVE, day0, 6..8).await;
    let range_start = day0 + 7 * DAY;
    let routed = built.engine(true, None).await;
    let raw = built.engine(false, None).await;
    // Every value within `limit` of the engine without levels, by the
    // 99th percentile, with every value over it printed.
    let close = |what: &str, answer: &Answer, expected: &Answer, limit: f64| {
        let (pa, pb) = (answer.points(), expected.points());
        let apart = distances(&pa, &pb);
        let (p99, max) = p99_max(&apart);
        let over: Vec<String> = pa
            .iter()
            .filter_map(|(key, routed_value)| {
                let expected_value = pb.get(key)?;
                (d_of(Some(routed_value), Some(expected_value))? > limit)
                    .then(|| format!("{} {}: {routed_value} vs {expected_value}", key.0, key.1))
            })
            .collect();
        println!(
            "T10 {what}: n {} p99 {p99:e} max {max:e}; over {limit:e}: {over:?}",
            apart.len()
        );
        assert!(p99 <= limit, "{what}: p99 {p99:e} above {limit:e}");
    };

    let query = "rate(c_normal[5m] offset 1s)";
    let params = range(range_start + 1_000, range_start + 1_000 + HOUR, 5 * MIN);
    let answer = ask(&routed, &no_tenant(), query, &params).await;
    let expected = ask(&raw, &no_tenant(), query, &params).await;
    assert!(
        answer
            .stages("rollup_route")
            .iter()
            .any(|n| n.starts_with("metric_samples_60s,")),
        "range: {:?}",
        answer.stages("rollup_route")
    );
    let series = per_series(&answer);
    assert_eq!(series.len(), 100, "range: the series");
    let want: Vec<i64> = (0..13).map(|k| params.start_ms + k * 300_000).collect();
    for (labels, ts) in &series {
        assert_eq!(ts, &want, "range {labels}: the request's times");
    }
    close(
        "range",
        &answer,
        &expected,
        bound("rate", "normal", 60).expect("a counter bound"),
    );

    let instant = range(range_start, range_start, 0);
    let answer = ask(&routed, &no_tenant(), "rate(c_normal[5m])", &instant).await;
    let expected = ask(&raw, &no_tenant(), "rate(c_normal[5m])", &instant).await;
    assert!(
        answer
            .stages("rollup_route")
            .iter()
            .any(|n| n.starts_with("metric_samples_5s,")),
        "instant: {:?}",
        answer.stages("rollup_route")
    );
    assert_eq!(answer.points().len(), 100, "instant: the series");
    close("instant", &answer, &expected, 1e-12);

    let equal = range(range_start + 1_000, range_start + 1_000, 5 * MIN);
    let answer = ask(&routed, &no_tenant(), query, &equal).await;
    let expected = ask(&raw, &no_tenant(), query, &equal).await;
    assert!(
        answer.stages("rollup_route").is_empty(),
        "equal bounds: raw {:?}",
        answer.stages("rollup_route")
    );
    let series = per_series(&answer);
    assert_eq!(series.len(), 100, "equal bounds: the series");
    for (labels, ts) in &series {
        assert_eq!(
            ts,
            &vec![range_start + 1_000],
            "equal bounds {labels}: one point at start"
        );
    }
    assert_eq!(
        answer.cells(),
        expected.cells(),
        "equal bounds: bit-equal to no levels"
    );
    built.finish().await;
}

/// **R1 (issue #746): a range below the first level's switch point reads
/// raw.** Corpus D over two days at the default levels, 60 s first from
/// 3 h. `rate(c_normal[5m])` at step 60 s from a minute boundary: over
/// 15 minutes, and over 3 h less 1 ms, the query keeps its own grid, no
/// selector routes, and every value is bit-equal to the engine without
/// levels; over exactly 3 h the resolution is 60 s and the selector reads
/// `metric_samples_60s`.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_below_the_first_level_reads_raw() {
    skip_unless_live!();
    let (built, day0) = D60_2.lease("a_range_below_the_first_level_reads_raw").await;
    let found = built.slot.get().expect("the levels");
    let first = &found.levels[0];
    assert_eq!(
        (first.res_ms, first.from_ms, found.levels.len()),
        (60_000, 10_800_000, 4),
        "the first default level and its switch point: {found:?}"
    );
    let range_start = day0 + 7 * DAY;
    let routed = built.engine(true, None).await;
    let raw = built.engine(false, None).await;
    let query = "rate(c_normal[5m])";
    for span in [15 * MIN, 3 * HOUR - 1] {
        let params = range(range_start, range_start + span, MIN);
        let routed_answer = ask(&routed, &no_tenant(), query, &params).await;
        let raw_answer = ask(&raw, &no_tenant(), query, &params).await;
        assert!(
            routed_answer.stages("rollup_route").is_empty(),
            "{span} ms: raw {:?}",
            routed_answer.stages("rollup_route")
        );
        assert_eq!(
            per_series(&routed_answer).len(),
            100,
            "{span} ms: the series"
        );
        assert_eq!(
            routed_answer.cells(),
            raw_answer.cells(),
            "{span} ms: bit-equal to no levels"
        );
    }
    let params = range(range_start, range_start + 3 * HOUR, MIN);
    let routed_answer = ask(&routed, &no_tenant(), query, &params).await;
    assert!(
        routed_answer
            .stages("rollup_route")
            .iter()
            .any(|n| n.starts_with("metric_samples_60s,")),
        "3 h: reads the first level {:?}",
        routed_answer.stages("rollup_route")
    );
    built.finish().await;
}

/// **T14 (issue #18 follow-up, plan r16): a pushed aggregate beside a
/// routed selector.** Corpus D at every level.
/// `count(g) + scalar(max_over_time(g{s="160"}[1h] @ end()))` over 7 days
/// less 1 ms at step 5 m: the resolution is 720 s; the `@ end()` selector
/// routes, `count(g)` cannot (`start` is 1 ms off every boundary) and is
/// pushed. `end` is the corpus's end, so the first point's lookback holds
/// samples. 2,016 points per series at `start + k × 5 m`, explain holding
/// the routed selector's `rollup_route` and the pushed aggregate's
/// statement, every value bit-equal to the engine without levels on the
/// same request.
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_aggregate_beside_a_routed_selector() {
    skip_unless_live!();
    let (built, day0) = D5_8
        .lease("a_pushed_aggregate_beside_a_routed_selector")
        .await;
    let end = day0 + 8 * DAY;
    let start = end - 7 * DAY + 1;
    let query = r#"count(g) + scalar(max_over_time(g{s="160"}[1h] @ end()))"#;
    let mut engine = MetricsEngine::new(
        built.client().await,
        Arc::clone(&built.cache),
        engine_config(built.db()),
    );
    engine = engine.with_rollup_levels(Arc::clone(&built.slot));
    let raw = MetricsEngine::new(
        built.client().await,
        Arc::clone(&built.cache),
        engine_config(built.db()),
    );
    let answer = ask(&engine, &no_tenant(), query, &range(start, end, 5 * MIN)).await;
    let series = per_series(&answer);
    assert_eq!(series.len(), 1, "one series: {series:?}");
    let times: Vec<i64> = (0..2016).map(|k| start + k * 300_000).collect();
    for (labels, ts) in &series {
        assert_eq!(ts, &times, "{labels}: start + k × 5 m");
    }
    assert!(
        answer
            .stages("rollup_route")
            .iter()
            .any(|n| n.starts_with("metric_samples_720s,")),
        "the @ end() selector routes: {:?}",
        answer.stages("rollup_route")
    );
    // The pushed aggregate's statement, on the request's grid.
    let pushed: Vec<&pulsus_read::logql::ExplainStage> = answer
        .explain
        .stages
        .iter()
        .filter(|s| {
            s.name == "pushed_aggregate"
                && s.sql
                    .contains(&format!("{start} AS grid_start, 300000 AS grid_step"))
        })
        .collect();
    assert!(
        !pushed.is_empty(),
        "count(g) is pushed: {:?}",
        answer.explain.stages
    );
    let raw_answer = ask(&raw, &no_tenant(), query, &range(start, end, 5 * MIN)).await;
    assert!(
        raw_answer.stages("rollup_route").is_empty(),
        "the engine without levels routes nothing"
    );
    assert_eq!(answer.cells(), raw_answer.cells(), "bit-equal to no levels");
    built.finish().await;
}

/// **R1 (issue #913).** A routed week over a cold label cache — statement 1
/// nested in the level and raw statements — answers as the warm cache's
/// route, and every cold statement that reads the activity table holds its
/// lookup in one scalar set.
#[tokio::test]
async fn a_cold_cache_routed_read_answers_as_the_warm_one() {
    skip_unless_live!();
    let (built, day0) = D5_8
        .lease("a_cold_cache_routed_read_answers_as_the_warm_one")
        .await;
    let db = built.db();
    let end = day0 + 8 * DAY;
    let params = range(end - 7 * DAY + 1, end, 5 * MIN);
    let warm = built.pushed_engine(None).await;
    let comment = format!("{db}_r1_{}", now_ms());
    let cold = MetricsEngine::new(
        built.client().await,
        Arc::new(LabelCache::new(built.client().await, cache_config(db))),
        engine_config(db),
    )
    .with_rollup_levels(Arc::clone(&built.slot))
    .with_query_log_comment(comment.as_str());
    for query in [
        r#"sum(rate(c_normal{s=~"1.*"}[1h]))"#,
        r#"rate(c_normal{s=~"1.*"}[1h])"#,
    ] {
        let warm_answer = ask(&warm, &no_tenant(), query, &params).await;
        let cold_answer = ask(&cold, &no_tenant(), query, &params).await;
        let (warm_points, cold_points) = (warm_answer.points(), cold_answer.points());
        assert!(
            !warm_points.is_empty(),
            "{query}: an empty answer proves nothing"
        );
        assert_eq!(
            warm_points.keys().collect::<Vec<_>>(),
            cold_points.keys().collect::<Vec<_>>(),
            "{query}: the cells"
        );
        for (cell, warm_value) in &warm_points {
            let cold_value = cold_points[cell];
            assert!(
                warm_value == &cold_value
                    || (warm_value - cold_value).abs() <= 1e-12 * warm_value.abs(),
                "{query} {cell:?}: warm {warm_value}, cold {cold_value}"
            );
        }
    }
    let sent = statements(&built.admin, &comment).await;
    let reads: Vec<&String> = sent
        .iter()
        .map(|(q, _)| q)
        .filter(|q| q.contains("FROM metric_series"))
        .collect();
    assert!(!reads.is_empty(), "the cold route read by SQL: {sent:#?}");
    // Issue #989 step P8a: the aggregate's lookup is a statement of its own.
    let (own, reads): (Vec<&String>, Vec<&String>) = reads
        .into_iter()
        .partition(|text| text.contains(" AS key FROM (\n"));
    assert_eq!(
        own.len(),
        1,
        "the aggregate's lookup is sent once: {own:#?}"
    );
    for read_text in reads {
        assert!(
            read_text.contains("groupUniqArray(fingerprint) FROM ("),
            "the lookup is one scalar set:\n{read_text}"
        );
    }
    built.finish().await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct StatementRow {
    query: String,
    rows: u64,
}

/// Every finished statement sent under `comment`, with its `result_rows`,
/// once each has finished in the log ([`settle_query_log`]).
async fn statements(admin: &ChClient, comment: &str) -> Vec<(String, u64)> {
    settle_query_log(&[admin], &format!("log_comment = '{comment}'"), 1).await;
    let mut stream = admin
        .query_stream::<StatementRow>(
            &format!(
                "SELECT query, toUInt64(result_rows) AS rows FROM system.query_log \
                 WHERE type = 'QueryFinish' AND log_comment = '{comment}' \
                 ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.push((row.query, row.rows));
    }
    out
}

/// `time` rounded up to a whole number of `width`.
fn ceil_to(time: i64, width: i64) -> i64 {
    let down = time.div_euclid(width) * width;
    if down == time { time } else { down + width }
}

/// The request's times, `start + k × step` up to `end`.
fn times_of(params: &MetricQueryParams) -> Vec<i64> {
    (0..)
        .map(|k| params.start_ms + k * params.step_ms)
        .take_while(|&t| t <= params.end_ms)
        .collect()
}

/// The points of `points` whose time `keep` accepts.
fn only(
    points: &BTreeMap<(String, i64), f64>,
    keep: impl Fn(i64) -> bool,
) -> BTreeMap<(String, i64), f64> {
    points
        .iter()
        .filter(|((_, t), _)| keep(*t))
        .map(|(k, v)| (k.clone(), *v))
        .collect()
}

/// `expected`, an answer at the bucket ends of `width`, drawn at every time
/// of `times` the bucket holds, each value times `scale`.
fn spread(
    expected: &BTreeMap<(String, i64), f64>,
    times: &[i64],
    width: i64,
    scale: f64,
) -> BTreeMap<(String, i64), f64> {
    let mut held: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for &time in times {
        held.entry(ceil_to(time, width)).or_default().push(time);
    }
    let mut out = BTreeMap::new();
    for ((labels, tau), value) in expected {
        for &time in held.get(tau).map(Vec::as_slice).unwrap_or(&[]) {
            out.insert((labels.clone(), time), value * scale);
        }
    }
    out
}

/// How a query's answer is compared: bit-equal, within `f64` relative
/// distance at every point, or within it by the 99th percentile.
#[derive(Clone, Copy, Debug)]
enum Cmp {
    Bits,
    Max(f64),
    P99(f64),
}

/// `answered` against `expected` by `cmp`, a failure line under `what` if not.
fn compare(
    what: &str,
    answered: &BTreeMap<(String, i64), f64>,
    expected: &BTreeMap<(String, i64), f64>,
    cmp: Cmp,
) -> Option<String> {
    if expected.is_empty() {
        return Some(format!("{what}: nothing to compare against"));
    }
    match cmp {
        Cmp::Bits => (!bit_equal(answered, expected)).then(|| {
            let first = expected
                .iter()
                .find(|(k, v)| answered.get(*k).map(|x| x.to_bits()) != Some(v.to_bits()))
                .map(|(k, v)| format!("{k:?}: want {v}, got {:?}", answered.get(k)));
            format!(
                "{what}: not bit-equal ({} against {} points); first {first:?}",
                answered.len(),
                expected.len()
            )
        }),
        Cmp::Max(limit) | Cmp::P99(limit) => {
            let apart = distances(answered, expected);
            let (p99, max) = p99_max(&apart);
            println!("{what}: n {} p99 {p99:e} max {max:e}", apart.len());
            let got = if matches!(cmp, Cmp::Max(_)) { max } else { p99 };
            (got > limit).then(|| format!("{what}: {got:e} above {limit:e} ({cmp:?})"))
        }
    }
}

/// **L1 (issue #18): a panel reads the level its range selects.** Corpus D
/// at the default levels; a 2-day panel at step 2 m from `end − 2 d +
/// 6 min`, on 2 minutes and off 12: the resolution is 720 s, the bucket
/// ends run to `gl = end − 12 min`, and the three steps after `gl` read
/// the 60 s level, cut after `end − 6 min`, then raw. Every series has
/// every time; each step to `gl` takes the value of the engine without
/// levels at the bucket end that holds it, over 12 minutes; each later
/// step the engine without levels at its own time and range, read from the
/// 60 s level at step 2 m.
#[tokio::test(flavor = "multi_thread")]
async fn a_panel_reads_the_level_its_range_selects() {
    skip_unless_live!();
    let day0 = today() - 8 * DAY;
    let end = day0 + 8 * DAY;
    let built = corpus_d(DB_L1.name(), DEFAULTS, day0, 0..8).await;
    let db = built.db().to_string();
    cut_runs(&built.admin, &db, 720, end - 12 * MIN, end + DAY).await;
    cut_runs(&built.admin, &db, 60, end - 6 * MIN, end + DAY).await;
    let start = end - 2 * DAY + 6 * MIN;
    let params = range(start, end - 6 * MIN, 2 * MIN);
    let width = 720_000;
    let gl = end - 12 * MIN;
    let times = times_of(&params);
    assert_eq!(times.len(), 1_435, "the request's times");
    let routed = built.engine(true, None).await;
    let raw = built.engine(false, None).await;
    let tenant = no_tenant();
    let lattice = range(start + 6 * MIN, gl, 12 * MIN);
    let counter = 0.0211;
    // (query, the query at the bucket ends, (iii), scale of (iii)).
    let cases: [(&str, &str, Cmp, f64); 10] = [
        (
            "max_over_time(g[2m])",
            "max_over_time(g[12m])",
            Cmp::Bits,
            1.0,
        ),
        (
            "min_over_time(g[2m])",
            "min_over_time(g[12m])",
            Cmp::Bits,
            1.0,
        ),
        (
            "avg_over_time(g[2m])",
            "avg_over_time(g[12m])",
            Cmp::Max(1e-12),
            1.0,
        ),
        (
            "last_over_time(g[2m])",
            "last_over_time(g[12m])",
            Cmp::Bits,
            1.0,
        ),
        (
            "present_over_time(g[2m])",
            "present_over_time(g[12m])",
            Cmp::Bits,
            1.0,
        ),
        (
            "absent_over_time(c_stop[2m])",
            "absent_over_time(c_stop[12m])",
            Cmp::Bits,
            1.0,
        ),
        ("g", "g", Cmp::Bits, 1.0),
        (
            "rate(c_normal[2m15s])",
            "rate(c_normal[12m])",
            Cmp::P99(counter),
            1.0,
        ),
        (
            "increase(c_normal[2m15s])",
            "increase(c_normal[12m])",
            Cmp::P99(counter),
            135.0 / 720.0,
        ),
        (
            "sum(rate(c_normal[2m15s]))",
            "sum(rate(c_normal[12m]))",
            Cmp::P99(counter),
            1.0,
        ),
    ];
    let mut failures = Vec::new();
    for (query, at_ends, early, scale) in cases {
        let routed_answer = ask(&routed, &tenant, query, &params).await;
        // (i) every time of the request.
        let series = per_series(&routed_answer);
        let want_series = match query {
            "absent_over_time(c_stop[2m])" | "sum(rate(c_normal[2m15s]))" => 1,
            _ => 100,
        };
        if series.len() != want_series {
            failures.push(format!("{query} (i): {} series", series.len()));
        }
        // Issue #836: no step after the newest built bucket `gl` is
        // answered, `absent_over_time` included.
        let built_times: Vec<i64> = times.iter().copied().filter(|x| *x <= gl).collect();
        for (labels, ts) in &series {
            let ok = if query.starts_with("absent_over_time") {
                !ts.is_empty() && ts[..] == built_times[built_times.len() - ts.len()..]
            } else {
                ts == &built_times
            };
            if !ok {
                failures.push(format!(
                    "{query} (i) {labels}: {} of {} times",
                    ts.len(),
                    times.len()
                ));
            }
        }
        // (ii) the bucket ends' stage and route.
        let lattice_stage = routed_answer
            .explain
            .stages
            .iter()
            .any(|s| s.name == "rollup_lattice");
        let route = routed_answer.stages("rollup_route");
        let head = if query == "g" {
            "metric_samples_720s, use Last, step 12m, range none".to_string()
        } else if query.contains("2m15s") {
            "metric_samples_720s, use Counter, step 12m, range 12m (asked 2m15s)".to_string()
        } else {
            "metric_samples_720s, use".to_string()
        };
        let routed_ok = route.iter().any(|note| {
            note.starts_with(&head) && (query == "g" || note.contains("step 12m, range 12m"))
        });
        if !lattice_stage || !routed_ok {
            failures.push(format!(
                "{query} (ii): rollup_lattice {lattice_stage}, routes {route:?}"
            ));
        }
        // (iii) each step to `gl` from the bucket that holds it.
        let ends = ask(&raw, &tenant, at_ends, &lattice).await;
        let points = routed_answer.points();
        let want = spread(&ends.points(), &times, width, scale);
        failures.extend(compare(
            &format!("L1 (iii) {query}"),
            &only(&points, |x| x <= gl),
            &only(&want, |x| x <= gl),
            early,
        ));
        // (iv) each later step: no value (issue #836).
        let late_points = only(&points, |x| x > gl);
        let late_ok = late_points.is_empty();
        if !late_ok {
            failures.push(format!("{query} (iv): after {gl}: {late_points:?}"));
        }
        // (v) the answer is a rollup's.
        if !routed_answer.explain.rollup {
            failures.push(format!("{query} (v): exactness is not rollup"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "L1:\n{}", failures.join("\n"));
}

/// **L3 (issue #18): a week and three hours fill from their levels.**
/// Corpus D at the default levels. A 7-day request at step 10 m reads the
/// 7200 s level at its bucket ends; a 3-hour request at step 15 s the 60 s
/// level.
#[tokio::test(flavor = "multi_thread")]
async fn a_week_and_three_hours_fill_from_their_levels() {
    skip_unless_live!();
    let (built, day0) = D60_8
        .lease("a_week_and_three_hours_fill_from_their_levels")
        .await;
    let end = day0 + 8 * DAY;
    let routed = built.engine(true, None).await;
    let raw = built.engine(false, None).await;
    let tenant = no_tenant();
    let mut failures = Vec::new();

    let query = "rate(c_normal[10m15s])";
    let params = range(end - 7 * DAY - 10 * MIN, end - 10 * MIN, 10 * MIN);
    let (routed_answer, raw_answer) = futures::join!(
        ask(&routed, &tenant, query, &params),
        ask(&raw, &tenant, query, &params)
    );
    // Issue #810 (§3): nothing after the last step is read, so the steps
    // after the last 2 h bucket ending by it, `gl`, have one point or none
    // in their window and no value.
    let gl = end - 2 * HOUR;
    let to_gl = times_of(&params).into_iter().filter(|x| *x <= gl).count();
    for (labels, ts) in &per_series(&routed_answer) {
        if ts.len() != to_gl || ts.iter().any(|x| *x > gl) {
            failures.push(format!("7 d {labels}: {} times, want {to_gl}", ts.len()));
        }
    }
    let note = "metric_samples_7200s, use Counter, step 2h, range 2h (asked 10m15s)";
    if !routed_answer
        .stages("rollup_route")
        .iter()
        .any(|n| n == note)
    {
        failures.push(format!(
            "7 d: routes {:?}",
            routed_answer.stages("rollup_route")
        ));
    }
    failures.extend(compare(
        "L3 7 d",
        &only(&routed_answer.points(), |x| x <= gl),
        &only(&raw_answer.points(), |x| x <= gl),
        Cmp::P99(0.0254),
    ));

    let query = "max_over_time(g[1m])";
    let params = range(end - 3 * HOUR - 45_000, end - 15_000, 15_000);
    let routed_answer = ask(&routed, &tenant, query, &params).await;
    let times = times_of(&params);
    // Issue #810 (§3): the last three steps are in the minute bucket after
    // the last step, which is not read; their windows hold no built bucket.
    let to_gl: Vec<i64> = times.iter().copied().filter(|x| *x <= end - MIN).collect();
    for (labels, ts) in &per_series(&routed_answer) {
        if ts != &to_gl {
            failures.push(format!(
                "3 h {labels}: {} times, want {}",
                ts.len(),
                to_gl.len()
            ));
        }
    }
    if !routed_answer
        .stages("rollup_route")
        .iter()
        .any(|n| n.starts_with("metric_samples_60s,"))
    {
        failures.push(format!(
            "3 h: routes {:?}",
            routed_answer.stages("rollup_route")
        ));
    }
    let gl = end - MIN;
    let ends = ask(&raw, &tenant, query, &range(end - 3 * HOUR, gl, MIN)).await;
    failures.extend(compare(
        "L3 3 h",
        &only(&routed_answer.points(), |x| x <= gl),
        &only(&spread(&ends.points(), &times, MIN, 1.0), |x| x <= gl),
        Cmp::Bits,
    ));
    built.finish().await;
    assert!(failures.is_empty(), "L3:\n{}", failures.join("\n"));
}

/// **L7 (issue #18): a day level fills a week.** Corpus D with the 86400 s
/// level the resolution from 6 days; a request of 7 days less 1 hour at
/// step 1 h reads it at its bucket ends, every step at or before `end`.
#[tokio::test(flavor = "multi_thread")]
async fn a_day_level_fills_a_week() {
    skip_unless_live!();
    let day0 = today() - 8 * DAY;
    let end = day0 + 8 * DAY;
    let levels: (&[u32], &[u32]) = (
        pulsus_schema::DEFAULT_ROLLUP_LEVELS,
        &[10800, 57600, 259200, 518400],
    );
    let built = corpus_d(DB_L7.name(), levels, day0, 0..8).await;
    let routed = built.engine(true, None).await;
    let raw = built.engine(false, None).await;
    let tenant = no_tenant();
    let start = end - 7 * DAY + HOUR;
    let params = range(start, end, HOUR);
    let times = times_of(&params);
    let mut failures = Vec::new();
    for (query, at_ends, cmp) in [
        ("rate(c_normal[1h0m15s])", None, Cmp::P99(0.00308)),
        ("rate(c_sparse[1h0m15s])", None, Cmp::P99(0.0116)),
        (
            "max_over_time(g[1h])",
            Some("max_over_time(g[1d])"),
            Cmp::Bits,
        ),
    ] {
        let routed_answer = ask(&routed, &tenant, query, &params).await;
        let series = per_series(&routed_answer);
        if series.is_empty() {
            failures.push(format!("{query}: no series"));
        }
        for (labels, ts) in &series {
            if ts != &times {
                failures.push(format!(
                    "{query} {labels}: {} of {} times",
                    ts.len(),
                    times.len()
                ));
            }
        }
        if !routed_answer
            .stages("rollup_route")
            .iter()
            .any(|n| n.starts_with("metric_samples_86400s,"))
        {
            failures.push(format!(
                "{query}: routes {:?}",
                routed_answer.stages("rollup_route")
            ));
        }
        let want = match at_ends {
            Some(q) => {
                let ends = ask(&raw, &tenant, q, &range(end - 6 * DAY, end, DAY)).await;
                spread(&ends.points(), &times, DAY, 1.0)
            }
            None => ask(&raw, &tenant, query, &params).await.points(),
        };
        failures.extend(compare(
            &format!("L7 {query}"),
            &routed_answer.points(),
            &want,
            cmp,
        ));
    }
    built.finish().await;
    assert!(failures.is_empty(), "L7:\n{}", failures.join("\n"));
}

/// **L5 (issue #18): pushdown on the request's steps, and when filled.**
/// Corpus P with the pushed engine against the engine with the levels and
/// no pushdown. (a) A 6-hour request on its own minute steps pushes
/// through the 60 s level; (b) one at 30 s off the minute is filled, and
/// its bucket ends' read pushes on the minute (issue #18 part 2b); (c) a
/// day at step 2 m is filled with no newest steps: `rollup_lattice` first,
/// then the bucket ends' read with its pushed statement; (d) a week at 1 h
/// is the same, pushed at 7200 s.
#[tokio::test(flavor = "multi_thread")]
async fn pushdown_on_the_request_grid_and_when_filled() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("pushdown_on_the_request_grid_and_when_filled")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let query = "sum by (instance) (rate(p_rx_total[1m]))";
    let mut failures = Vec::new();

    // (a)
    let params = range(end - 6 * HOUR, end, MIN);
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let grid = format!("{} AS grid_start, 60000 AS grid_step", end - 6 * HOUR);
    if !on_answer.pushed().iter().any(|s| s.contains(&grid)) {
        failures.push(format!(
            "(a): no pushed statement on {grid}; declines {:?}",
            on_answer.declines()
        ));
    }
    failures.extend(compare(
        "L5 (a)",
        &on_answer.points(),
        &off_answer.points(),
        Cmp::P99(1e-12),
    ));

    // (b)
    let params = range(end - 6 * HOUR + 30_000, end - 30_000, 30_000);
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    if !on_answer.declines().is_empty()
        || !on_answer
            .pushed()
            .iter()
            .any(|s| s.contains("60000 AS grid_step"))
    {
        failures.push(format!(
            "(b): declines {:?}, pushed {:?}",
            on_answer.declines(),
            on_answer.pushed()
        ));
    }
    // Issue #810 (§3): corpus P's 60 s level is built to `end − 10 min`;
    // every step up to it has a value, and no later step
    // (`a_panel_at_a_level_ends_at_the_newest_built_bucket`).
    let built_to = end - 10 * MIN;
    let times: Vec<i64> = times_of(&params)
        .into_iter()
        .filter(|x| *x <= built_to)
        .collect();
    for (labels, ts) in &per_series(&on_answer) {
        if !times.iter().all(|x| ts.contains(x)) {
            failures.push(format!(
                "(b) {labels}: {} times, not every one of the {} to {built_to}",
                ts.len(),
                times.len()
            ));
        }
    }
    failures.extend(compare(
        "L5 (b)",
        &on_answer.points(),
        &off_answer.points(),
        Cmp::P99(1e-12),
    ));

    // (c)
    let query = "sum by (instance) (rate(p_rx_total[2m15s]))";
    let on_answer = ask(&on, &tenant, query, &range(end - DAY, end, 2 * MIN)).await;
    let names: Vec<(&str, &str)> = on_answer
        .explain
        .stages
        .iter()
        .map(|s| (s.name, s.sql.as_str()))
        .collect();
    let in_order = names.first().map(|s| s.0) == Some("rollup_lattice")
        && on_answer.declines().is_empty()
        && on_answer
            .pushed()
            .iter()
            .any(|s| s.contains("720000 AS grid_step"));
    if !in_order {
        failures.push(format!("(c): stages {names:?}"));
    }

    // (d) A week at 1 h, filled at 7200 s: the bucket ends' read pushes at
    // 7200 s.
    let query = "sum by (instance) (rate(p_rx_total[5m]))";
    let on_answer = ask(&on, &tenant, query, &range(end - 7 * DAY, end, HOUR)).await;
    let names: Vec<(&str, &str)> = on_answer
        .explain
        .stages
        .iter()
        .map(|s| (s.name, s.sql.as_str()))
        .collect();
    let in_order = names.first().map(|s| s.0) == Some("rollup_lattice")
        && on_answer.declines().is_empty()
        && on_answer
            .pushed()
            .iter()
            .any(|s| s.contains("7200000 AS grid_step"));
    if !in_order {
        failures.push(format!("(d): stages {names:?}"));
    }
    built.finish().await;
    assert!(failures.is_empty(), "L5:\n{}", failures.join("\n"));
}

/// **L4 (issue #18): queries off the lattice keep the request's steps.**
/// Corpus D's last two days, a 2-day request at step 2 m off the 12-minute
/// buckets: a query with a selector no level serves, one with an `@`, and
/// one whose offset no level's buckets end at are read at the request's
/// own steps, every time present.
#[tokio::test(flavor = "multi_thread")]
async fn queries_off_the_lattice_keep_the_request_grid() {
    skip_unless_live!();
    let (built, day0) = D60_2
        .lease("queries_off_the_lattice_keep_the_request_grid")
        .await;
    let end = day0 + 8 * DAY;
    let params = range(end - 2 * DAY + 6 * MIN, end, 2 * MIN);
    let times = times_of(&params);
    let routed = built.engine(true, None).await;
    let at = format!("rate(c_normal[5m] @ {})", (end - HOUR) / 1000);
    let mut failures = Vec::new();
    for query in [
        "rate(c_normal[5m]) / irate(c_normal[5m])",
        at.as_str(),
        "rate(c_normal[5m] offset 90s)",
    ] {
        let routed_answer = ask(&routed, &no_tenant(), query, &params).await;
        if routed_answer
            .explain
            .stages
            .iter()
            .any(|s| s.name == "rollup_lattice")
        {
            failures.push(format!("{query}: read at the bucket ends"));
        }
        let series = per_series(&routed_answer);
        if series.len() != 100 {
            failures.push(format!("{query}: {} series", series.len()));
        }
        for (labels, ts) in &series {
            if ts != &times {
                failures.push(format!(
                    "{query} {labels}: {} of {} times",
                    ts.len(),
                    times.len()
                ));
            }
        }
        if query.contains("irate")
            && !routed_answer
                .stages("rollup_route")
                .iter()
                .any(|n| n.starts_with("metric_samples_60s, use Counter, step 2m, range 5m"))
        {
            failures.push(format!(
                "{query}: routes {:?}",
                routed_answer.stages("rollup_route")
            ));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "L4:\n{}", failures.join("\n"));
}

/// **L8 (issue #18): a query that reads the step time keeps its steps.**
/// L4's corpus and request: `g * 0 + time()` is read at the request's own
/// steps, each value its time in seconds; `hour(g)` reads only values and
/// is read at the bucket ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_reads_the_step_time_keeps_its_steps() {
    skip_unless_live!();
    let (built, day0) = D60_2
        .lease("a_query_that_reads_the_step_time_keeps_its_steps")
        .await;
    let end = day0 + 8 * DAY;
    let params = range(end - 2 * DAY + 6 * MIN, end, 2 * MIN);
    let routed = built.engine(true, None).await;
    let lattice = |a: &Answer| a.explain.stages.iter().any(|s| s.name == "rollup_lattice");
    let time_answer = ask(&routed, &no_tenant(), "g * 0 + time()", &params).await;
    let hour_answer = ask(&routed, &no_tenant(), "hour(g)", &params).await;
    built.finish().await;
    assert!(
        !lattice(&time_answer),
        "g * 0 + time(): {:?}",
        time_answer.explain.stages
    );
    let points = time_answer.points();
    assert_eq!(
        points.len(),
        100 * times_of(&params).len(),
        "every time of every series"
    );
    for ((labels, time), value) in &points {
        assert_eq!(
            value.to_bits(),
            (*time as f64 / 1000.0).to_bits(),
            "{labels} at {time}: its time in seconds"
        );
    }
    assert!(
        lattice(&hour_answer),
        "hour(g): {:?}",
        hour_answer.explain.stages
    );
}

/// One row of RR: the case, its request, the range asked, the level and
/// the last bucket end, and the p99 per counter kind.
type RoundedCase = (
    &'static str,
    MetricQueryParams,
    &'static str,
    i64,
    i64,
    [f64; 4],
);

/// **RR (issue #18): a rounded range is within its distance.** Corpus D
/// over eight days at the default levels. The three measured cases, each
/// `start` on its step and off the level's buckets: `rate` and `increase`
/// on each counter kind against no levels at the range asked, over the
/// times to the last bucket end. The route note names the level, and the
/// p99 distance is at most the measured one rounded up.
#[tokio::test(flavor = "multi_thread")]
async fn a_rounded_range_is_within_its_distance() {
    skip_unless_live!();
    let (built, day0) = D60_8.lease("a_rounded_range_is_within_its_distance").await;
    let end = day0 + 8 * DAY;
    let rows: [RoundedCase; 3] = [
        (
            "6 h",
            range(end - 6 * HOUR + 20_000, end, 20_000),
            "1m",
            60,
            end,
            [0.0618, 0.00363, 1.22, 1.01],
        ),
        (
            "2 d",
            range(end - 2 * DAY + 2 * MIN, end, 2 * MIN),
            "2m15s",
            720,
            end,
            [0.125, 0.0212, 0.129, 0.216],
        ),
        (
            "7 d",
            range(end - 7 * DAY - 10 * MIN, end - 10 * MIN, 10 * MIN),
            "10m15s",
            7200,
            end - 2 * HOUR,
            [0.0254, 0.00219, 1.00, 0.0571],
        ),
    ];
    let kinds = ["c_normal", "c_fast", "c_stop", "c_sparse"];
    let mut table = Vec::new();
    let mut over = Vec::new();
    for (case, params, asked, level, gl, limits) in rows {
        for (metric, limit) in kinds.into_iter().zip(limits) {
            for function in ["rate", "increase"] {
                let query = format!("{function}({metric}[{asked}])");
                let (routed_answer, raw_answer) = both(&built, &query, &params, None).await;
                let route = routed_answer.stages("rollup_route");
                let head = format!("metric_samples_{level}s, use Counter, ");
                assert!(
                    route.iter().any(|n| n.starts_with(&head)),
                    "{case} {query}: {route:?}"
                );
                let apart = distances(
                    &only(&routed_answer.points(), |x| x <= gl),
                    &only(&raw_answer.points(), |x| x <= gl),
                );
                let (p99, max) = p99_max(&apart);
                table.push(format!(
                    "{case} {query}: n {} p99 {p99:e} max {max:e} (at most {limit:e})",
                    apart.len()
                ));
                if p99 > limit {
                    over.push(format!("{case} {query}: p99 {p99:e} above {limit:e}"));
                }
            }
        }
    }
    for line in &table {
        println!("RR {line}");
    }
    built.finish().await;
    assert!(over.is_empty(), "{over:?}");
}

static DB_KEPT: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_kept");

/// **B4 (issue #743 part B): a level older than raw answers.** Levels `60,
/// 720`, `R` = 2, the levels kept `2` and `10` days. Corpus D's series
/// registered for the UTC day `d0`, five days back, and hand-made 720 s
/// rows for its `g` series over that day with one run row, all after
/// `OPTIMIZE … FINAL`. `avg_over_time(g[12m])` over the day at step 12 m
/// reads the 720 s level and answers each row's `sum ÷ count`; the series
/// resolve by SQL, the label cache's window being one day.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_older_than_raw_answers() {
    skip_unless_live!();
    let db = DB_KEPT.name();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let ctx = RenderCtx {
        rollup_levels: vec![60, 720],
        rollup_ranges: vec![60, 86400],
        rollup_retention_days: vec![2, 10],
        ..RenderCtx::for_tests(db, 2)
    };
    fresh(&bootstrap, &ctx).await;
    let admin = ChClient::new(test_config(db)).await.expect("connect");
    let d0 = today() - 5 * DAY;
    exec(&admin, &corpus_d_series(db)).await;
    exec(&admin, &corpus_d_registrations(db, d0, 24)).await;
    exec(
        &admin,
        &format!(
            "INSERT INTO {db}.metric_samples_720s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, flags, built_at) \
             SELECT 0, '', fp, {d0} + toInt64(j.number + 1) * 720000, {d0} + toInt64(j.number + 1) * 720000 - 1000, \
                    toFloat64(s), toFloat64(s), toFloat64(s), toFloat64(s * 1000 + j.number + 1), \
                    toUInt32(1 + (s + j.number + 1) % 4), 0, 0, 0 \
             FROM {db}.rd_series, numbers(120) AS j WHERE metric = 'g'"
        ),
    )
    .await;
    exec(
        &admin,
        &format!(
            "INSERT INTO {db}.metric_samples_720s (kind, org_id, fingerprint, t_end, t_last, built_at) \
             VALUES (1, '', 0, {}, {d0}, 0)",
            d0 + DAY
        ),
    )
    .await;
    for table in ["metric_samples_720s", "metric_series", "metric_labels"] {
        exec(&admin, &format!("OPTIMIZE TABLE {db}.{table} FINAL")).await;
    }

    let mut cfg = cache_config(db);
    cfg.window_ms = DAY;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &admin, db, &ctx.dist_suffix, None)
        .await
        .expect("level discovery");
    let engine = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache,
        engine_config(db),
    )
    .without_push()
    .with_rollup_levels(slot);
    let answer = ask(
        &engine,
        &no_tenant(),
        "avg_over_time(g[12m])",
        &range(d0, d0 + DAY, 12 * MIN),
    )
    .await;

    let mut want = BTreeMap::new();
    for second in 160..260i64 {
        for j in 1..=120i64 {
            let labels = vec![("s".to_string(), second.to_string())];
            let value = (second * 1000 + j) as f64 / (1 + (second + j) % 4) as f64;
            want.insert(
                (format!("{labels:?}"), d0 + j * 720_000),
                format!("{:016x}", value.to_bits()),
            );
        }
    }
    assert_eq!(want.len(), 12_000);
    assert_eq!(
        answer.cells(),
        want,
        "each 720 s row's sum ÷ count, no point at d0"
    );
    let routes = answer.stages("rollup_route");
    assert!(
        routes.iter().any(|n| n.starts_with("metric_samples_720s,")),
        "the 720 s level answers: {routes:?}"
    );
    let resolved = answer
        .explain
        .stages
        .iter()
        .find(|s| s.name == "series_resolution")
        .expect("series_resolution");
    assert!(
        resolved.sql.starts_with("SELECT"),
        "the series resolve by SQL: {resolved:?}"
    );
    drop_database(&bootstrap, db).await;
}

static DB_T863: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t863");

/// **Issue #863: a rate over the 720 s level does not spike on rounding.**
/// Two hand-made 720 s rows of one counter whose running total sits where
/// `c + inc − inc` rounds one unit in the last place below `c`, and one run
/// row over them. `sum(rate(c863[24m]))` over the day at step 12 min, pushed
/// (the grouped statement) and in process: the step whose window holds both
/// rows is the second row's increase over its window, about 0.23, and no
/// step reads the drop as a counter reset.
#[tokio::test(flavor = "multi_thread")]
async fn a_rate_over_the_720s_level_does_not_read_rounding_as_a_reset() {
    skip_unless_live!();
    let db = DB_T863.name();
    let d0 = today() - DAY;
    let fp = "toUInt128('24000000000000000000000000000000863001')";
    let land = vec![format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'c863', {fp}, \
                toInt64({}) + toInt64(number) * {HOUR} + 1000, '{{\"job\":\"c863\"}}', 0 FROM numbers(72)",
        d0 - DAY
    )];
    let (bootstrap, admin, ctx) = first_only(db, (&[60, 720], &[60, 86400]), &land, d0, d0).await;
    let (e1, e2) = (d0 + 11 * 720_000, d0 + 12 * 720_000);
    exec(
        &admin,
        &format!(
            "INSERT INTO {db}.metric_samples_720s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, flags, built_at) VALUES \
             (0, '', {fp}, {e1}, {}, 553667.7400000001, 0, 0, 0, 48, 167.01000000000204, 0, 0), \
             (0, '', {fp}, {e2}, {}, 553834.55, 0, 0, 0, 48, 166.80999999999767, 0, 0), \
             (1, '', 0, {}, {}, 0, 0, 0, 0, 0, 0, 0, 0)",
            e1 - 5_000,
            e2 - 5_000,
            d0 + DAY,
            d0 - DAY,
        ),
    )
    .await;
    let built = warm(bootstrap, admin, ctx, &[]).await;
    let query = "sum(rate(c863[24m]))";
    let params = range(d0, d0 + DAY, 12 * MIN);
    let tenant = no_tenant();
    let mut failures = Vec::new();
    for (name, pushed) in [("pushed", true), ("in process", false)] {
        let engine = if pushed {
            built.pushed_engine(None).await
        } else {
            built.engine(true, None).await
        };
        let answer = ask(&engine, &tenant, query, &params).await;
        if pushed && answer.pushed().is_empty() {
            failures.push(format!("{name}: not pushed: {:?}", answer.declines()));
        }
        let points = answer.points();
        for ((_, at), value) in &points {
            if !(*value > 0.0 && *value < 0.25) {
                failures.push(format!("{name} at {at}: {value}"));
            }
        }
        match points
            .iter()
            .find(|((_, at), _)| *at == e2)
            .map(|(_, v)| *v)
        {
            Some(v) if (v - 0.233).abs() < 0.005 => {}
            got => failures.push(format!("{name} at {e2}: {got:?}, want about 0.23")),
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "#863:\n{}", failures.join("\n"));
}

// ------------------------------------------ issue #579 part 4, corpus P

/// The panel part 4 was measured on: shape C over two counters read from
/// the 60 s level.
const PANEL: &str = "sum by (instance) (rate(p_rx_total[2m15s]) + rate(p_tx_total[2m15s]))";

/// Corpus P's last time: a whole hour, an hour ago.
fn p_end() -> i64 {
    (now_ms() / HOUR) * HOUR - HOUR
}

/// Corpus P (part 4, plan section 12) ending at `end`: `p_rx_total` and
/// `p_tx_total` over `instance` × `device` = 4 × 6, less tx `{i3,d5}` and rx
/// `{i2,d4}`, scraped every 15 s with corpus D's jitter for 50 hours, and
/// the series e1 to e13 of that table. A series' `key` is `rx`/`tx`, its
/// instance and its device: `rxi0d1`.
///
/// Issue #18 part 2a: `p2` (corpus P2 only) resets rx `{i3,d1}` to 0 at
/// `end − 22 h` and at `end − 13 h 50 min`, and adds rx `{i9,d0}`, one sample a 720 s bucket at
/// its start plus 1 ms, valued `−1e6 + 7k` at the `k`-th: each 720 s row's
/// `t_last` is its start point's time, and `c − inc < c` while their bits
/// order the other way.
fn corpus_p_land(db: &str, end: i64, p2: bool) -> Vec<String> {
    let lo = end - 50 * HOUR;
    let stale = "reinterpretAsFloat64(toUInt64(9218868437227405314))";
    let series = format!(
        "CREATE TABLE {db}.rp_series ENGINE = Memory AS \
         SELECT metric, inst, dev, key, seed, labels, fp FROM ( \
           SELECT metric, concat('i', toString(ii)) AS inst, concat('d', toString(di)) AS dev, \
                  concat(if(metric = 'p_rx_total', 'rx', 'tx'), inst, dev) AS key, \
                  toUInt32(if(key = 'txi2d0', 12, if(metric = 'p_rx_total', 0, 24) + ii * 6 + di)) AS seed, \
                  if(ii = 3, concat('{{\"__unit__\":\"bytes\",\"device\":\"', dev, '\",\"instance\":\"', inst, '\"}}'), \
                     concat('{{\"device\":\"', dev, '\",\"instance\":\"', inst, '\"}}')) AS labels, \
                  concat(metric, unhex('FF'), labels, unhex('FF')) AS buf, \
                  bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                        bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                               toUInt128('79228162514264337593543950335'))) AS fp \
           FROM (SELECT arrayJoin(['p_rx_total', 'p_tx_total']) AS metric) \
           ARRAY JOIN [0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3] AS ii, \
                      [0, 1, 2, 3, 4, 5, 0, 1, 2, 3, 4, 5, 0, 1, 2, 3, 4, 5, 0, 1, 2, 3, 4, 5] AS di) \
         WHERE key NOT IN ('txi3d5', 'rxi2d4')"
    );
    // Issue #18 part 2a: rx `{i9,d0}`, by the same ID formula.
    let i9 = format!(
        "INSERT INTO {db}.rp_series \
         SELECT metric, inst, dev, key, seed, labels, fp FROM ( \
           SELECT 'p_rx_total' AS metric, 'i9' AS inst, 'd0' AS dev, 'rxi9d0' AS key, toUInt32(48) AS seed, \
                  concat('{{\"device\":\"', dev, '\",\"instance\":\"', inst, '\"}}') AS labels, \
                  concat(metric, unhex('FF'), labels, unhex('FF')) AS buf, \
                  bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                        bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                               toUInt128('79228162514264337593543950335'))) AS fp)"
    );
    let registrations = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({lo}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
         FROM {db}.rp_series, numbers(50) AS n"
    );
    // Each counter: `base` until its first reset, then 0, plus the
    // increments before each sample in its segment. e5 steps 0.1 to 0.4
    // near 1e15; e10 is constant; e9 is rx `{i2,d0}`'s twin by its seed.
    let samples = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, t, \
                if(nan_here, nan, base * (seg = 0) + sum(inc) OVER (PARTITION BY fp, seg ORDER BY i \
                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)) AS v \
         FROM ( \
           SELECT metric, fp, key, i, t, \
             multiIf(key IN ('rxi0d1', 'rxi1d5'), 1e9, key = 'rxi1d1', 1e15, key IN ('rxi0d0', 'rxi1d3'), 0., \
                     key = 'txi2d1', 500., 1000. * (seed + 1)) AS base, \
             multiIf(key = 'rxi1d1', 0.1 * toFloat64(1 + cityHash64(seed, i) % 4), key = 'txi2d1', 0., \
                     toFloat64(1 + cityHash64(seed, i) % 10)) AS inc, \
             multiIf(key = 'rxi0d1', toUInt8(t >= {e2}), key = 'rxi1d5', toUInt8(t >= {e12}), \
                     key = 'rxi1d2', toUInt8(t >= {e6}) + toUInt8(t >= {e6b}), {reset}toUInt8(0)) AS seg, \
             (key = 'rxi0d3' AND i = {i4}) OR (key = 'rxi1d0' AND i = {i4b}) AS nan_here \
           FROM ( \
             SELECT s.metric AS metric, s.fp AS fp, s.key AS key, s.seed AS seed, toInt64(n.number) AS i, \
                    toInt64({lo}) + 15000 * i + (100 + (7919 * seed) % 14800) + (toInt64((7 * seed + 13 * i) % 201) - 100) AS t \
             FROM {db}.rp_series AS s, numbers({sample_count}) AS n) \
           WHERE t <= {end} \
             AND NOT (key = 'rxi0d0' AND t < {e1}) \
             AND NOT (key = 'rxi0d2' AND t > {e3} - 60000 AND t <= {e3}) \
             AND NOT (key = 'rxi1d0' AND i < {i4b}) \
             AND NOT (key = 'rxi1d3' AND t < {e7}) \
             AND NOT (key = 'rxi1d4' AND t >= {e8}) \
             AND NOT (key = 'rxi3d4' AND t > {e13} - 240000){no_i9})",
        e1 = end - 20 * HOUR,
        e2 = end - DAY - 4 * MIN - 30_000,
        e3 = end - 15 * HOUR,
        i4 = (end - 12 * HOUR - lo) / SCRAPE,
        i4b = (end - DAY - 9 * MIN - lo) / SCRAPE,
        e6 = end - 9 * HOUR,
        e6b = end - 9 * HOUR + MIN,
        e7 = end - 5 * MIN,
        e8 = end - 3 * HOUR,
        e12 = end - 15 * HOUR + 351 * MIN + 30_000,
        e13 = end - DAY - 8 * MIN,
        sample_count = 50 * HOUR / SCRAPE,
        reset = if p2 {
            format!(
                "key = 'rxi3d1', toUInt8(t >= {}) + toUInt8(t >= {}), ",
                end - 22 * HOUR,
                end - 13 * HOUR - 50 * MIN
            )
        } else {
            String::new()
        },
        no_i9 = if p2 { " AND key != 'rxi9d0'" } else { "" },
    );
    // e3's minute holds only a stale marker; e8 and e13 end on one.
    let markers = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, s.metric, s.fp, x.t, {stale} \
         FROM (SELECT * FROM values('k String, t Int64', ('rxi0d2', {}), ('rxi1d4', {}), ('rxi3d4', {}))) AS x \
         JOIN {db}.rp_series AS s ON s.key = x.k",
        end - 15 * HOUR - 30_000,
        end - 3 * HOUR,
        end - DAY - 8 * MIN,
    );
    if !p2 {
        return vec![series, registrations, samples, markers];
    }
    let i9_samples = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, s.metric, s.fp, \
                toInt64({lo}) + toInt64(n.number) * 720000 + 1, -1e6 + 7 * toFloat64(n.number) \
         FROM {db}.rp_series AS s, numbers({}) AS n WHERE s.key = 'rxi9d0'",
        50 * HOUR / 720_000
    );
    vec![series, i9, registrations, samples, markers, i9_samples]
}

/// Corpus P built at the default levels to `end − 10 min`, its 60 s
/// coverage cut over `(end − 6 h, end − 5 h 30 m]`.
async fn corpus_p(db: &str, end: i64) -> Built {
    let built = build(
        db,
        DEFAULTS,
        &corpus_p_land(db, end, false),
        end - 50 * HOUR,
        end - 10 * MIN,
        &[],
    )
    .await;
    cut_runs(
        &built.admin,
        db,
        60,
        end - 6 * HOUR,
        end - 5 * HOUR - 30 * MIN,
    )
    .await;
    built
}

/// The two engines' answers to `query`, pushed first, and a failure line
/// unless they are equal as bits and the pushed one pushed a node: one
/// reading every level table the in-process route's `rollup_piece` stages
/// say served it, and then with no `rollup_piece`.
async fn pushed_against_in_process(
    on: &MetricsEngine,
    off: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
) -> (Answer, Answer, Vec<String>) {
    let tenant = no_tenant();
    let (on_answer, off_answer) = futures::join!(
        ask(on, &tenant, query, params),
        ask(off, &tenant, query, params)
    );
    let mut failures = Vec::new();
    let (ca, cb) = (vector_or_matrix(&on_answer), vector_or_matrix(&off_answer));
    if cb.is_empty() {
        failures.push(format!(
            "{query} at {params:?}: the in-process answer is empty"
        ));
    }
    if ca != cb {
        let first = cb
            .iter()
            .find(|(k, v)| ca.get(*k) != Some(*v))
            .map(|(k, v)| format!("{k:?}: in process {v}, pushed {:?}", ca.get(k)));
        failures.push(format!(
            "{query} at {params:?}: {} cells pushed, {} in process; first difference {first:?}",
            ca.len(),
            cb.len()
        ));
    }
    let pushed = on_answer.pushed();
    if pushed.is_empty() {
        failures.push(format!(
            "{query} at {params:?}: no pushed_aggregate statement; declines {:?}",
            on_answer.declines()
        ));
    }
    // Issue #967: a statement that reads a level table works on its rows.
    for sql in &pushed {
        if reads_a_level(sql)
            && (!sql.contains("AS ft")
                || sql.contains("arraySort(x -> (x.1, x.2, reinterpretAsUInt64(x.4)"))
        {
            failures.push(format!(
                "{query} at {params:?}: a level statement not in the rows form:\n{sql}"
            ));
        }
    }
    // Issue #967: the two answers as returned, series and labels in order.
    let (ra, rb) = (
        as_returned(&on_answer.result),
        as_returned(&off_answer.result),
    );
    if ra != rb {
        let first = ra.iter().zip(&rb).position(|(x, y)| x != y);
        failures.push(format!(
            "{query} at {params:?}: not equal as returned ({} series pushed, {} in process); \
             first difference at series {first:?}",
            ra.len(),
            rb.len()
        ));
    }
    // Issue #967: no annotation on either route; a float `rate` or
    // `increase` emits none.
    let (na, nb) = (
        on_answer.annotations.base_messages(),
        off_answer.annotations.base_messages(),
    );
    if na != (vec![], vec![]) || nb != (vec![], vec![]) {
        failures.push(format!(
            "{query} at {params:?}: annotations, pushed {na:?}, in process {nb:?}"
        ));
    }
    if !off_answer.stages("rollup_route").is_empty() {
        let tables = served_tables(&off_answer);
        if tables.is_empty() {
            failures.push(format!(
                "{query} at {params:?}: in process, no level served"
            ));
        }
        for table in tables {
            if !pushed
                .iter()
                .any(|s| s.contains(&format!("FROM {table}\n")))
            {
                failures.push(format!(
                    "{query} at {params:?}: the pushed statement does not read {table}"
                ));
            }
        }
        if !on_answer.stages("rollup_piece").is_empty() {
            failures.push(format!(
                "{query} at {params:?}: rollup pieces beside the push"
            ));
        }
    }
    (on_answer, off_answer, failures)
}

/// Issue #967: whether `sql` reads a level table, `FROM metric_samples_<n>s`.
fn reads_a_level(sql: &str) -> bool {
    sql.match_indices("FROM metric_samples_").any(|(i, found)| {
        let rest = &sql[i + found.len()..];
        let digits = rest.chars().take_while(char::is_ascii_digit).count();
        digits > 0 && rest[digits..].starts_with('s')
    })
}

/// Issue #967: an answer as returned: its series in order, each with its
/// labels in order and every value by its bits. One that is not a number is
/// told as that alone: the sign of `0 / 0` is the processor's, and no client
/// is sent it.
fn as_returned(result: &QueryResult) -> Vec<String> {
    fn bits(value: f64) -> String {
        match value.is_nan() {
            true => "NaN".to_string(),
            false => format!("{:016x}", value.to_bits()),
        }
    }
    fn hof(value: &HistOrFloat) -> String {
        match value {
            HistOrFloat::Float(float) => bits(*float),
            HistOrFloat::Hist(h) => format!("{h:?}"),
        }
    }
    match result {
        QueryResult::Vector(v) => v
            .iter()
            .map(|sample| format!("{:?} {}", sample.labels, bits(sample.value)))
            .collect(),
        QueryResult::Matrix(series_list) => series_list
            .iter()
            .map(|series| {
                let pts: Vec<String> = series
                    .points
                    .iter()
                    .map(|(time, value)| format!("{time}:{}", bits(*value)))
                    .collect();
                format!("{:?} {}", series.labels, pts.join(","))
            })
            .collect(),
        QueryResult::VectorHist(v) => v
            .iter()
            .map(|s| format!("{:?} {}", s.labels, hof(&s.value)))
            .collect(),
        QueryResult::MatrixHist(series_list) => series_list
            .iter()
            .map(|series| {
                let pts: Vec<String> = series
                    .points
                    .iter()
                    .map(|(t, v)| format!("{t}:{}", hof(v)))
                    .collect();
                format!("{:?} {}", series.labels, pts.join(","))
            })
            .collect(),
        QueryResult::Scalar(value) => vec![format!("scalar {}", bits(*value))],
        other => panic!("unexpected result shape: {other:?}"),
    }
}

/// Issue #18 part 2a: the level tables an answer's `rollup_piece` notes
/// say served something (`metric_samples_720s.inc served (a, b]`).
fn served_tables(answer: &Answer) -> std::collections::BTreeSet<String> {
    answer
        .stages("rollup_piece")
        .iter()
        .filter_map(|n| n.split_once(" served (").map(|(head, _)| head))
        .filter_map(|head| head.split_once('.').map(|(t, _)| t.to_string()))
        .collect()
}

/// The aggregations the database computes over a range function.
const AGGREGATIONS: [&str; 9] = [
    "sum", "avg", "count", "min", "max", "group", "stddev", "stdvar", "quantile",
];

/// `agg`, its grouping and what it is over, `quantile` with 0.9.
fn aggregated(agg: &str, grouping: &str, over: &str) -> String {
    let param = if agg == "quantile" { "0.9, " } else { "" };
    format!("{agg} {grouping}({param}{over})")
}

/// **T1 (issue #579 part 4): shape A over the 60 s level answers as in
/// process.** Every aggregation, `rate` and `increase`, three groupings and
/// two ranges, over 15 h at 2 m, 6 h at 1 m and an instant at `end − 1 h`.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_rate_aggregate_answers_as_in_process() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("a_level_rate_aggregate_answers_as_in_process")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let windows = [
        range(end - 15 * HOUR, end, 2 * MIN),
        range(end - 6 * HOUR, end, MIN),
        range(end - HOUR, end - HOUR, 0),
    ];
    let mut failures = Vec::new();
    for agg in AGGREGATIONS {
        for function in ["rate", "increase"] {
            for grouping in ["by (instance) ", "without (device) ", ""] {
                for range_text in ["2m15s", "5m"] {
                    let query = aggregated(
                        agg,
                        grouping,
                        &format!("{function}(p_rx_total[{range_text}])"),
                    );
                    for window in &windows {
                        failures
                            .extend(pushed_against_in_process(&on, &off, &query, window).await.2);
                    }
                }
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T1:\n{}", failures.join("\n"));
}

/// How the pushed answer to `query` differs from the in-process one: their
/// series in order, labels, every value's bits, annotations. Then the
/// evaluator's number of series, and the reads of a selector's own rows
/// beside the pushed nodes.
async fn shift_failures(
    on: &MetricsEngine,
    off: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
) -> (Vec<String>, usize, Vec<String>) {
    let tenant = no_tenant();
    let expr = parse(query).expect("parse");
    let answers = futures::join!(
        on.query_explained(&tenant, &expr, params),
        off.query_explained(&tenant, &expr, params)
    );
    let ((result, annotations, explain), (evaluated, base_annotations, _)) = match answers {
        (Ok(pushed), Ok(evaluated)) => (pushed, evaluated),
        // A selector the cache refuses is refused by both.
        (Err(pushed), Err(evaluated)) if format!("{pushed:?}") == format!("{evaluated:?}") => {
            return (Vec::new(), 0, Vec::new());
        }
        (pushed, evaluated) => {
            return (
                vec![format!(
                    "{query}: pushed {:?}, in process {:?}",
                    pushed.err(),
                    evaluated.err()
                )],
                0,
                Vec::new(),
            );
        }
    };
    let window = (params.start_ms, params.end_ms, params.step_ms);
    let mut failures = Vec::new();
    let (pushed, evaluated) = (as_returned(&result), as_returned(&evaluated));
    if pushed != evaluated {
        let first = pushed.iter().zip(&evaluated).find(|(x, y)| x != y);
        let text = format!("{first:?}").chars().take(600).collect::<String>();
        failures.push(format!(
            "{query} at {window:?}: {} series pushed, {} in process, first {text}",
            pushed.len(),
            evaluated.len()
        ));
    }
    if annotations.base_messages() != base_annotations.base_messages() {
        failures.push(format!("{query} at {window:?}: the annotations differ"));
    }
    let read_in: Vec<String> = explain
        .stages
        .iter()
        .filter(|stage| {
            ["sample_fetch", "combined_read", "rollup_piece"].contains(&stage.name)
                || stage.sql.starts_with("declined")
        })
        .map(|stage| {
            format!(
                "{} {}",
                stage.name,
                stage.sql.chars().take(60).collect::<String>()
            )
        })
        .collect();
    (failures, evaluated.len(), read_in)
}

/// [`shift_failures`] of every case, the number of them with series, and the
/// read-ins of those.
async fn shifted_answers(
    on: &MetricsEngine,
    off: &MetricsEngine,
    cases: &[(String, &MetricQueryParams)],
) -> (Vec<String>, usize, Vec<String>) {
    let asked: Vec<_> = futures::StreamExt::collect(futures::StreamExt::buffer_unordered(
        futures::stream::iter(cases.iter().map(|(query, window)| async move {
            (query, shift_failures(on, off, query, window).await)
        })),
        4,
    ))
    .await;
    let (mut failures, mut answered, mut read_in) = (Vec::new(), 0, Vec::new());
    for (query, (differs, series, reads)) in asked {
        failures.extend(differs);
        // A list of no series at a level asks its read for the built point.
        if series > 0 {
            answered += 1;
            if !reads.is_empty() {
                read_in.push(format!("{query}: read in: {reads:?}"));
            }
        }
    }
    (failures, answered, read_in)
}

/// **T-P7b-L4** (issue #989 step P7b): the histograms counted are the shifted
/// window's. `c{s="m"}` holds histograms for its first two hours and floats
/// after: a window without them now has them two hours back, and the other
/// way. Raw and at the first level, alone, joined and beside another node.
#[tokio::test(flavor = "multi_thread")]
async fn a_shifted_window_counts_its_own_histograms() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_shifted_window_counts_its_own_histograms")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let forms = [
        "sum(rate(c{s=\"m\"}[5m]{s}))",
        "sum by (s) (c{s=\"m\"}{s})",
        "max(c{s=~\"m|f\"}{s})",
        "count by (s) (increase(c[5m]{s}))",
        "sum(rate(d{s=\"f\"}[5m]) / on () rate(c{s=\"m\"}[5m]{s}))",
        "sum(rate(c{s=\"m\"}[5m])) / sum(rate(c{s=\"m\"}[5m]{s}))",
        // Numbers inside too: a histogram gives the samples, whatever the op.
        "count(c{s=\"m\"}{s} * 8)",
        "max(c{s=~\"m|f\"}{s} / 1024 > 0)",
        "sum by (s) (rate(c[5m]{s}) * 8)",
        "stddev(c{s=~\"m|f\"}{s})",
        "stdvar(rate(c[5m]{s}))",
        "quantile(0.9, rate(c{s=~\"m|f\"}[5m]{s}))",
    ];
    let shifts = ["", " offset 2h", " offset -2h", " @ end()", " @ start()"];
    let windows = [
        range(end - HOUR, end - 10 * MIN, MIN),
        range(end - 3 * HOUR, end - 130 * MIN, MIN),
        range(end - 210 * MIN, end - 20 * MIN, MIN),
        range(end - 10 * MIN, end - 10 * MIN, 0),
    ];
    let mut cases = Vec::new();
    for window in &windows {
        for form in forms {
            for shift in shifts {
                cases.push((form.replace("{s}", shift), window));
            }
        }
    }
    let (failures, answered, read_in) = shifted_answers(&on, &off, &cases).await;
    let pushed = answered - read_in.len();
    println!(
        "T-P7b-L4: {} requests, {answered} with series, {pushed} with none read in",
        cases.len()
    );
    built.finish().await;
    assert!(failures.is_empty(), "T-P7b-L4:\n{}", failures.join("\n"));
    assert!(read_in.len() >= 60 && pushed >= 60, "{read_in:?}");
}

/// **T-P7b-L1** (issue #989 step P7b): every form over a selector with
/// `offset`, `@` or both answers as in process, and reads no selector in:
/// the instant and range forms, listed, by a name regex and by no name;
/// joins of two shifts, one shift and none, one pinned and one not; an
/// aggregate read at every step as a parameter; raw, at a level, filled from
/// its buckets, one step, and an instant. The shifts move the window's edges
/// by milliseconds, past the newest sample, before the first, and off the
/// level's buckets.
#[tokio::test(flavor = "multi_thread")]
async fn a_shifted_selector_answers_as_in_process() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("a_shifted_selector_answers_as_in_process")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let at = |ms: i64| format!(" @ {}.{:03}", ms.div_euclid(1_000), ms.rem_euclid(1_000));
    let shifts = [
        " offset 1h".to_string(),
        " offset 3600007ms".to_string(),
        " offset -7ms".to_string(),
        " offset 90s".to_string(),
        " offset -5m".to_string(),
        " offset 49h".to_string(),
        " offset 100y".to_string(),
        at(end - 5 * HOUR),
        at(end - 5 * HOUR + 7),
        format!("{} offset 1h", at(end - 5 * HOUR)),
        format!("{} offset -1h", at(end + 30 * MIN)),
        " @ start()".to_string(),
        " @ end()".to_string(),
    ];
    let forms = [
        "sum by (instance) (p_rx_total{s})",
        "avg without (device) (p_rx_total{s})",
        "count(p_rx_total{s})",
        "max by (device) (p_rx_total{s})",
        "sum({__name__=~\"p_.x_total\"}{s})",
        "min by (instance) ({device=\"d1\"}{s})",
        "sum by (instance) (rate(p_rx_total[5m]{s}))",
        "avg(increase(p_rx_total[2m15s]{s}))",
        "group without (device) (irate(p_rx_total[5m]{s}))",
        "sum(rate({__name__=~\"p_.x_total\"}[5m]{s}))",
        "max by (instance) (rate({device=\"d1\"}[5m]{s}))",
        "sum by (instance) (rate(p_rx_total[5m]) / rate(p_rx_total[5m]{s}))",
        "sum by (instance) (rate(p_rx_total[5m]{s}) - rate(p_tx_total[5m]))",
        "sum(rate(p_rx_total[5m]{s}) + rate(p_tx_total[5m]{s}))",
        "avg by (device) (rate(p_rx_total[5m]{s}) > rate(p_tx_total[5m] @ end()))",
        "sum(rate(p_rx_total[5m] @ start()) / on(instance, device) irate(p_tx_total[5m]{s}))",
        "sum by (instance) (rate(p_rx_total[5m])) / sum by (instance) (rate(p_rx_total[5m]{s}))",
        "topk(scalar(count(count by (device) (p_rx_total{s}))) - 4, sum by (device) (p_tx_total))",
        "sum by (instance) (p_rx_total{s} * 8)",
        "count(p_rx_total{s} / 1024 > 5)",
        "sum(rate(p_rx_total[5m]{s}) * 8)",
        "avg by (instance) (8 / rate(p_rx_total[5m]{s}) != 3)",
        "stddev by (instance) (p_rx_total{s})",
        "stdvar by (device) (rate(p_rx_total[5m]{s}))",
        "quantile without (device) (0.9, p_rx_total{s} * 8)",
        "quantile(0.5, rate(p_rx_total[5m]) / rate(p_rx_total[5m]{s}))",
    ];
    let windows = [
        range(end - HOUR, end, MIN),
        range(end - 30 * MIN - 7, end - 7, 15_000),
        range(end - 6 * HOUR, end, MIN),
        range(end - 6 * HOUR + 30_000, end - 30_000, 30_000),
        range(end - HOUR, end - HOUR, MIN),
        range(end - HOUR, end - HOUR, 0),
    ];
    let cases: Vec<(String, &MetricQueryParams)> = windows
        .iter()
        .flat_map(|window| {
            let shifts = &shifts;
            forms.iter().flat_map(move |form| {
                shifts
                    .iter()
                    .map(move |shift| (form.replace("{s}", shift), window))
            })
        })
        .collect();
    // `topk`, and its parameter's `count` over another aggregate, are worked
    // out here and say so; every other aggregate is a node.
    let (outer, nodes): (Vec<_>, Vec<_>) = cases
        .iter()
        .cloned()
        .partition(|(query, _)| query.starts_with("topk("));
    let (mut failures, mut answered, read_in) = shifted_answers(&on, &off, &nodes).await;
    failures.extend(read_in);
    let (differ, outer_answered, read_in) = shifted_answers(&on, &off, &outer).await;
    failures.extend(differ);
    answered += outer_answered;
    let said = format!(
        "read in: {:?}",
        ["pushed_aggregate declined: Aggregation"; 2]
    );
    if outer_answered == 0 || read_in.len() != outer_answered {
        failures.push(format!(
            "topk: {} of {outer_answered} say why they are read in",
            read_in.len()
        ));
    }
    failures.extend(read_in.into_iter().filter(|line| !line.ends_with(&said)));
    println!("T-P7b-L1: {} requests, {answered} with series", cases.len());
    built.finish().await;
    assert!(answered * 10 > cases.len() * 7, "{answered} answered");
    assert!(
        failures.is_empty(),
        "T-P7b-L1: {} failures\n{}",
        failures.len(),
        failures
            .iter()
            .take(40)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Issue #989 step P7a: the range functions a level holds the values of, and
/// whether the pushed answer is the evaluator's to the bit: `avg_over_time`
/// may differ in its last digits.
const LEVEL_FUNCTIONS: [(&str, bool); 6] = [
    ("max_over_time", true),
    ("min_over_time", true),
    ("sum_over_time", true),
    ("last_over_time", true),
    ("present_over_time", true),
    ("avg_over_time", false),
];

/// Where `query`, pushed over a level, is not the in-process answer from that
/// level: series, labels and times in order, and each value to the bit or,
/// unless `exact`, within 1e-14 of its own size. Beside `irate` an instant is
/// read raw, by both.
async fn level_against_in_process(
    on: &MetricsEngine,
    off: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
    exact: bool,
) -> Option<String> {
    let tenant = no_tenant();
    let (pushed, evaluated) = futures::join!(
        ask(on, &tenant, query, params),
        ask(off, &tenant, query, params)
    );
    let level = pushed.pushed().iter().any(|sql| reads_a_level(sql));
    let routed = !evaluated.stages("rollup_route").is_empty();
    let notes = |answer: &Answer| answer.annotations.base_messages();
    let at_level = level == routed && (level || query.contains("irate"));
    let node = !pushed.pushed().is_empty();
    if !node || !at_level || notes(&pushed) != notes(&evaluated) {
        return Some(format!(
            "{query} at {params:?}: pushed {node}, to a level {level}, routed {routed}; {:?}",
            pushed.declines()
        ));
    }
    let (got, want) = (as_returned(&pushed.result), as_returned(&evaluated.result));
    let differ = got.iter().zip(&want).find(|(got, want)| got != want);
    let mut alike = got.len() == want.len() && differ.is_none();
    if !exact {
        // The series in the order they are returned, then each point.
        let labels = |lines: &[String]| -> Vec<String> {
            let of = |line: &String| line.rsplit_once(' ').map(|(labels, _)| labels.to_string());
            lines.iter().filter_map(of).collect()
        };
        let in_order = labels(&got) == labels(&want);
        let (got, want) = (pushed.points(), evaluated.points());
        alike = in_order
            && got.len() == want.len()
            && got.iter().zip(&want).all(|((at, got), (want_at, want))| {
                at == want_at
                    && (got == want
                        || got.is_nan() && want.is_nan()
                        || want.is_finite() && (got - want).abs() <= 1e-14 * want.abs())
            });
    }
    (!alike || want.is_empty()).then(|| {
        format!(
            "{query} at {params:?}: {} and {} series; {differ:?}",
            got.len(),
            want.len()
        )
    })
}

/// **T-P7a-L4** (issue #989 step P7a): each function a level holds the values
/// of answers from the level as in process: every aggregation and grouping, a
/// rounded range, whose `sum_over_time` is scaled, a join of two and one
/// beside `rate`, over 15 h, 6 h and an instant. A function no level holds
/// reads raw beside one.
#[tokio::test(flavor = "multi_thread")]
async fn t_p7a_l4_a_level_answers_each_function_as_in_process() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("t_p7a_l4_a_level_answers_each_function_as_in_process")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let over = [
        range(end - 15 * HOUR, end, 2 * MIN),
        range(end - 6 * HOUR, end, MIN),
    ];
    let instant = [range(end - HOUR, end - HOUR, 0)];
    let mut queries = Vec::new();
    for (function, exact) in LEVEL_FUNCTIONS {
        for range_text in ["2m15s", "5m", "4h"] {
            let one = format!("{function}(p_rx_total[{range_text}])");
            for of in [
                format!("sum by (instance) ({one})"),
                format!("avg without (device) ({one})"),
                format!("max ({one})"),
                format!("min by (device) ({one})"),
                format!("sum by (instance, device) ({one} - rate(p_tx_total[{range_text}]))"),
                format!("sum by (instance) ({one} / 1024)"),
                format!("sum(irate(p_tx_total[5m]) + {one})"),
            ] {
                queries.push((of, exact));
            }
            for aggregation in ["count", "group"] {
                queries.push((format!("{aggregation} by (instance) ({one})"), true));
            }
        }
    }
    queries.push((
        "sum(max_over_time(p_rx_total[5m]) - min_over_time(p_tx_total[5m]))".into(),
        true,
    ));
    queries.push((
        "sum(max_over_time(p_rx_total[5m]) - changes(p_tx_total[5m]))".into(),
        true,
    ));
    let mut failures = Vec::new();
    let mut requests = 0;
    for (query, exact) in &queries {
        let windows = if query.contains("[4h]") {
            &instant[..]
        } else {
            &over[..]
        };
        for window in windows {
            requests += 1;
            failures.extend(level_against_in_process(&on, &off, query, window, *exact).await);
        }
    }
    built.finish().await;
    println!("T-P7a-L4: {requests} requests");
    assert!(failures.is_empty(), "T-P7a-L4:\n{}", failures.join("\n"));
}

/// **T2 (issue #579 part 4): the panel sends groups, not level rows.** No
/// level fetch; no coverage statement (issue #810); one data statement,
/// returning at most a row per instance per step and the two counts.
#[tokio::test(flavor = "multi_thread")]
async fn the_panel_sends_groups_not_level_rows() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("the_panel_sends_groups_not_level_rows")
        .await;
    let db = &built.db().to_string();
    // Unique to this run: the log keeps every earlier run's statements
    // under the same database name.
    let comment = format!("{db}_panel_{}", now_ms());
    let engine = built.pushed_engine(Some(&comment)).await;
    engine
        .query(
            &no_tenant(),
            &parse(PANEL).expect("parse"),
            &range(end - 15 * HOUR, end, 2 * MIN),
        )
        .await
        .expect("the panel");
    let sent = statements(&built.admin, &comment).await;
    let brief: Vec<String> = sent
        .iter()
        .map(|(q, rows)| format!("{rows} rows: {}", q.lines().next().unwrap_or("")))
        .collect();
    built.finish().await;
    assert!(
        !sent
            .iter()
            .any(|(q, _)| q.starts_with("SELECT toUInt32(1) AS shard, kind, fingerprint, t_end")),
        "a level fetch was sent: {brief:#?}"
    );
    // Issue #810 (D2): no coverage statement.
    assert!(
        !sent
            .iter()
            .any(|(q, _)| q.starts_with("SELECT toUInt32(1) AS shard, t_last, t_end")),
        "a coverage statement: {brief:#?}"
    );
    let data: Vec<&(String, u64)> = sent
        .iter()
        .filter(|(q, _)| q.starts_with("WITH "))
        .collect();
    assert_eq!(data.len(), 1, "one data statement: {brief:#?}");
    assert_eq!(sent.len(), 1, "one statement: {brief:#?}");
    // A row per instance per step, the histogram count and `hist_n`.
    assert!(
        data[0].1 <= 4 * 451 + 2,
        "the data statement returned {} rows: {brief:#?}",
        data[0].1
    );
}

/// **T3 (issue #579 part 4): a vector match under an aggregate answers as
/// in process.** Every operator part 4 pushes, under every aggregation,
/// both sides at the level; one side `irate`, read raw, on the left and on
/// the right. Corpus P expresses e11: in process, a filtering comparison
/// keeps `__unit__` to the end and `+` drops it.
#[tokio::test(flavor = "multi_thread")]
async fn a_vector_match_under_an_aggregate_answers_as_in_process() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("a_vector_match_under_an_aggregate_answers_as_in_process")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let params = range(end - 15 * HOUR, end, 2 * MIN);
    let mut failures = Vec::new();
    let mut ops: Vec<String> = ["+", "-", "*", "/", "==", "!=", ">", "<", ">=", "<="]
        .iter()
        .map(|o| (*o).to_string())
        .collect();
    for comparison in ["==", "!=", ">", "<", ">=", "<="] {
        ops.push(format!("{comparison} bool"));
    }
    for agg in AGGREGATIONS {
        for grouping in ["by (instance) ", "without (device) "] {
            for op in &ops {
                let query = aggregated(
                    agg,
                    grouping,
                    &format!("rate(p_rx_total[5m]) {op} rate(p_tx_total[5m])"),
                );
                let (on_answer, off_answer, found) =
                    pushed_against_in_process(&on, &off, &query, &params).await;
                failures.extend(found);
                if off_answer.stages("rollup_route").len() != 2 {
                    failures.push(format!(
                        "{query}: in process, both sides do not read the level"
                    ));
                }
                if on_answer
                    .pushed()
                    .iter()
                    .any(|s| s.matches("FROM metric_samples_60s\n").count() != 1)
                {
                    failures.push(format!(
                        "{query}: the pushed statement does not read the level once"
                    ));
                }
            }
        }
    }
    for query in [
        "sum(irate(p_rx_total[5m]) + rate(p_tx_total[5m]))",
        "sum(rate(p_rx_total[5m]) + irate(p_tx_total[5m]))",
    ] {
        failures.extend(pushed_against_in_process(&on, &off, query, &params).await.2);
    }
    let unit = |answer: &Answer| {
        answer
            .cells()
            .keys()
            .any(|(l, _)| l.contains("(\"__unit__\", \"bytes\")"))
    };
    let tenant = no_tenant();
    let gt = ask(
        &off,
        &tenant,
        "sum without (device) (rate(p_rx_total[5m]) > rate(p_tx_total[5m]))",
        &params,
    )
    .await;
    let plus = ask(
        &off,
        &tenant,
        "sum without (device) (rate(p_rx_total[5m]) + rate(p_tx_total[5m]))",
        &params,
    )
    .await;
    built.finish().await;
    assert!(unit(&gt), "e11: `>` keeps __unit__ in process");
    assert!(!unit(&plus), "e11: `+` drops __unit__ in process");
    assert!(failures.is_empty(), "T3:\n{}", failures.join("\n"));
}

/// **T4 (issue #579 part 4): the shapes part 4 does not push take today's
/// route**, name their reason where section 4 names one, and answer as in
/// process. Issue #18 part 2b: the week's three, filled at 7200 s, are
/// pushed now (T30 (c)), so they are not here. Issue #579 part 5: its
/// `on`, `ignoring` and `group_*` rows are pushed now (T12 b1-b3).
#[tokio::test(flavor = "multi_thread")]
async fn unpushed_shapes_take_todays_route() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA.lease("unpushed_shapes_take_todays_route").await;
    let db = &built.db().to_string();
    // `fill` is an experimental modifier.
    let engine = || {
        let mut cfg = engine_config(db);
        cfg.experimental_functions = true;
        cfg
    };
    let on = MetricsEngine::new(built.client().await, Arc::clone(&built.cache), engine())
        .with_rollup_levels(Arc::clone(&built.slot));
    let off = MetricsEngine::new(built.client().await, Arc::clone(&built.cache), engine())
        .without_push()
        .with_rollup_levels(Arc::clone(&built.slot));
    let day = range(end - 15 * HOUR, end, 2 * MIN);
    let cases: [(&str, &MetricQueryParams, Option<&str>); 6] = [
        (
            "sum(rate(p_rx_total[5m]) % rate(p_tx_total[5m]))",
            &day,
            Some("Operator"),
        ),
        (
            "sum(rate(p_rx_total[5m]) ^ rate(p_tx_total[5m]))",
            &day,
            Some("Operator"),
        ),
        (
            "sum(rate(p_rx_total[5m]) atan2 rate(p_tx_total[5m]))",
            &day,
            Some("Operator"),
        ),
        (
            "sum(rate(p_rx_total[5m]) + fill(0) rate(p_tx_total[5m]))",
            &day,
            Some("Matching"),
        ),
        ("rate(p_rx_total[5m]) + rate(p_tx_total[5m])", &day, None),
        (
            "sum(rate({__name__=~\"p_r._total\"}[5m]) + rate(p_tx_total[5m]))",
            &day,
            Some("Selector"),
        ),
    ];
    let mut failures = Vec::new();
    let tenant = no_tenant();
    for (query, params, reason) in cases {
        let (on_answer, off_answer) = futures::join!(
            ask(&on, &tenant, query, params),
            ask(&off, &tenant, query, params)
        );
        if !on_answer.pushed().is_empty() {
            failures.push(format!("{query}: pushed {:?}", on_answer.pushed()));
        }
        if let Some(wanted) = reason
            && !on_answer
                .declines()
                .contains(&format!("declined: {wanted}").as_str())
        {
            failures.push(format!(
                "{query}: declines {:?}, want {wanted}",
                on_answer.declines()
            ));
        }
        if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer) {
            failures.push(format!("{query}: answers differ"));
        }
        if vector_or_matrix(&off_answer).is_empty() {
            failures.push(format!("{query}: empty"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T4:\n{}", failures.join("\n"));
}

/// **T5 (issue #579 part 4): a histogram sample on one side falls back.**
#[tokio::test(flavor = "multi_thread")]
async fn a_histogram_side_falls_back() {
    skip_unless_live!();
    let end = p_end();
    let db = DB_P5.name();
    let built = corpus_p(db, end).await;
    exec(
        &built.admin,
        &format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '', fp, {}, 0, 0., 0, 4, 5., [0], [3], [1, 1, -1], [], [], [], [] \
             FROM {db}.rp_series WHERE key = 'txi0d0'",
            end - 2 * HOUR - 7_000
        ),
    )
    .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let params = range(end - 15 * HOUR, end, 2 * MIN);
    let tenant = no_tenant();
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, PANEL, &params),
        ask(&off, &tenant, PANEL, &params)
    );
    built.finish().await;
    assert!(
        on_answer.declines().contains(&"declined: HistogramSamples"),
        "declines {:?}",
        on_answer.declines()
    );
    assert!(!off_answer.cells().is_empty());
    assert_eq!(
        on_answer.cells(),
        off_answer.cells(),
        "the fallback answers as in process"
    );
}

// ------------------------------------------ issue #18 part 2a, corpus P2

/// Corpus P2 (issue #18 part 2a, plan section 11): corpus P with its `p2`
/// series, built at the default levels to `end − 10 min`, with P's 60 s
/// cut over `(end − 6 h, end − 5 h 30 m]`, a 720 s cut over `(end − 20 h,
/// end − 19 h]` that the 60 s level fills, and both cut over `(end − 14 h,
/// end − 13 h 36 m]`, which raw fills inside one counter.
async fn corpus_p2(db: &str, end: i64) -> Built {
    corpus_p2_with(db, end, Vec::new()).await
}

/// [`corpus_p2`] with `more` landed beside it, before the build.
async fn corpus_p2_with(db: &str, end: i64, more: Vec<String>) -> Built {
    let mut land = corpus_p_land(db, end, true);
    land.extend(more);
    let built = build(db, DEFAULTS, &land, end - 50 * HOUR, end - 10 * MIN, &[]).await;
    let admin = &built.admin;
    cut_runs(admin, db, 60, end - 6 * HOUR, end - 5 * HOUR - 30 * MIN).await;
    cut_runs(admin, db, 720, end - 20 * HOUR, end - 19 * HOUR).await;
    for level in [720, 60] {
        cut_runs(
            admin,
            db,
            level,
            end - 14 * HOUR,
            end - 13 * HOUR - 36 * MIN,
        )
        .await;
    }
    built
}

/// **T20 (issue #18 part 2a): an aggregate over the 720 s level answers as
/// in process.** Shape A over every aggregation, `rate` and `increase`, three
/// groupings and three ranges over 24 h at 12 min and two over 40 h at 24
/// min; shape C under `sum` and `max` over 24 h. In process, the 24 h
/// windows read the 720 s level, the 60 s level and raw.
#[tokio::test(flavor = "multi_thread")]
async fn a_coarse_level_aggregate_answers_as_in_process() {
    skip_unless_live!();
    let (built, end) = P2
        .lease("a_coarse_level_aggregate_answers_as_in_process")
        .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let w24 = range(end - DAY, end, 12 * MIN);
    let w40 = range(end - 40 * HOUR, end, 24 * MIN);
    let cases = [
        ("12m", &w24, true),
        ("1h", &w24, true),
        ("2m15s", &w24, true),
        ("24m", &w40, false),
        ("2h", &w40, false),
    ];
    let mut failures = Vec::new();
    // Issue #810 (D1): the 24 h window reads the 720 s level alone.
    let check = |asked_query: &str, expected: &Answer, w24: bool, failures: &mut Vec<String>| {
        let notes = expected.stages("rollup_piece");
        let alone =
            !notes.is_empty() && notes.iter().all(|n| n.starts_with("metric_samples_720s."));
        if w24 && !alone {
            failures.push(format!(
                "{asked_query}: in process, the 24 h window does not read the 720 s level alone: {notes:?}"
            ));
        }
    };
    for agg in AGGREGATIONS {
        for function in ["rate", "increase"] {
            for grouping in ["by (instance) ", "without (device) ", ""] {
                for (range_text, params, is24) in &cases {
                    let query = aggregated(
                        agg,
                        grouping,
                        &format!("{function}(p_rx_total[{range_text}])"),
                    );
                    let (_, off_answer, found) =
                        pushed_against_in_process(&on, &off, &query, params).await;
                    failures.extend(found);
                    check(&query, &off_answer, *is24, &mut failures);
                }
            }
        }
    }
    for agg in ["sum", "max"] {
        for grouping in ["by (instance) ", "without (device) "] {
            for op in ["+", "/", ">", "> bool"] {
                let query = aggregated(
                    agg,
                    grouping,
                    &format!("rate(p_rx_total[12m]) {op} rate(p_tx_total[12m])"),
                );
                let (_, off_answer, found) =
                    pushed_against_in_process(&on, &off, &query, &w24).await;
                failures.extend(found);
                check(&query, &off_answer, true, &mut failures);
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T20:\n{}", failures.join("\n"));
}

/// **T21 (issue #18 part 2a): a week reads the two-hour level pushed.**
#[tokio::test(flavor = "multi_thread")]
async fn a_week_reads_the_two_hour_level_pushed() {
    skip_unless_live!();
    let (built, end) = P2.lease("a_week_reads_the_two_hour_level_pushed").await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let e2h = end.div_euclid(2 * HOUR) * 2 * HOUR;
    let wk = range(e2h - 7 * DAY, e2h, 2 * HOUR);
    let mut failures = Vec::new();
    for query in [
        "sum by (instance) (rate(p_rx_total[2h]))",
        "sum by (instance) (increase(p_rx_total[2h]))",
        "sum by (instance) (rate(p_rx_total[2h]) / rate(p_tx_total[2h]))",
    ] {
        let (on_answer, _, found) = pushed_against_in_process(&on, &off, query, &wk).await;
        failures.extend(found);
        if !on_answer
            .pushed()
            .iter()
            .any(|s| s.contains("FROM metric_samples_7200s\n"))
        {
            failures.push(format!(
                "{query}: the pushed statement does not read the 7200 s level"
            ));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T21:\n{}", failures.join("\n"));
}

/// **T22 (issue #18 part 2a): a 60 s level over a configured 5 s level
/// answers as in process.** Corpus P at the five levels, a 60 s cut: over
/// 6 h at 1 m the 60 s route is pushed and reads the 60 s level alone
/// (issue #810); over 30 min at 15 s the 5 s route, pushed before, still
/// answers as in process.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_over_a_finer_level_answers_as_in_process() {
    skip_unless_live!();
    let end = p_end();
    let db = DB_P22.name();
    let built = build(
        db,
        FIVE,
        &corpus_p_land(db, end, false),
        end - 50 * HOUR,
        end - 10 * MIN,
        &[],
    )
    .await;
    cut_runs(
        &built.admin,
        db,
        60,
        end - 4 * HOUR,
        end - 3 * HOUR - 30 * MIN,
    )
    .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let queries = [
        "sum by (instance) (rate(p_rx_total[5m]))",
        "avg without (device) (increase(p_rx_total[2m15s]))",
        "sum(rate(p_rx_total[5m]) - rate(p_tx_total[5m]))",
    ];
    let mut failures = Vec::new();
    let six = range(end - 6 * HOUR, end, MIN);
    for query in queries {
        let (on_answer, _, found) = pushed_against_in_process(&on, &off, query, &six).await;
        failures.extend(found);
        // Issue #810 (D1): the route's level alone, no finer level.
        let reads = |table: &str| {
            on_answer
                .pushed()
                .iter()
                .any(|s| s.contains(&format!("FROM {table}\n")))
        };
        if !reads("metric_samples_60s") || reads("metric_samples_5s") {
            failures.push(format!(
                "{query} over 6 h: the pushed statement does not read the 60 s level alone"
            ));
        }
    }
    let half = range(end - 30 * MIN, end, 15_000);
    for query in queries {
        failures.extend(pushed_against_in_process(&on, &off, query, &half).await.2);
    }
    built.finish().await;
    assert!(failures.is_empty(), "T22:\n{}", failures.join("\n"));
}

// ------------------------------------------ issue #18 part 2b, filled

/// Every pushed statement of `answer` on the grid `start AS grid_start, step AS
/// grid_step`.
fn on_grid(answer: &Answer, start: Option<i64>, step: i64) -> Vec<&str> {
    let grid = match start {
        Some(s) => format!("{s} AS grid_start, {step} AS grid_step"),
        None => format!(" AS grid_start, {step} AS grid_step"),
    };
    answer
        .pushed()
        .into_iter()
        .filter(|s| s.contains(&grid))
        .collect()
}

/// A native-histogram sample on rx `{i0,d0}` at `time`.
async fn one_histogram(built: &Built, time: i64) {
    let db = built.db();
    exec(
        &built.admin,
        &format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '', fp, {time}, 0, 0., 0, 4, 5., [0], [3], [1, 1, -1], [], [], [], [] \
             FROM {db}.rp_series WHERE key = 'rxi0d0'"
        ),
    )
    .await;
}

/// **T30 (issue #18 part 2b): a filled request pushes its read.** Issue
/// #810: one read, one pushed statement. (a) 6 h at 30 s off the minute:
/// the bucket ends' read at 60 s; (b) a day at 2 m, filled from 720 s; (c)
/// a week at 1 h from 7200 s; (d) shape C over a day.
#[tokio::test(flavor = "multi_thread")]
async fn a_filled_request_pushes_both_reads() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA.lease("a_filled_request_pushes_both_reads").await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let mut failures = Vec::new();
    let cases: [(&str, &str, MetricQueryParams); 4] = [
        (
            "(a)",
            "sum by (instance) (rate(p_rx_total[1m]))",
            range(end - 6 * HOUR + 30_000, end - 30_000, 30_000),
        ),
        (
            "(b)",
            "sum by (instance) (rate(p_rx_total[2m15s]))",
            range(end - DAY, end, 2 * MIN),
        ),
        (
            "(c)",
            "sum by (instance) (rate(p_rx_total[5m]))",
            range(end - 7 * DAY, end, HOUR),
        ),
        (
            "(d)",
            "sum by (instance) (rate(p_rx_total[2m15s]) + rate(p_tx_total[2m15s]))",
            range(end - DAY, end, 2 * MIN),
        ),
    ];
    for (case, query, params) in &cases {
        let (on_answer, off_answer) = futures::join!(
            ask(&on, &tenant, query, params),
            ask(&off, &tenant, query, params)
        );
        if !on_answer.declines().is_empty() {
            failures.push(format!(
                "{case} {query}: declines {:?}",
                on_answer.declines()
            ));
        }
        if vector_or_matrix(&off_answer).is_empty() {
            failures.push(format!("{case} {query}: in process, empty"));
        }
        if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer) {
            failures.push(format!("{case} {query}: cells differ from push off"));
        }
        let pushed = on_answer.pushed();
        match *case {
            "(a)" => {
                let first = -(-params.start_ms).div_euclid(MIN) * MIN;
                if pushed.len() != 1 || on_grid(&on_answer, Some(first), 60_000).len() != 1 {
                    failures.push(format!(
                        "(a): pushed statements {}, want one on ({first}, 60000)",
                        pushed.len(),
                    ));
                }
            }
            "(b)" => {
                if pushed.len() != 1
                    || !pushed[0].contains("FROM metric_samples_720s\n")
                    || on_grid(&on_answer, None, 720_000).len() != 1
                {
                    failures.push(format!(
                        "(b): {} pushed statements, want one at 720 s",
                        pushed.len()
                    ));
                }
            }
            "(c)" => {
                // The bucket ends' read at 7200 s, and no other.
                let level = on_grid(&on_answer, None, 7_200_000);
                if level.len() != 1
                    || !level[0].contains("FROM metric_samples_7200s\n")
                    || pushed.len() != 1
                {
                    failures.push(format!(
                        "(c): {} pushed statements, want one at 7200 s",
                        pushed.len()
                    ));
                }
            }
            _ => {
                if pushed.is_empty() {
                    failures.push("(d): not pushed".to_string());
                }
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T30:\n{}", failures.join("\n"));
}

/// **T31 (issue #18 part 2b): a filled request mixes a pushed read and an
/// evaluated one.** A histogram sample inside the newest step's read only:
/// the bucket ends' read pushes, the newest step's read declines.
#[tokio::test(flavor = "multi_thread")]
async fn a_filled_request_mixes_a_pushed_and_an_evaluated_read() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_p(DB_P31.name(), end).await;
    one_histogram(&built, end - 40_000).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let query = "sum by (instance) (rate(p_rx_total[1m]))";
    let params = range(end - 6 * HOUR + 30_000, end - 30_000, 30_000);
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let mut failures = Vec::new();
    let first = -(-params.start_ms).div_euclid(MIN) * MIN;
    if on_grid(&on_answer, Some(first), 60_000).len() != 1 {
        failures.push(format!(
            "the bucket ends' read is not pushed: {:?}",
            on_answer.pushed().len()
        ));
    }
    if on_answer.declines() != ["declined: HistogramSamples"] {
        failures.push(format!("declines {:?}", on_answer.declines()));
    }
    if vector_or_matrix(&off_answer).is_empty() {
        failures.push("in process, empty".to_string());
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer) {
        failures.push("cells differ from push off".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T31:\n{}", failures.join("\n"));
}

/// **T33 (issue #18 part 2b): a filled request over a histogram sample
/// falls back.** Issue #810: one read, which declines and is read in
/// process.
#[tokio::test(flavor = "multi_thread")]
async fn a_filled_request_pushes_only_its_second_read() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_p(DB_P33.name(), end).await;
    one_histogram(&built, end - 21 * MIN).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let query = "sum by (instance) (rate(p_rx_total[1m]))";
    let params = range(end - 6 * HOUR + 30_000, end - 30_000, 30_000);
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let mut failures = Vec::new();
    if on_answer.declines() != ["declined: HistogramSamples"] {
        failures.push(format!("declines {:?}", on_answer.declines()));
    }
    if on_answer.stages("rollup_piece").is_empty() {
        failures.push("the bucket ends' read fetched no level".to_string());
    }
    if on_answer.pushed().len() != 1 {
        failures.push(format!(
            "one pushed statement, declined: {} pushed",
            on_answer.pushed().len()
        ));
    }
    if vector_or_matrix(&off_answer).is_empty() {
        failures.push("in process, empty".to_string());
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer) {
        failures.push("cells differ from push off".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T33:\n{}", failures.join("\n"));
}

// ------------------------------------------- issue #18 part 2c, T60-T65

/// One logged statement: its text, `read_rows`, the tables it read, its
/// replica delay setting and its query condition cache setting
/// (`system.query_log` records only a setting the query changed, so `""`
/// when it was left alone).
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LoggedRead {
    query: String,
    read_rows: u64,
    tables: Vec<String>,
    delay: String,
    condition_cache: String,
}

/// Every statement that finished under `comment`, in start order.
async fn logged(admin: &ChClient, comment: &str) -> Vec<LoggedRead> {
    settle_query_log(&[admin], &format!("log_comment = '{comment}'"), 1).await;
    let mut stream = admin
        .query_stream::<LoggedRead>(
            &format!(
                "SELECT query, toUInt64(read_rows) AS read_rows, tables, \
                        Settings['max_replica_delay_for_distributed_queries'] AS delay, \
                        Settings['use_query_condition_cache'] AS condition_cache \
                 FROM system.query_log \
                 WHERE type = 'QueryFinish' AND log_comment = '{comment}' \
                 ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode"));
    }
    out
}

/// `query` on `engine` without explain: its cells.
async fn quiet_cells(
    engine: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
    explain_of: &Answer,
) -> BTreeMap<(String, i64), String> {
    let (result, _) = engine
        .query(&no_tenant(), &parse(query).expect("parse"), params)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    // Only the result is read; the explain is any answer's.
    vector_or_matrix(&Answer {
        result,
        explain: explain_of.explain.clone(),
        annotations: Default::default(),
    })
}

/// The 2c parity queries: `(name, query, window)`.
fn t60_queries(end: i64) -> Vec<(&'static str, &'static str, MetricQueryParams)> {
    let w24 = range(end - DAY, end, 12 * MIN);
    vec![
        (
            "a24",
            "sum by (instance) (rate(p_rx_total[12m]))",
            w24.clone(),
        ),
        (
            "c24",
            "sum by (instance) (rate(p_rx_total[12m]) + rate(p_tx_total[12m]))",
            w24,
        ),
        (
            "a6",
            "sum by (instance) (rate(p_rx_total[12m]))",
            range(end - 6 * HOUR, end, MIN),
        ),
    ]
}

/// A coverage statement's first line, single node.
const COVERAGE: &str = "SELECT toUInt32(1) AS shard, t_last, t_end";

/// The engine's default lookback, which every fetch window subtracts.
const LOOKBACK: i64 = 5 * MIN;

/// **T60 (issue #18 part 2c): a pushed node reads no more than in
/// process.** Corpus P2, the cache warm: no pushed statement reads the
/// series tables but for `hist_n` (issue #810), the data statements read at
/// most the in-process statements plus three a statement (`system.one`),
/// and no coverage statement is sent (issue #810, D2).
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_node_reads_no_more_than_in_process() {
    skip_unless_live!();
    let (built, end) = P2
        .lease("a_pushed_node_reads_no_more_than_in_process")
        .await;
    let db = &built.db().to_string();
    let probe = ask(
        &built.engine(true, None).await,
        &no_tenant(),
        "sum(rate(p_rx_total[12m]))",
        &range(end - DAY, end, 12 * MIN),
    )
    .await;
    let mut failures = Vec::new();
    for (name, query, params) in t60_queries(end) {
        let stamp = now_ms();
        let (c_on, c_off) = (
            format!("{db}_t60{name}_on_{stamp}"),
            format!("{db}_t60{name}_off_{stamp}"),
        );
        let on = built.pushed_engine(Some(&c_on)).await;
        let off = built.engine(true, Some(&c_off)).await;
        let (on_cells, off_cells) = (
            quiet_cells(&on, query, &params, &probe).await,
            quiet_cells(&off, query, &params, &probe).await,
        );
        if on_cells != off_cells || off_cells.is_empty() {
            failures.push(format!(
                "{name} {query}: (c) {} cells pushed, {} in process",
                on_cells.len(),
                off_cells.len()
            ));
        }
        let (son, soff) = (
            logged(&built.admin, &c_on).await,
            logged(&built.admin, &c_off).await,
        );
        // (a) Issue #810: the series and labels are read by `hist_n`'s
        // condition alone; the groups name the cache's own series.
        for one_read in &son {
            let after = one_read
                .query
                .split_once(") AS hist_n")
                .map_or(one_read.query.as_str(), |(_, rest)| rest);
            if after.contains("FROM metric_series") || after.contains("FROM metric_labels") {
                failures.push(format!(
                    "{name}: (a) a pushed statement reads the series beside hist_n: {}",
                    one_read.query.lines().next().unwrap_or("")
                ));
            }
        }
        // (b1), plan r12: the data statements read no more than the
        // in-process level and raw fetches, plus three a statement.
        let mut data: Vec<LoggedRead> = son
            .iter()
            .filter(|r| r.query.starts_with("WITH "))
            .cloned()
            .collect();
        for read in &mut data {
            let metrics = ["p_rx_total", "p_tx_total"];
            let metrics = metrics.into_iter().filter(|metric| query.contains(metric));
            let metrics: Vec<&str> = metrics.collect();
            read.query = with_its_table(&built.admin, db, &read.query, &metrics).await;
        }
        let data: Vec<&LoggedRead> = data.iter().collect();
        let with = data.len() as u64;
        let fetches: Vec<&LoggedRead> = soff
            .iter()
            .filter(|one_read| {
                one_read
                    .query
                    .starts_with("SELECT toUInt32(1) AS shard, kind, fingerprint")
                    || one_read
                        .tables
                        .iter()
                        .any(|t| t == &format!("{db}.metric_samples"))
            })
            .collect();
        let (data_figures, fetch_figures) = (
            b1_figures(&built.admin, &data, &format!("t60-{name}-pushed")).await,
            b1_figures(&built.admin, &fetches, &format!("t60-{name}-in-process")).await,
        );
        // Test 7a: every figure (b1) sums comes from a run with the query
        // condition cache off, so neither side reuses the other's entries.
        for figure in data_figures.iter().chain(&fetch_figures) {
            assert_eq!(
                figure.condition_cache, "0",
                "{name}: (b1) sums a run with the query condition cache on"
            );
        }
        let (ron, roff) = (
            data_figures.iter().map(|f| f.read_rows).sum::<u64>(),
            fetch_figures.iter().map(|f| f.read_rows).sum::<u64>(),
        );
        eprintln!(
            "T60 {name}: pushed data {ron} rows read over {with} statements; in process {roff} over {} fetches; \
             pushed all {} rows over {} statements, in process all {} over {}",
            fetches.len(),
            son.iter().map(|r| r.read_rows).sum::<u64>(),
            son.len(),
            soff.iter().map(|r| r.read_rows).sum::<u64>(),
            soff.len()
        );
        if with == 0 || fetches.is_empty() || ron > roff + 3 * with {
            failures.push(format!(
                "{name}: (b1) pushed data statements read {ron} rows, in process fetches {roff}, \
                 {with} data statements, {} fetches",
                fetches.len()
            ));
        }
        // (b2) Issue #810 (D2): no coverage statement.
        if son.iter().any(|r| r.query.starts_with(COVERAGE)) {
            failures.push(format!("{name}: (b2) a coverage statement logged"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T60:\n{}", failures.join("\n"));
}

/// **T61 (issue #18 part 2c): a side the cache cannot answer is read
/// through its own lookup** (issue #980 part 2: before, its pushed
/// statement read the series statement).
#[tokio::test(flavor = "multi_thread")]
async fn a_side_the_cache_cannot_answer_keeps_its_series_statement() {
    skip_unless_live!();
    let (built, end) = P2
        .lease("a_side_the_cache_cannot_answer_keeps_its_series_statement")
        .await;
    let db = &built.db().to_string();
    // A label cache that was never refreshed: every resolution falls back
    // to SQL.
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    let on = MetricsEngine::new(built.client().await, cold, engine_config(db))
        .with_rollup_levels(Arc::clone(&built.slot));
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let query = "sum by (instance) (rate(p_rx_total[12m]))";
    let params = range(end - DAY, end, 12 * MIN);
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let mut failures = Vec::new();
    let resolution: Vec<&str> = on_answer
        .explain
        .stages
        .iter()
        .filter(|s| s.name == "series_resolution")
        .map(|s| s.sql.as_str())
        .collect();
    if resolution.is_empty() || !resolution.iter().all(|s| is_lookup(s)) {
        failures.push(format!("not the lookup: {resolution:?}"));
    }
    let pushed = on_answer.pushed();
    if pushed.is_empty() || pushed.iter().any(|s| s.contains("FROM metric_series")) {
        failures.push(format!(
            "a pushed statement reads metric_series, or none: {} pushed",
            pushed.len()
        ));
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("cells differ from push off".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T61:\n{}", failures.join("\n"));
}

/// **T62 (issue #18 part 2c): the lag guard reaches every statement**:
/// both routes' statements and an in-process read's carry the delay, in
/// `system.query_log`.
#[tokio::test(flavor = "multi_thread")]
async fn the_lag_guard_reaches_every_statement() {
    skip_unless_live!();
    let (built, end) = P2.lease("the_lag_guard_reaches_every_statement").await;
    let db = &built.db().to_string();
    let probe = ask(
        &built.engine(true, None).await,
        &no_tenant(),
        "sum(rate(p_rx_total[12m]))",
        &range(end - DAY, end, 12 * MIN),
    )
    .await;
    let mut runs: Vec<(String, String, MetricQueryParams, bool)> = t60_queries(end)
        .into_iter()
        .flat_map(|(query_name, query, params)| {
            [
                (
                    query_name.to_string(),
                    query.to_string(),
                    params.clone(),
                    true,
                ),
                (query_name.to_string(), query.to_string(), params, false),
            ]
        })
        .collect();
    runs.push((
        "raw".to_string(),
        "rate(p_rx_total[5m])".to_string(),
        range(end - HOUR, end, MIN),
        false,
    ));
    let mut failures = Vec::new();
    for (name, query, params, push) in runs {
        let comment = format!("{db}_t62{name}_{push}_{}", now_ms());
        let engine = if push {
            built.pushed_engine(Some(&comment)).await
        } else {
            built.engine(true, Some(&comment)).await
        };
        quiet_cells(&engine, &query, &params, &probe).await;
        let sent = logged(&built.admin, &comment).await;
        if sent.is_empty() {
            failures.push(format!("{name} push {push}: no statement logged"));
        }
        for read in &sent {
            // The two pins equal to the server's default (1) are not in
            // `Settings`; U2 checks them in the builders (plan r8).
            if read.delay != "5" {
                failures.push(format!(
                    "{name} push {push}: delay {:?}: {}",
                    read.delay,
                    read.query.lines().next().unwrap_or("")
                ));
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T62:\n{}", failures.join("\n"));
}

/// `q_wide_total`, 500 series `{k="k0"}` … `{k="k499"}`, scraped every
/// 15 s over corpus P's 50 hours, registered every hour.
fn q_wide_land(db: &str, end: i64) -> Vec<String> {
    let lo = end - 50 * HOUR;
    let series = format!(
        "CREATE TABLE {db}.rw_series ENGINE = Memory AS \
         SELECT metric, labels, seed, \
                bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                      bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                             toUInt128('79228162514264337593543950335'))) AS fp \
         FROM (SELECT 'q_wide_total' AS metric, concat('{{\"k\":\"k', toString(number), '\"}}') AS labels, \
                      toUInt32(200 + number) AS seed, concat(metric, unhex('FF'), labels, unhex('FF')) AS buf \
               FROM numbers(500))"
    );
    let registrations = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({lo}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
         FROM {db}.rw_series, numbers(50) AS n"
    );
    let samples = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, s.metric, s.fp, \
                toInt64({lo}) + 15000 * toInt64(n.number) + (100 + (7919 * s.seed) % 14800), \
                toFloat64(n.number * (1 + s.seed % 7)) \
         FROM {db}.rw_series AS s, numbers({}) AS n",
        50 * HOUR / SCRAPE
    );
    vec![series, registrations, samples]
}

/// The late `q_wide_total{k="late"}`: registered over the last hour and
/// scraped every 15 s, its values `scale` times its scrape index.
fn q_wide_late(db: &str, end: i64, scale: f64, offset_ms: i64) -> Vec<String> {
    let lo = end - HOUR;
    let fp = "bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64('q_wide_total'), 32)), 96), \
              bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(concat('q_wide_total', unhex('FF'), '{\"k\":\"late\"}', unhex('FF')))), 64), \
                           toUInt128(xxHash64(concat('q_wide_total', unhex('FF'), '{\"k\":\"late\"}', unhex('FF'))))), \
                     toUInt128('79228162514264337593543950335')))";
    vec![
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'q_wide_total', {fp}, \
                    toInt64({lo}) + 1000, '{{\"k\":\"late\"}}', 0"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'q_wide_total', {fp}, \
                    toInt64({lo}) + 15000 * toInt64(number) + {offset_ms}, {scale} * toFloat64(number) \
             FROM numbers({})",
            HOUR / SCRAPE
        ),
    ]
}

/// **T64 (issue #18 part 2c): a series registered after the sweep is left
/// out by both routes.** 500 `q_wide_total` series in the cache; one more,
/// registered and landed after the sweep, inside the cache's recency gate.
/// At 499 series (a matcher) and at 500, the pushed answer equals the
/// in-process one, and neither moves when the late series' samples change.
#[tokio::test(flavor = "multi_thread")]
async fn a_series_registered_after_the_sweep_is_left_out_by_both_routes() {
    skip_unless_live!();
    let end = p_end();
    let db = DB_P64.name();
    let built = corpus_p2_with(db, end, q_wide_land(db, end)).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let params = range(end - 6 * HOUR, end, MIN);
    let queries = [
        "sum(rate(q_wide_total{k!=\"k0\"}[5m]))",
        "sum(rate(q_wide_total[5m]))",
    ];
    for sql in q_wide_late(db, end, 1.0, 0) {
        exec(&built.admin, &sql).await;
    }
    let mut failures = Vec::new();
    let mut first = Vec::new();
    for query in queries {
        let (on_answer, _, found) = pushed_against_in_process(&on, &off, query, &params).await;
        failures.extend(found);
        first.push(vector_or_matrix(&on_answer));
    }
    // The late series' samples change: twice as many, twice as steep.
    for sql in q_wide_late(db, end, 2.0, 7_000).into_iter().skip(1) {
        exec(&built.admin, &sql).await;
    }
    for (query, before) in queries.iter().zip(&first) {
        let (on_answer, _, found) = pushed_against_in_process(&on, &off, query, &params).await;
        failures.extend(found);
        if &vector_or_matrix(&on_answer) != before {
            failures.push(format!("{query}: the answer moved with the late series"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T64:\n{}", failures.join("\n"));
}

/// **T65 (issue #18 part 2c, issue #989 step P8a): the cap does not judge a
/// statement whose series are sent beside it.** At its own length, one byte
/// over it and at 1 the node is pushed by the same text, with no decline.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_with_its_series_beside_is_pushed_at_any_cap() {
    skip_unless_live!();
    let (built, end) = P2
        .lease("a_statement_with_its_series_beside_is_pushed_at_any_cap")
        .await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let query = "sum by (instance) (rate(p_rx_total[12m]))";
    let params = range(end - DAY, end, 12 * MIN);
    let free = ask(&built.pushed_engine(None).await, &tenant, query, &params).await;
    let text = free
        .pushed()
        .first()
        .map(|s| s.to_string())
        .expect("a pushed statement");
    // The dispatcher's own measure: its text with each `?` doubled.
    let escaped = |s: &str| s.replace('?', "??").len() as u64;
    let statement_bytes = escaped(&text);
    let off_answer = ask(&off, &tenant, query, &params).await;
    let mut failures = Vec::new();
    for cap in [1, statement_bytes, statement_bytes + 1] {
        let capped = built.pushed_engine(None).await.with_statement_cap(cap);
        let answer = ask(&capped, &tenant, query, &params).await;
        if !answer.declines().is_empty() || answer.pushed() != [text.as_str()] {
            failures.push(format!(
                "at {cap}: declines {:?}, {} pushed",
                answer.declines(),
                answer.pushed().len()
            ));
        }
        if vector_or_matrix(&answer) != vector_or_matrix(&off_answer) {
            failures.push(format!("at {cap}: cells differ from push off"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T65:\n{}", failures.join("\n"));
}

// ------------------------------------- the setup build against the view

static DB_SAME_D60_VIEW: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_same_d60_view");
static DB_SAME_D60_SET: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_same_d60_set");
static DB_SAME_D5_VIEW: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_same_d5_view");
static DB_SAME_D5_SET: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_same_d5_set");

/// A level's data row, the floats other than `sum` and `inc` as their bits.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct LevelRow {
    org_id: String,
    fingerprint: u128,
    t_end: i64,
    t_last: i64,
    last_bits: u64,
    min_bits: u64,
    max_bits: u64,
    sum: f64,
    count: u32,
    inc: f64,
    flags: u8,
    built_at: i64,
}

/// A level's run row.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy)]
struct RunRow {
    t_last: i64,
    t_end: i64,
    built_at: i64,
}

/// Level `level`'s data rows in key order and its run rows.
async fn level_rows(client: &ChClient, db: &str, level: u32) -> (Vec<LevelRow>, Vec<RunRow>) {
    let sql = format!(
        "SELECT org_id, fingerprint, t_end, t_last, \
                reinterpretAsUInt64(last) AS last_bits, reinterpretAsUInt64(min) AS min_bits, \
                reinterpretAsUInt64(max) AS max_bits, sum, count, inc, flags, built_at \
         FROM {db}.metric_samples_{level}s WHERE kind = 0 ORDER BY org_id, fingerprint, t_end"
    );
    let mut stream = client
        .query_stream::<LevelRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut data = Vec::new();
    while let Some(row) = stream.next().await {
        data.push(row.expect("decode"));
    }
    let sql =
        format!("SELECT t_last, t_end, built_at FROM {db}.metric_samples_{level}s WHERE kind = 1");
    let mut stream = client
        .query_stream::<RunRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    let mut runs = Vec::new();
    while let Some(row) = stream.next().await {
        runs.push(row.expect("decode"));
    }
    (data, runs)
}

/// The union of run rows' `(t_last, t_end]`, adjacent intervals merged.
fn union_of(runs: &[RunRow]) -> Vec<(i64, i64)> {
    let mut times: Vec<(i64, i64)> = runs.iter().map(|r| (r.t_last, r.t_end)).collect();
    times.sort_unstable();
    let mut out: Vec<(i64, i64)> = Vec::new();
    for (lo, hi) in times {
        match out.last_mut() {
            Some(last) if lo <= last.1 => last.1 = last.1.max(hi),
            _ => out.push((lo, hi)),
        }
    }
    out
}

/// `left` and `right` as bits, or within a relative 1e-9.
fn close(left: f64, right: f64) -> bool {
    left.to_bits() == right.to_bits() || (left - right).abs() <= 1e-9 * left.abs().max(right.abs())
}

/// Two data rows equal on every column the level fetch reads and `org_id`,
/// `sum` and `inc` within [`close`]; `built_at` not compared.
fn same_row(left: &LevelRow, right: &LevelRow) -> bool {
    left.org_id == right.org_id
        && left.fingerprint == right.fingerprint
        && left.t_end == right.t_end
        && left.t_last == right.t_last
        && left.last_bits == right.last_bits
        && left.min_bits == right.min_bits
        && left.max_bits == right.max_bits
        && close(left.sum, right.sum)
        && left.count == right.count
        && close(left.inc, right.inc)
        && left.flags == right.flags
}

/// One case of N1 and N2: two databases built alike to their first level,
/// its coverage cut, then the later levels built by the view in one and by
/// the setup statement in the other.
struct SameCase {
    view_db: &'static str,
    set_db: &'static str,
    levels: (&'static [u32], &'static [u32]),
    days: std::ops::Range<i64>,
    day0: i64,
    first: (i64, i64),
    cut: (u32, i64, i64),
    /// Per later level, the expected union of its run rows.
    unions: Vec<(u32, Vec<(i64, i64)>)>,
    /// The later levels that hold at least one data row; the others hold no row.
    with_rows: &'static [u32],
}

async fn same_build(case: SameCase) {
    let mut read = Vec::new();
    for (db, by_view) in [(case.view_db, true), (case.set_db, false)] {
        let land = corpus_d_land(db, case.day0, case.days.clone());
        let (bootstrap, admin, ctx) =
            first_only(db, case.levels, &land, case.first.0, case.first.1).await;
        cut_runs(&admin, db, case.cut.0, case.cut.1, case.cut.2).await;
        if by_view {
            build_later_by_view(&admin, &ctx).await;
        } else {
            build_later_by_statement(&admin, &ctx).await;
        }
        let mut levels = BTreeMap::new();
        for (level, _) in &case.unions {
            levels.insert(*level, level_rows(&admin, db, *level).await);
        }
        read.push((db, levels));
        drop_database(&bootstrap, db).await;
    }
    let (view, set) = (&read[0].1, &read[1].1);
    for (level, want) in &case.unions {
        let res = i64::from(*level) * 1000;
        let (vd, vr) = &view[level];
        let (sd, sr) = &set[level];
        // (a) each database's run-row union.
        assert_eq!(
            &union_of(vr),
            want,
            "(a) level {level}s, the view's database"
        );
        assert_eq!(
            &union_of(sr),
            want,
            "(a) level {level}s, the setup's database"
        );
        // (b) the data rows of the two, pairwise.
        let first_diff = vd.iter().zip(sd).position(|(a, b)| !same_row(a, b));
        assert!(
            vd.len() == sd.len() && first_diff.is_none(),
            "(b) level {level}s: {} rows by the view, {} by the setup; first difference at {:?}:\n\
             view  {:?}\nsetup {:?}",
            vd.len(),
            sd.len(),
            first_diff,
            first_diff.map(|i| &vd[i]),
            first_diff.map(|i| &sd[i]),
        );
        for (name, data, runs) in [("view", vd, vr), ("setup", sd, sr)] {
            // (c) each data row's bucket inside the expected union.
            for row in data {
                assert!(
                    want.iter()
                        .any(|&(lo, hi)| lo <= row.t_end - res && row.t_end <= hi),
                    "(c) level {level}s, the {name}'s database: a row outside the union {want:?}: {row:?}"
                );
            }
            // (d) at least one data row, or no row at all.
            if case.with_rows.contains(level) {
                assert!(
                    !data.is_empty(),
                    "(d) level {level}s, the {name}'s database: no data row"
                );
            } else {
                assert!(
                    data.is_empty() && runs.is_empty(),
                    "(d) level {level}s, the {name}'s database: {} data rows, {} run rows",
                    data.len(),
                    runs.len()
                );
            }
            // (e) issue #800: data rows carry no clock, run rows the run's.
            for row in data {
                assert_eq!(
                    row.built_at, 0,
                    "(e) level {level}s, the {name}'s database: a data row with a clock: {row:?}"
                );
            }
            for run_row in runs {
                assert!(
                    run_row.built_at > 0,
                    "(e) level {level}s, the {name}'s database: a run row without the run's clock: {run_row:?}"
                );
            }
            for run_row in runs {
                if name == "view" {
                    assert!(
                        run_row.t_end - run_row.t_last <= 10 * res,
                        "(e) level {level}s, the view's database: a run row over more than 10 buckets: {run_row:?}"
                    );
                } else {
                    assert_eq!(
                        run_row.t_last.div_euclid(DAY),
                        (run_row.t_end - 1).div_euclid(DAY),
                        "(e) level {level}s, the setup's database: a run row across midnight: {run_row:?}"
                    );
                }
            }
        }
    }
}

/// **N1 (issue #781): the setup build equals the view build at the default
/// levels.** Corpus D over days 6 and 7, the 60 s level built by its
/// statement and cut over `(d7 + 5 h 3 min, d7 + 6 h 7 min]`; the later
/// levels built by their views in one database and by the setup statement
/// in the other. Per level, each database's run rows cover the union the
/// cut leaves, the data rows of the two are equal (`sum` and `inc` within
/// a relative 1e-9), each lies inside that union and carries `built_at` 0
/// while each run row carries its run's clock (issue #800), a view run spans
/// at most 10 buckets and a setup run one day.
#[tokio::test(flavor = "multi_thread")]
async fn the_setup_build_equals_the_view_build_at_the_default_levels() {
    skip_unless_live!();
    let day0 = today() - 8 * DAY;
    let day_start = |n: i64| day0 + n * DAY;
    same_build(SameCase {
        view_db: DB_SAME_D60_VIEW.name(),
        set_db: DB_SAME_D60_SET.name(),
        levels: DEFAULTS,
        days: 6..8,
        day0,
        first: (day_start(6), day_start(8)),
        cut: (
            60,
            day_start(7) + 5 * HOUR + 3 * MIN,
            day_start(7) + 6 * HOUR + 7 * MIN,
        ),
        unions: vec![
            (
                720,
                vec![
                    (day_start(6), day_start(7) + 5 * HOUR),
                    (day_start(7) + 6 * HOUR + 12 * MIN, day_start(8)),
                ],
            ),
            (
                7200,
                vec![
                    (day_start(6), day_start(7) + 4 * HOUR),
                    (day_start(7) + 8 * HOUR, day_start(8)),
                ],
            ),
            (86400, vec![(day_start(6), day_start(7))]),
        ],
        with_rows: &[720, 7200, 86400],
    })
    .await;
}

/// **N2 (issue #781): the setup build equals the view build from a 5 s
/// level.** As N1 at the five levels from 5 s, corpus D's day 7, the 5 s
/// level over `(d7 + 8 h, d7 + 14 h]` cut over `(d7 + 11 h 1 min 5 s, d7 +
/// 11 h 7 min 35 s]`; the 86400 s level holds no row in either database.
#[tokio::test(flavor = "multi_thread")]
async fn the_setup_build_equals_the_view_build_from_a_5s_level() {
    skip_unless_live!();
    let day0 = today() - 8 * DAY;
    let d7 = day0 + 7 * DAY;
    same_build(SameCase {
        view_db: DB_SAME_D5_VIEW.name(),
        set_db: DB_SAME_D5_SET.name(),
        levels: FIVE,
        days: 7..8,
        day0,
        first: (d7 + 8 * HOUR, d7 + 14 * HOUR),
        cut: (
            5,
            d7 + 11 * HOUR + MIN + 5_000,
            d7 + 11 * HOUR + 7 * MIN + 35_000,
        ),
        unions: vec![
            (
                60,
                vec![
                    (d7 + 8 * HOUR, d7 + 11 * HOUR + MIN),
                    (d7 + 11 * HOUR + 8 * MIN, d7 + 14 * HOUR),
                ],
            ),
            (
                720,
                vec![
                    (d7 + 8 * HOUR, d7 + 11 * HOUR),
                    (d7 + 11 * HOUR + 12 * MIN, d7 + 14 * HOUR),
                ],
            ),
            (
                7200,
                vec![
                    (d7 + 8 * HOUR, d7 + 10 * HOUR),
                    (d7 + 12 * HOUR, d7 + 14 * HOUR),
                ],
            ),
            (86400, vec![]),
        ],
        with_rows: &[60, 720, 7200],
    })
    .await;
}

/// **N3 (issue #781): every shared member leases its corpus.** No test is
/// in two groups, and each member's body leases from its group by its own
/// name.
#[test]
fn every_shared_member_leases_its_corpus() {
    let text = include_str!("live_metrics_rollup.rs");
    let mut seen = std::collections::BTreeSet::new();
    for (name, group) in groups() {
        for member in group.members {
            assert!(seen.insert(*member), "{member} is in two groups");
            let head = format!("async fn {member}() {{");
            let at = text
                .find(&head)
                .unwrap_or_else(|| panic!("{name}: no test `{member}` in the file"));
            let body = &text[at..];
            let body = &body[..body.find("\n}\n").expect("the end of the test")];
            // The call as written, whatever lines the formatter breaks it over.
            let body: String = body.chars().filter(|c| !c.is_whitespace()).collect();
            let call = format!("{name}.lease(\"{member}\")");
            assert!(
                body.contains(&call),
                "{name}: `{member}` does not lease its corpus with `{call}`"
            );
        }
    }
}

// ------------------------------------------- issue #579 part 5, corpus Q

/// Every statement sent under `comment`, finished or failed, in start
/// order: `(query, failed)`.
async fn statements_in_order(admin: &ChClient, comment: &str) -> Vec<(String, bool)> {
    #[derive(Row, serde::Serialize, serde::Deserialize)]
    struct Logged {
        query: String,
        failed: u8,
    }
    settle_query_log(&[admin], &format!("log_comment = '{comment}'"), 1).await;
    let mut stream = admin
        .query_stream::<Logged>(
            &format!(
                "SELECT query, toUInt8(type = 'ExceptionWhileProcessing') AS failed \
                 FROM system.query_log \
                 WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing') \
                   AND log_comment = '{comment}' \
                 ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.push((row.query, row.failed == 1));
    }
    out
}

/// Corpus Q's series (part 5, plan section 12): `(metric, key, labels,
/// seed)`, the labels canonical JSON with sorted keys.
const CORPUS_Q: [(&str, &str, &str, u32); 27] = [
    (
        "q_many_total",
        "mi0d0",
        r#"{"device":"d0","instance":"i0"}"#,
        100,
    ),
    (
        "q_many_total",
        "mi0d1",
        r#"{"device":"d1","instance":"i0"}"#,
        101,
    ),
    (
        "q_many_total",
        "mi0d2",
        r#"{"device":"d2","instance":"i0"}"#,
        102,
    ),
    (
        "q_many_total",
        "mi1d0",
        r#"{"device":"d0","instance":"i1"}"#,
        103,
    ),
    (
        "q_many_total",
        "mi1d1",
        r#"{"device":"d1","instance":"i1"}"#,
        104,
    ),
    (
        "q_many_total",
        "mi1d2",
        r#"{"device":"d2","instance":"i1"}"#,
        105,
    ),
    (
        "q_many_total",
        "mi2d0",
        r#"{"device":"d0","instance":"i2","role":"m"}"#,
        106,
    ),
    (
        "q_many_total",
        "mi2d1",
        r#"{"device":"d1","instance":"i2","role":"m"}"#,
        107,
    ),
    (
        "q_many_total",
        "mi2d2",
        r#"{"device":"d2","instance":"i2","role":"m"}"#,
        108,
    ),
    (
        "q_many_total",
        "mi3d0",
        r#"{"__unit__":"bytes","device":"d0","instance":"i3"}"#,
        109,
    ),
    (
        "q_many_total",
        "mi3d1",
        r#"{"__unit__":"bytes","device":"d1","instance":"i3"}"#,
        110,
    ),
    (
        "q_many_total",
        "mi3d2",
        r#"{"__unit__":"bytes","device":"d2","instance":"i3"}"#,
        111,
    ),
    (
        "q_one_total",
        "oi0a",
        r#"{"instance":"i0","role":"a"}"#,
        112,
    ),
    (
        "q_one_total",
        "oi0a2",
        r#"{"instance":"i0","role":"a2"}"#,
        113,
    ),
    (
        "q_one_total",
        "oi1b",
        r#"{"instance":"i1","role":"b"}"#,
        114,
    ),
    (
        "q_one_total",
        "oi1b2",
        r#"{"instance":"i1","role":"b2"}"#,
        115,
    ),
    ("q_one_total", "oi2", r#"{"instance":"i2"}"#, 116),
    (
        "q_one_total",
        "oi3",
        r#"{"__unit__":"bytes","instance":"i3","role":"c"}"#,
        117,
    ),
    (
        "q_peer_total",
        "pi0",
        r#"{"instance":"i0","zone":"z0"}"#,
        118,
    ),
    (
        "q_peer_total",
        "pi1",
        r#"{"instance":"i1","zone":"z1"}"#,
        119,
    ),
    (
        "q_peer_total",
        "pi2",
        r#"{"instance":"i2","zone":"z2"}"#,
        120,
    ),
    (
        "q_peer_total",
        "pi3",
        r#"{"__unit__":"bytes","instance":"i3","zone":"z3"}"#,
        121,
    ),
    ("q_glob_total", "g", "{}", 122),
    ("q_dup_total", "di0", r#"{"instance":"i0"}"#, 123),
    (
        "q_dup_total",
        "di9a",
        r#"{"instance":"i9","role":"a"}"#,
        124,
    ),
    (
        "q_dup_total",
        "di9b",
        r#"{"instance":"i9","role":"b"}"#,
        125,
    ),
    (
        "q_empty_total",
        "ei1",
        r#"{"instance":"i1","role":""}"#,
        126,
    ),
];

/// Corpus Q's other three series, beside [`CORPUS_Q`].
const CORPUS_Q_MORE: [(&str, &str, &str, u32); 3] = [
    (
        "q_empty_total",
        "ei2e",
        r#"{"instance":"i2","role":""}"#,
        127,
    ),
    ("q_empty_total", "ei2", r#"{"instance":"i2"}"#, 128),
    (
        "q_emptyb_total",
        "bi1",
        r#"{"instance":"i1","role":""}"#,
        129,
    ),
];

/// Corpus Q (part 5, plan section 12) beside corpus P, ending at `end`:
/// the series of [`CORPUS_Q`], registered every hour of the 50 and
/// scraped every 15 s with corpus P's jitter, each `q_one_total` rising by
/// about 1e6 a scrape, `q_emptyb_total` by 0.1, the others by 1 to 10.
fn corpus_q_land(db: &str, end: i64) -> Vec<String> {
    let lo = end - 50 * HOUR;
    let rows = CORPUS_Q
        .iter()
        .chain(&CORPUS_Q_MORE)
        .map(|(m, k, l, seed)| format!("('{m}', '{k}', '{}', {seed})", l.replace('\'', "\\'")))
        .collect::<Vec<_>>()
        .join(", ");
    let series = format!(
        "CREATE TABLE {db}.rq_series ENGINE = Memory AS \
         SELECT metric, key, labels, seed, \
                bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                      bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                             toUInt128('79228162514264337593543950335'))) AS fp \
         FROM (SELECT metric, key, labels, seed, concat(metric, unhex('FF'), labels, unhex('FF')) AS buf \
               FROM values('metric String, key String, labels String, seed UInt32', {rows}))"
    );
    let registrations = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({lo}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
         FROM {db}.rq_series, numbers(50) AS n"
    );
    let samples = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, t, \
                1000. * (seed + 1) + sum(inc) OVER (PARTITION BY fp ORDER BY i \
                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS v \
         FROM ( \
           SELECT metric, fp, key, seed, i, t, \
             multiIf(metric = 'q_one_total', 1e6 + toFloat64(cityHash64(seed, i) % 10), \
                     metric = 'q_emptyb_total', 0.1, toFloat64(1 + cityHash64(seed, i) % 10)) AS inc \
           FROM ( \
             SELECT s.metric AS metric, s.fp AS fp, s.key AS key, s.seed AS seed, toInt64(n.number) AS i, \
                    toInt64({lo}) + 15000 * i + (100 + (7919 * seed) % 14800) + (toInt64((7 * seed + 13 * i) % 201) - 100) AS t \
             FROM {db}.rq_series AS s, numbers({sample_count}) AS n) \
           WHERE t <= {end} \
             AND NOT (metric = 'q_many_total' AND t > {gap_lo} AND t <= {gap_hi}) \
             AND NOT (key = 'oi0a' AND t >= {a_end}) \
             AND NOT (key = 'oi0a2' AND t < {a2_from}) \
             AND NOT (key = 'oi1b' AND t >= {b_end}) \
             AND NOT (key = 'oi1b2' AND t < {b2_from}))",
        sample_count = 50 * HOUR / SCRAPE,
        gap_lo = end - 12 * HOUR - 20 * MIN,
        gap_hi = end - 11 * HOUR - 40 * MIN,
        a_end = end - 12 * HOUR + 2 * MIN,
        a2_from = end - 12 * HOUR - 2 * MIN,
        b_end = end - 8 * HOUR,
        b2_from = end - 8 * HOUR - 3 * MIN,
    );
    let markers = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, s.metric, s.fp, x.t, \
                reinterpretAsFloat64(toUInt64(9218868437227405314)) \
         FROM (SELECT * FROM values('k String, t Int64', ('oi0a', {}), ('oi1b', {}))) AS x \
         JOIN {db}.rq_series AS s ON s.key = x.k",
        end - 12 * HOUR + 2 * MIN,
        end - 8 * HOUR,
    );
    vec![series, registrations, samples, markers]
}

/// Corpora P and Q in one build at the default levels, P's 60 s hole cut.
async fn corpus_pq(db: &str, end: i64) -> Built {
    let mut land = corpus_p_land(db, end, false);
    land.extend(corpus_q_land(db, end));
    let built = build(db, DEFAULTS, &land, end - 50 * HOUR, end - 10 * MIN, &[]).await;
    cut_runs(
        &built.admin,
        db,
        60,
        end - 6 * HOUR,
        end - 5 * HOUR - 30 * MIN,
    )
    .await;
    built
}

/// The group label sets of an answer, each sorted.
fn groups_of(answer: &Answer) -> std::collections::BTreeSet<String> {
    vector_or_matrix(answer)
        .keys()
        .map(|(l, _)| l.clone())
        .collect()
}

/// **T12 (issue #579 part 5): a matched binary under an aggregate answers
/// as in process**, for every row of the plan's T12 table, and the
/// in-process answers express what the rows pin.
#[tokio::test(flavor = "multi_thread")]
async fn a_matched_binary_under_an_aggregate_answers_as_in_process() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_pq(DB_Q12.name(), end).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let six_hours = range(end - 6 * HOUR, end, MIN);
    let fifteen_hours = range(end - 15 * HOUR, end, 2 * MIN);
    let instant = range(end - HOUR, end - HOUR, 0);
    let every = AGGREGATIONS;
    let mut cases: Vec<(String, MetricQueryParams)> = Vec::new();
    let mut add =
        |aggs: &[&str], groupings: &[&str], binary: &str, windows: &[&MetricQueryParams]| {
            for agg in aggs {
                for grouping in groupings {
                    for window in windows {
                        cases.push((aggregated(agg, grouping, binary), (*window).clone()));
                    }
                }
            }
        };
    let three = ["by (instance) ", "without (device) ", ""];
    // b1, b1c
    for op in ["+", "/", ">", "> bool"] {
        let inner = format!("rate(p_rx_total[5m]) {op} on (instance, device) rate(p_tx_total[5m])");
        add(&every, &three, &inner, &[&fifteen_hours, &instant]);
    }
    for op in [
        "==", "!=", "<", ">=", "<=", "== bool", "!= bool", "> bool", "< bool", ">= bool", "<= bool",
    ] {
        let inner = format!("rate(p_rx_total[5m]) {op} on (instance, device) rate(p_tx_total[5m])");
        add(&["sum"], &three, &inner, &[&fifteen_hours]);
    }
    // b2, b3
    let two = ["by (instance) ", "without (device) "];
    for op in ["-", "<="] {
        let inner =
            format!("rate(p_rx_total[5m]) {op} ignoring (__name__, __unit__) rate(p_tx_total[5m])");
        add(&["sum"], &two, &inner, &[&fifteen_hours]);
    }
    for inner in [
        "rate(p_rx_total[5m]) * on (instance, device) group_left rate(p_tx_total[5m])",
        "rate(p_rx_total[5m]) > on (instance, device) group_right rate(p_tx_total[5m])",
    ] {
        add(&["sum"], &two, inner, &[&fifteen_hours]);
    }
    // b4, b5, b6
    for op in ["*", "/", "<", "== bool"] {
        let inner = format!(
            "rate(q_many_total[5m]) {op} on (instance) group_left (role) rate(q_one_total[5m])"
        );
        add(
            &every,
            &["by (instance) ", "without (device) ", "by (role) ", ""],
            &inner,
            &[&six_hours, &instant],
        );
    }
    add(
        &["sum"],
        &["without (device) ", "by (role) "],
        "rate(q_many_total[5m]) - on (instance) group_left rate(q_one_total[5m])",
        &[&six_hours],
    );
    for op in ["/", ">"] {
        let inner =
            format!("rate(q_one_total[5m]) {op} on (instance) group_right rate(q_many_total[5m])");
        add(&every, &three, &inner, &[&six_hours, &instant]);
    }
    // b7, b8, b10
    for inner in [
        "rate(q_one_total[5m]) - on (instance) rate(q_peer_total[5m])",
        "rate(q_one_total[5m]) > ignoring (role, zone) rate(q_peer_total[5m])",
    ] {
        add(
            &["sum"],
            &["by (instance) ", "without (role) "],
            inner,
            &[&six_hours],
        );
    }
    add(
        &["sum"],
        &two,
        "rate(q_many_total[5m]) * on () group_left rate(q_glob_total[5m])",
        &[&six_hours],
    );
    add(
        &["sum"],
        &["by (instance) ", "without (role) "],
        "rate(q_one_total[5m]) + on (__name__, instance) rate(q_one_total[5m])",
        &[&six_hours],
    );
    // b12, b13, b11, b9
    add(
        &["sum"],
        &["by (role) ", "without (instance) "],
        "rate(q_empty_total{instance=\"i1\"}[5m]) * on (instance) group_left rate(q_one_total[5m])",
        &[&six_hours],
    );
    add(
        &["sum"],
        &["by (role) "],
        "rate(q_empty_total{instance=\"i1\"}[5m]) > rate(q_emptyb_total[5m])",
        &[&six_hours],
    );
    add(
        &["sum"],
        &["without (device) ", "by (role) "],
        "rate(q_many_total[5m]) < on (instance) group_left (__name__, role) rate(q_one_total[5m])",
        &[&six_hours],
    );
    for inner in [
        "irate(q_many_total[5m]) + on (instance) group_left (role) rate(q_one_total[5m])",
        "rate(q_one_total[5m]) + on (instance) group_right (role) irate(q_many_total[5m])",
    ] {
        add(&["sum"], &["by (role) "], inner, &[&six_hours]);
    }
    let mut failures = Vec::new();
    for (query, params) in &cases {
        failures.extend(pushed_against_in_process(&on, &off, query, params).await.2);
    }
    // Two names under `on (__name__, …)`: nothing matches.
    let query =
        "sum(rate(q_many_total[5m]) * on (__name__, instance) group_left rate(q_one_total[5m]))";
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &six_hours),
        ask(&off, &tenant, query, &six_hours)
    );
    if !vector_or_matrix(&on_answer).is_empty()
        || !vector_or_matrix(&off_answer).is_empty()
        || on_answer.pushed().is_empty()
    {
        failures.push(format!(
            "{query}: pushed {} cells, in process {}, pushed statements {}",
            vector_or_matrix(&on_answer).len(),
            vector_or_matrix(&off_answer).len(),
            on_answer.pushed().len()
        ));
    }
    // In process only: what the rows pin.
    let s1 = ask(
        &off,
        &tenant,
        "sum without (device) (rate(p_rx_total[5m]) > on (instance, device) rate(p_tx_total[5m]))",
        &fifteen_hours,
    )
    .await;
    if groups_of(&s1).iter().any(|g| g.contains("__unit__")) {
        failures.push(format!("s1: a group with __unit__: {:?}", groups_of(&s1)));
    }
    let s2 = ask(
        &off,
        &tenant,
        "sum by (role) (rate(q_many_total[5m]) * on (instance) group_left (role) rate(q_one_total[5m]))",
        &six_hours,
    )
    .await;
    let want: std::collections::BTreeSet<String> = [
        r#"[("role", "a2")]"#,
        r#"[("role", "b2")]"#,
        r#"[("role", "c")]"#,
        "[]",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    if groups_of(&s2) != want {
        failures.push(format!("s2: groups {:?}", groups_of(&s2)));
    }
    let s3 = ask(
        &off,
        &tenant,
        "sum without (device) (rate(q_many_total[5m]) * on (instance) group_left rate(q_one_total[5m]))",
        &six_hours,
    )
    .await;
    let g3 = groups_of(&s3);
    if !g3
        .iter()
        .any(|g| g.contains(r#"("instance", "i2")"#) && g.contains(r#"("role", "m")"#))
        || g3
            .iter()
            .any(|g| g.contains(r#"("instance", "i3")"#) && g.contains("__unit__"))
    {
        failures.push(format!("s3: groups {g3:?}"));
    }
    let b12 = ask(
        &off,
        &tenant,
        "sum by (role) (rate(q_empty_total{instance=\"i1\"}[5m]) * on (instance) group_left rate(q_one_total[5m]))",
        &six_hours,
    )
    .await;
    if groups_of(&b12) != ["[]".to_string()].into_iter().collect() {
        failures.push(format!("b12: in process, groups {:?}", groups_of(&b12)));
    }
    let b13 = ask(
        &off,
        &tenant,
        "sum by (role) (rate(q_empty_total{instance=\"i1\"}[5m]) > rate(q_emptyb_total[5m]))",
        &six_hours,
    )
    .await;
    if groups_of(&b13) != ["[]".to_string()].into_iter().collect() {
        failures.push(format!("b13: in process, groups {:?}", groups_of(&b13)));
    }
    built.finish().await;
    assert!(
        failures.is_empty(),
        "T12 ({} cases):\n{}",
        cases.len(),
        failures.join("\n")
    );
}

/// The text of `query`'s error on `engine`, or a line saying it answered.
async fn error_of(engine: &MetricsEngine, query: &str, params: &MetricQueryParams) -> String {
    match engine
        .query(&no_tenant(), &parse(query).expect("parse"), params)
        .await
    {
        Ok(_) => "answered".to_string(),
        Err(e) => e.to_string(),
    }
}

/// Whether `sent` holds a statement satisfying `first`, and after it at
/// least two level fetches of today's route.
fn then_two_level_fetches(
    sent: &[(String, bool)],
    first: impl Fn(&(String, bool)) -> bool,
) -> bool {
    sent.iter().position(first).is_some_and(|at| {
        sent[at + 1..]
            .iter()
            // Issue #810: today's route for a routed selector is its one
            // statement (`routed_fetch`).
            .filter(|(q, _)| {
                q.starts_with("WITH ifNull((SELECT count() FROM") && q.contains("toUInt8(0) AS arm")
            })
            .count()
            >= 2
    })
}

/// **T13 (issue #579 part 5): a matching error takes today's route**: both
/// engines fail with the same text, and the pushed engine sent the pair, then
/// its sides' level fetches.
#[tokio::test(flavor = "multi_thread")]
async fn a_matching_error_takes_todays_route() {
    skip_unless_live!();
    let end = p_end();
    let db = DB_Q13.name();
    let built = corpus_pq(db, end).await;
    let off = built.engine(true, None).await;
    let six_hours = range(end - 6 * HOUR, end, MIN);
    let fifteen_hours = range(end - 15 * HOUR, end, 2 * MIN);
    let rows: [(&str, &str, &MetricQueryParams, &[&str]); 9] = [
        (
            "a",
            "sum(rate(q_one_total[5m]) + on (instance) rate(q_many_total[5m]))",
            &six_hours,
            &[
                "found duplicate series for the match group",
                "right hand-side",
            ],
        ),
        (
            "b",
            "sum(rate(q_many_total[5m]) + on (instance) rate(q_one_total[5m]))",
            &six_hours,
            &["many-to-one matching must be explicit"],
        ),
        (
            "c",
            "sum(rate(q_many_total[5m]) * on (instance) group_left rate(q_one_total[5m]))",
            &fifteen_hours,
            &["{instance=\"i1\"} on the right hand-side"],
        ),
        (
            "d",
            "sum(rate(q_one_total[5m]) / on (instance) group_right rate(q_many_total[5m]))",
            &fifteen_hours,
            &["{instance=\"i1\"} on the left hand-side"],
        ),
        (
            "e",
            "sum(rate(q_many_total[5m]) * on (instance) group_left rate(q_dup_total[5m]))",
            &six_hours,
            &["{instance=\"i9\"} on the right hand-side"],
        ),
        (
            "f",
            "sum(rate(q_many_total[5m]) * on (instance) group_left (device) rate(q_one_total[5m]))",
            &six_hours,
            &["grouping labels must ensure unique matches"],
        ),
        (
            "g",
            "sum(rate(q_many_total[5m]) > on (instance) group_left (device) rate(q_one_total[5m]))",
            &six_hours,
            &["grouping labels must ensure unique matches"],
        ),
        (
            "h",
            "sum(rate(q_many_total[5m]) > on (instance) rate(q_one_total[5m]))",
            &six_hours,
            &["many-to-one matching must be explicit"],
        ),
        (
            "i",
            "sum by (role) (rate(q_empty_total{instance=\"i2\"}[5m]) * on (instance) group_left rate(q_one_total[5m]))",
            &six_hours,
            &["grouping labels must ensure unique matches"],
        ),
    ];
    let mut failures = Vec::new();
    for (row, query, params, fragments) in rows {
        let comment = format!("{db}_t13{row}_{}", now_ms());
        let on = built.pushed_engine(Some(&comment)).await;
        let (on_error, off_error) = (
            error_of(&on, query, params).await,
            error_of(&off, query, params).await,
        );
        if on_error != off_error {
            failures.push(format!(
                "({row}): push on {on_error:?}, push off {off_error:?}"
            ));
        }
        for fragment in fragments {
            if !off_error.contains(fragment) {
                failures.push(format!("({row}): {off_error:?} lacks {fragment:?}"));
            }
        }
        let sent = statements_in_order(&built.admin, &comment).await;
        if !then_two_level_fetches(&sent, |(q, _)| q.contains("AS matched")) {
            let brief: Vec<String> = sent
                .iter()
                .map(|(q, failed)| format!("{failed}: {}", q.lines().next().unwrap_or("")))
                .collect();
            failures.push(format!(
                "({row}): no pair then two level fetches: {brief:#?}"
            ));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T13:\n{}", failures.join("\n"));
}

/// The query of T14 and T15: `i0`'s two one-side series overlap where
/// the many side has no sample.
const T14_QUERY: &str = "sum by (instance) (rate(q_many_total[5m]) * on (instance) group_left (role) rate(q_one_total[5m]))";

/// **T14 (issue #579 part 5): a duplicate beside an empty side is
/// pushed.**
#[tokio::test(flavor = "multi_thread")]
async fn a_duplicate_beside_an_empty_side_is_pushed() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_pq(DB_Q14.name(), end).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let params = range(end - 14 * HOUR + MIN, end - 10 * HOUR, MIN);
    let (on_answer, off_answer, mut failures) =
        pushed_against_in_process(&on, &off, T14_QUERY, &params).await;
    if !on_answer.declines().is_empty() {
        failures.push(format!("declines {:?}", on_answer.declines()));
    }
    let count = ask(
        &off,
        &tenant,
        "count by (instance) (rate(q_one_total[5m]))",
        &params,
    )
    .await;
    let two = count
        .points()
        .iter()
        .any(|((l, _), v)| l.contains(r#"("instance", "i0")"#) && *v == 2.0);
    if !two {
        failures.push("in process, i0 never has two one-side series".to_string());
    }
    let near = off_answer
        .points()
        .keys()
        .any(|(_, ts)| (ts - (end - 12 * HOUR)).abs() <= 10 * MIN);
    if near {
        failures.push("the binary answers within 10 minutes of end − 12 h".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T14:\n{}", failures.join("\n"));
}

/// **T15 (issue #579 part 5, after #18 part 2b): a filled request pushes
/// its match node** in the bucket ends' read.
#[tokio::test(flavor = "multi_thread")]
async fn a_filled_request_pushes_its_match_node() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_pq(DB_Q15.name(), end).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    let params = range(end - 6 * HOUR + 30_000, end - 30_000, 30_000);
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, T14_QUERY, &params),
        ask(&off, &tenant, T14_QUERY, &params)
    );
    let mut failures = Vec::new();
    if !on_answer.declines().is_empty() {
        failures.push(format!("declines {:?}", on_answer.declines()));
    }
    if !on_answer
        .pushed()
        .iter()
        .any(|s| s.contains("60000 AS grid_step") && s.contains("AS matched"))
    {
        failures.push(format!(
            "no pair on the bucket ends: {} pushed",
            on_answer.pushed().len()
        ));
    }
    if vector_or_matrix(&off_answer).is_empty() {
        failures.push("in process, empty".to_string());
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer) {
        failures.push("cells differ from push off".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T15:\n{}", failures.join("\n"));
}

/// **T18 (issue #579 part 5, review r1): a match whose only include label
/// is `__name__` answers as in process**, under `group_left` and
/// `group_right`, arithmetic and comparison.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_only_include_answers_as_in_process() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_pq(DB_Q18.name(), end).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let six_hours = range(end - 6 * HOUR, end, MIN);
    let mut failures = Vec::new();
    for inner in [
        "rate(q_many_total[5m]) * on (instance) group_left (__name__) rate(q_one_total[5m])",
        "rate(q_one_total[5m]) * on (instance) group_right (__name__) rate(q_many_total[5m])",
        "rate(q_many_total[5m]) < on (instance) group_left (__name__) rate(q_one_total[5m])",
        "rate(q_one_total[5m]) > on (instance) group_right (__name__) rate(q_many_total[5m])",
    ] {
        for grouping in ["", "by (instance) ", "without (device) "] {
            let query = format!("sum {grouping}({inner})");
            failures.extend(
                pushed_against_in_process(&on, &off, &query, &six_hours)
                    .await
                    .2,
            );
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T18:\n{}", failures.join("\n"));
}

// ---------------------------------------------------------------- #810
//
// Issue #810 part 1: a query read at a rollup level sends one statement per
// read, and that statement reads only the level.

static DB_T2: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t810_2");
static DB_T8: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t810_8");
static DB_T14: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t810_14");

/// A per-test comment, unique to this run.
fn comment_for(db: &str, what: &str) -> String {
    format!("{db}_{what}_{}", now_ms())
}

/// Whether a logged statement read `table`.
fn reads_table(read: &LoggedRead, table: &str) -> bool {
    read.tables.iter().any(|t| t == table)
}

/// The tables of every logged statement, one line each.
/// The lookup a selector the label cache cannot list sends before its read:
/// statement 1 (issue #980 part 2), or a pushed aggregate's, which names no
/// limit (issue #989 step P8a).
fn is_lookup(query: &str) -> bool {
    query.starts_with("SELECT fingerprint, ")
        && query.contains("SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels")
        && (query.contains("\nLIMIT 257") || query.contains(" AS key FROM (\n"))
}

fn brief(sent: &[LoggedRead]) -> Vec<String> {
    sent.iter()
        .map(|read| {
            format!(
                "{} rows, {:?}: {}",
                read.read_rows,
                read.tables,
                read.query.lines().next().unwrap_or("")
            )
        })
        .collect()
}

/// The text of `sql` with every gate condition of issue #810 replaced by
/// `1`: the level reads' `hist_n = 0` and the raw arms' `hist_n > 0`.
fn ungated(sql: &str) -> String {
    sql.replace("hist_n = 0", "1").replace("hist_n > 0", "1")
}

#[derive(Row, serde::Serialize, serde::Deserialize)]
struct ListText {
    text: String,
}

/// `sql`, a range node's, able to run on its own: the table sent beside it
/// written in its place. The series of its one metric are numbered by ID, in
/// one group; those of a pair's two are matched by their places.
async fn with_its_table(admin: &ChClient, db: &str, sql: &str, metrics: &[&str]) -> String {
    let mut rows = Vec::new();
    for (metric, side) in metrics.iter().zip([1, 2]) {
        let ids = format!(
            "SELECT toString(arraySort(groupUniqArray(toString(fingerprint)))) AS text \
             FROM {db}.metric_labels WHERE metric_name = '{metric}'"
        );
        let mut found = admin
            .query_stream::<ListText>(&ids, &QuerySettings::new())
            .await
            .expect("the series");
        let list = found.next().await.expect("a row").expect("decode").text;
        rows.push(format!(
            "SELECT row.1 AS fp, row.2 * 2 + {side} AS rank, '1' AS labels, \
             toUInt32(row.2) AS matched, toUInt8({side}) AS side, toUInt32(1) AS grouped \
             FROM (SELECT arrayJoin(arrayZip(\
             CAST({list}, 'Array(UInt128)'), arrayEnumerate({list}))) AS row)"
        ));
    }
    let table = format!("({})", rows.join(" UNION ALL "));
    sql.replace("FROM ids_lhs", &format!("FROM {table}"))
}

/// The rows `sql` reads, sent on its own under the settings a routed
/// statement carries, from its `system.query_log` row.
async fn rows_read(admin: &ChClient, sql: &str, what: &str) -> u64 {
    logged_run(admin, sql, what).await.read_rows
}

/// `sql` sent on its own under the settings a routed statement carries,
/// with the query condition cache off: its `system.query_log` row.
async fn logged_run(admin: &ChClient, sql: &str, what: &str) -> LoggedRead {
    // Unique across the tests that run at once over a shared database.
    let comment = format!("t810-gate-{what}-{}", uuid::Uuid::new_v4().simple());
    // The client binds `?`: written `??`, as the dispatcher escapes it.
    admin
        .execute(
            &sql.replace('?', "??"),
            &QuerySettings::new()
                .set("max_memory_usage", 4_294_967_296u64)
                .set("join_algorithm", "hash")
                .set("max_bytes_before_external_group_by", 0u64)
                // The cache off, as `query_log_gates.rs` does: a gate
                // check subtracts two runs, which are comparable only when
                // neither is served from the other's cache.
                .set("use_query_condition_cache", 0u64)
                .set("log_comment", comment.as_str()),
            Idempotency::Idempotent,
        )
        .await
        .unwrap_or_else(|e| panic!("{what}: {e}\nSQL:\n{sql}"));
    let sent = logged(admin, &comment).await;
    assert_eq!(sent.len(), 1, "{what}: one statement");
    // Test 5a: the two runs a gate check compares are comparable only with
    // the query condition cache off; on 26.11 the second run of the same
    // condition otherwise skips granules the first one read.
    assert_eq!(
        sent[0].condition_cache, "0",
        "{what}: the run must carry use_query_condition_cache = 0"
    );
    sent[0].clone()
}

/// The figures (b1) of `a_pushed_node_reads_no_more_than_in_process` sums,
/// one per counted statement: each statement re-run on its own through
/// [`logged_run`], with the query condition cache off. The engines' own
/// runs leave it on, and on ClickHouse 26.11 the in-process run reuses the
/// pushed run's entries, so their logged rows are not comparable.
async fn b1_figures(admin: &ChClient, counted: &[&LoggedRead], what: &str) -> Vec<LoggedRead> {
    let mut out = Vec::new();
    for (i, read) in counted.iter().enumerate() {
        out.push(logged_run(admin, &read.query, &format!("{what}-{i}")).await);
    }
    out
}

/// The columns of each table a gate holds back, as the routed statements
/// read them.
fn gated_columns(table: &str) -> &'static str {
    if table == "metric_samples" {
        "org_id String, fingerprint UInt128, unix_milli Int64, value Float64"
    } else {
        "kind UInt8, org_id String, fingerprint UInt128, t_end Int64, t_last Int64, \
         last Float64, min Float64, max Float64, sum Float64, count UInt32, inc Float64, \
         flags UInt8"
    }
}

/// The rows `sql` reads from `{db}.{table}`: its rows read, less those of
/// the same text with that table replaced by an empty table of its
/// columns. The empty table is in a database of its own, so a shared
/// fixture database is never written to.
async fn rows_from(admin: &ChClient, db: &str, sql: &str, table: &str, what: &str) -> u64 {
    let scratch = format!("{db}_gate_{}", uuid::Uuid::new_v4().simple());
    exec(admin, &format!("CREATE DATABASE {scratch}")).await;
    exec(
        admin,
        &format!(
            "CREATE TABLE {scratch}.empty ({}) ENGINE = MergeTree ORDER BY tuple()",
            gated_columns(table)
        ),
    )
    .await;
    let from = format!("FROM {table}\n");
    assert!(
        sql.contains(&from),
        "{what}: the statement reads {table}:\n{sql}"
    );
    let swapped = sql.replace(&from, &format!("FROM {scratch}.empty\n"));
    let all = rows_read(admin, sql, what).await;
    let rest = rows_read(admin, &swapped, &format!("{what}-without")).await;
    exec(admin, &format!("DROP DATABASE {scratch} SYNC")).await;
    all.saturating_sub(rest)
}

/// The gate check (issue #810, plan section 6, as built): the rows `sql` as
/// sent reads from `{db}.{table}`, none, and the rows the same text with
/// every gate replaced by `1` reads from it, at least `expected_rows`, the rows the
/// gates hold back. Each statement is sent on its own, and again with the
/// table replaced by an empty copy, so the figures are that table's. The
/// two figures, and the failures.
async fn gate_check(
    admin: &ChClient,
    db: &str,
    sql: &str,
    table: &str,
    expected_rows: u64,
) -> (u64, u64, Vec<String>) {
    let gated = rows_from(admin, db, sql, table, "gated").await;
    let open = rows_from(admin, db, &ungated(sql), table, "ungated").await;
    let mut failures = Vec::new();
    if gated != 0 {
        failures.push(format!("{table}: {gated} rows read under the gate"));
    }
    if open < expected_rows {
        failures.push(format!(
            "{table}: {open} rows read without the gate, under the {expected_rows} it holds back"
        ));
    }
    println!(
        "gate check {db}.{table}: gated {gated} rows, ungated {open} rows, rows held back {expected_rows}"
    );
    (gated, open, failures)
}

/// One count from `sql`.
async fn count_of(admin: &ChClient, sql: &str) -> u64 {
    let values = ints(admin, &format!("SELECT toInt64(ifNull(({sql}), 0)) AS v")).await;
    u64::try_from(values[0]).expect("a count")
}

/// The data rows of `table` of the series of `metric` matching `extra`
/// with `t_end` in `(lo, hi]`.
async fn level_rows_of(
    admin: &ChClient,
    db: &str,
    table: &str,
    metric: &str,
    extra: &str,
    (lo, hi): (i64, i64),
) -> u64 {
    count_of(
        admin,
        &format!(
            "SELECT count() FROM {db}.{table} WHERE kind = 0 AND t_end > {lo} AND t_end <= {hi} \
             AND fingerprint IN (SELECT fingerprint FROM {db}.metric_labels \
                                 WHERE metric_name = '{metric}'{extra})"
        ),
    )
    .await
}

/// The raw samples of `metric` with `unix_milli` in `(lo, hi]`.
async fn raw_rows_of(admin: &ChClient, db: &str, metric: &str, (lo, hi): (i64, i64)) -> u64 {
    count_of(
        admin,
        &format!(
            "SELECT count() FROM {db}.metric_samples WHERE unix_milli > {lo} AND unix_milli <= {hi} \
             AND fingerprint IN (SELECT fingerprint FROM {db}.metric_labels \
                                 WHERE metric_name = '{metric}')"
        ),
    )
    .await
}

/// **T1 (issue #810): a panel at a level is one statement**, reading the
/// route's level and no raw sample.
#[tokio::test(flavor = "multi_thread")]
async fn a_panel_at_a_level_is_one_statement() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("a_panel_at_a_level_is_one_statement")
        .await;
    let db = built.db().to_string();
    let mut failures = Vec::new();
    for (what, query, params, level, not) in [
        (
            "a",
            "sum by (instance) (rate(p_rx_total[1m]))",
            range(end - 3 * HOUR - 30_000, end - 30_000, SCRAPE),
            "metric_samples_60s",
            vec!["metric_samples"],
        ),
        (
            "b",
            "sum by (instance) (rate(p_rx_total[2m15s]))",
            range(end - DAY, end, 2 * MIN),
            "metric_samples_720s",
            vec!["metric_samples_60s", "metric_samples"],
        ),
    ] {
        let comment = comment_for(&db, &format!("t1{what}"));
        let engine = built.pushed_engine(Some(&comment)).await;
        engine
            .query(&no_tenant(), &parse(query).expect("parse"), &params)
            .await
            .expect("the panel");
        let sent = logged(&built.admin, &comment).await;
        if sent.len() != 1 {
            failures.push(format!(
                "({what}) {} statements: {:#?}",
                sent.len(),
                brief(&sent)
            ));
            continue;
        }
        if !reads_table(&sent[0], &format!("{db}.{level}")) {
            failures.push(format!("({what}) {level} not read: {:#?}", brief(&sent)));
        }
        for table in not {
            if reads_table(&sent[0], &format!("{db}.{table}")) {
                failures.push(format!("({what}) {table} read: {:#?}", brief(&sent)));
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T1:\n{}", failures.join("\n"));
}

/// Issue #810: one counter `c`, sampled every 15 s on the boundary over
/// `(end − 4 h, end]`, valued `1e6 +` the seconds since `end − 4 h`, its
/// first level built to `built_to`. The default levels; only the first is
/// built.
async fn one_counter(db: &str, end: i64, built_to: i64) -> Built {
    let lo = end - 4 * HOUR;
    let fp = "toUInt128('24000000000000000000000000000000810001')";
    let land = vec![
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'c', {fp}, \
                    toInt64({lo}) + toInt64(number) * {HOUR} + 1000, '{{\"job\":\"c\"}}', 0 FROM numbers(5)"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'c', {fp}, \
                    toInt64({lo}) + toInt64(number) * {SCRAPE}, 1e6 + toFloat64(number) * 15 \
             FROM numbers(1, {})",
            4 * HOUR / SCRAPE
        ),
    ];
    let (bootstrap, admin, ctx) = first_only(db, DEFAULTS, &land, lo, built_to).await;
    warm(bootstrap, admin, ctx, &[]).await
}

/// The anchor of [`one_counter`]'s cases: a whole minute, an hour ago.
fn minute_end() -> i64 {
    (now_ms() / HOUR) * HOUR - HOUR
}

/// **E1 (issue #836): a panel read at a level ends at the newest built
/// bucket.** A counter rising 1 a second over 4 h, the first level built to
/// `W = end - 10 min`; `sum(rate(c[1m]))` over 8 h at 15 s, pushed and in
/// process: every step with its window inside the data and at or before
/// `W` is 1.0, every later step absent, one statement each.
#[tokio::test(flavor = "multi_thread")]
async fn a_panel_at_a_level_ends_at_the_newest_built_bucket() {
    skip_unless_live!();
    let end = minute_end();
    let watermark = end - 10 * MIN;
    let built = one_counter(DB_T2.name(), end, watermark).await;
    let db = built.db().to_string();
    let query = "sum(rate(c[1m]))";
    let params = range(end - 8 * HOUR, end, SCRAPE);
    // The data starts 4 h before `end`; a window wholly inside it.
    let first = end - 4 * HOUR + 10 * MIN;
    let tenant = no_tenant();
    let mut failures = Vec::new();
    for (name, pushed) in [("pushed", true), ("in process", false)] {
        let comment = comment_for(&db, &format!("e1{}", u8::from(pushed)));
        let engine = if pushed {
            built.pushed_engine(Some(&comment)).await
        } else {
            built.engine(true, Some(&comment)).await
        };
        let points = ask(&engine, &tenant, query, &params).await.points();
        for step in times_of(&params) {
            let got = points
                .iter()
                .find(|((_, at), _)| *at == step)
                .map(|(_, v)| *v);
            let ok = if step > watermark {
                got.is_none()
            } else if step >= first {
                got.is_some_and(|v| (v - 1.0).abs() <= 1e-12)
            } else {
                true
            };
            if !ok {
                failures.push(format!("{name} at {step} (W {watermark}): got {got:?}"));
            }
        }
        let sent = logged(&built.admin, &comment).await;
        if sent.len() != 1 {
            failures.push(format!("{name}: {} statements", sent.len()));
        }
    }
    built.finish().await;
    assert!(
        failures.is_empty(),
        "E1: {} failures, first 20:\n{}",
        failures.len(),
        failures
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

static DB_ZERO: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p7a_l9");

/// **T-P7a-L9** (issue #989 step P7a): two series are equal by their
/// numbers. 0 equals -0, an infinity equals itself, and nothing equals a
/// value that is not a number, in each form of the match, read from the
/// samples and at a level, over a range and at an instant: which series, at
/// which times, and from which tables the two sides were read.
#[tokio::test(flavor = "multi_thread")]
async fn t_p7a_l9_a_join_compares_numbers() {
    skip_unless_live!();
    let end = minute_end();
    let lo = end - 12 * HOUR;
    let db = DB_ZERO.name();
    // `signs` turns to -0, or back, with the last reading of each minute.
    let signs = "if(intDiv(n, 4) % 2 = 1, -0., 0.)";
    let cases = [
        ("above", "inf", "inf"),
        ("apart", "toFloat64(n)", "toFloat64(2 * n)"),
        ("below", "-inf", "-inf"),
        ("crossed", "inf", "-inf"),
        ("half", "nan", "1."),
        ("minus", signs, "0."),
        ("nan", "nan", "nan"),
        ("same", "toFloat64(n)", "toFloat64(n)"),
        ("zero", "0.", signs),
    ];
    let head = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, "
    );
    let now = "'', toInt64(toUnixTimestamp64Milli(now64(3)))";
    let mut land = Vec::new();
    for (number, (case, left, right)) in cases.iter().enumerate() {
        for (metric, digit, value) in [("a", 1, left), ("b", 2, right)] {
            let id = format!("toUInt128('2400000000000000000000000000000098{digit}00{number}')");
            land.push(format!(
                "{head}labels, value_type) SELECT {now}, 2, '{metric}', {id}, \
                 {lo} + toInt64(number) * {HOUR} + 1000, '{{\"s\":\"{case}\"}}', 0 FROM numbers(13)"
            ));
            land.push(format!(
                "{head}value) SELECT {now}, 0, '{metric}', {id}, {lo} + n * {SCRAPE}, {value} \
                 FROM (SELECT toInt64(number) AS n FROM numbers(1, {}))",
                12 * HOUR / SCRAPE
            ));
        }
    }
    let (bootstrap, admin, ctx) = first_only(db, DEFAULTS, &land, lo, end).await;
    let built = warm(bootstrap, admin, ctx, &[]).await;
    let (on, off) = (
        built.pushed_engine(None).await,
        built.engine(true, None).await,
    );
    let tenant = no_tenant();
    // Off the minute, so read from the samples; and at whole minutes.
    let raw = range(end - 30 * MIN - SCRAPE, end - SCRAPE, 45_000);
    let level = range(end - 6 * HOUR, end, MIN);
    let instant = |at: i64| range(at, at, 0);
    let (readings, rates) = (
        "above below minus same zero",
        // An infinity less itself is not a number.
        "minus same zero",
    );
    let both = |function: &str, span: &str| {
        (
            format!("{function}(a[{span}])"),
            format!("{function}(b[{span}])"),
        )
    };
    // Whether `a` and `b` are each read from a level.
    const SAMPLES: [bool; 2] = [false, false];
    const LEVEL: [bool; 2] = [true, true];
    let mut asked = Vec::new();
    for (function, equal) in [("last_over_time", readings), ("rate", rates)] {
        let (left, right) = both(function, "3m");
        for on_labels in ["", "ignoring () ", "on (s) ", "on (s) group_left () "] {
            let pair = format!("count by (s) ({left} == {on_labels}{right})");
            for window in [&raw, &instant(end - SCRAPE), &instant(end - 5 * SCRAPE)] {
                asked.push((pair.clone(), window.clone(), SAMPLES, equal));
            }
        }
    }
    let (left, right) = both("last_over_time", "3m");
    for (operator, kept) in [
        ("!=", "apart crossed half nan"),
        ("<=", "above apart below minus same zero"),
        (">=", "above below crossed minus same zero"),
    ] {
        let pair = format!("count by (s) ({left} {operator} {right})");
        asked.push((pair, raw.clone(), SAMPLES, kept));
    }
    // A level on both sides, and on one.
    let (last_left, last_right) = both("last_over_time", "5h");
    let (rate_left, rate_right) = both("rate", "301m");
    for (pair, read, equal) in [
        (format!("{last_left} == {last_right}"), LEVEL, readings),
        (format!("{rate_left} == {rate_right}"), LEVEL, rates),
        (
            format!("{rate_left} == irate(b[301m])"),
            [true, false],
            rates,
        ),
        (
            format!("irate(a[301m]) == {rate_right}"),
            [false, true],
            rates,
        ),
    ] {
        let pair = format!("count by (s) ({pair})");
        for window in [&level, &instant(end), &instant(end - MIN)] {
            asked.push((pair.clone(), window.clone(), read, equal));
        }
    }
    let mut failures = Vec::new();
    for (query, window, read, equal) in &asked {
        let (pushed, evaluated) = futures::join!(
            ask(&on, &tenant, query, window),
            ask(&off, &tenant, query, window)
        );
        let sent = pushed.pushed().join("\n");
        let lines: Vec<&str> = sent.lines().collect();
        // Each read's table of series, named in the line after its source;
        // the read of how far a level is built names none.
        let mut reads: Vec<(&str, bool)> = lines
            .windows(2)
            .filter(|pair| pair[0].contains("FROM metric_samples"))
            .filter(|pair| !pair[1].contains("fingerprint = 0"))
            .map(|pair| {
                let table = ["ids_lhs", "ids_rhs"]
                    .into_iter()
                    .find(|table| pair[1].contains(table));
                (table.unwrap_or(pair[1]), reads_a_level(pair[0]))
            })
            .collect();
        reads.sort_unstable();
        // Two sides of one function and source are one read.
        let mut wanted = vec![("ids_lhs", read[0])];
        if read[0] != read[1] {
            wanted.push(("ids_rhs", read[1]));
        }
        if reads != wanted {
            failures.push(format!("{query} at {window:?}: read {reads:?}"));
        }
        let times = if window.step_ms == 0 {
            // An instant's answer holds no time of its own.
            vec![0]
        } else {
            times_of(window)
        };
        let want: Vec<(String, i64, f64)> = equal
            .split(' ')
            .flat_map(|case| {
                let labels = format!("[(\"s\", \"{case}\")]");
                times.iter().map(move |at| (labels.clone(), *at, 1.0))
            })
            .collect();
        for (name, answer) in [("pushed", &pushed), ("in process", &evaluated)] {
            let points = answer.points().into_iter();
            let got: Vec<(String, i64, f64)> = points
                .map(|((labels, at), value)| (labels, at, value))
                .collect();
            if got != want || answer.annotations.base_messages() != (vec![], vec![]) {
                let differ = got.iter().zip(&want).find(|(got, want)| got != want);
                failures.push(format!(
                    "{name}, {query} at {window:?}: {} points, not {}; {differ:?}",
                    got.len(),
                    want.len()
                ));
            }
        }
    }
    built.finish().await;
    println!("T-P7a-L9: {} requests", asked.len());
    assert!(
        failures.is_empty(),
        "T-P7a-L9: {} of {}\n{}",
        failures.len(),
        asked.len(),
        failures.join("\n")
    );
}

static DB_P8D: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8d_1");

/// What T-P8d-1 expects of a query: the seconds after the first reading that
/// the value of `clock` tells, a number, or no answer.
#[derive(Debug, Clone, Copy)]
enum Told {
    Clock(i64),
    Number(f64),
    Nothing,
}
/// A request, and its answer by step.
type Ask = (String, MetricQueryParams, Vec<(i64, Told)>);

/// **T-P8d-1** (issue #989 step P8d): an answer read at a level for one
/// window is that of the window ending where the level is built, if that is
/// earlier than asked: in the database and read in, for each function, with
/// `offset` and `@`, alone, in a pair and beside another selector. `clock`
/// reads its own time, so its last value in a window tells where the window
/// ends and its first where it starts; `c` rises 100 a second, `d` 7, `one`
/// is 1. Every number expected is written here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p8d_1_one_window_at_a_level_ends_where_the_level_does() {
    skip_unless_live!();
    let now = minute_end();
    let lo = now - 18 * HOUR;
    let db = DB_P8D.name();
    // Within five minutes and the longest a healthy level is behind.
    let lag = 8 * MIN;
    let mut land = Vec::new();
    for (number, (metric, value)) in [
        ("clock", "n * 15"),
        ("c", "n * 1500"),
        ("d", "n * 105"),
        ("one", "1"),
    ]
    .iter()
    .enumerate()
    {
        let id = format!("toUInt128('2400000000000000000000000000000098900{number}')");
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{metric}', {id}, \
                    {lo} + toInt64(number) * {HOUR} + 1000, '{{\"job\":\"p\"}}', 0 FROM numbers(19)"
        ));
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{metric}', {id}, {lo} + n * {SCRAPE}, toFloat64({value}) \
             FROM (SELECT toInt64(number) AS n FROM numbers(1, {}))",
            18 * HOUR / SCRAPE
        ));
    }
    // One reading, 7, eleven minutes ago: within five minutes of where the
    // level is built to, and within ten of nothing asked.
    let once = "toUInt128('24000000000000000000000000000000989009')";
    land.push(format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'once', {once}, \
                {lo} + toInt64(number) * {HOUR} + 1000, '{{\"job\":\"p\"}}', 0 FROM numbers(19)"
    ));
    land.push(format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'once', {once}, {}, 7.",
        now - 11 * MIN
    ));
    let (bootstrap, admin, ctx) = first_only(db, DEFAULTS, &land, lo, now - lag).await;
    let built = warm(bootstrap, admin, ctx, &[]).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let tenant = no_tenant();
    // Seconds after `lo`: the time asked, and the level's end.
    let asked = 18 * 3_600;
    let end = asked - lag / 1_000;
    let hour = 3_600;
    let (clock, number) = (Told::Clock, Told::Number);
    let instant = [
        ("sum(rate(c[3h]))", number(100.0)),
        ("sum(increase(c[3h]))", number(1_080_000.0)),
        ("sum(sum_over_time(one[3h]))", number(720.0)),
        ("sum(avg_over_time(one[3h]))", number(1.0)),
        ("max(last_over_time(clock[3h]))", clock(end)),
        ("max(max_over_time(clock[3h]))", clock(end)),
        ("min(min_over_time(clock[3h]))", clock(end - 3 * hour + 15)),
        ("count(present_over_time(clock[3h]))", number(1.0)),
        // A number inside, and beside.
        ("sum(increase(c[3h]) + 3)", number(1_080_003.0)),
        ("sum(increase(c[3h])) + 3", number(1_080_003.0)),
        // A window that ends after the built time by less than the lag, and
        // one that ends before it.
        ("max(last_over_time(clock[3h] offset 1m))", clock(end)),
        (
            "max(last_over_time(clock[3h] offset 1h))",
            clock(asked - hour),
        ),
        ("sum(rate(c[3h] offset 1h))", number(100.0)),
        ("max(last_over_time(clock[3h] @ NOW))", clock(end)),
        ("sum(increase(c[3h] @ NOW))", number(1_080_000.0)),
        ("max(last_over_time(clock[3h] @ PAST))", clock(asked - hour)),
        // Pairs: of one range, of two, of two times.
        ("sum(rate(c[3h]) - rate(d[3h]))", number(93.0)),
        ("sum(increase(c[4h]) - increase(c[3h]))", number(360_000.0)),
        (
            "sum(rate(c[3h]) / rate(d[3h] offset 1h))",
            number(100.0 / 7.0),
        ),
        // Both sides of this one end past the built time.
        (
            "sum(increase(c[3h]) / increase(c[3h] offset 1m))",
            number(1.0),
        ),
        (
            "sum(last_over_time(clock[3h]) - rate(c[3h]))",
            clock(end - 100),
        ),
        // Each side of a pair ends its own window.
        (
            "sum(last_over_time(clock[3h]) - last_over_time(clock[3h] offset 1h))",
            clock(end - (asked - hour)),
        ),
        (
            "last_over_time(clock[3h]) - last_over_time(clock[3h] offset 1h)",
            clock(end - (asked - hour)),
        ),
        // The time asked, whatever reads it.
        ("max_over_time(one[3h]) + scalar(minute())", number(1.0)),
        // Beside a selector that is read in, and the time asked itself.
        (
            "sum(rate(c[3h])) + scalar(max_over_time(clock[3h]))",
            clock(end + 100),
        ),
        ("sum(rate(c[3h])) * 0 + time() - EPOCH", clock(asked)),
        ("max_over_time(one[3h]) * time() - EPOCH", clock(asked)),
        // Beside a function that reads samples.
        (
            "sum(rate(c[3h])) + sum(stddev_over_time(one[3h]))",
            number(100.0),
        ),
        // Read in alone.
        ("rate(c[3h])", number(100.0)),
        ("last_over_time(clock[3h] offset 1h)", clock(asked - hour)),
        // The 12-minute level, of which nothing is built.
        ("sum(rate(c[17h]))", Told::Nothing),
        ("rate(c[17h])", Told::Nothing),
        ("absent_over_time(c[17h])", number(1.0)),
    ];
    let at = |time: i64| MetricQueryParams {
        start_ms: time,
        end_ms: time,
        step_ms: 0,
        peer_view: None,
    };
    let steps = |start: i64, end: i64, step: i64| MetricQueryParams {
        start_ms: start,
        end_ms: end,
        step_ms: step,
        peer_view: None,
    };
    let mut asks: Vec<Ask> = Vec::new();
    for (query, told) in instant {
        asks.push((query.to_string(), at(now), vec![(now, told)]));
    }
    // Step P6b: a plain metric's instant is read from its samples.
    asks.push((
        "topk(1, clock)".to_string(),
        at(now),
        vec![(now, clock(asked))],
    ));
    // A time long built, inside a build of an hour, so that its run row ends
    // after it: nothing moves.
    let long_built = now - HOUR - HOUR / 2;
    let past = |query: &str, told| (query.to_string(), at(long_built), vec![(long_built, told)]);
    asks.push(past(
        "max(last_over_time(clock[3h]))",
        clock(asked - hour - hour / 2),
    ));
    asks.push(past("sum(rate(c[3h]))", number(100.0)));
    // At a time that is no bucket end of the 12-minute level its range allows,
    // the one-minute level is read.
    asks.push((
        "last_over_time(clock[17h])".to_string(),
        at(now - MIN),
        vec![(now - MIN, clock(end))],
    ));
    // Over a range: `@` fixes one window for every step, the pair's other
    // side moves with them.
    let six = steps(now - 6 * HOUR, now - HOUR, HOUR);
    let every = |told: fn(i64) -> Told| -> Vec<(i64, Told)> {
        (1..=6)
            .rev()
            .map(|ago| (now - ago * HOUR, told(18 - ago)))
            .collect()
    };
    asks.push((
        "max(last_over_time(clock[3h] @ NOW))".to_string(),
        six.clone(),
        every(|_| Told::Clock(18 * 3_600 - 480)),
    ));
    asks.push((
        "last_over_time(clock[3h] @ NOW)".to_string(),
        six.clone(),
        every(|_| Told::Clock(18 * 3_600 - 480)),
    ));
    // A plain metric: the last value of the window of five minutes.
    for query in [
        "sum(clock @ NOW)",
        "min by (job) (clock @ NOW)",
        "avg(clock @ NOW > 5)",
        "topk(1, clock @ NOW)",
        "clock @ NOW",
    ] {
        asks.push((
            query.to_string(),
            six.clone(),
            every(|_| Told::Clock(18 * 3_600 - 480)),
        ));
    }
    for query in ["sum(once @ NOW)", "once @ NOW"] {
        asks.push((query.to_string(), six.clone(), every(|_| Told::Number(7.0))));
    }
    // Data time ends at a minute, the time asked half a one after it.
    asks.push((
        "last_over_time(clock[3h] offset 30s)".to_string(),
        at(now + 30_000),
        vec![(now + 30_000, clock(end))],
    ));
    for query in [
        "sum(sum_over_time(one[3h] @ NOW))",
        "sum_over_time(one[3h] @ NOW)",
        "sum by (job) (sum_over_time(one[3h] @ NOW))",
    ] {
        asks.push((
            query.to_string(),
            six.clone(),
            every(|_| Told::Number(720.0)),
        ));
    }
    asks.push((
        "sum(last_over_time(clock[3h] @ NOW) - last_over_time(clock[3h]))".to_string(),
        six.clone(),
        every(|hours| Told::Clock((18 - hours) * 3_600 - 480)),
    ));
    // Step P8b2: a plain metric in a pair ends its own window too, and beside
    // one that moves with the steps those past the built time have no value.
    let ends = |back: i64| (18 * 3_600 - back) as f64;
    for (query, told) in [
        (
            "sum(clock @ NOW / clock @ NOW offset 10m)",
            ends(480) / ends(600),
        ),
        ("sum(rate(c[10m] @ NOW) / (one @ NOW))", 100.0),
    ] {
        let steps = every(|_| Told::Nothing).into_iter();
        let steps = steps.map(|(time, _)| (time, number(told)));
        asks.push((query.to_string(), six.clone(), steps.collect()));
    }
    let to_now = (0..=4).rev().map(|ago| match ago {
        0 => (now, Told::Nothing),
        _ => (now - ago * HOUR, number(ends(ago * 3_600) / ends(480))),
    });
    asks.push((
        "sum(clock / clock @ NOW)".to_string(),
        steps(now - 4 * HOUR, now, HOUR),
        to_now.collect(),
    ));
    // One step, in the bucket after the last one built, and an hour before.
    for (time, told) in [(now - lag + MIN, Told::Nothing), (now - HOUR, number(1.0))] {
        asks.push((
            "sum(clock / clock)".to_string(),
            steps(time, time + 4 * HOUR, 5 * HOUR),
            vec![(time, told)],
        ));
    }
    // One step alone: a request of no length reads raw, one of four hours
    // reads the level, as the newest step of a panel refreshed from the read
    // cache does. A step past the built time has no value.
    for query in [
        "sum(rate(c[3h]))",
        "sum(sum_over_time(one[3h]))",
        "rate(c[3h])",
    ] {
        let told = number(if query.contains("one") { 720.0 } else { 100.0 });
        for (time, length, told) in [
            (now, 0, told),
            (now, 4 * HOUR, Told::Nothing),
            (now - HOUR, 4 * HOUR, told),
        ] {
            let one = steps(time, time + length, 5 * HOUR);
            asks.push((query.to_string(), one, vec![(time, told)]));
        }
    }
    // A plain metric at one step: its last value within five minutes.
    let plain = [
        ("sum(clock)", clock(asked - hour)),
        ("max by (job) (clock)", clock(asked - hour)),
        ("sum(clock * 2)", clock(2 * (asked - hour))),
        ("avg(clock > 5)", clock(asked - hour)),
        ("count(clock)", number(1.0)),
        ("topk(1, clock)", clock(asked - hour)),
        ("clock", clock(asked - hour)),
    ];
    for (query, told) in plain {
        for (time, told) in [(now, Told::Nothing), (now - HOUR, told)] {
            let one = steps(time, time + 4 * HOUR, 5 * HOUR);
            asks.push((query.to_string(), one, vec![(time, told)]));
        }
    }
    let wide = steps(now - 4 * HOUR, now, 4 * HOUR);
    asks.push((
        "sum(rate(c[3h]))".to_string(),
        wide,
        vec![(now - 4 * HOUR, number(100.0)), (now, Told::Nothing)],
    ));
    // The labels an answer has: none under an aggregate or an absence, the
    // metric's name where the reading itself is the answer.
    let labels = |query: &str| -> Vec<(String, String)> {
        let pair = |name: &str, value: &str| (name.to_string(), value.to_string());
        let whole = [
            "sum(",
            "max(",
            "min(",
            "avg(",
            "count(",
            "absent_over_time(",
        ];
        let name = |metric: &str| vec![pair("__name__", metric), pair("job", "p")];
        match query {
            _ if whole.iter().any(|start| query.starts_with(start)) => vec![],
            _ if query.contains(" - ") => vec![pair("job", "p")],
            // A kept series is itself, as its reading is.
            _ if ["clock", "last_over_time(clock", "topk(1, clock"]
                .iter()
                .any(|start| query.starts_with(start)) =>
            {
                name("clock")
            }
            _ if query.starts_with("once") => name("once"),
            _ => vec![pair("job", "p")],
        }
    };
    let mut failures = Vec::new();
    for (query, params, told) in &asks {
        let seconds = |ms: i64| format!("{}.000", ms / 1_000);
        let query = query
            .replace("NOW", &seconds(now))
            .replace("PAST", &seconds(now - HOUR))
            .replace("EPOCH", &format!("{}", lo / 1_000));
        let (pushed, read_in) = futures::join!(
            ask(&on, &tenant, &query, params),
            ask(&off, &tenant, &query, params)
        );
        let aggregate = ["sum(", "sum by ", "topk("]
            .iter()
            .any(|start| query.starts_with(start));
        if aggregate && pushed.pushed().is_empty() {
            failures.push(format!("{query}: not pushed"));
        }
        for (route, answer) in [("pushed", &pushed), ("read in", &read_in)] {
            let want_labels = format!("{:?}", labels(&query));
            if let Some(((got, _), _)) = answer
                .points()
                .iter()
                .find(|((got, _), _)| *got != want_labels)
            {
                failures.push(format!(
                    "{route}, {query}: labels {got}, want {want_labels}"
                ));
            }
            let points: Vec<(i64, f64)> = answer
                .points()
                .into_iter()
                .map(|((_, time), value)| {
                    (
                        // An instant's answer has no time of its own.
                        if params.step_ms == 0 {
                            params.end_ms
                        } else {
                            time
                        },
                        value,
                    )
                })
                .collect();
            let want: Vec<(i64, f64)> = told
                .iter()
                .filter_map(|(time, told)| match told {
                    Told::Clock(value) => Some((*time, *value as f64)),
                    Told::Number(value) => Some((*time, *value)),
                    Told::Nothing => None,
                })
                .collect();
            let alike = points.len() == want.len()
                && points.iter().zip(&want).all(|((at, got), (step, value))| {
                    at == step && (got - value).abs() <= 1e-9 * value.abs()
                });
            if !alike || answer.annotations.base_messages() != (vec![], vec![]) {
                failures.push(format!(
                    "{route}, {query} at {params:?}: {points:?}, want {want:?}"
                ));
            }
        }
    }
    // Charged a bucket a minute, and read from 17 hours, the lookback and the
    // minute level's own delay before the time asked, to where it is built.
    let query = "last_over_time(clock[17h])";
    let expr = parse(query).expect("parse");
    let params = at(now - MIN);
    let compiled = off.compile_whole(&expr, &params);
    let got = off.query_whole(&tenant, &expr, &compiled, &params).await;
    let charged = got.as_ref().map(|(.., facts)| facts.charged_samples);
    if !matches!(charged, Ok(1_023)) {
        failures.push(format!("charge of {query}: {charged:?}, want 1023"));
    }
    built.finish().await;
    println!("T-P8d-1: {} requests", asks.len());
    assert!(
        failures.is_empty(),
        "T-P8d-1: {} failures of {}\n{}",
        failures.len(),
        asks.len(),
        failures.join("\n")
    );
}

static DB_E3: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t836_e3");

/// **E3 (issue #836): an instant query reads the level as of its newest
/// built bucket.** A gauge at 1 every 15 s over 9 h, one sample of 100 at
/// `T - 8 h - 2 min`, the first level built to `W = T - 4 min`; instant
/// `max_over_time(g[8h])` at `T`. The spike is inside the window ending at
/// `W` and outside the one ending at `T`: the answer is the routing-off
/// value at `W`, 100, with the request's time; one statement. So is an
/// aggregate the database works out (issue #989 step P8d), alone, with a
/// number inside, or beside another selector.
#[tokio::test(flavor = "multi_thread")]
async fn an_instant_query_reads_the_level_as_of_its_built_bucket() {
    skip_unless_live!();
    let at = minute_end();
    let watermark = at - 4 * MIN;
    let lo = at - 9 * HOUR;
    let spike = at - 8 * HOUR - 2 * MIN;
    let fp = "toUInt128('24000000000000000000000000000000836003')";
    let land = vec![
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'g', {fp}, \
                    toInt64({lo}) + toInt64(number) * {HOUR} + 1000, '{{\"job\":\"g\"}}', 0 FROM numbers(10)",
            db = DB_E3.name()
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'g', {fp}, \
                    toInt64({lo}) + toInt64(number) * {SCRAPE} AS ts, if(ts = {spike}, 100., 1.) \
             FROM numbers(1, {})",
            9 * HOUR / SCRAPE,
            db = DB_E3.name()
        ),
    ];
    let (bootstrap, admin, ctx) = first_only(DB_E3.name(), DEFAULTS, &land, lo, watermark).await;
    let built = warm(bootstrap, admin, ctx, &[]).await;
    let db = built.db().to_string();
    let query = "max_over_time(g[8h])";
    let tenant = no_tenant();
    let instant = |at: i64| MetricQueryParams {
        start_ms: at,
        end_ms: at,
        step_ms: 0,
        peer_view: None,
    };
    let comment = comment_for(&db, "e3");
    let on = built.engine(true, Some(&comment)).await;
    let on_answer = ask(&on, &tenant, query, &instant(at)).await;
    let sent = logged(&built.admin, &comment).await;
    let off = built.engine(false, None).await;
    let at_w = ask(&off, &tenant, query, &instant(watermark))
        .await
        .points();
    let at_t = ask(&off, &tenant, query, &instant(at)).await.points();
    let mut failures = Vec::new();
    let pushed = built.pushed_engine(None).await;
    let read_in = built.pushed_engine(None).await.without_push();
    // Every query answers what the evaluator does over the samples at `W`,
    // whoever works it out (issue #989 step P8d).
    let pinned = format!(
        "sum(rate(g[8h] @ {}.000)) + scalar(max_over_time(g[8h]))",
        at / 1_000
    );
    for query in [
        "sum(rate(g[8h])) + scalar(max_over_time(g[8h]))",
        "sum(rate(g[8h] offset 1m)) + scalar(max_over_time(g[8h]))",
        pinned.as_str(),
        "max(increase(g[8h])) + scalar(max_over_time(g[8h]))",
        "count(rate(g[8h])) / scalar(avg_over_time(g[8h]))",
        "group(rate(g[8h])) + scalar(max_over_time(g[8h]))",
        "stddev(rate(g[8h])) + scalar(max_over_time(g[8h]))",
        "stdvar(rate(g[8h])) + scalar(max_over_time(g[8h]))",
        "quantile(0.9, rate(g[8h])) + scalar(max_over_time(g[8h]))",
        "count(rate(g[3h])) / scalar(avg_over_time(g[3h]))",
        "count(rate(g[8h]) == rate(g[8h])) + scalar(max_over_time(g[8h]))",
        "sum(max_over_time(g[8h]))",
        "avg(avg_over_time(g[8h])) + scalar(max_over_time(g[8h]))",
        "sum(increase(g[8h])) + 3",
        "sum(increase(g[8h]) + 3)",
        "count(increase(g[8h]) < 1)",
        "count(rate(g[8h]) * 8) / count(rate(g[8h]))",
        "sum(rate(g[8h]) * 8 + 1) + scalar(max_over_time(g[8h]))",
    ] {
        let at_built = query
            .replace(" offset 1m", "")
            .replace(&format!("@ {}.000", at / 1_000), "");
        let want = ask(&off, &tenant, &at_built, &instant(watermark))
            .await
            .points()
            .into_values()
            .next();
        let asked = instant(at);
        let (got, here) = futures::join!(
            ask(&pushed, &tenant, query, &asked),
            ask(&read_in, &tenant, query, &asked)
        );
        let (value, here) = (got.points().into_values().next(), here.points());
        // A level's edges are whole buckets, so a counter's value differs
        // from the samples' by a part of one bucket's; both routes' alike.
        let near = match (value, want) {
            (Some(value), Some(want)) => (value - want).abs() <= 2e-3 * want.abs(),
            (value, want) => value == want,
        };
        let alike = value.map(f64::to_bits) == here.into_values().next().map(f64::to_bits);
        if !near || !alike || got.annotations.base_messages() != (vec![], vec![]) {
            failures.push(format!("{query}: {:?}, want {want:?}", got.points()));
        }
    }
    let time = ask(
        &pushed,
        &tenant,
        "count(rate(g[8h] offset 1m)) * time()",
        &instant(at),
    )
    .await
    .points();
    if time.values().copied().collect::<Vec<f64>>() != [(at / 1_000) as f64] {
        failures.push(format!("the time of the request: {time:?}"));
    }
    // A range request whose one step is after the built bucket has no point,
    // whoever works it out.
    let one_step = MetricQueryParams {
        start_ms: at,
        end_ms: at + 9 * HOUR,
        step_ms: 12 * HOUR,
        peer_view: None,
    };
    for query in [
        "group(rate(g[8h]))",
        "count(rate(g[8h]))",
        "stddev(rate(g[8h]))",
        "stdvar(rate(g[8h]))",
        "quantile(0.9, rate(g[8h]))",
        "count(rate(g[8h] offset 1m))",
        "stddev(rate(g[8h] offset 1m))",
        "stdvar(rate(g[8h] offset 1m))",
        "quantile(0.9, rate(g[8h] offset 1m))",
        "min(max_over_time(g[8h]))",
    ] {
        let got = pushed
            .query(&tenant, &parse(query).expect("parse"), &one_step)
            .await;
        let answered = matches!(&got, Ok((QueryResult::Matrix(series), notes))
            if notes.is_empty() && series.is_empty());
        if !answered {
            failures.push(format!("one step, {query}: {got:?}, want no point"));
        }
    }
    // The newest steps alone of a range read at a level, in one bucket of it,
    // as the read cache can ask for them: past the built bucket, no point.
    let newest = |start_ms: i64, end_ms: i64, step_ms: i64| MetricQueryParams {
        start_ms,
        end_ms,
        step_ms,
        peer_view: None,
    };
    let within = newest(watermark + 15_000, watermark + 60_000, 15_000);
    let last = newest(at, at, 300_000);
    for (query, tail) in [
        ("sum(increase(g[8h])) + 3", &last),
        ("sum(increase(g[8h]) + 3)", &last),
        ("sum(max_over_time(g[8h]))", &last),
        ("count(increase(g[8h]))", &within),
        ("count(increase(g[8h]) * 2)", &within),
    ] {
        let expr = parse(query).expect("parse");
        let whole = MetricQueryParams {
            start_ms: tail.end_ms - 10 * HOUR,
            ..tail.clone()
        };
        for engine in [&pushed, &read_in] {
            let got = engine
                .query_whole(&tenant, &expr, &engine.compile_whole(&expr, &whole), tail)
                .await;
            let points = got.as_ref().map(|(result, ..)| match result {
                QueryResult::Matrix(series) => series
                    .iter()
                    .flat_map(|one| one.points.clone())
                    .collect::<Vec<_>>(),
                other => panic!("{query}: {other:?}"),
            });
            if !matches!(&points, Ok(points) if points.is_empty()) {
                failures.push(format!(
                    "{query} at the newest step: {got:?}, want no point"
                ));
            }
        }
    }
    // Issue #989 step P7b: so have the four steps of one bucket past the built
    // one, the newest of a longer request, as the read cache asks for them.
    let tail = MetricQueryParams {
        start_ms: watermark + 75_000,
        end_ms: watermark + 120_000,
        step_ms: 15_000,
        peer_view: None,
    };
    let whole = MetricQueryParams {
        start_ms: tail.end_ms - 10 * HOUR,
        ..tail.clone()
    };
    // A node is charged its groups' runs (step P8a): over one series whose
    // rate does not move, one, whatever the step. With no histogram to count,
    // nothing else is charged.
    let hour = MetricQueryParams {
        start_ms: watermark - HOUR,
        end_ms: watermark,
        step_ms: MIN,
        peer_view: None,
    };
    // Over four hours the level is read: read in, a selector with `@` is
    // charged a bucket for each of its five minutes, of the lookback and of
    // the build delay before them, four and a half (issue #989 step P8d).
    let four_hours = MetricQueryParams {
        start_ms: watermark - 4 * HOUR,
        ..hour.clone()
    };
    for (query, charge) in [
        ("rate(g[5m] @ end())", 5 + 5 + 5),
        ("sum(rate(g[5m]))", 1),
        ("sum(rate(g[5m] offset 1m))", 1),
        ("sum(rate(g[5m] @ end()))", 1),
        ("sum(rate(g[5m]) / rate(g[5m] @ end()))", 1),
    ] {
        let expr = parse(query).expect("parse");
        let asked = if query.starts_with("rate") {
            &four_hours
        } else {
            &hour
        };
        let compiled = pushed.compile_whole(&expr, asked);
        let got = pushed.query_whole(&tenant, &expr, &compiled, asked).await;
        let charged = got.as_ref().map(|(.., facts)| facts.charged_samples);
        if !matches!(charged, Ok(charged) if charged == charge) {
            failures.push(format!("charge of {query}: {charged:?}, want {charge}"));
        }
    }
    for query in [
        "count(rate(g[8h] offset 1m))",
        "count(rate(g[8h] offset 1m)) + 0 * scalar(max_over_time(g[8h]))",
    ] {
        let expr = parse(query).expect("parse");
        let compiled = pushed.compile_whole(&expr, &whole);
        let got = pushed.query_whole(&tenant, &expr, &compiled, &tail).await;
        // Cut inside the statement, the one run is not charged either.
        let charged = got.as_ref().map(|(.., facts)| facts.charged_samples);
        if !query.contains("scalar") && !matches!(charged, Ok(0)) {
            failures.push(format!(
                "four steps of one bucket, {query}: charged {charged:?}"
            ));
        }
        if !matches!(&got, Ok((QueryResult::Matrix(series), ..)) if series.is_empty()) {
            failures.push(format!(
                "four steps of one bucket, {query}: {got:?}, want no point"
            ));
        }
    }
    built.finish().await;
    if !matches!(on_answer.result, QueryResult::Vector(_)) {
        failures.push(format!(
            "not an instant vector, answered at the request's time: {:?}",
            on_answer.result
        ));
    }
    let got: Vec<f64> = on_answer.points().values().copied().collect();
    let want: Vec<f64> = at_w.values().copied().collect();
    if want != vec![100.0] || got != want {
        failures.push(format!("got {got:?}, routing off at W {want:?}"));
    }
    if at_t.values().copied().collect::<Vec<f64>>() != vec![1.0] {
        failures.push(format!(
            "routing off at T {at_t:?}: the case does not tell the two apart"
        ));
    }
    if sent.len() != 1 {
        failures.push(format!("{} statements", sent.len()));
    }
    assert!(failures.is_empty(), "E3:\n{}", failures.join("\n"));
}

/// **T3 (issue #810, D11): an in-process routed selector is one statement.**
#[tokio::test(flavor = "multi_thread")]
async fn an_in_process_routed_selector_is_one_statement() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("an_in_process_routed_selector_is_one_statement")
        .await;
    let db = built.db().to_string();
    let tenant = no_tenant();
    let mut failures = Vec::new();
    let query = "max_over_time(p_rx_total[1m])";
    let params = range(end - 6 * HOUR, end, MIN);
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    let mut answers = Vec::new();
    for (what, query, params, warm_cache) in [
        ("a", query, params.clone(), true),
        ("b", query, params, false),
        (
            "c",
            "max_over_time(p_rx_total[3h])",
            range(end - 30 * MIN, end - 30 * MIN, 0),
            true,
        ),
    ] {
        let comment = comment_for(&db, &format!("t3{what}"));
        let engine = if warm_cache {
            built.engine(true, Some(&comment)).await
        } else {
            MetricsEngine::new(built.client().await, Arc::clone(&cold), engine_config(&db))
                .without_push()
                .with_rollup_levels(Arc::clone(&built.slot))
                .with_query_log_comment(&comment)
        };
        let (result, _) = engine
            .query(&tenant, &parse(query).expect("parse"), &params)
            .await
            .unwrap_or_else(|e| panic!("({what}): {e:?}"));
        answers.push(Answer {
            result,
            explain: PlanExplain::new("metrics"),
            annotations: Default::default(),
        });
        let sent = logged(&built.admin, &comment).await;
        // Issue #980 part 2: the cold cache's selector sends its lookup
        // first, then the one read.
        let want = if what == "b" { 2 } else { 1 };
        if sent.len() != want || (want == 2 && !is_lookup(&sent[0].query)) {
            failures.push(format!(
                "({what}) {} statements: {:#?}",
                sent.len(),
                brief(&sent)
            ));
            continue;
        }
        let statement = &sent[want - 1];
        if !reads_table(statement, &format!("{db}.metric_samples_60s")) {
            failures.push(format!(
                "({what}) the 60 s level not read: {:#?}",
                brief(&sent)
            ));
        }
        // Issue #836: the run rows read are those overlapping the window,
        // in the level arm's own scan.
        if !statement
            .query
            .contains("OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > ")
        {
            failures.push(format!(
                "({what}) the run rows not read with the level's rows"
            ));
        }
        if what == "b" {
            // Issue #980 part 2: the lookup reads the labels; the read
            // names them.
            if !reads_table(&sent[0], &format!("{db}.metric_labels"))
                || reads_table(statement, &format!("{db}.metric_labels"))
            {
                failures.push(format!(
                    "(b) the labels not read by the lookup alone: {:#?}",
                    brief(&sent)
                ));
            }
        } else {
            // The fetch window: the range and the lookback before the
            // first step.
            let lo = if params.step_ms == 0 {
                params.start_ms - 3 * HOUR - LOOKBACK
            } else {
                params.start_ms - MIN - LOOKBACK
            };
            let raw_rows = raw_rows_of(&built.admin, &db, "p_rx_total", (lo, params.end_ms)).await;
            let (_, _, found) = gate_check(
                &built.admin,
                &db,
                &statement.query,
                "metric_samples",
                raw_rows,
            )
            .await;
            failures.extend(found.into_iter().map(|f| format!("({what}) {f}")));
        }
    }
    if answers[0].cells() != answers[1].cells() || answers[0].cells().is_empty() {
        failures.push("(b) differs from (a)".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T3:\n{}", failures.join("\n"));
}

/// **T8 (issue #810, D6): a level with no rows reads as `rollup`.** Only the
/// 60 s level is built; a 16 h range at 2 m is routed to 720 s.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_with_no_rows_reads_as_rollup() {
    skip_unless_live!();
    let end = minute_end();
    let built = one_counter(DB_T8.name(), end, end - 10 * MIN).await;
    let params = range(end - 16 * HOUR, end, 2 * MIN);
    let tenant = no_tenant();
    let mut failures = Vec::new();
    for (name, engine) in [
        ("pushed", built.pushed_engine(None).await),
        ("in process", built.engine(true, None).await),
    ] {
        for query in ["sum(rate(c[2m15s]))", "max_over_time(c[2m])"] {
            let answer = ask(&engine, &tenant, query, &params).await;
            if !answer.points().is_empty() {
                failures.push(format!("{name} {query}: {} points", answer.points().len()));
            }
            if !answer.explain.rollup {
                failures.push(format!("{name} {query}: not marked rollup"));
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T8:\n{}", failures.join("\n"));
}

/// **T10 (issue #810, D10): a node the cache cannot list is its lookup and
/// one statement** (issue #980 part 2: the lookup is sent first).
#[tokio::test(flavor = "multi_thread")]
async fn a_node_the_cache_cannot_list_is_one_statement() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("a_node_the_cache_cannot_list_is_one_statement")
        .await;
    let db = built.db().to_string();
    let tenant = no_tenant();
    let query = "sum(rate(p_rx_total[2m15s]))";
    let params = range(end - 15 * HOUR, end, 2 * MIN);
    let warm =
        vector_or_matrix(&ask(&built.pushed_engine(None).await, &tenant, query, &params).await);
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    let mut failures = Vec::new();
    for (what, want) in [("a", 2usize)] {
        let comment = comment_for(&db, &format!("t10{what}"));
        let engine =
            MetricsEngine::new(built.client().await, Arc::clone(&cold), engine_config(&db))
                .with_rollup_levels(Arc::clone(&built.slot))
                .with_query_log_comment(&comment);
        let answer = ask(&engine, &tenant, query, &params).await;
        if vector_or_matrix(&answer) != warm || warm.is_empty() {
            failures.push(format!("({what}) differs from the warm pushed engine"));
        }
        let sent = logged(&built.admin, &comment).await;
        if sent.len() != want || !is_lookup(&sent[0].query) {
            failures.push(format!(
                "({what}) {} statements: {:#?}",
                sent.len(),
                brief(&sent)
            ));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T10:\n{}", failures.join("\n"));
}

/// The fingerprint literal of issue #810's fixture `H`, series `number`.
fn h_fp(number: u32) -> String {
    format!("toUInt128('24000000000000000000000000000000810{number:03}')")
}

/// Corpus H (issue #810) ending at `end`, every 15 s over `(end − 4 h,
/// end]`: metric `c` with a float counter `{s="f"}`, a native-histogram
/// series `{s="h"}`, and `{s="m"}` with histogram samples over `(end − 4 h,
/// end − 2 h]` and float samples after; metrics `d` and `e`, two float
/// counters each, `{s="f"}` and `{s="h"}`.
fn corpus_h_land(db: &str, end: i64) -> Vec<String> {
    let lo = end - 4 * HOUR;
    let scrapes = 4 * HOUR / SCRAPE;
    let mut land = Vec::new();
    let float = |fp: &str, name: &str, rate: f64, from: i64| {
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{name}', {fp}, \
                    toInt64({lo}) + toInt64(number) * {SCRAPE}, 1e6 + toFloat64(number) * {rate} \
             FROM numbers({from}, {})",
            scrapes + 1 - from
        )
    };
    let hist = |fp: &str, upto: i64| {
        format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '', {fp}, toInt64({lo}) + toInt64(number) * {SCRAPE}, 0, 0., 0, 4 + number, \
                    5. + toFloat64(number), [0], [3], [1, 1, -1], [], [], [], [] \
             FROM numbers(1, {upto})"
        )
    };
    for (series_number, (name, series)) in [
        ("c", "f"),
        ("c", "h"),
        ("c", "m"),
        ("d", "f"),
        ("d", "h"),
        ("e", "f"),
        ("e", "h"),
    ]
    .into_iter()
    .enumerate()
    {
        let fp = h_fp(series_number as u32 + 1);
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{name}', {fp}, \
                    toInt64({lo}) + toInt64(number) * {HOUR} + 1000, '{{\"s\":\"{series}\"}}', 0 FROM numbers(5)"
        ));
        let rate = 15.0 * (series_number as f64 + 1.0);
        match (name, series) {
            ("c", "h") => land.push(hist(&fp, scrapes)),
            ("c", "m") => {
                land.push(hist(&fp, scrapes / 2));
                land.push(float(&fp, name, rate, scrapes / 2 + 1));
            }
            _ => land.push(float(&fp, name, rate, 1)),
        }
    }
    land
}

/// Corpus H built at the default levels, its first level to `end`.
async fn corpus_h(db: &str, end: i64) -> Built {
    let (bootstrap, admin, ctx) =
        first_only(db, DEFAULTS, &corpus_h_land(db, end), end - 4 * HOUR, end).await;
    warm(bootstrap, admin, ctx, &[]).await
}

/// T16's range over corpus H: 3 h at 15 s, off the minute.
fn h_range(end: i64) -> MetricQueryParams {
    range(
        end - 3 * HOUR - 30 * MIN + SCRAPE,
        end - 30 * MIN + SCRAPE,
        SCRAPE,
    )
}

/// **T16 (issue #810, D9): a query over native histograms reads raw.**
#[tokio::test(flavor = "multi_thread")]
async fn a_query_over_native_histograms_reads_raw() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_query_over_native_histograms_reads_raw")
        .await;
    let db = built.db().to_string();
    let params = h_range(end);
    let tenant = no_tenant();
    let off = built.engine(false, None).await;
    let mut failures = Vec::new();
    for (case_index, query) in [
        "rate(c[1m])",
        "c",
        "last_over_time(c[1m])",
        "absent_over_time(c{s=\"h\"}[1m])",
        "absent(c)",
        "sum by (s) (c)",
        "rate(d[1m])",
    ]
    .into_iter()
    .enumerate()
    {
        let comment = comment_for(&db, &format!("t16_{case_index}"));
        let on = built.engine(true, Some(&comment)).await;
        let (on_answer, off_answer) = futures::join!(
            ask(&on, &tenant, query, &params),
            ask(&off, &tenant, query, &params)
        );
        let sent = logged(&built.admin, &comment).await;
        if sent.len() != 1 {
            failures.push(format!(
                "{query}: {} statements: {:#?}",
                sent.len(),
                brief(&sent)
            ));
        }
        if query.starts_with("rate(d") {
            if !on_answer.explain.rollup {
                failures.push(format!("{query}: not marked rollup"));
            }
            if !on_answer
                .stages("rollup_piece")
                .iter()
                .any(|n| n.contains("metric_samples_60s"))
            {
                failures.push(format!(
                    "{query}: rollup_piece {:?}",
                    on_answer.stages("rollup_piece")
                ));
            }
            continue;
        }
        if on_answer.explain.rollup {
            failures.push(format!("{query}: marked rollup"));
        }
        // `absent` and `absent_over_time` of a present series answer
        // nothing on either route.
        if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
            || (!query.starts_with("absent") && vector_or_matrix(&off_answer).is_empty())
        {
            failures.push(format!("{query}: differs from routing off"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T16:\n{}", failures.join("\n"));
}

/// **T17 (issue #810, D9): the histogram count spans the query.**
#[tokio::test(flavor = "multi_thread")]
async fn the_histogram_count_spans_the_query() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("the_histogram_count_spans_the_query")
        .await;
    let db = built.db().to_string();
    let params = h_range(end);
    let tenant = no_tenant();
    let query = "last_over_time(c[1m]) or last_over_time(d[1m])";
    let comment = comment_for(&db, "t17");
    let on = built.engine(true, Some(&comment)).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 2 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    let pieces = on_answer.stages("rollup_piece");
    if pieces.len() != 2 || !pieces.iter().all(|n| n.contains("read raw")) {
        failures.push(format!("rollup_piece {pieces:?}"));
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from routing off".to_string());
    }
    assert!(failures.is_empty(), "T17:\n{}", failures.join("\n"));
}

/// **T18 (issue #810, D9): a pushed node over histograms reads raw.**
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_node_over_histograms_reads_raw() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_pushed_node_over_histograms_reads_raw")
        .await;
    let db = built.db().to_string();
    let params = h_range(end);
    let tenant = no_tenant();
    let query = "sum by (s) (rate(c[1m]))";
    let comment = comment_for(&db, "t18");
    let on = built.pushed_engine(Some(&comment)).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    let mut failures = Vec::new();
    if sent.len() != 2 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    } else {
        // The lattice's fetch window: 5 m (the counter's five buckets) and
        // the lookback before the first bucket end, to the last step.
        let lo = ceil_to(params.start_ms, MIN) - 5 * MIN - LOOKBACK;
        let level_reads = level_rows_of(
            &built.admin,
            &db,
            "metric_samples_60s",
            "c",
            "",
            (lo, params.end_ms),
        )
        .await;
        let (_, _, found) = gate_check(
            &built.admin,
            &db,
            &with_its_table(&built.admin, &db, &sent[0].query, &["c"]).await,
            "metric_samples_60s",
            level_reads,
        )
        .await;
        failures.extend(found);
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from routing off".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T18:\n{}", failures.join("\n"));
}

/// **T21 (issue #810, addendum r6): a raw tail answers its tail.** A tail
/// over native histograms is read raw over the tail alone, in one statement.
#[tokio::test(flavor = "multi_thread")]
async fn a_raw_tail_answers_its_tail() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA.lease("a_raw_tail_answers_its_tail").await;
    let db = built.db().to_string();
    let whole = h_range(end);
    let tail = range(whole.end_ms - 10 * MIN, whole.end_ms, SCRAPE);
    let tenant = no_tenant();
    let query = "rate(c[1m])";
    let comment = comment_for(&db, "t21");
    let on = built.engine(true, Some(&comment)).await;
    let expr = parse(query).expect("parse");
    let (result, _, facts) = on
        .query_whole(&tenant, &expr, &on.compile_whole(&expr, &whole), &tail)
        .await
        .expect("the tail");
    let off = ask(&built.engine(false, None).await, &tenant, query, &tail).await;
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 1 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    if !facts.raw {
        failures.push("not read raw".to_string());
    }
    let answer = Answer {
        result,
        explain: PlanExplain::new("metrics"),
        annotations: Default::default(),
    };
    if answer.cells() != off.cells() || off.cells().is_empty() {
        failures.push("differs from routing off over the tail".to_string());
    }
    assert!(failures.is_empty(), "T21:\n{}", failures.join("\n"));
}

/// The four-hour range at 60 s of T25 and T27, on the minute.
fn h_four_hours(end: i64) -> MetricQueryParams {
    range(end - 4 * HOUR, end, MIN)
}

/// **T24 (issue #810): an unrouted join over histograms falls back.**
#[tokio::test(flavor = "multi_thread")]
async fn an_unrouted_join_over_histograms_falls_back() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("an_unrouted_join_over_histograms_falls_back")
        .await;
    let params = range(end - HOUR, end, SCRAPE);
    let tenant = no_tenant();
    let query = "sum(rate(c[5m]) + rate(d[5m]))";
    let on = built.pushed_engine(None).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    built.finish().await;
    assert!(
        on_answer.declines().contains(&"declined: HistogramSamples"),
        "T24: declines {:?}",
        on_answer.declines()
    );
    assert!(!vector_or_matrix(&off_answer).is_empty(), "T24: an answer");
    assert_eq!(
        vector_or_matrix(&on_answer),
        vector_or_matrix(&off_answer),
        "T24"
    );
}

/// **T25 (issue #810): a mixed join falls back on its raw side.**
#[tokio::test(flavor = "multi_thread")]
async fn a_mixed_join_falls_back_on_its_raw_side() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_mixed_join_falls_back_on_its_raw_side")
        .await;
    let params = h_four_hours(end);
    let tenant = no_tenant();
    let query = "sum(rate(d[5m]) + irate(c[5m]))";
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    built.finish().await;
    assert!(
        on_answer.declines().contains(&"declined: HistogramSamples"),
        "T25: declines {:?}",
        on_answer.declines()
    );
    assert!(on_answer.explain.rollup, "T25: d is read at its level");
    assert!(!vector_or_matrix(&off_answer).is_empty(), "T25: an answer");
    assert_eq!(
        vector_or_matrix(&on_answer),
        vector_or_matrix(&off_answer),
        "T25"
    );
}

/// Issue #989 step P9: the note on a node pushed again raw.
const P9_NOTE: &str = "native histograms in the query: pushed again raw";

/// A routed selector read again raw: the raw arms alone, no count.
fn is_raw_again(sql: &str) -> bool {
    sql.starts_with("SELECT arm, fingerprint, t, t_last") && !sql.contains("AS hist_n")
}

/// Issue #989 step P9: a node pushed again raw: a range push over the raw
/// samples, no level table.
fn is_raw_push(sql: &str) -> bool {
    sql.starts_with("WITH ") && sql.contains(" AS grid_start") && !sql.contains("metric_samples_")
}

/// **T26 (issue #810, D9; code review r1): a level node is read again on
/// another selector's histograms.** `d`'s node counts the listed `c`'s
/// histograms beside its own series, none of its own: it keeps its answer,
/// which is discarded, and `d` is read again raw in one statement. Three
/// statements: the node, `c`'s, `d` again.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_node_is_read_again_on_another_selectors_histograms() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_level_node_is_read_again_on_another_selectors_histograms")
        .await;
    let db = built.db().to_string();
    let params = h_range(end);
    let tenant = no_tenant();
    let query = "sum(rate(d[1m])) + count(last_over_time(c[1m]) unless vector(0))";
    let comment = comment_for(&db, "t26");
    let on = built.pushed_engine(Some(&comment)).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 3 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    if sent.iter().any(|r| is_raw_again(&r.query))
        || sent.iter().filter(|r| is_raw_push(&r.query)).count() != 1
    {
        failures.push(format!(
            "not one raw push and no re-read: {:#?}",
            brief(&sent)
        ));
    }
    if on_answer.declines().contains(&"declined: HistogramSamples") {
        failures.push("the node fell back".to_string());
    }
    if on_answer.explain.rollup {
        failures.push("marked rollup".to_string());
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from routing off".to_string());
    }
    assert!(failures.is_empty(), "T26:\n{}", failures.join("\n"));
}

/// **T42 (issue #810, code review r1): a mixed node is read again one
/// statement a side.** `d` at its level and `e` raw in one node; the listed
/// `c` holds the histograms, the node's own sides none. The node keeps its
/// answer, discarded; `d` and `e` are each read again raw in one statement
/// (`e`'s by its ID statement, as the node read it). Four statements: the
/// node, `c`'s, `d` again, `e` again.
#[tokio::test(flavor = "multi_thread")]
async fn a_mixed_node_is_read_again_one_statement_a_side() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_mixed_node_is_read_again_one_statement_a_side")
        .await;
    let db = built.db().to_string();
    let params = h_four_hours(end);
    let tenant = no_tenant();
    let query = "sum(rate(d[5m]) + irate(e[5m])) + count(last_over_time(c[1m]) unless vector(0))";
    let comment = comment_for(&db, "t42");
    let on = built.pushed_engine(Some(&comment)).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 3 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    // Issue #989 step P9: the node pushed again raw, `d` by its recorded
    // list (its IDs written in, their labels looked up by them) and `e` by
    // its ID statement over `metric_series`; nothing read again.
    let pushes: Vec<&LoggedRead> = sent.iter().filter(|r| is_raw_push(&r.query)).collect();
    let forms = |sql: &str| sql.contains("FROM ids_lhs)") && sql.contains("FROM ids_rhs)");
    if sent.iter().any(|r| is_raw_again(&r.query)) || pushes.len() != 1 || !forms(&pushes[0].query)
    {
        failures.push(format!("not one raw push of d and e: {:#?}", brief(&sent)));
    }
    if on_answer.declines().contains(&"declined: HistogramSamples") {
        failures.push("the node fell back".to_string());
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from routing off".to_string());
    }
    assert!(failures.is_empty(), "T42:\n{}", failures.join("\n"));
}

/// T8-J (issue #989 step 8, changed by step P8b): T42's mixed node at a
/// statement cap, and at sample budgets one under and at its charge. No list
/// is in its text, so a cap that chose between four forms chooses none.
/// `(cap, max_samples, outcome)`.
const T8J: [(u64, Option<u64>, T8jOutcome); 4] = [
    (MAX_TEXT, None, T8jOutcome::Answered(3, 0, 2_885)),
    (MAX_TEXT, Some(2_885), T8jOutcome::Answered(3, 0, 2_885)),
    (MAX_TEXT, Some(2_884), T8jOutcome::Refused),
    (10_000, None, T8jOutcome::Answered(3, 0, 2_885)),
];
const MAX_TEXT: u64 = pulsus_read::querytext::MAX_QUERY_TEXT_BYTES;

#[tokio::test(flavor = "multi_thread")]
async fn t8_j_a_mixed_node_at_fixed_caps() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("t8_j_a_mixed_node_at_fixed_caps")
        .await;
    let db = built.db().to_string();
    let params = h_four_hours(end);
    let tenant = no_tenant();
    let query = "sum(rate(d[5m]) + irate(e[5m])) + count(last_over_time(c[1m]) unless vector(0))";
    let expr = parse(query).expect("parse");
    let off = built.engine(false, None).await;
    let want_answer = ask(&off, &tenant, query, &params).await;
    let mut failures = Vec::new();
    for (case_index, (cap, budget, want)) in T8J.iter().enumerate() {
        let comment = comment_for(&db, &format!("t8j{case_index}"));
        let got = match t8j_engine(&built, *cap, *budget, None)
            .await
            .query_with_facts(&tenant, &expr, &params)
            .await
        {
            Err(e) if format!("{e:?}").contains("MetricSamples") => T8jOutcome::Refused,
            Err(e) => panic!("cap {cap}: {e:?}"),
            Ok((result, _, facts)) => {
                if vector_or_matrix(&Answer {
                    result,
                    explain: PlanExplain::new("metrics"),
                    annotations: Default::default(),
                }) != vector_or_matrix(&want_answer)
                {
                    failures.push(format!("cap {cap} {budget:?}: differs from routing off"));
                }
                let engine = t8j_engine(&built, *cap, *budget, Some(&comment)).await;
                ask(&engine, &tenant, query, &params).await;
                let sent = logged(&built.admin, &comment).await;
                let sends = sent.len();
                let again = sent.iter().filter(|r| is_raw_again(&r.query)).count();
                T8jOutcome::Answered(sends, again, facts.charged_samples)
            }
        };
        if got != *want {
            failures.push(format!(
                "cap {cap}, max_samples {budget:?}: {got:?}, want {want:?}"
            ));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T8-J:\n{}", failures.join("\n"));
}

/// T8-J's engine: the pushed engine at statement cap `cap`, with the sample
/// budget `budget` when given, logging under `comment` when given.
async fn t8j_engine(
    built: &Built,
    cap: u64,
    budget: Option<u64>,
    comment: Option<&str>,
) -> MetricsEngine {
    let mut cfg = engine_config(built.db());
    if let Some(max_samples) = budget {
        cfg.max_samples = max_samples;
    }
    let built_engine = MetricsEngine::new(built.client().await, Arc::clone(&built.cache), cfg)
        .with_rollup_levels(Arc::clone(&built.slot))
        .with_statement_cap(cap);
    match comment {
        Some(c) => built_engine.with_query_log_comment(c),
        None => built_engine,
    }
}

/// T8-J's outcome of one request.
#[derive(Debug, PartialEq, Eq)]
enum T8jOutcome {
    /// `(statements, raw re-reads, charge)`.
    Answered(usize, usize, u64),
    /// Refused at its sample budget.
    Refused,
}

/// **T27 (issue #810, D9): a raw-only node stays pushed in a raw query.**
#[tokio::test(flavor = "multi_thread")]
async fn a_raw_only_node_stays_pushed_in_a_raw_query() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_raw_only_node_stays_pushed_in_a_raw_query")
        .await;
    let params = h_four_hours(end);
    let tenant = no_tenant();
    let query = "last_over_time(c[5m]) or sum(irate(d[5m]) + irate(e[5m]))";
    let on = built.pushed_engine(None).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    built.finish().await;
    assert!(
        on_answer.declines().is_empty(),
        "T27: declines {:?}",
        on_answer.declines()
    );
    assert!(!on_answer.pushed().is_empty(), "T27: the join is pushed");
    assert!(!on_answer.explain.rollup, "T27: read raw");
    assert!(!vector_or_matrix(&off_answer).is_empty(), "T27: an answer");
    assert_eq!(
        vector_or_matrix(&on_answer),
        vector_or_matrix(&off_answer),
        "T27"
    );
}

/// **T14 (issue #810, D3): nothing after the last step is read.**
#[tokio::test(flavor = "multi_thread")]
async fn nothing_after_the_last_step_is_read() {
    skip_unless_live!();
    let end = minute_end();
    let built = one_counter(DB_T14.name(), end, end).await;
    let db = built.db().to_string();
    let e_last = end - 30 * MIN + SCRAPE;
    let params = range(e_last - 3 * HOUR, e_last, SCRAPE);
    let query = "rate(c[1m])";
    let comment = comment_for(&db, "t14");
    let on = built.engine(true, Some(&comment)).await;
    let tenant = no_tenant();
    let on_answer = ask(&on, &tenant, query, &params).await;
    let sent = logged(&built.admin, &comment).await;
    exec(
        &built.admin,
        &format!(
            "ALTER TABLE {db}.metric_samples_60s UPDATE inc = inc + 1000, last = last + 1000 \
             WHERE kind = 0 AND t_end = {} SETTINGS mutations_sync = 2",
            e_last + 45_000
        ),
    )
    .await;
    let plain_answer = ask(&built.engine(true, None).await, &tenant, query, &params).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 1 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    } else if !sent[0].query.contains(&format!("t_end <= {e_last}")) {
        failures.push(format!(
            "the level arm does not end at {e_last}:\n{}",
            sent[0].query
        ));
    }
    if on_answer.cells() != plain_answer.cells() {
        failures.push("A and B differ".to_string());
    }
    if !on_answer.points().keys().any(|(_, at)| *at == e_last) {
        failures.push(format!("no point at {e_last}"));
    }
    assert!(failures.is_empty(), "T14:\n{}", failures.join("\n"));
}

/// **T15 (issue #810, D10): a listed and an unlisted side are one
/// statement**, ungated (issue #904 part 3), after the unlisted side's
/// lookup (issue #980 part 2).
#[tokio::test(flavor = "multi_thread")]
async fn a_listed_and_an_unlisted_side_are_one_statement() {
    skip_unless_live!();
    let (built, end) = PANEL_DATA
        .lease("a_listed_and_an_unlisted_side_are_one_statement")
        .await;
    let db = built.db().to_string();
    let mut cfg = cache_config(&db);
    cfg.window_ms = 16 * DAY;
    cfg.cache_max_series = 20;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    let comment = comment_for(&db, "t15");
    let on = MetricsEngine::new(built.client().await, cache, engine_config(&db))
        .with_rollup_levels(Arc::clone(&built.slot))
        .with_query_log_comment(&comment);
    let query = "sum by (instance) (rate(p_rx_total[2m15s]) + rate(p_tx_total{instance=~\"i0|i1\"}[2m15s]))";
    let params = range(end - 15 * HOUR, end, 2 * MIN);
    let tenant = no_tenant();
    let off = built.engine(true, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    let mut failures = Vec::new();
    if sent.len() != 2 || !is_lookup(&sent[0].query) || sent[1].query.contains("series_n") {
        failures.push(format!(
            "{} statements, want the lookup and one without series_n: {:#?}",
            sent.len(),
            brief(&sent)
        ));
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from the in-process engine".to_string());
    }
    built.finish().await;
    assert!(failures.is_empty(), "T15:\n{}", failures.join("\n"));
}

// ------------------------------------------------- #810, addendum r6

static DB_T32: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t810_32");

/// The `fingerprint IN (…)` list of a routed statement's level arm.
fn level_arm_line(sql: &str) -> &str {
    sql.lines()
        .find(|l| l.contains("WHERE kind = 0"))
        .unwrap_or("")
}

/// The text of a routed statement's `hist_n` clause.
fn hist_n_clause(sql: &str) -> &str {
    sql.split_once(") AS hist_n").map_or("", |(head, _)| head)
}

/// **T31 (issue #810, addendum r6): a count past the text cap drops the
/// other lists.** `d`'s statement fits the cap only without `c`'s list: it
/// counts its own series alone and reads its level; `c`'s counts its
/// histograms; `d` is read again raw.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_past_the_text_cap_drops_other_lists() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_count_past_the_text_cap_drops_other_lists")
        .await;
    let db = built.db().to_string();
    let params = h_range(end);
    let tenant = no_tenant();
    let query = "last_over_time(d[1m]) or last_over_time(c[1m])";
    // `d`'s statement as an engine with the default cap renders it.
    let measure = comment_for(&db, "t31m");
    ask(
        &built.engine(true, Some(&measure)).await,
        &tenant,
        query,
        &params,
    )
    .await;
    let first = logged(&built.admin, &measure).await;
    let d_len = first
        .iter()
        .find(|r| level_arm_line(&r.query).contains("810004'"))
        .map(|r| r.query.len() as u64)
        .expect("d's statement");
    let comment = comment_for(&db, "t31");
    let on = built
        .engine(true, Some(&comment))
        .await
        .with_statement_cap(d_len);
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, query, &params),
        ask(&off, &tenant, query, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 3 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    let d_first: Vec<&LoggedRead> = sent
        .iter()
        .filter(|r| level_arm_line(&r.query).contains("810004'"))
        .collect();
    if d_first.len() != 1
        || d_first[0].query.contains("810001'")
        || d_first[0].query.contains("FROM metric_series")
    {
        failures.push(format!(
            "d's statement names c, or its ID statement: {:#?}",
            d_first.iter().map(|r| &r.query).collect::<Vec<_>>()
        ));
    }
    if sent
        .iter()
        .filter(|r| !r.query.contains("toUInt8(0) AS arm"))
        .count()
        != 1
    {
        failures.push(format!("no one raw re-read: {:#?}", brief(&sent)));
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from routing off".to_string());
    }
    assert!(failures.is_empty(), "T31:\n{}", failures.join("\n"));
}

/// **T32 (issue #810, addendum r6): one resolution serves the count and the
/// read.** A series of `c` lands, and the label cache lists it, after the
/// read resolved its selectors: the statement's read and its count name the
/// same list, the one resolved, without it.
#[tokio::test(flavor = "multi_thread")]
async fn one_resolution_serves_count_and_read() {
    skip_unless_live!();
    let end = p_end();
    let built = corpus_h(DB_T32.name(), end).await;
    let db = built.db().to_string();
    let lo = end - 4 * HOUR;
    let fp = h_fp(9);
    let land = vec![
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'c', {fp}, \
                    toInt64({lo}) + toInt64(number) * {HOUR} + 1000, '{{\"s\":\"n\"}}', 0 FROM numbers(5)"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'c', {fp}, \
                    toInt64({lo}) + toInt64(number) * {SCRAPE}, toFloat64(number) \
             FROM numbers(1, {})",
            4 * HOUR / SCRAPE
        ),
    ];
    let cache = Arc::clone(&built.cache);
    let config = test_config(&db);
    let hook: pulsus_read::metrics::exec::AfterResolution = Arc::new(move || {
        let (cache, config, land) = (Arc::clone(&cache), config.clone(), land.clone());
        Box::pin(async move {
            let client = ChClient::new(config).await.expect("connect");
            for sql in &land {
                exec(&client, sql).await;
            }
            cache.refresh().await.expect("refresh");
        })
    });
    let comment = comment_for(&db, "t32");
    let on = built
        .engine(true, Some(&comment))
        .await
        .with_after_resolution(hook);
    let params = h_range(end);
    ask(&on, &no_tenant(), "last_over_time(c[1m])", &params).await;
    let sent = logged(&built.admin, &comment).await;
    let later = comment_for(&db, "t32later");
    ask(
        &built.engine(true, Some(&later)).await,
        &no_tenant(),
        "last_over_time(c[1m])",
        &params,
    )
    .await;
    let after = logged(&built.admin, &later).await;
    built.finish().await;
    let mut failures = Vec::new();
    if sent.len() != 1 {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    } else {
        let sql = &sent[0].query;
        let arm = level_arm_line(sql);
        let list = arm
            .split_once("fingerprint IN (")
            .and_then(|(_, rest)| rest.split_once(") AND hist_n"))
            .map(|(l, _)| l)
            .unwrap_or("");
        let count = hist_n_clause(sql);
        if list.is_empty() || !count.contains(&format!("fingerprint IN ({list})")) {
            failures.push(format!("the count does not name the read's list:\n{sql}"));
        }
        if count.contains("FROM metric_series") {
            failures.push("the count reads an ID statement".to_string());
        }
        if sql.contains("810009'") {
            failures.push("the series landed after the resolution is named".to_string());
        }
    }
    if !after.iter().any(|r| r.query.contains("810009'")) {
        failures.push("the landed series never reached the label cache".to_string());
    }
    assert!(failures.is_empty(), "T32:\n{}", failures.join("\n"));
}

/// T37's engine: corpus H's database with a label cache that lists at most
/// two series a selector, so `d` (2) is listed and `c` (3) is not.
async fn two_series_engine(built: &Built, comment: &str) -> MetricsEngine {
    let db = built.db().to_string();
    let mut cfg = cache_config(&db);
    cfg.window_ms = 16 * DAY;
    cfg.cache_max_series = 2;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    MetricsEngine::new(built.client().await, cache, engine_config(&db))
        .with_rollup_levels(Arc::clone(&built.slot))
        .with_query_log_comment(comment)
}

const T37_QUERY: &str = "sum(rate(d[1m])) + count(last_over_time(c[1m]) unless vector(0))";

/// **T37 (issue #810, addendum r6): a kept node is read again raw.** `d`'s
/// node counts `d` alone and keeps its level answer; `c`'s statement counts
/// its histograms; `d` is read again raw.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_node_is_read_again_raw() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA.lease("a_kept_node_is_read_again_raw").await;
    let db = built.db().to_string();
    let params = h_range(end);
    let tenant = no_tenant();
    let comment = comment_for(&db, "t37");
    let on = two_series_engine(&built, &comment).await;
    let off = built.engine(false, None).await;
    let (on_answer, off_answer) = futures::join!(
        ask(&on, &tenant, T37_QUERY, &params),
        ask(&off, &tenant, T37_QUERY, &params)
    );
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    // Issue #980 part 2: `c`'s lookup, then the three.
    if sent.len() != 4 || !is_lookup(&sent[0].query) {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    if on_answer.explain.rollup {
        failures.push("marked rollup".to_string());
    }
    if vector_or_matrix(&on_answer) != vector_or_matrix(&off_answer)
        || vector_or_matrix(&off_answer).is_empty()
    {
        failures.push("differs from routing off".to_string());
    }
    assert!(failures.is_empty(), "T37:\n{}", failures.join("\n"));
}

/// **T38 (issue #810, addendum r6): a kept node is read again over its
/// tail.** T37's engine with its request; the tail of its last 10 minutes.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_node_is_read_again_over_its_tail() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_kept_node_is_read_again_over_its_tail")
        .await;
    let db = built.db().to_string();
    let whole = h_range(end);
    let tail = range(whole.end_ms - 10 * MIN, whole.end_ms, SCRAPE);
    let tenant = no_tenant();
    let comment = comment_for(&db, "t38");
    let on = two_series_engine(&built, &comment).await;
    let expr = parse(T37_QUERY).expect("parse");
    let (result, _, facts) = on
        .query_whole(&tenant, &expr, &on.compile_whole(&expr, &whole), &tail)
        .await
        .expect("the tail");
    let off = ask(&built.engine(false, None).await, &tenant, T37_QUERY, &tail).await;
    let sent = logged(&built.admin, &comment).await;
    built.finish().await;
    let mut failures = Vec::new();
    // Issue #980 part 2: `c`'s lookup, then the three.
    if sent.len() != 4 || !is_lookup(&sent[0].query) {
        failures.push(format!("{} statements: {:#?}", sent.len(), brief(&sent)));
    }
    if !facts.raw {
        failures.push("not read raw".to_string());
    }
    let answer = Answer {
        result,
        explain: PlanExplain::new("metrics"),
        annotations: Default::default(),
    };
    if vector_or_matrix(&answer) != vector_or_matrix(&off) || vector_or_matrix(&off).is_empty() {
        failures.push("differs from routing off over the tail".to_string());
    }
    assert!(failures.is_empty(), "T38:\n{}", failures.join("\n"));
}

// ------------------------------------------------------- issue #904, part 1

/// Issue #904: 4,000 series of `w904_total` with 10 labels each, over the 6
/// hours before `end`: the series table, one registration per series per
/// hour, and a sample every 15 s.
fn w904_land(db: &str, end: i64) -> Vec<String> {
    let from = end - 6 * HOUR;
    vec![
        format!(
            "CREATE TABLE {db}.w904_series ENGINE = Memory AS \
             SELECT toUInt32(number) AS s, 'w904_total' AS metric, \
                    concat('{{\"instance\":\"i', toString(s), '\",\"job\":\"api\",\"k1\":\"a', toString(s % 3), \
                           '\",\"k2\":\"b', toString(s % 5), '\",\"k3\":\"c', toString(s % 7), \
                           '\",\"k4\":\"d', toString(s % 11), '\",\"k5\":\"e', toString(s % 13), \
                           '\",\"k6\":\"f', toString(s % 17), '\",\"k7\":\"g', toString(s % 19), \
                           '\",\"k8\":\"h', toString(s % 23), '\"}}') AS labels, \
                    bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                          bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(metric, s)), 64), toUInt128(xxHash64(metric, s))), \
                                 bitShiftLeft(toUInt128(1), 96) - 1)) AS fp \
             FROM numbers(4000)"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                    toInt64({from}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
             FROM {db}.w904_series, numbers(7) AS n"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, \
                    toInt64({from}) + 15000 * toInt64(n.number) + (s % 1000) * 10, \
                    toFloat64((n.number * (1 + s % 4)) % (500 + s % 300)) \
             FROM {db}.w904_series, numbers(1440) AS n"
        ),
    ]
}

/// Issue #989 step 1, L1-d9: beside `w904_land`, one native-histogram
/// series `c{s="h"}`, sampled every 15 s over `(end − 6 h, end]` and
/// registered each hour, as issue #810's fixture lands it.
fn d9_hist_land(db: &str, end: i64) -> Vec<String> {
    let lo = end - 6 * HOUR;
    let fp = "toUInt128('24000000000000000000000000000000989001')";
    vec![
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'c', {fp}, \
                    toInt64({lo}) + toInt64(number) * {HOUR} + 1000, '{{\"s\":\"h\"}}', 0 FROM numbers(7)"
        ),
        format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '', {fp}, toInt64({lo}) + toInt64(number) * {SCRAPE}, 0, 0., 0, 4 + number, \
                    5. + toFloat64(number), [0], [3], [1, 1, -1], [], [], [], [] \
             FROM numbers(1, {})",
            6 * HOUR / SCRAPE
        ),
    ]
}

/// The charges of L1's queries over `pl` on the pushed route: each group's
/// runs of equal steps (issue #989 step P8a).
const S1_SUM_CHARGE: u64 = 271;
const S1_BY_K1_CHARGE: u64 = 874;
const S1_WITHOUT_INSTANCE_CHARGE: u64 = 44_822;
/// Issue #989 step P9: L1-d9's charge with the node pushed again raw: the
/// level node's runs, `c`'s read and the raw push's runs.
const D9_P9_TOTAL: u64 = 1_727;

/// `query`'s charge on `engine` over `params`, or its error.
async fn charged(
    engine: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
) -> Result<u64, String> {
    engine
        .query_with_facts(&no_tenant(), &parse(query).expect("parse"), params)
        .await
        .map(|(_, _, f)| f.charged_samples)
        .map_err(|err| format!("{err:?}"))
}

/// `built`'s engine with the levels and the pushed nodes at `cap` samples.
async fn capped(built: &Built, db: &str, cap: u64, comment: Option<&str>) -> MetricsEngine {
    let mut cfg = engine_config(db);
    cfg.max_samples = cap;
    let mut built_engine = MetricsEngine::new(built.client().await, Arc::clone(&built.cache), cfg)
        .with_rollup_levels(Arc::clone(&built.slot));
    if let Some(c) = comment {
        built_engine = built_engine.with_query_log_comment(c);
    }
    built_engine
}

/// Issue #989 step 1: L1-by, L1-without, L1-or and L1-d9 over L1's
/// fixture.
async fn step1_checks(built: &Built, db: &str, pl: &MetricQueryParams, end: i64) -> Vec<String> {
    let mut failures = Vec::new();
    let tenant = no_tenant();
    let off = built.engine(true, None).await;
    // L1-by, L1-without: the in-process answer, the charge, and the cap
    // boundary at it.
    for (query, charge) in [
        ("sum by (k1) (rate(w904_total[5m]))", S1_BY_K1_CHARGE),
        (
            "sum without (instance) (rate(w904_total[5m]))",
            S1_WITHOUT_INSTANCE_CHARGE,
        ),
    ] {
        let on = ask(&built.pushed_engine(None).await, &tenant, query, pl).await;
        let inproc = ask(&off, &tenant, query, pl).await;
        if as_returned(&on.result) != as_returned(&inproc.result)
            || on.annotations.as_strings(query, 10, 10)
                != inproc.annotations.as_strings(query, 10, 10)
        {
            failures.push(format!("{query}: not the in-process answer as returned"));
        }
        let got = charged(&built.pushed_engine(None).await, query, pl).await;
        if got != Ok(charge) {
            failures.push(format!("{query}: charged {got:?}, want {charge}"));
        }
        if let Err(error) = charged(&capped(built, db, charge, None).await, query, pl).await {
            failures.push(format!("{query}: at {charge}: {error}"));
        }
        match charged(&capped(built, db, charge - 1, None).await, query, pl).await {
            Err(e) if e.contains("MetricSamples") => {}
            other => failures.push(format!(
                "{query}: at {}: {other:?}, want MetricSamples",
                charge - 1
            )),
        }
    }
    // L1-or: past the newest built bucket, the cold-cache engine's (main's
    // pushed route) answer.
    let por = range(end - 346 * MIN, end + 2 * MIN, MIN);
    let q_or = "sum(rate(w904_total[5m])) or vector(0)";
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    let cold_engine = MetricsEngine::new(built.client().await, cold, engine_config(db))
        .with_rollup_levels(Arc::clone(&built.slot));
    let listed = ask(&built.pushed_engine(None).await, &tenant, q_or, &por).await;
    let unlisted = ask(&cold_engine, &tenant, q_or, &por).await;
    if listed.cells() != unlisted.cells()
        || as_returned(&listed.result) != as_returned(&unlisted.result)
    {
        failures.push(format!("{q_or}: not the cold-cache engine's answer"));
    }
    // L1-d9: a histogram elsewhere in the query. Issue #989 step P9: the
    // kept node is pushed again raw, and `w904_total` is never read in.
    let q9 = "sum(rate(w904_total[5m])) + count(last_over_time(c{s=\"h\"}[1m]) unless vector(0))";
    for cap in [D9_P9_TOTAL - 1] {
        match charged(&capped(built, db, cap, None).await, q9, pl).await {
            Err(e) if e.contains("MetricSamples") => {}
            other => failures.push(format!("{q9}: at {cap}: {other:?}, want MetricSamples")),
        }
    }
    let c9 = format!("{db}_d9_{}", now_ms());
    let at = ask(
        &capped(built, db, D9_P9_TOTAL, Some(&c9)).await,
        &tenant,
        q9,
        pl,
    )
    .await;
    let inproc = ask(&off, &tenant, q9, pl).await;
    if at.cells() != inproc.cells() {
        failures.push(format!("{q9}: at {D9_P9_TOTAL}: not the in-process answer"));
    }
    let sent = statements(&built.admin, &c9).await;
    let pushes = sent.iter().filter(|(q, _)| is_raw_push(q)).count();
    if sent.len() != 3 || pushes != 1 || sent.iter().any(|(q, _)| is_raw_again(q)) {
        failures.push(format!(
            "{q9}: {} statements, {pushes} raw pushes",
            sent.len()
        ));
    }
    failures
}

/// **L1 (issue #904, part 1): a known side past the syntax tree limit
/// answers as in process.** 4,000 listed series of 10 labels over 4 h at
/// 60 s, routed to the 60 s level, where a list in the text would pass the
/// server's 50,000-node limit: the series are in the table beside it. (a) three aggregates answer
/// bit-equal to the in-process route; (b) `count by (k3)` has its literal
/// answer; (c) each is one statement and the two-aggregate query two, none
/// naming a series or a member; (d) over 1,048,576 series x
/// steps a node this large takes today's route, one statement (part 1's
/// rule, kept); (e) a node under the limit at that size is pushed in one
/// statement, where two were sent before issue #904 part 3; (g) a node the
/// label cache cannot list is its lookup and one statement; (f) at and just
/// over the text's length as the cap, the same statement each.
#[tokio::test(flavor = "multi_thread")]
async fn a_known_side_past_the_syntax_tree_limit_answers_as_in_process() {
    skip_unless_live!();
    let db = DB_W904.name();
    let end = p_end();
    // Issue #989 step 1: with `c{s="h"}` beside it for L1-d9.
    let mut land = w904_land(db, end);
    land.extend(d9_hist_land(db, end));
    let built = build(db, DEFAULTS, &land, end - 6 * HOUR, end, &[]).await;
    let comment = format!("{db}_w904_{}", now_ms());
    let on = built.pushed_engine(Some(&comment)).await;
    let off = built.engine(true, None).await;
    let params = range(end - 4 * HOUR - MIN, end - MIN, MIN);
    let tenant = no_tenant();
    let mut failures = Vec::new();

    // (a) answers, (b) the literal count.
    let sum_q = "sum(rate(w904_total[5m]))";
    let count_q = "count by (k3) (increase(w904_total[5m]))";
    let mut sum_answers = None;
    let mut count_answer = None;
    // Each pushed statement's text.
    let mut full: Vec<String> = Vec::new();
    for query in [sum_q, "sum by (k1) (rate(w904_total[5m]))", count_q] {
        let (on_answer, off_answer, found) =
            pushed_against_in_process(&on, &off, query, &params).await;
        failures.extend(found);
        full.extend(on_answer.pushed().into_iter().map(str::to_string));
        if query == sum_q {
            sum_answers = Some((on_answer, off_answer));
        } else if query == count_q {
            count_answer = Some(on_answer);
        }
    }
    let (sum_on, sum_off) = sum_answers.expect("the sum was asked");
    let mut want = BTreeMap::new();
    for key_index in 0..7 {
        let key = format!("{:?}", vec![("k3".to_string(), format!("c{key_index}"))]);
        for at in times_of(&params) {
            want.insert((key.clone(), at), if key_index < 3 { 572.0 } else { 571.0 });
        }
    }
    if count_answer.expect("the count was asked").points() != want {
        failures.push(format!(
            "(b) {count_q}: not 572 for c0 to c2 and 571 for c3 to c6"
        ));
    }

    // (c) one statement per aggregate, its series and both its sets read from
    // the table beside it, and neither they nor their members in the text.
    let reads_its_table = |text: &str| {
        text.matches("FROM ids_lhs").count() == 3
            && text.matches("AS series_ids").count() == 1
            && !text.contains("JSONExtract")
    };
    let (ratio, _, found) = pushed_against_in_process(
        &on,
        &off,
        "sum(rate(w904_total[5m])) / sum(rate(w904_total[5m]))",
        &params,
    )
    .await;
    failures.extend(found);
    full.extend(ratio.pushed().into_iter().map(str::to_string));
    let sent = statements(&built.admin, &comment).await;
    if sent.len() != 5 || full.len() != 5 {
        failures.push(format!(
            "(c) {} statements, {} pushed, want 5",
            sent.len(),
            full.len()
        ));
    }
    if let Some(query) = full.iter().find(|text| !reads_its_table(text)) {
        failures.push(format!(
            "(c) a statement does not read its series once from its table: {}",
            query.lines().next().unwrap_or("")
        ));
    }

    // (d) to (g) over 346 steps: 4,000 series x 346 = 1,384,000 and
    // 3,200 x 346 = 1,107,200 series-steps, both over 1,048,576.
    let pl = range(end - 346 * MIN, end - MIN, MIN);
    let off_pl = ask(&off, &tenant, sum_q, &pl).await;

    // (d) listed, large and past the series-steps limit: (issue #989 step
    // 1) pushed in one statement that reads its table once, as the same node
    // unlisted is (g), charged its runs.
    let c_d = format!("{db}_w904d_{}", now_ms());
    let d_engine = built.pushed_engine(Some(&c_d)).await;
    let d_answer = ask(&d_engine, &tenant, sum_q, &pl).await;
    if !d_answer.declines().is_empty() {
        failures.push(format!("(d) declines {:?}", d_answer.declines()));
    }
    if vector_or_matrix(&d_answer) != vector_or_matrix(&off_pl)
        || vector_or_matrix(&off_pl).is_empty()
    {
        failures.push("(d) differs from the in-process answer".to_string());
    }
    let sent = statements(&built.admin, &c_d).await;
    let d_pushed = d_answer.pushed();
    if sent.len() != 1 || d_pushed.len() != 1 || !reads_its_table(d_pushed[0]) {
        let heads: Vec<&str> = sent
            .iter()
            .map(|(q, _)| q.lines().next().unwrap_or(""))
            .collect();
        failures.push(format!(
            "(d) statements {heads:?}, {} pushed, want one pushed over its table",
            d_pushed.len()
        ));
    }
    let d_charge = charged(&built.pushed_engine(None).await, sum_q, &pl).await;
    if d_charge != Ok(S1_SUM_CHARGE) {
        failures.push(format!("(d) charged {d_charge:?}, want {S1_SUM_CHARGE}"));
    }

    // (e) listed, under the member limit, past the series-steps limit:
    // pushed in one statement over its table, which the explain notes.
    let c_e = format!("{db}_w904e_{}", now_ms());
    let e_engine = built.pushed_engine(Some(&c_e)).await;
    let e_q = "sum(rate(w904_total{k2!=\"b0\"}[5m]))";
    let (e_on, _, found) = pushed_against_in_process(&e_engine, &off, e_q, &pl).await;
    failures.extend(found.into_iter().map(|f| format!("(e) {f}")));
    let sent = statements(&built.admin, &c_e).await;
    let e_pushed = e_on.pushed();
    if sent.len() != 1 || e_pushed.len() != 1 || !reads_its_table(e_pushed[0]) {
        failures.push(format!(
            "(e) {} statements, {} pushed, want 1 over its table",
            sent.len(),
            e_pushed.len()
        ));
    }
    let notes: Vec<&String> = e_on
        .explain
        .stages
        .iter()
        .filter(|s| s.name == "pushed_aggregate")
        .filter_map(|s| s.note.as_ref())
        .collect();
    let beside =
        "the series are sent beside the statement as an external table: ids_lhs (3200 rows)";
    if !matches!(&notes[..], [note] if note.contains(beside)) {
        failures.push(format!("(e) pushed_aggregate notes {notes:?}"));
    }

    // (g) the label cache never refreshed: the lookup (issue #980 part 2),
    // then one statement over what it listed.
    let c_g = format!("{db}_w904g_{}", now_ms());
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    let g_engine = MetricsEngine::new(built.client().await, cold, engine_config(db))
        .with_rollup_levels(Arc::clone(&built.slot))
        .with_query_log_comment(&c_g);
    let g_answer = ask(&g_engine, &tenant, sum_q, &pl).await;
    if vector_or_matrix(&g_answer) != vector_or_matrix(&off_pl) {
        failures.push("(g) differs from the in-process answer".to_string());
    }
    let sent = statements(&built.admin, &c_g).await;
    if sent.len() != 2 || !is_lookup(&sent[0].0) || !reads_its_table(&sent[1].0) {
        let heads: Vec<&str> = sent
            .iter()
            .map(|(q, _)| q.lines().next().unwrap_or(""))
            .collect();
        failures.push(format!(
            "(g) {} statements, want the lookup and one over its table: {heads:?}",
            sent.len()
        ));
    }

    // (f) the text cap at the text's length and just over it: both pushed.
    let len = sum_on.pushed().first().map_or(0, |s| s.len()) as u64;
    let c_at = format!("{db}_w904at_{}", now_ms());
    let c_over = format!("{db}_w904over_{}", now_ms());
    let at = built
        .pushed_engine(Some(&c_at))
        .await
        .with_statement_cap(len);
    let over = built
        .pushed_engine(Some(&c_over))
        .await
        .with_statement_cap(len + 1);
    let a_at = ask(&at, &tenant, sum_q, &params).await;
    let a_over = ask(&over, &tenant, sum_q, &params).await;
    for (name, answered) in [("at", &a_at), ("over", &a_over)] {
        if answered.pushed() != sum_on.pushed() || !answered.declines().is_empty() {
            failures.push(format!(
                "(f) {name} the cap: {} pushed, declines {:?}",
                answered.pushed().len(),
                answered.declines()
            ));
        }
        if vector_or_matrix(answered) != vector_or_matrix(&sum_off) {
            failures.push(format!(
                "(f) {name} the cap: differs from the in-process answer"
            ));
        }
    }
    for case_comment in [&c_at, &c_over] {
        let sent = statements(&built.admin, case_comment).await;
        if sent.len() != 1 {
            failures.push(format!(
                "(f) {case_comment}: {} statements, want 1",
                sent.len()
            ));
        }
    }

    failures.extend(step1_checks(&built, db, &pl, end).await);
    built.finish().await;
    assert!(failures.is_empty(), "L1 (#904):\n{}", failures.join("\n"));
}

// ------------------------------------------------------- issue #904, part 4

/// Issue #904 part 4: the metrics of L1, each `(name, series)`, every
/// series labelled `{instance="i<s>", job="api", k1="a<s % 3>"}`.
const O904_METRICS: [(&str, u32); 7] = [
    ("o904_a", 60),
    ("o904_b", 40),
    ("o904_c", 60),
    ("o904_q", 60),
    ("o904_d", 6),
    ("o904_h", 3),
    ("o904_e", 5),
];

/// Issue #904 part 4, L1's fixture over the 6 hours before `end`: the
/// series of [`O904_METRICS`] with hourly registrations, and a sample
/// every 15 s at `end − 6 h + 15 s × i`, `i` from 1 to 1,440. `o904_d`
/// has a second row, 0.5 higher, at `T`, `T − 5 min` and `T − 30 min`
/// (`T = end − 1 min`, `i` = 1,436, 1,416 and 1,316), and its series 0
/// ends with a stale marker at `T − 60 s`. `o904_h` is native histograms
/// of count `10 + s`; `o904_e` has no sample.
fn o904_land(db: &str, end: i64) -> Vec<String> {
    let from = end - 6 * HOUR;
    let metrics = O904_METRICS
        .iter()
        .map(|(m, n)| format!("('{m}', {n})"))
        .collect::<Vec<_>>()
        .join(", ");
    let samples = |metric: &str, value: &str, filter: &str| {
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, \
                    toInt64({from}) + 15000 * toInt64(i), toFloat64({value}) \
             FROM {db}.o904_series, (SELECT number AS i FROM numbers(1, 1440)) AS n \
             WHERE metric = '{metric}' AND ({filter})"
        )
    };
    vec![
        format!(
            "CREATE TABLE {db}.o904_series ENGINE = Memory AS \
             SELECT toUInt32(n) AS s, metric, \
                    concat('{{\"instance\":\"i', toString(s), '\",\"job\":\"api\",\"k1\":\"a', toString(s % 3), '\"}}') AS labels, \
                    bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                          bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(metric, s)), 64), toUInt128(xxHash64(metric, s))), \
                                 bitShiftLeft(toUInt128(1), 96) - 1)) AS fp \
             FROM (SELECT tupleElement(m, 1) AS metric, arrayJoin(range(tupleElement(m, 2))) AS n \
                   FROM (SELECT arrayJoin([{metrics}]) AS m))"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                    toInt64({from}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
             FROM {db}.o904_series, numbers(7) AS n"
        ),
        samples("o904_a", "1 + s % 4", "1"),
        samples("o904_b", "2", "1"),
        samples("o904_c", "i * (1 + s % 4)", "1"),
        samples("o904_q", "i * i * (1 + s % 4)", "1"),
        samples("o904_d", "1 + s + i", "s != 0 OR i < 1432"),
        samples(
            "o904_d",
            &format!("reinterpretAsFloat64(toUInt64({STALE_BITS}))"),
            "s = 0 AND i = 1432",
        ),
        samples(
            "o904_d",
            "1.5 + s + i",
            "i IN (1316, 1416, 1436) AND (s != 0 OR i < 1432)",
        ),
        format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, count, sum) \
             SELECT '', fp, toInt64({from}) + 15000 * toInt64(i), 0, 0., 0, 10 + s, 1. \
             FROM {db}.o904_series, (SELECT number AS i FROM numbers(1, 1440)) AS n \
             WHERE metric = 'o904_h'"
        ),
    ]
}

/// A vector answer's samples by their labels less `__name__`, sorted.
fn by_labels(answer: &Answer) -> BTreeMap<String, f64> {
    in_order(answer)
        .into_iter()
        .map(|(labels, value)| {
            let mut labels = without_name(labels);
            labels.sort();
            (format!("{labels:?}"), value)
        })
        .collect()
}

/// A series' labels, in the order an answer gives them.
type OrderedLabels = Vec<(String, String)>;

fn without_name(mut labels: OrderedLabels) -> OrderedLabels {
    labels.retain(|(name, _)| name != "__name__");
    labels
}

/// A vector answer's samples and their labels, both in the answer's own
/// order.
fn in_order(answer: &Answer) -> Vec<(OrderedLabels, f64)> {
    let QueryResult::Vector(samples) = &answer.result else {
        panic!("not a vector: {:?}", answer.result);
    };
    samples
        .iter()
        .map(|sample| (sample.labels.clone(), sample.value))
        .collect()
}

/// A series' `s` from its labels' key in [`by_labels`].
fn series_of(key: &str) -> f64 {
    let label = "(\"instance\", \"i";
    let at = key.find(label).expect("an instance label") + label.len();
    let digits: String = key[at..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().expect("the series number")
}

/// Issue #904 part 4: a merged statement names its first window's series
/// `ids0` and carries no per-row mask.
fn merged(sql: &str) -> bool {
    sql.contains("has(ids0,") && !sql.contains("AS mask")
}

/// One paired row as the split probe records it.
type ProbeRow = (u8, pulsus_model::Fingerprint, i64, u64);

/// The rows a split probe was told, by selector.
type ProbeRows = Arc<std::sync::Mutex<BTreeMap<usize, Vec<ProbeRow>>>>;

/// A split probe and the rows it was told.
fn split_probe() -> (pulsus_read::metrics::exec::SplitProbe, ProbeRows) {
    let seen: ProbeRows = Arc::default();
    let sink = Arc::clone(&seen);
    let probe: pulsus_read::metrics::exec::SplitProbe = Arc::new(move |sel, row| {
        sink.lock()
            .expect("the probe's rows")
            .entry(sel)
            .or_default()
            .push((
                row.arm,
                row.fingerprint,
                row.unix_milli,
                row.value.to_bits(),
            ));
    });
    (probe, seen)
}

/// **L1 (issue #904 part 4): a request's listed reads are one statement.**
/// Each case's answer is its literal value or the engine's own answer to
/// each read asked alone (one read, a route part 4 does not change, sent
/// under its own comment); each merged case sends one statement, which
/// names `ids0`, with no per-row mask and no `ARRAY JOIN`, each sample
/// returned once and assigned to its reads by the reader. (f)
/// keeps a pushed node's two statements; (g) charges a series read by two
/// reads twice.
#[tokio::test(flavor = "multi_thread")]
async fn listed_reads_of_one_request_are_one_statement() {
    skip_unless_live!();
    let db = DB_O904.name();
    let end = p_end();
    let built = build(db, DEFAULTS, &o904_land(db, end), end - 6 * HOUR, end, &[]).await;
    let tenant = no_tenant();
    let at = end - MIN;
    let instant = range(at, at, 0);
    let mut failures = Vec::new();
    let mut comment_count = 0;
    let mut comment = |what: &str| {
        comment_count += 1;
        format!("{db}_o904{what}{comment_count}_{}", now_ms())
    };

    // The merged cases' one statement each, checked after the answers.
    let mut one: Vec<(&str, String)> = Vec::new();

    // (a) no series shared. `%`: a plain selector's sum is a pushed node.
    let c_a = comment("a");
    let a_answer = ask(
        &built.pushed_engine(Some(&c_a)).await,
        &tenant,
        "sum(o904_a % 1e9) / sum(o904_b % 1e9)",
        &instant,
    )
    .await;
    if by_labels(&a_answer).values().copied().collect::<Vec<_>>() != vec![1.875] {
        failures.push(format!("(a) {:?}", by_labels(&a_answer)));
    }
    one.push(("a", c_a));

    // (b) every series of the left read is read by the right too.
    let c_b = comment("b");
    let b_answer = ask(
        &built.pushed_engine(Some(&c_b)).await,
        &tenant,
        "o904_a{k1=\"a0\"} / o904_a",
        &instant,
    )
    .await;
    let b_values = by_labels(&b_answer);
    if b_values.len() != 20 || b_values.values().any(|v| *v != 1.0) {
        failures.push(format!("(b) {} series: {b_values:?}", b_values.len()));
    }
    one.push(("b", c_b));

    // (c) one series set over two windows.
    let (q5, q10) = (
        "rate(o904_q{k1=\"a0\"}[5m])",
        "rate(o904_q{k1=\"a0\"}[10m])",
    );
    let c_c = comment("c");
    let (probe, merged_rows) = split_probe();
    let c_engine = built
        .pushed_engine(Some(&c_c))
        .await
        .with_split_probe(probe);
    let c_values = by_labels(&ask(&c_engine, &tenant, &format!("{q5} / {q10}"), &instant).await);
    let c_alone = comment("calone");
    let mut alone_rows = Vec::new();
    let mut alone = Vec::new();
    for query in [q5, q10] {
        let (probe, rows) = split_probe();
        let case_engine = built
            .pushed_engine(Some(&c_alone))
            .await
            .with_split_probe(probe);
        alone.push(by_labels(
            &ask(&case_engine, &tenant, query, &instant).await,
        ));
        let rows = rows
            .lock()
            .expect("the probe's rows")
            .remove(&0)
            .unwrap_or_default();
        alone_rows.push(rows);
    }
    let want: BTreeMap<String, f64> = alone[0]
        .iter()
        .filter_map(|(k, x)| alone[1].get(k).map(|y| (k.clone(), x / y)))
        .collect();
    if c_values.len() != 20
        || want.len() != 20
        || c_values
            .iter()
            .any(|(k, v)| want.get(k).map(|w| w.to_bits()) != Some(v.to_bits()))
        || c_values.values().any(|v| *v <= 1.005)
    {
        failures.push(format!("(c) {c_values:?}\nwant {want:?}"));
    }
    {
        let merged = merged_rows.lock().expect("the probe's rows");
        for (sel, (len, alone)) in [(800, &alone_rows[0]), (1_200, &alone_rows[1])]
            .into_iter()
            .enumerate()
        {
            let got = merged.get(&sel).map_or(0, Vec::len);
            if alone.len() != len || merged.get(&sel) != Some(alone) {
                failures.push(format!(
                    "(c) selector {sel}: {got} rows after the split, {} alone, want {len} equal",
                    alone.len()
                ));
            }
        }
    }
    let alone_sent = statements(&built.admin, &c_alone).await;
    let alone_sum: u64 = alone_sent.iter().map(|(_, r)| r).sum();
    let c_sent = statements(&built.admin, &c_c).await;
    let bounds = [
        format!("unix_milli > {} AND unix_milli <= {at}", at - 600_000),
        format!("unix_milli > {} AND unix_milli <= {at}", at - 900_000),
    ];
    if alone_sent.len() != 2
        || alone_sum != 2_000
        || c_sent.len() != 1
        || c_sent[0].1 != 1_200
        || bounds.iter().any(|b| !c_sent[0].0.contains(b.as_str()))
    {
        failures.push(format!(
            "(c) alone {} statements, {alone_sum} rows; merged {:?}",
            alone_sent.len(),
            c_sent
                .iter()
                .map(|(query, rows)| (
                    rows,
                    query.contains("ARRAY JOIN"),
                    bounds
                        .iter()
                        .map(|b| query.contains(b.as_str()))
                        .collect::<Vec<_>>()
                ))
                .collect::<Vec<_>>()
        ));
    }
    one.push(("c", c_c));

    // (d) a histogram read beside a float read.
    let c_d = comment("d");
    let d_answer = ask(
        &built.pushed_engine(Some(&c_d)).await,
        &tenant,
        "sum(histogram_count(o904_h)) + sum(o904_a % 1e9)",
        &instant,
    )
    .await;
    if by_labels(&d_answer).values().copied().collect::<Vec<_>>() != vec![183.0] {
        failures.push(format!("(d) {:?}", by_labels(&d_answer)));
    }
    one.push(("d", c_d));

    // (e) a range query whose value changes at every step: `o904_c` is
    // `i × (1 + s % 4)`, so at a step `t` on the grid the sum is `150 i`,
    // with `i = (t − (end − 6 h)) / 15 s`; a sample out of order changes it.
    let c_e = comment("e");
    let hour = range(at - HOUR, at, MIN);
    let e_answer = ask(
        &built.pushed_engine(Some(&c_e)).await,
        &tenant,
        "sum(o904_c % 1e9) / sum(o904_b % 1e9)",
        &hour,
    )
    .await;
    let e_points = e_answer.points();
    let e_wrong: Vec<_> = e_points
        .iter()
        .filter(|((_, at), v)| {
            let reading = ((at - (end - 6 * HOUR)) / 15_000) as f64;
            v.to_bits() != (150.0 * reading / 80.0).to_bits()
        })
        .collect();
    if e_points.len() != 61 || !e_wrong.is_empty() {
        failures.push(format!(
            "(e) {} points, {} wrong: {e_wrong:?}",
            e_points.len(),
            e_wrong.len()
        ));
    }
    one.push(("e", c_e));

    // (h) duplicate and stale rows, `offset` and `@`.
    let pinned = (at - 30 * MIN) / 1000;
    for (right, sample_number) in [
        ("o904_d".to_string(), 1436.0),
        ("o904_d offset 5m".to_string(), 1416.0),
        (format!("o904_d @ {pinned}"), 1316.0),
    ] {
        let query = format!("1000 * o904_d{{k1=\"a0\"}} + {right}");
        let c_h = comment("h");
        let got = by_labels(
            &ask(
                &built.pushed_engine(Some(&c_h)).await,
                &tenant,
                &query,
                &instant,
            )
            .await,
        );
        let c_h_alone = comment("halone");
        let case_engine = built.pushed_engine(Some(&c_h_alone)).await;
        let left = by_labels(&ask(&case_engine, &tenant, "o904_d{k1=\"a0\"}", &instant).await);
        let right_v = by_labels(&ask(&case_engine, &tenant, &right, &instant).await);
        let fixture = |key: &str, value: f64, step: f64| {
            let series_number = series_of(key);
            value == 1.0 + series_number + step || value == 1.5 + series_number + step
        };
        for (key, value) in &left {
            if !fixture(key, *value, 1436.0) {
                failures.push(format!("(h) {query}: the left read's {key} is {value}"));
            }
        }
        for (key, value) in &right_v {
            if !fixture(key, *value, sample_number) {
                failures.push(format!("(h) {query}: the right read's {key} is {value}"));
            }
        }
        let want: BTreeMap<String, u64> = left
            .iter()
            .filter_map(|(key, left)| {
                right_v
                    .get(key)
                    .map(|right| (key.clone(), (1000.0 * left + right).to_bits()))
            })
            .collect();
        let got_bits: BTreeMap<String, u64> =
            got.iter().map(|(k, v)| (k.clone(), v.to_bits())).collect();
        if want.is_empty() || got_bits != want {
            failures.push(format!("(h) {query}: {got:?}, want the bits of {want:?}"));
        }
        one.push(("h", c_h));
    }

    // (j) a read with listed series and no sample, beside one with rows.
    let c_j = comment("j");
    let j_answer = ask(
        &built.pushed_engine(Some(&c_j)).await,
        &tenant,
        "sum(o904_a % 1e9) + sum(o904_e % 1e9)",
        &instant,
    )
    .await;
    if !by_labels(&j_answer).is_empty() {
        failures.push(format!("(j) {:?}", by_labels(&j_answer)));
    }
    one.push(("j", c_j));

    for (case, log_comment) in &one {
        let sent = statements(&built.admin, log_comment).await;
        if sent.len() != 1 || !merged(&sent[0].0) {
            let heads: Vec<&str> = sent
                .iter()
                .map(|(q, _)| q.lines().next().unwrap_or(""))
                .collect();
            failures.push(format!(
                "({case}) {} statements, want 1 with `has(ids0,` and no `AS mask`: {heads:?}",
                sent.len()
            ));
            continue;
        }
        if sent[0].0.contains("ARRAY JOIN") {
            failures.push(format!("({case}) the statement holds an ARRAY JOIN"));
        }
    }

    // (f) a pushed node: today's statements.
    let c_f = comment("f");
    ask(
        &built.pushed_engine(Some(&c_f)).await,
        &tenant,
        "sum(rate(o904_c[5m])) / count(o904_a)",
        &hour,
    )
    .await;
    let sent = statements(&built.admin, &c_f).await;
    if sent.len() != 2 || sent.iter().any(|(q, _)| q.contains("has(ids0,")) {
        failures.push(format!(
            "(f) {} statements, want 2 without `has(ids0,`",
            sent.len()
        ));
    }

    // (i) four reads, a large request: one statement.
    let c_i = comment("i");
    let long = range(at - 2 * HOUR - 55 * MIN, at, MIN);
    let i_answer = ask(
        &built.pushed_engine(Some(&c_i)).await,
        &tenant,
        "sum(o904_a % 1e9) / sum(o904_b % 1e9) + 0 * sum(o904_c % 1e9) + 0 * sum(o904_q % 1e9)",
        &long,
    )
    .await;
    let i_points = i_answer.points();
    if i_points.len() != 176 || i_points.values().any(|v| *v != 1.875) {
        failures.push(format!("(i) {} points", i_points.len()));
    }
    let sent = statements(&built.admin, &c_i).await;
    if sent.len() != 1 || !merged(&sent[0].0) {
        failures.push(format!(
            "(i) {} statements, want 1 with `has(ids0,` and no `AS mask`",
            sent.len()
        ));
    }

    // (g) a series read by two reads is charged twice: 20 × 20 + 60 × 20.
    for (cap, refused) in [(1_600, false), (1_599, true)] {
        let engine = MetricsEngine::new(
            built.client().await,
            Arc::clone(&built.cache),
            pulsus_read::MetricsConfig {
                max_samples: cap,
                ..engine_config(db)
            },
        )
        .with_rollup_levels(Arc::clone(&built.slot));
        let expr = parse("o904_a{k1=\"a0\"} / o904_a").expect("parse");
        match (
            engine.query_explained(&tenant, &expr, &instant).await,
            refused,
        ) {
            (Ok((result, _, explain)), false) => {
                let g_values = by_labels(&Answer {
                    result,
                    explain,
                    annotations: Default::default(),
                });
                if g_values != b_values {
                    failures.push(format!("(g) at {cap}: {g_values:?}"));
                }
            }
            (
                Err(pulsus_read::ReadError::QueryTooBroad(
                    pulsus_read::logql::TooBroadReason::MetricSamples { cap: refused_cap },
                )),
                true,
            ) if refused_cap == cap => {}
            (Ok(_), _) => failures.push(format!("(g) at {cap}: answered")),
            (Err(e), _) => failures.push(format!("(g) at {cap}: {e:?}")),
        }
    }

    // (k) three merged reads over three windows of the same 60 series,
    // the same rows and answers as each alone.
    let k_reads = ["o904_a", "o904_a offset 1m", "o904_a offset 2m"];
    let k_q = k_reads.join(" + ");
    let mut k_alone_rows = Vec::new();
    let mut k_alone = Vec::new();
    let c_k_alone = comment("kalone");
    for query in k_reads {
        let (probe, rows) = split_probe();
        let case_engine = built
            .pushed_engine(Some(&c_k_alone))
            .await
            .with_split_probe(probe);
        let alone = in_order(&ask(&case_engine, &tenant, query, &instant).await);
        // A sum has no metric name.
        let unnamed = alone
            .into_iter()
            .map(|(labels, value)| (without_name(labels), value));
        k_alone.push(unnamed.collect::<Vec<_>>());
        k_alone_rows.push(
            rows.lock()
                .expect("the probe's rows")
                .remove(&0)
                .unwrap_or_default(),
        );
    }
    // The sums in the order of the first read's answer, which `+` keeps, each
    // with its labels in their order.
    let later: Vec<BTreeMap<OrderedLabels, f64>> = k_alone[1..]
        .iter()
        .map(|answer| answer.iter().cloned().collect())
        .collect();
    let k_want: Vec<(OrderedLabels, u64)> = k_alone[0]
        .iter()
        .filter_map(|(labels, first)| {
            let sum = first + later[0].get(labels)? + later[1].get(labels)?;
            Some((labels.clone(), sum.to_bits()))
        })
        .collect();
    let c_k = comment("k");
    let (probe, rows) = split_probe();
    let case_engine = built
        .pushed_engine(Some(&c_k))
        .await
        .with_split_probe(probe);
    let answer = ask(&case_engine, &tenant, &k_q, &instant).await;
    let got: Vec<(OrderedLabels, u64)> = in_order(&answer)
        .into_iter()
        .map(|(labels, value)| (labels, value.to_bits()))
        .collect();
    if k_want.len() != 60 || got != k_want {
        failures.push(format!(
            "(k) {} series, want the bits and the order of {} Alone sums",
            got.len(),
            k_want.len()
        ));
    }
    let rows = rows.lock().expect("the probe's rows").clone();
    for (sel, alone) in k_alone_rows.iter().enumerate() {
        if alone.is_empty() || rows.get(&sel) != Some(alone) {
            failures.push(format!(
                "(k) selector {sel}: {} rows after the split, {} alone",
                rows.get(&sel).map_or(0, Vec::len),
                alone.len()
            ));
        }
    }
    let sent = statements(&built.admin, &c_k).await;
    if sent.len() != 1 || !merged(&sent[0].0) {
        failures.push(format!(
            "(k) {} statements, want 1 with `has(ids0,` and no `AS mask`",
            sent.len()
        ));
    }

    // (l) explain-only lists the merged pair as its one statement, with
    // the lag guard's settings, and sends nothing.
    let only = built.pushed_engine(None).await.explain_only();
    let listed = only
        .query_explain_only(
            &tenant,
            &parse("o904_a{k1=\"a0\"} / o904_a").expect("parse"),
            &instant,
            None,
            false,
        )
        .await
        .expect("explain-only");
    let combined: Vec<&str> = listed
        .explain
        .stages
        .iter()
        .filter(|s| s.name == "combined_read")
        .map(|s| s.sql.as_str())
        .collect();
    let params: Vec<&str> = listed
        .statements
        .iter()
        .flat_map(|st| st.params.iter().map(|(k, _)| k.as_str()))
        .collect();
    if listed.statements.len() != 1
        || !merged(&listed.statements[0].sql)
        || combined != vec![listed.statements[0].sql.as_str()]
        || [
            "max_replica_delay_for_distributed_queries",
            "fallback_to_stale_replicas_for_distributed_queries",
            "prefer_localhost_replica",
        ]
        .iter()
        .any(|k| !params.contains(k))
    {
        failures.push(format!(
            "(l) {} statements, {} combined_read stages, params {params:?}",
            listed.statements.len(),
            combined.len()
        ));
    }

    built.finish().await;
    assert!(
        failures.is_empty(),
        "L1 (#904 part 4):\n{}",
        failures.join("\n")
    );
}

/// **Issue #914**: an explain-only engine names the level its selectors
/// read, from the planned reads, and lists the level read it would send
/// with its stage pushed before it. Corpus D's last two days at step 1 h.
#[tokio::test(flavor = "multi_thread")]
async fn explain_only_lists_the_level_read_and_its_routing() {
    skip_unless_live!();
    let (built, day0) = D60_2
        .lease("explain_only_lists_the_level_read_and_its_routing")
        .await;
    let end = day0 + 8 * DAY;
    let only = built.engine(true, None).await.explain_only();
    let explained = |query: &'static str, params: MetricQueryParams| {
        let only = &only;
        async move {
            only.query_explain_only(
                &no_tenant(),
                &parse(query).expect("parse"),
                &params,
                None,
                false,
            )
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"))
        }
    };
    let routing = |e: &PlanExplain| {
        let decision = e.routing.as_ref().expect("a routing decision");
        (decision.chosen, decision.reason.clone())
    };

    let level_answer = explained("rate(c_normal[1h])", range(end - 2 * DAY, end, HOUR)).await;
    assert_eq!(
        routing(&level_answer.explain),
        (
            pulsus_read::RouteChoice::Rollup,
            "level 720000 ms for every selector, read at its bucket ends".to_string()
        )
    );
    assert_eq!(
        level_answer.statements.len(),
        1,
        "{:?}",
        level_answer.statements
    );
    let piece = level_answer
        .explain
        .stages
        .iter()
        .find(|s| s.name == "rollup_piece")
        .unwrap_or_else(|| panic!("a rollup_piece stage: {:?}", level_answer.explain.stages));
    assert_eq!(
        piece.sql, level_answer.statements[0].sql,
        "the stage is the statement"
    );
    assert_eq!(piece.note, None, "no rows were read");

    let nameless_answer = explained(r#"rate({s="1"}[1h])"#, range(end - 2 * DAY, end, HOUR)).await;
    assert_eq!(
        routing(&nameless_answer.explain),
        (
            pulsus_read::RouteChoice::Raw,
            "no selector reads a level".to_string()
        )
    );

    let mixed_answer = explained(
        "rate(c_normal[2m15s]) / irate(c_normal[2m15s])",
        range(end - 2 * DAY, end, 2 * MIN),
    )
    .await;
    assert_eq!(
        routing(&mixed_answer.explain),
        (
            pulsus_read::RouteChoice::Rollup,
            "level 60000 ms for 1 of 2 selectors; the rest raw".to_string()
        )
    );
    built.finish().await;
}

// ------------------------------------------------------- issue #980, part 2

/// Whether `engine` refuses `query` on `params` by the sample cap; any other
/// error panics.
async fn refused_by_the_cap(
    engine: &MetricsEngine,
    query: &str,
    params: &MetricQueryParams,
) -> bool {
    match engine
        .query(&no_tenant(), &parse(query).expect("parse"), params)
        .await
    {
        Ok(_) => false,
        Err(pulsus_read::ReadError::QueryTooBroad(
            pulsus_read::logql::TooBroadReason::MetricSamples { .. },
        )) => true,
        Err(other) => panic!("{query}: {other:?}"),
    }
}

/// **T80 (issue #980 part 2; #989 step P8a): an empty side the cache cannot
/// list is charged nothing.** A pushed level aggregate over a selector that
/// matches nothing returns no run and counts no histogram, so it answers
/// empty at a cap of 1, where its two zero counts were charged before.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_cold_side_is_charged_nothing() {
    skip_unless_live!();
    let (built, end) = P2.lease("an_empty_cold_side_is_charged_nothing").await;
    let db = built.db().to_string();
    let query = r#"sum(rate(p_rx_total{instance="absent"}[12m]))"#;
    let params = range(end - DAY, end, 12 * MIN);
    let mut got = Vec::new();
    for cap in [0u64, 1] {
        let cold = Arc::new(LabelCache::new(
            ChClient::new(test_config(&db)).await.expect("connect"),
            cache_config(&db),
        ));
        let mut cfg = engine_config(&db);
        cfg.max_samples = cap;
        let engine = MetricsEngine::new(built.client().await, cold, cfg)
            .with_rollup_levels(Arc::clone(&built.slot));
        got.push((cap, refused_by_the_cap(&engine, query, &params).await));
    }
    built.finish().await;
    assert_eq!(got, [(0, false), (1, false)], "T80");
}

/// **T81 (issue #980 part 2): a kept node is refused as before.** T37's
/// query, with `c` unlisted: its histograms send `d`'s kept node back to
/// raw after its level rows were charged: the cap that answers it is its
/// charge, and the one below refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_node_is_refused_as_before() {
    skip_unless_live!();
    let (built, end) = HISTOGRAM_DATA
        .lease("a_kept_node_is_refused_as_before")
        .await;
    let db = built.db().to_string();
    let params = h_range(end);
    let mut got = Vec::new();
    let mut charge = Err("not run".to_string());
    for cap in [T81_CHARGE - 1, T81_CHARGE] {
        let mut cfg = cache_config(&db);
        cfg.window_ms = 16 * DAY;
        cfg.cache_max_series = 2;
        let cache = Arc::new(LabelCache::new(
            ChClient::new(test_config(&db)).await.expect("connect"),
            cfg,
        ));
        cache.refresh().await.expect("refresh");
        let mut ecfg = engine_config(&db);
        ecfg.max_samples = cap;
        let engine = MetricsEngine::new(built.client().await, cache, ecfg)
            .with_rollup_levels(Arc::clone(&built.slot));
        got.push((cap, refused_by_the_cap(&engine, T37_QUERY, &params).await));
        charge = charged(&engine, T37_QUERY, &params).await;
    }
    built.finish().await;
    assert_eq!(charge, Ok(T81_CHARGE), "T81");
    assert_eq!(got, [(T81_CHARGE - 1, true), (T81_CHARGE, false)], "T81");
}

/// T81's charge, the cap at which the query is answered: the kept node's runs
/// (issue #989 step P8a) and the raw reads after it.
const T81_CHARGE: u64 = 2_234;

// ------------------------------------- issue #983, T1: the text cap judges
// the statement sent

static DB_T1A: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t1a");
static DB_T1B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_t1b");

/// T1's cap on the statement text.
const T1_CAP: usize = 100_000;

/// T1's series: `(metric, count, labels)`, `labels` a ClickHouse
/// expression over `number`, the series' index. Each series has an ID of
/// its own, samples every 60 s over `(lo, hi]` and one registration an
/// hour.
fn t1_land(db: &str, lo: i64, hi: i64, series: &[(&str, u64, &str)]) -> Vec<String> {
    let mut out = vec![format!(
        "CREATE TABLE {db}.t983_series (metric String, i UInt64, labels String, fp UInt128) ENGINE = Memory"
    )];
    for (metric, series_count, labels) in series {
        out.push(format!(
            "INSERT INTO {db}.t983_series SELECT '{metric}', number, {labels}, \
             bitOr(bitShiftLeft(toUInt128(cityHash64('{metric}')), 64), toUInt128(cityHash64('{metric}', number))) \
             FROM numbers({series_count})"
        ));
    }
    let hours = (hi - lo) / HOUR;
    out.push(format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({lo}) + toInt64(h.number) * {HOUR} + 1000, labels, 0 \
         FROM {db}.t983_series, numbers({hours}) AS h"
    ));
    out.push(format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, \
                toInt64({lo}) + toInt64(s.number + 1) * {MIN}, toFloat64((s.number + 1) * (1 + i % 3)) \
         FROM {db}.t983_series, numbers({}) AS s",
        (hi - lo) / MIN
    ));
    out
}

/// `metric`'s series as the label cache pairs them: by ID, with labels.
async fn t1_pairs(admin: &ChClient, db: &str, metric: &str) -> Vec<(u128, pulsus_model::LabelSet)> {
    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct ParsedStatement {
        fp: String,
        labels: String,
    }
    let mut stream = admin
        .query_stream::<ParsedStatement>(
            &format!(
                "SELECT toString(fp) AS fp, labels FROM {db}.t983_series WHERE metric = '{metric}' ORDER BY fp"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("the series");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        let map: BTreeMap<String, String> = serde_json::from_str(&row.labels).expect("labels");
        out.push((
            row.fp.parse::<u128>().expect("an ID"),
            pulsus_model::LabelSet::from_verbatim(map),
        ));
    }
    out
}

/// The grid and the window of `sql`'s first histogram part, as the
/// engine rendered them: `(start, step, n)` and `(lo, hi)`.
fn t1_grid(sql: &str) -> ((i64, i64, u32), (i64, i64)) {
    let num = |after: &str, before: &str| -> i64 {
        let at = sql.find(before).expect(before);
        let head = &sql[..at];
        let from = head.rfind(after).expect(after) + after.len();
        head[from..].trim().parse().expect("a number")
    };
    let start = num("WITH", "AS grid_start");
    let step = num(",", "AS grid_step");
    let points = num(",", "AS grid_n") as u32;
    let lo_at = sql.find("unix_milli > ").expect("a histogram part") + "unix_milli > ".len();
    let rest = &sql[lo_at..];
    let lo: i64 = rest[..rest.find(' ').expect("lo")].parse().expect("lo");
    let hi_at = rest.find("unix_milli <= ").expect("hi") + "unix_milli <= ".len();
    let rest = &rest[hi_at..];
    let hi: i64 = rest[..rest.find(')').expect("hi")].parse().expect("hi");
    ((start, step, points), (lo, hi))
}

/// The 720 s level statement for an aggregate of `rate` over 24 minutes, whose series
/// are in the table sent beside it, with `others`' histogram parts.
fn t1_render(
    others: &[&[(u128, pulsus_model::LabelSet)]],
    grid: (i64, i64, u32),
    window: (i64, i64),
) -> String {
    use pulsus_model::{Fingerprint, FpLiteral};
    use pulsus_read::metrics::grouped::{
        BuiltLeaves, Grid, LeafValue, OnHistogram, OverGroup, PushedRangeFn, RangeAggOp,
    };
    use pulsus_read::metrics::render::grouped::{BuiltCut, LevelRead, SideSql};
    use pulsus_read::metrics::render::names::{Set, TableName};
    use pulsus_read::metrics::render::routed::hist_part;
    use pulsus_read::metrics::render::sample::render_fingerprint_list;
    use pulsus_read::metrics::render::stages::{FoldSql, LeavesSql, fold_statement};
    let other_lists: Vec<String> = others
        .iter()
        .map(|pairs| {
            let lits: Vec<FpLiteral> = pairs
                .iter()
                .map(|(fp, _)| Fingerprint::from_raw(*fp).sql_literal())
                .collect();
            render_fingerprint_list(&lits)
        })
        .collect();
    let mut parts = vec![hist_part(Set::Table(TableName::Lhs), window)];
    parts.extend(
        other_lists
            .iter()
            .map(|list| hist_part(Set::List(list), window)),
    );
    let (start, step, points) = grid;
    let grid_end = start + (i64::from(points) - 1) * step;
    let grid = Grid {
        start_ms: start,
        step_ms: step,
        points,
        later_ms: Some(0),
        one_window: points == 1,
    };
    fold_statement(&FoldSql {
        leaves: LeavesSql {
            grid,
            side: SideSql {
                tenant: &no_tenant(),
                samples_table: "metric_samples",
                table: TableName::Lhs,
                value: LeafValue::Window(PushedRangeFn::Rate),
                range_ms: 24 * MIN,
                scale: None,
                grid,
                window,
                level: Some(LevelRead {
                    use_: pulsus_promql::RollupUse::Counter,
                    table: "metric_samples_720s",
                    res_ms: 720_000,
                    served: (window.0, grid_end.min(window.1)),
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
        hist_parts: Some(&parts.join(" OR ")),
        on_histogram: OnHistogram::ReadIn,
        sent: true,
    })
}

/// T1's anchor: the hour before this one, and the request over the 20 h
/// before it at 1440 s, read from the 720 s level.
fn t1_request() -> (i64, MetricQueryParams) {
    let end_ms = now_ms().div_euclid(HOUR) * HOUR - HOUR;
    (end_ms, range(end_ms - 20 * HOUR, end_ms, 1_440_000))
}

/// **T1a (issue #983, plan section 6; #989 step P8a): the cap does not judge
/// the series sent beside the statement.** `t983_total`, 300 series of ten
/// 20-character labels, and `v983_total`, 3,000 series whose IDs alone are
/// over the 100,000-byte cap: each is pushed at the cap by the same text,
/// which names no series, and answers as in process.
#[tokio::test(flavor = "multi_thread")]
async fn t1a_the_cap_does_not_judge_the_series_sent_beside() {
    skip_unless_live!();
    let db = DB_T1A.name();
    let (end_ms, params) = t1_request();
    let labels10 = "concat('{', arrayStringConcat(arrayMap(k -> concat('\"l', toString(k), '\":\"l', \
                    toString(k), '-', leftPad(toString(number), 4, '0'), '-', repeat('z', 12), '\"'), range(10)), ','), '}')";
    let land = t1_land(
        db,
        end_ms - 22 * HOUR,
        end_ms,
        &[
            ("t983_total", 300, labels10),
            (
                "v983_total",
                3000,
                "concat('{\"i\":\"', toString(number), '\"}')",
            ),
        ],
    );
    let built = build(db, DEFAULTS, &land, end_ms - 22 * HOUR, end_ms, &[]).await;
    let off = built.engine(true, None).await;
    let wide = built.pushed_engine(None).await;
    let capped = built
        .pushed_engine(None)
        .await
        .with_statement_cap(T1_CAP as u64);
    let v_pairs = t1_pairs(&built.admin, db, "v983_total").await;
    let v_list = {
        let lits: Vec<pulsus_model::FpLiteral> = v_pairs
            .iter()
            .map(|(fp, _)| pulsus_model::Fingerprint::from_raw(*fp).sql_literal())
            .collect();
        pulsus_read::metrics::render::sample::render_fingerprint_list(&lits)
    };
    assert!(v_list.len() >= T1_CAP, "v983's IDs: {}", v_list.len());
    let mut failures = Vec::new();
    for (metric, series) in [("t983_total", 300), ("v983_total", 3_000)] {
        let query = format!("sum(rate({metric}[24m]))");
        // The renderer, held to the statement the engine sends without a cap.
        let uncapped = ask(&wide, &no_tenant(), &query, &params).await;
        let sent = uncapped
            .pushed()
            .first()
            .expect("pushed with no cap")
            .to_string();
        let (grid, window) = t1_grid(&sent);
        assert_eq!(sent, t1_render(&[], grid, window), "{query}");
        // Pushed at the cap, and the answer the in-process route gives.
        let (at_cap, _, found) = pushed_against_in_process(&capped, &off, &query, &params).await;
        failures.extend(found);
        let note = format!(
            "the series are sent beside the statement as an external table: ids_lhs ({series} rows)"
        );
        let beside = at_cap
            .explain
            .stages
            .iter()
            .any(|stage| stage.note.as_ref().is_some_and(|said| said.contains(&note)));
        if at_cap.pushed() != [sent.as_str()] || !beside || !at_cap.declines().is_empty() {
            failures.push(format!(
                "{query}: declines {:?}, stages {:#?}",
                at_cap.declines(),
                at_cap.explain.stages
            ));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T1a:\n{}", failures.join("\n"));
}

/// **T1b (issue #983, plan section 6): the drop check judges the statement
/// sent.** `sum(rate(t983s_total[24m])) + sum(rate(u983_total[24m]))` at the
/// 100,000-byte cap: `t983s`'s statement, whose own series are beside it,
/// keeps `u983`'s histogram part, so `u983`'s smallest ID is inside
/// `hist_n`'s condition.
#[tokio::test(flavor = "multi_thread")]
async fn t1b_the_drop_check_judges_the_statement_sent() {
    skip_unless_live!();
    let db = DB_T1B.name();
    let (end_ms, params) = t1_request();
    let land = t1_land(
        db,
        end_ms - 22 * HOUR,
        end_ms,
        &[
            (
                "t983s_total",
                300,
                "concat('{\"i\":\"', toString(number), '\",\"k\":\"k', toString(number % 3), '\"}')",
            ),
            (
                "u983_total",
                930,
                "concat('{\"i\":\"', toString(number), '\"}')",
            ),
        ],
    );
    let built = build(db, DEFAULTS, &land, end_ms - 22 * HOUR, end_ms, &[]).await;
    let wide = built.pushed_engine(None).await;
    let capped = built
        .pushed_engine(None)
        .await
        .with_statement_cap(T1_CAP as u64);
    let query = "sum(rate(t983s_total[24m])) + sum(rate(u983_total[24m]))";
    let other = t1_pairs(&built.admin, db, "u983_total").await;
    assert_eq!(other.len(), 930);
    // As a list names an ID; `u983`'s own statement names none of its own.
    let smallest = format!("'{}'", other[0].0);
    let is_own = |sql: &&str| sql.contains(&smallest);

    // The renderer, held to the statement the engine sends without a cap.
    let sent = ask(&wide, &no_tenant(), query, &params).await;
    let sent = sent
        .pushed()
        .into_iter()
        .find(is_own)
        .unwrap_or_else(|| panic!("t983s's statement, with no cap: {:?}", sent.declines()))
        .to_string();
    let (grid, window) = t1_grid(&sent);
    assert_eq!(sent, t1_render(&[&other], grid, window));

    // At the cap: u983's smallest ID inside hist_n's condition.
    let answer = ask(&capped, &no_tenant(), query, &params).await;
    let mut failures = Vec::new();
    match answer.pushed().into_iter().find(is_own) {
        None => failures.push(format!(
            "no statement for t983s: declines {:?}",
            answer.declines()
        )),
        Some(sql) => {
            let condition = &sql[..sql.find("AS hist_n").expect("hist_n")];
            if sql != sent || !condition.contains(&smallest) {
                failures.push(format!(
                    "t983s's statement: u983's smallest ID {smallest} is not in hist_n's condition"
                ));
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T1b:\n{}", failures.join("\n"));
}

// ---------------- issue #983 part 2, L4: a trailing end over the level route

static DB_C2: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_c2");

/// Today's level-route answers (plan section 5), each query's first line
/// cut before its statement counts, which this part changes.
const C2_LEVEL: &str = include_str!("golden/promql_trailing_end_level.tsv");

/// `line` without its statement counts.
fn c2_cut(line: &str) -> &str {
    line.split("\tstatements ").next().unwrap_or(line)
}

/// **L4 (issue #983 part 2): a trailing end over the level route.** The
/// w904 fixture (4,000 series) at the default levels to `end`; a 24 h
/// cache; `[end − 75 × 24 min, end]` at 24 min reads the 720 s level, out of
/// the cache's window, its end 1-2 h behind the pass. On both engines and
/// for `sum` and `sum by (k1)`: points, charge, annotations and both caps
/// as today's, and no `LIMIT 257` statement.
#[tokio::test(flavor = "multi_thread")]
async fn l4_a_trailing_end_over_the_level_route_sends_no_spent_lookup() {
    skip_unless_live!();
    let db = DB_C2.name();
    let end = p_end();
    let built = build(db, DEFAULTS, &w904_land(db, end), end - 6 * HOUR, end, &[]).await;
    let mut cfg = cache_config(db);
    cfg.window_ms = 24 * HOUR;
    cfg.ttl = std::time::Duration::from_secs(60);
    let cache = Arc::new(LabelCache::new(built.client().await, cfg));
    cache.refresh().await.expect("refresh");
    let step = 24 * MIN;
    let params = range(end - 75 * step, end, step);
    let mut got = Vec::new();
    let mut failures = Vec::new();
    for (qn, query) in [
        ("sum", "sum(rate(w904_total[24m]))"),
        ("by", "sum by (k1) (rate(w904_total[24m]))"),
    ] {
        for pushed in [true, false] {
            let comment = format!("{db}_c2_{qn}_{pushed}_{}", now_ms());
            let engine = pushed_or_not(
                MetricsEngine::new(built.client().await, Arc::clone(&cache), engine_config(db)),
                pushed,
            )
            .with_rollup_levels(Arc::clone(&built.slot))
            .with_query_log_comment(&comment);
            let tag = format!("q={qn}\tpushed={pushed}");
            let (res, ann, facts) = engine
                .query_with_facts(&no_tenant(), &parse(query).expect("parse"), &params)
                .await
                .unwrap_or_else(|err| panic!("{tag}: {err:?}"));
            let mut pts = Vec::new();
            if let QueryResult::Matrix(series_list) = &res {
                for series in series_list {
                    let mut labels = series.labels.clone();
                    labels.sort();
                    for (time, value) in &series.points {
                        let at = if (time - params.start_ms) % step == 0 {
                            ((time - params.start_ms) / step).to_string()
                        } else {
                            format!("off the grid {time}")
                        };
                        pts.push(format!("{labels:?}@{at}:{:016x}", value.to_bits()));
                    }
                }
            }
            got.push(format!(
                "{tag}\tcharged {}\treads {:?}\tpoints {}\tannotations {:?}",
                facts.charged_samples,
                facts.reads,
                pts.len(),
                ann.as_strings("", 10, 10)
            ));
            got.push(format!("{tag}\tpoints\t{}", pts.join(" ")));
            let sent = statements(&built.admin, &comment).await;
            let spent = sent.iter().filter(|(s, _)| s.contains("LIMIT 257")).count();
            if spent != 0 {
                failures.push(format!("{tag}: {spent} statement 1 sent"));
            }
            for cap in [
                facts.charged_samples,
                facts.charged_samples.saturating_sub(1),
            ] {
                let mut limited_config = engine_config(db);
                limited_config.max_samples = cap;
                let e2 = pushed_or_not(
                    MetricsEngine::new(built.client().await, Arc::clone(&cache), limited_config),
                    pushed,
                )
                .with_rollup_levels(Arc::clone(&built.slot));
                let reply = e2
                    .query_with_facts(&no_tenant(), &parse(query).expect("parse"), &params)
                    .await;
                got.push(format!(
                    "{tag}\tcap {cap}\t{}",
                    match reply {
                        Ok(_) => "ok".to_string(),
                        Err(e) => format!("{e:?}"),
                    }
                ));
            }
        }
    }
    let want: Vec<&str> = C2_LEVEL.lines().map(c2_cut).collect();
    let got: Vec<&str> = got.iter().map(|l| c2_cut(l)).collect();
    if got != want {
        let first = got.iter().zip(&want).position(|(a, b)| a != b);
        failures.push(format!(
            "{} lines, {} golden; first difference at {first:?}: {:?} / {:?}",
            got.len(),
            want.len(),
            first.and_then(|i| got.get(i)),
            first.and_then(|i| want.get(i))
        ));
    }
    built.finish().await;
    assert!(failures.is_empty(), "L4:\n{}", failures.join("\n"));
}

// ------------------------------- issue #980 part 3: a request ending later

static DB_FUT_P: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_fut_p");
static DB_FUT_W904: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_fut_w904");
static DB_P8B_10: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8b_10");

/// The golden file `name` of issue #980 part 3, its first line (the
/// derivation's clock) dropped.
fn future_end_golden(name: &str) -> Vec<String> {
    std::fs::read_to_string(format!(
        "{}/tests/golden/promql_future_end/{name}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .expect("the golden file")
    .lines()
    .skip(1)
    .map(String::from)
    .collect()
}

/// A corpus `make` builds at `end = p_end()`, whose label cache judges a
/// request ending at `end + 5 h` stale: `end + 5 h > sweep + 3 h`, the TTL
/// being 1 h × 3, as when L7's and L8's answers were derived. `p_end`
/// floors to the hour, so a build that runs across the turn of an hour
/// sweeps 2 h or more after `end`; the request is then a cache hit, on
/// today's code too, and its answer is another one. The corpus is then
/// built again on the new hour.
async fn stale_at_future_end<F, Fut>(db: &str, make: F) -> (Built, i64)
where
    F: Fn(i64) -> Fut,
    Fut: std::future::Future<Output = Built>,
{
    for _ in 0..2 {
        let end = p_end();
        let built = make(end).await;
        let sweep = built
            .cache
            .sweep_time_ms(&no_tenant())
            .expect("the label cache is built");
        if sweep - end < 2 * HOUR {
            return (built, end);
        }
        built.finish().await;
    }
    panic!("{db}: the label cache swept 2 h or more after the corpus end twice");
}

/// Each point as `<step index>:<bits>`.
fn indexed_bits(res: &QueryResult, params: &MetricQueryParams) -> Vec<String> {
    let mut out = Vec::new();
    if let QueryResult::Matrix(series_list) = res {
        for series in series_list {
            for (time, value) in &series.points {
                assert_eq!(
                    (time - params.start_ms) % params.step_ms,
                    0,
                    "{time} is on a step"
                );
                out.push(format!(
                    "{}:{:016x}",
                    (time - params.start_ms) / params.step_ms,
                    value.to_bits()
                ));
            }
        }
    }
    out
}

/// **L7 (issue #980 part 3)**: corpus P with a histogram sample on one
/// side, `sum(rate(p_rx_total[5m])) + sum(rate(p_tx_total[5m]))` over
/// [end − 15 h, end + 5 h] at 2 min: both engines answer as today, the
/// pushed node declining on the histogram, with today's charges.
#[tokio::test(flavor = "multi_thread")]
async fn a_future_end_with_a_histogram_side_answers_as_today() {
    skip_unless_live!();
    let db = DB_FUT_P.name();
    let (built, end) = stale_at_future_end(db, |end| corpus_p(db, end)).await;
    exec(
        &built.admin,
        &format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '', fp, {}, 0, 0., 0, 4, 5., [0], [3], [1, 1, -1], [], [], [], [] \
             FROM {db}.rp_series WHERE key = 'txi0d0'",
            end - 2 * HOUR - 7_000
        ),
    )
    .await;
    let end_f = end + 5 * HOUR;
    let params = range(end_f - 20 * HOUR, end_f, 2 * MIN);
    let query = "sum(rate(p_rx_total[5m])) + sum(rate(p_tx_total[5m]))";
    let mut got = Vec::new();
    for pushed in [true, false] {
        let engine = pushed_or_not(
            MetricsEngine::new(
                built.client().await,
                Arc::clone(&built.cache),
                engine_config(db),
            ),
            pushed,
        )
        .with_rollup_levels(Arc::clone(&built.slot));
        let (res, ann, facts) = engine
            .query_with_facts(&no_tenant(), &parse(query).expect("parses"), &params)
            .await
            .expect("answers");
        let pts = indexed_bits(&res, &params);
        let answer = ask(&engine, &no_tenant(), query, &params).await;
        got.push(format!(
            "pushed={pushed}\tcharged {}\treads {:?}\traw {}\tpoints {}\tdeclines {:?}\tannotations {:?}",
            facts.charged_samples,
            facts.reads,
            facts.raw,
            pts.len(),
            answer.declines(),
            ann.as_strings("", 10, 10)
        ));
        got.push(format!("pushed={pushed}\tpoints\t{}", pts.join(" ")));
    }
    built.finish().await;
    assert_eq!(got, future_end_golden("p3_hist_fut.tsv"));
}

/// **L8 (issue #980 part 3)**: corpus W904's 4,000 series,
/// `sum(rate(w904_total[5m]))` over [end + 5 h − 345 min, end + 5 h] at
/// 60 s, at sample caps 1,000,000,000 and 10,000: answered and charged as
/// today on both engines, in process refused at 10,000.
#[tokio::test(flavor = "multi_thread")]
async fn a_future_end_over_4000_series_is_charged_as_today() {
    skip_unless_live!();
    let db = DB_FUT_W904.name();
    let (built, end) = stale_at_future_end(db, |end| async move {
        build(db, DEFAULTS, &w904_land(db, end), end - 6 * HOUR, end, &[]).await
    })
    .await;
    let end_f = end + 5 * HOUR;
    let params = range(end_f - 345 * MIN, end_f, MIN);
    let mut got = Vec::new();
    for (cap, label) in [(1_000_000_000u64, "uncapped"), (10_000u64, "cap10000")] {
        for pushed in [true, false] {
            let mut cfg = engine_config(db);
            cfg.max_samples = cap;
            let built_engine = pushed_or_not(
                MetricsEngine::new(built.client().await, Arc::clone(&built.cache), cfg),
                pushed,
            )
            .with_rollup_levels(Arc::clone(&built.slot));
            let tag = format!("{label}\tpushed={pushed}");
            match built_engine
                .query_with_facts(
                    &no_tenant(),
                    &parse("sum(rate(w904_total[5m]))").expect("parses"),
                    &params,
                )
                .await
            {
                Err(err) => got.push(format!("{tag}\terr\t{err:?}")),
                Ok((res, ann, facts)) => {
                    let pts = indexed_bits(&res, &params);
                    got.push(format!(
                        "{tag}\tok\tcharged {}\treads {:?}\tpoints {}\tannotations {:?}",
                        facts.charged_samples,
                        facts.reads,
                        pts.len(),
                        ann.as_strings("", 10, 10)
                    ));
                    got.push(format!("{tag}\tpoints\t{}", pts.join(" ")));
                }
            }
        }
    }
    built.finish().await;
    assert_eq!(got, future_end_golden("p3_w904_fut.tsv"));
}

/// P4e: `engine`, or `engine` with no aggregate node pushed when `push` is false.
fn pushed_or_not(engine: MetricsEngine, push: bool) -> MetricsEngine {
    if push { engine } else { engine.without_push() }
}

// ------------------------------------------------- issue #989, step P8b

/// **T-P8b-10 (issue #989 step P8b): two sides that differ by their
/// function's number alone are two reads.** Of 2 and 8 the greatest over the
/// least is 4; one read of both sides gives 1.
#[tokio::test(flavor = "multi_thread")]
async fn a_pair_told_apart_by_its_functions_number_is_two_reads() {
    skip_unless_live!();
    let end = p_end();
    let db = DB_P8B_10.name();
    let land = [
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'm', toUInt128(7), toInt64({end}) - {HOUR} + 1000, '{{\"i\":\"1\"}}', 0"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'm', toUInt128(7), toInt64({end}) - 60000 * (n.number + 1), 2. + 6. * n.number \
             FROM numbers(2) AS n"
        ),
    ];
    let built = build(db, DEFAULTS, &land, end - HOUR, end, &[]).await;
    let on = built.pushed_engine(None).await;
    for (query, want) in [
        (
            "sum(quantile_over_time(1, m[5m]) / quantile_over_time(0, m[5m]))",
            ("two reads", 4.0),
        ),
        (
            "sum(quantile_over_time(1, m[5m]) / quantile_over_time(1, m[5m]))",
            ("one read", 1.0),
        ),
    ] {
        let expr = parse(query).expect("parse");
        let (answer, _, explain) = on
            .query_explained(&no_tenant(), &expr, &range(end, end, 0))
            .await
            .expect("answers");
        let forms: Vec<String> = explain
            .stages
            .iter()
            .filter(|stage| stage.name == "pushed_aggregate" && stage.sql.contains(" AS matched"))
            .map(|stage| p8b_form(&stage.sql))
            .collect();
        let QueryResult::Vector(points) = &answer else {
            panic!("{query}: {answer:?}");
        };
        let values: Vec<f64> = points.iter().map(|point| point.value).collect();
        assert_eq!(
            (&*forms, &*values),
            (&[want.0.to_string()][..], &[want.1][..]),
            "{query}"
        );
    }
    built.finish().await;
}

/// How a P8b series' value goes, sample by sample (`i`, from 0).
const P8B_VALUES: &str = "multiIf(kind = 'five', 5., \
     kind = 'zero', if(i % 2 = 1, -0., 0.), \
     kind = 'nan', if(i % 4 = 0, nan, toFloat64(i)), \
     kind = 'huge', 1e308 * (i % 2), \
     kind = 'stale' AND i % 40 = 39, reinterpretAsFloat64(toUInt64(9218868437227405314)), \
     sum(toFloat64(1 + cityHash64(seed, i) % 97) / 7.) OVER (PARTITION BY metric, labels, \
        if(kind = 'reset', intDiv(i + seed, 37), 0) ORDER BY i, twin ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW))";

/// Corpus P8b (issue #989 step P8b): `(metric, labels, kind, from, to)`,
/// scraped every 15 s over the five hours before `end`, `mid` two hours
/// before it. Tenant `team-b` has the same series, each value 3 times and 1.
fn p8b_series() -> Vec<(&'static str, String, &'static str, i64, i64)> {
    let (every, mid) = (5 * 240, 3 * 240);
    let labels = |pairs: &[(&str, &str)]| {
        let pairs = pairs
            .iter()
            .map(|(key, value)| format!("\"{key}\":\"{value}\""));
        format!("{{{}}}", pairs.collect::<Vec<_>>().join(","))
    };
    let mut series = Vec::new();
    let mut add = |metric, pairs: &[(&str, &str)], kind, from, to| {
        series.push((metric, labels(pairs), kind, from, to));
    };
    for pod in 0..6 {
        let (name, ns) = (format!("p{pod}"), format!("n{}", pod % 3));
        let pairs = [("ns", &*ns), ("pod", &*name)];
        add(
            "a_total",
            &pairs,
            if pod == 1 { "reset" } else { "plain" },
            0,
            every,
        );
        let (from, to) = (
            if pod == 2 { mid + 9 } else { 0 },
            if pod == 3 { mid + 9 } else { every },
        );
        let kind = ["plain", "stale", "plain", "plain", "reset", "twin"][pod];
        add("b_total", &pairs, kind, from, to);
    }
    add(
        "a_total",
        &[("ns", "n0"), ("pod", "lone")],
        "plain",
        0,
        every,
    );
    add(
        "b_total",
        &[("ns", "n0"), ("pod", "alone")],
        "plain",
        0,
        every,
    );
    for (pod, left, right) in [
        ("z1", "five", "zero"),
        ("z2", "nan", "nan"),
        ("z3", "plain", "five"),
        ("z4", "huge", "plain"),
        ("z5", "zero", "five"),
        ("z6", "zero", "zero"),
    ] {
        add("a_total", &[("ns", pod), ("pod", pod)], left, 0, every);
        add("b_total", &[("ns", pod), ("pod", pod)], right, 0, every);
    }
    for typed in ["counter", "gauge"] {
        let pairs = [("__type__", typed), ("__unit__", "bytes"), ("pod", "t")];
        add("typed_total", &pairs, "plain", 0, every);
        add("typed_too_total", &pairs, "plain", 0, every);
    }
    // `load`: many a pod; `seen`: one a pod, replaced at `mid` for r0 and r1.
    for pod in 0..4 {
        let (name, ns) = (format!("r{pod}"), format!("n{}", pod % 2));
        for (cpu, node) in [("x", "own"), ("y", "mine")] {
            let pairs = [("cpu", cpu), ("node", node), ("ns", &*ns), ("pod", &*name)];
            add("load_total", &pairs, "plain", 0, every);
        }
    }
    for (pod, node, uid, from, to) in [
        ("r0", "k1", "1", 0, mid - 30),
        ("r0", "k2", "2", mid, every),
        ("r1", "k1", "3", 0, mid - 30),
        ("r1", "k3", "4", mid, every),
        ("r2", "k2", "5", 0, every),
    ] {
        add(
            "seen_total",
            &[("node", node), ("pod", pod), ("uid", uid)],
            "plain",
            from,
            to,
        );
    }
    add(
        "seen_total",
        &[("pod", "r3"), ("uid", "6")],
        "plain",
        0,
        every,
    );
    // Replaced, the old one's last reading a stale marker.
    for (node, kind, from, to) in [("k1", "stale", 0, mid), ("k2", "plain", mid, every)] {
        add(
            "swap_total",
            &[("node", node), ("pod", "r0")],
            kind,
            from,
            to,
        );
    }
    // Replaced without one: both stand for five minutes.
    for (node, from, to) in [("k1", 0, mid), ("k2", mid, every)] {
        add(
            "moved_total",
            &[("node", node), ("pod", "r0")],
            "plain",
            from,
            to,
        );
    }
    // Two of a match at one step from `mid` on; two nobody asks for; a side
    // that begins later; two told apart by `node` alone, in turn and together.
    add(
        "twice_total",
        &[("node", "k1"), ("pod", "r0")],
        "plain",
        0,
        every,
    );
    add(
        "twice_total",
        &[("node", "k2"), ("pod", "r0")],
        "plain",
        mid,
        every,
    );
    add(
        "twice_total",
        &[("node", "k1"), ("pod", "r1")],
        "plain",
        0,
        every,
    );
    add(
        "off_total",
        &[("node", "k1"), ("pod", "nobody")],
        "plain",
        0,
        every,
    );
    add(
        "off_total",
        &[("node", "k2"), ("pod", "nobody")],
        "plain",
        0,
        every,
    );
    add(
        "off_total",
        &[("node", "k9"), ("pod", "r0")],
        "plain",
        0,
        every,
    );
    add(
        "late_total",
        &[("cpu", "x"), ("pod", "r0")],
        "plain",
        mid + 20,
        every,
    );
    add(
        "turn_total",
        &[("node", "x"), ("pod", "r0")],
        "plain",
        0,
        mid - 30,
    );
    add(
        "turn_total",
        &[("node", "y"), ("pod", "r0")],
        "plain",
        mid,
        every,
    );
    add(
        "turn_total",
        &[("node", "q"), ("pod", "r2")],
        "plain",
        0,
        every,
    );
    add(
        "same_total",
        &[("node", "x"), ("pod", "r0")],
        "plain",
        0,
        every,
    );
    add(
        "same_total",
        &[("node", "y"), ("pod", "r0")],
        "plain",
        0,
        every,
    );
    // Native histograms: in a series that matches, and in one that does not.
    add("h_total", &[("ns", "n0"), ("pod", "p0")], "plain", 0, every);
    add(
        "h_total",
        &[("ns", "n1"), ("pod", "p1")],
        "histogram",
        0,
        every,
    );
    add("g_total", &[("ns", "n0"), ("pod", "p0")], "plain", 0, every);
    add(
        "g_total",
        &[("ns", "n9"), ("pod", "p9")],
        "histogram",
        0,
        every,
    );
    // Both kinds of reading in one series, which matches nothing; and one
    // histogram, seven minutes before the request's one point.
    add("x_total", &[("ns", "n0"), ("pod", "p0")], "plain", 0, every);
    add("x_total", &[("ns", "n9"), ("pod", "p9")], "both", 0, every);
    add("y_total", &[("ns", "n0"), ("pod", "p0")], "once", 0, every);
    // And one within its window, a number read after it.
    add("w_total", &[("ns", "n0"), ("pod", "p0")], "then", 0, every);
    series
}

fn p8b_land(db: &str, end: i64) -> Vec<String> {
    let lo = end - 5 * HOUR;
    let rows: Vec<String> = p8b_series()
        .iter()
        .enumerate()
        .map(|(seed, (metric, labels, kind, from, to))| {
            format!("('{metric}', '{labels}', '{kind}', {from}, {to}, {seed})")
        })
        .collect();
    let columns =
        "metric String, labels String, kind String, from_i Int64, to_i Int64, seed UInt32";
    let series = format!(
        "CREATE TABLE {db}.p8b_series ENGINE = Memory AS \
         SELECT *, bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
                         toUInt128(cityHash64(labels))) AS fp FROM values('{columns}', {})",
        rows.join(", ")
    );
    let mut land = vec![series];
    for (tenant, scaled) in [("", ""), ("team-b", " * 3 + 1")] {
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '{tenant}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                    toInt64({lo}) + toInt64(n.number) * {HOUR} + 1000, labels, 0 \
             FROM {db}.p8b_series, numbers(6) AS n"
        ));
        // `twin`: two readings at one time, the later landed the greater.
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '{tenant}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, t, \
                    if(isFinite(v) AND abs(v) < 1e300, v{scaled}, v) \
             FROM (SELECT metric, fp, toInt64({lo}) + {SCRAPE} * (i + 1) AS t, {P8B_VALUES} AS v \
                   FROM (SELECT metric, labels, kind, fp, seed, toInt64(n.number) AS i, twin \
                         FROM {db}.p8b_series, numbers({every}) AS n ARRAY JOIN if(kind = 'twin' AND n.number % 9 = 4, [0, 1], [0]) AS twin \
                         WHERE i >= from_i AND i < to_i AND kind != 'histogram' AND (kind != 'both' OR i % 2 = 0)))",
            every = 5 * 240
        ));
        land.push(format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '{tenant}', fp, toInt64({lo}) + {SCRAPE} * toInt64(n.number + 1), 0, 0., 0, 4 + n.number, \
                    5. + toFloat64(n.number), [0], [3], [1, 1, -1], [], [], [], [] \
             FROM {db}.p8b_series, numbers({}) AS n \
             WHERE kind = 'histogram' OR kind = 'both' AND n.number % 2 = 1 OR kind = 'once' AND n.number = 3 * 240 - 13 OR kind = 'then' AND n.number = 3 * 240 + 7",
            5 * 240
        ));
    }
    land
}

/// What the request sent: the pairs' statements by form, and how many
/// statements in all.
fn p8b_form(sql: &str) -> String {
    let mut form = Vec::new();
    form.push(match sql.contains("AS second,") {
        true => "two reads",
        false => "one read",
    });
    if sql.contains("groupBitOr'") {
        form.push("checked");
    }
    if sql.contains("copied[os]") {
        form.push("added");
    }
    form.join(", ")
}

/// Asks each of `rows`, a query and the form its statement has, of a node
/// pushed and of the evaluator, `asked_of` telling what the evaluator is asked
/// and whether it warns where the node does not: raw, at one point, at a level
/// and filled from it; listed, looked up, and of a second tenant. Every answer
/// is the same bits in the same order, or the same error.
async fn p8b_compared(
    test: &str,
    db: &str,
    rows: &[(String, &str)],
    asked_of: impl Fn(&str, &str, &str) -> (String, bool) + Sync,
) -> (usize, usize, usize) {
    let end = p_end();
    let team = tenant("team-b");
    let built = build(
        db,
        DEFAULTS,
        &p8b_land(db, end),
        end - 5 * HOUR,
        end,
        std::slice::from_ref(&team),
    )
    .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    // A cache that knows no series: each side is looked up.
    let unread = Arc::new(LabelCache::new(built.client().await, cache_config(db)));
    let looks_up = MetricsEngine::new(built.client().await, unread, engine_config(db))
        .with_rollup_levels(Arc::clone(&built.slot));
    let mid = end - 2 * HOUR;
    let windows = [
        ("raw", range(mid - 12 * MIN, mid + 12 * MIN, SCRAPE)),
        (
            "raw, no wrong match",
            range(mid - HOUR, mid - 40 * MIN, SCRAPE),
        ),
        ("one point", range(mid + 4 * MIN, mid + 4 * MIN, 0)),
        (
            "level",
            range(end - 3 * HOUR - 30 * MIN, end - 20 * MIN, MIN),
        ),
        // Two steps a bucket: read at its ends and filled.
        (
            "filled",
            range(
                end - 3 * HOUR - 30 * MIN + 30_000,
                end - 20 * MIN - 30_000,
                30_000,
            ),
        ),
    ];
    let last = rows.len() / 4;
    let mut failures = Vec::new();
    let (mut answers, mut errors, mut empty) = (0, 0, 0);
    let routes = [
        (no_tenant(), "listed", &on),
        (no_tenant(), "looked up", &looks_up),
        (team, "team-b", &on),
    ];
    for (org, name, engine) in routes {
        for (window, params) in &windows {
            let rows = match name {
                "listed" => rows,
                _ => &rows[rows.len() - last..],
            };
            let asked: Vec<_> = rows.iter().collect();
            let done = side_by_side(&asked, 4, async |(query, form)| {
                let expr = parse(query).expect("parse");
                let (asked, warned) = asked_of(query, window, name);
                let evaluated = parse(&asked).expect("parse");
                let (pushed, evaluated) = futures::join!(
                    engine.query_explained(&org, &expr, params),
                    off.query_explained(&org, &evaluated, params)
                );
                let at = format!("{name} {window}: {query}");
                // At one point, a side pinned at the end is read as the other,
                // where both are of one function.
                let form = &match *window {
                    "one point"
                        if query.contains("@ end()") && query.matches("rate(").count() != 1 =>
                    {
                        form.replace("two reads", "one read")
                    }
                    _ => form.to_string(),
                };
                let (pushed, evaluated) = match (pushed, evaluated) {
                    (Err(pushed), Err(evaluated)) => {
                        let same = pushed.to_string() == evaluated.to_string();
                        let told = format!("{at}: {pushed}, in process {evaluated}");
                        return (1, (!same).then_some(told));
                    }
                    (Ok(pushed), Ok(evaluated)) => (pushed, evaluated),
                    (pushed, evaluated) => {
                        let (pushed, evaluated) = (pushed.map(|_| ()), evaluated.map(|_| ()));
                        return (
                            0,
                            Some(format!("{at}: {pushed:?}, in process {evaluated:?}")),
                        );
                    }
                };
                let points = as_returned(&evaluated.0);
                let mut wrong = String::new();
                let given = as_returned(&pushed.0);
                if given != points {
                    let apart = given.iter().zip(&points).find(|(one, other)| one != other);
                    wrong += &format!("differs: {apart:?}; ");
                }
                let (told, want) = (pushed.1.base_messages(), evaluated.1.base_messages());
                // The one the evaluator gives is not told.
                let unwarned =
                    told.0.is_empty() && told.1.is_empty() && want.0.len() + want.1.len() == 1;
                if !(if warned { unwarned } else { told == want }) {
                    wrong += &format!("annotations {told:?}, in process {want:?}; ");
                }
                let declined = pushed.2.stages.iter();
                let declined = declined.filter(|stage| stage.sql.starts_with("declined"));
                let passed = query.contains("y_total") || query.contains("w_total");
                if passed && *window == "one point" && declined.count() > 0 {
                    wrong += "read in; ";
                }
                let sent = pushed
                    .2
                    .stages
                    .iter()
                    .filter(|stage| stage.name == "pushed_aggregate");
                let forms: Vec<String> = sent
                    .filter(|stage| stage.sql.contains(" AS matched"))
                    .map(|stage| p8b_form(&stage.sql))
                    .collect();
                // Beside a histogram met at a level: there, then raw.
                let met = query.contains("topk(1")
                    || query.contains("sum(rate(a_total") && name != "looked up";
                let twice = met
                    && query.contains("on () group_left ()")
                    && matches!(*window, "level" | "filled");
                if forms.len() != 1 + usize::from(twice) {
                    wrong += &format!("{} pushed; ", forms.len());
                }
                if !forms.is_empty() && forms.iter().any(|sent| sent != form) || forms.is_empty() {
                    wrong += &format!("sent {forms:?}, want {form}");
                }
                let kind = if points.is_empty() { 2 } else { 0 };
                (kind, (!wrong.is_empty()).then(|| format!("{at}: {wrong}")))
            })
            .await;
            for (kind, failure) in done {
                match kind {
                    0 => answers += 1,
                    1 => errors += 1,
                    _ => empty += 1,
                }
                failures.extend(failure);
            }
        }
    }
    built.finish().await;
    eprintln!("{test}: {} queries", rows.len());
    eprintln!("{test}: {answers} answers, {empty} empty, {errors} errors");
    assert!(failures.is_empty(), "{test}:\n{}", failures.join("\n"));
    (answers, empty, errors)
}

/// **T-P8b-1 (issue #989 step P8b): every way two results are combined
/// answers as the evaluator does**, bit for bit and in its order, or fails
/// with its error; and each query's statement has the form its labels call
/// for.
#[tokio::test(flavor = "multi_thread")]
async fn a_combination_of_two_results_answers_as_in_process() {
    skip_unless_live!();
    const COMPARISONS: [&str; 6] = ["==", "!=", ">", "<", ">=", "<="];
    let (plain, checked, added) = ("one read", "one read, checked", "one read, checked, added");
    let mut rows: Vec<(String, &str)> = Vec::new();
    let mut add = |form, query: String| rows.push((query, form));
    let (left, right) = ("rate(a_total[5m])", "rate(b_total[5m])");
    let (load, seen) = ("rate(load_total[5m])", "rate(seen_total[5m])");
    for op in ["+", "-", "*", "/"].into_iter().chain(COMPARISONS) {
        add(plain, format!("sum by (ns) ({left} {op} {right})"));
        add(
            plain,
            format!("sum by (pod) ({left} {op} on (pod) {right})"),
        );
        add(
            added,
            format!("sum by (node) ({load} {op} on (pod) group_left (node) {seen})"),
        );
        add(
            added,
            format!("sum by (node, ns) ({seen} {op} on (pod) group_right (node) {load})"),
        );
        if COMPARISONS.contains(&op) {
            add(plain, format!("sum by (ns) ({left} {op} bool {right})"));
            add(
                plain,
                format!("sum by (ns) ({left} {op} ignoring () {right})"),
            );
            add(
                plain,
                format!("sum by (__type__) (rate(typed_total[5m]) {op} rate(typed_too_total[5m]))"),
            );
            add(
                added,
                format!("sum by (node) ({load} {op} bool on (pod) group_left (node) {seen})"),
            );
        }
    }
    for agg in AGGREGATIONS {
        add(
            plain,
            aggregated(agg, "by (ns) ", &format!("{left} / {right}")),
        );
        let copied = format!("{load} * on (pod) group_left (node) {seen}");
        add(added, aggregated(agg, "by (node) ", &copied));
    }
    // The functions of step P7a whose answers are the evaluator's bits; its
    // other six are held to a distance, by that step's own tests.
    for func in [
        "max_over_time(M[5m])",
        "min_over_time(M[5m])",
        "sum_over_time(M[5m])",
        "count_over_time(M[5m])",
        "last_over_time(M[5m])",
        "present_over_time(M[5m])",
        "quantile_over_time(0.9, M[5m])",
        "changes(M[5m])",
        "resets(M[5m])",
        "idelta(M[5m])",
    ] {
        let of = |metric: &str| func.replace('M', metric);
        // Without the two readings at one time and the 0 beside −0, which
        // step P7a declares.
        let other = r#"b_total{pod!~"p5|z1"}"#;
        let (this, other) = (of("a_total"), of(other));
        add(plain, format!("sum by (ns) ({this} / {other})"));
        add("two reads", format!("sum by (ns) ({this} >= {right})"));
        let (many, one) = (of("load_total"), of("seen_total"));
        add(
            added,
            format!("max by (node) ({many} * on (pod) group_left (node) {one})"),
        );
    }
    for agg in AGGREGATIONS {
        add(
            plain,
            aggregated(agg, "by (ns) ", &format!("{left} / {right}")),
        );
        let copied = format!("{load} * on (pod) group_left (node) {seen}");
        add(added, aggregated(agg, "by (node) ", &copied));
    }
    for (form, query) in [
        // Q3 to Q5: matching and grouping.
        (plain, "sum(rate(a_total[5m]) / rate(b_total[5m]))"),
        (
            plain,
            "sum without (pod) (rate(a_total[5m]) / rate(b_total[5m]))",
        ),
        (
            plain,
            "sum by (__type__) (rate(typed_total[5m]) / rate(typed_too_total[5m]))",
        ),
        (
            plain,
            "sum by (__type__) (rate(typed_total[5m]) > bool rate(typed_too_total[5m]))",
        ),
        (
            plain,
            "sum by (pod) (rate(a_total[5m]) - ignoring (ns) rate(b_total[5m]))",
        ),
        (
            plain,
            "sum by (ns) (rate(a_total[5m]) - ignoring (ns) rate(b_total[5m]))",
        ),
        (
            checked,
            "sum by (ns) (rate(load_total[5m]) * on (pod) group_left rate(seen_total[5m]))",
        ),
        (
            added,
            "sum without (cpu) (rate(load_total[5m]) * on (pod) group_left (uid, node) rate(seen_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(load_total[5m]) * on (pod) group_left (gone) rate(seen_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(load_total[5m]) * on () rate(seen_total[5m]))",
        ),
        (
            plain,
            "sum by (ns) (rate(load_total[5m]) * on () group_left rate(seen_total{uid=\"5\"}[5m]))",
        ),
        (
            plain,
            "sum by (pod) (rate(a_total[5m]) + on (__name__, pod) rate(a_total[5m]))",
        ),
        // Q7: one selector twice, and a part of one metric over the whole.
        (plain, "sum by (ns) (rate(a_total[5m]) / rate(a_total[5m]))"),
        (
            plain,
            "sum by (ns) (rate(load_total{cpu=\"x\"}[5m]) / rate(load_total[5m]))",
        ),
        (
            plain,
            "sum by (ns, cpu) (rate(load_total{cpu=\"x\"}[5m]) / on (pod, cpu) rate(load_total[5m]))",
        ),
        (
            plain,
            "sum by (ns) (rate(load_total{cpu=\"x\"}[5m]) / ignoring (cpu, node) rate(load_total{cpu!=\"x\"}[5m]))",
        ),
        // Q1, Q6, Q8: two reads.
        (
            "two reads",
            "sum by (ns) (rate(load_total[5m]) / rate(load_total[15m]))",
        ),
        (
            "two reads",
            "sum by (ns) (rate(load_total[5m]) / rate(load_total[5m] offset 10m))",
        ),
        (
            "two reads, checked, added",
            "sum by (node) (rate(load_total[5m] offset 10m) * on (pod) group_left (node) rate(seen_total[5m]))",
        ),
        (
            "two reads",
            "sum by (ns) (irate(a_total[5m]) == rate(b_total[5m]))",
        ),
        (
            "two reads",
            "sum by (ns) (increase(a_total[5m]) / rate(b_total[5m]))",
        ),
        (
            plain,
            "sum by (ns) (irate(a_total[5m]) <= irate(b_total[5m]))",
        ),
        // Q6 with M4: each side's reading of the wrong step is its own.
        (
            "two reads, checked",
            "sum by (pod) (rate(late_total[5m]) / on (pod) rate(twice_total[5m] @ end()))",
        ),
        (
            "two reads, checked",
            "sum by (pod) (rate(late_total[5m]) / on (pod) rate(twice_total[5m] offset 5m))",
        ),
        // M2 to M9.
        (
            added,
            "sum by (node) (rate(load_total[5m]) * on (pod) group_left (node) rate(twice_total[5m]))",
        ),
        (
            checked,
            "sum by (ns) (rate(load_total[5m]) > on (pod) group_left rate(twice_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(late_total[5m]) / on (pod) group_left rate(twice_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(late_total[5m]) / on (pod) rate(twice_total[5m]))",
        ),
        (
            checked,
            "sum by (ns) (rate(load_total[5m]) * on (pod) group_left rate(off_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(late_total[5m]) - on (pod) rate(off_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(load_total[5m]) / on (pod) rate(seen_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(turn_total[5m]) / on (pod) rate(seen_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(same_total[5m]) > on (pod) rate(late_total[5m]))",
        ),
        (
            added,
            "sum by (node) (rate(turn_total[5m]) * on (pod) group_left (node) rate(seen_total[5m]))",
        ),
        (
            added,
            "sum by (node) (rate(same_total[5m]) * on (pod) group_left (node) rate(seen_total[5m]))",
        ),
        (
            added,
            "sum by (pod) (rate(turn_total[5m]) > on (pod) group_left (node) rate(seen_total[5m]))",
        ),
        // Two ranges a level rounds alike; and beside a histogram of another
        // selector, for which the request is read raw.
        (
            "two reads",
            "sum by (ns) (rate(a_total[4m30s]) / rate(b_total[5m]))",
        ),
        (
            "two reads",
            "sum by (ns) (rate(a_total[4m30s]) / rate(b_total[5m])) + on () group_left () topk(1, max_over_time(h_total[5m]))",
        ),
        // R14, R15: a histogram met, and one in a series that matches nothing.
        (plain, "sum by (ns) (rate(h_total[5m]) + rate(b_total[5m]))"),
        (plain, "sum by (ns) (rate(g_total[5m]) + rate(b_total[5m]))"),
        (
            "two reads",
            "sum by (ns) (rate(h_total[5m]) + irate(b_total[5m]))",
        ),
        (
            "two reads",
            "sum by (ns) (rate(b_total[5m]) + irate(g_total[5m]))",
        ),
        (
            "two reads",
            "sum by (ns) (rate(b_total[5m]) + irate(h_total[5m]))",
        ),
        // R15 beside another read at a level, which counts every selector's
        // histograms; and a wrong match told only once the request is raw.
        (
            "two reads",
            "sum by (ns) (increase(g_total[5m]) + rate(b_total[5m])) + on () group_left () sum(rate(a_total[5m]))",
        ),
        (
            checked,
            "sum by (pod) (rate(late_total[5m]) / on (pod) rate(twice_total[5m])) + on () group_left () topk(1, max_over_time(h_total[5m]))",
        ),
        // R15, floats and histograms in the one that matches nothing, alone
        // and where the request is raw for another selector's.
        (plain, "sum by (ns) (rate(x_total[5m]) + rate(b_total[5m]))"),
        (
            plain,
            "sum by (ns) (rate(x_total[5m]) + rate(b_total[5m])) + on () group_left () topk(1, max_over_time(h_total[5m]))",
        ),
        (
            "two reads",
            "sum by (ns) (max_over_time(x_total[5m]) + rate(b_total[5m]))",
        ),
        // R14: a histogram the request's one point does not reach.
        (plain, "sum by (ns) (rate(y_total[5m]) + rate(b_total[5m]))"),
        // R15 where a match can be wrong: every series is read, so it is met.
        (
            "two reads, checked",
            "sum by (pod) (increase(g_total[5m]) / on (pod) rate(seen_total[5m]))",
        ),
    ] {
        add(form, query.to_string());
    }
    // R15: a histogram in a series that matches nothing is not met. The
    // evaluator meets it, and then reads the query raw; its answer at a level
    // is the one without that series.
    // Beside another read at a level it is counted where the cache lists it.
    let unmet = |query: &str, window: &str, name: &str| match window {
        "level" | "filled" if name == "looked up" && query.contains("sum(rate(a_total") => {
            query.replace("(g_total[5m])", "(g_total{ns=\"n0\"}[5m])")
        }
        "level" | "filled" => query.replace("rate(g_total[5m])", "rate(g_total{ns=\"n0\"}[5m])"),
        _ => query.to_string(),
    };
    // Raw, or turned raw, the answer is the evaluator's and its warning or
    // information about the series that holds both is not: no reading of it is read. At a level,
    // the answer without it.
    let mixed = |query: &str, window: &str| {
        let raw = !matches!(window, "level" | "filled") || query.contains("topk(1");
        (query.contains("x_total"), raw)
    };
    let asked_of = |query: &str, window: &str, name: &str| {
        let asked = unmet(query, window, name);
        match mixed(query, window) {
            (true, false) => (asked.replace("x_total[", "x_total{ns=\"n0\"}["), false),
            (mixed, _) => (asked, mixed),
        }
    };
    let (answers, _, errors) = p8b_compared("T-P8b-1", DB_P8B.name(), &rows, asked_of).await;
    assert!(
        answers > 300 && errors > 30,
        "{answers} answers, {errors} errors"
    );
}

/// **T-P8b2-1 (issue #989 step P8b2): a plain metric on either side of a
/// pair, and numbers on a side and on the result, answer as the evaluator
/// does**, bit for bit and in its order, or fail with its error; and each
/// query's statement has the form its labels and its reads call for.
#[tokio::test(flavor = "multi_thread")]
async fn a_combination_with_a_plain_metric_answers_as_in_process() {
    skip_unless_live!();
    const COMPARISONS: [&str; 6] = ["==", "!=", ">", "<", ">=", "<="];
    let (plain, checked, added) = ("one read", "one read, checked", "one read, checked, added");
    let two = "two reads";
    let mut rows: Vec<(String, &str)> = Vec::new();
    let mut add = |form, query: String| rows.push((query, form));
    for op in ["+", "-", "*", "/"].into_iter().chain(COMPARISONS) {
        for query in [
            format!("sum by (ns) (a_total {op} b_total)"),
            format!("sum by (pod) (a_total {op} on (pod) b_total)"),
        ] {
            add(plain, query);
        }
        for query in [
            format!("sum by (ns) (rate(a_total[5m]) {op} b_total)"),
            format!("sum by (ns) (a_total {op} rate(b_total[10m]))"),
        ] {
            add(two, query);
        }
        for query in [
            format!("sum by (node) (load_total {op} on (pod) group_left (node) seen_total)"),
            format!("sum by (node, ns) (seen_total {op} on (pod) group_right (node) load_total)"),
        ] {
            add(added, query);
        }
        if COMPARISONS.contains(&op) {
            for query in [
                format!("sum by (ns) (a_total {op} bool b_total)"),
                format!("sum by (ns) (a_total {op} bool 2 * b_total)"),
            ] {
                add(plain, query);
            }
        }
    }
    for agg in AGGREGATIONS {
        for (form, clause, over) in [
            (plain, "by (ns) ", "a_total / b_total"),
            (two, "by (ns) ", "irate(a_total[5m]) - b_total"),
            (
                added,
                "by (node) ",
                "load_total * on (pod) group_left (node) seen_total",
            ),
        ] {
            add(form, aggregated(agg, clause, over));
        }
    }
    for (form, query) in [
        // A3: times apart, a side pinned in a range, and both.
        (two, "sum by (ns) (a_total offset 7s / b_total)"),
        (two, "sum by (ns) (a_total / b_total offset 10m)"),
        (two, "sum by (ns) (a_total offset 10m / b_total offset 7s)"),
        (two, "sum by (ns) (a_total @ end() / b_total)"),
        (two, "sum by (ns) (a_total / b_total @ end())"),
        (plain, "sum by (ns) (a_total @ end() / b_total @ end())"),
        (
            two,
            "sum by (ns) (rate(a_total[5m] @ end()) / (b_total @ end()))",
        ),
        // A2: a function of the database's own, which reads its own column of
        // a level.
        (two, "sum by (ns) (max_over_time(a_total[5m]) / b_total)"),
        // A4, A5: one metric.
        (plain, "sum by (ns) (a_total / a_total)"),
        (plain, r#"sum by (ns) (load_total{cpu="x"} / load_total)"#),
        (
            plain,
            r#"sum by (ns) (load_total{cpu="x"} / ignoring (cpu, node) load_total{cpu!="x"})"#,
        ),
        (two, "sum by (ns) (rate(a_total[5m]) / a_total)"),
        // A6: the name in a match; the type and the unit.
        (plain, "sum by (pod) (a_total + on (__name__, pod) a_total)"),
        (
            plain,
            "sum by (pod) (100 * a_total + on (__name__, pod) a_total)",
        ),
        (plain, "sum by (__type__) (typed_total / typed_too_total)"),
        (plain, "sum by (__type__) (typed_total >= typed_too_total)"),
        (
            plain,
            "sum by (__type__) (typed_total * 2 >= typed_too_total)",
        ),
        (
            plain,
            "sum by (__type__) ((typed_total >= typed_too_total) * 2)",
        ),
        (plain, "sum without (pod) (a_total / b_total)"),
        (plain, "sum(a_total / b_total)"),
        // Matching and grouping.
        (
            checked,
            "sum by (ns) (load_total * on (pod) group_left seen_total)",
        ),
        (
            added,
            "sum without (cpu) (load_total * on (pod) group_left (uid, node) seen_total)",
        ),
        (checked, "sum by (pod) (load_total * on () seen_total)"),
        (
            plain,
            r#"sum by (ns) (load_total * on () group_left seen_total{uid="5"})"#,
        ),
        // C5: replaced after a stale marker, never two at a step.
        (
            checked,
            "sum by (pod) (load_total * on (pod) group_left swap_total)",
        ),
        (
            checked,
            "sum by (pod) (same_total{node=\"x\"} / on (pod) swap_total)",
        ),
        // C6: a wrong match, for as long as both readings stand: at the one
        // point, but not a minute later, when the old one is five minutes old.
        (
            checked,
            "sum by (pod) (load_total * on (pod) group_left moved_total)",
        ),
        (
            checked,
            "sum by (pod) (load_total offset -1m * on (pod) group_left moved_total offset -1m)",
        ),
        (checked, "sum by (pod) (late_total / on (pod) twice_total)"),
        (
            checked,
            "sum by (ns) (load_total > on (pod) group_left twice_total)",
        ),
        (checked, "sum by (pod) (turn_total / on (pod) seen_total)"),
        (checked, "sum by (pod) (same_total > on (pod) late_total)"),
        (checked, "sum by (pod) (late_total - on (pod) off_total)"),
        (
            added,
            "sum by (pod) (turn_total > on (pod) group_left (node) seen_total)",
        ),
        (
            added,
            "sum by (node) (same_total * on (pod) group_left (node) seen_total)",
        ),
        (
            "two reads, checked",
            "sum by (pod) (late_total / on (pod) rate(twice_total[5m]))",
        ),
        (
            "two reads, checked",
            "sum by (pod) (rate(late_total[5m]) / on (pod) twice_total)",
        ),
        (
            "two reads, checked",
            "sum by (pod) (late_total / on (pod) (twice_total @ end()))",
        ),
        // D1 to D8: a native histogram that matches, and one that does not.
        (plain, "sum by (ns) (h_total + b_total)"),
        (plain, "sum by (ns) (b_total - h_total)"),
        (plain, "sum by (ns) (g_total + b_total)"),
        (two, "sum by (ns) (b_total + h_total @ end())"),
        (two, "sum by (ns) (rate(h_total[5m]) + b_total)"),
        (two, "sum by (ns) (rate(b_total[5m]) + h_total)"),
        (two, "sum by (ns) (rate(h_total[5m]) + h_total)"),
        (two, "sum by (ns) (irate(h_total[5m]) + b_total)"),
        (two, "sum by (ns) (rate(b_total[5m]) + h_total offset 7s)"),
        (two, "sum by (ns) (rate(b_total[5m]) + g_total offset 7s)"),
        (plain, "sum by (ns) (x_total + b_total)"),
        (plain, "sum by (ns) ((g_total > 0) / b_total)"),
        (plain, "sum by (ns) (y_total + b_total)"),
        (plain, "sum by (ns) (w_total + b_total)"),
        (checked, "sum by (pod) (h_total * on () b_total)"),
        // D4: in a third selector alone.
        (
            plain,
            "sum by (ns) (a_total / b_total) + on () group_left () topk(1, max_over_time(h_total[5m]))",
        ),
        (
            two,
            "sum by (ns) (rate(a_total[4m]) / b_total) + on () group_left () topk(1, max_over_time(h_total[5m]))",
        ),
        // N1 to N7: numbers.
        (plain, "sum by (ns) (100 * a_total / b_total)"),
        (plain, "sum by (ns) (a_total / (b_total * 1024))"),
        (plain, "sum by (ns) (-a_total / b_total)"),
        // `z6`: 0 beside -0, and the other way round.
        (plain, "count by (ns) (a_total == -1 * b_total)"),
        (plain, "sum by (ns) (a_total / b_total * 100)"),
        (plain, "sum by (ns) (1 - a_total / b_total)"),
        (plain, "count by (ns) (a_total / b_total > 0.9)"),
        (plain, "count by (ns) (0.9 < a_total / b_total)"),
        (plain, "sum by (ns) (a_total / b_total > bool 0.9)"),
        (plain, "sum by (ns) (a_total / (b_total > 0))"),
        (plain, "sum by (ns) (a_total / (b_total != 0))"),
        (plain, "sum by (ns) ((a_total > bool 1) * b_total)"),
        (plain, "sum by (ns) ((a_total > 300) - (b_total < 900))"),
        (plain, "avg by (ns) (100 * a_total / (b_total > 0) > 90)"),
        (plain, "sum by (ns) ((a_total * 2) / a_total)"),
        (plain, "sum by (ns) ((a_total > 300) / a_total)"),
        (plain, "sum by (ns) ((a_total > b_total) / 3)"),
        (plain, "sum by (ns) ((a_total > b_total) > 300)"),
        (
            plain,
            "sum by (ns) (rate(a_total[5m]) / rate(b_total[5m]) * 100)",
        ),
        (
            plain,
            "sum by (ns) (100 * rate(a_total[5m]) / (rate(b_total[5m]) > 0))",
        ),
        (two, "sum by (ns) (rate(a_total[5m]) / b_total * 100 > 1)"),
        (
            two,
            "sum by (ns) (8 * rate(a_total[5m]) - (b_total > 300) / 2)",
        ),
        (
            added,
            "sum by (node) (2 * load_total * on (pod) group_left (node) seen_total / 7)",
        ),
        (
            added,
            "sum by (node) (load_total * on (pod) group_left (node) (seen_total > 300) > 90)",
        ),
        (
            added,
            "sum by (node) ((seen_total > 300) * on (pod) group_right (node) load_total)",
        ),
        // An error, or a histogram, under a number.
        (
            checked,
            "sum by (pod) (late_total / on (pod) twice_total * 100)",
        ),
        (
            checked,
            "sum by (pod) (late_total / on (pod) twice_total > 90)",
        ),
        (
            checked,
            "sum by (pod) (late_total / on (pod) twice_total > bool 1e300)",
        ),
        (
            checked,
            "sum by (pod) (late_total / on (pod) (twice_total > 1e300))",
        ),
        (
            checked,
            "sum by (pod) ((late_total > 1e300) / on (pod) twice_total)",
        ),
        (
            checked,
            "sum by (ns) (load_total * on (pod) group_left twice_total * 100 > 90)",
        ),
        (plain, "sum by (ns) (h_total * 2 + b_total)"),
        (plain, "sum by (ns) (h_total + b_total > 1e300)"),
        (plain, "stddev by (ns) (h_total + b_total)"),
        (two, "stddev by (ns) (rate(b_total[5m]) + h_total)"),
        // Unlike over `h_total` alone, none counts it or passes it over.
        (plain, "count by (ns) (h_total * b_total)"),
        (plain, "min by (ns) (h_total * 2 + b_total)"),
        (plain, "max by (ns) (h_total != b_total)"),
    ] {
        add(form, query.to_string());
    }
    // A histogram in a series that matches nothing is not met, where the
    // evaluator reads the metric raw for it: it is asked for the one that
    // matches.
    // Read raw it is asked all, and says of the histogram that `> 0` left it out.
    let asked_of = |query: &str, window: &str, _: &str| {
        if query.contains("(g_total > 0)") && !matches!(window, "level" | "filled") {
            return (query.to_string(), true);
        }
        let matching = ["g_total", "x_total"]
            .iter()
            .fold(query.to_string(), |asked, name| {
                asked.replace(name, &format!(r#"{name}{{ns="n0"}}"#))
            });
        (matching, false)
    };
    let (answers, _, errors) = p8b_compared("T-P8b2-1", DB_P8B2.name(), &rows, asked_of).await;
    assert!(
        answers > 500 && errors > 30,
        "{answers} answers, {errors} errors"
    );
}

// ------------------------------------------------- issue #989, step P6b

/// **T-P6b-1 (issue #989 step P6b): the members `topk`, `bottomk` and
/// `limitk` keep are the evaluator's**, their bits, their labels, their order
/// at one point and their annotations, over a plain metric, a range function
/// and a pair; ties, NaN, infinities, a pod replaced, a wrong match and native
/// histograms among them, for two tenants, the series listed and looked up.
/// Each query's statement keeps members itself.
#[tokio::test(flavor = "multi_thread")]
async fn t_p6b_1_the_members_kept_are_the_evaluators() {
    skip_unless_live!();
    let end = p_end();
    let db = DB_P6B.name();
    let team = tenant("team-b");
    let built = build(
        db,
        DEFAULTS,
        &p8b_land(db, end),
        end - 5 * HOUR,
        end,
        std::slice::from_ref(&team),
    )
    .await;
    // `limitk` is an experimental function.
    let config = || {
        let mut config = engine_config(db);
        config.experimental_functions = true;
        config
    };
    let engine = async |labels: Arc<LabelCache>| {
        MetricsEngine::new(built.client().await, labels, config())
            .with_rollup_levels(Arc::clone(&built.slot))
    };
    let unread = Arc::new(LabelCache::new(built.client().await, cache_config(db)));
    let on = engine(Arc::clone(&built.cache)).await;
    let off = engine(Arc::clone(&built.cache)).await.without_push();
    let looks_up = engine(unread).await;
    let mid = end - 2 * HOUR;
    let level = (end - 3 * HOUR - 30 * MIN, end - 20 * MIN);
    let windows = [
        ("raw", range(mid - 12 * MIN, mid + 12 * MIN, SCRAPE)),
        ("raw, before", range(mid - HOUR, mid - 40 * MIN, SCRAPE)),
        ("one point", range(mid + 4 * MIN, mid + 4 * MIN, 0)),
        ("level", range(level.0, level.1, MIN)),
        ("filled", range(level.0 + 30_000, level.1 - 30_000, 30_000)),
    ];
    let (left, right) = ("rate(a_total[5m])", "rate(b_total[5m])");
    let (load, seen) = ("rate(load_total[5m])", "rate(seen_total[5m])");
    // What is kept from: how many of a step's members are ties, NaN or
    // infinite is the corpus' (`P8B_VALUES`).
    let over = [
        left.to_string(),
        format!("{left} * 0"),
        format!("{left} > 0"),
        format!("-{left}"),
        "irate(b_total[5m])".to_string(),
        "increase(b_total[5m])".to_string(),
        "rate({__name__=~\"a_total|b_total\"}[5m])".to_string(),
        "rate(a_total[5m] @ end())".to_string(),
        "rate(a_total[5m] offset 10m)".to_string(),
        format!("{left} / {right}"),
        format!("{left} - {left}"),
        format!("{left} > {right}"),
        format!("{left} > bool {right}"),
        format!("{left} / on (pod) {right}"),
        format!("{left} - ignoring (ns) {right}"),
        "rate(typed_total[5m]) + rate(typed_too_total[5m])".to_string(),
        "rate(typed_total[5m]) >= rate(typed_too_total[5m])".to_string(),
        format!("{load} * on (pod) group_left {seen}"),
        format!("{load} * on (pod) group_left (node) {seen}"),
        format!("{seen} < on (pod) group_right (node) {load}"),
        // Every member a tie, its "one" side's series another by pod.
        format!("{load} > bool on (pod) group_left (node) {seen}"),
        format!("{load} * on (pod) group_left (uid, node) {seen}"),
        format!("{load} / rate(load_total[5m] offset 10m)"),
        // A wrong match, and one series after the other.
        "rate(late_total[5m]) / on (pod) rate(twice_total[5m])".to_string(),
        "rate(turn_total[5m]) / on (pod) rate(seen_total[5m])".to_string(),
        "rate(turn_total[5m]) * on (pod) group_left (node) rate(seen_total[5m])".to_string(),
        // Native histograms.
        "rate(h_total[5m])".to_string(),
        "rate(x_total[5m])".to_string(),
        "rate(h_total[5m]) + rate(b_total[5m])".to_string(),
        // A plain metric.
        "b_total".to_string(),
        "a_total * 0".to_string(),
        "a_total / 7 > 3".to_string(),
        "a_total > bool 0".to_string(),
        "b_total offset 7s".to_string(),
        "{__name__=~\"a_total|b_total\"}".to_string(),
        // Two metrics, found by the label index.
        "{cpu=\"x\"}".to_string(),
        "rate({cpu=\"x\"}[5m])".to_string(),
        "swap_total".to_string(),
        "h_total".to_string(),
        "x_total".to_string(),
        "h_total * 2".to_string(),
        "a_total / b_total".to_string(),
        "a_total > b_total".to_string(),
        "rate(a_total[5m]) / b_total".to_string(),
        // Whose name a result has.
        "a_total > on (pod) b_total".to_string(),
        "a_total > on (pod, __name__) a_total / 2".to_string(),
        "a_total >= ignoring (ns) b_total".to_string(),
        "load_total > on (pod) group_left (node) seen_total".to_string(),
        "load_total * on (pod) group_left (__name__) seen_total".to_string(),
        "seen_total < on (pod) group_right (__name__, node) load_total".to_string(),
        "load_total * on (pod) group_left (node) seen_total".to_string(),
        "load_total * on (pod) group_left (node) twice_total".to_string(),
        "last_over_time(b_total[5m])".to_string(),
    ];
    let mut queries = Vec::new();
    for under in &over {
        for pick in ["topk", "bottomk"] {
            for (clause, keep) in [
                ("", 1),
                ("", 4),
                ("by (ns) ", 2),
                ("without (pod) ", 1),
                ("", 1000),
            ] {
                queries.push(format!("{pick} {clause}({keep}, {under})"));
            }
        }
        for (clause, keep) in [("", 3), ("by (ns) ", 2)] {
            queries.push(format!("limitk {clause}({keep}, {under})"));
        }
    }
    for query in [
        // What is around it reads the kept members in the evaluator's order.
        "stddev(topk(5, rate(b_total[5m]) / 7))",
        "stddev(bottomk(5, rate(a_total[5m]) / rate(b_total[5m])))",
        "sum(topk(5, rate(a_total[5m]) / rate(b_total[5m])))",
        "sort(topk(3, rate(b_total[5m])))",
        "topk(3, rate(b_total[5m])) / 8",
        "topk(2, rate(a_total[5m])) or topk(2, rate(b_total[5m]))",
        "a_total and topk(2, rate(a_total[5m] @ end()))",
        "label_replace(topk(2, rate(a_total[5m])), \"was\", \"$1\", \"__name__\", \"(.*)\")",
        "label_replace(topk(2, rate(a_total[5m]) > rate(b_total[5m])), \"was\", \"$1\", \"__name__\", \"(.*)\")",
        "topk(2 * 1.5, rate(b_total[5m]))",
        "sum(topk(5, b_total / 7))",
        "stddev(limitk(5, b_total / 7))",
        "topk by (__name__) (2, {__name__=~\"a_total|b_total\"})",
        "limitk by (__name__, ns) (1, {__name__=~\"a_total|b_total\"})",
        "label_replace(limitk(2, b_total), \"was\", \"$1\", \"__name__\", \"(.*)\")",
    ] {
        queries.push(query.to_string());
    }
    let mut failures = Vec::new();
    let (mut answers, mut errors, mut empty) = (0, 0, 0);
    for (org, name, engine) in [
        (no_tenant(), "listed", &on),
        (no_tenant(), "looked up", &looks_up),
        (team, "team-b", &on),
    ] {
        for (window, params) in &windows {
            let done = side_by_side(&queries, 4, async |query| {
                let expr = parse(query).expect("parse");
                let (kept, evaluated) = futures::join!(
                    engine.query_explained(&org, &expr, params),
                    off.query_explained(&org, &expr, params)
                );
                let at = format!("{name} {window}: {query}");
                match (kept, evaluated) {
                    (Err(kept), Err(evaluated)) => {
                        let same = kept.to_string() == evaluated.to_string();
                        (
                            1,
                            (!same).then(|| format!("{at}: {kept}, in process {evaluated}")),
                        )
                    }
                    (Ok(kept), Ok(evaluated)) => {
                        let mut wrong = String::new();
                        // No answer writes a NaN's sign.
                        let told = |answer| -> Vec<String> {
                            let lines = as_returned(answer).into_iter();
                            lines
                                .map(|line| line.replace("fff8000000000000", "7ff8000000000000"))
                                .collect()
                        };
                        let (given, want) = (told(&kept.0), told(&evaluated.0));
                        if given != want {
                            let apart = given.iter().zip(&want).find(|(one, other)| one != other);
                            wrong +=
                                &format!("{} series for {}, {apart:?}; ", given.len(), want.len());
                        }
                        let (told, notes) = (kept.1.base_messages(), evaluated.1.base_messages());
                        if told != notes {
                            wrong += &format!("annotations {told:?}, in process {notes:?}; ");
                        }
                        let picks = kept.2.stages.iter();
                        let picks = picks
                            .filter(|stage| stage.sql.contains(" AS kept,"))
                            .count();
                        let asked = ["topk", "bottomk", "limitk"];
                        if picks < asked.map(|word| query.matches(word).count()).iter().sum() {
                            wrong += &format!("{picks} statements keep members; ");
                        }
                        let kind = if want.is_empty() { 2 } else { 0 };
                        (kind, (!wrong.is_empty()).then(|| format!("{at}: {wrong}")))
                    }
                    (kept, evaluated) => {
                        let (kept, evaluated) = (kept.map(|_| ()), evaluated.map(|_| ()));
                        (0, Some(format!("{at}: {kept:?}, in process {evaluated:?}")))
                    }
                }
            })
            .await;
            for (kind, failure) in done {
                match kind {
                    0 => answers += 1,
                    1 => errors += 1,
                    _ => empty += 1,
                }
                failures.extend(failure);
            }
        }
    }
    // A function whose last digits differ in the database: the choice is among
    // the values it has there, which `sum without ()` gives one by one. No two
    // are equal: that one gives equal ones in another order.
    let mut among = 0;
    for call in [
        "avg_over_time(a_total{ns!~\"z.*\"}[5m])",
        "stddev_over_time(a_total{ns!~\"z.*\"}[5m])",
        "stdvar_over_time(a_total{ns!~\"z.*\"}[5m])",
        "delta(a_total{ns!~\"z.*\"}[5m])",
        "deriv(a_total{ns!~\"z.*\"}[5m])",
        "predict_linear(a_total{ns!~\"z.*\"}[5m], 60)",
    ] {
        for (pick, (window, params)) in ["topk", "bottomk"]
            .into_iter()
            .flat_map(|pick| windows.iter().take(3).map(move |window| (pick, window)))
        {
            let answer = async |query: String| {
                let expr = parse(&query).expect("parse");
                let answer = on.query_explained(&no_tenant(), &expr, params).await;
                let (answer, _, trace) = answer.expect("answer");
                let keeps = |sql: &str| sql.contains(" AS kept,");
                let picks = trace
                    .stages
                    .iter()
                    .filter(|stage| keeps(&stage.sql))
                    .count();
                (as_returned(&answer), picks)
            };
            let (kept, picks) = answer(format!("{pick}(2, {call})")).await;
            let (chosen, none) = answer(format!("{pick}(2, sum without () ({call}))")).await;
            among += kept.len();
            if kept != chosen || (picks, none) != (1, 0) {
                failures.push(format!(
                    "{window}: {pick}(2, {call}): {kept:?} for {chosen:?}"
                ));
            }
        }
    }
    assert!(among > 60, "{among} series");
    // A unit for each run of equal values of a kept series, as answered. The
    // second's steps are closer than its samples: a request that is refused for
    // its runs is answered today, though a member is left out at every step.
    let (_, wide) = &windows[0];
    let close = range(mid - 12 * MIN, mid + 12 * MIN, SCRAPE / 3);
    let mut charged = Vec::new();
    for (query, params, answered_today) in [
        ("topk by (ns) (1, rate(a_total[5m]))", wide, false),
        (
            "topk(6, count_over_time(a_total{ns!~\"z.*\"}[20s]))",
            &close,
            true,
        ),
    ] {
        let expr = parse(query).expect("parse");
        let every = parse(&query.replace("topk(6, ", "topk(1000, ")).expect("parse");
        let of = async |expr| {
            let answer = off.query(&no_tenant(), expr, params).await;
            let QueryResult::Matrix(series) = answer.expect("answer").0 else {
                panic!("a matrix")
            };
            let next = |one: &(i64, f64), two: &(i64, f64)| {
                one.0 + params.step_ms == two.0 && one.1.to_bits() == two.1.to_bits()
            };
            let runs = |points: &[(i64, f64)]| points.chunk_by(next).count() as u64;
            let points: usize = series.iter().map(|kept| kept.points.len()).sum();
            (
                series.iter().map(|kept| runs(&kept.points)).sum::<u64>(),
                points,
            )
        };
        let ((units, kept), (_, members)) = (of(&expr).await, of(&every).await);
        assert_eq!(
            kept < members,
            answered_today,
            "{query}: {kept} of {members}"
        );
        charged.push(units);
        let limited = |limit| {
            let mut config = engine_config(db);
            config.max_samples = limit;
            config
        };
        for (limit, answered) in [(units, true), (units - 1, false)] {
            let labels = Arc::clone(&built.cache);
            let engine = MetricsEngine::new(built.client().await, labels, limited(limit));
            let got = engine.query(&no_tenant(), &expr, params).await;
            if got.is_ok() != answered {
                failures.push(format!(
                    "{query}, a limit of {limit}: {:?}",
                    got.map(|_| ())
                ));
            }
        }
        let labels = Arc::clone(&built.cache);
        let today = MetricsEngine::new(built.client().await, labels, limited(units - 1));
        let got = today
            .without_push()
            .query(&no_tenant(), &expr, params)
            .await;
        if got.is_ok() != answered_today {
            failures.push(format!("{query}, today: {:?}", got.map(|_| ())));
        }
    }
    built.finish().await;
    eprintln!("T-P6b-1: {answers} answers, {empty} empty, {errors} errors, {charged:?} units");
    assert!(
        failures.is_empty(),
        "T-P6b-1: {}\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(
        answers > 3000 && errors > 100,
        "{answers} answers, {errors} errors"
    );
}

// ------------------------------------------------- issue #1125, step P8c

#[path = "promql_expressions/mod.rs"]
mod promql_expressions;

static DB_P8C_10: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8c_10");

/// The end of the last whole hour, which is over by a minute and more.
fn last_hour() -> i64 {
    (now_ms() - MIN).div_euclid(HOUR) * HOUR
}

/// One metric by hand: its name, its series' ID and labels, and the samples,
/// each so many ms before the corpus' end.
type ByHand = (&'static str, u32, &'static str, &'static [(i64, f64)]);

/// The statements that land `series`, registered in each of the hours before
/// `end`.
fn by_hand(db: &str, end: i64, series: &[ByHand]) -> Vec<String> {
    let received = "toInt64(toUnixTimestamp64Milli(now64(3)))";
    let mut land = Vec::new();
    for (metric, id, labels, samples) in series {
        let id = format!(
            "bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64('{metric}'), 32)), 96), toUInt128({id}))"
        );
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '', {received}, 2, '{metric}', {id}, toInt64({end}) - toInt64(h.number + 1) * {HOUR} + 1000, '{labels}', 0 \
             FROM numbers(2) AS h"
        ));
        for (before, value) in *samples {
            land.push(format!(
                "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 SELECT '', {received}, 0, '{metric}', {id}, {}, {value:?}",
                end - before
            ));
        }
    }
    land
}

/// The values of an answer, each series' from its first step to its last.
fn values_of(answer: &QueryResult) -> Vec<f64> {
    match answer {
        QueryResult::Vector(samples) => samples.iter().map(|sample| sample.value).collect(),
        QueryResult::Matrix(series) => series
            .iter()
            .flat_map(|series| series.points.iter().map(|(_, value)| *value))
            .collect(),
        other => panic!("unexpected result shape: {other:?}"),
    }
}

/// **T-P8c-10 (issue #1125): a sample stored twice is counted once**, and of
/// two at one time both are kept, as the evaluator has them: the rates
/// ClickHouse works out, over metrics of which one sample in seven is stored a
/// second time and one in thirteen again with another value. And by hand: of 2
/// at 0 s and 8 at 15 s, stored twice, the rate of the last two samples is 6
/// over 15 s; were the copy kept, they would have one time and no rate.
#[tokio::test(flavor = "multi_thread")]
async fn a_sample_stored_twice_is_counted_once() {
    skip_unless_live!();
    let end = last_hour();
    let db = DB_P8C_10.name();
    let mut land = promql_expressions::land(db, end);
    land.extend(by_hand(
        db,
        end,
        &[(
            "ii",
            1,
            r#"{"pod":"p"}"#,
            &[(MIN + SCRAPE, 2.), (MIN, 8.), (MIN, 8.)],
        )],
    ));
    let start = end - promql_expressions::SPAN;
    let team = tenant(promql_expressions::TENANTS[1]);
    let built = build(db, DEFAULTS, &land, start, end, std::slice::from_ref(&team)).await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    let mut failures = Vec::new();
    for org in [no_tenant(), team] {
        for query in promql_expressions::STORED_TWICE {
            let params = range(end - HOUR, end - 1000, SCRAPE);
            let (pushed, evaluated) = futures::join!(
                ask(&on, &org, query, &params),
                ask(&off, &org, query, &params)
            );
            let (pushed_points, points) =
                (as_returned(&pushed.result), as_returned(&evaluated.result));
            if pushed.pushed().len() != 1 || points.is_empty() || pushed_points != points {
                failures.push(format!(
                    "{query}: {} pushed; {pushed_points:?}, in process {points:?}",
                    pushed.pushed().len()
                ));
            }
        }
    }
    let at = range(end - MIN, end - MIN, 0);
    let by_hand = ask(&on, &no_tenant(), "sum(irate(ii[5m]))", &at).await;
    if by_hand.pushed().len() != 1 || values_of(&by_hand.result) != [0.4] {
        failures.push(format!("by hand: {:?}", by_hand.result));
    }
    built.finish().await;
    assert!(failures.is_empty(), "T-P8c-10:\n{}", failures.join("\n"));
}
static DB_P8C: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8c");

static DB_P8C_8: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_p8c_8");

/// Whether `pushed` is `evaluated` but for the last digits of its values: the
/// same series at the same times, each value within 2e-16 of itself.
fn same_but_for_last_digits(pushed: &Answer, evaluated: &Answer) -> bool {
    let (pushed, evaluated) = (pushed.points(), evaluated.points());
    pushed.len() == evaluated.len()
        && pushed.iter().zip(&evaluated).all(|(one, other)| {
            let (value, want) = (*one.1, *other.1);
            one.0 == other.0
                && (value == want
                    || value.is_nan() && want.is_nan()
                    || (value - want).abs() <= 2e-16 * want.abs().max(value.abs()))
        })
}

/// What is wrong with `pushed`, against the evaluator's answer to the same
/// `query`; `None` where nothing is.
fn unlike_the_evaluator(query: &str, pushed: &Answer, evaluated: &Answer) -> Option<String> {
    let (points, want) = (as_returned(&pushed.result), as_returned(&evaluated.result));
    let (told, want_told) = (
        pushed.annotations.base_messages(),
        evaluated.annotations.base_messages(),
    );
    let same = match query {
        // The unit the query puts on the answer stays, where the evaluator
        // drops it.
        promql_expressions::KEPT_UNIT => {
            let unit = r#"("__unit__", "s")"#;
            let bare: Vec<String> = points
                .iter()
                .map(|series| series.replace(unit, ""))
                .collect();
            points.iter().all(|series| series.contains(unit)) && bare == want
        }
        promql_expressions::LAST_DIGIT => same_but_for_last_digits(pushed, evaluated),
        _ => points == want,
    };
    let told_alike = match query {
        promql_expressions::UNTOLD => told.0.is_empty() && told.1.is_empty(),
        _ => told == want_told,
    };
    let apart = points.iter().zip(&want).find(|(one, other)| one != other);
    (!same || !told_alike).then(|| {
        format!(
            "{} series, {} in process, the first apart {apart:?}; told {told:?}, in process {want_told:?}",
            points.len(),
            want.len()
        )
    })
}

/// **T-P8c-1 (issue #1125): a function of a value, three to eight metrics and
/// `or`, `and` and `unless` inside an aggregate answer as the evaluator does**,
/// bit for bit and in its order, with its notes, or fail with its error; and
/// which of the queries are read in, and why, is a fixed list. Two queries
/// differ as `docs/api.md` says: a note is not told, and a unit that the query
/// puts on the answer stays; and one by a last digit.
#[tokio::test(flavor = "multi_thread")]
async fn functions_and_longer_expressions_answer_as_in_process() {
    skip_unless_live!();
    let end = last_hour();
    let db = DB_P8C.name();
    let team = tenant(promql_expressions::TENANTS[1]);
    let built = build(
        db,
        DEFAULTS,
        &promql_expressions::land(db, end),
        end - promql_expressions::SPAN,
        end,
        std::slice::from_ref(&team),
    )
    .await;
    let on = built.pushed_engine(None).await;
    let off = built.engine(true, None).await;
    // A cache that knows no series: each selector is looked up.
    let unread = Arc::new(LabelCache::new(built.client().await, cache_config(db)));
    let looks_up = MetricsEngine::new(built.client().await, unread, engine_config(db))
        .with_rollup_levels(Arc::clone(&built.slot));
    let queries = promql_expressions::queries();
    // Each with whether it reaches the native histograms.
    let windows = [
        ("raw", &on, range(end - HOUR, end - 1000, SCRAPE), true),
        (
            "raw, a minute",
            &on,
            range(end - 150 * MIN, end - 100 * MIN, MIN),
            false,
        ),
        (
            "one point",
            &on,
            range(end - 33 * MIN, end - 33 * MIN, 0),
            true,
        ),
        (
            "level, looked up",
            &looks_up,
            range(end - 3 * HOUR - 10 * MIN, end - MIN, MIN),
            true,
        ),
        (
            "level, 12 minutes",
            &on,
            range(end - 3 * HOUR - 12 * MIN, end - MIN, 12 * MIN),
            true,
        ),
    ];
    let mut failures = Vec::new();
    let mut by_tenant = Vec::new();
    for org in [no_tenant(), team] {
        let mut answers = Vec::new();
        for (window, engine, params, histograms) in &windows {
            let done = side_by_side(&queries, 4, async |query| {
                let expr = parse(query).expect("parse");
                let (pushed, evaluated) = futures::join!(
                    engine.query_explained(&org, &expr, params),
                    off.query_explained(&org, &expr, params)
                );
                let answer = |(result, annotations, explain)| Answer {
                    result,
                    explain,
                    annotations,
                };
                let (pushed, evaluated) = match (pushed, evaluated) {
                    (Ok(pushed), Ok(evaluated)) => (answer(pushed), answer(evaluated)),
                    (Err(pushed), Err(evaluated))
                        if pushed.to_string() == evaluated.to_string() =>
                    {
                        return (Vec::new(), None);
                    }
                    (pushed, evaluated) => {
                        let (pushed, evaluated) = (pushed.map(|_| ()), evaluated.map(|_| ()));
                        return (
                            Vec::new(),
                            Some(format!("{pushed:?}, in process {evaluated:?}")),
                        );
                    }
                };
                let mut wrong = unlike_the_evaluator(query, &pushed, &evaluated);
                let why: Vec<&str> = pushed
                    .declines()
                    .iter()
                    .map(|told| told.trim_start_matches("declined: "))
                    .collect();
                let why = why.join(", ");
                let want = promql_expressions::read_in(query, *histograms);
                if why != want {
                    wrong = Some(format!("read in {why:?}, want {want:?}; {wrong:?}"));
                }
                (as_returned(&evaluated.result), wrong)
            })
            .await;
            for (query, (points, wrong)) in queries.iter().zip(done) {
                failures.extend(wrong.map(|wrong| format!("{window}: {query}: {wrong}")));
                answers.push(points);
            }
        }
        by_tenant.push(answers);
    }
    built.finish().await;
    let apart = by_tenant[0]
        .iter()
        .zip(&by_tenant[1])
        .filter(|(one, other)| one != other)
        .count();
    let answered = by_tenant[0]
        .iter()
        .filter(|points| !points.is_empty())
        .count();
    eprintln!(
        "T-P8c-1: {} queries, {answered} of {} answers not empty, {apart} unlike the other tenant's",
        queries.len(),
        by_tenant[0].len()
    );
    assert!(failures.is_empty(), "T-P8c-1:\n{}", failures.join("\n"));
    assert!(
        answered * 10 > by_tenant[0].len() * 8 && apart * 10 > by_tenant[0].len() * 7,
        "{answered} answers, {apart} unlike the other tenant's"
    );
}

/// **T-P8c-8 (issue #1125): answers written out by hand**, for the evaluator
/// and the database could agree on a wrong one: inputs pinned at the end beside
/// one that moves; and samples of 0.1, whose average ClickHouse gives as
/// 0.10000000000000002: no comparison, rounding, sign, root or rank inside an
/// aggregate of a new form is decided by that last digit, which the samples
/// answer; what is asked of the aggregate's own answer meets it.
#[tokio::test(flavor = "multi_thread")]
async fn answers_written_out_by_hand() {
    skip_unless_live!();
    const AVERAGE: &str = "avg_over_time(ta[5m])";
    let end = last_hour();
    let db = DB_P8C_8.name();
    let pod = r#"{"pod":"p"}"#;
    let land = by_hand(
        db,
        end,
        &[
            ("pa", 1, pod, &[(MIN, 2.)]),
            ("pb", 1, pod, &[(MIN, 3.)]),
            ("pc", 1, pod, &[(3 * MIN, 1.), (2 * MIN, 2.), (MIN, 3.)]),
            ("ta", 1, pod, &[(3 * MIN, 0.1), (2 * MIN, 0.1), (MIN, 0.1)]),
            ("tb", 1, pod, &[(MIN, 0.1)]),
            ("tc", 1, pod, &[(MIN, 99.)]),
            ("tk", 1, r#"{"pod":"a"}"#, &[(MIN, 0.1)]),
            (
                "tk",
                2,
                r#"{"pod":"b"}"#,
                &[(3 * MIN, 0.1), (2 * MIN, 0.1), (MIN, 0.1)],
            ),
        ],
    );
    let built = build(db, DEFAULTS, &land, end - 2 * HOUR, end, &[]).await;
    let on = built.pushed_engine(None).await;
    let three = range(end - 3 * MIN, end - MIN, MIN);
    let point = range(end - MIN, end - MIN, 0);
    let (pushed, turns) = ("", "declined: RangeFunction");
    let mut failures = Vec::new();
    for (query, params, want, why) in [
        (
            "sum((pa @ end()) + (pb @ end()) + pc)".to_string(),
            &three,
            &[6., 7., 8.][..],
            pushed,
        ),
        (
            format!("sum(({AVERAGE} == tb) or tc)"),
            &point,
            &[0.1],
            turns,
        ),
        (format!("sum(ceil({AVERAGE} * 10))"), &point, &[1.], turns),
        (format!("sum(sgn({AVERAGE} - tb))"), &point, &[0.], turns),
        (format!("sum(sqrt(tb - {AVERAGE}))"), &point, &[0.], turns),
        (
            format!("sum(abs({AVERAGE}) > bool 0.1)"),
            &point,
            &[0.],
            turns,
        ),
        // Asked of the answer.
        (
            format!("sum(abs({AVERAGE})) > bool 0.1"),
            &point,
            &[1.],
            pushed,
        ),
        (format!("sum({AVERAGE}) > bool 0.1"), &point, &[1.], pushed),
    ] {
        let got = ask(&on, &no_tenant(), &query, params).await;
        let (values, told) = (values_of(&got.result), got.declines().join(", "));
        if values != want || told != why {
            failures.push(format!(
                "{query}: {values:?}, read in {told:?}; want {want:?}, {why:?}"
            ));
        }
    }
    let kept = ask(
        &on,
        &no_tenant(),
        "topk(1, abs(avg_over_time(tk[5m])))",
        &point,
    )
    .await;
    let told = kept.declines().join(", ");
    let kept = as_returned(&kept.result);
    let want = format!("{:?} {:016x}", vec![("pod", "a")], 0.1f64.to_bits());
    if kept != [want.clone()] || told != turns {
        failures.push(format!("topk: {kept:?}, read in {told:?}; want {want}"));
    }
    built.finish().await;
    assert!(failures.is_empty(), "T-P8c-8:\n{}", failures.join("\n"));
}

// ------------------------------------------- issue #1171: windows read as charts

static DB_WINDOW_LEVEL: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_window_level");
static DB_WINDOW_OLD: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_window_old");
static DB_WINDOW_SEES: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_rollup_window_sees");

/// One series made by hand: its samples' times and values are SQL, the value
/// over `t`.
struct Line {
    org: &'static str,
    metric: &'static str,
    /// A JSON object.
    labels: String,
    times: String,
    value: String,
}

impl Line {
    fn new(metric: &'static str, labels: &str, times: String, value: impl Into<String>) -> Self {
        Line {
            org: "",
            metric,
            labels: labels.to_string(),
            times,
            value: value.into(),
        }
    }
}

/// A sample each `every` milliseconds after `from`, up to `to`.
fn each(every: i64, from: i64, to: i64) -> String {
    let count = (to - from) / every;
    format!("arrayMap(i -> toInt64({from}) + (toInt64(i) + 1) * {every}, range({count}))")
}

/// Lands `lines`, each registered for every hour from `from` to `to`.
fn land_lines(db: &str, lines: &[Line], from: i64, to: i64) -> Vec<String> {
    let first_hour = from.div_euclid(HOUR) * HOUR;
    let hours = (to - first_hour) / HOUR + 1;
    let received = "toInt64(toUnixTimestamp64Milli(now64(3)))";
    let mut land = Vec::new();
    for (number, line) in lines.iter().enumerate() {
        let Line {
            org,
            metric,
            labels,
            times,
            value,
        } = line;
        let id = 7_000_000 + number;
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '{org}', {received}, 2, '{metric}', toUInt128({id}), \
                    toInt64({first_hour}) + toInt64(number) * {HOUR} + 1000, '{labels}', 0 \
             FROM numbers({hours})"
        ));
        land.push(format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '{org}', {received}, 0, '{metric}', toUInt128({id}), t, toFloat64({value}) \
             FROM (SELECT arrayJoin({times}) AS t)"
        ));
    }
    land
}

/// How long before its end the peak of the shared windows' corpus begins.
const PEAK_BEFORE: i64 = 26 * HOUR;

/// The second tenant of the windows' corpus, whose values are twice the
/// first's.
const TWICE: &str = "twice";

/// The windows' corpus: for the three days before `end`, a sample on each
/// quarter minute. Four `cpu_total` series of 0.1 cores and four `mem_bytes`
/// of 1 GB; for the five minutes from `peak` 0.3 cores and 1.5 GB.
fn windows_lines(end: i64, peak: i64) -> Vec<Line> {
    // An hour before, so that no first sample stands in what is asked for.
    let from = end - 3 * DAY - HOUR;
    let peak_end = peak + 5 * MIN;
    let mut lines = Vec::new();
    for (org, scale) in [("", 1), (TWICE, 2)] {
        for series in 0..4 {
            let labels = format!(r#"{{"node":"n{}","s":"{series}"}}"#, series % 2);
            let counter = format!(
                "{scale} * ((t - {from}) / 10000 + 0.2 * greatest(0, least(t - {peak}, 300000)) / 1000)"
            );
            let gauge = format!("{scale} * if(t > {peak} AND t <= {peak_end}, 1.5e9, 1e9)");
            for (metric, value) in [("cpu_total", counter), ("mem_bytes", gauge)] {
                let times = each(SCRAPE, from, end);
                let line = Line::new(metric, &labels, times, value);
                lines.push(Line { org, ..line });
            }
        }
    }
    lines
}

/// The windows' corpus, every default level built, and its end.
async fn windows_corpus(db: &str, end: i64, peak: i64) -> Built {
    let from = end - 3 * DAY - HOUR;
    let land = land_lines(db, &windows_lines(end, peak), from, end);
    build(db, DEFAULTS, &land, from, end, &[tenant(TWICE)]).await
}

/// The one value of an instant answer.
fn the_value(answer: &Answer) -> f64 {
    let points = answer.points();
    assert_eq!(points.len(), 1, "{points:?}");
    *points.values().next().expect("a value")
}

/// How many windows were read as charts.
fn charts_of(answer: &Answer) -> usize {
    let stages = answer.explain.stages.iter();
    stages.filter(|stage| stage.name == "inner_chart").count()
}

/// Whether two values are one, but for the order they were added up in.
fn nearly(one: f64, other: f64) -> bool {
    one.is_nan() && other.is_nan() || (one - other).abs() <= 1e-12 * other.abs().max(1.)
}

/// The highest `sum(rate(cpu_total[5m]))` at the multiples of seven minutes,
/// for which a peak of five minutes is covered in part. `spread` is the time
/// from the first to the last of the range's points: 285 s for samples on the
/// quarter minutes, 240 s for the last of each minute, as the level has them.
fn highest_by_seven_minutes(peak: i64, spread: i64) -> f64 {
    let first = peak.div_euclid(7 * MIN) * 7 * MIN;
    let in_the_peak = (0..3)
        .map(|number| first + number * 7 * MIN)
        .map(|moment| moment.min(peak + 5 * MIN) - (moment - spread).max(peak))
        .max()
        .expect("three moments")
        .max(0);
    4. * (0.1 + 0.2 * in_the_peak as f64 / spread as f64)
}

/// T4's queries; `{at}` stands for a time in seconds.
const WINDOWS: [&str; 28] = [
    "max_over_time(sum(rate(cpu_total[5m]))[2d:5m])",
    "max_over_time(sum(rate(cpu_total[5m]))[2d:1m])",
    "max_over_time(sum(rate(cpu_total[5m]))[6h:])",
    "max_over_time(sum(rate(cpu_total[1m]))[1h:15s])",
    "avg_over_time(sum by (node) (rate(cpu_total[5m]))[1d:5m])",
    "quantile_over_time(0.95, sum by (node) (rate(cpu_total[5m]))[1d:5m])",
    "max_over_time(sum(mem_bytes)[2d:5m])",
    "min_over_time(sum(mem_bytes)[1d:5m] offset 1h)",
    "max_over_time(rate(cpu_total[5m])[1d:5m])",
    "last_over_time(mem_bytes[1d:5m])",
    "max_over_time((sum(rate(cpu_total[5m])) / sum(mem_bytes))[1d:5m])",
    "sum(rate(cpu_total[1h])) / max_over_time(sum(rate(cpu_total[5m]))[2d:5m])",
    "max_over_time(sum(rate(cpu_total[5m]))[2d:5m]) - min_over_time(sum(rate(cpu_total[5m]))[2d:5m])",
    "topk(3, max_over_time(sum by (s) (rate(cpu_total[5m]))[1d:5m]))",
    "max_over_time(avg_over_time(sum(mem_bytes)[1h:5m])[1d:1h])",
    "max_over_time(sum(rate(cpu_total[5m]))[1d:5m] @ start())",
    "max_over_time(sum(rate(cpu_total[5m] @ end()))[1d:5m])",
    "max_over_time((sum(mem_bytes) * 0 + time())[1d:5m])",
    "max_over_time(sum(nothing_here)[1d:5m])",
    "absent_over_time(sum(nothing_here)[1d:5m])",
    "count_over_time(sort(mem_bytes)[6h:5m])",
    "count_over_time((mem_bytes > 1e9)[2d:5m])",
    "max_over_time(histogram_quantile(0.9, mem_bytes)[1d:5m])",
    "max_over_time(sum(rate(cpu_total[5m]))[1d:5m] @ {at})",
    "max_over_time(sum(rate(cpu_total[5m]))[1d:7m] offset 1h)",
    "max_over_time(sum(rate(cpu_total[5m]))[1d:5m]) - min_over_time(sum(rate(cpu_total[5m]))[1d:5m])",
    "sum(mem_bytes) / max_over_time(sum(mem_bytes)[1d:5m])",
    "avg_over_time(max_over_time(sum(rate(cpu_total[5m]))[1d:5m])[15m:5m])",
];

/// The series of an answer in the order they came, each with its points.
fn series_in_order(answer: &Answer) -> Vec<(String, Vec<(i64, f64)>)> {
    match &answer.result {
        QueryResult::Matrix(matrix) => matrix
            .iter()
            .map(|one| (format!("{:?}", one.labels), one.points.clone()))
            .collect(),
        QueryResult::Vector(vector) => vector
            .iter()
            .map(|one| (format!("{:?}", one.labels), vec![(0, one.value)]))
            .collect(),
        other => panic!("{other:?}"),
    }
}

/// What is different between two answers to `query`: their series, the order
/// of these, their points, their values or what they warn of.
///
/// `at_the_edge` is the one pair that may be apart: what the samples and what
/// the level give at a moment that a peak covers in part.
fn apart(
    query: &str,
    here: &Answer,
    by_chart: &Answer,
    at_the_edge: Option<(f64, f64)>,
) -> Option<String> {
    let same = |before: f64, after: f64| {
        nearly(after, before)
            || at_the_edge.is_some_and(|(of_samples, of_level)| {
                nearly(before, of_samples) && nearly(after, of_level)
            })
    };
    let (before, after) = (series_in_order(here), series_in_order(by_chart));
    let names = |of: &[(String, Vec<(i64, f64)>)]| -> Vec<String> {
        of.iter().map(|(labels, _)| labels.clone()).collect()
    };
    if names(&before) != names(&after) {
        return Some(format!(
            "series {:?}, now {:?}",
            names(&before),
            names(&after)
        ));
    }
    for ((labels, before), (_, after)) in before.iter().zip(&after) {
        let times = |of: &[(i64, f64)]| -> Vec<i64> { of.iter().map(|point| point.0).collect() };
        if times(before) != times(after) {
            return Some(format!("{labels}: points at other times"));
        }
        let first = before
            .iter()
            .zip(after)
            .find(|(before, after)| !same(before.1, after.1));
        if let Some((before, after)) = first {
            return Some(format!("{labels}: {before:?}, now {after:?}"));
        }
    }
    let told = |answer: &Answer| answer.annotations.as_strings(query, 0, 0);
    (told(here) != told(by_chart))
        .then(|| format!("told {:?}, now {:?}", told(here), told(by_chart)))
}

/// **T3** (issue #1171, W1): over two days, for which a chart reads the
/// 12-minute level, a peak of five minutes is as high as it was: 4 × 0.3
/// cores and 4 × 1.5 GB. What is asked of the database is the aggregate.
#[tokio::test(flavor = "multi_thread")]
async fn a_peak_over_days_is_not_flattened() {
    skip_unless_live!();
    let (built, end) = WINDOW_DATA.lease("a_peak_over_days_is_not_flattened").await;
    let mut failures = Vec::new();
    let engine = built.pushed_engine(None).await;
    for (query, want, stages) in [
        (
            "max_over_time(sum(rate(cpu_total[5m]))[2d:5m])",
            1.2,
            Some("use Counter, step 5m, range 5m"),
        ),
        ("max_over_time(sum(mem_bytes)[2d:5m])", 6e9, None),
    ] {
        for (who, scale) in [(no_tenant(), 1.), (tenant(TWICE), 2.)] {
            let answer = ask(&engine, &who, query, &range(end, end, 0)).await;
            let got = the_value(&answer);
            if !nearly(got, want * scale) {
                failures.push(format!("T3 {query} {who:?}: {got}, want {}", want * scale));
            }
            let Some(route) = stages else { continue };
            let names: Vec<&str> = answer.explain.stages.iter().map(|one| one.name).collect();
            let told = answer.stages("rollup_route");
            let as_it_is = names
                == [
                    "inner_chart",
                    "series_resolution",
                    "rollup_route",
                    "pushed_aggregate",
                ]
                && told == [format!("metric_samples_60s, {route}")]
                && answer.pushed().len() == 1;
            if !as_it_is {
                failures.push(format!("T3 {query}: stages {names:?}, {told:?}"));
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T3:\n{}", failures.join("\n"));
}

/// **T4** (issue #1171): a window read as a chart gives what it gave with its
/// samples read, for both tenants: the same series in the same order, points
/// and warnings. One query's moments cut the peak; there both numbers are by
/// hand.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_gives_what_it_gave() {
    skip_unless_live!();
    let (built, end) = WINDOW_DATA.lease("a_window_gives_what_it_gave").await;
    let mut failures = Vec::new();
    let by_chart = built.pushed_engine(None).await;
    let here = built.pushed_engine(None).await.without_charts();
    let peak = end - PEAK_BEFORE;
    let at = ((end - HOUR) / 1000).to_string();
    for query in WINDOWS.map(|query| query.replace("{at}", &at)) {
        for params in [
            range(end, end, 0),
            range(end - DAY, end, HOUR),
            range(end - DAY, end, 12 * HOUR),
            // A start that is on no bucket's end.
            range(end - DAY + 137_000, end, 1_807_000),
        ] {
            for who in [no_tenant(), tenant(TWICE)] {
                let before = ask(&here, &who, &query, &params).await;
                let after = ask(&by_chart, &who, &query, &params).await;
                let scale = if who == no_tenant() { 1. } else { 2. };
                // Its moments are not the peak's: a level's rate has its own
                // distance there.
                let at_the_edge = query.contains("[1d:7m]").then(|| {
                    let highest = |spread| scale * highest_by_seven_minutes(peak, spread);
                    (highest(285_000), highest(240_000))
                });
                // From the samples: under three hours in all, a step that is
                // longer than the window, or an inside that ends with the
                // request.
                let window_ms = match &query {
                    query if query.contains("[1h:15s]") => HOUR,
                    query if query.contains("[6h:") => 6 * HOUR,
                    _ => DAY,
                };
                let from_samples = params.step_ms == 0 && window_ms < 3 * HOUR
                    || params.step_ms > window_ms
                    || query.contains("@ end()");
                if charts_of(&before) > 0 || (charts_of(&after) == 0) != from_samples {
                    let charts = (charts_of(&before), charts_of(&after));
                    failures.push(format!("T4 {query}: charts {charts:?}"));
                }
                if let Some(wrong) = apart(&query, &before, &after, at_the_edge) {
                    let step = params.step_ms;
                    failures.push(format!("T4 {query}, step {step}, {who:?}: {wrong}"));
                }
            }
        }
    }
    // Three by hand: two series of a node, 0.1 cores each; 1 GB each at the
    // last moment; of two days one moment at which each is above 1 GB.
    for (query, series, want) in [
        (WINDOWS[4], 2, 0.2),
        (WINDOWS[9], 4, 1e9),
        (WINDOWS[21], 4, 1.),
    ] {
        for (who, scale) in [(no_tenant(), 1.), (tenant(TWICE), 2.)] {
            let points = ask(&by_chart, &who, query, &range(end, end, 0))
                .await
                .points();
            // Every one of the second tenant's is above 1 GB, at each moment.
            let want = match (query == WINDOWS[21], scale == 2.) {
                (true, true) => 576.,
                (true, false) => want,
                (false, _) => want * scale,
            };
            let right = points.values().all(|value| nearly(*value, want));
            if points.len() != series || !right {
                failures.push(format!("T4 {query} {who:?}: {points:?}, want {want}"));
            }
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T4:\n{}", failures.join("\n"));
}

/// **T5** (issue #1171, W6): what stands beside a window keeps its value at
/// every step: 48 steps of 1,807 s, from 137 s after an hour.
#[tokio::test(flavor = "multi_thread")]
async fn beside_a_window() {
    skip_unless_live!();
    let (built, end) = WINDOW_DATA.lease("beside_a_window").await;
    let peak = end - PEAK_BEFORE;
    let mut failures = Vec::new();
    let query = "sum(mem_bytes) / max_over_time(sum(mem_bytes)[1d:5m])";
    let start = peak + 2 * HOUR + 137_000;
    let params = range(start, start + 47 * 1_807_000, 1_807_000);
    let engine = built.pushed_engine(None).await;
    let answer = ask(&engine, &no_tenant(), query, &params).await;
    if charts_of(&answer) != 1 {
        failures.push("T5: the window is not read as a chart".to_string());
    }
    let points = answer.points();
    // The one moment in the peak is its last: the peak begins after the whole
    // hour it is counted from.
    let highest = peak + 5 * MIN;
    let want: Vec<(i64, f64)> = (0..48)
        .map(|step| start + step * 1_807_000)
        .map(|time| match time - DAY < highest {
            true => (time, 0.6666666666666666),
            false => (time, 1.),
        })
        .collect();
    let got: Vec<(i64, f64)> = points
        .iter()
        .map(|((_, time), value)| (*time, *value))
        .collect();
    let (high, low) = (want.iter().filter(|one| one.1 < 1.).count(), want.len());
    assert!(
        0 < high && high < low,
        "both are asked for: {high} of {low}"
    );
    if got != want {
        failures.push(format!("T5: {got:?}, want {want:?}"));
    }
    built.finish().await;
    assert!(failures.is_empty(), "T5:\n{}", failures.join("\n"));
}

/// **T6** (issue #1171): one limit of samples for the charts of a query
/// together.
#[tokio::test(flavor = "multi_thread")]
async fn one_limit_for_all_charts() {
    skip_unless_live!();
    let (built, end) = WINDOW_DATA.lease("one_limit_for_all_charts").await;
    let mut failures = Vec::new();
    let mut config = engine_config(built.db());
    config.max_samples = 50_000;
    let engine = MetricsEngine::new(built.client().await, Arc::clone(&built.cache), config)
        .with_rollup_levels(Arc::clone(&built.slot));
    // Each reads 4 × 11,520 samples.
    let (mem, cpu) = (
        "max_over_time(mem_bytes[2d:15s])",
        "max_over_time(cpu_total[2d:15s])",
    );
    for (query, passes) in [
        (mem.to_string(), true),
        (cpu.to_string(), true),
        (format!("{mem} / {cpu}"), false),
    ] {
        let expr = parse(&query).expect("parse");
        let now = range(end, end, 0);
        let answer = engine.query_explained(&no_tenant(), &expr, &now).await;
        let told = match &answer {
            Ok((.., explain)) => passes && explain.stages[0].name == "inner_chart",
            Err(refused) => !passes && refused.to_string().contains("50000"),
        };
        if !told {
            let answer = answer.map(|(result, ..)| result);
            failures.push(format!("T6 {query}: {answer:?}, passes: {passes}"));
        }
    }
    built.finish().await;
    assert!(failures.is_empty(), "T6:\n{}", failures.join("\n"));
}

/// **T15** (issue #1171): the samples of the first of three days are deleted
/// and the levels stay. A window reads the peak of that day from the level,
/// inside a short window too; one that no level fits has nothing of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_peak_older_than_the_samples() {
    skip_unless_live!();
    let end = today();
    let first_day = end - 2 * DAY;
    let built = windows_corpus(DB_WINDOW_OLD.name(), end, first_day - 12 * HOUR).await;
    let delete = format!(
        "ALTER TABLE {}.metric_samples DELETE WHERE unix_milli <= {first_day} SETTINGS mutations_sync = 2",
        built.db()
    );
    exec(&built.admin, &delete).await;
    let engine = built.pushed_engine(None).await;
    let mut highest = Vec::new();
    for query in [
        "max_over_time(sum(rate(cpu_total[5m]))[3d:5m])",
        "avg_over_time(max_over_time(sum(rate(cpu_total[5m]))[3d:5m])[15m:5m])",
    ] {
        let answer = ask(&engine, &no_tenant(), query, &range(end, end, 0)).await;
        highest.push((query, answer.points()));
    }
    // By the hour, in the time without samples: a mean of two half hours.
    let half_hours = ask(
        &engine,
        &no_tenant(),
        "avg_over_time(max_over_time(sum(mem_bytes)[30m:5m])[45m:30m])",
        &range(first_day - 6 * HOUR, first_day, HOUR),
    )
    .await;
    let from_the_samples = ask(
        &engine,
        &no_tenant(),
        "max_over_time(sum(rate(cpu_total[5m] offset 1s))[1d:5m])",
        &range(first_day, first_day, 0),
    )
    .await;
    built.finish().await;
    for (query, points) in highest {
        let values: Vec<f64> = points.into_values().collect();
        let right = values.len() == 1 && nearly(values[0], 1.2);
        assert!(right, "{query}: {values:?}");
    }
    let half_hours: Vec<f64> = half_hours.points().into_values().collect();
    assert_eq!(half_hours, [4e9; 7]);
    assert_eq!(from_the_samples.points(), BTreeMap::new());
}

/// **T11** (issue #1171, W9): what a level's numbers are, by hand, and when
/// its newest moments come.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_from_a_level() {
    skip_unless_live!();
    let end = today();
    let from = end - 2 * DAY - HOUR;
    // The last moment of four hours of five minutes, asked at `end - DAY`.
    let moment = end - DAY;
    let of_moment = |times: &str| format!("arrayMap(x -> toInt64({moment}) - x, {times})");
    let half_a_core = format!("(t - {from}) / 2000");
    // Three in ten samples missing, as evenly as the numbers of them go.
    let missing = format!(
        "arrayFilter(t -> (intDiv(t, {SCRAPE}) * 7) % 10 >= 3, {})",
        each(SCRAPE, from, end)
    );
    // It starts again each 37 minutes, which no sample stands on.
    let restarts = format!("((t - {from}) % 2220000) / 2000");
    // One sample before the hour and one at its end, half a day apart from
    // others: 1000, then 1030.
    let (before, at_the_end) = (end - 20 * HOUR - 90 * MIN, end - 20 * HOUR);
    // A minute apart, the first of the five a NaN; and each quarter minute,
    // the first a NaN, or the last.
    let minutes = of_moment("range(0, 300000, 60000)");
    let quarters = of_moment("range(0, 300000, 15000)");
    let nan_at = |back: i64| format!("if(t = {moment} - {back}, nan, (t - {from}) / 1000)");
    // 5 for two minutes around five minutes before the end.
    let late = format!("if(t > {end} - 360000 AND t <= {end} - 240000, 5, 1)");
    let lines = [
        Line::new(
            "steady",
            r#"{"a":"1"}"#,
            each(SCRAPE, from, end),
            &half_a_core[..],
        ),
        Line::new("missing", r#"{"a":"1"}"#, missing, &half_a_core[..]),
        Line::new(
            "restarts",
            r#"{"a":"1"}"#,
            each(SCRAPE, from, end),
            restarts,
        ),
        Line::new(
            "single",
            r#"{"a":"1"}"#,
            format!("[toInt64({before}), toInt64({at_the_end})]"),
            format!("if(t = {before}, 1000, 1030)"),
        ),
        Line::new("nan_alone", r#"{"a":"1"}"#, minutes, nan_at(240_000)),
        Line::new(
            "nan_first",
            r#"{"a":"1"}"#,
            quarters.clone(),
            nan_at(285_000),
        ),
        Line::new("nan_last", r#"{"a":"1"}"#, quarters, nan_at(0)),
        Line::new("late", r#"{"a":"1"}"#, each(SCRAPE, from, end), late),
    ];
    let land = land_lines(DB_WINDOW_LEVEL.name(), &lines, from, end);
    let ten_before = end - 10 * MIN;
    let built = build(
        DB_WINDOW_LEVEL.name(),
        DEFAULTS,
        &land,
        from,
        ten_before,
        &[],
    )
    .await;
    let engine = built.pushed_engine(None).await;
    let here = built.pushed_engine(None).await.without_charts();
    let value = async |engine: &MetricsEngine, query: &str, at: i64| -> Option<f64> {
        let points = ask(engine, &no_tenant(), query, &range(at, at, 0))
            .await
            .points();
        assert!(points.len() < 2, "{query}: {points:?}");
        points.into_values().next()
    };
    let mut failures = Vec::new();

    // Steady counters, those that miss samples and those that start again:
    // within what the documentation says of the 60-second level.
    for (metric, kind) in [
        ("steady", "normal"),
        ("missing", "sparse"),
        ("restarts", "fast"),
    ] {
        for function in ["max_over_time", "avg_over_time"] {
            let query = format!("{function}(rate({metric}[5m])[1d:5m])");
            let of_samples = value(&here, &query, moment).await.expect("a value");
            let of_level = value(&engine, &query, moment).await.expect("a value");
            let most = bound("rate", kind, 60).expect("a bound");
            let distance = (of_level - of_samples).abs() / of_samples;
            if distance > most || (of_samples - 0.5).abs() > 0.2 {
                failures.push(format!(
                    "{query}: {of_level}, the samples give {of_samples}; within {most}"
                ));
            }
        }
    }
    for (query, at, of_samples, of_level) in [
        // A single sample in its hour: nothing, and 45 from 12 minutes up.
        (
            "max_over_time(increase(single[1h])[2d:1h])",
            ten_before,
            None,
            Some(45.),
        ),
        // A NaN that is the first of the range's samples: alone in its bucket,
        // and with numbers after it in the same one.
        (
            "last_over_time(rate(nan_alone[5m])[4h:5m])",
            moment,
            Some(f64::NAN),
            Some(f64::NAN),
        ),
        (
            "last_over_time(rate(nan_first[5m])[4h:5m])",
            moment,
            Some(f64::NAN),
            Some(1.),
        ),
        (
            "last_over_time(rate(nan_last[5m])[4h:5m])",
            moment,
            Some(f64::NAN),
            Some(f64::NAN),
        ),
        // The newest moments are missing until the level is built.
        ("max_over_time(late[1d:5m])", end, Some(5.), Some(1.)),
        (
            "max_over_time((late offset 1s)[1d:5m])",
            end,
            Some(5.),
            Some(5.),
        ),
    ] {
        for (who, want) in [(&here, of_samples), (&engine, of_level)] {
            let got = value(who, query, at).await;
            let right = match (got, want) {
                // A number where the samples give NaN: which, is the level's.
                (Some(got), Some(want)) if query.contains("nan_first") && !want.is_nan() => {
                    (got - want).abs() < 0.3
                }
                (Some(got), Some(want)) => nearly(got, want),
                (got, want) => got.is_none() && want.is_none(),
            };
            if !right {
                failures.push(format!("{query}: {got:?}, want {want:?}"));
            }
        }
    }
    // Under three hours in all: from the samples, so at once.
    let short = ask(
        &engine,
        &no_tenant(),
        "max_over_time(late[1h:1m])",
        &range(end - 2 * HOUR, end, MIN),
    )
    .await;
    let last = short.points().into_iter().next_back();
    if last.as_ref().map(|((_, time), value)| (*time, *value)) != Some((end, 5.)) {
        failures.push(format!("[1h:1m] over two hours ends with {last:?}"));
    }
    // Built, the peak is there.
    build_first(&built.admin, &built.ctx, ten_before, end, HOUR).await;
    let after = value(&engine, "max_over_time(late[1d:5m])", end).await;
    if after != Some(5.) {
        failures.push(format!("after the build: {after:?}"));
    }
    built.finish().await;
    assert!(failures.is_empty(), "T11:\n{}", failures.join("\n"));
}

/// **T12** (issue #1171, W8): an inner chart sees stale markers and the
/// lookback as the window's inside did, and its points keep their names.
#[tokio::test(flavor = "multi_thread")]
async fn what_an_inner_chart_sees() {
    skip_unless_live!();
    let end = today();
    let from = end - DAY - HOUR;
    let marker = end - 3 * HOUR;
    let ends = each(MIN, from, marker);
    let lines = [
        // Ended by a stale marker three hours before the end.
        Line::new(
            "ends",
            r#"{"a":"1"}"#,
            ends,
            format!("if(t = {marker}, reinterpretAsFloat64(toUInt64({STALE_BITS})), 1)"),
        ),
        // One sample, two minutes before a moment, and a millisecond later.
        Line::new(
            "too_old",
            r#"{"a":"1"}"#,
            format!("[toInt64({marker}) - 120000]"),
            "1",
        ),
        Line::new(
            "just_there",
            r#"{"a":"1"}"#,
            format!("[toInt64({marker}) - 119999]"),
            "1",
        ),
        // Two metrics with other labels, and two with the same.
        Line::new("one_disk", r#"{"d":"1"}"#, each(MIN, from, end), "1"),
        Line::new("two_disk", r#"{"d":"2"}"#, each(MIN, from, end), "2"),
        Line::new("one_same", r#"{"d":"1"}"#, each(MIN, from, end), "1"),
        Line::new("two_same", r#"{"d":"1"}"#, each(MIN, from, end), "2"),
    ];
    let land = land_lines(DB_WINDOW_SEES.name(), &lines, from, end);
    let built = build(DB_WINDOW_SEES.name(), DEFAULTS, &land, from, end, &[]).await;
    let by_chart = built.pushed_engine(None).await.with_lookback_ms(2 * MIN);
    let here = built
        .pushed_engine(None)
        .await
        .without_charts()
        .with_lookback_ms(2 * MIN);
    let now = range(end, end, 0);
    let mut answers = Vec::new();
    for query in [
        // Of 60 moments of five hours 23 are before the marker.
        "count_over_time(ends[5h:5m])",
        "count_over_time(too_old[5h:5m])",
        "count_over_time(just_there[5h:5m])",
        r#"max_over_time({__name__=~"one_disk|two_disk"}[1d:5m])"#,
        r#"max_over_time({__name__=~"one_same|two_same"}[1d:5m])"#,
        r#"last_over_time({__name__=~"one_same|two_same"}[1d:5m])"#,
    ] {
        let expr = parse(query).expect("parse");
        let mut told = Vec::new();
        for engine in [&here, &by_chart] {
            let answer = engine.query_explained(&no_tenant(), &expr, &now).await;
            let charts = answer.as_ref().map_or(0, |(_, _, explain)| {
                let stages = explain.stages.iter();
                stages.filter(|stage| stage.name == "inner_chart").count()
            });
            let told_of = match answer {
                Ok((QueryResult::Vector(vector), ..)) => Ok(vector
                    .into_iter()
                    .map(|mut one| {
                        one.labels.sort();
                        (format!("{:?}", one.labels), one.value)
                    })
                    .collect::<Vec<_>>()),
                Ok((other, ..)) => panic!("{query}: {other:?}"),
                Err(refused) => Err(refused.to_string()),
            };
            told.push((told_of, charts));
        }
        answers.push((query, told));
    }
    built.finish().await;
    let labelled = |labels: &[(&str, &str)], value: f64| (format!("{labels:?}"), value);
    let wants = [
        Ok(vec![labelled(&[("a", "1")], 23.)]),
        Ok(vec![]),
        Ok(vec![labelled(&[("a", "1")], 1.)]),
        Ok(vec![
            labelled(&[("d", "1")], 1.),
            labelled(&[("d", "2")], 2.),
        ]),
        Err("vector cannot contain metrics with the same labelset"),
        Ok(vec![
            labelled(&[("__name__", "one_same"), ("d", "1")], 1.),
            labelled(&[("__name__", "two_same"), ("d", "1")], 2.),
        ]),
    ];
    for ((query, told), want) in answers.into_iter().zip(wants) {
        for (at, (got, charts)) in told.into_iter().enumerate() {
            match (got, &want) {
                (Ok(mut got), Ok(want)) => {
                    got.sort_by(|one, other| one.0.cmp(&other.0));
                    assert_eq!(got, *want, "{query}, by chart: {at}");
                    assert_eq!(charts, at, "{query}");
                }
                (Err(got), Err(want)) => assert!(got.contains(want), "{query}: {got}"),
                (got, want) => panic!("{query}, by chart {at}: {got:?}, want {want:?}"),
            }
        }
    }
}
