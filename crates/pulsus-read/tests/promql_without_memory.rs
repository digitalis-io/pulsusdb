//! Issue #989 step 1 (the OOM fix): the reader's own memory on the request
//! that ended dev's reader, at its size: `sum without (instance)` over
//! 4,000 listed series of ten labels, 600 steps at 60 s on the 60 s level,
//! 4,000 result series.
//!
//! The compared figure is this process's **peak resident memory growth
//! over its resident memory when the request starts**: the peak is reset
//! (`/proc/self/clear_refs`, `5`) just before the request and read
//! (`VmHWM`) just after. It must be at or below v0.0.19's on the same
//! request, and the answer must hold 4,000 series. The file holds this one
//! test, so no other test's memory shares the process.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test promql_without_memory
//! ```

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::sync::Arc;

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_model::Tenant;
use pulsus_promql::parser::parse;
use pulsus_read::metrics::rollup::{LevelSlot, refresh_levels};
use pulsus_read::{LabelCache, MetricQueryParams, MetricsEngine, QueryResult};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pushed_rate_corpus::{cache_config, drop_database, engine_config, now_ms, test_config};

const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;

static DB: pulsus_testkit::TestDb =
    pulsus_testkit::TestDb::new("pulsus_read_it_promql_without_memory");

/// v0.0.19's (d8232fde) peak growth on this request, the median of three
/// runs on the shared test cluster: 498, 424 and 491 MiB (the node declined
/// and its level rows read in). The implementation notes give the runs.
const V0019_GROWTH_MIB: u64 = 491;

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

/// `field` of `/proc/self/status`, in KiB.
fn status_kib(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .expect("status")
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no {field}"))
}

/// `live_metrics_rollup.rs`'s w904 series, 4,000 of ten labels, sampled
/// every 15 s over the 12 h before `end` and registered each hour.
fn land(db: &str, end: i64) -> Vec<String> {
    let from = end - 12 * HOUR;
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
             FROM {db}.w904_series, numbers(13) AS n"
        ),
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, \
                    toInt64({from}) + 15000 * toInt64(n.number) + (s % 1000) * 10, \
                    toFloat64((n.number * (1 + s % 4)) % (500 + s % 300)) \
             FROM {db}.w904_series, numbers(2880) AS n"
        ),
    ]
}

/// The first level view's statement as an insert over `(lo, hi]`
/// (`live_metrics_rollup.rs`).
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

#[tokio::test(flavor = "multi_thread")]
async fn a_wide_without_holds_no_more_than_v0_0_19() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
        return;
    }
    let db = DB.name();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let ctx = RenderCtx {
        rollup_levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS.to_vec(),
        rollup_ranges: pulsus_schema::DEFAULT_ROLLUP_RANGES.to_vec(),
        ..RenderCtx::for_tests(db, 30)
    };
    drop_database(&bootstrap, db).await;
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
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let end = now_ms().div_euclid(HOUR) * HOUR - HOUR;
    for sql in land(db, end) {
        exec(&client, &sql).await;
    }
    let mut a = end - 12 * HOUR;
    while a < end {
        exec(&client, &first_level_insert(&ctx, a, a + HOUR)).await;
        a += HOUR;
    }
    let mut cfg = cache_config(db);
    cfg.window_ms = 16 * DAY;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &client, db, "", None)
        .await
        .expect("level discovery");
    let engine = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache,
        engine_config(db, true),
    )
    .with_rollup_levels(slot);
    let p = MetricQueryParams {
        start_ms: end - 599 * MIN,
        end_ms: end,
        step_ms: MIN,
        peer_view: None,
    };
    let t = Tenant::from_header(None, false).expect("the empty tenant");
    let expr = parse("sum without (instance) (rate(w904_total[5m]))").expect("parse");

    std::fs::write("/proc/self/clear_refs", "5").expect("reset the peak");
    let start = status_kib("VmRSS:");
    let got = engine.query(&t, &expr, &p).await;
    let peak = status_kib("VmHWM:");
    let growth_mib = peak.saturating_sub(start) / 1024;
    let series = match &got {
        Ok((QueryResult::Matrix(m), _)) => m.len(),
        other => panic!("not a matrix: {:?}", other.as_ref().err()),
    };
    drop(got);
    drop_database(&bootstrap, db).await;
    eprintln!(
        "peak growth {growth_mib} MiB over {} MiB, {series} series",
        start / 1024
    );
    assert_eq!(series, 4_000, "the answer's series");
    assert!(
        growth_mib <= V0019_GROWTH_MIB,
        "peak growth {growth_mib} MiB, over v0.0.19's {V0019_GROWTH_MIB} MiB"
    );
}
