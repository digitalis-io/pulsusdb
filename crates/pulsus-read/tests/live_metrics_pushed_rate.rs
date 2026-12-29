//! Issue #579: `sum`/`avg`/`count`/`min`/`max`/`group`/`stddev`/`stdvar`/
//! `quantile` over `rate`/`irate`/`increase`, answered in the database, against a live ClickHouse.
//!
//! Every test asks the same query of two engines over one label-cache
//! snapshot — `grouped_push` on and off — and compares the answers as
//! bits, labels and annotations. The route with the push off is the one
//! that evaluates every step in this process; the push must answer what
//! it answers. Each test also checks the push was taken, or declined for
//! the reason it names, so a route that silently stopped pushing cannot
//! pass.
//!
//! The corpora are in `pushed_rate_corpus/mod.rs`.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test live_metrics_pushed_rate
//! ```

#[path = "multi_name_corpus/mod.rs"]
mod multi_name_corpus;
#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::sync::Arc;

use futures::StreamExt;

use pulsus_clickhouse::ChClient;
use pulsus_read::{LabelCache, MetricQueryParams, MetricsEngine};
use pushed_rate_corpus::{
    CPU_METRIC, EDGE_METRIC, EQUAL_TIME_METRIC, GAUGE_METRIC, HIST_ONLY_METRIC, Harness,
    ISSUE_QUERY, MIXED_METRIC, Routed, SAMPLE_EDGE_METRIC, SeedSeries, WINDOW_EDGE_METRIC, anchor,
    cache_config, canonical_ordered, cpu_corpus, edge_corpus, engine_config, equal_time_corpus,
    execute_all, fixed_anchor, gauge_corpus, harness, harness_sql, histogram_corpora,
    pushed_declines, pushed_statements, sample_edge_corpus, scale_corpus_sql, seed_samples,
    test_config, window_edge_corpus, window_edge_hours,
};

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
            return;
        }
    };
}

/// Query pairs in flight at once: one per core of the CI runner.
const PAIRS: usize = 4;

/// The pushed route sent a shape-A statement for `query`.
fn assert_pushed(query: &str, step_ms: i64, routed: &Routed) {
    let statements = pushed_statements(routed);
    assert!(
        !statements.is_empty(),
        "{query} at step {step_ms}: no pushed_aggregate statement in {:?}",
        routed.stages
    );
    assert!(
        statements.iter().all(|s| s.contains(" AS grouped")),
        "{query}: {statements:?}"
    );
}

/// T1 (item 1): the issue's query over 24 h at 60 s, at 15 s, and as an
/// instant query: identical with the push on and off, and both of its
/// pushed nodes taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cpu_query_answers_identically() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t1");
    let harness = harness(&db, anchor, &cpu_corpus(anchor)).await;
    for params in [harness.day(60_000), harness.day(15_000), harness.instant()] {
        let routed = harness.agree(ISSUE_QUERY, &params).await;
        assert!(
            !routed.answer.is_empty(),
            "the issue's query answers something"
        );
        assert_pushed(ISSUE_QUERY, params.step_ms, &routed);
        assert!(
            routed
                .stages
                .iter()
                .any(|(name, _)| name == "grouped_fetch"),
            "the inner count by (cpu) is pushed: {:?}",
            routed.stages
        );
        assert!(
            !routed.stages.iter().any(|(name, _)| name == "sample_fetch"),
            "no selector of the issue's query fetches samples: {:?}",
            routed.stages
        );
    }
    harness.finish().await;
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

/// T3 (item 3): each covered aggregation over each covered function,
/// under every grouping form, at 60 s, 15 s and instant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_covered_shape_answers_identically() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t3");
    let harness = harness(&db, anchor, &cpu_corpus(anchor)).await;
    let mut cases: Vec<(MetricQueryParams, String)> = Vec::new();
    for params in [harness.day(60_000), harness.day(15_000), harness.instant()] {
        for func in ["rate", "irate", "increase"] {
            for agg in AGGREGATIONS {
                let all = ["by (mode) ", "", "by (cpu) ", "without (cpu) "];
                // `sum` stands for the last three ops under the last two.
                let groupings = match agg {
                    "stddev" | "stdvar" | "quantile" => &all[..2],
                    _ => &all[..],
                };
                for grouping in groupings {
                    let query = aggregated(agg, grouping, &format!("{func}({CPU_METRIC}[5m])"));
                    cases.push((params.clone(), query));
                }
            }
        }
    }
    let hr = &harness;
    let compared = futures::stream::iter(&cases)
        .map(|(params, query)| async move {
            let routed = hr.agree(query, params).await;
            assert_pushed(query, params.step_ms, &routed);
        })
        .buffer_unordered(PAIRS)
        .count()
        .await;
    assert_eq!(compared, 270, "every covered shape was compared");
    harness.finish().await;
}

/// T3b: the float edges — a `sum` that overflows, an `avg` that switches
/// to the incremental mean, and a NaN sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_float_edges_answer_identically() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t3b");
    let harness = harness(&db, anchor, &edge_corpus(anchor)).await;
    let mut saw_infinite_sum = false;
    for params in [harness.ten_minutes(15_000), harness.instant()] {
        for func in ["increase", "rate"] {
            for agg in ["sum", "avg", "min", "max", "stddev", "stdvar", "quantile"] {
                let query = aggregated(agg, "", &format!("{func}({EDGE_METRIC}[5m])"));
                let routed = harness.agree(&query, &params).await;
                assert_pushed(&query, params.step_ms, &routed);
                saw_infinite_sum |= agg == "sum"
                    && routed
                        .answer
                        .iter()
                        .any(|line| line.contains(&format!("{:016x}", f64::INFINITY.to_bits())));
            }
        }
    }
    assert!(
        saw_infinite_sum,
        "the corpus must make a sum overflow, or the branch is not exercised"
    );
    harness.finish().await;
}

/// The stages whose text is a statement the route sends: every stage but
/// the push's own decline entries.
fn statement_stages(routed: &Routed) -> Vec<(String, String)> {
    routed
        .stages
        .iter()
        .filter(|(name, _)| name != "pushed_aggregate" && name != "grouped_push")
        .cloned()
        .collect()
}

/// T4 (item 4): one query for each named fallback. Explain's statement
/// texts and the answers are identical with the push on and off, and the
/// pushed engine names why it declined.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncovered_queries_take_todays_route() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t4");
    let mut fx = cpu_corpus(anchor);
    fx.extend(histogram_corpora(anchor));
    // A counter whose samples all fall in the anchor's hour: a reader that
    // looks for the cold query's series in another hour misses it.
    let anchor_hour = anchor.div_euclid(3_600_000) * 3_600_000;
    fx.push(SeedSeries {
        fp: 0x5794_0000_0000_0000_0000_0000_0000_0001,
        metric: CPU_METRIC.to_string(),
        labels: vec![
            ("cpu".to_string(), "h".to_string()),
            ("mode".to_string(), "hourly".to_string()),
        ],
        samples: (0..)
            .map(|k: i64| (anchor_hour + k * 15_000, k as f64))
            .take_while(|(ts, _)| *ts <= anchor)
            .collect(),
        hist: Vec::new(),
    });
    let harness = harness(&db, anchor, &fx).await;
    let day = harness.day(60_000);
    let cases: [(&str, &str, MetricQueryParams); 5] = [
        (
            "F1",
            "quantile by (mode) (2, rate(node_cpu_seconds_total[5m]))",
            day.clone(),
        ),
        (
            "F2",
            "sum by (mode) (mad_over_time(node_cpu_seconds_total[5m]))",
            day.clone(),
        ),
        (
            "F3",
            r#"sum by (mode) (rate({__name__="node_cpu_seconds_total",__name__!="n"}[5m]))"#,
            day.clone(),
        ),
        (
            "F4",
            "sum by (__name__) (rate(node_cpu_seconds_total[5m]))",
            day.clone(),
        ),
        (
            "F6",
            "sum(rate(mixed_counter_total[5m]))",
            harness.ten_minutes(15_000),
        ),
    ];
    let want = [
        "Aggregation",
        "RangeFunction",
        "Selector",
        "NameGrouping",
        "HistogramSamples",
    ];
    for ((case, query, params), reason) in cases.iter().zip(want) {
        let (pushed, unpushed) = harness.both(query, params).await;
        assert_eq!(
            pushed.answer, unpushed.answer,
            "{case} {query}: the answers differ"
        );
        assert_eq!(
            pushed.annotations, unpushed.annotations,
            "{case} {query}: the annotations differ"
        );
        assert_eq!(
            statement_stages(&pushed),
            statement_stages(&unpushed),
            "{case} {query}: the statements differ"
        );
        let declines: Vec<String> = pushed
            .stages
            .iter()
            .filter(|(name, _)| name == "pushed_aggregate" || name == "grouped_push")
            .filter_map(|(_, sql)| sql.strip_prefix("declined: ").map(str::to_string))
            .collect();
        assert!(
            declines.iter().any(|d| d.contains(reason)),
            "{case} {query}: the pushed engine's explain names no {reason} decline: {:?}",
            pushed.stages
        );
    }
    // Issue #989 step P4a-2 (T-P4a-7): F7, one series a group, is pushed
    // whatever its series per group, and answers as the push-off read.
    {
        let query = "max by (cpu, mode) (node_cpu_seconds_total)";
        let (pushed, unpushed) = harness.both(query, &day).await;
        assert_eq!(
            pushed.answer, unpushed.answer,
            "F7 {query}: the answers differ"
        );
        assert_eq!(
            pushed.annotations, unpushed.annotations,
            "F7 {query}: the annotations differ"
        );
        assert!(
            pushed
                .stages
                .iter()
                .any(|(name, _)| name == "grouped_fetch")
                && !pushed
                    .stages
                    .iter()
                    .any(|(_, sql)| sql.starts_with("declined: ")),
            "F7 {query}: not pushed: {:?}",
            pushed.stages
        );
    }

    // Issue #579 part 3: a cold cache answers `SqlFallback`, and the node
    // is pushed anyway — its statement reads the selector's ID statement —
    // where part 1 declined it (F5).
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    let cold_pushed = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&cold),
        engine_config(&db),
    );
    let cold_unpushed = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&cold),
        engine_config(&db),
    )
    .without_push();
    let query = "sum by (mode) (rate(node_cpu_seconds_total[5m]))";
    let params = harness.ten_minutes(60_000);
    let pushed = Harness::run(&cold_pushed, query, &params).await;
    let unpushed = Harness::run(&cold_unpushed, query, &params).await;
    assert_eq!(
        pushed.answer, unpushed.answer,
        "cold cache {query}: the answers differ"
    );
    assert!(!pushed.answer.is_empty(), "cold cache {query}: it answers");
    // The anchor's-hour counter is in the answer: the fixed anchor is 30
    // minutes into its hour, so the hour holds the counter's samples up to
    // it, and a reader that looks in another hour misses it.
    assert!(
        pushed
            .answer
            .iter()
            .any(|l| l.contains(r#"("mode", "hourly")"#)),
        "cold cache {query}: the anchor's-hour series: {:?}",
        pushed.answer
    );
    assert_by_id_shape(&format!("cold cache {query}"), &pushed);
    assert!(
        pushed_declines(&pushed).is_empty(),
        "cold cache {query}: {:?}",
        pushed.stages
    );

    // F8: a grid whose arithmetic would wrap in the database: `end +
    // range` passes `i64::MAX` for a 200-year range.
    let end_ms = i64::MAX - 5_000_000_000_000;
    let params = MetricQueryParams {
        start_ms: end_ms - 10_000_000_000_000,
        end_ms,
        step_ms: 10_000_000_000,
        peer_view: None,
    };
    let query = "sum by (mode) (rate(node_cpu_seconds_total[200y]))";
    let (pushed, unpushed) = harness.both(query, &params).await;
    assert_eq!(
        pushed.answer, unpushed.answer,
        "F8 {query}: the answers differ"
    );
    assert_eq!(
        statement_stages(&pushed),
        statement_stages(&unpushed),
        "F8 {query}"
    );
    assert!(
        pushed_declines(&pushed)
            .iter()
            .any(|d| d.contains("GridOverflow")),
        "F8 {query}: {:?}",
        pushed.stages
    );
    harness.finish().await;
}

/// T6 (F6): histogram samples in the window. (a) one histogram sample on
/// one series among float series; (b) series holding only histogram
/// samples, 20 to every window. The sentinel row counts them, the answer
/// equals the push-off answer, and explain names the decline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn histogram_samples_fall_back() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t6");
    let harness = harness(&db, anchor, &histogram_corpora(anchor)).await;
    for metric in [MIXED_METRIC, HIST_ONLY_METRIC] {
        for params in [harness.ten_minutes(15_000), harness.instant()] {
            for agg in ["sum", "avg", "max", "group", "stddev", "stdvar", "quantile"] {
                let query = aggregated(agg, "", &format!("rate({metric}[5m])"));
                let routed = harness.agree(&query, &params).await;
                assert!(
                    pushed_declines(&routed)
                        .iter()
                        .any(|d| d.contains("HistogramSamples")),
                    "{query}: {:?}",
                    routed.stages
                );
                if metric == HIST_ONLY_METRIC && agg == "sum" {
                    assert!(
                        !routed.answer.is_empty(),
                        "{query}: a histogram rate, not an empty success"
                    );
                }
            }
        }
    }
    // The one histogram is 293 s before the instant: past a window of four
    // minutes, though not past its lookback. The node is not read in for it.
    let query = format!("sum(rate({MIXED_METRIC}[4m]))");
    let routed = harness.agree(&query, &harness.instant()).await;
    assert!(!routed.answer.is_empty(), "{query}");
    assert_eq!(
        pushed_declines(&routed).len(),
        0,
        "{query}: {:?}",
        routed.stages
    );
    harness.finish().await;
}

// ------------------------------------------------ issue #579 part 2

/// The last 6 h ending at the anchor.
fn six_hours(harness: &Harness, step_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: harness.end_ms - 6 * multi_name_corpus::HOUR_MS,
        end_ms: harness.end_ms,
        step_ms,
        peer_view: None,
    }
}

/// Some statement of `r` is a pushed one: a run statement or a shape-A
/// statement.
fn assert_pushed_any(query: &str, step_ms: i64, routed: &Routed) {
    assert!(
        routed
            .stages
            .iter()
            .any(
                |(name, sql)| (name == "grouped_fetch" || name == "pushed_aggregate")
                    && sql.starts_with("WITH ")
            ),
        "{query} at step {step_ms}: nothing was pushed: {:?}",
        routed.stages
    );
    assert!(
        !routed.stages.iter().any(|(name, _)| name == "sample_fetch"),
        "{query} at step {step_ms}: a sample fetch was sent: {:?}",
        routed.stages
    );
}

/// One canonical answer line as a response body carries it: every NaN is
/// the text `NaN`, whatever its payload. The bits of any other value are
/// kept.
fn nan_as_text(line: &str) -> String {
    let chars: Vec<char> = line.chars().collect();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    while i < chars.len() {
        let run = chars[i..]
            .iter()
            .take_while(|c| c.is_ascii_hexdigit())
            .count();
        let bounded = (i == 0 || !chars[i - 1].is_alphanumeric())
            && chars.get(i + run).is_none_or(|c| !c.is_alphanumeric());
        if run == 16 && bounded {
            let token: String = chars[i..i + 16].iter().collect();
            match u64::from_str_radix(&token, 16) {
                Ok(bits) if f64::from_bits(bits).is_nan() => out.push_str("NaN"),
                _ => out.push_str(&token),
            }
            i += 16;
        } else if run > 0 {
            out.extend(&chars[i..i + run]);
            i += run;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

/// T1: the design's queries over multi-name selectors, plus `min`/`max`
/// over the NaN pair, at 60 s, 15 s and instant: the response bodies are
/// identical with the push on and off, and every query is pushed. A body
/// renders every NaN as `NaN`, so a NaN compares as one here; the payload
/// rule is T4's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_name_shapes_answer_identically() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t1");
    let harness = harness(&db, anchor, &multi_name_corpus::multi_name_corpus(anchor)).await;
    let mut queries: Vec<&str> = multi_name_corpus::QUERIES.to_vec();
    queries.extend([
        "min({__name__=~\"node_nan_.+\"})",
        "max({__name__=~\"node_nan_.+\"})",
    ]);
    let mut cases: Vec<(MetricQueryParams, &str)> = Vec::new();
    for params in [
        six_hours(&harness, 60_000),
        six_hours(&harness, 15_000),
        harness.instant(),
    ] {
        for query in &queries {
            cases.push((params.clone(), query));
        }
    }
    let hr = &harness;
    let compared = futures::stream::iter(&cases)
        .map(|(params, query)| async move {
            let (pushed, unpushed) = hr.both(query, params).await;
            assert_eq!(
                pushed
                    .answer
                    .iter()
                    .map(|l| nan_as_text(l))
                    .collect::<Vec<_>>(),
                unpushed
                    .answer
                    .iter()
                    .map(|l| nan_as_text(l))
                    .collect::<Vec<_>>(),
                "{query} at step {}: the response bodies differ",
                params.step_ms
            );
            assert_eq!(
                pushed.annotations, unpushed.annotations,
                "{query}: the annotations differ"
            );
            assert_pushed_any(query, params.step_ms, &pushed);
        })
        .buffer_unordered(PAIRS)
        .count()
        .await;
    assert_eq!(
        compared,
        3 * (multi_name_corpus::QUERIES.len() + 2),
        "every multi-name shape was compared"
    );
    harness.finish().await;
}

/// T4: members fold in `(metric_name, fingerprint)` order. Over several
/// names that differs from fingerprint order; `avg` of `irate` is the
/// compensated fold and `max` of the all-NaN hour answers the last
/// member's payload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_order_is_name_then_id() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t4");
    let harness = harness(&db, anchor, &multi_name_corpus::multi_name_corpus(anchor)).await;
    for params in [six_hours(&harness, 60_000), six_hours(&harness, 15_000)] {
        for query in [
            "avg(irate({__name__=~\"node_m27.*\"}[5m]))",
            "max({__name__=~\"node_nan_.+\"})",
        ] {
            let routed = harness.agree(query, &params).await;
            assert_pushed_any(query, params.step_ms, &routed);
        }
    }
    harness.finish().await;
}

/// T8: one histogram sample in a multi-name shape-A selector. The answer
/// is identical, explain names the decline, and the fallback is today's
/// multi-name fetch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_name_histograms_fall_back() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t8");
    let harness = harness(&db, anchor, &multi_name_corpus::multi_name_corpus(anchor)).await;
    let query = "sum(rate({__name__=~\"hmix_.+\"}[5m]))";
    for params in [harness.ten_minutes(15_000), harness.instant()] {
        let (pushed, unpushed) = harness.both(query, &params).await;
        assert_eq!(
            pushed.answer, unpushed.answer,
            "{query}: the answers differ"
        );
        assert_eq!(
            pushed.annotations, unpushed.annotations,
            "{query}: the annotations differ"
        );
        assert!(
            pushed_declines(&pushed)
                .iter()
                .any(|d| d.contains("HistogramSamples")),
            "{query}: {:?}",
            pushed.stages
        );
        let fetches = |routed: &Routed| -> Vec<(String, String)> {
            routed
                .stages
                .iter()
                .filter(|(name, _)| name == "sample_fetch" || name == "hist_sample_fetch")
                .cloned()
                .collect()
        };
        assert!(!fetches(&unpushed).is_empty());
        assert_eq!(
            fetches(&pushed),
            fetches(&unpushed),
            "{query}: the fallback is today's fetch"
        );
    }
    harness.finish().await;
}

/// T9: a multi-name node of one series a group is pushed (issue #989 step
/// P4a-2, T-P4a-7): one resolution, its runs read, the same answer; a cold
/// cache answers today's error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_name_declines_keep_todays_route() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t9");
    let harness = harness(&db, anchor, &multi_name_corpus::multi_name_corpus(anchor)).await;
    // node_m10 … node_m19 hold one series each: ten groups, ten series.
    let query = "count by (__name__)({__name__=~\"node_m1[0-9]\"})";
    let params = six_hours(&harness, 60_000);
    let (pushed, unpushed) = harness.both(query, &params).await;
    assert_eq!(
        pushed.answer, unpushed.answer,
        "{query}: the answers differ"
    );
    assert!(
        pushed
            .stages
            .iter()
            .any(|(name, _)| name == "grouped_fetch")
            && !pushed
                .stages
                .iter()
                .any(|(_, sql)| sql.starts_with("declined: ")),
        "{query}: not read by runs: {:?}",
        pushed.stages
    );
    assert_eq!(
        pushed
            .stages
            .iter()
            .filter(|(name, _)| name == "series_resolution")
            .count(),
        1,
        "{query}: one resolution: {:?}",
        pushed.stages
    );

    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    let expr = pulsus_promql::parser::parse(query).expect("parse");
    let mut errors = Vec::new();
    for push in [true, false] {
        let engine = MetricsEngine::new(
            ChClient::new(test_config(&db)).await.expect("connect"),
            Arc::clone(&cold),
            engine_config(&db),
        );
        let engine = if push { engine } else { engine.without_push() };
        errors.push(format!(
            "{:?}",
            engine.query(&no_tenant(), &expr, &params).await.err()
        ));
    }
    assert!(errors[0] != "None", "a cold cache answers an error");
    assert_eq!(
        errors[0], errors[1],
        "{query}: the cold-cache error differs"
    );
    harness.finish().await;
}

// ------------------------------------------------ issue #579 part 3

/// T10's first half: every pushed statement is part 3's form — the
/// samples gathered per series into arrays, placed over the steps by
/// where each falls on the grid (issue #913 part 5), summed by running
/// sums — and holds no window function, no per-element Kahan fold and no
/// sort of the samples with the step boundaries.
fn assert_by_id_shape(query: &str, routed: &Routed) {
    let statements = pushed_statements(routed);
    assert!(
        !statements.is_empty(),
        "{query}: no pushed_aggregate statement in {:?}",
        routed.stages
    );
    for statement in statements {
        for want in [
            "arraySort(arrayZip(groupArray(unix_milli)",
            "arrayWithConstant(z - a, x)",
            "arrayCumSum(",
        ] {
            assert!(
                statement.contains(want),
                "{query}: no `{want}` in {statement}"
            );
        }
        for unwanted in [
            "WINDOW w",
            "arrayFold((acc, x) -> (acc.1 + x",
            // The one sort by a key is of the falls, not the samples.
            "arraySort((x, k) -> k, arrayConcat(",
        ] {
            assert!(
                !statement.contains(unwanted),
                "{query}: `{unwanted}` in {statement}"
            );
        }
    }
}

/// The two queries of part 3's measurements.
const SCALE_QUERIES: [&str; 2] = [
    "sum(rate(cpu_seconds[5m]))",
    "sum by (mode) (rate(cpu_seconds[5m]))",
];

/// T1: 100,000 series, above the label cache's 50,000-series cap, so the
/// selector resolves by SQL: both queries are pushed and answer what the
/// push turned off answers, bit for bit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_thousand_series_push() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t1");
    let harness = harness_sql(&db, anchor, &scale_corpus_sql(anchor, 100_000, false)).await;
    let params = harness.ten_minutes(60_000);
    for (query, groups) in SCALE_QUERIES.iter().zip([1, 8]) {
        let routed = harness.agree(query, &params).await;
        assert_pushed(query, params.step_ms, &routed);
        assert_eq!(routed.answer.len(), groups, "{query}: {:?}", routed.answer);
    }
    harness.finish().await;
}

/// T3: with the push turned off, a selector above the cache's cap takes
/// the SQL route, and its label lookup reads by the ID statement rather
/// than a list of 100,000 IDs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_off_above_the_cache_cap() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t3");
    let harness = harness_sql(&db, anchor, &scale_corpus_sql(anchor, 100_000, false)).await;
    let params = harness.ten_minutes(60_000);
    let query = SCALE_QUERIES[0];
    let routed = Harness::run(&harness.unpushed, query, &params).await;
    assert_eq!(
        routed.answer.len(),
        1,
        "{query}: one series: {:?}",
        routed.answer
    );
    assert_eq!(
        routed.answer[0].matches(':').count(),
        11,
        "{query}: a point at each of the 11 steps: {:?}",
        routed.answer
    );
    harness.finish().await;
}

/// T4: 20,000 series, every grouping form and each aggregation and range
/// function the push answers: push on and off identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_thousand_series_by_and_without() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t4");
    let harness = harness_sql(&db, anchor, &scale_corpus_sql(anchor, 20_000, false)).await;
    let params = harness.ten_minutes(60_000);
    for query in [
        "sum by (mode) (rate(cpu_seconds[5m]))",
        "sum without (cpu) (rate(cpu_seconds[5m]))",
        "avg by (instance) (rate(cpu_seconds[5m]))",
        "max(irate(cpu_seconds[5m]))",
        "min(increase(cpu_seconds[5m]))",
        "count(rate(cpu_seconds[5m]))",
        "group by (mode) (rate(cpu_seconds[5m]))",
        "stddev by (mode) (rate(cpu_seconds[5m]))",
        "stdvar(irate(cpu_seconds[5m]))",
        "quantile by (mode) (0.95, rate(cpu_seconds[5m]))",
        "quantile(0.5, increase(cpu_seconds[5m]))",
    ] {
        let routed = harness.agree(query, &params).await;
        assert_pushed(query, params.step_ms, &routed);
        assert!(!routed.answer.is_empty(), "{query}");
    }
    harness.finish().await;
}

/// T5: 20,000 float series and one histogram series in the selector: the
/// statement counts the histogram samples and the push's fallback answers
/// as the push turned off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn histogram_fallback_above_the_cap() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t5");
    let harness = harness_sql(&db, anchor, &scale_corpus_sql(anchor, 20_000, true)).await;
    let params = harness.ten_minutes(60_000);
    for query in SCALE_QUERIES {
        let routed = harness.agree(query, &params).await;
        assert!(
            pushed_declines(&routed)
                .iter()
                .any(|d| d.contains("HistogramSamples")),
            "{query}: {:?}",
            routed.stages
        );
    }
    harness.finish().await;
}

/// **T-P6a-5 (issue #989 step P6a): which series and which histograms a
/// pushed fold sees.** A series registered after the cache's refresh is in
/// the answer where the statement looks its series up (a part of the
/// metric), and not where it lists the cache's (the whole metric); after a
/// refresh both routes have it. A histogram that a float replaces before
/// the next step costs a fold over the selector nothing: one statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_fold_sees_of_new_series_and_histograms() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p6a_t5");
    let harness = harness_sql(&db, anchor, &scale_corpus_sql(anchor, 64, false)).await;
    let params = harness.ten_minutes(60_000);
    let part = "rate(cpu_seconds{mode=\"user\"}[5m])";
    let folds = ["sum", "stddev", "stdvar", "quantile"];
    for statement in [
        "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT toUnixTimestamp64Milli(now64(3)), 2, metric_name, fingerprint + 1, \
                (SELECT t_end FROM p3_anchor) - h * 3600000, \
                '{\"cpu\":\"new\",\"instance\":\"host-0:9100\",\"mode\":\"user\"}', 0 \
         FROM p3_series ARRAY JOIN [0, 1] AS h WHERE s = 7",
        "INSERT INTO metric_samples (fingerprint, unix_milli, value) \
         SELECT fingerprint + 1, (SELECT t_end FROM p3_anchor) - 1200000 + k * 60000, toFloat64(k) * 5000 \
         FROM p3_series ARRAY JOIN range(20) AS k WHERE s = 7",
    ] {
        execute_all(&harness.admin, &[statement.to_string()]).await;
    }
    let mut seen = Vec::new();
    for agg in folds {
        let whole = harness
            .agree(&aggregated(agg, "", "rate(cpu_seconds[5m])"), &params)
            .await;
        assert_pushed(agg, params.step_ms, &whole);
        let (pushed, listed) = harness.both(&aggregated(agg, "", part), &params).await;
        assert_pushed(agg, params.step_ms, &pushed);
        assert!(!listed.answer.is_empty(), "{agg}: the cache's list answers");
        assert_eq!(
            pushed.answer, listed.answer,
            "{agg}: the new series counts from the next refresh"
        );
        seen.push(pushed.answer);
    }
    harness
        .cache
        .refresh_tenant(&no_tenant())
        .await
        .expect("refresh");
    for (agg, before) in folds.into_iter().zip(seen) {
        let after = harness.agree(&aggregated(agg, "", part), &params).await;
        assert_ne!(told(agg, &after.answer), told(agg, &before), "{agg}");
    }
    harness.finish().await;

    // `MIXED_METRIC`'s one histogram is 7 s after a step of 15 s, and its
    // series' next float is at the step after.
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p6a_t5h");
    let harness = self::harness(&db, anchor, &histogram_corpora(anchor)).await;
    let params = harness.ten_minutes(15_000);
    for agg in folds {
        let query = aggregated(agg, "", MIXED_METRIC);
        let routed = harness.agree(&query, &params).await;
        assert!(!routed.answer.is_empty(), "{query}");
        assert!(
            routed.annotations.is_empty(),
            "{query}: no step shows the histogram"
        );
        let sent: Vec<&str> = routed
            .stages
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| name.ends_with("_fetch"))
            .collect();
        assert_eq!(sent, ["grouped_fetch"], "{query}: {:?}", routed.stages);
    }
    harness.finish().await;
}

/// An answer as the test compares it. Which NaN a deviation or a quantile of
/// several NaN members is depends on the order the compiler gives a sum's
/// operands, and no response shows it: they are written `nan`. For the other
/// ops the bits stand.
fn told(agg: &str, answer: &[String]) -> Vec<String> {
    let nan = |bits: &str| u64::from_str_radix(bits, 16).is_ok_and(|b| f64::from_bits(b).is_nan());
    let one = |line: &String| -> String {
        let points = line
            .split(',')
            .map(|point| match point.rsplit_once([':', ' ']) {
                Some((at, bits)) if nan(bits) => format!("{at} nan"),
                _ => point.to_string(),
            });
        points.collect::<Vec<_>>().join(",")
    };
    match agg {
        "stddev" | "stdvar" | "quantile" => answer.iter().map(one).collect(),
        _ => answer.to_vec(),
    }
}

/// T10: the sample edges part 3's merge and dedup stages must keep:
/// scrape intervals from 5 to 75 s, a single-sample series, infinities,
/// NaN, stale markers, negative and `-0.` values, and every third series's
/// samples written again in another part. Every op over each function,
/// `sum` and `sum by`: the statement is part 3's, and push on and off
/// answer identically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sample_edges_answer_identically() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t10");
    let (fx, repeats) = sample_edge_corpus(anchor);
    let harness = harness(&db, anchor, &fx).await;
    seed_samples(&harness.admin, &repeats).await;
    let half_hour = |step_ms| pulsus_read::MetricQueryParams {
        start_ms: anchor - 1_800_000,
        end_ms: anchor,
        step_ms,
        peer_view: None,
    };
    for params in [half_hour(15_000), half_hour(60_000), harness.instant()] {
        for func in ["rate", "increase", "irate"] {
            for agg in AGGREGATIONS {
                for grouping in ["", "by (grp) "] {
                    let query =
                        aggregated(agg, grouping, &format!("{func}({SAMPLE_EDGE_METRIC}[5m])"));
                    let (pushed, unpushed) = harness.both(&query, &params).await;
                    assert_by_id_shape(&query, &pushed);
                    assert_eq!(
                        told(agg, &pushed.answer),
                        told(agg, &unpushed.answer),
                        "{query} at step {}: the pushed answer differs from the unpushed one",
                        params.step_ms
                    );
                    assert_eq!(
                        pushed.annotations, unpushed.annotations,
                        "{query}: the annotations differ"
                    );
                }
            }
        }
    }
    harness.finish().await;
}

/// `rate` over `samples`, ordered by time then value bits, at the step
/// ending `end` with a 5-minute range — the extrapolation every route
/// computes, written out — or `None` with fewer than two samples.
fn expected_rate(samples: &[(i64, f64)], end: i64) -> Option<f64> {
    let range = 300_000i64;
    let window: Vec<(i64, f64)> = samples
        .iter()
        .copied()
        .filter(|(t, _)| *t > end - range && *t <= end)
        .collect();
    if window.len() < 2 {
        return None;
    }
    let (t_f, y_f) = window[0];
    let (t_l, y_l) = window[window.len() - 1];
    let mut result = if y_f < 0.0 {
        (y_l - y_f) + 0.0
    } else {
        y_l - y_f
    };
    for pair in window.windows(2) {
        if pair[1].1 < pair[0].1 {
            result += pair[0].1;
        }
    }
    let count = window.len() as f64;
    let d_start_raw = (t_f - (end - range)) as f64 / 1000.;
    let d_end_raw = (end - t_l) as f64 / 1000.;
    let sampled = (t_l - t_f) as f64 / 1000.;
    let avg_dur = sampled / (count - 1.0);
    let threshold = avg_dur * 1.1;
    let d_start_1 = if d_start_raw >= threshold {
        avg_dur / 2.
    } else {
        d_start_raw
    };
    let d_zero = if result > 0. && y_f >= 0. {
        sampled * (y_f / result)
    } else {
        d_start_1
    };
    let d_start = if d_zero < d_start_1 {
        d_zero
    } else {
        d_start_1
    };
    let d_end = if d_end_raw >= threshold {
        avg_dur / 2.
    } else {
        d_end_raw
    };
    let factor = ((sampled + d_start + d_end) / sampled) / (range as f64 / 1000.);
    Some(result * factor)
}

/// T11: two different values at one millisecond, written in both orders
/// across two parts. The pushed answer is the same in ten runs and is
/// `rate` over the samples ordered by time then value bits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_time_samples_are_ordered_by_value_bits() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t11");
    let (first, second) = equal_time_corpus(anchor);
    let harness = harness(&db, anchor, &first).await;
    seed_samples(&harness.admin, &second).await;
    let params = harness.ten_minutes(60_000);
    let query = format!("sum by (series) (rate({EQUAL_TIME_METRIC}[5m]))");

    let mut want: Vec<String> = first
        .iter()
        .zip(&second)
        .map(|(seeded, added)| {
            let mut samples: Vec<(i64, f64)> = seeded
                .samples
                .iter()
                .chain(&added.samples)
                .copied()
                .collect();
            samples.sort_by_key(|(t, v)| (*t, v.to_bits()));
            let points: Vec<String> = (0..=(params.end_ms - params.start_ms) / params.step_ms)
                .filter_map(|step| {
                    let end = params.start_ms + step * params.step_ms;
                    expected_rate(&samples, end).map(|v| format!("{end}:{:016x}", v.to_bits()))
                })
                .collect();
            format!("{:?} {}", seeded.labels, points.join(","))
        })
        .collect();
    want.sort();

    for run in 0..10 {
        let pushed = Harness::run(&harness.pushed, &query, &params).await;
        assert_by_id_shape(&query, &pushed);
        assert_eq!(pushed.answer, want, "{query}: run {run}");
        // Issue #18 part 3: the route that evaluates in this process
        // reads the two values in the same order.
        let unpushed = Harness::run(&harness.unpushed, &query, &params).await;
        assert_eq!(unpushed.answer, want, "{query}: run {run}, unpushed");
    }
    harness.finish().await;
}

/// Issue #18 part 3: T11's corpus under `min` and `max` of the plain
/// instant selector. The pushed route answers them with the grouped
/// instant read, which picks each series' covering sample by its window
/// order; the unpushed route picks the last sample it read. Both read
/// two values at one millisecond in value-bits order, so the answers are
/// identical in ten runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_time_instant_min_max_agree() {
    skip_unless_live!();
    let anchor = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t11b");
    let (first, second) = equal_time_corpus(anchor);
    let harness = harness(&db, anchor, &first).await;
    seed_samples(&harness.admin, &second).await;
    // A 15 s step lands on every series' equal-millisecond pairs.
    let params = harness.ten_minutes(15_000);
    for agg in ["min", "max"] {
        let query = format!("{agg}({EQUAL_TIME_METRIC})");
        for run in 0..10 {
            let (pushed, unpushed) = harness.both(&query, &params).await;
            assert!(
                !pushed.answer.is_empty(),
                "{query}: run {run} answers something"
            );
            assert!(
                pushed
                    .stages
                    .iter()
                    .any(|(name, _)| name == "grouped_fetch"),
                "{query}: the grouped instant read is taken: {:?}",
                pushed.stages
            );
            assert_eq!(pushed.answer, unpushed.answer, "{query}: run {run}");
            assert_eq!(
                pushed.annotations, unpushed.annotations,
                "{query}: run {run}"
            );
        }
    }
    harness.finish().await;
}

// ------------------------------------------------ issue #913 part 5

/// L2: the window edges. `window_edge_corpus` puts samples on and beside
/// the step ends and window starts, so a step placed one bucket off
/// changes an answer.
///
/// (a) Every grid, range function and aggregation: the statement is
/// part 5's, and push on and off answer identically. (b) `s="5"` has a
/// sample every 30 s rising by 1, so a `[2m]` window holds 4 samples 90 s
/// apart with 30 s of edges, `3 × 120 / 90 / 120`: `rate` is 1/30 at
/// every step, whether or not the step ends on a sample. (c) A `[30s]`
/// window ending on an `s="5"` sample holds that sample alone: no series.
/// (d) `s="4"`'s one sample answers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_window_edges_answer_identically() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p5_l2");
    let (first, second) = window_edge_corpus(anchor);
    let harness = harness(&db, anchor, &first).await;
    seed_samples(&harness.admin, &second).await;
    let edge = anchor - 60_000;
    let range = |span_ms: i64, step_ms: i64| MetricQueryParams {
        start_ms: edge - span_ms,
        end_ms: edge,
        step_ms,
        peer_view: None,
    };
    let hour = |step_ms: i64| range(3_600_000, step_ms);
    let grids = [
        (hour(30_000), "2m"),
        (hour(45_000), "2m"),
        (hour(60_000), "30s"),
        (hour(7_000), "1m"),
        (hour(15_000), "5m"),
        (hour(600_000), "10m"),
        (hour(30_000), "90s"),
        (hour(30_000), "1h"),
        (range(600_000, 1_000), "1m"),
        (range(0, 0), "2m"),
    ];
    let mut compared = 0;
    for (params, range_text) in &grids {
        for func in ["rate", "irate", "increase"] {
            for agg in ["sum by (s)", "max", "avg"] {
                let query = format!("{agg} ({func}({WINDOW_EDGE_METRIC}[{range_text}]))");
                let (pushed, unpushed) = harness.both(&query, params).await;
                assert_by_id_shape(&query, &pushed);
                assert_eq!(
                    pushed.answer, unpushed.answer,
                    "{query} at step {}: the pushed answer differs from the unpushed one",
                    params.step_ms
                );
                assert_eq!(
                    pushed.annotations, unpushed.annotations,
                    "{query}: the annotations differ"
                );
                if agg == "sum by (s)" {
                    assert!(
                        !pushed.answer.iter().any(|l| l.contains(r#"("s", "4")"#)),
                        "{query} at step {}: s=4 has one sample: {:?}",
                        params.step_ms,
                        pushed.answer
                    );
                }
                compared += 1;
            }
        }
    }
    assert_eq!(
        compared, 90,
        "every grid, function and aggregation was compared"
    );

    // The series a window's hours select: `s=10` is active only in the
    // first of two adjacent hours, `s=11` only in the second.
    let h0 = window_edge_hours(anchor);
    let filters = [pulsus_read::DiscoveryFilter {
        metric_name: Some(WINDOW_EDGE_METRIC.to_string()),
        name_matchers: Vec::new(),
        matchers: vec![pulsus_read::LabelMatcher {
            key: "s".to_string(),
            op: pulsus_read::MatchOp::Re,
            value: "1[01]".to_string(),
        }],
    }];
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
    for (start, want) in [(h0, "10"), (h0 + 3_600_000, "11")] {
        let window = pulsus_read::DataWindow {
            start_ms: start,
            end_ms: start + 3_600_000 - 1,
        };
        let found = harness
            .pushed
            .series(&tenant, &filters, window)
            .await
            .unwrap_or_else(|e| panic!("series for the hour at {start}: {e:?}"));
        let ids: Vec<&str> = found
            .iter()
            .filter_map(|labels| labels.iter().find(|(k, _)| k == "s"))
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(ids, [want], "the series active in the hour at {start}");
    }

    let query = format!(r#"sum by (s) (rate({WINDOW_EDGE_METRIC}{{s="5"}}[2m]))"#);
    for step_ms in [30_000, 45_000, 7_000] {
        let params = hour(step_ms);
        let routed = harness.agree(&query, &params).await;
        assert_by_id_shape(&query, &routed);
        assert_eq!(
            routed.answer.len(),
            1,
            "{query} at step {step_ms}: {:?}",
            routed.answer
        );
        let (_, points) = routed.answer[0]
            .rsplit_once(' ')
            .expect("labels and points");
        let points: Vec<(i64, f64)> = points
            .split(',')
            .map(|pt| {
                let (ts, bits) = pt.split_once(':').expect("time:bits");
                (
                    ts.parse().expect("time"),
                    f64::from_bits(u64::from_str_radix(bits, 16).expect("bits")),
                )
            })
            .collect();
        let steps = (params.end_ms - params.start_ms) / step_ms + 1;
        assert_eq!(
            points.len() as i64,
            steps,
            "{query} at step {step_ms}: a point at every step"
        );
        for (ts, value) in points {
            assert!(
                ((value - 1.0 / 30.0) * 30.0).abs() <= 1e-12,
                "{query} at step {step_ms}, {ts}: {value} is not 1/30"
            );
        }
    }

    let query = format!(r#"sum by (s) (rate({WINDOW_EDGE_METRIC}{{s="5"}}[30s]))"#);
    let routed = harness.agree(&query, &hour(60_000)).await;
    assert_by_id_shape(&query, &routed);
    assert!(
        routed.answer.is_empty(),
        "{query} at step 60000: one sample in every window: {:?}",
        routed.answer
    );
    harness.finish().await;
}

/// Issue #989 step P7a: each range function ClickHouse computes, over `X`,
/// and how far the pushed answer may be from the evaluator's: `None`, equal
/// to the bit; else, for the six that may differ, a part of a size, which is
/// made of the largest reading and the window's seconds.
type Size = fn(f64, f64) -> f64;
const RANGE_FUNCTIONS: [(&str, Option<(f64, Size)>); 18] = [
    ("max_over_time(X)", None),
    ("min_over_time(X)", None),
    ("sum_over_time(X)", None),
    ("count_over_time(X)", None),
    ("last_over_time(X)", None),
    ("present_over_time(X)", None),
    ("quantile_over_time(0.9, X)", None),
    ("quantile_over_time(0, X)", None),
    ("changes(X)", None),
    ("resets(X)", None),
    ("idelta(X)", None),
    ("avg_over_time(X)", Some((1e-14, |largest, _| largest))),
    ("stddev_over_time(X)", Some((1e-14, |largest, _| largest))),
    (
        "stdvar_over_time(X)",
        Some((1e-14, |largest, _| largest * largest)),
    ),
    ("delta(X)", Some((1e-14, |largest, _| largest))),
    (
        "deriv(X)",
        Some((1e-12, |largest, seconds| largest / seconds)),
    ),
    (
        "predict_linear(X, 600)",
        Some((1e-11, |largest, seconds| largest * (1. + 600. / seconds))),
    ),
    (
        "predict_linear(X, -0.5)",
        Some((1e-11, |largest, _| largest)),
    ),
];

/// The labels of [`canonical_ordered`]'s line, and each value by its time.
fn points_of(line: &str) -> (&str, Vec<(&str, f64)>) {
    let (labels, points) = line.rsplit_once(' ').expect("labels and points");
    let value = |bits: &str| f64::from_bits(u64::from_str_radix(bits, 16).expect("bits"));
    let points = points
        .split(',')
        .filter(|point| !point.is_empty())
        .map(|point| match point.split_once(':') {
            Some((at, bits)) => (at, value(bits)),
            None => ("", value(point)),
        })
        .collect();
    (labels, points)
}

/// Where `got` is not `want`, line by line in order: the same labels and
/// times, NaN for NaN, an infinity for the same one, and any other value
/// within `allowed` of its own; to the bit where that is `None`. Gives the
/// farthest one as a part of `allowed`.
fn apart(got: &[String], want: &[String], allowed: Option<f64>) -> Result<f64, String> {
    let Some(allowed) = allowed else {
        let differ = got.iter().zip(want).find(|(got, want)| got != want);
        return match (got.len() == want.len(), differ) {
            (true, None) => Ok(0.0),
            (_, differ) => Err(format!(
                "{} and {} series: {differ:?}",
                got.len(),
                want.len()
            )),
        };
    };
    if got.len() != want.len() {
        return Err(format!("{} and {} series", got.len(), want.len()));
    }
    let mut farthest = 0f64;
    for (got, want) in got.iter().zip(want) {
        let ((labels, got), (want_labels, want)) = (points_of(got), points_of(want));
        if labels != want_labels || got.len() != want.len() {
            return Err(format!(
                "{labels} {}, {want_labels} {}",
                got.len(),
                want.len()
            ));
        }
        for ((at, got), (want_at, want)) in got.into_iter().zip(want) {
            let alike = got == want || got.is_nan() && want.is_nan();
            let far = if alike {
                0.0
            } else {
                (got - want).abs() / allowed
            };
            if at != want_at || far.is_nan() || far > 1.0 {
                return Err(format!(
                    "{labels} at {at}: {got:?}, not {want:?} at {want_at}"
                ));
            }
            farthest = farthest.max(far);
        }
    }
    Ok(farthest)
}

/// The largest finite reading of `metric` in `corpus`.
fn largest_of(corpus: &[SeedSeries], metric: &str, series: Option<&str>) -> f64 {
    corpus
        .iter()
        .filter(|one| one.metric == metric)
        .filter(|one| {
            series.is_none_or(|series| one.labels.iter().any(|(_, label)| label == series))
        })
        .flat_map(|one| &one.samples)
        .map(|(_, reading)| reading.abs())
        .filter(|reading| reading.is_finite())
        .fold(0.0, f64::max)
}

/// **T-P7a-L1** (issue #989 step P7a): each function's steps, series by
/// series, are the evaluator's: ten to the bit, six within their last digits.
/// The window-edge corpus has samples on, and 1 ms beside, window starts and
/// step ends, NaN, `+Inf`, `-0`, a stale marker, a lone sample and samples
/// twice over; the gauges have ordinary fractions. Windows shorter than the
/// step and longer; with no sample, one, and hundreds. The series that holds
/// two values at one time is T-P7a-L3's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p7a_l1_each_range_function_answers_as_in_process() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p7a_l1");
    let (mut first, second) = window_edge_corpus(anchor);
    first.extend(gauge_corpus(anchor));
    let harness = harness(&db, anchor, &first).await;
    seed_samples(&harness.admin, &second).await;
    let edge = anchor - 60_000;
    let mut cases = Vec::new();
    for metric in [GAUGE_METRIC, WINDOW_EDGE_METRIC] {
        for series in ["0", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"] {
            let largest = largest_of(&first, metric, Some(series));
            if largest == 0.0 {
                continue;
            }
            for (inside, unit) in RANGE_FUNCTIONS {
                for (range_ms, span_ms, step_ms) in [
                    (120_000, 3_600_000, 30_000),
                    (30_000, 3_600_000, 60_000),
                    (60_000, 3_600_000, 7_000),
                    (300_000, 3_600_000, 15_000),
                    (3_600_000, 3_600_000, 30_000),
                    (60_000, 600_000, 1_000),
                    (90_000, 3_600_000, 600_000),
                    (300_000, 0, 0),
                    // 64.1 and 1.001 are floats a little below them.
                    (64_100, 600_000, 1_001),
                ] {
                    let params = MetricQueryParams {
                        start_ms: edge - span_ms,
                        end_ms: edge,
                        step_ms,
                        peer_view: None,
                    };
                    let range = format!("{metric}{{s=\"{series}\"}}[{range_ms}ms]");
                    let query = format!("max by (s) ({})", inside.replace('X', &range));
                    let allowed =
                        unit.map(|(part, size)| part * size(largest, range_ms as f64 / 1_000.));
                    cases.push((query, params, inside, allowed));
                }
            }
        }
    }
    let harness_ref = &harness;
    let answers: Vec<_> = futures::stream::iter(&cases)
        .map(|(query, params, inside, allowed)| async move {
            let (pushed, evaluated) = harness_ref.both(query, params).await;
            let one = !pushed_statements(&pushed).is_empty();
            let far = apart(&pushed.answer, &evaluated.answer, *allowed);
            let far = match (one, pushed.annotations == evaluated.annotations) {
                (true, true) => far,
                told => Err(format!("pushed, notes alike: {told:?}")),
            };
            let far = far.map_err(|why| format!("{query} step {}: {why}", params.step_ms));
            let far = far.map(|far| (far, format!("{query} step {}", params.step_ms)));
            (*inside, far, evaluated.answer.is_empty())
        })
        .buffer_unordered(PAIRS)
        .collect()
        .await;
    harness.finish().await;
    let empty = answers.iter().filter(|(_, _, empty)| *empty).count();
    let failed: Vec<&String> = answers
        .iter()
        .filter_map(|(_, far, _)| far.as_ref().err())
        .collect();
    for (inside, unit) in RANGE_FUNCTIONS {
        let of = answers.iter().filter(|(one, _, _)| *one == inside);
        let far = of.filter_map(|(_, far, _)| far.as_ref().ok()).fold(
            (0f64, ""),
            |most, (far, query)| {
                if *far > most.0 {
                    (*far, query.as_str())
                } else {
                    most
                }
            },
        );
        if let Some((part, _)) = unit {
            println!(
                "T-P7a-L1: {inside}: {:.1e} of its size, {}",
                far.0 * part,
                far.1
            );
        }
    }
    println!("T-P7a-L1: {} requests, {empty} with no series", cases.len());
    assert!(
        empty * 5 < cases.len(),
        "{empty} of {} have no series",
        cases.len()
    );
    assert!(
        failed.is_empty(),
        "{} failed: {:#?}",
        failed.len(),
        &failed[..failed.len().min(20)]
    );
}

/// **T-P7a-L2**: each function under each aggregation and grouping, and
/// beside another in one node, answers as in process: labels listed by the
/// label cache and looked up, a selector with no metric name, `offset` and
/// `@`, two tenants of
/// which the second holds each value three times over. A node over histogram
/// samples is read in, the evaluator's annotations with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p7a_l2_each_form_answers_as_in_process() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p7a_l2");
    let (mut first, _) = window_edge_corpus(anchor);
    first.extend(gauge_corpus(anchor));
    first.extend(histogram_corpora(anchor));
    let harness = harness(&db, anchor, &first).await;
    let copy = |table: &str, value: &str| {
        format!("INSERT INTO {table} SELECT * REPLACE ('t2' AS org_id{value}) FROM {table}")
    };
    execute_all(
        &harness.admin,
        &[
            copy("metric_samples", ", value * 3 AS value"),
            copy("metric_hist_samples", ""),
            copy("metric_series", ""),
            copy("metric_labels", ""),
            copy("metric_label_index", ""),
            copy("metric_label_values", ""),
        ],
    )
    .await;
    let client = || async { ChClient::new(test_config(&db)).await.expect("connect") };
    let [held, cold] =
        [client().await, client().await].map(|to| Arc::new(LabelCache::new(to, cache_config(&db))));
    let tenants = [None, Some(http::HeaderValue::from_static("t2"))]
        .map(|org| pulsus_model::Tenant::from_header(org.as_ref(), false).expect("a tenant"));
    for tenant in &tenants {
        held.refresh_tenant(tenant).await.expect("refresh");
    }
    let listed = MetricsEngine::new(client().await, Arc::clone(&held), engine_config(&db));
    let looked_up = MetricsEngine::new(client().await, cold, engine_config(&db));
    let in_process = MetricsEngine::new(client().await, held, engine_config(&db)).without_push();
    let edge = anchor - 60_000;
    let mut cases = Vec::new();
    for (inside, unit) in RANGE_FUNCTIONS {
        let of = |selector: &str| inside.replace('X', selector);
        for (metric, seconds) in [(WINDOW_EDGE_METRIC, 120), (GAUGE_METRIC, 300)] {
            let range = format!("{metric}[{seconds}s]");
            let pinned = format!("{range} @ {}", (edge - 500_000) as f64 / 1_000.);
            let one = of(&range);
            // Twelve series at most, the second tenant's readings three
            // times the first's; `rate` beside one adds its own nothing.
            let sum = 36. * largest_of(&first, metric, None);
            let sum = unit.map(|(part, size)| part * size(sum, seconds.into()));
            let whole = unit.map(|_| 0.0);
            for (query, allowed) in [
                (format!("sum({one})"), sum),
                (format!("avg by (grp) ({one})"), sum),
                (format!("min without (s) ({one})"), sum),
                (format!("max by (s) ({one})"), sum),
                (format!("count({one})"), whole),
                (format!("group by (s) ({one})"), whole),
                // A name written over the answer.
                (
                    format!(
                        "label_replace(max by (s) ({one}), \"__name__\", \"n\", \"s\", \".*\")"
                    ),
                    sum,
                ),
                (format!("sum by (s) ({one} - rate({range}))"), sum),
                (format!("sum(irate({range}) + {one})"), sum),
                (format!("sum by (s) ({one} * -0.5 + 1)"), sum),
                (format!("count({one} > 0.5)"), whole),
                (format!("sum by (s) ({one} + on (s) rate({range}))"), sum),
                (
                    format!("sum by (s) ({one} - on (s) group_left irate({range}))"),
                    sum,
                ),
                // Beside whole numbers: next to 0 a last digit would show.
                (
                    format!("max by (s) ({one} >= bool count_over_time({range}))"),
                    whole,
                ),
                (
                    format!(
                        "sum({})",
                        of(&format!("{{__name__=~\"{metric}|gone\"}}[{seconds}s]"))
                    ),
                    sum,
                ),
                (format!("max by (s) ({one} - {one})"), sum),
                (
                    format!("sum({})", of(&format!("{{s=\"6\"}}[{seconds}s]"))),
                    sum,
                ),
                (format!("quantile by (grp) (0.9, {one})"), sum),
                // Read at an earlier time; both sides, at two times.
                (
                    format!("max by (s) ({})", of(&format!("{range} offset 50s"))),
                    sum,
                ),
                (
                    format!(
                        "sum by (s) ({} - rate({range} offset -20s))",
                        of(&format!("{range} offset 50s"))
                    ),
                    sum,
                ),
                (format!("max by (s) ({})", of(&pinned)), sum),
                (format!("sum by (s) ({} - rate({range}))", of(&pinned)), sum),
            ] {
                for (span_ms, step_ms) in [(3_600_000, 45_000), (0, 0)] {
                    cases.push((query.clone(), span_ms, step_ms, allowed));
                }
            }
        }
        for query in [
            format!("sum({})", of(&format!("{MIXED_METRIC}[5m]"))),
            format!(
                "sum by (series) ({})",
                of(&format!("{HIST_ONLY_METRIC}[5m]"))
            ),
            format!(
                "sum({} - rate({MIXED_METRIC}[5m]))",
                of(&format!("{MIXED_METRIC}[5m]"))
            ),
        ] {
            cases.push((query, 3_600_000, 45_000, None));
        }
    }
    let engines = [&listed, &looked_up, &in_process];
    let tenants = &tenants;
    let answers: Vec<_> = futures::stream::iter(&cases)
        .map(|(query, span_ms, step_ms, allowed)| async move {
            let expr = pulsus_promql::parse(query).expect("parse");
            let params = MetricQueryParams {
                start_ms: edge - span_ms,
                end_ms: edge,
                step_ms: *step_ms,
                peer_view: None,
            };
            let histograms = query.contains(HIST_ONLY_METRIC) || query.contains(MIXED_METRIC);
            // Each step is another distance from the time `@` names.
            let ahead = query.contains("predict_linear") && query.contains(" @ ") && *step_ms > 0;
            let read_in = histograms || ahead;
            // A cache that holds nothing refuses a regex over names, for
            // `rate` as for any function.
            let engines = if query.contains("__name__=~") {
                [engines[0], engines[0], engines[2]]
            } else {
                engines
            };
            let mut failed = Vec::new();
            let mut told = Vec::new();
            for tenant in tenants {
                let answers = futures::future::join_all(engines.map(|engine| {
                    let (expr, params) = (&expr, &params);
                    async move {
                        let (result, annotations, explain) = engine
                            .query_explained(tenant, expr, params)
                            .await
                            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
                        let nodes = explain.stages.iter().filter(|stage| {
                            stage.name == "pushed_aggregate"
                        });
                        let declined = nodes.clone().any(|stage| stage.sql.starts_with("declined"));
                        (
                            canonical_ordered(&result),
                            annotations.base_messages(),
                            nodes.count() > 0 && !declined,
                        )
                    }
                }))
                .await;
                let (want, notes, _) = &answers[2];
                for (state, (got, got_notes, pushed)) in ["listed", "looked up"].iter().zip(&answers) {
                    let far = apart(got, want, *allowed);
                    if far.is_err() || got_notes != notes || *pushed == read_in {
                        failed.push(format!(
                            "{query} step {step_ms}, {state}: {far:?}, pushed {pushed}, notes {got_notes:?} and {notes:?}"
                        ));
                    }
                }
                told.push((want.clone(), notes.clone()));
            }
            (failed, told[0] != told[1], histograms && told[0].1 != (vec![], vec![]))
        })
        .buffer_unordered(PAIRS)
        .collect()
        .await;
    harness.finish().await;
    let apart = answers.iter().filter(|(_, apart, _)| *apart).count();
    let noted = answers.iter().filter(|(_, _, noted)| *noted).count();
    let failed: Vec<&String> = answers.iter().flat_map(|(failed, _, _)| failed).collect();
    println!(
        "T-P7a-L2: {} requests, {apart} not alike for the tenants, {noted} with notes",
        cases.len()
    );
    assert!(
        failed.is_empty(),
        "{} failed: {:#?}",
        failed.len(),
        &failed[..failed.len().min(20)]
    );
    assert!(apart * 2 > cases.len(), "{apart} apart");
    assert!(noted > 10, "{noted} noted");
}

/// **T-P7a-L3**: the inputs on which a function that is otherwise the
/// evaluator's to the bit is not, one row each: the evaluator's answer, then
/// the pushed one. A row whose two answers became alike is one to strike off
/// the declared list. Beside them, inputs near those that do agree.
#[tokio::test]
async fn t_p7a_l3_the_declared_inputs() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p7a_l3");
    let huge = f64::MAX;
    // Seconds before the last of two steps 20 s apart, and the reading.
    let rows: [(&str, &[(i64, f64)]); 10] = [
        ("still", &[(37, 0.7), (22, 0.7), (7, 0.7)]),
        ("peak", &[(37, 0.1), (22, 0.3), (7, 0.1)]),
        ("whole", &[(37, 7.0), (22, 7.0), (7, 7.0)]),
        ("tenths", &[(30, 0.1), (15, 0.1), (10, 0.1)]),
        ("zeros", &[(30, 0.0), (15, -0.0), (10, 0.0)]),
        ("signs", &[(30, -0.0), (10, 0.0)]),
        ("returns", &[(30, huge), (15, huge), (10, -huge)]),
        ("beside", &[(30, 1.0), (15, 2.0), (10, f64::INFINITY)]),
        ("twice", &[(30, 1.0), (15, 5.0), (15, 9.0), (10, 6.0)]),
        ("same", &[(30, 1.0), (15, 5.0), (15, 5.0), (10, 6.0)]),
    ];
    let corpus: Vec<SeedSeries> = rows
        .iter()
        .enumerate()
        .map(|(i, (name, samples))| SeedSeries {
            fp: 0x5798_0000_0000_0000_0000_0000_0000_0000 | i as u128,
            metric: "declared".to_string(),
            labels: vec![("s".to_string(), name.to_string())],
            samples: samples
                .iter()
                .map(|(before, value)| (anchor - before * 1_000, *value))
                .collect(),
            hist: Vec::new(),
        })
        .collect();
    let harness = harness(&db, anchor, &corpus).await;
    let params = MetricQueryParams {
        start_ms: anchor - 20_000,
        end_ms: anchor,
        step_ms: 20_000,
        peer_view: None,
    };
    let mut told = Vec::new();
    for (series, inside) in [
        ("tenths", "avg_over_time(X)"),
        ("tenths", "1 / (avg_over_time(X) - 0.1)"),
        // The last digit decides whether there is a series at all.
        ("tenths", "avg_over_time(X) == 0.1"),
        ("tenths", "avg_over_time(X) > 0.1"),
        ("still", "deriv(X) != 0"),
        ("peak", "deriv(X) != 0"),
        ("still", "avg_over_time(X) != 0.7"),
        ("still", "predict_linear(X, 3600) != 0.7"),
        ("still", "stddev_over_time(X) != 0"),
        ("still", "delta(X) != 0"),
        ("whole", "avg_over_time(X) != 7"),
        ("whole", "deriv(X) != 0"),
        ("whole", "predict_linear(X, 3600) != 7"),
        ("whole", "stddev_over_time(X) != 0"),
        ("signs", "max_over_time(X)"),
        ("signs", "min_over_time(X)"),
        ("returns", "sum_over_time(X)"),
        ("beside", "quantile_over_time(0.5, X)"),
        ("beside", "quantile_over_time(1, X)"),
        ("twice", "count_over_time(X)"),
        ("twice", "sum_over_time(X)"),
        ("twice", "changes(X)"),
        ("twice", "resets(X)"),
        ("zeros", "changes(X)"),
        ("beside", "quantile_over_time(0.9, X)"),
        ("beside", "avg_over_time(X)"),
        ("twice", "max_over_time(X)"),
        ("same", "count_over_time(X)"),
        ("same", "sum_over_time(X)"),
    ] {
        let of = inside.replace('X', &format!("declared{{s=\"{series}\"}}[1m]"));
        let (pushed, evaluated) = harness.both(&format!("max by (s) ({of})"), &params).await;
        assert!(
            !pushed_statements(&pushed).is_empty(),
            "{of}: {:?}",
            pushed.stages
        );
        let last = |routed: &Routed| {
            let points = routed.answer.first().map(|line| points_of(line).1);
            let last = points.and_then(|points| points.last().copied());
            let value = last
                .filter(|(at, _)| *at == anchor.to_string())
                .map(|(_, value)| value);
            value.map_or("no series".to_string(), |value| format!("{value:?}"))
        };
        let (want, got) = (last(&evaluated), last(&pushed));
        told.push(format!("{series} {inside}: {want} {got}"));
    }
    harness.finish().await;
    let want = [
        "tenths avg_over_time(X): 0.1 0.10000000000000002",
        "tenths 1 / (avg_over_time(X) - 0.1): inf 7.205759403792794e16",
        "tenths avg_over_time(X) == 0.1: 0.1 no series",
        "tenths avg_over_time(X) > 0.1: no series 0.10000000000000002",
        "still deriv(X) != 0: no series no series",
        "peak deriv(X) != 0: no series -5.052748343182934e-19",
        "still avg_over_time(X) != 0.7: no series 0.6999999999999998",
        "still predict_linear(X, 3600) != 0.7: no series no series",
        "still stddev_over_time(X) != 0: no series no series",
        "still delta(X) != 0: no series no series",
        // Whole readings agree.
        "whole avg_over_time(X) != 7: no series no series",
        "whole deriv(X) != 0: no series no series",
        "whole predict_linear(X, 3600) != 7: no series no series",
        "whole stddev_over_time(X) != 0: no series no series",
        "signs max_over_time(X): -0.0 0.0",
        "signs min_over_time(X): -0.0 0.0",
        "returns sum_over_time(X): inf 1.7976931348623157e308",
        "beside quantile_over_time(0.5, X): NaN 2.0",
        "beside quantile_over_time(1, X): NaN inf",
        "twice count_over_time(X): 4.0 3.0",
        "twice sum_over_time(X): 21.0 16.0",
        "twice changes(X): 3.0 2.0",
        // These agree.
        "twice resets(X): 1.0 1.0",
        "zeros changes(X): 0.0 0.0",
        "beside quantile_over_time(0.9, X): inf inf",
        "beside avg_over_time(X): inf inf",
        "twice max_over_time(X): 9.0 9.0",
        "same count_over_time(X): 3.0 3.0",
        "same sum_over_time(X): 12.0 12.0",
    ];
    assert_eq!(told, want);
}

/// **T-P7a-L8**: a function that gives a reading as it stands keeps the
/// labels that go with the metric's name, and any other, or a number applied
/// to it, drops them.
#[tokio::test(flavor = "multi_thread")]
async fn t_p7a_l8_a_reading_keeps_the_labels_of_the_name() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p7a_l8");
    let labelled = SeedSeries {
        fp: 0x5798_0000_0000_0000_0000_0000_0000_0001,
        metric: "named".to_string(),
        labels: vec![("__unit__".to_string(), "bytes".to_string())],
        samples: vec![(anchor - 30_000, 1.0), (anchor - 10_000, 2.0)],
        hist: Vec::new(),
    };
    let harness = harness(&db, anchor, &[labelled]).await;
    let params = MetricQueryParams {
        start_ms: anchor,
        end_ms: anchor,
        step_ms: 0,
        peer_view: None,
    };
    let mut told = Vec::new();
    for inside in [
        "last_over_time(named[1m])",
        "last_over_time(named[1m]) * 1",
        "max_over_time(named[1m])",
    ] {
        let query = format!("max by (__unit__) ({inside})");
        let (pushed, evaluated) = harness.both(&query, &params).await;
        assert!(!pushed_statements(&pushed).is_empty(), "{query}");
        assert_eq!(pushed.answer, evaluated.answer, "{query}");
        let line = pushed.answer.first().expect("a series");
        told.push((inside, line.contains("bytes")));
    }
    harness.finish().await;
    let kept: Vec<bool> = told.iter().map(|(_, kept)| *kept).collect();
    assert_eq!(kept, [true, false, false], "{told:?}");
}

/// **T-restarts-1**: a series' falls count in the steps whose window holds
/// them, each once and in their order: `rate`, `increase` and `irate`, alone,
/// grouped and joined, and shifted by `offset` and `@`, answer to the bit as
/// in process. The series fall never, once an hour, every five minutes, at
/// random samples, about every other one (one series with fractions far apart
/// in size, where the order of adding shows, one through 0), on and 1 ms
/// beside a window's ends, and beside NaN, `+Inf`, stale markers and equal
/// times. Labels listed and looked up; a second tenant holds
/// each value negated, so it falls where the first rises.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_restarts_1_each_fall_counts_in_the_steps_that_hold_it() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_restarts");
    let mut random = pushed_rate_corpus::Rng::new(989);
    let stale = f64::from_bits(9_218_868_437_227_405_314);
    let from = anchor - 4 * 3_600_000;
    let mut series: Vec<Vec<(i64, f64)>> = vec![Vec::new(); 9];
    for index in 0..=4 * 240i64 {
        let time = from + index * 15_000;
        let count = index as f64;
        series[0].push((time, 1.5 * count));
        series[1].push((time, ((index + 97) % 240) as f64 * 0.1));
        series[2].push((time, (index % 20) as f64 * 40.0));
        series[3].push((time, random.uniform(0.0, 100.0)));
        let size = if index % 7 == 0 { 1e16 } else { 1.0 };
        series[4].push((time, random.uniform(0.1, 0.9) * size));
        series[5].push((time, random.uniform(-50.0, 50.0)));
        // At each whole minute, or 1 ms to a side of it, a rise; a fall in the
        // second tenant, whose values are negated.
        let beside = time + index / 4 % 3 - 1;
        series[6].push((beside, (3 - index % 4) as f64 + 0.3));
        let value = match index % 23 {
            5 => f64::NAN,
            11 => stale,
            17 if index > 800 => f64::INFINITY,
            _ => random.uniform(0.0, 9.0),
        };
        series[7].push((time, value));
        series[8].push((time, (index % 5) as f64));
        if index % 3 == 0 {
            series[8].push((time, (index % 5) as f64 + 0.5));
        }
    }
    let corpus: Vec<SeedSeries> = series
        .into_iter()
        .enumerate()
        .map(|(number, samples)| SeedSeries {
            fp: 0x5799_0000_0000_0000_0000_0000_0000_0000 | number as u128,
            metric: "falls_total".to_string(),
            labels: vec![
                ("s".to_string(), number.to_string()),
                ("grp".to_string(), (number % 2).to_string()),
            ],
            samples,
            hist: Vec::new(),
        })
        .collect();
    let harness = harness(&db, anchor, &corpus).await;
    let copies = [
        "metric_samples",
        "metric_series",
        "metric_labels",
        "metric_label_index",
        "metric_label_values",
    ]
    .map(|table| {
        let value = if table == "metric_samples" {
            ", -value AS value"
        } else {
            ""
        };
        format!("INSERT INTO {table} SELECT * REPLACE ('t2' AS org_id{value}) FROM {table}")
    });
    execute_all(&harness.admin, &copies).await;
    let tenants = [None, Some(http::HeaderValue::from_static("t2"))]
        .map(|org| pulsus_model::Tenant::from_header(org.as_ref(), false).expect("a tenant"));
    let client = || async { ChClient::new(test_config(&db)).await.expect("connect") };
    let [held, cold] =
        [client().await, client().await].map(|to| Arc::new(LabelCache::new(to, cache_config(&db))));
    for tenant in &tenants {
        held.refresh_tenant(tenant).await.expect("refresh");
    }
    let engines = [
        MetricsEngine::new(client().await, Arc::clone(&held), engine_config(&db)),
        MetricsEngine::new(client().await, cold, engine_config(&db)),
        MetricsEngine::new(client().await, held, engine_config(&db)).without_push(),
    ];
    let grids: [(i64, i64, i64); 9] = [
        (300_000, 3_600_000, 15_000),
        (60_000, 1_200_000, 1_000),
        // Windows apart: a fall between two is in none.
        (90_000, 3_600_000, 600_000),
        (30_000, 3_600_000, 60_000),
        (3_600_000, 3_600_000, 60_000),
        // Longer than the grid.
        (7_200_000, 1_200_000, 30_000),
        (60_001, 1_200_000, 7_001),
        (300_000, 0, 0),
        (7_200_000, 0, 0),
    ];
    let edge = anchor - 60_000;
    let mut cases = Vec::new();
    for (range_ms, span_ms, step_ms) in grids {
        let of = |name: &str| format!("{name}(falls_total[{range_ms}ms])");
        for name in ["rate", "increase", "irate"] {
            for query in [
                format!("max by (s) ({})", of(name)),
                format!("sum by (grp) ({} * 8)", of(name)),
                format!("sum by (s) ({} / {})", of(name), of("increase")),
                format!("sum by (s) ({} - on (s) {})", of("rate"), of(name)),
            ] {
                cases.push((query, edge, span_ms, step_ms));
            }
        }
    }
    // Shifted: the windows' ends are whole minutes, where the seventh series
    // falls on them and beside them, or 1 ms from them.
    let pinned = |ms: i64| format!("@ {}.{:03}", ms.div_euclid(1_000), ms.rem_euclid(1_000));
    let shifts = [
        ("offset 1h".to_string(), edge + 3_600_000, 60_000),
        ("offset 1ms".to_string(), edge, 60_000),
        ("offset -20m".to_string(), edge - 1_200_000, 15_000),
        (pinned(edge), edge, 60_000),
        (format!("{} offset 1h", pinned(edge + 3_600_001)), edge, 0),
    ];
    for (shift, end_ms, step_ms) in shifts {
        let span_ms = if step_ms == 0 { 0 } else { 3_600_000 };
        for name in ["rate", "increase", "irate"] {
            let of = |range: &str| format!("{name}(falls_total[{range}] {shift})");
            for query in [
                format!("max by (s) ({})", of("1m")),
                format!("sum by (s) ({} / increase(falls_total[2h]))", of("5m")),
            ] {
                cases.push((query, end_ms, span_ms, step_ms));
            }
        }
    }
    let (engines, tenants) = (&engines, &tenants);
    let answers: Vec<_> = futures::stream::iter(&cases)
        .map(|(query, end_ms, span_ms, step_ms)| async move {
            let expr = pulsus_promql::parse(query).expect("parse");
            let params = MetricQueryParams {
                start_ms: end_ms - span_ms,
                end_ms: *end_ms,
                step_ms: *step_ms,
                peer_view: None,
            };
            let mut failed = Vec::new();
            let mut told = Vec::new();
            for tenant in tenants {
                let answers = futures::future::join_all(engines.iter().map(|engine| {
                    let (expr, params) = (&expr, &params);
                    async move {
                        let (result, annotations, explain) = engine
                            .query_explained(tenant, expr, params)
                            .await
                            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
                        let pushed = explain.stages.iter().any(|stage| {
                            stage.name == "pushed_aggregate" && !stage.sql.starts_with("declined")
                        });
                        (
                            canonical_ordered(&result),
                            annotations.base_messages(),
                            pushed,
                        )
                    }
                }))
                .await;
                let (want, notes, _) = &answers[2];
                for (state, (got, got_notes, pushed)) in
                    ["listed", "looked up"].iter().zip(&answers)
                {
                    if got != want || got_notes != notes || !pushed {
                        failed.push(format!("{query} step {step_ms}, {state}, pushed {pushed}"));
                    }
                }
                told.push(want.clone());
            }
            (failed, told[0] != told[1], told.iter().any(Vec::is_empty))
        })
        .buffer_unordered(PAIRS)
        .collect()
        .await;
    harness.finish().await;
    let apart = answers.iter().filter(|(_, apart, _)| *apart).count();
    let empty = answers.iter().filter(|(_, _, empty)| *empty).count();
    println!(
        "T-restarts-1: {} requests, {apart} not alike for the tenants, {empty} with no series",
        cases.len()
    );
    assert!(empty == 0, "{empty} have no series");
    let failed: Vec<&String> = answers.iter().flat_map(|(failed, _, _)| failed).collect();
    assert!(failed.is_empty(), "{} failed: {failed:#?}", failed.len());
}

/// **T-restarts-2**: a series' falls are not copied to every step: 25 series
/// of random values, which fall at about every other sample, over two hours at
/// a step of 1 s, are answered within 400 MB. With every fall beside every step it took 1.5 GB.
#[tokio::test(flavor = "multi_thread")]
async fn t_restarts_2_the_falls_of_a_series_take_little_memory() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_restarts_memory");
    let mut random = pushed_rate_corpus::Rng::new(990);
    let corpus: Vec<SeedSeries> = (0..25u128)
        .map(|number| SeedSeries {
            fp: 0x5799_1000_0000_0000_0000_0000_0000_0000 | number,
            metric: "falls_total".to_string(),
            labels: vec![("s".to_string(), number.to_string())],
            samples: (0..500)
                .map(|back| (anchor - back * 15_000, random.uniform(0.0, 100.0)))
                .collect(),
            hist: Vec::new(),
        })
        .collect();
    let harness = harness(&db, anchor, &corpus).await;
    let mut config = engine_config(&db);
    config.read_max_memory_bytes = 400_000_000;
    let client = || async { ChClient::new(test_config(&db)).await.expect("connect") };
    let cache = Arc::new(LabelCache::new(client().await, cache_config(&db)));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(client().await, cache, config);
    let params = MetricQueryParams {
        start_ms: anchor - 7_200_000,
        end_ms: anchor,
        step_ms: 1_000,
        peer_view: None,
    };
    let query = "sum by (s) (rate(falls_total[5m]))";
    let expr = pulsus_promql::parse(query).expect("parse");
    let got = engine.query(&no_tenant(), &expr, &params).await;
    harness.finish().await;
    let (got, _) = got.expect("answered within the limit");
    assert_eq!(canonical_ordered(&got).len(), 25);
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

/// **T-P7b-L2** (issue #989 step P7b): a shifted window's edges, to the
/// millisecond, answer as in process, listed by the label cache and looked
/// up. The window-edge corpus has samples on and beside its step ends and
/// window starts; the grid is moved from them by the shift, so a statement
/// that numbers its steps from another time, or prunes by another window,
/// answers something else. The histogram corpora: a node over histogram
/// samples is read in, shifted. Two tenants hold the same series, the second
/// each value three times over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p7b_l2_a_shifted_windows_edges_answer_identically() {
    skip_unless_live!();
    let anchor = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p7b_l2");
    let (mut first, second) = window_edge_corpus(anchor);
    first.extend(histogram_corpora(anchor));
    let harness = harness(&db, anchor, &first).await;
    seed_samples(&harness.admin, &second).await;
    let copy = |table: &str, value: &str| {
        format!("INSERT INTO {table} SELECT * REPLACE ('t2' AS org_id{value}) FROM {table}")
    };
    execute_all(
        &harness.admin,
        &[
            copy("metric_samples", ", value * 3 AS value"),
            copy("metric_hist_samples", ""),
            copy("metric_series", ""),
            copy("metric_labels", ""),
            copy("metric_label_index", ""),
            copy("metric_label_values", ""),
        ],
    )
    .await;
    let client = || async { ChClient::new(test_config(&db)).await.expect("connect") };
    let [held, cold] =
        [client().await, client().await].map(|to| Arc::new(LabelCache::new(to, cache_config(&db))));
    held.refresh().await.expect("refresh");
    let listed = MetricsEngine::new(client().await, Arc::clone(&held), engine_config(&db));
    let looked_up = MetricsEngine::new(client().await, cold, engine_config(&db));
    let in_process = MetricsEngine::new(client().await, held, engine_config(&db)).without_push();
    let edge = anchor - 60_000;
    // Each shift, and the request's end whose windows it puts at the edge.
    let pinned = |ms: i64| format!("@ {}.{:03}", ms.div_euclid(1_000), ms.rem_euclid(1_000));
    let shifts = [
        ("offset 1h".to_string(), edge + 3_600_000),
        ("offset 1w".to_string(), edge + 604_800_000),
        ("offset 1ms".to_string(), edge + 1),
        ("offset 1ms".to_string(), edge),
        ("offset -1ms".to_string(), edge),
        ("offset -20m".to_string(), edge - 1_200_000),
        (pinned(edge), edge + 7),
        (pinned(edge - 1), edge),
        (pinned(edge + 1), edge),
        (format!("{} offset 1h", pinned(edge + 3_600_000)), edge),
        ("@ end() offset 30s".to_string(), edge + 30_000),
        ("@ start()".to_string(), edge),
    ];
    let mut cases = Vec::new();
    for (shift, end_ms) in &shifts {
        for (span_ms, step_ms) in [(3_600_000, 45_000), (600_000, 1_000), (0, 0)] {
            let params = MetricQueryParams {
                start_ms: end_ms - span_ms,
                end_ms: *end_ms,
                step_ms,
                peer_view: None,
            };
            for query in [
                format!("sum by (s) (rate({WINDOW_EDGE_METRIC}[2m] {shift}))"),
                format!("max(irate({WINDOW_EDGE_METRIC}[1m] {shift}))"),
                format!("avg by (s) (increase({WINDOW_EDGE_METRIC}[30s] {shift}))"),
                format!("sum by (s) ({WINDOW_EDGE_METRIC} {shift})"),
                format!("max({WINDOW_EDGE_METRIC} {shift})"),
                format!(
                    "sum by (s) (rate({WINDOW_EDGE_METRIC}[2m] {shift}) \
                     - rate({WINDOW_EDGE_METRIC}[1m]))"
                ),
                format!("sum(rate({MIXED_METRIC}[5m] {shift}))"),
                format!("avg({HIST_ONLY_METRIC} {shift})"),
                format!("max({MIXED_METRIC} {shift})"),
                format!("stddev(rate({WINDOW_EDGE_METRIC}[2m] {shift}))"),
                format!("quantile by (s) (0.9, {WINDOW_EDGE_METRIC} {shift})"),
                format!("stdvar({MIXED_METRIC} {shift})"),
            ] {
                cases.push((query, params.clone()));
            }
        }
    }
    let tenants = [None, Some(http::HeaderValue::from_static("t2"))]
        .map(|org| pulsus_model::Tenant::from_header(org.as_ref(), false).expect("a tenant"));
    let engines = [
        ("listed", &listed),
        ("looked up", &looked_up),
        ("in process", &in_process),
    ];
    let tenants = &tenants;
    let answered = futures::stream::iter(&cases)
        .map(|(query, params)| async move {
            let expr = pulsus_promql::parse(query).expect("parse");
            let mut told = Vec::new();
            for tenant in tenants {
                let answers = futures::future::join_all(engines.map(|(state, engine)| {
                    let expr = &expr;
                    async move {
                        let (result, annotations, explain) = engine
                            .query_explained(tenant, expr, params)
                            .await
                            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
                        let declined: Vec<String> = explain
                            .stages
                            .iter()
                            .filter(|stage| stage.sql.starts_with("declined"))
                            .map(|stage| stage.sql.clone())
                            .collect();
                        let answer = (canonical_ordered(&result), annotations.base_messages());
                        (state, answer, declined)
                    }
                }))
                .await;
                let evaluated = &answers[2].1;
                for (state, answer, declined) in &answers[..2] {
                    assert_eq!(
                        answer, evaluated,
                        "{query} at {}..{} step {}, {state}",
                        params.start_ms, params.end_ms, params.step_ms
                    );
                    let read_in = query.contains(HIST_ONLY_METRIC) || query.contains(MIXED_METRIC);
                    assert!(declined.is_empty() || read_in, "{query}: {declined:?}");
                }
                told.push(evaluated.0.clone());
            }
            let apart = usize::from(told[0] != told[1]);
            (usize::from(!told[0].is_empty()), apart)
        })
        .buffer_unordered(PAIRS)
        .fold((0, 0), |total, one| async move {
            (total.0 + one.0, total.1 + one.1)
        })
        .await;
    let (answered, apart) = answered;
    println!(
        "T-P7b-L2: {} requests, {answered} with series, {apart} not alike for the tenants",
        cases.len()
    );
    assert!(answered * 4 > cases.len() * 3, "{answered} answered");
    assert!(apart * 10 > cases.len() * 7, "{apart} apart");
    harness.finish().await;
}
