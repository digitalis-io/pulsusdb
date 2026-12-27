//! Issue #579: `sum`/`avg`/`count`/`min`/`max`/`group` over `rate`/`irate`/
//! `increase`, answered in the database, against a live ClickHouse.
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
    CPU_METRIC, EDGE_METRIC, EQUAL_TIME_METRIC, HIST_ONLY_METRIC, Harness, ISSUE_QUERY,
    MIXED_METRIC, Routed, SAMPLE_EDGE_METRIC, SeedSeries, WINDOW_EDGE_METRIC, anchor, cache_config,
    cpu_corpus, edge_corpus, engine_config, equal_time_corpus, fixed_anchor, harness, harness_sql,
    histogram_corpora, pushed_declines, pushed_statements, sample_edge_corpus, scale_corpus_sql,
    seed_samples, test_config, window_edge_corpus, window_edge_hours,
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
fn assert_pushed(query: &str, step_ms: i64, r: &Routed) {
    let statements = pushed_statements(r);
    assert!(
        !statements.is_empty(),
        "{query} at step {step_ms}: no pushed_aggregate statement in {:?}",
        r.stages
    );
    assert!(
        statements.iter().all(|s| s.contains("AS range_ms")),
        "{query}: {statements:?}"
    );
}

/// T1 (item 1): the issue's query over 24 h at 60 s, at 15 s, and as an
/// instant query: identical with the push on and off, and both of its
/// pushed nodes taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cpu_query_answers_identically() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t1");
    let h = harness(&db, t, &cpu_corpus(t)).await;
    for p in [h.day(60_000), h.day(15_000), h.instant()] {
        let r = h.agree(ISSUE_QUERY, &p).await;
        assert!(!r.answer.is_empty(), "the issue's query answers something");
        assert_pushed(ISSUE_QUERY, p.step_ms, &r);
        assert!(
            r.stages.iter().any(|(name, _)| name == "grouped_fetch"),
            "the inner count by (cpu) is pushed: {:?}",
            r.stages
        );
        assert!(
            !r.stages.iter().any(|(name, _)| name == "sample_fetch"),
            "no selector of the issue's query fetches samples: {:?}",
            r.stages
        );
    }
    h.finish().await;
}

/// T3 (item 3): each covered aggregation over each covered function,
/// under every grouping form, at 60 s, 15 s and instant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_covered_shape_answers_identically() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t3");
    let h = harness(&db, t, &cpu_corpus(t)).await;
    let mut cases: Vec<(MetricQueryParams, String)> = Vec::new();
    for p in [h.day(60_000), h.day(15_000), h.instant()] {
        for func in ["rate", "irate", "increase"] {
            for agg in ["sum", "avg", "count", "min", "max", "group"] {
                for grouping in ["by (mode) ", "by (cpu) ", "without (cpu) ", ""] {
                    let q = format!("{agg} {grouping}({func}({CPU_METRIC}[5m]))");
                    cases.push((p.clone(), q));
                }
            }
        }
    }
    let hr = &h;
    let n = futures::stream::iter(&cases)
        .map(|(p, q)| async move {
            let r = hr.agree(q, p).await;
            assert_pushed(q, p.step_ms, &r);
        })
        .buffer_unordered(PAIRS)
        .count()
        .await;
    assert_eq!(n, 216, "every covered shape was compared");
    h.finish().await;
}

/// T3b: the float edges — a `sum` that overflows, an `avg` that switches
/// to the incremental mean, and a NaN sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_float_edges_answer_identically() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t3b");
    let h = harness(&db, t, &edge_corpus(t)).await;
    let mut saw_infinite_sum = false;
    for p in [h.ten_minutes(15_000), h.instant()] {
        for func in ["increase", "rate"] {
            for agg in ["sum", "avg", "min", "max"] {
                let q = format!("{agg}({func}({EDGE_METRIC}[5m]))");
                let r = h.agree(&q, &p).await;
                assert_pushed(&q, p.step_ms, &r);
                saw_infinite_sum |= agg == "sum"
                    && r.answer
                        .iter()
                        .any(|line| line.contains(&format!("{:016x}", f64::INFINITY.to_bits())));
            }
        }
    }
    assert!(
        saw_infinite_sum,
        "the corpus must make a sum overflow, or the branch is not exercised"
    );
    h.finish().await;
}

/// The stages whose text is a statement the route sends: every stage but
/// the push's own decline entries.
fn statement_stages(r: &Routed) -> Vec<(String, String)> {
    r.stages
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
    let t = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t4");
    let mut fx = cpu_corpus(t);
    fx.extend(histogram_corpora(t));
    // A counter whose samples all fall in the anchor's hour: a reader that
    // looks for the cold query's series in another hour misses it.
    let anchor_hour = t.div_euclid(3_600_000) * 3_600_000;
    fx.push(SeedSeries {
        fp: 0x5794_0000_0000_0000_0000_0000_0000_0001,
        metric: CPU_METRIC.to_string(),
        labels: vec![
            ("cpu".to_string(), "h".to_string()),
            ("mode".to_string(), "hourly".to_string()),
        ],
        samples: (0..)
            .map(|k: i64| (anchor_hour + k * 15_000, k as f64))
            .take_while(|(ts, _)| *ts <= t)
            .collect(),
        hist: Vec::new(),
    });
    let h = harness(&db, t, &fx).await;
    let day = h.day(60_000);
    let cases: [(&str, &str, MetricQueryParams); 5] = [
        (
            "F1",
            "stddev by (mode) (rate(node_cpu_seconds_total[5m]))",
            day.clone(),
        ),
        (
            "F2",
            "sum by (mode) (delta(node_cpu_seconds_total[5m]))",
            day.clone(),
        ),
        (
            "F3",
            "sum by (mode) (rate(node_cpu_seconds_total[5m] offset 5m))",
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
            h.ten_minutes(15_000),
        ),
    ];
    let want = [
        "Aggregation",
        "RangeFunction",
        "Selector",
        "NameGrouping",
        "HistogramSamples",
    ];
    for ((f, q, p), reason) in cases.iter().zip(want) {
        let (a, b) = h.both(q, p).await;
        assert_eq!(a.answer, b.answer, "{f} {q}: the answers differ");
        assert_eq!(
            a.annotations, b.annotations,
            "{f} {q}: the annotations differ"
        );
        assert_eq!(
            statement_stages(&a),
            statement_stages(&b),
            "{f} {q}: the statements differ"
        );
        let declines: Vec<String> = a
            .stages
            .iter()
            .filter(|(name, _)| name == "pushed_aggregate" || name == "grouped_push")
            .filter_map(|(_, sql)| sql.strip_prefix("declined: ").map(str::to_string))
            .collect();
        assert!(
            declines.iter().any(|d| d.contains(reason)),
            "{f} {q}: the pushed engine's explain names no {reason} decline: {:?}",
            a.stages
        );
    }
    // Issue #989 step P4a-2 (T-P4a-7): F7, one series a group, is pushed
    // whatever its series per group, and answers as the push-off read.
    {
        let q = "max by (cpu, mode) (node_cpu_seconds_total)";
        let (a, b) = h.both(q, &day).await;
        assert_eq!(a.answer, b.answer, "F7 {q}: the answers differ");
        assert_eq!(
            a.annotations, b.annotations,
            "F7 {q}: the annotations differ"
        );
        assert!(
            a.stages.iter().any(|(name, _)| name == "grouped_fetch")
                && !a
                    .stages
                    .iter()
                    .any(|(_, sql)| sql.starts_with("declined: ")),
            "F7 {q}: not pushed: {:?}",
            a.stages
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
    let q = "sum by (mode) (rate(node_cpu_seconds_total[5m]))";
    let p = h.ten_minutes(60_000);
    let a = Harness::run(&cold_pushed, q, &p).await;
    let b = Harness::run(&cold_unpushed, q, &p).await;
    assert_eq!(a.answer, b.answer, "cold cache {q}: the answers differ");
    assert!(!a.answer.is_empty(), "cold cache {q}: it answers");
    // The anchor's-hour counter is in the answer: the fixed anchor is 30
    // minutes into its hour, so the hour holds the counter's samples up to
    // it, and a reader that looks in another hour misses it.
    assert!(
        a.answer.iter().any(|l| l.contains(r#"("mode", "hourly")"#)),
        "cold cache {q}: the anchor's-hour series: {:?}",
        a.answer
    );
    assert_by_id_shape(&format!("cold cache {q}"), &a);
    assert!(
        pushed_declines(&a).is_empty(),
        "cold cache {q}: {:?}",
        a.stages
    );

    // F8: a grid whose arithmetic would wrap in the database: `end +
    // range` passes `i64::MAX` for a 200-year range.
    let end_ms = i64::MAX - 5_000_000_000_000;
    let p = MetricQueryParams {
        start_ms: end_ms - 10_000_000_000_000,
        end_ms,
        step_ms: 10_000_000_000,
        peer_view: None,
    };
    let q = "sum by (mode) (rate(node_cpu_seconds_total[200y]))";
    let (a, b) = h.both(q, &p).await;
    assert_eq!(a.answer, b.answer, "F8 {q}: the answers differ");
    assert_eq!(statement_stages(&a), statement_stages(&b), "F8 {q}");
    assert!(
        pushed_declines(&a)
            .iter()
            .any(|d| d.contains("GridOverflow")),
        "F8 {q}: {:?}",
        a.stages
    );
    h.finish().await;
}

/// T6 (F6): histogram samples in the window. (a) one histogram sample on
/// one series among float series; (b) series holding only histogram
/// samples, 20 to every window. The sentinel row counts them, the answer
/// equals the push-off answer, and explain names the decline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn histogram_samples_fall_back() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_t6");
    let h = harness(&db, t, &histogram_corpora(t)).await;
    for metric in [MIXED_METRIC, HIST_ONLY_METRIC] {
        for p in [h.ten_minutes(15_000), h.instant()] {
            for agg in ["sum", "avg", "max", "group"] {
                let q = format!("{agg}(rate({metric}[5m]))");
                let r = h.agree(&q, &p).await;
                assert!(
                    pushed_declines(&r)
                        .iter()
                        .any(|d| d.contains("HistogramSamples")),
                    "{q}: {:?}",
                    r.stages
                );
                if metric == HIST_ONLY_METRIC && agg == "sum" {
                    assert!(
                        !r.answer.is_empty(),
                        "{q}: a histogram rate, not an empty success"
                    );
                }
            }
        }
    }
    h.finish().await;
}

// ------------------------------------------------ issue #579 part 2

/// The last 6 h ending at the anchor.
fn six_hours(h: &Harness, step_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: h.t - 6 * multi_name_corpus::HOUR_MS,
        end_ms: h.t,
        step_ms,
        peer_view: None,
    }
}

/// Some statement of `r` is a pushed one: a run statement or a shape-A
/// statement.
fn assert_pushed_any(query: &str, step_ms: i64, r: &Routed) {
    assert!(
        r.stages.iter().any(
            |(name, sql)| (name == "grouped_fetch" || name == "pushed_aggregate")
                && sql.starts_with("WITH ")
        ),
        "{query} at step {step_ms}: nothing was pushed: {:?}",
        r.stages
    );
    assert!(
        !r.stages.iter().any(|(name, _)| name == "sample_fetch"),
        "{query} at step {step_ms}: a sample fetch was sent: {:?}",
        r.stages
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
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t1");
    let h = harness(&db, t, &multi_name_corpus::multi_name_corpus(t)).await;
    let mut queries: Vec<&str> = multi_name_corpus::QUERIES.to_vec();
    queries.extend([
        "min({__name__=~\"node_nan_.+\"})",
        "max({__name__=~\"node_nan_.+\"})",
    ]);
    let mut cases: Vec<(MetricQueryParams, &str)> = Vec::new();
    for p in [six_hours(&h, 60_000), six_hours(&h, 15_000), h.instant()] {
        for q in &queries {
            cases.push((p.clone(), q));
        }
    }
    let hr = &h;
    let n = futures::stream::iter(&cases)
        .map(|(p, q)| async move {
            let (a, b) = hr.both(q, p).await;
            assert_eq!(
                a.answer.iter().map(|l| nan_as_text(l)).collect::<Vec<_>>(),
                b.answer.iter().map(|l| nan_as_text(l)).collect::<Vec<_>>(),
                "{q} at step {}: the response bodies differ",
                p.step_ms
            );
            assert_eq!(a.annotations, b.annotations, "{q}: the annotations differ");
            assert_pushed_any(q, p.step_ms, &a);
        })
        .buffer_unordered(PAIRS)
        .count()
        .await;
    assert_eq!(
        n,
        3 * (multi_name_corpus::QUERIES.len() + 2),
        "every multi-name shape was compared"
    );
    h.finish().await;
}

/// T4: members fold in `(metric_name, fingerprint)` order. Over several
/// names that differs from fingerprint order; `avg` of `irate` is the
/// compensated fold and `max` of the all-NaN hour answers the last
/// member's payload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_order_is_name_then_id() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t4");
    let h = harness(&db, t, &multi_name_corpus::multi_name_corpus(t)).await;
    for p in [six_hours(&h, 60_000), six_hours(&h, 15_000)] {
        for q in [
            "avg(irate({__name__=~\"node_m27.*\"}[5m]))",
            "max({__name__=~\"node_nan_.+\"})",
        ] {
            let r = h.agree(q, &p).await;
            assert_pushed_any(q, p.step_ms, &r);
        }
    }
    h.finish().await;
}

/// T8: one histogram sample in a multi-name shape-A selector. The answer
/// is identical, explain names the decline, and the fallback is today's
/// multi-name fetch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_name_histograms_fall_back() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t8");
    let h = harness(&db, t, &multi_name_corpus::multi_name_corpus(t)).await;
    let q = "sum(rate({__name__=~\"hmix_.+\"}[5m]))";
    for p in [h.ten_minutes(15_000), h.instant()] {
        let (a, b) = h.both(q, &p).await;
        assert_eq!(a.answer, b.answer, "{q}: the answers differ");
        assert_eq!(a.annotations, b.annotations, "{q}: the annotations differ");
        assert!(
            pushed_declines(&a)
                .iter()
                .any(|d| d.contains("HistogramSamples")),
            "{q}: {:?}",
            a.stages
        );
        let fetches = |r: &Routed| -> Vec<(String, String)> {
            r.stages
                .iter()
                .filter(|(name, _)| name == "sample_fetch" || name == "hist_sample_fetch")
                .cloned()
                .collect()
        };
        assert!(!fetches(&b).is_empty());
        assert_eq!(
            fetches(&a),
            fetches(&b),
            "{q}: the fallback is today's fetch"
        );
    }
    h.finish().await;
}

/// T9: a multi-name node of one series a group is pushed (issue #989 step
/// P4a-2, T-P4a-7): one resolution, its runs read, the same answer; a cold
/// cache answers today's error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_name_declines_keep_todays_route() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_multi_name_t9");
    let h = harness(&db, t, &multi_name_corpus::multi_name_corpus(t)).await;
    // node_m10 … node_m19 hold one series each: ten groups, ten series.
    let q = "count by (__name__)({__name__=~\"node_m1[0-9]\"})";
    let p = six_hours(&h, 60_000);
    let (a, b) = h.both(q, &p).await;
    assert_eq!(a.answer, b.answer, "{q}: the answers differ");
    assert!(
        a.stages.iter().any(|(name, _)| name == "grouped_fetch")
            && !a
                .stages
                .iter()
                .any(|(_, sql)| sql.starts_with("declined: ")),
        "{q}: not read by runs: {:?}",
        a.stages
    );
    assert_eq!(
        a.stages
            .iter()
            .filter(|(name, _)| name == "series_resolution")
            .count(),
        1,
        "{q}: one resolution: {:?}",
        a.stages
    );

    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    let expr = pulsus_promql::parser::parse(q).expect("parse");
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
            engine.query(&no_tenant(), &expr, &p).await.err()
        ));
    }
    assert!(errors[0] != "None", "a cold cache answers an error");
    assert_eq!(errors[0], errors[1], "{q}: the cold-cache error differs");
    h.finish().await;
}

// ------------------------------------------------ issue #579 part 3

/// T10's first half: every pushed statement is part 3's form — the
/// samples gathered per series into arrays, placed over the steps by
/// where each falls on the grid (issue #913 part 5), summed by running
/// sums — and holds no window function, no per-element Kahan fold and no
/// sort of the samples with the step boundaries.
fn assert_by_id_shape(query: &str, r: &Routed) {
    let statements = pushed_statements(r);
    assert!(
        !statements.is_empty(),
        "{query}: no pushed_aggregate statement in {:?}",
        r.stages
    );
    for s in statements {
        for want in [
            "arraySort(arrayZip(groupArray(unix_milli)",
            "arrayWithConstant(z - a, x)",
            "arrayCumSum(",
        ] {
            assert!(s.contains(want), "{query}: no `{want}` in {s}");
        }
        for unwanted in [
            "WINDOW w",
            "arrayFold((acc, x) -> (acc.1 + x",
            "arraySort((x, k) -> k",
        ] {
            assert!(!s.contains(unwanted), "{query}: `{unwanted}` in {s}");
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
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t1");
    let h = harness_sql(&db, t, &scale_corpus_sql(t, 100_000, false)).await;
    let p = h.ten_minutes(60_000);
    for (q, groups) in SCALE_QUERIES.iter().zip([1, 8]) {
        let r = h.agree(q, &p).await;
        assert_pushed(q, p.step_ms, &r);
        assert_eq!(r.answer.len(), groups, "{q}: {:?}", r.answer);
    }
    h.finish().await;
}

/// T3: with the push turned off, a selector above the cache's cap takes
/// the SQL route, and its label lookup reads by the ID statement rather
/// than a list of 100,000 IDs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_off_above_the_cache_cap() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t3");
    let h = harness_sql(&db, t, &scale_corpus_sql(t, 100_000, false)).await;
    let p = h.ten_minutes(60_000);
    let q = SCALE_QUERIES[0];
    let r = Harness::run(&h.unpushed, q, &p).await;
    assert_eq!(r.answer.len(), 1, "{q}: one series: {:?}", r.answer);
    assert_eq!(
        r.answer[0].matches(':').count(),
        11,
        "{q}: a point at each of the 11 steps: {:?}",
        r.answer
    );
    h.finish().await;
}

/// T4: 20,000 series, every grouping form and each aggregation and range
/// function the push answers: push on and off identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_thousand_series_by_and_without() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t4");
    let h = harness_sql(&db, t, &scale_corpus_sql(t, 20_000, false)).await;
    let p = h.ten_minutes(60_000);
    for q in [
        "sum by (mode) (rate(cpu_seconds[5m]))",
        "sum without (cpu) (rate(cpu_seconds[5m]))",
        "avg by (instance) (rate(cpu_seconds[5m]))",
        "max(irate(cpu_seconds[5m]))",
        "min(increase(cpu_seconds[5m]))",
        "count(rate(cpu_seconds[5m]))",
        "group by (mode) (rate(cpu_seconds[5m]))",
    ] {
        let r = h.agree(q, &p).await;
        assert_pushed(q, p.step_ms, &r);
        assert!(!r.answer.is_empty(), "{q}");
    }
    h.finish().await;
}

/// T5: 20,000 float series and one histogram series in the selector: the
/// statement counts the histogram samples and the push's fallback answers
/// as the push turned off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn histogram_fallback_above_the_cap() {
    skip_unless_live!();
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t5");
    let h = harness_sql(&db, t, &scale_corpus_sql(t, 20_000, true)).await;
    let p = h.ten_minutes(60_000);
    for q in SCALE_QUERIES {
        let r = h.agree(q, &p).await;
        assert!(
            pushed_declines(&r)
                .iter()
                .any(|d| d.contains("HistogramSamples")),
            "{q}: {:?}",
            r.stages
        );
    }
    h.finish().await;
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
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t10");
    let (fx, repeats) = sample_edge_corpus(t);
    let h = harness(&db, t, &fx).await;
    seed_samples(&h.admin, &repeats).await;
    let half_hour = |step_ms| pulsus_read::MetricQueryParams {
        start_ms: t - 1_800_000,
        end_ms: t,
        step_ms,
        peer_view: None,
    };
    for p in [half_hour(15_000), half_hour(60_000), h.instant()] {
        for func in ["rate", "increase", "irate"] {
            for agg in ["sum", "avg", "count", "min", "max", "group"] {
                for grouping in ["", "by (grp) "] {
                    let q = format!("{agg} {grouping}({func}({SAMPLE_EDGE_METRIC}[5m]))");
                    let (a, b) = h.both(&q, &p).await;
                    assert_by_id_shape(&q, &a);
                    assert_eq!(
                        a.answer, b.answer,
                        "{q} at step {}: the pushed answer differs from the unpushed one",
                        p.step_ms
                    );
                    assert_eq!(a.annotations, b.annotations, "{q}: the annotations differ");
                }
            }
        }
    }
    h.finish().await;
}

/// `rate` over `samples`, ordered by time then value bits, at the step
/// ending `end` with a 5-minute range — the extrapolation every route
/// computes, written out — or `None` with fewer than two samples.
fn expected_rate(samples: &[(i64, f64)], end: i64) -> Option<f64> {
    let range = 300_000i64;
    let w: Vec<(i64, f64)> = samples
        .iter()
        .copied()
        .filter(|(t, _)| *t > end - range && *t <= end)
        .collect();
    if w.len() < 2 {
        return None;
    }
    let (t_f, y_f) = w[0];
    let (t_l, y_l) = w[w.len() - 1];
    let mut result = if y_f < 0.0 {
        (y_l - y_f) + 0.0
    } else {
        y_l - y_f
    };
    for pair in w.windows(2) {
        if pair[1].1 < pair[0].1 {
            result += pair[0].1;
        }
    }
    let n = w.len() as f64;
    let d_start_raw = (t_f - (end - range)) as f64 / 1000.;
    let d_end_raw = (end - t_l) as f64 / 1000.;
    let sampled = (t_l - t_f) as f64 / 1000.;
    let avg_dur = sampled / (n - 1.0);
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
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t11");
    let (first, second) = equal_time_corpus(t);
    let h = harness(&db, t, &first).await;
    seed_samples(&h.admin, &second).await;
    let p = h.ten_minutes(60_000);
    let q = format!("sum by (series) (rate({EQUAL_TIME_METRIC}[5m]))");

    let mut want: Vec<String> = first
        .iter()
        .zip(&second)
        .map(|(a, b)| {
            let mut samples: Vec<(i64, f64)> =
                a.samples.iter().chain(&b.samples).copied().collect();
            samples.sort_by_key(|(t, v)| (*t, v.to_bits()));
            let points: Vec<String> = (0..=(p.end_ms - p.start_ms) / p.step_ms)
                .filter_map(|g| {
                    let end = p.start_ms + g * p.step_ms;
                    expected_rate(&samples, end).map(|v| format!("{end}:{:016x}", v.to_bits()))
                })
                .collect();
            format!("{:?} {}", a.labels, points.join(","))
        })
        .collect();
    want.sort();

    for run in 0..10 {
        let r = Harness::run(&h.pushed, &q, &p).await;
        assert_by_id_shape(&q, &r);
        assert_eq!(r.answer, want, "{q}: run {run}");
        // Issue #18 part 3: the route that evaluates in this process
        // reads the two values in the same order.
        let u = Harness::run(&h.unpushed, &q, &p).await;
        assert_eq!(u.answer, want, "{q}: run {run}, unpushed");
    }
    h.finish().await;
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
    let t = anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p3_t11b");
    let (first, second) = equal_time_corpus(t);
    let h = harness(&db, t, &first).await;
    seed_samples(&h.admin, &second).await;
    // A 15 s step lands on every series' equal-millisecond pairs.
    let p = h.ten_minutes(15_000);
    for agg in ["min", "max"] {
        let q = format!("{agg}({EQUAL_TIME_METRIC})");
        for run in 0..10 {
            let (a, b) = h.both(&q, &p).await;
            assert!(!a.answer.is_empty(), "{q}: run {run} answers something");
            assert!(
                a.stages.iter().any(|(name, _)| name == "grouped_fetch"),
                "{q}: the grouped instant read is taken: {:?}",
                a.stages
            );
            assert_eq!(a.answer, b.answer, "{q}: run {run}");
            assert_eq!(a.annotations, b.annotations, "{q}: run {run}");
        }
    }
    h.finish().await;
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
    let t = fixed_anchor();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_p5_l2");
    let (first, second) = window_edge_corpus(t);
    let h = harness(&db, t, &first).await;
    seed_samples(&h.admin, &second).await;
    let e = t - 60_000;
    let range = |span_ms: i64, step_ms: i64| MetricQueryParams {
        start_ms: e - span_ms,
        end_ms: e,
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
    let mut n = 0;
    for (p, r) in &grids {
        for func in ["rate", "irate", "increase"] {
            for agg in ["sum by (s)", "max", "avg"] {
                let q = format!("{agg} ({func}({WINDOW_EDGE_METRIC}[{r}]))");
                let (a, b) = h.both(&q, p).await;
                assert_by_id_shape(&q, &a);
                assert_eq!(
                    a.answer, b.answer,
                    "{q} at step {}: the pushed answer differs from the unpushed one",
                    p.step_ms
                );
                assert_eq!(a.annotations, b.annotations, "{q}: the annotations differ");
                if agg == "sum by (s)" {
                    assert!(
                        !a.answer.iter().any(|l| l.contains(r#"("s", "4")"#)),
                        "{q} at step {}: s=4 has one sample: {:?}",
                        p.step_ms,
                        a.answer
                    );
                }
                n += 1;
            }
        }
    }
    assert_eq!(n, 90, "every grid, function and aggregation was compared");

    // The series a window's hours select: `s=10` is active only in the
    // first of two adjacent hours, `s=11` only in the second.
    let h0 = window_edge_hours(t);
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
        let w = pulsus_read::DataWindow {
            start_ms: start,
            end_ms: start + 3_600_000 - 1,
        };
        let found = h
            .pushed
            .series(&tenant, &filters, w)
            .await
            .unwrap_or_else(|e| panic!("series for the hour at {start}: {e:?}"));
        let ids: Vec<&str> = found
            .iter()
            .filter_map(|labels| labels.iter().find(|(k, _)| k == "s"))
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(ids, [want], "the series active in the hour at {start}");
    }

    let q = format!(r#"sum by (s) (rate({WINDOW_EDGE_METRIC}{{s="5"}}[2m]))"#);
    for step_ms in [30_000, 45_000, 7_000] {
        let p = hour(step_ms);
        let a = h.agree(&q, &p).await;
        assert_by_id_shape(&q, &a);
        assert_eq!(a.answer.len(), 1, "{q} at step {step_ms}: {:?}", a.answer);
        let (_, points) = a.answer[0].rsplit_once(' ').expect("labels and points");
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
        let steps = (p.end_ms - p.start_ms) / step_ms + 1;
        assert_eq!(
            points.len() as i64,
            steps,
            "{q} at step {step_ms}: a point at every step"
        );
        for (ts, v) in points {
            assert!(
                ((v - 1.0 / 30.0) * 30.0).abs() <= 1e-12,
                "{q} at step {step_ms}, {ts}: {v} is not 1/30"
            );
        }
    }

    let q = format!(r#"sum by (s) (rate({WINDOW_EDGE_METRIC}{{s="5"}}[30s]))"#);
    let a = h.agree(&q, &hour(60_000)).await;
    assert_by_id_shape(&q, &a);
    assert!(
        a.answer.is_empty(),
        "{q} at step 60000: one sample in every window: {:?}",
        a.answer
    );
    h.finish().await;
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
