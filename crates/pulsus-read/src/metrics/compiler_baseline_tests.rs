//! Issue #989 step 0, C1: the statements each baseline request would send
//! first, and its whole explain, recorded from main's code.
//!
//! No database: an explain-only engine over stub servers, at a fixed `NOW_MS`,
//! with the label cache seeded as `explain_only_stub_tests.rs` seeds it
//! and the level slot holding the 60 s and 720 s levels. Every case runs
//! for tenants `''` and `t2`. A listed case covers its request from well
//! before its start; a lookup case's coverage starts after it. Each case
//! asserts its resolution before its record is written. The record is
//! `tests/golden/promql_compiler/c1.txt`; the ignored test `regenerate`
//! writes it.

use std::sync::Arc;

use pulsus_model::{Fingerprint, LabelSet, Tenant};

use super::exec::{MetricQueryParams, MetricsConfig, MetricsEngine};
use super::labels::LabelCache;
use super::pass_failure_tests::{cache_config, stub_client};
use super::promql_label_index::LabelIndex;
use super::read_cache_stub_tests::metrics_config;
use super::rollup::{Level, LevelSlot, Levels};
use super::stub_server::{Mode, StubServer, statement_of};

const NOW_MS: i64 = 1_765_000_000_000;
const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
/// The first resident's ID.
const FP: u128 = 9_100_000;

/// The tenants every case runs for.
const TENANTS: [&str; 2] = ["", "t2"];

pub(super) fn tenant(org: &str) -> Tenant {
    let header = (!org.is_empty()).then(|| http::HeaderValue::from_str(org).expect("header"));
    Tenant::from_header(header.as_ref(), false).expect("a tenant")
}

/// One resident series: its name and labels.
type Resident = (&'static str, Vec<(&'static str, String)>);

/// §3.1's series in `org`, the wide database's `w904_total` with them.
fn residents(org: &str) -> Vec<Resident> {
    let mut out: Vec<Resident> = Vec::new();
    let pods: &[&str] = if org.is_empty() {
        &["a", "b", "c", "d", "e", "f"]
    } else {
        &["a", "b", "c", "d", "e", "f", "g"]
    };
    for name in ["m_total", "n_total"] {
        for pod in pods {
            out.push((name, vec![("job", "x".to_string()), ("i", pod.to_string())]));
        }
    }
    for label in ["a", "b", "c", "d"] {
        out.push((
            "g",
            vec![("job", "x".to_string()), ("i", label.to_string())],
        ));
        out.push((
            "target_info",
            vec![("job", "x".to_string()), ("instance", label.to_string())],
        ));
    }
    for i in 0..300 {
        out.push((
            "w_total",
            vec![("job", "w".to_string()), ("i", i.to_string())],
        ));
    }
    out.push(("h", vec![("job", "x".to_string())]));
    out.push(("edge", vec![("job", "x".to_string())]));
    // The wide database's series, `w904_land`'s labels.
    for i in 0..4_000 {
        out.push((
            "w904_total",
            vec![
                ("instance", format!("i{i}")),
                ("job", "api".to_string()),
                ("k1", format!("a{}", i % 3)),
                ("k2", format!("b{}", i % 5)),
                ("k3", format!("c{}", i % 7)),
                ("k4", format!("d{}", i % 11)),
                ("k5", format!("e{}", i % 13)),
                ("k6", format!("f{}", i % 17)),
                ("k7", format!("g{}", i % 19)),
                ("k8", format!("h{}", i % 23)),
            ],
        ));
    }
    out
}

/// A label cache over `cache_server` holding `org`'s residents, last pass at `NOW_MS`,
/// covering from `covered_from`.
async fn cache(cache_server: &StubServer, org: &str, covered_from: i64) -> Arc<LabelCache> {
    // The live suites' per-selector cap, so the wide case is listed.
    let mut config = cache_config();
    config.cache_max_series = 50_000;
    let cache = Arc::new(LabelCache::new(stub_client(&[cache_server]).await, config));
    let mut index = LabelIndex::default();
    for (series, (name, labels)) in residents(org).into_iter().enumerate() {
        index.apply(
            Fingerprint::from_raw(FP + series as u128),
            name,
            NOW_MS - HOUR,
            0,
            || LabelSet::from_normalized(labels.iter().map(|(k, v)| (k.to_string(), v.clone()))).0,
        );
    }
    index.sweep_time_ms = NOW_MS;
    index.covered_from_ms = covered_from;
    index.generation = 1;
    *cache.tenant_cache(&tenant(org)).write_index() = index;
    cache
}

/// The 60 s and 720 s levels.
fn levels() -> Arc<LevelSlot> {
    let slot = LevelSlot::new();
    slot.set(Levels {
        levels: vec![
            Level {
                res_ms: 60_000,
                table: "metric_samples_60s".to_string(),
                from_ms: 0,
            },
            Level {
                res_ms: 720_000,
                table: "metric_samples_720s".to_string(),
                from_ms: 0,
            },
        ],
        shards: 1,
        counter_buckets: 0,
    });
    Arc::new(slot)
}

/// What the label cache can say for a case.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Cache {
    /// Covers the request: the selector is listed.
    Listed,
    /// Covers from after the request's start: the selector is looked up.
    Lookup,
    /// A name-less selector or a refusal: nothing is asserted.
    Any,
}

pub(super) struct Case {
    pub(super) id: &'static str,
    pub(super) query: &'static str,
    pub(super) params: MetricQueryParams,
    cache: Cache,
    cfg: fn(&mut MetricsConfig),
    /// The engine's statement cap, when the case sets one (issue #989
    /// step 7: the `Legacy` form at the cap).
    cap: Option<u64>,
}

fn range(span: i64, step: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: NOW_MS - span,
        end_ms: NOW_MS,
        step_ms: step,
        peer_view: None,
    }
}

fn instant(at: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: at,
        end_ms: at,
        step_ms: 0,
        peer_view: None,
    }
}

fn plain(_: &mut MetricsConfig) {}

/// Issue #989 step 8: case 36cap's statement cap, between case 36's
/// listed statement and its lookup statement.
const CAP_36: u64 = 12_000;

/// §4's cases that C1 records. Case 20 needs a measured charge and is C2's
/// alone; case 25 is case 2, 8 and 14 again, as C1 runs every case
/// explain-only.
pub(super) fn cases() -> Vec<Case> {
    let two_h = || range(2 * HOUR, MINUTE);
    let s_e = NOW_MS - 30 * MINUTE;
    vec![
        Case {
            id: "1",
            query: r#"m_total{job="x"}"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "2",
            query: r#"m_total{job="x"}"#,
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "2b",
            query: r#"edge{job="x"}"#,
            params: instant(s_e + 300_000 - 1),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "3",
            query: r#"m_total{job="x"} + on(i) m_total{job="x",i=~"a|b"}"#,
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "4",
            query: r#"{__name__=~"m_total|g",job="x"}"#,
            params: two_h(),
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "5",
            query: r#"{job="x"}"#,
            params: two_h(),
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "6",
            query: r#"count({job="x"})"#,
            params: instant(NOW_MS),
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "7",
            query: r#"max by (i) (g{job="x"})"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "7b",
            query: r#"max by (job) (g{job="x"})"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "8",
            query: r#"sum by (i) (rate(m_total{job="x"}[5m]))"#,
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "9",
            query: r#"sum by (i) (rate(m_total{job="x"}[5m]))"#,
            params: two_h(),
            cache: Cache::Lookup,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "10",
            query: "sum(rate(w_total[5m]))",
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "11",
            query: r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#,
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "12",
            query: r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            params: range(48 * HOUR, 12 * MINUTE),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "13",
            query: "sum(rate(w_total[24m]))",
            params: range(72 * HOUR, 24 * MINUTE),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "14",
            query: r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            params: range(48 * HOUR, 12 * MINUTE),
            cache: Cache::Lookup,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "15",
            query: "sum(rate(w_total[24m]))",
            params: range(72 * HOUR, 24 * MINUTE),
            cache: Cache::Lookup,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "16",
            query: r#"g{job="x"}"#,
            params: range(48 * HOUR, 12 * MINUTE),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "17",
            query: "rate(h[5m])",
            params: range(48 * HOUR, 12 * MINUTE),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "18",
            query: "sum(rate(h[5m]))",
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "19",
            query: r#"info(m_total{job="x"})"#,
            params: instant(NOW_MS),
            cache: Cache::Any,
            cfg: |c| {
                c.experimental_functions = true;
                c.max_info_series = 3;
            },
            cap: None,
        },
        Case {
            id: "21",
            query: r#"{__name__=~"m_total|g",job="x"}"#,
            params: two_h(),
            cache: Cache::Any,
            cfg: |c| c.max_metric_fanout = 1,
            cap: None,
        },
        Case {
            id: "22",
            query: r#"{__name__=~"[a--b]"}"#,
            params: instant(NOW_MS),
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "22b",
            query: r#"{__name__="m_total",__name__=~"[a--b]"}"#,
            params: instant(NOW_MS),
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "23",
            query: r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x"}[5m]))"#,
            params: two_h(),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "24",
            query: "sum(rate(w904_total[5m]))",
            params: range(345 * MINUTE, MINUTE),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "26",
            query: r#"m_total{job="x"}"#,
            params: MetricQueryParams {
                start_ms: NOW_MS - HOUR,
                end_ms: NOW_MS + HOUR,
                step_ms: MINUTE,
                peer_view: None,
            },
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "27",
            query: r#"sum(rate(m_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "28",
            query: r#"sum(rate({job="w"}[5m]))"#,
            params: two_h(),
            cache: Cache::Any,
            cfg: |c| c.cache_max_series = 300,
            cap: None,
        },
        Case {
            id: "28-299",
            query: r#"sum(rate({job="w"}[5m]))"#,
            params: two_h(),
            cache: Cache::Any,
            cfg: |c| c.cache_max_series = 299,
            cap: None,
        },
        // Issue #989 step 7: raw pushes over the cache's list, instant (a
        // 3 h window no level serves), each form and grouping.
        Case {
            id: "29",
            query: r#"sum by (i) (rate(m_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "30",
            query: "sum(rate(w_total[3h]))",
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "31",
            query: "sum by (i) (rate(w_total[3h]))",
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "32",
            query: "sum without (i) (rate(w_total[3h]))",
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "33",
            query: r#"sum without (i) (rate(m_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "34",
            query: "sum(rate(w_total[3h]))",
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: Some(8_000),
        },
        Case {
            id: "35",
            query: r#"sum(rate({__name__=~"m_total|n_total",job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Any,
            cfg: plain,
            cap: None,
        },
        // Part W: a list that is a subset of its metric (10 of `w_total`'s
        // 300 series) keeps its lookup.
        Case {
            id: "31s",
            query: r#"sum by (i) (rate(w_total{i=~"1."}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        // Issue #989 step 8: raw join sides over the cache's list, instant
        // (a 3 h window no level serves).
        Case {
            id: "36",
            query: r#"sum(rate(m_total{job="x"}[3h]) / rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "37",
            query: r#"sum by (i) (rate(m_total{job="x"}[3h]) / rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "38",
            query: r#"sum(rate(m_total{job="x"}[3h]) * on(i) rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "39",
            query: r#"sum(rate(m_total{job="x"}[3h]) / ignoring(job) group_left rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "40",
            query: r#"sum(rate(w_total[3h]) / rate(w_total[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "41",
            query: r#"sum(rate(w_total{i=~"1."}[3h]) / rate(w_total[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Any,
            cfg: |c| c.cache_max_series = 299,
            cap: None,
        },
        Case {
            id: "42",
            query: r#"sum(rate(m_total{job="x"}[3h]) / rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Lookup,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "43",
            query: r#"sum(rate(m_total{job="x"}[3h]) / on(job) rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "44",
            query: r#"sum(rate(w_total[3h]) * on(i) rate(w_total[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "44s",
            query: r#"sum(rate(w_total{i=~"1."}[3h]) * on(i) rate(w_total{i=~"1."}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "36cap",
            query: r#"sum(rate(m_total{job="x"}[3h]) / rate(n_total{job="x"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: Some(CAP_36),
        },
        Case {
            id: "53a",
            query: r#"sum(rate(m_total{job="x"}[3h]) / rate(absent_total[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "53e",
            query: r#"sum(rate(m_total{i="none"}[3h]) / rate(n_total{i="none"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
        Case {
            id: "47r",
            query: r#"sum(rate(n_total{job="x"}[3h]) * on(i) group_right rate(m_total{job="x",i=~"a|b"}[3h]))"#,
            params: instant(NOW_MS),
            cache: Cache::Listed,
            cfg: plain,
            cap: None,
        },
    ]
}

/// The coverage edge for `case`: a lookback below its first read for a
/// listed case, after its start for a lookup case.
fn covered_from(case: &Case) -> i64 {
    match case.cache {
        Cache::Lookup => case.params.start_ms + MINUTE,
        Cache::Listed | Cache::Any => case.params.start_ms - 16 * DAY,
    }
}

/// `case`'s explain-only engine in `org`, and the two stub servers it
/// reads.
pub(super) async fn case_engine(case: &Case, org: &str) -> (StubServer, StubServer, MetricsEngine) {
    let server = StubServer::start(Mode::Code(60));
    let cache_server = StubServer::start(Mode::Code(60));
    let mut cfg = metrics_config();
    (case.cfg)(&mut cfg);
    let engine = MetricsEngine::new(
        stub_client(&[&server]).await,
        cache(&cache_server, org, covered_from(case)).await,
        cfg,
    )
    .with_rollup_levels(levels())
    .explain_only();
    let engine = match case.cap {
        Some(cap) => engine.with_statement_cap(cap),
        None => engine,
    };
    (server, cache_server, engine)
}

/// One case's record in one tenant, after its resolution is asserted.
async fn record(case: &Case, org: &str) -> String {
    let (_a, _b, engine) = case_engine(case, org).await;
    let expr = pulsus_promql::parse(case.query).expect("parses");
    let mut out = format!("=== case {} tenant '{org}': {}\n", case.id, case.query);
    match engine
        .query_explain_only(&tenant(org), &expr, &case.params, None, false)
        .await
    {
        Err(err) => out.push_str(&format!("err {err:?}\n")),
        Ok(answer) => {
            let sqls: Vec<&str> = answer.statements.iter().map(|s| s.sql.as_str()).collect();
            match case.cache {
                Cache::Listed => assert!(
                    answer.explain.stages.iter().any(
                        |s| s.name == "series_resolution" && s.sql.starts_with("label cache: ")
                    ),
                    "case {} '{org}': listed: {:#?}",
                    case.id,
                    answer.explain.stages
                ),
                Cache::Lookup => assert!(
                    sqls.iter().any(|s| s.contains("metric_series")),
                    "case {} '{org}': a lookup is pending: {sqls:#?}",
                    case.id
                ),
                Cache::Any => {}
            }
            out.push_str(&format!("-- statements {}\n", sqls.len()));
            for statement in sqls {
                out.push_str(statement);
                out.push_str("\n-- end\n");
            }
            out.push_str(&format!("-- explain\n{:#?}\n", answer.explain));
            out.push_str(&format!("-- memory {:?}\n", answer.memory));
        }
    }
    out
}

/// Every case's record, in order.
async fn baseline() -> String {
    let mut out = String::new();
    for case in cases() {
        for org in TENANTS {
            out.push_str(&record(&case, org).await);
        }
    }
    out
}

const EXPECTED: &str = include_str!("../../tests/golden/promql_compiler/c1.txt");

/// **C1**: every first-dispatch statement, every explain field and the
/// memory verdict are main's. Issue #989 steps 6.4a and 6.4b (T64-2,
/// T64b-2): every statement is built through the check, with the tenancy
/// and window rules on, so no valid plan is refused.
#[tokio::test(flavor = "multi_thread")]
async fn compiler_baseline_c1_matches_main() {
    let got = baseline().await;
    let want = EXPECTED;
    for (line_index, (got_line, want_line)) in got.lines().zip(want.lines()).enumerate() {
        assert_eq!(got_line, want_line, "c1.txt line {}", line_index + 1);
    }
    assert_eq!(got.lines().count(), want.lines().count(), "c1.txt lines");
}

/// Writes `c1.txt` from this tree's code.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "regenerates the expected file"]
async fn regenerate() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/golden/promql_compiler/c1.txt"
    );
    std::fs::write(path, baseline().await).expect("write c1.txt");
}

/// **U0**: every expected file is the one its digest in `SHA256SUMS` names,
/// so a file cannot be edited without its digest.
#[test]
fn compiler_baseline_pins_its_files() {
    use sha2::Digest;
    let files: [(&str, &[u8]); 31] = [
        (
            "c1.txt",
            include_bytes!("../../tests/golden/promql_compiler/c1.txt"),
        ),
        (
            "c2_answers.tsv",
            include_bytes!("../../tests/golden/promql_compiler/c2_answers.tsv"),
        ),
        (
            "c2_declared.tsv",
            include_bytes!("../../tests/golden/promql_compiler/c2_declared.tsv"),
        ),
        (
            "c2_statements.tsv",
            include_bytes!("../../tests/golden/promql_compiler/c2_statements.tsv"),
        ),
        (
            "c3.tsv",
            include_bytes!("../../tests/golden/promql_compiler/c3.tsv"),
        ),
        (
            "c4.tsv",
            include_bytes!("../../tests/golden/promql_compiler/c4.tsv"),
        ),
        (
            "p4c_answers.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4c_answers.tsv"),
        ),
        (
            "p4a_answers.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4a_answers.tsv"),
        ),
        (
            "p4a_statements.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4a_statements.tsv"),
        ),
        (
            "p4a2_answers.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4a2_answers.tsv"),
        ),
        (
            "p4a2_statements.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4a2_statements.tsv"),
        ),
        (
            "p4b_answers.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4b_answers.tsv"),
        ),
        (
            "p4b_statements.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p4b_statements.tsv"),
        ),
        (
            "p9b2_forms.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9b2_forms.txt"),
        ),
        (
            "p9b2_sent.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9b2_sent.txt"),
        ),
        (
            "p9b3_forms.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9b3_forms.txt"),
        ),
        (
            "p9b3_staged.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9b3_staged.txt"),
        ),
        (
            "p9b4_match.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9b4_match.txt"),
        ),
        (
            "p9b7_rows.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9b7_rows.txt"),
        ),
        (
            "p9c_settings.txt",
            include_bytes!("../../tests/golden/promql_compiler/p9c_settings.txt"),
        ),
        (
            "promql_compare.txt",
            include_bytes!("../../tests/golden/promql_compiler/promql_compare.txt"),
        ),
        (
            "several_inputs.txt",
            include_bytes!("../../tests/golden/promql_compiler/several_inputs.txt"),
        ),
        (
            "p10_explain.txt",
            include_bytes!("../../tests/golden/promql_compiler/p10_explain.txt"),
        ),
        (
            "p5c_numbers.txt",
            include_bytes!("../../tests/golden/promql_compiler/p5c_numbers.txt"),
        ),
        (
            "p8a2_last_reading.txt",
            include_bytes!("../../tests/golden/promql_compiler/p8a2_last_reading.txt"),
        ),
        (
            "p8a_folds.txt",
            include_bytes!("../../tests/golden/promql_compiler/p8a_folds.txt"),
        ),
        (
            "p8a_level_rows.tsv",
            include_bytes!("../../tests/golden/promql_compiler/p8a_level_rows.tsv"),
        ),
        (
            "p6b_picks.txt",
            include_bytes!("../../tests/golden/promql_compiler/p6b_picks.txt"),
        ),
        (
            "p8b2_pairs.txt",
            include_bytes!("../../tests/golden/promql_compiler/p8b2_pairs.txt"),
        ),
        (
            "p8b_pairs.txt",
            include_bytes!("../../tests/golden/promql_compiler/p8b_pairs.txt"),
        ),
        (
            "p7a_statements.txt",
            include_bytes!("../../tests/golden/promql_compiler/p7a_statements.txt"),
        ),
    ];
    let sums = include_str!("../../tests/golden/promql_compiler/SHA256SUMS");
    assert_eq!(sums.lines().count(), files.len(), "one digest a file");
    for (name, bytes) in files {
        let digest: String = sha2::Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert!(
            sums.lines().any(|l| l == format!("{digest}  {name}")),
            "{name}: its digest {digest} is not in SHA256SUMS"
        );
    }
}

/// **T6-2** (issue #989 step 6.1, design part 1 §4.5): in every statement
/// C1 pins for tenant `t2`, each metrics table read names `t2` in its
/// `WHERE`, `org_id = ''` appears only in the shared marker, and the
/// marker appears exactly where the base has it.
#[test]
fn t6_2_every_read_of_the_t2_statements_names_its_tenant() {
    const MARKER: &str = "kind = 1 AND org_id = '' AND fingerprint = 0";
    const MARKERS: &[(&str, usize, usize)] = &[
        ("2", 1, 1),
        ("3", 1, 1),
        ("3", 2, 1),
        ("8", 1, 1),
        ("10", 1, 1),
        ("11", 1, 1),
        ("12", 1, 1),
        ("13", 1, 1),
        ("16", 1, 1),
        ("17", 1, 1),
        ("18", 1, 1),
        ("23", 1, 1),
        ("24", 1, 1),
    ];
    let tables = |rest: &str| -> bool {
        let name: String = rest
            .chars()
            .take_while(|letter| letter.is_alphanumeric() || *letter == '_')
            .collect();
        matches!(
            name.as_str(),
            "metric_samples"
                | "metric_hist_samples"
                | "metric_series"
                | "metric_labels"
                | "metric_label_index"
        ) || (name.starts_with("metric_samples_")
            && name.ends_with('s')
            && name["metric_samples_".len()..name.len() - 1]
                .chars()
                .all(|c| c.is_ascii_digit()))
    };
    let mut failures = Vec::new();
    let mut statements = 0;
    let mut case = String::new();
    let mut lines = EXPECTED.lines();
    while let Some(line) = lines.next() {
        if let Some(head) = line.strip_prefix("=== case ") {
            case = head.split(' ').next().unwrap_or_default().to_string();
            if !head.contains("tenant 't2'") {
                case.clear();
            }
            continue;
        }
        if case.is_empty() || !line.starts_with("-- statements ") {
            continue;
        }
        let statement_count: usize = line["-- statements ".len()..].parse().expect("a count");
        for number in 1..=statement_count {
            let mut text = String::new();
            for line in lines.by_ref() {
                if line == "-- end" {
                    break;
                }
                text.push_str(line);
                text.push('\n');
            }
            statements += 1;
            for (at, _) in text.match_indices("FROM ") {
                let rest = &text[at + 5..];
                if !tables(rest) {
                    continue;
                }
                let where_line = rest
                    .find("WHERE ")
                    .map(|w| rest[w..].lines().next().unwrap_or_default());
                if !where_line.is_some_and(|w| w.contains("org_id = 't2'")) {
                    failures.push(format!(
                        "case {case} statement {number}: `FROM {}` reads without `t2`: {where_line:?}",
                        rest.lines().next().unwrap_or_default()
                    ));
                }
            }
            let markers = text.matches(MARKER).count();
            if text.matches("org_id = ''").count() != markers {
                failures.push(format!(
                    "case {case} statement {number}: `org_id = ''` outside the marker"
                ));
            }
            let want = MARKERS
                .iter()
                .find(|(c, s, _)| *c == case && *s == number)
                .map_or(0, |(_, _, m)| *m);
            if markers != want {
                failures.push(format!(
                    "case {case} statement {number}: {markers} markers, want {want}"
                ));
            }
        }
    }
    assert!(statements >= 20, "only {statements} statements read");
    assert!(failures.is_empty(), "T6-2:\n{}", failures.join("\n"));
}

/// C1's statements for `id` in tenant `org`, in order.
fn c1_statements(id: &str, org: &str) -> Vec<&'static str> {
    let head = format!("=== case {id} tenant '{org}':");
    let Some(at) = EXPECTED.find(&head) else {
        return Vec::new();
    };
    let block = &EXPECTED[at..];
    let block = &block[..block[1..].find("=== case ").map_or(block.len(), |n| n + 1)];
    let Some(start) = block.find("-- statements ") else {
        return Vec::new();
    };
    let body = &block[start..];
    let body = &body[body.find('\n').map_or(body.len(), |n| n + 1)..];
    let end = body.find("-- explain\n").unwrap_or(body.len());
    body[..end]
        .split("\n-- end\n")
        .filter(|s| !s.is_empty())
        .collect()
}

/// The pins of `id` in tenant `org`: what it sends before it needs a reply.
fn pins_of(id: &str, org: &str) -> Vec<(&'static str, &'static str)> {
    let head = format!("{id} '{org}' #");
    T63A_5
        .iter()
        .copied()
        .filter(|(k, _)| k.starts_with(&head))
        .collect()
}

/// What `case` sends in tenant `org` at a stub that never answers, polled
/// until the stub holds `want` statements, for at most 60 s: each
/// statement's text and its settings, sorted, `query_id` and
/// `log_comment` left out.
async fn sent_before_a_reply(case: &Case, org: &str, want: usize) -> Vec<(String, String)> {
    let server = StubServer::start(Mode::Silent);
    let cache_server = StubServer::start(Mode::Code(60));
    let mut cfg = metrics_config();
    (case.cfg)(&mut cfg);
    let engine = MetricsEngine::new(
        stub_client(&[&server]).await,
        cache(&cache_server, org, covered_from(case)).await,
        cfg,
    )
    .with_rollup_levels(levels());
    let engine = match case.cap {
        Some(cap) => engine.with_statement_cap(cap),
        None => engine,
    };
    let expr = pulsus_promql::parse(case.query).expect("parses");
    let tenant = tenant(org);
    let query = engine.query(&tenant, &expr, &case.params);
    tokio::pin!(query);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while server.recorded().len() < want && std::time::Instant::now() < deadline {
        tokio::select! {
            _ = &mut query => break,
            () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
        }
    }
    server
        .recorded()
        .into_iter()
        .map(|request| {
            let mut pairs: Vec<String> = request
                .url_pairs()
                .into_iter()
                .filter(|(k, _)| k != "query_id" && k != "log_comment")
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            pairs.sort();
            (statement_of(&request.text()).to_string(), pairs.join("&"))
        })
        .collect()
}

/// **T63a-5** (issue #989 step 6.3a): what every C1 case sends, before it
/// needs a reply, is one of C1's statements for the case, with the base's
/// settings for it. One case at a time, each until the stub holds its
/// pinned count. Case 3 sends one statement first, its first or its
/// second, whichever wins a race; both are pinned and it waits for one.
#[tokio::test(flavor = "multi_thread")]
async fn t63a_5_every_case_sends_its_statements_with_their_settings() {
    let mut failures = Vec::new();
    for case in cases() {
        for org in TENANTS {
            let pins = pins_of(case.id, org);
            let want = if case.id == "3" { 1 } else { pins.len() };
            let sent = sent_before_a_reply(&case, org, want).await;
            // At least the count: a statement that arrives after it must
            // still carry its pinned settings (case 3's second, when it is
            // sent too).
            if sent.len() < want {
                failures.push(format!(
                    "case {} '{org}': {} sent, want {want}",
                    case.id,
                    sent.len()
                ));
            }
            let c1 = c1_statements(case.id, org);
            // Review r1 note 2: a statement sent more often than C1 holds
            // it is a duplicate standing in for another expected send.
            for (text, _) in &sent {
                let (sent_times, held) = (
                    sent.iter().filter(|(t, _)| t == text).count(),
                    c1.iter().filter(|s| **s == text).count(),
                );
                if held > 0 && sent_times > held {
                    failures.push(format!(
                        "case {} '{org}': a statement sent {sent_times} times, C1 holds it {held}",
                        case.id
                    ));
                }
            }
            for (text, settings) in sent {
                let Some(idx) = c1.iter().position(|s| *s == text) else {
                    failures.push(format!(
                        "case {} '{org}': a statement C1 does not hold",
                        case.id
                    ));
                    continue;
                };
                let key = format!("{} '{org}' #{idx}", case.id);
                match pins.iter().find(|(k, _)| *k == key) {
                    Some((_, want)) if *want == settings => {}
                    Some(_) => failures.push(format!("{key}: other settings: {settings}")),
                    None => failures.push(format!("{key}: no pin")),
                }
            }
        }
    }
    assert!(failures.is_empty(), "T63a-5:\n{}", failures.join("\n"));
}

/// T63a-5: the settings each statement was sent with on 6.2b's head (its
/// send paths; recorded on the 6.3a tests commit), the union of three runs;
/// with issue #1125's two on a statement that gives an aggregate.
const T63A_5: &[(&str, &str)] = &[
    (
        "10 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "1 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "10 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "11 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, matched UInt32, side UInt8, grouped UInt32&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "11 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, matched UInt32, side UInt8, grouped UInt32&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "12 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "12 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "13 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "13 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "14 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "14 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "15 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "15 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "16 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "16 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "17 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "17 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "18 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "18 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "1 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "2 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "23 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, matched UInt32, side UInt8, grouped UInt32&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "23 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, matched UInt32, side UInt8, grouped UInt32&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "24 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "24 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "26 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "26 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "27 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "27 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "28 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "28-299 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "28-299 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "28 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "2b '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "2b 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "2 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "3 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "3 '' #1",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "3 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "3 't2' #1",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "4 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "4 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "5 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "5 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "6 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "6 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "7 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "7b '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "7b 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "7 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "8 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "8 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "9 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "9 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&group_by_overflow_mode=throw&join_algorithm=hash&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&network_compression_method=lz4&optimize_empty_string_comparisons=0&optimize_skip_unused_shards=0&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "29 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "29 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "30 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "30 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "31 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "31 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "32 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "32 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "33 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "33 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "34 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "34 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "35 '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "35 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "31s '' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
    (
        "31s 't2' #0",
        "compress=1&database=default&default_format=RowBinaryWithNamesAndTypes&distinct_overflow_mode=throw&distributed_group_by_no_merge=0&empty_result_for_aggregation_by_empty_set=0&enable_parallel_replicas=0&fallback_to_stale_replicas_for_distributed_queries=1&group_by_overflow_mode=throw&ids_lhs_format=RowBinary&ids_lhs_structure=fp UInt128, rank UInt64, labels String&join_overflow_mode=throw&max_block_size=65409&max_bytes_before_external_group_by=0&max_execution_time=5.000&max_memory_usage=8589934592&max_parallel_replicas=1&max_query_size=8388608&max_replica_delay_for_distributed_queries=5&network_compression_method=lz4&optimize_aggregators_of_group_by_keys=0&optimize_empty_string_comparisons=0&optimize_group_by_function_keys=0&optimize_skip_unused_shards=0&prefer_localhost_replica=1&read_overflow_mode=throw&read_overflow_mode_leaf=throw&result_overflow_mode=throw&set_overflow_mode=throw&skip_unavailable_shards=0&skip_unavailable_shards_mode=unavailable_or_table_missing&sort_overflow_mode=throw&timeout_overflow_mode=throw&timeout_overflow_mode_leaf=throw&transfer_overflow_mode=throw",
    ),
];
