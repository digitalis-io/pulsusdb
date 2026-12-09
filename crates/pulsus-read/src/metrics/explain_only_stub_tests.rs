//! Issue #914 (U9): an explain-only engine sends nothing to any server —
//! not the engine's, and not the label cache's — on the three common
//! paths: a concrete-name selector the cache cannot list (its fallback
//! read), a selector with no metric name (statement R), and a pushed range
//! aggregation. Each stub counts every request on arrival, so a send of any
//! kind, tagged or not, moves its count.

use std::sync::Arc;

use pulsus_model::Tenant;

use super::exec::{MetricQueryParams, MetricsEngine};
use super::labels::LabelCache;
use super::pass_failure_tests::{cache_config, stub_client};
use super::read_cache_stub_tests::metrics_config;
use super::stub_server::{Mode, StubServer};

const T: i64 = 1_765_000_000_000;

async fn engine(a: &StubServer, b: &StubServer) -> MetricsEngine {
    MetricsEngine::new(
        stub_client(&[a]).await,
        Arc::new(LabelCache::new(stub_client(&[b]).await, cache_config())),
        metrics_config(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn an_explain_only_engine_sends_nothing_to_either_server() {
    let a = StubServer::start(Mode::Code(60));
    let b = StubServer::start(Mode::Code(60));

    // The count sees a request no statement path records: a ping.
    let probe = stub_client(&[&a]).await;
    let before = a.arrived();
    probe.ping().await.expect("the stub answers a ping");
    assert_eq!(a.arrived(), before + 1, "a ping arrives");
    assert_eq!(a.requests(), Vec::<String>::new(), "a ping is not recorded");

    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let instant = MetricQueryParams {
        start_ms: T,
        end_ms: T,
        step_ms: 0,
        peer_view: None,
    };
    let range = MetricQueryParams {
        start_ms: T - 1_800_000,
        end_ms: T,
        step_ms: 60_000,
        peer_view: None,
    };
    let only = engine(&a, &b).await.explain_only();
    let (a0, b0) = (a.arrived(), b.arrived());
    // Each call lists its own statements only, on one engine reused.
    let mut earlier: Vec<String> = Vec::new();
    for (q, p) in [
        (r#"m{job="x"}"#, instant.clone()),
        (r#"{job="x"}"#, instant.clone()),
        ("sum(rate(m[5m]))", range),
    ] {
        let expr = pulsus_promql::parse(q).expect("parses");
        let answer = only
            .query_explain_only(&tenant, &expr, &p, None, false)
            .await
            .unwrap_or_else(|e| panic!("{q}: {e:?}"));
        assert!(
            !answer.statements.is_empty(),
            "{q}: lists its first statement"
        );
        for st in &answer.statements {
            assert!(
                !earlier.contains(&st.sql),
                "{q}: lists an earlier call's statement: {}",
                st.sql
            );
        }
        earlier.extend(answer.statements.iter().map(|st| st.sql.clone()));
    }
    assert_eq!(a.arrived(), a0, "nothing reached the engine's server");
    assert_eq!(b.arrived(), b0, "nothing reached the label cache's server");

    // Control: the ordinary entry point on the same engine, not explain-only.
    let plain = engine(&a, &b).await;
    let a1 = a.arrived();
    let _ = plain
        .query(
            &tenant,
            &pulsus_promql::parse(r#"m{job="x"}"#).expect("parses"),
            &instant,
        )
        .await;
    assert!(a.arrived() > a1, "the ordinary run sends");
}

/// The discovery filters of `q`'s selectors, as the server builds them.
fn filters(q: &str) -> Vec<super::matcher::DiscoveryFilter> {
    let expr = pulsus_promql::parse(q).expect("parses");
    pulsus_promql::exemplar_selectors(&expr)
        .expect("selectors")
        .into_iter()
        .map(
            |(metric_name, name_matchers, matchers)| super::matcher::DiscoveryFilter {
                metric_name,
                name_matchers,
                matchers,
            },
        )
        .collect()
}

/// **A9 (issue #914 part 2)**: each discovery call on an explain-only
/// engine sends nothing, and its record lists what it would send first,
/// whether those rows decide what it sends next, and the probe's note.
#[tokio::test(flavor = "multi_thread")]
async fn discovery_on_an_explain_only_engine_sends_nothing() {
    use super::matcher::DataWindow;
    use crate::ReadError;
    use pulsus_clickhouse::ChError;
    let a = StubServer::start(Mode::Code(60));
    let b = StubServer::start(Mode::Code(60));
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let w = DataWindow {
        start_ms: T - 3_600_000,
        end_ms: T,
    };
    let only = engine(&a, &b).await.explain_only();
    let (a0, b0) = (a.arrived(), b.arrived());
    let tenants0 = only.resolver.tenants_in_use();
    let job_x = filters(r#"m{job="x"}"#);
    let job_y = filters(r#"m{job="y"}"#);
    let by_name = filters(r#"{__name__=~"m|n"}"#);
    let m = filters("m");
    let two_direct: Vec<_> = job_x.iter().chain(&job_y).cloned().collect();
    let direct_and_probe: Vec<_> = job_x.iter().chain(&by_name).cloned().collect();
    // (call, statements listed, lead, the probe's note)
    let mut results: Vec<(&str, Result<(), ReadError>, crate::logql::WithheldRun)> = Vec::new();
    macro_rules! call {
        ($what:expr, $fut:expr) => {{
            let r = $fut.await.map(|_| ());
            let run = only.take_explain_only();
            assert!(
                only.take_explain_only().statements.is_empty(),
                "{}: a second take is empty",
                $what
            );
            assert_eq!(
                only.resolver.tenants_in_use(),
                tenants0,
                "{}: no tenant registered",
                $what
            );
            results.push(($what, r, run));
        }};
    }
    call!("label_names", only.label_names(&tenant, &[], w));
    call!(
        "label_values job",
        only.label_values(&tenant, "job", &[], w)
    );
    call!(
        "label_values __name__",
        only.label_values(&tenant, "__name__", &[], w)
    );
    call!("series m{job=x}", only.series(&tenant, &job_x, w));
    call!("series by name", only.series(&tenant, &by_name, w));
    call!("metadata", only.metadata(&tenant, None, None, None));
    call!("exemplars", only.exemplars(&tenant, &m, w));
    call!("series two direct", only.series(&tenant, &two_direct, w));
    call!(
        "series direct and probe",
        only.series(&tenant, &direct_and_probe, w)
    );
    let want: [(usize, bool, bool); 9] = [
        (1, false, false),
        (1, false, false),
        (1, false, false),
        (1, false, false),
        (1, true, true),
        (1, false, false),
        (1, true, false),
        (2, false, false),
        (2, true, true),
    ];
    for ((what, r, run), (n, lead, note)) in results.iter().zip(want) {
        assert!(
            matches!(r, Err(ReadError::Clickhouse(ChError::NotSent))),
            "{what}: {r:?}"
        );
        assert_eq!(run.statements.len(), n, "{what}: {:?}", run.statements);
        assert_eq!(run.lead, lead, "{what}");
        if note {
            assert_eq!(run.notes.len(), 1, "{what}: {:?}", run.notes);
            assert_eq!(
                run.notes[0].1, "label cache cannot list: ColdCache",
                "{what}"
            );
            assert!(
                run.statements.iter().any(|s| s.sql == run.notes[0].0),
                "{what}: the note's statement is listed"
            );
            assert!(
                run.notes[0].0.starts_with("SELECT DISTINCT metric_name\n"),
                "{what}: the note is the name probe's: {}",
                run.notes[0].0
            );
        } else {
            assert!(run.notes.is_empty(), "{what}: {:?}", run.notes);
        }
    }
    assert_eq!(a.arrived(), a0, "nothing reached the engine's server");
    assert_eq!(b.arrived(), b0, "nothing reached the label cache's server");

    // Control: the same call on an engine that sends, counted from after
    // the engine is built (building it checks the connection).
    let plain = engine(&a, &b).await;
    let a1 = a.arrived();
    let _ = plain.metadata(&tenant, None, None, None).await;
    assert!(a.arrived() > a1, "the ordinary run sends");
}
