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
