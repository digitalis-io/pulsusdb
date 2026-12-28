//! Issue #778 (#803's rule): the read cache's poll and fill against stub
//! servers. A poll is one read request on one server, saved only when an
//! attempt succeeds; a range request whose engine met a server failure
//! stores nothing.
//!
//! **Which server answers which statement**, as in
//! [`super::pass_failure_tests`]: the pool is `ChPool::connect` over the
//! stubs in order, unzoned and fresh per test. Building the client takes
//! `rr = 0` (the first stub listed); the poll rebinds at the start of every
//! attempt, so its first attempt binds `rr = 1`, the second stub listed
//! (`X`), and a second attempt the next healthy one (`Y`, the first).

use std::sync::Arc;

use pulsus_clickhouse::ServerFailure;
use pulsus_model::Tenant;

use super::exec::{MetricQueryParams, MetricsConfig, MetricsEngine};
use super::labels::LabelCache;
use super::pass_failure_tests::{cache_config, stub_client};
use super::read_cache::{
    CacheKey, Header, PollRead, RangeRequest, ReadCache, ReadCacheConfig, answer_range_on,
    poll_once,
};
use super::rollup::{Level, LevelSlot, Levels};
use super::stub_server::{Mode, Reply, StubServer};

const NOW_MS: i64 = 10_000_000_000;

fn e_lag() -> Reply {
    Reply::Empty(vec![("lag_s", "UInt64")])
}

fn e_wm() -> Reply {
    Reply::Empty(vec![
        ("level", "UInt32"),
        ("shard", "UInt32"),
        ("watermark_ms", "Int64"),
    ])
}

fn e_ids() -> Reply {
    Reply::Empty(vec![("ids", "Array(String)")])
}

/// The poll's cache and level slot: clustered, one 60 s level, a saved
/// read from 5 s before `NOW_MS`.
fn poll_rig() -> (ReadCache, LevelSlot) {
    let cache = ReadCache::new(ReadCacheConfig {
        budget_bytes: 1 << 20,
        tenant_share_pct: 50,
        clustered: true,
    })
    .with_clock(|| NOW_MS);
    let levels = LevelSlot::new();
    levels.set(Levels {
        levels: vec![Level {
            res_ms: 60_000,
            table: "metric_samples_60s_dist".to_string(),
            from_ms: 0,
        }],
        shards: 1,
        counter_buckets: 0,
    });
    cache.commit_poll(PollRead {
        lag: Some((NOW_MS - 5_000, 3)),
        watermarks: Some((NOW_MS - 5_000, vec![(60_000, 777)])),
        shard_watermarks: Vec::new(),
        identity: (NOW_MS - 5_000, vec!["db".to_string()]),
    });
    (cache, levels)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_poll_whose_identity_read_fails_after_lag_and_watermarks_saves_nothing() {
    let stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), Reply::Code(60)]));
    let client = stub_client(&[&stub]).await;
    let (cache, levels) = poll_rig();
    let before = cache.poll_view();
    let generation_before = cache.generation();
    poll_once(&cache, &client, "d", Some("c"), &levels).await;
    assert_eq!(cache.poll_view(), before, "nothing saved");
    assert_eq!(cache.generation(), generation_before, "generation");
    assert_eq!(cache.snapshot().poll_failures_total, 1, "one failure");
    assert_eq!(stub.answered(), 3, "{:?}", stub.requests());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_poll_that_fails_on_both_servers_saves_nothing_and_counts_one_failure() {
    let second_stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), Reply::Code(210)]));
    let first_stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), Reply::Code(210)]));
    let client = stub_client(&[&second_stub, &first_stub]).await;
    let (cache, levels) = poll_rig();
    let before = cache.poll_view();
    let generation_before = cache.generation();
    poll_once(&cache, &client, "d", Some("c"), &levels).await;
    assert_eq!(cache.poll_view(), before, "nothing saved");
    assert_eq!(cache.generation(), generation_before, "generation");
    assert_eq!(cache.snapshot().poll_failures_total, 1, "one failure");
    assert_eq!(first_stub.answered(), 3, "X: {:?}", first_stub.requests());
    assert_eq!(second_stub.answered(), 3, "Y: {:?}", second_stub.requests());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_poll_that_fails_over_saves_only_the_second_servers_reads() {
    let second_stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), e_ids()]));
    let first_stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), Reply::Code(210)]));
    let client = stub_client(&[&second_stub, &first_stub]).await;
    let (cache, levels) = poll_rig();
    let generation_before = cache.generation();
    poll_once(&cache, &client, "d", Some("c"), &levels).await;
    let view = cache.poll_view();
    assert_eq!(
        view.lag,
        vec![(NOW_MS - 5_000, 3), (NOW_MS, 0)],
        "one lag entry added"
    );
    assert_eq!(
        view.watermarks,
        Some((NOW_MS, vec![(60_000, 0)])),
        "watermarks"
    );
    assert_eq!(view.identity, Some(Vec::new()), "identity");
    assert_eq!(view.identity_ok_at, Some(NOW_MS), "identity_ok_at");
    assert_eq!(
        cache.generation(),
        generation_before + 1,
        "a new identity clears"
    );
    assert_eq!(cache.snapshot().clears_total, 1, "one clear");
    assert_eq!(cache.snapshot().poll_failures_total, 0, "no failure");
    assert_eq!(first_stub.answered(), 3, "X: {:?}", first_stub.requests());
    assert_eq!(second_stub.answered(), 3, "Y: {:?}", second_stub.requests());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_poll_whose_lag_read_fails_sends_nothing_more_and_saves_nothing() {
    let stub = StubServer::start(Mode::Script(vec![Reply::Code(60)]));
    let client = stub_client(&[&stub]).await;
    let (cache, levels) = poll_rig();
    let before = cache.poll_view();
    let generation_before = cache.generation();
    poll_once(&cache, &client, "d", Some("c"), &levels).await;
    assert_eq!(cache.poll_view(), before, "nothing saved");
    assert_eq!(cache.generation(), generation_before, "generation");
    assert_eq!(cache.snapshot().poll_failures_total, 1, "one failure");
    assert_eq!(stub.answered(), 1, "{:?}", stub.requests());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_poll_whose_watermark_read_fails_sends_nothing_more_and_saves_nothing() {
    let stub = StubServer::start(Mode::Script(vec![e_lag(), Reply::Code(60)]));
    let client = stub_client(&[&stub]).await;
    let (cache, levels) = poll_rig();
    let before = cache.poll_view();
    let generation_before = cache.generation();
    poll_once(&cache, &client, "d", Some("c"), &levels).await;
    assert_eq!(cache.poll_view(), before, "nothing saved");
    assert_eq!(cache.generation(), generation_before, "generation");
    assert_eq!(cache.snapshot().poll_failures_total, 1, "one failure");
    assert_eq!(stub.answered(), 2, "{:?}", stub.requests());
}

/// Q6 (review note 1): every statement of one poll goes to the one server
/// its attempt bound, so a poll that sent each statement on a binding of
/// its own would spread them over both.
#[tokio::test(flavor = "multi_thread")]
async fn a_poll_reads_all_its_statements_on_one_server() {
    let second_stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), e_ids()]));
    let first_stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), e_ids()]));
    let client = stub_client(&[&second_stub, &first_stub]).await;
    let (cache, levels) = poll_rig();
    poll_once(&cache, &client, "d", Some("c"), &levels).await;
    assert_eq!(cache.snapshot().poll_failures_total, 0, "no failure");
    assert_eq!(first_stub.answered(), 3, "X: {:?}", first_stub.requests());
    assert_eq!(second_stub.answered(), 0, "Y: {:?}", second_stub.requests());
}

pub(super) fn metrics_config() -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        db: "d".to_string(),
        samples_table: "metric_samples".to_string(),
        hist_samples_table: "metric_hist_samples".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        label_index_table: "metric_label_index".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: true,
        max_metric_fanout: 1_000,
        max_cache_scan: 200_000,
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
    }
}

/// W1 (one case): `answer_range_on` over an engine, with a server failure
/// injected or not, for the range query `1`.
async fn w1_case(fail: bool) -> (Header, u64, usize) {
    let stub = StubServer::start(Mode::Script(Vec::new()));
    let engine = MetricsEngine::new(
        stub_client(&[&stub]).await,
        Arc::new(LabelCache::new(stub_client(&[&stub]).await, cache_config())),
        metrics_config(),
    );
    let engine = if fail {
        engine.with_injected_failure(ServerFailure {
            endpoint: 0,
            message: "injected".to_string(),
        })
    } else {
        engine
    };
    let cache = ReadCache::new(ReadCacheConfig {
        budget_bytes: 64 * 1024 * 1024,
        tenant_share_pct: 50,
        clustered: false,
    })
    .with_clock(|| NOW_MS);
    cache.commit_poll(PollRead {
        lag: None,
        watermarks: None,
        shard_watermarks: Vec::new(),
        identity: (NOW_MS, vec!["db".to_string()]),
    });
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let expr = pulsus_promql::parse("1").expect("parse");
    let end = (NOW_MS - 1_800_000).div_euclid(15_000) * 15_000;
    let params = MetricQueryParams {
        start_ms: end - 7_200_000,
        end_ms: end,
        step_ms: 15_000,
        peer_view: None,
    };
    let whole = engine.compile_whole(&expr, &params);
    let req = RangeRequest {
        key: CacheKey::new(
            tenant.clone(),
            "1",
            &params,
            engine.lookback_ms(),
            whole.resolution_ms(),
        ),
        query: "1",
        params: params.clone(),
        facts: whole.facts().expect("facts"),
        retention_floor_ms: Some(i64::MIN),
        sweep_time_ms: None,
    };
    let outcome = answer_range_on(&cache, &engine, &tenant, &expr, &whole, req)
        .await
        .expect("answered");
    (outcome.header, cache.usage().1, stub.answered())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_engine_with_a_server_failure_stores_no_fill() {
    let (header, kept, sent) = w1_case(false).await;
    assert_eq!(header, Header::Miss, "(b) control: kept");
    assert_eq!(kept, 1, "(b) control: one entry");
    assert_eq!(sent, 0, "(b) no statement");
    let (header, kept, sent) = w1_case(true).await;
    assert_eq!(header, Header::Bypass, "(a) with a failure: header");
    assert_eq!(kept, 0, "(a) with a failure: nothing kept");
    assert_eq!(sent, 0, "(a) no statement");
}

// -- issue #989 step 2.2: a range request compiles once ----------------------

mod compile_once {
    use std::sync::Arc;

    use pulsus_model::Tenant;

    use super::super::compiled::plan_probe;
    use super::super::exec::{MetricQueryParams, MetricsEngine};
    use super::super::labels::LabelCache;
    use super::super::pass_failure_tests::{cache_config, stub_client};
    use super::super::read_cache::{
        CacheKey, Header, PollRead, RangeRequest, ReadCache, ReadCacheConfig, answer_range_on,
        shape_probe,
    };
    use super::super::stub_server::{Mode, Reply, StubServer};
    use super::{NOW_MS, metrics_config};

    const QUERY: &str = "sum(rate(m[5m]))";

    fn leb(out: &mut Vec<u8>, mut len: usize) {
        loop {
            let byte = (len & 0x7f) as u8;
            len >>= 7;
            if len == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    fn string(out: &mut Vec<u8>, text: &str) {
        leb(out, text.len());
        out.extend_from_slice(text.as_bytes());
    }

    /// The series lookup `QUERY`'s selector sends: one series `m{i="1"}`
    /// ([`super::super::rows::RegistrationRow`]).
    fn series() -> Reply {
        let (labels, _) =
            pulsus_model::LabelSet::from_normalized([("i".to_string(), "1".to_string())]);
        let mut out = Vec::new();
        out.extend_from_slice(&7_000_001u128.to_le_bytes());
        string(&mut out, "m");
        out.extend_from_slice(
            &(NOW_MS - 3_600_000)
                .div_euclid(3_600_000)
                .wrapping_mul(3_600_000)
                .to_le_bytes(),
        );
        string(&mut out, &labels.to_canonical_json());
        Reply::Rows(
            vec![
                ("fingerprint", "UInt128"),
                ("metric_name", "String"),
                ("bucket_ms", "Int64"),
                ("labels", "String"),
            ],
            out,
        )
    }

    /// The pushed `sum`'s rows: `QUERY`'s second statement, one group with a
    /// value at every step of the request.
    fn agg() -> Reply {
        let points = (request().end_ms - request().start_ms) / request().step_ms + 1;
        let mut out = Vec::new();
        for gi in 0..points {
            leb(&mut out, 0);
            out.extend_from_slice(&(gi as u32).to_le_bytes());
            out.push(0);
            out.extend_from_slice(&1.0f64.to_le_bytes());
        }
        Reply::Rows(
            vec![
                ("gid", "Array(Tuple(String, String))"),
                ("gi", "UInt32"),
                ("agg", "Nullable(Float64)"),
            ],
            out,
        )
    }

    /// The header of [`super::super::sample_rows::LabelledPairedRow`].
    fn e_paired() -> Reply {
        Reply::Empty(vec![
            ("arm", "UInt8"),
            ("fingerprint", "UInt128"),
            ("t", "Int64"),
            ("v", "Float64"),
            (
                "h",
                "Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), \
                 Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8, \
                 String))",
            ),
        ])
    }

    /// What one request did, counted from before `compile_whole`.
    #[derive(Debug)]
    struct Seen {
        header: Header,
        through_ms: Option<i64>,
        plans: u64,
        shapes: u64,
        sent: usize,
    }

    struct Rig {
        stub: StubServer,
        engine: MetricsEngine,
        cache: ReadCache,
        tenant: Tenant,
    }

    /// `QUERY`'s statements: the series lookup, then the pushed `sum`.
    fn q_stub() -> Mode {
        Mode::Route {
            prefix: "WITH",
            reply: agg(),
            otherwise: series(),
        }
    }

    /// `m @ 100`'s one statement: its labelled samples, answered empty.
    fn at_stub() -> Mode {
        Mode::Route {
            prefix: "",
            reply: e_paired(),
            otherwise: e_paired(),
        }
    }

    async fn rig(mode: Mode) -> Rig {
        let stub = StubServer::start(mode);
        let engine = MetricsEngine::new(
            stub_client(&[&stub]).await,
            Arc::new(LabelCache::new(stub_client(&[&stub]).await, cache_config())),
            metrics_config(),
        );
        let cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: 64 * 1024 * 1024,
            tenant_share_pct: 50,
            clustered: false,
        })
        .with_clock(|| NOW_MS);
        cache.commit_poll(PollRead {
            lag: None,
            watermarks: None,
            shard_watermarks: Vec::new(),
            identity: (NOW_MS, vec!["db".to_string()]),
        });
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        Rig {
            stub,
            engine,
            cache,
            tenant,
        }
    }

    /// Two hours at 15 s ending 60 s before the cache's clock: inside the
    /// settling window, so a hit evaluates a tail.
    fn request() -> MetricQueryParams {
        let end = (NOW_MS - 60_000).div_euclid(15_000) * 15_000;
        MetricQueryParams {
            start_ms: end - 7_200_000,
            end_ms: end,
            step_ms: 15_000,
            peer_view: None,
        }
    }

    impl Rig {
        /// `query` over `params` through the cache, as `run_range_query` sends it.
        async fn ask(&self, query: &'static str, params: &MetricQueryParams) -> Seen {
            let expr = pulsus_promql::parse(query).expect("parses");
            let sent = self.stub.answered();
            plan_probe::CALLS.with(|c| c.set(0));
            shape_probe::reset();
            let whole = self.engine.compile_whole(&expr, params);
            let req = RangeRequest {
                key: CacheKey::new(
                    self.tenant.clone(),
                    query,
                    params,
                    self.engine.lookback_ms(),
                    whole.resolution_ms(),
                )
                .with_levels_id(whole.levels_id()),
                query,
                params: params.clone(),
                facts: whole.facts().expect("facts"),
                retention_floor_ms: Some(i64::MIN),
                sweep_time_ms: None,
            };
            let outcome =
                answer_range_on(&self.cache, &self.engine, &self.tenant, &expr, &whole, req)
                    .await
                    .unwrap_or_else(|e| panic!("{query}: {e:?}"));
            Seen {
                header: outcome.header,
                through_ms: outcome.through_ms,
                plans: plan_probe::CALLS.with(|c| c.get()),
                shapes: shape_probe::calls(),
                sent: self.stub.answered() - sent,
            }
        }
    }

    /// (a) a miss, (b) the same request again: a hit with a tail, (c) a
    /// shape bypass (`@`), on a stub of its own that answers its statement,
    /// and (d) `QUERY` uncached, on a current-thread runtime.
    async fn run() -> (Seen, Seen, Seen, u64) {
        let warm_rig = rig(q_stub()).await;
        let params = request();
        let first = warm_rig.ask(QUERY, &params).await;
        let second = warm_rig.ask(QUERY, &params).await;
        let at_answer = rig(at_stub()).await.ask("m @ 100", &params).await;
        shape_probe::reset();
        let expr = pulsus_promql::parse(QUERY).expect("parses");
        warm_rig
            .engine
            .query(&warm_rig.tenant, &expr, &params)
            .await
            .expect("answers");
        (first, second, at_answer, shape_probe::calls())
    }

    /// **V2-1**: a miss and a shape bypass plan once; a hit plans the whole
    /// request and its tail. The statements are the base's.
    #[tokio::test]
    async fn v2_1_a_range_request_plans_once() {
        let (first, second, third, _) = run().await;
        let params = request();
        assert_eq!(
            (first.header, second.header, third.header),
            (Header::Miss, Header::Hit, Header::Bypass)
        );
        let through = second.through_ms.expect("a hit keeps points");
        assert!(
            through + params.step_ms <= params.end_ms,
            "a non-empty tail: {second:?}"
        );
        assert!(second.sent > 0, "the tail sent a statement: {second:?}");
        assert_eq!(
            (first.plans, second.plans, third.plans),
            (1, 2, 1),
            "planner calls: {first:?} {second:?} {third:?}"
        );
        assert_eq!(
            (first.sent, second.sent, third.sent),
            V2_1_SENT,
            "statements: {first:?} {second:?} {third:?}"
        );
    }

    /// V2-1: the statements each request sent on the base (1187979d), 1, 1 and
    /// 2, and in the first two the node's lookup, sent first (step P8a).
    const V2_1_SENT: (usize, usize, usize) = (2, 2, 2);

    /// **V2-7 (a)–(d)**: the shape gate is decided once per plan: a miss
    /// once, a hit for the whole request and for its tail, a bypass once,
    /// and an uncached query not at all.
    #[tokio::test]
    async fn v2_7_the_shape_is_decided_once_per_plan() {
        let (first, second, third, fourth) = run().await;
        assert_eq!(
            (first.shapes, second.shapes, third.shapes, fourth),
            (1, 2, 1, 0),
            "shape decisions: {first:?} {second:?} {third:?}"
        );
    }
}

// -- issue #810: a routed hit is one read ------------------------------------

mod t19 {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pulsus_promql::Annotations;

    use super::super::exec::{MetricQueryParams, PlanFacts, ReadMix};
    use super::super::pass_failure_tests::stub_client;
    use super::super::read_cache::{
        Answer, CacheKey, EvalFacts, Evaluated, Header, PollRead, RangeRequest, ReadCache,
        ReadCacheConfig, answer_range, poll_once,
    };
    use super::super::rollup::{Level, LevelSlot, Levels};
    use super::super::stub_server::{Mode, StubServer};
    use super::{NOW_MS, e_ids, e_lag, e_wm};
    use crate::logql::{MatrixSeries, QueryResult};

    const QUERY: &str = "rate(x[5m])";

    /// A single-node cache with a fresh identity and the 60 s level built to
    /// 10 minutes before `NOW_MS`.
    fn cache() -> ReadCache {
        let kept_cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: 64 * 1024 * 1024,
            tenant_share_pct: 50,
            clustered: false,
        })
        .with_clock(|| NOW_MS);
        commit(&kept_cache);
        kept_cache
    }

    fn commit(kept_cache: &ReadCache) {
        kept_cache.commit_poll(PollRead {
            lag: None,
            watermarks: Some((NOW_MS, vec![(60_000, NOW_MS - 600_000)])),
            shard_watermarks: Vec::new(),
            identity: (NOW_MS, vec!["db".to_string()]),
        });
    }

    /// Two hours at 15 s ending 30 minutes before `NOW_MS`, shifted by `by`.
    fn window(by: i64) -> MetricQueryParams {
        let end = (NOW_MS - 1_800_000).div_euclid(15_000) * 15_000 + by;
        MetricQueryParams {
            start_ms: end - 7_200_000,
            end_ms: end,
            step_ms: 15_000,
            peer_view: None,
        }
    }

    fn request(params: MetricQueryParams) -> RangeRequest<'static> {
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        RangeRequest {
            key: CacheKey::new(tenant, QUERY, &params, 300_000, Some(60_000)),
            query: QUERY,
            params,
            facts: PlanFacts {
                shape_allowed: true,
                oldest_input_ms: 0,
                reach_ms: 0,
            },
            retention_floor_ms: Some(i64::MIN),
            sweep_time_ms: None,
        }
    }

    /// A one-series matrix over the grid of `params`, value `base + at_ms / 1000`.
    fn matrix(params: &MetricQueryParams, base: f64) -> QueryResult {
        let mut points = Vec::new();
        let mut at_ms = params.start_ms;
        while at_ms <= params.end_ms {
            points.push((at_ms, base + (at_ms / 1000) as f64));
            at_ms += params.step_ms;
        }
        QueryResult::Matrix(vec![MatrixSeries {
            labels: vec![("job".to_string(), "x".to_string())],
            points,
        }])
    }

    fn info() -> Annotations {
        let mut annotations = Annotations::new();
        annotations.info_at(0, "an info");
        annotations
    }

    fn routed(raw: bool) -> EvalFacts {
        EvalFacts {
            charged: 10,
            reads: ReadMix::AllRouted,
            raw,
        }
    }

    #[derive(Default)]
    struct Calls {
        full: AtomicUsize,
        tail: AtomicUsize,
    }

    type Evaluation = Result<Evaluated, ()>;

    /// One request through `cache`: `full` answers `base` 1,000 with
    /// `full_ann`; `tail` answers `base` 0 with `tail_ann` and `tail_facts`,
    /// after running `during_tail`.
    async fn run(
        cache: &ReadCache,
        calls: &Calls,
        params: MetricQueryParams,
        full_ann: Annotations,
        tail_ann: Annotations,
        tail_facts: EvalFacts,
        during_tail: impl FnOnce(),
    ) -> Answer {
        let full = |q: MetricQueryParams| {
            calls.full.fetch_add(1, Ordering::SeqCst);
            async move { Evaluation::Ok((matrix(&q, 1_000.0), full_ann, routed(false))) }
        };
        let tail = |q: MetricQueryParams| {
            calls.tail.fetch_add(1, Ordering::SeqCst);
            during_tail();
            async move { Evaluation::Ok((matrix(&q, 0.0), tail_ann, tail_facts)) }
        };
        answer_range(cache, request(params), full, tail, &|| true)
            .await
            .expect("answered")
    }

    /// The first request, a miss that keeps its points.
    async fn kept(cache: &ReadCache) {
        let calls = Calls::default();
        let outcome = run(
            cache,
            &calls,
            window(0),
            Annotations::new(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await;
        assert_eq!(
            outcome.header,
            Header::Miss,
            "the first request keeps its points"
        );
    }

    fn counts(calls: &Calls) -> (usize, usize) {
        (
            calls.tail.load(Ordering::SeqCst),
            calls.full.load(Ordering::SeqCst),
        )
    }

    /// No kept point in `outcome`: every point is `full`'s, `base` 1,000.
    fn all_full(outcome: &Answer, params: &MetricQueryParams) -> bool {
        outcome.result == matrix(params, 1_000.0)
    }

    fn stored(cache: &ReadCache, params: MetricQueryParams) -> bool {
        cache.lookup(&request(params).key).is_some()
    }

    /// **T19 (issue #810, D14): a routed hit is one read.**
    #[tokio::test(flavor = "multi_thread")]
    async fn a_routed_hit_is_one_read() {
        let p2 = window(60_000);

        // (a) A kept answer with no annotation; the tail returns an info.
        let kept_cache = cache();
        kept(&kept_cache).await;
        let calls = Calls::default();
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            info(),
            routed(false),
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (1, 0), "(a) tail, full");
        assert_eq!(outcome.header, Header::Hit, "(a) header");
        assert_eq!(
            outcome.annotations.base_messages(),
            info().base_messages(),
            "(a) the tail's annotations"
        );

        // (b) The miss path's answer carries an info: nothing is kept.
        let kept_cache = cache();
        let calls = Calls::default();
        run(
            &kept_cache,
            &calls,
            window(0),
            info(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await;
        assert!(!stored(&kept_cache, window(0)), "(b) nothing stored");

        // (c) The tail is read raw (addendum r6): merged with the kept
        // points and answered, and nothing is stored.
        let kept_cache = cache();
        kept(&kept_cache).await;
        let before = kept_cache
            .lookup(&request(window(0)).key)
            .expect("kept")
            .c1_ms;
        let calls = Calls::default();
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            Annotations::new(),
            routed(true),
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (1, 0), "(c) tail, full");
        assert_eq!(outcome.header, Header::Hit, "(c) a hit");
        let QueryResult::Matrix(series) = &outcome.result else {
            panic!("(c) a matrix: {:?}", outcome.result)
        };
        let want: Vec<(i64, f64)> = {
            let mut at_ms = p2.start_ms;
            let mut points = Vec::new();
            while at_ms <= p2.end_ms {
                let base = if at_ms <= before { 1_000.0 } else { 0.0 };
                points.push((at_ms, base + (at_ms / 1000) as f64));
                at_ms += p2.step_ms;
            }
            points
        };
        assert_eq!(series.len(), 1, "(c) one series");
        assert_eq!(series[0].points, want, "(c) kept points, then the tail's");
        assert_eq!(
            kept_cache.lookup(&request(p2.clone()).key).map(|e| e.c1_ms),
            Some(before),
            "(c) nothing stored"
        );

        // (d) The cache is cleared from inside the tail.
        let kept_cache = Arc::new(cache());
        kept(&kept_cache).await;
        let calls = Calls::default();
        let inner = Arc::clone(&kept_cache);
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            Annotations::new(),
            routed(false),
            move || inner.clear(),
        )
        .await;
        assert_eq!(counts(&calls), (1, 0), "(d) tail, full");
        assert!(!all_full(&outcome, &p2), "(d) the merge is served");
        assert!(!stored(&kept_cache, p2.clone()), "(d) nothing stored");

        // (e) Cleared before the request.
        let kept_cache = cache();
        kept(&kept_cache).await;
        kept_cache.clear();
        let calls = Calls::default();
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (0, 1), "(e) tail, full");
        assert!(all_full(&outcome, &p2), "(e) the full answer");

        // (f) The identity read is 10 s old.
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(NOW_MS));
        let at = Arc::clone(&clock);
        let kept_cache = ReadCache::new(ReadCacheConfig {
            budget_bytes: 64 * 1024 * 1024,
            tenant_share_pct: 50,
            clustered: false,
        })
        .with_clock(move || at.load(Ordering::SeqCst));
        commit(&kept_cache);
        kept(&kept_cache).await;
        clock.store(NOW_MS + 10_000, Ordering::SeqCst);
        let calls = Calls::default();
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (0, 1), "(f) tail, full");
        assert!(all_full(&outcome, &p2), "(f) the full answer");

        // (g) Cleared by a hook after the lookup, before the check.
        let kept_cache = cache().with_after_lookup(|c| c.clear());
        kept(&kept_cache).await;
        let calls = Calls::default();
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (0, 1), "(g) tail, full");
        assert!(all_full(&outcome, &p2), "(g) the full answer");

        // (h) The hook runs a poll whose identity read returns a new
        // identity.
        let stub = StubServer::start(Mode::Script(vec![e_lag(), e_wm(), e_ids()]));
        let client = Arc::new(stub_client(&[&stub]).await);
        let levels = Arc::new(LevelSlot::new());
        levels.set(Levels {
            levels: vec![Level {
                res_ms: 60_000,
                table: "metric_samples_60s".to_string(),
                from_ms: 0,
            }],
            shards: 1,
            counter_buckets: 5,
        });
        let handle = tokio::runtime::Handle::current();
        let kept_cache = cache().with_after_lookup(move |kept_cache| {
            let (client, levels) = (Arc::clone(&client), Arc::clone(&levels));
            tokio::task::block_in_place(|| {
                handle.block_on(poll_once(kept_cache, &client, "d", Some("c"), &levels))
            });
        });
        kept(&kept_cache).await;
        let generation_before = kept_cache.generation();
        let calls = Calls::default();
        let outcome = run(
            &kept_cache,
            &calls,
            p2.clone(),
            Annotations::new(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await;
        assert_eq!(counts(&calls), (0, 1), "(h) tail, full");
        assert!(all_full(&outcome, &p2), "(h) the full answer");
        assert_eq!(
            kept_cache.generation(),
            generation_before + 1,
            "(h) the poll cleared"
        );
    }
    /// A routed request `params` whose `tail` charges `tail_charge`, refused
    /// with `Err` past `cap` as the engine's budget refuses it.
    async fn try_run(
        cache: &ReadCache,
        calls: &Calls,
        params: MetricQueryParams,
        tail_charge: u64,
        cap: u64,
    ) -> Result<Answer, ()> {
        let full = |q: MetricQueryParams| {
            calls.full.fetch_add(1, Ordering::SeqCst);
            async move { Evaluation::Ok((matrix(&q, 1_000.0), Annotations::new(), routed(false))) }
        };
        let tail = |tail_params: MetricQueryParams| {
            calls.tail.fetch_add(1, Ordering::SeqCst);
            async move {
                if tail_charge > cap {
                    return Err(());
                }
                let facts = EvalFacts {
                    charged: tail_charge,
                    ..routed(false)
                };
                Evaluation::Ok((matrix(&tail_params, 0.0), Annotations::new(), facts))
            }
        };
        answer_range(cache, request(params), full, tail, &|| true).await
    }

    /// Six hours at 15 s ending `by` after `window(0)`'s end.
    fn six_hours(by: i64) -> MetricQueryParams {
        let end = window(0).end_ms + by;
        MetricQueryParams {
            start_ms: end - 21_600_000,
            end_ms: end,
            step_ms: 15_000,
            peer_view: None,
        }
    }

    fn three_hours(by: i64) -> MetricQueryParams {
        let end = window(0).end_ms + by;
        MetricQueryParams {
            start_ms: end - 10_800_000,
            end_ms: end,
            step_ms: 15_000,
            peer_view: None,
        }
    }

    /// A clean routed request.
    async fn plain(cache: &ReadCache, calls: &Calls, params: MetricQueryParams) -> Answer {
        run(
            cache,
            calls,
            params,
            Annotations::new(),
            Annotations::new(),
            routed(false),
            || {},
        )
        .await
    }

    /// **T12 (issue #835): a 3 h and a 6 h panel share one entry, and both
    /// hit.**
    #[tokio::test(flavor = "multi_thread")]
    async fn a_3h_and_a_6h_panel_share_one_entry_and_both_hit() {
        let kept_cache = cache();
        let fill = six_hours(0);
        assert_eq!(
            plain(&kept_cache, &Calls::default(), fill.clone())
                .await
                .header,
            Header::Miss
        );
        let c1f = kept_cache
            .lookup(&request(fill.clone()).key)
            .expect("kept")
            .c1_ms;
        for (what, params) in [("3 h", three_hours(60_000)), ("6 h", six_hours(120_000))] {
            let calls = Calls::default();
            let outcome = plain(&kept_cache, &calls, params.clone()).await;
            assert_eq!(outcome.header, Header::Hit, "{what}");
            assert_eq!(counts(&calls), (1, 0), "{what}: (tail, full)");
            let QueryResult::Matrix(series) = &outcome.result else {
                panic!("{what}: a matrix")
            };
            for (t, v) in &series[0].points {
                let base = if *t <= c1f { 1_000.0 } else { 0.0 };
                assert_eq!(*v, base + (*t / 1000) as f64, "{what} at {t}");
            }
            assert_eq!(
                series[0].points.first().map(|x| x.0),
                Some(params.start_ms),
                "{what}"
            );
            assert_eq!(
                series[0].points.last().map(|x| x.0),
                Some(params.end_ms),
                "{what}"
            );
        }
        assert_eq!(
            kept_cache
                .lookup(&request(fill.clone()).key)
                .expect("kept")
                .c0_ms,
            fill.start_ms,
            "one entry from the 6 h fill's start"
        );
    }

    /// **T13 (issue #835): an entry longer than the request answers only the
    /// request.**
    #[tokio::test(flavor = "multi_thread")]
    async fn an_entry_longer_than_the_request_answers_only_the_request() {
        let kept_cache = cache();
        let fill = six_hours(0);
        assert_eq!(
            plain(&kept_cache, &Calls::default(), fill.clone())
                .await
                .header,
            Header::Miss
        );
        let before = kept_cache.lookup(&request(fill.clone()).key).expect("kept");
        let end = fill.end_ms;
        let params = MetricQueryParams {
            start_ms: end - 7_200_000,
            end_ms: end - 3_600_000,
            step_ms: 15_000,
            peer_view: None,
        };
        let calls = Calls::default();
        let outcome = plain(&kept_cache, &calls, params.clone()).await;
        assert_eq!(outcome.header, Header::Hit);
        assert_eq!(counts(&calls), (0, 0), "(tail, full)");
        assert_eq!(
            outcome.result,
            matrix(&params, 1_000.0),
            "the request's points"
        );
        assert_eq!(outcome.through_ms, Some(before.c1_ms));
        assert_eq!(
            *kept_cache.lookup(&request(fill).key).expect("kept"),
            *before,
            "unchanged"
        );
    }

    /// **T14 (issue #835): a shorter routed request on a longer entry is
    /// judged by its tail.**
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shorter_routed_request_on_a_longer_entry_is_judged_by_its_tail() {
        let kept_cache = cache();
        let fill = try_run(&kept_cache, &Calls::default(), six_hours(0), 0, 1_000)
            .await
            .expect("the fill");
        assert_eq!(fill.header, Header::Miss);
        let calls = Calls::default();
        let outcome = try_run(&kept_cache, &calls, three_hours(60_000), 200, 1_000).await;
        assert_eq!(outcome.expect("answered").header, Header::Hit);
        assert_eq!(counts(&calls), (1, 0), "(tail, full)");
        let calls = Calls::default();
        let outcome = try_run(&kept_cache, &calls, three_hours(120_000), 1_001, 1_000).await;
        assert!(outcome.is_err(), "refused by the tail's own cap");
        assert_eq!(counts(&calls), (1, 0), "(tail, full)");
    }
}
