//! Issue #803: the two background passes against stub servers that fail
//! them. A pass whose attempts both meet a server failure saves nothing it
//! read — no label snapshot, no level list, no replica rows — and each
//! attempt was one request on one server.
//!
//! **Which server answers which statement.** The pool is
//! `ChPool::connect` over stubs `A` (endpoint 0) then `B` (endpoint 1),
//! unzoned and fresh per test, so read bindings take `rr = 0, 1, 2, …` in
//! order. Building the client takes `rr = 0`, binding it to `A`; no
//! statement is sent on that binding, because each pass rebinds at the
//! start of every attempt. So a pass's first attempt binds `rr = 1` (`B`),
//! and its second binds the next `rr` over the healthy endpoints only.

use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChConnConfig, ChEndpoint};
use pulsus_model::Tenant;

use super::labels::{LabelCache, LabelCacheConfig};
use super::rollup::{Level, LevelSlot, Levels, refresh_levels};
use super::stub_server::{Mode, Reply, StubServer};

/// A client over `stubs`, in order, unzoned. Binds `rr = 0`.
pub(crate) async fn stub_client(stubs: &[&StubServer]) -> ChClient {
    stub_client_of(stubs, 4).await
}

/// [`stub_client`], sending at most `connections` statements at once.
pub(crate) async fn stub_client_of(stubs: &[&StubServer], connections: usize) -> ChClient {
    let cfg = ChConnConfig {
        endpoints: stubs
            .iter()
            .map(|stub| ChEndpoint {
                host: "127.0.0.1".to_string(),
                http_port: stub.addr.port(),
                zone: None,
            })
            .collect(),
        database: "default".to_string(),
        pool_size: connections,
        query_timeout: Duration::from_secs(5),
        ..ChConnConfig::default()
    };
    ChClient::new(cfg).await.expect("connect to the stubs")
}

pub(crate) fn cache_config() -> LabelCacheConfig {
    LabelCacheConfig {
        db: "default".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 3_600_000,
        cache_max_series: 1_000,
        ttl: Duration::from_secs(60),
        staleness_multiplier: crate::DEFAULT_STALENESS_MULTIPLIER,
        read_max_memory_bytes: 1 << 30,
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
    }
}

/// The header of [`super::rows::RegistrationRow`].
fn e_series() -> Reply {
    Reply::Empty(vec![
        ("fingerprint", "UInt128"),
        ("metric_name", "String"),
        ("bucket_ms", "Int64"),
        ("labels", "String"),
    ])
}

/// The header of the level-discovery row.
fn e_levels() -> Reply {
    Reply::Empty(vec![
        ("name", "String"),
        ("res_ms", "UInt32"),
        ("from_ms", "UInt64"),
        ("counter_buckets", "UInt32"),
    ])
}

/// The header of the shard-count row.
fn e_shards() -> Reply {
    Reply::Empty(vec![("shards", "UInt32")])
}

/// The header of [`super::rollup::ReplicaDelay`].
fn e_delay() -> Reply {
    Reply::Empty(vec![
        ("host", "String"),
        ("table", "String"),
        ("absolute_delay", "UInt64"),
    ])
}

fn generation(cache: &LabelCache, tenant: &Tenant) -> u64 {
    cache.tenant_cache(tenant).read_index().generation
}

/// P1. `t1` is the cache's built-in empty tenant, `t2` a second one, so
/// the pass sends two statements.
///
/// - `refresh()` 1, attempt 1, bound `B` (`rr = 1`): `t1` and `t2` both
///   answer → generation 1 each.
/// - `refresh()` 2, attempt 1, bound `A` (`rr = 2`): `t1` answers, `t2`
///   meets 210 → `A` demoted.
/// - `refresh()` 2, attempt 2, bound `B` (`rr = 3`, over the healthy `B`
///   alone): `t1` and `t2` both meet 210.
#[tokio::test(flavor = "multi_thread")]
async fn a_label_pass_whose_two_attempts_fail_keeps_both_old_snapshots() {
    let first_stub = StubServer::start(Mode::Script(vec![e_series(), Reply::Code(210)]));
    let second_stub = StubServer::start(Mode::Script(vec![
        e_series(),
        e_series(),
        Reply::Code(210),
        Reply::Code(210),
    ]));
    let cache = LabelCache::new(
        stub_client(&[&first_stub, &second_stub]).await,
        cache_config(),
    );
    let t1 = Tenant::from_header(None, false).expect("the empty tenant");
    let t2 =
        Tenant::from_header(Some(&http::HeaderValue::from_static("t2")), false).expect("tenant t2");
    assert!(t1 < t2, "t1 is swept first");
    cache.tenant_cache(&t1);
    cache.tenant_cache(&t2);
    assert_eq!(cache.tenants_in_use(), vec![t1.clone(), t2.clone()]);

    cache.refresh().await.expect("the warm pass");
    assert_eq!(generation(&cache, &t1), 1, "t1 warm");
    assert_eq!(generation(&cache, &t2), 1, "t2 warm");
    let failures_before = cache.metrics.snapshot().refresh_failures_total;

    let second = cache.refresh().await;
    assert!(second.is_err(), "both attempts failed: {second:?}");
    assert_eq!(generation(&cache, &t1), 1, "t1 keeps its old snapshot");
    assert_eq!(generation(&cache, &t2), 1, "t2 keeps its old snapshot");
    assert_eq!(
        cache.metrics.snapshot().refresh_failures_total - failures_before,
        2,
        "one refresh failure per tenant"
    );
    assert_eq!(first_stub.answered(), 2, "A: {:?}", first_stub.requests());
    assert_eq!(second_stub.answered(), 4, "B: {:?}", second_stub.requests());
}

/// **T7 (issue #880).** Pass 1 builds; both attempts of pass 2, a feed,
/// meet 210; pass 3 feeds again. The failed feed leaves the header as it
/// was, so pass 3 reads from pass 1's watermark less the overlap.
///
/// - `refresh()` 1, attempt 1, bound `B`: empty → generation 1.
/// - `refresh()` 2, attempt 1, bound `A`: 210 → `A` demoted; attempt 2,
///   bound `B`: 210.
/// - `refresh()` 3: whichever stub it binds answers empty.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_feed_keeps_the_header_and_the_next_feed_reads_from_the_old_watermark() {
    let first_stub = StubServer::start(Mode::Script(vec![Reply::Code(210), e_series()]));
    let second_stub =
        StubServer::start(Mode::Script(vec![e_series(), Reply::Code(210), e_series()]));
    let config = cache_config();
    let overlap_ms = config.feed_overlap_ms;
    let cache = LabelCache::new(stub_client(&[&first_stub, &second_stub]).await, config);
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");

    cache.refresh().await.expect("pass 1, the build");
    let (generation_1, sweep_1, watermark) = cache.header_for_test(&tenant);
    assert_eq!(generation_1, 1, "pass 1 committed");

    let second = cache.refresh().await;
    assert!(
        second.is_err(),
        "both attempts of pass 2 failed: {second:?}"
    );
    assert_eq!(
        cache.header_for_test(&tenant),
        (1, sweep_1, watermark),
        "a failed feed keeps the generation, the anchor and the watermark"
    );

    let (seen_a, seen_b) = (first_stub.answered(), second_stub.answered());
    cache.refresh().await.expect("pass 3, the feed");
    assert_eq!(cache.header_for_test(&tenant).0, 2, "pass 3 committed");
    let third: Vec<String> = first_stub.requests()[seen_a..]
        .iter()
        .chain(&second_stub.requests()[seen_b..])
        .cloned()
        .collect();
    assert_eq!(third.len(), 1, "one statement in pass 3: {third:?}");
    assert!(
        third[0].contains("FROM metric_landing"),
        "pass 3 reads the landing table: {}",
        third[0]
    );
    assert!(
        third[0].contains(&format!("received_ms >= {}", watermark - overlap_ms)),
        "pass 3 reads from pass 1's watermark less the overlap: {}",
        third[0]
    );
    assert!(
        third[0].contains(&format!(
            "(received_ms >= {} OR received_ms < ",
            watermark - 30_000
        )),
        "pass 3's fresh range starts 30 s before pass 1's watermark: {}",
        third[0]
    );
}

fn l0() -> Levels {
    Levels {
        levels: vec![Level {
            res_ms: 5_000,
            table: "metric_rollup_5s".to_string(),
            from_ms: 0,
        }],
        shards: 1,
        counter_buckets: 2,
    }
}

/// P2a.
///
/// - Attempt 1, bound `B` (`rr = 1`): discovery answers (no levels), the
///   shard count answers, the replica statement meets 210 → `B` demoted.
/// - Attempt 2, bound `A` (`rr = 2`, over the healthy `A` alone): discovery
///   meets 210, so no shard count; the replica statement meets 210.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_pass_whose_replica_read_fails_after_levels_succeeded_commits_nothing() {
    let first_stub = StubServer::start(Mode::Script(vec![Reply::Code(210), Reply::Code(210)]));
    let second_stub =
        StubServer::start(Mode::Script(vec![e_levels(), e_shards(), Reply::Code(210)]));
    let client = stub_client(&[&first_stub, &second_stub]).await;
    let slot = LevelSlot::new();
    slot.set(l0());

    let out = refresh_levels(&slot, &client, "default", "_dist", Some("c")).await;
    assert!(out.is_err(), "both attempts failed: {out:?}");
    assert_eq!(
        slot.get().as_deref(),
        Some(&l0()),
        "the empty level list read by attempt 1 is not committed"
    );
    assert_eq!(slot.replicas(), None, "no replica rows were committed");
    assert_eq!(slot.failures(), 1);
    assert_eq!(first_stub.answered(), 2, "A: {:?}", first_stub.requests());
    assert_eq!(second_stub.answered(), 3, "B: {:?}", second_stub.requests());
}

/// P2b.
///
/// - Attempt 1, bound `B` (`rr = 1`): discovery meets 210 → `B` demoted, no
///   shard count; the replica statement answers (no rows).
/// - Attempt 2, bound `A` (`rr = 2`): the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_pass_whose_replica_read_succeeds_after_a_failure_commits_nothing() {
    let first_stub = StubServer::start(Mode::Script(vec![Reply::Code(210), e_delay()]));
    let second_stub = StubServer::start(Mode::Script(vec![Reply::Code(210), e_delay()]));
    let client = stub_client(&[&first_stub, &second_stub]).await;
    let slot = LevelSlot::new();
    slot.set(l0());

    let out = refresh_levels(&slot, &client, "default", "_dist", Some("c")).await;
    assert!(out.is_err(), "both attempts failed: {out:?}");
    assert_eq!(slot.get().as_deref(), Some(&l0()));
    assert_eq!(
        slot.replicas(),
        None,
        "the empty replica read of each attempt is not committed"
    );
    assert_eq!(slot.failures(), 1);
    assert_eq!(first_stub.answered(), 2, "A: {:?}", first_stub.requests());
    assert_eq!(second_stub.answered(), 2, "B: {:?}", second_stub.requests());
}

// -- issue #946: a label cache that copies another server's ----------------

mod follow {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use http_body_util::Full;
    use hyper_util::rt::TokioExecutor;
    use pulsus_model::{Fingerprint, Tenant};
    use pulsus_recent::members::View;
    use pulsus_recent::peer::{PeerConfig, Peers};

    use super::{cache_config, e_series, stub_client};
    use crate::metrics::labels::{LabelCache, TenantCache};
    use crate::metrics::promql_label_peer::{
        BEHIND, DELTA, FULL, Header, LabelsRequest, Record, ReqTenant, Section, answer_labels,
        apply_answer, decode_answer, decode_request, encode_request, request_of, write_answer,
    };
    use crate::metrics::refresh::now_unix_ms;
    use crate::metrics::stub_server::{Mode, StubServer};

    const HOUR_MS: i64 = pulsus_model::ACTIVITY_BUCKET_MS;
    /// The source's epoch in every answer below.
    const L_EPOCH: i64 = 1_000;

    fn empty() -> Tenant {
        Tenant::from_header(None, false).expect("the empty tenant")
    }

    fn named(name: &'static str) -> Tenant {
        Tenant::from_header(Some(&http::HeaderValue::from_static(name)), false).expect("a tenant")
    }

    /// A stub peer: an HTTP/2 listener answering every request with
    /// `status` and `body`, or never answering when `status` is `None`;
    /// and how many requests it took.
    async fn stub_peer(status: Option<u16>, body: Vec<u8>) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let seen = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let (body, count) = (body.clone(), Arc::clone(&count));
                let service = hyper::service::service_fn(move |_req| {
                    count.fetch_add(1, Ordering::SeqCst);
                    let body = body.clone();
                    async move {
                        let Some(code) = status else {
                            std::future::pending::<()>().await;
                            unreachable!("never answers");
                        };
                        Ok::<_, std::convert::Infallible>(
                            http::Response::builder()
                                .status(code)
                                .body(Full::new(Bytes::from(body)))
                                .expect("a response"),
                        )
                    }
                });
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(hyper_util::rt::TokioIo::new(sock), service)
                        .await;
                });
            }
        });
        (addr.to_string(), seen)
    }

    /// The membership of server `me`, and a fixed view in which it asks
    /// the one other member, `other` at `addr` (the stub peer), fresh. No
    /// call loop runs.
    fn peers(me: &str, other: &str, addr: &str) -> (Arc<Peers>, View) {
        let peers = Peers::new(PeerConfig::new(
            me,
            vec![
                (me.to_string(), "127.0.0.1:1".to_string()),
                (other.to_string(), addr.to_string()),
            ],
            None,
            "test",
        ));
        (peers, View::fixed("test", &[(other, addr)]))
    }

    /// `view`, with its one member not answered since: not fresh.
    fn not_fresh(view: View) -> View {
        view.asked[0]
            .last_ok_ms
            .store(i64::MIN, std::sync::atomic::Ordering::Relaxed);
        view
    }

    /// A follower over `ch` with `ttl`, linked to `peers` with a 5 s call
    /// bound.
    async fn follower(
        ch: &StubServer,
        peers: &Arc<Peers>,
        ttl: Duration,
        epoch: i64,
        query_timeout: Duration,
    ) -> Arc<LabelCache> {
        let mut config = cache_config();
        config.ttl = ttl;
        let client = if query_timeout == Duration::from_secs(5) {
            stub_client(&[ch]).await
        } else {
            stub_client_with(ch, query_timeout).await
        };
        Arc::new(
            LabelCache::new(client, config)
                .with_epoch_for_test(epoch)
                .with_peers(Arc::clone(peers), 1 << 30, Duration::from_secs(5)),
        )
    }

    async fn stub_client_with(
        ch: &StubServer,
        query_timeout: Duration,
    ) -> pulsus_clickhouse::ChClient {
        let cfg = pulsus_clickhouse::ChConnConfig {
            endpoints: vec![pulsus_clickhouse::ChEndpoint {
                host: "127.0.0.1".to_string(),
                http_port: ch.addr.port(),
                zone: None,
            }],
            database: "default".to_string(),
            pool_size: 4,
            query_timeout,
            ..pulsus_clickhouse::ChConnConfig::default()
        };
        pulsus_clickhouse::ChClient::new(cfg)
            .await
            .expect("connect to the stub")
    }

    /// One series of an answer's records.
    fn series(number: u128, hour: i64) -> Record {
        Record::Series {
            fp: Fingerprint::from_raw(number + 1),
            bucket: (hour / HOUR_MS) as u32,
            metric: "up".to_string(),
            pairs: vec![("job".to_string(), format!("j{number}"))],
        }
    }

    /// A section with `status`, the source's pass at `watermark` and
    /// `generation`, and `records`.
    fn section(status: u8, generation: u64, watermark: i64, records: Vec<Record>) -> Section {
        Section {
            status,
            header: Some(Header {
                epoch: L_EPOCH,
                generation,
                watermark_ms: watermark,
                covered_from_ms: crate::metrics::refresh::lower_bound_ms(watermark, 3_600_000),
                window_ms: 3_600_000,
            }),
            records,
        }
    }

    /// `sections`, as an answer crosses the network.
    fn answer(sections: &[Section]) -> Vec<u8> {
        let mut raw = Vec::new();
        write_answer(&mut raw, 3_600_000, sections).expect("write");
        pulsus_recent::wire::gzip(&raw)
    }

    /// A full section of 3 series, the source's pass at `watermark`.
    fn full(watermark: i64) -> Section {
        let hour = watermark.div_euclid(HOUR_MS) * HOUR_MS;
        section(
            FULL,
            1,
            watermark,
            (0..3).map(|k| series(k, hour)).collect(),
        )
    }

    /// Every tenant of `cache` with its slot, as `tick` asks for them.
    fn slots(cache: &LabelCache) -> Vec<(Tenant, Arc<TenantCache>)> {
        cache
            .tenants_in_use()
            .into_iter()
            .map(|tenant| {
                let slot = cache.tenant_cache(&tenant);
                (tenant, slot)
            })
            .collect()
    }

    /// Warms every tenant of `cache` by copying `sections` from server `a`.
    fn warm(cache: &LabelCache, sections: &[Section]) {
        let slots = slots(cache);
        let asked: Vec<ReqTenant> = slots.iter().map(|(t, s)| request_of(s, t, "a")).collect();
        let outcomes = apply_answer(cache, "a", &slots, &asked, &answer(sections));
        assert_eq!(outcomes.len(), sections.len(), "{outcomes:?}");
    }

    /// **T1.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_with_a_ready_source_sends_no_statement() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let sec = full(now - 10_000);
        let (addr, asked) = stub_peer(Some(200), answer(std::slice::from_ref(&sec))).await;
        let (peers, view) = peers("b", "a", &addr);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(60),
            now - 20_000,
            Duration::from_secs(5),
        )
        .await;
        cache.tick_with_view(now, &view).await;
        assert_eq!(ch.answered(), 0, "no statement: {:?}", ch.requests());
        assert_eq!(asked.load(Ordering::SeqCst), 1, "one labels call");
        assert!(cache.is_warm(), "warm");
        let watermark = sec.header.expect("a header").watermark_ms;
        assert_eq!(cache.header_for_test(&empty()), (1, watermark, watermark));
    }

    /// **T2.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn with_no_ready_source_a_follower_builds() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let (addr, asked) = stub_peer(Some(200), answer(&[full(now - 10_000)])).await;
        let (peers, view) = peers("b", "a", &addr);
        // `a` has not answered: not fresh, so not a source.
        let view = not_fresh(view);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(60),
            now - 20_000,
            Duration::from_secs(5),
        )
        .await;
        cache.tick_with_view(now, &view).await;
        let requests = ch.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(
            requests[0].starts_with("SELECT fingerprint, metric_name, last_seen"),
            "the build: {}",
            requests[0]
        );
        assert_eq!(asked.load(Ordering::SeqCst), 0, "no labels call");
    }

    /// **T3.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_call_reads_clickhouse_once_the_copy_is_two_intervals_old() {
        let now = now_unix_ms();
        let (addr, _) = stub_peer(Some(503), Vec::new()).await;
        let (peers, view) = peers("b", "a", &addr);
        let mut sent = Vec::new();
        for age in [90_000, 130_000] {
            let ch = StubServer::start(Mode::Script(vec![e_series()]));
            let cache = follower(
                &ch,
                &peers,
                Duration::from_secs(60),
                now - 200_000,
                Duration::from_secs(5),
            )
            .await;
            warm(&cache, &[full(now - age)]);
            cache.tick_with_view(now_unix_ms(), &view).await;
            sent.push(ch.requests());
        }
        assert_eq!(sent[0].len(), 0, "X: {:?}", sent[0]);
        assert_eq!(sent[1].len(), 1, "Y: {:?}", sent[1]);
        assert!(
            sent[1][0].starts_with("SELECT fingerprint, metric_name, unix_milli"),
            "the feed: {}",
            sent[1][0]
        );
    }

    /// **T4.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_source_asks_nobody() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let (addr, asked) = stub_peer(Some(200), answer(&[full(now - 10_000)])).await;
        let (peers, view) = peers("a", "b", &addr);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(60),
            now - 20_000,
            Duration::from_secs(5),
        )
        .await;
        cache.tick_with_view(now, &view).await;
        let requests = ch.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(requests[0].starts_with("SELECT fingerprint, metric_name, last_seen"));
        assert_eq!(
            asked.load(Ordering::SeqCst),
            0,
            "the stub peer was not asked"
        );
    }

    /// **T5.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cold_follower_waits_for_a_newer_pass_then_builds() {
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let behind = vec![Section {
            status: crate::metrics::promql_label_peer::BEHIND,
            header: None,
            records: Vec::new(),
        }];
        let (addr, _) = stub_peer(Some(200), answer(&behind)).await;
        let (peers, view) = peers("b", "a", &addr);
        let opened = now_unix_ms();
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(2),
            opened,
            Duration::from_secs(5),
        )
        .await;
        let due = opened + 4_000;
        let (mut checked_before, mut checked_after) = (0, false);
        let deadline = Instant::now() + Duration::from_secs(15);
        while !checked_after {
            assert!(Instant::now() < deadline, "no tick at or after {due}");
            let before = now_unix_ms();
            cache.tick_with_view(before, &view).await;
            let after = now_unix_ms();
            if after < due {
                assert_eq!(ch.answered(), 0, "a tick before {due}: {:?}", ch.requests());
                assert!(!cache.is_warm(), "cold before {due}");
                checked_before += 1;
            } else if before >= due {
                let requests = ch.requests();
                assert_eq!(requests.len(), 1, "{requests:?}");
                assert!(requests[0].starts_with("SELECT fingerprint, metric_name, last_seen"));
                checked_after = true;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(checked_before >= 3, "ticks before {due}: {checked_before}");
    }

    /// **T7.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_failed_tenant_does_not_stop_the_others_following() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Code(60));
        let watermark = now - 5_000;
        let hour = watermark.div_euclid(HOUR_MS) * HOUR_MS;
        let delta = vec![
            section(DELTA, 2, watermark, vec![series(7, hour)]),
            section(DELTA, 2, watermark, vec![series(8, hour)]),
        ];
        let (addr, asked) = stub_peer(Some(200), answer(&delta)).await;
        let (peers, view) = peers("b", "a", &addr);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(60),
            now - 200_000,
            Duration::from_secs(5),
        )
        .await;
        let (tenant_a, tenant_b) = (empty(), named("b"));
        // Opened before the copies below.
        cache.tenants.write().expect("tenants").insert(
            tenant_b.clone(),
            Arc::new(TenantCache::new(64, now - 200_000)),
        );
        assert_eq!(
            cache.tenants_in_use(),
            vec![tenant_a.clone(), tenant_b.clone()]
        );
        warm(&cache, &[full(now - 121_000), full(now - 10_000)]);
        let generations = |labels_of: &LabelCache| {
            (
                labels_of.header_for_test(&tenant_a).0,
                labels_of.header_for_test(&tenant_b).0,
            )
        };
        assert_eq!(generations(&cache), (1, 1), "both warm by copy");

        cache.tick_with_view(now_unix_ms(), &view).await;
        let requests = ch.requests();
        assert!(!requests.is_empty(), "a's feed was sent");
        for request in &requests {
            assert!(request.contains("FROM metric_landing"), "a feed: {request}");
            assert!(!request.contains("'b'"), "only a's: {request}");
        }
        assert_eq!(asked.load(Ordering::SeqCst), 1, "then the call");
        assert_eq!(generations(&cache), (2, 2), "both copies commit");
        assert_eq!(
            cache.header_for_test(&tenant_a).2,
            watermark,
            "a recovers from the copy"
        );

        let seen = ch.answered();
        cache.tick_with_view(now_unix_ms(), &view).await;
        assert_eq!(ch.answered(), seen, "tick 2: {:?}", &ch.requests()[seen..]);
    }

    /// **T8.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_late_failure_still_lets_every_tenant_copy() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Silent);
        let watermark = now - 1_000;
        let hour = watermark.div_euclid(HOUR_MS) * HOUR_MS;
        let delta = vec![
            section(DELTA, 2, watermark, vec![series(7, hour)]),
            section(DELTA, 2, watermark, vec![series(8, hour)]),
        ];
        let (addr, asked) = stub_peer(Some(200), answer(&delta)).await;
        let (peers, view) = peers("b", "a", &addr);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(2),
            now - 200_000,
            Duration::from_secs(3),
        )
        .await;
        let (tenant_a, tenant_b) = (empty(), named("b"));
        cache.tenants.write().expect("tenants").insert(
            tenant_b.clone(),
            Arc::new(TenantCache::new(64, now - 200_000)),
        );
        warm(&cache, &[full(now - 4_100), full(now - 3_500)]);
        let failures = cache.metrics.snapshot().refresh_failures_total;
        cache.tick_with_view(now_unix_ms(), &view).await;
        assert_eq!(
            cache.metrics.snapshot().refresh_failures_total - failures,
            2,
            "one failed pass each"
        );
        assert_eq!(asked.load(Ordering::SeqCst), 1, "the call was sent");
        assert_eq!(cache.header_for_test(&tenant_a).0, 2, "a's copy committed");
        assert_eq!(cache.header_for_test(&tenant_b).0, 2, "b's copy committed");
    }

    /// **U15.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_opened_late_waits_for_a_copy() {
        let ch = StubServer::start(Mode::Code(60));
        let (addr, _) = stub_peer(Some(503), Vec::new()).await;
        let (peers, _) = peers("b", "a", &addr);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(60),
            now_unix_ms() - 600_000,
            Duration::from_secs(5),
        )
        .await;
        let before = now_unix_ms();
        let tenant = named("t");
        let slot = cache.tenant_cache(&tenant);
        let after = now_unix_ms();
        assert!(
            (before..=after).contains(&slot.opened_ms),
            "opened now: {}",
            slot.opened_ms
        );
        assert_eq!(cache.next_own_at(&slot, false), slot.opened_ms + 120_000);
        let req = decode_request(&encode_request(&LabelsRequest {
            window_ms: 3_600_000,
            tenants: vec![request_of(&slot, &tenant, "a")],
        }))
        .expect("a request")
        .tenants;
        assert_eq!(req.len(), 1);
        assert_eq!(req[0].tenant, tenant);
        assert_eq!(req[0].watermark_ms, slot.opened_ms);
    }

    /// **T6.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_silent_peer_does_not_hold_back_the_fallback() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let (addr, _) = stub_peer(None, Vec::new()).await;
        let (peers, view) = peers("b", "a", &addr);
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(2),
            now - 200_000,
            Duration::from_secs(5),
        )
        .await;
        warm(&cache, &[full(now - 3_000)]);
        let started = Instant::now();
        cache.tick_with_view(now_unix_ms(), &view).await;
        let took = started.elapsed();
        assert!(took < Duration::from_secs(2), "tick took {took:?}");
        let requests = ch.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(
            requests[0].starts_with("SELECT fingerprint, metric_name, unix_milli"),
            "the feed: {}",
            requests[0]
        );
    }

    const DAY: i64 = 86_400_000;

    /// A source over `ch` with TTL 60 s and window 24 h, its empty tenant
    /// warm from a pass that started at `w`.
    async fn source_at(ch: &StubServer, watermark: i64) -> Arc<LabelCache> {
        let mut config = cache_config();
        config.window_ms = DAY;
        let cache = Arc::new(LabelCache::new(stub_client(&[ch]).await, config));
        cache.warm_for_test(&empty(), watermark);
        cache
    }

    /// The request of one empty-tenant asker with window `window_ms`.
    fn asking(window_ms: i64, watermark_ms: i64, wants_pass: bool) -> LabelsRequest {
        LabelsRequest {
            window_ms,
            tenants: vec![ReqTenant {
                tenant: empty(),
                position: None,
                watermark_ms,
                wants_pass,
            }],
        }
    }

    /// `cache`'s answer to `req`, as the labels call makes it: one section.
    fn section_for(cache: &LabelCache, req: &LabelsRequest) -> Section {
        let zipped = answer_labels(cache, &encode_request(req), 1 << 30).expect("an answer");
        let raw = pulsus_recent::wire::gunzip(&zipped, 1 << 30).expect("gzip");
        let (_, mut sections) = decode_answer(&mut &raw[..]).expect("an answer");
        assert_eq!(sections.len(), 1);
        sections.remove(0)
    }

    /// **T9 (issue #946, addendum 6).** A source runs a pass of its own for
    /// an asker only when the asker wants one (never warm, not reading for
    /// itself), its window equals the source's, it opened after
    /// the source's last pass and not in the source's future, and no pass
    /// failed within a TTL; and never waits for a pass already running.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cold_asker_gets_a_pass_started_after_it() {
        let now = now_unix_ms();
        // (what, the request, the feeds it sends, the status answered)
        let rows: [(&str, LabelsRequest, usize, u8); 5] = [
            ("wants a pass", asking(DAY, now - 1_000, true), 1, FULL),
            (
                "does not want one",
                asking(DAY, now - 1_000, false),
                0,
                BEHIND,
            ),
            (
                "a wider window",
                asking(2 * DAY, now - 1_000, true),
                0,
                BEHIND,
            ),
            (
                "a narrower window",
                asking(DAY / 24, now - 1_000, true),
                0,
                BEHIND,
            ),
            (
                "opened in the source's future",
                asking(DAY, now + 10_000, true),
                0,
                BEHIND,
            ),
        ];
        for (what, req, feeds, status) in rows {
            let ch = StubServer::start(Mode::Script(vec![e_series(), e_series()]));
            let cache = source_at(&ch, now - 30_000).await;
            cache.pass_for_cold_askers(&req).await;
            let requests = ch.requests();
            assert_eq!(requests.len(), feeds, "{what}: {requests:?}");
            for request in &requests {
                assert!(
                    request.starts_with("SELECT fingerprint, metric_name, unix_milli"),
                    "{what}: a feed: {request}"
                );
            }
            let copied = section_for(&cache, &req);
            assert_eq!(copied.status, status, "{what}");
            if status == FULL {
                assert!(copied.header.expect("a header").watermark_ms >= now - 1_000);
                // Asked again, the pass just run already covers the
                // asker: no further statement, and the same full copy.
                cache.pass_for_cold_askers(&req).await;
                assert_eq!(
                    ch.answered(),
                    feeds,
                    "{what}, asked again: {:?}",
                    ch.requests()
                );
                assert_eq!(section_for(&cache, &req).status, FULL, "{what}, again");
            }
        }

        // A failed pass is not retried within a TTL.
        let ch = StubServer::start(Mode::Code(60));
        let cache = source_at(&ch, now - 30_000).await;
        let req = asking(DAY, now - 1_000, true);
        cache.pass_for_cold_askers(&req).await;
        assert_eq!(ch.answered(), 1, "the first ask: {:?}", ch.requests());
        assert_eq!(section_for(&cache, &req).status, BEHIND);
        cache.pass_for_cold_askers(&req).await;
        assert_eq!(ch.answered(), 1, "asked again at once: {:?}", ch.requests());
        assert_eq!(section_for(&cache, &req).status, BEHIND);

        // A pass in flight: a second asker does not wait for it.
        let ch = StubServer::start(Mode::Silent);
        let cache = source_at(&ch, now - 30_000).await;
        let first = {
            let (cache, req) = (Arc::clone(&cache), asking(DAY, now - 1_000, true));
            tokio::spawn(async move { cache.pass_for_cold_askers(&req).await })
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while ch.answered() == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(ch.answered(), 1, "the first pass is running");
        let req = asking(DAY, now - 1_000, true);
        let started = Instant::now();
        cache.pass_for_cold_askers(&req).await;
        let took = started.elapsed();
        let status = section_for(&cache, &req).status;
        first.abort();
        assert!(
            took < Duration::from_millis(100),
            "the second waited {took:?}"
        );
        assert_eq!(status, BEHIND);
        assert_eq!(ch.answered(), 1, "one pass in all");

        // An asker holding a position: nothing.
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let cache = source_at(&ch, now - 30_000).await;
        let generation = cache.tenant_cache(&empty()).read_index().generation;
        let held = LabelsRequest {
            window_ms: DAY,
            tenants: vec![ReqTenant {
                tenant: empty(),
                position: Some((cache.epoch, generation)),
                watermark_ms: now_unix_ms() + 1_000,
                wants_pass: false,
            }],
        };
        cache.pass_for_cold_askers(&held).await;
        assert_eq!(ch.answered(), 0, "an asker holding a position");
        assert_eq!(section_for(&cache, &held).status, BEHIND);
    }

    /// **T11 (issue #946, code review r6).** A cold follower whose window is
    /// 24 h asks a source whose window is 1 h; the source answers behind,
    /// with its window. In that one tick the follower takes the tenant as
    /// its own and builds it: it does not wait for a copy it would refuse.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_with_another_window_builds_within_one_poll() {
        let now = now_unix_ms();
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let mut raw = Vec::new();
        write_answer(
            &mut raw,
            3_600_000,
            &[Section {
                status: BEHIND,
                header: None,
                records: Vec::new(),
            }],
        )
        .expect("write");
        let (addr, asked) = stub_peer(Some(200), pulsus_recent::wire::gzip(&raw)).await;
        let (peers, view) = peers("b", "a", &addr);
        let mut config = cache_config();
        config.window_ms = DAY;
        let cache = Arc::new(
            LabelCache::new(stub_client(&[&ch]).await, config)
                .with_epoch_for_test(now)
                .with_peers(Arc::clone(&peers), 1 << 30, Duration::from_secs(5)),
        );
        cache.tick_with_view(now_unix_ms(), &view).await;
        assert_eq!(asked.load(Ordering::SeqCst), 1, "one labels call");
        let slot = cache.tenant_cache(&empty());
        assert!(
            slot.own_only.load(Ordering::Relaxed),
            "the tenant reads ClickHouse itself"
        );
        let requests = ch.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(
            requests[0].starts_with("SELECT fingerprint, metric_name, last_seen"),
            "the build: {}",
            requests[0]
        );
        assert!(cache.is_warm(), "ready after one poll");
    }

    /// **T10 (issue #946, addendum 5).** The real refresh loop of `b`,
    /// whose one listed peer `a` takes the membership call and never
    /// answers: before the first round ends, nothing is sent to
    /// ClickHouse; after it, with no member fresh, `b` is its own source
    /// and builds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_label_loop_sends_nothing_before_the_first_round_ends() {
        let (addr, _) = stub_peer(None, Vec::new()).await;
        let mut cfg = PeerConfig::new(
            "b",
            vec![
                ("a".to_string(), addr),
                ("b".to_string(), "127.0.0.1:1".to_string()),
            ],
            None,
            "test",
        );
        cfg.timings = pulsus_recent::members::Timings {
            call_timeout: Duration::from_secs(1),
            ..pulsus_recent::members::Timings::for_tests()
        };
        let peers = Peers::new(cfg);
        let ch = StubServer::start(Mode::Script(vec![e_series()]));
        let cache = follower(
            &ch,
            &peers,
            Duration::from_secs(60),
            now_unix_ms(),
            Duration::from_secs(5),
        )
        .await;
        let pull = peers.spawn_pull();
        let refresh = crate::metrics::refresh::spawn_refresh_loop(
            Arc::clone(&cache),
            Duration::from_secs(60),
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
        let early = ch.requests();
        let early_warm = cache.is_warm();
        let deadline = Instant::now() + Duration::from_secs(3);
        while ch.answered() == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let late = ch.requests();
        pull.abort();
        refresh.abort();
        assert!(
            early.is_empty(),
            "sent before the first round ended: {early:?}"
        );
        assert!(!early_warm, "warm before the first round ended");
        assert_eq!(late.len(), 1, "{late:?}");
        assert!(
            late[0].starts_with("SELECT fingerprint, metric_name, last_seen"),
            "the build: {}",
            late[0]
        );
    }

    /// **C14 (issue #948).** A query, the ask for another server's kept
    /// points and the label loop each take the age of a member's last answer
    /// on the members' clock, whichever way the system clock was set: 1 s
    /// ago, the member is used; 6 s ago, it is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn c14_a_clock_correction_changes_no_callers_member() {
        use crate::metrics::exec::{MetricQueryParams, MetricsEngine};
        use crate::metrics::promql_cache_peer::PeerEntries;
        use crate::metrics::promql_recent::{Outcome, RecentRoute};
        use crate::metrics::read_cache::{CacheKey, PeerAsk, PeerLookup};
        use pulsus_recent::members::{Entry, Reply};
        use pulsus_recent::peer::{Call, CallResult};
        use pulsus_recent::promql::{PromqlStore, StoreConfig};

        // `behind`: A has no pass to copy, and B stays cold.
        for (ahead, age, used, behind) in [
            (-600_000, 1_000, true, false),
            (600_000, 1_000, true, false),
            (-600_000, 1_000, true, true),
            (-600_000, 6_000, false, false),
            (600_000, 6_000, false, false),
        ] {
            let context = format!("{ahead} ms, last answer {age} ms ago, behind {behind}");
            let now = now_unix_ms();
            let labels = if behind {
                Section {
                    status: BEHIND,
                    header: None,
                    records: Vec::new(),
                }
            } else {
                full(now - 10_000)
            };
            let (addr, _) = stub_peer(Some(200), answer(&[labels])).await;
            let (peers, _) = peers("b", "a", &addr);
            peers.steady_ahead(ahead);
            let answered = peers.now_ms() - age;
            peers.with_members(|held| {
                let own = held.own().clone();
                let other = Entry {
                    name: "a".to_string(),
                    addr: addr.clone(),
                    ..own.clone()
                };
                let reply = Reply {
                    name: "a".to_string(),
                    build: own.build.clone(),
                    incarnation: own.incarnation,
                    version: 0,
                    accepted: true,
                    store_from_ms: 0,
                    unheard: Vec::new(),
                    members: vec![other, own],
                };
                held.observe_reply(&reply, answered);
                held.tick(answered, None, true);
            });

            let ch = StubServer::start(Mode::Script(vec![e_series()]));
            let cache = follower(
                &ch,
                &peers,
                Duration::from_secs(60),
                now - 20_000,
                Duration::from_secs(5),
            )
            .await;
            let route = Arc::new(RecentRoute::new(
                Arc::new(PromqlStore::new(StoreConfig {
                    budget_bytes: 1 << 20,
                    started_ms: 0,
                })),
                4,
                1 << 20,
                1 << 20,
                Some(Arc::clone(&peers)),
            ));
            let database = StubServer::start(Mode::Code(60));
            let engine = MetricsEngine::new(
                stub_client(&[&database]).await,
                Arc::clone(&cache),
                super::super::read_cache_stub_tests::metrics_config(),
            )
            .with_recent(Arc::clone(&route));
            let params = MetricQueryParams {
                start_ms: now,
                end_ms: now,
                step_ms: 0,
                peer_view: None,
            };
            let query = pulsus_promql::parse("rate(up[5m])").expect("parse");
            // The label cache is cold: past the age, ClickHouse is asked.
            let _ = engine.query(&empty(), &query, &params).await;
            let refused = route.outcome_total(Outcome::Peers);
            assert_eq!(refused, u64::from(!used), "{context}: the query");

            let asker = PeerEntries::new(Arc::clone(&peers), 32 << 20, 32 << 20);
            assert_eq!(asker.may_ask(None), used, "{context}: may ask");
            let key = CacheKey::new(empty(), "up", &params, 300_000, None);
            let (identity, accept) = (["db".to_string()], |_: &_| true);
            let ask = asker.ask(PeerAsk {
                key: &key,
                start_ms: now,
                identity: &identity,
                allowance: u64::MAX,
                accept: &accept,
                view: None,
            });
            assert!(matches!(ask.await, Ok(None)), "{context}: no points");
            // The stub's answer is no kept answer.
            let asked = peers.calls_total("a", Call::Cache, CallResult::Error);
            assert_eq!(asked, u64::from(used), "{context}: the ask");

            let pull = peers.spawn_pull();
            let refresh = crate::metrics::refresh::spawn_refresh_loop(
                Arc::clone(&cache),
                Duration::from_secs(60),
            );
            let deadline = Instant::now() + Duration::from_secs(3);
            let copies = || peers.calls_total("a", Call::Labels, CallResult::Ok);
            while !cache.is_warm() && copies() == 0 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
            pull.abort();
            refresh.abort();
            let (copied, sent) = (copies(), ch.answered() as u64);
            let expected = (u64::from(used), u64::from(!used));
            assert_eq!((copied, sent), expected, "{context}: the label loop");
            assert_eq!(cache.is_warm(), !behind, "{context}: the label cache");
        }
    }
}
