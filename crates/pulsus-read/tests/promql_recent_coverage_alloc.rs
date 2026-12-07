//! Issue #917: the memory route answers one series of a metric the label
//! cache lists 18,000 of without allocating, on the request's thread, as
//! much as the 256 KiB request limit it runs under. A copy of the metric's
//! listed series, anywhere between resolution and the gather, is 288,000
//! bytes or more, and fails it.
//!
//! The whole production path: a database with the metric's 18,000 series,
//! the label cache filled by a pass, one sample of every one of them in the
//! store (a server listing only itself, holding the whole metric), and the
//! query through `MetricsEngine::query` with the route on. The 17,999
//! series the selector does not select are checked where they lie and
//! charged nothing: the request is served, with no statement.
//! The runtime is single-threaded, so resolution, the coverage check, the
//! gather and the merge all run on the thread the allocator counts.
//!
//! Own binary: the counting allocator serves the whole process, and this
//! file has one test.

#![cfg(target_os = "linux")]

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_model::{LabelSet, Tenant, series_fingerprint, series_name_prefix};
use pulsus_promql::parser::parse;
use pulsus_read::metrics::{Outcome, RecentRoute};
use pulsus_read::{LabelCache, MetricQueryParams, MetricsEngine, QueryResult};
use pulsus_recent::promql::{Committed, PromqlStore, StoreConfig, Value};
use pushed_rate_corpus::{
    cache_config, drop_database, engine_config, fresh_database, now_ms, test_config,
};

static DB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_recent_coverage");

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn charge(n: isize) {
    let _ = COUNTING.try_with(|c| {
        if c.get() {
            let v = LIVE.with(|l| {
                l.set(l.get() + n);
                l.get()
            });
            PEAK.with(|p| p.set(p.get().max(v)));
        }
    });
}

struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            charge(layout.size() as isize);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            charge(layout.size() as isize);
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        charge(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let q = unsafe { System.realloc(ptr, layout, new_size) };
        if !q.is_null() {
            charge(new_size as isize - layout.size() as isize);
        }
        q
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

const SERIES: usize = 18_000;
const LIMIT: u64 = 256 * 1024;
const NAME: &str = "service_requests";

fn labels(i: usize) -> LabelSet {
    LabelSet::from_verbatim(vec![("instance".to_string(), format!("worker-{i}"))])
}

#[tokio::test]
async fn one_series_of_an_18000_series_metric_is_answered_within_the_limit() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-read/tests/promql_recent_coverage_alloc.rs)"
        );
        return;
    }
    let db = DB.name();
    let (bootstrap, admin) = fresh_database(db).await;
    let now = now_ms();
    // The metric's registrations, as the writer lands them.
    let all: Vec<usize> = (0..SERIES).collect();
    for chunk in all.chunks(3_000) {
        let rows: Vec<String> = chunk
            .iter()
            .map(|&i| {
                format!(
                    "(2, '{NAME}', {}, {now}, '{}')",
                    series_fingerprint(NAME, &labels(i)).sql_literal(),
                    labels(i).to_canonical_json()
                )
            })
            .collect();
        admin
            .execute(
                &format!(
                    "INSERT INTO {db}.metric_landing (kind, metric_name, fingerprint, \
                     unix_milli, labels) VALUES {}",
                    rows.join(", ")
                ),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("register the series");
    }
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    cache.refresh().await.expect("refresh");

    let store = Arc::new(PromqlStore::new(StoreConfig {
        budget_bytes: 1 << 30,
        started_ms: now - 3_600_000,
    }));
    let ids: Vec<_> = (0..SERIES)
        .map(|i| series_fingerprint(NAME, &labels(i)))
        .collect();
    let held: Vec<Committed<'_>> = ids
        .iter()
        .map(|&fingerprint| Committed {
            tenant: "",
            received_ms: now,
            fingerprint,
            name_prefix: series_name_prefix(NAME),
            unix_milli: now - 1_000,
            value: Value::Float(1.0f64.to_bits()),
        })
        .collect();
    store.commit(&held);
    assert_eq!(
        store.series(),
        SERIES as u64,
        "the store holds every series"
    );
    let route = Arc::new(RecentRoute::new(Arc::clone(&store), 4, LIMIT, LIMIT, None));
    let engine = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(db, true),
    )
    .with_recent(Arc::clone(&route));

    let expr = parse(&format!("{NAME}{{instance=\"worker-1\"}}")).expect("parse");
    let p = MetricQueryParams {
        start_ms: now,
        end_ms: now,
        step_ms: 0,
        peer_view: None,
    };
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    LIVE.with(|l| l.set(0));
    PEAK.with(|p| p.set(0));
    COUNTING.with(|c| c.set(true));
    let answer = engine.query(&tenant, &expr, &p).await;
    COUNTING.with(|c| c.set(false));
    let peak = PEAK.with(Cell::get);
    eprintln!("request-thread peak: {peak} bytes, limit {LIMIT}");
    let (result, _) = answer.expect("the query");

    assert_eq!(
        route.outcome_total(Outcome::Served),
        1,
        "served from memory"
    );
    match result {
        QueryResult::Vector(v) => assert_eq!(v.len(), 1, "one series"),
        other => panic!("an instant vector, got {other:?}"),
    }
    assert!(
        peak < LIMIT as isize,
        "one series of {SERIES} allocated {peak} bytes at peak on the request's thread, \
         over the {LIMIT}-byte limit"
    );
    drop_database(&bootstrap, db).await;
}
