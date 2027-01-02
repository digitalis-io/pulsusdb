//! What the suites share that count what a bill takes of memory (issue
//! #1043): a counting `#[global_allocator]`, and a database of their own.
//!
//! Each of them is a binary with one test, so that nothing else allocates.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings};
use pulsus_schema::{DeliveryRetention, RenderCtx};

pub const MIB: usize = 1 << 20;

/// What is allocated now, and the most since [`count_from_here`].
static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct Counting;

fn grown(bytes: usize) {
    PEAK.fetch_max(HELD.fetch_add(bytes, Relaxed) + bytes, Relaxed);
}

// SAFETY: every call goes to the system allocator as it came; beside it only
// two counters change, which allocates nothing.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grown(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, memory: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(memory, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Begins to count, and gives what is allocated now.
pub fn count_from_here() -> usize {
    let before = HELD.load(Relaxed);
    PEAK.store(before, Relaxed);
    before
}

/// The most that has been allocated since, beyond `before`.
pub fn peak_beyond(before: usize) -> usize {
    PEAK.load(Relaxed) - before
}

pub async fn connect(database: &str) -> ChClient {
    let http_at = std::env::var("PULSUS_TEST_CH_HTTP_PORT").unwrap_or_else(|_| "19123".to_owned());
    ChClient::new(ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_owned()),
        http_port: http_at.parse().expect("a port"),
        database: database.to_owned(),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(60),
        ..ChConnConfig::default()
    })
    .await
    .expect("connect to ClickHouse")
}

pub async fn run(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|failure| panic!("{sql}: {failure}"));
}

/// `database` built anew, a client to drop it with, and its tables.
pub async fn build(database: &str) -> (ChClient, CatalogueTables) {
    let admin = connect("default").await;
    drop_database(&admin, database).await;
    let params = RenderCtx {
        cost: Some(DeliveryRetention {
            // The fixtures are bills of fixed months.
            months: 1200,
            revision_days: 90,
        }),
        ..RenderCtx::for_tests(database, 7)
    };
    pulsus_schema_testkit::run_init(&admin, &params)
        .await
        .expect("build the schema");
    let tables = CatalogueTables {
        database: database.to_owned(),
        language: "cost",
        cluster: None,
        insert_quorum: 0,
        log_comment: None,
    };
    (admin, tables)
}

pub async fn drop_database(admin: &ChClient, database: &str) {
    run(admin, &format!("DROP DATABASE IF EXISTS {database} SYNC")).await;
}
