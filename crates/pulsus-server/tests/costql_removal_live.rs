//! Issue #1043: the lines that no report can read any more are removed, over
//! one ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test costql_removal_live
//! ```

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_removal.rs"]
mod costql_removal;
#[path = "support/costql_single.rs"]
mod costql_single;
#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use pulsus_clickhouse::{ChClient, ChConnConfig};
use pulsus_costql::kind::CostQl;
use pulsus_delivery::removal::{Amounts, RemovalError, remove_once};
use pulsus_write::ingest::delivery::removing::{Times, spawn_removal};

use costql::Server;
use costql_bills::{Bill, IN_NOVEMBER, Reports, now_ms, put_step, state_of};

use costql_removal::{
    GO, Import, NOON, OLD_BATCHES, OldBills, Rows, STAY, Stored, days, named, removed_at,
    wait_until_removed,
};
use costql_single::{LINES, clickhouse_address, client, spawn, spawn_at, tables};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

fn old_bills<'a>(client: &'a ChClient, database: &'a ScopedDb, present: i64) -> OldBills<'a> {
    OldBills {
        client,
        database: database.name(),
        lines: LINES,
        present,
    }
}

fn by_name<'a>(numbers: &[(&'a str, &[u64])]) -> BTreeMap<&'a str, Vec<u64>> {
    let named = numbers.iter();
    named.map(|(name, held)| (*name, held.to_vec())).collect()
}

fn of_tenants(numbers: &[(&str, &[u64])]) -> BTreeMap<String, Vec<u64>> {
    let named = numbers.iter();
    named
        .map(|(tenant, held)| ((*tenant).to_owned(), held.to_vec()))
        .collect()
}

/// Every batch of T4's table anew, and no line of a run before.
async fn put_anew(old: &OldBills<'_>) {
    for table in [LINES, "cost_imports", "cost_import_steps"] {
        truncate(old, table).await;
    }
    for table in ["cost_import_parts", "cost_publications"] {
        truncate(old, table).await;
    }
    for stored in &OLD_BATCHES {
        old.put(stored).await;
    }
}

async fn truncate(old: &OldBills<'_>, table: &str) {
    costql::run(old.client, &format!("TRUNCATE TABLE {table}")).await;
}

const READ_LIST: &str = "read judged_batches";
const ALL: Amounts = Amounts {
    page: 10_000,
    run: 100_000,
};
const BY_FOUR: Amounts = Amounts { page: 4, ..ALL };

/// T4.
#[tokio::test(flavor = "multi_thread")]
async fn what_goes_and_what_stays() {
    skip_unless_live!();
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_goes"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let tables = tables(&database);
    let old = old_bills(&client, &database, NOON);

    for amounts in [BY_FOUR, ALL] {
        put_anew(&old).await;
        let history = old.history().await;
        let removed = removed_at(&client, &tables, NOON, amounts).await;
        assert_eq!(named(&removed), by_name(&GO), "{amounts:?}");
        assert!(removed.waiting.is_empty());
        assert_eq!(old.left().await, of_tenants(&STAY), "{amounts:?}");
        let again = removed_at(&client, &tables, NOON, amounts).await;
        assert_eq!(named(&again), BTreeMap::new());
        assert_eq!(old.history().await, history);
    }

    put_anew(&old).await;
    let four = Amounts { run: 4, ..BY_FOUR };
    let mut counts = Vec::new();
    for _ in 0..3 {
        let removed = removed_at(&client, &tables, NOON, four).await;
        counts.push(removed.batches.len());
    }
    assert_eq!(counts, [4, 4, 0]);
    assert_eq!(old.left().await, of_tenants(&STAY));

    // The second page fails: `t1`'s batches 11 to 14 and what is behind them.
    let proxy = LossyProxy::before(clickhouse_address());
    let mut config = live_db::conn_config(database.name());
    config.server = proxy.address.ip().to_string();
    config.http_port = proxy.address.port();
    config.query_timeout = Duration::from_secs(2);
    let through = ChClient::new(config).await.expect("connect to the proxy");
    for fault in [Fault::Refuse(241), Fault::Refuse(159), Fault::Delay] {
        put_anew(&old).await;
        proxy.lay_after(READ_LIST, 1, fault);
        let removed = removed_at(&through, &tables, NOON, BY_FOUR).await;
        proxy.let_go(READ_LIST);
        assert_eq!(removed.pages_left_out, 1);
        let first: [(&str, &[u64]); 3] = [
            ("abandoned", &[31, 33]),
            ("never_published", &[16, 17, 23]),
            ("replaced", &[1]),
        ];
        assert_eq!(named(&removed), by_name(&first));
        let rest = removed_at(&through, &tables, NOON, BY_FOUR).await;
        assert_eq!(named(&rest), by_name(&[("never_published", &[12, 14])]));
        assert_eq!(old.left().await, of_tenants(&STAY));
    }
}

/// T5.
#[tokio::test(flavor = "multi_thread")]
async fn a_day_that_is_not_over() {
    skip_unless_live!();
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_day"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let tables = tables(&database);
    let old = old_bills(&client, &database, NOON);

    let bill = |epoch, scope_key, published| Rows::Bill {
        epoch,
        scope_key,
        published,
        import: Import {
            created: published,
            steps: &[],
        },
    };
    let due = [days(1.0), days(1.0) - 1];
    for tenant in ["t1", "t2"] {
        for (at, day) in (0_u64..).zip(due) {
            let failed = [("committed", days(200.0)), ("failed", day)];
            let stored = |number, began, rows| Stored {
                tenant,
                number: number + at,
                began,
                rows,
                salt: 0,
            };
            let long_ago = days(300.0);
            let uncommitted = Import {
                created: days(60.0) + day,
                steps: &[],
            };
            let refused = Import {
                created: long_ago,
                steps: &failed,
            };
            for batch in [
                stored(10, long_ago, bill(2 * at + 1, at + 1, long_ago)),
                stored(20, long_ago, bill(2 * at + 2, at + 1, days(90.0) + day)),
                stored(30, long_ago, Rows::Import(refused)),
                stored(40, long_ago, Rows::Import(uncommitted)),
                stored(50, day, Rows::None),
            ] {
                old.put(&batch).await;
            }
        }
    }
    let removed = removed_at(&client, &tables, NOON, ALL).await;
    let expected = [
        ("abandoned", &[50, 50][..]),
        ("never_published", &[30, 30, 40, 40]),
        ("replaced", &[10, 10]),
    ];
    assert_eq!(named(&removed), by_name(&expected));
    let stay: &[u64] = &[11, 20, 21, 31, 41, 51];
    assert_eq!(old.left().await, of_tenants(&[("t1", stay), ("t2", stay)]));

    // PulsusDB's clock is far ahead.
    let now = now_ms();
    let old = old_bills(&client, &database, now);
    let stored = |number, rows| Stored {
        tenant: "t3",
        number,
        began: days(300.0),
        rows,
        salt: 0,
    };
    old.put(&stored(60, bill(1, 1, days(300.0)))).await;
    old.put(&stored(61, bill(2, 1, days(90.0)))).await;
    const IN_2100: i64 = 4_102_444_800_000;
    removed_at(&client, &tables, IN_2100, ALL).await;
    assert_eq!(old.left().await["t3"], [60, 61]);
}

/// The reports of November, as they are asked.
fn reports<'a>(client: &'a ChClient, database: &ScopedDb) -> Reports<'a> {
    Reports {
        client,
        tables: tables(database),
        lines: LINES,
        settings: "",
    }
}

/// Every step there is, as if it had been taken 200 days ago.
async fn make_steps_old(client: &ChClient) {
    let sql = "ALTER TABLE cost_import_steps UPDATE happened_at = now64(3, 'UTC') - INTERVAL 200 DAY \
               WHERE 1 SETTINGS mutations_sync = 2";
    costql::run(client, sql).await;
}

/// T6.
#[tokio::test(flavor = "multi_thread")]
async fn beside_a_publication() {
    skip_unless_live!();
    let port_x = 31_286;
    let port_y = 31_287;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_beside"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let tables = &tables(&database);
    let proxy = LossyProxy::before(clickhouse_address());
    let server_x = spawn_at(port_x, &database, &proxy.address.to_string());
    let server_y = spawn(port_y, &database);
    let reports = reports(&client, &database);
    for tenant in ["t1", "t2"] {
        server_y.with_sequence(tenant, "gcp-main", r#""revision""#);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    of_t2.publish(&server_y, "t2", &of_t2.delivery("revision-1", &[1]));
    let hundred = Bill::of_pounds(&["100"]);
    hundred.publish(&server_y, "t1", &hundred.delivery("revision-1", &[1]));

    // Held between the count of its lines and the claim.
    let ninety = Bill::of_pounds(&["0.45"; 200]);
    let import = ninety.send(&server_y, "t1", &ninety.delivery("revision-2", &[2]));
    proxy.lay("epoch/2", Fault::Delay);
    assert_eq!(server_x.commit("t1", &import).status, 202);
    proxy.wait_arrived("epoch/2");
    make_steps_old(&client).await;
    for _ in 0..2 {
        let removed = removed_at(&client, tables, now_ms(), ALL).await;
        assert_eq!(removed.batches, []);
    }
    proxy.release("epoch/2");
    assert_eq!(state_of(&server_y.ended("t1", &import)), "published");
    assert_eq!(reports.billed("t1", IN_NOVEMBER).await, "GBP 90 200");

    // A failed load that is replayed while removals run.
    let eighty = Bill::of_pounds(&["0.4"; 200]);
    let import = eighty.send(&server_y, "t1", &eighty.delivery("revision-3", &[3]));
    let long_ago = now_ms() - days(200.0);
    for step in [(1, "committed"), (2, "validated"), (3, "load_failed")] {
        put_step(&client, tables, &import, step, long_ago).await;
    }
    let removals = async {
        for _ in 0..20 {
            let removed = removed_at(&client, tables, now_ms(), ALL).await;
            assert_eq!(removed.batches, []);
        }
    };
    let replay = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        tokio::task::block_in_place(|| {
            assert_eq!(server_y.replay("t1", &import).status, 202);
            state_of(&server_y.ended("t1", &import))
        })
    };
    let (_, state) = tokio::join!(removals, replay);
    assert_eq!(state, "published");
    assert_eq!(reports.billed("t1", IN_NOVEMBER).await, "GBP 80 200");
    assert_eq!(reports.billed("t2", IN_NOVEMBER).await, "GBP 7 1");
}

/// T9.
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_that_breaks_off() {
    skip_unless_live!();
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_breaks"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let tables = tables(&database);
    let old = old_bills(&client, &database, NOON);
    let newest = |tenant| Stored {
        tenant,
        salt: 0,
        number: 1,
        began: days(300.0),
        rows: Rows::Bill {
            epoch: 1,
            scope_key: 1,
            published: days(300.0),
            import: Import {
                created: days(300.0),
                steps: &[],
            },
        },
    };
    for tenant in ["t1", "t2"] {
        old.put(&newest(tenant)).await;
    }
    let began = format!("{:012x}", NOON - days(2.0));
    let (first, second) = began.split_at(8);
    let abandoned = format!(
        "INSERT INTO {LINES} (tenant_id, source_id, batch_id, row_ordinal) \
         SELECT 't1', 'gcp-main', toUUID(concat('{first}-{second}-7000-8000-', \
         leftPad(lower(hex(number + 10)), 12, '0'))), 1 FROM numbers(2500)"
    );
    costql::run(&client, &abandoned).await;
    let reports = reports(&client, &database);
    let totals = async || {
        let totals = [
            reports.billed("t1", IN_NOVEMBER).await,
            reports.billed("t2", IN_NOVEMBER).await,
        ];
        assert_eq!(totals, ["GBP 1 1", "GBP 1 1"]);
    };
    totals().await;

    let proxy = LossyProxy::before(clickhouse_address());
    let mut config = live_db::conn_config(database.name());
    config.server = proxy.address.ip().to_string();
    config.http_port = proxy.address.port();
    let through = ChClient::new(config).await.expect("connect to the proxy");
    proxy.lay_after("alter", 1, Fault::LoseInsert);
    let broken_off = remove_once::<CostQl>(&through, &tables, NOON, Duration::ZERO, ALL).await;
    assert!(
        matches!(broken_off, Err(RemovalError::Server(_))),
        "{broken_off:?}"
    );
    wait_until_removed(&client, database.name()).await;
    assert_eq!(old.left().await["t1"].len(), 1501);
    totals().await;

    let rest = removed_at(&client, &tables, NOON, ALL).await;
    assert_eq!(rest.batches.len(), 1500);
    assert_eq!(old.left().await, of_tenants(&[("t1", &[1]), ("t2", &[1])]));
    totals().await;
}

/// A profile's settings that cut a read short or change it, each at its least,
/// and whether a run with them ends with an error. Those of a leaf act on a
/// cluster alone.
const PROFILES: [(&str, bool); 16] = [
    (
        "max_rows_to_group_by = 1, group_by_overflow_mode = 'any'",
        true,
    ),
    (
        "max_rows_to_group_by = 1, group_by_overflow_mode = 'break'",
        true,
    ),
    ("max_rows_in_set = 1, set_overflow_mode = 'break'", true),
    ("max_rows_in_join = 1, join_overflow_mode = 'break'", true),
    (
        "max_rows_in_distinct = 1, distinct_overflow_mode = 'break'",
        true,
    ),
    ("max_rows_to_read = 1, read_overflow_mode = 'break'", true),
    (
        "max_rows_to_read_leaf = 1, read_overflow_mode_leaf = 'break'",
        false,
    ),
    ("max_rows_to_sort = 1, sort_overflow_mode = 'break'", true),
    (
        "max_rows_to_transfer = 1, transfer_overflow_mode = 'break'",
        false,
    ),
    ("max_result_rows = 1, result_overflow_mode = 'break'", true),
    ("limit = 1", false),
    ("offset = 1", false),
    ("join_use_nulls = 1", false),
    ("skip_unavailable_shards = 1", false),
    (
        "max_parallel_replicas = 3, enable_parallel_replicas = 1",
        false,
    ),
    (
        r"additional_table_filters = '{\'{database}.cost_publications\': \'epoch > 1\'}'",
        false,
    ),
];

/// T12: no profile makes a bill that counts look like an abandoned try.
#[tokio::test(flavor = "multi_thread")]
async fn a_profile_that_cuts_short() {
    skip_unless_live!();
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_cut"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let tables = tables(&database);
    let old = old_bills(&client, &database, NOON);
    let stored = |number, began, rows| Stored {
        tenant: "t1",
        number,
        began: days(began),
        rows,
        salt: 0,
    };
    for number in 1..=30 {
        let counts = Rows::Bill {
            epoch: number,
            scope_key: number,
            published: days(300.0),
            import: Import {
                created: days(300.0),
                steps: &[],
            },
        };
        old.put(&stored(number, 300.0, counts)).await;
    }
    let abandoned = stored(40, 2.0, Rows::None);
    old.put(&abandoned).await;
    let bills: Vec<u64> = (1..=30).collect();
    let all: Vec<u64> = bills.iter().copied().chain([40]).collect();

    let user = format!("{}_cut", database.name());
    let mut wrong = Vec::new();
    for (profile, is_error) in PROFILES {
        let database = database.name();
        let profile = profile.replace("{database}", database);
        for statement in [
            format!("DROP USER IF EXISTS {user}"),
            format!("CREATE USER {user} IDENTIFIED WITH no_password SETTINGS {profile}"),
            format!("GRANT ALL ON {database}.* TO {user}"),
            format!("GRANT SELECT ON system.* TO {user}"),
        ] {
            costql::run(&client, &statement).await;
        }
        let config = ChConnConfig {
            user: user.clone(),
            ..live_db::conn_config(database)
        };
        let cut = ChClient::new(config).await.expect("connect");
        let run = remove_once::<CostQl>(&cut, &tables, NOON, Duration::ZERO, ALL).await;
        wait_until_removed(&client, database).await;
        let (named, left) = match &run {
            Ok(removed) => (named(removed), &bills),
            Err(_) => (by_name(&[("abandoned", &[40])]), &all),
        };
        let is_good = run.is_err() == is_error
            && named == by_name(&[("abandoned", &[40])])
            && old.left().await == of_tenants(&[("t1", left)]);
        if !is_good {
            wrong.push(format!("{profile}: {run:?}"));
        }
        truncate(&old, LINES).await;
        for number in 1..=30 {
            old.put_lines(&stored(number, 300.0, Rows::None), 1).await;
        }
        old.put(&abandoned).await;
    }
    costql::run(&client, &format!("DROP USER {user}")).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const WILL_BE: &str = "old lines will be removed";
const BY_WHY: &str = r#"{"abandoned": 2, "never_published": 5, "replaced": 1}"#;

/// What a PulsusDB in `mode` logs of old lines, once it has logged `expected`
/// or `within` is over.
fn logged(
    port: u16,
    database: &ScopedDb,
    mode: &str,
    expected: Option<&str>,
    within: Duration,
) -> String {
    let name = format!("costql-removal-{port}-{}.log", std::process::id());
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let log = std::fs::File::create(&path).expect("the log");
    let address = clickhouse_address();
    let server = Server::spawn_logging_to(
        port,
        &[
            ("CLICKHOUSE_SERVERS", address.as_str()),
            ("CLICKHOUSE_DB", database.name()),
            ("PULSUS_MODE", mode),
        ],
        log.into(),
    );
    let deadline = Instant::now() + within;
    let text = loop {
        let text = std::fs::read_to_string(&path).expect("the log");
        let is_there = expected.is_some_and(|expected| text.contains(expected));
        if is_there || Instant::now() > deadline {
            break text;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    drop(server);
    std::fs::remove_file(&path).expect("the log is removed");
    let lines = text.lines().filter(|line| line.contains("old lines"));
    lines.collect::<Vec<_>>().join("\n")
}

/// How many removals of this database ClickHouse knows.
async fn removals_sent(client: &ChClient, database: &ScopedDb) -> String {
    let sql = format!(
        "SELECT toString(count()) AS s FROM system.mutations WHERE database = '{database}'"
    );
    costql::texts(client, &sql).await.concat()
}

/// T10.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_removes_by_itself() {
    skip_unless_live!();
    let port_all = 31_288;
    let port_writer = 31_289;
    let port_reader = 31_299;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_server"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let tables = tables(&database);
    let old = old_bills(&client, &database, now_ms());
    for stored in &OLD_BATCHES {
        old.put(stored).await;
    }
    let all_are_left = old.left().await;
    let twenty = Duration::from_secs(20);
    for (port, mode) in [(port_all, "all"), (port_writer, "writer")] {
        let logged = logged(port, &database, mode, Some(WILL_BE), twenty);
        assert!(logged.contains(WILL_BE), "{mode}: {logged}");
        assert!(logged.contains(BY_WHY), "{mode}: {logged}");
    }
    let three = Duration::from_secs(3);
    assert_eq!(logged(port_reader, &database, "reader", None, three), "");
    assert_eq!(old.left().await, all_are_left);
    let empty = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_without"));
    let without_tables = empty.await;
    assert_eq!(logged(port_all, &without_tables, "all", None, three), "");

    // The loop itself. Stopped after the list, it sends nothing.
    let another_client = || costql_single::client(&database);
    let spawned = |client: ChClient, every: u64, wait: u64| {
        let times = Times {
            every: Duration::from_secs(every),
            wait: Duration::from_secs(wait),
        };
        spawn_removal::<CostQl>(client, tables.clone(), times)
    };
    let stopped = spawned(another_client().await, 60, 5);
    tokio::time::sleep(Duration::from_secs(2)).await;
    stopped.abort();
    assert!(stopped.await.is_err_and(|end| end.is_cancelled()));
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(removals_sent(&client, &database).await, "0");
    assert_eq!(old.left().await, all_are_left);

    // Anew: they wait, and go. A try becomes old enough after the first look.
    let due_later = Stored {
        tenant: "t2",
        number: 34,
        began: days(1.0) - 20_000 - (now_ms() - old.present),
        rows: Rows::None,
        salt: 0,
    };
    old.put(&due_later).await;
    let running = spawned(another_client().await, 1, 3);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(removals_sent(&client, &database).await, "0");
    let deadline = Instant::now() + Duration::from_secs(40);
    while old.left().await != of_tenants(&STAY) {
        assert!(Instant::now() < deadline, "{:?}", old.left().await);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    running.abort();
    let _ = running.await;
    assert_eq!(removals_sent(&client, &database).await, "2");

    // While one removal is not finished, no other is sent.
    costql::run(&client, &format!("SYSTEM STOP MERGES {database}.{LINES}")).await;
    let abandoned = |number| Stored {
        tenant: "t1",
        number,
        began: days(2.0),
        rows: Rows::None,
        salt: 0,
    };
    old.put(&abandoned(35)).await;
    let running = spawned(another_client().await, 1, 0);
    let deadline = Instant::now() + Duration::from_secs(20);
    while removals_sent(&client, &database).await != "3" {
        assert!(Instant::now() < deadline, "no third removal");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    old.put(&abandoned(36)).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(removals_sent(&client, &database).await, "3");
    let now = now_ms();
    let run = remove_once::<CostQl>(&client, &tables, now, Duration::ZERO, ALL).await;
    assert!(
        matches!(run, Err(RemovalError::Unfinished { .. })),
        "{run:?}"
    );
    costql::run(&client, &format!("SYSTEM START MERGES {database}.{LINES}")).await;
    let deadline = Instant::now() + Duration::from_secs(40);
    while old.left().await != of_tenants(&STAY) {
        assert!(Instant::now() < deadline, "{:?}", old.left().await);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    running.abort();
}

/// T11.
#[tokio::test(flavor = "multi_thread")]
async fn the_kept_days_of_the_database() {
    skip_unless_live!();
    let thirty = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_30")).await;
    let thirty = thirty.with_cost_tables_keeping(30).await;
    replaced_60_days_ago(&thirty, 30, &[2]).await;
    build_anew(&thirty, 90).await;
    let ninety = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_removal_it_90")).await;
    let ninety = ninety.with_cost_tables_keeping(90).await;
    replaced_60_days_ago(&ninety, 90, &[1, 2]).await;
    build_anew(&ninety, 30).await;
}

/// Of two bills of each tenant, the second 60 days old, `left` stay.
async fn replaced_60_days_ago(database: &ScopedDb, kept_days: u32, left: &[u64]) {
    let client = client(database).await;
    let tables = tables(database);
    let old = old_bills(&client, database, NOON);
    for tenant in ["t1", "t2"] {
        for (number, published) in [(1, 200.0), (2, 60.0)] {
            let rows = Rows::Bill {
                epoch: number,
                scope_key: 1,
                published: days(published),
                import: Import {
                    created: days(published),
                    steps: &[],
                },
            };
            let began = days(published);
            let bill = Stored {
                tenant,
                number,
                began,
                rows,
                salt: 0,
            };
            old.put(&bill).await;
        }
    }
    removed_at(&client, &tables, NOON, ALL).await;
    let expected = of_tenants(&[("t1", left), ("t2", left)]);
    assert_eq!(old.left().await, expected, "{kept_days} days");
}

/// With other kept days the script states them, and no bill is there.
async fn build_anew(database: &ScopedDb, other_days: u32) {
    let client = client(database).await;
    build_with_script(database, other_days);
    let comment = format!(
        "SELECT comment AS s FROM system.tables \
         WHERE database = '{database}' AND name = 'cost_sources'"
    );
    let comment = costql::texts(&client, &comment).await.concat();
    let stated = format!("cost_revision_retention_days={other_days}");
    assert!(comment.ends_with(&stated), "{comment}");
    let old = old_bills(&client, database, NOON);
    assert_eq!(old.left().await, BTreeMap::new());
}

/// `schema/schema.sh` over the database that is there.
fn build_with_script(database: &ScopedDb, kept_days: u32) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let built = Command::new("sh")
        .arg(root.join("schema/schema.sh"))
        .args(["--mode", "single"])
        .current_dir(&root)
        .env("CLICKHOUSE_SERVER", live_db::ch_host())
        .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
        .env("CLICKHOUSE_DB", database.name())
        .env("PULSUS_SCHEMA_WAIT_SECONDS", "30")
        .env("PULSUS_RETENTION_DAYS", "30")
        .env("PULSUS_COST_RETENTION_MONTHS", "1200")
        .env("PULSUS_COST_REVISION_RETENTION_DAYS", kept_days.to_string())
        .output()
        .expect("run the script");
    let told = String::from_utf8_lossy(&built.stderr);
    assert!(built.status.success(), "{told}");
}
