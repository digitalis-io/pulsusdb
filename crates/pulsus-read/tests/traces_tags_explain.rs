//! Issue #58 AC9 (Tier-1, scale-invariant): live index gates for the
//! §4.3 tag-discovery reads against ClickHouse 26.3, on the exact SQL
//! `tags_sql` emits (the byte-frozen builder surface `TraceEngine`
//! executes).
//!
//! The four query shapes and their honest index behaviour
//! (docs/schemas.md §4.1 — the catalog orders `(scope, key, val)`,
//! scope FIRST):
//!
//! - **scoped tag-names** (`WHERE scope = …`) → strict `(scope)`
//!   primary-key-prefix prune (`selected < total`, two-shape
//!   comparison + `system.query_log` corroboration — the #53 AC3b
//!   idiom);
//! - **scoped + keyed values** (`WHERE key = … AND scope = …`) → strict
//!   `(scope, key)` prefix prune;
//! - **unscoped tag-names** (no predicate) → full catalog scan by
//!   nature — recorded via `query_log.read_rows == the whole catalog`,
//!   documented, never silently dropped;
//! - **unscoped values** (`WHERE key = …`, no scope) → the documented
//!   degraded path (no `(scope)` prefix to prune on); its granule ratio
//!   and `read_rows` are recorded, and the gate pins the honest bound:
//!   it never reads FEWER rows than its scoped twin, and the scoped
//!   twin stays strictly under the full-catalog baseline.
//!
//! All ratios are granule/row *ratios* — scale-invariant, no wall-time.
//! Live-gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test traces_tags_explain
//! podman rm -f pulsus-ch-test
//! ```

use std::time::{Duration, Instant};

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_read::logql::escape::ch_string;
use pulsus_read::logql::{ReadError, TooBroadReason};
use pulsus_read::traces::rows::{TagNameRow, TagValueRow};
use pulsus_read::traces::spans::tags::{tag_names_sql, tag_values_sql};
use pulsus_read::{TAG_NAMES_MAX, TAG_VALUES_MAX, TraceEngine, TraceReadConfig};
use pulsus_schema::{RenderCtx, SchemaParams};
use pulsus_schema_testkit::run_init;

/// From 26.7 `EXPLAIN` defaults to a new layout; every `EXPLAIN` here asks
/// for the one these assertions read (issue #624, part 3d).
const EXPLAIN_LAYOUT: &str = "\nSETTINGS explain_query_plan_default = 'legacy'";

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job, so a lost `env:` block reddens the
/// build instead of reporting green (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

fn test_config() -> ChConnConfig {
    ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string()),
        http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(19123),
        database: "default".to_string(),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(60),
        ..ChConnConfig::default()
    }
}

fn test_ctx(db: &str) -> SchemaParams {
    RenderCtx::for_tests(db, 7)
}

static DB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_traces_tags_it");
/// Distinct values per (scope, key) — 10 keys × 2 scopes ×
/// `VALS_PER_KEY` = 200k catalog rows, ~25 granules at the default 8192
/// granularity: enough for granule-level discrimination on every shape.
const VALS_PER_KEY: u64 = 10_000;
const KEYS_PER_SCOPE: u64 = 10;
/// The two ATTRIBUTE scopes' half of the fixture — what a bare-key or
/// unscoped read is allowed to touch after issue #475.
const ATTR_SCOPE_ROWS: u64 = 2 * KEYS_PER_SCOPE * VALS_PER_KEY;
/// The two writer-RESERVED intrinsic scopes' half. Same size, so the
/// prune has something substantial to exclude and a read that forgot the
/// `scope IN` predicate doubles its row count instead of moving it
/// slightly.
const RESERVED_SCOPE_ROWS: u64 = 2 * KEYS_PER_SCOPE * VALS_PER_KEY;
const TOTAL_ROWS: u64 = ATTR_SCOPE_ROWS + RESERVED_SCOPE_ROWS;

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|e| panic!("execute failed: {e}\nSQL:\n{sql}"));
}

/// Seeds the catalog directly (the MV path is #54/#53's covered ground;
/// this gate is about the read shapes): both scopes carry the same ten
/// keys `k0..k9`, `VALS_PER_KEY` distinct values each — a multi-scope /
/// multi-key fixture where a scoped read genuinely has something to
/// prune away (the other scope's half).
async fn seed_catalog(client: &ChClient, db: &str) {
    // Two scopes outside the attribute set — no writer produces them —
    // carry the same key/value shape, with values prefixed `a` so they sort BEFORE the attribute
    // scopes' `v` values: a read that failed to exclude them returns
    // their rows first, which the content checks below can see.
    for scope in ["event:intrinsic", "link:intrinsic", "resource", "span"] {
        let prefix = if scope.ends_with(":intrinsic") {
            'a'
        } else {
            'v'
        };
        exec(
            client,
            &format!(
                "INSERT INTO {db}.tag_values (scope, key, value, val_type, last_start_ns) \
                 SELECT '{scope}', \
                        concat('k', toString(number % {KEYS_PER_SCOPE})), \
                        concat('{prefix}', leftPad(toString(intDiv(number, {KEYS_PER_SCOPE})), 7, '0')), 'string', toUnixTimestamp64Nano(now64(9)) \
                 FROM numbers({})",
                KEYS_PER_SCOPE * VALS_PER_KEY
            ),
        )
        .await;
    }
    exec(
        client,
        &format!("INSERT INTO {db}.tag_names SELECT org_id, scope, key, max(last_start_ns) FROM {db}.tag_values GROUP BY org_id, scope, key"),
    )
    .await;
}

/// `system.tables`'s two key columns (issue #476 AC6).
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct KeysRow {
    primary_key: String,
    sorting_key: String,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ExplainRow {
    #[serde(with = "serde_bytes")]
    explain: Vec<u8>,
}

async fn explain_raw(client: &ChClient, sql: &str) -> String {
    let full = format!("EXPLAIN indexes = 1 {sql}{EXPLAIN_LAYOUT}");
    let mut out = String::new();
    let mut stream = client
        .query_stream::<ExplainRow>(&full, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("explain failed: {e}\nSQL:\n{full}"));
    while let Some(row) = stream.next().await {
        out.push_str(&String::from_utf8_lossy(
            &row.expect("decode explain row").explain,
        ));
        out.push('\n');
    }
    out
}

/// The `PrimaryKey` block's `Granules: k/N` ratio (panics with the raw
/// text when absent — the idiom of the former `traces_search_explain.rs`).
fn primary_key_granules(raw: &str) -> (u64, u64) {
    const BLOCK_TITLES: &[&str] = &["Min-Max", "Partition", "Statistics", "PrimaryKey", "Skip"];
    let mut in_pk = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if BLOCK_TITLES.contains(&trimmed) {
            in_pk = trimmed == "PrimaryKey";
            continue;
        }
        if in_pk && let Some(ratio) = trimmed.strip_prefix("Granules: ") {
            let (selected, total) = ratio
                .split_once('/')
                .unwrap_or_else(|| panic!("unparseable granules {trimmed:?}\n{raw}"));
            return (
                selected.trim().parse().expect("selected"),
                total.trim().parse().expect("total"),
            );
        }
    }
    panic!("no PrimaryKey Granules line in EXPLAIN output:\n{raw}");
}

/// Drains one tagged tag-names query (rows are tiny; the SQL LIMIT
/// bounds the transfer).
async fn drain_names(client: &ChClient, sql: &str, query_id: &str) -> usize {
    let settings = QuerySettings::new().set("query_id", query_id);
    let mut n = 0usize;
    let mut stream = client
        .query_stream::<TagNameRow>(sql, &settings)
        .await
        .unwrap_or_else(|e| panic!("tagged names query failed: {e}\nSQL:\n{sql}"));
    while let Some(row) = stream.next().await {
        row.expect("decode tag name row");
        n += 1;
    }
    n
}

/// Returns the VALUES, not just the count: issue #475's content check
/// asks which rows came back, and a count alone cannot see a reserved
/// scope's row substituted for an attribute one.
async fn drain_values(client: &ChClient, sql: &str, query_id: &str) -> Vec<String> {
    let settings = QuerySettings::new().set("query_id", query_id);
    let mut out = Vec::new();
    let mut stream = client
        .query_stream::<TagValueRow>(sql, &settings)
        .await
        .unwrap_or_else(|e| panic!("tagged values query failed: {e}\nSQL:\n{sql}"));
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode tag value row").val);
    }
    out
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct QueryLogRow {
    read_rows: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CountRow {
    n: u64,
}

/// The fixture's own row count, read directly rather than derived from
/// the row constants.
async fn catalog_count(client: &ChClient) -> u64 {
    let mut stream = client
        .query_stream::<CountRow>(
            "SELECT toUInt64(count()) AS n FROM tag_values",
            &QuerySettings::new(),
        )
        .await
        .expect("catalog count");
    let mut n = 0;
    while let Some(row) = stream.next().await {
        n = row.expect("decode count row").n;
    }
    n
}

/// How long a `system.query_log` reader here waits for a row that has
/// not landed yet, and how often it re-flushes while waiting.
///
/// **`SYSTEM FLUSH LOGS` is not a barrier.** It writes the buffer as it
/// stands; a query that finished microseconds earlier can still be
/// outside it, and the row then appears on a later flush. Measured on
/// 26.3.29.7 against the four-call fixture below: read with no flush at
/// all, `system.query_log` held **0** of the four rows 33 ms after the
/// last call returned; one flush later it held all four. On a loaded
/// runner the same gap lands between two rows and not before the first —
/// which is how this suite's four-row assertion saw three, the missing
/// one being the LAST call's.
///
/// The wait does not weaken any assertion: every reader below still
/// asserts exactly what it asserted before, and a row that never arrives
/// fails at the deadline instead of on the first read.
const QUERY_LOG_SETTLE: Duration = Duration::from_secs(30);
const QUERY_LOG_POLL: Duration = Duration::from_millis(100);

/// The `QueryFinish` `read_rows` for an exact `query_id`, waited for
/// rather than read once ([`QUERY_LOG_SETTLE`]).
async fn read_rows_by_id(client: &ChClient, query_id: &str) -> u64 {
    let sql = format!(
        "SELECT read_rows FROM system.query_log \
         WHERE query_id = '{query_id}' AND type = 'QueryFinish' \
         ORDER BY event_time_microseconds DESC LIMIT 1"
    );
    let deadline = Instant::now() + QUERY_LOG_SETTLE;
    loop {
        let mut stream = client
            .query_stream::<QueryLogRow>(&sql, &QuerySettings::new())
            .await
            .expect("query_log read");
        let mut row = None;
        while let Some(r) = stream.next().await {
            row = Some(r.expect("decode query_log row"));
        }
        if let Some(row) = row {
            return row.read_rows;
        }
        assert!(
            Instant::now() < deadline,
            "no QueryFinish row for query_id {query_id} after waiting {QUERY_LOG_SETTLE:?} \
             and re-flushing throughout — the statement was never issued, or it did not finish"
        );
        tokio::time::sleep(QUERY_LOG_POLL).await;
        exec(client, "SYSTEM FLUSH LOGS").await;
    }
}

#[tokio::test]
async fn tag_discovery_prunes_scoped_shapes_and_records_the_degraded_paths() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-read/tests/traces_tags_explain.rs for setup)"
        );
        return;
    }

    let admin = ChClient::new(test_config()).await.expect("connect");
    exec(&admin, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    run_init(&admin, &test_ctx(&DB)).await.expect("run_init");

    let mut cfg = test_config();
    cfg.database = DB.to_string();
    let client = ChClient::new(cfg).await.expect("connect data client");
    seed_catalog(&client, &DB).await;

    // ---- Issue #476 AC6: migration 41 APPENDS to the sorting key and
    // leaves the primary key alone. Asserted here, immediately before the
    // prune gates below, because the prune gates are exactly what a
    // replacing (rather than appending) `MODIFY ORDER BY` would destroy —
    // and asserted as TWO separate string comparisons, so a change that
    // moved both would have to move both to exactly these values. ---------
    let mut stream = client
        .query_stream::<KeysRow>(
            &format!(
                "SELECT primary_key, sorting_key FROM system.tables \
                 WHERE database = '{DB}' AND name = 'tag_values'"
            ),
            &QuerySettings::default(),
        )
        .await
        .expect("read system.tables");
    let keys = stream
        .next()
        .await
        .expect("tag_values must exist")
        .expect("decode system.tables row");
    drop(stream);
    assert_eq!(keys.primary_key, "org_id, scope, key, value, val_type");
    assert_eq!(keys.sorting_key, "org_id, scope, key, value, val_type");

    let resource = ch_string("resource");
    let key = ch_string("k3");
    let scoped_names = tag_names_sql(empty_term(), Some(&resource), i64::MIN, TAG_NAMES_MAX + 1);
    let unscoped_names = tag_names_sql(empty_term(), None, i64::MIN, TAG_NAMES_MAX + 1);
    let scoped_values = tag_values_sql(
        empty_term(),
        &key,
        Some(&resource),
        i64::MIN,
        TAG_VALUES_MAX + 1,
    );
    let unscoped_values = tag_values_sql(empty_term(), &key, None, i64::MIN, TAG_VALUES_MAX + 1);

    // ---- Gate 2 (strict): scoped values prune on the (scope, key)
    // prefix — strictly fewer granules than the scoped-names shape, which
    // fixes only the scope. -----------------------------------------------
    let raw = explain_raw(&client, &scoped_values).await;
    let (values_sel, values_total) = primary_key_granules(&raw);
    assert!(
        values_sel > 0 && values_sel < values_total,
        "scoped values must engage and strictly prune the (scope, key) prefix \
         ({values_sel}/{values_total}):\n{raw}"
    );

    // ---- Gate 3 (two-shape + query_log, the #53 AC3b idiom): the scoped
    // reads' physical row footprint stays strictly under the full-catalog
    // baseline's. ----------------------------------------------------------
    // The fixture really holds the reserved rows — asserted against a
    // literal, separately from every ratio below, so a redefinition of
    // the row constants cannot make the prune assertions vacuous.
    assert_eq!(
        catalog_count(&client).await,
        400_000,
        "the fixture seeds four scopes: two attribute, two reserved"
    );
    assert_eq!(TOTAL_ROWS, 400_000, "the constants describe the fixture");

    let n = drain_names(&client, &scoped_names, "tags-scoped-names").await;
    assert_eq!(n, KEYS_PER_SCOPE as usize, "one scope's distinct keys");
    // CONTENT check (issue #475): the unscoped listing carries the two
    // ATTRIBUTE scopes' keys only. With the reserved scopes included it
    // would be 40.
    let n = drain_names(&client, &unscoped_names, "tags-unscoped-names").await;
    assert_eq!(
        n,
        2 * KEYS_PER_SCOPE as usize,
        "the two attribute scopes' distinct keys, and NOT the two reserved scopes'"
    );
    let values = drain_values(&client, &scoped_values, "tags-scoped-values").await;
    assert_eq!(
        values.len(),
        TAG_VALUES_MAX + 1,
        "k3 holds VALS_PER_KEY > cap distinct values; the SQL LIMIT ships cap + 1 (the probe)"
    );
    let values = drain_values(&client, &unscoped_values, "tags-unscoped-values").await;
    assert_eq!(values.len(), TAG_VALUES_MAX + 1);
    // CONTENT check: the reserved scopes' values are prefixed `a` and
    // sort first, so a bare-key read that forgot the `scope IN`
    // predicate returns them at the head of this very list.
    assert!(
        values.iter().all(|v| !v.starts_with('a')),
        "a reserved-scope value reached a bare-key lookup: {:?}",
        values
            .iter()
            .filter(|v| v.starts_with('a'))
            .take(5)
            .collect::<Vec<_>>()
    );
    exec(&client, "SYSTEM FLUSH LOGS").await;

    let baseline_rows = read_rows_by_id(&client, "tags-unscoped-names").await;
    let scoped_values_rows = read_rows_by_id(&client, "tags-scoped-values").await;
    let unscoped_values_rows = read_rows_by_id(&client, "tags-unscoped-values").await;
    let mut stream = client
        .query_stream::<CountRow>(
            "SELECT toUInt64(count()) AS n FROM tag_names",
            &QuerySettings::new(),
        )
        .await
        .expect("names count");
    let names_rows = stream.next().await.expect("one row").expect("decode").n;
    drop(stream);
    assert_eq!(names_rows, 40);
    assert!(baseline_rows <= names_rows, "{baseline_rows}");
    assert!(
        scoped_values_rows < TOTAL_ROWS,
        "the scoped values read must touch strictly fewer rows than the full-catalog \
         baseline (scoped {scoped_values_rows} vs baseline {baseline_rows})"
    );

    // ---- Gate 4: the unscoped shapes. Since issue #475 the unscoped
    // tag-names read carries `WHERE scope IN (…)` on the catalog's
    // LEADING primary-key column, so it prunes the two reserved scopes
    // away instead of scanning the whole table — bounded below by the
    // attribute half and above by one granule of boundary overshoot. Unscoped values has no (scope) prefix
    // to prune on — measured 24.8 physics on this fixture: ClickHouse's
    // generic granule-exclusion still skips granules OPPORTUNISTICALLY
    // (within ranges where the leading `scope` is constant, `key` is
    // monotone and usable — observed 4/24 granules), so `selected ==
    // total` would pin a falsehood; the honest recorded bounds are
    // "never prunes deeper than the scoped twin, never reads fewer
    // rows". The contract stays "treat it as a full (small) catalog
    // scan" — the opportunistic exclusion is layout-dependent, not a
    // guarantee. Granule ratio + read_rows RECORDED (eprintln below). ----
    let raw = explain_raw(&client, &unscoped_values).await;
    let (unscoped_sel, unscoped_total) = primary_key_granules(&raw);
    eprintln!(
        "recorded degraded paths: unscoped-names read_rows={baseline_rows}/{TOTAL_ROWS}; \
         unscoped-values granules={unscoped_sel}/{unscoped_total} \
         read_rows={unscoped_values_rows}"
    );
    assert!(
        unscoped_values_rows >= scoped_values_rows,
        "the unscoped values read can never beat its scoped twin \
         (unscoped {unscoped_values_rows} vs scoped {scoped_values_rows})"
    );
    assert!(
        unscoped_sel >= values_sel && unscoped_sel <= unscoped_total,
        "unscoped values cannot prune deeper than the scoped shape \
         (unscoped {unscoped_sel} vs scoped {values_sel} of {unscoped_total})"
    );
}

// ============================================================================
// Issue #58 re-review (plan comment 5021046856): a Layer-1 read-row
// budget bounds the two catalog shapes that have no PK-prefix to prune
// (unscoped tag-names; bare-key values). This gate is ADDITIVE to the
// pruning gate above, which is untouched — that gate proves index
// engagement on raw SQL with NO budget; this one proves a tight-budget
// `TraceEngine` genuinely aborts the two unbounded shapes and still
// serves the two bounded (scoped) shapes.
// ============================================================================

/// A wide row-count gap (no near-boundary flakiness): `resource` is tiny
/// and stays comfortably under the tight budget below; `span`'s `k3`
/// alone (`SPAN_VALS_PER_KEY` rows) is well over 10x the budget, and the
/// unscoped full-catalog scan is over 10x the budget too.
const RESOURCE_VALS_PER_KEY: u64 = 5;
const SPAN_VALS_PER_KEY: u64 = 15_000;
const BUDGET_KEYS_PER_SCOPE: u64 = 10;
const BUDGET_TOTAL_ROWS: u64 =
    BUDGET_KEYS_PER_SCOPE * RESOURCE_VALS_PER_KEY + BUDGET_KEYS_PER_SCOPE * SPAN_VALS_PER_KEY;
/// Tight enough that the 50-row `resource` scope (and its 5-row `k3`
/// slice) stay far under budget, while the 150,000-row `span` scope (and
/// its 15,000-row `k3` slice, visible to the unscoped bare-key lookup)
/// blow well past it.
const TIGHT_BUDGET_ROWS: u64 = 12_000;
/// Empirically observed 24.8 physics (verified live, not assumed): a
/// `max_rows_to_read` breach on a real `MergeTree` table does NOT always
/// stop at "budget + one granule" — depending on whether the optimizer
/// can estimate the matching row count from the primary-key range before
/// reading (bare-key values here: `ExceptionBeforeStart`, `read_rows =
/// 0`) or only detects the breach mid-execution (unscoped names here:
/// `ExceptionWhileProcessing`, `read_rows` = one execution block —
/// ClickHouse's default `max_block_size` = 65,536, not the 8,192-row
/// granule). This constant is a generous bound above the observed
/// one-block overshoot, still far under `BUDGET_TOTAL_ROWS` — the
/// meaningful claim ("bounded scan, not a full scan") holds either way.
const READ_ROWS_OVERSHOOT_SLACK: u64 = 100_000;

async fn seed_budget_catalog(client: &ChClient, db: &str) {
    for (scope, vals_per_key) in [
        ("resource", RESOURCE_VALS_PER_KEY),
        ("span", SPAN_VALS_PER_KEY),
    ] {
        exec(
            client,
            &format!(
                "INSERT INTO {db}.tag_values (scope, key, value, val_type, last_start_ns) \
                 SELECT '{scope}', \
                        concat('k', toString(number % {BUDGET_KEYS_PER_SCOPE})), \
                        concat('v', leftPad(toString(intDiv(number, {BUDGET_KEYS_PER_SCOPE})), 7, '0')), 'string', toUnixTimestamp64Nano(now64(9)) \
                 FROM numbers({})",
                BUDGET_KEYS_PER_SCOPE * vals_per_key
            ),
        )
        .await;
    }
    exec(
        client,
        &format!("INSERT INTO {db}.tag_names SELECT org_id, scope, key, max(last_start_ns) FROM {db}.tag_values GROUP BY org_id, scope, key"),
    )
    .await;
}

fn tight_budget_config() -> TraceReadConfig {
    TraceReadConfig {
        // Issue #398: the per-query ClickHouse memory ceiling; the
        // production default, so this fixture keeps today's behaviour.
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        spans_table: "spans".to_string(),
        error_spans_table: "error_spans".to_string(),
        traces_table: "traces".to_string(),
        resources_table: "resources".to_string(),
        scan_budget_rows: TIGHT_BUDGET_ROWS,
        max_depth: 64,
        max_series: 1_000,
        distributed: false,
        skip_unavailable_shards: false,
    }
}

async fn budget_data_client(db: &str) -> ChClient {
    let mut cfg = test_config();
    cfg.database = db.to_string();
    ChClient::new(cfg)
        .await
        .expect("connect budget data client")
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct BudgetQueryLogRow {
    /// `system.query_log.type`, aliased to a non-keyword column name in
    /// the SQL (`type` is a Rust keyword).
    kind: String,
    read_rows: u64,
    exception_code: i32,
}

/// [`budget_query_log_rows`], waited for until `want` rows are present
/// or [`QUERY_LOG_SETTLE`] elapses, re-flushing on every pass.
///
/// Returns whatever the last read saw, so the caller's assertion decides
/// what a short reading means.
async fn budget_query_log_rows_settled(
    admin: &ChClient,
    flusher: &ChClient,
    db: &str,
    want: usize,
) -> Vec<BudgetQueryLogRow> {
    let deadline = Instant::now() + QUERY_LOG_SETTLE;
    loop {
        exec(flusher, "SYSTEM FLUSH LOGS").await;
        let rows = budget_query_log_rows(admin, db).await;
        if rows.len() >= want || Instant::now() >= deadline {
            return rows;
        }
        tokio::time::sleep(QUERY_LOG_POLL).await;
    }
}

/// The exact `system.query_log` rows the four `TraceEngine` calls below
/// produced, in call order — matched by the byte-frozen `SELECT
/// DISTINCT` prefix (both `tags_sql` builders emit only that shape) and
/// this run's dedicated database, EXCLUDING the fixture's `INSERT`
/// statements (they don't match the `SELECT DISTINCT` prefix). The
/// caller asserts the row count is exactly 4 — no ambiguity about which
/// row is which.
async fn budget_query_log_rows(admin: &ChClient, db: &str) -> Vec<BudgetQueryLogRow> {
    let sql = format!(
        "SELECT toString(type) AS kind, read_rows, exception_code FROM system.query_log \
         WHERE current_database = '{db}' AND type != 'QueryStart' \
         AND query LIKE 'SELECT DISTINCT%' \
         ORDER BY query_start_time_microseconds ASC, event_time_microseconds ASC"
    );
    let mut stream = admin
        .query_stream::<BudgetQueryLogRow>(&sql, &QuerySettings::new())
        .await
        .expect("query system.query_log");
    let mut rows = Vec::new();
    while let Some(row) = stream.next().await {
        rows.push(row.expect("decode query_log row"));
    }
    rows
}

/// AC2 (issue #58 re-review): both unscoped catalog shapes THROW
/// `QueryTooBroad(TraceScanBudgetRows)` under a tight `scan_budget_rows`
/// — never a silent unbounded scan — while both scoped shapes stay under
/// budget and keep returning `Ok`. Non-vacuous: without `catalog_settings`
/// applied (i.e. on the pre-fix `QuerySettings::new()`), both unscoped
/// calls would return `Ok` (the `LIMIT` still caps the tiny *output*,
/// masking the large *scan*) — this test fails if that budget regresses.
#[tokio::test]
async fn tag_discovery_bounds_unscoped_scans_at_the_read_budget() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-read/tests/traces_tags_explain.rs for setup)"
        );
        return;
    }

    // Per-run nonce'd database (the `traces_tags_live.rs` rationale):
    // `system.query_log` outlives databases, so a fixed name would
    // aggregate rows across local re-runs and break the exact-count
    // corroboration in Gate 3 below.
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let budget_db = pulsus_testkit::test_db(&format!("pulsus_traces_tags_budget_it_{nonce}"));
    let budget_db = budget_db.as_str();

    let admin = ChClient::new(test_config()).await.expect("connect");
    exec(&admin, &format!("DROP DATABASE IF EXISTS {budget_db}")).await;
    run_init(&admin, &test_ctx(budget_db))
        .await
        .expect("run_init");

    let seed_client = budget_data_client(budget_db).await;
    seed_budget_catalog(&seed_client, budget_db).await;
    exec(&seed_client, &format!("INSERT INTO {budget_db}.tag_names SELECT '', 'span', concat('n', toString(number)), toUnixTimestamp64Nano(now64(9)) FROM numbers({BUDGET_TOTAL_ROWS})")).await;

    let engine = TraceEngine::new(
        budget_data_client(budget_db).await,
        tight_budget_config(),
        empty_tenant(),
    );

    // ---- Gate 1: both unscoped shapes throw QueryTooBroad --------------
    match engine.list_tag_names(None, i64::MIN).await {
        Err(ReadError::QueryTooBroad(TooBroadReason::TraceScanBudgetRows { budget_rows })) => {
            assert_eq!(budget_rows, TIGHT_BUDGET_ROWS);
        }
        other => panic!(
            "unscoped tag-names over a {BUDGET_TOTAL_ROWS}-row catalog must abort at a \
             {TIGHT_BUDGET_ROWS}-row budget, got {other:?}"
        ),
    }
    match engine
        .list_tag_values("k3", None, unnarrowed_values_request())
        .await
    {
        Err(ReadError::QueryTooBroad(TooBroadReason::TraceScanBudgetRows { budget_rows })) => {
            assert_eq!(budget_rows, TIGHT_BUDGET_ROWS);
        }
        other => panic!(
            "bare-key values for k3 (spanning both scopes, {SPAN_VALS_PER_KEY}+ rows in `span` \
             alone) must abort at a {TIGHT_BUDGET_ROWS}-row budget, got {other:?}"
        ),
    }

    // ---- Gate 2: both scoped shapes stay under budget -> Ok -------------
    let names = engine
        .list_tag_names(Some("resource"), i64::MIN)
        .await
        .expect("scoped tag-names prune to the 50-row resource partition, well under budget");
    assert_eq!(names.names.len(), BUDGET_KEYS_PER_SCOPE as usize);
    assert!(!names.truncated);

    let values = engine
        .list_tag_values("k3", Some("resource"), unnarrowed_values_request())
        .await
        .expect("scoped values prune to the 5-row resource/k3 partition, well under budget");
    assert_eq!(values.values.len(), RESOURCE_VALS_PER_KEY as usize);
    assert!(!values.truncated);

    // ---- Gate 3: query_log corroboration -- bounded scanned rows, not a
    // full scan, for the two aborted shapes (closes the re-review's TEST
    // GAP). Exactly 4 rows in call order: [unscoped-names,
    // unscoped-values, scoped-names, scoped-values]. -----------------------
    // Waited for, not read once — see [`QUERY_LOG_SETTLE`]. The
    // assertion below is unchanged: a call that stops issuing a statement
    // still fails it, at the deadline rather than on the first read.
    let rows = budget_query_log_rows_settled(&admin, &seed_client, budget_db, 4).await;
    assert_eq!(
        rows.len(),
        4,
        "expected exactly one query_log row per TraceEngine call above: {rows:?}"
    );
    let (unscoped_names, unscoped_values, scoped_names, scoped_values) =
        (&rows[0], &rows[1], &rows[2], &rows[3]);

    for aborted in [unscoped_names, unscoped_values] {
        assert_eq!(
            aborted.exception_code, 158,
            "expected the row-budget overflow code (158): {aborted:?}"
        );
        assert_ne!(
            aborted.kind, "QueryFinish",
            "an aborted query must not finalize as QueryFinish: {aborted:?}"
        );
        assert!(
            aborted.read_rows <= TIGHT_BUDGET_ROWS + READ_ROWS_OVERSHOOT_SLACK,
            "scanned rows must stay bounded near the budget, not run to the full catalog: \
             {aborted:?} (budget {TIGHT_BUDGET_ROWS}, catalog {BUDGET_TOTAL_ROWS})"
        );
        assert!(
            aborted.read_rows < BUDGET_TOTAL_ROWS,
            "an aborted query must never have scanned the whole catalog: {aborted:?}"
        );
    }
    eprintln!(
        "recorded aborted scans: unscoped-names read_rows={}; unscoped-values read_rows={} \
         (catalog {BUDGET_TOTAL_ROWS} rows, budget {TIGHT_BUDGET_ROWS})",
        unscoped_names.read_rows, unscoped_values.read_rows
    );

    // Both scoped shapes finish far under budget. The values shape prunes
    // to the `scope = 'resource'` partition of `tag_values`
    // (`BUDGET_KEYS_PER_SCOPE * RESOURCE_VALS_PER_KEY` rows, one granule)
    // and reads exactly that partition — the `key = 'k3'` filter is
    // applied after the granule read (issue #598 part 1: the names shape
    // reads `tag_names`, a separate table).
    let resource_partition_rows = BUDGET_KEYS_PER_SCOPE * RESOURCE_VALS_PER_KEY;
    let scoped_values_rows = scoped_values.read_rows;
    for finished in [scoped_names, scoped_values] {
        assert_eq!(finished.kind, "QueryFinish", "{finished:?}");
        assert_eq!(finished.exception_code, 0, "{finished:?}");
        assert!(finished.read_rows <= TIGHT_BUDGET_ROWS);
    }
    assert_eq!(scoped_values_rows, resource_partition_rows);
}

/// Issue #478 added a request argument to `list_tag_values`. With no `q`
/// the read is byte-identical to the pre-#478 catalog read, so the window
/// is inert here; it is still a real one rather than zeros so nothing
/// depends on an unrepresentable value.
fn unnarrowed_values_request() -> pulsus_read::TagValuesRequest<'static> {
    pulsus_read::TagValuesRequest {
        q: None,
        start_ns: 1_700_000_000_000_000_000,
        end_ns: 1_700_003_600_000_000_000,
        floor_ns: i64::MIN,
    }
}

// ============================================================================
// Issue #509: an attribute key containing `?`.
//
// The catalog read inlines the requested KEY as a SQL literal, and the
// ClickHouse driver we vendor reads a bare `?` in query text as a bind
// placeholder. The fix doubles every `?` at one choke point
// (`traces::dispatch`), which the driver collapses back before the
// statement reaches the server — so the read must still be the same
// index-served read it was for a `?`-free key, and this gate is what
// says so.
// ============================================================================

static QM_DB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_traces_tags_qm_it");

/// The `?`-bearing key. It is stored under THREE scopes, each with its
/// own value prefix, and the three exist for three different checks:
/// `span` (`v`) is what a `span`-scoped read must return, `resource`
/// (`r`) is a second ATTRIBUTE scope so a bare-key read has a second
/// primary-key range to touch and the granule comparison below has
/// something to compare, and `event:intrinsic` (`a`) is a scope outside
/// the attribute set whose values sort first, so a read that lost its scope
/// predicate returns them at the head of the very list under test.
const QM_KEY: &str = "a?b";
const QM_KEYS_PER_SCOPE: u64 = 10;
const QM_VALS_PER_KEY: u64 = 10_000;

async fn seed_qm_catalog(client: &ChClient, db: &str) {
    for scope in ["resource", "span"] {
        exec(
            client,
            &format!(
                "INSERT INTO {db}.tag_values (scope, key, value, val_type, last_start_ns) \
                 SELECT '{scope}', \
                        concat('k', toString(number % {QM_KEYS_PER_SCOPE})), \
                        concat('v', leftPad(toString(intDiv(number, {QM_KEYS_PER_SCOPE})), 7, '0')), 'string', toUnixTimestamp64Nano(now64(9)) \
                 FROM numbers({})",
                QM_KEYS_PER_SCOPE * QM_VALS_PER_KEY
            ),
        )
        .await;
    }
    for (scope, prefix) in [("span", 'v'), ("resource", 'r'), ("event:intrinsic", 'a')] {
        // The seed statement carries the `?` too, and this test's own
        // client is a plain driver hop with no dispatcher in front of
        // it — so the doubling is applied here by hand. It is a wire
        // encoding: the driver collapses `??` back to one byte, and the
        // row ClickHouse stores holds the single `?` of `QM_KEY`, which
        // the value assertions below would catch if it did not.
        exec(
            client,
            &format!(
                "INSERT INTO {db}.tag_values (scope, key, value, val_type, last_start_ns) \
                 SELECT '{scope}', '{QM_KEY}', \
                        concat('{prefix}', leftPad(toString(number), 7, '0')), 'string', toUnixTimestamp64Nano(now64(9)) \
                 FROM numbers({QM_VALS_PER_KEY})"
            )
            .replace('?', "??"),
        )
        .await;
    }
    exec(
        client,
        &format!("INSERT INTO {db}.tag_names SELECT org_id, scope, key, max(last_start_ns) FROM {db}.tag_values GROUP BY org_id, scope, key"),
    )
    .await;
}

fn qm_config() -> TraceReadConfig {
    TraceReadConfig {
        scan_budget_rows: 10_000_000,
        ..tight_budget_config()
    }
}

/// Issue #509, criterion 9: the unnarrowed values read for a key
/// containing `?` still prunes strictly on the `(scope, key)`
/// primary-key prefix, and still answers.
///
/// Two halves, and they check different things. The EXPLAIN half is the
/// index claim: `selected < total` on the `PrimaryKey` block, the same
/// strict prune the `?`-free case above asserts. The engine half is that
/// the read RUNS — before the fix it was
/// `500 … invalid SQL: unbound query argument`, so a granule ratio
/// alone would have been a claim about SQL nobody could execute.
#[tokio::test]
async fn unnarrowed_values_for_a_question_mark_key_prune_and_answer() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-read/tests/traces_tags_explain.rs for setup)"
        );
        return;
    }

    let admin = ChClient::new(test_config()).await.expect("connect");
    exec(&admin, &format!("DROP DATABASE IF EXISTS {QM_DB}")).await;
    run_init(&admin, &test_ctx(&QM_DB)).await.expect("run_init");

    let mut cfg = test_config();
    cfg.database = QM_DB.to_string();
    let client = ChClient::new(cfg).await.expect("connect data client");
    seed_qm_catalog(&client, &QM_DB).await;

    let scope = ch_string("span");
    let key = ch_string(QM_KEY);
    let sql = tag_values_sql(
        empty_term(),
        &key,
        Some(&scope),
        i64::MIN,
        TAG_VALUES_MAX + 1,
    );
    assert!(
        sql.contains(QM_KEY),
        "the builder must inline the key as a literal, or this gate tests nothing:\n{sql}"
    );

    // The EXPLAIN goes over this test's OWN driver hop, which applies
    // the same placeholder rule the engine's dispatcher exists for — so
    // the `?` is doubled here too. What ClickHouse parses is therefore
    // the identical statement either way; the doubling is a wire
    // encoding, not a change of query.
    let raw = explain_raw(&client, &sql.replace('?', "??")).await;
    let (selected, total) = primary_key_granules(&raw);
    assert!(
        selected > 0 && selected < total,
        "a `?`-bearing key must still engage and strictly prune the (scope, key) prefix \
         ({selected}/{total}):\n{raw}"
    );

    // The DISCRIMINATOR, and it is not `selected < total` on its own.
    // Measured on this fixture: with the `scope` predicate deleted from
    // the builder the shape still reports 2/26, because ClickHouse
    // excludes granules OPPORTUNISTICALLY inside ranges where the
    // leading `scope` happens to be constant — the same 24.8-onwards
    // physics Gate 4 above records. So the claim is a RELATION between
    // the two shapes over one denominator: fixing `(scope, key)` must
    // prune strictly deeper than fixing `key` alone. Delete the scope
    // predicate and the two shapes become the same statement, so the
    // strict inequality is what fails.
    let unscoped = tag_values_sql(empty_term(), &key, None, i64::MIN, TAG_VALUES_MAX + 1);
    let unscoped_raw = explain_raw(&client, &unscoped.replace('?', "??")).await;
    let (unscoped_selected, unscoped_total) = primary_key_granules(&unscoped_raw);
    assert_eq!(
        total, unscoped_total,
        "the two plans must share a denominator, or the comparison is not a comparison"
    );
    assert!(
        selected < unscoped_selected,
        "fixing (scope, key) must prune strictly deeper than fixing key alone \
         (scoped {selected} vs bare-key {unscoped_selected} of {total})"
    );
    eprintln!(
        "recorded `?`-key prune: scoped granules={selected}/{total}, \
         bare-key granules={unscoped_selected}/{unscoped_total}"
    );

    // And the read answers, through the engine, over the dispatcher.
    let engine = TraceEngine::new(
        {
            let mut cfg = test_config();
            cfg.database = QM_DB.to_string();
            ChClient::new(cfg).await.expect("connect engine client")
        },
        qm_config(),
        empty_tenant(),
    );
    let values = engine
        .list_tag_values(QM_KEY, Some("span"), unnarrowed_values_request())
        .await
        .expect("a `?` in the key is data: the read must answer, not fail the driver");
    assert_eq!(
        values.values.len(),
        TAG_VALUES_MAX,
        "the key holds more than the cap: the SQL LIMIT ships cap + 1 and the engine returns cap"
    );
    assert!(
        values.truncated,
        "the cap + 1 probe row must flip `truncated` rather than shipping a silent subset"
    );
    // Only `span`'s values, so both a reserved-scope leak (`a…`) and
    // the other attribute scope's rows (`r…`) are caught.
    assert!(
        values.values.iter().all(|v| v.val.starts_with('v')),
        "a value from another scope reached the span-scoped lookup: {:?}",
        values
            .values
            .iter()
            .filter(|v| !v.val.starts_with('v'))
            .take(5)
            .map(|v| v.val.as_str())
            .collect::<Vec<_>>()
    );

    exec(&admin, &format!("DROP DATABASE IF EXISTS {QM_DB}")).await;
}

// ============================================================================
// Issue #598 part 2a: the span-store reads test the newest whole buckets
// holding the window's newest `R` spans (R10, R11).
// ============================================================================

/// Now, in nanoseconds.
fn now_ns() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits i64")
}

/// A fresh database for one store-read test, its name timestamped
/// (`system.query_log` outlives a database).
async fn store_db(label: &str) -> (ChClient, String, ChClient) {
    let db = pulsus_testkit::test_db(&format!("pulsus_traces_tags_store_it_{label}_{}", now_ns()));
    let admin = ChClient::new(test_config()).await.expect("connect");
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&admin, &test_ctx(&db)).await.expect("run_init");
    let client = store_client(&db).await;
    (admin, db, client)
}

/// A client whose default database is `db`.
async fn store_client(db: &str) -> ChClient {
    let mut cfg = test_config();
    cfg.database = db.to_string();
    ChClient::new(cfg).await.expect("connect data client")
}

/// `count` spans of service `s1` named `name`, each with `http.route`
/// taken from `route` (an SQL expression over `number`), starting from
/// `from_ns` and spread across `spread_ns`.
#[allow(clippy::too_many_arguments)]
async fn seed_store_spans(
    client: &ChClient,
    db: &str,
    tag: &str,
    count: u64,
    from_ns: i64,
    spread_ns: i64,
    name: &str,
    route: &str,
) {
    exec(
        client,
        &format!(
            "INSERT INTO {db}.spans (trace_id, span_id, start_ns, duration_ns, service, name, \
             kind, attrs, end_ns, service_type) \
             SELECT sipHash128(number, '{tag}'), reinterpretAsFixedString(cityHash64(number, '{tag}')), \
             {from_ns} + intDiv(toInt64(number) * {spread_ns}, {count}), 1000, 's1', '{name}', 2, \
             CAST(concat('{{\"http%2Eroute\":\"', {route}, '\"}}'), 'JSON'), \
             toUInt64({from_ns} + intDiv(toInt64(number) * {spread_ns}, {count}) + 1000), 'string' \
             FROM numbers({count})"
        ),
    )
    .await;
}

fn store_config() -> TraceReadConfig {
    TraceReadConfig {
        scan_budget_rows: 50_000_000,
        ..tight_budget_config()
    }
}

/// Two conditions, so the values read is the span read whose cut these cases
/// pin and not the bucket catalogue a lone service equality answers from
/// (issue #601 part 4b); every seeded span is a server span.
fn store_request(start_ns: i64, end_ns: i64) -> pulsus_read::TagValuesRequest<'static> {
    pulsus_read::TagValuesRequest {
        q: Some(r#"{resource.service.name="s1" && kind=server}"#),
        start_ns,
        end_ns,
        floor_ns: i64::MIN,
    }
}

/// R10: the read tests the newest whole buckets holding the window's
/// newest `R` spans, across every part: the newest 100,000 spans hold every
/// value it lists.
#[tokio::test]
async fn a_stopped_read_is_the_newest_one() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
        return;
    }
    const MIN: i64 = 60_000_000_000;
    let (admin, db, client) = store_db("newest").await;
    let now = now_ns();
    seed_store_spans(
        &client,
        &db,
        "old",
        100_000,
        now - 120 * MIN,
        MIN,
        "op.old",
        "'/old'",
    )
    .await;
    seed_store_spans(
        &client,
        &db,
        "new",
        100_000,
        now - 2 * MIN,
        MIN,
        "op.new",
        "'/new'",
    )
    .await;
    let req = store_request(now - 180 * MIN, now);
    for (rows, routes, names) in [
        (10_000u64, vec!["/new"], vec!["op.new"]),
        (1_000_000, vec!["/new", "/old"], vec!["op.new", "op.old"]),
    ] {
        let engine = TraceEngine::new(store_client(&db).await, store_config(), empty_tenant())
            .with_tag_read_rows(rows);
        let values = engine
            .list_tag_values("http.route", Some("span"), req)
            .await
            .expect("the values read answers");
        assert_eq!(
            values
                .values
                .iter()
                .map(|v| v.val.as_str())
                .collect::<Vec<_>>(),
            routes,
            "values at a ceiling of {rows}"
        );
        assert!(!values.truncated, "a stopped read is not flagged");
        let names_read = engine
            .list_span_name_values(req)
            .await
            .expect("the names read answers");
        assert_eq!(
            names_read
                .values
                .iter()
                .map(|v| v.val.as_str())
                .collect::<Vec<_>>(),
            names,
            "names at a ceiling of {rows}"
        );
        assert!(!names_read.truncated, "a stopped read is not flagged");
    }
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;

    // The same across twelve parts, merges stopped: eleven parts of old
    // spans an hour apart, then one part of new ones.
    let (admin, db, client) = store_db("parts").await;
    exec(&admin, &format!("SYSTEM STOP MERGES {db}.spans")).await;
    let now = now_ns();
    for i in 0..11i64 {
        seed_store_spans(
            &client,
            &db,
            &format!("old{i}"),
            10_000,
            now - (13 - i) * 60 * MIN,
            MIN,
            "op.old",
            "'/old'",
        )
        .await;
    }
    seed_store_spans(
        &client,
        &db,
        "new",
        100_000,
        now - 2 * MIN,
        MIN,
        "op.new",
        "'/new'",
    )
    .await;
    let engine = TraceEngine::new(store_client(&db).await, store_config(), empty_tenant())
        .with_tag_read_rows(10_000);
    let req = store_request(now - 14 * 60 * MIN, now);
    let values = engine
        .list_tag_values("http.route", Some("span"), req)
        .await
        .expect("the values read answers");
    assert_eq!(
        values
            .values
            .iter()
            .map(|v| v.val.as_str())
            .collect::<Vec<_>>(),
        ["/new"],
        "twelve parts"
    );
    let names_read = engine
        .list_span_name_values(req)
        .await
        .expect("the names read answers");
    assert_eq!(
        names_read
            .values
            .iter()
            .map(|v| v.val.as_str())
            .collect::<Vec<_>>(),
        ["op.new"],
        "twelve parts"
    );
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// R11: the cut reads the newest buckets only. Three buckets ten minutes
/// apart hold 50,000 spans each; at a ceiling of 10,000 the read lists
/// the newest bucket's route and reads well below all three.
#[tokio::test]
async fn the_cut_reads_the_newest_buckets() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
        return;
    }
    const MIN: i64 = 60_000_000_000;
    const BUCKET: i64 = 300_000_000_000;
    let (admin, db, client) = store_db("buckets").await;
    let now = now_ns();
    let b0 = (now - 6 * MIN).div_euclid(BUCKET) * BUCKET;
    for (i, route) in ["'/b0'", "'/b1'", "'/b2'"].into_iter().enumerate() {
        seed_store_spans(
            &client,
            &db,
            &format!("b{i}"),
            50_000,
            b0 - i as i64 * 10 * MIN,
            MIN,
            "op",
            route,
        )
        .await;
    }
    let prefix = pulsus_testkit::test_ident(&format!("t598p2a_cut_{}", now_ns()));
    let engine = TraceEngine::new(store_client(&db).await, store_config(), empty_tenant())
        .with_tag_read_rows(10_000)
        .with_statement_prefix(&prefix);
    let values = engine
        .list_tag_values(
            "http.route",
            Some("span"),
            store_request(now - 3 * 60 * MIN, now),
        )
        .await
        .expect("the values read answers");
    assert_eq!(
        values
            .values
            .iter()
            .map(|v| v.val.as_str())
            .collect::<Vec<_>>(),
        ["/b0"]
    );
    assert!(!values.truncated, "a stopped read is not flagged");
    exec(&admin, "SYSTEM FLUSH LOGS").await;
    let read = read_rows_by_id(&admin, &format!("{prefix}-1")).await;
    assert!(
        read < 150_000,
        "the cut read below all three buckets: {read} rows read"
    );
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// The empty tenant (issue #738): every fixture here is pushed with no
/// `X-Scope-OrgID`.
#[allow(dead_code)]
fn empty_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("the empty tenant")
}

/// [`empty_tenant`]'s term, for a statement built outside an engine.
#[allow(dead_code)]
fn empty_term() -> &'static pulsus_read::traces::tenant_scope::TenantTerm {
    static TERM: std::sync::LazyLock<pulsus_read::traces::tenant_scope::TenantTerm> =
        std::sync::LazyLock::new(|| {
            pulsus_read::traces::tenant_scope::TenantTerm::of(&empty_tenant())
        });
    &TERM
}
