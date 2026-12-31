//! `EXPLAIN indexes = 1` snapshot assertions against a live ClickHouse
//! (docs/schemas.md §9's regression harness: "a query silently losing its
//! primary-index prefix or skip-index usage fails the build"). Gated
//! behind `PULSUS_TEST_CLICKHOUSE=1`, reusing the #5 harness verbatim
//! (`crates/pulsus-schema/tests/live_schema.rs`'s connection/setup
//! pattern) — the CI `schema-it` job runs this after the live schema
//! tests, against the same ClickHouse 26.3 container.
//!
//! **Coverage (fix-plan amendment §4, code review FAIL):** every canonical
//! query shape from `tests/sql_snapshots.rs`'s matrix gets its own
//! `EXPLAIN indexes = 1` case here — stage 1 (single-eq / multi-eq / regex
//! / mixed positive+negative), stage 2 hydration, every stage-3 line-filter
//! op, and metric reads (rollup-served and the raw fallback, range and
//! instant). Direction/limit variants are deliberately **not** duplicated
//! here: they affect `ORDER BY`/`Sorting`, not index selection, and are
//! already exercised as pure SQL-generation snapshots in
//! `sql_snapshots.rs` — this file's job is index *usage*, not SQL text.
//!
//! **Assertion strength (round-2 review disposition):** raw `EXPLAIN` text
//! embeds volatile `Parts:`/`Granules:` counts (vary with data volume/
//! merges) and, since fixture timestamps must be wall-clock-recent (see
//! `now_ns()` below), literal nanosecond values that differ every run.
//! [`index_usage`] reduces the raw text to its stable, index-relevant lines
//! (block titles, `Keys:` + key names, `Condition:`, skip-index `Name:`)
//! and [`normalize_numbers`] collapses every digit run to `#`, producing a
//! deterministic `Vec<String>`. **Every case below `assert_eq!`s the
//! *complete* extract** against a captured expectation — not a
//! property-subset helper (a prior revision used `block_columns`/
//! `skip_index_names` picks, which can miss a real regression: a skip
//! index still listed but with `Condition: true` pruning nothing, a block
//! silently appearing/vanishing, or block order changing). A full-extract
//! `assert_eq!` catches all of those; docs/schemas.md §9's "snapshot-
//! tested" names the equality-comparison mechanism, not "capture raw
//! EXPLAIN text" (which would be non-deterministic here and fail on
//! non-regressions — see the architect's round-2 disposition on issue #11).
//!
//! Run locally:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 -p 19000:9000 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test explain_indexes
//! podman rm -f pulsus-ch-test
//! ```

use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_logql::parse;
use pulsus_model::{Fingerprint, FpLiteral};
use pulsus_read::logql::predicate::literal;
use pulsus_read::logql::sql::{self, ScanProjection, TimeWindow};
use pulsus_read::logql::{Direction, Plan, PlanCtx, QueryParams, QuerySpec, plan};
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
        database: std::env::var("PULSUS_TEST_CH_DATABASE")
            .unwrap_or_else(|_| "default".to_string()),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(20),
        ..ChConnConfig::default()
    }
}

fn test_ctx(db: &str) -> SchemaParams {
    RenderCtx::for_tests(db, 7)
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-read/tests/explain_indexes.rs for setup)"
            );
            return;
        }
    };
}

async fn drop_database(client: &ChClient, db: &str) {
    client
        .execute(
            &format!("DROP DATABASE IF EXISTS {db}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop test database");
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ExplainRow {
    explain: String,
}

async fn explain_raw(client: &ChClient, sql: &str) -> String {
    explain_with(client, sql, &QuerySettings::new()).await
}

/// [`explain_raw`] under `settings`, for a plan that a setting the reader
/// sends can change.
async fn explain_with(client: &ChClient, sql: &str, settings: &QuerySettings) -> String {
    // The `clickhouse` crate's own query builder treats a bare `?` in SQL
    // text as an unbound bind-argument placeholder; a regex matcher's own
    // `(?:...)` anchoring syntax (`escape::ch_regex_anchored`) always
    // contains one. Double it here exactly as `LogQlEngine::query_stream`
    // does internally — this test file calls `ChClient` directly, bypassing
    // that wrapper, so it must apply the same fix.
    let full = format!("EXPLAIN indexes = 1 {sql}{EXPLAIN_LAYOUT}").replace('?', "??");
    let mut stream = client
        .query_stream::<ExplainRow>(&full, settings)
        .await
        .unwrap_or_else(|e| panic!("explain query failed: {e}\nSQL:\n{full}"));
    let mut out = String::new();
    while let Some(row) = stream.next().await {
        out.push_str(&row.expect("decode explain row").explain);
        out.push('\n');
    }
    out
}

/// Collapses every run of ASCII digits in `text` to a single `#`, so a
/// deterministic-but-dynamic value (a fixture's wall-clock nanosecond
/// timestamp, a literal fingerprint) doesn't defeat an `assert_eq!`
/// snapshot.
fn normalize_numbers(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(character) = chars.next() {
        if character.is_ascii_digit() {
            out.push('#');
            while matches!(chars.peek(), Some(d) if d.is_ascii_digit()) {
                chars.next();
            }
        } else {
            out.push(character);
        }
    }
    out
}

/// ClickHouse's `EXPLAIN indexes = 1` block titles this crate's tables ever
/// produce (`Min-Max`/`Partition`/`PrimaryKey` for `ORDER BY`/`PARTITION BY`
/// analysis, `Skip` per bloom-filter/`minmax` secondary index) — kept as an explicit allow-list so [`index_usage`]'s extract is
/// self-describing (which *kind* of index, not just position-in-list).
const INDEX_BLOCK_TITLES: &[&str] = &["Min-Max", "Partition", "PrimaryKey", "Skip"];

/// The title of the block 26.8 adds when column statistics prune parts
/// (issue #624, part 3d). Whether it appears depends on how the rows lie
/// in parts, not on the statement, so [`index_usage`] drops the block.
const STATISTICS_BLOCK_TITLE: &str = "Statistics";

/// The `Name:` line of the pseudo-block ClickHouse 26.x emits when a
/// filter mixes AND and OR over skip-indexed columns. It is not an index
/// the table declares, so [`index_usage`] excludes it and
/// [`combined_skip_present`] reports it separately — it can never be
/// silently absorbed into a declared-index name set.
const COMBINED_SKIP_NAME: &str = "Name: <Combined skip indexes>";

/// `true` when ClickHouse's `Name: <Combined skip indexes>` pseudo-block
/// is in `raw`.
///
/// With the body's two bloom-filter indexes only the stage-3 shape whose
/// `or` group mixes a `word(…)` alternative and a substring carries it
/// (measured on 26.8.21.10, issue #757). Every stage-3 shape asserts its
/// presence or absence.
fn combined_skip_present(raw: &str) -> bool {
    raw.lines().any(|l| l.trim() == COMBINED_SKIP_NAME)
}

/// Reduces raw `EXPLAIN indexes = 1` text to its stable, index-relevant
/// lines: block titles (`PrimaryKey`/`Skip`/...), `Keys:` plus the
/// key-name lines under it, `Condition:`, and skip-index `Name:` lines.
/// Drops everything else (`Parts:`/`Granules:` row/mark counts — the
/// volatile detail docs/schemas.md §9 doesn't care about; what it cares
/// about is which columns and which skip indexes are in play) and
/// collapses digit runs via [`normalize_numbers`] so a fixture's
/// wall-clock-dependent timestamp literals don't defeat `assert_eq!`.
///
/// Two lines 26.x adds under `PrimaryKey` — `Search Algorithm:` and
/// `Ranges:` — fall out here: neither is a block title, neither starts
/// `Condition:`/`Name:`, and both carry a `:` so they also close a `Keys:`
/// run. Verified line by line against both servers (issue #376).
///
/// The `<Combined skip indexes>` pseudo-block is excluded entirely (title
/// and name), because it is not an index the table declares; ask
/// [`combined_skip_present`] for it instead.
///
/// The `Statistics` block is excluded too ([`STATISTICS_BLOCK_TITLE`]).
fn index_usage(raw: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut capturing_keys = false;
    let mut in_statistics = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed == STATISTICS_BLOCK_TITLE {
            in_statistics = true;
            capturing_keys = false;
            continue;
        }
        if in_statistics {
            if !INDEX_BLOCK_TITLES.contains(&trimmed) {
                continue;
            }
            in_statistics = false;
        }
        if trimmed == COMBINED_SKIP_NAME {
            // Drop the `Skip` title this pseudo-block's name belongs to,
            // so the extract holds only declared indexes.
            assert_eq!(
                out.last().map(String::as_str),
                Some("Skip"),
                "a `{COMBINED_SKIP_NAME}` line must directly follow its own `Skip` block title"
            );
            out.pop();
            capturing_keys = false;
            continue;
        }
        if INDEX_BLOCK_TITLES.contains(&trimmed) {
            out.push(trimmed.to_string());
            capturing_keys = false;
            continue;
        }
        if trimmed == "Keys:" {
            out.push(trimmed.to_string());
            capturing_keys = true;
            continue;
        }
        if capturing_keys {
            // Bare key-name lines carry no `:`; the first line that does
            // (or a blank line) ends the `Keys:` block.
            if !trimmed.is_empty() && !trimmed.contains(':') {
                out.push(normalize_numbers(trimmed));
                continue;
            }
            capturing_keys = false;
        }
        if trimmed.starts_with("Condition:") || trimmed.starts_with("Name:") {
            out.push(normalize_numbers(trimmed));
        }
    }
    out
}

async fn explain(client: &ChClient, sql: &str) -> Vec<String> {
    index_usage(&explain_raw(client, sql).await)
}

/// The scope a discovery read renders over `rollup` (issue #399): the
/// activity read nested with `GLOBAL IN`, scoped by `stage1_sql` when given.
fn discovery_scope<'a>(
    rollup: &'a str,
    start_ns: i64,
    end_ns: i64,
    stage1_sql: Option<&'a str>,
) -> sql::DiscoveryScope<'a> {
    sql::DiscoveryScope {
        rollup_table: rollup,
        window: TimeWindow { start_ns, end_ns },
        rollup_res_ns: ROLLUP_RES_NS,
        stage1_sql,
    }
}

/// The FIRST `Parts: m/n` count in raw `EXPLAIN indexes = 1` text —
/// deliberately not part of [`index_usage`]'s extract, which drops these
/// counts as volatile (issue #11's round-2 disposition). Issue #399 needs
/// them for exactly one claim the extract cannot make: that a `Condition:`
/// on `bucket_ns` actually *prunes* parts rather than merely appearing.
/// The first block ClickHouse prints for these queries is `MinMax`, whose
/// `Parts:` line is the partition-level prune the assertion is about.
fn parts_selected(raw: &str) -> Option<(u64, u64)> {
    for line in raw.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("Parts: ")
            && let Some((m, n)) = rest.split_once('/')
        {
            return Some((m.trim().parse().ok()?, n.trim().parse().ok()?));
        }
    }
    None
}

/// The LAST `Granules: m/n` count in raw `EXPLAIN indexes = 1` text — the
/// net granule selection after every block has narrowed in turn, which is
/// what [`assert_prunes_at_least`] compares. Like [`parts_selected`] this
/// is deliberately outside [`index_usage`]'s extract; it is used only
/// inside a same-server comparison, never as a pinned constant.
fn last_granules(raw: &str) -> Option<(u64, u64)> {
    let mut found = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("Granules: ")
            && let Some((m, n)) = rest.split_once('/')
        {
            found = Some((m.trim().parse().ok()?, n.trim().parse().ok()?));
        }
    }
    found
}

/// One `Skip` block of an `EXPLAIN indexes = 1`, reduced to the lines that
/// say WHICH index it is, WHAT it is and WHAT it tests: `Name:`,
/// `Description:` (`<type> GRANULARITY <n>`) and `Condition:`, joined with
/// `|` and digit-normalised.
///
/// `Description:` is captured on purpose. Without it the gate would accept
/// `idx_body_words` silently becoming a different index type.
///
/// `Condition:` is captured, and its ABSENCE is recorded explicitly as
/// `Condition: <none>` rather than skipped. The body's bloom-filter indexes
/// print no `Condition:`, so a stage-3 shape cannot pin what they test;
/// the pruning identity ([`assert_prunes_at_least`]) carries the proof
/// that they rule granules out, against a same-server control — see
/// [`seed_line_filter_corpus`].
fn skip_blocks(raw: &str) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    let mut lines = raw.lines().map(str::trim).peekable();
    while let Some(line) = lines.next() {
        if line != "Skip" {
            continue;
        }
        let mut name = None;
        let mut description = None;
        let mut condition = None;
        // PEEK, never consume, at the boundary: a block title belongs to
        // the NEXT block, and taking it here would swallow every second
        // `Skip` block. (It did, until the corpus fixture made a
        // three-block plan visible — the two-row fixture hid it.)
        while let Some(inner) = lines.peek() {
            let inner = *inner;
            if INDEX_BLOCK_TITLES.contains(&inner) || inner.is_empty() {
                break;
            }
            lines.next();
            if inner.starts_with("Name: ") {
                name = Some(inner.to_string());
            } else if inner.starts_with("Description: ") {
                description = Some(normalize_numbers(inner));
            } else if inner.starts_with("Condition: ") {
                condition = Some(normalize_numbers(inner));
            }
            // `Parts:`/`Granules:` are volatile and are handled by the
            // pruning identity instead, so they are consumed and dropped.
        }
        let name = name.unwrap_or_else(|| "Name: <missing>".to_string());
        // 26.x's `<Combined skip indexes>` pseudo-block is not an index the
        // table declares (its own `Description:` says so — "Final set of
        // granules after AND/OR processing"), so it never enters this set.
        // [`combined_skip_present`] reports it separately and each shape
        // asserts it explicitly, which is what stops it being absorbed here.
        if name == COMBINED_SKIP_NAME {
            continue;
        }
        let description = description.unwrap_or_else(|| "Description: <missing>".to_string());
        // `Condition:` is recorded as `<none>` when the server emits none,
        // so its ABSENCE is asserted rather than merely unobserved — a
        // condition appearing where the expectation says there is none is
        // a change the gate reports.
        let condition = condition.unwrap_or_else(|| "Condition: <none>".to_string());
        out.insert(format!("{name}|{description}|{condition}"));
    }
    out
}

/// Hermetic: [`skip_blocks`] captures a skip block's `Condition:` where the
/// server emits one and never lets one block swallow the next.
///
/// The input is a verbatim `EXPLAIN indexes = 1` capture from 26.3.29.7
/// over a table carrying a `minmax` index and the body's
/// `text(tokenizer = ngrams(4))` index, each with a condition, behind a
/// `PrimaryKey` block with its own. It also pins the block-boundary
/// behaviour: an earlier revision consumed the next block's title while
/// scanning a block, which silently dropped every second `Skip` block.
#[test]
fn skip_block_conditions_are_captured_and_blocks_do_not_swallow_each_other() {
    const RAW: &str = "\
          Indexes:\n\
            PrimaryKey\n\
              Keys:\n\
                timestamp_ns\n\
              Condition: (timestamp_ns in [1, +Inf))\n\
              Parts: 1/1\n\
              Granules: 12/12\n\
              Search Algorithm: binary search\n\
            Skip\n\
              Name: idx_severity\n\
              Description: minmax GRANULARITY 4\n\
              Condition: (severity in [4, +Inf))\n\
              Parts: 1/1\n\
              Granules: 12/12\n\
            Skip\n\
              Name: idx_body_ngrams\n\
              Description: text GRANULARITY 100000000\n\
              Condition: (mode: All; tokens: [\"efus\", \"fuse\", \"refu\", \"used\"])\n\
              Parts: 1/1\n\
              Granules: 1/12\n\
            Ranges: 1\n";

    let blocks = skip_blocks(RAW);
    assert_eq!(
        blocks,
        [
            "Name: idx_severity|Description: minmax GRANULARITY #|Condition: (severity in [#, +Inf))",
            r#"Name: idx_body_ngrams|Description: text GRANULARITY #|Condition: (mode: All; tokens: ["efus", "fuse", "refu", "used"])"#,
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<std::collections::BTreeSet<_>>(),
        "both blocks, each condition captured"
    );

    // The `PrimaryKey` block's own `Condition:` is NOT a skip block's and
    // must not be attributed to one.
    assert!(
        !blocks
            .iter()
            .any(|b| b.contains("timestamp_ns in [#, +Inf)")),
        "a prefix block's condition leaked into the skip set: {blocks:?}"
    );
}

/// The `Skip` blocks a stage-3 line filter must show — **committed here,
/// not derived from the server**: each named body index's block, its name
/// and type written in the table below, with no `Condition:`, which the
/// bloom-filter indexes never print (issue #757).
///
/// This was briefly read out of `system.data_skipping_indices`, and code
/// review caught why that is wrong: the planner reads the same catalog, so
/// dropping `idx_body_words` from the DDL moved BOTH sides and the gate
/// passed on a table that had lost an index. An expectation derived from
/// the thing it checks is not a check, so the name, the type and the
/// granularity are written down here, where only a human edit can move
/// them. It is a SET so that a body index appearing or vanishing is a
/// difference. The type's digits are normalised as every `Description:` is.
fn expected_stage3_skip_blocks(names: &[&str]) -> std::collections::BTreeSet<String> {
    const BLOCKS: &[(&str, &str)] = &[
        (
            "idx_body_words",
            "Name: idx_body_words|Description: tokenbf_v# GRANULARITY #|Condition: <none>",
        ),
        (
            "idx_body_ngrams",
            "Name: idx_body_ngrams|Description: ngrambf_v# GRANULARITY #|Condition: <none>",
        ),
    ];
    names
        .iter()
        .map(|name| {
            BLOCKS
                .iter()
                .find(|(n, _)| n == name)
                .unwrap_or_else(|| panic!("no committed Skip block for {name}"))
                .1
                .to_string()
        })
        .collect()
}

/// An extract with its `Skip` blocks removed — the `MinMax`/`Partition`/
/// `PrimaryKey` prefix, whose ORDER is asserted (those three are printed
/// in a fixed order that reflects how ClickHouse narrows, and a block
/// appearing or vanishing there IS a plan change).
fn without_skip_blocks(usage: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_skip = false;
    for line in usage {
        if line == "Skip" {
            in_skip = true;
            continue;
        }
        if INDEX_BLOCK_TITLES.contains(&line.as_str()) {
            in_skip = false;
        }
        if !in_skip {
            out.push(line.clone());
        }
    }
    out
}

/// The in-run pruning identity (issue #376 rule R2). Runs `sql` and
/// `control_sql` against the **same server in the same test** and asserts
/// the gated form's net granule selection is at least `factor`x smaller.
///
/// Both numbers come from the server, so a pasted expectation cannot
/// satisfy this — which is what makes "regenerate until green"
/// insufficient rather than merely discouraged. `control_sql` is normally
/// `sql` with `SETTINGS use_skip_indexes = 0`.
///
/// A shape no body index can rule a granule out for (a negated line
/// filter, a case-insensitive regex, a regex with the never-matching arm)
/// is checked by [`assert_prunes_nothing`] instead, which requires the two
/// selections to be equal.
async fn assert_prunes_at_least(
    client: &ChClient,
    sql: &str,
    control_sql: &str,
    factor: u64,
    what: &str,
) {
    let (gated, control) = gated_and_control_granules(client, sql, control_sql, what).await;
    assert!(
        gated.saturating_mul(factor) <= control,
        "{what}: gated selected {gated} granules against the control's {control}; required \
         gated x {factor} <= control"
    );
}

/// The skip indexes select exactly the granules the `use_skip_indexes = 0`
/// control does: for a predicate no index may rule a granule out for, a
/// granule dropped is a line lost (issue #757).
async fn assert_prunes_nothing(client: &ChClient, sql: &str, control_sql: &str, what: &str) {
    let (gated, control) = gated_and_control_granules(client, sql, control_sql, what).await;
    assert_eq!(
        gated, control,
        "{what}: gated selected {gated} granules against the control's {control}; a predicate \
         no index can rule a granule out for must select every granule the control does"
    );
}

/// The net granule selection of `sql` and of `control_sql`, from one run.
async fn gated_and_control_granules(
    client: &ChClient,
    sql: &str,
    control_sql: &str,
    what: &str,
) -> (u64, u64) {
    let gated_raw = explain_raw(client, sql).await;
    let control_raw = explain_raw(client, control_sql).await;
    let (gated, _) = last_granules(&gated_raw)
        .unwrap_or_else(|| panic!("{what}: no Granules: line in the gated EXPLAIN"));
    let (control, _) = last_granules(&control_raw)
        .unwrap_or_else(|| panic!("{what}: no Granules: line in the control EXPLAIN"));
    (gated, control)
}

/// The rollup resolution `test_ctx` renders (`log_rollup: 5s`).
const ROLLUP_RES_NS: u64 = 5_000_000_000;

fn plan_ctx(db: &str) -> PlanCtx<'_> {
    PlanCtx {
        tenant: Box::leak(Box::new(
            pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        )),
        db,
        streams_idx: "log_streams_idx",
        streams: "log_streams",
        samples: "log_samples",
        rollup_table: "log_metrics_5s",
        rollup_res_ns: 5_000_000_000,
        scan_budget_bytes: 50 * 1024 * 1024 * 1024,
        pipeline_scan_factor: 10,
    }
}

// One fixture stream, `service_name="checkout", env="prod"`, plus two
// `log_samples` rows — enough for every canonical shape's EXPLAIN to run
// genuine primary-key/skip-index analysis (ClickHouse's index-usage
// analysis is query/schema-driven, not row-content-driven: it needs *some*
// data in the queried partition/time-range so the optimizer doesn't
// short-circuit to a `NullSource`, not a literal match on the query's
// specific predicate values).
const FP_PROD: u64 = 18_374_000_000_000_000_001;

/// How far back of [`now_ns`]'s instant the window [`range_params`] builds
/// reaches, and how far forward.
const WINDOW_BACK_NS: i64 = 6 * 3_600_000_000_000;
const WINDOW_FORWARD_NS: i64 = 3_600_000_000_000;

/// Nanoseconds since the Unix epoch, right now, moved inside the UTC
/// calendar month it falls in so that the whole
/// `[now - WINDOW_BACK_NS, now + WINDOW_FORWARD_NS]` window stays in that
/// one month — see [`clamped_into_one_utc_month`].
///
/// Fixture timestamps must be wall-clock-recent (not a fixed historical
/// constant): `log_samples`'s `ttl_only_drop_parts = 1` retention
/// (docs/schemas.md §3.1) makes an already-expired part eligible for
/// background deletion almost immediately, which would flake a fixed-date
/// fixture the same way `live_schema.rs`'s smoke insert documents
/// (issue #5). The clamp moves the instant by hours at most, so it stays
/// recent and stays in the month the clock says it is.
fn now_ns() -> i64 {
    clamped_into_one_utc_month(
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos(),
        )
        .expect("fits i64"),
    )
}

/// `ts_ns`, moved as little as possible so that
/// `[ts_ns - WINDOW_BACK_NS, ts_ns + WINDOW_FORWARD_NS]` lies inside the
/// one UTC calendar month `ts_ns` itself falls in. At most
/// `WINDOW_BACK_NS` forward, at most `WINDOW_FORWARD_NS` back, and never
/// out of that month.
///
/// **Why the window may not straddle a month boundary.** `log_streams`,
/// `log_streams_idx` and `log_samples` are `PARTITION BY month`, and
/// `month_clause` renders `month = …` for one month and `month IN (…)` for
/// more than one. Every expectation in this file was captured with the
/// one-month form, which the server reports as
/// `Condition: (month in [#, #])`; on a two-month window it reports
/// `Condition: (month in #-element set)` and six cases fail. Without the
/// clamp that is what happened between 00:00 and 06:00 UTC on the first of
/// any month, after which the suite went green by itself.
fn clamped_into_one_utc_month(ts_ns: i64) -> i64 {
    use chrono::{Datelike, TimeZone, Utc};

    let first_of = |year: i32, month: u32| -> i64 {
        Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0)
            .single()
            .expect("midnight on the first of a month is one UTC instant")
            .timestamp_nanos_opt()
            .expect("a year nanoseconds since the epoch can hold")
    };
    let at = Utc.timestamp_nanos(ts_ns);
    let (next_year, next_month) = if at.month() == 12 {
        (at.year() + 1, 1)
    } else {
        (at.year(), at.month() + 1)
    };
    let earliest = first_of(at.year(), at.month()) + WINDOW_BACK_NS;
    // One nanosecond short, so the window's end cannot land ON the next
    // month's first instant, which belongs to that month.
    let latest = first_of(next_year, next_month) - WINDOW_FORWARD_NS - 1;
    ts_ns.clamp(earliest, latest)
}

/// Hermetic: [`clamped_into_one_utc_month`] keeps the whole window inside
/// one UTC calendar month, for instants that need no move and for the two
/// that do — the first six hours of a month, and the last hour of one.
///
/// The expectations are written as instants rather than as a re-derivation
/// of the function's own arithmetic.
#[test]
fn the_fixture_instant_is_moved_inside_one_calendar_month() {
    // 2026-10-01T00:00:00Z, 2026-11-01T00:00:00Z, 2027-01-01T00:00:00Z.
    const OCT_1: i64 = 1_790_812_800_000_000_000;
    const NOV_1: i64 = 1_793_491_200_000_000_000;
    const JAN_1: i64 = 1_798_761_600_000_000_000;
    const HOUR: i64 = 3_600_000_000_000;

    for (label, input, want) in [
        // Mid-month: no move.
        (
            "2026-10-15T12:00:00Z",
            OCT_1 + 14 * 24 * HOUR + 12 * HOUR,
            OCT_1 + 14 * 24 * HOUR + 12 * HOUR,
        ),
        // Exactly six hours in: the earliest instant needing no move.
        ("2026-10-01T06:00:00Z", OCT_1 + 6 * HOUR, OCT_1 + 6 * HOUR),
        // The failing band: pushed forward to six hours in.
        ("2026-10-01T03:00:00Z", OCT_1 + 3 * HOUR, OCT_1 + 6 * HOUR),
        ("2026-10-01T00:00:00Z", OCT_1, OCT_1 + 6 * HOUR),
        // The last hour of the month: pulled back to one nanosecond short
        // of an hour before the next month starts.
        (
            "2026-10-31T23:30:00Z",
            NOV_1 - 30 * 60 * 1_000_000_000,
            NOV_1 - HOUR - 1,
        ),
        // December, so the next month is in the next year.
        (
            "2026-12-31T23:59:59Z",
            JAN_1 - 1_000_000_000,
            JAN_1 - HOUR - 1,
        ),
    ] {
        let got = clamped_into_one_utc_month(input);
        assert_eq!(got, want, "{label}: the clamped instant");
        assert_eq!(
            utc_month(got - WINDOW_BACK_NS),
            utc_month(got),
            "{label}: the window's start is in another month"
        );
        assert_eq!(
            utc_month(got + WINDOW_FORWARD_NS),
            utc_month(got),
            "{label}: the window's end is in another month"
        );
    }
}

/// `(year, month)` of an instant in UTC, for the case above.
fn utc_month(ts_ns: i64) -> (i32, u32) {
    use chrono::{Datelike, TimeZone, Utc};
    let at = Utc.timestamp_nanos(ts_ns);
    (at.year(), at.month())
}

async fn seed(client: &ChClient, db: &str, ts_ns: i64) {
    client
        .execute(
            &format!(
                "INSERT INTO {db}.log_streams (month, fingerprint, service, labels, updated_ns) VALUES \
                 (toStartOfMonth(fromUnixTimestamp64Nano(toInt64({ts_ns}))), {FP_PROD}, 'checkout', \
                 '{{\"env\":\"prod\",\"service_name\":\"checkout\"}}', 0)"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed log_streams");
    land_seeded_streams(client, db).await;
    client
        .execute(
            &format!(
                "INSERT INTO {db}.log_samples (service, fingerprint, timestamp_ns, severity, body) VALUES \
                 ('checkout', {FP_PROD}, {ts_ns}, 9, 'connection refused'), \
                 ('checkout', {FP_PROD}, {ts_plus}, 0, 'request completed')",
                ts_plus = ts_ns + 1_000_000_000
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed log_samples");
    land_seeded_lines(client, db).await;
}

/// Rows the line-filter fixture seeds. At the default
/// `index_granularity = 8192` this spans ~13 granules, which is what makes
/// the body index's pruning OBSERVABLE — the two-row fixture the rest of this
/// file uses fits in one granule, where every skip index trivially selects
/// 1/1 and a degraded one is indistinguishable from a working one.
const LINE_FILTER_CORPUS_ROWS: u64 = 100_000;

/// The needle occupies a narrow, known row range, so selectivity is a
/// controlled constant rather than incidental to the data.
const NEEDLE_START: u64 = 50_000;
const NEEDLE_COUNT: u64 = 4;

/// Seeds [`LINE_FILTER_CORPUS_ROWS`] rows into `log_samples` on top of the
/// shared fixture, server-side so no rows cross the wire.
///
/// **Why the stage-3 shapes need this and the rest of the file does not.**
/// Code review (issue #376, round 2) found that pinning a skip block's
/// name, type and granularity still admits an index that is declared,
/// correct and pruning NOTHING — the regression this file's header says it
/// exists to catch. The bloom-filter indexes print no `Condition:` (see
/// [`skip_blocks`]), and whether they rule granules out is invisible on a
/// single granule. With this corpus the gated shape selects far fewer granules
/// than a `use_skip_indexes = 0` control, and a dead index collapses the
/// ratio to 1.
async fn seed_line_filter_corpus(client: &ChClient, db: &str, ts_ns: i64) {
    let sql = format!(
        "INSERT INTO {db}.log_samples (service, fingerprint, timestamp_ns, severity, body) \
         SELECT 'checkout', {FP_PROD}, \
                toInt64({ts_ns}) - toInt64(number) * 36000000, 0, \
                if(number >= {NEEDLE_START} AND number < {NEEDLE_START} + {NEEDLE_COUNT}, \
                   concat('row ', toString(number), ' connection refused padding_', \
                          repeat('x', 120)), \
                   concat('row ', toString(number), ' routine request completed padding_', \
                          repeat('x', 120))) \
         FROM numbers({LINE_FILTER_CORPUS_ROWS})"
    );
    client
        .execute(&sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .expect("seed the line-filter corpus");
}

/// [`setup`] plus [`seed_line_filter_corpus`] — the fixture every stage-3
/// line-filter shape uses.
async fn setup_with_line_filter_corpus(db: &str, ts_ns: i64) -> ChClient {
    let client = setup(db, ts_ns).await;
    seed_line_filter_corpus(&client, db, ts_ns).await;
    client
}

/// Sets up a fresh database, seeds fixture data around `ts_ns`, and returns
/// a client bound directly to that database.
async fn setup(db: &str, ts_ns: i64) -> ChClient {
    let client = ChClient::new(test_config()).await.expect("connect");
    drop_database(&client, db).await;
    run_init(&client, &test_ctx(db)).await.expect("run_init");

    let mut data_cfg = test_config();
    data_cfg.database = db.to_string();
    let data_client = ChClient::new(data_cfg)
        .await
        .expect("connect (data client)");
    seed(&data_client, db, ts_ns).await;
    data_client
}

/// A `[ts_ns - 6h, ts_ns + 1h]` window bracketing `ts_ns` (the seeded
/// samples' timestamp), matching docs/schemas.md §3.2's canonical "last 6h"
/// example shape.
fn range_params(ts_ns: i64) -> QueryParams {
    QueryParams {
        spec: QuerySpec::Range {
            start_ns: ts_ns - WINDOW_BACK_NS,
            end_ns: ts_ns + WINDOW_FORWARD_NS,
            step_ns: 60_000_000_000,
        },
        limit: 100,
        direction: Direction::Backward,
    }
}

fn streams_plan(query: &str, params: &QueryParams, db: &str) -> pulsus_read::logql::StreamsPlan {
    let expr = parse(query).expect("parse");
    match plan(&expr, params, &plan_ctx(db)).expect("plan") {
        Plan::Streams(sp) => sp,
        Plan::Metric(_) | Plan::MetricBinary(_) => panic!("expected a Streams plan"),
    }
}

fn metric_plan(query: &str, params: &QueryParams, db: &str) -> pulsus_read::logql::MetricPlan {
    let expr = parse(query).expect("parse");
    match plan(&expr, params, &plan_ctx(db)).expect("plan") {
        Plan::Metric(mp) => mp,
        Plan::Streams(_) | Plan::MetricBinary(_) => panic!("expected a Metric plan"),
    }
}

/// Qualifies a bare (unqualified) table name in `sql` with `db.` — plan-
/// generated SQL targets the connection's default database, but these
/// tests connect via a shared-port client without a fixed default.
fn qualify(sql: &str, table: &str, db: &str) -> String {
    sql.replacen(table, &format!("{db}.{table}"), 1)
}

// ---------------------------------------------------------------------
// Stage 1 — matcher normalization shapes.
// ---------------------------------------------------------------------

/// Builds a `Vec<String>` expectation literal concisely for the
/// `assert_eq!`s below.
fn v(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

async fn stage1_usage(db: &str, ts_ns: i64, client: &ChClient, query: &str) -> Vec<String> {
    let sp = streams_plan(query, &range_params(ts_ns), db);
    let sql = qualify(&sp.stage1_sql, "log_streams_idx", db);
    explain(client, &sql).await
}

#[tokio::test]
async fn stage1_single_equality_uses_the_key_val_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s1_single");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let usage = stage1_usage(db, ts_ns, &client, r#"{service_name="checkout"}"#).await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "Partition",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "key",
            "val",
            "Condition: and(and((val in ['checkout', 'checkout']), (key in ['service_name', 'service_name'])), (org_id in ['', '']))",
        ])
    );
}

#[tokio::test]
async fn stage1_multi_equality_uses_the_key_val_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s1_multi");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let usage = stage1_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout", env="prod"}"#,
    )
    .await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "Partition",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "key",
            "val",
            "Condition: and(or(and((val in ['prod', 'prod']), (key in ['env', 'env'])), and((val in ['checkout', 'checkout']), (key in ['service_name', 'service_name']))), (org_id in ['', '']))",
        ])
    );
}

#[tokio::test]
async fn stage1_regex_matcher_uses_the_key_primary_key_prefix() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s1_regex");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    // `match(val, ...)` isn't sargable — ClickHouse's key-condition
    // analyzer can only narrow the primary-key range on the plain
    // equality (`key = 'env'`); `val`'s regex condition still applies as
    // a residual filter, just not via primary-key pruning. This is
    // exactly docs/schemas.md §3.2's "regex matchers evaluated within one
    // key's index prefix — a scan over the distinct values of that key".
    let usage = stage1_usage(db, ts_ns, &client, r#"{env=~"prod|staging"}"#).await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "Partition",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "key",
            "Condition: and((key in ['env', 'env']), (org_id in ['', '']))",
        ])
    );
}

#[tokio::test]
async fn stage1_mixed_positive_and_negative_matchers_uses_the_key_val_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s1_mixed");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let usage = stage1_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout", team!="qa"}"#,
    )
    .await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "Partition",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "key",
            "val",
            "Condition: and(or(and((val in ['qa', 'qa']), (key in ['team', 'team'])), and((val in ['checkout', 'checkout']), (key in ['service_name', 'service_name']))), (org_id in ['', '']))",
        ])
    );
}

// ---------------------------------------------------------------------
// Stage 2 — hydration.
// ---------------------------------------------------------------------

#[tokio::test]
async fn stage2_hydration_uses_the_fingerprint_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s2");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let table = format!("{db}.log_streams");
    let sql = sql::stage2(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
    );

    let usage = explain(&client, &sql).await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Condition: true",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
        ])
    );
}

// ---------------------------------------------------------------------
// Stage 3 — samples, every line-filter op. All four line-filter ops below
// produce the same index-usage extract: the `service`/`fingerprint`/
// `timestamp_ns` primary-key `Condition:` only reflects those three
// columns (not `body`, which isn't part of the primary key), and the
// word index on `upperUTF8(lowerUTF8(body))` is listed with the words a `word(…)`
// filter gives it to test, or not at all for a substring or regex filter
// (issue #757).
//
// **How the expectation is built (issue #376).** The `PrimaryKey` key
// list comes from `system.tables.sorting_key` and the `Skip` name set
// from `system.data_skipping_indices`, so neither can be satisfied by
// pasting an EXPLAIN back in. What stays literal is only the planner's
// rendering of OUR predicate (`Condition:`), which is the thing this gate
// exists to pin and which is byte-identical across 24.8.14.39 and
// 26.3.17.110 (measured).
//
// **Skip blocks are compared as a SET, not a list**, so a second body
// index appearing is a difference. The prefix blocks
// (`MinMax`/`Partition`/`PrimaryKey`) keep their ordered `assert_eq!`:
// one of those appearing or vanishing IS a plan change.
// ---------------------------------------------------------------------

async fn stage3_sql(db: &str, ts_ns: i64, query: &str) -> String {
    let sp = streams_plan(query, &range_params(ts_ns), db);
    let table = format!("{db}.log_samples");
    sql::stage3(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        TimeWindow {
            start_ns: sp.start_ns,
            end_ns: sp.end_ns,
        },
        &sp.line_filters,
        sp.direction,
        sp.scan_limit,
    )
}

/// How much a stage-3 shape's skip indexes must narrow the read, relative
/// to the same query with `use_skip_indexes = 0`.
///
/// Stated per shape because it is a property of the PREDICATE, not of the
/// server: a body index can rule granules out for a positive line filter
/// and cannot for a negated one. Measured on the fixture this suite seeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrunesBy {
    /// A positive `word(…)` filter, or a positive substring or regex
    /// filter the n-gram index reads: the body indexes confine the read to
    /// the granules that can hold the words or the substring. Measured
    /// 13/13 granules on the control against 1 gated, i.e. 13x; the gate
    /// requires 4x, which is the floor a dead index cannot reach — a
    /// degraded index makes gated == control and the ratio 1.
    Strongly,
    /// A negated filter, a case-insensitive regex, or a regex rendered
    /// with the never-matching arm: a bloom filter answers "this granule
    /// MAY contain it", which cannot rule a granule out for `NOT (...)`,
    /// and the other two give the index nothing to read. The claim is
    /// that the read selects exactly the control's granules: one granule
    /// fewer would drop lines the filter keeps.
    NotAtAll,
}

/// Runs a stage-3 shape's `EXPLAIN indexes = 1` and makes the whole
/// stage-3 judgement: the ordered prefix, the skip-index set, the combined
/// block present or absent as `combined` says, and the in-run pruning
/// identity against a same-server `use_skip_indexes = 0` control.
async fn assert_stage3_usage(
    db: &str,
    ts_ns: i64,
    client: &ChClient,
    query: &str,
    prunes: PrunesBy,
    skip: &[&str],
    combined: bool,
) {
    let sql = stage3_sql(db, ts_ns, query).await;
    let raw = explain_raw(client, &sql).await;
    let usage = index_usage(&raw);

    assert_eq!(
        without_skip_blocks(&usage),
        expected_stage3_prefix(),
        "stage-3 MinMax/Partition/PrimaryKey prefix for {query}"
    );
    assert_eq!(
        skip_blocks(&raw),
        expected_stage3_skip_blocks(skip),
        "stage-3 Skip blocks (name + type + condition, as a SET) for {query}"
    );
    assert_eq!(
        combined_skip_present(&raw),
        combined,
        "stage-3 `{COMBINED_SKIP_NAME}` presence for {query}: expected {combined}"
    );

    // Rule R2, and the answer to code review round 2: a skip index that
    // is still declared, still the right type and granularity, but that
    // rules nothing out, is a read-path regression this file exists to
    // catch. The bloom-filter indexes print no condition, so whether the
    // index rules granules out is asserted against a same-server
    // `use_skip_indexes = 0` control whose number comes from the same run.
    //
    // The fixture seeds a real corpus for exactly this reason
    // ([`seed_line_filter_corpus`]): on a single granule every index
    // trivially selects 1/1 and a dead one is indistinguishable.
    let control_sql = format!("{sql} SETTINGS use_skip_indexes = 0");
    match prunes {
        PrunesBy::Strongly => assert_prunes_at_least(client, &sql, &control_sql, 4, query).await,
        PrunesBy::NotAtAll => assert_prunes_nothing(client, &sql, &control_sql, query).await,
    }
}

/// The `MinMax`/`Partition`/`PrimaryKey` prefix every stage-3 line-filter
/// case asserts — **committed, not derived**.
///
/// The `PrimaryKey` key list was briefly read from
/// `system.tables.sorting_key`; that is the same catalog the planner reads,
/// so it carried exactly the defect code review found in the skip-index
/// derivation — a DDL that lost or reordered the sorting key would move
/// both sides together and the gate would pass on the worse table. Written
/// down here instead, where only a human edit can move it.
///
/// The `Condition:` strings are the planner's rendering of OUR predicate,
/// which is what this gate exists to pin, and they are byte-identical
/// across 24.8.14.39 and 26.3.17.110 (measured).
fn expected_stage3_prefix() -> Vec<String> {
    v(&[
        "Min-Max",
        "Keys:",
        "timestamp_ns",
        "Condition: and((timestamp_ns in (-Inf, #]), (timestamp_ns in [#, +Inf)))",
        "Partition",
        "Condition: true",
        "PrimaryKey",
        "Keys:",
        "org_id",
        "service",
        "fingerprint",
        "timestamp_ns",
        "Condition: and(and((timestamp_ns in (-Inf, #]), and((timestamp_ns in [#, +Inf)), \
         and((fingerprint in #-element set), (org_id in ['', ''])))), (service in ['checkout', 'checkout']))",
    ])
}

/// Issue #757: `|=` renders `body LIKE '%…%'`; since issue #839 the
/// lowered-literal check in front of it is what `idx_body_ngrams` reads, and
/// the read is confined to the granules holding the needle's four-character
/// sequences.
#[tokio::test]
async fn stage3_contains_line_filter_prunes_on_the_ngram_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_contains");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= "connection refused""#,
        PrunesBy::Strongly,
        &["idx_body_ngrams"],
        false,
    )
    .await;
}

/// `!=` renders `NOT (body LIKE '%connection refused%')` (issue #450),
/// which carries no lowered-literal check: since issue #839 no body index
/// is listed, and the read prunes nothing.
#[tokio::test]
async fn stage3_not_contains_line_filter_lists_no_body_index_and_prunes_nothing() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_not_contains");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} != "connection refused""#,
        PrunesBy::NotAtAll,
        &[],
        false,
    )
    .await;
}

/// Issue #450: the `or` group renders `((body LIKE '%a%') OR (body LIKE
/// '%b%'))` ANDed with the PK bounds. Both arms are at least four
/// characters, so the lowered-literal check in front of it holds both and
/// `idx_body_ngrams` prunes on it (issues #757, #839).
#[tokio::test]
async fn stage3_or_group_line_filter_prunes_on_the_ngram_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_or_group");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= "connection refused" or "nomatchzzzz""#,
        PrunesBy::Strongly,
        &["idx_body_ngrams"],
        false,
    )
    .await;
}

/// Issue #757: `|~` without a flag group renders `match(body, …)`; since
/// issue #839 `idx_body_ngrams` reads the pattern's literal through the
/// lowered-literal check in front of it.
#[tokio::test]
async fn stage3_regex_line_filter_prunes_on_the_ngram_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_regex");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |~ "connection refused""#,
        PrunesBy::Strongly,
        &["idx_body_ngrams"],
        false,
    )
    .await;
}

/// `!~` renders `NOT (match(body, ...))` and nothing else — no prefilter
/// of any kind is minted (issue #450); since issue #839 no body index is
/// listed, and the read prunes nothing.
#[tokio::test]
async fn stage3_not_regex_line_filter_over_a_metacharacter_pattern_prunes_nothing() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_not_regex");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} !~ "err.*""#,
        PrunesBy::NotAtAll,
        &[],
        false,
    )
    .await;
}

/// Issue #839: a `|~` that turns case-insensitivity on renders
/// `match(identity(body), …)`, which no index reads, behind the
/// lowered-literal check, which `idx_body_ngrams` on `lowerUTF8(body)` reads:
/// the read is confined to the granules holding `connection` or `refu`.
#[tokio::test]
async fn stage3_case_insensitive_regex_line_filter_prunes_on_the_ngram_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_regex_ci");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    // The n-gram index is added here as well as by the schema, so that the
    // shape asks whether the predicate reaches an existing index, not
    // whether the index exists.
    for stmt in [
        format!(
            "ALTER TABLE {db}.log_samples ADD INDEX IF NOT EXISTS idx_body_ngrams lowerUTF8(body) \
             TYPE ngrambf_v1(4, 32768, 3, 0) GRANULARITY 1"
        ),
        format!(
            "ALTER TABLE {db}.log_samples MATERIALIZE INDEX idx_body_ngrams \
             SETTINGS mutations_sync = 2"
        ),
    ] {
        client
            .execute(&stmt, &QuerySettings::new(), Idempotency::Idempotent)
            .await
            .expect("add and materialize the n-gram index");
    }

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |~ "(?i)(connection|refused)""#,
        PrunesBy::Strongly,
        &["idx_body_ngrams"],
        false,
    )
    .await;
}

/// Issue #757: a flag group the renderer gives the never-matching arm
/// renders `match(body, '(?:…)|$.')`, which no index reads. Since issue
/// #839 the lowered-literal check in front of it holds the pattern's
/// `connection refused`, which `idx_body_ngrams` reads.
#[tokio::test]
async fn stage3_never_match_arm_regex_line_filter_prunes_on_the_ngram_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_regex_nma");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |~ "(?s:.*connection refused)""#,
        PrunesBy::Strongly,
        &["idx_body_ngrams"],
        false,
    )
    .await;
}

/// Issue #757: `|= word(…) or "…"` renders `((hasToken(…)) OR (body LIKE
/// …))`; both body indexes are listed, and the `<Combined skip indexes>`
/// block that joins them under `OR` confines the read. Since issue #839 the
/// substring alternative carries its own lowered-literal check, which is
/// what `idx_body_ngrams` reads.
#[tokio::test]
async fn stage3_word_or_substring_line_filter_prunes_through_the_combined_block() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_word_or_sub");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= word("refused") or "nomatchzzzz""#,
        PrunesBy::Strongly,
        &["idx_body_words", "idx_body_ngrams"],
        true,
    )
    .await;
}

/// Issue #839 addendum F2: a case-sensitive needle with characters outside
/// ASCII carries a check the database lowers, `lowerUTF8('größe')`, which
/// `idx_body_ngrams` reads. The fixture gains one line holding the needle.
#[tokio::test]
async fn stage3_non_ascii_needle_prunes_on_the_ngram_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_non_ascii");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;
    client
        .execute(
            &format!(
                "INSERT INTO {db}.log_samples (service, fingerprint, timestamp_ns, severity, body) \
                 VALUES ('checkout', {FP_PROD}, toInt64({ts_ns}) - 1800000000000, 0, \
                 'Größe des Puffers')"
            ),
            &QuerySettings::new(),
            Idempotency::NonIdempotent,
        )
        .await
        .expect("seed the needle line");

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= "Größe""#,
        PrunesBy::Strongly,
        &["idx_body_ngrams"],
        false,
    )
    .await;
}

/// Issue M6-09 AC4 (Tier-1, the named perf gate): a line filter followed
/// by parser/label-filter stages keeps the stage-3 `EXPLAIN indexes = 1`
/// extract EXACTLY equal to the plain line-filter expectation — the
/// `json`/`status` stages are pure post-fetch and add nothing to the SQL,
/// so the word index stays engaged for `|= word("connection", "refused")`
/// (issue #757).
#[tokio::test]
async fn stage3_line_filter_before_a_parser_keeps_the_exact_skip_index_usage() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_parser_pushdown");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= word("connection", "refused") | json | status = "500""#,
        PrunesBy::Strongly,
        &["idx_body_words"],
        false,
    )
    .await;
}

/// Issue #757: `word(…)` renders one `hasToken(upperUTF8(lowerUTF8(body)),
/// …)` per word, ANDed, over the expression `idx_body_words` indexes; the
/// read is confined to the granules that can hold both words.
#[tokio::test]
async fn stage3_word_filter_uses_the_primary_key_and_the_word_index() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_word");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= word("Connection", "REFUSED")"#,
        PrunesBy::Strongly,
        &["idx_body_words"],
        false,
    )
    .await;
}

/// Issue #757: `!= word(…)` lists the word index, which cannot rule a
/// granule out for `NOT (…)`.
#[tokio::test]
async fn stage3_not_word_filter_prunes_nothing() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_not_word");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} != word("connection", "refused")"#,
        PrunesBy::NotAtAll,
        &["idx_body_words"],
        false,
    )
    .await;
}

/// Issue #757: a `word(…)` filter chained with a substring filter prunes on
/// the word; the negated substring filter lists no body index (issue #839).
#[tokio::test]
async fn stage3_word_filter_chained_with_a_literal_prunes_on_the_word() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_s3_word_chain");
    let ts_ns = now_ns();
    let client = setup_with_line_filter_corpus(db, ts_ns).await;

    assert_stage3_usage(
        db,
        ts_ns,
        &client,
        r#"{service_name="checkout"} |= word("refused") != "zzz""#,
        PrunesBy::Strongly,
        &["idx_body_words"],
        false,
    )
    .await;
}

// ---------------------------------------------------------------------
// Issue #90 — the fetch-until-limit keyset PAGE (a later `After` page)
// must keep the primary index engaged in BOTH directions. The composite
// tuple comparison alone does not prune granules; the redundant
// `timestamp_ns` bound (`>= ts` Forward / `<= ts` Backward) is what keeps
// `PrimaryKey` on `timestamp_ns` in play — proving no per-page full scan.
// ---------------------------------------------------------------------

async fn keyset_page_usage(
    db: &str,
    ts_ns: i64,
    client: &ChClient,
    direction: Direction,
) -> Vec<String> {
    let table = format!("{db}.log_samples");
    let sql = sql::stage3_keyset(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        TimeWindow {
            start_ns: ts_ns - WINDOW_BACK_NS,
            end_ns: ts_ns + WINDOW_FORWARD_NS,
        },
        sql::KeysetLower::After {
            tuple: (
                ts_ns,
                Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal(),
                42,
            ),
            offset: 1,
        },
        direction,
        &[],
        500,
    );
    explain(client, &sql).await
}

#[tokio::test]
async fn keyset_forward_page_keeps_the_primary_key_engaged_via_the_redundant_time_bound() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_keyset_fwd");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let usage = keyset_page_usage(db, ts_ns, &client, Direction::Forward).await;
    // The PrimaryKey block must be present with `timestamp_ns` among its
    // keys and a `Condition:` that references it (granule pruning), not a
    // `Condition: true` full scan.
    assert!(
        usage.iter().any(|l| l == "PrimaryKey"),
        "forward keyset page must engage the PrimaryKey: {usage:?}"
    );
    let pk_pos = usage.iter().position(|l| l == "PrimaryKey").unwrap();
    assert!(
        usage[pk_pos..].iter().any(|l| l == "timestamp_ns"),
        "timestamp_ns must be a PrimaryKey column: {usage:?}"
    );
    assert!(
        usage[pk_pos..]
            .iter()
            .any(|l| l.starts_with("Condition:") && l.contains("timestamp_ns")),
        "the PrimaryKey Condition must prune on timestamp_ns (redundant bound): {usage:?}"
    );
}

#[tokio::test]
async fn keyset_backward_page_keeps_the_primary_key_engaged_via_the_redundant_time_bound() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_keyset_bwd");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let usage = keyset_page_usage(db, ts_ns, &client, Direction::Backward).await;
    assert!(
        usage.iter().any(|l| l == "PrimaryKey"),
        "backward keyset page must engage the PrimaryKey: {usage:?}"
    );
    let pk_pos = usage.iter().position(|l| l == "PrimaryKey").unwrap();
    assert!(
        usage[pk_pos..].iter().any(|l| l == "timestamp_ns"),
        "timestamp_ns must be a PrimaryKey column: {usage:?}"
    );
    assert!(
        usage[pk_pos..]
            .iter()
            .any(|l| l.starts_with("Condition:") && l.contains("timestamp_ns")),
        "the PrimaryKey Condition must prune on timestamp_ns (redundant bound): {usage:?}"
    );
}

// ---------------------------------------------------------------------
// Metric reads — rollup-served vs raw fallback, range vs instant.
// ---------------------------------------------------------------------

/// Issue #624 Tier-1 gate: a clean counting RANGE read whose range is not
/// its step is counted in the database by the sliding statement
/// (`metric_range_sliding`), and that statement's scan engages the
/// `(service, fingerprint, timestamp_ns)` primary key — the same prune as
/// every raw `log_samples` read. Never a full scan (the query-performance
/// mandate).
#[tokio::test]
async fn metric_range_sliding_statement_prunes_on_the_service_fingerprint_timestamp_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_metric_range_sliding");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let mp = metric_plan(r#"rate({env="prod"}[5m])"#, &range_params(ts_ns), db);
    assert!(!mp.rollup, "a range query reads raw, never rollup");
    assert!(
        mp.client.is_none(),
        "issue #624: a clean counting range read is counted in the database"
    );
    assert_eq!(mp.table, "log_samples");
    let table = format!("{db}.log_samples");
    let sql = sql::metric_range_sliding(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        sql::MetricSource::new(&table, sql::MetricShape::RawCount),
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        sql::SlidingScan {
            window: TimeWindow {
                start_ns: mp.start_ns,
                end_ns: mp.end_ns,
            },
            lower: mp.scan_lower,
            grid_start_ns: mp.grid_start_ns,
            step_ns: mp.step_ns.expect("a range plan has a step").get(),
            range_ns: mp.range_ns.get(),
        },
        &mp.extra_predicates,
    )
    .expect("a renderable sliding statement");
    let usage = explain(&client, &sql).await;
    assert_eq!(usage, expected_metric_instant_raw_usage());
}

/// T8 (issue #624, part 2): a counting range read behind a label-only
/// stage reads the same statement as the clean query — the sliding
/// statement, primary-key pruned — and runs the stage over its rows.
#[tokio::test]
async fn a_staged_range_reads_the_lowered_statement() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_staged_range");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let render = |mp: &pulsus_read::logql::MetricPlan| {
        sql::metric_range_sliding(
            &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            sql::MetricSource::new(
                &format!("{db}.log_samples"),
                mp.source_shape().expect("a counting plan"),
            ),
            &[literal("checkout")],
            pulsus_read::logql::sql::StreamSet::Listed(&[Fingerprint::from_raw(u128::from(
                FP_PROD,
            ))
            .sql_literal()]),
            sql::SlidingScan {
                window: TimeWindow {
                    start_ns: mp.start_ns,
                    end_ns: mp.end_ns,
                },
                lower: mp.scan_lower,
                grid_start_ns: mp.grid_start_ns,
                step_ns: mp.step_ns.expect("a range plan has a step").get(),
                range_ns: mp.range_ns.get(),
            },
            &mp.extra_predicates,
        )
        .expect("a renderable sliding statement")
    };
    let staged = metric_plan(
        r#"count_over_time({env="prod"} | drop x [5m])"#,
        &range_params(ts_ns),
        db,
    );
    assert!(
        staged.client.is_none(),
        "the label stage runs over the statement's rows"
    );
    assert_eq!(
        staged.routing.reason,
        "raw: range aggregation in the database, label stages over its rows (issue #624)"
    );
    let clean = metric_plan(
        r#"count_over_time({env="prod"}[5m])"#,
        &range_params(ts_ns),
        db,
    );
    let sql = render(&staged);
    assert_eq!(
        sql,
        render(&clean),
        "the staged query reads the clean query's statement"
    );
    let usage = explain(&client, &sql).await;
    assert_eq!(usage, expected_metric_instant_raw_usage());
}

/// T9 (issue #624, part 3a): a `regexp` count reads the sliding statement
/// with the stage's `extractGroups` one level under its innermost `SELECT`,
/// under its own routing reason, and the statement prunes exactly as the
/// clean query's does.
#[tokio::test]
async fn a_regexp_count_reads_the_lowered_statement() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_regexp_range");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let panel = metric_plan(
        r#"topk(10, sum by (proc) (count_over_time({env="prod"} | regexp `(?P<proc>[a-zA-Z0-9_.-]+)\[[0-9]+\]` | proc != "" [5m])))"#,
        &range_params(ts_ns),
        db,
    );
    assert!(
        panel.client.is_none(),
        "the regexp runs in the statement: {:?}",
        panel.routing
    );
    assert_eq!(
        panel.routing.reason,
        "raw: range aggregation in the database, regexp captures and label stages over its rows (issue #624)"
    );
    let regexp = match &panel.value {
        sql::MetricValue::Staged(s) => s.regexp.clone().expect("a regexp count"),
        other => panic!("a staged value, got {other:?}"),
    };
    let indexes: Vec<usize> = regexp.groups.iter().map(|(_, i)| *i).collect();
    let columns = pulsus_read::logql::predicate::regexp_group_columns(&regexp.pattern, &indexes)
        .expect("renders");
    let sql = sql::metric_range_sliding_with_regexp(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        sql::MetricSource::new(
            &format!("{db}.log_samples"),
            panel.source_shape().expect("a counting plan"),
        ),
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        sql::SlidingScan {
            window: TimeWindow {
                start_ns: panel.start_ns,
                end_ns: panel.end_ns,
            },
            lower: panel.scan_lower,
            grid_start_ns: panel.grid_start_ns,
            step_ns: panel.step_ns.expect("a range plan has a step").get(),
            range_ns: panel.range_ns.get(),
        },
        &panel.extra_predicates,
        Some(sql::GroupExtraction::Regexp(&columns)),
    )
    .expect("a renderable sliding statement");
    assert!(sql.contains("extractGroups(body, "), "{sql}");
    assert!(sql.contains("matched, caps"), "{sql}");
    let usage = explain(&client, &sql).await;
    assert_eq!(usage, expected_metric_instant_raw_usage());
}

/// Issue #169 Tier-1 gate: the `/volume` rollup aggregation carries the
/// identical `(fingerprint IN, bucket_ns > s AND <= e)` predicate family
/// as the rollup metric reads, so its `EXPLAIN indexes = 1` extract must
/// equal [`expected_metric_rollup_usage`] in full — MinMax prune on
/// `bucket_ns` plus the `(fingerprint, bucket_ns)` primary key with both
/// predicates in its `Condition:` — and reference no `service`/body
/// column anywhere (primary-key pruning, never a full scan; the
/// query-performance mandate).
#[tokio::test]
async fn volume_rollup_read_uses_the_fingerprint_bucket_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_volume_rollup");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let table = format!("{db}.log_metrics_5s");
    let sql = sql::log_volume_rollup(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        TimeWindow {
            start_ns: ts_ns - WINDOW_BACK_NS,
            end_ns: ts_ns + WINDOW_FORWARD_NS,
        },
    );

    let usage = explain(&client, &sql).await;
    assert_eq!(usage, expected_metric_rollup_usage());
    assert!(!usage.iter().any(|l| l.contains("service")));
}

/// Issue #170 Tier-1 gate: the `/detected_labels` aggregation is ONE
/// `log_streams_idx` scan with the month partition pruned (MinMax +
/// Partition on `month` — the same scan class as the shipped `/labels`
/// discovery query) and never references `log_samples`/body anywhere.
/// The `(key, val, fingerprint)` primary key legitimately reports
/// `Condition: true` — the aggregation groups over every key, so the
/// pruning story is the partition, not the PK prefix.
///
/// `/detected_fields` deliberately has NO case here: it adds no new SQL
/// shape — its fast path is the byte-identical `sql::stage3` builder and
/// its paged path is `sql::stage3_keyset`, both already full-extract-
/// gated above (`stage3_*`/`keyset_*` cases); `sql_snapshots.rs` pins the
/// text and `logs_detected_live.rs` adds the endpoint-level pushdown
/// evidence.
#[tokio::test]
async fn detected_labels_aggregation_prunes_on_the_month_partition() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_detected_labels");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let params = range_params(ts_ns);
    let (start_ns, end_ns) = match params.spec {
        QuerySpec::Range {
            start_ns, end_ns, ..
        } => (start_ns, end_ns),
        QuerySpec::Instant { .. } => unreachable!("range_params builds a Range spec"),
    };
    let months = pulsus_read::logql::plan::months_overlapping(start_ns, end_ns);
    let table = format!("{db}.log_streams_idx");
    // Issue #399: the activity read is a `GLOBAL IN` subquery of the index
    // scan, one statement.
    let rollup = format!("{db}.log_metrics_5s");
    let sql = sql::detected_labels(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        &months,
        &discovery_scope(&rollup, start_ns, end_ns, None),
        100_001,
    );
    assert!(!sql.contains("log_samples"), "never touches log_samples");

    let usage = explain(&client, &sql).await;
    assert_eq!(
        usage,
        // The outer `log_streams_idx` scan is unchanged by issue #399 —
        // same `month` MinMax/Partition pruning — and additionally
        // engages the index primary key's TRAILING column, replacing the
        // pre-#399 `PrimaryKey / Condition: true`: the activity semi-join
        // materializes a `fingerprint` set before the outer scan reads.
        //
        // `EXPLAIN indexes = 1` reports index analysis for the OUTER
        // table only — the subquery is executed to build the set, not
        // planned inline — so the rollup's own `bucket_ns` blocks are
        // absent here (measured, ClickHouse 24.8.14.39) and are pinned
        // separately, on the subquery's standalone form, by
        // `detected_labels_activity_subquery_prunes_the_rollup_by_bucket_range`.
        v(&[
            "Min-Max",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "Partition",
            "Keys:",
            "month",
            "Condition: (month in [#, #])",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
        ])
    );
}

/// Issue #399 AC5 — the activity semi-join's own scan prunes the rollup
/// on `bucket_ns`, which is the partition key's only input column
/// (`PARTITION BY toDate(fromUnixTimestamp64Nano(bucket_ns), 'UTC')`), so a
/// window narrower than the corpus reads strictly fewer parts. The
/// `Parts: m/n` check is the one that carries the claim: `index_usage`
/// deliberately drops those counts, so a `Condition:` that pruned nothing
/// would still match the extract.
#[tokio::test]
async fn detected_labels_activity_subquery_prunes_the_rollup_by_bucket_range() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_activity_subquery");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    // Four distinct DAY partitions of rollup rows, one bucket each. The
    // window below covers only the newest, so at least three parts must
    // be pruned away.
    const DAY_NS: i64 = 86_400_000_000_000;
    for day in 1..=4i64 {
        let bucket = (ts_ns - day * DAY_NS) / ROLLUP_RES_NS as i64 * ROLLUP_RES_NS as i64;
        client
            .execute(
                &format!(
                    "INSERT INTO {db}.log_metrics_5s (fingerprint, bucket_ns, count, bytes) \
                     VALUES ({FP_PROD}, {bucket}, 1, 10)"
                ),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("seed rollup day partition");
    }

    let table = format!("{db}.log_metrics_5s");
    let window = TimeWindow {
        start_ns: ts_ns - DAY_NS - 3_600_000_000_000,
        end_ns: ts_ns - DAY_NS + 3_600_000_000_000,
    };

    let unscoped = sql::active_fingerprints(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        sql::ActivityScope::All,
        window,
        ROLLUP_RES_NS,
    );
    let raw = explain_raw(&client, &unscoped).await;
    assert_eq!(
        index_usage(&raw),
        v(&[
            "Min-Max",
            "Keys:",
            "bucket_ns",
            "Condition: and((bucket_ns in (-Inf, #]), (bucket_ns in [#, +Inf)))",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "bucket_ns",
            "Condition: and((bucket_ns in (-Inf, #]), and((bucket_ns in [#, +Inf)), (org_id in ['', ''])))",
        ])
    );
    let (selected, total) = parts_selected(&raw).expect("a MinMax Parts: m/n line");
    assert!(
        total >= 4,
        "the fixture must offer at least four day partitions to prune from, saw {total}\n{raw}"
    );
    assert!(
        selected < total,
        "the bucket range must prune parts: {selected}/{total}\n{raw}"
    );

    // Scoped: the caller's fingerprint list is pushed inside, so the
    // primary key's LEADING column joins the condition too.
    let scoped = sql::active_fingerprints(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        sql::ActivityScope::Listed(pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal(),
        ])),
        window,
        ROLLUP_RES_NS,
    );
    assert_eq!(
        explain(&client, &scoped).await,
        v(&[
            "Min-Max",
            "Keys:",
            "bucket_ns",
            "Condition: and((bucket_ns in (-Inf, #]), (bucket_ns in [#, +Inf)))",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "bucket_ns",
            "Condition: and((bucket_ns in (-Inf, #]), and((bucket_ns in [#, +Inf)), and((fingerprint in #-element set), (org_id in ['', '']))))",
        ])
    );
}

/// Issue #406 Part A — the two statements `/series` with no `match[]`
/// renders. The branch introduces NO new SQL shape: statement one is
/// `sql::active_fingerprints(rollup, ActivityScope::All, …)`, the activity read of
/// `/labels`, `/label/{name}/values` and `/detected_labels`, and statement
/// two is the byte-pinned `sql::stage2`. What this case adds over the
/// pieces' existing coverage is the PAIRING — the unmatched path engages
/// the rollup's `bucket_ns` MinMax/PrimaryKey and then `log_streams`'
/// `fingerprint` primary key, with no `log_streams_idx` stage 1 between
/// them and no `log_samples` read at all.
///
/// The `Parts: m/n` check on the first statement is what carries the
/// pruning claim: `index_usage` drops those counts, so a `Condition:` that
/// pruned nothing would still match the extract.
#[tokio::test]
async fn series_without_a_selector_prunes_the_rollup_and_hits_the_streams_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_series_all");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    // Four distinct DAY partitions of rollup rows; the window covers one.
    const DAY_NS: i64 = 86_400_000_000_000;
    for day in 1..=4i64 {
        let bucket = (ts_ns - day * DAY_NS) / ROLLUP_RES_NS as i64 * ROLLUP_RES_NS as i64;
        client
            .execute(
                &format!(
                    "INSERT INTO {db}.log_metrics_5s (fingerprint, bucket_ns, count, bytes) \
                     VALUES ({FP_PROD}, {bucket}, 1, 10)"
                ),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("seed rollup day partition");
    }

    let rollup = format!("{db}.log_metrics_5s");
    let window = TimeWindow {
        start_ns: ts_ns - DAY_NS - 3_600_000_000_000,
        end_ns: ts_ns - DAY_NS + 3_600_000_000_000,
    };

    // Statement 1 — the UNSCOPED activity scan (`fingerprints: None`),
    // exactly what `all_active_fingerprints` dispatches.
    let activity = sql::active_fingerprints(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &rollup,
        sql::ActivityScope::All,
        window,
        ROLLUP_RES_NS,
    );
    let raw = explain_raw(&client, &activity).await;
    assert_eq!(
        index_usage(&raw),
        v(&[
            "Min-Max",
            "Keys:",
            "bucket_ns",
            "Condition: and((bucket_ns in (-Inf, #]), (bucket_ns in [#, +Inf)))",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "bucket_ns",
            "Condition: and((bucket_ns in (-Inf, #]), and((bucket_ns in [#, +Inf)), (org_id in ['', ''])))",
        ])
    );
    let (selected, total) = parts_selected(&raw).expect("a MinMax Parts: m/n line");
    assert!(
        total >= 4,
        "the fixture must offer at least four day partitions to prune from, saw {total}\n{raw}"
    );
    assert!(
        selected < total,
        "the unmatched /series activity scan must prune parts: {selected}/{total}\n{raw}"
    );

    // Statement 2 — hydration over whatever statement 1 returned, on
    // `log_streams`' `ORDER BY fingerprint` primary key.
    let streams = format!("{db}.log_streams");
    assert_eq!(
        explain(
            &client,
            &sql::stage2(
                &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
                &streams,
                pulsus_read::logql::sql::StreamSet::Listed(&[Fingerprint::from_raw(u128::from(
                    FP_PROD
                ))
                .sql_literal()])
            )
        )
        .await,
        v(&[
            "Min-Max",
            "Condition: true",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
        ])
    );
}

/// Issue #399 AC15 — `/labels` and `/label/{name}/values` keep their
/// month partition pruning and gain the same activity semi-join.
///
/// Issue #482 AC 3 extends it with the SCOPED forms. Since issue #399 the
/// selector's stage-1 statement is nested inside the activity subquery,
/// and the outer scan's extract is IDENTICAL to the unscoped form's,
/// asserted as an equality against the unscoped extract.
#[tokio::test]
async fn label_discovery_scans_prune_on_the_month_partition_and_the_activity_bucket_range() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_label_discovery_window");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let params = range_params(ts_ns);
    let (start_ns, end_ns) = match params.spec {
        QuerySpec::Range {
            start_ns, end_ns, ..
        } => (start_ns, end_ns),
        QuerySpec::Instant { .. } => unreachable!("range_params builds a Range spec"),
    };
    let months = pulsus_read::logql::plan::months_overlapping(start_ns, end_ns);
    let idx = format!("{db}.log_streams_idx");
    let rollup = format!("{db}.log_metrics_5s");
    let window = TimeWindow { start_ns, end_ns };

    // `EXPLAIN indexes = 1` reports the OUTER table's analysis only (see
    // `detected_labels_aggregation_prunes_on_the_month_partition`), so
    // both extracts are month blocks plus that builder's own primary-key
    // condition. The subquery's rollup pruning is pinned on its
    // standalone form by
    // `detected_labels_activity_subquery_prunes_the_rollup_by_bucket_range`.
    let month_blocks = [
        "Min-Max",
        "Keys:",
        "month",
        "Condition: (month in [#, #])",
        "Partition",
        "Keys:",
        "month",
        "Condition: (month in [#, #])",
    ];

    let unscoped = discovery_scope(&rollup, window.start_ns, window.end_ns, None);
    let names_sql = sql::label_names(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &idx,
        &months,
        &unscoped,
        100_001,
    );
    let mut expected: Vec<&str> = month_blocks.to_vec();
    expected.extend([
        "PrimaryKey",
        "Keys:",
        "org_id",
        "fingerprint",
        "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
    ]);
    let names_usage = explain(&client, &names_sql).await;
    assert_eq!(names_usage, v(&expected));

    // The SCOPED form (issue #399): `query=`'s stage-1 statement is nested
    // inside the activity subquery, so the OUTER scan analyses exactly as
    // the unscoped form does — one fingerprint set, measured on 26.8.21.10 —
    // asserted as an equality against the unscoped extract.
    let s1 = streams_plan(r#"{service_name="checkout"}"#, &params, db);
    let s1 = qualify(&s1.stage1_sql, "log_streams_idx", db);
    let scoped = discovery_scope(&rollup, window.start_ns, window.end_ns, Some(&s1));
    let scoped_names_sql = sql::label_names(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &idx,
        &months,
        &scoped,
        100_001,
    );
    assert_eq!(
        explain(&client, &scoped_names_sql).await,
        names_usage,
        "the scoped /labels outer scan must analyse exactly as the unscoped one"
    );

    let values_sql = sql::label_values(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &idx,
        &months,
        &literal("env"),
        &unscoped,
        100_001,
    );
    let mut expected: Vec<&str> = month_blocks.to_vec();
    expected.extend([
        "PrimaryKey",
        "Keys:",
        "org_id",
        "key",
        "fingerprint",
        // Operand order is ClickHouse's, MEASURED (24.8.14.39), not the
        // order the predicate is written in: `label_values` renders `key
        // = 'env'` before the `fingerprint IN`, and the analyser reports
        // the reverse. The issue #399 plan predicted the written order;
        // the plan was not wrong about WHICH conditions engage the
        // primary key, only about the order the extract prints them in.
        "Condition: and((fingerprint in #-element set), and((key in ['env', 'env']), (org_id in ['', ''])))",
    ]);
    let values_usage = explain(&client, &values_sql).await;
    assert_eq!(values_usage, v(&expected));

    let scoped_values_sql = sql::label_values(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &idx,
        &months,
        &literal("env"),
        &scoped,
        100_001,
    );
    assert_eq!(
        explain(&client, &scoped_values_sql).await,
        values_usage,
        "the scoped /label/{{name}}/values outer scan must analyse exactly as the unscoped one"
    );

    // What the activity subquery must NOT cost: the outer scan's month partition
    // pruning. `index_usage` drops `Parts:` counts, so assert
    // it on the raw text.
    let raw = explain_raw(&client, &names_sql).await;
    let (selected, total) = parts_selected(&raw).expect("a MinMax Parts: m/n line");
    assert!(
        selected <= total,
        "sanity: parts selected must not exceed parts total ({selected}/{total})\n{raw}"
    );
}

/// The `(fingerprint, bucket_ns)` primary key on `log_metrics_5s` — shared
/// by the range and instant rollup cases, which differ only in `SELECT`/
/// `GROUP BY` shape (`sql_snapshots.rs`'s job), not in the `WHERE`
/// predicates over `fingerprint`/`bucket_ns` that drive index usage.
fn expected_metric_rollup_usage() -> Vec<String> {
    v(&[
        "Min-Max",
        "Keys:",
        "bucket_ns",
        "Condition: and((bucket_ns in (-Inf, #]), (bucket_ns in [#, +Inf)))",
        "Partition",
        "Condition: true",
        "PrimaryKey",
        "Keys:",
        "org_id",
        "fingerprint",
        "bucket_ns",
        "Condition: and((bucket_ns in (-Inf, #]), and((bucket_ns in [#, +Inf)), and((fingerprint in #-element set), (org_id in ['', '']))))",
    ])
}

/// Renamed from `metric_rollup_instant_read_uses_the_fingerprint_bucket_primary_key`
/// (issue #12 behaviour change from #11): an instant metric query has no
/// step to test against the rollup resolution (an unaligned `[at-range,
/// at]` window would silently diverge from raw at bucket edges —
/// task-manager resolution #1 on issue #12), so it now always routes raw.
#[tokio::test]
async fn metric_instant_read_routes_to_raw_and_uses_the_service_fingerprint_timestamp_primary_key()
{
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_metric_instant_raw");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let params = QueryParams {
        spec: QuerySpec::Instant { at_ns: ts_ns },
        limit: 100,
        direction: Direction::Backward,
    };
    let mp = metric_plan(r#"rate({env="prod"}[5m])"#, &params, db);
    assert!(!mp.rollup);
    assert_eq!(
        mp.routing.reason, "raw: instant query",
        "instant queries must name the routing reason"
    );
    assert!(mp.step_ns.is_none());
    let table = format!("{db}.log_samples");
    let sql = sql::metric_instant(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        sql::MetricSource::new(
            &table,
            mp.source_shape()
                .expect("plan::metric_plan writes both columns out of MetricShape"),
        ),
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        TimeWindow {
            start_ns: mp.start_ns,
            end_ns: mp.end_ns,
        },
        mp.scan_lower,
        &mp.extra_predicates,
        // Issue #249: an instant plan is always raw over `log_samples`, so
        // the pushdown aggregate reads AND groups by `structured_metadata`.
        // AC-8: the wider SELECT and the extra GROUP BY key must leave
        // `index_usage` byte-equal to the pre-#249 expectation, because that
        // is a function of the WHERE/PREWHERE predicates alone.
        ScanProjection::WithStructuredMetadata,
    );

    let usage = explain(&client, &sql).await;
    assert_eq!(usage, expected_metric_instant_raw_usage());
}

/// The [`ScanProjection`] `LogQlEngine` would pass for this plan — derived
/// from `mp.op` exactly as `client_metric_read_sql` derives it (issue #249).
/// A wider `SELECT` list cannot move `index_usage`, which is a function of
/// the `WHERE`/`PREWHERE` predicates alone; asserting it here is what turns
/// that from an argument into a check.
fn projection_of(mp: &pulsus_read::logql::MetricPlan) -> ScanProjection {
    if matches!(mp.op, pulsus_logql::RangeAggOp::AbsentOverTime) {
        ScanProjection::Lean
    } else {
        ScanProjection::WithStructuredMetadata
    }
}

/// The `(service, fingerprint, timestamp_ns)` primary key on `log_samples`
/// — the same key condition [`expected_stage3_prefix`] asserts
/// (a `body` predicate never factors into `PrimaryKey`'s `Condition:`, only
/// into whether the `Skip` block is listed at all), minus the `Skip`
/// entry: an instant metric read carries no line filter, so it never
/// references `body` and the body index is never considered.
fn expected_metric_instant_raw_usage() -> Vec<String> {
    v(&[
        "Min-Max",
        "Keys:",
        "timestamp_ns",
        "Condition: and((timestamp_ns in (-Inf, #]), (timestamp_ns in [#, +Inf)))",
        "Partition",
        "Condition: true",
        "PrimaryKey",
        "Keys:",
        "org_id",
        "service",
        "fingerprint",
        "timestamp_ns",
        "Condition: and(and((timestamp_ns in (-Inf, #]), and((timestamp_ns in [#, +Inf)), and((fingerprint in #-element set), (org_id in ['', ''])))), (service in ['checkout', 'checkout']))",
    ])
}

// ---------------------------------------------------------------------
// PromQL metric reads (issue #83, M6-08a) — the @-fixed and the
// subquery-widened fetch windows must keep the `(fingerprint,
// unix_milli)` primary index on `metric_samples`: both plan
// to exactly one bounded `sample_fetch` whose `EXPLAIN indexes = 1`
// extract matches the plain raw-fetch expectation (no index loss from
// the fixed/widened bounds).
// ---------------------------------------------------------------------

const MFP: u64 = 18_374_000_000_000_000_002;

async fn seed_metric_samples(client: &ChClient, db: &str, now_ms: i64) {
    // A few samples in the last minute — enough for genuine index
    // analysis (recent so `ttl_only_drop_parts` retention can't race it,
    // the same rule as `now_ns()`'s doc).
    let values: Vec<String> = (0..6)
        .map(|k| format!("({MFP}, {}, {k}.0)", now_ms - k * 10_000))
        .collect();
    client
        .execute(
            &format!(
                "INSERT INTO {db}.metric_samples (fingerprint, unix_milli, value) \
                 VALUES {}",
                values.join(", ")
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed metric_samples");
}

/// Plans `query` (single-selector by construction), computes its fetch
/// window, and renders the real `sample_fetch` SQL against
/// `{db}.metric_samples` — the same builder `MetricsEngine` executes.
fn promql_sample_fetch_sql(query: &str, params: pulsus_promql::PlanParams, db: &str) -> String {
    let expr = pulsus_promql::parse(query).expect("parse");
    let plan = pulsus_promql::plan(&expr, params).expect("plan");
    assert_eq!(
        plan.selectors.len(),
        1,
        "{query}: one bounded sample fetch, never per-inner-step fetches"
    );
    let (lower_excl, upper_incl) = plan.selectors[0].fetch_window(&params);
    let table = format!("{db}.metric_samples");
    assert!(
        plan.selectors[0].metric_name.is_some(),
        "these cases use concrete-name selectors"
    );
    pulsus_read::metrics::render::sample::sample_fetch(
        &no_tenant(),
        &table,
        &[Fingerprint::from_raw(u128::from(MFP)).sql_literal()],
        lower_excl,
        upper_incl,
    )
}

/// The `(org_id, fingerprint, unix_milli)` key on `metric_samples` (issue
/// #623) — the shared raw-fetch expectation both PromQL cases below assert
/// against: the full three-column key condition plus MinMax
/// time pruning (the `toDate(...)` partition analysis reports
/// `Condition: true` here — time-range partition pruning surfaces through
/// the MinMax block instead).
fn expected_metric_samples_fetch_usage() -> Vec<String> {
    v(&[
        "Min-Max",
        "Keys:",
        "unix_milli",
        "Condition: and((unix_milli in (-Inf, #]), (unix_milli in [#, +Inf)))",
        "Partition",
        "Condition: true",
        "PrimaryKey",
        "Keys:",
        "org_id",
        "fingerprint",
        "unix_milli",
        "Condition: and((fingerprint in #-element set), and((unix_milli in (-Inf, #]), and((unix_milli in [#, +Inf)), (org_id in ['', '']))))",
    ])
}

fn promql_params(start_ms: i64, end_ms: i64, step_ms: i64) -> pulsus_promql::PlanParams {
    pulsus_promql::PlanParams {
        start_ms,
        end_ms,
        step_ms,
        lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
        experimental_functions: false,
    }
}

#[tokio::test]
async fn promql_at_fixed_metric_read_stays_on_the_metric_samples_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_at");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_samples(&client, db, now_ms).await;

    // `@` fixed at (roughly) now; the fetch window is invariant across
    // eval spans (the hermetic plan.rs gate) — asserted here against two
    // spans before the live EXPLAIN, tying AC4 to AC3.
    let at_s = now_ms / 1000;
    let query = format!("mq @ {at_s}");
    let span_a = promql_params(now_ms, now_ms, 0);
    let span_b = promql_params(now_ms - 86_400_000, now_ms, 60_000);
    let sql_a = promql_sample_fetch_sql(&query, span_a, db);
    let sql_b = promql_sample_fetch_sql(&query, span_b, db);
    assert_eq!(
        sql_a, sql_b,
        "@-fixed fetch SQL must not track the eval span"
    );

    let usage = explain(&client, &sql_a).await;
    assert_eq!(usage, expected_metric_samples_fetch_usage());
}

#[tokio::test]
async fn promql_subquery_widened_metric_read_stays_on_the_metric_samples_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_subq");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_samples(&client, db, now_ms).await;

    // One widened window for the whole inner grid — exactly one fetch,
    // lower bound widened by exactly the subquery range vs the bare
    // selector's.
    let params = promql_params(now_ms, now_ms, 0);
    let subq_sql = promql_sample_fetch_sql("max_over_time(mq[1h:5m])", params, db);
    let bare_expr = pulsus_promql::parse("mq").expect("parse");
    let bare_plan = pulsus_promql::plan(&bare_expr, params).expect("plan");
    let (bare_lower, bare_upper) = bare_plan.selectors[0].fetch_window(&params);
    assert!(subq_sql.contains(&format!("unix_milli > {}", bare_lower - 3_600_000)));
    assert!(subq_sql.contains(&format!("unix_milli <= {bare_upper}")));

    let usage = explain(&client, &subq_sql).await;
    assert_eq!(usage, expected_metric_samples_fetch_usage());
}

/// Issue #85 (M6-08c) — the name-less/regex-`__name__` fan-out gate: the
/// flat `sample_fetch_multi` SQL (one query, `PREWHERE metric_name IN
/// (…)` + `fingerprint IN (…)`) must engage BOTH components of the
/// `(metric_name, fingerprint, unix_milli)` primary key in the live
/// ClickHouse plan (round-4 adjudication item 2) — the `IN`-set prune is
/// what makes the fan-out bounded instead of a name-less full scan.
/// Concrete-name selectors' plan stays byte-identical to the existing
/// single-eq expectation (no regression from adding the multi shape).
#[tokio::test]
async fn promql_multi_metric_fanout_prunes_on_both_metric_name_and_fingerprint_keys() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_multi");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    // Series across TWO metric names (`mq` via the shared seeder, `mq2`
    // here) — the fan-out shape is only meaningful over >= 2 metrics.
    seed_metric_samples(&client, db, now_ms).await;
    const MFP2: u64 = 18_374_000_000_000_000_003;
    client
        .execute(
            &format!(
                "INSERT INTO {db}.metric_samples (fingerprint, unix_milli, value) \
                 VALUES ({MFP2}, {now_ms}, 1.0)"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed mq2 samples");

    // The real fetch SQL a name-less selector's resolved (name, fp) set
    // produces — the same builder `MetricsEngine::plan_multi_metric_fetch`
    // renders.
    let params = promql_params(now_ms, now_ms, 0);
    let expr = pulsus_promql::parse(r#"{__name__=~"mq.*"}"#).expect("parse");
    let plan = pulsus_promql::plan(&expr, params).expect("plan");
    assert_eq!(plan.selectors[0].metric_name, None, "name-less selector");
    let (lower_excl, upper_incl) = plan.selectors[0].fetch_window(&params);
    let table = format!("{db}.metric_samples");
    let sql = pulsus_read::metrics::render::sample::sample_fetch_multi(
        &no_tenant(),
        &table,
        &[
            Fingerprint::from_raw(u128::from(MFP)).sql_literal(),
            Fingerprint::from_raw(u128::from(MFP2)).sql_literal(),
        ],
        lower_excl,
        upper_incl,
    )
    .expect("fits");

    let usage = explain(&client, &sql).await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Keys:",
            "unix_milli",
            "Condition: and((unix_milli in (-Inf, #]), (unix_milli in [#, +Inf)))",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "unix_milli",
            "Condition: and((fingerprint in #-element set), and((unix_milli in (-Inf, #]), and((unix_milli in [#, +Inf)), (org_id in ['', '']))))",
        ]),
        "the fingerprint IN component must engage the primary key"
    );

    // Control: a concrete-name selector's plan is unchanged by the multi
    // shape's existence — the exact pre-#85 extract.
    let single_sql = promql_sample_fetch_sql("mq", params, db);
    let single_usage = explain(&client, &single_sql).await;
    assert_eq!(single_usage, expected_metric_samples_fetch_usage());
}

/// Issue #82 (retroactive re-review, Finding 1) — the Tier-1 "bounded
/// info() fetch" gate: (a) `info(mq)`'s synthetic `target_info` selector
/// PK-prunes on `metric_name` in the live plan exactly like any other
/// concrete-name `metric_samples` fetch (no new/looser SQL shape — see
/// `expected_metric_samples_fetch_usage`, same shape, `target_info`
/// literal); (b) the degraded-path series-RESOLUTION probe
/// (`info_series_cardinality_probe`, `metrics/render/series.rs`) both carries a
/// `LIMIT cap+1` in its rendered SQL text AND still PK-prunes on
/// `metric_series`'s leading `metric_name` component in the live plan —
/// the resolution stage is bounded BEFORE the sample fetch, not a
/// looser scan.
#[tokio::test]
async fn info_selector_fetch_prunes_on_metric_name_and_its_resolution_probe_is_limit_bounded() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_info");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_samples(&client, db, now_ms).await;

    const INFO_FP: u64 = 18_374_000_000_000_000_006;
    client
        .execute(
            &format!(
                "INSERT INTO {db}.metric_samples (fingerprint, unix_milli, value) \
                 VALUES ({INFO_FP}, {now_ms}, 1.0)"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed target_info sample");
    client
        .execute(
            &format!(
                "INSERT INTO {db}.metric_landing (kind, metric_name, fingerprint, unix_milli, labels) \
                 VALUES (2, 'target_info', {INFO_FP}, {now_ms}, '{{\"instance\":\"a\",\"job\":\"1\"}}')"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed target_info series");

    // (a) The planned info() selector: `metric_name = Some("target_info")`
    // (AC2's PK-pruned single-metric fast path), `info_family = true`.
    let params = pulsus_promql::PlanParams {
        experimental_functions: true,
        ..promql_params(now_ms, now_ms, 0)
    };
    let expr = pulsus_promql::parse("info(mq)").expect("parse");
    let plan = pulsus_promql::plan(&expr, params).expect("plan");
    assert_eq!(plan.selectors.len(), 2);
    let info_sel = &plan.selectors[1];
    assert_eq!(info_sel.metric_name.as_deref(), Some("target_info"));
    assert!(
        info_sel.info_family,
        "the synthetic selector must be marked info_family"
    );

    let (lower_excl, upper_incl) = info_sel.fetch_window(&params);
    let samples_table = format!("{db}.metric_samples");
    let fetch_sql = pulsus_read::metrics::render::sample::sample_fetch(
        &no_tenant(),
        &samples_table,
        &[Fingerprint::from_raw(u128::from(INFO_FP)).sql_literal()],
        lower_excl,
        upper_incl,
    );
    let usage = explain(&client, &fetch_sql).await;
    assert_eq!(
        usage,
        v(&[
            "Min-Max",
            "Keys:",
            "unix_milli",
            "Condition: and((unix_milli in (-Inf, #]), (unix_milli in [#, +Inf)))",
            "Partition",
            "Condition: true",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "unix_milli",
            "Condition: and((fingerprint in #-element set), and((unix_milli in (-Inf, #]), and((unix_milli in [#, +Inf)), (org_id in ['', '']))))",
        ]),
        "the info() sample fetch must PK-prune on its IDs exactly like any concrete-name fetch"
    );

    // (b) The degraded-path resolution probe: a `LIMIT cap+1` bound in
    // the rendered SQL text (the cardinality cap, checked BEFORE the
    // sample fetch above ever runs), applied over a `SELECT DISTINCT
    // fingerprint` (the #82 code-review over-count fix — the cap counts
    // distinct SERIES, never per-activity-bucket `metric_series` rows),
    // and the probe query itself still PK-prunes on `metric_series`'s
    // leading `metric_name` component.
    let series_table = format!("{db}.metric_series");
    let window = pulsus_read::metrics::DataWindow {
        start_ms: now_ms - 3_600_000,
        end_ms: now_ms,
    };
    let labels_table = format!("{db}.metric_labels");
    let series_sql = pulsus_read::metrics::render::series::historical_series_subquery(
        &no_tenant(),
        &series_table,
        &labels_table,
        "target_info",
        window,
        &[],
    );
    let cap = 100_000u64;
    let probe_sql =
        pulsus_read::metrics::render::series::info_series_cardinality_probe(&series_sql, cap);
    assert!(
        probe_sql.starts_with("SELECT DISTINCT fingerprint"),
        "the probe must count DISTINCT series, not activity-bucket rows: {probe_sql}"
    );
    assert!(
        probe_sql.ends_with("LIMIT 100001"),
        "the probe must bound resolution at cap+1: {probe_sql}"
    );

    let probe_usage = explain(&client, &probe_sql).await;
    assert_eq!(
        probe_usage,
        v(&[
            "Min-Max",
            "Keys:",
            "day",
            "Condition: and((day in (-Inf, #]), (day in [#, +Inf)))",
            "Partition",
            "Keys:",
            "day",
            "Condition: and((day in (-Inf, #]), (day in [#, +Inf)))",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
        ]),
        "the LIMIT-bounded resolution probe must prune activity by its day partitions and by \
         the IDs the lookup selects"
    );
}

// A pair of `metric_series` rows across TWO metric names sharing one
// activity bucket — the discovery-side fan-out shape is only meaningful
// over >= 2 metric names, and the flat `IN`×`IN` prune needs genuine data
// in the queried partition/time-range so the optimizer keeps a real
// `ReadFromMergeTree` (not a short-circuited `NullSource`).
const SFP1: u64 = 18_374_000_000_000_000_004;
const SFP2: u64 = 18_374_000_000_000_000_005;

async fn seed_metric_series(client: &ChClient, db: &str, now_ms: i64) {
    client
        .execute(
            &format!(
                "INSERT INTO {db}.metric_landing (kind, metric_name, fingerprint, unix_milli, labels) \
                 VALUES (2, 'sv', {SFP1}, {now_ms}, '{{\"job\":\"api\"}}'), \
                        (2, 'sv2', {SFP2}, {now_ms}, '{{\"job\":\"api\"}}')"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed metric_series");
}

/// Issue #89 (discovery-path selector parity) — the regex/negated-
/// `__name__` discovery fan-out gate: the flat `discovery_fetch_multi` SQL
/// (one query, `metric_name IN (…)` + `fingerprint IN (…)`) must engage
/// BOTH components of the `(metric_name, fingerprint, unix_milli)` primary
/// key on `metric_series` in the live ClickHouse plan — the same Tier-1
/// evidence class as #85's `sample_fetch_multi` gate on `metric_samples`,
/// carried onto the discovery table the `/series`+`/labels` name-matcher
/// selector resolves against. The `IN`-set prune is what keeps the
/// cache-resolved fan-out bounded instead of a name-less full scan.
#[tokio::test]
async fn discovery_multi_metric_fanout_prunes_on_both_metric_name_and_fingerprint_keys() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_discovery_multi");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_series(&client, db, now_ms).await;

    // The real fetch SQL a name-matcher discovery filter's resolved
    // (name, fp) set produces — the same builder
    // `MetricsEngine::discovery_multi_sql` renders. `bucket_ms = 1` floors
    // to the exact bounds (the flooring itself is unit-tested in `sql.rs`),
    // so the seeded now-stamped rows stay inside the queried window and the
    // primary-key analysis runs against a populated part.
    let window = pulsus_read::metrics::DataWindow {
        start_ms: now_ms - 3_600_000,
        end_ms: now_ms,
    };
    let table = format!("{db}.metric_series");
    let labels = format!("{db}.metric_labels");
    let sql = pulsus_read::metrics::sql::discovery_fetch_multi(
        &no_tenant(),
        &table,
        &labels,
        &["sv".to_string(), "sv2".to_string()],
        &[
            Fingerprint::from_raw(u128::from(SFP1)).sql_literal(),
            Fingerprint::from_raw(u128::from(SFP2)).sql_literal(),
        ],
        window,
    )
    .expect("fits");

    let usage = explain(&client, sql.sql()).await;
    assert_eq!(
        usage,
        v(&[
            // Issue #623: statement 2 reads the lookup by its key,
            // `(metric_name, fingerprint)`, for the resolved names and IDs
            // and the IDs the activity read finds in the window. The
            // activity read is the `IN` set's sub-query, analysed when the
            // set is built and not printed here.
            "PrimaryKey",
            "Keys:",
            "org_id",
            "metric_name",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), and((fingerprint in #-element set), and((metric_name in #-element set), (org_id in ['', '']))))",
        ]),
        "both the metric_name IN and fingerprint IN components must engage the lookup's primary key"
    );
}

/// The unfiltered discovery filter the #472 gate renders from — the
/// datasource's actual first `/api/v1/label/__name__/values` call, which
/// carries no `match[]` at all.
fn unfiltered_discovery_filter() -> pulsus_read::metrics::DiscoveryFilter {
    pulsus_read::metrics::DiscoveryFilter::default()
}

/// Issue #472 — **no index regression** from the narrow name projection.
///
/// `/api/v1/label/__name__/values` now renders `SELECT DISTINCT
/// metric_name` where it rendered every series' label set. Since issue #623
/// the narrow form reads the activity table alone, pruned by its day
/// partitions; the wide form reads the lookup through the IDs that same
/// activity read yields. The win is projection, not index selection.
#[tokio::test]
async fn discovery_distinct_names_engages_the_same_indexes_as_the_wide_discovery_query() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_discovery_names_idx");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_series(&client, db, now_ms).await;

    let window = pulsus_read::metrics::DataWindow {
        start_ms: now_ms - 3_600_000,
        end_ms: now_ms,
    };
    let table = format!("{db}.metric_series");
    let labels = format!("{db}.metric_labels");
    let filter = unfiltered_discovery_filter();
    let narrow_sql = pulsus_read::metrics::sql::discovery_distinct_names_query(
        &no_tenant(),
        &table,
        &labels,
        &filter,
        window,
    );
    let wide_sql =
        pulsus_read::metrics::sql::discovery_query(&no_tenant(), &table, &labels, &filter, window);

    let narrow = explain(&client, &narrow_sql).await;
    assert_eq!(
        narrow,
        v(&[
            "Min-Max",
            "Keys:",
            "day",
            "Condition: and((day in (-Inf, #]), (day in [#, +Inf)))",
            "Partition",
            "Keys:",
            "day",
            "Condition: and((day in (-Inf, #]), (day in [#, +Inf)))",
            "PrimaryKey",
            "Keys:",
            "org_id",
            "Condition: (org_id in ['', ''])",
        ]),
        "the narrow name projection must carry the day window into the MinMax and \
         Partition analysis"
    );
    let wide = explain(&client, &wide_sql).await;
    // Issue #623: the unnamed wide statement reads lookup rows by the IDs
    // the activity rows in the window name. That activity read is the `IN`
    // set's sub-query — the narrow statement's own read, analysed when the
    // set is built and not printed here.
    assert_eq!(
        wide,
        v(&[
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
        ]),
        "the wide discovery read must reach `metric_labels` through its key"
    );
}

/// Issue #96 (degraded-cache discovery fallback) — the probe-derived
/// **fetch** gate: `discovery_fetch_by_names` (`metric_name IN (…)` + the
/// `unix_milli` window, label matchers in SQL, NO `fingerprint IN`) must
/// engage the leading `metric_name` component of the `(metric_name,
/// fingerprint, unix_milli)` primary key on `metric_series` in the live
/// plan — the same Tier-1 evidence class as #89's `discovery_fetch_multi`
/// gate above, minus the fingerprint component (the degraded route resolves
/// NAMES only; the label matchers narrow within each pruned metric). This
/// is what keeps the degraded fallback's dominant-cost stage PK-pruned, not
/// a name-less full scan. The PROBE itself is deliberately NOT gated here
/// (a regex `metric_name` predicate can't range-prune the leading PK
/// column — its bound, not index engagement, is the perf gate; see
/// `live_discovery_fallback.rs`).
#[tokio::test]
async fn discovery_fetch_by_names_prunes_on_the_metric_name_primary_key_component() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_discovery_by_names");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_series(&client, db, now_ms).await;

    let window = pulsus_read::metrics::DataWindow {
        start_ms: now_ms - 3_600_000,
        end_ms: now_ms,
    };
    let table = format!("{db}.metric_series");
    // The exact fetch a degraded-cache name-matcher discovery filter's
    // probe produces (`MetricsEngine::discovery_series` wave 2): the probed
    // names IN-set, with a label matcher applied in SQL. `bucket_ms = 1`
    // floors to the exact bounds so the seeded rows stay in-window.
    let sql = pulsus_read::metrics::sql::discovery_fetch_by_names(
        &no_tenant(),
        &table,
        &format!("{db}.metric_labels"),
        &["sv".to_string(), "sv2".to_string()],
        &[pulsus_read::metrics::LabelMatcher {
            key: "job".to_string(),
            op: pulsus_read::metrics::MatchOp::Eq,
            value: "api".to_string(),
        }],
        window,
    );

    let usage = explain(&client, sql.sql()).await;
    assert_eq!(
        usage,
        v(&[
            // Issue #623: statement 2 reads the probed names' own lookup
            // rows, a key range, where the label matcher runs, narrowed by
            // the IDs the activity read finds in the window.
            "PrimaryKey",
            "Keys:",
            "org_id",
            "metric_name",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), and((metric_name in #-element set), (org_id in ['', ''])))",
        ]),
        "the metric_name IN component must engage the lookup's primary key"
    );
}

/// Issue #315 — the compile probe must be **free**. The probe is a
/// constant `match()` over an empty subject, spliced into the bucket-floored
/// lower bound (`metrics::sql::re2_compile_probe`) so ClickHouse folds it
/// during query analysis. This gate is the evidence that the folding
/// happens *before* index analysis: the `metric_series` fallback subquery
/// with a regex matcher must engage exactly the same MinMax/Partition/
/// PrimaryKey conditions as the same subquery with an `Eq` matcher, digits
/// normalised — a fold that arrived too late would drop `unix_milli` from
/// the primary-key condition and turn the fallback into a wider scan.
///
/// A standalone `AND <constant>` conjunct was rejected for the same reason
/// in reverse: it preserves these conditions but stops the matcher
/// predicate from moving *fully* into PREWHERE, leaving a `Filter` step
/// that re-evaluates `JSONExtractString` + `match` on every surviving row
/// (measured with `EXPLAIN actions=1` on 24.8.14.39).
#[tokio::test]
async fn the_re2_compile_probe_costs_the_metric_series_fallback_no_index_engagement() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_compile_probe");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;
    let now_ms = ts_ns / 1_000_000;
    seed_metric_series(&client, db, now_ms).await;

    let window = pulsus_read::metrics::DataWindow {
        start_ms: now_ms - 3_600_000,
        end_ms: now_ms,
    };
    let table = format!("{db}.metric_series");
    let matcher = |op| pulsus_read::metrics::LabelMatcher {
        key: "job".to_string(),
        op,
        value: "api".to_string(),
    };
    let subquery = |op| {
        pulsus_read::metrics::render::series::historical_series_subquery(
            &no_tenant(),
            &table,
            &format!("{db}.metric_labels"),
            "sv",
            window,
            &[matcher(op)],
        )
    };

    let with_probe = subquery(pulsus_read::metrics::MatchOp::Re);
    let without_probe = subquery(pulsus_read::metrics::MatchOp::Eq);
    // Premise: the two SQL texts genuinely differ, and only the regex one
    // carries a probe — otherwise this compares a query with itself.
    assert!(
        with_probe.contains("  AND 0 * match('', "),
        "the regex subquery must carry the probe: {with_probe}"
    );
    assert!(
        !without_probe.contains("match("),
        "the Eq subquery must carry no regex at all: {without_probe}"
    );

    assert_eq!(
        explain(&client, &with_probe).await,
        explain(&client, &without_probe).await,
        "the compile probe changed the metric_series index analysis"
    );

    // And the absolute shape, so "identical" cannot mean "both degraded".
    assert_eq!(
        explain(&client, &with_probe).await,
        v(&[
            "Min-Max",
            "Keys:",
            "day",
            "Condition: and((day in (-Inf, #]), (day in [#, +Inf)))",
            "Partition",
            "Keys:",
            "day",
            "Condition: and((day in (-Inf, #]), (day in [#, +Inf)))",
            // Issue #623: the matcher's lookup sub-query yields the IDs the
            // activity key prunes on.
            "PrimaryKey",
            "Keys:",
            "org_id",
            "fingerprint",
            "Condition: and((fingerprint in #-element set), (org_id in ['', '']))",
        ]),
        "the day window must still prune the activity partitions and the IDs its key"
    );
}

// ---------------------------------------------------------------------
// Issue M6-10 (AC3, the launch's named rollup-vs-raw gate): an un-piped
// `count_over_time` stays rollup-served (`log_metrics_<res>`); an
// unwrapped `sum_over_time` is client-aggregated and reads `log_samples`
// raw — two distinct table targets, both index-served.
// ---------------------------------------------------------------------

/// Issue #227: an un-piped range `count_over_time` reads raw (the rollup
/// fast-path is retired for range reads); since issue #624 it is counted in
/// the database by the sliding statement, which prunes on the `log_samples`
/// primary key.
#[tokio::test]
async fn m6_10_unpiped_count_over_time_range_slides_raw() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_m610_range_raw");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let mp = metric_plan(
        r#"count_over_time({env="prod"}[5m])"#,
        &range_params(ts_ns),
        db,
    );
    assert!(!mp.rollup, "issue #227: a range count reads raw");
    assert!(
        mp.client.is_none(),
        "issue #624: a clean counting range read is counted in the database"
    );
    assert_eq!(mp.table, "log_samples");
    let table = format!("{db}.log_samples");
    let sql = sql::metric_range_sliding(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        sql::MetricSource::new(&table, sql::MetricShape::RawCount),
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        sql::SlidingScan {
            window: TimeWindow {
                start_ns: mp.start_ns,
                end_ns: mp.end_ns,
            },
            lower: mp.scan_lower,
            grid_start_ns: mp.grid_start_ns,
            step_ns: mp.step_ns.expect("a range plan has a step").get(),
            range_ns: mp.range_ns.get(),
        },
        &mp.extra_predicates,
    )
    .expect("a renderable sliding statement");
    let usage = explain(&client, &sql).await;
    assert_eq!(usage, expected_metric_instant_raw_usage());
}

#[tokio::test]
async fn m6_10_unwrapped_sum_over_time_reads_log_samples_raw_on_the_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_m610_client_raw");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let mp = metric_plan(
        r#"sum_over_time({env="prod"} | logfmt | unwrap duration(took) [5m])"#,
        &range_params(ts_ns),
        db,
    );
    assert!(!mp.rollup);
    assert!(mp.client.is_some(), "unwrap forces the client-agg mode");
    assert_eq!(mp.table, "log_samples");
    assert_eq!(
        mp.routing.reason,
        "raw: client-side pipeline/unwrap aggregation"
    );
    let table = format!("{db}.log_samples");
    let sql = sql::metric_raw_samples(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        TimeWindow {
            start_ns: mp.start_ns,
            end_ns: mp.end_ns,
        },
        mp.scan_lower,
        &mp.extra_predicates,
        projection_of(&mp),
    );
    assert!(!sql.contains("LIMIT"), "aggregations never truncate: {sql}");
    let usage = explain(&client, &sql).await;
    // Same `(service, fingerprint, timestamp_ns)` primary-key engagement
    // as every raw log_samples read; no body predicate, so no Skip
    // blocks are consulted.
    assert_eq!(usage, expected_metric_instant_raw_usage());
}

/// Issue #344 — a range-aggregation grouping costs the SCAN nothing.
///
/// The clause is a per-row label projection inside the client
/// aggregator; it never reaches SQL. So a grouped query must plan the
/// **byte-identical** statement to its ungrouped twin, engage the same
/// primary key, and issue the same ONE scan — never one scan per group,
/// and never an extra round trip to enumerate the groups. Asserted as
/// SQL equality plus the shared `EXPLAIN indexes=1` usage, so a future
/// change that pushed grouping into SQL would have to justify itself
/// here rather than land unnoticed.
#[tokio::test]
async fn a_grouped_range_aggregation_plans_the_same_single_raw_scan_as_its_ungrouped_twin() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_344_grouped_scan");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    let table = format!("{db}.log_samples");
    let build = |query: &str| {
        let mp = metric_plan(query, &range_params(ts_ns), db);
        assert!(!mp.rollup, "{query}");
        assert!(mp.client.is_some(), "{query}: unwrap forces client-agg");
        assert_eq!(mp.table, "log_samples", "{query}");
        assert_eq!(
            mp.routing.reason, "raw: client-side pipeline/unwrap aggregation",
            "{query}: grouping must not change the routing decision"
        );
        let sql = sql::metric_raw_samples(
            &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            &table,
            &[literal("checkout")],
            pulsus_read::logql::sql::StreamSet::Listed(&[Fingerprint::from_raw(u128::from(
                FP_PROD,
            ))
            .sql_literal()]),
            TimeWindow {
                start_ns: mp.start_ns,
                end_ns: mp.end_ns,
            },
            mp.scan_lower,
            &mp.extra_predicates,
            projection_of(&mp),
        );
        assert!(!sql.contains("LIMIT"), "{query}: {sql}");
        (mp, sql)
    };

    // Issue #624, part 4b: a bare `| logfmt` before an `| unwrap` reduces in
    // the database under `by`; a `decolorize` before the parser keeps every
    // twin on today's route, which is the scan this test compares.
    let (plain, plain_sql) =
        build(r#"max_over_time({env="prod"} | decolorize | logfmt | unwrap duration(took) [5m])"#);
    for grouped in [
        r#"max_over_time({env="prod"} | decolorize | logfmt | unwrap duration(took) [5m]) by (env)"#,
        r#"max_over_time({env="prod"} | decolorize | logfmt | unwrap duration(took) [5m]) without (env)"#,
        r#"max_over_time({env="prod"} | decolorize | logfmt | unwrap duration(took) [5m]) by ()"#,
    ] {
        let (mp, sql) = build(grouped);
        assert_eq!(sql, plain_sql, "{grouped}: the emitted SQL must not move");
        assert_eq!(
            (mp.start_ns, mp.end_ns, mp.step_ns),
            (plain.start_ns, plain.end_ns, plain.step_ns),
            "{grouped}: the scan window must not move"
        );
        assert_eq!(
            mp.probes.len(),
            plain.probes.len(),
            "{grouped}: no extra round trip"
        );
        assert!(
            mp.client.as_ref().expect("client").grouping.is_some(),
            "{grouped}: the clause must be planned, not dropped"
        );
        let usage = explain(&client, &sql).await;
        assert_eq!(usage, expected_metric_instant_raw_usage(), "{grouped}");
    }
}

#[tokio::test]
async fn metric_raw_fallback_uses_the_service_fingerprint_timestamp_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_metric_raw");
    let ts_ns = now_ns();
    let client = setup(db, ts_ns).await;

    // A line filter forces the raw fallback (`plan::metric_plan`: the
    // rollup table has no `body` column to filter on).
    let mp = metric_plan(
        r#"count_over_time({env="prod"} |= word("refused") [5m])"#,
        &range_params(ts_ns),
        db,
    );
    assert!(!mp.rollup);
    let table = format!("{db}.log_samples");
    // Issue #227: a range read with a line filter slides raw
    // (`metric_raw_samples_sliding`), the filter pushed down as a predicate.
    let sql = sql::metric_raw_samples_sliding(
        &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        &table,
        &[literal("checkout")],
        pulsus_read::logql::sql::StreamSet::Listed(&[
            Fingerprint::from_raw(u128::from(FP_PROD)).sql_literal()
        ]),
        TimeWindow {
            start_ns: mp.start_ns,
            end_ns: mp.end_ns,
        },
        mp.scan_lower,
        &mp.extra_predicates,
        projection_of(&mp),
    );

    let raw = explain_raw(&client, &sql).await;
    let usage = index_usage(&raw);
    // The sliding scan renders the tenant as `org_id IN (<t>)`, which keeps
    // the read in key order on ClickHouse 26.11; the planner shows it as a
    // set, still on the key's first column.
    let ordered: Vec<String> = expected_stage3_prefix()
        .into_iter()
        .map(|l| l.replace("(org_id in ['', ''])", "(org_id in #-element set)"))
        .collect();
    assert_eq!(without_skip_blocks(&usage), ordered);
    assert_eq!(
        skip_blocks(&raw),
        expected_stage3_skip_blocks(&["idx_body_words"])
    );
    // One body index is read, so 26.x reports no `<Combined skip indexes>`
    // pseudo-block here.
    assert!(!combined_skip_present(&raw));
}

/// The `Granules: m/n` line of the `PrimaryKey` block of raw
/// `EXPLAIN indexes = 1` text.
fn primary_key_granules(raw: &str) -> Option<(u64, u64)> {
    let mut in_pk = false;
    for line in raw.lines() {
        let title = line.trim();
        if matches!(title, "Min-Max" | "Partition" | "PrimaryKey" | "Skip") {
            in_pk = title == "PrimaryKey";
        } else if in_pk && let Some(rest) = title.strip_prefix("Granules: ") {
            let (m, n) = rest.split_once('/')?;
            return Some((m.trim().parse().ok()?, n.trim().parse().ok()?));
        }
    }
    None
}

// =====================================================================
// Issue #498 — the `UInt128` fingerprint still prunes
// =====================================================================

/// **Criterion 8: a `fingerprint IN (toUInt128(…), …)` read is a point
/// read of the primary key, it prunes, and the control it is measured
/// against means something.**
///
/// The column widened from `UInt64` to `UInt128` and it still leads the
/// order key, so the claim is that the exact call form reaches the index
/// rather than being read as a `Float64` expression the index cannot use.
///
/// **The fixture is 300 rows at `index_granularity = 10` — thirty
/// granules — written as three inserts that each span the whole key
/// domain.** Both halves of that sentence are load-bearing:
///
/// ```text
///   three inserts, each spanning the domain   Parts: 3/3   Granules:  9/30   <- 9 > 2*3
///   OPTIMIZE TABLE … FINAL, then the same     Parts: 1/1   Granules:  5/30   <- 5 <= 2*3
/// ```
///
/// The `selected <= 2 * fps.len()` bound is **per active part**: three
/// overlapping parts each carry a granule for each point, so the bound
/// does not hold before the merge. That is why `Parts: 1/1` is asserted
/// first — the order is the difference between a bound and a flake.
///
/// **The key domain deliberately straddles two ranges**, and each is there
/// for one break:
///
/// ```text
///   60 rows at 0 .. 59                the control break has granules to prune:
///                                       `fingerprint >= toUInt128('50')` reads 26 of 30,
///                                       where `>= toUInt128('0')` reads 30 of 30
///   240 rows at 2^64 + i*7919         the point literals are values a bare decimal
///                                       cannot carry: exact reads [60, 180, 299],
///                                       bare reads [60]
/// ```
///
/// A fixture wholly above `2^64` passes the control break — every stored
/// value is `>= 50` either way — and a fixture wholly below `2^53` passes
/// the bare-literal break. Neither break can be dropped, so neither range
/// can be.
///
/// **The control is a WIDE fingerprint predicate, not the term removed.**
/// With no `WHERE` at all ClickHouse answers from
/// `ReadFromPreparedSource (Optimized trivial count)` and prints no
/// `Indexes` block, so a control built that way has nothing to compare and
/// the test would panic looking for a missing line.
#[tokio::test]
async fn a_uint128_fingerprint_point_read_prunes_the_primary_key() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_fp128_prune");
    let bootstrap = ChClient::new(test_config()).await.expect("connect");
    drop_database(&bootstrap, db).await;
    bootstrap
        .execute(
            &format!("CREATE DATABASE IF NOT EXISTS {db}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("create database");

    let mut cfg = test_config();
    cfg.database = db.to_string();
    let client = ChClient::new(cfg).await.expect("connect (data client)");

    /// Thirty granules of ten rows each, pinned here rather than
    /// inherited, so the totals below are the fixture's own.
    const GRANULARITY: u64 = 10;
    const ROWS: u64 = 300;
    const GRANULES: u64 = ROWS / GRANULARITY;
    /// `2^64` — the first value a bare decimal literal cannot carry.
    const WIDE_BASE: u128 = 18_446_744_073_709_551_616;
    /// The low end of the domain, present so the control break prunes.
    const NARROW_ROWS: u128 = 60;

    client
        .execute(
            &format!(
                "CREATE TABLE fp128_prune (fingerprint UInt128, n UInt64) \
                 ENGINE = MergeTree ORDER BY fingerprint \
                 SETTINGS index_granularity = {GRANULARITY}"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("create fixture table");

    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct FpRow {
        fingerprint: u128,
        #[serde(rename = "n")]
        number: u64,
    }

    let rows: Vec<FpRow> = (0..NARROW_ROWS)
        .map(|i| FpRow {
            fingerprint: i,
            number: i as u64,
        })
        .chain((0..(ROWS as u128 - NARROW_ROWS)).map(|i| FpRow {
            fingerprint: WIDE_BASE + i * 7_919,
            number: (NARROW_ROWS + i) as u64,
        }))
        .collect();
    assert_eq!(rows.len() as u64, ROWS, "the fixture is 300 rows");

    // Three inserts, each spanning the whole key domain — the shape that
    // produced the counterexample to the per-part bound. Every third row,
    // so no part is a sub-range of the key space.
    for offset in 0..3usize {
        let part: Vec<FpRow> = rows.iter().skip(offset).step_by(3).cloned().collect();
        client
            .insert_block("fp128_prune", &part)
            .await
            .expect("insert fixture rows");
    }

    // Three points, all in the wide half, so a bare decimal is a
    // different value at every one of them.
    let points: [u128; 3] = [WIDE_BASE, WIDE_BASE + 120 * 7_919, WIDE_BASE + 239 * 7_919];
    let fps = points
        .iter()
        .map(|v| format!("toUInt128('{v}')"))
        .collect::<Vec<_>>()
        .join(", ");
    let read = format!("SELECT n FROM fp128_prune WHERE fingerprint IN ({fps})");

    // Before the merge: three active parts, and the per-part bound does
    // NOT hold. Asserted rather than described, so the reason the optimize
    // is here is a measurement in the test instead of a sentence about one.
    let before = explain_raw(&client, &read).await;
    let (parts_before, _) = parts_selected(&before).expect("a Parts: line before the merge");
    assert_eq!(parts_before, 3, "the fixture must start with three parts");
    let (selected_before, total_before) =
        primary_key_granules(&before).expect("a PrimaryKey Granules: line before the merge");
    assert_eq!(total_before, GRANULES, "the fixture is thirty granules");
    assert!(
        selected_before > 2 * points.len() as u64,
        "over three parts the per-part bound must NOT hold, or asserting Parts: 1/1 first \
         proves nothing; got {selected_before}/{total_before}"
    );

    client
        .execute(
            "OPTIMIZE TABLE fp128_prune FINAL",
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("optimize");

    let raw = explain_raw(&client, &read).await;
    let (parts_sel, parts_total) = parts_selected(&raw).expect("a Parts: line");
    assert_eq!(parts_sel, 1, "the optimize did not take effect: {raw}");
    assert_eq!(parts_total, 1, "a part appeared under the merge: {raw}");

    let (selected, total) = primary_key_granules(&raw)
        .unwrap_or_else(|| panic!("no PrimaryKey Granules: line in:\n{raw}"));
    assert_eq!(total, GRANULES, "the fixture is thirty granules: {raw}");
    assert!(selected >= 1, "the read selected nothing: {raw}");
    assert!(
        selected <= 2 * points.len() as u64,
        "the point read selected {selected} granules over one active part, past the \
         two-per-point bound: {raw}"
    );
    assert!(selected < total, "nothing was pruned: {selected}/{total}");
    assert!(
        raw.contains("fingerprint in 3-element set"),
        "the EXPLAIN does not show the fingerprint set reaching the index:\n{raw}"
    );

    // **And the read answers with the three rows it names.** Pruning alone
    // does not separate the exact call form from a bare decimal — measured
    // on this fixture the two differ by two granules — so the answer is
    // what separates them: bare returns one row of three, because `2^64`
    // is exactly representable as an `f64` and the other two points round
    // away from any stored value.
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
    struct NRow {
        #[serde(rename = "n")]
        number: u64,
    }
    let mut stream = client
        .query_stream::<NRow>(&read, &QuerySettings::new())
        .await
        .expect("the point read dispatches");
    let mut got: Vec<u64> = Vec::new();
    while let Some(row) = stream.next().await {
        got.push(row.expect("decode").number);
    }
    drop(stream);
    got.sort_unstable();
    assert_eq!(
        got,
        vec![60, 180, 299],
        "the point read answered {got:?} rather than the three rows its three fingerprints name"
    );

    // **The control, and what makes it one.** A predicate on the same
    // column that admits every granule — `>= toUInt128('0')` reads 30 of
    // 30. Raising the threshold into the domain prunes: `>= toUInt128('50')`
    // reads 26 of 30. Asserting both is what says the control's 30/30 is a
    // property of the predicate rather than of the fixture.
    let control_sql = "SELECT n FROM fp128_prune WHERE fingerprint >= toUInt128('0')";
    let control = explain_raw(&client, control_sql).await;
    let (control_selected, control_total) = primary_key_granules(&control)
        .unwrap_or_else(|| panic!("no PrimaryKey Granules: line in the control:\n{control}"));
    assert_eq!(
        control_selected, control_total,
        "the control does not read every granule ({control_selected}/{control_total}), so the \
         gated read's ratio says nothing:\n{control}"
    );
    assert_eq!(
        control_total, GRANULES,
        "the control reads a different fixture: {control}"
    );

    let raised = explain_raw(
        &client,
        "SELECT n FROM fp128_prune WHERE fingerprint >= toUInt128('50')",
    )
    .await;
    let (raised_selected, raised_total) = primary_key_granules(&raised)
        .unwrap_or_else(|| panic!("no PrimaryKey Granules: line in the raised control:\n{raised}"));
    assert!(
        raised_selected < raised_total,
        "raising the control's threshold into the key domain must prune ({raised_selected}/\
         {raised_total}); if it does not, the fixture has nothing below it and the control's \
         own 30/30 is an artefact:\n{raised}"
    );

    drop_database(&bootstrap, db).await;
}

/// Re-lands the rows a fixture seeded into `log_streams` through
/// `log_landing`, so `log_streams` and `log_streams_idx` are both written by
/// the views that maintain them (issue #603).
///
/// **Why the rows are moved rather than copied.** `log_streams_mv` and
/// `log_streams_idx_mv` both read `log_landing` now, so a fixture that
/// inserted into `log_streams` directly leaves the index a stage-1 or
/// discovery read looks at empty. Landing a copy of those rows would leave
/// two `log_streams` rows per stream, so the seeded rows are staged, the
/// table is emptied, and the stage is landed as kind-1 rows: what the reads
/// then see is exactly what the views produce.
///
/// **Idempotent**: a second call stages whatever is in `log_streams` at that
/// point and lands it again, which is the same set.
async fn land_seeded_streams(client: &ChClient, db: &str) {
    for sql in [
        format!(
            "CREATE TABLE {db}.seed_stage_streams ENGINE = MergeTree ORDER BY tuple() \
             AS SELECT * FROM {db}.log_streams"
        ),
        format!("TRUNCATE TABLE {db}.log_streams"),
        format!("TRUNCATE TABLE {db}.log_streams_idx"),
        format!(
            "INSERT INTO {db}.log_landing \
             (received_ms, kind, service, fingerprint, timestamp_ns, severity, body, \
              structured_metadata, month, labels, updated_ns, pattern, pattern_count) \
             SELECT toUnixTimestamp64Milli(now64(3)), 1, service, fingerprint, 0, 0, '', '', \
                    month, labels, updated_ns, '', 0 \
             FROM {db}.seed_stage_streams"
        ),
        format!("DROP TABLE {db}.seed_stage_streams"),
    ] {
        client
            .execute(&sql, &QuerySettings::new(), Idempotency::Idempotent)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "land seeded streams failed: {error}
SQL:
{sql}"
                )
            });
    }
}

/// Re-lands the rows a fixture seeded into `log_samples` through
/// `log_landing`, so `log_samples` and `log_metrics_<res>` are both written
/// by the views that maintain them (issue #603) — the same move
/// [`land_seeded_streams`] makes, for the line kind.
///
/// The rollup is truncated with the samples because its `count`/`bytes` are
/// `SimpleAggregateFunction(sum, UInt64)`: landing the same lines twice
/// without emptying it would double every count.
#[allow(dead_code)]
async fn land_seeded_lines(client: &ChClient, db: &str) {
    for sql in [
        format!(
            "CREATE TABLE {db}.seed_stage_lines ENGINE = MergeTree ORDER BY tuple() \
             AS SELECT * FROM {db}.log_samples"
        ),
        format!("TRUNCATE TABLE {db}.log_samples"),
        format!("TRUNCATE TABLE {db}.log_metrics_5s"),
        format!(
            "INSERT INTO {db}.log_landing \
             (received_ms, kind, service, fingerprint, timestamp_ns, severity, body, \
              structured_metadata, month, labels, updated_ns, pattern, pattern_count) \
             SELECT toUnixTimestamp64Milli(now64(3)), 0, service, fingerprint, timestamp_ns, \
                    severity, body, structured_metadata, toDate(0), '', 0, '', 0 \
             FROM {db}.seed_stage_lines"
        ),
        format!("DROP TABLE {db}.seed_stage_lines"),
    ] {
        client
            .execute(&sql, &QuerySettings::new(), Idempotency::Idempotent)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "land seeded lines failed: {error}
SQL:
{sql}"
                )
            });
    }
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

// =====================================================================
// Issue #614 — the sample tables prune on the shipped schema
// =====================================================================

const F614_DAY_MS: i64 = 86_400_000;
/// Rows per granule in `metric_samples`' `CREATE` (issue #913 part 3).
const F614_SAMPLES_GRANULE: u64 = 2_048;
/// Rows per granule in `metric_hist_samples`' `CREATE`.
const F614_HIST_GRANULE: u64 = 8_192;
/// Series that fill one granule each: the shape of a deployment with many
/// low-volume series, where the series ID changes at nearly every mark.
const F614_LOW_SERIES: u64 = 100;
/// The low series' IDs are `F614_LOW_BASE + 2 * s`.
const F614_LOW_BASE: u128 = 1_000;
/// One high-volume series, ten granules over the day, its ID sorting
/// between two low series.
const F614_HIGH_FP: u128 = 1_101;
const F614_HIGH_GRANULES: u64 = 10;

/// Rows per granule in `table`'s `CREATE`; each fixture population is sized
/// by it.
fn f614_granule(table: &str) -> u64 {
    match table {
        "metric_hist_samples" => F614_HIST_GRANULE,
        _ => F614_SAMPLES_GRANULE,
    }
}

/// The high series' rows in `table`: ten of its granules.
fn f614_high_rows(table: &str) -> i64 {
    (F614_HIGH_GRANULES * f614_granule(table)) as i64
}

/// 00:00 UTC yesterday, ms — inside retention and wholly in the past.
fn f614_day0_ms() -> i64 {
    (now_ns() / 1_000_000 / F614_DAY_MS - 1) * F614_DAY_MS
}

/// The high series' sample times in `table`:
/// `day0 + floor(i * 86_400_000 / high_rows)`.
fn f614_high_t(table: &str, day0: i64, i: i64) -> i64 {
    day0 + i * F614_DAY_MS / f614_high_rows(table)
}

/// A database with the shipped schema; returns the data client.
async fn f614_setup(db: &str) -> ChClient {
    let client = ChClient::new(test_config()).await.expect("connect");
    drop_database(&client, db).await;
    run_init(&client, &test_ctx(db)).await.expect("run_init");
    let mut cfg = test_config();
    cfg.database = db.to_string();
    ChClient::new(cfg).await.expect("connect (data client)")
}

async fn f614_exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

async fn f614_number(client: &ChClient, sql: &str) -> u64 {
    #[derive(Row, serde::Serialize, serde::Deserialize)]
    struct N {
        #[serde(rename = "n")]
        number: u64,
    }
    let mut stream = client
        .query_stream::<N>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    stream
        .next()
        .await
        .expect("one row")
        .unwrap_or_else(|e| panic!("{e}\n{sql}"))
        .number
}

/// The low series and the high series into `table`, merged to one part.
async fn f614_seed(client: &ChClient, table: &str, day0: i64) {
    let granule = f614_granule(table);
    let high_rows = f614_high_rows(table);
    let step = F614_DAY_MS / granule as i64;
    f614_exec(
        client,
        &format!(
            "INSERT INTO {table} (org_id, fingerprint, unix_milli) \
             SELECT '', toUInt128({F614_LOW_BASE} + 2 * intDiv(number, {granule})), \
                    {day0} + (number % {granule}) * {step} \
             FROM numbers({})",
            F614_LOW_SERIES * granule
        ),
    )
    .await;
    f614_exec(
        client,
        &format!(
            "INSERT INTO {table} (org_id, fingerprint, unix_milli) \
             SELECT '', toUInt128({F614_HIGH_FP}), \
                    {day0} + intDiv(number * {F614_DAY_MS}, {high_rows}) \
             FROM numbers({high_rows})"
        ),
    )
    .await;
    f614_exec(client, &format!("OPTIMIZE TABLE {table} FINAL")).await;
}

/// The production fetch for `table`: the float builder or the histogram one.
fn f614_fetch(table: &str, fps: &[FpLiteral], lo: i64, hi: i64) -> String {
    use pulsus_read::metrics::render::sample::{hist_sample_fetch, sample_fetch};
    match table {
        "metric_hist_samples" => hist_sample_fetch(&no_tenant(), table, fps, lo, hi),
        _ => sample_fetch(&no_tenant(), table, fps, lo, hi),
    }
}

/// The `Granules: m/n` line of the `PrimaryKey` block.
fn f614_pk_granules(raw: &str) -> (u64, u64) {
    primary_key_granules(raw).unwrap_or_else(|| panic!("no PrimaryKey Granules: line in:\n{raw}"))
}

/// **Issue #614, finding 1: a one-series window prunes granules on a part
/// where the series ID changes at nearly every mark.** That shape is the
/// one where the engine's default ratio (0.9) keeps `unix_milli` out of
/// the in-memory index, and both sample tables set it to 1. Asserted
/// first: one active part, and the ID changes at more than 90% of marks.
/// Then: no mark's `unix_milli` reads 0 (the column is loaded); the high
/// series' five-minute window selects at most 2 of the part's granules
/// and returns the rows the fixture puts there; one low series' whole day
/// selects at most 2.
#[tokio::test]
async fn a_one_series_window_prunes_granules_where_most_marks_change_series() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_f614_ratio");
    let client = f614_setup(db).await;
    let day0 = f614_day0_ms();
    let hi = day0 + F614_DAY_MS / 2;
    let lo = hi - 300_000;
    for table in ["metric_samples", "metric_hist_samples"] {
        f614_seed(&client, table, day0).await;
        let parts = f614_number(
            &client,
            &format!(
                "SELECT count() AS n FROM system.parts \
                 WHERE database = '{db}' AND table = '{table}' AND active"
            ),
        )
        .await;
        assert_eq!(parts, 1, "{table}: the optimize leaves one part");
        let marks = f614_number(
            &client,
            &format!("SELECT count() AS n FROM mergeTreeIndex('{db}', '{table}')"),
        )
        .await;
        let changes = f614_number(
            &client,
            &format!(
                "SELECT countIf(fingerprint != prev) AS n FROM (\
                   SELECT fingerprint, lagInFrame(fingerprint, 1, toUInt128(0)) \
                     OVER (ORDER BY mark_number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev \
                   FROM mergeTreeIndex('{db}', '{table}'))"
            ),
        )
        .await;
        assert!(
            changes * 10 > marks * 9,
            "{table}: the ID must change at more than 90% of marks, or the default ratio \
             would load the whole key anyway: {changes}/{marks}"
        );
        let unloaded = f614_number(
            &client,
            &format!("SELECT countIf(unix_milli = 0) AS n FROM mergeTreeIndex('{db}', '{table}')"),
        )
        .await;
        assert_eq!(
            unloaded, 0,
            "{table}: unix_milli is missing from the in-memory index"
        );

        let high = [Fingerprint::from_raw(F614_HIGH_FP).sql_literal()];
        let sql = f614_fetch(table, &high, lo, hi);
        let (selected, total) = f614_pk_granules(&explain_raw(&client, &sql).await);
        assert_eq!(
            total,
            F614_LOW_SERIES + F614_HIGH_GRANULES,
            "{table}: the fixture's granules"
        );
        assert!(
            selected <= 2,
            "{table}: five minutes of one series read {selected}/{total}"
        );
        let want = (0..f614_high_rows(table))
            .map(|i| f614_high_t(table, day0, i))
            .filter(|t| *t > lo && *t <= hi)
            .count() as u64;
        let got = f614_number(&client, &format!("SELECT count() AS n FROM ({sql})")).await;
        assert_eq!(got, want, "{table}: the window's rows");

        let low = [Fingerprint::from_raw(F614_LOW_BASE + 2 * 7).sql_literal()];
        let sql = f614_fetch(table, &low, day0 - 1, day0 + F614_DAY_MS - 1);
        let (selected, _) = f614_pk_granules(&explain_raw(&client, &sql).await);
        assert!(
            selected <= 2,
            "{table}: one low series' day read {selected} granules"
        );
    }
    drop_database(&client, db).await;
}

/// **Issue #614, finding 1 — CHARACTERISATION, not a gate.** Passes today
/// and pins today's behaviour so a change to the sample key shows here: the
/// series ID leads the key, so for series under one granule a day a time
/// window prunes nothing inside a day. All 100 low series over 5 minutes
/// and over an hour select the same granules.
#[tokio::test]
async fn characterisation_a_many_series_window_prunes_no_granules_inside_a_day() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_f614_window");
    let client = f614_setup(db).await;
    let day0 = f614_day0_ms();
    f614_seed(&client, "metric_samples", day0).await;
    let low: Vec<FpLiteral> = (0..F614_LOW_SERIES as u128)
        .map(|s| Fingerprint::from_raw(F614_LOW_BASE + 2 * s).sql_literal())
        .collect();
    let hi = day0 + F614_DAY_MS / 2;
    let mut seen = Vec::new();
    for window in [300_000, 3_600_000] {
        let sql = pulsus_read::metrics::render::sample::sample_fetch(
            &no_tenant(),
            "metric_samples",
            &low,
            hi - window,
            hi,
        );
        seen.push(f614_pk_granules(&explain_raw(&client, &sql).await));
    }
    assert_eq!(seen[0], seen[1], "5 minutes and an hour: {seen:?}");
    assert_eq!(
        seen[0].0, F614_LOW_SERIES,
        "each low series' granule: {seen:?}"
    );
    drop_database(&client, db).await;
}

/// **Issue #614, finding 1: a window inside one day reads one day's part.**
/// One series, a sample a minute on two consecutive days, so two daily
/// partitions; a one-hour window on the second day selects one part of
/// two and returns its 60 rows.
#[tokio::test]
async fn a_window_inside_one_day_prunes_the_other_days_part() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_f614_days");
    let client = f614_setup(db).await;
    let day1 = f614_day0_ms();
    let day0 = day1 - F614_DAY_MS;
    f614_exec(
        &client,
        &format!(
            "INSERT INTO metric_samples (org_id, fingerprint, unix_milli) \
             SELECT '', toUInt128({F614_HIGH_FP}), {day0} + number * 60000 FROM numbers(2880)"
        ),
    )
    .await;
    let parts = f614_number(
        &client,
        &format!(
            "SELECT uniqExact(partition) AS n FROM system.parts \
             WHERE database = '{db}' AND table = 'metric_samples' AND active"
        ),
    )
    .await;
    assert_eq!(parts, 2, "the fixture spans two daily partitions");
    let hi = day1 + 12 * 3_600_000;
    let sql = pulsus_read::metrics::render::sample::sample_fetch(
        &no_tenant(),
        "metric_samples",
        &[Fingerprint::from_raw(F614_HIGH_FP).sql_literal()],
        hi - 3_600_000,
        hi,
    );
    let raw = explain_raw(&client, &sql).await;
    assert_eq!(
        parts_selected(&raw),
        Some((1, 2)),
        "the other day's part is read:\n{raw}"
    );
    let got = f614_number(&client, &format!("SELECT count() AS n FROM ({sql})")).await;
    assert_eq!(got, 60, "the hour's rows");
    drop_database(&client, db).await;
}

/// Issue #614, part 2: the unscoped stream-discovery read selects the
/// granules of its window, not of the day. 600 streams, a rollup row every
/// 30 s for a day, one merged part: the window holds 18,000 rows (3 granules
/// of 8,192), the day 1,728,000 (211 granules).
///
/// Asked for the default tenant and for a named one, each with a day of its
/// own, and under the settings the reader sends (issue #1108): the server
/// picks the time-ordered projection by the statement, the tenant and those
/// settings together.
#[tokio::test]
async fn an_unscoped_discovery_read_selects_only_its_windows_granules() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_discovery_window");
    let admin = ChClient::new(test_config()).await.expect("connect");
    drop_database(&admin, db).await;
    run_init(&admin, &test_ctx(db)).await.expect("run_init");
    let day = now_ns().div_euclid(86_400_000_000_000) * 86_400_000_000_000 - 86_400_000_000_000;
    let settings = pulsus_read::logql::read_query_settings(
        50 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        false,
    );
    let start_ns = day + 43_200_000_000_000;
    let end_ns = start_ns + 900_000_000_000 - 1;
    let mut read = Vec::new();
    for name in ["", "t1"] {
        for sql in [
            format!("TRUNCATE TABLE {db}.log_metrics_5s"),
            format!(
                "INSERT INTO {db}.log_metrics_5s (org_id, fingerprint, bucket_ns, count, bytes) \
                 SELECT '{name}', toUInt128(cityHash64(number % 600)), {day} + intDiv(number, 600) * 30000000000, 1, 1 \
                 FROM numbers(600 * 2880)"
            ),
            format!("OPTIMIZE TABLE {db}.log_metrics_5s FINAL"),
        ] {
            admin
                .execute(
                    &sql,
                    &QuerySettings::new(),
                    pulsus_clickhouse::Idempotency::Idempotent,
                )
                .await
                .unwrap_or_else(|e| panic!("{e}\n{sql}"));
        }
        let header = (!name.is_empty()).then(|| http::HeaderValue::from_static(name));
        let statement = sql::active_fingerprints(
            &pulsus_model::Tenant::from_header(header.as_ref(), false).expect("a tenant"),
            &format!("{db}.log_metrics_5s"),
            sql::ActivityScope::All,
            TimeWindow { start_ns, end_ns },
            ROLLUP_RES_NS,
        );
        let raw = explain_with(&admin, &statement, &settings).await;
        read.push((name, last_granules(&raw), raw));
    }
    drop_database(&admin, db).await;
    let wide: Vec<_> = read
        .iter()
        .filter(|(_, granules, _)| !matches!(granules, Some((1..=4, 211..))))
        .collect();
    assert!(wide.is_empty(), "reads past its window: {wide:#?}");
}
