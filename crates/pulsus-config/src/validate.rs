//! Cross-field startup validation (the sensible guards enumerated in the
//! issue #2 architect plan). Kept
//! separate from [`crate::parse`] so environment/YAML/CLI parsing can be
//! tested independently of validation — in particular, the one-sided
//! basic-auth rule (#12) would otherwise block env-matrix parse coverage
//! for `PULSUS_AUTH_USER`/`PULSUS_AUTH_PASSWORD` (issue #2 plan amendment
//! 2).

use crate::error::ConfigError;
use crate::model::{ChProto, Config};
use crate::units::{ByteSize, HumanDuration};

/// The most attributes `traceql_indexed_attributes` may name (issue #595
/// part 2): each is one more index every insert and merge builds.
pub const MAX_INDEXED_ATTRIBUTES: usize = 16;

/// The longest key `traceql_indexed_attributes` may name, in bytes (issue
/// #595 part 2): sixteen of them keep the `spans` statement far inside the
/// server's default `max_query_size`.
pub const MAX_INDEXED_KEY_BYTES: usize = 128;

const INDEXED_ATTRIBUTE_FORM: &str =
    "span.<key> or event.<key>, the key dot-separated segments of letters, digits, '_' and '-'";

/// Where an indexed attribute is stored (issue #595 part 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexedScope {
    /// `spans.attrs`.
    Span,
    /// `spans.events.attrs`.
    Event,
}

/// One `traceql_indexed_attributes` item, `span.<key>` or `event.<key>`:
/// its scope and its key. The key is one or more segments of ASCII
/// letters, digits, `_` and `-`, joined by single dots.
pub fn parse_indexed_attribute(item: &str) -> Result<(IndexedScope, String), String> {
    let (scope, key) = if let Some(key) = item.strip_prefix("span.") {
        (IndexedScope::Span, key)
    } else if let Some(key) = item.strip_prefix("event.") {
        (IndexedScope::Event, key)
    } else if item.starts_with("resource.") {
        return Err("a resource attribute is read through resource_id, which the span table already indexes".to_string());
    } else {
        return Err("the scope must be span. or event.".to_string());
    };
    let ok = !key.is_empty()
        && key.split('.').all(|seg| {
            !seg.is_empty()
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        });
    if !ok {
        return Err(
            "the key must be dot-separated segments of letters, digits, '_' and '-'".to_string(),
        );
    }
    if key.len() > MAX_INDEXED_KEY_BYTES {
        return Err("the key is longer than 128 bytes".to_string());
    }
    Ok((scope, key.to_string()))
}

fn value_err(field: &str, msg: &str, expected: &str) -> ConfigError {
    ConfigError::Value {
        field: field.to_string(),
        msg: msg.to_string(),
        expected: expected.to_string(),
    }
}

fn positive_duration(field: &str, duration: HumanDuration) -> Result<(), ConfigError> {
    if duration.0.is_zero() {
        return Err(value_err(field, "must be greater than zero", "> 0"));
    }
    Ok(())
}

/// `host:port`, the host non-empty and the port 1 to 65535.
fn is_host_port(addr: &str) -> bool {
    addr.rsplit_once(':')
        .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p >= 1))
}

/// Issue #917: `peers` is a list of `name=host:port` entries, each name
/// `[a-z0-9-]{1,63}` and named once, each port 1 to 65535; `peer_self` is
/// set exactly when `peers` is, and names one of them; `peer_listen`,
/// when set, is `host:port`.
fn validate_peers(cfg: &Config) -> Result<(), ConfigError> {
    if let Some(listen) = &cfg.peer_listen
        && !is_host_port(listen)
    {
        return Err(value_err(
            "peer_listen",
            &format!("{listen:?} has no host and port 1-65535"),
            "host:port",
        ));
    }
    validate_peer_list(cfg)
}

/// [`validate_peers`]' list and self.
fn validate_peer_list(cfg: &Config) -> Result<(), ConfigError> {
    const FORM: &str = "name=host:port, the name 1 to 63 of a-z, 0-9 and '-'";
    let mut names: Vec<&str> = Vec::with_capacity(cfg.peers.len());
    for entry in &cfg.peers {
        let Some((name, addr)) = entry.split_once('=') else {
            return Err(value_err(
                "peers",
                &format!("entry {entry:?} has no '='"),
                FORM,
            ));
        };
        let name_ok = (1..=63).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !name_ok {
            return Err(value_err(
                "peers",
                &format!("name {name:?} is not allowed"),
                FORM,
            ));
        }
        if !is_host_port(addr) {
            return Err(value_err(
                "peers",
                &format!("entry {entry:?} has no host and port 1-65535"),
                FORM,
            ));
        }
        if names.contains(&name) {
            return Err(value_err(
                "peers",
                &format!("name {name:?} appears twice"),
                FORM,
            ));
        }
        names.push(name);
    }
    match (&cfg.peer_self, names.is_empty()) {
        (None, true) => Ok(()),
        (None, false) => Err(value_err(
            "peer_self",
            "must be set when peers is",
            "one of the names in peers",
        )),
        (Some(_), true) => Err(value_err(
            "peer_self",
            "is set without peers",
            "unset, or peers set",
        )),
        (Some(me), false) if names.contains(&me.as_str()) => Ok(()),
        (Some(me), false) => Err(value_err(
            "peer_self",
            &format!("{me:?} is not a name in peers"),
            "one of the names in peers",
        )),
    }
}

/// Issue #18 part 2c: `d` is whole seconds from `lo` to `hi` inclusive.
fn whole_seconds_in(
    field: &str,
    duration: HumanDuration,
    lo: u64,
    hi: u64,
) -> Result<(), ConfigError> {
    let duration = duration.0;
    if !duration.as_millis().is_multiple_of(1000)
        || duration.as_secs() < lo
        || duration.as_secs() > hi
    {
        return Err(value_err(
            field,
            &format!("{duration:?} is not whole seconds from {lo}s to {hi}s"),
            &format!("{lo}s..={hi}s"),
        ));
    }
    Ok(())
}

fn positive_bytes(field: &str, bytes: ByteSize) -> Result<(), ConfigError> {
    if bytes.0 == 0 {
        return Err(value_err(field, "must be greater than zero", "> 0"));
    }
    Ok(())
}

fn positive_u64(field: &str, value: u64) -> Result<(), ConfigError> {
    if value == 0 {
        return Err(value_err(field, "must be greater than zero", "> 0"));
    }
    Ok(())
}

/// Issue #133: the shared ceiling rejection — `ConfigError::Value` naming
/// the field, with the accepted range in `expected` (`{floor}..={ceiling}`)
/// and the disabled guard named in the message. Callers compare in the
/// knob's NATIVE type (u64/u32/usize — never round-tripped through a
/// cast); `ceiling`/`floor` here are display-only.
fn ceiling_err(field: &str, ceiling: u64, floor: u64, disables: &str) -> ConfigError {
    value_err(
        field,
        &format!(
            "exceeds the representable ceiling ({ceiling}): a larger value disables {disables}"
        ),
        &format!("{floor}..={ceiling}"),
    )
}

/// Issue #494: a two-sided range rejection — `ConfigError::Value` naming the
/// field, with the accepted range in `expected` (`{floor}..={ceiling}`) and
/// which end was breached in the message. Distinct from [`ceiling_err`]
/// because a knob with a meaningful FLOOR cannot report "exceeds the
/// representable ceiling" for a value that is too small.
fn range_err(field: &str, value: u64, floor: u64, ceiling: u64, unit: &str) -> ConfigError {
    let side = if value < floor { "below" } else { "above" };
    value_err(
        field,
        &format!("{value} {unit} is {side} the accepted range"),
        &format!("{floor}..={ceiling} {unit}"),
    )
}

/// Issue #96 (retroactive re-review): `reader.promql_max_metric_fanout`
/// bounds a returned distinct-metric-name set (`metrics/exec.rs`'s
/// `rows.len() as u64 > cap`) and a resolved-group count (`metrics/
/// labels.rs`'s `groups.len() as u64 >= fanout_cap`). A value at/near
/// `u64::MAX` makes both comparisons unreachable, silently DISABLING the
/// too-broad guard. This is an explicit metrics-fanout policy ceiling
/// (1000x the default of 1_000, above `cache_max_series` (50_000) and
/// `promql_max_cache_scan` (200_000) so no legitimate warm/probe
/// resolution false-rejects, and small enough that `cap + 1` is always
/// representable) — not derived from any ClickHouse session setting.
pub const PROMQL_MAX_METRIC_FANOUT_CEILING: u64 = 1_000_000;

// ---------------------------------------------------------------------
// Issue #133 (follow-up to #96): representable ceilings for every
// remaining positive-integer / byte-size knob whose guard a value at or
// near its type's MAX would silently disable — a `LIMIT {n}`,
// `len() as u64 > cap`, semaphore permit count, or ClickHouse resource
// setting fed an absurd value stops being a guard without ever failing.
// Policy multipliers: 1000x the documented default for counts / permits /
// milliseconds, the 1024x power-of-two analogue for byte quantities, with
// the read memory ceilings' 512 GiB byte analogue documented on their
// consts. Scale tuning routes to #25.
// ---------------------------------------------------------------------

/// `clickhouse.pool_size` — feeds `Semaphore::new(pool_size as usize)`
/// (`pulsus-clickhouse`'s pool). 1000x the default of 8. On 32-bit
/// targets tokio's `Semaphore::MAX_PERMITS` is `usize::MAX >> 3`
/// (536_870_911) < `u32::MAX`, so an unbounded u32 could panic at
/// startup; the ceiling sits five orders of magnitude below that bound
/// (pinned by a unit test in `pulsus-clickhouse`).
pub const POOL_SIZE_CEILING: u32 = 8_000;

/// `writer.batch_bytes` — the per-push byte ceiling: a push whose estimated
/// landing bytes exceed it is refused `413` whole. A huge value defeats the
/// ceiling, leaving one push's block bounded only by the queue. 1024x the
/// 16 MiB default (the power-of-two byte analogue of the 1000x policy).
pub const BATCH_BYTES_CEILING: u64 = 16 * 1024 * 1024 * 1024;

/// `writer.batch_ms` — the cadence at which the push-suppression index ages
/// an unsettled claim. A huge value keeps an unsettled claim open, so a
/// client's retry of a push that never settled is suppressed for that long.
/// 1000x the default of 200 ms.
pub const BATCH_MS_CEILING: u64 = 200_000;

/// `writer.ingest_queue_bytes` — the 429 backpressure admission bound
/// (`previous + total_bytes > queue_bytes_limit`). A huge limit defeats
/// the memory backpressure guard before physical exhaustion. 1024x the
/// 256 MiB default.
pub const INGEST_QUEUE_BYTES_CEILING: u64 = 256 * 1024 * 1024 * 1024;

/// `writer.ingest_dedup_window` — issue #494's suppression window: how long
/// one writer remembers an accepted push. The floor is one second (below
/// that a retry of a timed-out push never lands inside the window, so the
/// knob stops suppressing anything); the ceiling is one hour (a longer
/// window keeps claims for pushes no client is still retrying, and the
/// index's byte bound then sheds live traffic to hold dead entries).
pub const INGEST_DEDUP_WINDOW_FLOOR_MS: u64 = 1_000;
/// See [`INGEST_DEDUP_WINDOW_FLOOR_MS`].
pub const INGEST_DEDUP_WINDOW_CEILING_MS: u64 = 60 * 60 * 1_000;

/// `writer.ingest_dedup_max_bytes` — issue #494's per-signal bound on the
/// WHOLE suppression index (the reserved claim table plus every live waiter
/// registration). The floor is 1 MiB: the index reserves its collections
/// once at construction, and below a megabyte the claim table it can afford
/// holds too few pushes for a retry to still be remembered. The ceiling is
/// 1 GiB per signal, two signals, against the 256 MiB default ingest queue —
/// a larger index would dominate the writer's memory without suppressing a
/// retry the 1 GiB index does not already catch.
pub const INGEST_DEDUP_MAX_BYTES_FLOOR: u64 = 1024 * 1024;
/// See [`INGEST_DEDUP_MAX_BYTES_FLOOR`].
pub const INGEST_DEDUP_MAX_BYTES_CEILING: u64 = 1024 * 1024 * 1024;

/// `metrics_dedup_window` — how many recent blocks each table on the metrics
/// write path remembers. The floor is one block, the least that recognises
/// an immediately repeated resend; the ceiling is a million, the largest the
/// engine's own setting accepts as a useful window.
///
/// **There is no companion time window.** The engine has
/// `non_replicated_deduplication_window` and no seconds-based counterpart
/// for a non-replicated table, so a block is remembered until that many
/// newer blocks have arrived and is never forgotten on a timer — the safe
/// direction for a resend (issue #603).
pub const METRICS_DEDUP_WINDOW_FLOOR: u64 = 1;
/// See [`METRICS_DEDUP_WINDOW_FLOOR`].
pub const METRICS_DEDUP_WINDOW_CEILING: u64 = 1_000_000;

/// `writer.metrics_landing_retries` — resends of a failed landing insert.
/// Zero is meaningful (never resend), and the ceiling is ten: the landing
/// budget bounds the loop in wall-clock time anyway, so a larger count only
/// spends the same budget in smaller pieces.
pub const METRICS_LANDING_RETRIES_CEILING: u32 = 10;

/// `writer.metrics_landing_inserters` — insert workers on the landing queue.
/// The floor is one, or nothing takes a block off the queue at all; the
/// ceiling is 64, past which the workers contend for the connection pool
/// rather than adding throughput.
pub const METRICS_LANDING_INSERTERS_FLOOR: u32 = 1;
/// See [`METRICS_LANDING_INSERTERS_FLOOR`].
pub const METRICS_LANDING_INSERTERS_CEILING: u32 = 64;

/// The parts of bills and emissions that are read and stored at a time
/// (issue #1043).
pub const DELIVERY_READERS: u32 = 4;
/// The largest part of any kind: a bill's.
pub const DELIVERY_PART_MAX_BYTES: u64 = 2 << 30;

/// `writer.delivery_tenant_parts` and `writer.delivery_spool_bytes`: whatever one
/// tenant sends, a reader and the room of one part are left for another.
fn delivery_room(tenant_parts: u32, spool_bytes: u64) -> Result<(), ConfigError> {
    let most = DELIVERY_READERS - 1;
    if !(1..=most).contains(&tenant_parts) {
        return Err(range_err(
            "writer.delivery_tenant_parts",
            u64::from(tenant_parts),
            1,
            u64::from(most),
            "parts",
        ));
    }
    let least = DELIVERY_PART_MAX_BYTES * u64::from(tenant_parts + 1);
    if spool_bytes < least {
        return Err(value_err(
            "writer.delivery_spool_bytes",
            &format!("{spool_bytes} bytes hold less than one part more than a tenant may send"),
            &format!("at least {least} bytes, for writer.delivery_tenant_parts = {tenant_parts}"),
        ));
    }
    Ok(())
}

/// `writer.metrics_landing_max_rows` — the per-push landing row ceiling, and
/// the `max_insert_block_size` every landing insert pins. The floor is a
/// thousand rows, below which an ordinary scrape is refused; the ceiling is
/// ten million, past which one block is a memory event rather than a batch.
pub const METRICS_LANDING_MAX_ROWS_FLOOR: u64 = 1_000;
/// See [`METRICS_LANDING_MAX_ROWS_FLOOR`].
pub const METRICS_LANDING_MAX_ROWS_CEILING: u64 = 10_000_000;

/// `log_dedup_window` — how many recent blocks each table on the logs write
/// path remembers. The floor is one block, the least that recognises an
/// immediately repeated resend; the ceiling is a million, the largest the
/// engine's own setting accepts as a useful window.
///
/// **A replicated table has a companion time window**, and it is pinned
/// rather than configured: `pulsus_schema::DEDUP_WINDOW_SECONDS` says why.
pub const LOG_DEDUP_WINDOW_FLOOR: u64 = 1;
/// See [`LOG_DEDUP_WINDOW_FLOOR`].
pub const LOG_DEDUP_WINDOW_CEILING: u64 = 1_000_000;

/// `writer.log_landing_retries` — resends of a failed logs landing insert.
/// Zero is meaningful (never resend), and the ceiling is ten: the landing
/// budget bounds the loop in wall-clock time anyway, so a larger count only
/// spends the same budget in smaller pieces.
pub const LOG_LANDING_RETRIES_CEILING: u32 = 10;

/// `writer.log_landing_inserters` — insert workers on the logs landing queue.
/// The floor is one, or nothing takes a block off the queue at all; the
/// ceiling is 64, past which the workers contend for the connection pool
/// rather than adding throughput.
pub const LOG_LANDING_INSERTERS_FLOOR: u32 = 1;
/// See [`LOG_LANDING_INSERTERS_FLOOR`].
pub const LOG_LANDING_INSERTERS_CEILING: u32 = 64;

/// `writer.log_landing_max_rows` — the per-push logs landing row ceiling, and
/// the `max_insert_block_size` every logs landing insert pins. The floor is a
/// thousand rows, below which an ordinary push is refused; the ceiling is ten
/// million, past which one block is a memory event rather than a batch.
///
/// **The range is the metrics key's and has to be**: the block-overhead figure
/// the charge adds prices the insert's settings text at the largest accepted
/// ceiling, so an identical range is what lets that figure be cited rather
/// than recomputed.
pub const LOG_LANDING_MAX_ROWS_FLOOR: u64 = 1_000;
/// See [`LOG_LANDING_MAX_ROWS_FLOOR`].
pub const LOG_LANDING_MAX_ROWS_CEILING: u64 = 10_000_000;

/// `trace_dedup_window` — how many recent blocks each of the six tables on
/// the traces write path remembers. The floor is one block, the least that
/// recognises an immediately repeated resend; the ceiling is a million, the
/// largest the engine's own setting accepts as a useful window.
///
/// **A replicated table has a companion time window**, and it is pinned
/// rather than configured: `pulsus_schema::DEDUP_WINDOW_SECONDS` says why.
pub const TRACE_DEDUP_WINDOW_FLOOR: u64 = 1;
/// See [`TRACE_DEDUP_WINDOW_FLOOR`].
pub const TRACE_DEDUP_WINDOW_CEILING: u64 = 1_000_000;

/// `profile_dedup_window` (issue #813) — how many recent blocks each of the
/// six tables on the profiles write path remembers, with the traces window's
/// floor and ceiling and for the same reasons.
pub const PROFILE_DEDUP_WINDOW_FLOOR: u64 = 1;
/// See [`PROFILE_DEDUP_WINDOW_FLOOR`].
pub const PROFILE_DEDUP_WINDOW_CEILING: u64 = 1_000_000;

/// `writer.trace_landing_retries` — resends of a failed traces landing
/// insert. Zero is meaningful (never resend), and the ceiling is ten: the
/// landing budget bounds the loop in wall-clock time anyway, so a larger
/// count only spends the same budget in smaller pieces.
pub const TRACE_LANDING_RETRIES_CEILING: u32 = 10;

/// `writer.trace_landing_inserters` — insert workers on the traces landing
/// queue. The floor is one, or nothing takes a block off the queue at all;
/// the ceiling is 64, past which the workers contend for the connection pool
/// rather than adding throughput.
pub const TRACE_LANDING_INSERTERS_FLOOR: u32 = 1;
/// See [`TRACE_LANDING_INSERTERS_FLOOR`].
pub const TRACE_LANDING_INSERTERS_CEILING: u32 = 64;

/// `writer.trace_landing_max_rows` — the per-push traces landing row
/// ceiling, counted over all four landed kinds, and the
/// `max_insert_block_size` every traces landing insert pins. The floor is a
/// thousand rows, below which an ordinary push is refused; the ceiling is
/// ten million, past which one block is a memory event rather than a batch.
///
/// **The range is the other two signals' keys' and has to be**: the
/// block-overhead figure the charge adds prices the insert's settings text at
/// the largest accepted ceiling, so an identical range is what lets that
/// figure be cited rather than recomputed.
pub const TRACE_LANDING_MAX_ROWS_FLOOR: u64 = 1_000;
/// See [`TRACE_LANDING_MAX_ROWS_FLOOR`].
pub const TRACE_LANDING_MAX_ROWS_CEILING: u64 = 10_000_000;

/// `writer.profile_landing_retries` — resends of a failed profiles landing
/// insert, [`TRACE_LANDING_RETRIES_CEILING`]'s rule.
pub const PROFILE_LANDING_RETRIES_CEILING: u32 = 10;

/// `writer.profile_landing_inserters` — insert workers on the profiles
/// landing queue, [`TRACE_LANDING_INSERTERS_FLOOR`]'s rule.
pub const PROFILE_LANDING_INSERTERS_FLOOR: u32 = 1;
/// See [`PROFILE_LANDING_INSERTERS_FLOOR`].
pub const PROFILE_LANDING_INSERTERS_CEILING: u32 = 64;

/// `writer.profile_landing_max_rows` — the per-push profiles landing row
/// ceiling, counted over all five landed kinds, and the
/// `max_insert_block_size` every profiles landing insert pins. The range is
/// [`TRACE_LANDING_MAX_ROWS_FLOOR`]'s, for the reason given there.
pub const PROFILE_LANDING_MAX_ROWS_FLOOR: u64 = 1_000;
/// See [`PROFILE_LANDING_MAX_ROWS_FLOOR`].
pub const PROFILE_LANDING_MAX_ROWS_CEILING: u64 = 10_000_000;

/// `writer.landing_batch_ms` — how long a landing worker forms a log, trace,
/// profiles or metrics batch (issue #494 part 2). Ten seconds at most: a sync push waits up
/// to this long before its insert begins, inside its 120 s landing budget.
pub const LANDING_BATCH_MS_CEILING: u64 = 10_000;

/// `reader.cache_max_series` — the matched-set / IN-list cardinality
/// guards (`metrics/labels.rs`'s `matched.len() as u64 > cap` sites).
/// 1000x the default of 50_000; kept below
/// [`PROMQL_MAX_CACHE_SCAN_CEILING`] so a max scan budget can still
/// cover a max-sized cache.
pub const CACHE_MAX_SERIES_CEILING: u64 = 50_000_000;

/// `reader.promql_max_samples` — issue #138: the per-query evaluation
/// sample budget on the metrics read path (`metrics/exec.rs`'s
/// `SampleBudget`, charged per drained `metric_samples`/
/// `metric_hist_samples` row). A value at/near `u64::MAX` makes the
/// budget's admission check unreachable, silently disabling the only
/// fetch-volume bound the metrics path has. 1000x the default of
/// 50_000_000 (the #96/#133-adjudicated count-knob multiplier).
pub const PROMQL_MAX_SAMPLES_CEILING: u64 = 50_000_000_000;

/// `reader.promql_max_cache_scan` — the examined-entry walk budget
/// (`metrics/labels.rs`'s `examined > scan_budget`). 1000x the default
/// of 200_000; >= [`PROMQL_MAX_METRIC_FANOUT_CEILING`] so the #96
/// ordering rationale (scan budget above the fan-out cap) holds at the
/// ceilings too.
pub const PROMQL_MAX_CACHE_SCAN_CEILING: u64 = 200_000_000;

/// `reader.promql_max_info_series` — the `info()` cardinality backstop
/// (`metrics/exec.rs`'s `total_series as u64 > cap`). 1000x the default
/// of 100_000.
pub const PROMQL_MAX_INFO_SERIES_CEILING: u64 = 100_000_000;

/// `reader.cost_max_series`: each series of an answer is held until the
/// answer is sent.
pub const COST_MAX_SERIES_CEILING: u64 = 1_000_000;

/// `reader.carbon_max_series`: as [`COST_MAX_SERIES_CEILING`].
pub const CARBON_MAX_SERIES_CEILING: u64 = 1_000_000;

/// `reader.logql_scan_budget_bytes` — the per-query byte scan budget
/// (`max_bytes_to_read`, and the paging loop's `spent >= budget`
/// termination). A huge budget defeats the guard before any realistic
/// scan could trip it. 1024x the 50 GiB default.
pub const LOGQL_SCAN_BUDGET_BYTES_CEILING: u64 = 50 * 1024 * 1024 * 1024 * 1024;

/// `reader.traceql_scan_budget_rows` — `max_rows_to_read` (throw) on
/// every trace search/catalog query. ClickHouse treats `0` as
/// *unlimited*, so zero is rejected too (the floor check below). 1000x
/// the default of 50_000_000.
pub const TRACEQL_SCAN_BUDGET_ROWS_CEILING: u64 = 50_000_000_000;

/// `reader.traceql_max_depth` (issue #593 part 2): its ceiling, 10,000
/// links, was the per-trace span cap of the previous search engine,
/// deleted by #602 part 2c-2b-2.
pub const TRACEQL_MAX_DEPTH_CEILING: u64 = 10_000;

/// `reader.logql_read_max_memory_bytes` (issue #398) — the per-query
/// `max_memory_usage` (throw-not-OOM) ceiling every LogQL read carries.
/// ClickHouse treats `0` as *unlimited*, so zero is rejected too. 64x the
/// 8 GiB default (512 GiB, the power-of-two byte analogue).
pub const LOGQL_READ_MAX_MEMORY_BYTES_CEILING: u64 = 512 * 1024 * 1024 * 1024;

/// `reader.logql_max_entries_limit` (issue #1025): the most log lines a
/// request may ask for. The range of `reader.tail_max_fetch_limit`.
pub const LOGQL_MAX_ENTRIES_LIMIT_CEILING: u32 = 5_000_000;

/// `reader.promql_read_max_memory_bytes` (issue #398) — the PromQL
/// surface's twin of [`LOGQL_READ_MAX_MEMORY_BYTES_CEILING`], same value
/// and the same zero-is-unlimited rejection.
pub const PROMQL_READ_MAX_MEMORY_BYTES_CEILING: u64 = 512 * 1024 * 1024 * 1024;

/// `reader.traceql_read_max_memory_bytes` (issue #398) — the TraceQL
/// surface's twin of [`LOGQL_READ_MAX_MEMORY_BYTES_CEILING`], same value
/// and the same zero-is-unlimited rejection.
pub const TRACEQL_READ_MAX_MEMORY_BYTES_CEILING: u64 = 512 * 1024 * 1024 * 1024;

/// `reader.traceql_max_series` (issue #182) — the metrics `by(...)`
/// distinct-series cap. Rendered into a `LIMIT {cap + 1}` probe, so the
/// ceiling keeps `cap + 1` overflow-free; 1000x the 1000 default.
pub const TRACEQL_MAX_SERIES_CEILING: u64 = 1_000_000;

/// `reader.query_eval_concurrency` — feeds `Semaphore::new` directly
/// (`pulsus-read`'s `EvalGate`); `usize::MAX` exceeds tokio's
/// `MAX_PERMITS` (`usize::MAX >> 3`) and panics at startup, and any huge
/// value disables the eval-concurrency bound protecting the blocking
/// pool. 1000x the default of 256.
pub const QUERY_EVAL_CONCURRENCY_CEILING: usize = 256_000;

/// `reader.tail_max_connections` — feeds `Semaphore::new` (the tail
/// connection slots); same `MAX_PERMITS` panic shape as
/// [`QUERY_EVAL_CONCURRENCY_CEILING`], and a huge value disables the
/// 429 connection cap. 1000x the default of 100.
pub const TAIL_MAX_CONNECTIONS_CEILING: usize = 100_000;

/// `reader.tail_max_entries_per_frame` — bounds the dropped-entry
/// sample a slow tail consumer accumulates (`DroppedAcc`'s sample cap).
/// `0` stays ACCEPTED (totals-only mode: the cumulative drop count is
/// exact with an empty sample), so the accepted range is
/// `0..=` ceiling. 1000x the default of 1_000.
pub const TAIL_MAX_ENTRIES_PER_FRAME_CEILING: usize = 1_000_000;

/// `reader.tail_channel_depth` — the producer→writer frame buffer's
/// eviction bound (`frames.len() > cap`); a huge depth is an unbounded
/// frame queue under a slow WebSocket consumer. Exactly 1000x the
/// default of 4 (the power-of-two analogue stays reserved for
/// byte-quantity knobs).
pub const TAIL_CHANNEL_DEPTH_CEILING: usize = 4_000;

/// `reader.tail_max_fetch_limit` — the pre-SQL per-poll `LIMIT` clamp;
/// `u32::MAX` makes the clamp inert (a per-poll `LIMIT 4294967295`).
/// 1000x the default of 5_000; small enough that every accepted cap
/// stays representable in u32.
pub const TAIL_MAX_FETCH_LIMIT_CEILING: u32 = 5_000_000;

/// Validates cross-field startup invariants on an already-parsed [`Config`].
/// Enum values are already rejected at parse time (invalid `--mode`,
/// `PULSUS_LOG_LEVEL`, etc.); this only covers rules that need more than
/// one field, or a check that isn't expressible in the type itself.
pub fn validate(cfg: &Config) -> Result<(), ConfigError> {
    // Rule 9: bind/target ports must be non-zero.
    if cfg.port == 0 {
        return Err(value_err("port", "must not be 0", "1-65535"));
    }
    if cfg.clickhouse.port == 0 {
        return Err(value_err("clickhouse.port", "must not be 0", "1-65535"));
    }
    if cfg.clickhouse.http_port == 0 {
        return Err(value_err(
            "clickhouse.http_port",
            "must not be 0",
            "1-65535",
        ));
    }

    // Rule 10: at least one ClickHouse connection per process.
    if cfg.clickhouse.pool_size < 1 {
        return Err(value_err("clickhouse.pool_size", "must be >= 1", ">= 1"));
    }
    // Issue #133: on 32-bit targets tokio's `Semaphore::MAX_PERMITS`
    // (`usize::MAX >> 3`) is below `u32::MAX`, so an unbounded pool size
    // could panic pool construction at startup.
    if cfg.clickhouse.pool_size > POOL_SIZE_CEILING {
        return Err(ceiling_err(
            "clickhouse.pool_size",
            u64::from(POOL_SIZE_CEILING),
            1,
            "the connection cap (and can panic 32-bit semaphore construction)",
        ));
    }

    // Issue #43: each multi-endpoint entry must name a non-empty host and,
    // when it pins its own port, a non-zero one (an omitted port inherits
    // clickhouse.http_port, already validated above).
    for (i, entry) in cfg.clickhouse.servers.iter().enumerate() {
        if entry.host.trim().is_empty() {
            return Err(value_err(
                &format!("clickhouse.servers[{i}].host"),
                "must not be empty",
                "a non-empty host",
            ));
        }
        if entry.http_port == Some(0) {
            return Err(value_err(
                &format!("clickhouse.servers[{i}].http_port"),
                "must not be 0",
                "1-65535",
            ));
        }
    }

    // Rule 11: `native` is a reserved variant, not an accepted transport —
    // the M0 spike selected the HTTP-only `clickhouse` crate
    // (docs/decisions/0001-clickhouse-client.md, "ADR 0001"), which
    // `pulsus-clickhouse::ChConnConfig::validate` also rejects with the
    // same wording (issue #3 fix plan, finding 3).
    if cfg.clickhouse.proto == ChProto::Native {
        return Err(value_err(
            "clickhouse.proto",
            "native transport is not supported: the M0 client is HTTP-only \
             (docs/decisions/0001-clickhouse-client.md, ADR 0001)",
            "http | https",
        ));
    }

    // Rule 12: one-sided basic auth is a hard startup error (fail closed).
    match (&cfg.auth_user, &cfg.auth_password) {
        (Some(_), None) => {
            return Err(value_err(
                "auth_password",
                "PULSUS_AUTH_USER is set but PULSUS_AUTH_PASSWORD is not",
                "both PULSUS_AUTH_USER and PULSUS_AUTH_PASSWORD set to enable HTTP Basic auth",
            ));
        }
        (None, Some(_)) => {
            return Err(value_err(
                "auth_user",
                "PULSUS_AUTH_PASSWORD is set but PULSUS_AUTH_USER is not",
                "both PULSUS_AUTH_USER and PULSUS_AUTH_PASSWORD set to enable HTTP Basic auth",
            ));
        }
        (None, None) | (Some(_), Some(_)) => {}
    }

    // Rule 16 (issue #174): one-sided inbound TLS is a hard startup error
    // (fail closed, the Rule-12 shape — the error names the MISSING
    // field). Pairing only: this function performs no filesystem I/O
    // (none anywhere in this file, by review adjudication) —
    // readability/PEM-parse/key-mismatch failures are owned by the
    // mandatory pre-bind `load_server_config` call in `pulsus-server`'s
    // `serve::run`, which fails the process before any listener exists.
    match (&cfg.tls_cert, &cfg.tls_key) {
        (Some(_), None) => {
            return Err(value_err(
                "tls_key",
                "PULSUS_TLS_CERT is set but PULSUS_TLS_KEY is not",
                "both PULSUS_TLS_CERT and PULSUS_TLS_KEY set to enable TLS on the listener",
            ));
        }
        (None, Some(_)) => {
            return Err(value_err(
                "tls_cert",
                "PULSUS_TLS_KEY is set but PULSUS_TLS_CERT is not",
                "both PULSUS_TLS_CERT and PULSUS_TLS_KEY set to enable TLS on the listener",
            ));
        }
        (None, None) | (Some(_), Some(_)) => {}
    }

    // Issue #595 part 2: the indexed trace attributes.
    if cfg.traceql_indexed_attributes.len() > MAX_INDEXED_ATTRIBUTES {
        return Err(value_err(
            "traceql_indexed_attributes",
            "names more attributes than the ceiling",
            "at most 16",
        ));
    }
    for (i, item) in cfg.traceql_indexed_attributes.iter().enumerate() {
        if let Err(why) = parse_indexed_attribute(item) {
            return Err(value_err(
                "traceql_indexed_attributes",
                &format!("{item:?}: {why}"),
                INDEXED_ATTRIBUTE_FORM,
            ));
        }
        if cfg.traceql_indexed_attributes[..i].contains(item) {
            return Err(value_err(
                "traceql_indexed_attributes",
                &format!("{item:?} is listed twice"),
                "each attribute once",
            ));
        }
    }

    // Issue #603: the metrics landing table's dials. Both ends matter for
    // each, so these are range checks rather than ceiling checks — see each
    // constant for what its ends protect.
    if !(METRICS_DEDUP_WINDOW_FLOOR..=METRICS_DEDUP_WINDOW_CEILING)
        .contains(&cfg.metrics_dedup_window)
    {
        return Err(range_err(
            "metrics_dedup_window",
            cfg.metrics_dedup_window,
            METRICS_DEDUP_WINDOW_FLOOR,
            METRICS_DEDUP_WINDOW_CEILING,
            "blocks",
        ));
    }
    delivery_room(
        cfg.writer.delivery_tenant_parts,
        cfg.writer.delivery_spool_bytes.0,
    )?;
    if cfg.writer.metrics_landing_retries > METRICS_LANDING_RETRIES_CEILING {
        return Err(range_err(
            "writer.metrics_landing_retries",
            u64::from(cfg.writer.metrics_landing_retries),
            0,
            u64::from(METRICS_LANDING_RETRIES_CEILING),
            "resends",
        ));
    }
    if !(METRICS_LANDING_INSERTERS_FLOOR..=METRICS_LANDING_INSERTERS_CEILING)
        .contains(&cfg.writer.metrics_landing_inserters)
    {
        return Err(range_err(
            "writer.metrics_landing_inserters",
            u64::from(cfg.writer.metrics_landing_inserters),
            u64::from(METRICS_LANDING_INSERTERS_FLOOR),
            u64::from(METRICS_LANDING_INSERTERS_CEILING),
            "workers",
        ));
    }
    if !(METRICS_LANDING_MAX_ROWS_FLOOR..=METRICS_LANDING_MAX_ROWS_CEILING)
        .contains(&cfg.writer.metrics_landing_max_rows)
    {
        return Err(range_err(
            "writer.metrics_landing_max_rows",
            cfg.writer.metrics_landing_max_rows,
            METRICS_LANDING_MAX_ROWS_FLOOR,
            METRICS_LANDING_MAX_ROWS_CEILING,
            "rows",
        ));
    }

    // Issue #603: the logs landing table's dials, the metrics block's twin.
    if !(LOG_DEDUP_WINDOW_FLOOR..=LOG_DEDUP_WINDOW_CEILING).contains(&cfg.log_dedup_window) {
        return Err(range_err(
            "log_dedup_window",
            cfg.log_dedup_window,
            LOG_DEDUP_WINDOW_FLOOR,
            LOG_DEDUP_WINDOW_CEILING,
            "blocks",
        ));
    }
    if cfg.writer.log_landing_retries > LOG_LANDING_RETRIES_CEILING {
        return Err(range_err(
            "writer.log_landing_retries",
            u64::from(cfg.writer.log_landing_retries),
            0,
            u64::from(LOG_LANDING_RETRIES_CEILING),
            "resends",
        ));
    }
    if !(LOG_LANDING_INSERTERS_FLOOR..=LOG_LANDING_INSERTERS_CEILING)
        .contains(&cfg.writer.log_landing_inserters)
    {
        return Err(range_err(
            "writer.log_landing_inserters",
            u64::from(cfg.writer.log_landing_inserters),
            u64::from(LOG_LANDING_INSERTERS_FLOOR),
            u64::from(LOG_LANDING_INSERTERS_CEILING),
            "workers",
        ));
    }
    if !(LOG_LANDING_MAX_ROWS_FLOOR..=LOG_LANDING_MAX_ROWS_CEILING)
        .contains(&cfg.writer.log_landing_max_rows)
    {
        return Err(range_err(
            "writer.log_landing_max_rows",
            cfg.writer.log_landing_max_rows,
            LOG_LANDING_MAX_ROWS_FLOOR,
            LOG_LANDING_MAX_ROWS_CEILING,
            "rows",
        ));
    }

    // Issues #584 to #586: the traces landing table's dials, the two shipped
    // signals' blocks' twin.
    if !(TRACE_DEDUP_WINDOW_FLOOR..=TRACE_DEDUP_WINDOW_CEILING).contains(&cfg.trace_dedup_window) {
        return Err(range_err(
            "trace_dedup_window",
            cfg.trace_dedup_window,
            TRACE_DEDUP_WINDOW_FLOOR,
            TRACE_DEDUP_WINDOW_CEILING,
            "blocks",
        ));
    }
    // Issue #813: the profiles write path's window.
    if !(PROFILE_DEDUP_WINDOW_FLOOR..=PROFILE_DEDUP_WINDOW_CEILING)
        .contains(&cfg.profile_dedup_window)
    {
        return Err(range_err(
            "profile_dedup_window",
            cfg.profile_dedup_window,
            PROFILE_DEDUP_WINDOW_FLOOR,
            PROFILE_DEDUP_WINDOW_CEILING,
            "blocks",
        ));
    }
    if cfg.writer.trace_landing_retries > TRACE_LANDING_RETRIES_CEILING {
        return Err(range_err(
            "writer.trace_landing_retries",
            u64::from(cfg.writer.trace_landing_retries),
            0,
            u64::from(TRACE_LANDING_RETRIES_CEILING),
            "resends",
        ));
    }
    if !(TRACE_LANDING_INSERTERS_FLOOR..=TRACE_LANDING_INSERTERS_CEILING)
        .contains(&cfg.writer.trace_landing_inserters)
    {
        return Err(range_err(
            "writer.trace_landing_inserters",
            u64::from(cfg.writer.trace_landing_inserters),
            u64::from(TRACE_LANDING_INSERTERS_FLOOR),
            u64::from(TRACE_LANDING_INSERTERS_CEILING),
            "workers",
        ));
    }
    if !(TRACE_LANDING_MAX_ROWS_FLOOR..=TRACE_LANDING_MAX_ROWS_CEILING)
        .contains(&cfg.writer.trace_landing_max_rows)
    {
        return Err(range_err(
            "writer.trace_landing_max_rows",
            cfg.writer.trace_landing_max_rows,
            TRACE_LANDING_MAX_ROWS_FLOOR,
            TRACE_LANDING_MAX_ROWS_CEILING,
            "rows",
        ));
    }
    if cfg.writer.profile_landing_retries > PROFILE_LANDING_RETRIES_CEILING {
        return Err(range_err(
            "writer.profile_landing_retries",
            u64::from(cfg.writer.profile_landing_retries),
            0,
            u64::from(PROFILE_LANDING_RETRIES_CEILING),
            "resends",
        ));
    }
    if !(PROFILE_LANDING_INSERTERS_FLOOR..=PROFILE_LANDING_INSERTERS_CEILING)
        .contains(&cfg.writer.profile_landing_inserters)
    {
        return Err(range_err(
            "writer.profile_landing_inserters",
            u64::from(cfg.writer.profile_landing_inserters),
            u64::from(PROFILE_LANDING_INSERTERS_FLOOR),
            u64::from(PROFILE_LANDING_INSERTERS_CEILING),
            "workers",
        ));
    }
    if !(PROFILE_LANDING_MAX_ROWS_FLOOR..=PROFILE_LANDING_MAX_ROWS_CEILING)
        .contains(&cfg.writer.profile_landing_max_rows)
    {
        return Err(range_err(
            "writer.profile_landing_max_rows",
            cfg.writer.profile_landing_max_rows,
            PROFILE_LANDING_MAX_ROWS_FLOOR,
            PROFILE_LANDING_MAX_ROWS_CEILING,
            "rows",
        ));
    }
    if cfg.writer.landing_batch_ms > LANDING_BATCH_MS_CEILING {
        return Err(range_err(
            "writer.landing_batch_ms",
            cfg.writer.landing_batch_ms,
            0,
            LANDING_BATCH_MS_CEILING,
            "ms",
        ));
    }

    // Rule 15: readers target `<table><dist_suffix>`; an empty suffix would
    // silently point reads at base tables.
    if cfg.dist_suffix.is_empty() {
        return Err(value_err(
            "dist_suffix",
            "must not be empty",
            "a non-empty string",
        ));
    }

    // Rule 14: positive-value guards.
    positive_duration("query_timeout", cfg.query_timeout)?;
    positive_bytes("writer.batch_bytes", cfg.writer.batch_bytes)?;
    // Issue #133: a huge value defeats the per-push byte ceiling.
    if cfg.writer.batch_bytes.0 > BATCH_BYTES_CEILING {
        return Err(ceiling_err(
            "writer.batch_bytes",
            BATCH_BYTES_CEILING,
            1,
            "the per-push byte ceiling",
        ));
    }
    positive_u64("writer.batch_ms", cfg.writer.batch_ms)?;
    // Issue #133: a huge age keeps an unsettled push-suppression claim
    // open.
    if cfg.writer.batch_ms > BATCH_MS_CEILING {
        return Err(ceiling_err(
            "writer.batch_ms",
            BATCH_MS_CEILING,
            1,
            "the ageing of an unsettled push-suppression claim",
        ));
    }
    positive_bytes("writer.ingest_queue_bytes", cfg.writer.ingest_queue_bytes)?;
    // Issue #133: a huge queue limit defeats the 429 backpressure guard.
    if cfg.writer.ingest_queue_bytes.0 > INGEST_QUEUE_BYTES_CEILING {
        return Err(ceiling_err(
            "writer.ingest_queue_bytes",
            INGEST_QUEUE_BYTES_CEILING,
            1,
            "the ingest backpressure guard",
        ));
    }
    // Issue #1107: a push takes in up to `batch_bytes`; one larger than the
    // whole queue would be answered "busy" on every try, however empty it is.
    if cfg.writer.ingest_queue_bytes.0 < cfg.writer.batch_bytes.0 {
        return Err(value_err(
            "writer.ingest_queue_bytes",
            "must be at least writer.batch_bytes",
            ">= writer.batch_bytes",
        ));
    }
    // Issue #494: both ends matter, so these are range checks rather than
    // ceiling checks — see `INGEST_DEDUP_WINDOW_FLOOR_MS` and
    // `INGEST_DEDUP_MAX_BYTES_FLOOR` for what each end protects.
    {
        let window_ms =
            u64::try_from(cfg.writer.ingest_dedup_window.0.as_millis()).unwrap_or(u64::MAX);
        if !(INGEST_DEDUP_WINDOW_FLOOR_MS..=INGEST_DEDUP_WINDOW_CEILING_MS).contains(&window_ms) {
            return Err(range_err(
                "writer.ingest_dedup_window",
                window_ms,
                INGEST_DEDUP_WINDOW_FLOOR_MS,
                INGEST_DEDUP_WINDOW_CEILING_MS,
                "ms",
            ));
        }
    }
    if !(INGEST_DEDUP_MAX_BYTES_FLOOR..=INGEST_DEDUP_MAX_BYTES_CEILING)
        .contains(&cfg.writer.ingest_dedup_max_bytes.0)
    {
        return Err(range_err(
            "writer.ingest_dedup_max_bytes",
            cfg.writer.ingest_dedup_max_bytes.0,
            INGEST_DEDUP_MAX_BYTES_FLOOR,
            INGEST_DEDUP_MAX_BYTES_CEILING,
            "bytes",
        ));
    }
    positive_u64("reader.cache_max_series", cfg.reader.cache_max_series)?;
    // Issue #133: a huge cap makes the matched-set cardinality guards
    // unreachable.
    if cfg.reader.cache_max_series > CACHE_MAX_SERIES_CEILING {
        return Err(ceiling_err(
            "reader.cache_max_series",
            CACHE_MAX_SERIES_CEILING,
            1,
            "the series-cardinality guard",
        ));
    }
    positive_u64("reader.promql_max_samples", cfg.reader.promql_max_samples)?;
    // Issue #138: a budget at/near u64::MAX makes the per-query
    // evaluation-sample admission check unreachable — the metrics fetch
    // would drain unbounded row volume before eval.
    if cfg.reader.promql_max_samples > PROMQL_MAX_SAMPLES_CEILING {
        return Err(ceiling_err(
            "reader.promql_max_samples",
            PROMQL_MAX_SAMPLES_CEILING,
            1,
            "the per-query evaluation sample budget",
        ));
    }
    positive_u64("reader.cost_max_series", cfg.reader.cost_max_series)?;
    if cfg.reader.cost_max_series > COST_MAX_SERIES_CEILING {
        return Err(ceiling_err(
            "reader.cost_max_series",
            COST_MAX_SERIES_CEILING,
            1,
            "the limit of a cost answer's series",
        ));
    }
    positive_u64("reader.cost_max_rows_read", cfg.reader.cost_max_rows_read)?;
    positive_u64("reader.carbon_max_series", cfg.reader.carbon_max_series)?;
    if cfg.reader.carbon_max_series > CARBON_MAX_SERIES_CEILING {
        return Err(ceiling_err(
            "reader.carbon_max_series",
            CARBON_MAX_SERIES_CEILING,
            1,
            "the limit of a carbon answer's series",
        ));
    }
    positive_u64(
        "reader.promql_max_metric_fanout",
        cfg.reader.promql_max_metric_fanout,
    )?;
    // Issue #96 (retroactive re-review): reject values above the ceiling so
    // the fan-out guard (metrics/exec.rs, metrics/labels.rs) can never be
    // configured off.
    if cfg.reader.promql_max_metric_fanout > PROMQL_MAX_METRIC_FANOUT_CEILING {
        return Err(value_err(
            "reader.promql_max_metric_fanout",
            "exceeds the maximum fan-out ceiling (1_000_000): a larger value disables the too-broad guard",
            "1..=1000000",
        ));
    }
    // Issue #89 (retroactive re-review): a zero scan budget would reject
    // every regex/negated-`__name__` selector's resolution before it could
    // examine a single cache entry.
    positive_u64(
        "reader.promql_max_cache_scan",
        cfg.reader.promql_max_cache_scan,
    )?;
    // Issue #133: a budget at/near u64::MAX makes `ScanBudgetExceeded`
    // unreachable — an O(resident cache) walk per degraded-path query.
    if cfg.reader.promql_max_cache_scan > PROMQL_MAX_CACHE_SCAN_CEILING {
        return Err(ceiling_err(
            "reader.promql_max_cache_scan",
            PROMQL_MAX_CACHE_SCAN_CEILING,
            1,
            "the cache scan budget",
        ));
    }
    // Issue #82 (retroactive re-review): a zero cap would reject every
    // `info()` query before a single `*_info` series could resolve.
    positive_u64(
        "reader.promql_max_info_series",
        cfg.reader.promql_max_info_series,
    )?;
    // Issue #133: a huge cap makes the info() cardinality backstop
    // unreachable.
    if cfg.reader.promql_max_info_series > PROMQL_MAX_INFO_SERIES_CEILING {
        return Err(ceiling_err(
            "reader.promql_max_info_series",
            PROMQL_MAX_INFO_SERIES_CEILING,
            1,
            "the info() cardinality backstop",
        ));
    }
    positive_bytes(
        "reader.logql_scan_budget_bytes",
        cfg.reader.logql_scan_budget_bytes,
    )?;
    // Issue #133: a huge budget defeats the per-query byte scan guard.
    if cfg.reader.logql_scan_budget_bytes.0 > LOGQL_SCAN_BUDGET_BYTES_CEILING {
        return Err(ceiling_err(
            "reader.logql_scan_budget_bytes",
            LOGQL_SCAN_BUDGET_BYTES_CEILING,
            1,
            "the per-query byte scan budget",
        ));
    }
    // Issue M6-09 plan v3 delta 2: a zero factor would render the stage-3
    // SQL as `LIMIT 0` whenever a pipeline oversamples — silently empty
    // responses. Floor of 1, catching both YAML and env (`0`).
    positive_u64(
        "reader.logql_pipeline_scan_factor",
        u64::from(cfg.reader.logql_pipeline_scan_factor),
    )?;
    // Issue #133: previously unvalidated. ClickHouse treats
    // `max_rows_to_read = 0` as UNLIMITED, so zero would silently disable
    // the trace scan budget — floor and ceiling both enforced.
    positive_u64(
        "reader.traceql_scan_budget_rows",
        cfg.reader.traceql_scan_budget_rows,
    )?;
    if cfg.reader.traceql_scan_budget_rows > TRACEQL_SCAN_BUDGET_ROWS_CEILING {
        return Err(ceiling_err(
            "reader.traceql_scan_budget_rows",
            TRACEQL_SCAN_BUDGET_ROWS_CEILING,
            1,
            "the trace row scan budget",
        ));
    }
    // Issue #398: the three per-surface read memory ceilings. ClickHouse reads
    // `max_memory_usage = 0` as UNLIMITED, so zero would silently remove
    // the bound this issue exists to add and put the surface back on the
    // 500 path. Floor and ceiling enforced on all three.
    positive_u64(
        "reader.logql_read_max_memory_bytes",
        cfg.reader.logql_read_max_memory_bytes,
    )?;
    if cfg.reader.logql_read_max_memory_bytes > LOGQL_READ_MAX_MEMORY_BYTES_CEILING {
        return Err(ceiling_err(
            "reader.logql_read_max_memory_bytes",
            LOGQL_READ_MAX_MEMORY_BYTES_CEILING,
            1,
            "the LogQL read memory guard",
        ));
    }
    positive_u64(
        "reader.logql_max_entries_limit",
        u64::from(cfg.reader.logql_max_entries_limit),
    )?;
    if cfg.reader.logql_max_entries_limit > LOGQL_MAX_ENTRIES_LIMIT_CEILING {
        return Err(ceiling_err(
            "reader.logql_max_entries_limit",
            u64::from(LOGQL_MAX_ENTRIES_LIMIT_CEILING),
            1,
            "the log line limit",
        ));
    }
    positive_u64(
        "reader.promql_read_max_memory_bytes",
        cfg.reader.promql_read_max_memory_bytes,
    )?;
    if cfg.reader.promql_read_max_memory_bytes > PROMQL_READ_MAX_MEMORY_BYTES_CEILING {
        return Err(ceiling_err(
            "reader.promql_read_max_memory_bytes",
            PROMQL_READ_MAX_MEMORY_BYTES_CEILING,
            1,
            "the PromQL read memory guard",
        ));
    }
    positive_u64(
        "reader.traceql_read_max_memory_bytes",
        cfg.reader.traceql_read_max_memory_bytes,
    )?;
    if cfg.reader.traceql_read_max_memory_bytes > TRACEQL_READ_MAX_MEMORY_BYTES_CEILING {
        return Err(ceiling_err(
            "reader.traceql_read_max_memory_bytes",
            TRACEQL_READ_MAX_MEMORY_BYTES_CEILING,
            1,
            "the TraceQL read memory guard",
        ));
    }
    // Issue #182: the metrics by()-series cap is rendered into a
    // `LIMIT {cap + 1}` probe; zero would reject every grouped query and
    // the ceiling keeps `cap + 1` overflow-free.
    // Issue #593 part 2: zero would refuse every `>>` and `<<`; past the
    // spans one trace may hold, no chain can be deeper.
    positive_u64(
        "reader.traceql_max_depth",
        u64::from(cfg.reader.traceql_max_depth),
    )?;
    if u64::from(cfg.reader.traceql_max_depth) > TRACEQL_MAX_DEPTH_CEILING {
        return Err(ceiling_err(
            "reader.traceql_max_depth",
            TRACEQL_MAX_DEPTH_CEILING,
            1,
            "the structural climb bound",
        ));
    }
    positive_u64("reader.traceql_max_series", cfg.reader.traceql_max_series)?;
    if cfg.reader.traceql_max_series > TRACEQL_MAX_SERIES_CEILING {
        return Err(ceiling_err(
            "reader.traceql_max_series",
            TRACEQL_MAX_SERIES_CEILING,
            1,
            "the metrics series cap",
        ));
    }
    // Issue #478: a zero tag lookback would resolve `[now, now]`, which is
    // still one whole UTC day after the day-grain bound — so it would not
    // fail loudly, it would silently mean "today" whatever the operator
    // wrote. Rejecting it keeps the field meaning what it says.
    positive_duration(
        "reader.traceql_tag_lookback",
        cfg.reader.traceql_tag_lookback,
    )?;
    // Issue #18 part 2c: 0 s would turn ClickHouse's lag guard off.
    whole_seconds_in(
        "reader.promql_max_replica_delay",
        cfg.reader.promql_max_replica_delay,
        1,
        3600,
    )?;
    // Issue #101: a zero eval-concurrency bound would admit no eval at all
    // (the semaphore starts with 0 permits — every query would queue
    // forever until the request deadline expires — `503`/`timeout` on the
    // metrics query surface since issue #471).
    positive_u64(
        "reader.query_eval_concurrency",
        cfg.reader.query_eval_concurrency as u64,
    )?;
    // Issue #133: `usize::MAX` exceeds tokio's `Semaphore::MAX_PERMITS`
    // (startup panic); a huge bound disables the eval-concurrency guard.
    if cfg.reader.query_eval_concurrency > QUERY_EVAL_CONCURRENCY_CEILING {
        return Err(ceiling_err(
            "reader.query_eval_concurrency",
            QUERY_EVAL_CONCURRENCY_CEILING as u64,
            1,
            "the eval-concurrency bound (and can panic semaphore construction)",
        ));
    }
    // Issue #74 (M6-11) plan v3 delta 6 (+ v4's slice floor): the live-tail
    // floors. A zero poll interval busy-spins the poll loop; a zero
    // connection cap makes every tail a 429; a zero channel depth is a
    // frame buffer that cannot hold the frame just produced; a zero fetch
    // limit renders `LIMIT 0` (a tail that can never deliver); a zero
    // catch-up slice renders an empty scan window (catch-up never
    // progresses).
    // Issue #821: the profiles read limits. A zero length or lookback
    // refuses or empties every window; a zero ceiling is ClickHouse's
    // "unlimited".
    positive_duration(
        "reader.profiles_max_query_length",
        cfg.reader.profiles_max_query_length,
    )?;
    positive_duration(
        "reader.profiles_max_query_lookback",
        cfg.reader.profiles_max_query_lookback,
    )?;
    positive_u64(
        "reader.profiles_scan_budget_rows",
        cfg.reader.profiles_scan_budget_rows,
    )?;
    positive_u64(
        "reader.profiles_max_tree_nodes",
        cfg.reader.profiles_max_tree_nodes,
    )?;
    positive_u64(
        "reader.profiles_max_result_bytes",
        cfg.reader.profiles_max_result_bytes,
    )?;
    positive_u64(
        "reader.profiles_query_memory_bytes",
        cfg.reader.profiles_query_memory_bytes,
    )?;
    // Issue #823: the flame graph's node counts; the default may not exceed
    // the largest a request may send.
    positive_u64(
        "reader.profiles_max_nodes_default",
        cfg.reader.profiles_max_nodes_default,
    )?;
    positive_u64(
        "reader.profiles_max_nodes_max",
        cfg.reader.profiles_max_nodes_max,
    )?;
    if cfg.reader.profiles_max_nodes_default > cfg.reader.profiles_max_nodes_max {
        return Err(value_err(
            "reader.profiles_max_nodes_default",
            "must not exceed reader.profiles_max_nodes_max",
            "<= reader.profiles_max_nodes_max",
        ));
    }
    positive_duration("reader.tail_poll_interval", cfg.reader.tail_poll_interval)?;
    positive_u64(
        "reader.tail_max_connections",
        cfg.reader.tail_max_connections as u64,
    )?;
    // Issue #133: `usize::MAX` exceeds tokio's `Semaphore::MAX_PERMITS`
    // (startup panic); a huge cap disables the 429 connection guard.
    if cfg.reader.tail_max_connections > TAIL_MAX_CONNECTIONS_CEILING {
        return Err(ceiling_err(
            "reader.tail_max_connections",
            TAIL_MAX_CONNECTIONS_CEILING as u64,
            1,
            "the tail connection cap (and can panic semaphore construction)",
        ));
    }
    // Issue #133: an extreme sample cap unbounds the dropped-entry sample
    // retained under sustained slow-consumer drops. `0` stays accepted —
    // totals-only mode (exact cumulative count, empty sample).
    if cfg.reader.tail_max_entries_per_frame > TAIL_MAX_ENTRIES_PER_FRAME_CEILING {
        return Err(ceiling_err(
            "reader.tail_max_entries_per_frame",
            TAIL_MAX_ENTRIES_PER_FRAME_CEILING as u64,
            0,
            "the dropped-entry sample bound",
        ));
    }
    positive_u64(
        "reader.tail_channel_depth",
        cfg.reader.tail_channel_depth as u64,
    )?;
    // Issue #133: a huge depth is an unbounded frame queue under a slow
    // WebSocket consumer — the eviction guard never fires.
    if cfg.reader.tail_channel_depth > TAIL_CHANNEL_DEPTH_CEILING {
        return Err(ceiling_err(
            "reader.tail_channel_depth",
            TAIL_CHANNEL_DEPTH_CEILING as u64,
            1,
            "the frame-buffer eviction bound",
        ));
    }
    positive_u64(
        "reader.tail_max_fetch_limit",
        u64::from(cfg.reader.tail_max_fetch_limit),
    )?;
    // Issue #133: `u32::MAX` makes the pre-SQL clamp inert (a per-poll
    // `LIMIT 4294967295`).
    if cfg.reader.tail_max_fetch_limit > TAIL_MAX_FETCH_LIMIT_CEILING {
        return Err(ceiling_err(
            "reader.tail_max_fetch_limit",
            u64::from(TAIL_MAX_FETCH_LIMIT_CEILING),
            1,
            "the per-poll fetch clamp",
        ));
    }
    positive_duration("reader.tail_catchup_slice", cfg.reader.tail_catchup_slice)?;
    // Issue #778: a tenant's share of the read cache, in percent.
    let share = cfg.reader.read_cache_tenant_share;
    if !(1..=100).contains(&share) {
        return Err(range_err(
            "reader.read_cache_tenant_share",
            u64::from(share),
            1,
            100,
            "percent",
        ));
    }
    // Issue #917: the peer list and the recent store.
    validate_peers(cfg)?;
    if cfg.memory_limit_bytes.is_some_and(|limit| limit.0 == 0) {
        return Err(value_err(
            "memory_limit_bytes",
            "must be at least 1; leave it out to use the machine's limit",
            ">= 1",
        ));
    }
    if cfg.reader.recent_request_warn_bytes.0 == 0 {
        return Err(value_err(
            "reader.recent_request_warn_bytes",
            "must be at least 1",
            ">= 1",
        ));
    }
    if cfg.reader.recent_request_limit_bytes.0 < cfg.reader.recent_request_warn_bytes.0 {
        return Err(value_err(
            "reader.recent_request_limit_bytes",
            "must be at least reader.recent_request_warn_bytes",
            ">= reader.recent_request_warn_bytes",
        ));
    }
    if cfg.reader.peer_max_concurrent == 0 {
        return Err(value_err(
            "reader.peer_max_concurrent",
            "must be at least 1",
            ">= 1",
        ));
    }
    if cfg.reader.recent_max_concurrent == 0 {
        return Err(value_err(
            "reader.recent_max_concurrent",
            "must be at least 1",
            ">= 1",
        ));
    }
    positive_duration("log_rollup_resolution", cfg.log_rollup_resolution)?;
    positive_duration("ruler.poll_interval", cfg.ruler.poll_interval)?;
    positive_bytes("ruler.max_result_bytes", cfg.ruler.max_result_bytes)?;

    // Issue #114: consistency guards. `insert_quorum_timeout` must be
    // positive, and — when quorum is enabled — must not exceed
    // `query_timeout`, which bounds the whole insert (both the client tokio
    // deadline and the server `max_execution_time`); a larger quorum wait
    // could never be observed, the insert deadline fires first. These
    // config-layer guards are defense-in-depth with better-located
    // `ConfigError::Value{field}` messages; authoritative enforcement lives
    // in `pulsus_clickhouse::ConsistencyConfig::validate_for_deadline`. The
    // cross-field rule is inert when `insert_quorum == 0` (off).
    positive_duration(
        "clickhouse.insert_quorum_timeout",
        cfg.clickhouse.insert_quorum_timeout,
    )?;
    if cfg.clickhouse.insert_quorum > 0
        && cfg.clickhouse.insert_quorum_timeout.0 > cfg.query_timeout.0
    {
        return Err(value_err(
            "clickhouse.insert_quorum_timeout",
            "must not exceed query_timeout when insert_quorum is enabled: the insert \
             deadline (query_timeout) preempts the quorum wait",
            "<= query_timeout",
        ));
    }

    // Issue #114 (code review round 1, finding 2): `insert_quorum == 1` is a
    // silent no-op in ClickHouse — quorum writes are disabled below 2, so a
    // config asking for a 1-replica quorum promises a guarantee that is never
    // applied. Reject it: `0` disables quorum, `>= 2` is an active quorum.
    if cfg.clickhouse.insert_quorum == 1 {
        return Err(value_err(
            "clickhouse.insert_quorum",
            "1 is a silent no-op in ClickHouse (quorum writes are disabled below \
             2): use 0 to disable quorum, or >= 2 for an active quorum",
            "0 (off) or >= 2",
        ));
    }

    // Issue #114 (code review round 1, finding 1): `select_sequential_consistency`
    // (read-your-writes) only holds when quorum inserts are enabled AND
    // non-parallel — ClickHouse cannot deliver the guarantee with parallel
    // quorum or quorum off. Reject the combination fail-fast rather than
    // silently forcing `insert_quorum_parallel = false`, so the operator's
    // stated intent and the delivered behaviour never diverge.
    if cfg.clickhouse.select_sequential_consistency
        && (cfg.clickhouse.insert_quorum == 0 || cfg.clickhouse.insert_quorum_parallel)
    {
        return Err(value_err(
            "clickhouse.select_sequential_consistency",
            "read-your-writes requires quorum inserts enabled and non-parallel: set \
             clickhouse.insert_quorum >= 2 and clickhouse.insert_quorum_parallel = false, \
             or disable clickhouse.select_sequential_consistency",
            "insert_quorum >= 2 and insert_quorum_parallel = false",
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        assert!(validate(&Config::default()).is_ok());
    }

    #[test]
    fn zero_port_is_rejected() {
        let cfg = Config {
            port: 0,
            ..Config::default()
        };
        assert!(matches!(validate(&cfg), Err(ConfigError::Value { field, .. }) if field == "port"));
    }

    #[test]
    fn zero_clickhouse_port_is_rejected() {
        let mut cfg = Config::default();
        cfg.clickhouse.port = 0;
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn zero_clickhouse_http_port_is_rejected() {
        let mut cfg = Config::default();
        cfg.clickhouse.http_port = 0;
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn zero_pool_size_is_rejected() {
        let mut cfg = Config::default();
        cfg.clickhouse.pool_size = 0;
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn native_clickhouse_proto_is_rejected_citing_adr_0001() {
        let mut cfg = Config::default();
        cfg.clickhouse.proto = ChProto::Native;
        let err = validate(&cfg).expect_err("native must be rejected at startup");
        match &err {
            ConfigError::Value { field, msg, .. } => {
                assert_eq!(field, "clickhouse.proto");
                assert!(
                    msg.contains("ADR 0001"),
                    "error must cite ADR 0001, got: {msg}"
                );
            }
            other => panic!("expected ConfigError::Value, got {other:?}"),
        }
    }

    #[test]
    fn default_config_proto_is_http_and_passes_validation() {
        // The default deployment (docs/configuration.md §2) must be
        // startup-valid: `native` is rejected, but the default is `Http`.
        assert_eq!(Config::default().clickhouse.proto, ChProto::Http);
        assert!(validate(&Config::default()).is_ok());
    }

    #[test]
    fn one_sided_auth_user_only_is_a_hard_error() {
        let cfg = Config {
            auth_user: Some("alice".to_string()),
            ..Config::default()
        };
        assert!(
            matches!(validate(&cfg), Err(ConfigError::Value { field, .. }) if field == "auth_password")
        );
    }

    #[test]
    fn one_sided_auth_password_only_is_a_hard_error() {
        let cfg = Config {
            auth_password: Some(crate::secret::Secret::new("hunter2")),
            ..Config::default()
        };
        assert!(
            matches!(validate(&cfg), Err(ConfigError::Value { field, .. }) if field == "auth_user")
        );
    }

    /// Issue #746: the admin pair defaults to `admin` / `admin`, so the
    /// admin UI is always mounted, and either half set alone keeps the
    /// other's default.
    #[test]
    fn the_admin_pair_defaults_to_admin_and_either_half_overrides_alone() {
        let cfg = Config::default();
        assert_eq!(cfg.admin_user.as_deref(), Some("admin"));
        assert_eq!(
            cfg.admin_password.as_ref().map(|s| s.expose()),
            Some("admin")
        );
        assert!(cfg.admin_password_is_default());
        assert!(validate(&cfg).is_ok());
        let user_only = Config {
            admin_user: Some("root".to_string()),
            ..Config::default()
        };
        assert!(validate(&user_only).is_ok(), "the user alone");
        assert!(user_only.admin_password_is_default());
        let password_only = Config {
            admin_password: Some(crate::secret::Secret::new("toor")),
            ..Config::default()
        };
        assert!(validate(&password_only).is_ok(), "the password alone");
        assert!(!password_only.admin_password_is_default());
    }

    #[test]
    fn both_auth_fields_set_is_valid() {
        let cfg = Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(crate::secret::Secret::new("hunter2")),
            ..Config::default()
        };
        assert!(validate(&cfg).is_ok());
    }

    /// Issue #174 Rule 16: cert without key is rejected naming the
    /// *missing* field (fail closed, the Rule-12 shape).
    #[test]
    fn one_sided_tls_cert_only_is_a_hard_error() {
        let cfg = Config {
            tls_cert: Some("/etc/pulsus/server.crt".to_string()),
            ..Config::default()
        };
        assert!(
            matches!(validate(&cfg), Err(ConfigError::Value { field, .. }) if field == "tls_key")
        );
    }

    /// Issue #174 Rule 16: key without cert is rejected naming the
    /// *missing* field.
    #[test]
    fn one_sided_tls_key_only_is_a_hard_error() {
        let cfg = Config {
            tls_key: Some("/etc/pulsus/server.key".to_string()),
            ..Config::default()
        };
        assert!(
            matches!(validate(&cfg), Err(ConfigError::Value { field, .. }) if field == "tls_cert")
        );
    }

    /// Issue #174: both paths set passes `validate()` regardless of what
    /// (if anything) exists at those paths — the pairing rule is I/O-free
    /// (no filesystem I/O in this file); readability/PEM errors are owned by
    /// the pre-bind loader in `pulsus-server::serve::run`.
    #[test]
    fn both_tls_fields_set_is_valid_without_touching_the_filesystem() {
        let cfg = Config {
            tls_cert: Some("/nonexistent/path/server.crt".to_string()),
            tls_key: Some("/nonexistent/path/server.key".to_string()),
            ..Config::default()
        };
        assert!(validate(&cfg).is_ok());
    }

    #[test]
    fn empty_dist_suffix_is_rejected() {
        let cfg = Config {
            dist_suffix: String::new(),
            ..Config::default()
        };
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn zero_query_timeout_is_rejected() {
        let cfg = Config {
            query_timeout: HumanDuration(std::time::Duration::ZERO),
            ..Config::default()
        };
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn zero_writer_batch_bytes_is_rejected() {
        let mut cfg = Config::default();
        cfg.writer.batch_bytes = ByteSize(0);
        assert!(validate(&cfg).is_err());
    }

    /// Issue M6-09 plan v3 delta 2 / AC9(iii): a zero pipeline scan
    /// factor — from YAML or env — is rejected as `ConfigError::Value`
    /// naming the field (a zero factor would render `LIMIT 0`), and the
    /// container default is 10.
    #[test]
    fn zero_logql_pipeline_scan_factor_is_rejected_and_the_default_is_10() {
        assert_eq!(Config::default().reader.logql_pipeline_scan_factor, 10);
        let mut cfg = Config::default();
        cfg.reader.logql_pipeline_scan_factor = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.logql_pipeline_scan_factor");
            }
            other => panic!("expected a Value error for the zero factor, got {other:?}"),
        }
    }

    /// Issue #85 (M6-08c): the name-less-selector fan-out cap follows the
    /// sibling u64 caps' validation shape — zero is an invalid value,
    /// rejected at config load, and the documented default is the
    /// adjudicated 1000.
    #[test]
    fn zero_promql_max_metric_fanout_is_rejected_and_the_default_is_1000() {
        assert_eq!(Config::default().reader.promql_max_metric_fanout, 1_000);
        let mut cfg = Config::default();
        cfg.reader.promql_max_metric_fanout = 0;
        assert!(validate(&cfg).is_err());
    }

    /// Issue #96 (retroactive re-review): a `promql_max_metric_fanout` at
    /// or near `u64::MAX` makes the returned-row/group-count fan-out
    /// guards (`metrics/exec.rs`, `metrics/labels.rs`) unreachable —
    /// silently disabling them. Config load must reject anything above
    /// the ceiling while still accepting the ceiling itself and the
    /// documented default.
    #[test]
    fn promql_max_metric_fanout_ceiling_rejects_absurd_and_accepts_the_max() {
        let mut cfg = Config::default();
        cfg.reader.promql_max_metric_fanout = u64::MAX;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.promql_max_metric_fanout");
            }
            other => panic!("expected a Value error for u64::MAX, got {other:?}"),
        }

        cfg.reader.promql_max_metric_fanout = PROMQL_MAX_METRIC_FANOUT_CEILING + 1;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.promql_max_metric_fanout");
            }
            other => panic!("expected a Value error for ceiling+1, got {other:?}"),
        }

        cfg.reader.promql_max_metric_fanout = PROMQL_MAX_METRIC_FANOUT_CEILING;
        assert!(validate(&cfg).is_ok());

        cfg.reader.promql_max_metric_fanout = 1_000;
        assert!(validate(&cfg).is_ok());
    }

    /// Issue #133 shared boundary harness: the knob's native-type MAX and
    /// ceiling+1 are both rejected as `ConfigError::Value` naming exactly
    /// `field`; the ceiling itself and the container default are accepted.
    /// Each per-knob test below fails if its range check is removed.
    fn assert_ceiling_boundary(
        field: &str,
        set: impl Fn(&mut Config, u64),
        native_max: u64,
        ceiling: u64,
    ) {
        for bad in [native_max, ceiling + 1] {
            let mut cfg = Config::default();
            set(&mut cfg, bad);
            match validate(&cfg) {
                Err(ConfigError::Value { field: got, .. }) => {
                    assert_eq!(got, field, "wrong field named for {field} at {bad}");
                }
                other => panic!("{field} at {bad}: expected a Value error, got {other:?}"),
            }
        }
        let mut cfg = Config::default();
        set(&mut cfg, ceiling);
        assert!(
            validate(&cfg).is_ok(),
            "{field} must accept its ceiling ({ceiling})"
        );
        assert!(
            validate(&Config::default()).is_ok(),
            "{field}: the container default must stay accepted"
        );
    }

    #[test]
    fn pool_size_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "clickhouse.pool_size",
            |c, v| c.clickhouse.pool_size = v as u32,
            u64::from(u32::MAX),
            u64::from(POOL_SIZE_CEILING),
        );
    }

    #[test]
    fn batch_bytes_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "writer.batch_bytes",
            |config, bytes| {
                config.writer.batch_bytes = ByteSize(bytes);
                config.writer.ingest_queue_bytes = ByteSize(INGEST_QUEUE_BYTES_CEILING);
            },
            u64::MAX,
            BATCH_BYTES_CEILING,
        );
    }

    #[test]
    fn batch_ms_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "writer.batch_ms",
            |c, v| c.writer.batch_ms = v,
            u64::MAX,
            BATCH_MS_CEILING,
        );
    }

    /// Issue #603: each of the five metrics landing dials resolves to its
    /// documented default, is accepted at both ends of its range, and is
    /// rejected one step outside each end naming its own field. A knob with
    /// no range check accepts the out-of-range value and fails here.
    #[test]
    fn the_metrics_landing_dials_reject_both_sides_and_accept_both_ends() {
        let defaults = Config::default();
        assert_eq!(defaults.metrics_dedup_window, 10_000);
        assert_eq!(defaults.writer.metrics_landing_retries, 3);
        assert_eq!(defaults.writer.metrics_landing_inserters, 4);
        assert_eq!(defaults.writer.metrics_landing_max_rows, 1_048_576);
        assert!(validate(&defaults).is_ok());

        // (field, setter, bad values, good values)
        type Set = fn(&mut Config, u64);
        let cases: [(&str, Set, Vec<u64>, Vec<u64>); 4] = [
            (
                "metrics_dedup_window",
                |c, v| c.metrics_dedup_window = v,
                vec![
                    METRICS_DEDUP_WINDOW_FLOOR - 1,
                    METRICS_DEDUP_WINDOW_CEILING + 1,
                ],
                vec![METRICS_DEDUP_WINDOW_FLOOR, METRICS_DEDUP_WINDOW_CEILING],
            ),
            (
                "writer.metrics_landing_retries",
                |c, v| c.writer.metrics_landing_retries = v as u32,
                vec![u64::from(METRICS_LANDING_RETRIES_CEILING) + 1],
                // Zero is meaningful here: never resend.
                vec![0, u64::from(METRICS_LANDING_RETRIES_CEILING)],
            ),
            (
                "writer.metrics_landing_inserters",
                |c, v| c.writer.metrics_landing_inserters = v as u32,
                vec![0, u64::from(METRICS_LANDING_INSERTERS_CEILING) + 1],
                vec![
                    u64::from(METRICS_LANDING_INSERTERS_FLOOR),
                    u64::from(METRICS_LANDING_INSERTERS_CEILING),
                ],
            ),
            (
                "writer.metrics_landing_max_rows",
                |c, v| c.writer.metrics_landing_max_rows = v,
                vec![
                    METRICS_LANDING_MAX_ROWS_FLOOR - 1,
                    METRICS_LANDING_MAX_ROWS_CEILING + 1,
                ],
                vec![
                    METRICS_LANDING_MAX_ROWS_FLOOR,
                    METRICS_LANDING_MAX_ROWS_CEILING,
                ],
            ),
        ];

        for (name, set, bad, good) in cases {
            for value in bad {
                let mut cfg = Config::default();
                set(&mut cfg, value);
                match validate(&cfg) {
                    Err(ConfigError::Value { field, .. }) => {
                        assert_eq!(field, name, "{name} at {value}");
                    }
                    other => panic!("{name} at {value}: expected a Value error, got {other:?}"),
                }
            }
            for value in good {
                let mut cfg = Config::default();
                set(&mut cfg, value);
                assert!(validate(&cfg).is_ok(), "{name} at {value} must be accepted");
            }
        }
    }

    /// **T34.** Each of the five logs landing dials resolves to its
    /// documented default, is accepted at both ends of its range, and is
    /// rejected one step outside each end naming its own field. A knob with no
    /// range check accepts the out-of-range value and fails here.
    ///
    /// Every range is the metrics key's, and the row ceiling's **has to be**:
    /// the block-overhead figure the charge adds prices the insert's settings
    /// text at the largest accepted ceiling, so an identical range is what
    /// lets that figure be cited rather than recomputed.
    #[test]
    fn the_logs_landing_dials_reject_both_sides_and_accept_both_ends() {
        let defaults = Config::default();
        assert_eq!(defaults.log_dedup_window, 10_000);
        assert_eq!(defaults.writer.log_landing_retries, 3);
        assert_eq!(defaults.writer.log_landing_inserters, 4);
        assert_eq!(defaults.writer.log_landing_max_rows, 1_048_576);
        assert!(validate(&defaults).is_ok());

        // (field, setter, bad values, good values)
        type Set = fn(&mut Config, u64);
        let cases: [(&str, Set, Vec<u64>, Vec<u64>); 4] = [
            (
                "log_dedup_window",
                |c, v| c.log_dedup_window = v,
                vec![LOG_DEDUP_WINDOW_FLOOR - 1, LOG_DEDUP_WINDOW_CEILING + 1],
                vec![LOG_DEDUP_WINDOW_FLOOR, LOG_DEDUP_WINDOW_CEILING],
            ),
            (
                "writer.log_landing_retries",
                |c, v| c.writer.log_landing_retries = v as u32,
                vec![u64::from(LOG_LANDING_RETRIES_CEILING) + 1],
                // Zero is meaningful here: never resend.
                vec![0, u64::from(LOG_LANDING_RETRIES_CEILING)],
            ),
            (
                "writer.log_landing_inserters",
                |c, v| c.writer.log_landing_inserters = v as u32,
                vec![0, u64::from(LOG_LANDING_INSERTERS_CEILING) + 1],
                vec![
                    u64::from(LOG_LANDING_INSERTERS_FLOOR),
                    u64::from(LOG_LANDING_INSERTERS_CEILING),
                ],
            ),
            (
                "writer.log_landing_max_rows",
                |c, v| c.writer.log_landing_max_rows = v,
                vec![
                    LOG_LANDING_MAX_ROWS_FLOOR - 1,
                    LOG_LANDING_MAX_ROWS_CEILING + 1,
                ],
                vec![LOG_LANDING_MAX_ROWS_FLOOR, LOG_LANDING_MAX_ROWS_CEILING],
            ),
        ];

        for (name, set, bad, good) in cases {
            for value in bad {
                let mut cfg = Config::default();
                set(&mut cfg, value);
                match validate(&cfg) {
                    Err(ConfigError::Value { field, .. }) => {
                        assert_eq!(field, name, "{name} at {value}");
                    }
                    other => panic!("{name} at {value}: expected a Value error, got {other:?}"),
                }
            }
            for value in good {
                let mut cfg = Config::default();
                set(&mut cfg, value);
                assert!(validate(&cfg).is_ok(), "{name} at {value} must be accepted");
            }
        }
    }

    /// Each of the five traces landing dials resolves to the default this
    /// design names, is accepted at both ends of its range, and is rejected
    /// one step outside each end naming its own field. A key with no range
    /// check accepts the out-of-range value and fails here.
    ///
    /// Every range is the two shipped signals' keys', and the row ceiling's
    /// **has to be**: the block-overhead figure the charge adds prices the
    /// insert's settings text at the largest accepted ceiling, so an
    /// identical range is what lets that figure be cited rather than
    /// recomputed.
    #[test]
    fn the_trace_landing_dials_reject_both_sides_and_accept_both_ends() {
        let defaults = Config::default();
        assert_eq!(defaults.trace_dedup_window, 10_000);
        assert_eq!(defaults.profile_dedup_window, 10_000);
        assert_eq!(defaults.writer.trace_landing_retries, 3);
        assert_eq!(defaults.writer.trace_landing_inserters, 4);
        assert_eq!(defaults.writer.trace_landing_max_rows, 1_048_576);
        assert_eq!(defaults.writer.profile_landing_retries, 3);
        assert_eq!(defaults.writer.profile_landing_inserters, 4);
        assert_eq!(defaults.writer.profile_landing_max_rows, 1_048_576);
        assert_eq!(
            defaults.writer.profile_max_body_bytes,
            ByteSize(268_435_456)
        );
        assert!(validate(&defaults).is_ok());

        // (field, setter, bad values, good values)
        type Set = fn(&mut Config, u64);
        let cases: [(&str, Set, Vec<u64>, Vec<u64>); 8] = [
            (
                "trace_dedup_window",
                |c, v| c.trace_dedup_window = v,
                vec![TRACE_DEDUP_WINDOW_FLOOR - 1, TRACE_DEDUP_WINDOW_CEILING + 1],
                vec![TRACE_DEDUP_WINDOW_FLOOR, TRACE_DEDUP_WINDOW_CEILING],
            ),
            // Issue #813: the profiles write path's window.
            (
                "profile_dedup_window",
                |c, v| c.profile_dedup_window = v,
                vec![0, 1_000_001],
                vec![1, 1_000_000],
            ),
            (
                "writer.trace_landing_retries",
                |c, v| c.writer.trace_landing_retries = v as u32,
                vec![u64::from(TRACE_LANDING_RETRIES_CEILING) + 1],
                // Zero is meaningful here: never resend.
                vec![0, u64::from(TRACE_LANDING_RETRIES_CEILING)],
            ),
            (
                "writer.trace_landing_inserters",
                |c, v| c.writer.trace_landing_inserters = v as u32,
                vec![0, u64::from(TRACE_LANDING_INSERTERS_CEILING) + 1],
                vec![
                    u64::from(TRACE_LANDING_INSERTERS_FLOOR),
                    u64::from(TRACE_LANDING_INSERTERS_CEILING),
                ],
            ),
            (
                "writer.trace_landing_max_rows",
                |c, v| c.writer.trace_landing_max_rows = v,
                vec![
                    TRACE_LANDING_MAX_ROWS_FLOOR - 1,
                    TRACE_LANDING_MAX_ROWS_CEILING + 1,
                ],
                vec![TRACE_LANDING_MAX_ROWS_FLOOR, TRACE_LANDING_MAX_ROWS_CEILING],
            ),
            (
                "writer.profile_landing_retries",
                |c, v| c.writer.profile_landing_retries = v as u32,
                vec![u64::from(PROFILE_LANDING_RETRIES_CEILING) + 1],
                vec![0, u64::from(PROFILE_LANDING_RETRIES_CEILING)],
            ),
            (
                "writer.profile_landing_inserters",
                |c, v| c.writer.profile_landing_inserters = v as u32,
                vec![0, u64::from(PROFILE_LANDING_INSERTERS_CEILING) + 1],
                vec![
                    u64::from(PROFILE_LANDING_INSERTERS_FLOOR),
                    u64::from(PROFILE_LANDING_INSERTERS_CEILING),
                ],
            ),
            (
                "writer.profile_landing_max_rows",
                |c, v| c.writer.profile_landing_max_rows = v,
                vec![
                    PROFILE_LANDING_MAX_ROWS_FLOOR - 1,
                    PROFILE_LANDING_MAX_ROWS_CEILING + 1,
                ],
                vec![
                    PROFILE_LANDING_MAX_ROWS_FLOOR,
                    PROFILE_LANDING_MAX_ROWS_CEILING,
                ],
            ),
        ];

        for (name, set, bad, good) in cases {
            for value in bad {
                let mut cfg = Config::default();
                set(&mut cfg, value);
                match validate(&cfg) {
                    Err(ConfigError::Value { field, .. }) => {
                        assert_eq!(field, name, "{name} at {value}");
                    }
                    other => panic!("{name} at {value}: expected a Value error, got {other:?}"),
                }
            }
            for value in good {
                let mut cfg = Config::default();
                set(&mut cfg, value);
                assert!(validate(&cfg).is_ok(), "{name} at {value} must be accepted");
            }
        }
    }

    /// The logs row ceiling's accepted range is the metrics one's, exactly.
    /// It is what lets one block-overhead derivation serve both signals: the
    /// settings-text term is computed at the largest accepted ceiling.
    #[test]
    fn both_landing_row_ceilings_share_one_accepted_range() {
        assert_eq!(LOG_LANDING_MAX_ROWS_FLOOR, METRICS_LANDING_MAX_ROWS_FLOOR);
        assert_eq!(
            LOG_LANDING_MAX_ROWS_CEILING,
            METRICS_LANDING_MAX_ROWS_CEILING
        );
    }

    /// Issue #494: the suppression window is a two-sided range, so both
    /// ends are asserted — one millisecond under the floor and one over the
    /// ceiling are rejected naming the field, and both ends themselves plus
    /// the documented default (5m) are accepted. Fails if either half of the
    /// range check is removed.
    #[test]
    fn ingest_dedup_window_rejects_both_sides_and_accepts_both_ends() {
        assert_eq!(
            Config::default().writer.ingest_dedup_window,
            HumanDuration(std::time::Duration::from_secs(300))
        );
        for bad_ms in [
            0,
            INGEST_DEDUP_WINDOW_FLOOR_MS - 1,
            INGEST_DEDUP_WINDOW_CEILING_MS + 1,
        ] {
            let mut cfg = Config::default();
            cfg.writer.ingest_dedup_window =
                HumanDuration(std::time::Duration::from_millis(bad_ms));
            match validate(&cfg) {
                Err(ConfigError::Value { field, .. }) => {
                    assert_eq!(field, "writer.ingest_dedup_window", "at {bad_ms} ms");
                }
                other => panic!("{bad_ms} ms: expected a Value error, got {other:?}"),
            }
        }
        for ok_ms in [INGEST_DEDUP_WINDOW_FLOOR_MS, INGEST_DEDUP_WINDOW_CEILING_MS] {
            let mut cfg = Config::default();
            cfg.writer.ingest_dedup_window = HumanDuration(std::time::Duration::from_millis(ok_ms));
            assert!(validate(&cfg).is_ok(), "{ok_ms} ms must be accepted");
        }
        assert!(validate(&Config::default()).is_ok());
    }

    /// Issue #494: the index byte bound is likewise two-sided — the index
    /// reserves its collections at construction, so a value under the floor
    /// buys a claim table too small to remember a retry, and one over the
    /// ceiling is memory the writer cannot spare.
    #[test]
    fn ingest_dedup_max_bytes_rejects_both_sides_and_accepts_both_ends() {
        assert_eq!(
            Config::default().writer.ingest_dedup_max_bytes,
            ByteSize(16 * 1024 * 1024)
        );
        for bad in [
            0,
            INGEST_DEDUP_MAX_BYTES_FLOOR - 1,
            INGEST_DEDUP_MAX_BYTES_CEILING + 1,
            u64::MAX,
        ] {
            let mut cfg = Config::default();
            cfg.writer.ingest_dedup_max_bytes = ByteSize(bad);
            match validate(&cfg) {
                Err(ConfigError::Value { field, .. }) => {
                    assert_eq!(field, "writer.ingest_dedup_max_bytes", "at {bad} bytes");
                }
                other => panic!("{bad} bytes: expected a Value error, got {other:?}"),
            }
        }
        for ok in [INGEST_DEDUP_MAX_BYTES_FLOOR, INGEST_DEDUP_MAX_BYTES_CEILING] {
            let mut cfg = Config::default();
            cfg.writer.ingest_dedup_max_bytes = ByteSize(ok);
            assert!(validate(&cfg).is_ok(), "{ok} bytes must be accepted");
        }
        assert!(validate(&Config::default()).is_ok());
    }

    /// Issue #1107: a push of the largest accepted size must fit an empty
    /// queue, or it is answered "busy" for ever.
    #[test]
    fn an_ingest_queue_smaller_than_the_largest_push_is_refused() {
        let mut config = Config::default();
        config.writer.batch_bytes = ByteSize(1000);
        config.writer.ingest_queue_bytes = ByteSize(999);
        match validate(&config) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "writer.ingest_queue_bytes");
            }
            other => panic!("a queue below one push must be refused, got {other:?}"),
        }
        config.writer.ingest_queue_bytes = ByteSize(1000);
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn ingest_queue_bytes_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "writer.ingest_queue_bytes",
            |c, v| c.writer.ingest_queue_bytes = ByteSize(v),
            u64::MAX,
            INGEST_QUEUE_BYTES_CEILING,
        );
    }

    #[test]
    fn cache_max_series_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.cache_max_series",
            |c, v| c.reader.cache_max_series = v,
            u64::MAX,
            CACHE_MAX_SERIES_CEILING,
        );
    }

    /// Issue #138: the evaluation sample budget follows the sibling
    /// count-knob validation shape — zero is rejected (a zero budget
    /// admits no sample at all), and the #133-class ceiling rejects
    /// `u64::MAX`/ceiling+1 while the ceiling itself and the documented
    /// default (50_000_000) stay accepted.
    #[test]
    fn promql_max_samples_rejects_zero_and_the_absurd_and_accepts_the_max() {
        assert_eq!(Config::default().reader.promql_max_samples, 50_000_000);
        let mut cfg = Config::default();
        cfg.reader.promql_max_samples = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.promql_max_samples");
            }
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        assert_ceiling_boundary(
            "reader.promql_max_samples",
            |c, v| c.reader.promql_max_samples = v,
            u64::MAX,
            PROMQL_MAX_SAMPLES_CEILING,
        );
    }

    #[test]
    fn cost_max_series_is_at_most_a_million() {
        assert_ceiling_boundary(
            "reader.cost_max_series",
            |config, series| config.reader.cost_max_series = series,
            u64::MAX,
            COST_MAX_SERIES_CEILING,
        );
    }

    #[test]
    fn carbon_max_series_is_at_most_a_million() {
        assert_ceiling_boundary(
            "reader.carbon_max_series",
            |config, series| config.reader.carbon_max_series = series,
            u64::MAX,
            CARBON_MAX_SERIES_CEILING,
        );
    }

    #[test]
    fn promql_max_cache_scan_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.promql_max_cache_scan",
            |c, v| c.reader.promql_max_cache_scan = v,
            u64::MAX,
            PROMQL_MAX_CACHE_SCAN_CEILING,
        );
    }

    #[test]
    fn promql_max_info_series_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.promql_max_info_series",
            |c, v| c.reader.promql_max_info_series = v,
            u64::MAX,
            PROMQL_MAX_INFO_SERIES_CEILING,
        );
    }

    #[test]
    fn logql_scan_budget_bytes_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.logql_scan_budget_bytes",
            |c, v| c.reader.logql_scan_budget_bytes = ByteSize(v),
            u64::MAX,
            LOGQL_SCAN_BUDGET_BYTES_CEILING,
        );
    }

    /// Issue #133 AC2: `traceql_scan_budget_rows` was previously
    /// UNVALIDATED — `0` loaded fine and flowed verbatim into ClickHouse
    /// `max_rows_to_read`, whose `0` means *unlimited* (a silently
    /// disabled scan budget). Both the new floor and the ceiling reject.
    #[test]
    fn traceql_scan_budget_rows_rejects_zero_and_the_absurd_and_accepts_the_max() {
        let mut cfg = Config::default();
        cfg.reader.traceql_scan_budget_rows = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.traceql_scan_budget_rows");
            }
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        assert_ceiling_boundary(
            "reader.traceql_scan_budget_rows",
            |c, v| c.reader.traceql_scan_budget_rows = v,
            u64::MAX,
            TRACEQL_SCAN_BUDGET_ROWS_CEILING,
        );
    }

    /// Issue #593 part 2: the structural climb bound. Zero would refuse
    /// every `>>` and `<<`; past the 10,000 spans one trace is hydrated to,
    /// no chain is deeper.
    #[test]
    fn traceql_max_depth_rejects_zero_and_past_the_ceiling() {
        let mut cfg = Config::default();
        assert_eq!(cfg.reader.traceql_max_depth, 64, "the default");
        cfg.reader.traceql_max_depth = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => assert_eq!(field, "reader.traceql_max_depth"),
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        let mut cfg = Config::default();
        cfg.reader.traceql_max_depth = 1;
        assert!(validate(&cfg).is_ok(), "1 is the accepted floor");
        assert_ceiling_boundary(
            "reader.traceql_max_depth",
            |c, v| c.reader.traceql_max_depth = u32::try_from(v).expect("fits"),
            u64::from(u32::MAX),
            TRACEQL_MAX_DEPTH_CEILING,
        );
    }

    /// Issue #398 AC X1: the three per-surface read memory ceilings share
    /// the generator guard's shape — `max_memory_usage = 0` is
    /// ClickHouse-unlimited, so zero is a silently disabled bound and the
    /// surface falls back to the 500 this issue removes.
    #[test]
    fn logql_read_max_memory_bytes_rejects_zero_and_the_absurd_and_accepts_the_max() {
        let mut cfg = Config::default();
        cfg.reader.logql_read_max_memory_bytes = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.logql_read_max_memory_bytes");
            }
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        assert_ceiling_boundary(
            "reader.logql_read_max_memory_bytes",
            |c, v| c.reader.logql_read_max_memory_bytes = v,
            u64::MAX,
            LOGQL_READ_MAX_MEMORY_BYTES_CEILING,
        );
    }

    /// Issue #1025: 5000 by default; zero would leave no accepted `limit`
    /// for a log query, so it is refused as the other reader settings are.
    #[test]
    fn logql_max_entries_limit_is_5000_rejects_zero_and_accepts_the_max() {
        assert_eq!(Config::default().reader.logql_max_entries_limit, 5_000);
        let mut cfg = Config::default();
        cfg.reader.logql_max_entries_limit = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.logql_max_entries_limit");
            }
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        assert_ceiling_boundary(
            "reader.logql_max_entries_limit",
            |cfg, value| {
                cfg.reader.logql_max_entries_limit = u32::try_from(value).unwrap_or(u32::MAX)
            },
            u64::from(u32::MAX),
            u64::from(LOGQL_MAX_ENTRIES_LIMIT_CEILING),
        );
    }

    #[test]
    fn promql_read_max_memory_bytes_rejects_zero_and_the_absurd_and_accepts_the_max() {
        let mut cfg = Config::default();
        cfg.reader.promql_read_max_memory_bytes = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.promql_read_max_memory_bytes");
            }
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        assert_ceiling_boundary(
            "reader.promql_read_max_memory_bytes",
            |c, v| c.reader.promql_read_max_memory_bytes = v,
            u64::MAX,
            PROMQL_READ_MAX_MEMORY_BYTES_CEILING,
        );
    }

    #[test]
    fn traceql_read_max_memory_bytes_rejects_zero_and_the_absurd_and_accepts_the_max() {
        let mut cfg = Config::default();
        cfg.reader.traceql_read_max_memory_bytes = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.traceql_read_max_memory_bytes");
            }
            other => panic!("expected a Value error for zero, got {other:?}"),
        }
        assert_ceiling_boundary(
            "reader.traceql_read_max_memory_bytes",
            |c, v| c.reader.traceql_read_max_memory_bytes = v,
            u64::MAX,
            TRACEQL_READ_MAX_MEMORY_BYTES_CEILING,
        );
    }

    #[test]
    fn query_eval_concurrency_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.query_eval_concurrency",
            |c, v| c.reader.query_eval_concurrency = usize::try_from(v).unwrap_or(usize::MAX),
            u64::MAX,
            QUERY_EVAL_CONCURRENCY_CEILING as u64,
        );
    }

    #[test]
    fn tail_max_connections_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.tail_max_connections",
            |c, v| c.reader.tail_max_connections = usize::try_from(v).unwrap_or(usize::MAX),
            u64::MAX,
            TAIL_MAX_CONNECTIONS_CEILING as u64,
        );
    }

    /// Issue #133 AC10: the dropped-entry sample cap's ceiling — and the
    /// explicit pin that `0` STAYS accepted (totals-only mode: exact
    /// cumulative drop count, empty sample).
    #[test]
    fn tail_max_entries_per_frame_ceiling_rejects_absurd_and_zero_stays_accepted() {
        assert_ceiling_boundary(
            "reader.tail_max_entries_per_frame",
            |c, v| c.reader.tail_max_entries_per_frame = usize::try_from(v).unwrap_or(usize::MAX),
            u64::MAX,
            TAIL_MAX_ENTRIES_PER_FRAME_CEILING as u64,
        );
        let mut cfg = Config::default();
        cfg.reader.tail_max_entries_per_frame = 0;
        assert!(
            validate(&cfg).is_ok(),
            "0 is totals-only mode, deliberately accepted"
        );
    }

    #[test]
    fn tail_channel_depth_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.tail_channel_depth",
            |c, v| c.reader.tail_channel_depth = usize::try_from(v).unwrap_or(usize::MAX),
            u64::MAX,
            TAIL_CHANNEL_DEPTH_CEILING as u64,
        );
    }

    #[test]
    fn tail_max_fetch_limit_ceiling_rejects_absurd_and_accepts_the_max() {
        assert_ceiling_boundary(
            "reader.tail_max_fetch_limit",
            |c, v| c.reader.tail_max_fetch_limit = u32::try_from(v).unwrap_or(u32::MAX),
            u64::from(u32::MAX),
            u64::from(TAIL_MAX_FETCH_LIMIT_CEILING),
        );
    }

    /// Issue #89 (retroactive re-review): the cache-scan budget follows the
    /// sibling u64 caps' validation shape — zero is an invalid value,
    /// rejected at config load, and the documented default is 200_000.
    #[test]
    fn zero_promql_max_cache_scan_is_rejected_and_the_default_is_200_000() {
        assert_eq!(Config::default().reader.promql_max_cache_scan, 200_000);
        let mut cfg = Config::default();
        cfg.reader.promql_max_cache_scan = 0;
        assert!(validate(&cfg).is_err());
    }

    /// Issue #82 (retroactive re-review): the info() cardinality cap
    /// follows the sibling u64 caps' validation shape — zero is an
    /// invalid value, rejected at config load, and the documented
    /// default is 100_000.
    #[test]
    fn zero_promql_max_info_series_is_rejected_and_the_default_is_100_000() {
        assert_eq!(Config::default().reader.promql_max_info_series, 100_000);
        let mut cfg = Config::default();
        cfg.reader.promql_max_info_series = 0;
        assert!(validate(&cfg).is_err());
    }

    /// Issue #101: the eval-concurrency bound follows the sibling u64 caps'
    /// validation shape — zero is rejected at config load as
    /// `ConfigError::Value` naming the field (a zero bound admits no eval),
    /// and the documented container default is 256.
    #[test]
    fn zero_query_eval_concurrency_is_rejected_and_the_default_is_256() {
        assert_eq!(Config::default().reader.query_eval_concurrency, 256);
        let mut cfg = Config::default();
        cfg.reader.query_eval_concurrency = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.query_eval_concurrency");
            }
            other => panic!("expected a Value error for the zero bound, got {other:?}"),
        }
    }

    /// Issue #74 (M6-11) plan v3 delta 6 + v4: each live-tail floor is
    /// rejected at load as `ConfigError::Value` naming its field, and the
    /// container defaults match the documented values.
    #[test]
    fn tail_floors_are_rejected_and_defaults_match_the_documented_values() {
        let defaults = Config::default();
        assert_eq!(
            defaults.reader.tail_poll_interval.0,
            std::time::Duration::from_secs(1)
        );
        assert_eq!(
            defaults.reader.tail_max_delay.0,
            std::time::Duration::from_secs(5)
        );
        assert_eq!(defaults.reader.tail_max_connections, 100);
        assert_eq!(defaults.reader.tail_max_entries_per_frame, 1_000);
        assert_eq!(defaults.reader.tail_channel_depth, 4);
        assert_eq!(
            defaults.reader.tail_send_timeout.0,
            std::time::Duration::from_secs(30)
        );
        assert_eq!(defaults.reader.tail_max_fetch_limit, 5_000);
        assert_eq!(
            defaults.reader.tail_catchup_slice.0,
            std::time::Duration::from_secs(60)
        );

        type Mutator = fn(&mut Config);
        let cases: &[(&str, Mutator)] = &[
            ("reader.tail_poll_interval", |config| {
                config.reader.tail_poll_interval = HumanDuration(std::time::Duration::ZERO)
            }),
            ("reader.tail_max_connections", |config| {
                config.reader.tail_max_connections = 0
            }),
            ("reader.tail_channel_depth", |config| {
                config.reader.tail_channel_depth = 0
            }),
            ("reader.tail_max_fetch_limit", |config| {
                config.reader.tail_max_fetch_limit = 0
            }),
            ("reader.tail_catchup_slice", |config| {
                config.reader.tail_catchup_slice = HumanDuration(std::time::Duration::ZERO)
            }),
        ];
        for (field, mutate) in cases {
            let mut cfg = Config::default();
            mutate(&mut cfg);
            match validate(&cfg) {
                Err(ConfigError::Value { field: got, .. }) => {
                    assert_eq!(&got, field, "wrong field named for {field}")
                }
                other => panic!("{field}: expected a Value error, got {other:?}"),
            }
        }
    }

    /// Issue #821: each of the six profiles read settings refuses zero,
    /// naming its field. A zero ceiling is ClickHouse's "unlimited".
    #[test]
    fn each_profiles_read_setting_refuses_zero() {
        type Mutator = fn(&mut Config);
        let cases: &[(&str, Mutator)] = &[
            ("reader.profiles_max_query_length", |config| {
                config.reader.profiles_max_query_length = HumanDuration(std::time::Duration::ZERO)
            }),
            ("reader.profiles_max_query_lookback", |config| {
                config.reader.profiles_max_query_lookback = HumanDuration(std::time::Duration::ZERO)
            }),
            ("reader.profiles_scan_budget_rows", |config| {
                config.reader.profiles_scan_budget_rows = 0
            }),
            ("reader.profiles_max_tree_nodes", |config| {
                config.reader.profiles_max_tree_nodes = 0
            }),
            ("reader.profiles_max_result_bytes", |config| {
                config.reader.profiles_max_result_bytes = 0
            }),
            ("reader.profiles_query_memory_bytes", |config| {
                config.reader.profiles_query_memory_bytes = 0
            }),
            ("reader.profiles_max_nodes_default", |config| {
                config.reader.profiles_max_nodes_default = 0
            }),
            ("reader.profiles_max_nodes_max", |config| {
                config.reader.profiles_max_nodes_max = 0
            }),
        ];
        for (field, mutate) in cases {
            let mut cfg = Config::default();
            mutate(&mut cfg);
            match validate(&cfg) {
                Err(ConfigError::Value { field: got, .. }) => {
                    assert_eq!(&got, field, "wrong field named for {field}")
                }
                other => panic!("{field}: expected a Value error, got {other:?}"),
            }
        }
    }

    /// Issue #823: the flame graph's default node count may not exceed the
    /// largest a request may send; equal is accepted.
    #[test]
    fn the_flame_graph_node_default_is_at_most_the_max() {
        let mut cfg = Config::default();
        cfg.reader.profiles_max_nodes_default = 9;
        cfg.reader.profiles_max_nodes_max = 8;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "reader.profiles_max_nodes_default")
            }
            other => panic!("expected a Value error, got {other:?}"),
        }
        cfg.reader.profiles_max_nodes_max = 9;
        assert!(validate(&cfg).is_ok(), "{:?}", validate(&cfg));
    }

    /// Issue #778: the read cache's tenant share is a percent from 1 to
    /// 100, refused outside it naming its field; the defaults are 256 MiB
    /// and 50.
    #[test]
    fn the_read_cache_tenant_share_is_1_to_100_and_the_defaults_are_256mib_and_50() {
        let defaults = Config::default();
        assert_eq!(defaults.reader.read_cache_bytes.0, 256 * 1024 * 1024);
        assert_eq!(defaults.reader.read_cache_tenant_share, 50);
        for share in [0u8, 101] {
            let mut cfg = Config::default();
            cfg.reader.read_cache_tenant_share = share;
            match validate(&cfg) {
                Err(ConfigError::Value { field, .. }) => {
                    assert_eq!(field, "reader.read_cache_tenant_share", "share {share}");
                }
                other => panic!("share {share}: expected a Value error, got {other:?}"),
            }
        }
        for share in [1u8, 100] {
            let mut cfg = Config::default();
            cfg.reader.read_cache_tenant_share = share;
            assert!(validate(&cfg).is_ok(), "share {share}");
        }
    }

    /// Issue #43: a multi-endpoint entry with an empty host is rejected at
    /// load, naming the indexed field.
    #[test]
    fn empty_server_entry_host_is_rejected() {
        use crate::model::ChServerEntry;
        let mut cfg = Config::default();
        cfg.clickhouse.servers = vec![ChServerEntry {
            host: "  ".to_string(),
            http_port: Some(8123),
            zone: None,
        }];
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "clickhouse.servers[0].host");
            }
            other => panic!("expected a Value error, got {other:?}"),
        }
    }

    /// Issue #43: an entry that pins a zero port is rejected; an entry that
    /// omits its port (inheriting clickhouse.http_port) is valid.
    #[test]
    fn zero_server_entry_port_is_rejected_but_omitted_port_is_ok() {
        use crate::model::ChServerEntry;
        let mut cfg = Config::default();
        cfg.clickhouse.servers = vec![ChServerEntry {
            host: "ch1".to_string(),
            http_port: Some(0),
            zone: None,
        }];
        assert!(matches!(
            validate(&cfg),
            Err(ConfigError::Value { field, .. }) if field == "clickhouse.servers[0].http_port"
        ));

        cfg.clickhouse.servers = vec![ChServerEntry {
            host: "ch1".to_string(),
            http_port: None,
            zone: Some("az-a".to_string()),
        }];
        assert!(validate(&cfg).is_ok());
    }

    /// AC11 (issue #114): the config-layer consistency guards. An enabled
    /// quorum with `insert_quorum_timeout > query_timeout` is rejected as
    /// `ConfigError::Value{field:"clickhouse.insert_quorum_timeout"}`; the
    /// same values with quorum OFF pass (inert); a zero timeout is rejected;
    /// the default (120s == default query_timeout 120s) passes.
    #[test]
    fn insert_quorum_timeout_guards_reject_over_deadline_and_zero_when_enabled() {
        // > query_timeout with quorum enabled -> rejected, naming the field.
        let mut cfg = Config::default();
        cfg.clickhouse.insert_quorum = 2;
        cfg.clickhouse.insert_quorum_timeout = HumanDuration(std::time::Duration::from_secs(300));
        cfg.query_timeout = HumanDuration(std::time::Duration::from_secs(120));
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "clickhouse.insert_quorum_timeout");
            }
            other => panic!("expected a Value error for the over-deadline timeout, got {other:?}"),
        }

        // Same values, quorum off -> inert, passes.
        let mut cfg = Config::default();
        cfg.clickhouse.insert_quorum = 0;
        cfg.clickhouse.insert_quorum_timeout = HumanDuration(std::time::Duration::from_secs(300));
        cfg.query_timeout = HumanDuration(std::time::Duration::from_secs(120));
        assert!(validate(&cfg).is_ok());

        // Zero timeout -> rejected by the positive-duration guard.
        let mut cfg = Config::default();
        cfg.clickhouse.insert_quorum_timeout = HumanDuration(std::time::Duration::ZERO);
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "clickhouse.insert_quorum_timeout");
            }
            other => panic!("expected a Value error for the zero timeout, got {other:?}"),
        }

        // Default is self-consistent (120s == 120s).
        let defaults = Config::default();
        assert_eq!(defaults.clickhouse.insert_quorum, 0);
        assert!(defaults.clickhouse.insert_quorum_parallel);
        assert_eq!(
            defaults.clickhouse.insert_quorum_timeout.0,
            std::time::Duration::from_secs(120)
        );
        assert!(!defaults.clickhouse.select_sequential_consistency);
        assert!(validate(&defaults).is_ok());
    }

    /// Issue #114 (code review round 1, finding 2): `insert_quorum == 1` is a
    /// silent no-op in ClickHouse and is rejected at startup naming the field;
    /// `0` (off) and `2` (active quorum) are accepted.
    #[test]
    fn insert_quorum_of_one_is_rejected_as_a_no_op() {
        // 0 = off -> OK.
        let mut cfg = Config::default();
        cfg.clickhouse.insert_quorum = 0;
        assert!(validate(&cfg).is_ok());

        // 1 = silent no-op -> rejected, naming the field.
        let mut cfg = Config::default();
        cfg.clickhouse.insert_quorum = 1;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "clickhouse.insert_quorum");
            }
            other => panic!("expected a Value error for insert_quorum == 1, got {other:?}"),
        }

        // 2 = active quorum -> OK (timeout 120s <= query_timeout 120s).
        let mut cfg = Config::default();
        cfg.clickhouse.insert_quorum = 2;
        assert!(validate(&cfg).is_ok());
    }

    /// Issue #114 (code review round 1, finding 1): `select_sequential_consistency`
    /// (read-your-writes) is only honoured by ClickHouse with quorum inserts
    /// enabled AND non-parallel. Reject it with quorum off or parallel quorum;
    /// accept it with `insert_quorum >= 2` and `insert_quorum_parallel = false`;
    /// leave it untouched when disabled.
    #[test]
    fn select_sequential_consistency_requires_nonparallel_quorum() {
        // seq-consistency on, quorum off -> rejected, naming the field.
        let mut cfg = Config::default();
        cfg.clickhouse.select_sequential_consistency = true;
        cfg.clickhouse.insert_quorum = 0;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "clickhouse.select_sequential_consistency");
            }
            other => {
                panic!("expected a Value error for seq-consistency + quorum off, got {other:?}")
            }
        }

        // seq-consistency on, quorum >= 2 but parallel -> rejected.
        let mut cfg = Config::default();
        cfg.clickhouse.select_sequential_consistency = true;
        cfg.clickhouse.insert_quorum = 2;
        cfg.clickhouse.insert_quorum_parallel = true;
        match validate(&cfg) {
            Err(ConfigError::Value { field, .. }) => {
                assert_eq!(field, "clickhouse.select_sequential_consistency");
            }
            other => {
                panic!(
                    "expected a Value error for seq-consistency + parallel quorum, got {other:?}"
                )
            }
        }

        // seq-consistency on, quorum >= 2, non-parallel -> OK.
        let mut cfg = Config::default();
        cfg.clickhouse.select_sequential_consistency = true;
        cfg.clickhouse.insert_quorum = 2;
        cfg.clickhouse.insert_quorum_parallel = false;
        assert!(validate(&cfg).is_ok());

        // seq-consistency off -> any quorum shape passes this rule.
        let mut cfg = Config::default();
        cfg.clickhouse.select_sequential_consistency = false;
        cfg.clickhouse.insert_quorum = 0;
        cfg.clickhouse.insert_quorum_parallel = true;
        assert!(validate(&cfg).is_ok());

        let mut cfg = Config::default();
        cfg.clickhouse.select_sequential_consistency = false;
        cfg.clickhouse.insert_quorum = 2;
        cfg.clickhouse.insert_quorum_parallel = true;
        assert!(validate(&cfg).is_ok());
    }
}

#[cfg(test)]
mod indexed_attribute_tests {
    use super::*;

    /// Issue #595 part 2: the accepted and refused items of
    /// `PULSUS_TRACEQL_INDEXED_ATTRIBUTES`. `schema/schema.sh` refuses the
    /// same refused items (`crates/pulsus-schema/tests/schema_file.rs`).
    #[test]
    fn an_indexed_attribute_is_span_or_event_and_a_plain_dotted_key() {
        for (item, want) in [
            (
                "span.app.request.id",
                Some((IndexedScope::Span, "app.request.id")),
            ),
            (
                "event.exception.type",
                Some((IndexedScope::Event, "exception.type")),
            ),
            ("span.http-x.a_b", Some((IndexedScope::Span, "http-x.a_b"))),
            ("span.k", Some((IndexedScope::Span, "k"))),
            ("resource.k8s.pod.name", None),
            ("link.x", None),
            ("instrumentation.x", None),
            (".k", None),
            ("SPAN.k", None),
            ("span.", None),
            ("span..a", None),
            ("span.a.", None),
            ("span.a..b", None),
            ("span.a b", None),
            ("span.a`b", None),
            ("span.a%b", None),
        ] {
            let got = parse_indexed_attribute(item).ok();
            let want = want.map(|(s, k)| (s, k.to_string()));
            assert_eq!(got, want, "{item}");
        }
    }

    #[test]
    fn a_key_of_128_bytes_is_accepted_and_one_of_129_refused() {
        let at = format!("span.{}", "a.".repeat(63) + "ab");
        let past = format!("span.{}", "a.".repeat(64) + "a");
        assert_eq!(at.len() - "span.".len(), 128);
        assert_eq!(past.len() - "span.".len(), 129);
        assert!(parse_indexed_attribute(&at).is_ok(), "{at}");
        let err = parse_indexed_attribute(&past).expect_err("129 bytes");
        assert!(err.contains("128 bytes"), "{err}");
    }

    #[test]
    fn a_resource_item_is_refused_naming_itself_and_the_resource_id_index() {
        let err = validate(&Config {
            traceql_indexed_attributes: vec!["resource.k8s.pod.name".into()],
            ..Config::default()
        })
        .expect_err("refused")
        .to_string();
        assert!(
            err.contains("resource.k8s.pod.name") && err.contains("resource_id"),
            "{err}"
        );
    }

    #[test]
    fn the_list_is_refused_for_a_bad_item_a_repeat_or_more_than_sixteen() {
        let with = |items: Vec<String>| Config {
            traceql_indexed_attributes: items,
            ..Config::default()
        };
        assert!(validate(&with(vec![])).is_ok());
        assert!(validate(&with(vec!["span.a".into(), "event.a".into()])).is_ok());
        assert!(validate(&with(vec!["span.a".into(), "resource.a".into()])).is_err());
        assert!(validate(&with(vec!["span.a".into(), "span.a".into()])).is_err());
        let sixteen: Vec<String> = (0..16).map(|i| format!("span.k{i}")).collect();
        assert!(validate(&with(sixteen.clone())).is_ok());
        let mut seventeen = sixteen;
        seventeen.push("span.k16".into());
        assert!(validate(&with(seventeen)).is_err());
    }
}
