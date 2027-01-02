//! Environment-variable overlay: `apply_env` maps every documented
//! variable (docs/configuration.md §§1–8) onto a [`Config`] — YAML-then-env
//! precedence, env wins. A variable set to the empty string counts as
//! unset (docs/configuration.md intro) and is skipped, leaving the
//! YAML/default value in place.

use crate::error::ConfigError;
use crate::model::{ChAuth, ChServerEntry, Config};
use crate::secret::Secret;
use crate::timezone::TemplateTimezone;
use crate::units::{
    ByteSize, HumanDuration, parse_bytes, parse_dedup_window, parse_duration,
    parse_log_rollup_resolution,
};

/// Every environment variable documented in docs/configuration.md §§1–8.
/// `apply_env` covers this set 1:1 — `tests/env_matrix.rs`
/// asserts set-equality against it, so an undocumented or unwired variable
/// is a red build.
pub const ALL_ENV_VARS: &[&str] = &[
    "PULSUS_MODE",
    "PULSUS_HOST",
    "PULSUS_PORT",
    "PULSUS_LOG_LEVEL",
    "PULSUS_AUTH_USER",
    "PULSUS_AUTH_PASSWORD",
    "PULSUS_ADMIN_USER",
    "PULSUS_ADMIN_PASSWORD",
    "PULSUS_COMPAT_ENDPOINTS",
    "PULSUS_CORS_ORIGIN",
    "PULSUS_QUERY_TIMEOUT",
    "PULSUS_SLOW_QUERY_THRESHOLD",
    "PULSUS_TLS_CERT",
    "PULSUS_TLS_KEY",
    "CLICKHOUSE_SERVER",
    "CLICKHOUSE_SERVERS",
    "CLICKHOUSE_PORT",
    "CLICKHOUSE_HTTP_PORT",
    "CLICKHOUSE_DB",
    "CLICKHOUSE_AUTH",
    "CLICKHOUSE_PROTO",
    "CLICKHOUSE_TLS_SKIP_VERIFY",
    "CLICKHOUSE_TLS_CA_FILE",
    "PULSUS_CH_POOL_SIZE",
    "CLICKHOUSE_INSERT_QUORUM",
    "CLICKHOUSE_INSERT_QUORUM_PARALLEL",
    "CLICKHOUSE_INSERT_QUORUM_TIMEOUT",
    "CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY",
    "PULSUS_TRACEQL_INDEXED_ATTRIBUTES",
    "PULSUS_STORAGE_POLICY",
    "PULSUS_LOG_ROLLUP_RESOLUTION",
    "PULSUS_METRICS_DEDUP_WINDOW",
    "PULSUS_CLUSTER",
    "PULSUS_DIST_SUFFIX",
    "PULSUS_SKIP_UNAVAILABLE_SHARDS",
    "PULSUS_AVAILABILITY_ZONE",
    "PULSUS_AZ_DETECT",
    "PULSUS_READ_SPREAD",
    "PULSUS_PEERS",
    "PULSUS_PEER_SELF",
    "PULSUS_PEER_LISTEN",
    "PULSUS_PEER_TLS_CA_FILE",
    "PULSUS_BATCH_BYTES",
    "PULSUS_BATCH_MS",
    "PULSUS_INSERT_MODE",
    "PULSUS_INGEST_QUEUE_BYTES",
    "PULSUS_LOG_PATTERNS",
    "PULSUS_DISCOVER_LOG_LEVELS",
    "PULSUS_INGEST_DEDUP",
    "PULSUS_INGEST_DEDUP_WINDOW",
    "PULSUS_INGEST_DEDUP_MAX_BYTES",
    "PULSUS_METRICS_LANDING_RETRIES",
    "PULSUS_METRICS_LANDING_INSERTERS",
    "PULSUS_METRICS_LANDING_MAX_ROWS",
    "PULSUS_LOG_DEDUP_WINDOW",
    "PULSUS_LOG_LANDING_RETRIES",
    "PULSUS_LOG_LANDING_INSERTERS",
    "PULSUS_LOG_LANDING_MAX_ROWS",
    "PULSUS_TRACE_DEDUP_WINDOW",
    "PULSUS_TRACE_LANDING_RETRIES",
    "PULSUS_TRACE_LANDING_INSERTERS",
    "PULSUS_TRACE_LANDING_MAX_ROWS",
    "PULSUS_PROFILE_DEDUP_WINDOW",
    "PULSUS_PROFILE_LANDING_RETRIES",
    "PULSUS_PROFILE_LANDING_INSERTERS",
    "PULSUS_PROFILE_LANDING_MAX_ROWS",
    "PULSUS_PROFILE_MAX_BODY_BYTES",
    "PULSUS_DELIVERY_TENANT_PARTS",
    "PULSUS_DELIVERY_SPOOL_BYTES",
    "PULSUS_LANDING_BATCH_MS",
    "PULSUS_METRICS_EXP_HISTOGRAM_MODE",
    "PULSUS_OTLP_TRANSLATION_STRATEGY",
    "PULSUS_OTLP_PROMOTE_SCOPE_METADATA",
    "PULSUS_CACHE_TTL",
    "PULSUS_CACHE_MAX_SERIES",
    "PULSUS_CACHE_WINDOW",
    "PULSUS_PROMQL_MAX_SAMPLES",
    "PULSUS_COST_MAX_SERIES",
    "PULSUS_COST_MAX_ROWS_READ",
    "PULSUS_SHOW_PERSONAL_DATA",
    "PULSUS_PROMQL_LOOKBACK",
    "PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS",
    "PULSUS_PROMQL_MAX_METRIC_FANOUT",
    "PULSUS_PROMQL_MAX_CACHE_SCAN",
    "PULSUS_PROMQL_MAX_INFO_SERIES",
    "PULSUS_LOGQL_SCAN_BUDGET_BYTES",
    "PULSUS_LOGQL_PIPELINE_SCAN_FACTOR",
    "PULSUS_TEMPLATE_TIMEZONE",
    "PULSUS_TRACEQL_SCAN_BUDGET_ROWS",
    "PULSUS_TRACEQL_MAX_DEPTH",
    "PULSUS_TRACEQL_MAX_SERIES",
    "PULSUS_TRACEQL_TAG_LOOKBACK",
    "PULSUS_PROFILES_MAX_QUERY_LENGTH",
    "PULSUS_PROFILES_MAX_QUERY_LOOKBACK",
    "PULSUS_PROFILES_SCAN_BUDGET_ROWS",
    "PULSUS_PROFILES_MAX_TREE_NODES",
    "PULSUS_PROFILES_MAX_RESULT_BYTES",
    "PULSUS_PROFILES_QUERY_MEMORY_BYTES",
    "PULSUS_PROFILES_MAX_NODES_DEFAULT",
    "PULSUS_PROFILES_MAX_NODES_MAX",
    "PULSUS_LOGQL_READ_MAX_MEMORY_BYTES",
    "PULSUS_LOGQL_MAX_ENTRIES_LIMIT",
    "PULSUS_PROMQL_READ_MAX_MEMORY_BYTES",
    "PULSUS_PROMQL_MAX_REPLICA_DELAY",
    "PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES",
    "PULSUS_QUERY_EVAL_CONCURRENCY",
    "PULSUS_TAIL_POLL_INTERVAL",
    "PULSUS_TAIL_MAX_DELAY",
    "PULSUS_TAIL_MAX_CONNECTIONS",
    "PULSUS_TAIL_MAX_ENTRIES_PER_FRAME",
    "PULSUS_TAIL_CHANNEL_DEPTH",
    "PULSUS_TAIL_SEND_TIMEOUT",
    "PULSUS_TAIL_MAX_FETCH_LIMIT",
    "PULSUS_TAIL_CATCHUP_SLICE",
    "PULSUS_MEMORY_LIMIT_BYTES",
    "PULSUS_READ_CACHE_BYTES",
    "PULSUS_READ_CACHE_TENANT_SHARE",
    "PULSUS_RECENT_METRICS_BYTES",
    "PULSUS_RECENT_REQUEST_WARN_BYTES",
    "PULSUS_RECENT_REQUEST_LIMIT_BYTES",
    "PULSUS_RECENT_MAX_CONCURRENT",
    "PULSUS_PEER_MAX_CONCURRENT",
    "PULSUS_RULER_ENABLED",
    "PULSUS_RULER_POLL_INTERVAL",
    "PULSUS_RULER_MAX_RESULT_BYTES",
];

/// Reads `name` from the process environment. A variable set to the empty
/// string is treated as unset.
fn read(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => Some(v),
        _ => None,
    }
}

fn env_err(var: &str, msg: impl Into<String>) -> ConfigError {
    ConfigError::Env {
        var: var.to_string(),
        msg: msg.into(),
    }
}

fn parse_bool(var: &str, value: &str) -> Result<bool, ConfigError> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        other => Err(env_err(
            var,
            format!("invalid boolean {other:?} (expected true, false, 1, or 0)"),
        )),
    }
}

fn parse_int<T>(var: &str, value: &str) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value
        .parse()
        .map_err(|e| env_err(var, format!("invalid integer {value:?}: {e}")))
}

/// Parses one of the `Mode`/`LogLevel`/`ChProto`/`InsertMode`
/// enums, whose `FromStr::Err` is just the valid-value list (e.g. `"one
/// of: all, writer, reader"`) — this builds the single, complete
/// error sentence.
fn parse_enum<T>(var: &str, value: &str) -> Result<T, ConfigError>
where
    T: std::str::FromStr<Err = String>,
{
    value.parse().map_err(|expected| {
        env_err(
            var,
            format!("invalid value {value:?} (expected {expected})"),
        )
    })
}

fn parse_dur(var: &str, value: &str) -> Result<HumanDuration, ConfigError> {
    parse_duration(value)
        .map(HumanDuration)
        .map_err(|e| env_err(var, e.to_string()))
}

fn parse_size(var: &str, value: &str) -> Result<ByteSize, ConfigError> {
    parse_bytes(value)
        .map(ByteSize)
        .map_err(|e| env_err(var, e.to_string()))
}

/// Issue #311: an IANA zone name, resolved here so an unknown one fails
/// startup naming the offending value — never a silent fallback to some
/// other zone (which is the defect the setting exists to remove).
fn parse_tz(var: &str, value: &str) -> Result<TemplateTimezone, ConfigError> {
    value
        .parse()
        .map_err(|e: crate::timezone::UnknownTimezone| env_err(var, e.to_string()))
}

/// Overlays every documented environment variable onto `cfg` (YAML < env
/// precedence). Variables absent or set to the empty string are skipped.
pub fn apply_env(cfg: &mut Config) -> Result<(), ConfigError> {
    if let Some(value) = read("PULSUS_MODE") {
        cfg.mode = parse_enum("PULSUS_MODE", &value)?;
    }
    if let Some(value) = read("PULSUS_HOST") {
        cfg.host = value;
    }
    if let Some(value) = read("PULSUS_PORT") {
        cfg.port = parse_int("PULSUS_PORT", &value)?;
    }
    if let Some(value) = read("PULSUS_LOG_LEVEL") {
        cfg.log_level = parse_enum("PULSUS_LOG_LEVEL", &value)?;
    }
    if let Some(value) = read("PULSUS_AUTH_USER") {
        cfg.auth_user = Some(value);
    }
    if let Some(value) = read("PULSUS_AUTH_PASSWORD") {
        cfg.auth_password = Some(Secret::new(value));
    }
    if let Some(value) = read("PULSUS_ADMIN_USER") {
        cfg.admin_user = Some(value);
    }
    if let Some(value) = read("PULSUS_ADMIN_PASSWORD") {
        cfg.admin_password = Some(Secret::new(value));
    }
    if let Some(value) = read("PULSUS_COMPAT_ENDPOINTS") {
        cfg.compat_endpoints = parse_bool("PULSUS_COMPAT_ENDPOINTS", &value)?;
    }
    if let Some(value) = read("PULSUS_CORS_ORIGIN") {
        cfg.cors_origin = value;
    }
    if let Some(value) = read("PULSUS_QUERY_TIMEOUT") {
        cfg.query_timeout = parse_dur("PULSUS_QUERY_TIMEOUT", &value)?;
    }
    if let Some(value) = read("PULSUS_SLOW_QUERY_THRESHOLD") {
        cfg.slow_query_threshold = crate::units::off_or_duration::parse(&value)
            .map_err(|e| env_err("PULSUS_SLOW_QUERY_THRESHOLD", e.to_string()))?;
    }
    if let Some(value) = read("PULSUS_MEMORY_LIMIT_BYTES") {
        cfg.memory_limit_bytes = Some(parse_size("PULSUS_MEMORY_LIMIT_BYTES", &value)?);
    }
    if let Some(value) = read("PULSUS_TLS_CERT") {
        cfg.tls_cert = Some(value);
    }
    if let Some(value) = read("PULSUS_TLS_KEY") {
        cfg.tls_key = Some(value);
    }
    if let Some(value) = read("CLICKHOUSE_SERVER") {
        cfg.clickhouse.server = value;
    }
    if let Some(listed) = read("CLICKHOUSE_SERVERS") {
        // Comma-separated `host[:port][=zone]`; empty items (e.g. a trailing
        // comma) are skipped so a stray separator is not a parse error.
        let mut servers = Vec::new();
        for part in listed.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            servers.push(
                part.parse::<ChServerEntry>()
                    .map_err(|msg| env_err("CLICKHOUSE_SERVERS", msg))?,
            );
        }
        cfg.clickhouse.servers = servers;
    }
    if let Some(value) = read("CLICKHOUSE_PORT") {
        cfg.clickhouse.port = parse_int("CLICKHOUSE_PORT", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_HTTP_PORT") {
        cfg.clickhouse.http_port = parse_int("CLICKHOUSE_HTTP_PORT", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_DB") {
        cfg.clickhouse.database = value;
    }
    if let Some(value) = read("CLICKHOUSE_AUTH") {
        cfg.clickhouse.auth = value
            .parse::<ChAuth>()
            .map_err(|msg| env_err("CLICKHOUSE_AUTH", msg))?;
    }
    if let Some(value) = read("CLICKHOUSE_PROTO") {
        cfg.clickhouse.proto = parse_enum("CLICKHOUSE_PROTO", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_TLS_SKIP_VERIFY") {
        cfg.clickhouse.tls_skip_verify = parse_bool("CLICKHOUSE_TLS_SKIP_VERIFY", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_TLS_CA_FILE") {
        cfg.clickhouse.tls_ca_file = Some(value);
    }
    if let Some(value) = read("PULSUS_CH_POOL_SIZE") {
        cfg.clickhouse.pool_size = parse_int("PULSUS_CH_POOL_SIZE", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_INSERT_QUORUM") {
        cfg.clickhouse.insert_quorum = parse_int("CLICKHOUSE_INSERT_QUORUM", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_INSERT_QUORUM_PARALLEL") {
        cfg.clickhouse.insert_quorum_parallel =
            parse_bool("CLICKHOUSE_INSERT_QUORUM_PARALLEL", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_INSERT_QUORUM_TIMEOUT") {
        cfg.clickhouse.insert_quorum_timeout =
            parse_dur("CLICKHOUSE_INSERT_QUORUM_TIMEOUT", &value)?;
    }
    if let Some(value) = read("CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY") {
        cfg.clickhouse.select_sequential_consistency =
            parse_bool("CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY", &value)?;
    }
    if let Some(attributes) = read("PULSUS_TRACEQL_INDEXED_ATTRIBUTES") {
        cfg.traceql_indexed_attributes = if attributes.is_empty() {
            Vec::new()
        } else {
            attributes.split(',').map(str::to_string).collect()
        };
    }
    if let Some(value) = read("PULSUS_STORAGE_POLICY") {
        cfg.storage_policy = Some(value);
    }
    if let Some(value) = read("PULSUS_LOG_ROLLUP_RESOLUTION") {
        cfg.log_rollup_resolution = parse_log_rollup_resolution(&value)
            .map(HumanDuration)
            .ok_or_else(|| {
                env_err(
                    "PULSUS_LOG_ROLLUP_RESOLUTION",
                    "must be a whole number with no leading zero, then ms (at most 12 digits), \
                     s (9), m (8), h (6), d (5) or w (4)",
                )
            })?;
    }
    if let Some(value) = read("PULSUS_METRICS_DEDUP_WINDOW") {
        cfg.metrics_dedup_window = parse_dedup_window(&value).ok_or_else(|| {
            env_err(
                "PULSUS_METRICS_DEDUP_WINDOW",
                "must be a whole number of blocks from 1 to 1000000, no sign or leading zero",
            )
        })?;
    }
    if let Some(value) = read("PULSUS_LOG_DEDUP_WINDOW") {
        cfg.log_dedup_window = parse_dedup_window(&value).ok_or_else(|| {
            env_err(
                "PULSUS_LOG_DEDUP_WINDOW",
                "must be a whole number of blocks from 1 to 1000000, no sign or leading zero",
            )
        })?;
    }
    if let Some(value) = read("PULSUS_TRACE_DEDUP_WINDOW") {
        cfg.trace_dedup_window = parse_dedup_window(&value).ok_or_else(|| {
            env_err(
                "PULSUS_TRACE_DEDUP_WINDOW",
                "must be a whole number of blocks from 1 to 1000000, no sign or leading zero",
            )
        })?;
    }
    if let Some(value) = read("PULSUS_PROFILE_DEDUP_WINDOW") {
        cfg.profile_dedup_window = parse_dedup_window(&value).ok_or_else(|| {
            env_err(
                "PULSUS_PROFILE_DEDUP_WINDOW",
                "must be a whole number of blocks from 1 to 1000000, no sign or leading zero",
            )
        })?;
    }
    if let Some(value) = read("PULSUS_CLUSTER") {
        cfg.cluster = Some(value);
    }
    if let Some(value) = read("PULSUS_DIST_SUFFIX") {
        cfg.dist_suffix = value;
    }
    if let Some(value) = read("PULSUS_SKIP_UNAVAILABLE_SHARDS") {
        cfg.skip_unavailable_shards = parse_bool("PULSUS_SKIP_UNAVAILABLE_SHARDS", &value)?;
    }
    if let Some(value) = read("PULSUS_AVAILABILITY_ZONE") {
        cfg.availability_zone = Some(value);
    }
    if let Some(value) = read("PULSUS_AZ_DETECT") {
        cfg.az_detect = parse_enum("PULSUS_AZ_DETECT", &value)?;
    }
    if let Some(value) = read("PULSUS_READ_SPREAD") {
        cfg.read_spread = parse_enum("PULSUS_READ_SPREAD", &value)?;
    }
    // Issue #917: comma-separated `name=host:port` entries; validated by
    // `validate::validate`.
    if let Some(value) = read("PULSUS_PEERS") {
        cfg.peers = value.split(',').map(|e| e.trim().to_string()).collect();
    }
    if let Some(value) = read("PULSUS_PEER_SELF") {
        cfg.peer_self = Some(value);
    }
    if let Some(value) = read("PULSUS_PEER_LISTEN") {
        cfg.peer_listen = Some(value);
    }
    if let Some(value) = read("PULSUS_PEER_TLS_CA_FILE") {
        cfg.peer_tls_ca_file = Some(value);
    }
    if let Some(value) = read("PULSUS_BATCH_BYTES") {
        cfg.writer.batch_bytes = parse_size("PULSUS_BATCH_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_BATCH_MS") {
        cfg.writer.batch_ms = parse_int("PULSUS_BATCH_MS", &value)?;
    }
    if let Some(value) = read("PULSUS_INSERT_MODE") {
        cfg.writer.insert_mode = parse_enum("PULSUS_INSERT_MODE", &value)?;
    }
    if let Some(value) = read("PULSUS_INGEST_QUEUE_BYTES") {
        cfg.writer.ingest_queue_bytes = parse_size("PULSUS_INGEST_QUEUE_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_LOG_PATTERNS") {
        cfg.writer.log_patterns = parse_bool("PULSUS_LOG_PATTERNS", &value)?;
    }
    if let Some(value) = read("PULSUS_DISCOVER_LOG_LEVELS") {
        cfg.writer.discover_log_levels = parse_bool("PULSUS_DISCOVER_LOG_LEVELS", &value)?;
    }
    if let Some(value) = read("PULSUS_INGEST_DEDUP") {
        cfg.writer.ingest_dedup = parse_bool("PULSUS_INGEST_DEDUP", &value)?;
    }
    if let Some(value) = read("PULSUS_INGEST_DEDUP_WINDOW") {
        cfg.writer.ingest_dedup_window = parse_dur("PULSUS_INGEST_DEDUP_WINDOW", &value)?;
    }
    if let Some(value) = read("PULSUS_INGEST_DEDUP_MAX_BYTES") {
        cfg.writer.ingest_dedup_max_bytes = parse_size("PULSUS_INGEST_DEDUP_MAX_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_METRICS_LANDING_RETRIES") {
        cfg.writer.metrics_landing_retries = parse_int("PULSUS_METRICS_LANDING_RETRIES", &value)?;
    }
    if let Some(value) = read("PULSUS_METRICS_LANDING_INSERTERS") {
        cfg.writer.metrics_landing_inserters =
            parse_int("PULSUS_METRICS_LANDING_INSERTERS", &value)?;
    }
    if let Some(value) = read("PULSUS_METRICS_LANDING_MAX_ROWS") {
        cfg.writer.metrics_landing_max_rows = parse_int("PULSUS_METRICS_LANDING_MAX_ROWS", &value)?;
    }
    if let Some(value) = read("PULSUS_LOG_LANDING_RETRIES") {
        cfg.writer.log_landing_retries = parse_int("PULSUS_LOG_LANDING_RETRIES", &value)?;
    }
    if let Some(value) = read("PULSUS_LOG_LANDING_INSERTERS") {
        cfg.writer.log_landing_inserters = parse_int("PULSUS_LOG_LANDING_INSERTERS", &value)?;
    }
    if let Some(value) = read("PULSUS_LOG_LANDING_MAX_ROWS") {
        cfg.writer.log_landing_max_rows = parse_int("PULSUS_LOG_LANDING_MAX_ROWS", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACE_LANDING_RETRIES") {
        cfg.writer.trace_landing_retries = parse_int("PULSUS_TRACE_LANDING_RETRIES", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACE_LANDING_INSERTERS") {
        cfg.writer.trace_landing_inserters = parse_int("PULSUS_TRACE_LANDING_INSERTERS", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACE_LANDING_MAX_ROWS") {
        cfg.writer.trace_landing_max_rows = parse_int("PULSUS_TRACE_LANDING_MAX_ROWS", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILE_LANDING_RETRIES") {
        cfg.writer.profile_landing_retries = parse_int("PULSUS_PROFILE_LANDING_RETRIES", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILE_LANDING_INSERTERS") {
        cfg.writer.profile_landing_inserters =
            parse_int("PULSUS_PROFILE_LANDING_INSERTERS", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILE_LANDING_MAX_ROWS") {
        cfg.writer.profile_landing_max_rows = parse_int("PULSUS_PROFILE_LANDING_MAX_ROWS", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILE_MAX_BODY_BYTES") {
        cfg.writer.profile_max_body_bytes = parse_size("PULSUS_PROFILE_MAX_BODY_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_DELIVERY_TENANT_PARTS") {
        cfg.writer.delivery_tenant_parts = parse_int("PULSUS_DELIVERY_TENANT_PARTS", &value)?;
    }
    if let Some(value) = read("PULSUS_DELIVERY_SPOOL_BYTES") {
        cfg.writer.delivery_spool_bytes = parse_size("PULSUS_DELIVERY_SPOOL_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_LANDING_BATCH_MS") {
        cfg.writer.landing_batch_ms = parse_int("PULSUS_LANDING_BATCH_MS", &value)?;
    }
    if let Some(value) = read("PULSUS_METRICS_EXP_HISTOGRAM_MODE") {
        cfg.exp_histogram_mode = parse_enum("PULSUS_METRICS_EXP_HISTOGRAM_MODE", &value)?;
    }
    if let Some(value) = read("PULSUS_OTLP_TRANSLATION_STRATEGY") {
        cfg.otlp_translation_strategy = parse_enum("PULSUS_OTLP_TRANSLATION_STRATEGY", &value)?;
    }
    if let Some(value) = read("PULSUS_OTLP_PROMOTE_SCOPE_METADATA") {
        cfg.otlp_promote_scope_metadata = parse_bool("PULSUS_OTLP_PROMOTE_SCOPE_METADATA", &value)?;
    }
    if let Some(value) = read("PULSUS_CACHE_TTL") {
        cfg.reader.cache_ttl = parse_dur("PULSUS_CACHE_TTL", &value)?;
    }
    if let Some(value) = read("PULSUS_CACHE_MAX_SERIES") {
        cfg.reader.cache_max_series = parse_int("PULSUS_CACHE_MAX_SERIES", &value)?;
    }
    if let Some(value) = read("PULSUS_CACHE_WINDOW") {
        cfg.reader.cache_window = parse_dur("PULSUS_CACHE_WINDOW", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_MAX_SAMPLES") {
        cfg.reader.promql_max_samples = parse_int("PULSUS_PROMQL_MAX_SAMPLES", &value)?;
    }
    if let Some(listed) = read("PULSUS_SHOW_PERSONAL_DATA") {
        cfg.reader.show_personal_data = match listed.as_str() {
            "" => Vec::new(),
            _ => listed
                .split(',')
                .map(|tenant| tenant.trim().to_owned())
                .collect(),
        };
    }
    if let Some(value) = read("PULSUS_COST_MAX_SERIES") {
        cfg.reader.cost_max_series = parse_int("PULSUS_COST_MAX_SERIES", &value)?;
    }
    if let Some(value) = read("PULSUS_COST_MAX_ROWS_READ") {
        cfg.reader.cost_max_rows_read = parse_int("PULSUS_COST_MAX_ROWS_READ", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_LOOKBACK") {
        cfg.reader.promql_lookback = parse_dur("PULSUS_PROMQL_LOOKBACK", &value)?;
    }
    // Issue #18 part 2c: whole seconds from 1 s to 3600 s, `validate`'s
    // rule, so the YAML key and the variable get the same one.
    if let Some(value) = read("PULSUS_PROMQL_MAX_REPLICA_DELAY") {
        cfg.reader.promql_max_replica_delay = parse_dur("PULSUS_PROMQL_MAX_REPLICA_DELAY", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS") {
        cfg.reader.promql_experimental_functions =
            parse_bool("PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_MAX_METRIC_FANOUT") {
        cfg.reader.promql_max_metric_fanout = parse_int("PULSUS_PROMQL_MAX_METRIC_FANOUT", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_MAX_CACHE_SCAN") {
        cfg.reader.promql_max_cache_scan = parse_int("PULSUS_PROMQL_MAX_CACHE_SCAN", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_MAX_INFO_SERIES") {
        cfg.reader.promql_max_info_series = parse_int("PULSUS_PROMQL_MAX_INFO_SERIES", &value)?;
    }
    if let Some(value) = read("PULSUS_LOGQL_SCAN_BUDGET_BYTES") {
        cfg.reader.logql_scan_budget_bytes = parse_size("PULSUS_LOGQL_SCAN_BUDGET_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_LOGQL_PIPELINE_SCAN_FACTOR") {
        cfg.reader.logql_pipeline_scan_factor =
            parse_int("PULSUS_LOGQL_PIPELINE_SCAN_FACTOR", &value)?;
    }
    if let Some(value) = read("PULSUS_TEMPLATE_TIMEZONE") {
        cfg.reader.template_timezone = parse_tz("PULSUS_TEMPLATE_TIMEZONE", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACEQL_SCAN_BUDGET_ROWS") {
        cfg.reader.traceql_scan_budget_rows = parse_int("PULSUS_TRACEQL_SCAN_BUDGET_ROWS", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACEQL_MAX_DEPTH") {
        cfg.reader.traceql_max_depth = parse_int("PULSUS_TRACEQL_MAX_DEPTH", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACEQL_MAX_SERIES") {
        cfg.reader.traceql_max_series = parse_int("PULSUS_TRACEQL_MAX_SERIES", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACEQL_TAG_LOOKBACK") {
        cfg.reader.traceql_tag_lookback = parse_dur("PULSUS_TRACEQL_TAG_LOOKBACK", &value)?;
    }
    // Issue #821: the profiles read limits and ceilings.
    if let Some(value) = read("PULSUS_PROFILES_MAX_QUERY_LENGTH") {
        cfg.reader.profiles_max_query_length =
            parse_dur("PULSUS_PROFILES_MAX_QUERY_LENGTH", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILES_MAX_QUERY_LOOKBACK") {
        cfg.reader.profiles_max_query_lookback =
            parse_dur("PULSUS_PROFILES_MAX_QUERY_LOOKBACK", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILES_SCAN_BUDGET_ROWS") {
        cfg.reader.profiles_scan_budget_rows =
            parse_int("PULSUS_PROFILES_SCAN_BUDGET_ROWS", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILES_MAX_TREE_NODES") {
        cfg.reader.profiles_max_tree_nodes = parse_int("PULSUS_PROFILES_MAX_TREE_NODES", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILES_MAX_RESULT_BYTES") {
        cfg.reader.profiles_max_result_bytes =
            parse_int("PULSUS_PROFILES_MAX_RESULT_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILES_QUERY_MEMORY_BYTES") {
        cfg.reader.profiles_query_memory_bytes =
            parse_int("PULSUS_PROFILES_QUERY_MEMORY_BYTES", &value)?;
    }
    // Issue #823: the flame graph's node counts.
    if let Some(value) = read("PULSUS_PROFILES_MAX_NODES_DEFAULT") {
        cfg.reader.profiles_max_nodes_default =
            parse_int("PULSUS_PROFILES_MAX_NODES_DEFAULT", &value)?;
    }
    if let Some(value) = read("PULSUS_PROFILES_MAX_NODES_MAX") {
        cfg.reader.profiles_max_nodes_max = parse_int("PULSUS_PROFILES_MAX_NODES_MAX", &value)?;
    }
    // Issue #398: the three per-surface read memory ceilings. Plain
    // integers (bytes), rather than the `ByteSize`-parsed `PULSUS_LOGQL_SCAN_BUDGET_BYTES`.
    if let Some(value) = read("PULSUS_LOGQL_READ_MAX_MEMORY_BYTES") {
        cfg.reader.logql_read_max_memory_bytes =
            parse_int("PULSUS_LOGQL_READ_MAX_MEMORY_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_LOGQL_MAX_ENTRIES_LIMIT") {
        cfg.reader.logql_max_entries_limit = parse_int("PULSUS_LOGQL_MAX_ENTRIES_LIMIT", &value)?;
    }
    if let Some(value) = read("PULSUS_PROMQL_READ_MAX_MEMORY_BYTES") {
        cfg.reader.promql_read_max_memory_bytes =
            parse_int("PULSUS_PROMQL_READ_MAX_MEMORY_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES") {
        cfg.reader.traceql_read_max_memory_bytes =
            parse_int("PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_QUERY_EVAL_CONCURRENCY") {
        cfg.reader.query_eval_concurrency = parse_int("PULSUS_QUERY_EVAL_CONCURRENCY", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_POLL_INTERVAL") {
        cfg.reader.tail_poll_interval = parse_dur("PULSUS_TAIL_POLL_INTERVAL", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_MAX_DELAY") {
        cfg.reader.tail_max_delay = parse_dur("PULSUS_TAIL_MAX_DELAY", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_MAX_CONNECTIONS") {
        cfg.reader.tail_max_connections = parse_int("PULSUS_TAIL_MAX_CONNECTIONS", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_MAX_ENTRIES_PER_FRAME") {
        cfg.reader.tail_max_entries_per_frame =
            parse_int("PULSUS_TAIL_MAX_ENTRIES_PER_FRAME", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_CHANNEL_DEPTH") {
        cfg.reader.tail_channel_depth = parse_int("PULSUS_TAIL_CHANNEL_DEPTH", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_SEND_TIMEOUT") {
        cfg.reader.tail_send_timeout = parse_dur("PULSUS_TAIL_SEND_TIMEOUT", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_MAX_FETCH_LIMIT") {
        cfg.reader.tail_max_fetch_limit = parse_int("PULSUS_TAIL_MAX_FETCH_LIMIT", &value)?;
    }
    if let Some(value) = read("PULSUS_TAIL_CATCHUP_SLICE") {
        cfg.reader.tail_catchup_slice = parse_dur("PULSUS_TAIL_CATCHUP_SLICE", &value)?;
    }
    if let Some(value) = read("PULSUS_READ_CACHE_BYTES") {
        cfg.reader.read_cache_bytes = parse_size("PULSUS_READ_CACHE_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_READ_CACHE_TENANT_SHARE") {
        cfg.reader.read_cache_tenant_share = parse_int("PULSUS_READ_CACHE_TENANT_SHARE", &value)?;
    }
    if let Some(value) = read("PULSUS_RECENT_METRICS_BYTES") {
        cfg.reader.recent_metrics_bytes = parse_size("PULSUS_RECENT_METRICS_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_RECENT_REQUEST_WARN_BYTES") {
        cfg.reader.recent_request_warn_bytes =
            parse_size("PULSUS_RECENT_REQUEST_WARN_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_RECENT_REQUEST_LIMIT_BYTES") {
        cfg.reader.recent_request_limit_bytes =
            parse_size("PULSUS_RECENT_REQUEST_LIMIT_BYTES", &value)?;
    }
    if let Some(value) = read("PULSUS_RECENT_MAX_CONCURRENT") {
        cfg.reader.recent_max_concurrent = parse_int("PULSUS_RECENT_MAX_CONCURRENT", &value)?;
    }
    if let Some(value) = read("PULSUS_PEER_MAX_CONCURRENT") {
        cfg.reader.peer_max_concurrent = parse_int("PULSUS_PEER_MAX_CONCURRENT", &value)?;
    }
    if let Some(value) = read("PULSUS_RULER_ENABLED") {
        cfg.ruler.enabled = parse_bool("PULSUS_RULER_ENABLED", &value)?;
    }
    if let Some(value) = read("PULSUS_RULER_POLL_INTERVAL") {
        cfg.ruler.poll_interval = parse_dur("PULSUS_RULER_POLL_INTERVAL", &value)?;
    }
    if let Some(value) = read("PULSUS_RULER_MAX_RESULT_BYTES") {
        cfg.ruler.max_result_bytes = parse_size("PULSUS_RULER_MAX_RESULT_BYTES", &value)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **T-P4e-2**: `PULSUS_PROMQL_GROUPED_PUSH` is no longer read: it is
    /// not listed, and whatever it holds the configuration is the default.
    #[test]
    fn t_p4e_2_the_push_variable_is_ignored() {
        assert!(
            !ALL_ENV_VARS.contains(&"PULSUS_PROMQL_GROUPED_PUSH"),
            "ALL_ENV_VARS lists the removed variable"
        );
        let base = {
            let mut cfg = Config::default();
            apply_env(&mut cfg).expect("the environment as it is");
            cfg.to_redacted_yaml().expect("dump")
        };
        for value in ["false", "maybe"] {
            // SAFETY: test-only; no other test in this crate reads this
            // variable.
            unsafe { std::env::set_var("PULSUS_PROMQL_GROUPED_PUSH", value) };
            let mut cfg = Config::default();
            let got = apply_env(&mut cfg).map(|()| cfg.to_redacted_yaml().expect("dump"));
            unsafe { std::env::remove_var("PULSUS_PROMQL_GROUPED_PUSH") };
            match got {
                Ok(dump) => assert_eq!(dump, base, "{value}: the configuration moved"),
                Err(e) => panic!("{value}: refused at load: {e}"),
            }
        }
    }

    #[test]
    fn all_env_vars_has_no_duplicates() {
        let mut sorted = ALL_ENV_VARS.to_vec();
        sorted.sort_unstable();
        let mut deduped = sorted.clone();
        deduped.dedup();
        assert_eq!(sorted, deduped, "ALL_ENV_VARS must not contain duplicates");
    }

    #[test]
    fn parse_bool_accepts_true_false_1_0() {
        assert!(parse_bool("X", "true").unwrap());
        assert!(parse_bool("X", "1").unwrap());
        assert!(!parse_bool("X", "false").unwrap());
        assert!(!parse_bool("X", "0").unwrap());
    }

    #[test]
    fn parse_bool_rejects_other_values() {
        assert!(parse_bool("X", "yes").is_err());
    }

    /// Issue #85 (M6-08c): a non-integer `PULSUS_PROMQL_MAX_METRIC_FANOUT`
    /// is rejected at config load through the shared `parse_int` path.
    #[test]
    fn invalid_promql_max_metric_fanout_is_rejected_at_load() {
        let err = parse_int::<u64>("PULSUS_PROMQL_MAX_METRIC_FANOUT", "not-a-number").unwrap_err();
        assert!(err.to_string().contains("PULSUS_PROMQL_MAX_METRIC_FANOUT"));
    }

    /// Issue #89 (retroactive re-review): a non-integer
    /// `PULSUS_PROMQL_MAX_CACHE_SCAN` is rejected at config load through
    /// the shared `parse_int` path.
    #[test]
    fn invalid_promql_max_cache_scan_is_rejected_at_load() {
        let err = parse_int::<u64>("PULSUS_PROMQL_MAX_CACHE_SCAN", "not-a-number").unwrap_err();
        assert!(err.to_string().contains("PULSUS_PROMQL_MAX_CACHE_SCAN"));
    }

    /// Issue #82 (retroactive re-review): a non-integer
    /// `PULSUS_PROMQL_MAX_INFO_SERIES` is rejected at config load through
    /// the shared `parse_int` path.
    #[test]
    fn invalid_promql_max_info_series_is_rejected_at_load() {
        let err = parse_int::<u64>("PULSUS_PROMQL_MAX_INFO_SERIES", "not-a-number").unwrap_err();
        assert!(err.to_string().contains("PULSUS_PROMQL_MAX_INFO_SERIES"));
    }
}
