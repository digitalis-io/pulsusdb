//! Exhaustive, table-driven proof that every documented environment
//! variable (docs/configuration.md §§1–8) parses. Each row
//! clears the environment, sets only its own variable, calls `parse()`
//! (not `load()` — see issue #2 architect plan amendment 2), and asserts
//! the target field. `PULSUS_AUTH_USER`/`PULSUS_AUTH_PASSWORD` need no
//! special-casing because `parse()` performs no cross-field validation
//! (the one-sided basic-auth rule lives in `validate()`).
//!
//! A set-equality assertion against `pulsus_config::ALL_ENV_VARS` makes a
//! missing or misnamed row (or a variable `apply_env` doesn't wire up) a
//! red build; a second one, against the tables in docs/configuration.md
//! §§1–8 read from the file, makes a missing or extra documented variable
//! one.

mod support;

use std::time::Duration;

use pulsus_config::{
    ByteSize, ChProto, Config, ExpHistogramMode, HumanDuration, InsertMode, LogLevel, Mode,
    OtlpTranslationStrategy,
};

struct Row {
    var: &'static str,
    value: &'static str,
    check: fn(&Config) -> bool,
}

const ROWS: &[Row] = &[
    Row {
        var: "PULSUS_MODE",
        value: "writer",
        check: |c| c.mode == Mode::Writer,
    },
    Row {
        var: "PULSUS_HOST",
        value: "row-host",
        check: |c| c.host == "row-host",
    },
    Row {
        var: "PULSUS_PORT",
        value: "4444",
        check: |c| c.port == 4444,
    },
    Row {
        var: "PULSUS_LOG_LEVEL",
        value: "trace",
        check: |c| c.log_level == LogLevel::Trace,
    },
    Row {
        var: "PULSUS_AUTH_USER",
        value: "row-user",
        check: |c| c.auth_user.as_deref() == Some("row-user"),
    },
    Row {
        var: "PULSUS_AUTH_PASSWORD",
        value: "row-pass",
        check: |c| c.auth_password.as_ref().map(|s| s.expose()) == Some("row-pass"),
    },
    Row {
        var: "PULSUS_ADMIN_USER",
        value: "row-admin",
        check: |c| c.admin_user.as_deref() == Some("row-admin"),
    },
    Row {
        var: "PULSUS_ADMIN_PASSWORD",
        value: "row-admin-pass",
        check: |c| c.admin_password.as_ref().map(|s| s.expose()) == Some("row-admin-pass"),
    },
    Row {
        var: "PULSUS_COMPAT_ENDPOINTS",
        value: "true",
        check: |c| c.compat_endpoints,
    },
    Row {
        var: "PULSUS_CORS_ORIGIN",
        value: "https://row.example",
        check: |c| c.cors_origin == "https://row.example",
    },
    Row {
        var: "PULSUS_QUERY_TIMEOUT",
        value: "45s",
        check: |c| c.query_timeout.0 == Duration::from_secs(45),
    },
    Row {
        var: "PULSUS_SLOW_QUERY_THRESHOLD",
        value: "250ms",
        check: |c| c.slow_query_threshold == Some(HumanDuration(Duration::from_millis(250))),
    },
    Row {
        var: "PULSUS_TLS_CERT",
        value: "/row/server.crt",
        check: |c| c.tls_cert.as_deref() == Some("/row/server.crt"),
    },
    Row {
        var: "PULSUS_TLS_KEY",
        value: "/row/server.key",
        check: |c| c.tls_key.as_deref() == Some("/row/server.key"),
    },
    Row {
        var: "CLICKHOUSE_SERVER",
        value: "row-ch",
        check: |c| c.clickhouse.server == "row-ch",
    },
    Row {
        var: "CLICKHOUSE_SERVERS",
        value: "ch1:8123=az-a,ch2=az-b",
        check: |cfg| {
            cfg.clickhouse.servers.len() == 2
                && cfg.clickhouse.servers[0].host == "ch1"
                && cfg.clickhouse.servers[0].http_port == Some(8123)
                && cfg.clickhouse.servers[0].zone.as_deref() == Some("az-a")
                && cfg.clickhouse.servers[1].host == "ch2"
                && cfg.clickhouse.servers[1].http_port.is_none()
                && cfg.clickhouse.servers[1].zone.as_deref() == Some("az-b")
        },
    },
    Row {
        var: "CLICKHOUSE_PORT",
        value: "9111",
        check: |c| c.clickhouse.port == 9111,
    },
    Row {
        var: "CLICKHOUSE_HTTP_PORT",
        value: "8111",
        check: |c| c.clickhouse.http_port == 8111,
    },
    Row {
        var: "CLICKHOUSE_DB",
        value: "row-db",
        check: |c| c.clickhouse.database == "row-db",
    },
    Row {
        var: "CLICKHOUSE_AUTH",
        value: "row-user:row-pass",
        check: |cfg| {
            cfg.clickhouse.auth.user == "row-user"
                && cfg.clickhouse.auth.password.expose() == "row-pass"
        },
    },
    Row {
        var: "CLICKHOUSE_PROTO",
        value: "https",
        check: |c| c.clickhouse.proto == ChProto::Https,
    },
    Row {
        var: "CLICKHOUSE_TLS_SKIP_VERIFY",
        value: "true",
        check: |c| c.clickhouse.tls_skip_verify,
    },
    Row {
        var: "CLICKHOUSE_TLS_CA_FILE",
        value: "/etc/ch/ca.crt",
        check: |c| c.clickhouse.tls_ca_file.as_deref() == Some("/etc/ch/ca.crt"),
    },
    Row {
        var: "PULSUS_CH_POOL_SIZE",
        value: "32",
        check: |c| c.clickhouse.pool_size == 32,
    },
    Row {
        var: "CLICKHOUSE_INSERT_QUORUM",
        value: "2",
        check: |c| c.clickhouse.insert_quorum == 2,
    },
    Row {
        var: "CLICKHOUSE_INSERT_QUORUM_PARALLEL",
        value: "false",
        check: |c| !c.clickhouse.insert_quorum_parallel,
    },
    Row {
        var: "CLICKHOUSE_INSERT_QUORUM_TIMEOUT",
        value: "90s",
        check: |c| c.clickhouse.insert_quorum_timeout.0 == Duration::from_secs(90),
    },
    Row {
        var: "CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY",
        value: "true",
        check: |c| c.clickhouse.select_sequential_consistency,
    },
    Row {
        var: "PULSUS_TRACEQL_INDEXED_ATTRIBUTES",
        value: "span.app.request.id,event.exception.type",
        check: |c| c.traceql_indexed_attributes == ["span.app.request.id", "event.exception.type"],
    },
    Row {
        var: "PULSUS_STORAGE_POLICY",
        value: "row-policy",
        check: |c| c.storage_policy.as_deref() == Some("row-policy"),
    },
    Row {
        var: "PULSUS_LOG_ROLLUP_RESOLUTION",
        value: "15s",
        check: |c| c.log_rollup_resolution.0 == Duration::from_secs(15),
    },
    Row {
        var: "PULSUS_CLUSTER",
        value: "row-cluster",
        check: |c| c.cluster.as_deref() == Some("row-cluster"),
    },
    Row {
        var: "PULSUS_DIST_SUFFIX",
        value: "_row",
        check: |c| c.dist_suffix == "_row",
    },
    Row {
        var: "PULSUS_SKIP_UNAVAILABLE_SHARDS",
        value: "true",
        check: |c| c.skip_unavailable_shards,
    },
    Row {
        var: "PULSUS_AVAILABILITY_ZONE",
        value: "az-a",
        check: |c| c.availability_zone.as_deref() == Some("az-a"),
    },
    Row {
        var: "PULSUS_AZ_DETECT",
        value: "auto",
        check: |c| c.az_detect == pulsus_config::AzDetect::Auto,
    },
    Row {
        var: "PULSUS_READ_SPREAD",
        value: "zone",
        check: |c| c.read_spread == pulsus_config::ReadSpread::Zone,
    },
    Row {
        var: "PULSUS_PEERS",
        value: "a=row-host:1,b=row-host:2",
        check: |c| c.peers == ["a=row-host:1", "b=row-host:2"],
    },
    Row {
        var: "PULSUS_PEER_SELF",
        value: "b",
        check: |c| c.peer_self.as_deref() == Some("b"),
    },
    Row {
        var: "PULSUS_PEER_LISTEN",
        value: "row-host:9300",
        check: |c| c.peer_listen.as_deref() == Some("row-host:9300"),
    },
    Row {
        var: "PULSUS_PEER_TLS_CA_FILE",
        value: "row-ca.pem",
        check: |c| c.peer_tls_ca_file.as_deref() == Some("row-ca.pem"),
    },
    Row {
        var: "PULSUS_BATCH_BYTES",
        value: "4MiB",
        check: |c| c.writer.batch_bytes == ByteSize(4 * 1024 * 1024),
    },
    Row {
        var: "PULSUS_BATCH_MS",
        value: "999",
        check: |c| c.writer.batch_ms == 999,
    },
    Row {
        var: "PULSUS_INSERT_MODE",
        value: "async",
        check: |c| c.writer.insert_mode == InsertMode::Async,
    },
    Row {
        var: "PULSUS_INGEST_QUEUE_BYTES",
        value: "8MiB",
        check: |c| c.writer.ingest_queue_bytes == ByteSize(8 * 1024 * 1024),
    },
    Row {
        var: "PULSUS_LOG_PATTERNS",
        value: "false",
        check: |c| !c.writer.log_patterns,
    },
    Row {
        var: "PULSUS_INGEST_DEDUP",
        value: "false",
        check: |c| !c.writer.ingest_dedup,
    },
    Row {
        var: "PULSUS_INGEST_DEDUP_WINDOW",
        value: "90s",
        check: |c| c.writer.ingest_dedup_window.0 == Duration::from_secs(90),
    },
    Row {
        var: "PULSUS_INGEST_DEDUP_MAX_BYTES",
        value: "32MiB",
        check: |c| c.writer.ingest_dedup_max_bytes == ByteSize(32 * 1024 * 1024),
    },
    Row {
        var: "PULSUS_DISCOVER_LOG_LEVELS",
        value: "false",
        check: |c| !c.writer.discover_log_levels,
    },
    // Issue #603: the metrics landing table's five dials.
    Row {
        var: "PULSUS_METRICS_DEDUP_WINDOW",
        value: "5000",
        check: |c| c.metrics_dedup_window == 5_000,
    },
    Row {
        var: "PULSUS_METRICS_LANDING_RETRIES",
        value: "5",
        check: |c| c.writer.metrics_landing_retries == 5,
    },
    Row {
        var: "PULSUS_METRICS_LANDING_INSERTERS",
        value: "8",
        check: |c| c.writer.metrics_landing_inserters == 8,
    },
    Row {
        var: "PULSUS_METRICS_LANDING_MAX_ROWS",
        value: "2000000",
        check: |c| c.writer.metrics_landing_max_rows == 2_000_000,
    },
    // **T35.** Issue #603: the logs landing table's five dials. A key with a
    // range check and no `env.rs` parse passes the range case and fails here.
    Row {
        var: "PULSUS_LOG_DEDUP_WINDOW",
        value: "5000",
        check: |c| c.log_dedup_window == 5_000,
    },
    Row {
        var: "PULSUS_LOG_LANDING_RETRIES",
        value: "5",
        check: |c| c.writer.log_landing_retries == 5,
    },
    Row {
        var: "PULSUS_LOG_LANDING_INSERTERS",
        value: "8",
        check: |c| c.writer.log_landing_inserters == 8,
    },
    Row {
        var: "PULSUS_LOG_LANDING_MAX_ROWS",
        value: "2000000",
        check: |c| c.writer.log_landing_max_rows == 2_000_000,
    },
    Row {
        var: "PULSUS_TRACE_DEDUP_WINDOW",
        value: "7000",
        check: |c| c.trace_dedup_window == 7_000,
    },
    Row {
        var: "PULSUS_PROFILE_DEDUP_WINDOW",
        value: "7000",
        check: |c| c.profile_dedup_window == 7_000,
    },
    Row {
        var: "PULSUS_TRACE_LANDING_RETRIES",
        value: "5",
        check: |c| c.writer.trace_landing_retries == 5,
    },
    Row {
        var: "PULSUS_TRACE_LANDING_INSERTERS",
        value: "8",
        check: |c| c.writer.trace_landing_inserters == 8,
    },
    Row {
        var: "PULSUS_TRACE_LANDING_MAX_ROWS",
        value: "2000000",
        check: |c| c.writer.trace_landing_max_rows == 2_000_000,
    },
    Row {
        var: "PULSUS_PROFILE_LANDING_RETRIES",
        value: "5",
        check: |c| c.writer.profile_landing_retries == 5,
    },
    Row {
        var: "PULSUS_PROFILE_LANDING_INSERTERS",
        value: "8",
        check: |c| c.writer.profile_landing_inserters == 8,
    },
    Row {
        var: "PULSUS_PROFILE_LANDING_MAX_ROWS",
        value: "2000000",
        check: |c| c.writer.profile_landing_max_rows == 2_000_000,
    },
    Row {
        var: "PULSUS_PROFILE_MAX_BODY_BYTES",
        value: "1MiB",
        check: |c| c.writer.profile_max_body_bytes == ByteSize(1024 * 1024),
    },
    Row {
        var: "PULSUS_DELIVERY_TENANT_PARTS",
        value: "2",
        check: |config| config.writer.delivery_tenant_parts == 2,
    },
    Row {
        var: "PULSUS_DELIVERY_SPOOL_BYTES",
        value: "10GiB",
        check: |config| config.writer.delivery_spool_bytes == ByteSize(10 << 30),
    },
    Row {
        var: "PULSUS_LANDING_BATCH_MS",
        value: "250",
        check: |c| c.writer.landing_batch_ms == 250,
    },
    Row {
        var: "PULSUS_METRICS_EXP_HISTOGRAM_MODE",
        value: "native",
        check: |c| c.exp_histogram_mode == ExpHistogramMode::Native,
    },
    Row {
        var: "PULSUS_OTLP_TRANSLATION_STRATEGY",
        value: "NoTranslation",
        check: |c| c.otlp_translation_strategy == OtlpTranslationStrategy::NoTranslation,
    },
    Row {
        var: "PULSUS_OTLP_PROMOTE_SCOPE_METADATA",
        value: "true",
        check: |c| c.otlp_promote_scope_metadata,
    },
    Row {
        var: "PULSUS_CACHE_TTL",
        value: "90s",
        check: |c| c.reader.cache_ttl.0 == Duration::from_secs(90),
    },
    Row {
        var: "PULSUS_CACHE_MAX_SERIES",
        value: "12345",
        check: |c| c.reader.cache_max_series == 12345,
    },
    Row {
        var: "PULSUS_CACHE_WINDOW",
        value: "48h",
        check: |c| c.reader.cache_window.0 == Duration::from_secs(48 * 3_600),
    },
    Row {
        var: "PULSUS_PROMQL_MAX_SAMPLES",
        value: "42",
        check: |c| c.reader.promql_max_samples == 42,
    },
    Row {
        var: "PULSUS_PROMQL_LOOKBACK",
        value: "7m",
        check: |c| c.reader.promql_lookback.0 == Duration::from_secs(7 * 60),
    },
    Row {
        var: "PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS",
        value: "true",
        check: |c| c.reader.promql_experimental_functions,
    },
    Row {
        var: "PULSUS_PROMQL_MAX_METRIC_FANOUT",
        value: "250",
        check: |c| c.reader.promql_max_metric_fanout == 250,
    },
    Row {
        var: "PULSUS_COST_MAX_SERIES",
        value: "12",
        check: |config| config.reader.cost_max_series == 12,
    },
    Row {
        var: "PULSUS_SHOW_PERSONAL_DATA",
        value: "t1,t2",
        check: |config| config.reader.show_personal_data == ["t1", "t2"],
    },
    Row {
        var: "PULSUS_COST_MAX_ROWS_READ",
        value: "34",
        check: |config| config.reader.cost_max_rows_read == 34,
    },
    Row {
        var: "PULSUS_PROMQL_MAX_CACHE_SCAN",
        value: "500",
        check: |c| c.reader.promql_max_cache_scan == 500,
    },
    Row {
        var: "PULSUS_PROMQL_MAX_INFO_SERIES",
        value: "750",
        check: |c| c.reader.promql_max_info_series == 750,
    },
    Row {
        var: "PULSUS_LOGQL_SCAN_BUDGET_BYTES",
        value: "1GiB",
        check: |c| c.reader.logql_scan_budget_bytes == ByteSize(1024 * 1024 * 1024),
    },
    Row {
        var: "PULSUS_LOGQL_PIPELINE_SCAN_FACTOR",
        value: "25",
        check: |c| c.reader.logql_pipeline_scan_factor == 25,
    },
    Row {
        var: "PULSUS_TEMPLATE_TIMEZONE",
        value: "Europe/London",
        check: |c| c.reader.template_timezone.name() == "Europe/London",
    },
    Row {
        var: "PULSUS_TRACEQL_SCAN_BUDGET_ROWS",
        value: "12345",
        check: |c| c.reader.traceql_scan_budget_rows == 12_345,
    },
    Row {
        var: "PULSUS_TRACEQL_MAX_DEPTH",
        value: "128",
        check: |c| c.reader.traceql_max_depth == 128,
    },
    Row {
        var: "PULSUS_TRACEQL_MAX_SERIES",
        value: "250",
        check: |c| c.reader.traceql_max_series == 250,
    },
    Row {
        var: "PULSUS_TRACEQL_TAG_LOOKBACK",
        value: "6h",
        check: |c| c.reader.traceql_tag_lookback.0 == Duration::from_secs(6 * 3_600),
    },
    Row {
        var: "PULSUS_PROFILES_MAX_QUERY_LENGTH",
        value: "2h",
        check: |c| c.reader.profiles_max_query_length.0 == Duration::from_secs(2 * 3_600),
    },
    Row {
        var: "PULSUS_PROFILES_MAX_QUERY_LOOKBACK",
        value: "3d",
        check: |c| c.reader.profiles_max_query_lookback.0 == Duration::from_secs(3 * 86_400),
    },
    Row {
        var: "PULSUS_PROFILES_SCAN_BUDGET_ROWS",
        value: "12345",
        check: |c| c.reader.profiles_scan_budget_rows == 12_345,
    },
    Row {
        var: "PULSUS_PROFILES_MAX_TREE_NODES",
        value: "4096",
        check: |c| c.reader.profiles_max_tree_nodes == 4_096,
    },
    Row {
        var: "PULSUS_PROFILES_MAX_RESULT_BYTES",
        value: "65536",
        check: |c| c.reader.profiles_max_result_bytes == 65_536,
    },
    Row {
        var: "PULSUS_PROFILES_QUERY_MEMORY_BYTES",
        value: "2097152",
        check: |c| c.reader.profiles_query_memory_bytes == 2_097_152,
    },
    Row {
        var: "PULSUS_PROFILES_MAX_NODES_DEFAULT",
        value: "4096",
        check: |c| c.reader.profiles_max_nodes_default == 4_096,
    },
    Row {
        var: "PULSUS_PROFILES_MAX_NODES_MAX",
        value: "65536",
        check: |c| c.reader.profiles_max_nodes_max == 65_536,
    },
    Row {
        var: "PULSUS_LOGQL_READ_MAX_MEMORY_BYTES",
        value: "2097152",
        check: |c| c.reader.logql_read_max_memory_bytes == 2_097_152,
    },
    Row {
        var: "PULSUS_LOGQL_MAX_ENTRIES_LIMIT",
        value: "777",
        check: |cfg| cfg.reader.logql_max_entries_limit == 777,
    },
    Row {
        var: "PULSUS_PROMQL_READ_MAX_MEMORY_BYTES",
        value: "3145728",
        check: |c| c.reader.promql_read_max_memory_bytes == 3_145_728,
    },
    Row {
        var: "PULSUS_PROMQL_MAX_REPLICA_DELAY",
        value: "1s",
        check: |c| c.reader.promql_max_replica_delay == HumanDuration(Duration::from_secs(1)),
    },
    Row {
        var: "PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES",
        value: "4194304",
        check: |c| c.reader.traceql_read_max_memory_bytes == 4_194_304,
    },
    Row {
        var: "PULSUS_QUERY_EVAL_CONCURRENCY",
        value: "64",
        check: |c| c.reader.query_eval_concurrency == 64,
    },
    Row {
        var: "PULSUS_TAIL_POLL_INTERVAL",
        value: "250ms",
        check: |c| c.reader.tail_poll_interval.0 == Duration::from_millis(250),
    },
    Row {
        var: "PULSUS_TAIL_MAX_DELAY",
        value: "3s",
        check: |c| c.reader.tail_max_delay.0 == Duration::from_secs(3),
    },
    Row {
        var: "PULSUS_TAIL_MAX_CONNECTIONS",
        value: "7",
        check: |c| c.reader.tail_max_connections == 7,
    },
    Row {
        var: "PULSUS_TAIL_MAX_ENTRIES_PER_FRAME",
        value: "123",
        check: |c| c.reader.tail_max_entries_per_frame == 123,
    },
    Row {
        var: "PULSUS_TAIL_CHANNEL_DEPTH",
        value: "9",
        check: |c| c.reader.tail_channel_depth == 9,
    },
    Row {
        var: "PULSUS_TAIL_SEND_TIMEOUT",
        value: "45s",
        check: |c| c.reader.tail_send_timeout.0 == Duration::from_secs(45),
    },
    Row {
        var: "PULSUS_TAIL_MAX_FETCH_LIMIT",
        value: "777",
        check: |c| c.reader.tail_max_fetch_limit == 777,
    },
    Row {
        var: "PULSUS_TAIL_CATCHUP_SLICE",
        value: "2m",
        check: |c| c.reader.tail_catchup_slice.0 == Duration::from_secs(120),
    },
    Row {
        var: "PULSUS_MEMORY_LIMIT_BYTES",
        value: "3GiB",
        check: |c| c.memory_limit_bytes == Some(ByteSize(3 * 1024 * 1024 * 1024)),
    },
    Row {
        var: "PULSUS_READ_CACHE_BYTES",
        value: "64MiB",
        check: |c| c.reader.read_cache_bytes.0 == 67_108_864,
    },
    Row {
        var: "PULSUS_READ_CACHE_TENANT_SHARE",
        value: "30",
        check: |c| c.reader.read_cache_tenant_share == 30,
    },
    Row {
        var: "PULSUS_RECENT_METRICS_BYTES",
        value: "64MiB",
        check: |c| c.reader.recent_metrics_bytes == ByteSize(64 * 1024 * 1024),
    },
    Row {
        var: "PULSUS_RECENT_REQUEST_WARN_BYTES",
        value: "1MiB",
        check: |c| c.reader.recent_request_warn_bytes == ByteSize(1024 * 1024),
    },
    Row {
        var: "PULSUS_RECENT_REQUEST_LIMIT_BYTES",
        value: "2GiB",
        check: |c| c.reader.recent_request_limit_bytes == ByteSize(2 * 1024 * 1024 * 1024),
    },
    Row {
        var: "PULSUS_RECENT_MAX_CONCURRENT",
        value: "9",
        check: |c| c.reader.recent_max_concurrent == 9,
    },
    Row {
        var: "PULSUS_PEER_MAX_CONCURRENT",
        value: "7",
        check: |c| c.reader.peer_max_concurrent == 7,
    },
    Row {
        var: "PULSUS_RULER_ENABLED",
        value: "true",
        check: |c| c.ruler.enabled,
    },
    Row {
        var: "PULSUS_RULER_POLL_INTERVAL",
        value: "20s",
        check: |c| c.ruler.poll_interval.0 == Duration::from_secs(20),
    },
    Row {
        var: "PULSUS_RULER_MAX_RESULT_BYTES",
        value: "3MiB",
        check: |c| c.ruler.max_result_bytes == ByteSize(3 * 1024 * 1024),
    },
];

#[test]
fn matrix_rows_exactly_match_all_env_vars() {
    let mut declared: Vec<&str> = ROWS.iter().map(|r| r.var).collect();
    declared.sort_unstable();
    let mut deduped = declared.clone();
    deduped.dedup();
    assert_eq!(
        declared.len(),
        deduped.len(),
        "env_matrix.rs must not repeat a variable"
    );

    let mut canonical: Vec<&str> = pulsus_config::ALL_ENV_VARS.to_vec();
    canonical.sort_unstable();
    assert_eq!(
        declared, canonical,
        "env_matrix.rs rows must exactly match ALL_ENV_VARS (set equality)"
    );
}

/// One row of a docs/configuration.md §§1–8 table: the variables its first
/// cell names (`PULSUS_AUTH_USER` / `PULSUS_AUTH_PASSWORD` is one row and
/// two variables) and its Default cell.
struct DocRow {
    vars: Vec<String>,
    default: String,
}

/// docs/configuration.md before `## 9. YAML file`, split into §7 (the
/// variables `schema/schema.sh` alone reads, issue #497) and the rest.
fn sections() -> (String, String) {
    let doc = support::repo_file("docs/configuration.md");
    let tables = doc
        .split_once("\n## 9. YAML file\n")
        .expect("docs/configuration.md has a `## 9. YAML file` line")
        .0;
    let (before, rest) = tables
        .split_once("\n## 7. ")
        .expect("docs/configuration.md has a §7 heading");
    let (seven, after) = rest
        .split_once("\n## 8. ")
        .expect("docs/configuration.md has a §8 heading");
    (format!("{before}\n## 8. {after}"), seven.to_string())
}

/// Every table row of docs/configuration.md §§1–6 and §8: each line
/// starting ``| ` ``.
fn documented_rows() -> Vec<DocRow> {
    rows_of(&sections().0)
}

fn rows_of(tables: &str) -> Vec<DocRow> {
    tables
        .lines()
        .filter(|line| line.starts_with("| `"))
        .map(|line| {
            let cells: Vec<&str> = line.split('|').collect();
            DocRow {
                vars: cells[1]
                    .split('/')
                    .map(|v| v.trim_matches(|c| c == ' ' || c == '`').to_string())
                    .collect(),
                default: cells[2].trim().to_string(),
            }
        })
        .collect()
}

/// Issue #497: §7 documents exactly the five variables `schema/schema.sh`
/// alone reads, and the binary reads none of them. Issue #18 part A added
/// `PULSUS_ROLLUP_LEVELS`, and its follow-up `PULSUS_ROLLUP_RANGES` and
/// `PULSUS_ROLLUP_COUNTER_BUCKETS`. Issue #743 part A added the four tiering
/// variables. Issue #743 part B added the two level lists, and issue #813
/// the profiles' landing hours and move age. Issue #1043 added CostQL's two,
/// and issue #1146 CarbonQL's two.
#[test]
fn section_7_names_the_script_s_retention_variables_and_the_binary_reads_none() {
    let mut got: Vec<String> = rows_of(&sections().1)
        .into_iter()
        .flat_map(|row| row.vars)
        .filter(|v| v.starts_with("PULSUS_"))
        .collect();
    got.sort_unstable();
    assert_eq!(
        got,
        [
            "PULSUS_CARBON_RETENTION_MONTHS",
            "PULSUS_CARBON_REVISION_RETENTION_DAYS",
            "PULSUS_COLD_VOLUME",
            "PULSUS_COST_RETENTION_MONTHS",
            "PULSUS_COST_REVISION_RETENTION_DAYS",
            "PULSUS_LOGS_HOT_DAYS",
            "PULSUS_LOG_LANDING_RETENTION_HOURS",
            "PULSUS_METRICS_HOT_DAYS",
            "PULSUS_METRICS_LANDING_RETENTION_HOURS",
            "PULSUS_PROFILES_HOT_DAYS",
            "PULSUS_PROFILE_LANDING_RETENTION_HOURS",
            "PULSUS_RETENTION_DAYS",
            "PULSUS_ROLLUP_COUNTER_BUCKETS",
            "PULSUS_ROLLUP_HOT_DAYS",
            "PULSUS_ROLLUP_LEVELS",
            "PULSUS_ROLLUP_RANGES",
            "PULSUS_ROLLUP_RETENTION_DAYS",
            "PULSUS_TRACES_HOT_DAYS",
            "PULSUS_TRACE_LANDING_RETENTION_HOURS",
        ],
        "§7's variables"
    );
    for var in &got {
        assert!(
            !pulsus_config::ALL_ENV_VARS.contains(&var.as_str()),
            "{var} is read by the binary"
        );
    }
}

#[test]
fn the_documented_tables_name_exactly_all_env_vars() {
    let mut documented: Vec<String> = documented_rows()
        .into_iter()
        .flat_map(|row| row.vars)
        .collect();
    documented.sort_unstable();
    let mut canonical: Vec<String> = pulsus_config::ALL_ENV_VARS
        .iter()
        .map(|v| v.to_string())
        .collect();
    canonical.sort_unstable();
    assert_eq!(
        documented, canonical,
        "docs/configuration.md §§1–8 must document exactly ALL_ENV_VARS, each once"
    );
}

/// docs/configuration.md §9: "Everything above maps 1:1 into YAML". Each
/// variable, set alone, changes exactly one leaf of the configuration, and
/// no two variables change the same one.
#[test]
fn each_variable_sets_exactly_one_yaml_key() {
    let _guard = support::lock_env();
    // A secret serialises as `***` whatever its value, so the admin
    // password, which has a default (issue #746), is compared by its value.
    let leaves_of = |cfg: &Config| {
        let mut leaves = support::leaf_values(&serde_norway::to_value(cfg).expect("serialise"));
        if let Some(password) = &cfg.admin_password {
            leaves.insert("admin_password".to_string(), password.expose().into());
        }
        leaves
    };
    let defaults = leaves_of(&Config::default());
    let mut setter: std::collections::BTreeMap<String, &str> = Default::default();
    for row in ROWS {
        support::clear_all();
        support::set(row.var, row.value);
        let cfg = pulsus_config::parse(None, None)
            .unwrap_or_else(|e| panic!("{}: parse() failed: {e}", row.var));
        let leaves = leaves_of(&cfg);
        let changed: Vec<&String> = leaves
            .iter()
            .filter(|(path, v)| defaults.get(*path) != Some(*v))
            .map(|(path, _)| path)
            .collect();
        assert_eq!(changed.len(), 1, "{} changes {changed:?}", row.var);
        if let Some(other) = setter.insert(changed[0].clone(), row.var) {
            panic!("{} and {other} both set {}", row.var, changed[0]);
        }
    }
    support::clear_all();
}

/// The rows whose Default cell is a word rather than a value, each with its
/// cell. Compared by equality, so neither the set nor a cell changes without
/// this list changing.
const NO_LITERAL_DEFAULT: &[(&str, &str)] = &[
    ("CLICKHOUSE_SERVERS", "unset"),
    ("CLICKHOUSE_TLS_CA_FILE", "unset"),
    ("PULSUS_AUTH_PASSWORD", "unset"),
    ("PULSUS_AUTH_USER", "unset"),
    ("PULSUS_AVAILABILITY_ZONE", "unset"),
    ("PULSUS_CLUSTER", "unset"),
    ("PULSUS_MEMORY_LIMIT_BYTES", "unset"),
    ("PULSUS_PEERS", "unset"),
    ("PULSUS_PEER_LISTEN", "this server's `PULSUS_PEERS` entry"),
    ("PULSUS_PEER_SELF", "unset"),
    ("PULSUS_PEER_TLS_CA_FILE", "unset"),
    ("PULSUS_SHOW_PERSONAL_DATA", "empty"),
    ("PULSUS_STORAGE_POLICY", "unset"),
    ("PULSUS_TLS_CERT", "unset"),
    ("PULSUS_TLS_KEY", "unset"),
    ("PULSUS_TRACEQL_INDEXED_ATTRIBUTES", "empty"),
];

/// Setting every variable of a row to the row's documented Default leaves
/// the configuration at the built-in default.
#[test]
fn each_documented_default_reproduces_the_built_in_default() {
    let _guard = support::lock_env();
    let mut no_literal: Vec<(String, String)> = Vec::new();
    for row in documented_rows() {
        let Some(literal) = row
            .default
            .strip_prefix('`')
            .and_then(|d| d.strip_suffix('`'))
            .filter(|d| !d.contains('`'))
        else {
            no_literal.extend(row.vars.iter().map(|v| (v.clone(), row.default.clone())));
            continue;
        };
        support::clear_all();
        for var in &row.vars {
            support::set(var, literal);
        }
        let cfg = pulsus_config::parse(None, None)
            .unwrap_or_else(|e| panic!("{:?} = {literal:?}: parse() failed: {e}", row.vars));
        assert_eq!(
            cfg,
            Config::default(),
            "{:?}: the documented default {literal:?} is not the built-in default",
            row.vars
        );
    }
    support::clear_all();
    no_literal.sort_unstable();
    let want: Vec<(String, String)> = NO_LITERAL_DEFAULT
        .iter()
        .map(|(var, cell)| (var.to_string(), cell.to_string()))
        .collect();
    assert_eq!(
        no_literal, want,
        "the rows whose Default is a word, with the word"
    );
}

#[test]
fn each_documented_env_var_parses_in_isolation() {
    let _guard = support::lock_env();

    for row in ROWS {
        support::clear_all();
        support::set(row.var, row.value);

        let cfg = pulsus_config::parse(None, None)
            .unwrap_or_else(|e| panic!("{}: parse() failed unexpectedly: {e}", row.var));
        assert!(
            (row.check)(&cfg),
            "{}: value {:?} did not produce the expected field value",
            row.var,
            row.value
        );
    }

    support::clear_all();
}

/// `PULSUS_OTLP_TRANSLATION_STRATEGY` has four valid values, spelled
/// exactly as Prometheus v3.13.0 spells them
/// (`otlptranslator@v1.0.0/strategy.go:254-289`) so a value copied out of
/// a Prometheus `otlp:` block means the same thing here. The ROWS matrix
/// exercises only `NoTranslation` (one row per variable, by set equality);
/// this covers the rest, the default, the round trip, and that a
/// lower-cased spelling is a parse error rather than a silent default.
#[test]
fn otlp_translation_strategy_parses_every_reference_spelling() {
    let _guard = support::lock_env();
    for (value, expected) in [
        (
            "NoUTF8EscapingWithSuffixes",
            OtlpTranslationStrategy::NoUtf8EscapingWithSuffixes,
        ),
        (
            "UnderscoreEscapingWithSuffixes",
            OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes,
        ),
        (
            "UnderscoreEscapingWithoutSuffixes",
            OtlpTranslationStrategy::UnderscoreEscapingWithoutSuffixes,
        ),
        ("NoTranslation", OtlpTranslationStrategy::NoTranslation),
    ] {
        support::clear_all();
        support::set("PULSUS_OTLP_TRANSLATION_STRATEGY", value);
        let cfg = pulsus_config::parse(None, None)
            .unwrap_or_else(|e| panic!("translation strategy {value:?}: parse() failed: {e}"));
        assert_eq!(cfg.otlp_translation_strategy, expected);
        assert_eq!(cfg.otlp_translation_strategy.to_string(), value);
    }

    support::clear_all();
    let cfg = pulsus_config::parse(None, None).expect("defaults parse");
    assert_eq!(
        cfg.otlp_translation_strategy,
        OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes,
        "the default is the reference's own default"
    );
    assert!(
        !cfg.otlp_promote_scope_metadata,
        "scope promotion is off by default"
    );

    support::clear_all();
    support::set("PULSUS_OTLP_TRANSLATION_STRATEGY", "notranslation");
    let err = pulsus_config::parse(None, None)
        .expect_err("the spellings are case-sensitive, as the reference's are");
    assert!(
        err.to_string().contains("NoUTF8EscapingWithSuffixes"),
        "the error must list the accepted spellings: {err}"
    );

    support::clear_all();
}

/// `PULSUS_METRICS_EXP_HISTOGRAM_MODE` has three valid variants; the ROWS
/// matrix only exercises `native` (one row per variable, by set equality).
/// This covers the remaining `classic`/`dual` variants and asserts an
/// unknown value is a parse error (not a silent default), matching env.rs'
/// `parse_enum` contract for every config enum.
#[test]
fn exp_histogram_mode_accepts_every_variant_and_rejects_unknown() {
    let _guard = support::lock_env();

    for (value, expected) in [
        ("classic", ExpHistogramMode::Classic),
        ("native", ExpHistogramMode::Native),
        ("dual", ExpHistogramMode::Dual),
    ] {
        support::clear_all();
        support::set("PULSUS_METRICS_EXP_HISTOGRAM_MODE", value);
        let cfg = pulsus_config::parse(None, None)
            .unwrap_or_else(|e| panic!("exp-histogram mode {value:?}: parse() failed: {e}"));
        assert_eq!(
            cfg.exp_histogram_mode, expected,
            "exp-histogram mode {value:?} did not map to the expected variant"
        );
        // Round-trips through Display back to the same variant.
        assert_eq!(cfg.exp_histogram_mode.to_string(), value);
    }

    support::clear_all();
    support::set("PULSUS_METRICS_EXP_HISTOGRAM_MODE", "quantile");
    let err = pulsus_config::parse(None, None)
        .expect_err("an unknown exp-histogram mode must be a parse error");
    let msg = err.to_string();
    assert!(
        msg.contains("PULSUS_METRICS_EXP_HISTOGRAM_MODE") && msg.contains("classic, native, dual"),
        "the rejection must name the variable and the accepted values: {msg}"
    );

    support::clear_all();
}

/// Issue #746: with neither admin variable set the admin pair is
/// `admin` / `admin`; either variable alone loads, overriding its half
/// only.
#[test]
fn the_admin_pair_defaults_to_admin_and_either_variable_loads_alone() {
    let _guard = support::lock_env();
    let pair = |cfg: &Config| {
        (
            cfg.admin_user.clone(),
            cfg.admin_password.as_ref().map(|s| s.expose().to_string()),
        )
    };
    let some = |some_text: &str| Some(some_text.to_string());
    for (vars, want) in [
        (&[][..], (some("admin"), some("admin"))),
        (
            &[("PULSUS_ADMIN_USER", "root")][..],
            (some("root"), some("admin")),
        ),
        (
            &[("PULSUS_ADMIN_PASSWORD", "toor")][..],
            (some("admin"), some("toor")),
        ),
    ] {
        support::clear_all();
        for (var, value) in vars {
            support::set(var, value);
        }
        let cfg = pulsus_config::load(None, None)
            .unwrap_or_else(|e| panic!("{vars:?}: load() failed: {e}"));
        assert_eq!(pair(&cfg), want, "{vars:?}");
    }
    support::clear_all();
}

/// Issue #746: a configuration file that sets either admin field to null or
/// empty keeps that half's default, so the admin UI stays mounted.
#[test]
fn a_null_or_empty_admin_field_in_yaml_keeps_its_default() {
    let _guard = support::lock_env();
    support::clear_all();
    for (name, yaml, want) in [
        (
            "admin-null",
            "admin_user: null\nadmin_password: null\n",
            ("admin", "admin"),
        ),
        (
            "admin-empty",
            "admin_user: \"\"\nadmin_password: \"\"\n",
            ("admin", "admin"),
        ),
        (
            "admin-user-null",
            "admin_user: null\nadmin_password: toor\n",
            ("admin", "toor"),
        ),
    ] {
        let path = support::write_temp_yaml(name, yaml);
        let cfg = pulsus_config::load(Some(&path), None)
            .unwrap_or_else(|e| panic!("{name}: load() failed: {e}"));
        let _ = std::fs::remove_file(&path);
        assert_eq!(
            (
                cfg.admin_user.as_deref(),
                cfg.admin_password.as_ref().map(|s| s.expose())
            ),
            (Some(want.0), Some(want.1)),
            "{name}"
        );
    }
}

/// **U3b (issue #18 part 2c): `PULSUS_PROMQL_MAX_REPLICA_DELAY`'s range**:
/// whole seconds from 1 s to 3600 s, default 5 s.
#[test]
fn the_replica_delay_variable_takes_whole_seconds_in_range() {
    let _guard = support::lock_env();
    let var = "PULSUS_PROMQL_MAX_REPLICA_DELAY";
    let loaded = |value: Option<&str>| {
        support::clear_all();
        // SAFETY: the guard is held, as `support::set` requires.
        unsafe { std::env::remove_var(var) };
        if let Some(value) = value {
            support::set(var, value);
        }
        let got = pulsus_config::load(None, None)
            .map(|c| c.reader.promql_max_replica_delay.0)
            .map_err(|e| e.to_string());
        // SAFETY: as above.
        unsafe { std::env::remove_var(var) };
        got
    };
    assert_eq!(loaded(None), Ok(Duration::from_secs(5)), "unset");
    assert_eq!(loaded(Some("1s")), Ok(Duration::from_secs(1)), "1s");
    assert_eq!(
        loaded(Some("3600s")),
        Ok(Duration::from_secs(3600)),
        "3600s"
    );
    for refused in ["0s", "3601s", "1500ms"] {
        let got = loaded(Some(refused));
        assert!(
            got.as_ref()
                .is_err_and(|e| e.contains("reader.promql_max_replica_delay")),
            "{refused}: {got:?}"
        );
    }
}

/// `PULSUS_PROFILE_MAX_BODY_BYTES`: 256 MiB by default, and `0` turns the
/// cap off.
#[test]
fn the_profile_body_cap_defaults_to_256_mib_and_zero_turns_it_off() {
    let _guard = support::lock_env();
    support::clear_all();
    let cfg = pulsus_config::parse(None, None).expect("defaults parse");
    assert_eq!(cfg.writer.profile_max_body_bytes, ByteSize(268_435_456));
    support::set("PULSUS_PROFILE_MAX_BODY_BYTES", "0");
    let cfg = pulsus_config::parse(None, None).expect("0 parses");
    assert_eq!(cfg.writer.profile_max_body_bytes, ByteSize(0));
    support::clear_all();
}

/// T22 (issue #1043): one tenant alone always leaves a reader, and room for
/// the largest part, to another.
#[test]
fn the_room_for_parts_is_checked_at_start_up() {
    let _guard = support::lock_env();
    for (parts, bytes, refused) in [
        (None, None, None),
        (Some("3"), Some("8GiB"), None),
        (Some("2"), Some("6GiB"), None),
        (Some("1"), Some("4GiB"), None),
        (Some("0"), None, Some("writer.delivery_tenant_parts")),
        (Some("4"), None, Some("writer.delivery_tenant_parts")),
        (
            Some("3"),
            Some("8589934591"),
            Some("writer.delivery_spool_bytes"),
        ),
        (None, Some("6GiB"), Some("writer.delivery_spool_bytes")),
    ] {
        support::clear_all();
        for (name, value) in [
            ("PULSUS_DELIVERY_TENANT_PARTS", parts),
            ("PULSUS_DELIVERY_SPOOL_BYTES", bytes),
        ] {
            if let Some(value) = value {
                support::set(name, value);
            }
        }
        let parsed = pulsus_config::parse(None, None)
            .and_then(|config| pulsus_config::validate(&config))
            .map_err(|failure| failure.to_string());
        match refused {
            None => assert!(parsed.is_ok(), "{parts:?}, {bytes:?}: {parsed:?}"),
            Some(field) => assert!(
                parsed.as_ref().is_err_and(|text| text.contains(field)),
                "{parts:?}, {bytes:?}: {parsed:?}"
            ),
        }
    }
    support::clear_all();
    // The names from before emissions were delivered too are not read.
    support::set("PULSUS_COST_TENANT_PARTS", "1");
    support::set("PULSUS_COST_SPOOL_BYTES", "4GiB");
    let defaults = pulsus_config::parse(None, None).expect("the defaults are accepted");
    support::clear_all();
    assert_eq!(defaults.writer.delivery_tenant_parts, 3);
    assert_eq!(defaults.writer.delivery_spool_bytes, ByteSize(8 << 30));
}

/// T17 (issue #1044).
#[test]
fn the_limits_of_a_cost_query_are_checked_at_start_up() {
    let _guard = support::lock_env();
    for (name, value, refused) in [
        (
            "PULSUS_COST_MAX_SERIES",
            "0",
            Some("reader.cost_max_series"),
        ),
        ("PULSUS_COST_MAX_SERIES", "1", None),
        ("PULSUS_COST_MAX_SERIES", "1000000", None),
        (
            "PULSUS_COST_MAX_SERIES",
            "1000001",
            Some("reader.cost_max_series"),
        ),
        (
            "PULSUS_COST_MAX_ROWS_READ",
            "0",
            Some("reader.cost_max_rows_read"),
        ),
        ("PULSUS_COST_MAX_ROWS_READ", "1", None),
    ] {
        support::clear_all();
        support::set(name, value);
        let parsed = pulsus_config::parse(None, None)
            .and_then(|config| pulsus_config::validate(&config))
            .map_err(|failure| failure.to_string());
        match refused {
            None => assert!(parsed.is_ok(), "{name} {value}: {parsed:?}"),
            Some(field) => assert!(
                parsed.as_ref().is_err_and(|text| text.contains(field)),
                "{name} {value}: {parsed:?}"
            ),
        }
    }
    support::clear_all();
    let defaults = pulsus_config::parse(None, None).expect("the defaults are accepted");
    assert_eq!(defaults.reader.cost_max_series, 10_000);
    assert_eq!(defaults.reader.cost_max_rows_read, 1_000_000_000);
}

/// T9 of query plan 4: the tenants whose personal data is shown.
#[test]
fn the_tenants_whose_data_is_shown() {
    let _guard = support::lock_env();
    support::clear_all();
    let shown = |path: Option<&std::path::Path>| {
        let config = pulsus_config::parse(path, None).map_err(|failure| failure.to_string())?;
        pulsus_config::validate(&config).map_err(|failure| failure.to_string())?;
        Ok::<_, String>(config.reader.show_personal_data)
    };
    assert_eq!(shown(None), Ok(Vec::new()));
    for (value, expected) in [("t1,t2", &["t1", "t2"][..]), ("*", &["*"]), ("", &[])] {
        support::set("PULSUS_SHOW_PERSONAL_DATA", value);
        let expected = expected.iter().map(|tenant| (*tenant).to_owned());
        assert_eq!(shown(None), Ok(expected.collect()), "{value}");
    }
    for value in ["t 1", "t1,,t2", "t1,*x"] {
        support::set("PULSUS_SHOW_PERSONAL_DATA", value);
        let refused = shown(None);
        assert!(
            refused
                .as_ref()
                .is_err_and(|text| text.contains("reader.show_personal_data")),
            "{value}: {refused:?}"
        );
    }
    support::clear_all();
    let path = support::write_temp_yaml(
        "show_personal_data.yaml",
        "reader:\n  show_personal_data: [t1]\n",
    );
    assert_eq!(shown(Some(&path)), Ok(vec!["t1".to_owned()]));
    support::set("PULSUS_SHOW_PERSONAL_DATA", "t2");
    assert_eq!(shown(Some(&path)), Ok(vec!["t2".to_owned()]));
    support::clear_all();
}

/// `PULSUS_MEMORY_LIMIT_BYTES` (issue #990): unset by default; from the
/// file; the environment over the file; and 0 is refused.
#[test]
fn the_memory_limit_comes_from_the_file_or_the_environment() {
    let _guard = support::lock_env();
    support::clear_all();
    let limit = |path: Option<&std::path::Path>| {
        pulsus_config::parse(path, None).map(|cfg| cfg.memory_limit_bytes)
    };
    assert_eq!(limit(None).expect("defaults parse"), None);
    let path = support::write_temp_yaml("memory_limit.yaml", "memory_limit_bytes: 2GiB\n");
    assert_eq!(limit(Some(&path)).expect("parses"), Some(ByteSize(2 << 30)));
    support::set("PULSUS_MEMORY_LIMIT_BYTES", "1GiB");
    assert_eq!(limit(Some(&path)).expect("parses"), Some(ByteSize(1 << 30)));
    support::set("PULSUS_MEMORY_LIMIT_BYTES", "0");
    assert!(pulsus_config::load(None, None).is_err(), "0 is refused");
    support::clear_all();
}

/// `PULSUS_SLOW_QUERY_THRESHOLD` (issue #956): 2 s by default, `0s` logs
/// every read request, and `off` logs none, from the environment and from
/// YAML.
#[test]
fn the_slow_query_threshold_defaults_to_2s_and_off_turns_it_off() {
    let _guard = support::lock_env();
    support::clear_all();
    let cfg = pulsus_config::parse(None, None).expect("defaults parse");
    assert_eq!(
        cfg.slow_query_threshold,
        Some(HumanDuration(Duration::from_secs(2)))
    );
    support::set("PULSUS_SLOW_QUERY_THRESHOLD", "0s");
    let cfg = pulsus_config::parse(None, None).expect("0s parses");
    assert_eq!(
        cfg.slow_query_threshold,
        Some(HumanDuration(Duration::ZERO))
    );
    support::set("PULSUS_SLOW_QUERY_THRESHOLD", "off");
    let cfg = pulsus_config::parse(None, None).expect("off parses");
    assert_eq!(cfg.slow_query_threshold, None);
    support::set("PULSUS_SLOW_QUERY_THRESHOLD", "soon");
    assert!(pulsus_config::parse(None, None).is_err(), "soon is refused");
    support::clear_all();
    for (yaml, want) in [
        ("slow_query_threshold: off\n", None),
        (
            "slow_query_threshold: 750ms\n",
            Some(HumanDuration(Duration::from_millis(750))),
        ),
    ] {
        let path = support::write_temp_yaml("slow_query_threshold.yaml", yaml);
        let cfg =
            pulsus_config::parse(Some(&path), None).unwrap_or_else(|e| panic!("{yaml:?}: {e}"));
        assert_eq!(cfg.slow_query_threshold, want, "{yaml:?}");
    }
}
