//! The `Config` → `ChConnConfig` mappings, in exactly one
//! place (task-manager resolution on issue #6, carried over from issue #5's
//! resolution #4): `pulsus-clickhouse` and `pulsus-schema` stay config-free,
//! and every caller in this binary — the serving startup path (`serve.rs`,
//! which reads the retention the database `schema/schema.sh` builds states;
//! the binary creates no schema) — derives
//! its connection settings from these
//! functions.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pulsus_carbonql::kind::CarbonQl;
use pulsus_carbonql::query::render::CarbonTables;
use pulsus_clickhouse::{
    ChClient, ChConnConfig, ChEndpoint, ChError, ChPool, ChProto, ConsistencyConfig, ReadSpread,
};
use pulsus_config::Config;
use pulsus_costql::part::encode::LINE_TABLE;
use pulsus_costql::query::BillTables;
use pulsus_delivery::kind::DataKind;
use pulsus_read::languages::LanguageTables;
use pulsus_read::{EngineConfig, LabelCache, LabelCacheConfig, MetricsConfig, TraceReadConfig};
use pulsus_schema::{NameCatalogue, SchemaError};
use pulsus_write::{MetricWriterTables, ProfileWriterTables, TraceWriterTables, WriterTables};

/// Maps `Config` to the connection settings any part of this binary dials
/// ClickHouse with, targeting the configured `clickhouse.database`. Callers
/// that need a bootstrap connection instead (the target database does not
/// exist yet) use [`bootstrap_conn_config_from`]; the field-by-field mapping
/// itself still lives here exactly once.
pub(crate) fn conn_config_from(config: &Config) -> ChConnConfig {
    ChConnConfig {
        server: config.clickhouse.server.clone(),
        native_port: config.clickhouse.port,
        http_port: config.clickhouse.http_port,
        database: config.clickhouse.database.clone(),
        user: config.clickhouse.auth.user.clone(),
        password: config.clickhouse.auth.password.expose().to_string(),
        proto: match config.clickhouse.proto {
            pulsus_config::ChProto::Native => ChProto::Native,
            pulsus_config::ChProto::Http => ChProto::Http,
            pulsus_config::ChProto::Https => ChProto::Https,
        },
        tls_skip_verify: config.clickhouse.tls_skip_verify,
        tls_ca_file: config.clickhouse.tls_ca_file.clone(),
        pool_size: config.clickhouse.pool_size as usize,
        query_timeout: config.query_timeout.0,
        // Issue #43: multi-endpoint connection spreading. An empty
        // `clickhouse.servers` maps to an empty `endpoints`, which the pool
        // resolves to the single `server`/`http_port` endpoint — byte-for-byte
        // the pre-#43 behavior. A per-entry port defaults to
        // `clickhouse.http_port`. `local_zone` is the already-resolved
        // availability zone (operator-set or auto-detected — see
        // `azdetect::resolve_local_zone`).
        endpoints: config
            .clickhouse
            .servers
            .iter()
            .map(|server| ChEndpoint {
                host: server.host.clone(),
                http_port: server.http_port.unwrap_or(config.clickhouse.http_port),
                zone: server.zone.clone(),
            })
            .collect(),
        local_zone: config.availability_zone.clone(),
        // Issue #114: the consistency policy carried by the write/DDL path's
        // `ChClient::new`. `bootstrap_conn_config_from` inherits this via
        // `..conn_config_from`. The shared-pool read/write clients install
        // it via the fallible `ChClient::with_consistency`.
        consistency: consistency_from(config),
        // Issue #803: `PULSUS_READ_SPREAD`, which endpoint a read request is
        // bound to; writes keep to `local_zone` under either value.
        read_spread: match config.read_spread {
            pulsus_config::ReadSpread::All => ReadSpread::All,
            pulsus_config::ReadSpread::Zone => ReadSpread::Zone,
        },
    }
}

/// Maps `Config` to [`pulsus_clickhouse::ConsistencyConfig`] (issue #114):
/// the four `clickhouse.*` consistency keys the write insert path and the
/// read select path apply per-statement. Defaults are all-off (strong
/// consistency is opt-in), so an unconfigured deployment's insert/select is
/// byte-for-byte the pre-#114 behaviour.
pub(crate) fn consistency_from(config: &Config) -> ConsistencyConfig {
    ConsistencyConfig {
        insert_quorum: config.clickhouse.insert_quorum,
        insert_quorum_parallel: config.clickhouse.insert_quorum_parallel,
        insert_quorum_timeout: config.clickhouse.insert_quorum_timeout.0,
        select_sequential_consistency: config.clickhouse.select_sequential_consistency,
    }
}

/// [`conn_config_from`]'s mapping, with `.database` overridden to
/// ClickHouse's built-in `default` database, never `config.clickhouse.database`
/// directly: on a fresh server the target database does not exist yet, and
/// every ClickHouse HTTP request — even a bare `SELECT 1` health probe —
/// fails with `UNKNOWN_DATABASE` if `?database=` names a database that isn't
/// there yet. `pulsus-schema`'s DDL is fully `{{db}}.`-qualified, so this
/// binding never affects which database the DDL actually targets
/// (docs/schemas.md's "CREATE DATABASE chicken-and-egg" edge case). Used by
/// the serving reconnect loop's schema check (`serve.rs`); the binary
/// creates no schema since issue #619.
pub(crate) fn bootstrap_conn_config_from(config: &Config) -> ChConnConfig {
    ChConnConfig {
        database: "default".to_string(),
        ..conn_config_from(config)
    }
}

/// Why the startup name check could not answer (issue #603). `Missing` is
/// terminal — a name the server does not have is not going to appear — while
/// the other two are the transient failures the serving path already
/// log-and-backoffs.
#[derive(Debug)]
pub(crate) enum NameCheckError {
    Connect(ChError),
    Statement(SchemaError),
    Missing(Vec<&'static str>),
    /// The configured database does not exist. `schema/schema.sh` builds
    /// it; this process does not.
    SchemaAbsent(String),
    /// The configured database exists and its comment states no retention
    /// (issue #497): it was not built by `schema/schema.sh`.
    RetentionAbsent {
        db: String,
        comment: String,
    },
    /// The hosts of the configured cluster do not all hold the database with
    /// the same valid retention (issue #497).
    RetentionDisagrees {
        db: String,
        detail: String,
    },
}

/// Reads back every setting and function name this build sends that was not
/// already in the tree, before anything sends one (issue #603).
///
/// It reads over `client`, a client of the bootstrap pool, so it does not
/// need the target database to exist: the check runs before the serving
/// pool is connected and before any DDL. With [`read_schema_retention`] it
/// is one read request (issue #803, `serve.rs`).
///
/// **The version gate comes first** (issue #603 code review round 7). Every
/// name here exists on the minimum supported server, so on an older one some
/// are absent *because* of the version — and then the version is the refusal
/// to report, since it is the thing an operator can act on. Reporting the
/// names instead buries the reason under its symptom.
pub(crate) async fn check_server_names(
    client: &ChClient,
    required: &[(&'static str, NameCatalogue)],
) -> Result<(), NameCheckError> {
    let version = pulsus_schema::server_version(client)
        .await
        .map_err(NameCheckError::Statement)?;
    pulsus_schema::check_version(&version).map_err(NameCheckError::Statement)?;
    let absent = pulsus_schema::absent_server_names(client, required)
        .await
        .map_err(NameCheckError::Statement)?;
    if absent.is_empty() {
        Ok(())
    } else {
        Err(NameCheckError::Missing(absent))
    }
}

/// The retention the configured database states (issue #497).
///
/// **The binary creates no schema and has no retention setting.**
/// `schema/schema.sh` renders `PULSUS_RETENTION_DAYS` into every table's TTL
/// and into the database comment `retention_days=<N>`, and this reads it back,
/// on **every replica of the configured cluster** when the server defines it
/// (`pulsus_schema::schema_retention`). An absent database is
/// [`NameCheckError::SchemaAbsent`]; one comment on every host that states no
/// retention is [`NameCheckError::RetentionAbsent`]; hosts that differ, or a
/// host without the database or not answering, is
/// [`NameCheckError::RetentionDisagrees`]. All three are retried.
///
/// Reads the catalogue over `client`, a client of the bootstrap pool, for
/// [`check_server_names`]' reason: the target database may not exist.
pub(crate) async fn read_schema_retention(
    client: &ChClient,
    config: &Config,
) -> Result<u32, NameCheckError> {
    let db = &config.clickhouse.database;
    let state = pulsus_schema::schema_retention(client, config.cluster.as_deref(), db)
        .await
        .map_err(NameCheckError::Statement)?;
    match state {
        pulsus_schema::SchemaRetention::Agreed(days) => Ok(days),
        pulsus_schema::SchemaRetention::Absent => Err(NameCheckError::SchemaAbsent(db.clone())),
        pulsus_schema::SchemaRetention::Refused { hosts, answered } => {
            if answered.len() == hosts && answered.iter().all(|(_, c)| c == &answered[0].1) {
                Err(NameCheckError::RetentionAbsent {
                    db: db.clone(),
                    comment: answered[0].1.clone(),
                })
            } else {
                let each: Vec<String> = answered
                    .iter()
                    .map(|(h, c)| format!("{h}: {c:?}"))
                    .collect();
                Err(NameCheckError::RetentionDisagrees {
                    db: db.clone(),
                    detail: format!(
                        "{} of {hosts} hosts hold it, stating {}",
                        answered.len(),
                        each.join(", ")
                    ),
                })
            }
        }
    }
}

/// Maps `Config` to [`pulsus_read::LogQlEngine`]'s table-name/budget
/// context (issue #13 architect plan: `EngineConfig` construction, deferred
/// from #12, lands here alongside the other `Config → *` mappings).
/// Cluster-aware table-name resolution mirrors the `_dist` wrappers
/// `schema/schema.sh` creates under `PULSUS_CLUSTER`: a configured `cluster` reads
/// through the `_dist` wrapper tables, an unclustered deployment reads the
/// base tables directly.
pub(crate) fn engine_config_from(config: &Config) -> EngineConfig {
    let dist = if config.cluster.is_some() {
        config.dist_suffix.as_str()
    } else {
        ""
    };
    EngineConfig {
        db: config.clickhouse.database.clone(),
        streams_idx: format!("log_streams_idx{dist}"),
        streams: format!("log_streams{dist}"),
        samples: format!("log_samples{dist}"),
        rollup_table: format!(
            "log_metrics_{}{dist}",
            pulsus_schema::rollup_suffix(config.log_rollup_resolution.0)
        ),
        // `log_patterns` (M7-C3, issue #171), `_dist`-aware like the other
        // Logs-family tables.
        patterns_table: format!("log_patterns{dist}"),
        rollup_res_ns: config.log_rollup_resolution.0.as_nanos() as u64,
        scan_budget_bytes: config.reader.logql_scan_budget_bytes.0,
        // Issue #398: the LogQL per-query ClickHouse memory ceiling's
        // production carrier — `ReaderConfig -> EngineConfig ->
        // logql::exec::read_query_settings`, the single origin every LogQL
        // dispatch site's settings object comes from.
        read_max_memory_bytes: config.reader.logql_read_max_memory_bytes,
        narrow_above_streams: pulsus_read::DEFAULT_NARROW_ABOVE_STREAMS,
        pipeline_scan_factor: config.reader.logql_pipeline_scan_factor,
        // Issue #399: the same predicate the `_dist` suffix above uses —
        // gates `distributed_product_mode='local'` on the three label-
        // discovery scans whose activity semi-join (`fingerprint IN
        // (SELECT … FROM log_metrics_<res>_dist …)`) is a double-
        // distributed `IN`, rejected by ClickHouse's default `deny`
        // (Code 288) on a clustered deployment.
        distributed: config.cluster.is_some(),
        // #603 follow-up: sent on every LogQL read as part of the answer pins.
        skip_unavailable_shards: config.skip_unavailable_shards,
    }
}

/// The suffix the writers append to the tables they insert into through a
/// wrapper: `PULSUS_DIST_SUFFIX` on a cluster, none single-node.
pub(crate) fn landing_suffix(config: &Config) -> Option<&str> {
    config.cluster.as_ref().map(|_| config.dist_suffix.as_str())
}

/// Maps `Config` to [`pulsus_write::WriterTables`]: the one table the logs
/// writer inserts into (issue #603).
///
/// **On a cluster it is the landing table's wrapper,
/// `log_landing<PULSUS_DIST_SUFFIX>`** (issue #494 part 1). A push is one
/// block on one shard: every row of it carries one `received_ms`, taken once
/// per push, so the wrapper's `cityHash64(received_ms)` key sends the whole
/// block to one shard. And every resend reaches that shard: the writer resends
/// the identical rows, so the key, and the shard, are the same whichever
/// server receives the resend. Single-node it is the bare `log_landing`. The
/// five target tables keep their own wrappers, and [`engine_config_from`] on
/// the read path derives them exactly as before.
pub(crate) fn writer_tables_from(config: &Config) -> WriterTables {
    WriterTables::landing_for(landing_suffix(config))
}

/// Maps `Config` to [`pulsus_write::MetricWriterTables`]: the one table the
/// metrics writer inserts into (issue #603).
///
/// **On a cluster it is the landing table's wrapper,
/// `metric_landing<PULSUS_DIST_SUFFIX>`, keyed on `cityHash64(fingerprint)`**
/// (issue #494 part 1b). Every metrics row of a series — its samples,
/// histogram samples, exemplars and registration, and the label and
/// label-index rows its registration writes — is then stored on the shard
/// `cityHash64(fingerprint)` selects, the shard every metrics table's wrapper
/// names, so every resend of a push reaches the same shards and a read that
/// pairs a series' samples with its series rows shard by shard finds all of
/// them on one shard. Single-node it is the bare `metric_landing`. The
/// metrics tables the landing table's views write keep their own wrappers,
/// and [`metrics_config_from`] on the read path derives them exactly as
/// before.
pub(crate) fn metric_writer_tables_from(config: &Config) -> MetricWriterTables {
    MetricWriterTables::landing_for(landing_suffix(config))
}

/// Maps `Config` to [`pulsus_write::TraceWriterTables`]: the landing table,
/// the one table a trace push is inserted into.
///
/// **On a cluster it is the landing table's wrapper,
/// `trace_landing<PULSUS_DIST_SUFFIX>`**, for the reasons
/// [`writer_tables_from`] gives: one push is one block on one shard, and every
/// resend reaches that shard. Single-node it is the bare `trace_landing`.
pub(crate) fn trace_writer_tables_from(config: &Config) -> TraceWriterTables {
    TraceWriterTables::landing_for(landing_suffix(config))
}

/// Maps `Config` to [`pulsus_write::ProfileWriterTables`]: the landing
/// table a profile push is inserted into, for [`trace_writer_tables_from`]'s
/// reasons — `profile_landing<PULSUS_DIST_SUFFIX>` on a cluster, the bare
/// `profile_landing` single-node.
pub(crate) fn profile_writer_tables_from(config: &Config) -> ProfileWriterTables {
    ProfileWriterTables::landing_for(landing_suffix(config))
}

/// Maps `Config` to [`pulsus_read::LabelCacheConfig`] (issue #30 architect
/// plan): on a cluster the cache reads `metric_series`, `metric_labels` and
/// `metric_landing` through their `PULSUS_DIST_SUFFIX` wrappers; the metrics
/// writer inserts through `metric_landing`'s wrapper on the same key,
/// `cityHash64(fingerprint)` ([`metric_writer_tables_from`]).
///
/// `feed_overlap_ms` (issue #880) is the bound on how late a series
/// registration becomes readable after the writer stamps its
/// `received_ms`: the writer's landing budget
/// ([`pulsus_write::writer::CLAIM_INSERT_BOUND`]) for the insert to start,
/// `PULSUS_QUERY_TIMEOUT` for it to commit on every shard, and 60 s more —
/// 30 s for a replica the cache's replica guard still reads, 30 s of clock
/// difference between writer and reader. 300 s at the defaults. It is also
/// how far behind the watermark the feed's settled slice runs.
/// `staleness_multiplier` is the documented constant
/// ([`pulsus_read::DEFAULT_STALENESS_MULTIPLIER`], task-manager resolution
/// #2 on issue #30), not yet promoted to a config field.
pub(crate) fn label_cache_config_from(config: &Config) -> LabelCacheConfig {
    let dist = if config.cluster.is_some() {
        config.dist_suffix.as_str()
    } else {
        ""
    };
    let feed_overlap = pulsus_write::writer::CLAIM_INSERT_BOUND
        + config.query_timeout.0
        + std::time::Duration::from_secs(60);
    LabelCacheConfig {
        landing_table: format!("metric_landing{dist}"),
        feed_overlap_ms: i64::try_from(feed_overlap.as_millis()).unwrap_or(i64::MAX),
        db: config.clickhouse.database.clone(),
        series_table: format!("metric_series{dist}"),
        labels_table: format!("metric_labels{dist}"),
        window_ms: config.reader.cache_window.0.as_millis() as i64,
        cache_max_series: config.reader.cache_max_series,
        ttl: config.reader.cache_ttl.0,
        staleness_multiplier: pulsus_read::DEFAULT_STALENESS_MULTIPLIER,
        // Issue #398: the label cache's statements carry the same
        // per-query memory ceiling as the request path.
        read_max_memory_bytes: config.reader.promql_read_max_memory_bytes,
    }
}

/// Builds a [`LabelCache`] over `pool`, mirroring the request engines'
/// "shared pool, no second connection" contract (`*_api/engine.rs`).
pub(crate) fn build_label_cache(pool: Arc<ChPool>, config: &Config) -> Result<LabelCache, ChError> {
    let client = ChClient::from_shared_pool(pool, config.query_timeout.0)
        .with_consistency(consistency_from(config))?;
    Ok(LabelCache::new(client, label_cache_config_from(config)))
}

/// Maps `Config` to [`pulsus_read::MetricsConfig`] (issue #32 architect
/// plan): `metric_samples`/`metric_series` are `_dist`-aware exactly as
/// [`label_cache_config_from`] derives them; `metric_metadata` is **never**
/// `_dist`-suffixed (docs/schemas.md §2.1: a global, unsharded catalog
/// table). This is the READ path and its derivation is unchanged — the four
/// target tables keep their wrappers, and only the writer's own table name
/// moved (issue #603, [`metric_writer_tables_from`]).
pub(crate) fn metrics_config_from(config: &Config) -> MetricsConfig {
    let dist = if config.cluster.is_some() {
        config.dist_suffix.as_str()
    } else {
        ""
    };
    MetricsConfig {
        max_replica_delay_secs: config.reader.promql_max_replica_delay.0.as_secs(),
        db: config.clickhouse.database.clone(),
        samples_table: format!("metric_samples{dist}"),
        series_table: format!("metric_series{dist}"),
        labels_table: format!("metric_labels{dist}"),
        label_index_table: format!("metric_label_index{dist}"),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: format!("metric_exemplars{dist}"),
        metadata_table: "metric_metadata".to_string(),
        // M7-A5a: the dual-read's complementary histogram table, `_dist`-
        // aware exactly like `samples_table` (co-sharded Metrics family).
        hist_samples_table: format!("metric_hist_samples{dist}"),
        // Issue #65 (M6-02): the experimental-function gate's production
        // carrier — `ReaderConfig -> MetricsConfig -> PlanParams`.
        experimental_functions: config.reader.promql_experimental_functions,
        // Issue #85 (M6-08c): the name-less-selector fan-out cap's
        // production carrier — `ReaderConfig -> MetricsConfig ->
        // MetricsEngine::plan_multi_metric_fetch`.
        max_metric_fanout: config.reader.promql_max_metric_fanout,
        // Issue #89 (retroactive re-review): the independent
        // cache-enumeration scan-budget's production carrier —
        // `ReaderConfig -> MetricsConfig -> resolve_multi_metric`.
        max_cache_scan: config.reader.promql_max_cache_scan,
        cache_max_series: config.reader.cache_max_series,
        // Issue #82 (retroactive re-review): the info() metadata-family
        // cardinality cap's production carrier — `ReaderConfig ->
        // MetricsConfig -> MetricsEngine::query_inner`'s info_family cap.
        max_info_series: config.reader.promql_max_info_series,
        // Issue #138: the per-query evaluation sample budget's production
        // carrier — `ReaderConfig -> MetricsConfig -> MetricsEngine::
        // query_inner`'s `SampleBudget` (charged per drained sample row).
        max_samples: config.reader.promql_max_samples,
        // Issue #136: mirrors `trace_read_config_from`'s own `distributed`
        // flag — gates `distributed_product_mode='local'` on the
        // `SqlFallback` sample fetches, the fix for the double-distributed
        // `fingerprint IN (SELECT … FROM metric_series_dist …)` shape
        // ClickHouse's default `distributed_product_mode='deny'` rejects
        // (Code 288) on a clustered deployment.
        distributed: config.cluster.is_some(),
        // Issue #398: the PromQL per-query ClickHouse memory ceiling's
        // production carrier — `ReaderConfig -> MetricsConfig ->
        // metrics::exec::metrics_read_settings` and the sealed
        // `MetricsDispatch`'s error mapper.
        read_max_memory_bytes: config.reader.promql_read_max_memory_bytes,
        // #603 follow-up: sent on every metrics read as part of the answer pins.
        skip_unavailable_shards: config.skip_unavailable_shards,
    }
}

/// Where the languages that are asked through PromQL read.
pub(crate) fn language_tables_from(config: &Config) -> LanguageTables {
    LanguageTables {
        cost: Some(bill_tables_from(config)),
        carbon: Some(carbon_tables_from(config)),
    }
}

/// Where the bills are that a cost query reads, and how much it may take.
fn bill_tables_from(config: &Config) -> BillTables {
    BillTables {
        database: config.clickhouse.database.clone(),
        cluster: config.cluster.clone(),
        lines: of_all_shards(config, LINE_TABLE),
        most_series: config.reader.cost_max_series,
        most_rows_read: config.reader.cost_max_rows_read,
    }
}

/// Whether the database had no table of emissions when this process started.
/// The process serves one database, so it is the process's.
static CARBON_IS_MISSING: AtomicBool = AtomicBool::new(false);

/// Looks, as the server starts, whether the database has the emissions' tables:
/// a question for which nothing is read would not find it out.
pub(crate) async fn look_for_carbon_tables(
    client: &ChClient,
    config: &Config,
) -> Result<(), NameCheckError> {
    let database = &config.clickhouse.database;
    let is_there = pulsus_schema::table_exists(client, database, CarbonQl::ROWS_TABLE);
    let is_there = is_there.await.map_err(NameCheckError::Statement)?;
    CARBON_IS_MISSING.store(!is_there, Ordering::Relaxed);
    Ok(())
}

/// Where the emissions are, and how much is answered.
fn carbon_tables_from(config: &Config) -> CarbonTables {
    CarbonTables {
        database: config.clickhouse.database.clone(),
        cluster: config.cluster.clone(),
        rows: of_all_shards(config, CarbonQl::ROWS_TABLE),
        most_series: config.reader.carbon_max_series,
        are_missing: CARBON_IS_MISSING.load(Ordering::Relaxed),
    }
}

/// The name under which every shard's rows of `table` are read.
fn of_all_shards(config: &Config, table: &str) -> String {
    let dist = match config.cluster {
        Some(_) => config.dist_suffix.as_str(),
        None => "",
    };
    format!("{table}{dist}")
}

/// Maps `Config` to [`pulsus_read::TraceReadConfig`] (issues #55/#57):
/// both trace tables are `_dist`-aware exactly as every other read/write
/// table mapping in this module — a configured `cluster` reads through
/// the `_dist` wrappers ([`trace_writer_tables_from`]'s write-side twin)
/// and flips `distributed` so the search engine injects the
/// docs/schemas.md §7 clustered-reader settings; an unclustered
/// deployment reads the base tables directly. Search budgets/caps map
/// from `reader.traceql_scan_budget_rows`.
pub(crate) fn trace_read_config_from(config: &Config) -> TraceReadConfig {
    TraceReadConfig::from_config(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #506: `ChConnConfig`'s comment says its `Default` gives each
    /// field its documented default. The documented defaults are
    /// `Config::default()` (`pulsus-config`'s tests hold docs/configuration.md
    /// to it), so converting the default configuration must give
    /// `ChConnConfig::default()`, field for field. `ChConnConfig` has no
    /// `PartialEq`; its `Debug` output is compared.
    #[test]
    fn conn_config_from_the_default_config_is_the_default() {
        assert_eq!(
            format!("{:?}", conn_config_from(&Config::default())),
            format!("{:?}", ChConnConfig::default()),
        );
    }

    /// Issue #803 (C3): `PULSUS_READ_SPREAD` reaches the pool's config.
    #[test]
    fn conn_config_from_maps_read_spread() {
        assert_eq!(
            conn_config_from(&Config::default()).read_spread,
            ReadSpread::All
        );
        let config = Config {
            read_spread: pulsus_config::ReadSpread::Zone,
            ..Config::default()
        };
        assert_eq!(conn_config_from(&config).read_spread, ReadSpread::Zone);
    }

    /// Issue #506: `ReaderConfig::traceql_max_series` says it mirrors the
    /// service-graph edge bound, a claim about the two defaults.
    #[test]
    fn the_trace_series_cap_default_is_the_service_graph_edge_bound() {
        assert_eq!(
            Config::default().reader.traceql_max_series,
            pulsus_read::SERVICE_GRAPH_MAX_EDGES
        );
    }

    /// S1 (#603 follow-up): `PULSUS_SKIP_UNAVAILABLE_SHARDS` reaches the
    /// logs engine, both ways.
    #[test]
    fn engine_config_from_maps_skip_unavailable_shards() {
        for skip in [true, false] {
            let config = Config {
                skip_unavailable_shards: skip,
                ..Config::default()
            };
            assert_eq!(engine_config_from(&config).skip_unavailable_shards, skip);
        }
    }

    /// S2 (#603 follow-up): the option reaches the metrics engine, both
    /// ways. The label cache's statements always read every shard (issue
    /// #880), so it does not reach them.
    #[test]
    fn metrics_config_maps_skip_unavailable_shards() {
        for skip in [true, false] {
            let config = Config {
                skip_unavailable_shards: skip,
                ..Config::default()
            };
            assert_eq!(metrics_config_from(&config).skip_unavailable_shards, skip);
        }
    }

    #[test]
    fn conn_config_from_targets_the_configured_database() {
        let mut config = Config::default();
        config.clickhouse.database = "pulsus".to_string();
        let ch_cfg = conn_config_from(&config);
        assert_eq!(ch_cfg.database, "pulsus");
    }

    #[test]
    fn conn_config_from_defaults_to_no_endpoints_and_no_zone() {
        // Backward-compat (issue #43 AC1): no configured servers -> empty
        // `endpoints` (the pool falls back to the single server/http_port
        // endpoint), no `local_zone`.
        let ch_cfg = conn_config_from(&Config::default());
        assert!(ch_cfg.endpoints.is_empty());
        assert_eq!(ch_cfg.local_zone, None);
    }

    #[test]
    fn conn_config_from_maps_servers_with_port_fallback_and_zone() {
        use pulsus_config::ChServerEntry;
        let mut config = Config::default();
        config.clickhouse.http_port = 8123;
        config.clickhouse.servers = vec![
            ChServerEntry {
                host: "ch1".to_string(),
                http_port: Some(9123),
                zone: Some("az-a".to_string()),
            },
            ChServerEntry {
                host: "ch2".to_string(),
                http_port: None, // inherits clickhouse.http_port
                zone: Some("az-b".to_string()),
            },
        ];
        config.availability_zone = Some("az-a".to_string());

        let ch_cfg = conn_config_from(&config);
        assert_eq!(ch_cfg.local_zone.as_deref(), Some("az-a"));
        assert_eq!(ch_cfg.endpoints.len(), 2);
        assert_eq!(ch_cfg.endpoints[0].host, "ch1");
        assert_eq!(ch_cfg.endpoints[0].http_port, 9123);
        assert_eq!(ch_cfg.endpoints[0].zone.as_deref(), Some("az-a"));
        assert_eq!(ch_cfg.endpoints[1].host, "ch2");
        assert_eq!(
            ch_cfg.endpoints[1].http_port, 8123,
            "an entry omitting its port inherits clickhouse.http_port"
        );
        assert_eq!(ch_cfg.endpoints[1].zone.as_deref(), Some("az-b"));
    }

    #[test]
    fn bootstrap_conn_config_from_inherits_endpoints_and_zone() {
        use pulsus_config::ChServerEntry;
        let mut config = Config::default();
        config.clickhouse.servers = vec![ChServerEntry {
            host: "ch1".to_string(),
            http_port: Some(8123),
            zone: Some("az-a".to_string()),
        }];
        config.availability_zone = Some("az-a".to_string());
        let ch_cfg = bootstrap_conn_config_from(&config);
        assert_eq!(ch_cfg.database, "default");
        assert_eq!(ch_cfg.endpoints.len(), 1);
        assert_eq!(ch_cfg.local_zone.as_deref(), Some("az-a"));
    }

    /// Issue #114: `consistency_from` maps each of the four keys both ways
    /// (default off; overrides carried), and `conn_config_from` populates
    /// `ChConnConfig.consistency` — the production carrier proven with no
    /// live server.
    #[test]
    fn consistency_from_maps_each_field_and_conn_config_carries_it() {
        // Default: all-off (byte-for-byte pre-#114).
        let default = consistency_from(&Config::default());
        assert_eq!(default, ConsistencyConfig::default());
        assert_eq!(default.insert_quorum, 0);
        assert!(default.insert_quorum_parallel);
        assert_eq!(
            default.insert_quorum_timeout,
            std::time::Duration::from_secs(120)
        );
        assert!(!default.select_sequential_consistency);

        // Overrides carried through, including the HumanDuration -> Duration.
        let mut config = Config::default();
        config.clickhouse.insert_quorum = 3;
        config.clickhouse.insert_quorum_parallel = false;
        config.clickhouse.insert_quorum_timeout =
            pulsus_config::HumanDuration(std::time::Duration::from_secs(90));
        config.clickhouse.select_sequential_consistency = true;

        let consistency = consistency_from(&config);
        assert_eq!(consistency.insert_quorum, 3);
        assert!(!consistency.insert_quorum_parallel);
        assert_eq!(
            consistency.insert_quorum_timeout,
            std::time::Duration::from_secs(90)
        );
        assert!(consistency.select_sequential_consistency);

        // The production carrier: conn_config_from populates the field.
        assert_eq!(conn_config_from(&config).consistency, consistency);
        // bootstrap inherits it via `..conn_config_from`.
        assert_eq!(bootstrap_conn_config_from(&config).consistency, consistency);
    }

    #[test]
    fn conn_config_from_maps_proto_variants() {
        let mut config = Config::default();
        config.clickhouse.proto = pulsus_config::ChProto::Https;
        assert_eq!(conn_config_from(&config).proto, ChProto::Https);
    }

    #[test]
    fn conn_config_from_maps_pool_size_and_timeout() {
        let mut config = Config::default();
        config.clickhouse.pool_size = 16;
        let ch_cfg = conn_config_from(&config);
        assert_eq!(ch_cfg.pool_size, 16);
        assert_eq!(ch_cfg.query_timeout, config.query_timeout.0);
    }

    #[test]
    fn bootstrap_conn_config_from_binds_the_default_database_not_the_target_one() {
        let mut config = Config::default();
        config.clickhouse.database = "pulsus".to_string();
        let ch_cfg = bootstrap_conn_config_from(&config);
        assert_eq!(ch_cfg.database, "default");
    }

    #[test]
    fn bootstrap_conn_config_from_still_maps_the_shared_fields() {
        let mut config = Config::default();
        config.clickhouse.proto = pulsus_config::ChProto::Https;
        let ch_cfg = bootstrap_conn_config_from(&config);
        assert_eq!(ch_cfg.proto, ChProto::Https);
        assert_eq!(ch_cfg.server, config.clickhouse.server);
    }

    #[test]
    fn engine_config_from_uses_base_table_names_when_unclustered() {
        let config = Config::default();
        let engine_cfg = engine_config_from(&config);
        assert_eq!(engine_cfg.streams_idx, "log_streams_idx");
        assert_eq!(engine_cfg.streams, "log_streams");
        assert_eq!(engine_cfg.samples, "log_samples");
        assert_eq!(engine_cfg.rollup_table, "log_metrics_5s");
        assert_eq!(engine_cfg.patterns_table, "log_patterns");
    }

    #[test]
    fn engine_config_from_uses_dist_table_names_when_clustered() {
        let config = Config {
            cluster: Some("prod".to_string()),
            ..Config::default()
        };
        let engine_cfg = engine_config_from(&config);
        assert_eq!(engine_cfg.streams_idx, "log_streams_idx_dist");
        assert_eq!(engine_cfg.streams, "log_streams_dist");
        assert_eq!(engine_cfg.samples, "log_samples_dist");
        assert_eq!(engine_cfg.rollup_table, "log_metrics_5s_dist");
        assert_eq!(engine_cfg.patterns_table, "log_patterns_dist");
    }

    /// **2-U2 (issue #494 part 1b), replacing T42's no-`_dist` assertions.**
    /// On a cluster every writer names its landing table's wrapper,
    /// `<landing table><PULSUS_DIST_SUFFIX>`; without a cluster it names the
    /// bare table, whatever the suffix says.
    #[test]
    fn the_writers_name_the_landing_wrappers_only_on_a_cluster() {
        let clustered = Config {
            cluster: Some("c".to_string()),
            dist_suffix: "_d".to_string(),
            ..Config::default()
        };
        assert_eq!(&*writer_tables_from(&clustered).landing, "log_landing_d");
        assert_eq!(
            &*metric_writer_tables_from(&clustered).landing,
            "metric_landing_d"
        );
        assert_eq!(
            &*trace_writer_tables_from(&clustered).landing,
            "trace_landing_d"
        );
        assert_eq!(
            &*profile_writer_tables_from(&clustered).landing,
            "profile_landing_d"
        );

        for (name, single) in [
            ("default", Config::default()),
            (
                "a suffix without a cluster",
                Config {
                    dist_suffix: "_d".to_string(),
                    ..Config::default()
                },
            ),
        ] {
            assert_eq!(
                &*writer_tables_from(&single).landing,
                "log_landing",
                "{name}"
            );
            assert_eq!(
                &*metric_writer_tables_from(&single).landing,
                "metric_landing",
                "{name}"
            );
            assert_eq!(
                &*trace_writer_tables_from(&single).landing,
                "trace_landing",
                "{name}"
            );
            assert_eq!(
                &*profile_writer_tables_from(&single).landing,
                "profile_landing",
                "{name}"
            );
        }
    }

    /// **T26.** The pinned seconds deduplication window covers the landing
    /// budget, so a block the writer is still entitled to resend cannot have
    /// had its token forgotten on the clock.
    ///
    /// **A relation, not a number**: lowering
    /// `pulsus_schema::DEDUP_WINDOW_SECONDS` or raising the budget reddens it.
    /// It has to live here because `pulsus-schema` and `pulsus-write` do not
    /// depend on each other — neither `Cargo.toml` names the other — so this
    /// crate is the only one that can see both sides.
    #[test]
    fn the_pinned_seconds_window_covers_the_landing_budget() {
        let budget = pulsus_write::writer::WriterRuntime::from_config(
            &pulsus_config::WriterConfig::default(),
        )
        .landing_budget;
        assert!(
            pulsus_schema::DEDUP_WINDOW_SECONDS >= budget.as_secs(),
            "the seconds window ({}) must cover the landing budget ({} s): a \
             shorter one forgets a block's token while the writer may still \
             resend it",
            pulsus_schema::DEDUP_WINDOW_SECONDS,
            budget.as_secs()
        );
    }

    #[test]
    fn metric_writer_tables_from_uses_base_table_names_when_unclustered() {
        let config = Config::default();
        let tables = metric_writer_tables_from(&config);
        assert_eq!(&*tables.landing, "metric_landing");
    }

    #[test]
    fn engine_config_from_maps_the_rollup_resolution_and_scan_budget() {
        let config = Config::default();
        let engine_cfg = engine_config_from(&config);
        assert_eq!(
            engine_cfg.rollup_res_ns,
            config.log_rollup_resolution.0.as_nanos() as u64
        );
        assert_eq!(
            engine_cfg.scan_budget_bytes,
            config.reader.logql_scan_budget_bytes.0
        );
        assert_eq!(
            engine_cfg.narrow_above_streams,
            pulsus_read::DEFAULT_NARROW_ABOVE_STREAMS
        );
    }

    /// Issue #399: `EngineConfig.distributed` is true iff a cluster is
    /// configured — the SAME predicate that produces the `_dist` table
    /// suffix, checked against the same config, so the two can never
    /// disagree (a `_dist` read with a global `IN` subquery is Code 288).
    #[test]
    fn engine_config_from_marks_a_clustered_deployment_distributed() {
        let unclustered = Config::default();
        let cfg = engine_config_from(&unclustered);
        assert!(!cfg.distributed);
        assert_eq!(cfg.streams_idx, "log_streams_idx");

        let clustered = Config {
            cluster: Some("prod".to_string()),
            ..Config::default()
        };
        let cfg = engine_config_from(&clustered);
        assert!(cfg.distributed);
        assert_eq!(
            cfg.streams_idx, "log_streams_idx_dist",
            "the flag must track the same predicate as the _dist suffix"
        );
        assert_eq!(cfg.rollup_table, "log_metrics_5s_dist");
    }

    /// Issue M6-09: `reader.logql_pipeline_scan_factor` maps into
    /// `EngineConfig.pipeline_scan_factor` — the default 10 and an
    /// override both survive the production carrier.
    #[test]
    fn engine_config_from_maps_the_pipeline_scan_factor() {
        let mut config = Config::default();
        assert_eq!(engine_config_from(&config).pipeline_scan_factor, 10);
        config.reader.logql_pipeline_scan_factor = 3;
        assert_eq!(engine_config_from(&config).pipeline_scan_factor, 3);
    }

    #[test]
    fn label_cache_config_from_uses_the_base_series_table_when_unclustered() {
        let config = Config::default();
        let cfg = label_cache_config_from(&config);
        assert_eq!(cfg.series_table, "metric_series");
        assert_eq!(cfg.labels_table, "metric_labels");
        assert_eq!(cfg.landing_table, "metric_landing");
    }

    #[test]
    fn label_cache_config_from_uses_the_dist_series_table_when_clustered() {
        let config = Config {
            cluster: Some("prod".to_string()),
            ..Config::default()
        };
        let cfg = label_cache_config_from(&config);
        assert_eq!(cfg.series_table, "metric_series_dist");
        assert_eq!(cfg.labels_table, "metric_labels_dist");
        assert_eq!(cfg.landing_table, "metric_landing_dist");
    }

    #[test]
    fn metrics_config_from_uses_base_table_names_when_unclustered() {
        let config = Config::default();
        let cfg = metrics_config_from(&config);
        assert_eq!(cfg.samples_table, "metric_samples");
        assert_eq!(cfg.series_table, "metric_series");
        assert_eq!(cfg.labels_table, "metric_labels");
        assert_eq!(cfg.label_index_table, "metric_label_index");
        assert_eq!(cfg.label_values_table, "metric_label_values");
        assert_eq!(cfg.exemplars_table, "metric_exemplars");
        assert_eq!(cfg.metadata_table, "metric_metadata");
        assert!(!cfg.distributed);
    }

    #[test]
    fn metrics_config_from_uses_dist_table_names_when_clustered_except_metadata() {
        let config = Config {
            cluster: Some("prod".to_string()),
            ..Config::default()
        };
        let cfg = metrics_config_from(&config);
        assert_eq!(cfg.samples_table, "metric_samples_dist");
        assert_eq!(cfg.series_table, "metric_series_dist");
        assert_eq!(cfg.labels_table, "metric_labels_dist");
        assert_eq!(cfg.label_index_table, "metric_label_index_dist");
        assert_eq!(cfg.exemplars_table, "metric_exemplars_dist");
        assert_eq!(
            cfg.label_values_table, "metric_label_values",
            "metric_label_values is named locally inside a statement and never carries a _dist suffix"
        );
        assert_eq!(
            cfg.metadata_table, "metric_metadata",
            "metric_metadata is a global catalog table and must never carry a _dist suffix"
        );
        assert!(cfg.distributed);
    }

    /// Issue #65 (M6-02): `reader.promql_experimental_functions` maps
    /// into `MetricsConfig.experimental_functions`, in both flag states.
    #[test]
    fn metrics_config_from_maps_the_experimental_functions_flag_both_states() {
        let mut config = Config::default();
        assert!(!metrics_config_from(&config).experimental_functions);
        config.reader.promql_experimental_functions = true;
        assert!(metrics_config_from(&config).experimental_functions);
    }

    /// Issue #85 (M6-08c): `reader.promql_max_metric_fanout` maps into
    /// `MetricsConfig.max_metric_fanout` — the adjudicated 1000 default
    /// and an override both survive the production carrier.
    #[test]
    fn metrics_config_from_maps_the_metric_fanout_cap() {
        let mut config = Config::default();
        assert_eq!(metrics_config_from(&config).max_metric_fanout, 1_000);
        config.reader.promql_max_metric_fanout = 250;
        assert_eq!(metrics_config_from(&config).max_metric_fanout, 250);
    }

    /// Issue #89 (retroactive re-review): `reader.promql_max_cache_scan`
    /// maps into `MetricsConfig.max_cache_scan` — the 200_000 default and
    /// an override both survive the production carrier.
    #[test]
    fn metrics_config_from_maps_the_cache_scan_budget() {
        let mut config = Config::default();
        assert_eq!(metrics_config_from(&config).max_cache_scan, 200_000);
        config.reader.promql_max_cache_scan = 500;
        assert_eq!(metrics_config_from(&config).max_cache_scan, 500);
    }

    /// Issue #138 AC2: `reader.promql_max_samples` maps into
    /// `MetricsConfig.max_samples` — the documented 50_000_000 default
    /// and a non-default override both survive the production carrier.
    #[test]
    fn metrics_config_from_maps_the_sample_budget() {
        let mut config = Config::default();
        assert_eq!(metrics_config_from(&config).max_samples, 50_000_000);
        config.reader.promql_max_samples = 1_234;
        assert_eq!(metrics_config_from(&config).max_samples, 1_234);
    }

    /// Issue #65 (M6-02) plan v2 Δ4: the hermetic production-path
    /// composition — the *real* production functions, chained exactly as
    /// `MetricsEngine::query_inner` chains them
    /// (`ReaderConfig -> metrics_config_from -> MetricQueryParams::
    /// plan_params -> pulsus_promql::plan`), with no engine/ChClient.
    /// Flag off: a named experimental rejection before any I/O could
    /// happen. Flag on: the query plans to `ScalarFn::MaxOf`.
    #[test]
    fn promql_experimental_flag_reaches_plan_through_the_production_composition() {
        use pulsus_read::MetricQueryParams;

        let expr = pulsus_promql::parse("max_of(1, 1)").expect("parse");
        let qp = MetricQueryParams {
            start_ms: 0,
            end_ms: 0,
            step_ms: 0,
            peer_view: None,
        };

        // Flag off (the default): rejected by name at plan time.
        let config = Config::default();
        let mc = metrics_config_from(&config);
        let pp = qp.plan_params(
            mc.experimental_functions,
            pulsus_promql::DEFAULT_LOOKBACK_MS,
        );
        match pulsus_promql::plan(&expr, pp) {
            Err(pulsus_promql::PromqlError::Unsupported { construct }) => assert!(
                construct.contains("max_of") && construct.contains("experimental"),
                "rejection must name the function and the gate, got {construct:?}"
            ),
            other => panic!("expected Unsupported with the flag off, got {other:?}"),
        }

        // Flag on: plans to the experimental scalar function.
        let mut config = Config::default();
        config.reader.promql_experimental_functions = true;
        let mc = metrics_config_from(&config);
        let pp = qp.plan_params(
            mc.experimental_functions,
            pulsus_promql::DEFAULT_LOOKBACK_MS,
        );
        let plan = pulsus_promql::plan(&expr, pp).expect("plan with the flag on");
        assert!(
            matches!(
                plan.root,
                pulsus_promql::PlanExpr::ScalarFn {
                    func: pulsus_promql::ScalarFn::MaxOf,
                    ..
                }
            ),
            "expected a ScalarFn::MaxOf root, got {:?}",
            plan.root
        );
    }

    #[test]
    fn trace_read_config_from_uses_the_base_tables_when_unclustered() {
        let config = Config::default();
        let cfg = trace_read_config_from(&config);
        assert_eq!(cfg.spans_table, "spans");
        assert!(!cfg.distributed);
    }

    #[test]
    fn trace_read_config_from_uses_the_dist_tables_and_flag_when_clustered() {
        let config = Config {
            cluster: Some("prod".to_string()),
            ..Config::default()
        };
        let cfg = trace_read_config_from(&config);
        assert_eq!(cfg.spans_table, "spans_dist");
        assert!(cfg.distributed);
    }

    #[test]
    fn trace_read_config_from_maps_the_search_budgets() {
        let config = Config::default();
        let cfg = trace_read_config_from(&config);
        assert_eq!(cfg.scan_budget_rows, config.reader.traceql_scan_budget_rows);
        assert_eq!(cfg.skip_unavailable_shards, config.skip_unavailable_shards);
    }

    #[test]
    fn label_cache_config_from_maps_the_reader_settings() {
        let config = Config::default();
        let cfg = label_cache_config_from(&config);
        assert_eq!(cfg.db, config.clickhouse.database);
        assert_eq!(
            cfg.window_ms,
            config.reader.cache_window.0.as_millis() as i64
        );
        assert_eq!(cfg.cache_max_series, config.reader.cache_max_series);
        assert_eq!(cfg.ttl, config.reader.cache_ttl.0);
        assert_eq!(
            cfg.staleness_multiplier,
            pulsus_read::DEFAULT_STALENESS_MULTIPLIER
        );
        // Issue #880: the feed's overlap is 300 s at the defaults.
        assert_eq!(cfg.feed_overlap_ms, 300_000);
    }
}
