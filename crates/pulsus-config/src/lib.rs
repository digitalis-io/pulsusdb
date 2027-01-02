//! Typed configuration for PulsusDB: environment-variable/YAML loading,
//! startup validation, and secret redaction. See
//! [`docs/configuration.md`](https://github.com/pulsusiq/pulsusdb/blob/main/docs/configuration.md)
//! for the variable tables (§§1–8) and the complete YAML schema (§9) this
//! crate implements 1:1.
//!
//! **Precedence:** CLI flag (`--mode`) > environment variable > YAML
//! (`--config`) > built-in default (docs/configuration.md intro). An
//! environment variable set to the empty string counts as unset.
//!
//! [`load`] runs the full pipeline (merge, then validate) and is what
//! `pulsus-server`'s `main.rs` calls at startup. [`parse`] and [`validate`]
//! are exposed separately so parsing and cross-field validation can be
//! tested independently (see `tests/env_matrix.rs`).

mod env;
mod error;
mod load;
mod model;
mod secret;
mod timezone;
mod units;
mod validate;

pub use env::ALL_ENV_VARS;
pub use error::ConfigError;
pub use load::{load, parse};
pub use model::{
    AzDetect, ChAuth, ChProto, ChServerEntry, ClickHouseConfig, Config, DEFAULT_ADMIN_PASSWORD,
    DEFAULT_ADMIN_USER, ExpHistogramMode, InsertMode, LogLevel, Mode, OtlpTranslationStrategy,
    ReadSpread, ReaderConfig, RulerConfig, WriterConfig,
};
pub use secret::Secret;
pub use timezone::{TemplateTimezone, UnknownTimezone};
pub use units::{
    ByteSize, HumanDuration, UnitError, parse_dedup_window, parse_log_rollup_resolution,
};
pub use validate::{
    BATCH_BYTES_CEILING, BATCH_MS_CEILING, CACHE_MAX_SERIES_CEILING, CARBON_MAX_SERIES_CEILING,
    COST_MAX_SERIES_CEILING, DELIVERY_PART_MAX_BYTES, DELIVERY_READERS,
    INGEST_DEDUP_MAX_BYTES_CEILING, INGEST_DEDUP_MAX_BYTES_FLOOR, INGEST_DEDUP_WINDOW_CEILING_MS,
    INGEST_DEDUP_WINDOW_FLOOR_MS, INGEST_QUEUE_BYTES_CEILING, IndexedScope,
    LANDING_BATCH_MS_CEILING, LOG_LANDING_MAX_ROWS_CEILING, LOG_LANDING_MAX_ROWS_FLOOR,
    LOGQL_MAX_ENTRIES_LIMIT_CEILING, LOGQL_READ_MAX_MEMORY_BYTES_CEILING,
    LOGQL_SCAN_BUDGET_BYTES_CEILING, MAX_INDEXED_ATTRIBUTES, MAX_INDEXED_KEY_BYTES,
    METRICS_LANDING_MAX_ROWS_CEILING, METRICS_LANDING_MAX_ROWS_FLOOR, POOL_SIZE_CEILING,
    PROMQL_MAX_CACHE_SCAN_CEILING, PROMQL_MAX_INFO_SERIES_CEILING,
    PROMQL_MAX_METRIC_FANOUT_CEILING, PROMQL_MAX_SAMPLES_CEILING,
    PROMQL_READ_MAX_MEMORY_BYTES_CEILING, QUERY_EVAL_CONCURRENCY_CEILING,
    TAIL_CHANNEL_DEPTH_CEILING, TAIL_MAX_CONNECTIONS_CEILING, TAIL_MAX_ENTRIES_PER_FRAME_CEILING,
    TAIL_MAX_FETCH_LIMIT_CEILING, TRACE_LANDING_MAX_ROWS_CEILING, TRACE_LANDING_MAX_ROWS_FLOOR,
    TRACEQL_READ_MAX_MEMORY_BYTES_CEILING, TRACEQL_SCAN_BUDGET_ROWS_CEILING,
    parse_indexed_attribute, validate,
};
