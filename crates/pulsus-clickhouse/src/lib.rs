//! ClickHouse client wrapper: connection pool (RAII stream leases), per-query
//! settings injection, and a retryable-vs-poison error taxonomy, bound to
//! the `clickhouse` crate (HTTP + RowBinary) — the M0 spike winner. See
//! docs/architecture.md §1.2 and docs/decisions/0001-clickhouse-client.md.
//!
//! `insert_block` is **never** auto-retried by this crate: a retried partial
//! insert duplicates rows and can permanently inflate tier aggregates
//! (docs/schemas.md §2.2), and nothing at this layer can tell a repeat from
//! a first delivery. A *client's* retry is suppressed one layer up, by
//! `pulsus-write`'s per-writer push index inside
//! `PULSUS_INGEST_DEDUP_WINDOW` (issue #494). `execute` retries only when
//! the caller declares [`Idempotency::Idempotent`].

mod client;
mod config;
mod error;
// Issue #989 step P3a: the ID table a read carries beside its SQL.
pub mod id_table;
// Issue #587: `pub`, because `pulsus-read` and `pulsus-write` both name
// `pulsus_clickhouse::json_column::…` — the `JSON` column's own RowBinary
// codec, one home for the write side's encoder and the read side's decoder.
pub mod json_column;
mod pool;
mod request;
pub mod request_memory;
pub mod request_record;
mod settings;
mod tls;
#[cfg(test)]
mod tls_tests;

/// Issue #989 step P3a: the longest finished query a read with external
/// tables carries.
pub use clickhouse::EXTERNAL_TABLES_QUERY_MAX as TABLE_QUERY_TEXT_MAX;
/// Whether a finished query fits a read with external tables: at most
/// [`TABLE_QUERY_TEXT_MAX`] bytes. Every path that chooses tables asks it.
pub use clickhouse::fits_with_external_tables as fits_with_tables;
pub use client::{
    BrokenOff, ChClient, ChRow, ChRowStream, Row, RowBinaryInsert, WithheldStatement,
};
pub use config::{
    ChConnConfig, ChEndpoint, ChProto, ConsistencyConfig, ReadSpread, ResolvedEndpoint,
};
pub use error::{ChError, Idempotency};
pub use pool::{ChPool, PooledConn, ServerFailure, spawn_reprobe_loop};
pub use request::{Attempt, run_read_request};
pub use settings::{
    ANSWER_FAMILIES, ANSWER_PIN_NAMES, AnswerFamily, MAX_JSON_PATHS_PER_VALUE,
    MAX_PARTITIONS_PER_INSERT_BLOCK, QuerySettings, REPLICA_CONNECT_TIMEOUT_MS,
    replica_connect_timeout_clause,
};
pub use tls::ca_root_store;

#[cfg(test)]
#[path = "../tests/common/stub_server.rs"]
mod stub_server;

#[cfg(test)]
mod tests {
    #[test]
    fn crate_compiles() {}

    /// A finished query of 131,072 bytes fits a read with external tables;
    /// one byte more does not.
    #[test]
    fn a_query_at_the_limit_fits_with_tables_and_one_byte_over_does_not() {
        let query = "x".repeat(131_073);
        assert!(super::fits_with_tables(&query[..131_072]));
        assert!(!super::fits_with_tables(&query));
    }
}
