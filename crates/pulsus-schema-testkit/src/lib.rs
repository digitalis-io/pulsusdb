//! Building a schema in a test.
//!
//! **The product does not create schema.** `schema/schema.sh` does, and this
//! crate renders the same `schema/schema.sql` through
//! `pulsus_schema::rendered_statements` and sends it over a client the caller
//! already has. It is a dev-dependency of the crates whose suites need a
//! database and is never linked into the binary.
//!
//! It renders in-process rather than shelling out to the script because the
//! suites call it from 126 places: a subprocess per call costs about 0.8 s
//! (120 separate `curl` processes against one server took 0.83 s), which is
//! roughly two minutes across the suite, while reusing the caller's
//! connection pool costs nothing.
//!
//! `tests/schema_file.rs` in `pulsus-schema` holds the script and the
//! renderer to the identical text, so what a suite builds is what a
//! deployment gets.

use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChError, Idempotency, QuerySettings};
use pulsus_schema::{SchemaError, SchemaParams, rendered_statements};

/// How many times a statement whose answer was lost is sent again.
const RESENDS: u32 = 3;

/// `TABLE_ALREADY_EXISTS`.
const TABLE_ALREADY_EXISTS: i32 = 57;

/// Creates the whole schema: the database, every table, every routing
/// wrapper when `params.cluster` is set, and every materialized view.
///
/// **Needs a database that does not hold the schema.** The file holds only
/// `CREATE` statements, so a second application fails at the first
/// materialized view. The script drops the database first; this does
/// **not** — a suite drops it itself, by exact name, before calling this.
pub async fn run_init(client: &ChClient, params: &SchemaParams) -> Result<(), SchemaError> {
    let version = pulsus_schema::server_version(client).await?;
    pulsus_schema::check_version(&version)?;
    for stmt in rendered_statements(params) {
        // The client reads a bare `?` as a query argument; `??` sends one.
        apply(client, &stmt.replace('?', "??")).await?;
    }
    Ok(())
}

/// Sends one schema statement, and sends it again when its answer was lost
/// (a timeout, a dropped connection).
///
/// A `CREATE MATERIALIZED VIEW` is not idempotent, so the client is not
/// let resend it. On a cluster an `ON CLUSTER` statement can outlast the
/// client's wait while its distributed task still runs on every host, and
/// the view it makes is there when the resend arrives. So a resend answered
/// `TABLE_ALREADY_EXISTS` found the view its own lost attempt made, and the
/// build goes on; a first send answered so is the error it always was.
async fn apply(client: &ChClient, sql: &str) -> Result<(), ChError> {
    let mut resent = 0;
    loop {
        match client
            .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
            .await
        {
            Ok(()) => return Ok(()),
            Err(ChError::Server { code, .. }) if code == TABLE_ALREADY_EXISTS && resent > 0 => {
                return Ok(());
            }
            Err(e) if e.is_retryable() && resent < RESENDS => {
                resent += 1;
                tokio::time::sleep(Duration::from_millis(100) * resent).await;
            }
            Err(e) => return Err(e),
        }
    }
}
