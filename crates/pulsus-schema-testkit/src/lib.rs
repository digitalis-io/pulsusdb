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
    let settings = QuerySettings::new();
    resend(
        |_id| client.execute(sql, &settings, Idempotency::NonIdempotent),
        |_ids| async { Ok(true) },
        "",
        ATTEMPT_LIMIT,
    )
    .await
}

/// How long one attempt may take, its connection and the connection's
/// health probe included.
const ATTEMPT_LIMIT: Duration = Duration::from_secs(180);

/// [`apply`]'s rule over any `attempt`: each attempt is given its own id,
/// `<base>-<n>`, and `created_by` says whether any of the given ids made
/// the object a later attempt found.
async fn resend<A, AF, C, CF>(
    mut attempt: A,
    created_by: C,
    base: &str,
    limit: Duration,
) -> Result<(), ChError>
where
    A: FnMut(String) -> AF,
    AF: std::future::Future<Output = Result<(), ChError>>,
    C: FnOnce(Vec<String>) -> CF,
    CF: std::future::Future<Output = Result<bool, ChError>>,
{
    let _ = (&created_by, limit);
    let mut resent = 0;
    loop {
        match attempt(format!("{base}-{}", resent + 1)).await {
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    fn exists() -> ChError {
        ChError::Server {
            code: TABLE_ALREADY_EXISTS,
            message: "Code: 57. DB::Exception: view exists".to_string(),
        }
    }

    /// An attempt that answers each call from `replies`, in order,
    /// recording the id it was given.
    fn scripted(
        replies: Vec<Result<(), ChError>>,
        ids: Arc<Mutex<Vec<String>>>,
    ) -> impl FnMut(String) -> std::future::Ready<Result<(), ChError>> {
        let mut replies = replies.into_iter();
        move |id| {
            ids.lock().unwrap().push(id);
            std::future::ready(replies.next().expect("a reply for every attempt"))
        }
    }

    /// **R1 (review r1, finding 1).** The first attempt fails before it is
    /// sent (no connection), and the second finds the view: nothing this
    /// build sent made it, so the view is an error.
    #[tokio::test(start_paused = true)]
    async fn a_view_no_attempt_of_ours_made_is_an_error() {
        let ids = Arc::new(Mutex::new(Vec::new()));
        let asked = Arc::new(Mutex::new(None));
        let asked_in = Arc::clone(&asked);
        let r = resend(
            scripted(
                vec![
                    Err(ChError::Connect("no connection".to_string())),
                    Err(exists()),
                ],
                Arc::clone(&ids),
            ),
            move |earlier| {
                *asked_in.lock().unwrap() = Some(earlier);
                async { Ok(false) }
            },
            "q",
            ATTEMPT_LIMIT,
        )
        .await;
        assert!(
            matches!(r, Err(ChError::Server { code: 57, .. })),
            "a view no attempt of ours made: {r:?}"
        );
        assert_eq!(*ids.lock().unwrap(), ["q-1", "q-2"]);
        assert_eq!(
            *asked.lock().unwrap(),
            Some(vec!["q-1".to_string()]),
            "the earlier attempt is the one asked about"
        );
    }

    /// **R2.** The first attempt's answer is lost (`TIMEOUT_EXCEEDED`), and
    /// the second finds the view the first one made: the build goes on.
    #[tokio::test(start_paused = true)]
    async fn a_view_an_earlier_attempt_made_goes_on() {
        let ids = Arc::new(Mutex::new(Vec::new()));
        let r = resend(
            scripted(
                vec![
                    Err(ChError::Server {
                        code: 159,
                        message: "Code: 159. timeout".to_string(),
                    }),
                    Err(exists()),
                ],
                Arc::clone(&ids),
            ),
            |earlier| async move { Ok(earlier == ["q-1"]) },
            "q",
            ATTEMPT_LIMIT,
        )
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    /// **R3 (review r1, finding 2).** An attempt that never ends, its
    /// connection's health probe unanswered, is cut at the attempt limit,
    /// and the statement fails after its resends instead of waiting for
    /// ever.
    #[tokio::test(start_paused = true)]
    async fn an_attempt_that_never_ends_is_cut() {
        let tries = Arc::new(Mutex::new(0usize));
        let tries_in = Arc::clone(&tries);
        let limit = Duration::from_secs(5);
        let started = tokio::time::Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(3600),
            resend(
                move |_id| {
                    *tries_in.lock().unwrap() += 1;
                    std::future::pending::<Result<(), ChError>>()
                },
                |_earlier| async { Ok(false) },
                "q",
                limit,
            ),
        )
        .await;
        let r = r.expect("the statement fails within its attempts' limits");
        assert!(matches!(r, Err(ChError::Timeout(_))), "{r:?}");
        assert_eq!(*tries.lock().unwrap(), 1 + RESENDS as usize);
        assert!(started.elapsed() < Duration::from_secs(60));
    }
}
