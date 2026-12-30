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

use futures::StreamExt;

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
        apply(client, params.cluster.as_deref(), &stmt.replace('?', "??")).await?;
    }
    Ok(())
}

/// [`run_init`] on a cluster without its distributed DDL queue, which runs
/// one statement at a time for the whole cluster: each of `nodes`, which must
/// be every node of `params.cluster`, runs every statement itself, the nodes
/// side by side. The objects are the same, as `ON CLUSTER` runs the same
/// statement on every node; a suite that builds many databases builds them
/// several at once.
pub async fn run_init_on_nodes(
    nodes: &[&ChClient],
    params: &SchemaParams,
) -> Result<(), SchemaError> {
    let cluster = params.cluster.as_deref().unwrap_or_default();
    let on_cluster = format!(" ON CLUSTER '{cluster}'");
    let statements: Vec<String> = rendered_statements(params)
        .iter()
        .map(|statement| statement.replacen(&on_cluster, "", 1).replace('?', "??"))
        .collect();
    futures::future::try_join_all(nodes.iter().map(|node| async {
        let version = pulsus_schema::server_version(node).await?;
        pulsus_schema::check_version(&version)?;
        for statement in &statements {
            apply(node, None, statement).await?;
        }
        Ok::<(), SchemaError>(())
    }))
    .await?;
    Ok(())
}

/// Sends one schema statement, and sends it again when its answer was lost
/// (a timeout, a dropped connection).
///
/// A `CREATE MATERIALIZED VIEW` is not idempotent, so the client is not
/// let resend it. On a cluster an `ON CLUSTER` statement can outlast the
/// client's wait while its distributed task still runs on every host, and
/// the view it makes is there when the resend arrives. Each attempt carries
/// its own `query_id`, so a resend answered `TABLE_ALREADY_EXISTS` goes on
/// only when the query log shows an earlier attempt made the object, on
/// every node of `cluster` when there is one; any other
/// `TABLE_ALREADY_EXISTS` is the error it always was.
async fn apply(client: &ChClient, cluster: Option<&str>, sql: &str) -> Result<(), ChError> {
    let base = query_id_base();
    resend(
        |id| {
            let settings = QuerySettings::new().set("query_id", id);
            async move {
                client
                    .execute(sql, &settings, Idempotency::NonIdempotent)
                    .await
            }
        },
        |ids| created_by(client, cluster, ids),
        &base,
        ATTEMPT_LIMIT,
        CREATED_BY_WAIT,
    )
    .await
}

/// How long one attempt may take, its connection and the connection's
/// health probe included.
const ATTEMPT_LIMIT: Duration = Duration::from_secs(180);

/// How long [`created_by`] may take, its connections included.
const CREATED_BY_WAIT: Duration = Duration::from_secs(60);

/// A `query_id` prefix no other statement uses: the process, the time and
/// a count.
fn query_id_base() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("pulsus-schema-{}-{nanos}-{sequence}", std::process::id())
}

/// Whether a statement started as one of `ids` created an object, on every
/// node of `cluster` when there is one: a `Create` that finished without
/// error with one of them as its initial query id. On a cluster each node
/// runs the distributed task itself, under the initiator's id, so every
/// node of the cluster must hold such a row: a node that found someone
/// else's object holds none. A row can reach the log after its statement
/// ended, so this flushes and reads until every node shows one; the
/// caller's limit ends the wait. The read returns one row per log row,
/// with its node, and the nodes are counted here, each once. Read over the
/// cluster, the scalar count of its nodes is `Nullable`, hence the
/// `ifNull`. The cluster's membership is assumed fixed during a test run.
async fn created_by(
    client: &ChClient,
    cluster: Option<&str>,
    ids: Vec<String>,
) -> Result<bool, ChError> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Made {
        hosts: u64,
        node: String,
    }
    let list = ids
        .iter()
        .map(|id| format!("'{id}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let made_here = format!(
        "type = 'QueryFinish' AND exception_code = 0 AND query_kind = 'Create' \
         AND initial_query_id IN ({list})"
    );
    let sql = match cluster {
        Some(cluster_name) => format!(
            "SELECT toUInt64(ifNull((SELECT count() FROM system.clusters WHERE cluster = '{cluster_name}'), 0)) AS hosts, \
                    hostName() AS node \
             FROM clusterAllReplicas('{cluster_name}', system.query_log) WHERE {made_here}"
        ),
        None => format!(
            "SELECT toUInt64(1) AS hosts, hostName() AS node \
             FROM system.query_log WHERE {made_here}"
        ),
    };
    loop {
        client
            .execute(
                "SYSTEM FLUSH LOGS",
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await?;
        let mut rows = client
            .query_stream::<Made>(&sql, &QuerySettings::new())
            .await?;
        let mut hosts = 0;
        let mut nodes = std::collections::BTreeSet::new();
        while let Some(row) = rows.next().await {
            let row = row?;
            hosts = row.hosts;
            nodes.insert(row.node);
        }
        if hosts > 0 && nodes.len() as u64 >= hosts {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// [`apply`]'s rule over any `attempt`: attempt `n` is given the id
/// `<base>-<n>`, each attempt is cut at `limit`, and a later attempt
/// answered `TABLE_ALREADY_EXISTS` goes on only when `created_by` says one
/// of the earlier ids made the object, within `evidence_limit`, its reads'
/// connections included.
async fn resend<A, AF, C, CF>(
    mut attempt: A,
    created_by: C,
    base: &str,
    limit: Duration,
    evidence_limit: Duration,
) -> Result<(), ChError>
where
    A: FnMut(String) -> AF,
    AF: std::future::Future<Output = Result<(), ChError>>,
    C: FnOnce(Vec<String>) -> CF,
    CF: std::future::Future<Output = Result<bool, ChError>>,
{
    let mut earlier: Vec<String> = Vec::new();
    loop {
        let id = format!("{base}-{}", earlier.len() + 1);
        let answer = tokio::time::timeout(limit, attempt(id.clone()))
            .await
            .unwrap_or_else(|_| {
                Err(ChError::Timeout(format!(
                    "a schema statement's attempt exceeded {limit:?}"
                )))
            });
        match answer {
            Ok(()) => return Ok(()),
            Err(error @ ChError::Server { code, .. })
                if code == TABLE_ALREADY_EXISTS && !earlier.is_empty() =>
            {
                return match tokio::time::timeout(evidence_limit, created_by(earlier)).await {
                    Ok(Ok(true)) => Ok(()),
                    Ok(Ok(false)) => Err(error),
                    Ok(Err(lookup)) => Err(lookup),
                    Err(_) => Err(ChError::Timeout(format!(
                        "no record within {evidence_limit:?} that an earlier attempt made \
                         the object a resend found: {error}"
                    ))),
                };
            }
            Err(error) if error.is_retryable() && earlier.len() < RESENDS as usize => {
                earlier.push(id);
                let resends = u32::try_from(earlier.len()).unwrap_or(RESENDS);
                tokio::time::sleep(Duration::from_millis(100) * resends).await;
            }
            Err(error) => return Err(error),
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
        let outcome = resend(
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
            CREATED_BY_WAIT,
        )
        .await;
        assert!(
            matches!(outcome, Err(ChError::Server { code: 57, .. })),
            "a view no attempt of ours made: {outcome:?}"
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
        let asked = Arc::new(Mutex::new(None));
        let asked_in = Arc::clone(&asked);
        let outcome = resend(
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
            move |earlier| {
                *asked_in.lock().unwrap() = Some(earlier);
                async { Ok(true) }
            },
            "q",
            ATTEMPT_LIMIT,
            CREATED_BY_WAIT,
        )
        .await;
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(
            *asked.lock().unwrap(),
            Some(vec!["q-1".to_string()]),
            "the view is accepted on the record of the first attempt"
        );
    }

    /// **R4 (review r2, finding 2).** A record lookup that never ends, its
    /// connection's health probe unanswered, is cut at its limit, and the
    /// statement fails.
    #[tokio::test(start_paused = true)]
    async fn a_record_lookup_that_never_ends_is_cut() {
        let ids = Arc::new(Mutex::new(Vec::new()));
        let started = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(3600),
            resend(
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
                |_earlier| std::future::pending::<Result<bool, ChError>>(),
                "q",
                ATTEMPT_LIMIT,
                Duration::from_secs(5),
            ),
        )
        .await;
        let outcome = outcome.expect("the statement fails within the lookup's limit");
        assert!(matches!(outcome, Err(ChError::Timeout(_))), "{outcome:?}");
        assert!(started.elapsed() < Duration::from_secs(60));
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
        let outcome = tokio::time::timeout(
            Duration::from_secs(3600),
            resend(
                move |_id| {
                    *tries_in.lock().unwrap() += 1;
                    std::future::pending::<Result<(), ChError>>()
                },
                |_earlier| async { Ok(false) },
                "q",
                limit,
                CREATED_BY_WAIT,
            ),
        )
        .await;
        let outcome = outcome.expect("the statement fails within its attempts' limits");
        assert!(matches!(outcome, Err(ChError::Timeout(_))), "{outcome:?}");
        assert_eq!(*tries.lock().unwrap(), 1 + RESENDS as usize);
        assert!(started.elapsed() < Duration::from_secs(60));
    }
}
