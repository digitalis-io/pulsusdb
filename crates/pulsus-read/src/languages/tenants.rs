//! Which tenants can ask a language: those with a source of its own. A
//! request does not ask, so that one without a source pays for nothing.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use pulsus_clickhouse::{Attempt, ChClient, ChError, ChRow, QuerySettings, Row};
use pulsus_model::Tenant;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use super::{Language, all};

/// How often the tenants are read.
pub const TENANTS_REFRESH: Duration = Duration::from_secs(60);

/// A tenant with a source, and the table that has it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Row, Serialize, Deserialize)]
pub struct WithSource {
    pub source_table: String,
    pub tenant_id: String,
}

/// The tenants of the last read that succeeded; nobody before the first.
#[derive(Debug, Default)]
pub struct Tenants(RwLock<Arc<BTreeSet<WithSource>>>);

impl Tenants {
    /// The languages that `tenant` can ask.
    pub fn languages_of(&self, tenant: &Tenant) -> Vec<&'static Language> {
        let with_source = self.get();
        let can_ask = |language: &&Language| {
            with_source.contains(&WithSource {
                source_table: language.pickers.sources.to_owned(),
                tenant_id: tenant.as_str().to_owned(),
            })
        };
        all().filter(can_ask).collect()
    }

    fn get(&self) -> Arc<BTreeSet<WithSource>> {
        let tenants = self.0.read().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&tenants)
    }

    fn set(&self, with_source: BTreeSet<WithSource>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(with_source);
    }
}

/// Reads the tenants at once and then `every` so often, until it is aborted. A
/// read that fails leaves the last ones.
pub fn spawn_tenants_loop<Reading>(
    tenants: Arc<Tenants>,
    read: impl Fn() -> Reading + Send + 'static,
    every: Duration,
) -> JoinHandle<()>
where
    Reading: Future<Output = Result<BTreeSet<WithSource>, ChError>> + Send,
{
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(every);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            match read().await {
                Ok(with_source) => tenants.set(with_source),
                Err(error) => tracing::warn!(
                    %error,
                    "reading the tenants with a source of bills failed; keeping the last list"
                ),
            }
        }
    })
}

const SOURCE_TABLES: &str = "SELECT name FROM system.tables \
     WHERE database = {database:String} AND name IN {tables:Array(String)}";

#[derive(Row, Serialize, Deserialize)]
struct TableRow {
    name: String,
}

/// The tenants that have a row in a language's table of sources, as far as
/// there is such a table in `database`.
pub async fn read_tenants(
    client: &ChClient,
    database: &str,
) -> Result<BTreeSet<WithSource>, ChError> {
    let attempt = move |avoid| async move {
        client.rebind_avoiding(avoid);
        Attempt {
            result: with_source(client, database).await,
            failure: client.server_failure(),
        }
    };
    client.run_read_request(attempt, ChError::from).await
}

async fn with_source(client: &ChClient, database: &str) -> Result<BTreeSet<WithSource>, ChError> {
    let sources: Vec<&str> = all().map(|language| language.pickers.sources).collect();
    let settings = QuerySettings::new().set("log_comment", "background:language-tenants");
    let tables = settings
        .clone()
        .parameter("database", database)
        .parameter("tables", &format!("['{}']", sources.join("','")));
    let found: Vec<TableRow> = rows(client, SOURCE_TABLES, &tables).await?;
    if found.is_empty() {
        return Ok(BTreeSet::new());
    }
    let found = found.iter().map(|TableRow { name }| {
        format!("SELECT DISTINCT '{name}' AS source_table, tenant_id FROM {database}.{name}")
    });
    let found: Vec<String> = found.collect();
    let tenants = rows(client, &found.join("\nUNION ALL\n"), &settings).await?;
    Ok(tenants.into_iter().collect())
}

async fn rows<Found: ChRow>(
    client: &ChClient,
    sql: &str,
    settings: &QuerySettings,
) -> Result<Vec<Found>, ChError> {
    use futures::TryStreamExt;
    client
        .query_stream::<Found>(sql, settings)
        .await?
        .try_collect()
        .await
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// How many warnings were logged.
    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<usize>>);

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() == tracing::Level::WARN {
                *self.0.lock().expect("no panic") += 1;
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn tenant(name: &str) -> Tenant {
        let sent = http::HeaderValue::from_str(name).expect("it can be sent");
        let sent = (!name.is_empty()).then_some(&sent);
        Tenant::from_header(sent, false).expect("it is a tenant")
    }

    /// T10 of query plan 5.
    #[tokio::test(start_paused = true)]
    async fn the_loop_keeps_the_list() {
        let warnings = Warnings::default();
        let _default = tracing::subscriber::set_default(warnings.clone());
        const EVERY: Duration = Duration::from_secs(60);
        let named = |names: &[&str]| -> BTreeSet<WithSource> {
            let of = |name: &&str| WithSource {
                source_table: "cost_sources".to_owned(),
                tenant_id: (*name).to_owned(),
            };
            names.iter().map(of).collect()
        };
        let away = || Err(ChError::NotSent);
        let reads = Mutex::new(
            vec![
                away(),
                Ok(named(&["t1"])),
                Ok(named(&["t1", ""])),
                away(),
                Ok(named(&["t1", "", "t2"])),
            ]
            .into_iter(),
        );
        let tenants = Arc::new(Tenants::default());
        let read = move || {
            let next = reads.lock().expect("no panic").next();
            async move { next.expect("there is one for each read") }
        };
        let reading = spawn_tenants_loop(Arc::clone(&tenants), read, EVERY);
        tokio::time::sleep(Duration::from_secs(1)).await;
        for (expected, warned) in [
            ([false, false, false], 1),
            ([true, false, false], 1),
            ([true, true, false], 1),
            ([true, true, false], 2),
            ([true, true, true], 2),
        ] {
            let can_ask = ["t1", "", "t2"].map(|name| {
                let languages = tenants.languages_of(&tenant(name));
                languages.len() == 1
            });
            assert_eq!(can_ask, expected);
            assert_eq!(*warnings.0.lock().expect("no panic"), warned);
            if !expected[2] {
                tokio::time::sleep(EVERY).await;
            }
        }
        reading.abort();
    }
}
