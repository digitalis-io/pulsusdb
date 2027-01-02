//! When old lines are removed: once when PulsusDB has its connection, and
//! then every day ([`pulsus_delivery::removal`]).

use std::time::Duration;

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;
use pulsus_delivery::removal::{Amounts, Removable, RemovalError, remove_once};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tracing::{debug, warn};

use super::receive::now_ms;

/// What the statements of a removal carry as their `log_comment`.
const LOG_COMMENT: &str = "removal of old lines";

/// When the lines go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Times {
    /// From one look for them to the next.
    pub every: Duration,
    /// From the look to the removal: a report that began before it may still
    /// be reading them.
    pub wait: Duration,
}

impl Default for Times {
    fn default() -> Self {
        Times {
            every: Duration::from_secs(24 * 60 * 60),
            wait: Duration::from_secs(60 * 60),
        }
    }
}

/// Removes the old lines of `Kind` until the task is stopped. Stopped
/// between a look and its removal, it sends nothing.
pub fn spawn_removal<Kind: Removable>(
    client: ChClient,
    tables: CatalogueTables,
    times: Times,
) -> JoinHandle<()> {
    let tables = CatalogueTables {
        log_comment: Some(LOG_COMMENT.to_owned()),
        ..tables
    };
    tokio::spawn(async move {
        let mut looks = tokio::time::interval(times.every);
        looks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            looks.tick().await;
            client.rebind();
            run::<Kind>(&client, &tables, times.wait).await;
        }
    })
}

async fn run<Kind: Removable>(client: &ChClient, tables: &CatalogueTables, wait: Duration) {
    let language = Kind::NAME;
    let run = remove_once::<Kind>(client, tables, now_ms(), wait, Amounts::default());
    match run.await {
        Ok(_) => {}
        Err(RemovalError::NotBuilt) => debug!(language, "built without {language}"),
        Err(failure) => warn!(language, %failure, "old lines were not removed"),
    }
}
