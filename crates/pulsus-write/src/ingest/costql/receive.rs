//! One part, from its first byte to the row that says it is held.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;
use pulsus_config::{COST_PART_MAX_BYTES, COST_READERS, Config};
use pulsus_costql::delivery::catalogue::Uuid;
use pulsus_costql::delivery::{Delivery, ImportId, PartRows};
use pulsus_costql::errors::CostError;
use pulsus_costql::part::encode::LINE_TABLE;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::places::Places;

/// Where parts lie while they are read, below the working directory.
const SPOOL_DIRECTORY: &str = "./spool/costql";

/// What bounds one part.
#[derive(Debug, Clone)]
pub struct Limits {
    pub bytes: u64,
    /// The longest time without a byte of the body.
    pub silence: Duration,
    /// From the beginning of the request to the body's last byte.
    pub arrival: Duration,
    /// From the body's last byte to the answer. A sender waits 120 s.
    pub storing: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            bytes: COST_PART_MAX_BYTES,
            silence: Duration::from_secs(60),
            arrival: Duration::from_secs(60 * 60),
            storing: Duration::from_secs(110),
        }
    }
}

/// What all parts of one PulsusDB share.
#[derive(Debug)]
pub struct Intake {
    pub places: Arc<Places>,
    readers: Arc<Semaphore>,
    directory: PathBuf,
    limits: Limits,
}

/// Where a part goes.
pub struct Destination {
    pub client: Arc<ChClient>,
    pub tables: CatalogueTables,
    /// The line table under which a cluster's every shard is reached.
    pub line_table: String,
}

impl Destination {
    /// `dist_suffix` is given on a cluster.
    pub fn new(
        client: ChClient,
        tables: CatalogueTables,
        dist_suffix: Option<&str>,
    ) -> Destination {
        Destination {
            client: Arc::new(client),
            tables,
            line_table: format!("{LINE_TABLE}{}", dist_suffix.unwrap_or_default()),
        }
    }
}

/// A part that may come.
pub struct ArrivingPart {
    pub tenant: String,
    pub id: ImportId,
    pub source_id: String,
    pub delivery: Delivery,
    pub part: u64,
    pub rows: PartRows,
    /// The SHA-256 its sender gives.
    pub sha256: String,
    /// The batch its lines are stored under: this try's own.
    pub batch_id: Uuid,
    /// When its request began.
    pub began: Instant,
}

impl Intake {
    pub fn new(config: &Config) -> Intake {
        Intake::within(
            Places::new(
                config.writer.cost_tenant_parts,
                config.writer.cost_spool_bytes.0,
            ),
            PathBuf::from(SPOOL_DIRECTORY),
            Limits::default(),
        )
    }

    /// With limits and a folder of its own.
    pub fn within(places: Arc<Places>, directory: PathBuf, limits: Limits) -> Intake {
        Intake {
            places,
            readers: Arc::new(Semaphore::new(COST_READERS as usize)),
            directory,
            limits,
        }
    }

    /// Takes a part in. `Ok`: it is held, now or already.
    pub async fn receive(
        &self,
        to: &Destination,
        sent: ArrivingPart,
        body: Body,
    ) -> Result<(), CostError> {
        Err(CostError::NotReady)
    }
}
