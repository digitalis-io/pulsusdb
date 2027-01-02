//! One part, from its first byte to the row that says it is held.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{Body, HttpBody};
use pulsus_catalogue::claim::{self, CatalogueTables, ClaimError, Standing};
use pulsus_clickhouse::ChClient;
use pulsus_config::{Config, DELIVERY_READERS};
use pulsus_delivery::answer::{ReceivePart, receive_part, stored_manifest};
use pulsus_delivery::catalogue::{Attempt, NO_BATCH, PartRow, Uuid, part_standing, uuid_text};
use pulsus_delivery::create::{Delivery, ImportId, PartRows};
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::kind::{DataKind, ExpectedPart};
use pulsus_delivery::log::Event;
use pulsus_delivery::part::{LinesTable, PartRead};
use pulsus_delivery::sources::newest_manifest;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::places::Places;
use super::spool::{Arrival, NOT_STORED, Spooled, in_time, spool};
use super::store::store_lines;

/// Where parts lie while they are read, below the working directory.
const SPOOL_DIRECTORY: &str = "./spool/delivery";

/// What bounds one part.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Beside the most that the part's kind takes.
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
            bytes: u64::MAX,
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
    pub lines: LinesTable,
}

impl Destination {
    /// `dist_suffix` is given on a cluster.
    pub fn new<Kind: DataKind>(
        client: ChClient,
        tables: CatalogueTables,
        dist_suffix: Option<&str>,
    ) -> Destination {
        Destination {
            client: Arc::new(client),
            tables,
            lines: LinesTable::of::<Kind>(dist_suffix),
        }
    }
}

/// A part that may come.
pub struct ArrivingPart<Kind: DataKind> {
    pub tenant: String,
    pub id: ImportId,
    /// The import it is for, as it stood when its request began.
    pub attempt: Attempt<Kind>,
    pub delivery: Delivery<Kind>,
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
                config.writer.delivery_tenant_parts,
                config.writer.delivery_spool_bytes.0,
            ),
            PathBuf::from(SPOOL_DIRECTORY),
            Limits::default(),
        )
    }

    /// With limits and a folder of its own.
    pub fn within(places: Arc<Places>, directory: PathBuf, limits: Limits) -> Intake {
        Intake {
            places,
            readers: Arc::new(Semaphore::new(DELIVERY_READERS as usize)),
            directory,
            limits,
        }
    }

    /// Takes a part in. `Ok`: it is held, now or already.
    pub async fn receive<Kind: DataKind>(
        &self,
        to: &Destination,
        sent: ArrivingPart<Kind>,
        body: Body,
    ) -> Result<(), DeliveryError> {
        let spooled = self.arrive(&sent, body).await?;
        let stored_by = (spooled.answer_by, NOT_STORED);
        in_time(stored_by, self.store(to, sent, spooled)).await?
    }

    async fn arrive<Kind: DataKind>(
        &self,
        sent: &ArrivingPart<Kind>,
        body: Body,
    ) -> Result<Spooled, DeliveryError> {
        let most_bytes = self.limits.bytes.min(Kind::MOST_PART_BYTES);
        let bytes = body.size_hint().exact().unwrap_or(most_bytes);
        if bytes > most_bytes {
            return Err(DeliveryError::PartTooLarge(most_bytes));
        }
        let taken = self.places.take(&sent.tenant, bytes)?;
        let name = format!("{:032x}", claim::new_claim_id()?);
        let arrival = Arrival {
            most_bytes,
            silence: self.limits.silence,
            whole_by: sent.began + self.limits.arrival,
            storing: self.limits.storing,
        };
        spool::<Kind>(&self.directory, &name, body, taken, &arrival).await
    }

    async fn store<Kind: DataKind>(
        &self,
        to: &Destination,
        sent: ArrivingPart<Kind>,
        spooled: Spooled,
    ) -> Result<(), DeliveryError> {
        let stands =
            |held: Option<&str>| receive_part(sent.part, &sent.sha256, &spooled.sha256, held);
        // A body that is not as it was sent is no part, held or not.
        stands(None)?;
        let Destination { client, tables, .. } = to;
        let ArrivingPart { tenant, id, .. } = &sent;
        let held = part_standing(client, tables, tenant, id, &sent.attempt, sent.part).await?;
        if stands(held.as_deref())? == ReceivePart::Held {
            return Ok(());
        }
        let manifest = manifest_of(to, &sent).await?;
        let part = ExpectedPart {
            tenant: sent.tenant.clone(),
            source_id: sent.attempt.import.source_id.clone(),
            batch_id: sent.batch_id,
            registered: sent.attempt.import.registered.clone(),
            first_row: sent.rows.first,
            row_count: sent.rows.count,
            stores_lines: sent.delivery.validates.is_none(),
        };
        let Spooled {
            kept,
            sha256,
            bytes,
            ..
        } = spooled;
        let Ok(turn) = Arc::clone(&self.readers).acquire_owned().await else {
            return Err(DeliveryError::NotReady);
        };
        let began = Instant::now();
        // The tenant has its place until the part's row stands.
        let (read, _place) =
            store_lines::<Kind>(to, part, &sent.delivery, manifest, kept, turn).await?;
        let row = part_row(&sent, sha256, bytes, read)?;
        Kind::log(Event::PartArrived {
            import: &sent.id,
            part: sent.part,
            batch: &uuid_text(row.batch_id),
            lines: row.row_count,
            bytes,
            took_ms: began.elapsed().as_millis() as u64,
            faults: row.faults_total,
        });
        let (Standing::Ours(row) | Standing::Theirs(row)) =
            claim::claim(&to.client, &to.tables, row).await?;
        receive_part(sent.part, &sent.sha256, &sent.sha256, Some(&row.sha256)).map(drop)
    }
}

/// The manifest the part's lines are read by: a validation brings its own.
async fn manifest_of<Kind: DataKind>(
    to: &Destination,
    sent: &ArrivingPart<Kind>,
) -> Result<Kind::Manifest, DeliveryError> {
    if let Some(inline) = &sent.delivery.validates {
        return Ok(inline.manifest.clone());
    }
    let version = sent.delivery.mapping_version;
    let newest = newest_manifest(
        &to.client,
        &to.tables,
        &sent.tenant,
        &sent.attempt.import.source_id,
        version,
    )
    .await?;
    match newest.named_manifest() {
        Some(content) => Ok(stored_manifest::<Kind>(content)?),
        // It was there at the import's create, and a manifest stands for good.
        None => Err(ClaimError::NotOnEveryServer.into()),
    }
}

fn part_row<Kind: DataKind>(
    sent: &ArrivingPart<Kind>,
    sha256: String,
    bytes: u64,
    read: PartRead<Kind::Summary>,
) -> Result<PartRow<Kind>, DeliveryError> {
    Ok(PartRow {
        tenant_id: sent.tenant.clone(),
        identity: sent.id.identity.clone(),
        attempt: sent.id.attempt,
        part: sent.part,
        sha256,
        bytes,
        row_count: read.row_count,
        batch_id: match read.faults.is_empty() {
            true => sent.batch_id,
            false => NO_BATCH,
        },
        summary: read.summary,
        faults: read.faults.rows(),
        faults_total: read.faults.total,
        held_at: now_ms(),
        claim_id: claim::new_claim_id()?,
    })
}

/// Since 1970.
pub(super) fn now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// The same in milliseconds.
pub(super) fn now_ms() -> i64 {
    now().as_millis() as i64
}

#[cfg(test)]
mod tests {
    use axum::body::Bytes;
    use pulsus_costql::bill;
    use pulsus_costql::kind::CostQl;
    use pulsus_delivery::catalogue::Import;

    use super::*;

    const BUSY: Duration = Duration::from_millis(1500);

    fn part_of(tenant: &str) -> ArrivingPart<CostQl> {
        let delivery = serde_json::json!({
            "delivery_id": "slow",
            "dataset": "CostAndUsage",
            "scope": ["A"],
            "correction_style": "replacement",
            "sequence": [1],
            "mapping_version": 1,
            "focus_version": "1.5",
            "format": "parquet",
            "rows_per_part": 1,
            "part_count": 1,
            "row_count": 1,
            "content_hash": "0".repeat(64),
            "control_totals": {},
        });
        let delivery = bill::delivery(delivery.to_string().as_bytes()).expect("a delivery");
        let id = format!("{}-1", delivery.identity(tenant, "gcp-main"));
        ArrivingPart {
            tenant: tenant.to_owned(),
            id: ImportId::parse(&id).expect("an import's ID"),
            attempt: Attempt {
                identity: delivery.identity(tenant, "gcp-main"),
                attempt: 1,
                import: Import {
                    source_id: "gcp-main".to_owned(),
                    content_hash: delivery.content_hash.clone(),
                    content: String::new(),
                    quarantine_reason: String::new(),
                    registered: vec!["A".to_owned()],
                    created_at: 0,
                },
                steps: Vec::new(),
                publications: None,
            },
            rows: delivery.rows_of(1).expect("the part"),
            delivery,
            part: 1,
            sha256: "0".repeat(64),
            batch_id: (1, 2),
            began: Instant::now(),
        }
    }

    /// Three parts of one tenant whose writes outlast their deadline are
    /// still under way, however often it sends them again: a fourth would
    /// take the disk space that is left for another tenant.
    #[test]
    fn a_slow_write_keeps_its_tenants_place() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let limits = Limits {
                bytes: 2,
                arrival: Duration::from_millis(300),
                ..Limits::default()
            };
            // Room for four parts.
            let intake = Intake::within(Places::new(3, 8), std::env::temp_dir(), limits);
            // When the chunks of all three have come, the one thread for the
            // disk is taken before any of them is written.
            let all_came = Arc::new(tokio::sync::Barrier::new(3));
            let body = || {
                let all_came = Arc::clone(&all_came);
                Body::from_stream(futures::stream::once(async move {
                    if all_came.wait().await.is_leader() {
                        tokio::task::spawn_blocking(|| std::thread::sleep(BUSY));
                    }
                    Ok::<_, std::io::Error>(Bytes::from_static(b"a"))
                }))
            };
            let refusal = async || {
                let arrived = intake.arrive(&part_of("t1"), body()).await;
                arrived.err().map(|refused| refused.text())
            };
            let began = Instant::now();
            let three = tokio::join!(refusal(), refusal(), refusal());
            let late = "SOURCE_UNAVAILABLE: the part did not arrive in time; send it again";
            let late = || Some(late.to_owned());
            assert_eq!(three, (late(), late(), late()));
            for _ in 0..3 {
                assert_eq!(
                    refusal().await.as_deref(),
                    Some("SOURCE_UNAVAILABLE: 3 parts of this tenant are under way; send it again")
                );
            }
            let of_t2 = intake.places.take("t2", 2).expect("room for t2");
            assert!(began.elapsed() < BUSY, "the writes are still out");

            while intake.places.parts_of("t1") > 0 {
                assert!(began.elapsed() < 2 * BUSY, "a place is not given back");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            drop(of_t2);
            assert!(intake.places.take("t1", 8).is_ok(), "all room is free");
        });
    }
}
