//! The inserts of a part's lines, beside the thread that reads them.
//!
//! ```text
//! a thread of its own          a task of its own          the request
//! read_part ── one piece ───►  insert lines, then
//!              at a time       one row of digests  ─────►  the part's row
//! ```
//!
//! The task outlives a request that ends: an insert that was begun is
//! finished, no other is begun, and then the thread ends too. Until then the
//! part's place and its reader are taken. A request that goes on gets the
//! place back, and has it until the part's row stands.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use axum::body::Bytes;
use futures::Stream;
use pulsus_catalogue::claim::ClaimError;
use pulsus_clickhouse::{BrokenOff, ChClient, ChError, QuerySettings};
use pulsus_delivery::catalogue::{DigestRow, Uuid};
use pulsus_delivery::create::Delivery;
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::kind::{DataKind, ExpectedPart};
use pulsus_delivery::part::{LineSink, LinesTable, PartRead, SinkError};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};

use super::places::Place;
use super::receive::{Destination, now};
use super::spool::Kept;

/// What the thread hands to the task.
enum Piece {
    Lines(Bytes),
    InsertEnds(Digests),
    BreakOff,
}

/// Of the lines of one insert.
struct Digests {
    first_row: u64,
    digests: Vec<u8>,
}

/// Reads the part and stores its lines and their digests. Its turn is given
/// back when the last insert has ended and the thread has closed the file,
/// and the room on the disk as soon as the file is closed.
pub(super) async fn store_lines<Kind: DataKind>(
    to: &Destination,
    part: ExpectedPart,
    delivery: &Delivery<Kind>,
    manifest: Kind::Manifest,
    kept: Kept,
    turn: OwnedSemaphorePermit,
) -> Result<(PartRead<Kind::Summary>, Place), DeliveryError> {
    let (answer, answered) = oneshot::channel();
    let inserts = Inserts {
        client: Arc::clone(&to.client),
        lines: to.lines.clone(),
        digests: to.tables.table(DigestRow::TABLE),
        tenant: part.tenant.clone(),
        batch_id: part.batch_id,
        settings: insert_settings(to.tables.settings()),
    };
    let plan = Kind::plan(part, delivery, manifest);
    tokio::spawn(async move {
        let _turn = turn;
        inserts.run::<Kind>(plan, kept, answer).await;
    });
    match answered.await {
        Ok(read) => read,
        // The task has panicked.
        Err(_) => Err(DeliveryError::NotNow(
            "the part could not be read".to_owned(),
        )),
    }
}

/// A batch is never inserted twice. The answer comes when every line is on
/// the shard its key names, and a server's profile changes nothing of that.
fn insert_settings(every_statement: QuerySettings) -> QuerySettings {
    every_statement
        .set("deduplicate_insert", "disable")
        .set("distributed_foreground_insert", 1)
        .set("insert_shard_id", 0)
        .set("skip_unavailable_shards", 0)
        .set("timeout_overflow_mode", "throw")
}

/// The next piece; `None` when the thread has no more, or the request has
/// ended.
async fn next_piece<Summary>(
    pieces: &mut mpsc::Receiver<Piece>,
    answer: &mut Answer<Summary>,
) -> Option<Piece> {
    tokio::select! {
        biased;
        () = answer.closed() => None,
        piece = pieces.recv() => piece,
    }
}

struct Inserts {
    client: Arc<ChClient>,
    lines: LinesTable,
    /// The table of their digests.
    digests: String,
    tenant: String,
    batch_id: Uuid,
    settings: QuerySettings,
}

type Answer<Summary> = oneshot::Sender<Result<(PartRead<Summary>, Place), DeliveryError>>;

impl Inserts {
    async fn run<Kind: DataKind>(
        self,
        plan: Kind::Plan,
        kept: Kept,
        mut answer: Answer<Kind::Summary>,
    ) {
        // The place is given back after the last insert, the room before.
        let Kept { file, room, place } = kept;
        let (sink, mut pieces) = mpsc::channel(1);
        let reader = tokio::task::spawn_blocking(move || {
            let read = Kind::read_part(file, &plan, &mut Pieces(sink));
            drop(room);
            read
        });
        let stored = self.store(&mut pieces, &mut answer).await;
        // The thread ends at the next piece it hands on.
        drop(pieces);
        let read = reader.await;
        let _ = answer.send(match (stored, read) {
            (Err(failure), _) => Err(ClaimError::from(failure).into()),
            (Ok(()), Ok(Ok(read))) => Ok((read, place)),
            (Ok(()), _) => Err(DeliveryError::NotNow(
                "the part could not be read".to_owned(),
            )),
        });
    }

    /// Until the thread has no more, or the request has ended.
    async fn store<Summary>(
        &self,
        pieces: &mut mpsc::Receiver<Piece>,
        answer: &mut Answer<Summary>,
    ) -> Result<(), ChError> {
        while let Some(piece) = next_piece(pieces, answer).await {
            let ended = match piece {
                Piece::Lines(first) => self.insert_lines(first, pieces).await?,
                Piece::InsertEnds(digests) => Some(digests),
                Piece::BreakOff => None,
            };
            if answer.is_closed() {
                return Ok(());
            }
            if let Some(Digests { first_row, digests }) = ended {
                let row = DigestRow {
                    tenant_id: self.tenant.clone(),
                    batch_id: self.batch_id,
                    first_row,
                    digests,
                    arrived_at: now().as_secs() as u32,
                };
                self.client
                    .insert_block_with(&self.digests, &[row], &self.settings)
                    .await?;
            }
        }
        Ok(())
    }

    /// One insert; the digests of its lines, unless it was broken off.
    async fn insert_lines(
        &self,
        first: Bytes,
        pieces: &mut mpsc::Receiver<Piece>,
    ) -> Result<Option<Digests>, ChError> {
        let mut insert = OpenInsert {
            first: Some(first),
            pieces,
            ended: None,
        };
        self.client
            .insert_row_binary(
                &self.lines.name,
                &self.lines.columns,
                &mut insert,
                &self.settings,
            )
            .await?;
        Ok(insert.ended)
    }
}

/// The pieces of one insert, as its body.
struct OpenInsert<'a> {
    first: Option<Bytes>,
    pieces: &'a mut mpsc::Receiver<Piece>,
    ended: Option<Digests>,
}

impl Stream for OpenInsert<'_> {
    type Item = Result<Bytes, BrokenOff>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(first) = self.first.take() {
            return Poll::Ready(Some(Ok(first)));
        }
        Poll::Ready(match ready!(self.pieces.poll_recv(cx)) {
            Some(Piece::Lines(bytes)) => Some(Ok(bytes)),
            Some(Piece::InsertEnds(digests)) => {
                self.ended = Some(digests);
                None
            }
            // Without an end, the thread has stopped: the insert is not whole.
            Some(Piece::BreakOff) | None => Some(Err(BrokenOff)),
        })
    }
}

/// The thread's end of the channel.
struct Pieces(mpsc::Sender<Piece>);

impl Pieces {
    fn hand_on(&self, piece: Piece) -> Result<(), SinkError> {
        self.0.blocking_send(piece).map_err(|_| SinkError)
    }
}

impl LineSink for Pieces {
    fn chunk(&mut self, bytes: Bytes) -> Result<(), SinkError> {
        self.hand_on(Piece::Lines(bytes))
    }

    fn insert_ends(&mut self, first_row: u64, digests: Vec<u8>) -> Result<(), SinkError> {
        self.hand_on(Piece::InsertEnds(Digests { first_row, digests }))
    }

    fn break_off(&mut self) -> Result<(), SinkError> {
        self.hand_on(Piece::BreakOff)
    }

    fn is_wanted(&self) -> Result<(), SinkError> {
        match self.0.is_closed() {
            true => Err(SinkError),
            false => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// A profile may say otherwise; then lines would lie on another shard
    /// than the one they are read from, or be lost without an error.
    #[test]
    fn a_profile_changes_no_insert() {
        let profile = QuerySettings::new()
            .set("insert_shard_id", 1)
            .set("skip_unavailable_shards", 1)
            .set("timeout_overflow_mode", "break");
        let settings = insert_settings(profile);
        let sent = [
            "insert_shard_id",
            "skip_unavailable_shards",
            "timeout_overflow_mode",
        ]
        .map(|name| settings.get(name));
        assert_eq!(sent, [Some("0"), Some("0"), Some("throw")]);
    }

    /// The thread may read for long without a piece, as after a fault.
    #[tokio::test]
    async fn a_request_that_ends_is_noticed_at_once() {
        let (_sink, mut pieces) = mpsc::channel(1);
        let (mut answer, answered): (Answer<()>, _) = oneshot::channel();
        drop(answered);
        let next = next_piece(&mut pieces, &mut answer);
        let next = tokio::time::timeout(Duration::from_secs(1), next).await;
        assert!(matches!(next, Ok(None)), "the task still waits");
    }
}
