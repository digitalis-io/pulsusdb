//! A part's body, as it arrives, into a file without a name.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, Write};
use std::path::Path;
use std::time::Duration;

use axum::body::{Body, Bytes};
use futures::StreamExt;
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::kind::DataKind;
use pulsus_delivery::log::Event;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::places::{Place, Room};

/// A part that has arrived whole.
pub(super) struct Spooled {
    /// At its beginning.
    pub(super) kept: Kept,
    /// The body's SHA-256, in hex digits.
    pub(super) sha256: String,
    pub(super) bytes: u64,
    /// When its sender has to have its answer.
    pub(super) answer_by: Instant,
}

/// An open file, its room on the disk and its tenant's place. They go
/// together into all work on the file, so that whoever stops waiting for it
/// frees neither before it has ended. The fields are dropped in this order:
/// the file is closed first.
pub(super) struct Kept {
    pub(super) file: File,
    pub(super) room: Room,
    pub(super) place: Place,
}

/// How long a body may take, and how long it may be.
pub(super) struct Arrival {
    pub(super) most_bytes: u64,
    /// The longest time without a byte.
    pub(super) silence: Duration,
    pub(super) whole_by: Instant,
    /// From the body's last byte to the answer.
    pub(super) storing: Duration,
}

/// When a step has to be done, and what its sender is told if it is not.
type Deadline = (Instant, &'static str);

/// What a sender is told when its time to answer is over.
pub(super) const NOT_STORED: &str = "the part was not stored in time";
const NOT_ARRIVED: &str = "the part did not arrive in time";

/// Writes `body` to a file in `directory`, hashing it on the way. What the
/// disk takes counts as the sender's time does.
pub(super) async fn spool<Kind: DataKind>(
    directory: &Path,
    name: &str,
    body: Body,
    (place, room): (Place, Room),
    arrival: &Arrival,
) -> Result<Spooled, DeliveryError> {
    let whole_by: Deadline = (arrival.whole_by, NOT_ARRIVED);
    let directory = directory.to_owned();
    let path = directory.join(name);
    let mut kept = on_disk::<Kind, _>(whole_by, move || {
        std::fs::create_dir_all(directory)?;
        let file = unnamed_file(&path)?;
        Ok(Kept { file, room, place })
    })
    .await?;
    let mut chunks = body.into_data_stream();
    let mut digest = Sha256::new();
    let mut bytes: u64 = 0;
    let mut answer_by = Instant::now() + arrival.storing;
    while let Some(chunk) = next_chunk(&mut chunks, arrival).await? {
        answer_by = Instant::now() + arrival.storing;
        bytes += chunk.len() as u64;
        if bytes > arrival.most_bytes {
            return Err(DeliveryError::PartTooLarge(arrival.most_bytes));
        }
        digest.update(&chunk);
        // This may be the last chunk: nobody knows yet.
        kept = on_disk::<Kind, _>(whole_by.min((answer_by, NOT_STORED)), move || {
            kept.file.write_all(&chunk)?;
            Ok(kept)
        })
        .await?;
    }
    let kept = on_disk::<Kind, _>((answer_by, NOT_STORED), move || {
        kept.file.rewind()?;
        Ok(kept)
    })
    .await?;
    Ok(Spooled {
        kept,
        sha256: format!("{:x}", digest.finalize()),
        bytes,
        answer_by,
    })
}

/// What `step` answers, unless its deadline passes first: then it goes on,
/// and what it was given is there until it has ended.
async fn on_disk<Kind: DataKind, Done: Send + 'static>(
    deadline: Deadline,
    step: impl FnOnce() -> io::Result<Done> + Send + 'static,
) -> Result<Done, DeliveryError> {
    let done = in_time(deadline, tokio::task::spawn_blocking(step)).await?;
    done.unwrap_or_else(|ended| Err(ended.into()))
        .map_err(not_written::<Kind>)
}

/// What `step` answers, unless its deadline passes first.
pub(super) async fn in_time<Step: Future>(
    (until, late): Deadline,
    step: Step,
) -> Result<Step::Output, DeliveryError> {
    let done = tokio::time::timeout_at(until, step).await;
    done.map_err(|_| DeliveryError::NotNow(late.to_owned()))
}

/// A new file whose name is gone as soon as it is open: whatever ends this
/// process, nothing is left behind.
fn unnamed_file(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    std::fs::remove_file(path)?;
    Ok(file)
}

async fn next_chunk(
    chunks: &mut axum::body::BodyDataStream,
    arrival: &Arrival,
) -> Result<Option<Bytes>, DeliveryError> {
    let until = arrival.whole_by.min(Instant::now() + arrival.silence);
    let chunk = in_time((until, NOT_ARRIVED), chunks.next()).await?;
    // The sender has gone; nobody hears this.
    chunk
        .transpose()
        .map_err(|_| DeliveryError::NotNow("the part did not arrive whole".to_owned()))
}

fn not_written<Kind: DataKind>(failure: io::Error) -> DeliveryError {
    Kind::log(Event::PartNotWritten(&failure));
    DeliveryError::NotNow("cannot write the part to disk".to_owned())
}

#[cfg(test)]
mod tests {
    use pulsus_costql::kind::CostQl;

    use super::super::places::Places;
    use super::*;

    const BUSY: Duration = Duration::from_millis(1500);

    /// Spools a body of three chunks. From the `slow`th on, or from its end,
    /// no thread is free for the disk for the time [`BUSY`], as if it took
    /// that long.
    /// Answers also how long it took, and what was then left to answer. The
    /// disk space of a part that was refused is free when its file is closed.
    fn spooled(slow: usize, whole: Duration, storing: Duration) -> (String, Duration, Duration) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let chunks = futures::stream::iter(0..=3).filter_map(move |i| {
                if i == slow {
                    tokio::task::spawn_blocking(|| std::thread::sleep(BUSY));
                }
                let chunk = Ok::<_, io::Error>(Bytes::from_static(b"chunk"));
                std::future::ready((i < 3).then_some(chunk))
            });
            let began = Instant::now();
            let arrival = Arrival {
                most_bytes: 100,
                silence: Duration::from_secs(60),
                whole_by: began + whole,
                storing,
            };
            let places = Places::new(1, 100);
            let taken = places.take("t1", 15).expect("a place");
            let name = format!("pulsus-spool-{}-{slow}-{storing:?}", std::process::id());
            let body = Body::from_stream(chunks);
            let spooled =
                spool::<CostQl>(&std::env::temp_dir(), &name, body, taken, &arrival).await;
            let took = began.elapsed();
            match spooled {
                Ok(spooled) => {
                    let left = spooled.answer_by - Instant::now();
                    (format!("{} bytes", spooled.bytes), took, left)
                }
                Err(refused) => {
                    let all_space = || places.take("t2", 100);
                    assert!(all_space().is_err(), "the file is still open");
                    while all_space().is_err() {
                        assert!(began.elapsed() < 2 * BUSY, "the space is not given back");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    (refused.text(), took, Duration::ZERO)
                }
            }
        })
    }

    /// Rows 10 and 13: a slow disk counts as a slow sender does.
    #[test]
    fn a_slow_disk_takes_of_the_time() {
        const LONG: Duration = Duration::from_secs(60);
        const SHORT: Duration = Duration::from_millis(300);
        for (slow, whole, storing, late) in [
            (0, SHORT, LONG, "the part did not arrive in time"),
            (2, LONG, SHORT, "the part was not stored in time"),
            (3, LONG, SHORT, "the part was not stored in time"),
        ] {
            let (refused, took, _) = spooled(slow, whole, storing);
            assert_eq!(
                refused,
                format!("SOURCE_UNAVAILABLE: {late}; send it again")
            );
            assert!((SHORT..BUSY).contains(&took), "{took:?}");
        }

        // What the last write took is no longer there for the answer.
        let (whole, took, left) = spooled(2, LONG, LONG);
        assert_eq!(whole, "15 bytes");
        assert!(took >= BUSY, "{took:?}");
        assert!(left <= LONG - BUSY, "{left:?}");
    }
}
