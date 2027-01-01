//! A part's body, as it arrives, into a file without a name.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek};
use std::path::Path;
use std::time::Duration;

use axum::body::{Body, Bytes};
use futures::StreamExt;
use pulsus_costql::errors::CostError;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

use super::places::Place;

/// A part that has arrived whole.
pub(super) struct Spooled {
    /// At its beginning. Closed before the place is given back.
    pub(super) file: File,
    pub(super) place: Place,
    /// The body's SHA-256, in hex digits.
    pub(super) sha256: String,
    pub(super) bytes: u64,
}

/// How long a body may take, and how long it may be.
pub(super) struct Arrival {
    pub(super) most_bytes: u64,
    /// The longest time without a byte.
    pub(super) silence: Duration,
    pub(super) whole_by: Instant,
}

/// Writes `body` to a file in `directory`, hashing it on the way.
pub(super) async fn spool(
    directory: &Path,
    name: &str,
    body: Body,
    place: Place,
    arrival: &Arrival,
) -> Result<Spooled, CostError> {
    let opened = tokio::fs::create_dir_all(directory)
        .await
        .and_then(|()| unnamed_file(&directory.join(name)));
    let mut file = tokio::fs::File::from_std(opened.map_err(not_written)?);
    let mut chunks = body.into_data_stream();
    let mut digest = Sha256::new();
    let mut bytes: u64 = 0;
    while let Some(chunk) = next_chunk(&mut chunks, arrival).await? {
        bytes += chunk.len() as u64;
        if bytes > arrival.most_bytes {
            return Err(CostError::PartTooLarge(arrival.most_bytes));
        }
        digest.update(&chunk);
        file.write_all(&chunk).await.map_err(not_written)?;
    }
    file.flush().await.map_err(not_written)?;
    let mut file = file.into_std().await;
    file.rewind().map_err(not_written)?;
    Ok(Spooled {
        file,
        place,
        sha256: format!("{:x}", digest.finalize()),
        bytes,
    })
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
) -> Result<Option<Bytes>, CostError> {
    let until = arrival.whole_by.min(Instant::now() + arrival.silence);
    match tokio::time::timeout_at(until, chunks.next()).await {
        Ok(None) => Ok(None),
        Ok(Some(Ok(chunk))) => Ok(Some(chunk)),
        // The sender has gone; nobody hears this.
        Ok(Some(Err(_))) => Err(CostError::NotNow(
            "the part did not arrive whole".to_owned(),
        )),
        Err(_) => Err(CostError::NotNow(
            "the part did not arrive in time".to_owned(),
        )),
    }
}

fn not_written(failure: io::Error) -> CostError {
    tracing::warn!(%failure, "a part of a bill could not be written to disk");
    CostError::NotNow("cannot write the part to disk".to_owned())
}
