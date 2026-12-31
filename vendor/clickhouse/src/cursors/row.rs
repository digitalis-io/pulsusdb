#[cfg(feature = "futures03")]
use crate::RowOwned;
use crate::row_metadata::RowMetadata;
use crate::{
    RowRead,
    bytes_ext::BytesExt,
    cursors::RawCursor,
    error::{Error, Result},
    query_summary::QuerySummary,
    response::Response,
    rowbinary,
};
use bytes::{Buf, Bytes};
use clickhouse_types::error::TypesError;
use clickhouse_types::parse_rbwnat_columns_header;
use polonius_the_crab::prelude::*;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::time::{Instant, Sleep};

/// The bytes of rows not yet given, and when to decode them (PulsusDB patch
/// §10, `PATCHES.md`).
#[derive(Default)]
pub(crate) struct RowBuffer {
    bytes: BytesExt,
    /// How many buffered bytes the last decode found too few for a row; 0
    /// when none did.
    tried: usize,
    /// How long that decode took.
    took: Duration,
    /// Runs from the first time the source is idle while bytes not yet tried
    /// are buffered, until they are tried.
    pause: Option<Pin<Box<Sleep>>>,
    /// An error of the source, held until the rows before it are given.
    failed: Option<Error>,
}

impl RowBuffer {
    /// The next row of the blocks that `source` gives.
    #[inline(always)]
    pub(crate) fn poll_row<T: RowRead>(
        &mut self,
        cx: &mut Context<'_>,
        metadata: Option<&RowMetadata>,
        mut source: impl FnMut(&mut Context<'_>) -> Poll<Result<Option<Bytes>>>,
    ) -> Poll<Result<Option<T::Value<'_>>>> {
        let mut bytes = &mut self.bytes;
        // Whether the source has no block to give now.
        let mut idle = false;

        loop {
            polonius!(|bytes| -> Poll<Result<Option<T::Value<'polonius>>>> {
                let buffered = bytes.remaining();
                if buffered > self.tried && (idle || buffered >= self.tried.saturating_mul(2)) {
                    let mut slice = bytes.slice();
                    // Only a row being decoded again has a wait to end, and
                    // only its decode is timed.
                    let began = (self.tried > 0).then(|| {
                        self.pause = None;
                        Instant::now()
                    });
                    let result = rowbinary::deserialize_row::<T::Value<'_>>(
                        &mut slice,
                        metadata,
                    );

                    match result {
                        Ok(value) => {
                            self.tried = 0;
                            self.took = Duration::ZERO;
                            bytes.set_remaining(slice.len());
                            polonius_return!(Poll::Ready(Ok(Some(value))))
                        }
                        Err(Error::NotEnoughData) => {
                            self.tried = buffered;
                            self.took = began.map_or(Duration::ZERO, |began| began.elapsed());
                        }
                        Err(err) => {
                            tracing::debug!(error=?err, "error deserializing row");
                            polonius_return!(Poll::Ready(Err(err)))
                        }
                    }
                }
            });

            if let Some(error) = self.failed.take() {
                tracing::debug!(?error, "error from raw cursor");
                return Poll::Ready(Err(error));
            }

            match source(cx) {
                Poll::Ready(Ok(Some(chunk))) => {
                    bytes.extend(chunk);
                    idle = false;
                }
                Poll::Ready(Err(error)) => {
                    self.failed = Some(error);
                    idle = true;
                }
                // Bytes not yet tried may hold a row: try them before waiting
                // or ending. While the source is only late, wait first as long
                // as the last try took, so that a row which comes over many
                // blocks is not decoded again after each of them. A block
                // that comes meanwhile does not begin the wait again.
                other if !idle && bytes.remaining() > self.tried => {
                    if other.is_pending() && self.took > Duration::from_millis(1) {
                        let took = self.took;
                        let pause = self
                            .pause
                            .get_or_insert_with(|| Box::pin(tokio::time::sleep(took)));
                        ready!(pause.as_mut().poll(cx));
                    }
                    idle = true;
                }
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(None)) => {
                    return if bytes.remaining() > 0 {
                        // If some data is left, we have an incomplete row in the buffer.
                        // This is usually a schema mismatch on the client side.
                        tracing::warn!(
                            bytes_remaining = bytes.remaining(),
                            "incomplete read from cursor"
                        );
                        Poll::Ready(Err(Error::NotEnoughData))
                    } else {
                        Poll::Ready(Ok(None))
                    };
                }
            }
        }
    }
}

/// A cursor that emits rows deserialized as structures from RowBinary.
#[must_use]
pub struct RowCursor<T> {
    raw: RawCursor,
    rows: RowBuffer,
    validation: bool,
    /// [`None`] until the first call to [`RowCursor::next()`],
    /// as [`RowCursor::new`] is not `async`, so it loads lazily.
    row_metadata: Option<RowMetadata>,
    span: tracing::Span,
    returned_rows: u64,
    _marker: PhantomData<fn() -> T>,
}

impl<T> RowCursor<T> {
    pub(crate) fn new(response: Response, validation: bool, span: tracing::Span) -> Self {
        Self {
            _marker: PhantomData,
            raw: RawCursor::new(response),
            rows: RowBuffer::default(),
            row_metadata: None,
            validation,
            span,
            returned_rows: 0,
        }
    }

    #[cold]
    #[inline(never)]
    fn poll_read_columns(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>
    where
        T: RowRead,
    {
        let _span = self.span.enter();

        loop {
            if self.rows.bytes.remaining() > 0 {
                let mut slice = self.rows.bytes.slice();

                // Can't pass `&mut self.rows.bytes` because the parsing may partially consume the buffer
                match parse_rbwnat_columns_header(&mut slice) {
                    Ok(columns) if !columns.is_empty() => {
                        self.rows.bytes.set_remaining(slice.len());
                        let row_metadata = RowMetadata::new_for_cursor::<T>(columns)?;
                        self.row_metadata = Some(row_metadata);
                        return Poll::Ready(Ok(()));
                    }
                    Ok(_) => {
                        // This does not panic, as it could be a network issue
                        // or a malformed response from the server or LB,
                        // and a simple retry might help in certain cases.
                        return Poll::Ready(Err(Error::BadResponse(
                            "Expected at least one column in the header".to_string(),
                        )));
                    }
                    Err(TypesError::NotEnoughData(_)) => {}
                    Err(err) => {
                        return Poll::Ready(Err(Error::InvalidColumnsHeader(err.into())));
                    }
                }
            }
            match ready!(self.raw.poll_next(cx))? {
                Some(chunk) => self.rows.bytes.extend(chunk),
                None if self.row_metadata.is_none() => {
                    // Similar to the other BadResponse branch above
                    return Poll::Ready(Err(Error::BadResponse(
                        "Could not read columns header".to_string(),
                    )));
                }
                // if the result set is empty, there is only the columns header
                None => return Poll::Ready(Ok(())),
            }
        }
    }

    /// Emits the next row.
    ///
    /// The result is unspecified if it's called after `Err` is returned.
    ///
    /// # Cancel safety
    ///
    /// This method is cancellation safe.
    pub async fn next(&mut self) -> Result<Option<T::Value<'_>>>
    where
        T: RowRead,
    {
        Next::new(self).await
    }

    #[inline]
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<T::Value<'_>>>>
    where
        T: RowRead,
    {
        if self.validation && self.row_metadata.is_none() {
            ready!(self.poll_read_columns(cx))?;
            debug_assert!(self.row_metadata.is_some());
        }

        let _span = self.span.enter();

        let row = ready!(
            self.rows
                .poll_row::<T>(cx, self.row_metadata.as_ref(), |cx| self.raw.poll_next(cx))
        )?;
        self.returned_rows += u64::from(row.is_some());
        Poll::Ready(Ok(row))
    }

    /// Returns the total size in bytes received from the CH server since
    /// the cursor was created.
    ///
    /// This method counts only size without HTTP headers for now.
    /// It can be changed in the future without notice.
    #[inline]
    pub fn received_bytes(&self) -> u64 {
        self.raw.received_bytes()
    }

    /// Returns the total size in bytes decompressed since the cursor was created.
    #[inline]
    pub fn decoded_bytes(&self) -> u64 {
        self.raw.decoded_bytes()
    }

    /// Returns the total number of rows that have been decoded so far.
    #[inline]
    pub fn returned_rows(&self) -> u64 {
        self.returned_rows
    }

    /// Returns the parsed `X-ClickHouse-Summary` response header, if
    /// present. Available once the response headers have been received.
    ///
    /// Note: the summary values may be incomplete unless the query was
    /// executed with `wait_end_of_query=1`.
    #[inline]
    pub fn summary(&self) -> Option<&QuerySummary> {
        self.raw.summary()
    }
}

impl<T> Drop for RowCursor<T> {
    fn drop(&mut self) {
        let _span = self.span.enter();

        tracing::record_all!(
            self.span,
            db.response.returned_rows = self.returned_rows,
            clickhouse.response.received_bytes = self.received_bytes(),
            clickhouse.response.decoded_bytes = self.decoded_bytes(),
        );

        tracing::debug!("finished typed query");
    }
}

#[cfg(feature = "futures03")]
impl<T> futures_util::stream::Stream for RowCursor<T>
where
    T: RowOwned + RowRead,
{
    type Item = Result<T>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        Self::poll_next(self.get_mut(), cx).map(Result::transpose)
    }
}

struct Next<'a, T> {
    cursor: Option<&'a mut RowCursor<T>>,
}

impl<'a, T> Next<'a, T> {
    fn new(cursor: &'a mut RowCursor<T>) -> Self {
        Self {
            cursor: Some(cursor),
        }
    }
}

impl<'a, T> std::future::Future for Next<'a, T>
where
    T: RowRead,
{
    type Output = Result<Option<T::Value<'a>>>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Temporarily take the cursor out in order for `cursor.poll_next` to return a value with
        // the correct lifetime `'a` rather than the unnamed lifetime of `&mut self`.
        let mut cursor = self.cursor.take().expect("Future polled after completion");

        polonius!(|cursor| -> Poll<Result<Option<T::Value<'polonius>>>> {
            match cursor.poll_next(cx) {
                Poll::Ready(value) => polonius_return!(Poll::Ready(value)),
                Poll::Pending => {}
            }
        });

        self.cursor = Some(cursor);
        Poll::Pending
    }
}
