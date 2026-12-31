use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::{SinkExt, Stream};
use hyper::body::{Body, Frame, SizeHint};
use std::ops::ControlFlow;
use std::{
    error::Error as StdError,
    mem,
    pin::Pin,
    task::{Context, Poll},
};
// === RequestBody ===

pub struct RequestBody(Inner);

/// PulsusDB patch §8 (`PATCHES.md`): exactly two variants, so `Inner`
/// stays at `Bytes`'s size: `Frames` is tagged by `Bytes`'s one spare value.
/// A third variant here, or an unboxed `PartsState`, grows every request.
enum Inner {
    Full(Bytes),
    Frames(Frames),
}

/// A body sent as a run of frames.
enum Frames {
    Chunked(mpsc::Receiver<Message>),
    /// PulsusDB patch §8: a multipart request's frames, each its own
    /// frame, in turn.
    Parts(Box<PartsState>),
}

/// The frames still to send, and their total length.
struct PartsState {
    parts: std::vec::IntoIter<Bytes>,
    remaining: u64,
}

enum Message {
    Chunk(Bytes),
    Abort,
}

impl RequestBody {
    pub(crate) fn full(content: String) -> Self {
        // PulsusDB patch §10: the connection's task frees what it has sent.
        Self(Inner::Full(pulsus_meter::lent(Bytes::from(content))))
    }

    /// PulsusDB patch §8: one frame per part, in order, none copied; the
    /// size hint is exact.
    pub(crate) fn parts(parts: Vec<Bytes>) -> Self {
        // PulsusDB patch §10, as in `full`.
        let parts: Vec<Bytes> = parts.into_iter().map(pulsus_meter::lent).collect();
        let remaining = parts.iter().map(|p| p.len() as u64).sum();
        Self(Inner::Frames(Frames::Parts(Box::new(PartsState {
            parts: parts.into_iter(),
            remaining,
        }))))
    }

    pub(crate) fn chunked() -> (ChunkSender, Self) {
        let (tx, rx) = mpsc::channel(0); // each sender gets a guaranteed slot
        let sender = ChunkSender(tx);
        (sender, Self(Inner::Frames(Frames::Chunked(rx))))
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut self.get_mut().0 {
            Inner::Full(bytes) if bytes.is_empty() => Poll::Ready(None),
            Inner::Full(bytes) => Poll::Ready(Some(Ok(Frame::data(mem::take(bytes))))),
            Inner::Frames(Frames::Chunked(rx)) => match Pin::new(rx).poll_next(cx) {
                Poll::Ready(Some(Message::Chunk(bytes))) => {
                    Poll::Ready(Some(Ok(Frame::data(bytes))))
                }
                Poll::Ready(Some(Message::Abort)) => Poll::Ready(Some(Err("aborted".into()))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
            Inner::Frames(Frames::Parts(state)) => match state.parts.next() {
                Some(bytes) => {
                    state.remaining -= bytes.len() as u64;
                    Poll::Ready(Some(Ok(Frame::data(bytes))))
                }
                None => Poll::Ready(None),
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.0 {
            Inner::Full(bytes) => bytes.is_empty(),
            Inner::Frames(Frames::Chunked(_)) => false, // default `Body::is_end_stream()`
            Inner::Frames(Frames::Parts(state)) => state.parts.len() == 0,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.0 {
            Inner::Full(bytes) => SizeHint::with_exact(bytes.len() as u64),
            Inner::Frames(Frames::Chunked(_)) => SizeHint::default(), // default `Body::size_hint()`
            Inner::Frames(Frames::Parts(state)) => SizeHint::with_exact(state.remaining),
        }
    }
}

// === ChunkSender ===

pub(crate) struct ChunkSender(mpsc::Sender<Message>);

impl ChunkSender {
    #[allow(dead_code)] // YAGNI?
    pub(crate) async fn send(&mut self, chunk: Bytes) -> bool {
        self.0.send(Message::Chunk(chunk)).await.is_ok()
    }

    #[inline(always)]
    pub(crate) fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        self.0.poll_ready(cx).map(|res| res.is_ok())
    }

    #[inline(always)]
    pub(crate) fn try_send(
        &mut self,
        chunk: Bytes,
    ) -> ControlFlow<Result<(), &'static str>, Bytes> {
        self.0.try_send(Message::Chunk(chunk)).map_or_else(
            |e| {
                if e.is_full() {
                    let Message::Chunk(bytes) = e.into_inner() else {
                        unreachable!()
                    };

                    ControlFlow::Continue(bytes)
                } else {
                    ControlFlow::Break(Err("channel closed"))
                }
            },
            |()| ControlFlow::Break(Ok(())),
        )
    }

    pub(crate) fn abort(&self) {
        // `clone()` allows to send even if the channel is full.
        let _ = self.0.clone().try_send(Message::Abort);
    }
}
