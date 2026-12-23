use std::{
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use axum::body::{Bytes, HttpBody};
use hyper::body::{Frame, SizeHint};
use reel_types::{ChunkSlice, Chunks, Reply, StoreError, Video};
use tracing::error;

/// Sends a range of a video. It reads a chunk only once the client has taken the last one.
///
/// If a chunk is damaged it fails, which cuts the connection. The client then knows that
/// the file is not complete.
pub(crate) struct Playback {
    chunks: Arc<dyn Chunks>,
    video: Arc<Video>,
    rest: Range<u64>,
    reading: Option<Reply<'static, Bytes>>,
}

impl Playback {
    pub(crate) fn new(chunks: Arc<dyn Chunks>, video: Arc<Video>, bytes: Range<u64>) -> Self {
        Self {
            chunks,
            video,
            rest: bytes,
            reading: None,
        }
    }

    fn next_slice(&self) -> Option<ChunkSlice> {
        self.video.original.slices(self.rest.clone()).ok()?.next()
    }
}

impl HttpBody for Playback {
    type Data = Bytes;
    type Error = StoreError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, StoreError>>> {
        if self.reading.is_none() {
            let Some(slice) = self.next_slice() else {
                return Poll::Ready(None);
            };
            self.reading = Some(Box::pin(read(Arc::clone(&self.chunks), slice)));
        }
        let Some(reading) = &mut self.reading else {
            return Poll::Ready(None);
        };
        let result = ready!(reading.as_mut().poll(context));
        self.reading = None;
        match &result {
            Ok(data) => self.rest.start += data.len() as u64,
            Err(error) => error!(video = %self.video.id, %error, "playback stopped"),
        }
        Poll::Ready(Some(result.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.rest.end.saturating_sub(self.rest.start))
    }
}

async fn read(chunks: Arc<dyn Chunks>, slice: ChunkSlice) -> Result<Bytes, StoreError> {
    let data = chunks.get(slice.chunk).await?;
    let range = slice.range.start as usize..slice.range.end as usize;
    match data.get(range) {
        Some(wanted) => Ok(data.slice_ref(wanted)),
        None => Err(StoreError::Failed("a chunk is too short".into())),
    }
}
