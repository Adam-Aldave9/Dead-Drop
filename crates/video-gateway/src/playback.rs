use std::{
    error::Error,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use axum::body::{Bytes, HttpBody};
use futures_util::Stream;
use hyper::body::{Frame, SizeHint};
use tracing::error;
use video_rpc::RangeReader;
use video_types::{Chunks, StoreError, Video, VideoId};

/// Sends a range of a video.
///
/// If no good copy of a chunk is left it fails, which cuts the connection. The client then knows
/// that the file is not complete.
pub(crate) struct Playback {
    video: VideoId,
    reader: RangeReader,
    bytes_left: u64,
}

impl Playback {
    pub(crate) fn new(chunks: Arc<dyn Chunks>, video: Arc<Video>, bytes: Range<u64>) -> Self {
        Self {
            video: video.id,
            bytes_left: bytes.end.saturating_sub(bytes.start),
            reader: RangeReader::new(chunks, video, bytes),
        }
    }
}

impl HttpBody for Playback {
    type Data = Bytes;
    type Error = StoreError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, StoreError>>> {
        let piece = ready!(Pin::new(&mut self.reader).poll_next(context));
        match &piece {
            Some(Ok(data)) => self.bytes_left = self.bytes_left.saturating_sub(data.len() as u64),
            Some(Err(error)) => {
                let reason = error as &dyn Error;
                error!(video = %self.video, error = reason, "playback stopped");
            }
            None => {}
        }
        Poll::Ready(piece.map(|piece| piece.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.bytes_left == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.bytes_left)
    }
}
