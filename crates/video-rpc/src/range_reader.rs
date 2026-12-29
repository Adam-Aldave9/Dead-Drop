use std::{
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use bytes::Bytes;
use futures_util::Stream;
use tokio::task::JoinSet;
use video_types::{ChunkSlice, Chunks, Homes, Object, StoreError};

/// Reads a range of an object, one piece per chunk. While its caller deals with a piece it already
/// reads the next one, so a slow read stays hidden. It ends after the first failure.
pub struct RangeReader {
    chunks: Arc<dyn Chunks>,
    object: Arc<dyn AsRef<Object> + Send + Sync>,
    /// What it has not begun to read.
    rest: Range<u64>,
    /// At most one. It is a task because hyper asks for nothing while it sends a piece.
    reading: JoinSet<Result<Bytes, StoreError>>,
}

impl RangeReader {
    /// Takes a video as well as a bare object. `bytes` must be inside it.
    pub fn new(
        chunks: Arc<dyn Chunks>,
        object: Arc<dyn AsRef<Object> + Send + Sync>,
        bytes: Range<u64>,
    ) -> Self {
        Self {
            chunks,
            object,
            rest: bytes,
            reading: JoinSet::new(),
        }
    }

    fn next_slice(&self) -> Option<ChunkSlice> {
        let object = (*self.object).as_ref();
        object.slices(self.rest.clone()).ok()?.next()
    }

    fn read_next(&mut self) {
        if let Some(slice) = self.next_slice() {
            self.rest.start += u64::from(slice.range.end - slice.range.start);
            self.reading.spawn(read(Arc::clone(&self.chunks), slice));
        }
    }
}

impl Stream for RangeReader {
    type Item = Result<Bytes, StoreError>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, StoreError>>> {
        if self.reading.is_empty() {
            self.read_next();
        }
        let Some(finished) = ready!(self.reading.poll_join_next(context)) else {
            return Poll::Ready(None);
        };
        let piece = finished.unwrap_or_else(|lost| Err(StoreError::Failed(lost.into())));
        match piece {
            Ok(_) => self.read_next(),
            Err(_) => self.rest.start = self.rest.end,
        }
        Poll::Ready(Some(piece))
    }
}

async fn read(chunks: Arc<dyn Chunks>, slice: ChunkSlice) -> Result<Bytes, StoreError> {
    // Only originals are read in ranges, and those have three homes even if the video is hot.
    let data = chunks.get(slice.chunk, Homes::Three).await?.data;
    let range = slice.range.start as usize..slice.range.end as usize;
    match data.get(range) {
        Some(wanted) => Ok(data.slice_ref(wanted)),
        None => Err(StoreError::Failed("a chunk is too short".into())),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use futures_util::{FutureExt, StreamExt};
    use tokio::sync::Semaphore;
    use video_types::{
        ChunkCopy, ChunkId, FileKind, NodeId, Reply, Timestamp, Video, VideoFormat, VideoId,
    };

    use super::*;

    const PIECES: [&[u8]; 4] = [b"0123", b"4567", b"89ab", b"cd"];

    /// Answers one read for each permit.
    struct Slow {
        permits: Semaphore,
        asked: Mutex<Vec<ChunkId>>,
        given_up: AtomicUsize,
        missing: Option<ChunkId>,
    }

    impl Slow {
        fn new(permits: usize, missing: Option<usize>) -> Arc<Self> {
            Arc::new(Self {
                permits: Semaphore::new(permits),
                asked: Mutex::default(),
                given_up: AtomicUsize::new(0),
                missing: missing.map(|piece| ChunkId::of(PIECES[piece])),
            })
        }

        fn asked(&self) -> usize {
            self.asked.lock().unwrap().len()
        }
    }

    struct GivenUp<'a>(&'a AtomicUsize);

    impl Drop for GivenUp<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Chunks for Slow {
        fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
            unreachable!()
        }

        fn get(&self, id: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
            self.asked.lock().unwrap().push(id);
            Box::pin(async move {
                let given_up = GivenUp(&self.given_up);
                self.permits.acquire().await.unwrap().forget();
                std::mem::forget(given_up);
                let mut pieces = PIECES.into_iter();
                let found = pieces.find(|piece| ChunkId::of(piece) == id);
                let found = found.filter(|_| self.missing != Some(id));
                let node = NodeId::new(1);
                found
                    .map(Bytes::from_static)
                    .map(|data| ChunkCopy { node, data })
                    .ok_or(StoreError::NotFound(id))
            })
        }

        fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
            unreachable!()
        }
    }

    fn object() -> Object {
        Object::new(14, 4, PIECES.map(ChunkId::of).to_vec()).unwrap()
    }

    fn reader(chunks: &Arc<Slow>, bytes: Range<u64>) -> RangeReader {
        let video = Video {
            id: VideoId::from_bytes([1; 16]),
            title: "Video".into(),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            created_at: Timestamp::from_millis(0),
            original: object(),
            owner: None,
        };
        RangeReader::new(Arc::clone(chunks) as Arc<_>, Arc::new(video), bytes)
    }

    /// Lets every other task go on until it has to wait.
    async fn settle() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn it_reads_one_chunk_ahead_and_no_more() {
        let chunks = Slow::new(4, None);
        let mut reader = reader(&chunks, 0..14);
        settle().await;
        assert_eq!(chunks.asked(), 0, "nobody wants anything yet");
        for (piece, asked) in PIECES.into_iter().zip([2, 3, 4, 4]) {
            assert_eq!(reader.next().await.unwrap().unwrap(), piece);
            settle().await;
            assert_eq!(chunks.asked(), asked);
        }
        assert!(reader.next().await.is_none());
        assert_eq!(*chunks.asked.lock().unwrap(), PIECES.map(ChunkId::of));
    }

    #[tokio::test]
    async fn a_range_needs_only_its_own_chunks() {
        for (bytes, expected, asked) in [
            (5..7, &[&b"56"[..]][..], 1),
            (3..8, &[b"3", b"4567"], 2),
            (6..13, &[b"67", b"89ab", b"c"], 3),
        ] {
            let chunks = Slow::new(4, None);
            let pieces: Vec<_> = reader(&chunks, bytes).collect().await;
            let pieces: Vec<_> = pieces.into_iter().map(Result::unwrap).collect();
            assert_eq!(pieces, expected);
            assert_eq!(chunks.asked(), asked);
        }
    }

    #[tokio::test]
    async fn an_object_reads_like_the_video_that_has_it() {
        let chunks = Slow::new(8, None);
        let bare = RangeReader::new(Arc::clone(&chunks) as Arc<_>, Arc::new(object()), 3..13);
        let read = async |reader: RangeReader| {
            let pieces: Vec<_> = reader.map(Result::unwrap).collect().await;
            pieces.concat()
        };
        assert_eq!(read(bare).await, b"3456789abc");
        assert_eq!(read(reader(&chunks, 3..13)).await, b"3456789abc");
    }

    #[tokio::test]
    async fn what_was_read_before_a_failure_still_arrives() {
        let chunks = Slow::new(4, Some(1));
        let mut reader = reader(&chunks, 0..14);
        assert_eq!(reader.next().await.unwrap().unwrap(), PIECES[0]);
        settle().await;
        let failed = reader.next().await.unwrap();
        assert!(matches!(failed, Err(StoreError::NotFound(_))), "{failed:?}");
        assert!(reader.next().await.is_none());
        assert_eq!(chunks.asked(), 2);
    }

    #[tokio::test]
    async fn nothing_is_read_for_a_client_that_has_left() {
        let chunks = Slow::new(1, None);
        let mut reader = reader(&chunks, 0..14);
        assert_eq!(reader.next().await.unwrap().unwrap(), PIECES[0]);
        assert!(reader.next().now_or_never().is_none());
        settle().await;
        assert_eq!(
            (chunks.asked(), chunks.given_up.load(Ordering::Relaxed)),
            (2, 0)
        );
        drop(reader);
        settle().await;
        assert_eq!(chunks.given_up.load(Ordering::Relaxed), 1);
    }
}
