use bytes::{Bytes, BytesMut};
use tonic::{Status, Streaming};
use video_types::MAX_CHUNK_SIZE;

use crate::Malformed;

/// tonic refuses messages over 4 MiB, which a full chunk with its header would be.
const PIECE_SIZE: usize = 256 * 1024;

pub(crate) fn split(data: Bytes) -> impl Iterator<Item = Bytes> {
    (0..data.len())
        .step_by(PIECE_SIZE)
        .map(move |start| data.slice(start..data.len().min(start + PIECE_SIZE)))
}

/// Joins what is left of the stream, which must have exactly `size` bytes.
pub(crate) async fn join<M, E>(
    parts: &mut Streaming<M>,
    size: usize,
    data: impl Fn(M) -> Option<Bytes>,
) -> Result<Bytes, E>
where
    E: From<Status> + From<Malformed>,
{
    // The other side may have announced any size.
    let mut joined = BytesMut::with_capacity(size.min(MAX_CHUNK_SIZE as usize));
    while let Some(part) = parts.message().await? {
        let piece = data(part).ok_or(Malformed::Missing("data"))?;
        if piece.len() > size - joined.len() {
            return Err(Malformed::WrongSize(size).into());
        }
        joined.extend_from_slice(&piece);
    }
    if joined.len() != size {
        return Err(Malformed::WrongSize(size).into());
    }
    Ok(joined.freeze())
}
