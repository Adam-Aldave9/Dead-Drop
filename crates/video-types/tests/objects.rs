#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::collections::BTreeMap;

use proptest::prelude::*;
use serde_json::json;
use video_types::{ChunkId, ChunkSlice, InvalidObject, MAX_CHUNK_SIZE, MAX_CHUNKS, Object};

fn split(file: &[u8], chunk_size: u32) -> Object {
    let chunks = file.chunks(chunk_size as usize).map(ChunkId::of).collect();
    Object::new(file.len() as u64, chunk_size, chunks).unwrap()
}

prop_compose! {
    fn file_and_range()(file in prop::collection::vec(any::<u8>(), 1..300))
        (start in 0..file.len(), length in 1..=file.len(), file in Just(file))
        -> (Vec<u8>, usize, usize) {
        let end = (start + length).min(file.len());
        (file, start, end)
    }
}

proptest! {
    #[test]
    fn slices_give_back_exactly_the_requested_bytes(
        (file, start, end) in file_and_range(),
        chunk_size in 1..64_u32,
    ) {
        let object = split(&file, chunk_size);
        let stored: BTreeMap<ChunkId, &[u8]> = file
            .chunks(chunk_size as usize)
            .map(|chunk| (ChunkId::of(chunk), chunk))
            .collect();
        let mut read: Vec<u8> = Vec::new();
        for ChunkSlice { chunk, range } in object.slices(start as u64..end as u64).unwrap() {
            prop_assert!(!range.is_empty());
            read.extend(&stored[&chunk][range.start as usize..range.end as usize]);
        }
        prop_assert_eq!(read, &file[start..end]);
    }

    #[test]
    fn a_range_outside_the_object_is_refused(size in 1..300_u64, start: u64, end: u64) {
        let object = split(&vec![0; size as usize], 7);
        prop_assert_eq!(object.slices(start..end).is_ok(), start < end && end <= size);
    }

    #[test]
    fn an_object_must_have_the_chunks_its_size_needs(
        size in 0..300_u64,
        chunk_size in 0..64_u32,
        count in 0..320_usize,
    ) {
        let valid = size > 0 && chunk_size > 0 && size.div_ceil(u64::from(chunk_size)) == count as u64;
        let object = Object::new(size, chunk_size, vec![ChunkId::of(b""); count]);
        prop_assert_eq!(object.is_ok(), valid);
    }
}

#[test]
fn limits_are_enforced() {
    let chunk = ChunkId::of(b"");
    assert_eq!(
        Object::new(1, MAX_CHUNK_SIZE + 1, vec![chunk]),
        Err(InvalidObject::ChunkSize(MAX_CHUNK_SIZE + 1))
    );
    assert!(Object::new(MAX_CHUNKS as u64, 1, vec![chunk; MAX_CHUNKS]).is_ok());
    assert_eq!(
        Object::new(MAX_CHUNKS as u64 + 1, 1, vec![chunk; MAX_CHUNKS + 1]),
        Err(InvalidObject::TooManyChunks(MAX_CHUNKS + 1))
    );
}

#[test]
fn json_that_does_not_add_up_is_refused() {
    let chunk = ChunkId::of(b"");
    let object = |size: u64| json!({ "size": size, "chunk_size": 4, "chunks": [chunk, chunk] });
    assert!(serde_json::from_value::<Object>(object(8)).is_ok());
    assert!(serde_json::from_value::<Object>(object(9)).is_err());
}
