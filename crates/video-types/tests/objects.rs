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

const CHUNK: u64 = MAX_CHUNK_SIZE as u64;
const LARGEST: u64 = CHUNK * MAX_CHUNKS as u64;

fn numbered(count: usize) -> Vec<ChunkId> {
    let ids = (0..count).map(|number| {
        let mut id = [0; 32];
        id[..8].copy_from_slice(&number.to_be_bytes());
        ChunkId::from_bytes(id)
    });
    ids.collect()
}

fn of_size(size: u64) -> Object {
    let count = size.div_ceil(CHUNK) as usize;
    Object::new(size, MAX_CHUNK_SIZE, numbered(count)).unwrap()
}

#[track_caller]
fn assert_only_count(size: u64) {
    let count = of_size(size).chunks().len();
    for other in [0, 1, count.saturating_sub(1), count + 1, MAX_CHUNKS] {
        let object = Object::new(size, MAX_CHUNK_SIZE, numbered(other));
        assert_eq!(
            object.is_ok(),
            other == count,
            "{size} bytes, {other} chunks"
        );
    }
}

#[track_caller]
fn assert_survives_json(size: u64) {
    let object = of_size(size);
    let json = serde_json::to_vec(&object).unwrap();
    assert_eq!(serde_json::from_slice::<Object>(&json).unwrap(), object);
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
        let valid = chunk_size > 0 && size.div_ceil(u64::from(chunk_size)) == count as u64;
        let object = Object::new(size, chunk_size, vec![ChunkId::of(b""); count]);
        prop_assert_eq!(object.is_ok(), valid);
    }

    #[test]
    fn a_file_of_any_size_has_one_valid_number_of_chunks(size in 0..=LARGEST) {
        assert_only_count(size);
    }

    #[test]
    fn slices_follow_each_other_in_a_file_of_any_size(
        (size, start, end) in (1..=LARGEST)
            .prop_flat_map(|size| (Just(size), 0..size))
            .prop_flat_map(|(size, start)| (Just(size), Just(start), start + 1..=size)),
    ) {
        let object = of_size(size);
        let mut position = start;
        for (index, slice) in (start / CHUNK..).zip(object.slices(start..end).unwrap()) {
            prop_assert_eq!(index * CHUNK + u64::from(slice.range.start), position);
            prop_assert_eq!(slice.chunk, object.chunks()[index as usize]);
            position += u64::from(slice.range.end - slice.range.start);
        }
        prop_assert_eq!(position, end);
    }

    #[test]
    fn an_object_survives_json(size in 0..=100 * CHUNK) {
        assert_survives_json(size);
    }
}

#[test]
fn sizes_at_the_limits_are_no_exception() {
    for size in [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, LARGEST - 1, LARGEST] {
        assert_only_count(size);
        assert_survives_json(size);
    }
    let too_large = Object::new(LARGEST + 1, MAX_CHUNK_SIZE, numbered(MAX_CHUNKS));
    assert!(too_large.is_err());
}

#[test]
fn an_empty_file_has_nothing_to_read() {
    let empty = of_size(0);
    assert_eq!((empty.size(), empty.chunks()), (0, &[][..]));
    for range in [0..0, 0..1, 1..1] {
        assert!(empty.slices(range).is_err());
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
