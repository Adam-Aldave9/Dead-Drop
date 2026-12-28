//! Decides which nodes keep a chunk. Every node must reach the same answer on its own.

use std::collections::{BTreeMap, BTreeSet};

use video_types::{ChunkId, Node, NodeId, NodeState};

const TWO_POW_52: f64 = (1_u64 << 52) as f64;

/// Every node that is not Down, best first. A chunk's homes are the first three.
///
/// The best node of each failure domain comes before all the others, so copies share a domain
/// only when there are too few of them.
pub fn rank(chunk: ChunkId, nodes: &BTreeMap<NodeId, Node>) -> Vec<NodeId> {
    let up = nodes.iter().filter(|(_, node)| match node.state {
        NodeState::Up => true,
        NodeState::Down => false,
    });
    let mut by_score: Vec<_> = up
        .map(|(&id, node)| (score(chunk, id, node.capacity), id, &node.failure_domain))
        .collect();
    by_score.sort_by(|(a, a_id, _), (b, b_id, _)| b.total_cmp(a).then(a_id.cmp(b_id)));

    let mut seen = BTreeSet::new();
    let (best, others): (Vec<_>, Vec<_>) = by_score
        .into_iter()
        .partition(|&(_, _, domain)| seen.insert(domain));
    best.into_iter()
        .chain(others)
        .map(|(_, id, _)| id)
        .collect()
}

/// Weighted rendezvous hashing: a node has the highest score for a share of all chunks that
/// matches its capacity.
fn score(chunk: ChunkId, node: NodeId, capacity: u64) -> f64 {
    let mut hash = [0; 8];
    blake3::Hasher::new()
        .update(chunk.as_bytes())
        .update(&node.get().to_le_bytes())
        .finalize_xof()
        .fill(&mut hash);
    -(capacity as f64) / libm::log(fraction(u64::from_le_bytes(hash)))
}

/// Maps a hash to a number above 0 and below 1. It uses 52 bits, because with 53 the largest
/// result rounds to 1, whose logarithm is 0.
fn fraction(hash: u64) -> f64 {
    ((hash >> 12) as f64 + 0.5) / TWO_POW_52
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_hash_reaches_0_or_1() {
        assert!(fraction(0) > 0.0);
        assert!(fraction(u64::MAX) < 1.0);
    }

    /// A ranking hides most differences in the last bit of a score. This does not.
    #[test]
    fn scores_are_identical_on_every_platform() {
        let mut scores = blake3::Hasher::new();
        for number in 0..100_000_u64 {
            let chunk = ChunkId::of(&number.to_le_bytes());
            let score = score(chunk, NodeId::new(number % 7), 1_000 + number);
            scores.update(&score.to_bits().to_le_bytes());
        }
        assert_eq!(
            scores.finalize().to_string(),
            "5144774299b2e49c9f56712e06081ff4f89ffdbf587c916283c60b2769dabe25"
        );
    }
}
