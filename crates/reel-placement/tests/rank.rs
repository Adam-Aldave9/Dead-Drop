use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use reel_placement::rank;
use reel_types::{ChunkId, CommandSet, FailureDomain, InstanceId, Node, NodeId, NodeState};

type Nodes = BTreeMap<NodeId, Node>;

fn node(capacity: u64, failure_domain: impl Into<String>) -> Node {
    Node {
        instance_id: InstanceId::from_bytes([0; 16]),
        address: String::new(),
        capacity,
        failure_domain: FailureDomain::new(failure_domain),
        state: NodeState::Up,
        commands: CommandSet::NEWEST,
    }
}

fn chunk(number: u64) -> ChunkId {
    ChunkId::of(&number.to_le_bytes())
}

fn domains(nodes: &Nodes) -> BTreeSet<&FailureDomain> {
    nodes.values().map(|node| &node.failure_domain).collect()
}

fn any_chunk() -> impl Strategy<Value = ChunkId> {
    any::<[u8; 32]>().prop_map(ChunkId::from_bytes)
}

fn any_id() -> impl Strategy<Value = NodeId> {
    prop_oneof![0..10_u64, any::<u64>()].prop_map(NodeId::new)
}

fn any_node() -> impl Strategy<Value = Node> {
    let capacity = prop_oneof![
        8 => 1..1_000_u64,
        1 => Just(0),
        1 => Just(u64::MAX),
    ];
    (capacity, 0..5_u8).prop_map(|(capacity, domain)| node(capacity, format!("rack-{domain}")))
}

fn clusters() -> impl Strategy<Value = Nodes> {
    prop::collection::btree_map(any_id(), any_node(), 1..10)
}

proptest! {
    /// A node that joins takes chunks and moves no others, so when it leaves, only the chunks it
    /// held move. This holds for any number of copies, not only for three.
    #[test]
    fn only_the_node_that_joins_or_leaves_changes_its_chunks(
        chunk in any_chunk(),
        without in clusters(),
        id in any_id(),
        node in any_node(),
    ) {
        prop_assume!(!without.contains_key(&id));
        let mut with = without.clone();
        with.insert(id, node);

        let (without, with) = (rank(chunk, &without), rank(chunk, &with));
        for copies in 1..=without.len() {
            for home in with[..copies].iter().filter(|&&home| home != id) {
                prop_assert!(without[..copies].contains(home), "{copies} copies");
            }
        }
    }

    #[test]
    fn a_node_that_is_down_counts_as_if_it_had_left(
        chunk in any_chunk(),
        mut nodes in clusters(),
        down in any::<prop::sample::Index>(),
    ) {
        let id = *down.get(&nodes.keys().copied().collect::<Vec<_>>());
        nodes.get_mut(&id).unwrap().state = NodeState::Down;
        let with = rank(chunk, &nodes);
        nodes.remove(&id);
        prop_assert_eq!(with, rank(chunk, &nodes));
    }

    #[test]
    fn copies_share_a_failure_domain_only_when_there_are_too_few(
        chunk in any_chunk(),
        nodes in clusters(),
    ) {
        let ranking = rank(chunk, &nodes);
        let domains = domains(&nodes);
        let first: BTreeSet<_> = ranking[..domains.len()]
            .iter()
            .map(|id| &nodes[id].failure_domain)
            .collect();
        prop_assert_eq!(first, domains);
    }

    #[test]
    fn failure_domains_change_the_order_no_more_than_they_must(
        chunk in any_chunk(),
        nodes in clusters(),
    ) {
        let apart = nodes
            .iter()
            .map(|(&id, member)| (id, node(member.capacity, id.to_string())))
            .collect();
        let by_score = rank(chunk, &apart);
        prop_assert_eq!(BTreeSet::from_iter(&by_score), BTreeSet::from_iter(nodes.keys()));

        let domain = |id| &nodes[id].failure_domain;
        let (best, others): (Vec<_>, Vec<_>) = by_score
            .iter()
            .partition(|&id| by_score.iter().find(|&other| domain(other) == domain(id)) == Some(id));
        prop_assert_eq!(rank(chunk, &nodes), [best, others].concat());
    }
}

#[test]
fn a_node_comes_first_for_a_share_of_chunks_that_matches_its_capacity() {
    const CHUNKS: u64 = 50_000;
    for capacities in [vec![7, 7, 7], vec![1, 2, 3, 4], vec![500, 1_000, 1_000, 0]] {
        let nodes: Nodes = (1..)
            .map(NodeId::new)
            .zip(capacities.iter().map(|&capacity| node(capacity, "rack")))
            .collect();
        let mut firsts = BTreeMap::<_, u64>::new();
        for number in 0..CHUNKS {
            *firsts.entry(rank(chunk(number), &nodes)[0]).or_default() += 1;
        }

        let total: u64 = capacities.iter().sum();
        for (id, node) in &nodes {
            let share = firsts.get(id).copied().unwrap_or_default() as f64 / CHUNKS as f64;
            let expected = node.capacity as f64 / total as f64;
            assert!(
                (share - expected).abs() < 0.01,
                "node {id} of {capacities:?} has {share}, not {expected}"
            );
        }
    }
}

#[test]
fn equal_scores_go_to_the_lower_node_id() {
    let nodes = [9, 4, 6].map(|id| (NodeId::new(id), node(0, id.to_string())));
    assert_eq!(rank(chunk(0), &nodes.into()), [4, 6, 9].map(NodeId::new));
}

/// If this fails, nodes that run different versions of Reel look for chunks in different places.
#[test]
fn rankings_match_the_saved_table() {
    let nodes = [
        (1, 1_000, "rack-1"),
        (2, 1_000, "rack-1"),
        (3, 500, "rack-2"),
        (4, 2_000, "rack-2"),
        (5, 1_000, "rack-3"),
        (6, 1_500, "rack-4"),
    ]
    .map(|(id, capacity, domain)| (NodeId::new(id), node(capacity, domain)))
    .into();
    let saved: Vec<_> = include_str!("rankings.txt").lines().collect();
    assert_eq!(saved.len(), 1_000);
    for (number, saved) in (0..).zip(saved) {
        let ranking = rank(chunk(number), &nodes)
            .iter()
            .map(NodeId::to_string)
            .collect::<Vec<_>>();
        assert_eq!(ranking.join(" "), saved, "chunk {number}");
    }
}
