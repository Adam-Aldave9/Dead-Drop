//! Tries every order of events for one chunk on five nodes, with the function that decides what
//! each node does with it.
//!
//! The search with map changes takes minutes, so it only runs when asked:
//! `cargo test --release -p video-sim --test every_order -- --ignored --nocapture`

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod model;
mod search;

use std::{collections::BTreeSet, iter};

use video_storage::Mistake;

use crate::{
    model::{Model, NODES, Nodes, contains, name},
    search::search,
};

const THREE_HOMES: [Nodes; 1] = [0b00111];
const NO_MORE: Nodes = 0;
/// The fifth node is never a home, and has to ask four while the chunk is hot.
const ONE_MORE: Nodes = 0b01000;
/// As in a cluster of five.
const ALL: Nodes = 0b11111;

#[test]
fn no_order_of_events_loses_a_live_chunk() {
    for more_while_hot in [NO_MORE, ONE_MORE, ALL] {
        let states = check(&Model::new(&THREE_HOMES, more_while_hot, 2, None));
        println!("tried {states} states");
    }
}

#[test]
fn every_mistake_loses_a_live_chunk() {
    for mistake in Mistake::DECISIONS {
        for more_while_hot in [NO_MORE, ONE_MORE] {
            let model = Model::new(&THREE_HOMES, more_while_hot, 1, Some(mistake));
            match search(&model, |_| ()) {
                Ok(states) => panic!("{mistake:?} does no harm in {states} states"),
                Err(way) => println!("{mistake:?}\n{way}\n"),
            }
        }
    }
}

#[test]
#[ignore = "takes minutes, and only in a release build"]
fn no_order_of_events_loses_a_live_chunk_while_the_map_changes() {
    let once = maps(2, 1).into_iter().zip(iter::repeat(2));
    let twice = maps(3, 3).into_iter().zip(iter::repeat(1));
    for (homes, uploads) in once.chain(twice) {
        let states = check(&Model::new(&homes, ALL, uploads, None));
        let names = |homes: &Nodes| -> String {
            let nodes = (0..NODES).filter(|node| contains(*homes, *node));
            nodes.map(name).collect()
        };
        let homes: Vec<_> = homes.iter().map(names).collect();
        println!(
            "{} with {uploads} uploads at a time: tried {states} states",
            homes.join(", ")
        );
    }
}

/// Returns how many states there are.
fn check(model: &Model) -> usize {
    let found = search(model, |state| {
        assert!(model.heals(state), "never heals: {state}");
    });
    found.unwrap_or_else(|way| panic!("fewer than two copies are left\n{way}"))
}

/// The homes in so many maps, each with at least this many of them. Cases that differ only in the
/// names of the nodes are left out.
fn maps(count: usize, fewest_homes: u32) -> Vec<Vec<Nodes>> {
    let choices = (0..1 << NODES).filter(|homes: &Nodes| homes.count_ones() >= fewest_homes);
    let mut cases = vec![Vec::new()];
    for _ in 0..count {
        let longer = cases.iter().flat_map(|maps: &Vec<Nodes>| {
            let next = choices.clone();
            next.map(|homes| maps.iter().copied().chain([homes]).collect())
        });
        cases = longer.collect();
    }
    let mut seen = BTreeSet::new();
    cases.retain(|maps| {
        let role = |node| maps.iter().map(|homes| contains(*homes, node)).collect();
        let mut roles: Vec<Vec<bool>> = (0..NODES).map(role).collect();
        roles.sort_unstable();
        seen.insert(roles)
    });
    cases
}
