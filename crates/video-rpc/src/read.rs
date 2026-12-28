//! Finds a good copy of a chunk while some nodes are slow, gone or without one.

use std::{collections::VecDeque, error::Error, mem, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::sync::Notify;
use tracing::{debug, warn};
use video_env::Env;
use video_types::{ChunkCopy, ChunkId, Homes, NodeId, StoreError};

use crate::RemoteChunks;

/// If nothing arrives for this long, another node is asked as well.
const PATIENCE: Duration = Duration::from_millis(150);

/// A node that may have a copy.
#[derive(Debug)]
pub(crate) struct Candidate<C> {
    pub(crate) node: NodeId,
    pub(crate) client: C,
    pub(crate) place: Place,
    /// It has just failed here, or the leader has not heard from it for a while.
    pub(crate) is_doubtful: bool,
    pub(crate) running_calls: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Place {
    Home,
    /// Further down in the ranking. It can have a copy from when the cluster map was another.
    Other,
    /// Marked Down on the cluster map. It may only be the leader that cannot reach it.
    Down,
}

impl Place {
    /// `rank` counts from zero.
    pub(crate) fn of(rank: usize, homes: Homes) -> Self {
        if rank < homes.count() {
            Self::Home
        } else {
            Self::Other
        }
    }
}

/// Puts the nodes, which come in the order of their rank, in the order in which to ask them.
///
/// Two random homes come first, and the less busy one leads. Then come the other homes and the
/// rest of the ranking, after them the doubtful nodes, and last those that are Down.
pub(crate) fn line_up<C>(nodes: &mut [Candidate<C>], mut draw: impl FnMut() -> u64) {
    nodes.sort_by_cached_key(|node| {
        let (is_home, lot) = match node.place {
            Place::Home => (true, draw()),
            Place::Other | Place::Down => (false, 0),
        };
        (node.place == Place::Down, node.is_doubtful, !is_home, lot)
    });
    let busyness = |node: &Candidate<C>| (node.is_doubtful, node.running_calls);
    if let [first, second, ..] = nodes
        && second.place == Place::Home
        && busyness(second) < busyness(first)
    {
        mem::swap(first, second);
    }
}

/// Asks one node after another and returns the first good copy. Each gets a second chance after all
/// the others: one that failed may only have restarted, and one without a copy may have got it from
/// a node that then deleted its own.
pub(crate) async fn first_good_copy(
    env: &Env,
    chunk: ChunkId,
    line: Vec<Candidate<&RemoteChunks>>,
) -> Result<ChunkCopy, StoreError> {
    let mut line: VecDeque<_> = line
        .into_iter()
        .map(|candidate| (candidate.node, candidate.client, true))
        .collect();
    let arrived = &Notify::new();
    let mut reads = FuturesUnordered::new();
    let mut newest = None;
    let mut is_next_due = true;
    let mut failure = StoreError::NotFound(chunk);
    loop {
        if is_next_due && let Some((node, client, is_first)) = line.pop_front() {
            newest = Some((node, client));
            reads.push(async move {
                let result = client.read(chunk, arrived).await;
                (node, client, is_first, result)
            });
        }
        tokio::select! {
            biased;
            read = reads.next() => {
                let Some((node, client, is_first, result)) = read else {
                    return Err(failure);
                };
                if is_first && result.is_err() {
                    line.push_back((node, client, false));
                }
                match result {
                    Ok(data) => return Ok(ChunkCopy { node, data }),
                    Err(StoreError::NotFound(_)) => debug!(%chunk, %node, "a node has no copy"),
                    Err(error) => {
                        let reason = &error as &dyn Error;
                        warn!(%chunk, %node, error = reason, "a node did not give a chunk");
                        client.failed_read.note(env.clock.instant());
                        // An unreachable node may have a good copy, so it is worth asking again.
                        if !matches!(failure, StoreError::Unavailable(_)) {
                            failure = error;
                        }
                    }
                }
                is_next_due = true;
            }
            () = arrived.notified() => is_next_due = false,
            // The nodes before the newest have been noted already.
            () = env.clock.sleep(PATIENCE), if !line.is_empty() => {
                if let Some((node, client)) = newest {
                    debug!(%chunk, %node, "a node is slow to give a chunk");
                    client.failed_read.note(env.clock.instant());
                }
                is_next_due = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn home(node: u64, running_calls: usize) -> Candidate<()> {
        Candidate {
            node: NodeId::new(node),
            client: (),
            place: Place::Home,
            is_doubtful: false,
            running_calls,
        }
    }

    fn other(node: u64) -> Candidate<()> {
        Candidate {
            place: Place::Other,
            ..home(node, 0)
        }
    }

    fn down(node: u64) -> Candidate<()> {
        Candidate {
            place: Place::Down,
            ..home(node, 0)
        }
    }

    fn doubtful(candidate: Candidate<()>) -> Candidate<()> {
        Candidate {
            is_doubtful: true,
            ..candidate
        }
    }

    /// Gives the homes these lots in turn.
    fn line<const N: usize>(mut nodes: Vec<Candidate<()>>, lots: [u64; N]) -> Vec<u64> {
        let mut lots = lots.into_iter();
        line_up(&mut nodes, || lots.next().unwrap());
        nodes.iter().map(|candidate| candidate.node.get()).collect()
    }

    #[test]
    fn the_less_busy_of_two_random_homes_comes_first() {
        let nodes = |calls: [usize; 3]| {
            let [first, second, third] = calls;
            let homes = [home(1, first), home(2, second), home(3, third)];
            homes.into_iter().chain([other(4), other(5)]).collect()
        };
        assert_eq!(line(nodes([0, 0, 0]), [1, 2, 3]), [1, 2, 3, 4, 5]);
        assert_eq!(line(nodes([0, 0, 0]), [3, 1, 2]), [2, 3, 1, 4, 5]);
        assert_eq!(line(nodes([1, 0, 0]), [1, 2, 3]), [2, 1, 3, 4, 5]);
        // The third is the least busy, but it was not drawn.
        assert_eq!(line(nodes([2, 1, 0]), [1, 2, 3]), [2, 1, 3, 4, 5]);
    }

    #[test]
    fn a_hot_chunk_has_five_homes_to_draw_from() {
        let places = |homes| [0, 2, 3, 4, 5].map(|rank| Place::of(rank, homes));
        let (near, far) = (Place::Home, Place::Other);
        assert_eq!(places(Homes::Three), [near, near, far, far, far]);
        assert_eq!(places(Homes::Five), [near, near, near, near, far]);

        let homes = [9, 9, 9, 1, 0].into_iter().zip(1..);
        let nodes = homes.map(|(calls, node)| home(node, calls));
        let nodes = nodes.chain([other(6)]).collect();
        assert_eq!(line(nodes, [4, 5, 3, 1, 2]), [5, 4, 3, 1, 2, 6]);
    }

    #[test]
    fn doubtful_nodes_come_after_all_that_are_up() {
        let nodes = || vec![doubtful(home(1, 0)), home(2, 9), home(3, 8), other(4)];
        assert_eq!(line(nodes(), [1, 2, 3]), [3, 2, 4, 1]);
        let nodes = || {
            vec![
                doubtful(home(1, 0)),
                home(2, 9),
                doubtful(home(3, 0)),
                doubtful(other(4)),
                other(5),
                down(6),
            ]
        };
        assert_eq!(line(nodes(), [2, 9, 1]), [2, 5, 3, 1, 4, 6]);
        // With all of them in trouble, the order is the usual one.
        let nodes = [home(1, 5), home(2, 4), home(3, 0)].map(doubtful);
        assert_eq!(line(nodes.into(), [1, 2, 3]), [2, 1, 3]);
        let nodes = vec![down(1), doubtful(other(2))];
        assert_eq!(line(nodes, [1, 2, 3]), [2, 1]);
    }

    #[test]
    fn a_line_can_be_short() {
        assert_eq!(line(vec![], [1, 2, 3]), [0; 0]);
        assert_eq!(line(vec![home(1, 5)], [1, 2, 3]), [1]);
        assert_eq!(line(vec![home(1, 5), other(2)], [1, 2, 3]), [1, 2]);
    }
}
