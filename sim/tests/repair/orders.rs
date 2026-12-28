//! The orders of events that could cost a chunk its last safe copies. Random runs would hardly ever
//! hit them.
//!
//! X is a chunk that no upload has used for long, and the only video that needed it has just been
//! deleted. Then an upload of the same bytes relies on two of the old copies, while the other nodes
//! still sweep theirs with a list from before the new video.

use video_sim::runs::on_every_core;

use super::*;

/// The same proportions as usual, but short enough for an answer to outlast them.
const LIST: Duration = Duration::from_secs(3);
const UPLOAD: Duration = Duration::from_secs(1);
const TOO_YOUNG: Duration = Duration::from_secs(5);
/// Enough for a question, its answers and what follows from them.
const MOMENT: Duration = Duration::from_millis(300);
const SAFE_COPIES: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Order {
    AskedThenUsed,
    /// The same, but the answers take so long that the copy looks unused again.
    AnsweredLate,
    UsedThenAsked,
    AskedTooEarly,
    HomesThatReturn,
    AHomeWithoutACopy,
    OldAges,
}

const ORDERS: [Order; 7] = [
    Order::AskedThenUsed,
    Order::AnsweredLate,
    Order::UsedThenAsked,
    Order::AskedTooEarly,
    Order::HomesThatReturn,
    Order::AHomeWithoutACopy,
    Order::OldAges,
];

impl Script {
    /// An upload finds the chunk here and relies on it.
    async fn confirm(&self, node: u64, id: ChunkId) {
        let sizes = self.remote(node).confirm(vec![id]).await.unwrap();
        assert!(sizes[0].is_some());
    }

    /// The node deletes the chunk with a list from before the new video.
    async fn sweep(&self, node: u64, id: ChunkId) {
        let node = self.node(node);
        node.sweep.set(Some(id));
        self.until(MOMENT, "the chunk is swept", || !node.has(id))
            .await;
    }

    pub fn hold(&self, node: u64) {
        self.log.held.lock().unwrap().insert(node);
    }

    pub fn release(&self) {
        self.log.held.lock().unwrap().clear();
    }

    async fn restart(&self, node: u64) {
        self.act(Act::Kill(node));
        self.wait(POLL).await;
        self.act(Act::Start(node));
        let runs = || self.node(node).running.borrow().is_some();
        self.until(SOON, "the node runs again", runs).await;
    }

    async fn play_order(&self, order: Order, id: ChunkId, ranked: &[u64]) {
        let &[a, b, c, d, e] = ranked else {
            unreachable!()
        };
        self.counts.set(true);
        match order {
            Order::AskedThenUsed | Order::AnsweredLate => {
                self.hold(c);
                self.leader.says(1, [id]);
                let all_have_looked = || {
                    let looked = self.log.looked.lock().unwrap();
                    [a, b, c].iter().all(|home| looked.contains(home))
                };
                self.until(SOON, "the homes have looked", all_have_looked)
                    .await;
                self.sweep(a, id).await;
                self.confirm(c, id).await;
                self.confirm(d, id).await;
                self.sweep(b, id).await;
                if order == Order::AnsweredLate {
                    self.wait(TOO_YOUNG).await;
                }
                self.release();
                self.wait(MOMENT).await;
                assert!(self.node(c).has(id));
            }
            Order::UsedThenAsked => {
                self.confirm(c, id).await;
                self.confirm(d, id).await;
                self.leader.says(1, [id]);
                self.wait(UPLOAD + MOMENT).await;
                if self.node(d).sweeping.mistake.is_none() {
                    assert_eq!(self.questions(), 0);
                }
                self.sweep(a, id).await;
                self.sweep(b, id).await;
            }
            Order::AskedTooEarly => {
                self.confirm(a, id).await;
                self.confirm(d, id).await;
                self.wait(UPLOAD).await;
                self.hold(a);
                self.leader.says(1, [id]);
                self.wait(UPLOAD + MOMENT).await;
                self.sweep(b, id).await;
                self.sweep(c, id).await;
                self.wait(TOO_YOUNG).await;
                self.release();
                self.wait(MOMENT).await;
            }
            // The nodes `d` and `e` stand for those that become homes only while others are away.
            Order::HomesThatReturn => {
                self.leader.says(1, [id]);
                self.wait(UPLOAD + MOMENT).await;
                self.tell(&[c, d, e], &map(2, &[c, d, e], &[a, b]));
                let (_, data) = chunk(1, SIZE);
                for home in [d, e] {
                    self.remote(home).put(id, data.clone()).await.unwrap();
                }
                self.leader.says(2, [id]);
                self.tell(&NODES, &map(3, &NODES, &[]));
                self.wait(MOMENT).await;
                for home in [a, b, c] {
                    self.sweep(home, id).await;
                }
            }
            Order::AHomeWithoutACopy => {
                self.leader.says(1, [id]);
                self.wait(EVERY + SOON).await;
                assert!(!self.node(b).has(id) && !self.node(c).has(id));
                for home in [b, c] {
                    self.node(home).capacity.set(NO_LIMIT);
                    self.restart(home).await;
                }
            }
            Order::OldAges => {
                self.leader.says(1, [id]);
                self.wait(EVERY + MOMENT).await;
                self.node(a).is_stopping.set(true);
                let has_stopped = || !self.node(a).is_stopping.get();
                self.until(SOON, "the ages are saved", has_stopped).await;
                self.restart(a).await;
                assert!(self.node(a).unused_for(id) >= Some(UNUSED));
                self.confirm(a, id).await;
                self.confirm(b, id).await;
                // From before the new video.
                self.leader.says(2, []);
                self.restart(a).await;
                self.wait(MOMENT).await;
                self.leader.says(3, [id]);
                self.sweep(c, id).await;
            }
        }
        self.wait(MOMENT).await;
    }
}

const SIZE: usize = 1_000;

/// Returns the fewest copies of X that there ever were.
fn run(order: Order, seed: u64, mistake: Option<Mistake>) -> usize {
    let (id, data) = chunk(1, SIZE);
    let before = map(1, &NODES, &[]);
    let ranked: Vec<_> = rank(id, &before.nodes)
        .into_iter()
        .map(NodeId::get)
        .collect();
    let mut setup = Setup::new(seed, before.clone());
    setup.sweeping.limits = GarbageLimits::new(LIST, UPLOAD, TOO_YOUNG).unwrap();
    setup.age = UNUSED;
    setup.sweeping.deletion = Deletion::Delete;
    setup.sweeping.mistake = mistake;
    let first = match order {
        Order::AskedThenUsed
        | Order::AnsweredLate
        | Order::UsedThenAsked
        | Order::AskedTooEarly => &ranked[..4],
        Order::HomesThatReturn | Order::OldAges => &ranked[..3],
        Order::AHomeWithoutACopy => {
            setup.full = ranked[1..3].iter().copied().collect();
            &[ranked[0], ranked[3]][..]
        }
    };
    for node in first {
        setup.put(*node, [(id, data.clone())]);
    }
    let fewest = Rc::new(Cell::new(0));
    let output = Rc::clone(&fewest);
    setup.play(async move |script| {
        script.play_order(order, id, &ranked).await;
        output.set(script.fewest.get());
        if mistake.is_none() {
            let map = script.node(1).newest_map.borrow().clone();
            let is_settled = || script.only_homes_have(&NODES, &map);
            script
                .until(EVERY * 4, "only the homes have it", is_settled)
                .await;
            assert!(script.fewest.get() >= SAFE_COPIES);
        }
    });
    fewest.get()
}

#[test]
fn no_order_of_events_costs_a_chunk_its_safe_copies() {
    let runs = (1..=20).flat_map(|seed| ORDERS.map(|order| (seed, order)));
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, order)| {
        let fewest = run(order, seed, None);
        assert!(fewest >= SAFE_COPIES, "{order:?} left {fewest}");
    });
}

/// The orders in which a mistake costs a copy that an upload or a video relies on.
fn victims(mistake: Mistake) -> &'static [Order] {
    match mistake {
        // Moved copies have nothing to do with it.
        Mistake::SweepAnyAge
        | Mistake::SweepWithOldList
        | Mistake::SweepAfterOneLook
        | Mistake::KeepDamaged
        | Mistake::SkipDiskCheck
        | Mistake::CoolWithoutAsking
        | Mistake::RankByHeat => &[],
        Mistake::MoveWithoutAsking => &[Order::AHomeWithoutACopy],
        Mistake::MoveAnyAge => &[Order::UsedThenAsked, Order::HomesThatReturn],
        Mistake::AskTooEarly => &[Order::AskedTooEarly],
        Mistake::SkipSecondLook => &[Order::AskedThenUsed, Order::AnsweredLate],
        Mistake::KeepAges => &[Order::OldAges],
    }
}

#[test]
fn every_mistake_with_a_moved_copy_or_an_age_is_noticed() {
    let runs: Vec<_> = Mistake::DECISIONS
        .into_iter()
        .chain([Mistake::KeepAges])
        .flat_map(|mistake| victims(mistake).iter().map(move |order| (mistake, *order)))
        .flat_map(|(mistake, order)| (1..=5).map(move |seed| (mistake, order, seed)))
        .collect();
    on_every_core(&runs, |&(mistake, order, seed)| {
        let fewest = run(order, seed, Some(mistake));
        assert!(
            fewest < SAFE_COPIES,
            "{mistake:?} does no harm in {order:?}: {fewest} copies"
        );
    });
}
