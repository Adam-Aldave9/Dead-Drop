//! What a node does right before and right after each limit. `sim/` tries every order of events.

use std::{collections::BTreeSet, time::Duration};

use video_storage::{Answers, Decision, Knowledge, List, decide};
use video_types::{Epoch, GarbageLimits, NodeId};

const LIST: Duration = Duration::from_hours(1);
const UNUSED: Duration = Duration::from_hours(24);
const MOMENT: Duration = Duration::from_nanos(1);
const WEEK: Duration = Duration::from_hours(7 * 24);

const HOMES: [NodeId; 5] = [
    NodeId::new(1),
    NodeId::new(2),
    NodeId::new(3),
    NodeId::new(4),
    NodeId::new(5),
];
const HOME: NodeId = HOMES[0];
const FORMER_HOME: NodeId = NodeId::new(9);
const EPOCH: Epoch = Epoch::new(7);

const LIVE: Option<List> = Some(List {
    age: Duration::ZERO,
    live: true,
});
const DEAD: Option<List> = Some(List {
    age: Duration::ZERO,
    live: false,
});

/// A copy that has not been used for a long time, on a node that should not have it.
fn old_copy() -> Knowledge<'static> {
    Knowledge {
        node: FORMER_HOME,
        epoch: EPOCH,
        homes: &HOMES[..3],
        unused_for: Some(WEEK),
        list: LIVE,
        answers: None,
    }
}

fn everyone() -> BTreeSet<NodeId> {
    HOMES.into()
}

fn subsets(nodes: &[NodeId]) -> impl Iterator<Item = BTreeSet<NodeId>> {
    (0..1_u32 << nodes.len()).map(|set| {
        let is_in = |place: &usize| set >> place & 1 == 1;
        let places = (0..nodes.len()).filter(is_in);
        places.map(|place| nodes[place]).collect()
    })
}

#[track_caller]
fn check(chunk: Knowledge<'_>, expected: Decision) {
    let limits = GarbageLimits::default();
    assert_eq!(decide(&chunk, &limits), expected, "{chunk:?}");
}

#[test]
fn a_home_fetches_a_live_chunk_and_never_deletes_it() {
    for age in [Duration::ZERO, LIST, WEEK] {
        let list = Some(List { age, live: true });
        let home = Knowledge {
            node: HOME,
            list,
            ..old_copy()
        };
        check(home, Decision::Keep);
        let unused_for = None;
        check(Knowledge { unused_for, ..home }, Decision::Fetch);
    }
}

#[test]
fn nobody_fetches_a_chunk_without_need() {
    let missing = Knowledge {
        unused_for: None,
        ..old_copy()
    };
    check(missing, Decision::Keep);
    for node in [HOME, FORMER_HOME] {
        for list in [DEAD, None] {
            let chunk = Knowledge {
                node,
                list,
                ..missing
            };
            check(chunk, Decision::Keep);
        }
    }
}

#[test]
fn a_dead_chunk_is_swept_once_it_is_unused_and_while_the_list_is_young() {
    for node in [HOME, FORMER_HOME] {
        let swept = |list_age, unused_for| Knowledge {
            node,
            unused_for: Some(unused_for),
            list: Some(List {
                age: list_age,
                live: false,
            }),
            ..old_copy()
        };
        check(swept(LIST - MOMENT, UNUSED), Decision::Delete);
        check(swept(LIST, UNUSED), Decision::Keep);
        let too_early = UNUSED - MOMENT;
        check(swept(LIST - MOMENT, too_early), Decision::Keep);
        check(swept(Duration::ZERO, Duration::ZERO), Decision::Keep);
    }
}

#[test]
fn a_node_without_a_list_deletes_nothing() {
    let everyone = everyone();
    let answers = Some(Answers {
        epoch: EPOCH,
        asked_ago: Duration::ZERO,
        yes: &everyone,
    });
    for node in [HOME, FORMER_HOME] {
        let chunk = Knowledge {
            node,
            list: None,
            answers,
            ..old_copy()
        };
        check(chunk, Decision::Keep);
    }
}

#[test]
fn a_former_home_asks_once_its_copy_is_unused() {
    let after = |unused_for| Knowledge {
        unused_for: Some(unused_for),
        ..old_copy()
    };
    check(after(Duration::ZERO), Decision::Keep);
    check(after(UNUSED - MOMENT), Decision::Keep);
    check(after(UNUSED), Decision::Ask);
}

#[test]
fn a_former_home_deletes_only_after_a_yes_from_every_home() {
    for count in 0..=HOMES.len() {
        let homes = &HOMES[..count];
        for yes in subsets(homes) {
            let answers = Some(Answers {
                epoch: EPOCH,
                asked_ago: Duration::ZERO,
                yes: &yes,
            });
            let chunk = Knowledge {
                homes,
                answers,
                ..old_copy()
            };
            let may_delete = count >= 3 && yes.len() == count;
            let expected = if may_delete {
                Decision::Delete
            } else {
                Decision::Keep
            };
            check(chunk, expected);
        }
    }
}

#[test]
fn answers_count_only_for_the_map_in_which_they_were_given() {
    let everyone = everyone();
    for epoch in [6, 8] {
        let answers = Some(Answers {
            epoch: Epoch::new(epoch),
            asked_ago: Duration::ZERO,
            yes: &everyone,
        });
        let chunk = Knowledge {
            answers,
            ..old_copy()
        };
        check(chunk, Decision::Ask);
    }
}

#[test]
fn answers_count_only_if_the_copy_was_unused_when_the_node_asked() {
    let everyone = everyone();
    let asked = |asked_ago, unused_for| Knowledge {
        unused_for: Some(unused_for),
        answers: Some(Answers {
            epoch: EPOCH,
            asked_ago,
            yes: &everyone,
        }),
        ..old_copy()
    };
    let hour = Duration::from_hours(1);
    check(asked(hour, UNUSED + hour), Decision::Delete);
    check(asked(hour, UNUSED + hour - MOMENT), Decision::Ask);

    let used_since = hour - MOMENT;
    check(asked(hour, used_since), Decision::Keep);
    check(asked(WEEK, UNUSED), Decision::Ask);
}

/// The search in `sim/` relies on this: it lets every home answer as soon as it can.
#[test]
fn another_yes_can_only_lead_to_a_deletion() {
    let ages = [Duration::ZERO, LIST, UNUSED - MOMENT, UNUSED, UNUSED + LIST];
    let mut chunks = Vec::new();
    for count in 0..=HOMES.len() {
        for node in [HOME, FORMER_HOME] {
            for unused_for in ages.map(Some).into_iter().chain([None]) {
                for list in [LIVE, DEAD, None] {
                    chunks.push(Knowledge {
                        node,
                        epoch: EPOCH,
                        homes: &HOMES[..count],
                        unused_for,
                        list,
                        answers: None,
                    });
                }
            }
        }
    }

    let mut deletions = 0;
    for (chunk, asked_ago, epoch) in chunks.iter().flat_map(|chunk| {
        let asked = move |age| [(chunk, age, EPOCH), (chunk, age, Epoch::new(6))];
        ages.into_iter().flat_map(asked)
    }) {
        let after = |yes: &BTreeSet<_>| {
            let answers = Some(Answers {
                epoch,
                asked_ago,
                yes,
            });
            decide(&Knowledge { answers, ..*chunk }, &GarbageLimits::default())
        };
        for yes in subsets(&HOMES) {
            for home in HOMES {
                let more = &yes | &BTreeSet::from([home]);
                if after(&yes) != after(&more) {
                    assert_eq!(after(&yes), Decision::Keep, "{chunk:?}");
                    assert_eq!(after(&more), Decision::Delete, "{chunk:?}");
                    deletions += 1;
                }
            }
        }
    }
    assert!(deletions > 0);
}
