//! What each node says that it lacks.

use video_sim::runs::on_every_core;

use super::*;

const SIZE: usize = 200_000;

/// Node 1 is new, and nobody has some of the chunks until node 4 is back.
#[test]
fn a_node_counts_down_what_it_lacks() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let (map, live) = (map(1, &[1, 2, 3], &[4]), chunks(0..40, SIZE));
        let rare: BTreeMap<_, _> = live.clone().into_iter().take(9).collect();
        let common: BTreeMap<_, _> = live.clone().into_iter().skip(9).collect();
        let mut setup = Setup::new(seed, map.clone());
        for node in [2, 3] {
            setup.put(node, common.clone());
        }
        setup.put(4, rare.clone());
        setup.play(async move |script| {
            let count = || script.node(1).missing();
            script.act(Act::Kill(4));
            script.wait(EVERY).await;
            assert_eq!(count(), None, "it has no list yet");

            script.leader.says(1, live.keys().copied());
            let last = Cell::new(None::<Missing>);
            let counts_down = || {
                let Some(now) = count() else {
                    return false;
                };
                let before = last.replace(Some(now)).unwrap_or(now);
                assert!(now.copies <= before.copies);
                assert_eq!(now.lost, 9);
                let there = live.keys().filter(|id| script.node(1).has(**id)).count();
                assert!(now.copies as usize + there <= 40 + FETCHES);
                now.copies == 9
            };
            let first = || counts_down() || count().is_some();
            script.until(SOON, "node 1 has counted", first).await;
            assert!(count().unwrap().copies > 30);
            script.until(SOON, "it has the others", counts_down).await;
            // The other two have found out as well.
            let lost = Some(Missing { copies: 9, lost: 9 });
            script.wait(EVERY).await;
            assert!((1..=3).all(|node| script.node(node).missing() == lost));

            // Without a leader, the node goes by its last list.
            script.leader.vanishes();
            script.act(Act::Start(4));
            let nothing = Some(Missing::default());
            let is_well = || (1..=3).all(|node| script.node(node).missing() == nothing);
            script
                .until(EVERY + SOON, "nothing is missing", is_well)
                .await;
            assert!(script.all_have(&map, &live));
        });
    });
}

#[test]
fn a_full_node_goes_on_reporting_what_does_not_fit() {
    let (map, live) = (map(1, &[1, 2, 3], &[]), chunks(0..10, SIZE));
    let mut setup = Setup::new(1, map);
    for node in [2, 3] {
        setup.put(node, live.clone());
    }
    setup.play(async move |script| {
        let node = script.node(1);
        node.capacity.set((SIZE * 6) as u64);
        script.act(Act::Kill(1));
        script.wait(POLL).await;
        script.act(Act::Start(1));
        script.leader.says(1, live.keys().copied());
        let left = Missing { copies: 4, lost: 0 };
        let is_reported = || node.missing() == Some(left);
        script
            .until(EVERY + SOON, "node 1 is full", is_reported)
            .await;
        script.wait(EVERY * 2).await;
        assert!(is_reported());
    });
}

#[test]
fn a_deleted_video_is_not_missing_any_more() {
    let (map, live) = (map(1, &NODES, &[]), chunks(0..10, SIZE));
    let setup = Setup::new(1, map.clone());
    setup.play(async move |script| {
        let sum = || {
            let nodes = script.nodes.iter().map(|node| node.missing());
            nodes.map(Option::unwrap_or_default).sum::<Missing>()
        };
        script.leader.says(1, live.keys().copied());
        let all = Missing {
            copies: 30,
            lost: 30,
        };
        script
            .until(SOON, "all nodes have counted", || sum() == all)
            .await;
        script.leader.says(2, []);
        let is_well = || sum() == Missing::default();
        script
            .until(EVERY + SOON, "nothing is missing", is_well)
            .await;
    });
}
