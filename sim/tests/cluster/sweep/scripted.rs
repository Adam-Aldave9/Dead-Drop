//! Each fault comes at the worst moment.

use std::{
    cell::RefCell,
    sync::atomic::{AtomicU32, AtomicUsize, Ordering},
};

use bytes::Bytes;
use video_meta::SilenceLimits;
use video_sim::{runs::on_every_core, trace};
use video_storage::{Deletion, Mistake};
use video_types::{Change, Chunks, FileKind, GarbageLimits, Object, Outcome, VideoFormat};

use super::*;
use crate::{
    gateway::PART,
    lost_nodes::{DOWN, ROUND, SUSPECT},
    membership::{Act, Script, play_with},
    nodes::{Cluster, FIVE, NODES, Running, Sweeping},
    repair::{EVERY, Library, SIZE, SOON, chunks_of, is_home},
    uploads::file,
};

/// No test has more at the same time.
const VIDEOS: u64 = 3;
const CHUNKS: usize = 6;
const STEP: Duration = Duration::from_millis(1);
const MINUTE: Duration = Duration::from_mins(1);
/// A sweep looks at 256 folders, so it then takes about five seconds.
const BUSY: Duration = Duration::from_millis(40);

fn delete() -> Sweeping {
    Sweeping {
        deletion: Deletion::Delete,
        ..Sweeping::default()
    }
}

fn delete_slowly(mistake: Option<Mistake>) -> Sweeping {
    Sweeping {
        longest_wait: BUSY,
        mistake,
        ..delete()
    }
}

/// Returns the fewest nodes that ever had a live chunk.
fn play(seed: u64, sweeping: Sweeping, test: impl AsyncFnOnce(Library) + 'static) -> u32 {
    play_with_chunks(seed, sweeping, chunks_of_videos(), test)
}

fn chunks_of_videos() -> BTreeSet<ChunkId> {
    let files = (0..VIDEOS).map(|number| file(number, SIZE));
    files
        .flat_map(|data| chunks_of(&data).collect::<Vec<_>>())
        .collect()
}

fn play_with_chunks(
    seed: u64,
    sweeping: Sweeping,
    chunks: BTreeSet<ChunkId>,
    test: impl AsyncFnOnce(Library) + 'static,
) -> u32 {
    let silence = SilenceLimits::new(SUSPECT, DOWN).unwrap();
    let fewest = Rc::new(RefCell::new(None));
    let output = Rc::clone(&fewest);
    let start = |sim: &mut turmoil::Sim<'_>| {
        let cluster = Cluster::start_sweeping(sim, seed, FIVE, silence, sweeping, chunks);
        output.replace(cluster.copies.as_ref().map(Copies::fewest));
        cluster
    };
    play_with(seed, start, async move |script| {
        test(Library::new(script, seed, FIVE.len()).await).await;
    });
    fewest.take().unwrap().get()
}

impl Script {
    pub fn pass_time(&self, time: Duration) {
        for node in &self.nodes {
            node.pass_time(time);
        }
    }

    /// Of all these chunks together, on the nodes that run.
    fn copies(&self, chunks: &BTreeSet<ChunkId>) -> usize {
        self.unused_for(chunks).len()
    }

    /// One time for each copy.
    fn unused_for(&self, chunks: &BTreeSet<ChunkId>) -> Vec<Duration> {
        let stores = self.nodes.iter().filter_map(|node| node.store());
        let times = stores.flat_map(|store| {
            let times = chunks.iter().map(move |id| store.unused_for(*id));
            times.collect::<Vec<_>>()
        });
        times.flatten().collect()
    }

    /// Whoever confirms chunks goes on after two answers, while other nodes may not even have the
    /// question yet. If the time passed before it arrives, their copies would count as used just now.
    pub async fn until_no_question_is_on_its_way(&self, chunks: &BTreeSet<ChunkId>) {
        while self.unused_for(chunks).iter().any(|time| *time < SOON) {
            self.env.clock.sleep(STEP).await;
        }
    }

    pub async fn until_copies(&self, chunks: &BTreeSet<ChunkId>, expected: usize, limit: Duration) {
        let start = self.env.clock.instant();
        while self.copies(chunks) != expected {
            let (waited, copies) = (self.env.clock.instant() - start, self.copies(chunks));
            assert!(
                waited < limit,
                "{copies} copies after {waited:?}, not {expected}"
            );
            self.env.clock.sleep(STEP).await;
        }
    }
}

/// One video stays. The others are deleted, and nobody has used their chunks for a day. Returns
/// the chunks of the last one, right after the first of them went.
async fn until_a_sweep(library: &mut Library, dead_videos: usize) -> BTreeSet<ChunkId> {
    let script = Rc::clone(&library.script);
    for gateway in &FIVE[..=dead_videos] {
        library.upload(*gateway).await;
    }
    script.env.clock.sleep(SOON).await;
    let dead = library.delete_last().await;
    for _ in 1..dead_videos {
        library.delete_last().await;
    }
    script.pass_time(HOUR * 24);
    let copies = script.copies(&dead);
    while script.copies(&dead) == copies {
        script.env.clock.sleep(STEP).await;
    }
    dead
}

#[test]
fn the_chunks_of_a_deleted_video_leave_every_node_after_a_day() {
    for (deletion, said) in [
        (Deletion::Off, None),
        (
            Deletion::Report,
            Some("this node could delete unneeded chunks"),
        ),
        (Deletion::Delete, Some("deleted unneeded chunks")),
    ] {
        let sweeping = Sweeping {
            deletion,
            ..Sweeping::default()
        };
        let lines = trace::logged("video_storage=info", || {
            let fewest = play(1, sweeping, async move |mut library| {
                library.upload(FIVE[0]).await;
                library.upload(FIVE[1]).await;
                library
                    .until_all_have_three_copies(&FIVE, EVERY + SOON)
                    .await;
                let script = Rc::clone(&library.script);
                let clock = &script.env.clock;
                let (all, dead) = (CHUNKS * 3, library.delete_last().await);
                script.pass_time(HOUR * 23);
                clock.sleep(EVERY * 2).await;
                assert_eq!(script.copies(&dead), all);
                script.pass_time(HOUR);
                clock.sleep(EVERY + SOON).await;
                let left = if deletion == Deletion::Delete { 0 } else { all };
                assert_eq!(script.copies(&dead), left);
                assert_eq!(script.copies(&library.chunks()), all);
                library.play_all(&FIVE).await;
            });
            assert_eq!(fewest, 3);
        });
        let sweeps = lines.iter().filter(|line| line.contains("unneeded"));
        let sweeps: Vec<_> = sweeps.collect();
        println!("{deletion:?}: {sweeps:#?}");
        match said {
            None => assert!(sweeps.is_empty()),
            Some(said) => {
                assert!(sweeps.iter().all(|line| line.contains(said)), "{sweeps:?}");
                let chunks = sweeps.iter().map(|line| {
                    let (_, chunks) = line.split_once("chunks=").unwrap();
                    chunks.parse::<usize>().unwrap()
                });
                assert_eq!(chunks.sum::<usize>(), CHUNKS * 3);
            }
        }
    }
}

/// Its chunks are confirmed while some nodes have already deleted theirs and others are about to.
#[test]
fn a_file_can_be_uploaded_again_while_its_chunks_are_swept() {
    let moments: Vec<_> = (0..20)
        .map(|step| Duration::from_millis(200) * step)
        .collect();
    let fewest_with = |mistake: Option<Mistake>| {
        let (fewest, during) = (AtomicU32::new(u32::MAX), AtomicUsize::new(0));
        on_every_core(&moments, |&moment| {
            let was_during = Rc::new(Cell::new(false));
            let output = Rc::clone(&was_during);
            let copies = play(1, delete_slowly(mistake), async move |mut library| {
                // Nobody uploads the last one again, so it shows whether the nodes still sweep.
                let dead = until_a_sweep(&mut library, 2).await;
                let (script, limit) = (Rc::clone(&library.script), EVERY + SOON);
                script.env.clock.sleep(moment).await;
                library.upload(FIVE[2]).await;
                output.set(script.copies(&dead) > 0);
                if mistake.is_none() {
                    library.until_all_have_three_copies(&FIVE, limit).await;
                    library.play_all(&FIVE).await;
                    script.until_copies(&dead, 0, limit).await;
                }
            });
            fewest.fetch_min(copies, Ordering::Relaxed);
            during.fetch_add(was_during.get().into(), Ordering::Relaxed);
        });
        (fewest.into_inner(), during.into_inner())
    };
    let (fewest, during) = fewest_with(None);
    println!("{during} of {} commits came during a sweep", moments.len());
    assert_eq!(fewest, 2);
    assert!(during > moments.len() / 4, "{during}");
    assert!(fewest_with(Some(Mistake::SweepAnyAge)).0 < 2);
}

/// Four nodes have the only chunk of a file that is uploaded again. The upload confirms two of the
/// copies. The other two can still be swept, with lists from before the commit, so until they are
/// gone, no disk with one of the first two may be lost.
#[test]
fn no_disk_is_lost_while_a_new_video_relies_on_two_of_four_copies() {
    // Each file has another chunk, which is swept at another moment.
    let runs: Vec<_> = (0..5).collect();
    let on_four = AtomicUsize::new(0);
    on_every_core(&runs, |&run| {
        let files = (VIDEOS..VIDEOS + 20).map(|number| file(number, PART as usize));
        let files: Vec<_> = files.collect();
        let mut chunks = chunks_of_videos();
        chunks.extend(files.iter().map(|data| ChunkId::of(data)));
        let was_on_four = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_on_four);
        let fewest = play_with_chunks(1, delete_slowly(None), chunks, async move |mut library| {
            let script = Rc::clone(&library.script);
            let (away, others) = (FIVE[4], &FIVE[..4]);
            let map = script.known_map(FIVE[0]).await;
            let is_home_of = |node: NodeId, data: &[u8]| is_home(node, ChunkId::of(data), &map);
            let mut files = files.into_iter().filter(|data| is_home_of(away, data));
            let data = files.nth(run).unwrap();
            let chunk = BTreeSet::from([ChunkId::of(&data)]);
            let confirmed = |node: &NodeId| *node != away && is_home_of(*node, &data);
            let lost = FIVE.into_iter().rfind(confirmed).unwrap();

            library.upload(FIVE[0]).await;
            library.upload_file(&data).await;
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
            script.act(Act::Kill(away));
            script.until_down(others, &[away]).await;
            library
                .until_all_have_three_copies(others, EVERY + SOON)
                .await;
            // A copy from a repair is old at once, but not after an upload has used it.
            library.upload_file(&data).await;
            script.act(Act::Start(away));
            script.until_down(&FIVE, &[]).await;
            script.until_no_question_is_on_its_way(&chunk).await;
            library.delete_last().await;
            library.delete_last().await;
            script.pass_time(HOUR * 24);
            script.env.clock.sleep(SOON / 20).await;

            script.act(Act::CutOff(away, SUSPECT));
            library.upload_file(&data).await;
            output.set(script.copies(&chunk) == 4);
            script.act(Act::LoseDisk(lost, SUSPECT * 2));
            let is_lost = async || script.node(lost).store().is_none().then_some(());
            script.until("the disk is lost", is_lost).await;

            let limit = EVERY + SOON * 3;
            library.until_all_have_three_copies(&FIVE, limit).await;
            library.play_all(&FIVE).await;
        });
        assert_eq!(fewest, 2);
        on_four.fetch_add(was_on_four.get().into(), Ordering::Relaxed);
    });
    let on_four = on_four.into_inner();
    println!(
        "{on_four} of {} commits came while four nodes had the chunk",
        runs.len()
    );
    assert!(on_four > 1, "{on_four}");
}

#[derive(Debug, Clone, Copy)]
enum Lost {
    Killed,
    CutOff,
}

/// The nodes go on with a list from the old leader. In the meantime, the others elect a new one, and
/// it commits a video with some of the same chunks.
#[test]
fn a_sweep_goes_on_while_another_leader_commits_the_same_chunks() {
    let runs: Vec<_> = (1..=6)
        .flat_map(|seed| [Lost::Killed, Lost::CutOff].map(|lost| (seed, lost)))
        .collect();
    let fewest_with = |mistake: Option<Mistake>| {
        let (fewest, during) = (AtomicU32::new(u32::MAX), AtomicUsize::new(0));
        on_every_core(&runs, |&(seed, lost)| {
            let was_during = Rc::new(Cell::new(false));
            let output = Rc::clone(&was_during);
            let copies = play(seed, delete_slowly(mistake), async move |mut library| {
                let script = Rc::clone(&library.script);
                let leader = script.leader().await;
                let others: Vec<_> = FIVE.into_iter().filter(|node| *node != leader).collect();
                let dead = until_a_sweep(&mut library, 2).await;
                script.act(match lost {
                    Lost::Killed => Act::Kill(leader),
                    Lost::CutOff => Act::CutOff(leader, SUSPECT),
                });
                script.env.clock.sleep(STEP * 2).await;
                library.upload(others[2]).await;
                let left = script.copies(&dead);
                script.env.clock.sleep(SOON / 5).await;
                output.set(script.copies(&dead) < left);
                if mistake.is_none() {
                    script.env.clock.sleep(SUSPECT).await;
                    script.act(Act::Start(leader));
                    script.until_down(&FIVE, &[]).await;
                    let limit = EVERY + SOON * 2;
                    library.until_all_have_three_copies(&FIVE, limit).await;
                    library.play_all(&FIVE).await;
                }
            });
            fewest.fetch_min(copies, Ordering::Relaxed);
            during.fetch_add(was_during.get().into(), Ordering::Relaxed);
        });
        (fewest.into_inner(), during.into_inner())
    };
    let (fewest, during) = fewest_with(None);
    println!("{during} of {} commits came during a sweep", runs.len());
    assert!(fewest >= 2, "{fewest}");
    assert!(during > 0);
    assert!(fewest_with(Some(Mistake::SweepAnyAge)).0 < 2);
}

#[derive(Debug, Clone, Copy)]
enum Without {
    /// The metadata nodes lose each other, so there is none.
    AnyLeader,
    /// Only a node without metadata loses the metadata nodes.
    TheMetadata,
    /// It loses the leader and nobody else.
    TheLeader,
}

/// Their last lists are from before the commit, and then a day passes.
#[test]
fn nodes_that_cannot_ask_for_a_new_list_delete_nothing_after_an_hour() {
    let cases = [Without::AnyLeader, Without::TheMetadata, Without::TheLeader];
    let runs: Vec<_> = cases
        .into_iter()
        .map(|case| (case, None))
        .chain([(Without::AnyLeader, Some(Mistake::SweepWithOldList))])
        .collect();
    on_every_core(&runs, |&(without, mistake)| {
        let sweeping = Sweeping {
            mistake,
            ..delete()
        };
        let fewest = play(1, sweeping, async move |mut library| {
            library.upload(FIVE[0]).await;
            library.upload(FIVE[1]).await;
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
            let used_again = library.delete_last().await;
            library.upload(FIVE[1]).await;
            let script = Rc::clone(&library.script);
            let (clock, all) = (&script.env.clock, CHUNKS * 3);
            let leader = script.leader().await;
            let cut = EVERY * 4;
            let cut_link = |one, other| script.act(Act::CutLink(one, other, cut));
            match without {
                Without::AnyLeader => script.cut_off_metadata_nodes(cut),
                Without::TheMetadata => {
                    for metadata_node in &FIVE[..3] {
                        cut_link(FIVE[4], *metadata_node);
                    }
                }
                Without::TheLeader => cut_link(FIVE[4], leader),
            }
            // Until then, the last leader can still answer.
            clock.sleep(SUSPECT).await;
            script.pass_time(HOUR * 25);
            clock.sleep(EVERY * 2).await;
            if mistake.is_none() {
                // Repair makes up for a node that is marked Down.
                assert!(script.copies(&used_again) >= all);
            }
            clock.sleep(cut - EVERY * 2).await;
            if mistake.is_none() {
                script.until_down(&FIVE, &[]).await;
                library
                    .until_all_have_three_copies(&FIVE, EVERY + SOON)
                    .await;
                library.play_all(&FIVE).await;
            }
        });
        println!("{without:?} {mistake:?}: {fewest}");
        assert_eq!(fewest >= 2, mistake.is_none(), "{fewest}");
    });
}

impl Script {
    /// Restarts one leader after another until this node leads.
    async fn let_lead(&self, node: NodeId) {
        for _ in 0..20 {
            let leader = self.leader().await;
            if leader == node {
                return;
            }
            self.act(Act::Kill(leader));
            self.env.clock.sleep(STEP * 2).await;
            self.leader().await;
            self.act(Act::Start(leader));
            self.env.clock.sleep(SOON).await;
        }
        panic!("node {node} never leads");
    }

    fn cut_off_metadata_nodes(&self, time: Duration) {
        for (one, other) in [(0, 1), (0, 2), (1, 2)] {
            self.act(Act::CutLink(NODES[one], NODES[other], time));
        }
    }
}

/// The clock of the leader that opens the upload is five hours fast, and that of the next one five
/// hours slow. A gateway confirms the chunk at once, but stands still for 22 hours before it
/// commits. All lists are from right before that, and they stay in use for almost an hour.
#[test]
fn an_upload_that_wrong_clocks_keep_open_for_22_hours_keeps_its_chunks() {
    let too_short = GarbageLimits::new(HOUR, HOUR * 12, MINUTE * 30 + HOUR * 22).unwrap();
    let runs: Vec<_> = [(GarbageLimits::default(), true), (too_short, false)]
        .into_iter()
        .flat_map(|limits| [1, 2, 3].map(|seed| (seed, limits)))
        .collect();
    on_every_core(&runs, |&(seed, (limits, is_safe))| {
        let sweeping = Sweeping { limits, ..delete() };
        let fewest = play(seed, sweeping, async move |library| {
            let script = Rc::clone(&library.script);
            let clock = &script.env.clock;
            let fast = script.leader().await;
            let [slow, _] = script.others(fast);
            script.node(fast).set_clock_to_the_minute(299);
            script.node(slow).set_clock_to_the_minute(-299);
            clock.sleep(SOON).await;
            let upload = script.open_upload(fast).await;

            let data = Bytes::from(file(0, PART as usize));
            let id = ChunkId::of(&data);
            let confirmed = script.node(FIVE[4]).ask(async move |node| {
                node.chunks.put(id, data).await.unwrap();
                node.chunks.confirm(vec![id]).await.unwrap()
            });
            assert_eq!(confirmed.await.unwrap(), [Some(PART)]);
            script.let_lead(slow).await;
            script.pass_time(MINUTE * 50 + HOUR * 21);
            clock.sleep(EVERY + SOON).await;
            assert!(script.copies(&[id].into()) >= 3);
            let commit = Change::CommitVideo {
                upload_id: upload.id,
                title: "Late".into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                object: Object::new(u64::from(PART), PART, vec![id]).unwrap(),
                owner: None,
            };
            let committed = script.propose(slow, commit).await;
            assert!(
                matches!(committed, Outcome::VideoCommitted(_)),
                "{committed:?}"
            );

            script.cut_off_metadata_nodes(EVERY * 5);
            script.pass_time(MINUTE * 55);
            clock.sleep(EVERY + SOON).await;
            script.pass_time(HOUR * 3);
            clock.sleep(EVERY * 5).await;
            if is_safe {
                assert!(script.copies(&[id].into()) >= 3);
            }
        });
        assert_eq!(fewest >= 2, is_safe, "{fewest} with {limits:?}");
    });
}

#[derive(Debug, Clone, Copy)]
enum Away {
    Killed,
    /// It saves the ages of its chunks.
    Stopped,
    /// Its timer stands still, and it still has its last list when it wakes up.
    Asleep,
}

#[test]
fn a_node_that_was_away_for_days_sweeps_what_the_others_have_swept() {
    let runs: Vec<_> = [Away::Killed, Away::Stopped, Away::Asleep]
        .into_iter()
        .flat_map(|how| [FIVE[1], FIVE[4]].map(|away| (how, away)))
        .collect();
    on_every_core(&runs, |&(how, away)| {
        let fewest = play(1, delete(), async move |mut library| {
            let script = Rc::clone(&library.script);
            let clock = &script.env.clock;
            for gateway in [FIVE[0], FIVE[2], FIVE[3]] {
                library.upload(gateway).await;
            }
            clock.sleep(SOON).await;
            let (left_at, asleep) = (clock.instant(), EVERY * 6);
            match how {
                Away::Killed => script.act(Act::Kill(away)),
                Away::Stopped => {
                    let stopped = async |node: &Running| {
                        let store = node.store.as_ref().unwrap();
                        store.close().await.unwrap();
                    };
                    script.node(away).ask(stopped).await.unwrap();
                    script.act(Act::Kill(away));
                }
                Away::Asleep => script.act(Act::CutOff(away, asleep)),
            }
            clock.sleep(DOWN + ROUND * 6).await;
            let others: Vec<_> = FIVE.into_iter().filter(|node| *node != away).collect();
            script.until_down(&others, &[away]).await;
            library.until_all_have_three_copies(&others, SOON).await;

            let dead = library.delete_last().await;
            library.delete_last().await;
            for _ in 0..3 {
                for node in &script.nodes {
                    if node.id == away {
                        node.sleep(HOUR * 24);
                    } else {
                        node.pass_time(HOUR * 24);
                    }
                }
                clock.sleep(EVERY + SOON).await;
            }
            // The node that is away has old copies of these, too.
            library.upload(others[0]).await;
            match how {
                Away::Killed | Away::Stopped => script.act(Act::Start(away)),
                Away::Asleep => clock.sleep(asleep - (clock.instant() - left_at)).await,
            }
            script.until_down(&FIVE, &[]).await;
            let limit = EVERY + SOON;
            library.until_all_have_three_copies(&FIVE, limit).await;
            clock.sleep(EVERY * 2).await;
            // Nobody has fetched them from it.
            let store = script.node(away).store().unwrap();
            let left = dead.iter().filter(|id| store.unused_for(**id).is_some());
            let left = left.count();
            assert!(left > 0);
            assert_eq!(script.copies(&dead), left);
            script.pass_time(HOUR * 24);
            script.until_copies(&dead, 0, limit).await;
            library.until_all_have_three_copies(&FIVE, limit).await;
            library.play_all(&FIVE).await;
        });
        assert!(fewest >= 2, "{how:?} {away}: {fewest}");
    });
}
