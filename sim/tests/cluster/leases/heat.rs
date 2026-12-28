//! Somebody decides at random which videos are hot, whoever watches them.

use std::{cell::Cell, collections::BTreeMap, ops::Add, rc::Rc, time::Duration};

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use video_meta::State;
use video_sim::{CrashKind, dice::Dice, millis};
use video_types::{Change, Heat, Homes, HotList, NodeId, Outcome, TimeWindow, VideoId};

use crate::{
    faults::{Crash, Event, Fault, LAST},
    nodes::{FIVE, SIX},
    sweep::{
        HOUR,
        random::{Client, POLL, data_of},
    },
};

/// No clock gets so far.
const FAR_AHEAD: Duration = HOUR.saturating_mul(24 * 30);
/// One after another, they would often not be done in time.
const UPLOADS_AT_ONCE: usize = 4;
const LONGEST_WAIT: Duration = Duration::from_secs(4);
const MORE_THAN_FIT: u64 = HotList::MOST_VIDEOS as u64 + 5;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    #[serde(with = "millis")]
    pub at: Duration,
    pub heat: Decided,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Decided {
    One {
        video: Chosen,
        to: Heat,
        window: Window,
    },
    /// So many new videos of one file are hot for a while, and then deleted.
    Many(u64),
    /// All hot videos of a file with extra copies cool, or none of these copies could go. The number
    /// chooses the file.
    CoolFile(u64),
    /// The video of the last decision is hot again once one of its extra copies is gone.
    AgainHalfway,
}

/// The numbers choose one of several.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Chosen {
    /// It exists at that moment.
    Present(u64),
    /// It is hot at that moment.
    Hot(u64),
    /// It existed once, and may be deleted.
    Any(u64),
    /// The one of the last decision.
    Same,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Window {
    /// After the last one for this video.
    Next,
    /// So many windows before the last one, which itself is 0.
    Earlier(u64),
    /// Later than the leader accepts.
    FarAhead,
}

/// Whether somebody decides in a run without a log.
pub fn is_drawn(seed: u64) -> bool {
    !dice_of(seed).percent(50)
}

fn dice_of(seed: u64) -> Dice {
    Dice::new(seed.rotate_left(36))
}

/// A sixth node joins in these runs, or five homes would be all nodes.
///
/// At first, there is hardly anything to copy, and a node that starts again takes all its copies for
/// new. So these runs go on after the last fault of the others, when most jobs are done.
pub fn draw(seed: u64) -> (Vec<Fault>, Vec<Decision>) {
    let dice = dice_of(seed);
    // `is_drawn` has used this one.
    let _ = dice.percent(50);
    let mut faults = vec![Fault {
        at: dice.millis(0..LAST.as_millis() as u64),
        event: Event::Join { node: SIX[5] },
    }];
    let mut decisions = Vec::new();
    if dice.percent(60) {
        decisions.push(Decision {
            at: dice.millis(1_000..3_000),
            heat: Decided::Many(MORE_THAN_FIT),
        });
    }
    let mut at = dice.millis(2_000..5_000);
    while at < LAST {
        let window = match dice.number(0..100) {
            0..70 => Window::Next,
            70..92 => Window::Earlier(dice.number(0..3)),
            _ => Window::FarAhead,
        };
        let lot = draw_lot(&dice);
        let to = if dice.percent(60) {
            Heat::Hot
        } else {
            Heat::Cool
        };
        let video = match dice.number(0..100) {
            0..80 => Chosen::Present(lot),
            80..92 => Chosen::Any(lot),
            _ => Chosen::Unknown,
        };
        let heat = Decided::One { video, to, window };
        decisions.push(Decision { at, heat });
        at += dice.millis(200..1_500);
    }
    if dice.percent(50) {
        let (away, changes) = draw_absence(&dice);
        faults.extend(away);
        decisions.extend(changes);
    }
    let mut at = LAST;
    for _ in 0..3 {
        at += dice.millis(500..1_500);
        decisions.extend(draw_heating(&dice, at));
        at += dice.millis(1_500..3_000);
        // Only copies that have been unused for so long can go.
        faults.push(Fault {
            at,
            event: Event::PassTime(HOUR * 24),
        });
        if dice.percent(70) {
            let at = at + dice.millis(0..1_500);
            let lasts = dice.millis(500..5_000);
            let event = draw_way_out(&dice, *dice.pick(&SIX), lasts);
            faults.push(Fault { at, event });
        }
        at += dice.millis(100..1_500);
        decisions.extend(draw_cooling(&dice, at));
    }
    decisions.sort_by_key(|decision| decision.at);
    (faults, decisions)
}

fn draw_lot(dice: &Dice) -> u64 {
    dice.number(0..1 << 40)
}

fn next(at: Duration, video: Chosen, to: Heat) -> Decision {
    let window = Window::Next;
    let heat = Decided::One { video, to, window };
    Decision { at, heat }
}

fn draw_heating(dice: &Dice, at: Duration) -> Vec<Decision> {
    let hot = (0..4).map(|_| {
        let at = at + dice.millis(0..500);
        next(at, Chosen::Present(draw_lot(dice)), Heat::Hot)
    });
    hot.collect()
}

/// Every other file is hot again before all its extra copies are gone.
fn draw_cooling(dice: &Dice, at: Duration) -> Vec<Decision> {
    let mut decisions = Vec::new();
    let mut at = at;
    for _ in 0..3 {
        let heat = Decided::CoolFile(draw_lot(dice));
        decisions.push(Decision { at, heat });
        if dice.percent(50) {
            decisions.push(Decision {
                at,
                heat: Decided::AgainHalfway,
            });
        }
        at += dice.millis(0..200);
    }
    decisions
}

/// The worst moment for a video to cool. Two nodes are away while renditions are made, so others
/// stand in for them. When a day has passed and the two come back, most copies can be on nodes that
/// are no homes once the video is cool.
fn draw_absence(dice: &Dice) -> (Vec<Fault>, Vec<Decision>) {
    let away = dice.millis(1_200..6_000);
    let back = away + dice.millis(2_500..9_000);
    // At least two of the three with the metadata stay.
    let pairs = [[FIVE[3], FIVE[4]], [FIVE[0], FIVE[3]], [FIVE[1], FIVE[4]]];
    let leave = dice.pick(&pairs).map(|node| {
        let at = away + dice.millis(0..300);
        let event = draw_way_out(dice, node, back - at);
        Fault { at, event }
    });
    let mut faults = Vec::from(leave);
    let hot = back - dice.millis(300..2_500);
    let day = back - dice.millis(0..1_200);
    let event = Event::PassTime(HOUR * 24);
    faults.push(Fault { at: day, event });
    let cool = day.max(hot) + dice.millis(0..400);
    let mut decisions = Vec::new();
    for number in 0..8 {
        let later = Duration::from_millis(number * 10);
        let (one, another) = (draw_lot(dice), draw_lot(dice));
        decisions.push(next(hot + later, Chosen::Present(one), Heat::Hot));
        decisions.push(next(cool + later, Chosen::Hot(another), Heat::Cool));
    }
    (faults, decisions)
}

/// The node is down or cut off, for long enough to be marked Down or less.
fn draw_way_out(dice: &Dice, node: NodeId, lasts: Duration) -> Event {
    if dice.percent(50) {
        let kind = *dice.pick(&[CrashKind::Kill, CrashKind::PowerCut]);
        let crash = Crash { kind, down: lasts };
        return Event::Crash { node, crash };
    }
    let others = SIX.into_iter().filter(|other| *other != node);
    let links = others.flat_map(|other| [(node, other), (other, node)]);
    Event::Split {
        links: links.collect(),
        lasts,
    }
}

/// How often each answer came.
#[derive(Debug, Clone, Copy, Default)]
pub struct Answers {
    pub set: u32,
    pub outdated: u32,
    pub ahead: u32,
    pub unknown: u32,
    pub full: u32,
}

impl Answers {
    fn count(&mut self, outcome: &Outcome) {
        let count = match outcome {
            Outcome::HeatSet => &mut self.set,
            Outcome::OutdatedWindow => &mut self.outdated,
            Outcome::WindowAhead => &mut self.ahead,
            Outcome::NoSuchVideo => &mut self.unknown,
            Outcome::HotListFull => &mut self.full,
            other => panic!("{other:?}"),
        };
        *count += 1;
    }

    pub fn are_all_above(self, limit: u32) -> bool {
        let Self {
            set,
            outdated,
            ahead,
            unknown,
            full,
        } = self;
        let mut counts = [set, outdated, ahead, unknown, full].into_iter();
        counts.all(|count| count > limit)
    }
}

impl Add for Answers {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            set: self.set + other.set,
            outdated: self.outdated + other.outdated,
            ahead: self.ahead + other.ahead,
            unknown: self.unknown + other.unknown,
            full: self.full + other.full,
        }
    }
}

pub struct Decider {
    client: Client,
    answers: Rc<Cell<Answers>>,
    /// In the order in which they were first seen.
    seen: Vec<VideoId>,
    last: Option<VideoId>,
    /// The last window for each video. The clock is far beyond all of them.
    windows: BTreeMap<VideoId, u64>,
}

impl Decider {
    pub fn new(client: Client, answers: Rc<Cell<Answers>>) -> Self {
        Self {
            client,
            answers,
            seen: Vec::new(),
            last: None,
            windows: BTreeMap::new(),
        }
    }

    pub async fn work(&mut self, decisions: Vec<Decision>) {
        for Decision { at, heat } in decisions {
            let wait = at.saturating_sub(turmoil::sim_elapsed().unwrap());
            self.client.putter.env.clock.sleep(wait).await;
            match heat {
                Decided::One { video, to, window } => {
                    let video = self.choose(video);
                    self.decide(video, to, window).await;
                }
                Decided::Many(count) => self.heat_many(count).await,
                Decided::CoolFile(lot) => {
                    for video in self.hot_videos_of_a_file(lot) {
                        self.last = Some(video);
                        self.decide(video, Heat::Cool, Window::Next).await;
                    }
                }
                Decided::AgainHalfway => {
                    let video = self.choose(Chosen::Same);
                    self.wait_for_a_deletion(video).await;
                    self.decide(video, Heat::Hot, Window::Next).await;
                }
            }
        }
    }

    fn choose(&mut self, video: Chosen) -> VideoId {
        let newest = self.newest_state();
        let hot = newest.as_ref().map(|state| state.hot_list().videos);
        let hot: Vec<_> = hot.into_iter().flatten().collect();
        let present = newest.map(|state| state.videos()).unwrap_or_default();
        let present: Vec<_> = present.iter().map(|video| video.id).collect();
        let new = present.iter().filter(|id| !self.seen.contains(id));
        let new: Vec<_> = new.copied().collect();
        self.seen.extend(new);
        let one_of = |videos: &[VideoId], lot: u64| {
            let lot = lot.checked_rem(videos.len() as u64)?;
            Some(videos[lot as usize])
        };
        let chosen = match video {
            Chosen::Present(lot) => one_of(&present, lot),
            Chosen::Hot(lot) => one_of(&hot, lot),
            Chosen::Any(lot) => one_of(&self.seen, lot),
            Chosen::Same => self.last,
            Chosen::Unknown => None,
        };
        let chosen = chosen.unwrap_or_else(|| VideoId::from_bytes(self.client.dice.bytes()));
        self.last = Some(chosen);
        chosen
    }

    async fn decide(&mut self, video_id: VideoId, heat: Heat, window: Window) {
        let last = self.windows.entry(video_id).or_default();
        let window = match window {
            Window::Next => {
                *last += 1;
                TimeWindow::new(*last)
            }
            Window::Earlier(count) => TimeWindow::new(last.saturating_sub(count)),
            Window::FarAhead => {
                let now = self.client.putter.env.clock.now();
                TimeWindow::of(now.saturating_add(FAR_AHEAD))
            }
        };
        let change = Change::SetHot {
            video_id,
            heat,
            window,
        };
        let outcome = self.client.propose(change).await;
        let mut answers = self.answers.get();
        answers.count(&outcome);
        self.answers.set(answers);
    }

    /// While a node is away, no copy may go for a long time.
    async fn wait_for_a_deletion(&self, video: VideoId) {
        let env = &self.client.putter.env;
        let deletion = async {
            let before = self.copies(video);
            while self.copies(video) >= before {
                env.clock.sleep(POLL).await;
            }
        };
        let _ = env.timeout(LONGEST_WAIT, deletion).await;
    }

    /// Empty if no hot video has extra copies.
    fn hot_videos_of_a_file(&self, lot: u64) -> Vec<VideoId> {
        let Some(state) = self.newest_state() else {
            return Vec::new();
        };
        let mut files = BTreeMap::<_, Vec<_>>::new();
        for video in state.hot_list().videos {
            let original = state.video(video).map(|video| video.original.id());
            files.entry(original).or_default().push(video);
        }
        let has_extra_copies = |videos: &Vec<VideoId>| {
            let made = state.processing(videos[0]);
            let chunks = made.map_or(0, |made| made.chunks().count());
            self.copies(videos[0]) > chunks * Homes::Three.count()
        };
        let mut files: Vec<_> = files.into_values().filter(has_extra_copies).collect();
        match lot.checked_rem(files.len() as u64) {
            Some(chosen) => files.swap_remove(chosen as usize),
            None => Vec::new(),
        }
    }

    fn copies(&self, video: VideoId) -> usize {
        let made = self
            .newest_state()
            .and_then(|state| state.processing(video));
        let made = made.map(|made| made.chunks().collect::<Vec<_>>());
        let stores = self.client.nodes.iter().filter_map(|node| node.store());
        let copies = stores.map(|store| {
            let chunks = made.iter().flatten();
            chunks.filter(|id| store.unused_for(**id).is_some()).count()
        });
        copies.sum()
    }

    fn newest_state(&self) -> Option<State> {
        let states = self.client.nodes.iter().filter_map(|node| node.state());
        states.max_by_key(State::last_video_change)
    }

    async fn heat_many(&mut self, count: u64) {
        let mut videos = Vec::new();
        while (videos.len() as u64) < count && turmoil::sim_elapsed().unwrap() < LAST {
            let putter = &self.client.putter;
            let data = data_of(0);
            let uploads = (0..UPLOADS_AT_ONCE).map(|_| putter.put_through(&FIVE, &data));
            videos.extend(join_all(uploads).await.into_iter().flatten());
        }
        for video in &videos {
            self.decide(video.id, Heat::Hot, Window::Next).await;
        }
        for video in videos {
            let change = Change::DeleteVideo { video_id: video.id };
            self.client.propose(change).await;
        }
    }
}
