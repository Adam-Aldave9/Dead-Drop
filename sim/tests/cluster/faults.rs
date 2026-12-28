use std::{ops::Range, time::Duration};

use serde::{Deserialize, Serialize};
use video_sim::{CrashKind, dice::Dice, millis};
use video_types::NodeId;

use crate::nodes::{FIVE, NODES, SIX};

/// No fault comes after this.
pub const LAST: Duration = Duration::from_secs(20);
/// The most milliseconds that one of three nodes stays away after a crash.
const AWAY: u64 = 3_000;
/// The same for one of five, which is long enough to be marked Down.
const LONG_AWAY: u64 = 9_000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fault {
    /// Counted from the start of the run.
    #[serde(with = "millis")]
    pub at: Duration,
    pub event: Event,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    Crash {
        node: NodeId,
        crash: Crash,
    },
    /// The node crashes in the middle of a disk job, after this many more disk calls.
    CrashInDiskJob {
        node: NodeId,
        calls: u64,
        crash: Crash,
    },
    /// The node dies and comes back with another disk. The first one is number 0, and one that it
    /// has not had before is empty.
    ChangeDisk {
        node: NodeId,
        disk: u32,
        crash: Crash,
    },
    /// A bit flips in one of the node's chunks. The number chooses the file and the bit.
    Damage {
        node: NodeId,
        chosen: u64,
    },
    /// Nothing that the first node of a pair sends reaches the second.
    Split {
        links: Vec<(NodeId, NodeId)>,
        #[serde(with = "millis")]
        lasts: Duration,
    },
    /// Messages between the two nodes take up to this long.
    Delay {
        nodes: (NodeId, NodeId),
        #[serde(with = "millis")]
        up_to: Duration,
        #[serde(with = "millis")]
        lasts: Duration,
    },
    /// The clock of the node is this many hours ahead, or behind if that is negative.
    WrongClock {
        node: NodeId,
        hours: i64,
        #[serde(with = "millis")]
        lasts: Duration,
    },
    /// So much time passes at once for all nodes, as if they had all slept.
    PassTime(#[serde(with = "millis")] Duration),
    /// The node saves the ages of its chunks and stops, as it does when somebody asks it to.
    Stop {
        node: NodeId,
        #[serde(with = "millis")]
        down: Duration,
    },
    /// The node starts for the first time.
    Join {
        node: NodeId,
    },
    /// The node dies and never comes back.
    Remove {
        node: NodeId,
    },
    /// The node starts again without room for another chunk, and once more when it has room.
    FillDisk {
        node: NodeId,
        #[serde(with = "millis")]
        lasts: Duration,
    },
    /// The node and the one that leads at that moment cannot reach each other.
    HideFromLeader {
        node: NodeId,
        #[serde(with = "millis")]
        lasts: Duration,
    },
    /// From now on, every node that uses the event log reaches it. In a run with neither this nor
    /// `StopLog`, there is no log at all.
    StartLog,
    /// From now on, no node reaches it.
    StopLog,
}

impl Event {
    /// Whether copies are gone for good after it.
    pub fn is_permanent(&self) -> bool {
        match self {
            Self::ChangeDisk { .. } | Self::Damage { .. } | Self::Remove { .. } => true,
            Self::Crash { .. }
            | Self::CrashInDiskJob { .. }
            | Self::Split { .. }
            | Self::Delay { .. }
            | Self::WrongClock { .. }
            | Self::PassTime(_)
            | Self::Stop { .. }
            | Self::Join { .. }
            | Self::FillDisk { .. }
            | Self::HideFromLeader { .. }
            | Self::StartLog
            | Self::StopLog => false,
        }
    }

    /// The only node that it happens to, if there is just one.
    pub fn node(&self) -> Option<NodeId> {
        match self {
            Self::Crash { node, .. }
            | Self::CrashInDiskJob { node, .. }
            | Self::ChangeDisk { node, .. }
            | Self::Damage { node, .. }
            | Self::WrongClock { node, .. }
            | Self::Stop { node, .. }
            | Self::Join { node }
            | Self::Remove { node }
            | Self::FillDisk { node, .. }
            | Self::HideFromLeader { node, .. } => Some(*node),
            Self::Split { .. }
            | Self::Delay { .. }
            | Self::PassTime(_)
            | Self::StartLog
            | Self::StopLog => None,
        }
    }

    pub fn is_about_the_log(&self) -> bool {
        matches!(self, Self::StartLog | Self::StopLog)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Crash {
    pub kind: CrashKind,
    /// How long the node then stays away.
    #[serde(with = "millis")]
    pub down: Duration,
}

impl Fault {
    pub fn end(&self) -> Duration {
        self.at
            + match &self.event {
                Event::Crash { crash, .. }
                | Event::CrashInDiskJob { crash, .. }
                | Event::ChangeDisk { crash, .. } => crash.down,
                Event::Stop { down, .. } => *down,
                Event::Split { lasts, .. }
                | Event::Delay { lasts, .. }
                | Event::WrongClock { lasts, .. }
                | Event::FillDisk { lasts, .. }
                | Event::HideFromLeader { lasts, .. } => *lasts,
                Event::Damage { .. }
                | Event::PassTime(_)
                | Event::Join { .. }
                | Event::Remove { .. }
                | Event::StartLog
                | Event::StopLog => Duration::ZERO,
            }
    }
}

/// In order of time. Many faults come soon after another, because it takes several at once to
/// expose most mistakes.
pub fn draw(seed: u64) -> Vec<Fault> {
    draw_for(&NODES, AWAY, seed)
}

pub fn draw_for_five(seed: u64) -> Vec<Fault> {
    draw_for(&FIVE, LONG_AWAY, seed)
}

fn draw_for(nodes: &[NodeId], away: u64, seed: u64) -> Vec<Fault> {
    let dice = Dice::new(seed);
    // Only one clock may be wrong, because two that agree would pass for right.
    let wrong_clock = *dice.pick(&NODES);
    let mut faults = Vec::new();
    let mut at = dice.millis(0..5_000);
    while at < LAST {
        let events = draw_events(&dice, nodes, away, wrong_clock);
        faults.extend(events.into_iter().map(|event| Fault { at, event }));
        let soon = dice.percent(40);
        at += dice.millis(if soon { 0..300 } else { 300..4_000 });
    }
    faults
}

/// Everything that can go wrong with six nodes, the last of which joins on the way. Hours pass now
/// and then, and mostly a whole day, because nothing is deleted before that.
///
/// The permanent faults come one after another. Each run decides how long they have to wait.
pub fn draw_everything(seed: u64) -> Vec<Fault> {
    let dice = Dice::new(seed.rotate_left(48));
    let mut faults = draw_for(&SIX, LONG_AWAY, seed);
    let mut add = |at, event| faults.push(Fault { at, event });
    let last = LAST.as_millis() as u64;
    add(dice.millis(0..last), Event::Join { node: SIX[5] });

    let clocks_disagree = dice.percent(30);
    if clocks_disagree {
        for event in disagreeing_clocks(&dice) {
            add(Duration::ZERO, event);
        }
    }
    let mut at = dice.millis(2_000..5_000);
    while at < LAST {
        add(at, Event::PassTime(draw_hours(&dice)));
        at += dice.millis(500..4_000);
    }
    for _ in 0..dice.number(1..5) {
        let node = *dice.pick(&SIX);
        let lasts = dice.millis(1_000..8_000);
        let event = match dice.number(0..3) {
            0 => Event::Stop { node, down: lasts },
            1 => Event::FillDisk { node, lasts },
            _ => Event::HideFromLeader { node, lasts },
        };
        add(dice.millis(0..last), event);
    }

    let (mut disks, mut is_complete) = (0, true);
    let mut at = dice.millis(1_000..4_000);
    while at < LAST {
        let node = *dice.pick(&SIX);
        let event = match dice.number(0..100) {
            0..15 if is_complete => {
                is_complete = false;
                // Of three clocks that disagree, two would be left.
                let nodes = if clocks_disagree { &FIVE[3..] } else { &FIVE };
                let node = *dice.pick(nodes);
                Event::Remove { node }
            }
            0..50 => {
                disks += 1;
                let crash = draw_crash(&dice, LONG_AWAY);
                Event::ChangeDisk {
                    node,
                    disk: disks,
                    crash,
                }
            }
            _ => Event::Damage {
                node,
                chosen: dice.number(0..1 << 40),
            },
        };
        add(at, event);
        at += dice.millis(500..4_000);
    }
    faults.sort_by_key(|fault| fault.at);
    faults
}

/// Two that are as far apart as clocks may be, and one between them, for the whole run.
pub fn disagreeing_clocks(dice: &Dice) -> [Event; 2] {
    let fast = dice.number(0..3) as usize;
    [(NODES[fast], 4), (NODES[(fast + 1) % 3], -4)].map(|(node, hours)| {
        let lasts = LAST;
        Event::WrongClock { node, hours, lasts }
    })
}

pub fn draw_hours(dice: &Dice) -> Duration {
    Duration::from_mins(match dice.number(0..100) {
        0..15 => dice.number(1..60),
        15..30 => dice.number(60..12 * 60),
        _ => dice.number(24 * 60..25 * 60),
    })
}

/// The same faults, and in half of the runs one node also loses its disk, up to three times. It is
/// always the same node, because the metadata is only safe on two of the three.
pub fn draw_with_lost_disks(seed: u64) -> Vec<Fault> {
    lose_disks(&NODES, AWAY, seed, draw(seed))
}

pub fn draw_for_five_with_lost_disks(seed: u64) -> Vec<Fault> {
    lose_disks(&FIVE, LONG_AWAY, seed, draw_for_five(seed))
}

fn lose_disks(nodes: &[NodeId], away: u64, seed: u64, mut faults: Vec<Fault>) -> Vec<Fault> {
    let dice = Dice::new(!seed);
    if dice.percent(50) {
        let node = *dice.pick(nodes);
        let losses = 0..dice.number(1..4);
        let mut times: Vec<_> = losses.map(|_| dice.millis(0..20_000)).collect();
        times.sort();
        for (at, new) in times.into_iter().zip(1..) {
            // Now and then an earlier disk comes back.
            let disk = if dice.percent(20) {
                dice.number(0..u64::from(new)) as u32
            } else {
                new
            };
            let crash = draw_crash(&dice, away);
            let event = Event::ChangeDisk { node, disk, crash };
            faults.push(Fault { at, event });
        }
        faults.sort_by_key(|fault| fault.at);
    }
    faults
}

/// Also damages chunks of one node in half of the runs. If a node loses its disk, it is that one, so
/// the others keep good copies of everything.
pub fn draw_with_damage(seed: u64) -> Vec<Fault> {
    damage_chunks(&NODES, seed, draw_with_lost_disks(seed))
}

pub fn draw_for_five_with_damage(seed: u64) -> Vec<Fault> {
    damage_chunks(&FIVE, seed, draw_for_five_with_lost_disks(seed))
}

fn damage_chunks(nodes: &[NodeId], seed: u64, mut faults: Vec<Fault>) -> Vec<Fault> {
    let dice = Dice::new(!seed.rotate_left(24));
    if dice.percent(50) {
        let node = with_a_bad_disk(&faults).unwrap_or_else(|| *dice.pick(nodes));
        for _ in 0..dice.number(1..9) {
            let at = dice.millis(2_000..20_000);
            let chosen = dice.number(0..1 << 40);
            let event = Event::Damage { node, chosen };
            faults.push(Fault { at, event });
        }
        faults.sort_by_key(|fault| fault.at);
    }
    faults
}

/// The node that loses its disk or some of its chunks, if there is one.
pub fn with_a_bad_disk(faults: &[Fault]) -> Option<NodeId> {
    faults.iter().find_map(|fault| match fault.event {
        Event::ChangeDisk { node, .. } | Event::Damage { node, .. } => Some(node),
        Event::Crash { .. }
        | Event::CrashInDiskJob { .. }
        | Event::Split { .. }
        | Event::Delay { .. }
        | Event::WrongClock { .. }
        | Event::PassTime(_)
        | Event::Stop { .. }
        | Event::Join { .. }
        | Event::Remove { .. }
        | Event::FillDisk { .. }
        | Event::HideFromLeader { .. }
        | Event::StartLog
        | Event::StopLog => None,
    })
}

pub const LOG_STARTS: Fault = Fault {
    at: Duration::ZERO,
    event: Event::StartLog,
};

pub const LOG_AWAY: Fault = Fault {
    at: Duration::ZERO,
    event: Event::StopLog,
};

/// Half of the runs also have a log.
pub fn with_log(seed: u64, mut faults: Vec<Fault>) -> Vec<Fault> {
    if let Some(log) = draw_log(seed) {
        faults.extend(log);
        faults.sort_by_key(|fault| fault.at);
    }
    faults
}

/// For half of the seeds. The log always works, is away from the start, stops halfway for good, or
/// comes and goes, each for one of eight seeds in a row.
pub fn draw_log(seed: u64) -> Option<Vec<Fault>> {
    let dice = Dice::new(seed.rotate_left(52));
    let start = |at| Fault {
        at,
        event: Event::StartLog,
    };
    let stop = |at| Fault {
        at,
        event: Event::StopLog,
    };
    match seed % 8 {
        0 => Some(vec![LOG_STARTS]),
        1 => Some(vec![LOG_AWAY]),
        2 => {
            let halfway = dice.millis(8_000..18_000);
            Some(vec![LOG_STARTS, stop(halfway)])
        }
        3 => {
            let mut changes = vec![LOG_STARTS];
            let mut at = dice.millis(2_000..6_000);
            while at < LAST {
                let back = at + dice.millis(500..5_000);
                changes.extend([stop(at), start(back)]);
                at = back + dice.millis(500..5_000);
            }
            Some(changes)
        }
        _ => None,
    }
}

fn draw_events(dice: &Dice, nodes: &[NodeId], away: u64, wrong_clock: NodeId) -> Vec<Event> {
    const LASTS: Range<u64> = 100..6_000;
    let node = *dice.pick(nodes);
    let others = nodes.iter().copied().filter(|other| *other != node);
    let others: Vec<_> = others.collect();
    let other = *dice.pick(&others);
    match dice.number(0..100) {
        0..25 => vec![Event::Crash {
            node,
            crash: draw_crash(dice, away),
        }],
        25..45 => vec![Event::CrashInDiskJob {
            node,
            calls: dice.number(0..400),
            crash: draw_crash(dice, away),
        }],
        // The power fails for all of them.
        45..53 => {
            let crash = |node| Event::Crash {
                node,
                crash: Crash {
                    kind: CrashKind::PowerCut,
                    down: dice.millis(0..1_000),
                },
            };
            nodes.iter().copied().map(crash).collect()
        }
        53..65 => vec![Event::Split {
            links: vec![(node, other)],
            lasts: dice.millis(LASTS),
        }],
        65..78 => vec![Event::Split {
            links: others
                .iter()
                .flat_map(|other| [(node, *other), (*other, node)])
                .collect(),
            lasts: dice.millis(LASTS),
        }],
        78..88 => vec![Event::WrongClock {
            node: wrong_clock,
            hours: *dice.pick(&[-13, -6, 6, 13]),
            lasts: dice.millis(LASTS),
        }],
        _ => vec![Event::Delay {
            nodes: (node, other),
            up_to: dice.millis(50..3_000),
            lasts: dice.millis(LASTS),
        }],
    }
}

fn draw_crash(dice: &Dice, away: u64) -> Crash {
    Crash {
        kind: *dice.pick(&[CrashKind::Kill, CrashKind::PowerCut]),
        down: dice.millis(0..away),
    }
}
