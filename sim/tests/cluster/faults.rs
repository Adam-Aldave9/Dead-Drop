use std::{ops::Range, time::Duration};

use reel_sim::{CrashKind, dice::Dice, millis};
use reel_types::NodeId;
use serde::{Deserialize, Serialize};

use crate::nodes::{FIVE, NODES};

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
                Event::Damage { .. } => Duration::ZERO,
                Event::Split { lasts, .. }
                | Event::Delay { lasts, .. }
                | Event::WrongClock { lasts, .. } => *lasts,
                Event::PassTime(_) => Duration::ZERO,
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
        | Event::PassTime(_) => None,
    })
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
