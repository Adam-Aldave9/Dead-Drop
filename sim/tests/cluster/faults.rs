use std::{ops::Range, time::Duration};

use reel_sim::{CrashKind, dice::Dice, millis};
use reel_types::NodeId;
use serde::{Deserialize, Serialize};

use crate::nodes::{FIVE, NODES};

/// No fault comes after this.
const LAST: Duration = Duration::from_secs(20);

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
                Event::Crash { crash, .. } | Event::CrashInDiskJob { crash, .. } => crash.down,
                Event::Split { lasts, .. }
                | Event::Delay { lasts, .. }
                | Event::WrongClock { lasts, .. } => *lasts,
            }
    }
}

/// In order of time. Many faults come soon after another, because it takes several at once to
/// expose most mistakes.
pub fn draw(seed: u64) -> Vec<Fault> {
    draw_for(&NODES, 3_000, seed)
}

/// Some nodes stay away for long enough to be marked Down.
pub fn draw_for_five(seed: u64) -> Vec<Fault> {
    draw_for(&FIVE, 9_000, seed)
}

/// `away` is the most milliseconds that a node stays away after a crash.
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
