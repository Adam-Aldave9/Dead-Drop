//! What can happen to one chunk on five nodes.
//!
//! Every event may also not happen, which covers lost messages, full disks and nodes that are
//! down. The chunk is live if any video uses it. Each time a node decides, it may take the chunk for
//! hot or for cool, which covers every wrong or old hot list.

use std::{
    array,
    cmp::Reverse,
    collections::{BTreeSet, HashSet},
    fmt,
    time::Duration,
};

use video_storage::{Answers, Decision, Knowledge, List, Mistake, decide};
use video_types::{Epoch, GarbageLimits, Heat, NodeId};

pub const NODES: usize = 5;
const MAPS: usize = 3;
const UPLOADS: usize = 2;

/// The limits, in ticks. As with the real ones, one upload and a list together end before a copy
/// counts as unused, but two uploads one after the other do not.
const UPLOAD: u8 = 2;
const LIST: u8 = 1;
const UNUSED: u8 = 3;

/// One bit for each node.
pub type Nodes = u8;

pub struct Model {
    /// The homes in each map. The maps follow each other in this order.
    homes: Vec<Homes>,
    /// What each node is in each map. Nodes with the same role are interchangeable, and have places
    /// next to each other.
    roles: [[Role; MAPS]; NODES],
    /// Every set of nodes, at the place that its bits give.
    sets: Vec<BTreeSet<NodeId>>,
    /// How many uploads can overlap.
    uploads: usize,
    limits: GarbageLimits,
    mistake: Option<Mistake>,
    /// The questions whose answers can still change what a node does.
    useful: HashSet<(usize, u8, Question)>,
}

struct Homes {
    cool: Vec<NodeId>,
    /// All of these, and those that a chunk has only while it is hot.
    hot: Vec<NodeId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    Other,
    HomeWhileHot,
    Home,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct State {
    nodes: [Node; NODES],
    uploads: [Option<Upload>; UPLOADS],
    live: bool,
    /// Whether the chunk was not live at some moment since the last tick. A list from that moment
    /// is still young enough to sweep with.
    was_dead: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Node {
    map: u8,
    /// How long no upload has used its copy. Stops at `UNUSED`.
    copy: Option<u8>,
    question: Option<Question>,
}

/// What a node has asked the homes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Question {
    map: u8,
    /// How long no upload had used the copy then. `None` if one has used it since.
    unused: Option<u8>,
    yes: Nodes,
}

/// An upload that the gateway has heard about from at least one node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Upload {
    age: u8,
    confirmed: Confirmed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Confirmed {
    On(u8),
    Enough,
}

#[derive(Debug, Clone, Copy)]
pub enum Event {
    Tick,
    Delete,
    Commit {
        upload: usize,
    },
    /// An upload stores or confirms the chunk. If it has no number, the gateway never hears of it.
    Use {
        node: usize,
        upload: Option<usize>,
    },
    /// If the node had deleted its copy, that is back, because a deletion is not synced.
    Crash {
        node: usize,
    },
    NextMap {
        node: usize,
    },
    Decide {
        node: usize,
        list: Newest,
        heat: Heat,
        decision: Decision,
    },
}

/// What the newest list of a node says about the chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Newest {
    /// It may have any age, because nothing is swept with it.
    Live,
    Dead,
    DeadButOld,
}

impl Newest {
    const ALL: [Self; 3] = [Self::Live, Self::Dead, Self::DeadButOld];
}

const HEATS: [Heat; 2] = [Heat::Hot, Heat::Cool];

impl Model {
    /// `homes` holds the homes in each map. While the chunk is hot, `more` are homes as well.
    pub fn new(homes: &[Nodes], more: Nodes, uploads: usize, mistake: Option<Mistake>) -> Self {
        let mut roles: [_; NODES] = array::from_fn(|node| {
            array::from_fn(|map| match homes.get(map) {
                Some(homes) if contains(*homes, node) => Role::Home,
                Some(_) if contains(more, node) => Role::HomeWhileHot,
                Some(_) | None => Role::Other,
            })
        });
        roles.sort_unstable_by_key(|role| Reverse(*role));
        let ids = |is_in: &dyn Fn(usize) -> bool| -> Vec<_> {
            (0..NODES)
                .filter(|node| is_in(*node))
                .map(node_id)
                .collect()
        };
        let mut model = Self {
            homes: (0..homes.len())
                .map(|map| Homes {
                    cool: ids(&|node| roles[node][map] == Role::Home),
                    hot: ids(&|node| roles[node][map] != Role::Other),
                })
                .collect(),
            roles,
            sets: (0..1 << NODES)
                .map(|set| BTreeSet::from_iter(ids(&|node| contains(set, node))))
                .collect(),
            uploads,
            limits: limits(),
            mistake,
            useful: HashSet::new(),
        };
        model.useful = model.useful_questions();
        model
    }

    /// Every choice of at least two nodes that have an old copy.
    pub fn starts(&self) -> Vec<State> {
        let choices = (0..1 << NODES).filter(|copies: &Nodes| copies.count_ones() >= 2);
        let starts = choices.map(|copies| State {
            nodes: array::from_fn(|node| Node {
                map: 0,
                copy: contains(copies, node).then_some(UNUSED),
                question: None,
            }),
            uploads: [None; UPLOADS],
            live: true,
            was_dead: false,
        });
        starts.collect()
    }

    /// Passes on everything that can happen next.
    pub fn next(&self, state: &State, mut found: impl FnMut(Event, State)) {
        let mut found = |event, next| found(event, self.with_answers(next));

        found(Event::Tick, state.after_a_tick());
        if state.live {
            let mut next = *state;
            next.live = false;
            next.was_dead = true;
            found(Event::Delete, next);
        }
        for upload in 0..self.uploads {
            if state.uploads[upload].is_some_and(|upload| upload.confirmed == Confirmed::Enough) {
                let mut next = *state;
                next.live = true;
                next.uploads[upload] = None;
                found(Event::Commit { upload }, next);
            }
        }
        for node in 0..NODES {
            let mut next = *state;
            next.nodes[node].use_copy();
            found(Event::Use { node, upload: None }, next);
            for upload in 0..self.uploads {
                if let Some(confirmed) = Upload::confirm(state.uploads[upload], node) {
                    let mut next = next;
                    next.uploads[upload] = Some(confirmed);
                    let upload = Some(upload);
                    found(Event::Use { node, upload }, next);
                }
            }

            let mut next = *state;
            next.nodes[node].copy = Some(0);
            next.nodes[node].question = None;
            found(Event::Crash { node }, next);

            if usize::from(state.nodes[node].map) + 1 < self.homes.len() {
                let mut next = *state;
                next.nodes[node].map += 1;
                found(Event::NextMap { node }, next);
            }

            for list in Newest::ALL {
                if list == Newest::Dead && !state.was_dead {
                    continue;
                }
                for heat in HEATS {
                    let decision = self.decide(node, state.nodes[node], list, heat);
                    let mut next = *state;
                    next.carry_out(node, decision);
                    let event = Event::Decide {
                        node,
                        list,
                        heat,
                        decision,
                    };
                    found(event, next);
                }
            }
        }
    }

    /// Whether the chunk ends up on every home and nowhere else, or is gone if it is not live,
    /// once nothing goes wrong any more. With too few homes, other nodes may keep a copy.
    pub fn heals(&self, state: &State) -> bool {
        HEATS.iter().all(|heat| self.heals_while(*heat, state))
    }

    fn heals_while(&self, heat: Heat, state: &State) -> bool {
        let last = self.homes.len() - 1;
        let mut state = *state;
        for node in &mut state.nodes {
            node.map = last as u8;
        }
        let list = if state.live {
            Newest::Live
        } else {
            Newest::Dead
        };
        let until_unused_and_asked = UNUSED + 2;
        for _ in 0..until_unused_and_asked {
            for node in 0..NODES {
                let decision = self.decide(node, state.nodes[node], list, heat);
                state.carry_out(node, decision);
                state = self.with_answers(state);
            }
            state = state.after_a_tick();
        }
        (0..NODES).all(|node| {
            let has_copy = state.nodes[node].copy.is_some();
            let homes = self.homes[last].of(heat);
            let is_home = homes.contains(&node_id(node));
            let may_stay = state.live && !is_home && homes.len() < 3;
            has_copy == (state.live && is_home) || may_stay
        })
    }

    fn decide(&self, node: usize, knows: Node, list: Newest, heat: Heat) -> Decision {
        let (age, live) = match list {
            Newest::Live => (LIST, true),
            Newest::Dead => (LIST - 1, false),
            Newest::DeadButOld => (LIST, false),
        };
        let answers = knows
            .question
            .zip(knows.copy)
            .map(|(question, copy)| Answers {
                epoch: epoch(question.map),
                asked_ago: ticks(question.unused.map_or(copy + 1, |unused| copy - unused)),
                yes: &self.sets[usize::from(question.yes)],
            });
        let chunk = Knowledge {
            node: node_id(node),
            epoch: epoch(knows.map),
            homes: self.homes[usize::from(knows.map)].of(heat),
            unused_for: knows.copy.map(ticks),
            list: Some(List {
                age: ticks(age),
                live,
            }),
            answers,
        };
        match self.mistake {
            None => decide(&chunk, &self.limits),
            Some(mistake) => mistake.decide(&chunk, &self.limits),
        }
    }

    /// Every home answers as soon as it can. Without its answer, a node can only delete less. So can
    /// one that asked only the homes of a cool chunk, and here it always asks those of a hot one.
    ///
    /// Forgets the questions that no longer matter, which leaves far fewer states.
    fn with_answers(&self, mut state: State) -> State {
        for asker in 0..NODES {
            let Node { map, question, .. } = state.nodes[asker];
            let Some(mut question) = question else {
                continue;
            };
            let asked = Question { yes: 0, ..question };
            if !self.useful.contains(&(asker, map, asked)) {
                state.nodes[asker].question = None;
                continue;
            }
            for home in 0..NODES {
                let Node { map, copy, .. } = state.nodes[home];
                let is_home = self.roles[home][usize::from(question.map)] != Role::Other;
                if is_home && map == question.map && copy.is_some() {
                    question.yes |= 1 << home;
                }
            }
            state.nodes[asker].question = Some(question);
        }
        state
    }

    fn useful_questions(&self) -> HashSet<(usize, u8, Question)> {
        let maps = self.homes.len() as u8;
        let mut useful = HashSet::new();
        for node in 0..NODES {
            for map in 0..maps {
                for asked_in in 0..=map {
                    for unused in (0..=UNUSED).map(Some).chain([None]) {
                        let question = Question {
                            map: asked_in,
                            unused,
                            yes: 0,
                        };
                        if (map..maps).any(|map| self.is_useful(node, map, question)) {
                            useful.insert((node, map, question));
                        }
                    }
                }
            }
        }
        useful
    }

    /// Whether any answers can make a difference while the node has this map, now or after an
    /// upload has used the copy.
    fn is_useful(&self, node: usize, map: u8, question: Question) -> bool {
        let differs = |copy, unused, yes| {
            let copy = Some(copy);
            let question = Some(Question {
                unused,
                yes,
                ..question
            });
            let with = Node {
                map,
                copy,
                question,
            };
            let without = Node {
                question: None,
                ..with
            };
            let mut lists = Newest::ALL.into_iter();
            lists.any(|list| {
                HEATS.iter().any(|heat| {
                    let decide = |knows| self.decide(node, knows, list, *heat);
                    decide(with) != decide(without)
                })
            })
        };
        (0..1 << NODES).any(|yes| {
            let first = question.unused.unwrap_or(0);
            (first..=UNUSED).any(|copy| differs(copy, question.unused, yes))
                || (0..=UNUSED).any(|copy| differs(copy, None, yes))
        })
    }

    /// Sorts interchangeable nodes and uploads, so that most states that differ only in their names
    /// become one.
    pub fn simplify(&self, state: &State) -> State {
        let mut said_yes = [0; NODES];
        for question in state.nodes.iter().filter_map(|node| node.question) {
            for (node, count) in said_yes.iter_mut().enumerate() {
                *count += u32::from(question.yes >> node & 1);
            }
        }
        let keys: [_; NODES] = array::from_fn(|node| {
            let answers = state.nodes[node]
                .question
                .map_or(0, |asked| asked.yes.count_ones());
            let mut key = state.nodes[node].number();
            for digit in [answers, said_yes[node], state.confirmed_on(node)] {
                key = key << 3 | digit;
            }
            (Reverse(self.roles[node]), key)
        });
        let mut order = array::from_fn(|node| node);
        order.sort_unstable_by_key(|&node: &usize| keys[node]);
        self.reorder(state, &order)
    }

    /// Whether the states differ only in the names of interchangeable nodes and uploads.
    pub fn is_same(&self, state: &State, other: &State) -> bool {
        let digit = |code, place| code / NODES.pow(place as u32) % NODES;
        let codes = 0..NODES.pow(NODES as u32);
        let mut orders = codes.map(|code| array::from_fn(|place| digit(code, place)));
        orders.any(|order: [usize; NODES]| {
            (0..NODES).all(|node| order.contains(&node))
                && (0..NODES).all(|place| self.roles[place] == self.roles[order[place]])
                && self.reorder(state, &order) == *other
        })
    }

    /// `order` says which node comes to each place.
    fn reorder(&self, state: &State, order: &[usize; NODES]) -> State {
        let mut places = [0; NODES];
        for (place, node) in (0..).zip(order) {
            places[*node] = place;
        }
        let mut next = *state;
        for (place, node) in order.iter().enumerate() {
            next.nodes[place] = state.nodes[*node];
            if let Some(question) = &mut next.nodes[place].question {
                let mut yes = 0;
                for (node, place) in places.iter().enumerate() {
                    yes |= (question.yes >> node & 1) << place;
                }
                question.yes = yes;
            }
        }
        for upload in next.uploads.iter_mut().flatten() {
            if let Confirmed::On(node) = &mut upload.confirmed {
                *node = places[usize::from(*node)];
            }
        }
        next.uploads[..self.uploads].sort_unstable();
        next
    }
}

impl Homes {
    fn of(&self, heat: Heat) -> &[NodeId] {
        match heat {
            Heat::Hot => &self.hot,
            Heat::Cool => &self.cool,
        }
    }
}

impl State {
    pub fn is_safe(&self) -> bool {
        !self.live || self.copies() >= 2
    }

    fn copies(&self) -> usize {
        self.nodes.iter().filter(|node| node.copy.is_some()).count()
    }

    fn carry_out(&mut self, node: usize, decision: Decision) {
        let has_source = self.copies() > 0;
        let node = &mut self.nodes[node];
        match decision {
            Decision::Keep => {}
            Decision::Fetch => node.copy = has_source.then_some(UNUSED),
            Decision::Ask => {
                node.question = Some(Question {
                    map: node.map,
                    unused: node.copy,
                    yes: 0,
                });
            }
            Decision::Delete => {
                node.copy = None;
                node.question = None;
            }
        }
    }

    fn after_a_tick(&self) -> Self {
        let mut next = *self;
        for node in &mut next.nodes {
            node.copy = node.copy.map(|unused| UNUSED.min(unused + 1));
        }
        for upload in &mut next.uploads {
            *upload = upload.filter(|upload| upload.age < UPLOAD);
            if let Some(upload) = upload {
                upload.age += 1;
            }
        }
        next.was_dead = !self.live;
        next
    }

    /// One bit for each upload that has heard only from this node.
    fn confirmed_on(&self, node: usize) -> u32 {
        let on_node = Confirmed::On(node as u8);
        self.uploads.iter().fold(0, |bits, upload| {
            let is_on_node = upload.is_some_and(|upload| upload.confirmed == on_node);
            bits << 1 | u32::from(is_on_node)
        })
    }

    /// A different number for every state, and never 0.
    pub fn number(&self) -> u128 {
        let mut number = 1 << 2 | u128::from(self.live) << 1 | u128::from(self.was_dead);
        for node in &self.nodes {
            let yes = node.question.map_or(0, |question| question.yes);
            number = number << 16 | u128::from(node.number()) << 5 | u128::from(yes);
        }
        for upload in &self.uploads {
            let digit = match upload {
                None => 0,
                Some(Upload { age, confirmed }) => match confirmed {
                    Confirmed::On(node) => (age + 1) << 3 | node,
                    Confirmed::Enough => (age + 1) << 3 | 7,
                },
            };
            number = number << 5 | u128::from(digit);
        }
        number
    }
}

impl Node {
    fn use_copy(&mut self) {
        self.copy = Some(0);
        if let Some(question) = &mut self.question {
            question.unused = None;
        }
    }

    /// Leaves out who has said yes.
    fn number(&self) -> u32 {
        let copy = self.copy.map_or(0, |unused| unused + 1);
        let question = self.question.map_or(0, |question| {
            let unused = question.unused.map_or(0, |unused| unused + 1);
            1 | question.map << 1 | unused << 3
        });
        u32::from(self.map) << 9 | u32::from(copy) << 6 | u32::from(question)
    }
}

impl Upload {
    /// Returns `None` if the gateway learns nothing new.
    fn confirm(upload: Option<Self>, node: usize) -> Option<Self> {
        let on_node = Confirmed::On(node as u8);
        match upload {
            None => Some(Self {
                age: 0,
                confirmed: on_node,
            }),
            Some(Self { age, confirmed }) => match confirmed {
                Confirmed::On(_) if confirmed != on_node => Some(Self {
                    age,
                    confirmed: Confirmed::Enough,
                }),
                Confirmed::On(_) | Confirmed::Enough => None,
            },
        }
    }
}

pub fn contains(nodes: Nodes, node: usize) -> bool {
    nodes >> node & 1 == 1
}

fn node_id(node: usize) -> NodeId {
    NodeId::new(node as u64)
}

fn epoch(map: u8) -> Epoch {
    Epoch::new(map.into())
}

fn ticks(count: u8) -> Duration {
    Duration::from_secs(count.into())
}

/// All ages are whole ticks, so a list that may be half a tick old is as good as one that may be
/// almost a tick old. An upload can still commit after its last tick.
fn limits() -> GarbageLimits {
    GarbageLimits::new(ticks(LIST) / 2, ticks(UPLOAD), ticks(UNUSED)).unwrap()
}

pub fn name(node: usize) -> char {
    char::from(b'A' + node as u8)
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Tick => write!(f, "a third of the 24 hours passes"),
            Self::Delete => write!(f, "the last video with the chunk is deleted"),
            Self::Commit { upload } => write!(f, "upload {upload} commits"),
            Self::Use { node, upload } => {
                write!(
                    f,
                    "an upload stores or confirms the chunk on {}",
                    name(node)
                )?;
                match upload {
                    Some(upload) => write!(f, ", and upload {upload} hears of it"),
                    None => write!(f, ", but never hears of it"),
                }
            }
            Self::Crash { node } => write!(f, "{} crashes", name(node)),
            Self::NextMap { node } => write!(f, "{} gets the next map", name(node)),
            Self::Decide {
                node,
                list,
                heat,
                decision,
            } => {
                let list = match list {
                    Newest::Live => "with the chunk",
                    Newest::Dead => "without the chunk",
                    Newest::DeadButOld => "without the chunk that is too old",
                };
                write!(
                    f,
                    "{} has a list {list}, takes it for {heat:?} and decides to {decision:?}",
                    name(node)
                )
            }
        }
    }
}

/// Each copy has the number of ticks for which no upload has used it.
impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", if self.live { "live" } else { "dead" })?;
        for (node, Node { copy, .. }) in self.nodes.iter().enumerate() {
            let unused = copy.map_or("-".to_owned(), |unused| unused.to_string());
            write!(f, " {}{unused}", name(node))?;
        }
        Ok(())
    }
}
