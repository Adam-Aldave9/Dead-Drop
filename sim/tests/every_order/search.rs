use std::{
    collections::{HashMap, hash_map::Entry},
    fmt::Write,
    iter::successors,
    sync::Mutex,
};

use video_sim::runs::on_every_core;

use crate::model::{Model, State};

/// More than there are cores, so that they rarely wait for each other.
const SHARDS: u128 = 251;
const STATES_AT_ONCE: usize = 200;
/// Stands for the state before the first one.
const NONE: u128 = 0;

/// Tries all events in every state that they lead to. Returns how many states there are, or the
/// shortest way to one that is not safe.
pub fn search(model: &Model, check: impl Fn(&State) + Sync) -> Result<usize, String> {
    let search = Search {
        model,
        before: (0..SHARDS).map(|_| Mutex::default()).collect(),
    };
    let mut states: Vec<_> = model
        .starts()
        .iter()
        .map(|start| model.simplify(start))
        .collect();
    states.retain(|start| search.is_new(start, NONE));
    while !states.is_empty() {
        states = search.step(&states, &check);
        let not_safe = states.iter().filter(|state| !state.is_safe());
        if let Some(end) = not_safe.map(State::number).min() {
            return Err(search.way_to(end));
        }
    }
    let shards = search.before.iter();
    Ok(shards.map(|shard| shard.lock().unwrap().len()).sum())
}

struct Search<'a> {
    model: &'a Model,
    /// The number of every state so far, with that of a state before it.
    before: Vec<Mutex<HashMap<u128, u128>>>,
}

impl Search<'_> {
    /// Returns the new states that are one event away from these.
    fn step(&self, states: &[State], check: &(impl Fn(&State) + Sync)) -> Vec<State> {
        let found = Mutex::new(Vec::new());
        let parts: Vec<_> = states.chunks(STATES_AT_ONCE).collect();
        on_every_core(&parts, |states| {
            let mut new = Vec::new();
            for state in *states {
                check(state);
                self.model.next(state, |_, next| {
                    if next == *state {
                        return;
                    }
                    let next = self.model.simplify(&next);
                    if self.is_new(&next, state.number()) {
                        new.push(next);
                    }
                });
            }
            found.lock().unwrap().append(&mut new);
        });
        found.into_inner().unwrap()
    }

    fn is_new(&self, state: &State, before: u128) -> bool {
        let number = state.number();
        match self.shard(number).lock().unwrap().entry(number) {
            Entry::Occupied(_) => false,
            Entry::Vacant(entry) => {
                entry.insert(before);
                true
            }
        }
    }

    fn shard(&self, number: u128) -> &Mutex<HashMap<u128, u128>> {
        &self.before[(number % SHARDS) as usize]
    }

    /// The search renames nodes at every step. This follows its states from the first one, and
    /// looks for the same events with names that stay.
    fn way_to(&self, end: u128) -> String {
        let before = |number: &u128| {
            let before = self.shard(*number).lock().unwrap()[number];
            (before != NONE).then_some(before)
        };
        let mut numbers: Vec<_> = successors(Some(end), before).collect();
        numbers.reverse();

        let model = self.model;
        let mut starts = model.starts().into_iter();
        let start = starts.find(|start| model.simplify(start).number() == numbers[0]);
        let mut state = start.unwrap();
        let mut renamed = model.simplify(&state);
        let mut way = format!("at first: {state}");
        for (step, number) in numbers.into_iter().enumerate().skip(1) {
            let mut found = None;
            model.next(&renamed, |_, next| {
                let next = model.simplify(&next);
                if next.number() == number {
                    found = Some(next);
                }
            });
            renamed = found.unwrap();

            let mut found = None;
            model.next(&state, |event, next| {
                if found.is_none() && model.is_same(&next, &renamed) {
                    found = Some((event, next));
                }
            });
            let (event, next) = found.unwrap();
            state = next;
            write!(way, "\n{step}. {event}: {state}").unwrap();
        }
        way
    }
}
