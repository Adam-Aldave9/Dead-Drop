//! Choices that depend only on a seed.

use std::{ops::Range, time::Duration};

use video_env::{Env, sim::SimDisk};

pub struct Dice(Env);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Self(Env::simulated(seed, SimDisk::new()))
    }

    pub fn bytes<const N: usize>(&self) -> [u8; N] {
        self.0.random_bytes()
    }

    pub fn number(&self, range: Range<u64>) -> u64 {
        range.start + u64::from_le_bytes(self.bytes()) % (range.end - range.start)
    }

    pub fn millis(&self, range: Range<u64>) -> Duration {
        Duration::from_millis(self.number(range))
    }

    pub fn percent(&self, chance: u64) -> bool {
        self.number(0..100) < chance
    }

    pub fn pick<'a, T>(&self, choices: &'a [T]) -> &'a T {
        &choices[self.number(0..choices.len() as u64) as usize]
    }
}
