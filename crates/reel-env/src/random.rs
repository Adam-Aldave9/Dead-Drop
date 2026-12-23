use rand::Rng;

pub trait Random: Send + Sync {
    fn fill(&self, bytes: &mut [u8]);
}

pub(crate) struct SystemRandom;

impl Random for SystemRandom {
    fn fill(&self, bytes: &mut [u8]) {
        rand::rng().fill_bytes(bytes);
    }
}
