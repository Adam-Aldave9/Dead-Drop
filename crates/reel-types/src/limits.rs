use std::time::Duration;

const HOUR: Duration = Duration::from_secs(60 * 60);

/// Keeps garbage collection away from every chunk that an upload still relies on.
///
/// An upload confirms its chunks at most `upload` before its video commits, and a list that a node
/// asked for before the commit is used for at most `list`. A copy that was confirmed must therefore
/// stay for longer than both together. What is left covers leaders whose clocks disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GarbageLimits {
    list: Duration,
    upload: Duration,
    unused: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an unused chunk must be kept for longer than an upload and a list last together")]
pub struct InvalidGarbageLimits;

const USUAL: GarbageLimits = GarbageLimits {
    list: HOUR,
    upload: HOUR.saturating_mul(12),
    unused: HOUR.saturating_mul(24),
};
const _: () = assert!(USUAL.fit_together());

impl GarbageLimits {
    pub fn new(
        list: Duration,
        upload: Duration,
        unused: Duration,
    ) -> Result<Self, InvalidGarbageLimits> {
        let limits = Self {
            list,
            upload,
            unused,
        };
        limits
            .fit_together()
            .then_some(limits)
            .ok_or(InvalidGarbageLimits)
    }

    /// How old a list of live chunks may get before nothing is deleted with it any more.
    pub const fn list(&self) -> Duration {
        self.list
    }

    /// How long after its start an upload can still commit.
    pub const fn upload(&self) -> Duration {
        self.upload
    }

    /// How long no upload may have used a copy before it can be deleted.
    pub const fn unused(&self) -> Duration {
        self.unused
    }

    const fn fit_together(&self) -> bool {
        self.unused.as_nanos() > self.list.as_nanos() + self.upload.as_nanos()
    }
}

impl Default for GarbageLimits {
    fn default() -> Self {
        USUAL
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unused_chunk_must_outlast_an_upload_and_a_list() {
        let moment = Duration::from_nanos(1);
        let with = |unused| GarbageLimits::new(HOUR, HOUR * 12, unused);
        assert_eq!(with(HOUR * 13), Err(InvalidGarbageLimits));
        let limits = with(HOUR * 13 + moment).unwrap();
        assert_eq!(limits.list(), HOUR);
        assert_eq!(limits.upload(), HOUR * 12);
        assert_eq!(limits.unused(), HOUR * 13 + moment);
        let most = Duration::MAX;
        assert_eq!(
            GarbageLimits::new(most, most, most),
            Err(InvalidGarbageLimits)
        );
    }

    #[test]
    fn the_usual_limits_are_those_of_the_outline() {
        let usual = GarbageLimits::new(HOUR, HOUR * 12, HOUR * 24);
        assert_eq!(usual, Ok(GarbageLimits::default()));
    }
}
