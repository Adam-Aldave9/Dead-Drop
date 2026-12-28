//! Both logs keep the same promises. The tests that need a real Kafka are ignored, because they
//! start one with Docker: `cargo test -p video-events --test contract -- --ignored`

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod broker;
mod kafka;
mod promises;

use std::{pin::Pin, sync::Arc, time::Duration};

use video_env::{Env, sim::SimDisk};
use video_events::{Faults, MemoryLog};
use video_types::EventLog;

type Log = Arc<dyn EventLog>;
type Promise = fn(Env, Log) -> Pin<Box<dyn Future<Output = ()>>>;

/// Makes a test of each promise for the log in memory, and a list of all for Kafka.
macro_rules! promises {
    ($($name:ident)*) => {
        const PROMISES: &[(&str, Promise)] = &[
            $((stringify!($name), |env, log| Box::pin(promises::$name(env, log)))),*
        ];

        $(#[test]
        fn $name() {
            in_memory(|env, log| Box::pin(promises::$name(env, log)));
        })*
    };
}

promises! {
    every_topic_has_its_partitions
    events_that_are_published_one_after_another_stay_in_order
    a_key_always_leads_to_the_same_partition
    an_event_can_go_to_a_chosen_partition
    offered_events_arrive
    a_reader_waits_for_the_next_event
    a_reader_with_an_unknown_offset_starts_with_the_oldest_event
    a_partition_that_does_not_exist_is_an_error
}

fn in_memory(promise: Promise) {
    let slow = Faults {
        longest_delay: Duration::from_millis(200),
        ..Faults::default()
    };
    for faults in [Faults::default(), slow] {
        let mut sim = video_sim::builder(1)
            .simulation_duration(Duration::from_secs(600))
            .build();
        let env = Env::simulated(1, SimDisk::new());
        sim.client("node", async move {
            let log = Arc::new(MemoryLog::new(env.clone(), faults));
            promise(env, log).await;
            Ok(())
        });
        sim.run().unwrap();
    }
}
