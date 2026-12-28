use video_types::{Event, PlaybackEvent};

use crate::Gateway;

/// What a simulation can make a gateway do wrong, to show that it would notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mistake {
    /// Sends no segment before the event log has stored that it was sent.
    WaitForLog,
}

impl Gateway {
    pub(crate) async fn wait_for_log(&self, event: &PlaybackEvent) {
        if self.mistake == Some(Mistake::WaitForLog)
            && let (Some(events), Ok(bytes)) = (&self.events, event.to_bytes())
        {
            // The viewer has waited, whether the log has it or not.
            let _ = events
                .publish(PlaybackEvent::TOPIC, event.target(), bytes)
                .await;
        }
    }
}
