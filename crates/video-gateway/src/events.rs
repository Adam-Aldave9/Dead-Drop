//! Tells the event log what viewers are sent and what they play.

use std::error::Error;

use axum::http::HeaderMap;
use tracing::warn;
use video_types::{Event, PlaybackEvent, SessionId, api::SESSION_HEADER};

use crate::Gateway;

pub(crate) fn session(headers: &HeaderMap) -> Option<SessionId> {
    headers.get(SESSION_HEADER)?.to_str().ok()?.parse().ok()
}

impl Gateway {
    /// Never waits and never fails, so that no viewer notices a lost event log.
    pub(crate) fn offer(&self, event: &PlaybackEvent) {
        let Some(events) = &self.events else {
            return;
        };
        match event.to_bytes() {
            Ok(bytes) => events.offer(PlaybackEvent::TOPIC, event.target(), bytes),
            Err(error) => {
                let error = &error as &dyn Error;
                warn!(error, "a playback event is lost");
            }
        }
    }
}
