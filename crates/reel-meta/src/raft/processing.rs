use std::{error::Error, time::Duration};

use reel_types::{CommandSet, RequestId};
use tracing::{debug, info};

use super::{RaftMetadata, RaftMetadataError};
use crate::State;

const EVERY: Duration = Duration::from_secs(1);

impl RaftMetadata {
    /// While this node leads, starts the processing of videos that were saved without a first job,
    /// because a metadata node did not know jobs yet. It can be dropped at any time.
    pub async fn process_older_videos(&self) -> ! {
        loop {
            self.env.clock.sleep(EVERY).await;
            if let Err(error) = self.start_missing_processing().await {
                let error = &error as &dyn Error;
                debug!(error, "cannot start the processing of an older video yet");
            }
        }
    }

    async fn start_missing_processing(&self) -> Result<(), RaftMetadataError> {
        if self.leading_term().is_err() || !self.all_know(CommandSet::JOBS) {
            return Ok(());
        }
        // Each round starts one or finds that its last video was deleted, so this ends.
        while let Some(original) = self.state.read(State::unprocessed) {
            let request_id = RequestId::from_bytes(self.env.random_bytes());
            let outcome = self.start_processing(request_id, original).await?;
            info!(%original, ?outcome, "started the processing of an older video");
        }
        Ok(())
    }
}
