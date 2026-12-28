use std::{collections::BTreeMap, error::Error, time::Duration};

use tracing::{debug, info};
use video_types::{Command, CommandSet, Job, RequestId};

use super::{RaftMetadata, RaftMetadataError};
use crate::State;

const EVERY: Duration = Duration::from_secs(1);

impl RaftMetadata {
    /// While this node leads, starts the processing of videos that were saved without a first job,
    /// because a metadata node did not know jobs yet. It also renews the jobs that still wait for
    /// workers from before an update. It can be dropped at any time.
    pub async fn process_older_videos(&self) -> ! {
        loop {
            self.env.clock.sleep(EVERY).await;
            if let Err(error) = self.start_missing_processing().await {
                let error = &error as &dyn Error;
                debug!(error, "cannot start the processing of an older video yet");
            }
            if let Err(error) = self.renew_jobs().await {
                let error = &error as &dyn Error;
                debug!(error, "cannot renew the jobs of an older version yet");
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

    /// A job that is leased meanwhile is skipped, and looked at again in a later round.
    async fn renew_jobs(&self) -> Result<(), RaftMetadataError> {
        let Ok(term) = self.leading_term() else {
            return Ok(());
        };
        if !self.all_know(CommandSet::RENEWED_JOBS) {
            return Ok(());
        }
        let clock = &*self.env.clock;
        let outdated = |state: &State| self.leases.outdated(term, state, &self.tool, clock);
        let mut renewed = BTreeMap::<_, BTreeMap<_, _>>::new();
        for old in self.state.read(outdated) {
            let new = Job::new(old.original, self.tool.clone(), old.task);
            let jobs = renewed.entry(old.original).or_default();
            jobs.insert(old.id, new.id);
        }
        for (original, jobs) in renewed {
            let (count, tool) = (jobs.len(), self.tool.clone());
            let request_id = RequestId::from_bytes(self.env.random_bytes());
            let renew = |_| Command::RenewJobs { tool, jobs };
            self.write(request_id, renew).await?;
            info!(%original, count, tool = ?self.tool, "renewed the jobs of an older version");
        }
        Ok(())
    }
}
