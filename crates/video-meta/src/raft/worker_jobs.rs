//! What each worker does, in the words of the web page.

use std::collections::BTreeMap;

use video_types::{
    Job, LeaseToken, Progress, Task, WorkerId,
    api::{WorkerJob, WorkerTask},
};

use crate::State;

/// The jobs of a worker are in the order in which it got them.
pub(super) fn jobs_by_worker(state: &State) -> BTreeMap<WorkerId, BTreeMap<LeaseToken, WorkerJob>> {
    let mut workers = BTreeMap::<_, BTreeMap<_, _>>::new();
    for queued in state.jobs() {
        for lease in queued.state.leases() {
            if let Some(job) = describe(state, &queued.job) {
                let jobs = workers.entry(lease.worker).or_default();
                jobs.insert(lease.token, job);
            }
        }
    }
    workers
}

fn describe(state: &State, job: &Job) -> Option<WorkerJob> {
    let video = state.oldest_video_of(job.original)?;
    let task = match job.task {
        Task::Probe => WorkerTask::Probe,
        Task::Sound { .. } => WorkerTask::Sound,
        Task::Part { quality, part, .. } => {
            let record = state.processing(video.id)?;
            let Progress::Planned(planned) = &record.progress else {
                return None;
            };
            WorkerTask::Part {
                quality,
                number: part.number,
                count: planned.plan.part_count(),
            }
        }
    };
    Some(WorkerJob {
        title: video.title.clone(),
        task,
    })
}
