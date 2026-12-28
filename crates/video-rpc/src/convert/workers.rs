use video_types::{
    ToolVersion,
    api::{WorkerJob, WorkerStatus, WorkerTask},
};

use super::{bytes, processing::quality, worker_id};
use crate::{
    Malformed,
    proto::{self, worker_job},
};

impl From<WorkerStatus> for proto::WorkerStatus {
    fn from(worker: WorkerStatus) -> Self {
        Self {
            id: bytes(worker.id.as_bytes()),
            health: proto::Health::from(worker.health).into(),
            millis_ago: worker.millis_ago,
            tool: worker.tool.as_str().into(),
            jobs: worker.jobs.into_iter().map(Into::into).collect(),
        }
    }
}

impl TryFrom<proto::WorkerStatus> for WorkerStatus {
    type Error = Malformed;

    fn try_from(worker: proto::WorkerStatus) -> Result<Self, Malformed> {
        let health = worker.health().try_into()?;
        let jobs = worker.jobs.into_iter().map(WorkerJob::try_from);
        Ok(Self {
            id: worker_id(&worker.id)?,
            health,
            millis_ago: worker.millis_ago,
            tool: ToolVersion::new(worker.tool),
            jobs: jobs.collect::<Result<_, _>>()?,
        })
    }
}

impl From<WorkerJob> for proto::WorkerJob {
    fn from(job: WorkerJob) -> Self {
        let task = match job.task {
            WorkerTask::Probe => worker_job::Task::Probe(proto::Probe {}),
            WorkerTask::Sound => worker_job::Task::Sound(proto::Sound {}),
            WorkerTask::Part {
                quality,
                number,
                count,
            } => worker_job::Task::Part(proto::PartOfQuality {
                quality: quality.short_side().into(),
                number,
                count,
            }),
        };
        Self {
            title: job.title,
            task: Some(task),
        }
    }
}

impl TryFrom<proto::WorkerJob> for WorkerJob {
    type Error = Malformed;

    fn try_from(job: proto::WorkerJob) -> Result<Self, Malformed> {
        let task = match job.task.ok_or(Malformed::Missing("task"))? {
            worker_job::Task::Probe(proto::Probe {}) => WorkerTask::Probe,
            worker_job::Task::Sound(proto::Sound {}) => WorkerTask::Sound,
            worker_job::Task::Part(part) => WorkerTask::Part {
                quality: quality(part.quality)?,
                number: part.number,
                count: part.count,
            },
        };
        Ok(Self {
            title: job.title,
            task,
        })
    }
}

#[cfg(test)]
mod tests {
    use video_types::{
        Quality, WorkerId,
        api::{ClusterStatus, Health},
    };

    use super::*;

    #[test]
    fn a_worker_arrives_as_it_was_sent() {
        let job = |task| WorkerJob {
            title: "Talk".into(),
            task,
        };
        let part = WorkerTask::Part {
            quality: Quality::new(720),
            number: 3,
            count: 4,
        };
        let busy = WorkerStatus {
            id: WorkerId::from_bytes([1; 16]),
            health: Health::Responding,
            millis_ago: 2,
            tool: ToolVersion::current(),
            jobs: vec![job(WorkerTask::Probe), job(WorkerTask::Sound), job(part)],
        };
        let idle = WorkerStatus {
            id: WorkerId::from_bytes([5; 16]),
            health: Health::NotResponding,
            jobs: Vec::new(),
            ..busy.clone()
        };
        let status = ClusterStatus {
            workers: vec![busy, idle],
            ..ClusterStatus::default()
        };
        let sent = proto::ClusterStatus::from(status.clone());
        assert_eq!(ClusterStatus::try_from(sent).unwrap(), status);
    }

    #[test]
    fn a_job_without_a_task_is_refused() {
        assert_eq!(
            WorkerJob::try_from(proto::WorkerJob::default()),
            Err(Malformed::Missing("task"))
        );
    }
}
