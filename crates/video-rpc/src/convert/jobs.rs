use std::time::Duration;

use video_types::{JobOutput, JobReport, JobResult, LeaseToken, LeasedJob, ReportAnswer};

use super::{bytes, processing::job_id};
use crate::{
    Malformed,
    proto::{self, job_report},
};

impl From<LeasedJob> for proto::LeasedJob {
    fn from(leased: LeasedJob) -> Self {
        Self {
            job: Some((&leased.job).into()),
            token: leased.token.get(),
            original: Some((&leased.original).into()),
            lasts_millis: u64::try_from(leased.lasts.as_millis()).unwrap_or(u64::MAX),
        }
    }
}

impl TryFrom<proto::LeasedJob> for LeasedJob {
    type Error = Malformed;

    fn try_from(leased: proto::LeasedJob) -> Result<Self, Malformed> {
        let original = leased.original.ok_or(Malformed::Missing("original"))?;
        Ok(Self {
            job: leased.job.ok_or(Malformed::Missing("job"))?.try_into()?,
            token: LeaseToken::new(leased.token),
            original: original.try_into()?,
            lasts: Duration::from_millis(leased.lasts_millis),
        })
    }
}

impl From<JobReport> for proto::JobReport {
    fn from(report: JobReport) -> Self {
        let result = match report.result {
            JobResult::Done(JobOutput::Planned(plan)) => {
                job_report::Result::Planned((&plan).into())
            }
            JobResult::Done(JobOutput::Refused(reason)) => job_report::Result::Refused(reason),
            JobResult::Done(JobOutput::Encoded(encoded)) => {
                job_report::Result::Encoded((&encoded).into())
            }
            JobResult::Failed(reason) => job_report::Result::Failed(reason),
            JobResult::Stopped => job_report::Result::Stopped(proto::Stopped {}),
        };
        Self {
            job_id: bytes(report.job_id.as_bytes()),
            token: report.token.get(),
            result: Some(result),
        }
    }
}

impl TryFrom<proto::JobReport> for JobReport {
    type Error = Malformed;

    fn try_from(report: proto::JobReport) -> Result<Self, Malformed> {
        let result = match report.result.ok_or(Malformed::Missing("result"))? {
            job_report::Result::Planned(plan) => {
                JobResult::Done(JobOutput::Planned(plan.try_into()?))
            }
            job_report::Result::Refused(reason) => JobResult::Done(JobOutput::Refused(reason)),
            job_report::Result::Encoded(encoded) => {
                JobResult::Done(JobOutput::Encoded(encoded.try_into()?))
            }
            job_report::Result::Failed(reason) => JobResult::Failed(reason),
            job_report::Result::Stopped(proto::Stopped {}) => JobResult::Stopped,
        };
        Ok(Self {
            job_id: job_id(&report.job_id)?,
            token: LeaseToken::new(report.token),
            result,
        })
    }
}

impl From<ReportAnswer> for proto::ReportReply {
    fn from(answer: ReportAnswer) -> Self {
        let answer = match answer {
            ReportAnswer::Accepted => proto::ReportAnswer::Accepted,
            ReportAnswer::LeaseOver => proto::ReportAnswer::LeaseOver,
            ReportAnswer::OutputRefused => proto::ReportAnswer::OutputRefused,
        };
        Self {
            answer: answer.into(),
        }
    }
}

impl TryFrom<proto::ReportReply> for ReportAnswer {
    type Error = Malformed;

    fn try_from(reply: proto::ReportReply) -> Result<Self, Malformed> {
        match reply.answer() {
            proto::ReportAnswer::Accepted => Ok(Self::Accepted),
            proto::ReportAnswer::LeaseOver => Ok(Self::LeaseOver),
            proto::ReportAnswer::OutputRefused => Ok(Self::OutputRefused),
            proto::ReportAnswer::Unspecified => Err(Malformed::Missing("answer")),
        }
    }
}

#[cfg(test)]
mod tests {
    use video_types::{ChunkId, Encoded, Job, Object, Segment, Task, ToolVersion};

    use super::*;

    #[test]
    fn a_leased_job_survives_the_trip() {
        let original = Object::new(5, 3, vec![ChunkId::of(b"one"), ChunkId::of(b"two")]).unwrap();
        let leased = LeasedJob {
            job: Job::new(original.id(), ToolVersion::current(), Task::Probe),
            token: LeaseToken::new(1),
            original,
            lasts: Duration::from_millis(2),
        };
        let sent = proto::LeasedJob::from(leased.clone());
        assert_eq!(LeasedJob::try_from(sent).unwrap(), leased);
    }

    #[test]
    fn a_report_and_its_answers_survive_the_trip() {
        let encoded = Encoded {
            init: ChunkId::of(b"init"),
            codec: "mp4a.40.2".into(),
            segments: vec![Segment {
                chunk: ChunkId::of(b"segment"),
                size: 7,
                duration_micros: 8,
            }],
        };
        for result in [
            JobResult::Done(JobOutput::Encoded(encoded)),
            JobResult::Done(JobOutput::Refused("text".into())),
            JobResult::Failed("text".into()),
            JobResult::Stopped,
        ] {
            let report = JobReport {
                job_id: video_types::JobId::from_bytes([1; 32]),
                token: LeaseToken::new(2),
                result,
            };
            let sent = proto::JobReport::from(report.clone());
            assert_eq!(JobReport::try_from(sent).unwrap(), report);
        }
        for answer in [
            ReportAnswer::Accepted,
            ReportAnswer::LeaseOver,
            ReportAnswer::OutputRefused,
        ] {
            assert_eq!(proto::ReportReply::from(answer).try_into(), Ok(answer));
        }
    }
}
