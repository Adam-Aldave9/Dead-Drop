use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    error::Error,
    mem,
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use futures_util::future::{join, join_all};
use tokio::sync::oneshot;
use tracing::{debug, info, warn};
use video_env::Env;
use video_types::{
    Chunks, JobId, JobOutput, JobReport, JobResult, Jobs, LeaseToken, LeasedJob, Reply,
    ReportAnswer, RequestId, StoreError, WorkerId,
};

use crate::{JobFolders, MediaTools, ToolFailure, ToolOutput, ffmpeg::with_causes, output::Output};

const EVERY: Duration = Duration::from_secs(1);
/// Short, so that one lost answer does not cost a lease.
const ANSWER_TIME: Duration = Duration::from_secs(2);
/// The leader takes back a lease that no worker has named for this long. If the answer to a request
/// was lost, there is no point in repeating it after that.
const TIME_TO_ASK: Duration = Duration::from_secs(30);
const TIME_TO_GIVE_BACK: Duration = Duration::from_secs(3);

/// Asks the leader for jobs and does them. Whatever goes wrong here costs only time, because the
/// leader gives the job to another worker.
pub struct Worker {
    env: Env,
    id: WorkerId,
    jobs: Arc<dyn Jobs>,
    tools: Arc<dyn MediaTools>,
    folders: JobFolders,
    output: Output,
    held: Mutex<BTreeMap<LeaseToken, Held>>,
    /// The requests for a job that have no answer yet.
    asking: Mutex<BTreeSet<RequestId>>,
}

/// A lease that this worker has. Dropping it stops the job.
struct Held {
    job_id: JobId,
    _stops: oneshot::Sender<Infallible>,
}

impl Worker {
    pub fn new(
        env: Env,
        jobs: Arc<dyn Jobs>,
        chunks: Arc<dyn Chunks>,
        tools: Arc<dyn MediaTools>,
        folders: JobFolders,
    ) -> Self {
        Self {
            id: WorkerId::from_bytes(env.random_bytes()),
            output: Output::new(env.clone(), chunks),
            env,
            jobs,
            tools,
            folders,
            held: Mutex::default(),
            asking: Mutex::default(),
        }
    }

    pub fn id(&self) -> WorkerId {
        self.id
    }

    /// Works until `shutdown` completes, and then gives back the jobs that are not done.
    pub async fn run(self, jobs_at_once: NonZeroUsize, shutdown: impl Future<Output = ()>) {
        info!(worker = %self.id, jobs_at_once, tool = self.tools.version().as_str(), "working");
        let slots = (0..jobs_at_once.get()).map(|_| self.keep_working());
        let mut working = Box::pin(join(self.keep_leases(), join_all(slots)));
        tokio::select! {
            biased;
            () = shutdown => {}
            _ = &mut working => {}
        }
        // This ends the tools, before anyone else can have their jobs.
        drop(working);
        self.give_back().await;
    }

    async fn keep_working(&self) -> ! {
        loop {
            match self.ask().await {
                Some(leased) => self.work_on(&leased).await,
                None => self.env.clock.sleep(EVERY).await,
            }
        }
    }

    async fn ask(&self) -> Option<LeasedJob> {
        let request_id = self.new_request();
        self.asking().insert(request_id);
        let asked = self.env.timeout(TIME_TO_ASK, self.ask_as(request_id)).await;
        self.asking().remove(&request_id);
        match asked {
            Ok(Ok(leased)) => leased,
            Ok(Err(error)) => {
                warn!(error = &error as &dyn Error, "cannot ask for a job");
                None
            }
            Err(error) => {
                warn!(%error, "no leader has a job for this worker");
                None
            }
        }
    }

    async fn ask_as(&self, request_id: RequestId) -> Result<Option<LeasedJob>, StoreError> {
        let tool = self.tools.version();
        self.repeat(|| self.jobs.ask(request_id, self.id, tool.clone()))
            .await
    }

    async fn work_on(&self, leased: &LeasedJob) {
        let (job_id, token) = (leased.job.id, leased.token);
        info!(job = %job_id, task = ?leased.job.task, %token, "starting a job");
        let (stops, stopped) = oneshot::channel();
        let held = Held {
            job_id,
            _stops: stops,
        };
        self.held().insert(token, held);
        tokio::select! {
            biased;
            _ = stopped => info!(job = %job_id, %token, "stopped a job, because its lease is over"),
            () = self.finish(leased) => {}
            () = self.env.clock.sleep(leased.lasts) => {
                warn!(job = %job_id, %token, "gave up a job that took too long");
            }
        }
        self.held().remove(&token);
    }

    async fn finish(&self, leased: &LeasedJob) {
        let result = match self.carry_out(leased).await {
            Ok(output) => JobResult::Done(output),
            Err(ToolFailure(reason)) => {
                warn!(job = %leased.job.id, token = %leased.token, %reason, "a job has failed");
                JobResult::Failed(reason.as_str().into())
            }
        };
        let answer = self.report(leased.job.id, leased.token, result).await;
        if answer == Some(ReportAnswer::OutputRefused) {
            let refused = JobResult::Failed("its result does not fit the job".into());
            self.report(leased.job.id, leased.token, refused).await;
        }
    }

    async fn carry_out(&self, leased: &LeasedJob) -> Result<JobOutput, ToolFailure> {
        let folder = self.folders.create(leased.token).await;
        let folder = folder.map_err(|error| ToolFailure(with_causes(&error)))?;
        let made = self
            .tools
            .run(&leased.job, &leased.original, folder.path())
            .await?;
        Ok(match made {
            ToolOutput::Planned(plan) => JobOutput::Planned(plan),
            ToolOutput::Refused(reason) => JobOutput::Refused(reason.as_str().into()),
            ToolOutput::Encoded(files) => {
                let stored = self.output.store(&files).await;
                JobOutput::Encoded(stored.map_err(|error| ToolFailure(with_causes(&error)))?)
            }
        })
    }

    /// Returns `None` if the leader cannot take the report. It then ends the lease by itself, once
    /// this worker no longer names it.
    async fn report(
        &self,
        job_id: JobId,
        token: LeaseToken,
        result: JobResult,
    ) -> Option<ReportAnswer> {
        let request_id = self.new_request();
        let report = JobReport {
            job_id,
            token,
            result,
        };
        let reported = self.repeat(|| self.jobs.report(request_id, report.clone()));
        match reported.await {
            Ok(answer) => {
                info!(job = %job_id, %token, ?answer, "reported a job");
                Some(answer)
            }
            Err(error) => {
                let error = &error as &dyn Error;
                warn!(job = %job_id, %token, error, "cannot report a job");
                None
            }
        }
    }

    /// Goes on for as long as another try can help. The caller has to end it.
    async fn repeat<'a, T>(&self, ask: impl Fn() -> Reply<'a, T>) -> Result<T, StoreError> {
        loop {
            match ask().await {
                Err(StoreError::Unavailable(error)) => {
                    debug!(error = &*error as &dyn Error, "the leader does not answer");
                    self.env.clock.sleep(EVERY).await;
                }
                answer => return answer,
            }
        }
    }

    /// Names the leases to the leader once a second, and stops the jobs whose leases are over.
    async fn keep_leases(&self) -> ! {
        loop {
            let tokens: BTreeSet<_> = self.held().keys().copied().collect();
            let tool = self.tools.version().clone();
            let named = self.jobs.keep_leases(self.id, tool, tokens);
            match self.env.timeout(ANSWER_TIME, named).await {
                Ok(Ok(over)) => self.held().retain(|token, _| !over.contains(token)),
                Ok(Err(error)) => {
                    debug!(
                        error = &error as &dyn Error,
                        "no leader knows of this worker"
                    );
                }
                Err(error) => debug!(%error, "the leader does not answer"),
            }
            self.env.clock.sleep(EVERY).await;
        }
    }

    async fn give_back(&self) {
        let held = mem::take(&mut *self.held()).into_iter();
        let reports = held.map(|(token, held)| self.report(held.job_id, token, JobResult::Stopped));
        // The leader may have granted a lease that this worker has not heard of. It answers the same
        // request in the same way.
        let open = mem::take(&mut *self.asking()).into_iter();
        let unheard = open.map(|request_id| async move {
            if let Ok(Some(leased)) = self.ask_as(request_id).await {
                self.report(leased.job.id, leased.token, JobResult::Stopped)
                    .await;
            }
        });
        let all = join(join_all(reports), join_all(unheard));
        let given_back = self.env.timeout(TIME_TO_GIVE_BACK, all);
        if given_back.await.is_err() {
            warn!("could not give back every job. The leader will notice in 30 seconds");
        }
    }

    fn new_request(&self) -> RequestId {
        RequestId::from_bytes(self.env.random_bytes())
    }

    fn asking(&self) -> MutexGuard<'_, BTreeSet<RequestId>> {
        self.asking.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn held(&self) -> MutexGuard<'_, BTreeMap<LeaseToken, Held>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, path::Path};

    use bytes::Bytes;
    use tokio::sync::Notify;
    use video_env::BoxFuture;
    use video_types::{
        ChunkCopy, ChunkId, FrameRate, Homes, Job, Object, Plan, Task, Timing, ToolVersion,
    };

    use super::*;

    /// Has one job, and refuses its output.
    struct Strict {
        job: Mutex<Option<LeasedJob>>,
        reports: Mutex<Vec<(RequestId, JobResult)>>,
        has_failed: Notify,
    }

    impl Jobs for Strict {
        fn keep_leases(
            &self,
            _: WorkerId,
            _: ToolVersion,
            _: BTreeSet<LeaseToken>,
        ) -> Reply<'_, BTreeSet<LeaseToken>> {
            Box::pin(async { Ok(BTreeSet::new()) })
        }

        fn ask(&self, _: RequestId, _: WorkerId, _: ToolVersion) -> Reply<'_, Option<LeasedJob>> {
            Box::pin(async { Ok(self.job.lock().unwrap().take()) })
        }

        fn report(&self, request_id: RequestId, report: JobReport) -> Reply<'_, ReportAnswer> {
            let answer = match &report.result {
                JobResult::Done(_) => ReportAnswer::OutputRefused,
                JobResult::Failed(_) | JobResult::Stopped => {
                    self.has_failed.notify_one();
                    ReportAnswer::Accepted
                }
            };
            let mut reports = self.reports.lock().unwrap();
            reports.push((request_id, report.result));
            Box::pin(async move { Ok(answer) })
        }
    }

    /// Grants a lease for each request, but its first answer to each gets lost.
    #[derive(Default)]
    struct Forgetful {
        asked: Mutex<Vec<RequestId>>,
        given_back: Mutex<BTreeSet<LeaseToken>>,
        has_asked: Notify,
    }

    impl Jobs for Forgetful {
        fn keep_leases(
            &self,
            _: WorkerId,
            _: ToolVersion,
            _: BTreeSet<LeaseToken>,
        ) -> Reply<'_, BTreeSet<LeaseToken>> {
            Box::pin(async { Ok(BTreeSet::new()) })
        }

        fn ask(
            &self,
            request_id: RequestId,
            _: WorkerId,
            _: ToolVersion,
        ) -> Reply<'_, Option<LeasedJob>> {
            let mut asked = self.asked.lock().unwrap();
            if let Some(before) = asked.iter().position(|id| *id == request_id) {
                let leased = leased(before as u64 + 1);
                return Box::pin(async { Ok(Some(leased)) });
            }
            asked.push(request_id);
            if asked.len() == 2 {
                self.has_asked.notify_one();
            }
            Box::pin(std::future::pending())
        }

        fn report(&self, _: RequestId, report: JobReport) -> Reply<'_, ReportAnswer> {
            assert_eq!(report.result, JobResult::Stopped);
            self.given_back.lock().unwrap().insert(report.token);
            Box::pin(async { Ok(ReportAnswer::Accepted) })
        }
    }

    fn leased(token: u64) -> LeasedJob {
        let original = Object::new(1, 1, vec![ChunkId::of(b"1")]).unwrap();
        LeasedJob {
            job: Job::new(original.id(), ToolVersion::current(), Task::Probe),
            token: LeaseToken::new(token),
            original,
            lasts: Duration::from_secs(60),
        }
    }

    fn short_plan() -> Plan {
        let one = NonZeroU32::MIN;
        Plan {
            timing: Timing {
                origin_micros: 0,
                frame_rate: FrameRate::Fps25,
                frames_per_keyframe: one,
                keyframes_per_segment: one,
            },
            frames: one,
            segments_per_part: one,
            renditions: BTreeMap::new(),
            sound_bitrate: None,
        }
    }

    async fn run(jobs: Arc<dyn Jobs>, jobs_at_once: usize, shutdown: impl Future<Output = ()>) {
        let folder = tempfile::tempdir().unwrap();
        let folders = JobFolders::open(Env::real(), folder.path().into());
        let worker = Worker::new(
            Env::real(),
            jobs,
            Arc::new(NoChunks),
            Arc::new(Planner(ToolVersion::current(), short_plan())),
            folders.await.unwrap(),
        );
        let jobs_at_once = NonZeroUsize::new(jobs_at_once).unwrap();
        worker.run(jobs_at_once, shutdown).await;
    }

    struct NoChunks;

    impl Chunks for NoChunks {
        fn put(&self, id: ChunkId, _: Bytes) -> Reply<'_, ()> {
            Box::pin(async move { Err(StoreError::NotFound(id)) })
        }

        fn get(&self, id: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
            Box::pin(async move { Err(StoreError::NotFound(id)) })
        }

        fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
            Box::pin(async move { Ok(vec![None; ids.len()]) })
        }
    }

    struct Planner(ToolVersion, Plan);

    impl MediaTools for Planner {
        fn version(&self) -> &ToolVersion {
            &self.0
        }

        fn run<'a>(
            &'a self,
            _: &'a Job,
            _: &'a Object,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<ToolOutput, ToolFailure>> {
            Box::pin(async { Ok(ToolOutput::Planned(self.1.clone())) })
        }
    }

    #[tokio::test]
    async fn a_job_whose_output_is_refused_counts_as_failed() {
        let jobs = Arc::new(Strict {
            job: Mutex::new(Some(leased(1))),
            reports: Mutex::default(),
            has_failed: Notify::new(),
        });
        run(Arc::clone(&jobs) as Arc<_>, 1, jobs.has_failed.notified()).await;

        let reports = jobs.reports.lock().unwrap();
        let [(first_id, first), (second_id, second)] = &reports[..] else {
            panic!("{reports:?}");
        };
        assert_eq!(*first, JobResult::Done(JobOutput::Planned(short_plan())));
        let reason = "its result does not fit the job".to_owned();
        assert_eq!(*second, JobResult::Failed(reason));
        assert_ne!(first_id, second_id);
    }

    #[tokio::test]
    async fn a_worker_that_stops_gives_back_the_leases_it_has_not_heard_of() {
        let jobs = Arc::new(Forgetful::default());
        run(Arc::clone(&jobs) as Arc<_>, 2, jobs.has_asked.notified()).await;
        let given_back = jobs.given_back.lock().unwrap();
        assert_eq!(*given_back, [1, 2].map(LeaseToken::new).into());
    }
}
