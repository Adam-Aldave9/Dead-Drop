use std::{
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard},
    time::Duration,
};

use reel_env::Env;
use reel_types::{
    Change, Command, Entry, Metadata, Outcome, Reply, RequestId, StoreError, Timestamp, Upload,
    UploadId, Video, VideoId,
};
use tokio::sync::watch;
use tracing::{error, info};

use crate::{LogError, State, apply, log::Log};

/// Garbage collection relies on this. Never change it without checking its other two limits.
const UPLOAD_LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);

/// The metadata of a single node, kept in memory and in a log on its own disk.
pub struct LocalMetadata {
    shared: Arc<Shared>,
    stopped: watch::Receiver<()>,
}

struct Shared {
    env: Env,
    /// Empty once the log has failed.
    log: Mutex<Option<OpenLog>>,
    state: RwLock<State>,
}

struct OpenLog {
    log: Log,
    /// Dropped together with the log, which tells every receiver.
    _running: watch::Sender<()>,
}

impl LocalMetadata {
    /// Reads or creates `meta.redb` in `folder`. The caller holds the lock on that folder.
    pub async fn open(env: Env, folder: PathBuf) -> Result<Self, LogError> {
        let disk = Arc::clone(&env.disk);
        let (log, state) = env
            .blocking(move || {
                let log = Log::open(&*disk, &folder)?;
                let mut state = State::default();
                log.replay(|entry| {
                    apply(&mut state, entry);
                })?;
                Ok::<_, LogError>((log, state))
            })
            .await??;
        info!(videos = state.videos().len(), "metadata log replayed");

        let (running, stopped) = watch::channel(());
        let log = OpenLog {
            log,
            _running: running,
        };
        let shared = Shared {
            env,
            log: Mutex::new(Some(log)),
            state: RwLock::new(state),
        };
        Ok(Self {
            shared: Arc::new(shared),
            stopped,
        })
    }

    /// Completes once the log has failed. It takes no more changes then, so the node must stop.
    pub async fn failed(&self) {
        let mut stopped = self.stopped.clone();
        while stopped.changed().await.is_ok() {}
    }
}

impl Shared {
    fn state(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Blocks until the entry is durable. Holding the log keeps entries in order.
    fn append(&self, request_id: RequestId, change: Change) -> Result<Outcome, LogError> {
        let mut slot = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        // Put back only after it worked, so an error or a panic ends the log for good.
        let open = slot.take().ok_or(LogError::Stopped)?;

        // A clock that was set back must not shorten the life of a new upload.
        let now = self.env.clock.now().max(self.state().now());
        let entry = Entry {
            request_id,
            proposed_at: now,
            command: self.command(change, now),
        };
        if let Err(error) = open.log.append(&entry) {
            error!(%error, "the metadata log failed");
            return Err(error.into());
        }
        *slot = Some(open);

        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        Ok(apply(&mut state, entry))
    }

    fn command(&self, change: Change, now: Timestamp) -> Command {
        match change {
            Change::OpenUpload => Command::OpenUpload {
                upload_id: UploadId::from_bytes(self.env.random_bytes()),
                deadline: now.saturating_add(UPLOAD_LIFETIME),
            },
            Change::CommitVideo {
                upload_id,
                title,
                media_type,
                object,
            } => Command::CommitVideo {
                upload_id,
                video_id: VideoId::from_bytes(self.env.random_bytes()),
                title,
                media_type,
                object,
            },
        }
    }
}

impl Metadata for LocalMetadata {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        let shared = Arc::clone(&self.shared);
        Box::pin(async move {
            self.shared
                .env
                .blocking(move || shared.append(request_id, change))
                .await
                .map_err(LogError::from)
                .flatten()
                .map_err(|error| StoreError::Failed(error.into()))
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move { Ok(self.shared.state().video(id)) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async move { Ok(self.shared.state().videos()) })
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async move {
            let now = self.shared.env.clock.now();
            Ok(self.shared.state().upload(id, now))
        })
    }
}
