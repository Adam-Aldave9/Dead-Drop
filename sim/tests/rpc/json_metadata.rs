use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
};

use video_env::Env;
use video_meta::{State, apply};
use video_types::{
    Change, Command, Entry, GarbageLimits, Job, LogPosition, Metadata, Outcome, Processing, Reply,
    RequestId, StoreError, ToolVersion, Upload, UploadId, Video, VideoId,
};

const PATH: &str = "/data/metadata.json";

/// Keeps everything in one file, for tests that need no group of nodes.
pub struct JsonMetadata {
    env: Env,
    state: Mutex<State>,
}

impl JsonMetadata {
    pub fn open(env: Env) -> Self {
        let state = match env.disk.open(Path::new(PATH)) {
            Ok(file) => {
                let mut json = vec![0; file.size().unwrap() as usize];
                file.read_at(0, &mut json).unwrap();
                serde_json::from_slice(&json).unwrap()
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => State::default(),
            Err(error) => panic!("{error}"),
        };
        Self {
            env,
            state: Mutex::new(state),
        }
    }

    fn save(&self, state: &State) -> io::Result<()> {
        let json = serde_json::to_vec(state)?;
        let file = self.env.disk.open_or_create(Path::new(PATH))?;
        file.set_len(json.len() as u64)?;
        file.write_at(0, &json)
    }
}

impl Metadata for JsonMetadata {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        let proposed_at = self.env.clock.now();
        let command = match change {
            Change::OpenUpload => Command::OpenUpload {
                upload_id: UploadId::from_bytes(self.env.random_bytes()),
                deadline: proposed_at.saturating_add(GarbageLimits::default().upload()),
            },
            Change::CommitVideo {
                upload_id,
                title,
                name,
                media_type,
                kind,
                object,
                owner,
            } => Command::CommitVideo {
                upload_id,
                video_id: VideoId::from_bytes(self.env.random_bytes()),
                title,
                name,
                media_type,
                kind,
                first_job: Job::first(kind, object.id(), ToolVersion::current()),
                object,
                owner,
            },
            Change::DeleteVideo { video_id } => Command::DeleteVideo { video_id },
            Change::SetHot {
                video_id,
                heat,
                window,
            } => Command::SetHot {
                video_id,
                heat,
                window,
            },
            Change::StartProcessing { video_id } => {
                let file = self.state.lock().unwrap().video(video_id);
                let start = file.and_then(|file| {
                    let original = file.original.id();
                    let first_job = Job::first(file.kind, original, ToolVersion::current())?;
                    Some(Command::StartProcessing {
                        original,
                        first_job,
                    })
                });
                let Some(start) = start else {
                    return Box::pin(async { Ok(Outcome::NoSuchVideo) });
                };
                start
            }
        };
        let entry = Entry {
            request_id,
            proposed_at,
            command,
        };
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            let mut next = state.clone();
            let outcome = apply(&mut next, LogPosition::default(), entry);
            self.save(&next)
                .map_err(|error| StoreError::Failed(error.into()))?;
            *state = next;
            Ok(outcome)
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        let video = self.state.lock().unwrap().video(id);
        Box::pin(async { Ok(video) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        let videos = self.state.lock().unwrap().videos();
        Box::pin(async { Ok(videos) })
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        let processing = self.state.lock().unwrap().processing(id);
        Box::pin(async { Ok(processing) })
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        let now = self.env.clock.now();
        let upload = self.state.lock().unwrap().upload(id, now);
        Box::pin(async { Ok(upload) })
    }
}
