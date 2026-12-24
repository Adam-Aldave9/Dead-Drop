use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use reel_env::Env;
use reel_meta::{State, apply};
use reel_types::{
    Change, Command, Entry, LogPosition, Metadata, Outcome, Reply, RequestId, StoreError, Upload,
    UploadId, Video, VideoId,
};

const PATH: &str = "/data/metadata.json";
const UPLOAD_LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);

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
                deadline: proposed_at.saturating_add(UPLOAD_LIFETIME),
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
            Change::DeleteVideo { video_id } => Command::DeleteVideo { video_id },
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

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        let now = self.env.clock.now();
        let upload = self.state.lock().unwrap().upload(id, now);
        Box::pin(async { Ok(upload) })
    }
}
