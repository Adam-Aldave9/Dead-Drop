use std::{cell::RefCell, collections::BTreeSet, rc::Rc, time::Duration};

use tokio::task::JoinSet;
use video_env::{Env, sim::SimDisk};
use video_meta::{Members, State};
use video_sim::dice::Dice;
use video_types::{
    Change, ChunkId, ClusterMap, FileKind, NodeState, Object, Outcome, OwnerHash, OwnerKey,
    RequestId, StoreError, UploadId, VideoFormat, VideoId,
};

use crate::{
    history::{Answer, History, Question},
    nodes::{NODES, Node, Running},
    rules,
};

const CLIENTS: u64 = 4;
/// Out of a hundred requests that failed.
const GIVES_UP: u64 = 5;

pub struct Clients {
    nodes: Vec<Rc<Node>>,
    env: Env,
    pub history: History,
    /// The uploads and videos that clients know of, so that they work on the same ones.
    uploads: RefCell<Vec<UploadId>>,
    videos: RefCell<Vec<VideoId>>,
}

pub fn title(upload: UploadId) -> String {
    format!("Video of {upload}")
}

pub fn object(upload: UploadId) -> Object {
    Object::new(1, 1, vec![ChunkId::of(upload.as_bytes())]).unwrap()
}

pub fn owner(upload: UploadId) -> OwnerHash {
    OwnerHash::of(&OwnerKey::from_bytes(*upload.as_bytes()))
}

impl Clients {
    pub fn new(nodes: Vec<Rc<Node>>) -> Self {
        Self {
            nodes,
            env: Env::simulated(0, SimDisk::new()),
            history: History::default(),
            uploads: RefCell::default(),
            videos: RefCell::default(),
        }
    }

    /// Asks for one thing after another until then, and finishes what was started.
    pub async fn work(self: &Rc<Self>, seed: u64, until: Duration) {
        let mut working = JoinSet::new();
        for number in 0..CLIENTS {
            let dice = Dice::new(!seed.rotate_left(8) ^ number);
            let clients = Rc::clone(self);
            working.spawn_local(async move {
                while turmoil::sim_elapsed().unwrap() < until {
                    clients.env.clock.sleep(dice.millis(0..300)).await;
                    clients.do_something(&dice).await;
                }
            });
        }
        working.join_all().await;
    }

    async fn do_something(&self, dice: &Dice) {
        match dice.number(0..100) {
            0..35 => {
                let opened = self.call(dice, Question::Open).await;
                let Some(Answer::Changed(Outcome::UploadOpened(upload))) = opened else {
                    return;
                };
                self.uploads.borrow_mut().push(upload.id);
                self.commit(dice, upload.id).await;
            }
            35..45 => {
                if let Some(upload) = recent(dice, &self.uploads) {
                    self.commit(dice, upload).await;
                }
            }
            45..55 => {
                if let Some(upload) = recent(dice, &self.uploads) {
                    self.call(dice, Question::FindUpload(upload)).await;
                }
            }
            55..70 => {
                if let Some(video) = recent(dice, &self.videos) {
                    self.call(dice, Question::Delete(video)).await;
                }
            }
            _ => {
                if let Some(video) = recent(dice, &self.videos) {
                    self.call(dice, Question::FindVideo(video)).await;
                }
            }
        }
    }

    async fn commit(&self, dice: &Dice, upload: UploadId) {
        let committed = self.call(dice, Question::Commit(upload)).await;
        if let Some(Answer::Changed(Outcome::VideoCommitted(video))) = committed
            && !self.videos.borrow().contains(&video)
        {
            self.videos.borrow_mut().push(video);
        }
    }

    /// Repeats the request at one node after another, with the same ID.
    async fn call(&self, dice: &Dice, question: Question) -> Option<Answer> {
        let call = self.history.start(question.clone());
        let request_id = RequestId::from_bytes(dice.bytes());
        loop {
            let (node, question) = (dice.pick(&self.nodes), question.clone());
            let asked = node.ask(async move |node| ask(node, request_id, question).await);
            let patience = dice.millis(1_000..12_000);
            let disk_faults = self.disk_jobs_cut_short();
            match self.env.timeout(patience, asked).await {
                Ok(Some(Ok(answer))) => {
                    self.history.end(call, answer.clone());
                    return Some(answer);
                }
                Ok(Some(Err(error))) => {
                    let excused = matches!(error, StoreError::Unavailable(_))
                        || self.disk_jobs_cut_short() > disk_faults;
                    if !excused {
                        self.history.fail(format!("{error:?}"));
                    }
                }
                Ok(None) | Err(_) => {}
            }
            if dice.percent(GIVES_UP) {
                return None;
            }
            self.env.clock.sleep(dice.millis(50..500)).await;
        }
    }

    pub fn disk_jobs_cut_short(&self) -> usize {
        self.nodes
            .iter()
            .map(|node| node.disk_jobs_cut_short())
            .sum()
    }

    /// Waits until every metadata node has the same state, and just these nodes are up on the cluster
    /// map that each of them knows. The metadata nodes on the map must also be the only members of
    /// the group.
    pub async fn settle(&self) -> State {
        loop {
            if let Some(state) = self.agreed_state().await {
                rules::only_videos_are_processed(&state);
                return state;
            }
            self.env.clock.sleep(Duration::from_millis(50)).await;
        }
    }

    async fn agreed_state(&self) -> Option<State> {
        let (mut states, mut maps) = (Vec::new(), Vec::new());
        for node in &self.nodes {
            let known = async |node: &Running| {
                let raft = node.raft.as_ref();
                let state = raft.map(|raft| (raft.state(), raft.members()));
                (state, node.map.current())
            };
            let (state, map) = node.ask(known).await?;
            states.extend(state);
            maps.push(map);
        }
        let (state, members) = states.pop()?;
        let map = state.cluster_map();
        let up = map
            .nodes
            .iter()
            .filter(|(_, node)| node.state == NodeState::Up);
        let up = up.map(|(id, _)| id);
        let agree = states.iter().all(|(other, _)| *other == state)
            && states.iter().all(|(_, other)| *other == members)
            && members == only_members(map)
            && maps.iter().all(|known| **known == *map)
            && up.eq(self.nodes.iter().map(|node| &node.id));
        agree.then_some(state)
    }
}

/// What the group has to look like if nobody is missing and nothing is left to do.
pub fn only_members(map: &ClusterMap) -> Members {
    let instances = NODES.iter().filter_map(|id| map.nodes.get(id));
    Members {
        voters: vec![instances.map(|node| node.instance_id).collect()],
        learners: BTreeSet::new(),
        are_committed: true,
    }
}

/// Mostly one of the last, because a mistake shows best in what has just changed.
fn recent<T: Copy>(dice: &Dice, known: &RefCell<Vec<T>>) -> Option<T> {
    let known = known.borrow();
    let last = known.len().checked_sub(1)?;
    let ages = [last as u64 + 1, 3].map(|ages| dice.number(0..ages));
    let age = ages.into_iter().min()? as usize;
    Some(known[last - age.min(last)])
}

async fn ask(
    node: &Running,
    request_id: RequestId,
    question: Question,
) -> Result<Answer, StoreError> {
    let change = match question {
        Question::Open => Change::OpenUpload,
        Question::Commit(upload_id) => Change::CommitVideo {
            upload_id,
            title: title(upload_id),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            object: object(upload_id),
            owner: Some(owner(upload_id)),
        },
        Question::Delete(video_id) => Change::DeleteVideo { video_id },
        Question::FindVideo(id) => return node.group.video(id).await.map(Answer::Video),
        Question::FindUpload(id) => return node.group.upload(id).await.map(Answer::Upload),
    };
    let outcome = node.group.propose(request_id, change).await;
    outcome.map(Answer::Changed)
}
