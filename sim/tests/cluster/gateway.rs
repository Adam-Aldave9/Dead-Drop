//! The storage and gateway roles, for the runs that upload videos.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    error::Error,
    ffi::OsStr,
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr},
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use video_env::{Connection, EntryKind, Env, Listener};
use video_gateway::{Mistake, Services, Sizes, WebPage};
use video_rpc::{ClusterChunks, KnownMap, RemoteAnalytics};
use video_storage::{ChunkStore, DataDir, Deletion};
use video_types::{
    Change, ChunkId, EventLog, Metadata, Object, Outcome, Processing, Reply, RequestId, Upload,
    UploadId, Video, VideoId,
};

use crate::{leases::ANALYTICS, nodes::Group};

pub const HTTP_PORT: u16 = 8080;
pub const ADMIN_PORT: u16 = 8090;
/// The usual size of every part but the last.
pub const PART: u32 = 1_000;

/// The manifests that any node of the cluster has proposed.
pub type Proposals = Arc<Mutex<Vec<Object>>>;

pub struct Gateway {
    pub proposals: Proposals,
    /// Where it says what it sends to viewers.
    pub events: RefCell<Option<Arc<dyn EventLog>>>,
    pub mistake: Cell<Option<Mistake>>,
    /// Whether there is an analytics node to ask.
    pub has_analytics: Cell<bool>,
    part_size: u32,
    /// The good chunk files that the node had when it last started. Empty until it has looked.
    intact: RefCell<Option<BTreeSet<ChunkId>>>,
    /// `None` while the node is down.
    clients: RefCell<Option<Arc<Clients>>>,
}

impl Gateway {
    pub fn new(proposals: Proposals, part_size: u32) -> Self {
        Self {
            proposals,
            events: RefCell::default(),
            mistake: Cell::default(),
            has_analytics: Cell::default(),
            part_size,
            intact: RefCell::default(),
            clients: RefCell::default(),
        }
    }

    pub fn intact(&self) -> Option<BTreeSet<ChunkId>> {
        self.intact.borrow().clone()
    }

    /// Call this right before the node dies.
    pub fn die(&self) {
        self.intact.take();
        if let Some(clients) = self.clients.take() {
            clients.are_leaving.store(true, Ordering::Relaxed);
        }
    }

    /// Reads the files themselves, because a store only knows their names and sizes. If the disk
    /// breaks on the way, the node is about to start again.
    pub fn find_intact(&self, env: &Env, data_dir: &Path) {
        if let Ok(intact) = intact_chunks(env, data_dir) {
            self.intact.replace(Some(intact));
        }
    }

    pub async fn open_store(
        env: Env,
        data_dir: &Path,
        room: u64,
        deletion: Deletion,
    ) -> Result<ChunkStore, Box<dyn Error>> {
        let data_dir = DataDir::open(env, data_dir.to_owned()).await?;
        Ok(ChunkStore::open(data_dir, room, deletion).await?)
    }

    pub async fn start(
        &self,
        env: &Env,
        metadata: Arc<dyn Group>,
        chunks: Arc<ClusterChunks>,
        map: Arc<KnownMap>,
    ) -> io::Result<()> {
        let clients = Arc::<Clients>::default();
        self.clients.replace(Some(Arc::clone(&clients)));
        let listen = async |port| {
            let address = (Ipv4Addr::UNSPECIFIED, port).into();
            io::Result::Ok(HttpListener {
                listener: env.network.listen(address).await?,
                clients: Arc::clone(&clients),
            })
        };
        let public = listen(HTTP_PORT).await?;
        let admin = listen(ADMIN_PORT).await?;
        let cluster = Arc::clone(&metadata);
        let metadata = Watched {
            metadata,
            proposals: Arc::clone(&self.proposals),
        };
        let has_analytics = self.has_analytics.get();
        let analytics =
            has_analytics.then(|| RemoteAnalytics::new(env.clone(), ANALYTICS).unwrap());
        let routers = video_gateway::routers_with_mistake(
            env.clone(),
            Services {
                chunks,
                metadata: Arc::new(metadata),
                cluster,
                map,
                events: self.events.borrow().clone(),
                analytics: analytics.map(|analytics| Arc::new(analytics) as Arc<_>),
            },
            WebPage::default(),
            Sizes {
                part: self.part_size,
                largest_file: u64::MAX,
            },
            self.mistake.get(),
        );
        tokio::spawn(axum::serve(public, routers.public).into_future());
        tokio::spawn(axum::serve(admin, routers.admin).into_future());
        Ok(())
    }
}

pub fn chunk_path(data_dir: &Path, id: ChunkId) -> PathBuf {
    let name = id.to_string();
    data_dir.join("chunks").join(&name[..2]).join(name)
}

pub fn chunk_files(env: &Env, data_dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    // The data directory is missing before the first start.
    find_files(env, Path::new("/"), &mut files)?;
    files.retain(|path| path.starts_with(data_dir.join("chunks")));
    Ok(files)
}

pub fn chunk_of(file: &Path) -> ChunkId {
    let name = file.file_name().and_then(OsStr::to_str);
    name.unwrap().parse().unwrap()
}

pub fn intact_chunks(env: &Env, data_dir: &Path) -> io::Result<BTreeSet<ChunkId>> {
    let mut intact = BTreeSet::new();
    for path in chunk_files(env, data_dir)? {
        let id = chunk_of(&path);
        if hash_of(env, &path)? == id {
            intact.insert(id);
        }
    }
    Ok(intact)
}

/// A chunk that is not here is not damaged.
pub fn is_damaged(env: &Env, data_dir: &Path, id: ChunkId) -> io::Result<bool> {
    match hash_of(env, &chunk_path(data_dir, id)) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        hash => Ok(hash? != id),
    }
}

fn hash_of(env: &Env, file: &Path) -> io::Result<ChunkId> {
    let file = env.disk.open(file)?;
    let mut data = vec![0; file.size()? as usize];
    file.read_at(0, &mut data)?;
    Ok(ChunkId::of(&data))
}

fn find_files(env: &Env, folder: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in env.disk.read_dir(folder)? {
        match entry.kind {
            EntryKind::Folder => find_files(env, &entry.path, files)?,
            EntryKind::File { .. } | EntryKind::Other => files.push(entry.path),
        }
    }
    Ok(())
}

/// Notes every manifest before it is proposed.
struct Watched {
    metadata: Arc<dyn Group>,
    proposals: Proposals,
}

impl Metadata for Watched {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        if let Change::CommitVideo { object, .. } = &change {
            self.proposals.lock().unwrap().push(object.clone());
        }
        self.metadata.propose(request_id, change)
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        self.metadata.video(id)
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        self.metadata.videos()
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        self.metadata.processing(id)
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        self.metadata.upload(id)
    }
}

/// tokio ends the tasks of a dead node in an order that depends on what else the process has
/// started. The last one to go therefore closes the connections of all, in the order in which they
/// came.
#[derive(Default)]
struct Clients {
    accepted: AtomicU64,
    are_leaving: AtomicBool,
    left: Mutex<BTreeMap<u64, Connection>>,
}

struct Client {
    number: u64,
    connection: Option<Connection>,
    clients: Arc<Clients>,
}

impl Drop for Client {
    fn drop(&mut self) {
        if self.clients.are_leaving.load(Ordering::Relaxed)
            && let Some(connection) = self.connection.take()
        {
            let mut left = self.clients.left.lock().unwrap();
            left.insert(self.number, connection);
        }
    }
}

impl Deref for Client {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.connection.as_ref().unwrap()
    }
}

impl DerefMut for Client {
    fn deref_mut(&mut self) -> &mut Connection {
        self.connection.as_mut().unwrap()
    }
}

struct HttpListener {
    listener: Box<dyn Listener>,
    clients: Arc<Clients>,
}

impl axum::serve::Listener for HttpListener {
    type Io = Pin<Client>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Pin<Client>, SocketAddr) {
        let (connection, address) = self.listener.accept().await.unwrap();
        let client = Client {
            number: self.clients.accepted.fetch_add(1, Ordering::Relaxed),
            connection: Some(connection),
            clients: Arc::clone(&self.clients),
        };
        (Pin::new(client), address)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}
