//! Three real chunk servers, some of which die while FFmpeg reads from them.

use std::{
    collections::BTreeMap,
    future::pending,
    net::Ipv4Addr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use futures_util::stream;
use tokio::runtime::{Builder, Runtime};
use video_env::{Env, Listener};
use video_rpc::{ClusterChunks, KnownMap, Services};
use video_types::{
    ChunkId, Chunks, ClusterMap, CommandSet, Epoch, FailureDomain, Homes, InstanceId, News, Node,
    NodeChunks, NodeId, NodeState, Object, Reply, StoreError,
};
use video_worker::{Call, CallError, Ffmpeg, Tool};

use super::{Stored, make, options, until};

const NODES: u64 = 3;
const CLIP: &str = "-f lavfi -i testsrc2=size=640x360:rate=30 -t 20 -c:v libx264 -preset ultrafast \
                    -qp 0 -g 30";

/// Its own runtime takes every connection with it when it goes.
struct Server {
    runtime: Mutex<Option<Runtime>>,
    chunks: Arc<Served>,
}

struct Served {
    stored: Stored,
    /// Of all nodes together.
    reads: Arc<AtomicUsize>,
    /// The node that gets this read never answers it.
    last_read: usize,
    has_last_read: AtomicUsize,
}

impl NodeChunks for Served {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        // The server takes no more writes while too many of the buffers it handed out are in use.
        self.stored.put(id, Bytes::copy_from_slice(&data))
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        if self.reads.fetch_add(1, Ordering::SeqCst) + 1 == self.last_read {
            self.has_last_read.store(1, Ordering::SeqCst);
            return Box::pin(pending());
        }
        Box::pin(async move { Ok(self.stored.get(id, Homes::Three).await?.data) })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        self.stored.confirm(ids)
    }

    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        let stored = self.stored.lock();
        let have = ids.iter().map(|id| stored.contains_key(id)).collect();
        Box::pin(async move { Ok(have) })
    }
}

fn known(map: &ClusterMap) -> Arc<KnownMap> {
    let known = KnownMap::new(Env::real());
    known.hear(News {
        newer_map: Some(map.clone()),
        ..News::default()
    });
    Arc::new(known)
}

struct Cluster {
    servers: Vec<Server>,
    chunks: Arc<ClusterChunks>,
}

impl Cluster {
    /// The node that gets the read with this number can then be found with `dying`.
    async fn start(last_read: usize) -> Self {
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for number in 1..=NODES {
            let runtime = Builder::new_multi_thread().enable_all().build().unwrap();
            let listening = runtime.spawn(async {
                let any = (Ipv4Addr::LOCALHOST, 0).into();
                Env::real().network.listen(any).await.unwrap()
            });
            let listener = listening.await.unwrap();
            let node = Node {
                instance_id: InstanceId::from_bytes([number as u8; 16]),
                address: listener.local_addr().unwrap().to_string(),
                capacity: 1,
                failure_domain: FailureDomain::new(number.to_string()),
                state: NodeState::Up,
                commands: CommandSet::NEWEST,
            };
            nodes.insert(NodeId::new(number), node);
            listeners.push((runtime, listener));
        }
        let map = ClusterMap {
            epoch: Epoch::new(1),
            nodes,
        };
        let reads = Arc::new(AtomicUsize::new(0));
        let servers = listeners.into_iter().map(|(runtime, listener)| {
            let chunks = Arc::new(Served {
                stored: Stored::default(),
                reads: Arc::clone(&reads),
                last_read,
                has_last_read: AtomicUsize::new(0),
            });
            let services = Services {
                chunks: Arc::clone(&chunks) as Arc<_>,
                metadata: None,
                map: known(&map),
            };
            runtime.spawn(serve(listener, services));
            Server {
                runtime: Mutex::new(Some(runtime)),
                chunks,
            }
        });
        Self {
            servers: servers.collect(),
            chunks: Arc::new(ClusterChunks::new(Env::real(), known(&map))),
        }
    }

    async fn store(&self, file: &[u8]) -> Object {
        let (chunks, original) = Stored::with(file);
        let chunks = std::mem::take(&mut *chunks.lock());
        for (id, data) in chunks {
            self.chunks.put(id, data).await.unwrap();
        }
        let all = original.chunks().len();
        let holds_all = |server: &Server| server.chunks.stored.lock().len() == all;
        until(|| self.servers.iter().all(holds_all)).await;
        original
    }

    fn dying(&self) -> Option<&Server> {
        let mut servers = self.servers.iter();
        servers.find(|server| server.chunks.has_last_read.load(Ordering::SeqCst) == 1)
    }

    async fn pictures(&self, original: &Object) -> Result<Vec<u8>, CallError> {
        let chunks = Arc::clone(&self.chunks) as Arc<_>;
        let ffmpeg = Ffmpeg::open(Env::real(), chunks).await.unwrap();
        let folder = tempfile::tempdir().unwrap();
        let call = Call {
            tool: Tool::Ffmpeg,
            input_options: vec![],
            output_options: options("-map 0:v:0 -f framemd5 -"),
        };
        ffmpeg.call(call, original, folder.path()).await
    }
}

impl Server {
    fn die(&self) {
        let runtime = self.runtime.lock().unwrap().take();
        runtime.unwrap().shutdown_background();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.lock().unwrap().take() {
            runtime.shutdown_background();
        }
    }
}

async fn serve(listener: Box<dyn Listener>, services: Services) {
    let connections = stream::unfold(listener, |listener| async move {
        let (connection, _) = listener.accept().await.ok()?;
        Some((connection, listener))
    });
    video_rpc::serve(connections, services, pending())
        .await
        .unwrap();
}

fn clip() -> Vec<u8> {
    make(tempfile::tempdir().unwrap().path(), "clip.mp4", CLIP)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the FFmpeg of the image"]
async fn ffmpeg_does_not_notice_that_a_node_dies() {
    let clip = clip();
    let healthy = Cluster::start(0).await;
    let original = healthy.store(&clip).await;
    let expected = healthy.pictures(&original).await.unwrap();
    let chunks = original.chunks().len();
    let lines = String::from_utf8(expected.clone()).unwrap();
    assert_eq!(
        lines.lines().filter(|line| !line.starts_with('#')).count(),
        600
    );
    assert!(chunks > 50, "{chunks}");

    for last_read in [1, chunks / 2, chunks - 1] {
        let cluster = Cluster::start(last_read).await;
        cluster.store(&clip).await;
        let death = async {
            until(|| cluster.dying().is_some()).await;
            cluster.dying().unwrap().die();
        };
        let (pictures, ()) = tokio::join!(cluster.pictures(&original), death);
        assert!(
            pictures.unwrap() == expected,
            "read {last_read} of {chunks}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the FFmpeg of the image"]
async fn a_job_fails_if_no_copy_is_left() {
    let clip = clip();
    let cluster = Cluster::start(0).await;
    let original = cluster.store(&clip).await;
    let lost = original.chunks()[original.chunks().len() / 2];
    for server in &cluster.servers {
        server.chunks.stored.lock().remove(&lost);
    }
    let result = cluster.pictures(&original).await;
    assert!(
        matches!(result, Err(CallError::Original(StoreError::NotFound(id))) if id == lost),
        "{result:?}"
    );
}
