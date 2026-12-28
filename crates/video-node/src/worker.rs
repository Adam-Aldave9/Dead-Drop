use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf, pin::pin, sync::Arc};

use anyhow::Context;
use tracing::info;
use video_env::Env;
use video_meta::RemoteGroup;
use video_rpc::{ClusterChunks, KnownMap};
use video_types::{Epoch, FFMPEG_VERSION, NodeId};
use video_worker::{Ffmpeg, JobFolders, Worker};

/// For a process that only does jobs. It has no number and serves nobody.
pub struct WorkerConfig {
    /// The same list as on every node.
    pub metadata_nodes: BTreeMap<NodeId, String>,
    /// Where jobs keep their files until these are stored as chunks. It must exist already.
    pub folder: PathBuf,
    pub jobs_at_once: NonZeroUsize,
}

/// Does jobs until `shutdown` completes, and then gives back those that are not done.
pub async fn work(
    env: Env,
    config: WorkerConfig,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let map = Arc::new(KnownMap::new(env.clone()));
    let chunks = Arc::new(ClusterChunks::new(env.clone(), Arc::clone(&map)));
    let group = RemoteGroup::new(env.clone(), &config.metadata_nodes, Arc::clone(&map))?;
    let group = Arc::new(group);
    let tools = Ffmpeg::open(env.clone(), Arc::clone(&chunks) as Arc<_>).await;
    let tools = tools.with_context(|| format!("a worker needs FFmpeg {FFMPEG_VERSION}"))?;
    let shown = config.folder.display().to_string();
    let folders = JobFolders::open(env.clone(), config.folder).await;
    let folders = folders.with_context(|| format!("cannot keep the files of jobs in {shown}"))?;
    let worker = Worker::new(
        env,
        Arc::clone(&group) as Arc<_>,
        Arc::clone(&chunks) as Arc<_>,
        Arc::new(tools),
        folders,
    );

    let mut shutdown = pin!(shutdown);
    let working = async {
        // Without the map it could not read any original, and its first jobs would fail.
        tokio::select! {
            biased;
            () = &mut shutdown => return,
            () = map.newer_than(Epoch::default()) => {}
        }
        worker.run(config.jobs_at_once, shutdown).await;
    };
    tokio::select! {
        never = group.keep_asking_for_news() => never,
        () = working => {}
    }
    chunks.shutdown().await;
    info!("stopped");
    Ok(())
}
