use std::{collections::BTreeMap, error::Error, future::pending, sync::Arc};

use anyhow::{Context, bail};
use tracing::warn;
use video_env::Env;
use video_meta::{GroupMetadata, Profile, RaftMetadata, RaftSettings, RaftStorage, RemoteGroup};
use video_rpc::{ClusterChunks, KnownMap, MetadataServices, Services};
use video_storage::{ChunkStore, DataDir, DiskCheck, Repair};
use video_types::{
    Cluster, CommandSet, EventLog, FailureDomain, GarbageLimits, LiveLists, Metadata, Node, NodeId,
    NodeState,
};

use crate::StorageConfig;

/// What a node does besides serving HTTP.
pub(crate) enum Role {
    /// Nothing.
    Gateway { group: Arc<RemoteGroup> },
    /// It stores chunks.
    Storage {
        store: ChunkStore,
        node_id: NodeId,
        node: Node,
        garbage: GarbageLimits,
        group: Arc<RemoteGroup>,
    },
    /// It stores chunks and keeps the metadata, together with the others on the list.
    Metadata {
        store: ChunkStore,
        node_id: NodeId,
        profile: Profile,
        garbage: GarbageLimits,
        metadata: Arc<RaftMetadata>,
        group: Arc<GroupMetadata>,
    },
}

impl Role {
    pub(crate) async fn open(
        env: &Env,
        config: Option<StorageConfig>,
        metadata_nodes: BTreeMap<NodeId, String>,
        map: &Arc<KnownMap>,
    ) -> anyhow::Result<Self> {
        let remote_group = |nodes| {
            let group = RemoteGroup::new(env.clone(), nodes, Arc::clone(map))?;
            anyhow::Ok(Arc::new(group))
        };
        let Some(config) = config else {
            let group = remote_group(&metadata_nodes)?;
            return Ok(Self::Gateway { group });
        };
        let node_id = config.node_id;
        let address = address(&config, &metadata_nodes)?;
        let alone = || FailureDomain::new(format!("node-{node_id}"));
        let failure_domain = config.failure_domain.clone().unwrap_or_else(alone);

        let data_dir = DataDir::open(env.clone(), config.data_dir.clone())
            .await
            .with_context(|| format!("cannot use {}", config.data_dir.display()))?;
        // The chunk store keeps the folder locked, for the metadata as well.
        let store = ChunkStore::open(data_dir, config.capacity, config.deletion)
            .await
            .context("cannot open the chunk store")?;
        if !metadata_nodes.contains_key(&node_id) {
            // It takes no part in the group, but it needs an ID that is lost only with its disk.
            let storage = RaftStorage::open(env.clone(), config.data_dir).await;
            let storage = storage.context("cannot read this node's instance ID")?;
            let node = Node {
                instance_id: storage.instance_id,
                address,
                capacity: config.capacity,
                failure_domain,
                state: NodeState::Up,
                commands: CommandSet::NEWEST,
            };
            return Ok(Self::Storage {
                store,
                node_id,
                node,
                garbage: config.garbage,
                group: remote_group(&metadata_nodes)?,
            });
        }
        let settings = RaftSettings {
            node_id,
            nodes: metadata_nodes,
            snapshot_every: config.snapshot_every,
            silence: config.silence,
            garbage: config.garbage,
        };
        let metadata = RaftMetadata::open(env.clone(), config.data_dir, settings)
            .await
            .context("cannot open the metadata")?;
        let metadata = Arc::new(metadata);
        Ok(Self::Metadata {
            store,
            node_id,
            profile: Profile {
                address,
                capacity: config.capacity,
                failure_domain,
            },
            garbage: config.garbage,
            group: Arc::new(GroupMetadata::new(Arc::clone(&metadata))?),
            metadata,
        })
    }

    /// What this node offers to the others. A gateway offers nothing.
    pub(crate) fn services(&self, map: &Arc<KnownMap>) -> Option<Services> {
        let (store, metadata) = match self {
            Self::Gateway { .. } => return None,
            Self::Storage { store, .. } => (store, None),
            Self::Metadata {
                store, metadata, ..
            } => (store, Some(MetadataServices::of(metadata))),
        };
        Some(Services {
            chunks: Arc::new(store.clone()),
            metadata,
            map: Arc::clone(map),
        })
    }

    /// What the clients of this node see.
    pub(crate) fn metadata(&self) -> (Arc<dyn Metadata>, Arc<dyn Cluster>) {
        match self {
            Self::Gateway { group } | Self::Storage { group, .. } => {
                (Arc::clone(group) as Arc<_>, Arc::clone(group) as Arc<_>)
            }
            Self::Metadata { group, .. } => {
                (Arc::clone(group) as Arc<_>, Arc::clone(group) as Arc<_>)
            }
        }
    }

    /// Takes part in the cluster until something fails for good. It can be dropped at any time. A
    /// leader publishes to `events`.
    pub(crate) async fn work(
        &self,
        env: &Env,
        map: &Arc<KnownMap>,
        chunks: &Arc<ClusterChunks>,
        events: Option<Arc<dyn EventLog>>,
    ) -> anyhow::Error {
        let repair = |node_id, store: &ChunkStore, live_lists: Arc<dyn LiveLists>, limits| Repair {
            env: env.clone(),
            node_id,
            store: store.clone(),
            live_lists,
            chunks: Arc::clone(chunks),
            map: Arc::clone(map),
            limits,
        };
        let disk_check = |store: &ChunkStore| DiskCheck {
            env: env.clone(),
            store: store.clone(),
            period: DiskCheck::WEEK,
        };
        match self {
            Self::Gateway { group } => group.keep_asking_for_news().await,
            Self::Storage {
                store,
                node_id,
                node,
                garbage,
                group,
            } => {
                let counters = || store.counters();
                let repair = repair(*node_id, store, Arc::clone(group) as Arc<_>, *garbage);
                let disk_check = disk_check(store);
                tokio::select! {
                    never = repair.keep_repairing() => never,
                    never = disk_check.keep_checking() => never,
                    never = group.keep_checking_in(*node_id, node.clone(), counters) => never,
                }
            }
            Self::Metadata {
                store,
                node_id,
                profile,
                garbage,
                metadata,
                group,
            } => {
                let create_group = async {
                    match metadata.create_group().await {
                        Ok(()) => pending().await,
                        Err(error) => error,
                    }
                };
                let publish_events = async {
                    match &events {
                        Some(log) => metadata.publish_events(&**log).await,
                        None => pending().await,
                    }
                };
                let counters = || store.counters();
                let repair = repair(*node_id, store, Arc::clone(group) as Arc<_>, *garbage);
                let disk_check = disk_check(store);
                tokio::select! {
                    error = create_group => {
                        anyhow::Error::new(error).context("cannot create the metadata group")
                    }
                    error = metadata.stopped() => {
                        anyhow::Error::new(error).context("the metadata has failed")
                    }
                    never = metadata.watch_nodes() => never,
                    never = metadata.replace_lost_disks() => never,
                    never = metadata.process_older_videos() => never,
                    never = metadata.end_lost_leases() => never,
                    never = publish_events => never,
                    never = repair.keep_repairing() => never,
                    never = disk_check.keep_checking() => never,
                    never = group.keep_checking_in(profile.clone(), map, counters) => never,
                }
            }
        }
    }

    /// Lets another node lead, if this one does.
    pub(crate) async fn hand_over(&self) {
        match self {
            Self::Gateway { .. } | Self::Storage { .. } => {}
            Self::Metadata { metadata, .. } => metadata.hand_over().await,
        }
    }

    /// Call this once the node answers no more requests.
    pub(crate) async fn shutdown(&self) {
        match self {
            Self::Gateway { .. } => {}
            Self::Storage { store, .. } => close(store).await,
            Self::Metadata {
                store, metadata, ..
            } => {
                close(store).await;
                metadata.shutdown().await;
            }
        }
    }
}

/// If this fails, every chunk counts as just used after the next start, as after a crash.
async fn close(store: &ChunkStore) {
    if let Err(error) = store.close().await {
        let error = &error as &dyn Error;
        warn!(error, "cannot save the chunk ages");
    }
}

/// Where the other nodes reach this one.
fn address(
    config: &StorageConfig,
    metadata_nodes: &BTreeMap<NodeId, String>,
) -> anyhow::Result<String> {
    let node_id = config.node_id;
    match (metadata_nodes.get(&node_id), &config.address) {
        (Some(listed), Some(own)) if listed != own => {
            bail!("node {node_id} is {listed} on the list of metadata nodes, but {own} by itself")
        }
        (Some(address), _) | (None, Some(address)) => Ok(address.clone()),
        (None, None) => {
            bail!("node {node_id} is not one of the metadata nodes, so it needs an address")
        }
    }
}
