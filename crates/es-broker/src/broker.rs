use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Context, Result};
use dashmap::DashMap;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::auth::{AuthMode, KeyStore};
use crate::catalog::{Tombstone, Tombstones};
use crate::config::Config;
use crate::coord::GroupCoordinator;
use crate::groups::GroupStore;
use crate::producers::ProducerRegistry;
use crate::raft::RaftHub;
use crate::schema::SchemaStore;
use crate::tiered_storage::TieredStore;
use crate::topic::{new_topic_uid, Topic, TopicConfig};
use es_protocol::TopicConfigPatch;

/// How long a dropped Raft peer connection waits before redialing.
const RAFT_RECONNECT_BACKOFF: std::time::Duration = std::time::Duration::from_secs(2);

pub struct Broker {
    pub config: Arc<Config>,
    pub topics: DashMap<String, Arc<Topic>>,
    pub groups: GroupStore,
    pub keys: Arc<KeyStore>,
    pub producers: Arc<ProducerRegistry>,
    pub coordinator: Arc<GroupCoordinator>,
    pub schemas: Arc<SchemaStore>,
    pub tiered_store: Option<Arc<dyn TieredStore>>,
    pub shutdown: CancellationToken,
    background: Mutex<Vec<JoinHandle<()>>>,
    /// The shared Raft transport, once `start_raft` has bound it. `None` on a
    /// broker that is not a cluster member.
    raft_hub: Mutex<Option<Arc<RaftHub>>>,
    /// Topics deleted on this member or reported deleted by a peer. See
    /// [`crate::catalog`].
    pub tombstones: Tombstones,
    /// Wakes the catalog exchange to send at once after a create or delete.
    pub catalog_changed: Arc<tokio::sync::Notify>,
}

/// `POST /topics` on a cluster member could not get the new topic onto a
/// majority of members. Answered with 503: the request was fine, the cluster
/// was not.
#[derive(Debug)]
pub struct NoQuorum(pub String);

impl std::fmt::Display for NoQuorum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NoQuorum {}

impl Broker {
    pub fn open(config: Config) -> Result<Arc<Self>> {
        let config = Arc::new(config);
        let topics_root = topics_root(&config.data_dir);
        let groups_root = groups_root(&config.data_dir);
        crate::fsutil::create_dir_all_private(&topics_root)
            .with_context(|| format!("create dir {:?}", topics_root))?;
        sweep_leftover_dirs(&topics_root);
        sweep_leftover_dirs(&config.data_dir.join("raft"));
        for f in [
            "api_keys.json",
            "schemas.json",
            "producers.json",
            crate::catalog::TOMBSTONES_FILE,
        ] {
            sweep_tmp_files(&config.data_dir, f);
        }

        let topics = DashMap::new();
        for entry in std::fs::read_dir(&topics_root)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = match entry.file_name().into_string() {
                Ok(s) => s,
                Err(_) => continue,
            };
            if crate::topic::validate_topic_name(&name).is_err() {
                tracing::warn!(dir = %name, "ignoring a directory that is not a valid topic name");
                continue;
            }
            if !entry.path().join("topic.json").exists() {
                // Not something this broker could have left behind since
                // creation became atomic, but older versions could. Keep the
                // data, skip the topic, say so.
                tracing::error!(topic = %name, "topic directory has no topic.json; skipping it");
                continue;
            }
            let topic = Topic::open(&topics_root, &name, &config)
                .with_context(|| format!("open topic {}", name))?;
            topics.insert(name, topic);
        }

        let groups = GroupStore::open(groups_root)?;
        let auth_required = config.auth_mode == AuthMode::Required;
        let (keys, _bootstrap_secret) = KeyStore::open(config.data_dir.clone(), auth_required)?;
        let producers = ProducerRegistry::open(config.data_dir.clone())?;
        let coordinator = Arc::new(GroupCoordinator::new(config.coord_member_timeout));
        let schemas = SchemaStore::open(config.data_dir.clone())?;
        let tombstones = Tombstones::open(&config.data_dir)?;
        let tiered_store: Option<Arc<dyn TieredStore>> =
            config.cold_storage_dir.as_ref().map(|dir| {
                let store: Arc<dyn TieredStore> =
                    Arc::new(crate::tiered_storage::LocalTieredStore::new(dir.clone()));
                store
            });

        Ok(Arc::new(Self {
            config,
            topics,
            groups,
            keys,
            producers,
            coordinator,
            schemas,
            tiered_store,
            shutdown: CancellationToken::new(),
            background: Mutex::new(Vec::new()),
            raft_hub: Mutex::new(None),
            tombstones,
            catalog_changed: Arc::new(tokio::sync::Notify::new()),
        }))
    }

    /// Bind the Raft transport and route every Raft-backed partition over it.
    ///
    /// A no-op on a broker that is not a cluster member. When it *is* one, a
    /// failure here is fatal to startup rather than a warning: a cluster member
    /// whose transport never came up serves reads and accepts writes from its
    /// own copy, reports healthy, and diverges silently.
    pub async fn start_raft(&self) -> Result<()> {
        self.config.validate_raft()?;
        let (node_id, bind) = match (self.config.raft_node_id, self.config.raft_bind) {
            (Some(id), Some(bind)) => (id, bind),
            _ => return Ok(()),
        };

        let hub = RaftHub::bind(
            node_id,
            bind,
            self.config.raft_peer_addrs.clone(),
            RAFT_RECONNECT_BACKOFF,
            self.config.raft_shared_secret.clone(),
        )
        .await
        .with_context(|| format!("bind the raft transport on {bind}"))?;

        for entry in self.topics.iter() {
            entry.value().attach_raft(&hub)?;
        }
        tracing::info!(
            node = node_id,
            bind = %hub.local_addr(),
            peers = self.config.raft_peer_addrs.len(),
            groups = hub.registered_groups(),
            "raft transport up"
        );
        *self.raft_hub.lock().unwrap() = Some(hub);
        Ok(())
    }

    fn raft_hub(&self) -> Option<Arc<RaftHub>> {
        self.raft_hub.lock().unwrap().clone()
    }

    /// A Raft member with peers: topics are kept the same on every member.
    fn has_peers(&self) -> bool {
        self.raft_hub().is_some() && !self.config.raft_peer_addrs.is_empty()
    }

    /// Spawn the retention reaper, the compactor, and the producer-state flusher.
    /// Idempotent — calling twice is a programming error and panics.
    pub fn start_background(self: &Arc<Self>) {
        let mut guard = self.background.lock().unwrap();
        assert!(guard.is_empty(), "background tasks already started");
        let reaper = crate::retention::spawn_reaper(
            self,
            self.config.retention_check_interval,
            self.config.segment_delete_grace,
            self.shutdown.clone(),
        );
        let compactor = crate::compaction::spawn_compactor(
            self,
            self.config.compaction_check_interval,
            self.config.segment_delete_grace,
            self.shutdown.clone(),
        );
        let flusher = crate::producers::spawn_flusher(
            self.producers.clone(),
            self.config.producer_flush_interval,
            self.shutdown.clone(),
        );
        let coord_expire = spawn_coord_expire(self.clone(), self.config.coord_expire_interval);
        let group_flusher = crate::groups::spawn_flusher(self, self.shutdown.clone());
        let partition_flusher = spawn_partition_flusher(self.clone(), self.config.flush_interval);
        guard.push(reaper);
        guard.push(compactor);
        guard.push(flusher);
        guard.push(coord_expire);
        guard.push(group_flusher);
        guard.push(partition_flusher);
        if let Some(hub) = self.raft_hub().filter(|_| self.has_peers()) {
            let catalog = crate::catalog::spawn(self, &hub)
                .expect("the catalog group is the first of its name on a fresh hub");
            guard.push(catalog);
        }
    }

    pub async fn shutdown_background(&self) {
        self.shutdown.cancel();
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.background.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }
    }

    /// `POST /topics`: create a topic on this member, and on a cluster member
    /// make sure a majority of the cluster hosts it before answering.
    ///
    /// Creating it here alone is not enough: a partition whose Raft group
    /// exists on a minority campaigns forever. The catalog exchange (see
    /// [`crate::catalog`]) takes the topic to every reachable peer; once every
    /// partition has elected a leader, a majority hosts it. If that does not
    /// happen within `topic_create_timeout`, the creation is undone — deleted
    /// here, and through its tombstone on any peer that did learn it — and
    /// the caller gets [`NoQuorum`] instead of a topic that can never commit.
    ///
    /// Returns whether the topic was created by this call. On a cluster
    /// member, a topic of the same name and partition count that already
    /// exists is not an error: a create sent to another member may have
    /// reached this one first, and scripts that create each topic on every
    /// member, as was once required, keep working.
    pub async fn create_topic_in_cluster(
        &self,
        name: &str,
        partitions: u32,
        patch: Option<&TopicConfigPatch>,
    ) -> Result<(Arc<Topic>, bool)> {
        if !self.has_peers() {
            return Ok((self.create_topic(name, partitions, patch)?, true));
        }
        if let Some(existing) = self.topic(name) {
            if existing.partitions.len() as u32 == partitions {
                return Ok((existing, false));
            }
            return Err(anyhow!(
                "topic '{}' already exists with {} partitions",
                name,
                existing.partitions.len()
            ));
        }
        let topic = self.create_topic(name, partitions, patch)?;
        let timeout = self.config.topic_create_timeout;
        if every_partition_has_a_leader(&topic, timeout).await {
            return Ok((topic, true));
        }
        if let Err(e) = self.delete_topic(name).await {
            tracing::warn!(topic = name, error = %e, "failed to undo a topic creation that reached no majority");
        }
        let members = self.config.raft_peer_addrs.len() + 1;
        Err(NoQuorum(format!(
            "topic '{name}' was not created: its partitions could not elect a leader within \
             {timeout:?}, so a majority of the {members} members did not get it. Retry once a \
             majority of members is up."
        ))
        .into())
    }

    pub fn create_topic(
        &self,
        name: &str,
        partitions: u32,
        patch: Option<&TopicConfigPatch>,
    ) -> Result<Arc<Topic>> {
        self.create_topic_with_uid(name, partitions, patch, new_topic_uid())
    }

    /// [`Self::create_topic`] under a given uid, as a topic learned from a
    /// peer is created.
    pub fn create_topic_with_uid(
        &self,
        name: &str,
        partitions: u32,
        patch: Option<&TopicConfigPatch>,
        uid: u64,
    ) -> Result<Arc<Topic>> {
        if self.topics.contains_key(name) {
            return Err(anyhow!("topic '{}' already exists", name));
        }
        let topic = Topic::create_with_uid(
            &topics_root(&self.config.data_dir),
            name,
            partitions,
            &self.config,
            patch,
            uid,
        )?;
        // Topics are created while the broker is running, so a new one has to
        // join the transport now. Doing it at startup only would leave every
        // topic created after boot unreplicated.
        if let Some(hub) = self.raft_hub() {
            if let Err(e) = topic.attach_raft(&hub) {
                // Undo the creation rather than keep a topic that accepts
                // writes it will never replicate.
                topic.detach_raft(&hub);
                let _ = std::fs::remove_dir_all(topics_root(&self.config.data_dir).join(name));
                return Err(e);
            }
        }
        self.topics.insert(name.to_string(), topic.clone());
        self.catalog_changed.notify_one();
        Ok(topic)
    }

    pub fn update_topic_config(
        &self,
        name: &str,
        patch: &TopicConfigPatch,
    ) -> Result<Arc<TopicConfig>> {
        let topic = self
            .topic(name)
            .ok_or_else(|| anyhow!("topic '{}' not found", name))?;
        topic.update_config(patch, &self.config)
    }

    pub fn topic(&self, name: &str) -> Option<Arc<Topic>> {
        self.topics.get(name).map(|r| r.clone())
    }

    pub fn list_topics(&self) -> Vec<String> {
        let mut names: Vec<String> = self.topics.iter().map(|kv| kv.key().clone()).collect();
        names.sort();
        names
    }

    pub async fn delete_topic(&self, name: &str) -> Result<Arc<Topic>> {
        let (_, topic) = self
            .topics
            .remove(name)
            .ok_or_else(|| anyhow!("topic '{}' not found", name))?;
        if let Some(hub) = self.raft_hub() {
            topic.detach_raft(&hub);
        }
        if self.has_peers() {
            // Without it, the next catalog from a peer still holding the
            // topic would bring it straight back.
            let t = Tombstone {
                name: name.to_string(),
                uid: topic.uid(),
            };
            if let Err(e) = self.tombstones.record(t) {
                tracing::warn!(topic = name, error = %e, "failed to persist the topic's tombstone");
            }
            self.catalog_changed.notify_one();
        }
        // Stop the Raft node and apply loops before touching their files. A
        // node loop left running wrote its state again a moment later —
        // recreating the raft directory that had just been deleted.
        for p in &topic.partitions {
            p.shutdown().await;
        }
        // Rename first, delete second: a crash part-way leaves a `~deleting-`
        // directory that the next boot sweeps, never a half-deleted topic
        // that the next boot tries (and fails) to open.
        let dirs = [
            topics_root(&self.config.data_dir),
            self.config.data_dir.join("raft"),
        ];
        let name_owned = name.to_string();
        tokio::task::spawn_blocking(move || {
            for root in dirs {
                let src = root.join(&name_owned);
                if !src.exists() {
                    continue;
                }
                let doomed = root.join(format!(
                    "{}{}-{:08x}",
                    crate::topic::DELETING_PREFIX,
                    name_owned,
                    rand::random::<u32>()
                ));
                match std::fs::rename(&src, &doomed) {
                    Ok(()) => {
                        let _ = crate::fsutil::fsync_dir(&root);
                        if let Err(e) = std::fs::remove_dir_all(&doomed) {
                            tracing::warn!(dir = ?doomed, error = %e, "failed to remove deleted topic data; it will be retried at startup");
                        }
                    }
                    Err(e) => {
                        tracing::warn!(dir = ?src, error = %e, "failed to clean up topic directory")
                    }
                }
            }
        })
        .await
        .map_err(|e| anyhow!("delete task: {e}"))?;
        self.purge_topic_state(name).await;
        Ok(topic)
    }

    /// What outlives a topic's own directories: group offsets, producer
    /// sequence windows and cold segments. A topic recreated under the same
    /// name inherited all three — consumers resumed at offsets of the old
    /// log, producers' records were dropped as "duplicates" of old offsets.
    /// The topic is already gone when this runs, so a failure is logged
    /// rather than reported as a failed delete.
    async fn purge_topic_state(&self, name: &str) {
        if let Err(e) = self.groups.purge_topic(name).await {
            tracing::warn!(topic = name, error = %e, "failed to purge group offsets of deleted topic");
        }
        if let Err(e) = self.producers.purge_topic(name).await {
            tracing::warn!(topic = name, error = %e, "failed to purge producer state of deleted topic");
        }
        if let Some(store) = self.tiered_store.clone() {
            let name = name.to_string();
            let res = tokio::task::spawn_blocking(move || store.purge_topic(&name)).await;
            match res {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "failed to purge cold segments of deleted topic")
                }
                Err(e) => tracing::warn!(error = %e, "cold purge task failed"),
            }
        }
    }
}

/// Wait until every Raft partition of `topic` knows a leader, or `timeout`.
///
/// A leader of a fresh group was elected by a majority of members, each of
/// which hosts the topic: this is the proof that the topic has a quorum.
async fn every_partition_has_a_leader(topic: &Topic, timeout: std::time::Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let mut all = true;
        for p in topic.raft_partitions() {
            if let crate::partition_handle::PartitionHandle::Raft(raft) = p {
                if raft.raft_state().lock().await.leader_hint.is_none() {
                    all = false;
                    break;
                }
            }
        }
        if all {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Remove `~creating-*` / `~deleting-*` directories left by a crash.
fn sweep_leftover_dirs(root: &std::path::Path) {
    let Ok(rd) = std::fs::read_dir(root) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(crate::topic::CREATING_PREFIX)
            || name.starts_with(crate::topic::DELETING_PREFIX)
        {
            tracing::warn!(dir = ?entry.path(), "removing leftover of an interrupted topic create/delete");
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

/// Remove temp files `write_atomic` left next to `file` in `dir`.
fn sweep_tmp_files(dir: &std::path::Path, file: &str) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(file) && crate::fsutil::is_atomic_tmp_leftover(&name) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// With `flush_every_records > 1`, fsync partitions holding unsynced records
/// every `interval`.
fn spawn_partition_flusher(broker: Arc<Broker>, interval: std::time::Duration) -> JoinHandle<()> {
    let cancel = broker.shutdown.clone();
    let weak = Arc::downgrade(&broker);
    drop(broker);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = tokio::time::sleep(interval) => {}
            }
            let Some(b) = weak.upgrade() else { return };
            let parts: Vec<Arc<crate::partition::Partition>> = b
                .topics
                .iter()
                .flat_map(|t| {
                    t.value()
                        .partitions
                        .iter()
                        .map(|p| p.inner().clone())
                        .collect::<Vec<_>>()
                })
                .collect();
            drop(b);
            let _ = tokio::task::spawn_blocking(move || {
                for p in parts {
                    if let Err(e) = p.sync_pending() {
                        tracing::error!(partition = p.id, error = %e, "interval fsync failed");
                    }
                }
            })
            .await;
            // One last pass after shutdown was requested, then stop.
            if cancel.is_cancelled() {
                return;
            }
        }
    })
}

pub fn topics_root(data_dir: &std::path::Path) -> PathBuf {
    data_dir.join("topics")
}

pub fn groups_root(data_dir: &std::path::Path) -> PathBuf {
    data_dir.join("groups")
}

fn spawn_coord_expire(broker: Arc<Broker>, interval: std::time::Duration) -> JoinHandle<()> {
    let cancel = broker.shutdown.clone();
    let weak = Arc::downgrade(&broker);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(interval) => {}
            }
            let Some(b) = weak.upgrade() else {
                break;
            };
            b.coordinator.expire_stale(&b).await;
        }
        tracing::info!("coord: expire task stopped");
    })
}
