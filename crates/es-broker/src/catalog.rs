//! The cluster's topic catalog: how a topic created or deleted on one member
//! reaches every other member, including one that was down at the time.
//!
//! Topics used to be local to the broker that created them. A partition's Raft
//! group only exists on a member that hosts the topic, and the transport drops
//! frames for a group it does not host — so a topic created on one member of
//! three stayed a candidate forever, campaigning to peers that discarded every
//! vote request, and a member that came back later never heard of it.
//!
//! Each member now sends every peer its catalog — the topics it hosts, and the
//! ones it has deleted — right after a create or a delete, and every
//! [`Config::catalog_interval`](crate::Config::catalog_interval) otherwise. A
//! member that receives a topic it lacks creates it, and from then on its
//! partitions take part in their Raft groups like any other. A member that
//! was down gets the next periodic send once its peers reach it again.
//!
//! # Deletes and uids
//!
//! A topic deleted on one member would be learned straight back from a peer
//! that still holds it, so a delete leaves a **tombstone**, persisted in
//! `deleted_topics.json` and sent with the catalog: a member holding a topic
//! another has tombstoned deletes it, and no member learns a tombstoned topic.
//!
//! A tombstone names a topic by name *and uid*. The uid is drawn at `POST
//! /topics` and travels with the topic, so the same name created again later
//! is a different topic, not the one that was deleted. Two members that create
//! one name concurrently end up with two uids for one Raft group; both adopt
//! the lower. Topics from before uids existed have uid 0 on every member.
//!
//! # Limits
//!
//! The catalog rides the Raft transport, under the reserved group
//! [`CATALOG_GROUP`]: it is the one authenticated channel between members. A
//! broker from before this message existed cannot decode it and drops the
//! connection, so upgrade every member together. Config changes (`PUT
//! /topics/:name/config`) are not propagated: a learned topic gets the config
//! it was created with.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use es_protocol::TopicConfigPatch;

use crate::broker::Broker;
use crate::raft::messages::Catalog;
use crate::raft::{Message, NodeId, Outbound, RaftHub};

/// The Raft-transport group the catalog travels on. `~` cannot appear in a
/// topic name, and a partition's group always contains `/`, so it collides
/// with neither.
pub const CATALOG_GROUP: &str = "~catalog";

/// File, in the data directory, holding the tombstones.
pub const TOMBSTONES_FILE: &str = "deleted_topics.json";

/// Tombstones kept. One per deleted topic, a few dozen bytes each; the oldest
/// go first. A member that comes back holding a topic whose tombstone has been
/// dropped would spread it again, which takes this many deletes during its
/// absence.
const MAX_TOMBSTONES: usize = 10_000;

/// A deleted topic: which name, and which creation of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tombstone {
    pub name: String,
    pub uid: u64,
}

/// One topic as a peer needs it to create the same one.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogTopic {
    pub name: String,
    pub uid: u64,
    pub partitions: u32,
    #[serde(default)]
    pub config: TopicConfigPatch,
}

/// What a member sends its peers.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Digest {
    #[serde(default)]
    pub topics: Vec<CatalogTopic>,
    #[serde(default)]
    pub deleted: Vec<Tombstone>,
}

/// The persisted list of deleted topics.
pub struct Tombstones {
    path: PathBuf,
    list: Mutex<Vec<Tombstone>>,
    cap: usize,
}

impl Tombstones {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join(TOMBSTONES_FILE);
        let list = match std::fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).with_context(|| format!("parse {:?}", path))?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).with_context(|| format!("read {:?}", path)),
        };
        Ok(Self {
            path,
            list: Mutex::new(list),
            cap: MAX_TOMBSTONES,
        })
    }

    pub fn contains(&self, name: &str, uid: u64) -> bool {
        self.list
            .lock()
            .unwrap()
            .iter()
            .any(|t| t.name == name && t.uid == uid)
    }

    /// Remember a deleted topic. A no-op when it is already known.
    pub fn record(&self, t: Tombstone) -> Result<()> {
        let mut list = self.list.lock().unwrap();
        if list.contains(&t) {
            return Ok(());
        }
        list.push(t);
        let excess = list.len().saturating_sub(self.cap);
        list.drain(..excess);
        crate::topic::write_json_atomic(&self.path, &*list)
    }

    pub fn snapshot(&self) -> Vec<Tombstone> {
        self.list.lock().unwrap().clone()
    }
}

/// This member's catalog, as it is sent.
pub fn digest(broker: &Broker) -> Digest {
    let topics = broker
        .topics
        .iter()
        .map(|kv| {
            let t = kv.value();
            CatalogTopic {
                name: t.name.clone(),
                uid: t.uid(),
                partitions: t.partitions.len() as u32,
                config: t.config_patch(),
            }
        })
        .collect();
    Digest {
        topics,
        deleted: broker.tombstones.snapshot(),
    }
}

/// Bring this member in line with a peer's catalog: delete what the peer has
/// deleted, create what the peer hosts and this member lacks.
///
/// Deletes first, so a name deleted and created again is dropped in its old
/// form before it is learned in its new one.
pub async fn merge(broker: &Broker, from: NodeId, digest: Digest) {
    for t in digest.deleted {
        if broker
            .topic(&t.name)
            .is_some_and(|topic| topic.uid() == t.uid)
        {
            tracing::info!(topic = %t.name, peer = from, "topic was deleted on a peer; deleting it here");
            if let Err(e) = broker.delete_topic(&t.name).await {
                tracing::warn!(topic = %t.name, error = %e, "failed to delete a topic a peer deleted");
            }
        }
        if let Err(e) = broker.tombstones.record(t) {
            tracing::warn!(error = %e, "failed to persist a topic tombstone");
        }
    }
    for t in digest.topics {
        if broker.tombstones.contains(&t.name, t.uid) {
            continue;
        }
        match broker.topic(&t.name) {
            Some(local) if local.uid() == t.uid => {}
            Some(local) => {
                if local.partitions.len() as u32 != t.partitions {
                    tracing::warn!(
                        topic = %t.name,
                        peer = from,
                        here = local.partitions.len(),
                        there = t.partitions,
                        "a peer holds this topic with another partition count"
                    );
                }
                if t.uid < local.uid() {
                    if let Err(e) = local.set_uid(t.uid) {
                        tracing::warn!(topic = %t.name, error = %e, "failed to adopt a peer's topic uid");
                    }
                }
            }
            None => {
                match broker.create_topic_with_uid(&t.name, t.partitions, Some(&t.config), t.uid) {
                    Ok(_) => {
                        tracing::info!(topic = %t.name, partitions = t.partitions, peer = from, "created a topic learned from a peer")
                    }
                    // Most likely a create racing this one on the same name.
                    Err(e) => {
                        tracing::warn!(topic = %t.name, peer = from, error = %e, "failed to create a topic learned from a peer")
                    }
                }
            }
        }
    }
}

/// Register the catalog group on `hub` and run the exchange until the broker
/// shuts down.
pub fn spawn(broker: &Arc<Broker>, hub: &Arc<RaftHub>) -> Result<JoinHandle<()>> {
    let (in_tx, mut in_rx) = mpsc::unbounded_channel::<Message>();
    let (out_tx, out_rx) = mpsc::unbounded_channel::<Outbound>();
    hub.register(CATALOG_GROUP, in_tx, out_rx)?;
    let me = hub.node_id();
    let weak = Arc::downgrade(broker);
    let cancel = broker.shutdown.clone();
    let changed = broker.catalog_changed.clone();
    // An interval, not a sleep re-armed each pass: peers' catalogs arrive
    // about as often as ours leave, and would keep pushing a sleep back.
    let mut tick = tokio::time::interval(broker.config.catalog_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                msg = in_rx.recv() => {
                    let Some(msg) = msg else { break };
                    let Message::Catalog(c) = msg else { continue };
                    let Some(b) = weak.upgrade() else { break };
                    match serde_json::from_slice::<Digest>(&c.data) {
                        Ok(d) => merge(&b, c.sender, d).await,
                        Err(e) => tracing::warn!(peer = c.sender, error = %e, "unreadable topic catalog from a peer"),
                    }
                    continue;
                }
                _ = changed.notified() => {}
                _ = tick.tick() => {}
            }
            let Some(b) = weak.upgrade() else { break };
            let data = match serde_json::to_vec(&digest(&b)) {
                Ok(d) => d,
                Err(e) => {
                    tracing::error!(error = %e, "failed to encode the topic catalog");
                    continue;
                }
            };
            drop(b);
            let msg = Message::Catalog(Catalog { sender: me, data });
            if out_tx.send(Outbound::Broadcast(msg)).is_err() {
                break;
            }
        }
        tracing::debug!(node = me, "topic catalog exchange stopped");
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tombstones_persist_dedupe_and_stay_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let t = Tombstones::open(dir.path()).unwrap();
        let a = Tombstone {
            name: "a".into(),
            uid: 1,
        };
        t.record(a.clone()).unwrap();
        t.record(a.clone()).unwrap();
        assert_eq!(t.snapshot(), vec![a.clone()]);
        let mut t = Tombstones::open(dir.path()).unwrap();
        assert!(t.contains("a", 1));
        assert!(!t.contains("a", 2), "another creation of the name");
        t.cap = 3;
        for uid in 0..3 {
            t.record(Tombstone {
                name: "b".into(),
                uid,
            })
            .unwrap();
        }
        assert_eq!(t.snapshot().len(), 3);
        assert!(!t.contains("a", 1), "the oldest goes first");
    }
}
