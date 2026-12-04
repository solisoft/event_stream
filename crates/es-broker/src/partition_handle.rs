use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio_util::sync::CancellationToken;

use crate::partition::{AppendRecord, Durability, Partition};
use crate::raft::{RaftHub, Timing};
use crate::raft_partition::{RaftPartition, RaftPartitionConfig, RaftTransportConfig};
use crate::storage::record::Record;
use crate::storage::segment::Segment;
use es_protocol::RecordDto;

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub node_id: crate::raft::NodeId,
    pub peers: Vec<crate::raft::NodeId>,
    pub raft_store_dir: PathBuf,
    pub timing: Timing,
    pub snapshot_after_applies: u32,
    pub bind: Option<SocketAddr>,
    pub peer_addrs: BTreeMap<crate::raft::NodeId, SocketAddr>,
    /// Pre-shared secret peers must present in the raft handshake.
    pub shared_secret: Option<crate::raft::SharedSecret>,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            node_id: 0,
            peers: Vec::new(),
            raft_store_dir: PathBuf::from("."),
            timing: Timing::default(),
            snapshot_after_applies: 1024,
            bind: None,
            peer_addrs: BTreeMap::new(),
            shared_secret: None,
        }
    }
}

pub enum PartitionHandle {
    Plain(Arc<Partition>),
    Raft(Arc<RaftPartition>),
}

impl PartitionHandle {
    pub fn id(&self) -> u32 {
        match self {
            Self::Plain(p) => p.id,
            Self::Raft(p) => p.partition().id,
        }
    }

    pub fn start_offset(&self) -> u64 {
        match self {
            Self::Plain(p) => p.start_offset(),
            Self::Raft(p) => p.partition().start_offset(),
        }
    }

    pub fn end_offset(&self) -> u64 {
        match self {
            Self::Plain(p) => p.end_offset(),
            Self::Raft(p) => p.partition().end_offset(),
        }
    }

    pub fn segment_count(&self) -> u32 {
        match self {
            Self::Plain(p) => p.segment_count(),
            Self::Raft(p) => p.partition().segment_count(),
        }
    }

    pub fn total_size_bytes(&self) -> u64 {
        match self {
            Self::Plain(p) => p.total_size_bytes(),
            Self::Raft(p) => p.partition().total_size_bytes(),
        }
    }

    pub fn segments_snapshot(&self) -> Arc<Vec<Arc<Segment>>> {
        match self {
            Self::Plain(p) => p.segments_snapshot(),
            Self::Raft(p) => p.partition().segments_snapshot(),
        }
    }

    pub async fn append(&self, key: Option<&[u8]>, value: &[u8]) -> Result<u64> {
        let offsets = self
            .append_batch(vec![AppendRecord::new(
                key.map(|k| k.to_vec()),
                value.to_vec(),
            )])
            .await?;
        offsets
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("append returned no offset"))
    }

    /// Append records in order; returns one offset per record.
    ///
    /// A plain partition writes the whole batch with one write per segment and
    /// at most one fsync, on a blocking thread. A Raft partition proposes the
    /// batch as a single log entry.
    pub async fn append_batch(&self, records: Vec<AppendRecord>) -> Result<Vec<u64>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            Self::Plain(p) => {
                let p = p.clone();
                tokio::task::spawn_blocking(move || p.append_batch(&records, Durability::Policy))
                    .await
                    .map_err(|e| anyhow::anyhow!("append task failed: {}", e))?
            }
            Self::Raft(p) => p.append_batch(records).await,
        }
    }

    /// [`Self::read_records_raw`] on a blocking thread.
    pub async fn read_raw(
        &self,
        target_offset: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<(Vec<Record>, u64, u64)> {
        let p = self.inner().clone();
        tokio::task::spawn_blocking(move || {
            p.read_records_raw(target_offset, max_records, max_bytes)
        })
        .await
        .map_err(|e| anyhow::anyhow!("read task failed: {}", e))?
    }

    /// [`Self::read_records`] on a blocking thread.
    pub async fn read(
        &self,
        target_offset: u64,
        max_records: usize,
        max_bytes: usize,
        base64: bool,
    ) -> Result<(Vec<RecordDto>, u64, u64)> {
        let p = self.inner().clone();
        tokio::task::spawn_blocking(move || {
            p.read_records(target_offset, max_records, max_bytes, base64)
        })
        .await
        .map_err(|e| anyhow::anyhow!("read task failed: {}", e))?
    }

    pub fn read_records_raw(
        &self,
        target_offset: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<(Vec<Record>, u64, u64)> {
        match self {
            Self::Plain(p) => p.read_records_raw(target_offset, max_records, max_bytes),
            Self::Raft(p) => p
                .partition()
                .read_records_raw(target_offset, max_records, max_bytes),
        }
    }

    pub fn read_records(
        &self,
        target_offset: u64,
        max_records: usize,
        max_bytes: usize,
        base64: bool,
    ) -> Result<(Vec<RecordDto>, u64, u64)> {
        self.inner()
            .read_records(target_offset, max_records, max_bytes, base64)
    }

    pub async fn drop_sealed_segments(
        &self,
        victims: &[Arc<Segment>],
        grace: Duration,
        cancel: &CancellationToken,
    ) -> Result<u64> {
        match self {
            Self::Plain(p) => p.drop_sealed_segments(victims, grace, cancel).await,
            Self::Raft(p) => {
                p.partition()
                    .drop_sealed_segments(victims, grace, cancel)
                    .await
            }
        }
    }

    pub fn retention_segments_deleted(&self) -> &AtomicU64 {
        match self {
            Self::Plain(p) => &p.retention_segments_deleted_total,
            Self::Raft(p) => &p.partition().retention_segments_deleted_total,
        }
    }

    pub fn retention_bytes_reclaimed(&self) -> &AtomicU64 {
        match self {
            Self::Plain(p) => &p.retention_bytes_reclaimed_total,
            Self::Raft(p) => &p.partition().retention_bytes_reclaimed_total,
        }
    }

    pub fn compaction_runs(&self) -> &AtomicU64 {
        match self {
            Self::Plain(p) => &p.compaction_runs_total,
            Self::Raft(p) => &p.partition().compaction_runs_total,
        }
    }

    pub fn compaction_records_dropped(&self) -> &AtomicU64 {
        match self {
            Self::Plain(p) => &p.compaction_records_dropped_total,
            Self::Raft(p) => &p.partition().compaction_records_dropped_total,
        }
    }

    pub fn set_segment_bytes(&self, bytes: u64) {
        match self {
            Self::Plain(p) => p.segment_bytes.store(bytes, Ordering::Release),
            Self::Raft(p) => p.partition().segment_bytes.store(bytes, Ordering::Release),
        }
    }

    pub fn inner(&self) -> &Arc<Partition> {
        match self {
            Self::Plain(p) => p,
            Self::Raft(p) => p.partition(),
        }
    }

    pub fn open(
        dir: PathBuf,
        id: u32,
        segment_bytes: u64,
        flush_every_records: u32,
        raft: Option<&RaftConfig>,
    ) -> Result<Self> {
        match raft {
            None => Partition::open(dir, id, segment_bytes, flush_every_records).map(Self::Plain),
            Some(cfg) => {
                let raft_cfg = RaftPartitionConfig {
                    node_id: cfg.node_id,
                    peers: cfg.peers.clone(),
                    raft_store_path: cfg.raft_store_dir.join(id.to_string()),
                    timing: cfg.timing,
                    snapshot_after_applies: cfg.snapshot_after_applies,
                };
                RaftPartition::open(dir, id, segment_bytes, flush_every_records, raft_cfg)
                    .map(Self::Raft)
            }
        }
    }

    pub async fn connect_transport(&self, tcfg: RaftTransportConfig) -> Result<()> {
        match self {
            Self::Plain(_) => Ok(()),
            Self::Raft(p) => p.connect_transport(tcfg).await,
        }
    }

    /// Route this partition over a broker-wide hub. A plain partition has no
    /// Raft traffic, so this is a no-op for it.
    pub fn attach_to_hub(&self, hub: &Arc<RaftHub>, group: &str) -> Result<()> {
        match self {
            Self::Plain(_) => Ok(()),
            Self::Raft(p) => p.attach_to_hub(hub, group),
        }
    }

    pub fn is_raft(&self) -> bool {
        matches!(self, Self::Raft(_))
    }

    pub async fn shutdown(&self) {
        if let Self::Raft(p) = self {
            p.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Both kinds of handle over the same calls: a plain partition and a
    /// single-member Raft one, which elects itself.
    async fn handles(dir: &std::path::Path) -> Vec<PartitionHandle> {
        let plain = PartitionHandle::open(dir.join("plain"), 0, 1 << 20, 1, None).unwrap();
        let cfg = RaftConfig {
            node_id: 1,
            raft_store_dir: dir.join("raft"),
            timing: crate::raft_partition::test_timing(),
            ..Default::default()
        };
        let raft =
            PartitionHandle::open(dir.join("replicated"), 0, 1 << 20, 1, Some(&cfg)).unwrap();
        vec![plain, raft]
    }

    #[test]
    fn the_default_raft_config_is_a_lone_unbound_member() {
        let cfg = RaftConfig::default();
        assert!(cfg.peers.is_empty() && cfg.peer_addrs.is_empty());
        assert!(cfg.bind.is_none() && cfg.shared_secret.is_none());
        assert_eq!(cfg.snapshot_after_applies, 1024);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn both_kinds_of_partition_answer_alike() {
        let dir = tempfile::tempdir().unwrap();
        for h in handles(dir.path()).await {
            assert!(h.append_batch(Vec::new()).await.unwrap().is_empty());
            // A fresh Raft member needs an election before it takes writes.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let first = loop {
                match h.append(Some(b"k"), b"v0").await {
                    Ok(off) => break off,
                    Err(e) if std::time::Instant::now() < deadline => {
                        let _ = e;
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(e) => panic!("raft={}: {e:#}", h.is_raft()),
                }
            };
            assert_eq!(first, 0);
            assert_eq!(h.append(None, b"v1").await.unwrap(), 1);
            assert_eq!(h.id(), 0);
            assert_eq!(h.end_offset(), 2);

            let (dtos, next, hwm) = h.read(0, 10, 1 << 20, false).await.unwrap();
            assert_eq!((dtos.len(), next, hwm), (2, 2, 2));
            assert_eq!(dtos[0].value, "v0");
            let (raw, _, _) = h.read_records_raw(1, 10, 1 << 20).unwrap();
            assert_eq!(raw[0].value, b"v1");
            let (sync_dtos, _, _) = h.read_records(0, 1, 1 << 20, true).unwrap();
            assert_eq!(sync_dtos.len(), 1);
            assert_eq!(h.segments_snapshot().len(), h.segment_count() as usize);

            // Neither kind has transport work to do outside a hub.
            if !h.is_raft() {
                h.connect_transport(RaftTransportConfig {
                    bind: "127.0.0.1:0".parse().unwrap(),
                    peer_addrs: BTreeMap::new(),
                    shared_secret: None,
                })
                .await
                .unwrap();
                let hub = crate::raft::RaftHub::bind(
                    1,
                    "127.0.0.1:0".parse().unwrap(),
                    BTreeMap::new(),
                    Duration::from_secs(1),
                    None,
                )
                .await
                .unwrap();
                h.attach_to_hub(&hub, "g").unwrap();
                assert_eq!(hub.registered_groups(), 0);
                hub.shutdown();
            }
            h.shutdown().await;
        }
    }
}
