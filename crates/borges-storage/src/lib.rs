//! Partition log, in-memory tail cache, and shared object-storage tiering.
//!
//! Each partition is owned by an independent lock-free actor task (`PartitionHandle`),
//! preserving shared-nothing semantics on top of Tokio. Hot reads hit the in-memory
//! tail cache; cold reads (and freshly taken-over stateless brokers) perform byte-range
//! reads directly from `ObjectStore` using `MetaStore` segment pointers.

pub mod meta;
pub mod streamset;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use borges_proto::patch_record_batch_offsets;
use borges_wal::{WalAppendResult, WalBackend};
use bytes::{Bytes, BytesMut};
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use tokio::sync::{RwLock, mpsc, oneshot};

pub use meta::{FileMetaStore, MetaError, MetaStore, PartitionMeta, SegmentCommit, SegmentEntry};
pub use streamset::{FlushStats, PendingBatch, StreamsetFlusher};

#[derive(Debug, Clone)]
pub struct StoredBatch {
    pub base_offset: i64,
    pub next_offset: i64,
    pub payload: Bytes,
}

#[derive(Debug, Clone)]
pub struct ProduceResult {
    pub base_offset: i64,
    pub next_offset: i64,
    pub lease_epoch: u64,
    pub wal: WalAppendResult,
}

#[derive(Debug, Clone)]
pub struct FetchResult {
    pub high_watermark: i64,
    pub records: Bytes,
}

enum PartitionCmd {
    Produce {
        raw_records: Bytes,
        reply: oneshot::Sender<Result<ProduceResult>>,
    },
    Fetch {
        fetch_offset: i64,
        max_bytes: usize,
        reply: oneshot::Sender<Result<FetchResult>>,
    },
    ListOffsets {
        timestamp: i64,
        reply: oneshot::Sender<i64>,
    },
}

/// Lock-free handle to a single partition actor.
#[derive(Clone)]
pub struct PartitionHandle {
    tx: mpsc::Sender<PartitionCmd>,
}

impl PartitionHandle {
    fn spawn(
        topic: String,
        partition: i32,
        initial_meta: PartitionMeta,
        wal: WalBackend,
        object_store: Option<Arc<dyn ObjectStore>>,
        meta_store: Option<Arc<dyn MetaStore>>,
        flusher: Option<StreamsetFlusher>,
    ) -> Self {
        let (tx, rx) = mpsc::channel(1024);
        tokio::spawn(partition_actor_loop(
            topic,
            partition,
            initial_meta,
            wal,
            object_store,
            meta_store,
            flusher,
            rx,
        ));
        Self { tx }
    }

    pub async fn produce(&self, raw_records: Bytes) -> Result<ProduceResult> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(PartitionCmd::Produce { raw_records, reply })
            .await
            .map_err(|_| anyhow::anyhow!("partition actor closed"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))?
    }

    pub async fn fetch(&self, fetch_offset: i64, max_bytes: usize) -> Result<FetchResult> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(PartitionCmd::Fetch {
                fetch_offset,
                max_bytes,
                reply,
            })
            .await
            .map_err(|_| anyhow::anyhow!("partition actor closed"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))?
    }

    pub async fn list_offsets(&self, timestamp: i64) -> Result<i64> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(PartitionCmd::ListOffsets { timestamp, reply })
            .await
            .map_err(|_| anyhow::anyhow!("partition actor closed"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))
    }
}

#[allow(clippy::too_many_arguments)]
async fn partition_actor_loop(
    topic: String,
    partition: i32,
    initial_meta: PartitionMeta,
    wal: WalBackend,
    object_store: Option<Arc<dyn ObjectStore>>,
    meta_store: Option<Arc<dyn MetaStore>>,
    flusher: Option<StreamsetFlusher>,
    mut rx: mpsc::Receiver<PartitionCmd>,
) {
    // Partition-local state: zero Mutex/RwLock needed.
    let lease_epoch = initial_meta.lease_epoch;
    let mut next_offset: i64 = initial_meta.next_offset;
    let mut tail_cache: Vec<StoredBatch> = Vec::new();

    while let Some(cmd) = rx.recv().await {
        match cmd {
            PartitionCmd::Produce { raw_records, reply } => {
                let res = match patch_record_batch_offsets(raw_records, next_offset) {
                    Ok((patched, count)) => match wal.append(patched.clone()).await {
                        Ok(wal_res) => {
                            let base_offset = next_offset;
                            next_offset += count;
                            tail_cache.push(StoredBatch {
                                base_offset,
                                next_offset,
                                payload: patched.clone(),
                            });
                            if let Some(flusher) = &flusher {
                                let _ = flusher
                                    .enqueue(PendingBatch {
                                        topic: topic.clone(),
                                        partition,
                                        lease_epoch,
                                        base_offset,
                                        next_offset,
                                        payload: patched,
                                    })
                                    .await;
                            }
                            Ok(ProduceResult {
                                base_offset,
                                next_offset,
                                lease_epoch,
                                wal: wal_res,
                            })
                        }
                        Err(e) => Err(e),
                    },
                    Err(e) => Err(e.into()),
                };
                let _ = reply.send(res);
            }
            PartitionCmd::Fetch {
                fetch_offset,
                max_bytes,
                reply,
            } => {
                let res = fetch_records(
                    &topic,
                    partition,
                    fetch_offset,
                    max_bytes,
                    next_offset,
                    &tail_cache,
                    object_store.as_ref(),
                    meta_store.as_ref(),
                )
                .await;
                let _ = reply.send(res);
            }
            PartitionCmd::ListOffsets { timestamp, reply } => {
                // Kafka convention: -2 = earliest, -1 = latest.
                let offset = if timestamp == -2 {
                    let earliest_seg = meta_store
                        .as_ref()
                        .and_then(|m| m.get_partition_meta(&topic, partition).ok())
                        .and_then(|m| m.segments.first().map(|s| s.base_offset));
                    let earliest_tail = tail_cache.first().map(|b| b.base_offset);
                    match (earliest_seg, earliest_tail) {
                        (Some(a), Some(b)) => a.min(b),
                        (Some(a), None) => a,
                        (None, Some(b)) => b,
                        (None, None) => 0,
                    }
                } else {
                    next_offset
                };
                let _ = reply.send(offset);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn fetch_records(
    topic: &str,
    partition: i32,
    fetch_offset: i64,
    max_bytes: usize,
    high_watermark: i64,
    tail_cache: &[StoredBatch],
    object_store: Option<&Arc<dyn ObjectStore>>,
    meta_store: Option<&Arc<dyn MetaStore>>,
) -> Result<FetchResult> {
    let mut out = BytesMut::new();
    let mut cursor = fetch_offset;

    // 1. If `cursor` precedes the hot tail cache (e.g. cold read or freshly taken-over
    //    stateless broker), read matching segment byte ranges from ObjectStore.
    let tail_start = tail_cache.first().map_or(i64::MAX, |b| b.base_offset);
    if cursor < tail_start
        && let (Some(store), Some(meta)) = (object_store, meta_store)
    {
        let pmeta = meta.get_partition_meta(topic, partition)?;
        for seg in &pmeta.segments {
            if seg.next_offset <= cursor {
                continue;
            }
            if seg.base_offset >= tail_start {
                break;
            }
            if !out.is_empty() && out.len() + seg.byte_len as usize > max_bytes {
                break;
            }
            let path = ObjectPath::from(seg.object_key.as_str());
            let range = seg.byte_offset..(seg.byte_offset + seg.byte_len);
            let bytes = store.get_range(&path, range).await?;
            out.extend_from_slice(&bytes);
            cursor = seg.next_offset;
        }
    }

    // 2. Append any remaining newer batches from the hot in-memory tail cache.
    if !tail_cache.is_empty() && cursor >= tail_start {
        let start_idx = tail_cache.partition_point(|b| b.next_offset <= cursor);
        for batch in &tail_cache[start_idx..] {
            if !out.is_empty() && out.len() + batch.payload.len() > max_bytes {
                break;
            }
            out.extend_from_slice(&batch.payload);
        }
    }

    Ok(FetchResult {
        high_watermark,
        records: out.freeze(),
    })
}

/// Manages topics and their partition actors, optionally backed by shared
/// `ObjectStore` + `MetaStore` for stateless broker failover.
#[derive(Clone)]
pub struct StorageManager {
    wal: WalBackend,
    object_store: Option<Arc<dyn ObjectStore>>,
    meta_store: Option<Arc<dyn MetaStore>>,
    flusher: Option<StreamsetFlusher>,
    topics: Arc<RwLock<HashMap<String, Vec<Option<PartitionHandle>>>>>,
}

impl StorageManager {
    /// Local-only storage manager (no object-store tiering).
    pub fn new(wal: WalBackend) -> Self {
        Self {
            wal,
            object_store: None,
            meta_store: None,
            flusher: None,
            topics: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Cloud-native storage manager with multi-partition Streamset tiering and
    /// `MetaStore` lease fencing.
    pub fn with_shared_storage(
        wal: WalBackend,
        object_store: Arc<dyn ObjectStore>,
        meta_store: Arc<dyn MetaStore>,
        max_streamset_bytes: usize,
        flush_interval: Duration,
    ) -> Self {
        let flusher = StreamsetFlusher::spawn(
            Arc::clone(&object_store),
            Arc::clone(&meta_store),
            max_streamset_bytes,
            flush_interval,
        );
        Self {
            wal,
            object_store: Some(object_store),
            meta_store: Some(meta_store),
            flusher: Some(flusher),
            topics: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn wal_backend_name(&self) -> &'static str {
        self.wal.backend_name()
    }

    pub async fn flush_streamsets(&self) -> Result<FlushStats> {
        match &self.flusher {
            Some(flusher) => flusher.flush_now().await,
            None => Ok(FlushStats {
                object_key: None,
                partitions_flushed: 0,
                bytes_flushed: 0,
            }),
        }
    }

    pub async fn create_topic(&self, name: String, num_partitions: i32) -> bool {
        let count = num_partitions.max(1);
        if let Some(meta) = &self.meta_store {
            let _ = meta.create_topic(&name, count);
        }
        let mut topics = self.topics.write().await;
        if let Some(existing) = topics.get_mut(&name) {
            if (count as usize) > existing.len() {
                existing.resize(count as usize, None);
            }
            return false;
        }
        topics.insert(name, vec![None; count as usize]);
        true
    }

    pub async fn get_or_create_partition(
        &self,
        topic: &str,
        partition: i32,
    ) -> Option<PartitionHandle> {
        if partition < 0 {
            return None;
        }
        let pid = partition as usize;
        {
            let topics = self.topics.read().await;
            if let Some(parts) = topics.get(topic)
                && let Some(Some(handle)) = parts.get(pid)
            {
                return Some(handle.clone());
            }
        }

        // Acquire partition lease from MetaStore (bumps lease_epoch and loads
        // committed segments + next_offset with zero data movement).
        let initial_meta = match &self.meta_store {
            Some(meta) => meta.acquire_partition_lease(topic, partition).ok()?,
            None => PartitionMeta::default(),
        };

        let mut topics = self.topics.write().await;
        let parts = topics
            .entry(topic.to_string())
            .or_insert_with(|| vec![None; pid + 1]);
        if pid >= parts.len() {
            parts.resize(pid + 1, None);
        }
        if let Some(existing) = &parts[pid] {
            return Some(existing.clone());
        }
        let handle = PartitionHandle::spawn(
            topic.to_string(),
            partition,
            initial_meta,
            self.wal.clone(),
            self.object_store.clone(),
            self.meta_store.clone(),
            self.flusher.clone(),
        );
        parts[pid] = Some(handle.clone());
        Some(handle)
    }

    pub async fn list_topics(&self) -> Vec<(String, usize)> {
        let mut merged: HashMap<String, usize> = HashMap::new();
        if let Some(meta) = &self.meta_store
            && let Ok(remote) = meta.list_topics()
        {
            for (name, count) in remote {
                merged.insert(name, count.max(1) as usize);
            }
        }
        let topics = self.topics.read().await;
        for (name, parts) in topics.iter() {
            merged
                .entry(name.clone())
                .and_modify(|c| *c = (*c).max(parts.len()))
                .or_insert(parts.len());
        }
        merged.into_iter().collect()
    }
}
