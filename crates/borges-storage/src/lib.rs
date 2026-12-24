//! Partition log & in-memory tail cache backed by `WalBackend`.
//!
//! Each partition is owned by an independent lock-free actor task (`PartitionHandle`),
//! preserving shared-nothing semantics on top of Tokio.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use borges_proto::patch_record_batch_offsets;
use borges_wal::{WalAppendResult, WalBackend};
use bytes::{Bytes, BytesMut};
use tokio::sync::{RwLock, mpsc, oneshot};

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
        reply: oneshot::Sender<FetchResult>,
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
    fn spawn(wal: WalBackend) -> Self {
        let (tx, rx) = mpsc::channel(1024);
        tokio::spawn(partition_actor_loop(wal, rx));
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
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))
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

async fn partition_actor_loop(wal: WalBackend, mut rx: mpsc::Receiver<PartitionCmd>) {
    // Partition-local state: zero Mutex/RwLock needed.
    let mut next_offset: i64 = 0;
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
                                payload: patched,
                            });
                            Ok(ProduceResult {
                                base_offset,
                                next_offset,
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
                let start_idx = tail_cache.partition_point(|b| b.next_offset <= fetch_offset);
                let mut out = BytesMut::new();
                for batch in &tail_cache[start_idx..] {
                    if !out.is_empty() && out.len() + batch.payload.len() > max_bytes {
                        break;
                    }
                    out.extend_from_slice(&batch.payload);
                }
                let _ = reply.send(FetchResult {
                    high_watermark: next_offset,
                    records: out.freeze(),
                });
            }
            PartitionCmd::ListOffsets { timestamp, reply } => {
                // Kafka convention: -2 = earliest, -1 = latest.
                let offset = if timestamp == -2 {
                    tail_cache.first().map_or(0, |b| b.base_offset)
                } else {
                    next_offset
                };
                let _ = reply.send(offset);
            }
        }
    }
}

/// Manages topics and their partition actors.
#[derive(Clone)]
pub struct StorageManager {
    wal: WalBackend,
    topics: Arc<RwLock<HashMap<String, Vec<PartitionHandle>>>>,
}

impl StorageManager {
    pub fn new(wal: WalBackend) -> Self {
        Self {
            wal,
            topics: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn wal_backend_name(&self) -> &'static str {
        self.wal.backend_name()
    }

    pub async fn create_topic(&self, name: String, num_partitions: i32) -> bool {
        let mut topics = self.topics.write().await;
        if topics.contains_key(&name) {
            return false;
        }
        let count = num_partitions.max(1) as usize;
        let handles = (0..count)
            .map(|_| PartitionHandle::spawn(self.wal.clone()))
            .collect();
        topics.insert(name, handles);
        true
    }

    pub async fn get_or_create_partition(
        &self,
        topic: &str,
        partition: i32,
    ) -> Option<PartitionHandle> {
        {
            let topics = self.topics.read().await;
            if let Some(parts) = topics.get(topic) {
                return parts.get(partition as usize).cloned();
            }
        }
        // Auto-create topic with `partition + 1` partitions for frictionless PoC testing.
        self.create_topic(topic.to_string(), partition + 1).await;
        let topics = self.topics.read().await;
        topics
            .get(topic)
            .and_then(|parts| parts.get(partition as usize).cloned())
    }

    pub async fn list_topics(&self) -> Vec<(String, usize)> {
        let topics = self.topics.read().await;
        topics.iter().map(|(k, v)| (k.clone(), v.len())).collect()
    }
}
