//! Lightweight pluggable `MetaStore` with monotonic `lease_epoch` fencing.
//!
//! PoC implementation uses atomic write-and-rename JSON persistence (`FileMetaStore`);
//! the trait boundary is designed to be backed by embedded `openraft` or Postgres/etcd.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MetaError {
    #[error("stale lease epoch for {topic}-{partition}: expected {expected}, actual {actual}")]
    StaleLeaseEpoch {
        topic: String,
        partition: i32,
        expected: u64,
        actual: u64,
    },
    #[error("metadata I/O error: {0}")]
    Io(#[from] anyhow::Error),
}

/// Points to a contiguous range of Kafka `RecordBatch`es inside an immutable
/// multi-partition Streamset object in object storage.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentEntry {
    pub base_offset: i64,
    pub next_offset: i64,
    pub object_key: String,
    pub byte_offset: u64,
    pub byte_len: u64,
}

/// Durable metadata for a single partition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PartitionMeta {
    pub lease_epoch: u64,
    pub next_offset: i64,
    pub segments: Vec<SegmentEntry>,
}

/// Pending segment commit produced by a `StreamsetFlusher`.
#[derive(Debug, Clone)]
pub struct SegmentCommit {
    pub topic: String,
    pub partition: i32,
    pub expected_epoch: u64,
    pub entry: SegmentEntry,
}

pub trait MetaStore: Send + Sync {
    /// Creates a topic if absent. Returns `true` if newly created.
    fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool>;

    /// Lists all topics and their partition counts.
    fn list_topics(&self) -> Result<Vec<(String, i32)>>;

    /// Atomically increments `lease_epoch` for `(topic, partition)` to fence out
    /// any previous broker, and returns the updated `PartitionMeta`.
    fn acquire_partition_lease(&self, topic: &str, partition: i32) -> Result<PartitionMeta>;

    /// Returns the current `PartitionMeta` without changing its lease.
    fn get_partition_meta(&self, topic: &str, partition: i32) -> Result<PartitionMeta>;

    /// Atomically commits a batch of `SegmentCommit`s from a single flushed Streamset,
    /// verifying that every partition's `expected_epoch` matches the current `lease_epoch`.
    fn commit_streamset(&self, commits: &[SegmentCommit]) -> std::result::Result<(), MetaError>;

    /// Allocates a monotonically increasing Streamset object ID.
    fn next_streamset_id(&self) -> Result<u64>;

    /// Persists a consumer group's committed offset for `(group_id, topic, partition)`.
    fn commit_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()>;

    /// Fetches a consumer group's committed offset for `(group_id, topic, partition)`,
    /// returning `None` if no offset has been committed yet.
    fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<i64>>;
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedState {
    next_streamset_id: u64,
    topics: HashMap<String, i32>,
    /// Keyed by `"{topic}:{partition}"` for clean JSON serialization.
    partitions: HashMap<String, PartitionMeta>,
    /// Keyed by `"{group_id}:{topic}:{partition}"`.
    #[serde(default)]
    consumer_offsets: HashMap<String, i64>,
}

impl PersistedState {
    fn part_key(topic: &str, partition: i32) -> String {
        format!("{topic}:{partition}")
    }

    fn offset_key(group_id: &str, topic: &str, partition: i32) -> String {
        format!("{group_id}:{topic}:{partition}")
    }
}

/// File-backed `MetaStore` using atomic temp-file write + rename.
/// Safe for single-host multi-broker failover testing.
pub struct FileMetaStore {
    path: PathBuf,
    lock: Mutex<()>,
}

impl FileMetaStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let store = Self {
            path,
            lock: Mutex::new(()),
        };
        if !store.path.exists() {
            store.save_state(&PersistedState::default())?;
        }
        Ok(store)
    }

    fn load_state(&self) -> Result<PersistedState> {
        let data = std::fs::read(&self.path)
            .with_context(|| format!("reading metadata {}", self.path.display()))?;
        let state = serde_json::from_slice(&data)
            .with_context(|| format!("parsing metadata {}", self.path.display()))?;
        Ok(state)
    }

    fn save_state(&self, state: &PersistedState) -> Result<()> {
        let tmp = self.path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(state)?;
        std::fs::write(&tmp, &bytes)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

impl MetaStore for FileMetaStore {
    fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool> {
        let _guard = self.lock.lock().unwrap();
        let mut state = self.load_state()?;
        let count = num_partitions.max(1);
        if let Some(existing) = state.topics.get_mut(topic) {
            if count > *existing {
                *existing = count;
                self.save_state(&state)?;
            }
            return Ok(false);
        }
        state.topics.insert(topic.to_string(), count);
        self.save_state(&state)?;
        Ok(true)
    }

    fn list_topics(&self) -> Result<Vec<(String, i32)>> {
        let _guard = self.lock.lock().unwrap();
        let state = self.load_state()?;
        Ok(state.topics.into_iter().collect())
    }

    fn acquire_partition_lease(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
        let _guard = self.lock.lock().unwrap();
        let mut state = self.load_state()?;
        let count = state
            .topics
            .entry(topic.to_string())
            .or_insert(partition + 1);
        if partition + 1 > *count {
            *count = partition + 1;
        }
        let key = PersistedState::part_key(topic, partition);
        let meta = state.partitions.entry(key).or_default();
        meta.lease_epoch += 1;
        let cloned = meta.clone();
        self.save_state(&state)?;
        Ok(cloned)
    }

    fn get_partition_meta(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
        let _guard = self.lock.lock().unwrap();
        let state = self.load_state()?;
        let key = PersistedState::part_key(topic, partition);
        Ok(state.partitions.get(&key).cloned().unwrap_or_default())
    }

    fn commit_streamset(&self, commits: &[SegmentCommit]) -> std::result::Result<(), MetaError> {
        if commits.is_empty() {
            return Ok(());
        }
        let _guard = self.lock.lock().unwrap();
        let mut state = self.load_state()?;

        // First pass: validate every partition's lease_epoch (fencing).
        for c in commits {
            let key = PersistedState::part_key(&c.topic, c.partition);
            let actual = state.partitions.get(&key).map_or(0, |m| m.lease_epoch);
            if actual != c.expected_epoch {
                return Err(MetaError::StaleLeaseEpoch {
                    topic: c.topic.clone(),
                    partition: c.partition,
                    expected: c.expected_epoch,
                    actual,
                });
            }
        }

        // Second pass: apply all segment commits atomically.
        for c in commits {
            let key = PersistedState::part_key(&c.topic, c.partition);
            let meta = state.partitions.entry(key).or_default();
            meta.next_offset = meta.next_offset.max(c.entry.next_offset);
            meta.segments.push(c.entry.clone());
        }

        self.save_state(&state)?;
        Ok(())
    }

    fn next_streamset_id(&self) -> Result<u64> {
        let _guard = self.lock.lock().unwrap();
        let mut state = self.load_state()?;
        state.next_streamset_id += 1;
        let id = state.next_streamset_id;
        self.save_state(&state)?;
        Ok(id)
    }

    fn commit_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        let _guard = self.lock.lock().unwrap();
        let mut state = self.load_state()?;
        let key = PersistedState::offset_key(group_id, topic, partition);
        state.consumer_offsets.insert(key, offset);
        self.save_state(&state)?;
        Ok(())
    }

    fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<i64>> {
        let _guard = self.lock.lock().unwrap();
        let state = self.load_state()?;
        let key = PersistedState::offset_key(group_id, topic, partition);
        Ok(state.consumer_offsets.get(&key).copied())
    }
}
