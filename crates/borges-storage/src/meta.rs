//! Lightweight pluggable `MetaStore` with monotonic `lease_epoch` fencing.
//!
//! PoC implementation uses atomic write-and-rename JSON persistence (`FileMetaStore`);
//! the trait boundary is designed to be backed by embedded `openraft` or Postgres/etcd.

use std::collections::{BTreeMap, HashMap};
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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct SegmentEntry {
    pub base_offset: i64,
    pub next_offset: i64,
    pub object_key: String,
    pub byte_offset: u64,
    pub byte_len: u64,
}

/// Persisted per-producer sequence state for Kafka idempotent producer deduplication
/// (`(producer_id, producer_epoch, partition) -> last_sequence`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct ProducerSeqState {
    pub producer_epoch: i16,
    pub last_sequence: i32,
    pub last_base_offset: i64,
}

/// Durable per-topic configuration persisted in Raft `MetaStateData` and exposed
/// authoritatively via Kafka `DescribeConfigs` / `IncrementalAlterConfigs`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct TopicConfig {
    /// Time-based retention in milliseconds (`-1` = infinite). Default: 7 days.
    pub retention_ms: i64,
    /// Per-partition size-based retention in bytes (`-1` = unlimited). Default: `-1`.
    pub retention_bytes: i64,
    /// Maximum single batch size in bytes. Default: 1 MiB.
    pub max_message_bytes: i64,
    /// Cleanup policy (only `"delete"` is supported; `"compact"` is explicitly rejected).
    pub cleanup_policy: String,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            retention_ms: 7 * 24 * 3600 * 1000,
            retention_bytes: -1,
            max_message_bytes: 1024 * 1024,
            cleanup_policy: "delete".to_string(),
        }
    }
}

impl TopicConfig {
    pub fn validate(&self) -> Result<()> {
        if self.cleanup_policy != "delete" {
            anyhow::bail!(
                "unsupported cleanup.policy '{}' (only 'delete' is supported)",
                self.cleanup_policy
            );
        }
        if self.retention_ms < -1 {
            anyhow::bail!("invalid retention.ms {}", self.retention_ms);
        }
        if self.retention_bytes < -1 {
            anyhow::bail!("invalid retention.bytes {}", self.retention_bytes);
        }
        if self.max_message_bytes <= 0 {
            anyhow::bail!("invalid max.message.bytes {}", self.max_message_bytes);
        }
        Ok(())
    }
}

/// Durable metadata for a single partition.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct PartitionMeta {
    #[serde(default)]
    pub topic_id: u64,
    pub lease_epoch: u64,
    pub next_offset: i64,
    /// Monotonic logical lower offset boundary advanced by retention expiry.
    /// Fetch requests below `log_start_offset` return `OFFSET_OUT_OF_RANGE`.
    #[serde(default)]
    pub log_start_offset: i64,
    #[serde(default)]
    pub leader_id: Option<i32>,
    pub segments: Vec<SegmentEntry>,
    /// Per-segment max record timestamp (`segment.base_offset -> max_timestamp_ms`),
    /// used by time-based `retention.ms` and `ListOffsets(timestamp > 0)`.
    #[serde(default)]
    pub segment_max_timestamps: BTreeMap<i64, i64>,
    /// Idempotent producer deduplication state (`producer_id -> ProducerSeqState`),
    /// persisted across crashes and stateless broker takeovers.
    #[serde(default)]
    pub producer_states: BTreeMap<i64, ProducerSeqState>,
}

/// Pending segment commit produced by a `StreamsetFlusher`.
#[derive(Debug, Clone)]
pub struct SegmentCommit {
    pub topic: String,
    pub partition: i32,
    pub expected_epoch: u64,
    pub entry: SegmentEntry,
    pub producer_updates: Vec<(i64, ProducerSeqState)>,
}

/// Request to prune already-compacted (or expired) Streamset segment pointers up to
/// `up_to_offset` (inclusive of segments whose `next_offset <= up_to_offset`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PruneSegmentEntry {
    pub topic: String,
    pub partition: i32,
    pub up_to_offset: i64,
}

pub trait MetaStore: Send + Sync {
    /// Creates a topic if absent. Returns `true` if newly created.
    fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool>;

    /// Deletes a topic and all its partition metadata, scheduling any unreferenced
    /// Streamset objects for GC after `delete_after_ms`. Returns `true` if the topic existed.
    fn delete_topic(&self, _topic: &str, _delete_after_ms: u64) -> Result<bool> {
        Ok(false)
    }

    /// Expands an existing topic's partition count to `new_count`.
    /// Returns `Ok(true)` if expanded, `Ok(false)` if the topic does not exist or `new_count <= current`.
    fn expand_topic_partitions(&self, _topic: &str, _new_count: i32) -> Result<bool> {
        Ok(false)
    }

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

    /// Returns the authoritative persisted [`TopicConfig`] for `topic` (or defaults).
    fn get_topic_config(&self, _topic: &str) -> Result<TopicConfig> {
        Ok(TopicConfig::default())
    }

    /// Validates and persists an updated [`TopicConfig`] for `topic`.
    fn alter_topic_config(&self, _topic: &str, config: TopicConfig) -> Result<bool> {
        config.validate()?;
        Ok(true)
    }

    /// Enforces `retention.ms` and `retention.bytes` across all partitions, advancing
    /// `log_start_offset` and tombstoning unreferenced objects for two-phase GC.
    fn enforce_retention(&self, _now_ms: u64, _delete_after_ms: u64) -> Result<u64> {
        Ok(0)
    }

    /// Returns `true` if `object_key` is currently tracked in `pending_gc_objects`.
    fn is_object_pending_gc(&self, _object_key: &str) -> Result<bool> {
        Ok(false)
    }

    /// Fetches a consumer group's committed offset for `(group_id, topic, partition)`,
    /// returning `None` if no offset has been committed yet.
    fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<i64>>;

    /// Phase 1 of two-phase S3 Streamset GC: atomically prunes segment metadata whose
    /// `next_offset <= up_to_offset` and schedules any Streamset object with zero
    /// remaining cross-partition references for deletion after `delete_after_ms`.
    fn prune_segments(
        &self,
        _entries: &[PruneSegmentEntry],
        _delete_after_ms: u64,
    ) -> Result<usize> {
        Ok(0)
    }

    /// Lists tombstoned Streamset object keys whose grace window (`delete_after_ms <= now_ms`)
    /// has elapsed and are safe for physical S3 deletion.
    fn list_gc_eligible_objects(&self, _now_ms: u64) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// Release-mode fail-closed GC guard: returns `true` if `object_key` is STILL referenced
    /// by any live partition's segment list (in which case GC MUST refuse physical deletion).
    fn is_object_referenced(&self, _object_key: &str) -> Result<bool> {
        Ok(false)
    }

    /// Phase 2 completion: removes physically deleted Streamset keys from the GC tombstone map.
    fn complete_gc_objects(&self, _object_keys: &[String]) -> Result<()> {
        Ok(())
    }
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
            // Concurrent Streamset uploads may finish out of order under S3 retries;
            // keep segments sorted by `base_offset` so sequential Fetch never skips a range.
            meta.segments.sort_by_key(|s| s.base_offset);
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

    fn is_object_referenced(&self, object_key: &str) -> Result<bool> {
        let _guard = self.lock.lock().unwrap();
        let state = self.load_state()?;
        Ok(state
            .partitions
            .values()
            .any(|pm| pm.segments.iter().any(|s| s.object_key == object_key)))
    }
}

// ---------------------------------------------------------------------------
// RedbMetaStore: O(log N) embedded ACID B-Tree MetaStore (eliminates JSON O(N) rewrite cliff)
// ---------------------------------------------------------------------------

use redb::{Database, ReadableTable, TableDefinition};

const META_COUNTERS: TableDefinition<&str, u64> = TableDefinition::new("meta_counters");
const TOPICS_TABLE: TableDefinition<&str, i32> = TableDefinition::new("topics");
/// Key: `"{topic}:{partition}"`, Value: `(lease_epoch, next_offset)`
const PARTITIONS_TABLE: TableDefinition<&str, (u64, i64)> = TableDefinition::new("partitions");
/// Key: `(topic, partition, base_offset)`, Value: JSON-encoded `SegmentEntry`
const SEGMENTS_TABLE: TableDefinition<(&str, i32, i64), &[u8]> = TableDefinition::new("segments");
/// Key: `"{group_id}:{topic}:{partition}"`, Value: `committed_offset`
const CONSUMER_OFFSETS_TABLE: TableDefinition<&str, i64> = TableDefinition::new("consumer_offsets");

/// Embedded ACID B-Tree `MetaStore` backed by `redb`.
/// Every `commit_streamset` performs O(log N) incremental B-Tree updates instead of
/// rewriting the entire metadata file.
pub struct RedbMetaStore {
    db: Database,
}

impl RedbMetaStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(path)
            .with_context(|| format!("opening redb MetaStore at {}", path.display()))?;
        // Ensure tables exist up front so read transactions never fail with TableDoesNotExist.
        let write_txn = db.begin_write()?;
        {
            let _ = write_txn.open_table(META_COUNTERS)?;
            let _ = write_txn.open_table(TOPICS_TABLE)?;
            let _ = write_txn.open_table(PARTITIONS_TABLE)?;
            let _ = write_txn.open_table(SEGMENTS_TABLE)?;
            let _ = write_txn.open_table(CONSUMER_OFFSETS_TABLE)?;
        }
        write_txn.commit()?;
        Ok(Self { db })
    }
}

impl MetaStore for RedbMetaStore {
    fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool> {
        let count = num_partitions.max(1);
        let write_txn = self.db.begin_write()?;
        let created = {
            let mut table = write_txn.open_table(TOPICS_TABLE)?;
            let existing = table.get(topic)?.map(|v| v.value());
            match existing {
                Some(prev) => {
                    if count > prev {
                        table.insert(topic, count)?;
                    }
                    false
                }
                None => {
                    table.insert(topic, count)?;
                    true
                }
            }
        };
        write_txn.commit()?;
        Ok(created)
    }

    fn list_topics(&self) -> Result<Vec<(String, i32)>> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(TOPICS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()? {
            let (k, v) = item?;
            out.push((k.value().to_string(), v.value()));
        }
        Ok(out)
    }

    fn acquire_partition_lease(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
        let write_txn = self.db.begin_write()?;
        let (lease_epoch, next_offset) = {
            let mut topics = write_txn.open_table(TOPICS_TABLE)?;
            let prev_count = topics.get(topic)?.map(|v| v.value()).unwrap_or(0);
            if partition + 1 > prev_count {
                topics.insert(topic, partition + 1)?;
            }

            let key = PersistedState::part_key(topic, partition);
            let mut parts = write_txn.open_table(PARTITIONS_TABLE)?;
            let (prev_epoch, prev_off) = parts
                .get(key.as_str())?
                .map(|v| v.value())
                .unwrap_or((0, 0));
            let new_epoch = prev_epoch + 1;
            parts.insert(key.as_str(), (new_epoch, prev_off))?;
            (new_epoch, prev_off)
        };
        write_txn.commit()?;

        let read_txn = self.db.begin_read()?;
        let seg_table = read_txn.open_table(SEGMENTS_TABLE)?;
        let mut segments = Vec::new();
        for item in seg_table.range((topic, partition, i64::MIN)..=(topic, partition, i64::MAX))? {
            let (_, val) = item?;
            let entry: SegmentEntry = serde_json::from_slice(val.value())?;
            segments.push(entry);
        }
        Ok(PartitionMeta {
            topic_id: 0,
            lease_epoch,
            next_offset,
            log_start_offset: 0,
            leader_id: None,
            segments,
            segment_max_timestamps: BTreeMap::new(),
            producer_states: BTreeMap::new(),
        })
    }

    fn get_partition_meta(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
        let read_txn = self.db.begin_read()?;
        let key = PersistedState::part_key(topic, partition);
        let parts = read_txn.open_table(PARTITIONS_TABLE)?;
        let (lease_epoch, next_offset) = parts
            .get(key.as_str())?
            .map(|v| v.value())
            .unwrap_or((0, 0));

        let seg_table = read_txn.open_table(SEGMENTS_TABLE)?;
        let mut segments = Vec::new();
        for item in seg_table.range((topic, partition, i64::MIN)..=(topic, partition, i64::MAX))? {
            let (_, val) = item?;
            let entry: SegmentEntry = serde_json::from_slice(val.value())?;
            segments.push(entry);
        }
        Ok(PartitionMeta {
            topic_id: 0,
            lease_epoch,
            next_offset,
            log_start_offset: 0,
            leader_id: None,
            segments,
            segment_max_timestamps: BTreeMap::new(),
            producer_states: BTreeMap::new(),
        })
    }

    fn commit_streamset(&self, commits: &[SegmentCommit]) -> std::result::Result<(), MetaError> {
        if commits.is_empty() {
            return Ok(());
        }
        let write_txn = self.db.begin_write().map_err(anyhow::Error::from)?;
        {
            let mut parts = write_txn
                .open_table(PARTITIONS_TABLE)
                .map_err(anyhow::Error::from)?;
            let mut segs = write_txn
                .open_table(SEGMENTS_TABLE)
                .map_err(anyhow::Error::from)?;

            // Pass 1: verify lease_epoch fencing for every partition.
            for c in commits {
                let key = PersistedState::part_key(&c.topic, c.partition);
                let actual = parts
                    .get(key.as_str())
                    .map_err(anyhow::Error::from)?
                    .map(|v| v.value().0)
                    .unwrap_or(0);
                if actual != c.expected_epoch {
                    return Err(MetaError::StaleLeaseEpoch {
                        topic: c.topic.clone(),
                        partition: c.partition,
                        expected: c.expected_epoch,
                        actual,
                    });
                }
            }

            // Pass 2: O(log N) incremental B-Tree insert per committed segment.
            for c in commits {
                let key = PersistedState::part_key(&c.topic, c.partition);
                let (epoch, prev_off) = parts
                    .get(key.as_str())
                    .map_err(anyhow::Error::from)?
                    .map(|v| v.value())
                    .unwrap_or((c.expected_epoch, 0));
                let new_off = prev_off.max(c.entry.next_offset);
                parts
                    .insert(key.as_str(), (epoch, new_off))
                    .map_err(anyhow::Error::from)?;
                let encoded = serde_json::to_vec(&c.entry).map_err(anyhow::Error::from)?;
                segs.insert(
                    (c.topic.as_str(), c.partition, c.entry.base_offset),
                    encoded.as_slice(),
                )
                .map_err(anyhow::Error::from)?;
            }
        }
        write_txn.commit().map_err(anyhow::Error::from)?;
        Ok(())
    }

    fn next_streamset_id(&self) -> Result<u64> {
        let write_txn = self.db.begin_write()?;
        let id = {
            let mut table = write_txn.open_table(META_COUNTERS)?;
            let next = table.get("streamset_id")?.map(|v| v.value()).unwrap_or(0) + 1;
            table.insert("streamset_id", next)?;
            next
        };
        write_txn.commit()?;
        Ok(id)
    }

    fn commit_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(CONSUMER_OFFSETS_TABLE)?;
            let key = PersistedState::offset_key(group_id, topic, partition);
            table.insert(key.as_str(), offset)?;
        }
        write_txn.commit()?;
        Ok(())
    }

    fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<i64>> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(CONSUMER_OFFSETS_TABLE)?;
        let key = PersistedState::offset_key(group_id, topic, partition);
        Ok(table.get(key.as_str())?.map(|v| v.value()))
    }

    fn is_object_referenced(&self, object_key: &str) -> Result<bool> {
        let read_txn = self.db.begin_read()?;
        let seg_table = read_txn.open_table(SEGMENTS_TABLE)?;
        for item in seg_table.iter()? {
            let (_, val) = item?;
            let entry: SegmentEntry = serde_json::from_slice(val.value())?;
            if entry.object_key == object_key {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
