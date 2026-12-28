//! Lightweight pluggable `MetaStore` with monotonic `lease_epoch` fencing.
//!
//! PoC implementation uses atomic write-and-rename JSON persistence (`FileMetaStore`);
//! the trait boundary is designed to be backed by embedded `openraft` or Postgres/etcd.

use std::collections::BTreeMap;
use std::path::Path;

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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentEntry {
    pub base_offset: i64,
    pub next_offset: i64,
    pub object_key: String,
    pub byte_offset: u64,
    pub byte_len: u64,
    /// Maximum Kafka record timestamp (ms since epoch) in this segment; used by `retention.ms`.
    #[serde(default)]
    pub max_timestamp_ms: i64,
}

/// Persisted per-producer sequence state for Kafka idempotent producer deduplication
/// (`(producer_id, producer_epoch, partition) -> last_sequence`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerSeqState {
    pub producer_epoch: i16,
    pub last_sequence: i32,
    pub last_base_offset: i64,
}

/// Durable per-topic configuration persisted in Raft `MetaStateData` and exposed
/// authoritatively via Kafka `DescribeConfigs` / `IncrementalAlterConfigs`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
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

/// Persisted Consumer Group member metadata replicated through Raft `MetaStateData`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistedGroupMember {
    pub member_id: String,
    pub protocol_metadata: Vec<u8>,
    pub assignment: Vec<u8>,
    pub session_timeout_ms: u64,
}

/// Authoritative Consumer Group state replicated through Raft `MetaStateData` so
/// stateless broker scale-out / failover hydrates active groups with 0 Rebalance.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistedGroupState {
    pub generation_id: i32,
    pub assigned_gen: i32,
    pub protocol_name: String,
    pub leader_id: Option<String>,
    pub members: BTreeMap<String, PersistedGroupMember>,
    #[serde(default)]
    pub static_members: BTreeMap<String, String>,
}

/// Durable metadata for a single partition.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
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

/// Pending segment commit produced by a `StreamsetFlusher` (and replicated via Raft).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentCommit {
    pub topic: String,
    pub partition: i32,
    pub expected_epoch: u64,
    pub entry: SegmentEntry,
    #[serde(default)]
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

    /// Allocates a globally unique, crash-persistent monotonic block of `block_size`
    /// Kafka Producer IDs `[base, base + block_size)` (KIP-730 style, 1 Raft RPC per block).
    fn allocate_producer_id_block(&self, block_size: i64) -> Result<(i64, i64)> {
        let size = block_size.max(1);
        let block_id = self.next_streamset_id()? as i64;
        let base = block_id.saturating_mul(size).max(1);
        Ok((base, base.saturating_add(size)))
    }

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

    /// Lists all committed `(topic, partition, offset)` entries for `group_id`
    /// (used by Kafka `OffsetFetch` when `topics` is `null`).
    fn list_consumer_offsets(&self, _group_id: &str) -> Result<Vec<(String, i32, i64)>> {
        Ok(Vec::new())
    }

    /// Persists authoritative Consumer Group state into metadata storage / Raft.
    fn upsert_consumer_group(&self, _group_id: &str, _state: PersistedGroupState) -> Result<()> {
        Ok(())
    }

    /// Deletes a Consumer Group from metadata storage / Raft. Returns `true` if it existed.
    fn delete_consumer_group(&self, _group_id: &str) -> Result<bool> {
        Ok(false)
    }

    /// Fetches authoritative Consumer Group state for `group_id`, if present.
    fn get_consumer_group(&self, _group_id: &str) -> Result<Option<PersistedGroupState>> {
        Ok(None)
    }

    /// Lists all persisted Consumer Groups and their authoritative states.
    fn list_consumer_groups(&self) -> Result<Vec<(String, PersistedGroupState)>> {
        Ok(Vec::new())
    }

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
    /// Defaults to `Ok(true)` (fail-closed) so any backend that forgets to override it can
    /// NEVER accidentally delete live S3 objects.
    fn is_object_referenced(&self, _object_key: &str) -> Result<bool> {
        Ok(true)
    }

    /// Atomically replaces a contiguous range of L0 segments `[replace_base_offset..replace_next_offset)`
    /// with a single merged L1 `.bst` `SegmentEntry`, scheduling newly unreferenced L0 objects for
    /// two-phase GC after `delete_after_ms`. Returns `Ok(true)` if compacted, `Ok(false)` if the
    /// range no longer matches (e.g. concurrent worker or retention).
    fn compact_segments(
        &self,
        _topic: &str,
        _partition: i32,
        _replace_base_offset: i64,
        _replace_next_offset: i64,
        _merged_entry: SegmentEntry,
        _delete_after_ms: u64,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Phase 2 completion: removes physically deleted Streamset keys from the GC tombstone map.
    fn complete_gc_objects(&self, _object_keys: &[String]) -> Result<()> {
        Ok(())
    }
}

struct PersistedState;

impl PersistedState {
    fn part_key(topic: &str, partition: i32) -> String {
        format!("{topic}:{partition}")
    }

    fn offset_key(group_id: &str, topic: &str, partition: i32) -> String {
        format!("{group_id}:{topic}:{partition}")
    }
}

// ---------------------------------------------------------------------------
// RedbMetaStore: O(log N) embedded ACID B-Tree MetaStore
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
/// Key: `"{topic}"`, Value: JSON-encoded `TopicConfig`
const TOPIC_CONFIGS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("topic_configs");
/// Key: `"{group_id}"`, Value: JSON-encoded `PersistedGroupState`
const CONSUMER_GROUPS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("consumer_groups");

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
            let _ = write_txn.open_table(TOPIC_CONFIGS_TABLE)?;
            let _ = write_txn.open_table(CONSUMER_GROUPS_TABLE)?;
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

    fn list_consumer_offsets(&self, group_id: &str) -> Result<Vec<(String, i32, i64)>> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(CONSUMER_OFFSETS_TABLE)?;
        let prefix = format!("{group_id}:");
        let mut out = Vec::new();
        for item in table.iter()? {
            let (k, v) = item?;
            let ks = k.value();
            if let Some(rest) = ks.strip_prefix(&prefix)
                && let Some((topic, pid_s)) = rest.rsplit_once(':')
                && let Ok(pid) = pid_s.parse::<i32>()
            {
                out.push((topic.to_string(), pid, v.value()));
            }
        }
        Ok(out)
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

    fn get_topic_config(&self, topic: &str) -> Result<TopicConfig> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(TOPIC_CONFIGS_TABLE)?;
        match table.get(topic)? {
            Some(v) => Ok(serde_json::from_slice(v.value())?),
            None => Ok(TopicConfig::default()),
        }
    }

    fn alter_topic_config(&self, topic: &str, config: TopicConfig) -> Result<bool> {
        config.validate()?;
        let encoded = serde_json::to_vec(&config)?;
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(TOPIC_CONFIGS_TABLE)?;
            table.insert(topic, encoded.as_slice())?;
        }
        write_txn.commit()?;
        Ok(true)
    }

    fn upsert_consumer_group(&self, group_id: &str, state: PersistedGroupState) -> Result<()> {
        let encoded = serde_json::to_vec(&state)?;
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(CONSUMER_GROUPS_TABLE)?;
            table.insert(group_id, encoded.as_slice())?;
        }
        write_txn.commit()?;
        Ok(())
    }

    fn delete_consumer_group(&self, group_id: &str) -> Result<bool> {
        let write_txn = self.db.begin_write()?;
        let existed = {
            let mut table = write_txn.open_table(CONSUMER_GROUPS_TABLE)?;
            table.remove(group_id)?.is_some()
        };
        write_txn.commit()?;
        Ok(existed)
    }

    fn get_consumer_group(&self, group_id: &str) -> Result<Option<PersistedGroupState>> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(CONSUMER_GROUPS_TABLE)?;
        match table.get(group_id)? {
            Some(v) => Ok(Some(serde_json::from_slice(v.value())?)),
            None => Ok(None),
        }
    }

    fn list_consumer_groups(&self) -> Result<Vec<(String, PersistedGroupState)>> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(CONSUMER_GROUPS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()? {
            let (k, v) = item?;
            let st: PersistedGroupState = serde_json::from_slice(v.value())?;
            out.push((k.value().to_string(), st));
        }
        Ok(out)
    }
}
