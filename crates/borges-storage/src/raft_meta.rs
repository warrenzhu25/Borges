//! Distributed `openraft`-backed `MetaStore` with leader election, quorum log
//! replication, and monotonic `lease_epoch` fencing across Raft nodes.

use std::collections::{BTreeMap, VecDeque};
#[cfg(test)]
use std::hash::{Hash, Hasher};
use std::io::Cursor;

use openraft::{BasicNode, Entry, LogId, StoredMembership};
use serde::{Deserialize, Serialize};

use crate::meta::{
    MetaError, PartitionMeta, PersistedGroupState, PruneSegmentEntry, SegmentCommit, TopicConfig,
};
#[cfg(test)]
use crate::meta::{ProducerSeqState, SegmentEntry};

pub type NodeId = u64;

/// Registered broker descriptor replicated through Raft metadata consensus.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BrokerInfo {
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub advertised_host: String,
    pub advertised_port: i32,
    pub raft_addr: String,
    pub alive: bool,
}

/// Replicated metadata mutation committed through Raft consensus.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetaCommand {
    RegisterBroker(BrokerInfo),
    MarkBrokerDead {
        broker_id: i32,
        incarnation_id: u64,
    },
    /// Gracefully drains a broker (scale-in): marks it offline and hands off all
    /// its partitions to remaining alive brokers with incremented `lease_epoch`.
    DrainBroker {
        broker_id: i32,
        incarnation_id: u64,
    },
    /// Minimal-disruption rebalance across all currently alive brokers (scale-out):
    /// moves only excess partitions from overloaded brokers to underloaded/new brokers,
    /// bumping `lease_epoch` only for moved partitions.
    RebalancePartitions,
    CreateTopic {
        topic: String,
        num_partitions: i32,
    },
    DeleteTopic {
        topic: String,
        delete_after_ms: u64,
    },
    ExpandTopicPartitions {
        topic: String,
        new_count: i32,
    },
    AcquirePartitionLease {
        topic: String,
        partition: i32,
    },
    CommitStreamset {
        #[serde(default)]
        commit_id: Option<String>,
        commits: Vec<RaftSegmentCommit>,
    },
    NextStreamsetId,
    CommitConsumerOffset {
        group_id: String,
        topic: String,
        partition: i32,
        offset: i64,
    },
    /// Phase 1 of two-phase S3 Streamset GC: prunes compacted segment entries and
    /// tombstones unreferenced Streamset objects with a `delete_after_ms` grace deadline.
    PruneSegments {
        entries: Vec<PruneSegmentEntry>,
        delete_after_ms: u64,
    },
    /// Phase 2 completion: clears physically deleted object keys from `pending_gc_objects`.
    CompleteGcObjects {
        object_keys: Vec<String>,
    },
    /// Persists authoritative per-topic configuration (`retention.ms`, `retention.bytes`, etc.).
    AlterTopicConfig {
        topic: String,
        config: TopicConfig,
    },
    /// Enforces `retention.ms` & `retention.bytes` across all topics, advancing
    /// `log_start_offset` and scheduling unreferenced objects into `pending_gc_objects`.
    EnforceRetention {
        now_ms: u64,
        delete_after_ms: u64,
    },
    /// Persists authoritative Consumer Group state into replicated Raft metadata.
    UpsertConsumerGroup {
        group_id: String,
        state: PersistedGroupState,
    },
    /// Deletes a Consumer Group from replicated Raft metadata.
    DeleteConsumerGroup {
        group_id: String,
    },
    /// Atomically replaces a contiguous L0 segment range `[replace_base_offset..replace_next_offset)`
    /// with a single compacted L1 `.bst` segment and tombstones newly unreferenced L0 objects.
    CompactSegments {
        topic: String,
        partition: i32,
        replace_base_offset: i64,
        replace_next_offset: i64,
        merged_entry: crate::meta::SegmentEntry,
        delete_after_ms: u64,
    },
}

/// Replicated segment commit payload (alias of [`SegmentCommit`]).
pub type RaftSegmentCommit = SegmentCommit;

/// Result returned by applying a `MetaCommand` to the Raft state machine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetaResponse {
    Bool(bool),
    PartitionMeta(PartitionMeta),
    CommitResult(std::result::Result<(), String>),
    StreamsetId(u64),
    Unit,
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = MetaCommand,
        R = MetaResponse,
        NodeId = NodeId,
        Node = BasicNode,
        Entry = Entry<TypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
);

pub(crate) const META_SCHEMA_VERSION: u32 = 1;

fn default_schema_version() -> u32 {
    0
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub(crate) struct MetaStateData {
    /// Explicit metadata schema version for N / N-1 rolling-upgrade compatibility.
    /// Legacy v0 snapshots lacking this field deserialize cleanly as `0`.
    #[serde(default = "default_schema_version")]
    pub(crate) schema_version: u32,
    pub(crate) last_applied: Option<LogId<NodeId>>,
    pub(crate) last_membership: StoredMembership<NodeId, BasicNode>,
    pub(crate) next_streamset_id: u64,
    #[serde(default)]
    pub(crate) next_topic_id: u64,
    #[serde(default)]
    pub(crate) brokers: BTreeMap<i32, BrokerInfo>,
    pub(crate) topics: BTreeMap<String, i32>,
    #[serde(default)]
    pub(crate) topic_ids: BTreeMap<String, u64>,
    #[serde(default)]
    pub(crate) topic_configs: BTreeMap<String, TopicConfig>,
    pub(crate) partitions: BTreeMap<String, PartitionMeta>,
    pub(crate) consumer_offsets: BTreeMap<String, i64>,
    /// Authoritative Consumer Group state (`group_id -> PersistedGroupState`) replicated
    /// through 3-node Raft so broker autoscale/failover hydrates groups with 0 Rebalance.
    #[serde(default)]
    pub(crate) consumer_groups: BTreeMap<String, PersistedGroupState>,
    /// Bounded ring of recently committed `commit_id`s for idempotent retries.
    #[serde(default)]
    pub(crate) recent_commit_ids: VecDeque<String>,
    /// Tombstoned S3 Streamset objects (`object_key -> delete_after_ms`) with zero
    /// remaining cross-partition references, awaiting grace-window expiration.
    #[serde(default)]
    pub(crate) pending_gc_objects: BTreeMap<String, u64>,
    /// Optional override for `recent_commit_ids` capacity (0 => `MAX_RECENT_COMMIT_IDS`).
    /// Used by bounded model checking and DST to exercise eviction-window races directly.
    #[serde(skip)]
    pub(crate) max_recent_commit_ids: usize,
}

const MAX_RECENT_COMMIT_IDS: usize = 4096;
const MAX_PRODUCER_STATES_PER_PARTITION: usize = 4096;

/// Exact structural projection of all semantic fields of [`MetaStateData`], excluding
/// Raft log bookkeeping (`last_applied`, `last_membership`). Used for collision-free
/// BFS visited sets and canonical digest computation.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct CanonicalMetaState {
    pub(crate) next_streamset_id: u64,
    pub(crate) next_topic_id: u64,
    pub(crate) brokers: BTreeMap<i32, BrokerInfo>,
    pub(crate) topics: BTreeMap<String, i32>,
    pub(crate) topic_ids: BTreeMap<String, u64>,
    pub(crate) topic_configs: BTreeMap<String, TopicConfig>,
    pub(crate) partitions: BTreeMap<String, PartitionMeta>,
    pub(crate) consumer_offsets: BTreeMap<String, i64>,
    pub(crate) consumer_groups: BTreeMap<String, PersistedGroupState>,
    pub(crate) recent_commit_ids: VecDeque<String>,
    pub(crate) pending_gc_objects: BTreeMap<String, u64>,
}

/// Deterministic FNV-1a 64-bit hasher (immune to `std::collections::hash_map::RandomState`).
#[cfg(test)]
struct Fnv1a64(u64);

#[cfg(test)]
impl Default for Fnv1a64 {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

#[cfg(test)]
impl Hasher for Fnv1a64 {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }
}

impl MetaStateData {
    pub(crate) fn part_key(topic: &str, partition: i32) -> String {
        format!("{topic}:{partition}")
    }

    pub(crate) fn offset_key(group_id: &str, topic: &str, partition: i32) -> String {
        format!("{group_id}:{topic}:{partition}")
    }

    /// Parses `"{group_id}:{topic}:{partition}"` from the right so `group_id` containing `:`
    /// (valid in Kafka!) is handled unambiguously, since Kafka topic names never contain `:`.
    pub(crate) fn parse_offset_key(key: &str) -> Option<(&str, &str, i32)> {
        let (prefix, pid_s) = key.rsplit_once(':')?;
        let pid = pid_s.parse::<i32>().ok()?;
        let (group_id, topic) = prefix.rsplit_once(':')?;
        Some((group_id, topic, pid))
    }

    /// Builds a `CommitStreamset` command from raw `SegmentCommit`s with an idempotent `commit_id`.
    pub(crate) fn build_commit_streamset_cmd(commits: &[SegmentCommit]) -> MetaCommand {
        let commit_id = commits.first().map(|c| c.entry.object_key.clone());
        MetaCommand::CommitStreamset {
            commit_id,
            commits: commits.to_vec(),
        }
    }

    /// Decodes a `MetaResponse::CommitResult` into `Result<(), MetaError>`.
    pub(crate) fn decode_commit_result(resp: MetaResponse) -> std::result::Result<(), MetaError> {
        match resp {
            MetaResponse::CommitResult(Ok(())) => Ok(()),
            MetaResponse::CommitResult(Err(msg)) => {
                let parts: Vec<&str> = msg.split(':').collect();
                if parts.len() == 5 && parts[0] == "stale" {
                    return Err(MetaError::StaleLeaseEpoch {
                        topic: parts[1].to_string(),
                        partition: parts[2].parse().unwrap_or(0),
                        expected: parts[3].parse().unwrap_or(0),
                        actual: parts[4].parse().unwrap_or(0),
                    });
                }
                Err(MetaError::Io(anyhow::anyhow!(msg)))
            }
            _ => Err(MetaError::Io(anyhow::anyhow!(
                "unexpected raft response for commit_streamset"
            ))),
        }
    }

    pub(crate) fn list_topics(&self) -> Vec<(String, i32)> {
        self.topics.iter().map(|(k, v)| (k.clone(), *v)).collect()
    }

    pub(crate) fn get_partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta {
        self.partitions
            .get(&Self::part_key(topic, partition))
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Option<i64> {
        self.consumer_offsets
            .get(&Self::offset_key(group_id, topic, partition))
            .copied()
    }

    pub(crate) fn list_consumer_offsets(&self, group_id: &str) -> Vec<(String, i32, i64)> {
        self.consumer_offsets
            .iter()
            .filter_map(|(k, &off)| {
                let (gid, topic, pid) = Self::parse_offset_key(k)?;
                (gid == group_id).then_some((topic.to_string(), pid, off))
            })
            .collect()
    }

    pub(crate) fn list_alive_brokers(&self) -> Vec<BrokerInfo> {
        self.brokers.values().filter(|b| b.alive).cloned().collect()
    }

    pub(crate) fn list_all_brokers(&self) -> Vec<BrokerInfo> {
        self.brokers.values().cloned().collect()
    }

    pub(crate) fn list_gc_eligible_objects(&self, now_ms: u64) -> Vec<String> {
        self.pending_gc_objects
            .iter()
            .filter(|(_, delete_after)| **delete_after <= now_ms)
            .map(|(k, _)| k.clone())
            .collect()
    }

    pub(crate) fn is_object_pending_gc(&self, object_key: &str) -> bool {
        self.pending_gc_objects.contains_key(object_key)
    }

    pub(crate) fn get_topic_config(&self, topic: &str) -> TopicConfig {
        self.topic_configs.get(topic).cloned().unwrap_or_default()
    }

    pub(crate) fn get_consumer_group(&self, group_id: &str) -> Option<PersistedGroupState> {
        self.consumer_groups.get(group_id).cloned()
    }

    pub(crate) fn list_consumer_groups(&self) -> Vec<(String, PersistedGroupState)> {
        self.consumer_groups
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn alive_broker_ids(&self) -> Vec<i32> {
        self.brokers
            .values()
            .filter(|b| b.alive)
            .map(|b| b.broker_id)
            .collect()
    }

    pub(crate) fn effective_recent_commit_ids_cap(&self) -> usize {
        if self.max_recent_commit_ids == 0 {
            MAX_RECENT_COMMIT_IDS
        } else {
            self.max_recent_commit_ids
        }
    }

    #[cfg(test)]
    pub(crate) fn canonical_semantic_state(&self) -> CanonicalMetaState {
        CanonicalMetaState {
            next_streamset_id: self.next_streamset_id,
            next_topic_id: self.next_topic_id,
            brokers: self.brokers.clone(),
            topics: self.topics.clone(),
            topic_ids: self.topic_ids.clone(),
            topic_configs: self.topic_configs.clone(),
            partitions: self.partitions.clone(),
            consumer_offsets: self.consumer_offsets.clone(),
            consumer_groups: self.consumer_groups.clone(),
            recent_commit_ids: self.recent_commit_ids.clone(),
            pending_gc_objects: self.pending_gc_objects.clone(),
        }
    }

    /// Computes a deterministic 64-bit digest over all semantic state in `MetaStateData`.
    /// Independent of `RandomState` and Raft log index bookkeeping, so two replicas
    /// applying the same logical commands (or before/after snapshot round-trip) produce
    /// identical digests.
    #[cfg(test)]
    pub(crate) fn state_digest(&self) -> u64 {
        let mut h = Fnv1a64::default();
        self.canonical_semantic_state().hash(&mut h);
        h.finish()
    }

    pub(crate) fn is_object_referenced(&self, object_key: &str) -> bool {
        self.partitions
            .values()
            .any(|m| m.segments.iter().any(|s| s.object_key == object_key))
    }

    pub(crate) fn apply(&mut self, cmd: MetaCommand) -> MetaResponse {
        let resp = self.apply_inner(cmd);
        #[cfg(debug_assertions)]
        self.debug_assert_invariants();
        resp
    }

    #[cfg(debug_assertions)]
    fn debug_assert_invariants(&self) {
        let mut live_keys = std::collections::BTreeSet::<&str>::new();
        for (pk, meta) in &self.partitions {
            let mut prev_end: Option<i64> = None;
            for seg in &meta.segments {
                debug_assert!(
                    seg.base_offset <= seg.next_offset,
                    "inverted segment offsets on {pk}: {} > {}",
                    seg.base_offset,
                    seg.next_offset
                );
                debug_assert!(
                    meta.next_offset >= seg.next_offset,
                    "partition {pk} next_offset {} < seg.next_offset {}",
                    meta.next_offset,
                    seg.next_offset
                );
                if let Some(pe) = prev_end {
                    debug_assert!(
                        pe <= seg.base_offset,
                        "overlapping/unsorted segments on {pk}: prev_end={pe} > base={}",
                        seg.base_offset
                    );
                }
                prev_end = Some(seg.next_offset);
                live_keys.insert(seg.object_key.as_str());
            }
        }
        // Critical GC safety invariant: a tombstoned S3 object MUST NEVER still be
        // referenced by any live partition's segment list.
        for gc_key in self.pending_gc_objects.keys() {
            debug_assert!(
                !live_keys.contains(gc_key.as_str()),
                "GC SAFETY VIOLATION: object {gc_key} is in pending_gc_objects while still referenced!"
            );
        }
    }

    /// Schedules any `candidate_keys` no longer referenced by any live partition segment
    /// into `pending_gc_objects` with the given grace deadline.
    fn enqueue_unreferenced_for_gc(
        &mut self,
        candidate_keys: std::collections::BTreeSet<String>,
        delete_after_ms: u64,
    ) {
        if candidate_keys.is_empty() {
            return;
        }
        let mut live_keys = std::collections::BTreeSet::<&str>::new();
        for meta in self.partitions.values() {
            for seg in &meta.segments {
                live_keys.insert(seg.object_key.as_str());
            }
        }
        for obj_key in candidate_keys {
            if !live_keys.contains(obj_key.as_str()) {
                self.pending_gc_objects
                    .entry(obj_key)
                    .or_insert(delete_after_ms);
            }
        }
    }

    fn apply_inner(&mut self, cmd: MetaCommand) -> MetaResponse {
        match cmd {
            MetaCommand::RegisterBroker(info) => {
                let mut reincarnated_broker: Option<i32> = None;
                if let Some(existing) = self.brokers.get(&info.broker_id) {
                    if info.incarnation_id < existing.incarnation_id {
                        // Ignore stale registration replay from an older broker incarnation.
                        return MetaResponse::Unit;
                    }
                    if info.incarnation_id > existing.incarnation_id {
                        reincarnated_broker = Some(info.broker_id);
                    }
                }
                self.brokers.insert(info.broker_id, info);
                // Fence any zombie old incarnation still holding leases for this broker_id.
                if let Some(bid) = reincarnated_broker {
                    for meta in self.partitions.values_mut() {
                        if meta.leader_id == Some(bid) {
                            meta.lease_epoch += 1;
                        }
                    }
                }
                // If any existing partitions currently have no leader (e.g. after full outage),
                // assign them to alive brokers with bumped epoch.
                let alive = self.alive_broker_ids();
                if !alive.is_empty() {
                    let mut idx = 0usize;
                    for meta in self.partitions.values_mut() {
                        if meta.leader_id.is_none() {
                            meta.leader_id = Some(alive[idx % alive.len()]);
                            meta.lease_epoch += 1;
                            idx += 1;
                        }
                    }
                }
                MetaResponse::Unit
            }
            MetaCommand::MarkBrokerDead {
                broker_id,
                incarnation_id,
            } => {
                // Conditional on matching incarnation_id so a stale timeout never kills
                // a freshly restarted broker incarnation.
                let should_mark = self
                    .brokers
                    .get(&broker_id)
                    .is_some_and(|b| b.alive && b.incarnation_id == incarnation_id);
                if !should_mark {
                    return MetaResponse::Bool(false);
                }
                if let Some(b) = self.brokers.get_mut(&broker_id) {
                    b.alive = false;
                }
                let alive = self.alive_broker_ids();
                let mut counts: BTreeMap<i32, usize> = alive.iter().map(|&id| (id, 0)).collect();
                for meta in self.partitions.values() {
                    if let Some(lid) = meta.leader_id
                        && let Some(c) = counts.get_mut(&lid)
                    {
                        *c += 1;
                    }
                }
                for meta in self.partitions.values_mut() {
                    if meta.leader_id == Some(broker_id) {
                        meta.leader_id = if let Some((&chosen, _)) =
                            counts.iter().min_by_key(|&(&id, &c)| (c, id))
                        {
                            *counts.get_mut(&chosen).unwrap() += 1;
                            Some(chosen)
                        } else {
                            None
                        };
                        meta.lease_epoch += 1;
                    }
                }
                MetaResponse::Bool(true)
            }
            MetaCommand::DrainBroker {
                broker_id,
                incarnation_id,
            } => {
                // Reuse the same conditional incarnation check & partition handoff as MarkBrokerDead.
                self.apply_inner(MetaCommand::MarkBrokerDead {
                    broker_id,
                    incarnation_id,
                })
            }
            MetaCommand::RebalancePartitions => {
                let alive = self.alive_broker_ids();
                if alive.is_empty() || self.partitions.is_empty() {
                    return MetaResponse::Bool(false);
                }

                let mut counts: BTreeMap<i32, usize> = alive.iter().map(|&id| (id, 0)).collect();
                let keys: Vec<String> = self.partitions.keys().cloned().collect();
                let mut moved = false;

                // First assign any orphaned partitions (dead or missing leader).
                for k in &keys {
                    let cur_leader = self.partitions[k].leader_id;
                    if let Some(lid) = cur_leader
                        && let Some(c) = counts.get_mut(&lid)
                    {
                        *c += 1;
                    } else if let Some((&target, _)) =
                        counts.iter().min_by_key(|&(&id, &c)| (c, id))
                    {
                        *counts.get_mut(&target).unwrap() += 1;
                        let pm = self.partitions.get_mut(k).unwrap();
                        pm.leader_id = Some(target);
                        pm.lease_epoch += 1;
                        moved = true;
                    }
                }

                // Minimal-disruption balance: move partitions from most-loaded to least-loaded
                // broker until `max_count - min_count <= 1`.
                while let Some((&max_id, &max_c)) = counts
                    .iter()
                    .max_by_key(|&(&id, &c)| (c, std::cmp::Reverse(id)))
                {
                    let Some((&min_id, &min_c)) = counts.iter().min_by_key(|&(&id, &c)| (c, id))
                    else {
                        break;
                    };
                    if max_c.saturating_sub(min_c) <= 1 {
                        break;
                    }
                    // Pick the last partition owned by `max_id` (deterministic).
                    if let Some(k) = keys
                        .iter()
                        .rev()
                        .find(|k| self.partitions[*k].leader_id == Some(max_id))
                    {
                        *counts.get_mut(&max_id).unwrap() -= 1;
                        *counts.get_mut(&min_id).unwrap() += 1;
                        let pm = self.partitions.get_mut(k).unwrap();
                        pm.leader_id = Some(min_id);
                        pm.lease_epoch += 1;
                        moved = true;
                    } else {
                        break;
                    }
                }
                MetaResponse::Bool(moved)
            }
            MetaCommand::CreateTopic {
                topic,
                num_partitions,
            } => {
                if num_partitions <= 0 {
                    return MetaResponse::Bool(false);
                }
                if let std::collections::btree_map::Entry::Vacant(e) =
                    self.topics.entry(topic.clone())
                {
                    e.insert(num_partitions);
                    self.next_topic_id += 1;
                    let tid = self.next_topic_id;
                    self.topic_ids.insert(topic.clone(), tid);
                    let alive = self.alive_broker_ids();
                    for pid in 0..num_partitions {
                        let key = Self::part_key(&topic, pid);
                        let leader_id = if alive.is_empty() {
                            None
                        } else {
                            Some(alive[(pid as usize) % alive.len()])
                        };
                        self.partitions.insert(
                            key,
                            PartitionMeta {
                                topic_id: tid,
                                lease_epoch: if leader_id.is_some() { 1 } else { 0 },
                                next_offset: 0,
                                log_start_offset: 0,
                                leader_id,
                                segments: Vec::new(),
                                segment_max_timestamps: BTreeMap::new(),
                                producer_states: BTreeMap::new(),
                            },
                        );
                    }
                    MetaResponse::Bool(true)
                } else {
                    MetaResponse::Bool(false)
                }
            }
            MetaCommand::ExpandTopicPartitions { topic, new_count } => {
                let Some(&cur) = self.topics.get(&topic) else {
                    return MetaResponse::Bool(false);
                };
                if new_count <= cur {
                    return MetaResponse::Bool(false);
                }
                self.topics.insert(topic.clone(), new_count);
                let tid = self.topic_ids.get(&topic).copied().unwrap_or(0);
                let alive = self.alive_broker_ids();
                for pid in cur..new_count {
                    let key = Self::part_key(&topic, pid);
                    let leader_id = if alive.is_empty() {
                        None
                    } else {
                        Some(alive[(pid as usize) % alive.len()])
                    };
                    self.partitions.entry(key).or_insert_with(|| PartitionMeta {
                        topic_id: tid,
                        lease_epoch: if leader_id.is_some() { 1 } else { 0 },
                        next_offset: 0,
                        log_start_offset: 0,
                        leader_id,
                        segments: Vec::new(),
                        segment_max_timestamps: BTreeMap::new(),
                        producer_states: BTreeMap::new(),
                    });
                }
                MetaResponse::Bool(true)
            }
            MetaCommand::DeleteTopic {
                topic,
                delete_after_ms,
            } => {
                if self.topics.remove(&topic).is_none() {
                    return MetaResponse::Bool(false);
                }
                self.topic_ids.remove(&topic);
                self.topic_configs.remove(&topic);
                let mut candidate_keys = std::collections::BTreeSet::<String>::new();
                let part_prefix = format!("{topic}:");
                let dead_parts: Vec<String> = self
                    .partitions
                    .keys()
                    .filter(|k| k.starts_with(&part_prefix))
                    .cloned()
                    .collect();
                for key in dead_parts {
                    if let Some(meta) = self.partitions.remove(&key) {
                        for seg in meta.segments {
                            candidate_keys.insert(seg.object_key);
                        }
                    }
                }
                // Purge consumer group offsets for the deleted topic so a recreated topic
                // with the same name never inherits stale committed offsets (handles `:` in group_id).
                self.consumer_offsets
                    .retain(|k, _| Self::parse_offset_key(k).is_none_or(|(_, t, _)| t != topic));
                self.enqueue_unreferenced_for_gc(candidate_keys, delete_after_ms);
                MetaResponse::Bool(true)
            }
            MetaCommand::AcquirePartitionLease { topic, partition } => {
                let key = Self::part_key(&topic, partition);
                let meta = self.partitions.entry(key).or_default();
                meta.lease_epoch += 1;
                MetaResponse::PartitionMeta(meta.clone())
            }
            MetaCommand::CommitStreamset { commit_id, commits } => {
                if let Some(ref cid) = commit_id
                    && self.recent_commit_ids.iter().any(|x| x == cid)
                {
                    return MetaResponse::CommitResult(Ok(()));
                }
                let mut staged_next: BTreeMap<String, i64> = BTreeMap::new();
                let mut plan: Vec<Option<String>> = Vec::with_capacity(commits.len());
                for c in &commits {
                    if c.entry.base_offset >= c.entry.next_offset {
                        return MetaResponse::CommitResult(Err(format!(
                            "invalid_range:{}:{}:{}:{}",
                            c.topic, c.partition, c.entry.base_offset, c.entry.next_offset
                        )));
                    }
                    let key = Self::part_key(&c.topic, c.partition);
                    let actual = self.partitions.get(&key).map_or(0, |m| m.lease_epoch);
                    if actual != c.expected_epoch {
                        return MetaResponse::CommitResult(Err(format!(
                            "stale:{}:{}:{}:{}",
                            c.topic, c.partition, c.expected_epoch, actual
                        )));
                    }
                    // Pre-validate strict contiguity and monotonicity atomically before
                    // mutating any partition, computing `is_noop` exactly ONCE per commit.
                    let mut is_noop = false;
                    let base_next = self.partitions.get(&key).map_or(0, |m| m.next_offset);
                    if let Some(meta) = self.partitions.get(&key) {
                        let is_idempotent_dup = !c.producer_updates.is_empty()
                            && c.producer_updates.iter().all(|(pid, incoming)| {
                                meta.producer_states.get(pid).is_some_and(|existing| {
                                    incoming.producer_epoch == existing.producer_epoch
                                        && incoming.last_sequence <= existing.last_sequence
                                })
                            });
                        let is_exact_seg_dup = meta.segments.iter().any(|s| {
                            s.base_offset == c.entry.base_offset
                                && s.next_offset == c.entry.next_offset
                                && s.object_key == c.entry.object_key
                        });
                        let is_already_pruned = c.entry.next_offset <= meta.log_start_offset;
                        is_noop = is_idempotent_dup || is_exact_seg_dup || is_already_pruned;
                        if !is_noop {
                            let overlaps_existing = meta.segments.iter().any(|s| {
                                c.entry.base_offset < s.next_offset
                                    && s.base_offset < c.entry.next_offset
                            });
                            if overlaps_existing {
                                return MetaResponse::CommitResult(Err(format!(
                                    "overlap:{}:{}:{}:{}",
                                    c.topic, c.partition, c.entry.base_offset, meta.next_offset
                                )));
                            }
                        }
                    }
                    if is_noop {
                        plan.push(None);
                    } else {
                        let expected_next = *staged_next.get(&key).unwrap_or(&base_next);
                        if c.entry.base_offset < expected_next {
                            return MetaResponse::CommitResult(Err(format!(
                                "intra_batch_overlap:{}:{}:{}:{}",
                                c.topic, c.partition, c.entry.base_offset, expected_next
                            )));
                        }
                        if c.entry.base_offset > expected_next {
                            return MetaResponse::CommitResult(Err(format!(
                                "offset_gap:{}:{}:{}:{}",
                                c.topic, c.partition, c.entry.base_offset, expected_next
                            )));
                        }
                        staged_next.insert(key.clone(), c.entry.next_offset);
                        plan.push(Some(key));
                    }
                }
                for (c, maybe_key) in commits.into_iter().zip(plan) {
                    let Some(key) = maybe_key else {
                        continue;
                    };
                    let meta = self.partitions.entry(key).or_default();
                    // Guard against tombstone resurrection: if an object key is being
                    // actively referenced, it must not remain scheduled for GC.
                    self.pending_gc_objects.remove(&c.entry.object_key);
                    meta.next_offset = meta.next_offset.max(c.entry.next_offset);
                    if c.entry.max_timestamp_ms > 0 {
                        meta.segment_max_timestamps
                            .insert(c.entry.base_offset, c.entry.max_timestamp_ms);
                    }
                    debug_assert!(
                        meta.segments
                            .last()
                            .is_none_or(|last| last.next_offset <= c.entry.base_offset)
                    );
                    meta.segments.push(c.entry);
                    for (pid, pstate) in c.producer_updates {
                        let should_update = meta.producer_states.get(&pid).is_none_or(|cur| {
                            pstate.producer_epoch > cur.producer_epoch
                                || (pstate.producer_epoch == cur.producer_epoch
                                    && pstate.last_sequence >= cur.last_sequence)
                        });
                        if should_update {
                            meta.producer_states.insert(pid, pstate);
                        }
                    }
                    // Bound per-partition producer_states to prevent unbounded controller RAM
                    // growth from ephemeral/serverless producers: evict oldest idle PIDs.
                    while meta.producer_states.len() > MAX_PRODUCER_STATES_PER_PARTITION {
                        if let Some((&oldest_pid, _)) = meta
                            .producer_states
                            .iter()
                            .min_by_key(|&(&pid, st)| (st.last_base_offset, pid))
                        {
                            meta.producer_states.remove(&oldest_pid);
                        } else {
                            break;
                        }
                    }
                }
                if let Some(cid) = commit_id {
                    self.recent_commit_ids.push_back(cid);
                    let cap = self.effective_recent_commit_ids_cap();
                    while self.recent_commit_ids.len() > cap {
                        self.recent_commit_ids.pop_front();
                    }
                }
                MetaResponse::CommitResult(Ok(()))
            }
            MetaCommand::NextStreamsetId => {
                self.next_streamset_id += 1;
                MetaResponse::StreamsetId(self.next_streamset_id)
            }
            MetaCommand::CommitConsumerOffset {
                group_id,
                topic,
                partition,
                offset,
            } => {
                self.consumer_offsets
                    .insert(Self::offset_key(&group_id, &topic, partition), offset);
                MetaResponse::Unit
            }
            MetaCommand::PruneSegments {
                entries,
                delete_after_ms,
            } => {
                let mut candidate_keys = std::collections::BTreeSet::<String>::new();
                let mut pruned = 0u64;
                for e in entries {
                    let key = Self::part_key(&e.topic, e.partition);
                    if let Some(meta) = self.partitions.get_mut(&key) {
                        let before = meta.segments.len();
                        let mut pruned_bases = Vec::new();
                        meta.segments.retain(|seg| {
                            if seg.next_offset <= e.up_to_offset {
                                candidate_keys.insert(seg.object_key.clone());
                                pruned_bases.push(seg.base_offset);
                                false
                            } else {
                                true
                            }
                        });
                        for base in pruned_bases {
                            meta.segment_max_timestamps.remove(&base);
                        }
                        pruned += (before - meta.segments.len()) as u64;
                    }
                }
                self.enqueue_unreferenced_for_gc(candidate_keys, delete_after_ms);
                MetaResponse::StreamsetId(pruned)
            }
            MetaCommand::CompleteGcObjects { object_keys } => {
                for k in object_keys {
                    self.pending_gc_objects.remove(&k);
                }
                MetaResponse::Unit
            }
            MetaCommand::AlterTopicConfig { topic, config } => {
                if !self.topics.contains_key(&topic) || config.validate().is_err() {
                    return MetaResponse::Bool(false);
                }
                self.topic_configs.insert(topic, config);
                MetaResponse::Bool(true)
            }
            MetaCommand::EnforceRetention {
                now_ms,
                delete_after_ms,
            } => {
                let mut candidate_keys = std::collections::BTreeSet::<String>::new();
                let mut expired_segments = 0u64;
                let now_i64 = now_ms as i64;
                let part_keys: Vec<String> = self.partitions.keys().cloned().collect();
                for pk in part_keys {
                    let topic = pk.rsplit_once(':').map_or(pk.as_str(), |(t, _)| t);
                    let cfg = self.topic_configs.get(topic).cloned().unwrap_or_default();
                    let Some(meta) = self.partitions.get_mut(&pk) else {
                        continue;
                    };
                    if meta.segments.is_empty() {
                        continue;
                    }
                    // 1. Time-based retention (`retention_ms >= 0`): expire leading segments whose
                    // `max_timestamp_ms` is older than `now_ms - retention_ms` (ignoring future timestamps).
                    if cfg.retention_ms >= 0 {
                        let cutoff = now_i64.saturating_sub(cfg.retention_ms);
                        while let Some(first) = meta.segments.first() {
                            let seg_ts = meta
                                .segment_max_timestamps
                                .get(&first.base_offset)
                                .copied()
                                .unwrap_or(0);
                            if seg_ts > 0 && seg_ts <= cutoff {
                                let removed = meta.segments.remove(0);
                                meta.segment_max_timestamps.remove(&removed.base_offset);
                                meta.log_start_offset =
                                    meta.log_start_offset.max(removed.next_offset);
                                candidate_keys.insert(removed.object_key);
                                expired_segments += 1;
                            } else {
                                break;
                            }
                        }
                    }
                    // 2. Size-based retention (`retention_bytes >= 0`): expire oldest leading
                    // segments until remaining partition segment bytes <= `retention_bytes`.
                    if cfg.retention_bytes >= 0 {
                        let limit = cfg.retention_bytes as u64;
                        let mut total_bytes: u64 = meta.segments.iter().map(|s| s.byte_len).sum();
                        while total_bytes > limit && meta.segments.len() > 1 {
                            let removed = meta.segments.remove(0);
                            total_bytes = total_bytes.saturating_sub(removed.byte_len);
                            meta.segment_max_timestamps.remove(&removed.base_offset);
                            meta.log_start_offset = meta.log_start_offset.max(removed.next_offset);
                            candidate_keys.insert(removed.object_key);
                            expired_segments += 1;
                        }
                    }
                }
                self.enqueue_unreferenced_for_gc(candidate_keys, delete_after_ms);
                MetaResponse::StreamsetId(expired_segments)
            }
            MetaCommand::UpsertConsumerGroup { group_id, state } => {
                self.consumer_groups.insert(group_id, state);
                MetaResponse::Unit
            }
            MetaCommand::DeleteConsumerGroup { group_id } => {
                let existed = self.consumer_groups.remove(&group_id).is_some();
                MetaResponse::Bool(existed)
            }
            MetaCommand::CompactSegments {
                topic,
                partition,
                replace_base_offset,
                replace_next_offset,
                merged_entry,
                delete_after_ms,
            } => {
                if merged_entry.base_offset != replace_base_offset
                    || merged_entry.next_offset != replace_next_offset
                    || replace_next_offset <= replace_base_offset
                {
                    return MetaResponse::Bool(false);
                }
                let pk = Self::part_key(&topic, partition);
                let Some(meta) = self.partitions.get_mut(&pk) else {
                    return MetaResponse::Bool(false);
                };
                let start = meta
                    .segments
                    .partition_point(|s| s.base_offset < replace_base_offset);
                if start >= meta.segments.len()
                    || meta.segments[start].base_offset != replace_base_offset
                {
                    return MetaResponse::Bool(false);
                }
                let mut end = start;
                let mut expected_next = replace_base_offset;
                while end < meta.segments.len() && meta.segments[end].base_offset == expected_next {
                    expected_next = meta.segments[end].next_offset;
                    end += 1;
                    if expected_next >= replace_next_offset {
                        break;
                    }
                }
                if expected_next != replace_next_offset || end.saturating_sub(start) < 2 {
                    return MetaResponse::Bool(false);
                }

                let merged_key = merged_entry.object_key.clone();
                let merged_base = merged_entry.base_offset;
                let merged_ts = merged_entry.max_timestamp_ms;
                let mut old_keys = std::collections::BTreeSet::<String>::new();
                for old in meta.segments.drain(start..end) {
                    meta.segment_max_timestamps.remove(&old.base_offset);
                    if old.object_key != merged_key {
                        old_keys.insert(old.object_key);
                    }
                }
                meta.segments.insert(start, merged_entry);
                if merged_ts > 0 {
                    meta.segment_max_timestamps.insert(merged_base, merged_ts);
                }

                for key in old_keys {
                    if !self.is_object_referenced(&key) {
                        self.pending_gc_objects
                            .entry(key)
                            .and_modify(|d| *d = (*d).min(delete_after_ms))
                            .or_insert(delete_after_ms);
                    }
                }
                MetaResponse::Bool(true)
            }
        }
    }
}

#[cfg(test)]
pub use in_mem_raft::{LocalRaftRouter, MemLogStore, MetaStateMachine, RaftMetaStore};

#[cfg(test)]
mod in_mem_raft {
    use super::*;
    use std::fmt::Debug;
    use std::ops::RangeBounds;
    use std::sync::{Arc, RwLock};

    use anyhow::Result;
    use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
    use openraft::raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    };
    use openraft::storage::{
        LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
    };
    use openraft::{
        Config, EntryPayload, OptionalSend, Raft, Snapshot, SnapshotMeta, StorageError, Vote,
    };

    use crate::meta::{MetaError, MetaStore, SegmentCommit};

    /// In-memory Raft log store (test-only; implements `openraft` v0.9 `RaftLogStorage`).
    #[derive(Debug, Default, Clone)]
    pub struct MemLogStore {
        inner: Arc<RwLock<MemLogInner>>,
    }

    #[derive(Debug, Default)]
    struct MemLogInner {
        vote: Option<Vote<NodeId>>,
        last_purged: Option<LogId<NodeId>>,
        logs: BTreeMap<u64, Entry<TypeConfig>>,
    }

    impl RaftLogReader<TypeConfig> for MemLogStore {
        async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
            &mut self,
            range: RB,
        ) -> std::result::Result<Vec<Entry<TypeConfig>>, StorageError<NodeId>> {
            let g = self.inner.read().unwrap();
            Ok(g.logs.range(range).map(|(_, v)| v.clone()).collect())
        }
    }

    impl RaftLogStorage<TypeConfig> for MemLogStore {
        type LogReader = Self;

        async fn get_log_state(
            &mut self,
        ) -> std::result::Result<LogState<TypeConfig>, StorageError<NodeId>> {
            let g = self.inner.read().unwrap();
            let last_log_id = g
                .logs
                .iter()
                .next_back()
                .map(|(_, e)| e.log_id)
                .or(g.last_purged);
            Ok(LogState {
                last_purged_log_id: g.last_purged,
                last_log_id,
            })
        }

        async fn get_log_reader(&mut self) -> Self::LogReader {
            self.clone()
        }

        async fn save_vote(
            &mut self,
            vote: &Vote<NodeId>,
        ) -> std::result::Result<(), StorageError<NodeId>> {
            self.inner.write().unwrap().vote = Some(*vote);
            Ok(())
        }

        async fn read_vote(
            &mut self,
        ) -> std::result::Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
            Ok(self.inner.read().unwrap().vote)
        }

        async fn append<I>(
            &mut self,
            entries: I,
            callback: LogFlushed<TypeConfig>,
        ) -> std::result::Result<(), StorageError<NodeId>>
        where
            I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
            I::IntoIter: OptionalSend,
        {
            {
                let mut g = self.inner.write().unwrap();
                for entry in entries {
                    g.logs.insert(entry.log_id.index, entry);
                }
            }
            callback.log_io_completed(Ok(()));
            Ok(())
        }

        async fn truncate(
            &mut self,
            log_id: LogId<NodeId>,
        ) -> std::result::Result<(), StorageError<NodeId>> {
            let mut g = self.inner.write().unwrap();
            let keys: Vec<u64> = g.logs.range(log_id.index..).map(|(k, _)| *k).collect();
            for k in keys {
                g.logs.remove(&k);
            }
            Ok(())
        }

        async fn purge(
            &mut self,
            log_id: LogId<NodeId>,
        ) -> std::result::Result<(), StorageError<NodeId>> {
            let mut g = self.inner.write().unwrap();
            g.last_purged = Some(log_id);
            let keys: Vec<u64> = g.logs.range(..=log_id.index).map(|(k, _)| *k).collect();
            for k in keys {
                g.logs.remove(&k);
            }
            Ok(())
        }
    }

    /// Replicated Raft state machine holding `MetaStateData`.
    #[derive(Debug, Default, Clone)]
    pub struct MetaStateMachine {
        state: Arc<RwLock<MetaStateData>>,
        snapshot_idx: Arc<RwLock<u64>>,
    }

    #[cfg(test)]
    impl MetaStateMachine {
        pub(crate) fn get_partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta {
            self.state
                .read()
                .unwrap()
                .partitions
                .get(&MetaStateData::part_key(topic, partition))
                .cloned()
                .unwrap_or_default()
        }

        pub(crate) fn list_topics(&self) -> Vec<(String, i32)> {
            self.state
                .read()
                .unwrap()
                .topics
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect()
        }

        pub(crate) fn list_gc_eligible_objects(&self, now_ms: u64) -> Vec<String> {
            self.state
                .read()
                .unwrap()
                .pending_gc_objects
                .iter()
                .filter(|(_, delete_after)| **delete_after <= now_ms)
                .map(|(k, _)| k.clone())
                .collect()
        }

        pub(crate) fn is_object_referenced(&self, object_key: &str) -> bool {
            self.state.read().unwrap().is_object_referenced(object_key)
        }
    }

    impl RaftSnapshotBuilder<TypeConfig> for MetaStateMachine {
        async fn build_snapshot(
            &mut self,
        ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
            let data = self.state.read().unwrap().clone();
            let bytes = serde_json::to_vec(&data).unwrap();
            let mut idx = self.snapshot_idx.write().unwrap();
            *idx += 1;
            let meta = SnapshotMeta {
                last_log_id: data.last_applied,
                last_membership: data.last_membership.clone(),
                snapshot_id: format!("snap-{}", *idx),
            };
            Ok(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(bytes)),
            })
        }
    }

    impl RaftStateMachine<TypeConfig> for MetaStateMachine {
        type SnapshotBuilder = Self;

        async fn applied_state(
            &mut self,
        ) -> std::result::Result<
            (Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>),
            StorageError<NodeId>,
        > {
            let g = self.state.read().unwrap();
            Ok((g.last_applied, g.last_membership.clone()))
        }

        async fn apply<I>(
            &mut self,
            entries: I,
        ) -> std::result::Result<Vec<MetaResponse>, StorageError<NodeId>>
        where
            I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
            I::IntoIter: OptionalSend,
        {
            let mut g = self.state.write().unwrap();
            let mut resps = Vec::new();
            for entry in entries {
                g.last_applied = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => resps.push(MetaResponse::Unit),
                    EntryPayload::Normal(cmd) => resps.push(g.apply(cmd)),
                    EntryPayload::Membership(mem) => {
                        g.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                        resps.push(MetaResponse::Unit);
                    }
                }
            }
            Ok(resps)
        }

        async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
            self.clone()
        }

        async fn begin_receiving_snapshot(
            &mut self,
        ) -> std::result::Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
            Ok(Box::new(Cursor::new(Vec::new())))
        }

        async fn install_snapshot(
            &mut self,
            meta: &SnapshotMeta<NodeId, BasicNode>,
            snapshot: Box<Cursor<Vec<u8>>>,
        ) -> std::result::Result<(), StorageError<NodeId>> {
            let mut data: MetaStateData = serde_json::from_slice(snapshot.get_ref()).unwrap();
            data.last_applied = meta.last_log_id;
            data.last_membership = meta.last_membership.clone();
            *self.state.write().unwrap() = data;
            Ok(())
        }

        async fn get_current_snapshot(
            &mut self,
        ) -> std::result::Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
            Ok(None)
        }
    }

    /// In-process Raft router for multi-node consensus clusters and tests.
    #[derive(Default, Clone)]
    pub struct LocalRaftRouter {
        nodes: Arc<RwLock<BTreeMap<NodeId, Raft<TypeConfig>>>>,
    }

    impl LocalRaftRouter {
        pub fn register(&self, id: NodeId, raft: Raft<TypeConfig>) {
            self.nodes.write().unwrap().insert(id, raft);
        }

        pub fn disconnect(&self, id: NodeId) {
            self.nodes.write().unwrap().remove(&id);
        }

        fn get(&self, id: NodeId) -> Option<Raft<TypeConfig>> {
            self.nodes.read().unwrap().get(&id).cloned()
        }
    }

    pub struct LocalRaftClient {
        target: NodeId,
        router: LocalRaftRouter,
    }

    impl RaftNetworkFactory<TypeConfig> for LocalRaftRouter {
        type Network = LocalRaftClient;

        async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
            LocalRaftClient {
                target,
                router: self.clone(),
            }
        }
    }

    impl RaftNetwork<TypeConfig> for LocalRaftClient {
        async fn append_entries(
            &mut self,
            rpc: AppendEntriesRequest<TypeConfig>,
            _option: RPCOption,
        ) -> std::result::Result<
            AppendEntriesResponse<NodeId>,
            openraft::error::RPCError<NodeId, BasicNode, openraft::error::RaftError<NodeId>>,
        > {
            let Some(node) = self.router.get(self.target) else {
                return Err(openraft::error::RPCError::Unreachable(
                    openraft::error::Unreachable::new(&std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "node disconnected",
                    )),
                ));
            };
            node.append_entries(rpc).await.map_err(|e| {
                openraft::error::RPCError::RemoteError(openraft::error::RemoteError::new(
                    self.target,
                    e,
                ))
            })
        }

        async fn install_snapshot(
            &mut self,
            rpc: InstallSnapshotRequest<TypeConfig>,
            _option: RPCOption,
        ) -> std::result::Result<
            InstallSnapshotResponse<NodeId>,
            openraft::error::RPCError<
                NodeId,
                BasicNode,
                openraft::error::RaftError<NodeId, openraft::error::InstallSnapshotError>,
            >,
        > {
            let Some(node) = self.router.get(self.target) else {
                return Err(openraft::error::RPCError::Unreachable(
                    openraft::error::Unreachable::new(&std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "node disconnected",
                    )),
                ));
            };
            node.install_snapshot(rpc).await.map_err(|e| {
                openraft::error::RPCError::RemoteError(openraft::error::RemoteError::new(
                    self.target,
                    e,
                ))
            })
        }

        async fn vote(
            &mut self,
            rpc: VoteRequest<NodeId>,
            _option: RPCOption,
        ) -> std::result::Result<
            VoteResponse<NodeId>,
            openraft::error::RPCError<NodeId, BasicNode, openraft::error::RaftError<NodeId>>,
        > {
            let Some(node) = self.router.get(self.target) else {
                return Err(openraft::error::RPCError::Unreachable(
                    openraft::error::Unreachable::new(&std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "node disconnected",
                    )),
                ));
            };
            node.vote(rpc).await.map_err(|e| {
                openraft::error::RPCError::RemoteError(openraft::error::RemoteError::new(
                    self.target,
                    e,
                ))
            })
        }
    }

    /// `MetaStore` backed by an `openraft` Raft consensus group.
    #[derive(Clone)]
    pub struct RaftMetaStore {
        raft: Raft<TypeConfig>,
        sm: MetaStateMachine,
        handle: tokio::runtime::Handle,
    }

    impl RaftMetaStore {
        pub async fn start_node(id: NodeId, router: LocalRaftRouter) -> Result<Self> {
            let config = Arc::new(
                Config {
                    heartbeat_interval: 50,
                    election_timeout_min: 150,
                    election_timeout_max: 300,
                    ..Default::default()
                }
                .validate()?,
            );
            let log_store = MemLogStore::default();
            let sm = MetaStateMachine::default();
            let raft = Raft::new(id, config, router.clone(), log_store, sm.clone()).await?;
            router.register(id, raft.clone());
            Ok(Self {
                raft,
                sm,
                handle: tokio::runtime::Handle::current(),
            })
        }

        pub fn raft(&self) -> &Raft<TypeConfig> {
            &self.raft
        }

        fn write_blocking(&self, cmd: MetaCommand) -> Result<MetaResponse> {
            let raft = self.raft.clone();
            let handle = self.handle.clone();
            tokio::task::block_in_place(|| {
                handle.block_on(async move {
                    let res = raft
                        .client_write(cmd)
                        .await
                        .map_err(|e| anyhow::anyhow!("raft client_write failed: {e}"))?;
                    Ok(res.data)
                })
            })
        }
    }

    impl MetaStore for RaftMetaStore {
        fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool> {
            match self.write_blocking(MetaCommand::CreateTopic {
                topic: topic.to_string(),
                num_partitions,
            })? {
                MetaResponse::Bool(b) => Ok(b),
                _ => anyhow::bail!("unexpected raft response for create_topic"),
            }
        }

        fn list_topics(&self) -> Result<Vec<(String, i32)>> {
            let g = self.sm.state.read().unwrap();
            Ok(g.topics.iter().map(|(k, v)| (k.clone(), *v)).collect())
        }

        fn acquire_partition_lease(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
            match self.write_blocking(MetaCommand::AcquirePartitionLease {
                topic: topic.to_string(),
                partition,
            })? {
                MetaResponse::PartitionMeta(m) => Ok(m),
                _ => anyhow::bail!("unexpected raft response for acquire_partition_lease"),
            }
        }

        fn get_partition_meta(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
            let g = self.sm.state.read().unwrap();
            Ok(g.partitions
                .get(&MetaStateData::part_key(topic, partition))
                .cloned()
                .unwrap_or_default())
        }

        fn commit_streamset(
            &self,
            commits: &[SegmentCommit],
        ) -> std::result::Result<(), MetaError> {
            let raft_commits: Vec<RaftSegmentCommit> = commits
                .iter()
                .map(|c| RaftSegmentCommit {
                    topic: c.topic.clone(),
                    partition: c.partition,
                    expected_epoch: c.expected_epoch,
                    entry: c.entry.clone(),
                    producer_updates: c.producer_updates.clone(),
                })
                .collect();
            let commit_id = raft_commits.first().map(|c| c.entry.object_key.clone());
            match self
                .write_blocking(MetaCommand::CommitStreamset {
                    commit_id,
                    commits: raft_commits,
                })
                .map_err(MetaError::Io)?
            {
                MetaResponse::CommitResult(Ok(())) => Ok(()),
                MetaResponse::CommitResult(Err(msg)) => {
                    let parts: Vec<&str> = msg.split(':').collect();
                    if parts.len() == 5 && parts[0] == "stale" {
                        return Err(MetaError::StaleLeaseEpoch {
                            topic: parts[1].to_string(),
                            partition: parts[2].parse().unwrap_or(0),
                            expected: parts[3].parse().unwrap_or(0),
                            actual: parts[4].parse().unwrap_or(0),
                        });
                    }
                    Err(MetaError::Io(anyhow::anyhow!(msg)))
                }
                _ => Err(MetaError::Io(anyhow::anyhow!(
                    "unexpected raft response for commit_streamset"
                ))),
            }
        }

        fn next_streamset_id(&self) -> Result<u64> {
            match self.write_blocking(MetaCommand::NextStreamsetId)? {
                MetaResponse::StreamsetId(id) => Ok(id),
                _ => anyhow::bail!("unexpected raft response for next_streamset_id"),
            }
        }

        fn commit_consumer_offset(
            &self,
            group_id: &str,
            topic: &str,
            partition: i32,
            offset: i64,
        ) -> Result<()> {
            self.write_blocking(MetaCommand::CommitConsumerOffset {
                group_id: group_id.to_string(),
                topic: topic.to_string(),
                partition,
                offset,
            })?;
            Ok(())
        }

        fn fetch_consumer_offset(
            &self,
            group_id: &str,
            topic: &str,
            partition: i32,
        ) -> Result<Option<i64>> {
            let g = self.sm.state.read().unwrap();
            Ok(g.consumer_offsets
                .get(&MetaStateData::offset_key(group_id, topic, partition))
                .copied())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::collections::BTreeSet;
        use std::time::Duration;

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn three_node_raft_metastore_replicates_fences_and_survives_node_failure() {
            let router = LocalRaftRouter::default();
            let n1 = RaftMetaStore::start_node(1, router.clone()).await.unwrap();
            let n2 = RaftMetaStore::start_node(2, router.clone()).await.unwrap();
            let n3 = RaftMetaStore::start_node(3, router.clone()).await.unwrap();

            let mut members = BTreeMap::new();
            members.insert(1, BasicNode::default());
            members.insert(2, BasicNode::default());
            members.insert(3, BasicNode::default());
            n1.raft().initialize(members).await.unwrap();

            // Wait until a leader is elected across the 3-node cluster.
            let leader = loop {
                for node in [&n1, &n2, &n3] {
                    if node.raft().metrics().borrow().current_leader == Some(1) {
                        break;
                    }
                }
                if let Some(lid) = n1.raft().metrics().borrow().current_leader {
                    break match lid {
                        1 => n1.clone(),
                        2 => n2.clone(),
                        _ => n3.clone(),
                    };
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            };

            assert!(leader.create_topic("orders", 4).unwrap());
            let lease1 = leader.acquire_partition_lease("orders", 0).unwrap();
            assert_eq!(lease1.lease_epoch, 1);

            // Commit a Streamset under lease_epoch=1.
            leader
                .commit_streamset(&[SegmentCommit {
                    topic: "orders".into(),
                    partition: 0,
                    expected_epoch: 1,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 50,
                        object_key: "streamsets/000001.sst".into(),
                        byte_offset: 0,
                        byte_len: 4096,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![],
                }])
                .unwrap();

            // Acquire a new lease (epoch=2) and verify stale epoch=1 commit is fenced!
            let lease2 = leader.acquire_partition_lease("orders", 0).unwrap();
            assert_eq!(lease2.lease_epoch, 2);
            let stale = leader.commit_streamset(&[SegmentCommit {
                topic: "orders".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 50,
                    next_offset: 60,
                    object_key: "streamsets/000002.sst".into(),
                    byte_offset: 0,
                    byte_len: 1024,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            }]);
            assert!(matches!(stale, Err(MetaError::StaleLeaseEpoch { .. })));

            // Wait briefly for replication to followers and verify all 3 nodes agree.
            tokio::time::sleep(Duration::from_millis(150)).await;
            for node in [&n1, &n2, &n3] {
                let meta = node.get_partition_meta("orders", 0).unwrap();
                assert_eq!(meta.lease_epoch, 2);
                assert_eq!(meta.next_offset, 50);
                assert_eq!(meta.segments.len(), 1);
            }

            // Disconnect follower node 3 and verify the remaining 2-of-3 quorum still commits!
            let non_leader_id = [1u64, 2, 3]
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .find(|&id| Some(id) != n1.raft().metrics().borrow().current_leader)
                .unwrap();
            router.disconnect(non_leader_id);

            leader
                .commit_consumer_offset("analytics-grp", "orders", 0, 50)
                .unwrap();
            assert_eq!(
                leader
                    .fetch_consumer_offset("analytics-grp", "orders", 0)
                    .unwrap(),
                Some(50)
            );
        }

        #[test]
        fn retention_ms_bytes_log_start_offset_and_idle_pid_eviction() {
            let mut st = MetaStateData::default();
            st.apply(MetaCommand::CreateTopic {
                topic: "ret".into(),
                num_partitions: 2,
            });
            // Reject unsupported cleanup.policy=compact.
            let bad_cfg = TopicConfig {
                cleanup_policy: "compact".into(),
                ..Default::default()
            };
            assert!(matches!(
                st.apply(MetaCommand::AlterTopicConfig {
                    topic: "ret".into(),
                    config: bad_cfg,
                }),
                MetaResponse::Bool(false)
            ));

            // Persist valid retention.ms = 1_000ms and retention.bytes = 100 bytes.
            let cfg = TopicConfig {
                retention_ms: 1_000,
                retention_bytes: 100,
                max_message_bytes: 1024 * 1024,
                cleanup_policy: "delete".into(),
            };
            assert!(matches!(
                st.apply(MetaCommand::AlterTopicConfig {
                    topic: "ret".into(),
                    config: cfg.clone(),
                }),
                MetaResponse::Bool(true)
            ));
            assert_eq!(st.topic_configs.get("ret"), Some(&cfg));

            // Commit 3 segments on p0 with timestamps 1000, 5000, 9000 (each 80 bytes).
            for (idx, ts) in [(0i64, 1_000i64), (1, 5_000), (2, 9_000)] {
                let key = format!("streamsets/ret-{idx}.bst");
                let resp = st.apply(MetaCommand::CommitStreamset {
                    commit_id: Some(format!("ret-{idx}")),
                    commits: vec![RaftSegmentCommit {
                        topic: "ret".into(),
                        partition: 0,
                        expected_epoch: 0,
                        entry: SegmentEntry {
                            base_offset: idx * 10,
                            next_offset: (idx + 1) * 10,
                            object_key: key,
                            byte_offset: 0,
                            byte_len: 80,
                            max_timestamp_ms: 0,
                        },
                        producer_updates: vec![],
                    }],
                });
                assert!(matches!(resp, MetaResponse::CommitResult(Ok(()))));
                st.partitions
                    .get_mut(&MetaStateData::part_key("ret", 0))
                    .unwrap()
                    .segment_max_timestamps
                    .insert(idx * 10, ts);
            }

            // Enforce retention at now_ms = 6_500:
            //   - seg 0 (ts=1000 <= 5500) expires by retention.ms
            //   - seg 1 (ts=5000 <= 5500) expires by retention.ms
            //   - seg 2 (ts=9000, 80 bytes <= 100) stays live!
            let resp = st.apply(MetaCommand::EnforceRetention {
                now_ms: 6_500,
                delete_after_ms: 10_000,
            });
            assert!(matches!(resp, MetaResponse::StreamsetId(2)));
            let pm = &st.partitions[&MetaStateData::part_key("ret", 0)];
            assert_eq!(pm.log_start_offset, 20);
            assert_eq!(pm.segments.len(), 1);
            assert_eq!(pm.segments[0].base_offset, 20);
            assert!(st.pending_gc_objects.contains_key("streamsets/ret-0.bst"));
            assert!(st.pending_gc_objects.contains_key("streamsets/ret-1.bst"));
            assert!(!st.pending_gc_objects.contains_key("streamsets/ret-2.bst"));

            // Verify idle producer_states eviction cap (MAX_PRODUCER_STATES_PER_PARTITION = 4096).
            let mut updates = Vec::new();
            for pid in 1..=4110i64 {
                updates.push((
                    pid,
                    ProducerSeqState {
                        producer_epoch: 0,
                        last_sequence: 0,
                        last_base_offset: pid,
                    },
                ));
            }
            st.apply(MetaCommand::CommitStreamset {
                commit_id: Some("pid-cap".into()),
                commits: vec![RaftSegmentCommit {
                    topic: "ret".into(),
                    partition: 1,
                    expected_epoch: 0,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 1,
                        object_key: "streamsets/pid-cap.bst".into(),
                        byte_offset: 0,
                        byte_len: 10,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: updates,
                }],
            });
            let p1 = &st.partitions[&MetaStateData::part_key("ret", 1)];
            assert_eq!(p1.producer_states.len(), MAX_PRODUCER_STATES_PER_PARTITION);
            assert!(!p1.producer_states.contains_key(&1));
            assert!(p1.producer_states.contains_key(&4110));
        }
    }
}
