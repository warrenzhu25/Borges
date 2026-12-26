#![allow(clippy::result_large_err)]

//! Persistent `openraft v0.9` storage (`raft-log.redb` + `raft-sm.redb`),
//! `ClusterMeta` trait, and Raft-embedded `NetworkRaftMetaStore`.
//!
//! Splitting log storage and state-machine storage into two independent `redb`
//! files ensures snapshot installation never contends with `vote` /
//! `append_entries` write locks, and every `redb` write transaction runs on
//! `tokio::task::spawn_blocking` with `Durability::Immediate`.
//!
//! The TCP RPC transport and stateless broker client live in [`crate::raft_rpc`]
//! and [`crate::stateless_meta`] and are re-exported here for convenience.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::io::Cursor;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use openraft::storage::{
    LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, OptionalSend, Raft, Snapshot,
    SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote,
};
use redb::{Database, Durability, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::meta::{
    MetaError, MetaStore, PartitionMeta, PruneSegmentEntry, SegmentCommit, TopicConfig,
};
use crate::raft_meta::{
    BrokerInfo, MetaCommand, MetaResponse, MetaStateData, NodeId, RaftSegmentCommit, TypeConfig,
};
use crate::raft_rpc::{RaftRpcReq, RaftRpcResp, RpcConnPool};

pub use crate::raft_rpc::{
    MAX_RAFT_FRAME_BYTES, TcpRaftNetwork, TcpRaftNetworkFactory, raft_add_learner_rpc,
    raft_change_membership_rpc, raft_replace_controller_rpc, serve_raft_rpc, serve_raft_rpc_full,
    serve_raft_rpc_with_heartbeats,
};
pub use crate::stateless_meta::StatelessClusterMetaStore;

const LOG_META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_log_meta");
const LOG_ENTRIES_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_entries");
const SM_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_sm");
const SM_TOPICS_TABLE: TableDefinition<&str, i32> = TableDefinition::new("raft_sm_topics");
const SM_PARTITIONS_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("raft_sm_partitions");
const SM_OFFSETS_TABLE: TableDefinition<&str, i64> = TableDefinition::new("raft_sm_offsets");
const SM_BROKERS_TABLE: TableDefinition<i32, &[u8]> = TableDefinition::new("raft_sm_brokers");

const KEY_VOTE: &str = "vote";
const KEY_LAST_PURGED: &str = "last_purged";
const KEY_SM_STATE: &str = "sm_state";
const KEY_SM_HEADER: &str = "sm_header";
const KEY_SNAP_META: &str = "snap_meta";
const KEY_SNAP_DATA: &str = "snap_data";

#[derive(Debug, Serialize, Deserialize)]
struct SmHeader {
    #[serde(default)]
    schema_version: u32,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    next_streamset_id: u64,
    #[serde(default)]
    next_topic_id: u64,
    #[serde(default)]
    topic_ids: BTreeMap<String, u64>,
    #[serde(default)]
    topic_configs: BTreeMap<String, TopicConfig>,
    recent_commit_ids: std::collections::VecDeque<String>,
    #[serde(default)]
    pending_gc_objects: BTreeMap<String, u64>,
}

impl SmHeader {
    fn from_state(s: &MetaStateData) -> Self {
        Self {
            schema_version: s.schema_version,
            last_applied: s.last_applied,
            last_membership: s.last_membership.clone(),
            next_streamset_id: s.next_streamset_id,
            next_topic_id: s.next_topic_id,
            topic_ids: s.topic_ids.clone(),
            topic_configs: s.topic_configs.clone(),
            recent_commit_ids: s.recent_commit_ids.clone(),
            pending_gc_objects: s.pending_gc_objects.clone(),
        }
    }

    fn into_state(self) -> MetaStateData {
        MetaStateData {
            schema_version: self.schema_version,
            last_applied: self.last_applied,
            last_membership: self.last_membership,
            next_streamset_id: self.next_streamset_id,
            next_topic_id: self.next_topic_id,
            topic_ids: self.topic_ids,
            topic_configs: self.topic_configs,
            recent_commit_ids: self.recent_commit_ids,
            pending_gc_objects: self.pending_gc_objects,
            ..Default::default()
        }
    }
}

struct SmDelta {
    header_bytes: Vec<u8>,
    topics: Vec<(String, i32)>,
    deleted_topics: Vec<String>,
    partitions: Vec<(String, Vec<u8>)>,
    deleted_partitions: Vec<String>,
    offsets: Vec<(String, i64)>,
    deleted_offsets: Vec<String>,
    brokers: Vec<(i32, Vec<u8>)>,
}

fn io_err(
    subject: ErrorSubject<NodeId>,
    verb: ErrorVerb,
    msg: impl ToString,
) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::new(subject, verb, openraft::AnyError::error(msg.to_string())),
    }
}

/// Persistent `openraft` v0.9 `RaftLogStorage` backed by `raft-log.redb`
/// with `Durability::Immediate` (fsync before acknowledging votes or log appends).
#[derive(Clone)]
pub struct RedbRaftLogStore {
    db: Arc<Database>,
}

impl RedbRaftLogStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(p)
            .with_context(|| format!("opening raft log redb at {}", p.display()))?;
        let mut txn = db.begin_write()?;
        txn.set_durability(Durability::Immediate);
        {
            let _ = txn.open_table(LOG_META_TABLE)?;
            let _ = txn.open_table(LOG_ENTRIES_TABLE)?;
        }
        txn.commit()?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Returns `true` if neither vote nor log entries exist (fresh uninitialized node).
    pub fn is_fresh(&self) -> Result<bool> {
        let rtxn = self.db.begin_read()?;
        let meta = rtxn.open_table(LOG_META_TABLE)?;
        if meta.get(KEY_VOTE)?.is_some() || meta.get(KEY_LAST_PURGED)?.is_some() {
            return Ok(false);
        }
        let logs = rtxn.open_table(LOG_ENTRIES_TABLE)?;
        Ok(logs.iter()?.next().is_none())
    }
}

impl RaftLogReader<TypeConfig> for RedbRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<Entry<TypeConfig>>, StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        let start = match range.start_bound() {
            Bound::Included(&s) => Bound::Included(s),
            Bound::Excluded(&s) => Bound::Excluded(s),
            Bound::Unbounded => Bound::Unbounded,
        };
        let end = match range.end_bound() {
            Bound::Included(&e) => Bound::Included(e),
            Bound::Excluded(&e) => Bound::Excluded(e),
            Bound::Unbounded => Bound::Unbounded,
        };
        tokio::task::spawn_blocking(move || {
            let rtxn = db
                .begin_read()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
            let tbl = rtxn
                .open_table(LOG_ENTRIES_TABLE)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
            let mut out = Vec::new();
            let iter = tbl
                .range((start, end))
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
            for item in iter {
                let (_, v) = item.map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                let entry: Entry<TypeConfig> = serde_json::from_slice(v.value())
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                out.push(entry);
            }
            Ok(out)
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?
    }
}

impl RaftLogStorage<TypeConfig> for RedbRaftLogStore {
    type LogReader = Self;

    async fn get_log_state(
        &mut self,
    ) -> std::result::Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let rtxn = db
                .begin_read()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
            let meta = rtxn
                .open_table(LOG_META_TABLE)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
            let last_purged_log_id: Option<LogId<NodeId>> = match meta
                .get(KEY_LAST_PURGED)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?
            {
                Some(v) => Some(
                    serde_json::from_slice(v.value())
                        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?,
                ),
                None => None,
            };
            let logs = rtxn
                .open_table(LOG_ENTRIES_TABLE)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
            let last_entry_id = match logs
                .last()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?
            {
                Some((_, v)) => {
                    let entry: Entry<TypeConfig> = serde_json::from_slice(v.value())
                        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                    Some(entry.log_id)
                }
                None => None,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id: last_entry_id.or(last_purged_log_id),
            })
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(
        &mut self,
        vote: &Vote<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        let bytes = serde_json::to_vec(vote)
            .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
        tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut tbl = txn
                    .open_table(LOG_META_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
                tbl.insert(KEY_VOTE, bytes.as_slice())
                    .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
            Ok(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?
    }

    async fn read_vote(
        &mut self,
    ) -> std::result::Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let rtxn = db
                .begin_read()
                .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
            let tbl = rtxn
                .open_table(LOG_META_TABLE)
                .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
            match tbl
                .get(KEY_VOTE)
                .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?
            {
                Some(v) => {
                    let vote: Vote<NodeId> = serde_json::from_slice(v.value())
                        .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
                    Ok(Some(vote))
                }
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?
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
        let encoded: Vec<(u64, Vec<u8>)> = entries
            .into_iter()
            .map(|e| {
                let idx = e.log_id.index;
                let bytes = serde_json::to_vec(&e)
                    .map_err(|err| io_err(ErrorSubject::Logs, ErrorVerb::Write, err))?;
                Ok((idx, bytes))
            })
            .collect::<std::result::Result<Vec<_>, StorageError<NodeId>>>()?;
        let db = Arc::clone(&self.db);
        let res = tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut tbl = txn
                    .open_table(LOG_ENTRIES_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                for (idx, bytes) in &encoded {
                    tbl.insert(*idx, bytes.as_slice())
                        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                }
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            Ok::<(), StorageError<NodeId>>(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
        match res {
            Ok(()) => {
                // Fire callback strictly AFTER Durable redb fsync commit completes.
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                let io_e = std::io::Error::other(e.to_string());
                callback.log_io_completed(Err(io_e));
                Err(e)
            }
        }
    }

    async fn truncate(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        let from_idx = log_id.index;
        tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut tbl = txn
                    .open_table(LOG_ENTRIES_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                let keys: Vec<u64> = tbl
                    .range(from_idx..)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?
                    .map(|r| r.map(|(k, _)| k.value()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                for k in keys {
                    tbl.remove(k)
                        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                }
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            Ok(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?
    }

    async fn purge(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        let bytes = serde_json::to_vec(&log_id)
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
        let upto = log_id.index;
        tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                // Persist `last_purged_log_id` and delete purged entries in ONE atomic txn.
                let mut meta = txn
                    .open_table(LOG_META_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                meta.insert(KEY_LAST_PURGED, bytes.as_slice())
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;

                let mut tbl = txn
                    .open_table(LOG_ENTRIES_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                let keys: Vec<u64> = tbl
                    .range(..=upto)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?
                    .map(|r| r.map(|(k, _)| k.value()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                for k in keys {
                    tbl.remove(k)
                        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                }
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            Ok(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?
    }
}

/// Persistent `openraft` v0.9 `RaftStateMachine` backed by `raft-sm.redb`
/// + atomic `fsync + rename` snapshot file.
#[derive(Clone)]
pub struct RedbRaftStateMachine {
    db: Arc<Database>,
    snapshot_path: PathBuf,
    state: Arc<RwLock<MetaStateData>>,
    snapshot_idx: Arc<RwLock<u64>>,
}

impl RedbRaftStateMachine {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let db_path = dir.join("raft-sm.redb");
        let snapshot_path = dir.join("raft-snapshot.json");
        let db = Database::create(&db_path)
            .with_context(|| format!("opening raft state machine redb at {}", db_path.display()))?;
        let mut txn = db.begin_write()?;
        txn.set_durability(Durability::Immediate);
        {
            let _ = txn.open_table(SM_TABLE)?;
            let _ = txn.open_table(SM_TOPICS_TABLE)?;
            let _ = txn.open_table(SM_PARTITIONS_TABLE)?;
            let _ = txn.open_table(SM_OFFSETS_TABLE)?;
            let _ = txn.open_table(SM_BROKERS_TABLE)?;
        }
        txn.commit()?;

        // Load persisted state on startup from normalized O(1) tables (falling back to
        // legacy monolithic `sm_state` if upgrading from an older database).
        let state = {
            let rtxn = db.begin_read()?;
            let tbl = rtxn.open_table(SM_TABLE)?;
            if let Some(v) = tbl.get(KEY_SM_HEADER)? {
                let hdr: SmHeader = serde_json::from_slice(v.value())?;
                if hdr.schema_version > crate::raft_meta::META_SCHEMA_VERSION {
                    anyhow::bail!(
                        "unsupported raft state machine schema_version {} (max supported: {})",
                        hdr.schema_version,
                        crate::raft_meta::META_SCHEMA_VERSION
                    );
                }
                let mut data = hdr.into_state();
                for entry in rtxn.open_table(SM_TOPICS_TABLE)?.iter()? {
                    let (k, v) = entry?;
                    data.topics.insert(k.value().to_string(), v.value());
                }
                for entry in rtxn.open_table(SM_PARTITIONS_TABLE)?.iter()? {
                    let (k, v) = entry?;
                    let pm: PartitionMeta = serde_json::from_slice(v.value())?;
                    data.partitions.insert(k.value().to_string(), pm);
                }
                for entry in rtxn.open_table(SM_OFFSETS_TABLE)?.iter()? {
                    let (k, v) = entry?;
                    data.consumer_offsets
                        .insert(k.value().to_string(), v.value());
                }
                for entry in rtxn.open_table(SM_BROKERS_TABLE)?.iter()? {
                    let (k, v) = entry?;
                    let bi: BrokerInfo = serde_json::from_slice(v.value())?;
                    data.brokers.insert(k.value(), bi);
                }
                data
            } else if let Some(v) = tbl.get(KEY_SM_STATE)? {
                let legacy = serde_json::from_slice::<MetaStateData>(v.value())?;
                drop(tbl);
                drop(rtxn);
                // Atomically migrate legacy monolithic `KEY_SM_STATE` into normalized
                // per-entity tables + `KEY_SM_HEADER` so subsequent delta writes never drop
                // untouched legacy topics/partitions/offsets/brokers on restart.
                let header_bytes = serde_json::to_vec(&SmHeader::from_state(&legacy))?;
                let mut wtxn = db.begin_write()?;
                wtxn.set_durability(Durability::Immediate);
                {
                    let mut sm = wtxn.open_table(SM_TABLE)?;
                    sm.insert(KEY_SM_HEADER, header_bytes.as_slice())?;
                    sm.remove(KEY_SM_STATE)?;
                    let mut t_tbl = wtxn.open_table(SM_TOPICS_TABLE)?;
                    for (k, v) in &legacy.topics {
                        t_tbl.insert(k.as_str(), *v)?;
                    }
                    let mut p_tbl = wtxn.open_table(SM_PARTITIONS_TABLE)?;
                    for (k, v) in &legacy.partitions {
                        let b = serde_json::to_vec(v)?;
                        p_tbl.insert(k.as_str(), b.as_slice())?;
                    }
                    let mut o_tbl = wtxn.open_table(SM_OFFSETS_TABLE)?;
                    for (k, v) in &legacy.consumer_offsets {
                        o_tbl.insert(k.as_str(), *v)?;
                    }
                    let mut b_tbl = wtxn.open_table(SM_BROKERS_TABLE)?;
                    for (k, v) in &legacy.brokers {
                        let b = serde_json::to_vec(v)?;
                        b_tbl.insert(*k, b.as_slice())?;
                    }
                }
                wtxn.commit()?;
                legacy
            } else {
                MetaStateData::default()
            }
        };

        Ok(Self {
            db: Arc::new(db),
            snapshot_path,
            state: Arc::new(RwLock::new(state)),
            snapshot_idx: Arc::new(RwLock::new(0)),
        })
    }

    pub fn get_partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta {
        let g = self.state.read().unwrap();
        g.partitions
            .get(&MetaStateData::part_key(topic, partition))
            .cloned()
            .unwrap_or_default()
    }

    pub fn list_topics(&self) -> Vec<(String, i32)> {
        let g = self.state.read().unwrap();
        g.topics.iter().map(|(k, v)| (k.clone(), *v)).collect()
    }

    pub fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Option<i64> {
        let g = self.state.read().unwrap();
        g.consumer_offsets
            .get(&MetaStateData::offset_key(group_id, topic, partition))
            .copied()
    }

    pub fn list_consumer_offsets(&self, group_id: &str) -> Vec<(String, i32, i64)> {
        let g = self.state.read().unwrap();
        g.consumer_offsets
            .iter()
            .filter_map(|(k, &off)| {
                let (gid, topic, pid) = MetaStateData::parse_offset_key(k)?;
                (gid == group_id).then_some((topic.to_string(), pid, off))
            })
            .collect()
    }

    pub fn list_alive_brokers(&self) -> Vec<BrokerInfo> {
        let g = self.state.read().unwrap();
        g.brokers.values().filter(|b| b.alive).cloned().collect()
    }

    pub fn list_all_brokers(&self) -> Vec<BrokerInfo> {
        let g = self.state.read().unwrap();
        g.brokers.values().cloned().collect()
    }

    pub fn list_gc_eligible_objects(&self, now_ms: u64) -> Vec<String> {
        let g = self.state.read().unwrap();
        g.pending_gc_objects
            .iter()
            .filter(|(_, delete_after)| **delete_after <= now_ms)
            .map(|(k, _)| k.clone())
            .collect()
    }

    pub fn is_object_referenced(&self, object_key: &str) -> bool {
        let g = self.state.read().unwrap();
        g.partitions
            .values()
            .any(|pm| pm.segments.iter().any(|s| s.object_key == object_key))
    }

    pub fn is_object_pending_gc(&self, object_key: &str) -> bool {
        self.state
            .read()
            .unwrap()
            .pending_gc_objects
            .contains_key(object_key)
    }

    pub fn get_topic_config(&self, topic: &str) -> TopicConfig {
        self.state
            .read()
            .unwrap()
            .topic_configs
            .get(topic)
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn snapshot_data(&self) -> MetaStateData {
        self.state.read().unwrap().clone()
    }

    /// Exports the full replicated `MetaStateData` snapshot (stamped with `META_SCHEMA_VERSION`)
    /// to object storage (S3) for disaster recovery against 2-of-3 controller PVC loss.
    pub async fn backup_to_object_store(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        key: &str,
    ) -> Result<usize> {
        let mut data = self.snapshot_data();
        data.schema_version = crate::raft_meta::META_SCHEMA_VERSION;
        let bytes = serde_json::to_vec(&data)?;
        let len = bytes.len();
        store
            .put(
                &object_store::path::Path::from(key),
                object_store::PutPayload::from(bytes),
            )
            .await?;
        Ok(len)
    }

    /// Restores a fresh `RedbRaftStateMachine` at `db_path` directly from an S3 backup snapshot.
    pub async fn restore_from_object_store(
        store: &Arc<dyn object_store::ObjectStore>,
        key: &str,
        db_path: impl AsRef<Path>,
    ) -> Result<Self> {
        let raw = store
            .get(&object_store::path::Path::from(key))
            .await?
            .bytes()
            .await?;
        let data: MetaStateData = serde_json::from_slice(&raw)?;
        if data.schema_version > crate::raft_meta::META_SCHEMA_VERSION {
            anyhow::bail!(
                "unsupported backup schema_version {} (max supported: {})",
                data.schema_version,
                crate::raft_meta::META_SCHEMA_VERSION
            );
        }
        let sm = Self::open(db_path)?;
        let _ = std::fs::remove_file(&sm.snapshot_path);
        Self::persist_full_snapshot_state(Arc::clone(&sm.db), data.clone(), Vec::new(), Vec::new())
            .await
            .map_err(|e| anyhow::anyhow!("persisting restored snapshot: {e}"))?;
        *sm.state.write().unwrap() = data;
        Ok(sm)
    }

    async fn persist_delta(
        db: Arc<Database>,
        delta: SmDelta,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut meta = txn
                    .open_table(SM_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                meta.insert(KEY_SM_HEADER, delta.header_bytes.as_slice())
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;

                if !delta.topics.is_empty() || !delta.deleted_topics.is_empty() {
                    let mut tbl = txn
                        .open_table(SM_TOPICS_TABLE)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    for k in delta.deleted_topics {
                        tbl.remove(k.as_str())
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                    for (k, v) in delta.topics {
                        tbl.insert(k.as_str(), v)
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                }
                if !delta.partitions.is_empty() || !delta.deleted_partitions.is_empty() {
                    let mut tbl = txn
                        .open_table(SM_PARTITIONS_TABLE)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    for k in delta.deleted_partitions {
                        tbl.remove(k.as_str())
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                    for (k, v) in delta.partitions {
                        tbl.insert(k.as_str(), v.as_slice())
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                }
                if !delta.offsets.is_empty() || !delta.deleted_offsets.is_empty() {
                    let mut tbl = txn
                        .open_table(SM_OFFSETS_TABLE)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    for k in delta.deleted_offsets {
                        tbl.remove(k.as_str())
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                    for (k, v) in delta.offsets {
                        tbl.insert(k.as_str(), v)
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                }
                if !delta.brokers.is_empty() {
                    let mut tbl = txn
                        .open_table(SM_BROKERS_TABLE)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    for (k, v) in delta.brokers {
                        tbl.insert(k, v.as_slice())
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                    }
                }
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
            Ok(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?
    }

    async fn persist_full_snapshot_state(
        db: Arc<Database>,
        data: MetaStateData,
        snap_meta_bytes: Vec<u8>,
        snap_data_bytes: Vec<u8>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        let header_bytes = serde_json::to_vec(&SmHeader::from_state(&data))
            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        let partitions: Vec<(String, Vec<u8>)> = data
            .partitions
            .into_iter()
            .map(|(k, v)| {
                serde_json::to_vec(&v)
                    .map(|b| (k, b))
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))
            })
            .collect::<std::result::Result<_, _>>()?;
        let brokers: Vec<(i32, Vec<u8>)> = data
            .brokers
            .into_iter()
            .map(|(k, v)| {
                serde_json::to_vec(&v)
                    .map(|b| (k, b))
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))
            })
            .collect::<std::result::Result<_, _>>()?;
        let topics: Vec<(String, i32)> = data.topics.into_iter().collect();
        let offsets: Vec<(String, i64)> = data.consumer_offsets.into_iter().collect();

        tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut meta = txn
                    .open_table(SM_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                meta.insert(KEY_SM_HEADER, header_bytes.as_slice())
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                if snap_meta_bytes.is_empty() {
                    meta.remove(KEY_SNAP_META)
                        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                    meta.remove(KEY_SNAP_DATA)
                        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                } else {
                    meta.insert(KEY_SNAP_META, snap_meta_bytes.as_slice())
                        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                    meta.insert(KEY_SNAP_DATA, snap_data_bytes.as_slice())
                        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                }

                let mut t_tbl = txn
                    .open_table(SM_TOPICS_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                let old_t: Vec<String> = t_tbl
                    .iter()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?
                    .map(|r| r.map(|(k, _)| k.value().to_string()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
                for k in old_t {
                    t_tbl
                        .remove(k.as_str())
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }
                for (k, v) in topics {
                    t_tbl
                        .insert(k.as_str(), v)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }

                let mut p_tbl = txn
                    .open_table(SM_PARTITIONS_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                let old_p: Vec<String> = p_tbl
                    .iter()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?
                    .map(|r| r.map(|(k, _)| k.value().to_string()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
                for k in old_p {
                    p_tbl
                        .remove(k.as_str())
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }
                for (k, v) in partitions {
                    p_tbl
                        .insert(k.as_str(), v.as_slice())
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }

                let mut o_tbl = txn
                    .open_table(SM_OFFSETS_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                let old_o: Vec<String> = o_tbl
                    .iter()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?
                    .map(|r| r.map(|(k, _)| k.value().to_string()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
                for k in old_o {
                    o_tbl
                        .remove(k.as_str())
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }
                for (k, v) in offsets {
                    o_tbl
                        .insert(k.as_str(), v)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }

                let mut b_tbl = txn
                    .open_table(SM_BROKERS_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                let old_b: Vec<i32> = b_tbl
                    .iter()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?
                    .map(|r| r.map(|(k, _)| k.value()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
                for k in old_b {
                    b_tbl
                        .remove(k)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }
                for (k, v) in brokers {
                    b_tbl
                        .insert(k, v.as_slice())
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                }
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
            Ok(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?
    }
}

impl RaftSnapshotBuilder<TypeConfig> for RedbRaftStateMachine {
    async fn build_snapshot(
        &mut self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let data = self.state.read().unwrap().clone();
        let bytes = serde_json::to_vec(&data)
            .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
        let snap_id = {
            let mut idx = self.snapshot_idx.write().unwrap();
            *idx += 1;
            format!("snap-{}-{}", data.last_applied.map_or(0, |l| l.index), *idx)
        };
        let meta = SnapshotMeta {
            last_log_id: data.last_applied,
            last_membership: data.last_membership.clone(),
            snapshot_id: snap_id,
        };

        // Persist BOTH `KEY_SNAP_META` and `KEY_SNAP_DATA` inside ONE atomic
        // `Durability::Immediate` redb transaction (guarded monotonically against
        // racing with a newer `install_snapshot`), eliminating file-rename/redb split-brain.
        let blob = bytes.clone();
        let meta_bytes = serde_json::to_vec(&meta)
            .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
        let new_last_log_id = meta.last_log_id;
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut tbl = txn
                    .open_table(SM_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                let should_write = match tbl
                    .get(KEY_SNAP_META)
                    .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?
                {
                    Some(existing) => {
                        serde_json::from_slice::<SnapshotMeta<NodeId, BasicNode>>(existing.value())
                            .ok()
                            .is_none_or(|cur| new_last_log_id >= cur.last_log_id)
                    }
                    None => true,
                };
                if should_write {
                    tbl.insert(KEY_SNAP_META, meta_bytes.as_slice())
                        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                    tbl.insert(KEY_SNAP_DATA, blob.as_slice())
                        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                }
            }
            txn.commit()
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            Ok::<(), StorageError<NodeId>>(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))??;

        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(bytes)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for RedbRaftStateMachine {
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
        let (resps, delta) = {
            let mut g = self.state.write().unwrap();
            let mut resps = Vec::new();
            let mut dirty_topics = std::collections::HashSet::<String>::new();
            let mut deleted_topics = std::collections::HashSet::<String>::new();
            let mut dirty_partitions = std::collections::HashSet::<String>::new();
            let mut deleted_partitions = std::collections::HashSet::<String>::new();
            let mut dirty_offsets = std::collections::HashSet::<String>::new();
            let mut deleted_offsets = std::collections::HashSet::<String>::new();
            let mut dirty_brokers = std::collections::HashSet::<i32>::new();
            let mut all_partitions_dirty = false;

            for entry in entries {
                g.last_applied = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => resps.push(MetaResponse::Unit),
                    EntryPayload::Normal(cmd) => {
                        // Snapshot pre-delete keys only when DeleteTopic is about to run,
                        // and record dirty/deleted sets based on the ACTUAL `g.apply()` outcome
                        // so rejected commands (e.g. CreateTopic(0) after DeleteTopic) never
                        // resurrect deleted keys in redb!
                        let pre_delete = if let MetaCommand::DeleteTopic { ref topic, .. } = cmd {
                            let prefix = format!("{topic}:");
                            let parts: Vec<String> = g
                                .partitions
                                .keys()
                                .filter(|k| k.starts_with(&prefix))
                                .cloned()
                                .collect();
                            let offs: Vec<String> = g
                                .consumer_offsets
                                .keys()
                                .filter(|k| {
                                    MetaStateData::parse_offset_key(k)
                                        .is_some_and(|(_, t, _)| t == topic)
                                })
                                .cloned()
                                .collect();
                            Some((topic.clone(), parts, offs))
                        } else {
                            None
                        };
                        let cmd_tag = match &cmd {
                            MetaCommand::RegisterBroker(info) => {
                                Some((0u8, info.broker_id, String::new(), 0i32, Vec::new()))
                            }
                            MetaCommand::MarkBrokerDead { broker_id, .. }
                            | MetaCommand::DrainBroker { broker_id, .. } => {
                                Some((1, *broker_id, String::new(), 0, Vec::new()))
                            }
                            MetaCommand::RebalancePartitions => {
                                Some((2, 0, String::new(), 0, Vec::new()))
                            }
                            MetaCommand::CreateTopic {
                                topic,
                                num_partitions,
                            } => Some((3, 0, topic.clone(), *num_partitions, Vec::new())),
                            MetaCommand::ExpandTopicPartitions { topic, new_count } => {
                                Some((4, 0, topic.clone(), *new_count, Vec::new()))
                            }
                            MetaCommand::DeleteTopic { .. } => {
                                Some((5, 0, String::new(), 0, Vec::new()))
                            }
                            MetaCommand::AcquirePartitionLease { topic, partition } => Some((
                                6,
                                0,
                                MetaStateData::part_key(topic, *partition),
                                0,
                                Vec::new(),
                            )),
                            MetaCommand::CommitStreamset { commits, .. } => Some((
                                7,
                                0,
                                String::new(),
                                0,
                                commits
                                    .iter()
                                    .map(|c| MetaStateData::part_key(&c.topic, c.partition))
                                    .collect(),
                            )),
                            MetaCommand::CommitConsumerOffset {
                                group_id,
                                topic,
                                partition,
                                ..
                            } => Some((
                                8,
                                0,
                                MetaStateData::offset_key(group_id, topic, *partition),
                                0,
                                Vec::new(),
                            )),
                            MetaCommand::PruneSegments { entries, .. } => Some((
                                9,
                                0,
                                String::new(),
                                0,
                                entries
                                    .iter()
                                    .map(|e| MetaStateData::part_key(&e.topic, e.partition))
                                    .collect(),
                            )),
                            MetaCommand::EnforceRetention { .. } => {
                                Some((10, 0, String::new(), 0, Vec::new()))
                            }
                            MetaCommand::NextStreamsetId
                            | MetaCommand::CompleteGcObjects { .. }
                            | MetaCommand::AlterTopicConfig { .. } => None,
                        };
                        let resp = g.apply(cmd);
                        if let Some((tag, bid, key, count, keys)) = cmd_tag {
                            match tag {
                                0 | 1 => {
                                    dirty_brokers.insert(bid);
                                    all_partitions_dirty = true;
                                }
                                2 | 10 => {
                                    all_partitions_dirty = true;
                                }
                                3 | 4 if matches!(resp, MetaResponse::Bool(true)) => {
                                    deleted_topics.remove(&key);
                                    dirty_topics.insert(key.clone());
                                    for pid in 0..count.max(1) {
                                        let pk = MetaStateData::part_key(&key, pid);
                                        deleted_partitions.remove(&pk);
                                        dirty_partitions.insert(pk);
                                    }
                                }
                                5 if matches!(resp, MetaResponse::Bool(true)) => {
                                    if let Some((topic, parts, offs)) = pre_delete {
                                        dirty_topics.remove(&topic);
                                        deleted_topics.insert(topic);
                                        for pk in parts {
                                            dirty_partitions.remove(&pk);
                                            deleted_partitions.insert(pk);
                                        }
                                        for ok in offs {
                                            dirty_offsets.remove(&ok);
                                            deleted_offsets.insert(ok);
                                        }
                                    }
                                }
                                6 if g.partitions.contains_key(&key) => {
                                    deleted_partitions.remove(&key);
                                    dirty_partitions.insert(key);
                                }
                                7 if matches!(resp, MetaResponse::CommitResult(Ok(()))) => {
                                    for pk in keys {
                                        if g.partitions.contains_key(&pk) {
                                            deleted_partitions.remove(&pk);
                                            dirty_partitions.insert(pk);
                                        }
                                    }
                                }
                                8 if g.consumer_offsets.contains_key(&key) => {
                                    deleted_offsets.remove(&key);
                                    dirty_offsets.insert(key);
                                }
                                9 => {
                                    for pk in keys {
                                        dirty_partitions.insert(pk);
                                    }
                                }
                                _ => {}
                            }
                        }
                        resps.push(resp);
                    }
                    EntryPayload::Membership(mem) => {
                        g.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                        resps.push(MetaResponse::Unit);
                    }
                }
            }

            let header_bytes = serde_json::to_vec(&SmHeader::from_state(&g))
                .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;

            let topics: Vec<(String, i32)> = dirty_topics
                .into_iter()
                .filter_map(|k| g.topics.get(&k).map(|&v| (k, v)))
                .collect();
            let partitions: Vec<(String, Vec<u8>)> = if all_partitions_dirty {
                g.partitions
                    .iter()
                    .map(|(k, v)| {
                        serde_json::to_vec(v)
                            .map(|b| (k.clone(), b))
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))
                    })
                    .collect::<std::result::Result<_, _>>()?
            } else {
                dirty_partitions
                    .into_iter()
                    .filter_map(|k| g.partitions.get(&k).map(|v| (k, v)))
                    .map(|(k, v)| {
                        serde_json::to_vec(v)
                            .map(|b| (k, b))
                            .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))
                    })
                    .collect::<std::result::Result<_, _>>()?
            };
            let offsets: Vec<(String, i64)> = dirty_offsets
                .into_iter()
                .filter_map(|k| g.consumer_offsets.get(&k).map(|&v| (k, v)))
                .collect();
            let brokers: Vec<(i32, Vec<u8>)> = dirty_brokers
                .into_iter()
                .filter_map(|k| g.brokers.get(&k).map(|v| (k, v)))
                .map(|(k, v)| {
                    serde_json::to_vec(v)
                        .map(|b| (k, b))
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))
                })
                .collect::<std::result::Result<_, _>>()?;

            (
                resps,
                SmDelta {
                    header_bytes,
                    topics,
                    deleted_topics: deleted_topics.into_iter().collect(),
                    partitions,
                    deleted_partitions: deleted_partitions.into_iter().collect(),
                    offsets,
                    deleted_offsets: deleted_offsets.into_iter().collect(),
                    brokers,
                },
            )
        };
        Self::persist_delta(Arc::clone(&self.db), delta).await?;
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
        let raw_blob = snapshot.into_inner();
        let mut data: MetaStateData = serde_json::from_slice(&raw_blob)
            .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?;
        if data.schema_version > crate::raft_meta::META_SCHEMA_VERSION {
            return Err(io_err(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Read,
                anyhow::anyhow!(
                    "incompatible snapshot schema_version={} > supported={}",
                    data.schema_version,
                    crate::raft_meta::META_SCHEMA_VERSION
                ),
            ));
        }
        data.last_applied = meta.last_log_id;
        data.last_membership = meta.last_membership.clone();
        let snap_meta_bytes = serde_json::to_vec(meta)
            .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;

        // Atomically commit full state tables + KEY_SNAP_META + KEY_SNAP_DATA in ONE redb txn.
        Self::persist_full_snapshot_state(
            Arc::clone(&self.db),
            data.clone(),
            snap_meta_bytes,
            raw_blob,
        )
        .await?;
        *self.state.write().unwrap() = data;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> std::result::Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let db = Arc::clone(&self.db);
        let snap_path = self.snapshot_path.clone();
        tokio::task::spawn_blocking(move || {
            let rtxn = db
                .begin_read()
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?;
            let tbl = rtxn
                .open_table(SM_TABLE)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?;
            let Some(meta_val) = tbl
                .get(KEY_SNAP_META)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?
            else {
                return Ok(None);
            };
            let meta: SnapshotMeta<NodeId, BasicNode> = serde_json::from_slice(meta_val.value())
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?;
            let blob = if let Some(data_val) = tbl
                .get(KEY_SNAP_DATA)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?
            {
                data_val.value().to_vec()
            } else if snap_path.exists() {
                // Backward-compatible fallback for pre-atomic external snapshot files.
                std::fs::read(&snap_path)
                    .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?
            } else {
                return Ok(None);
            };
            Ok(Some(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(blob)),
            }))
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?
    }
}

/// Ephemeral soft-state heartbeat table maintained in-memory on the Raft leader
/// using monotonic `Instant` (never written into the Raft log).
#[derive(Default, Clone)]
pub struct HeartbeatTracker {
    /// broker_id -> (incarnation_id, last_seen_monotonic)
    inner: Arc<RwLock<HashMap<i32, (u64, Instant)>>>,
}

impl HeartbeatTracker {
    pub fn record(&self, broker_id: i32, incarnation_id: u64) {
        self.inner
            .write()
            .unwrap()
            .insert(broker_id, (incarnation_id, Instant::now()));
    }

    /// Resets deadlines for all currently alive brokers (called on Raft leadership takeover
    /// so a newly elected leader waits a full `lease_ttl` before declaring any broker DEAD).
    pub fn reset_all_alive(&self, alive: &[BrokerInfo]) {
        let now = Instant::now();
        let mut g = self.inner.write().unwrap();
        for b in alive {
            g.insert(b.broker_id, (b.incarnation_id, now));
        }
    }

    pub fn expired_brokers(&self, alive: &[BrokerInfo], lease_ttl: Duration) -> Vec<(i32, u64)> {
        let now = Instant::now();
        let mut g = self.inner.write().unwrap();
        let mut expired = Vec::new();
        for b in alive {
            match g.get(&b.broker_id) {
                Some(&(inc, last)) if inc == b.incarnation_id => {
                    if now.saturating_duration_since(last) > lease_ttl {
                        expired.push((b.broker_id, b.incarnation_id));
                    }
                }
                _ => {
                    // Newly registered or freshly reincarnated broker: start a full grace
                    // window before it becomes eligible for reaping.
                    g.insert(b.broker_id, (b.incarnation_id, now));
                }
            }
        }
        expired
    }
}

/// Common cluster metadata & lease interface shared by both Raft-embedded Controller
/// brokers (`NetworkRaftMetaStore`) and pure stateless Data Brokers (`StatelessClusterMetaStore`).
pub trait ClusterMeta: MetaStore + Send + Sync {
    fn broker_id(&self) -> i32;
    fn is_local_lease_valid(&self) -> bool;
    fn is_raft_leader(&self) -> bool;
    fn list_alive_brokers(&self) -> Vec<BrokerInfo>;
    fn partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta;
}

/// Networked, persistent `openraft`-backed `MetaStore` with automatic 1-hop leader
/// forwarding, soft-state monotonic lease heartbeats, and local self-fencing.
#[derive(Clone)]
pub struct NetworkRaftMetaStore {
    broker_id: i32,
    incarnation_id: u64,
    raft: Raft<TypeConfig>,
    sm: RedbRaftStateMachine,
    peers: Arc<BTreeMap<NodeId, String>>,
    auth_token: String,
    heartbeats: HeartbeatTracker,
    /// Monotonic local lease expiry anchored at heartbeat send time (`t_send + local_ttl`).
    local_lease_until: Arc<RwLock<Instant>>,
    local_lease_ttl: Duration,
    leader_lease_ttl: Duration,
    pool: RpcConnPool,
}

impl NetworkRaftMetaStore {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        broker_id: i32,
        incarnation_id: u64,
        raft: Raft<TypeConfig>,
        sm: RedbRaftStateMachine,
        peers: BTreeMap<NodeId, String>,
        auth_token: String,
        heartbeats: HeartbeatTracker,
        local_lease_ttl: Duration,
        leader_lease_ttl: Duration,
    ) -> Self {
        Self {
            broker_id,
            incarnation_id,
            raft,
            sm,
            peers: Arc::new(peers),
            auth_token,
            heartbeats,
            // Start with an initial grace window once registered.
            local_lease_until: Arc::new(RwLock::new(Instant::now() + local_lease_ttl)),
            local_lease_ttl,
            leader_lease_ttl,
            pool: RpcConnPool::default(),
        }
    }

    /// Configures mutual TLS (`mTLS`) for 1-hop controller-to-leader RPCs.
    pub fn with_mtls(mut self, mtls: Option<crate::raft_rpc::RaftMtlsConfig>) -> Self {
        self.pool = RpcConnPool::with_mtls(mtls);
        self
    }

    pub fn broker_id(&self) -> i32 {
        self.broker_id
    }

    pub fn incarnation_id(&self) -> u64 {
        self.incarnation_id
    }

    pub fn is_local_lease_valid(&self) -> bool {
        Instant::now() < *self.local_lease_until.read().unwrap()
    }

    pub fn list_alive_brokers(&self) -> Vec<BrokerInfo> {
        self.sm.list_alive_brokers()
    }

    pub fn partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta {
        self.sm.get_partition_meta(topic, partition)
    }

    fn resolve_peer_addr(&self, node_id: NodeId) -> Option<String> {
        let metrics = self.raft.metrics();
        if let Some(node) = metrics
            .borrow()
            .membership_config
            .membership()
            .get_node(&node_id)
        {
            return Some(node.addr.clone());
        }
        self.peers.get(&node_id).cloned()
    }

    async fn forward_write(&self, leader_id: NodeId, cmd: MetaCommand) -> Result<MetaResponse> {
        let addr = self
            .resolve_peer_addr(leader_id)
            .ok_or_else(|| anyhow::anyhow!("unknown raft leader node {leader_id}"))?;
        let req = RaftRpcReq::ClientWrite {
            token: self.auth_token.clone(),
            cmd,
        };
        let resp: RaftRpcResp = self.pool.call(&addr, &req, Duration::from_secs(5)).await?;
        match resp {
            RaftRpcResp::ClientWrite(Ok(r)) => Ok(r),
            RaftRpcResp::ClientWrite(Err(e)) => anyhow::bail!("forwarded raft write failed: {e}"),
            _ => anyhow::bail!("unauthorized or unexpected forwarded raft response"),
        }
    }

    /// Submits a `MetaCommand` through Raft, transparently forwarding up to 1 hop
    /// to the current Raft leader if this node is a follower.
    pub async fn write_async(&self, cmd: MetaCommand) -> Result<MetaResponse> {
        for attempt in 0..3 {
            let leader = self.raft.metrics().borrow().current_leader;
            let my_id = self.broker_id as NodeId;
            if leader == Some(my_id) {
                match self.raft.client_write(cmd.clone()).await {
                    Ok(resp) => return Ok(resp.data),
                    Err(e) if attempt < 2 => {
                        debug!(attempt, error = %e, "local raft write failed, retrying");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(e) => return Err(anyhow::anyhow!("raft write error: {e}")),
                }
            } else if let Some(lid) = leader {
                match self.forward_write(lid, cmd.clone()).await {
                    Ok(resp) => return Ok(resp),
                    Err(e) if attempt < 2 => {
                        debug!(attempt, error = %e, "forwarded raft write failed, retrying");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        anyhow::bail!("no Raft leader available")
    }

    fn write_blocking(&self, cmd: MetaCommand) -> Result<MetaResponse> {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(self.write_async(cmd))
        })
    }

    pub async fn register_self(
        &self,
        advertised_host: String,
        advertised_port: i32,
        raft_addr: String,
    ) -> Result<()> {
        let t_send = Instant::now();
        self.write_async(MetaCommand::RegisterBroker(BrokerInfo {
            broker_id: self.broker_id,
            incarnation_id: self.incarnation_id,
            advertised_host,
            advertised_port,
            raft_addr,
            alive: true,
        }))
        .await?;
        *self.local_lease_until.write().unwrap() = t_send + self.local_lease_ttl;
        Ok(())
    }

    /// Sends one heartbeat to the current Raft leader; updates `local_lease_until`
    /// anchored at heartbeat *send* time only after leader confirms quorum.
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let t_send = Instant::now();
        let leader = self
            .raft
            .metrics()
            .borrow()
            .current_leader
            .ok_or_else(|| anyhow::anyhow!("no raft leader for heartbeat"))?;
        if leader == self.broker_id as NodeId {
            tokio::time::timeout(Duration::from_secs(5), self.raft.ensure_linearizable())
                .await
                .map_err(|_| anyhow::anyhow!("linearizable check timed out after 5s"))?
                .map_err(|e| anyhow::anyhow!("linearizable check failed: {e}"))?;
            self.heartbeats.record(self.broker_id, self.incarnation_id);
        } else {
            let addr = self
                .resolve_peer_addr(leader)
                .ok_or_else(|| anyhow::anyhow!("unknown raft leader {leader}"))?;
            let req = RaftRpcReq::Heartbeat {
                token: self.auth_token.clone(),
                broker_id: self.broker_id,
                incarnation_id: self.incarnation_id,
            };
            let resp: RaftRpcResp = self.pool.call(&addr, &req, Duration::from_secs(2)).await?;
            match resp {
                RaftRpcResp::Heartbeat(Ok(())) => {}
                RaftRpcResp::Heartbeat(Err(e)) => anyhow::bail!("heartbeat rejected: {e}"),
                _ => anyhow::bail!("unexpected heartbeat response"),
            }
        }
        *self.local_lease_until.write().unwrap() = t_send + self.local_lease_ttl;
        Ok(())
    }

    /// Spawns background heartbeat sender + Raft-leader dead-broker reaper loop.
    pub fn spawn_background_loops(&self) {
        let store = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            // Track leadership by Raft term (not bool) so losing and regaining leadership
            // within a single tick ALWAYS resets the heartbeat grace window.
            let mut leader_term: Option<u64> = None;
            loop {
                ticker.tick().await;
                if let Err(e) = store.send_heartbeat_once().await {
                    debug!(broker_id = store.broker_id, error = %e, "broker heartbeat failed");
                }
                let (cur_leader, cur_term) = {
                    let m = store.raft.metrics();
                    let b = m.borrow();
                    (b.current_leader, b.current_term)
                };
                let my_id = store.broker_id as NodeId;
                if cur_leader == Some(my_id) {
                    let alive = store.sm.list_alive_brokers();
                    if leader_term != Some(cur_term) {
                        // Newly elected Raft leader (or new term) waits a full lease_ttl before reaping.
                        store.heartbeats.reset_all_alive(&alive);
                        leader_term = Some(cur_term);
                        continue;
                    }
                    let expired = store
                        .heartbeats
                        .expired_brokers(&alive, store.leader_lease_ttl);
                    for (dead_id, inc) in expired {
                        if dead_id == store.broker_id {
                            continue;
                        }
                        // Re-verify we are still leader for the same term and propose locally
                        // ONLY (never forward stale eviction decisions to a newly elected leader!).
                        let (still_leader, still_term) = {
                            let m = store.raft.metrics();
                            let b = m.borrow();
                            (b.current_leader == Some(my_id), b.current_term)
                        };
                        if !still_leader || still_term != cur_term {
                            break;
                        }
                        info!(
                            dead_broker_id = dead_id,
                            incarnation_id = inc,
                            "marking silent broker DEAD and reassigning partitions"
                        );
                        if let Err(e) = store
                            .raft
                            .client_write(MetaCommand::MarkBrokerDead {
                                broker_id: dead_id,
                                incarnation_id: inc,
                            })
                            .await
                        {
                            warn!(dead_broker_id = dead_id, error = %e, "failed to mark broker dead");
                        }
                    }
                } else {
                    leader_term = None;
                }
            }
        });
    }
}

impl MetaStore for NetworkRaftMetaStore {
    fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool> {
        match self.write_blocking(MetaCommand::CreateTopic {
            topic: topic.to_string(),
            num_partitions,
        })? {
            MetaResponse::Bool(b) => Ok(b),
            _ => anyhow::bail!("unexpected raft response for create_topic"),
        }
    }

    fn delete_topic(&self, topic: &str, delete_after_ms: u64) -> Result<bool> {
        match self.write_blocking(MetaCommand::DeleteTopic {
            topic: topic.to_string(),
            delete_after_ms,
        })? {
            MetaResponse::Bool(b) => Ok(b),
            _ => anyhow::bail!("unexpected raft response for delete_topic"),
        }
    }

    fn expand_topic_partitions(&self, topic: &str, new_count: i32) -> Result<bool> {
        match self.write_blocking(MetaCommand::ExpandTopicPartitions {
            topic: topic.to_string(),
            new_count,
        })? {
            MetaResponse::Bool(b) => Ok(b),
            _ => anyhow::bail!("unexpected raft response for expand_topic_partitions"),
        }
    }

    fn list_topics(&self) -> Result<Vec<(String, i32)>> {
        Ok(self.sm.list_topics())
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
        Ok(self.sm.get_partition_meta(topic, partition))
    }

    fn commit_streamset(&self, commits: &[SegmentCommit]) -> std::result::Result<(), MetaError> {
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
        Ok(self.sm.fetch_consumer_offset(group_id, topic, partition))
    }

    fn list_consumer_offsets(&self, group_id: &str) -> Result<Vec<(String, i32, i64)>> {
        Ok(self.sm.list_consumer_offsets(group_id))
    }

    fn prune_segments(&self, entries: &[PruneSegmentEntry], delete_after_ms: u64) -> Result<usize> {
        match self.write_blocking(MetaCommand::PruneSegments {
            entries: entries.to_vec(),
            delete_after_ms,
        })? {
            MetaResponse::StreamsetId(n) => Ok(n as usize),
            _ => anyhow::bail!("unexpected raft response for prune_segments"),
        }
    }

    fn list_gc_eligible_objects(&self, now_ms: u64) -> Result<Vec<String>> {
        Ok(self.sm.list_gc_eligible_objects(now_ms))
    }

    fn is_object_referenced(&self, object_key: &str) -> Result<bool> {
        Ok(self.sm.is_object_referenced(object_key))
    }

    fn is_object_pending_gc(&self, object_key: &str) -> Result<bool> {
        Ok(self.sm.is_object_pending_gc(object_key))
    }

    fn get_topic_config(&self, topic: &str) -> Result<TopicConfig> {
        Ok(self.sm.get_topic_config(topic))
    }

    fn alter_topic_config(&self, topic: &str, config: TopicConfig) -> Result<bool> {
        config.validate()?;
        match self.write_blocking(MetaCommand::AlterTopicConfig {
            topic: topic.to_string(),
            config,
        })? {
            MetaResponse::Bool(ok) => Ok(ok),
            _ => anyhow::bail!("unexpected raft response for alter_topic_config"),
        }
    }

    fn enforce_retention(&self, now_ms: u64, delete_after_ms: u64) -> Result<u64> {
        match self.write_blocking(MetaCommand::EnforceRetention {
            now_ms,
            delete_after_ms,
        })? {
            MetaResponse::StreamsetId(n) => Ok(n),
            _ => anyhow::bail!("unexpected raft response for enforce_retention"),
        }
    }

    fn complete_gc_objects(&self, object_keys: &[String]) -> Result<()> {
        self.write_blocking(MetaCommand::CompleteGcObjects {
            object_keys: object_keys.to_vec(),
        })?;
        Ok(())
    }
}

impl ClusterMeta for NetworkRaftMetaStore {
    fn broker_id(&self) -> i32 {
        self.broker_id
    }

    fn is_local_lease_valid(&self) -> bool {
        NetworkRaftMetaStore::is_local_lease_valid(self)
    }

    fn is_raft_leader(&self) -> bool {
        self.raft.metrics().borrow().current_leader == Some(self.broker_id as NodeId)
    }

    fn list_alive_brokers(&self) -> Vec<BrokerInfo> {
        NetworkRaftMetaStore::list_alive_brokers(self)
    }

    fn partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta {
        NetworkRaftMetaStore::partition_meta(self, topic, partition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::SegmentEntry;
    use crate::raft_meta::{MetaCommand, RaftSegmentCommit};
    use openraft::Config;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn three_node_tcp_persistent_raft_survives_node_restart_from_redb() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("borges-tcp-raft-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let token = "test-cluster-secret";

        // Bind 3 real TCP listeners on localhost.
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        for _ in 0..3 {
            let l = TcpListener::bind("127.0.0.1:0").await?;
            addrs.push(l.local_addr()?.to_string());
            listeners.push(l);
        }

        let mut nodes_map = BTreeMap::new();
        for (i, addr) in addrs.iter().enumerate() {
            nodes_map.insert((i + 1) as NodeId, BasicNode { addr: addr.clone() });
        }

        let cfg = Arc::new(
            Config {
                heartbeat_interval: 80,
                election_timeout_min: 250,
                election_timeout_max: 500,
                ..Default::default()
            }
            .validate()?,
        );

        let mut rafts = Vec::new();
        let mut sms = Vec::new();
        let mut rpc_tasks = Vec::new();

        for (i, listener) in listeners.into_iter().enumerate() {
            let id = (i + 1) as NodeId;
            let dir = root.join(format!("node-{id}"));
            let log_store = RedbRaftLogStore::open(dir.join("raft-log.redb"))?;
            assert!(log_store.is_fresh()?);
            let sm = RedbRaftStateMachine::open(&dir)?;
            let net = TcpRaftNetworkFactory::new(token);
            let raft = Raft::new(id, Arc::clone(&cfg), net, log_store, sm.clone()).await?;
            let rpc = tokio::spawn(serve_raft_rpc(listener, raft.clone(), token.to_string()));
            rafts.push(raft);
            sms.push(sm);
            rpc_tasks.push(rpc);
        }

        // One-time bootstrap on Node 1 with full 3-node membership.
        rafts[0].initialize(nodes_map.clone()).await?;

        // Wait for a Raft leader to be elected over real TCP.
        let mut leader_idx = None;
        for _ in 0..50 {
            for (idx, r) in rafts.iter().enumerate() {
                if r.metrics().borrow().current_leader == Some((idx + 1) as NodeId) {
                    leader_idx = Some(idx);
                    break;
                }
            }
            if leader_idx.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let lidx = leader_idx.expect("3-node TCP Raft failed to elect a leader");

        // Commit topic + lease + streamset + consumer offset through real TCP Raft.
        rafts[lidx]
            .client_write(MetaCommand::CreateTopic {
                topic: "events".into(),
                num_partitions: 4,
            })
            .await?;
        let lease_resp = rafts[lidx]
            .client_write(MetaCommand::AcquirePartitionLease {
                topic: "events".into(),
                partition: 0,
            })
            .await?;
        let epoch = match lease_resp.data {
            MetaResponse::PartitionMeta(m) => m.lease_epoch,
            other => panic!("unexpected response: {other:?}"),
        };
        rafts[lidx]
            .client_write(MetaCommand::CommitStreamset {
                commit_id: Some("streamsets/b1/uuid-1.bst".into()),
                commits: vec![RaftSegmentCommit {
                    topic: "events".into(),
                    partition: 0,
                    expected_epoch: epoch,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 100,
                        object_key: "streamsets/b1/uuid-1.bst".into(),
                        byte_offset: 0,
                        byte_len: 4096,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![],
                }],
            })
            .await?;

        // Pick a follower to kill & restart from persistent redb on disk.
        let victim_idx = (lidx + 1) % 3;
        let victim_id = (victim_idx + 1) as NodeId;
        let victim_addr = addrs[victim_idx].clone();
        rpc_tasks[victim_idx].abort();
        let _ = rafts[victim_idx].shutdown().await;
        drop(rafts.remove(victim_idx));
        drop(sms.remove(victim_idx));

        // Commit another entry while victim is down (2/3 quorum still works!).
        let live_leader = if lidx < victim_idx { lidx } else { lidx - 1 };
        rafts[live_leader]
            .client_write(MetaCommand::CommitConsumerOffset {
                group_id: "analytics".into(),
                topic: "events".into(),
                partition: 0,
                offset: 100,
            })
            .await?;

        // Restart victim from the EXACT same redb directory (NO initialize()!).
        let victim_dir = root.join(format!("node-{victim_id}"));
        let log_store = RedbRaftLogStore::open(victim_dir.join("raft-log.redb"))?;
        assert!(
            !log_store.is_fresh()?,
            "persisted redb vote/log must survive restart"
        );
        let sm_restarted = RedbRaftStateMachine::open(&victim_dir)?;
        let listener_restarted = TcpListener::bind(&victim_addr).await?;
        let raft_restarted = Raft::new(
            victim_id,
            Arc::clone(&cfg),
            TcpRaftNetworkFactory::new(token),
            log_store,
            sm_restarted.clone(),
        )
        .await?;
        let rpc_restarted = tokio::spawn(serve_raft_rpc(
            listener_restarted,
            raft_restarted.clone(),
            token.to_string(),
        ));

        // Wait for restarted node to catch up the missed consumer offset over TCP.
        let mut caught_up = false;
        for _ in 0..50 {
            if sm_restarted.fetch_consumer_offset("analytics", "events", 0) == Some(100)
                && sm_restarted.get_partition_meta("events", 0).next_offset == 100
            {
                caught_up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            caught_up,
            "restarted persistent Raft node failed to catch up"
        );

        rpc_restarted.abort();
        for t in rpc_tasks {
            t.abort();
        }
        for r in rafts {
            let _ = r.shutdown().await;
        }
        let _ = raft_restarted.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stateless_data_broker_joins_rebalances_and_drains_against_3node_raft_controller()
    -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-stateless-raft-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        let token = "stateless-test-token";
        let cfg = Arc::new(
            openraft::Config {
                heartbeat_interval: 80,
                election_timeout_min: 200,
                election_timeout_max: 400,
                ..Default::default()
            }
            .validate()?,
        );

        // Start 3-node persistent Raft Controller cluster (brokers 1, 2, 3).
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        let mut nodes = BTreeMap::new();
        for id in 1u64..=3 {
            let l = TcpListener::bind("127.0.0.1:0").await?;
            let addr = l.local_addr()?.to_string();
            nodes.insert(id, BasicNode { addr: addr.clone() });
            addrs.push(addr);
            listeners.push(l);
        }

        let mut rafts = Vec::new();
        let mut sms = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (idx, listener) in listeners.into_iter().enumerate() {
            let id = (idx + 1) as NodeId;
            let dir = root.join(format!("ctrl-{id}"));
            let log_store = RedbRaftLogStore::open(dir.join("raft-log.redb"))?;
            let sm = RedbRaftStateMachine::open(&dir)?;
            let raft = Raft::new(
                id,
                Arc::clone(&cfg),
                TcpRaftNetworkFactory::new(token),
                log_store,
                sm.clone(),
            )
            .await?;
            let rpc = tokio::spawn(serve_raft_rpc_full(
                listener,
                raft.clone(),
                sm.clone(),
                token.to_string(),
                HeartbeatTracker::default(),
            ));
            rafts.push(raft);
            sms.push(sm);
            rpc_tasks.push(rpc);
        }

        rafts[0].initialize(nodes).await?;
        let mut leader_idx = None;
        for _ in 0..80 {
            if let Some(lid) = rafts[0].metrics().borrow().current_leader {
                leader_idx = Some((lid - 1) as usize);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let lidx = leader_idx.expect("3-node controller must elect a leader");

        // Register controller brokers 1, 2, 3 and create an 8-partition topic.
        for b in 1i32..=3 {
            rafts[lidx]
                .client_write(MetaCommand::RegisterBroker(BrokerInfo {
                    broker_id: b,
                    incarnation_id: 1,
                    advertised_host: "127.0.0.1".into(),
                    advertised_port: 19090 + b,
                    raft_addr: addrs[(b - 1) as usize].clone(),
                    alive: true,
                }))
                .await?;
        }
        rafts[lidx]
            .client_write(MetaCommand::CreateTopic {
                topic: "elastic".into(),
                num_partitions: 8,
            })
            .await?;

        // Join pure stateless Data Broker #4 (zero Raft, zero redb) with auto-rebalance.
        let b4 = StatelessClusterMetaStore::new(
            4,
            100,
            addrs.clone(),
            token.to_string(),
            Duration::from_secs(3),
        )?;
        b4.register_self("127.0.0.1".into(), 19094, true).await?;
        assert!(b4.is_local_lease_valid());
        assert_eq!(b4.list_alive_brokers().len(), 4);

        // Verify 8 partitions are balanced 2 each across Brokers 1..=4.
        let mut counts_4: BTreeMap<i32, usize> = BTreeMap::new();
        for p in 0..8 {
            let lid = b4.partition_meta("elastic", p).leader_id.unwrap();
            *counts_4.entry(lid).or_default() += 1;
        }
        assert_eq!(counts_4.len(), 4);
        assert!(counts_4.values().all(|&c| c == 2), "counts_4={counts_4:?}");

        // Stateless heartbeat succeeds and keeps lease valid.
        b4.send_heartbeat_once().await?;
        assert!(b4.is_local_lease_valid());

        // Gracefully drain stateless Broker #4 -> partitions handed off to Brokers 1..=3.
        b4.drain_self().await?;
        assert!(!b4.is_local_lease_valid());
        b4.refresh_state_async().await?;
        assert_eq!(b4.list_alive_brokers().len(), 3);
        for p in 0..8 {
            let lid = b4.partition_meta("elastic", p).leader_id.unwrap();
            assert_ne!(
                lid, 4,
                "drained stateless broker must not own partition {p}"
            );
        }

        for t in rpc_tasks {
            t.abort();
        }
        for r in rafts {
            let _ = r.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_phase_streamset_gc_respects_cross_partition_refcount_and_grace_window()
    -> Result<()> {
        use crate::meta::SegmentEntry;
        use crate::streamset::run_streamset_gc_once;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let shared_key = "streamsets/shared-p0-p1.bst".to_string();
        store
            .put(
                &ObjectPath::from(shared_key.as_str()),
                bytes::Bytes::from_static(b"payload").into(),
            )
            .await?;

        // Build a 1-node persistent Raft MetaStore backed by redb.
        let root = std::env::temp_dir().join(format!(
            "borges-gc-raft-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        let token = "gc-test-token";
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let cfg = Arc::new(
            openraft::Config {
                heartbeat_interval: 50,
                election_timeout_min: 120,
                election_timeout_max: 240,
                ..Default::default()
            }
            .validate()?,
        );
        let log_store = RedbRaftLogStore::open(root.join("raft-log.redb"))?;
        let sm = RedbRaftStateMachine::open(&root)?;
        let raft = Raft::new(
            1,
            cfg,
            TcpRaftNetworkFactory::new(token),
            log_store,
            sm.clone(),
        )
        .await?;
        let rpc = tokio::spawn(serve_raft_rpc_full(
            listener,
            raft.clone(),
            sm.clone(),
            token.to_string(),
            HeartbeatTracker::default(),
        ));
        let mut nodes = BTreeMap::new();
        nodes.insert(1, BasicNode { addr: addr.clone() });
        raft.initialize(nodes).await?;
        for _ in 0..40 {
            if raft.metrics().borrow().current_leader == Some(1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let mut peers = BTreeMap::new();
        peers.insert(1, addr);
        let meta: Arc<dyn MetaStore> = Arc::new(NetworkRaftMetaStore::new(
            1,
            1,
            raft.clone(),
            sm.clone(),
            peers,
            token.to_string(),
            HeartbeatTracker::default(),
            Duration::from_secs(3),
            Duration::from_secs(5),
        ));

        meta.create_topic("orders", 2)?;
        let e0 = meta.acquire_partition_lease("orders", 0)?.lease_epoch;
        let e1 = meta.acquire_partition_lease("orders", 1)?.lease_epoch;
        meta.commit_streamset(&[
            SegmentCommit {
                topic: "orders".into(),
                partition: 0,
                expected_epoch: e0,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 100,
                    object_key: shared_key.clone(),
                    byte_offset: 0,
                    byte_len: 4,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            },
            SegmentCommit {
                topic: "orders".into(),
                partition: 1,
                expected_epoch: e1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 50,
                    object_key: shared_key.clone(),
                    byte_offset: 4,
                    byte_len: 3,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            },
        ])?;

        // Prune ONLY partition 0: shared Streamset MUST NOT be tombstoned while partition 1 still references it!
        let pruned_p0 = meta.prune_segments(
            &[PruneSegmentEntry {
                topic: "orders".into(),
                partition: 0,
                up_to_offset: 100,
            }],
            1_000,
        )?;
        assert_eq!(pruned_p0, 1);
        assert!(meta.list_gc_eligible_objects(9_999)?.is_empty());

        // Prune partition 1 past offset 50: refcount hits 0 -> tombstoned with delete_after_ms = 5_000.
        let pruned_p1 = meta.prune_segments(
            &[PruneSegmentEntry {
                topic: "orders".into(),
                partition: 1,
                up_to_offset: 50,
            }],
            5_000,
        )?;
        assert_eq!(pruned_p1, 1);

        // Before grace deadline (now = 4_999): NOT eligible for physical deletion yet.
        let before = run_streamset_gc_once(&store, &meta, 4_999, false).await?;
        assert_eq!(before.eligible, 0);
        assert!(
            store
                .head(&ObjectPath::from(shared_key.as_str()))
                .await
                .is_ok()
        );

        // Dry-run at grace deadline (now = 5_000): reports 1 eligible, deletes 0.
        let dry = run_streamset_gc_once(&store, &meta, 5_000, true).await?;
        assert_eq!(dry.eligible, 1);
        assert_eq!(dry.deleted, 0);
        assert!(
            store
                .head(&ObjectPath::from(shared_key.as_str()))
                .await
                .is_ok()
        );

        // Live GC at grace deadline (now = 5_000): physically deletes S3 object & clears tombstone.
        let live = run_streamset_gc_once(&store, &meta, 5_000, false).await?;
        assert_eq!(live.eligible, 1);
        assert_eq!(live.deleted, 1);
        assert!(
            store
                .head(&ObjectPath::from(shared_key.as_str()))
                .await
                .is_err()
        );
        assert!(meta.list_gc_eligible_objects(9_999)?.is_empty());

        rpc.abort();
        let _ = raft.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    struct RedbStoreBuilder;

    struct TempDirGuard(PathBuf);

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    impl
        openraft::testing::StoreBuilder<
            TypeConfig,
            RedbRaftLogStore,
            RedbRaftStateMachine,
            TempDirGuard,
        > for RedbStoreBuilder
    {
        async fn build(
            &self,
        ) -> std::result::Result<
            (TempDirGuard, RedbRaftLogStore, RedbRaftStateMachine),
            StorageError<NodeId>,
        > {
            static SEQ: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "borges-openraft-suite-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let log_store = RedbRaftLogStore::open(dir.join("raft-log.redb"))
                .map_err(|e| io_err(ErrorSubject::Store, ErrorVerb::Read, e))?;
            let sm = RedbRaftStateMachine::open(dir.join("raft-sm.redb"))
                .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
            Ok((TempDirGuard(dir), log_store, sm))
        }
    }

    #[test]
    fn openraft_official_storage_suite() {
        openraft::testing::Suite::test_all(RedbStoreBuilder)
            .expect("RedbRaftLogStore + RedbRaftStateMachine must pass official openraft Suite");
    }

    #[tokio::test]
    async fn three_node_raft_online_controller_replacement_with_snapshot_catchup() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("borges-raft-replace-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let token = "replace-cluster-secret";

        // Bind 4 TCP listeners: {1, 2, 3} initial cluster, {4} fresh replacement controller.
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        for _ in 0..4 {
            let l = TcpListener::bind("127.0.0.1:0").await?;
            addrs.push(l.local_addr()?.to_string());
            listeners.push(l);
        }
        let l4 = listeners.pop().unwrap();
        let addr4 = addrs[3].clone();

        let mut initial_nodes = BTreeMap::new();
        for (i, addr) in addrs.iter().take(3).enumerate() {
            initial_nodes.insert((i + 1) as NodeId, BasicNode { addr: addr.clone() });
        }

        let cfg = Arc::new(
            Config {
                heartbeat_interval: 80,
                election_timeout_min: 250,
                election_timeout_max: 500,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(20),
                ..Default::default()
            }
            .validate()?,
        );

        let mut rafts = Vec::new();
        let mut sms = Vec::new();
        let mut rpcs = Vec::new();
        for (idx, listener) in listeners.into_iter().enumerate() {
            let id = (idx + 1) as NodeId;
            let ndir = root.join(format!("node-{id}"));
            let log = RedbRaftLogStore::open(ndir.join("raft-log.redb"))?;
            let sm = RedbRaftStateMachine::open(ndir.join("raft-sm.redb"))?;
            let raft = Raft::new(
                id,
                Arc::clone(&cfg),
                TcpRaftNetworkFactory::new(token),
                log,
                sm.clone(),
            )
            .await?;
            let rpc = tokio::spawn(serve_raft_rpc_full(
                listener,
                raft.clone(),
                sm.clone(),
                token.to_string(),
                HeartbeatTracker::default(),
            ));
            rafts.push(raft);
            sms.push(sm);
            rpcs.push(rpc);
        }

        rafts[0].initialize(initial_nodes).await?;
        let mut leader_idx = None;
        for _ in 0..40 {
            if let Some(lid) = rafts[0].metrics().borrow().current_leader {
                leader_idx = Some((lid - 1) as usize);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let lid = leader_idx.expect("initial 3-node cluster must elect a leader");

        // Commit initial topic + segment metadata and trigger a snapshot on the leader.
        rafts[lid]
            .client_write(MetaCommand::CreateTopic {
                topic: "orders".into(),
                num_partitions: 4,
            })
            .await?;
        let lease_resp = rafts[lid]
            .client_write(MetaCommand::AcquirePartitionLease {
                topic: "orders".into(),
                partition: 0,
            })
            .await?;
        let epoch = match lease_resp.data {
            MetaResponse::PartitionMeta(m) => m.lease_epoch,
            _ => unreachable!(),
        };
        rafts[lid]
            .client_write(MetaCommand::CommitStreamset {
                commit_id: Some("pre-replace-seg".into()),
                commits: vec![RaftSegmentCommit {
                    topic: "orders".into(),
                    partition: 0,
                    expected_epoch: epoch,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 500,
                        object_key: "streamsets/pre-replace.bst".into(),
                        byte_offset: 0,
                        byte_len: 8192,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: Vec::new(),
                }],
            })
            .await?;
        rafts[lid].trigger().snapshot().await?;
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Permanently destroy Node 3 (shutdown + wipe its entire redb disk!).
        rpcs[2].abort();
        let _ = rafts[2].shutdown().await;
        let _ = std::fs::remove_dir_all(root.join("node-3"));

        // Ensure surviving {1, 2} still has a leader.
        let mut surviving_leader = None;
        for _ in 0..40 {
            if let Some(l) = rafts[0].metrics().borrow().current_leader
                && l != 3
            {
                surviving_leader = Some(l);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            surviving_leader.is_some(),
            "surviving {{1, 2}} must hold quorum after Node 3 disk loss"
        );

        // Start brand-new empty Controller Node 4.
        let ndir4 = root.join("node-4");
        let log4 = RedbRaftLogStore::open(ndir4.join("raft-log.redb"))?;
        let sm4 = RedbRaftStateMachine::open(ndir4.join("raft-sm.redb"))?;
        let raft4 = Raft::new(
            4,
            Arc::clone(&cfg),
            TcpRaftNetworkFactory::new(token),
            log4,
            sm4.clone(),
        )
        .await?;
        let rpc4 = tokio::spawn(serve_raft_rpc_full(
            l4,
            raft4.clone(),
            sm4.clone(),
            token.to_string(),
            HeartbeatTracker::default(),
        ));

        // Online controller replacement: add Node 4 (learner catch-up) + remove dead Node 3.
        let voters = raft_replace_controller_rpc(
            &[addrs[0].clone(), addrs[1].clone()],
            token,
            4,
            addr4.clone(),
            Some(3),
        )
        .await?;
        assert_eq!(voters, std::collections::BTreeSet::from([1, 2, 4]));

        // Verify Node 4 caught up all pre-replacement metadata via snapshot/log replication!
        let mut caught_up = false;
        for _ in 0..40 {
            if sm4.get_partition_meta("orders", 0).next_offset == 500 {
                caught_up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(caught_up, "Node 4 must catch up orders/0 next_offset=500");

        // Now kill Node 1! Only {2, 4} remain — proving Node 4 is a real voting member.
        rpcs[0].abort();
        let _ = rafts[0].shutdown().await;

        let mut new_leader = None;
        for _ in 0..60 {
            if let Some(l) = raft4.metrics().borrow().current_leader
                && (l == 2 || l == 4)
            {
                new_leader = Some(l);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let nl = new_leader.expect("{2, 4} must elect a leader after Node 1 shutdown");

        // Commit a brand-new topic via whichever of {2, 4} is leader and verify both apply it.
        let leader_raft = if nl == 2 { &rafts[1] } else { &raft4 };
        leader_raft
            .client_write(MetaCommand::CreateTopic {
                topic: "post-replacement".into(),
                num_partitions: 2,
            })
            .await?;

        let mut replicated = false;
        for _ in 0..40 {
            let t2 = sms[1].list_topics();
            let t4 = sm4.list_topics();
            if t2.iter().any(|(t, _)| t == "post-replacement")
                && t4.iter().any(|(t, _)| t == "post-replacement")
            {
                replicated = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            replicated,
            "post-replacement topic must replicate across surviving {{2, 4}}"
        );

        rpcs[1].abort();
        rpc4.abort();
        let _ = rafts[1].shutdown().await;
        let _ = raft4.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn raft_persistent_deep_review_grace_and_schema_guards() -> Result<()> {
        // 1. Newly registered broker MUST receive a full grace window in HeartbeatTracker
        //    (never immediately reaped on the next tick).
        let tracker = HeartbeatTracker::default();
        let new_broker = BrokerInfo {
            broker_id: 9,
            incarnation_id: 1,
            advertised_host: "127.0.0.1".into(),
            advertised_port: 9099,
            raft_addr: String::new(),
            alive: true,
        };
        let expired =
            tracker.expired_brokers(std::slice::from_ref(&new_broker), Duration::from_secs(10));
        assert!(
            expired.is_empty(),
            "newly registered broker must not be expired before its first grace window"
        );

        // 2. S3 restore MUST reject unsupported future schema_version and MUST NOT write
        //    invalid empty KEY_SNAP_META on valid restore.
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let future_data = MetaStateData {
            schema_version: crate::raft_meta::META_SCHEMA_VERSION + 99,
            ..Default::default()
        };
        store
            .put(
                &object_store::path::Path::from("backups/future.json"),
                object_store::PutPayload::from(serde_json::to_vec(&future_data)?),
            )
            .await?;
        let dir = std::env::temp_dir().join(format!("borges-rp-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let future_err = RedbRaftStateMachine::restore_from_object_store(
            &store,
            "backups/future.json",
            dir.join("future.redb"),
        )
        .await;
        assert!(
            future_err.is_err(),
            "restore must reject backup with unsupported future schema_version"
        );

        let valid_data = MetaStateData {
            schema_version: crate::raft_meta::META_SCHEMA_VERSION,
            ..Default::default()
        };
        store
            .put(
                &object_store::path::Path::from("backups/valid.json"),
                object_store::PutPayload::from(serde_json::to_vec(&valid_data)?),
            )
            .await?;
        let mut restored = RedbRaftStateMachine::restore_from_object_store(
            &store,
            "backups/valid.json",
            dir.join("valid.redb"),
        )
        .await?;
        // Calling get_current_snapshot MUST return Ok(None) (not a JSON parse StorageError!).
        assert!(
            restored.get_current_snapshot().await?.is_none(),
            "restored DB without snapshot file must have clean empty KEY_SNAP_META"
        );
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
