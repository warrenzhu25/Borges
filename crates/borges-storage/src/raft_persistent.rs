#![allow(clippy::result_large_err)]

//! Persistent `openraft v0.9` storage (`raft-log.redb` + `raft-sm.redb`) and
//! bounded length-prefixed JSON-over-TCP `RaftNetwork` with shared-secret auth.
//!
//! Splitting log storage and state-machine storage into two independent `redb`
//! files ensures snapshot installation never contends with `vote` /
//! `append_entries` write locks, and every `redb` write transaction runs on
//! `tokio::task::spawn_blocking` with `Durability::Immediate`.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::io::{Cursor, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::{
    LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, OptionalSend, Raft, Snapshot,
    SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote,
};
use redb::{Database, Durability, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::meta::{MetaError, MetaStore, PartitionMeta, PruneSegmentEntry, SegmentCommit};
use crate::raft_meta::{
    BrokerInfo, MetaCommand, MetaResponse, MetaStateData, NodeId, RaftSegmentCommit, TypeConfig,
};

/// Hard cap on any single internal Raft RPC frame (16 MiB) to prevent OOM on bogus prefixes.
pub const MAX_RAFT_FRAME_BYTES: usize = 16 * 1024 * 1024;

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

#[derive(Debug, Serialize, Deserialize)]
struct SmHeader {
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    next_streamset_id: u64,
    recent_commit_ids: std::collections::VecDeque<String>,
    #[serde(default)]
    pending_gc_objects: BTreeMap<String, u64>,
}

struct SmDelta {
    header_bytes: Vec<u8>,
    topics: Vec<(String, i32)>,
    deleted_topics: Vec<String>,
    partitions: Vec<(String, Vec<u8>)>,
    deleted_partitions: Vec<String>,
    offsets: Vec<(String, i64)>,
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
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?
                    .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                    .collect();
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
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?
                    .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                    .collect();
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
                let mut data = MetaStateData {
                    last_applied: hdr.last_applied,
                    last_membership: hdr.last_membership,
                    next_streamset_id: hdr.next_streamset_id,
                    recent_commit_ids: hdr.recent_commit_ids,
                    pending_gc_objects: hdr.pending_gc_objects,
                    ..Default::default()
                };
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
                serde_json::from_slice::<MetaStateData>(v.value())?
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

    pub(crate) fn snapshot_data(&self) -> MetaStateData {
        self.state.read().unwrap().clone()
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
                if !delta.offsets.is_empty() {
                    let mut tbl = txn
                        .open_table(SM_OFFSETS_TABLE)
                        .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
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
    ) -> std::result::Result<(), StorageError<NodeId>> {
        let header_bytes = serde_json::to_vec(&SmHeader {
            last_applied: data.last_applied,
            last_membership: data.last_membership,
            next_streamset_id: data.next_streamset_id,
            recent_commit_ids: data.recent_commit_ids,
            pending_gc_objects: data.pending_gc_objects,
        })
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
                meta.insert(KEY_SNAP_META, snap_meta_bytes.as_slice())
                    .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;

                let mut t_tbl = txn
                    .open_table(SM_TOPICS_TABLE)
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
                let old_t: Vec<String> = t_tbl
                    .iter()
                    .map_err(|e| io_err(ErrorSubject::StateMachine, ErrorVerb::Read, e))?
                    .filter_map(|r| r.ok().map(|(k, _)| k.value().to_string()))
                    .collect();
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
                    .filter_map(|r| r.ok().map(|(k, _)| k.value().to_string()))
                    .collect();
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
                    .filter_map(|r| r.ok().map(|(k, _)| k.value().to_string()))
                    .collect();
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
                    .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                    .collect();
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

        // Write snapshot blob atomically via fsync + rename, then persist SnapshotMeta in redb.
        let snap_path = self.snapshot_path.clone();
        let blob = bytes.clone();
        let meta_bytes = serde_json::to_vec(&meta)
            .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let tmp = snap_path.with_extension("json.tmp");
            let mut f = std::fs::File::create(&tmp)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            f.write_all(&blob)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            f.sync_all()
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            std::fs::rename(&tmp, &snap_path)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;

            let mut txn = db
                .begin_write()
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            txn.set_durability(Durability::Immediate);
            {
                let mut tbl = txn
                    .open_table(SM_TABLE)
                    .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
                tbl.insert(KEY_SNAP_META, meta_bytes.as_slice())
                    .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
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
            let mut dirty_brokers = std::collections::HashSet::<i32>::new();
            let mut all_partitions_dirty = false;

            for entry in entries {
                g.last_applied = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => resps.push(MetaResponse::Unit),
                    EntryPayload::Normal(cmd) => {
                        match &cmd {
                            MetaCommand::RegisterBroker(info) => {
                                dirty_brokers.insert(info.broker_id);
                                all_partitions_dirty = true;
                            }
                            MetaCommand::MarkBrokerDead { broker_id, .. }
                            | MetaCommand::DrainBroker { broker_id, .. } => {
                                dirty_brokers.insert(*broker_id);
                                all_partitions_dirty = true;
                            }
                            MetaCommand::RebalancePartitions => {
                                all_partitions_dirty = true;
                            }
                            MetaCommand::CreateTopic {
                                topic,
                                num_partitions,
                            } => {
                                deleted_topics.remove(topic);
                                dirty_topics.insert(topic.clone());
                                for pid in 0..(*num_partitions).max(1) {
                                    let pk = MetaStateData::part_key(topic, pid);
                                    deleted_partitions.remove(&pk);
                                    dirty_partitions.insert(pk);
                                }
                            }
                            MetaCommand::DeleteTopic { topic, .. } => {
                                dirty_topics.remove(topic);
                                deleted_topics.insert(topic.clone());
                                let prefix = format!("{topic}:");
                                for k in g.partitions.keys() {
                                    if k.starts_with(&prefix) {
                                        dirty_partitions.remove(k);
                                        deleted_partitions.insert(k.clone());
                                    }
                                }
                            }
                            MetaCommand::AcquirePartitionLease { topic, partition } => {
                                dirty_partitions.insert(MetaStateData::part_key(topic, *partition));
                            }
                            MetaCommand::CommitStreamset { commits, .. } => {
                                for c in commits {
                                    dirty_partitions
                                        .insert(MetaStateData::part_key(&c.topic, c.partition));
                                }
                            }
                            MetaCommand::NextStreamsetId => {}
                            MetaCommand::CommitConsumerOffset {
                                group_id,
                                topic,
                                partition,
                                ..
                            } => {
                                dirty_offsets
                                    .insert(MetaStateData::offset_key(group_id, topic, *partition));
                            }
                            MetaCommand::PruneSegments { entries, .. } => {
                                for e in entries {
                                    dirty_partitions
                                        .insert(MetaStateData::part_key(&e.topic, e.partition));
                                }
                            }
                            MetaCommand::CompleteGcObjects { .. } => {}
                        }
                        resps.push(g.apply(cmd));
                    }
                    EntryPayload::Membership(mem) => {
                        g.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                        resps.push(MetaResponse::Unit);
                    }
                }
            }

            let header_bytes = serde_json::to_vec(&SmHeader {
                last_applied: g.last_applied,
                last_membership: g.last_membership.clone(),
                next_streamset_id: g.next_streamset_id,
                recent_commit_ids: g.recent_commit_ids.clone(),
                pending_gc_objects: g.pending_gc_objects.clone(),
            })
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
        data.last_applied = meta.last_log_id;
        data.last_membership = meta.last_membership.clone();
        let snap_meta_bytes = serde_json::to_vec(meta)
            .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;

        let snap_path = self.snapshot_path.clone();
        tokio::task::spawn_blocking(move || {
            let tmp = snap_path.with_extension("json.tmp");
            let mut f = std::fs::File::create(&tmp)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            f.write_all(&raw_blob)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            f.sync_all()
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            std::fs::rename(&tmp, &snap_path)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;
            Ok::<(), StorageError<NodeId>>(())
        })
        .await
        .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))??;

        Self::persist_full_snapshot_state(Arc::clone(&self.db), data.clone(), snap_meta_bytes)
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
            if !snap_path.exists() {
                return Ok(None);
            }
            let blob = std::fs::read(&snap_path)
                .map_err(|e| io_err(ErrorSubject::Snapshot(None), ErrorVerb::Read, e))?;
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
        let g = self.inner.read().unwrap();
        let mut expired = Vec::new();
        for b in alive {
            match g.get(&b.broker_id) {
                Some(&(inc, last)) if inc == b.incarnation_id => {
                    if now.saturating_duration_since(last) > lease_ttl {
                        expired.push((b.broker_id, b.incarnation_id));
                    }
                }
                _ => {
                    // Never seen since takeover -> treat as expired if already past grace.
                    expired.push((b.broker_id, b.incarnation_id));
                }
            }
        }
        expired
    }
}

/// Authenticated JSON-over-TCP wire envelope for internal Raft RPCs & 1-hop leader forwarding.
#[derive(Debug, Serialize, Deserialize)]
enum RaftRpcReq {
    AppendEntries {
        token: String,
        req: AppendEntriesRequest<TypeConfig>,
    },
    Vote {
        token: String,
        req: VoteRequest<NodeId>,
    },
    InstallSnapshot {
        token: String,
        req: InstallSnapshotRequest<TypeConfig>,
    },
    ClientWrite {
        token: String,
        cmd: MetaCommand,
    },
    Heartbeat {
        token: String,
        broker_id: i32,
        incarnation_id: u64,
    },
    GetState {
        token: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
enum RaftRpcResp {
    AppendEntries(std::result::Result<AppendEntriesResponse<NodeId>, RaftError<NodeId>>),
    Vote(std::result::Result<VoteResponse<NodeId>, RaftError<NodeId>>),
    InstallSnapshot(
        std::result::Result<
            InstallSnapshotResponse<NodeId>,
            RaftError<NodeId, InstallSnapshotError>,
        >,
    ),
    ClientWrite(std::result::Result<MetaResponse, String>),
    Heartbeat(std::result::Result<(), String>),
    State(std::result::Result<MetaStateData, String>),
    Unauthorized,
}

async fn write_framed_json<T: Serialize>(stream: &mut TcpStream, msg: &T) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    if payload.len() > MAX_RAFT_FRAME_BYTES {
        anyhow::bail!("raft RPC frame {} exceeds 16 MiB cap", payload.len());
    }
    let len = payload.len() as u32;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    Ok(())
}

async fn read_framed_json<T: for<'de> Deserialize<'de>>(stream: &mut TcpStream) -> Result<T> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_RAFT_FRAME_BYTES {
        anyhow::bail!("invalid raft RPC frame length {len}");
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    Ok(serde_json::from_slice(&buf)?)
}

/// Serves incoming `openraft` TCP RPCs + 1-hop metadata write forwarding + linearizable heartbeats.
pub async fn serve_raft_rpc(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    auth_token: String,
) -> Result<()> {
    serve_raft_rpc_with_heartbeats(listener, raft, auth_token, HeartbeatTracker::default()).await
}

pub async fn serve_raft_rpc_with_heartbeats(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    serve_raft_rpc_inner(listener, raft, None, auth_token, heartbeats).await
}

/// Serves full internal Raft RPCs including read-only state snapshots for stateless Data Brokers.
pub async fn serve_raft_rpc_full(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    sm: RedbRaftStateMachine,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    serve_raft_rpc_inner(listener, raft, Some(sm), auth_token, heartbeats).await
}

/// Lightweight persistent TCP keep-alive pool for internal Raft & controller RPCs.
/// Eliminates per-RPC TCP 3-way handshake overhead while transparently reconnecting
/// on stale/reset sockets.
#[derive(Clone, Default)]
struct RpcConnPool {
    idle: Arc<std::sync::Mutex<HashMap<String, Vec<TcpStream>>>>,
}

impl RpcConnPool {
    async fn call(&self, addr: &str, req: &RaftRpcReq, timeout: Duration) -> Result<RaftRpcResp> {
        let pooled = {
            let mut g = self.idle.lock().unwrap();
            g.get_mut(addr).and_then(Vec::pop)
        };
        if let Some(mut stream) = pooled {
            let attempt = tokio::time::timeout(timeout, async {
                write_framed_json(&mut stream, req).await?;
                read_framed_json(&mut stream).await
            })
            .await;
            if let Ok(Ok(resp)) = attempt
                && !matches!(
                    resp,
                    RaftRpcResp::AppendEntries(Err(_))
                        | RaftRpcResp::Vote(Err(_))
                        | RaftRpcResp::InstallSnapshot(Err(_))
                )
            {
                self.return_conn(addr, stream);
                return Ok(resp);
            }
            // Pooled socket closed or stale peer returned a Raft error; reconnect below.
        }
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow::anyhow!("RPC connect timeout to {addr}"))??;
        let _ = stream.set_nodelay(true);
        let resp = tokio::time::timeout(timeout, async {
            write_framed_json(&mut stream, req).await?;
            read_framed_json(&mut stream).await
        })
        .await
        .map_err(|_| anyhow::anyhow!("RPC timeout to {addr}"))??;
        if !matches!(
            resp,
            RaftRpcResp::AppendEntries(Err(_))
                | RaftRpcResp::Vote(Err(_))
                | RaftRpcResp::InstallSnapshot(Err(_))
        ) {
            self.return_conn(addr, stream);
        }
        Ok(resp)
    }

    fn return_conn(&self, addr: &str, stream: TcpStream) {
        let mut g = self.idle.lock().unwrap();
        let vec = g.entry(addr.to_string()).or_default();
        if vec.len() < 4 {
            vec.push(stream);
        }
    }
}

async fn serve_raft_rpc_inner(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    sm: Option<RedbRaftStateMachine>,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    loop {
        let (mut stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let raft = raft.clone();
        let sm = sm.clone();
        let expected_token = auth_token.clone();
        let hb = heartbeats.clone();
        tokio::spawn(async move {
            let res: Result<()> = async {
                // Persistent keep-alive loop: serves multiple framed RPCs per TCP connection
                // and exits cleanly on peer EOF or 60s idle timeout.
                loop {
                    let req: RaftRpcReq = match tokio::time::timeout(
                        Duration::from_secs(60),
                        read_framed_json(&mut stream),
                    )
                    .await
                    {
                        Ok(Ok(r)) => r,
                        Ok(Err(_)) | Err(_) => break,
                    };
                    let resp = match req {
                        RaftRpcReq::AppendEntries { token, req } => {
                            if token != expected_token {
                                RaftRpcResp::Unauthorized
                            } else {
                                RaftRpcResp::AppendEntries(raft.append_entries(req).await)
                            }
                        }
                        RaftRpcReq::Vote { token, req } => {
                            if token != expected_token {
                                RaftRpcResp::Unauthorized
                            } else {
                                RaftRpcResp::Vote(raft.vote(req).await)
                            }
                        }
                        RaftRpcReq::InstallSnapshot { token, req } => {
                            if token != expected_token {
                                RaftRpcResp::Unauthorized
                            } else {
                                RaftRpcResp::InstallSnapshot(raft.install_snapshot(req).await)
                            }
                        }
                        RaftRpcReq::ClientWrite { token, cmd } => {
                            if token != expected_token {
                                RaftRpcResp::Unauthorized
                            } else {
                                match raft.client_write(cmd).await {
                                    Ok(r) => RaftRpcResp::ClientWrite(Ok(r.data)),
                                    Err(e) => RaftRpcResp::ClientWrite(Err(e.to_string())),
                                }
                            }
                        }
                        RaftRpcReq::Heartbeat {
                            token,
                            broker_id,
                            incarnation_id,
                        } => {
                            if token != expected_token {
                                RaftRpcResp::Unauthorized
                            } else {
                                // Verify Raft leader still holds quorum before renewing broker lease.
                                match raft.ensure_linearizable().await {
                                    Ok(_) => {
                                        hb.record(broker_id, incarnation_id);
                                        RaftRpcResp::Heartbeat(Ok(()))
                                    }
                                    Err(e) => RaftRpcResp::Heartbeat(Err(e.to_string())),
                                }
                            }
                        }
                        RaftRpcReq::GetState { token } => {
                            if token != expected_token {
                                RaftRpcResp::Unauthorized
                            } else if let Some(ref sm) = sm {
                                RaftRpcResp::State(Ok(sm.snapshot_data()))
                            } else {
                                RaftRpcResp::State(Err(
                                    "state snapshots disabled on this Raft RPC listener"
                                        .to_string(),
                                ))
                            }
                        }
                    };
                    let is_fatal = matches!(
                        resp,
                        RaftRpcResp::AppendEntries(Err(RaftError::Fatal(_)))
                            | RaftRpcResp::Vote(Err(RaftError::Fatal(_)))
                            | RaftRpcResp::InstallSnapshot(Err(RaftError::Fatal(_)))
                    );
                    write_framed_json(&mut stream, &resp).await?;
                    if is_fatal {
                        break;
                    }
                }
                Ok(())
            }
            .await;
            if let Err(e) = res {
                debug!(%peer, error = %e, "raft RPC connection error");
            }
        });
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

    async fn forward_write(&self, leader_id: NodeId, cmd: MetaCommand) -> Result<MetaResponse> {
        let addr = self
            .peers
            .get(&leader_id)
            .ok_or_else(|| anyhow::anyhow!("unknown raft leader node {leader_id}"))?;
        let req = RaftRpcReq::ClientWrite {
            token: self.auth_token.clone(),
            cmd,
        };
        let resp: RaftRpcResp = self.pool.call(addr, &req, Duration::from_secs(5)).await?;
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
        self.write_async(MetaCommand::RegisterBroker(BrokerInfo {
            broker_id: self.broker_id,
            incarnation_id: self.incarnation_id,
            advertised_host,
            advertised_port,
            raft_addr,
            alive: true,
        }))
        .await?;
        *self.local_lease_until.write().unwrap() = Instant::now() + self.local_lease_ttl;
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
            self.raft
                .ensure_linearizable()
                .await
                .map_err(|e| anyhow::anyhow!("linearizable check failed: {e}"))?;
            self.heartbeats.record(self.broker_id, self.incarnation_id);
        } else {
            let addr = self
                .peers
                .get(&leader)
                .ok_or_else(|| anyhow::anyhow!("unknown raft leader {leader}"))?;
            let req = RaftRpcReq::Heartbeat {
                token: self.auth_token.clone(),
                broker_id: self.broker_id,
                incarnation_id: self.incarnation_id,
            };
            let resp: RaftRpcResp = self.pool.call(addr, &req, Duration::from_secs(2)).await?;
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
            let mut was_leader = false;
            loop {
                ticker.tick().await;
                if let Err(e) = store.send_heartbeat_once().await {
                    debug!(broker_id = store.broker_id, error = %e, "broker heartbeat failed");
                }
                let is_leader =
                    store.raft.metrics().borrow().current_leader == Some(store.broker_id as NodeId);
                if is_leader {
                    let alive = store.sm.list_alive_brokers();
                    if !was_leader {
                        // Newly elected Raft leader waits a full lease_ttl before reaping.
                        store.heartbeats.reset_all_alive(&alive);
                        was_leader = true;
                        continue;
                    }
                    let expired = store
                        .heartbeats
                        .expired_brokers(&alive, store.leader_lease_ttl);
                    for (dead_id, inc) in expired {
                        if dead_id == store.broker_id {
                            continue;
                        }
                        info!(
                            dead_broker_id = dead_id,
                            incarnation_id = inc,
                            "marking silent broker DEAD and reassigning partitions"
                        );
                        if let Err(e) = store
                            .write_async(MetaCommand::MarkBrokerDead {
                                broker_id: dead_id,
                                incarnation_id: inc,
                            })
                            .await
                        {
                            warn!(dead_broker_id = dead_id, error = %e, "failed to mark broker dead");
                        }
                    }
                } else {
                    was_leader = false;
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

/// Pure stateless Data Broker `ClusterMeta` client that talks to a fixed 3-node Raft
/// Metadata Controller over authenticated TCP without running Raft or holding any
/// local `redb` state. Supports instant elastic scale-out (`RegisterBroker` +
/// `RebalancePartitions`) and graceful scale-in (`DrainBroker`).
#[derive(Clone)]
pub struct StatelessClusterMetaStore {
    broker_id: i32,
    incarnation_id: u64,
    controllers: Arc<Vec<String>>,
    leader_idx: Arc<AtomicUsize>,
    auth_token: String,
    cache: Arc<RwLock<MetaStateData>>,
    local_lease_until: Arc<RwLock<Instant>>,
    local_lease_ttl: Duration,
    pool: RpcConnPool,
}

impl StatelessClusterMetaStore {
    pub fn new(
        broker_id: i32,
        incarnation_id: u64,
        controllers: Vec<String>,
        auth_token: String,
        local_lease_ttl: Duration,
    ) -> Result<Self> {
        if controllers.is_empty() {
            anyhow::bail!("--controller-addrs must specify at least one Raft controller address");
        }
        Ok(Self {
            broker_id,
            incarnation_id,
            controllers: Arc::new(controllers),
            leader_idx: Arc::new(AtomicUsize::new(0)),
            auth_token,
            cache: Arc::new(RwLock::new(MetaStateData::default())),
            local_lease_until: Arc::new(RwLock::new(Instant::now())),
            local_lease_ttl,
            pool: RpcConnPool::default(),
        })
    }

    async fn rpc_call(
        &self,
        addr: &str,
        req: &RaftRpcReq,
        timeout: Duration,
    ) -> Result<RaftRpcResp> {
        self.pool.call(addr, req, timeout).await
    }

    /// Sends a Raft metadata write to the cached leader, transparently failing over
    /// across all configured controller addresses if leadership moved or a node is down.
    pub async fn write_async(&self, cmd: MetaCommand) -> Result<MetaResponse> {
        let n = self.controllers.len();
        let mut last_err = anyhow::anyhow!("no Raft controller available");
        for round in 0..3 {
            let start = self.leader_idx.load(Ordering::Relaxed) % n;
            for offset in 0..n {
                let idx = (start + offset) % n;
                let addr = &self.controllers[idx];
                let req = RaftRpcReq::ClientWrite {
                    token: self.auth_token.clone(),
                    cmd: cmd.clone(),
                };
                match self.rpc_call(addr, &req, Duration::from_secs(5)).await {
                    Ok(RaftRpcResp::ClientWrite(Ok(resp))) => {
                        self.leader_idx.store(idx, Ordering::Relaxed);
                        return Ok(resp);
                    }
                    Ok(RaftRpcResp::ClientWrite(Err(e))) => {
                        last_err = anyhow::anyhow!("controller {addr} rejected write: {e}");
                    }
                    Ok(RaftRpcResp::Unauthorized) => {
                        anyhow::bail!("controller {addr} rejected auth token (Unauthorized)");
                    }
                    Ok(_) => {
                        last_err = anyhow::anyhow!("unexpected response from controller {addr}");
                    }
                    Err(e) => {
                        last_err = e;
                    }
                }
            }
            if round < 2 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Err(last_err)
    }

    /// Fetches the latest replicated `MetaStateData` snapshot from a controller.
    pub async fn refresh_state_async(&self) -> Result<()> {
        let n = self.controllers.len();
        let start = self.leader_idx.load(Ordering::Relaxed) % n;
        let mut last_err = anyhow::anyhow!("no Raft controller reachable for GetState");
        for offset in 0..n {
            let idx = (start + offset) % n;
            let addr = &self.controllers[idx];
            let req = RaftRpcReq::GetState {
                token: self.auth_token.clone(),
            };
            match self.rpc_call(addr, &req, Duration::from_secs(3)).await {
                Ok(RaftRpcResp::State(Ok(state))) => {
                    *self.cache.write().unwrap() = state;
                    return Ok(());
                }
                Ok(RaftRpcResp::State(Err(e))) => {
                    last_err = anyhow::anyhow!("controller {addr} GetState error: {e}");
                }
                Ok(RaftRpcResp::Unauthorized) => {
                    anyhow::bail!("controller {addr} rejected auth token (Unauthorized)");
                }
                Ok(_) => {
                    last_err = anyhow::anyhow!("unexpected GetState response from {addr}");
                }
                Err(e) => {
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    fn write_blocking(&self, cmd: MetaCommand) -> Result<MetaResponse> {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(self.write_async(cmd))
        })
    }

    fn refresh_state_blocking(&self) {
        let _ = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(self.refresh_state_async())
        });
    }

    /// Registers this stateless broker with the Raft Controller, optionally triggering
    /// minimal-disruption partition rebalancing, and primes the local metadata cache.
    pub async fn register_self(
        &self,
        advertised_host: String,
        advertised_port: i32,
        rebalance_on_join: bool,
    ) -> Result<()> {
        self.write_async(MetaCommand::RegisterBroker(BrokerInfo {
            broker_id: self.broker_id,
            incarnation_id: self.incarnation_id,
            advertised_host,
            advertised_port,
            raft_addr: String::new(),
            alive: true,
        }))
        .await?;
        if rebalance_on_join {
            let _ = self.write_async(MetaCommand::RebalancePartitions).await?;
        }
        self.refresh_state_async().await?;
        *self.local_lease_until.write().unwrap() = Instant::now() + self.local_lease_ttl;
        Ok(())
    }

    /// Gracefully drains this stateless broker on shutdown, immediately handing off
    /// its partitions to the least-loaded surviving brokers and fencing local writes.
    pub async fn drain_self(&self) -> Result<()> {
        *self.local_lease_until.write().unwrap() = Instant::now();
        self.write_async(MetaCommand::DrainBroker {
            broker_id: self.broker_id,
            incarnation_id: self.incarnation_id,
        })
        .await?;
        Ok(())
    }

    /// Sends a linearizable heartbeat to the Raft leader (renewing the local lease
    /// anchored at send time) and refreshes the in-memory metadata cache.
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let t_send = Instant::now();
        let n = self.controllers.len();
        let start = self.leader_idx.load(Ordering::Relaxed) % n;
        let mut last_err = anyhow::anyhow!("no Raft leader for stateless heartbeat");
        let mut renewed = false;
        for offset in 0..n {
            let idx = (start + offset) % n;
            let addr = &self.controllers[idx];
            let req = RaftRpcReq::Heartbeat {
                token: self.auth_token.clone(),
                broker_id: self.broker_id,
                incarnation_id: self.incarnation_id,
            };
            match self.rpc_call(addr, &req, Duration::from_secs(2)).await {
                Ok(RaftRpcResp::Heartbeat(Ok(()))) => {
                    self.leader_idx.store(idx, Ordering::Relaxed);
                    renewed = true;
                    break;
                }
                Ok(RaftRpcResp::Heartbeat(Err(e))) => {
                    last_err = anyhow::anyhow!("controller {addr} rejected heartbeat: {e}");
                }
                Ok(RaftRpcResp::Unauthorized) => {
                    anyhow::bail!("controller {addr} rejected auth token (Unauthorized)");
                }
                Ok(_) => {
                    last_err = anyhow::anyhow!("unexpected heartbeat response from {addr}");
                }
                Err(e) => {
                    last_err = e;
                }
            }
        }
        if !renewed {
            return Err(last_err);
        }
        *self.local_lease_until.write().unwrap() = t_send + self.local_lease_ttl;
        let _ = self.refresh_state_async().await;
        Ok(())
    }

    /// Spawns background heartbeat + metadata-cache sync loop (every 500ms).
    pub fn spawn_background_loops(&self) {
        let store = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            loop {
                ticker.tick().await;
                if let Err(e) = store.send_heartbeat_once().await {
                    debug!(
                        broker_id = store.broker_id,
                        error = %e,
                        "stateless broker heartbeat failed"
                    );
                }
            }
        });
    }
}

impl MetaStore for StatelessClusterMetaStore {
    fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool> {
        let res = match self.write_blocking(MetaCommand::CreateTopic {
            topic: topic.to_string(),
            num_partitions,
        })? {
            MetaResponse::Bool(b) => b,
            _ => anyhow::bail!("unexpected controller response for create_topic"),
        };
        self.refresh_state_blocking();
        Ok(res)
    }

    fn delete_topic(&self, topic: &str, delete_after_ms: u64) -> Result<bool> {
        let res = match self.write_blocking(MetaCommand::DeleteTopic {
            topic: topic.to_string(),
            delete_after_ms,
        })? {
            MetaResponse::Bool(b) => b,
            _ => anyhow::bail!("unexpected controller response for delete_topic"),
        };
        self.refresh_state_blocking();
        Ok(res)
    }

    fn list_topics(&self) -> Result<Vec<(String, i32)>> {
        let g = self.cache.read().unwrap();
        Ok(g.topics.iter().map(|(k, v)| (k.clone(), *v)).collect())
    }

    fn acquire_partition_lease(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
        let res = match self.write_blocking(MetaCommand::AcquirePartitionLease {
            topic: topic.to_string(),
            partition,
        })? {
            MetaResponse::PartitionMeta(m) => m,
            _ => anyhow::bail!("unexpected controller response for acquire_partition_lease"),
        };
        self.refresh_state_blocking();
        Ok(res)
    }

    fn get_partition_meta(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
        let g = self.cache.read().unwrap();
        Ok(g.partitions
            .get(&MetaStateData::part_key(topic, partition))
            .cloned()
            .unwrap_or_default())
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
        let out = match self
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
                "unexpected controller response for commit_streamset"
            ))),
        };
        if out.is_ok() {
            self.refresh_state_blocking();
        }
        out
    }

    fn next_streamset_id(&self) -> Result<u64> {
        match self.write_blocking(MetaCommand::NextStreamsetId)? {
            MetaResponse::StreamsetId(id) => Ok(id),
            _ => anyhow::bail!("unexpected controller response for next_streamset_id"),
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
        self.refresh_state_blocking();
        Ok(())
    }

    fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<i64>> {
        let g = self.cache.read().unwrap();
        Ok(g.consumer_offsets
            .get(&MetaStateData::offset_key(group_id, topic, partition))
            .copied())
    }
}

impl ClusterMeta for StatelessClusterMetaStore {
    fn broker_id(&self) -> i32 {
        self.broker_id
    }

    fn is_local_lease_valid(&self) -> bool {
        Instant::now() < *self.local_lease_until.read().unwrap()
    }

    fn is_raft_leader(&self) -> bool {
        false
    }

    fn list_alive_brokers(&self) -> Vec<BrokerInfo> {
        let g = self.cache.read().unwrap();
        g.brokers.values().filter(|b| b.alive).cloned().collect()
    }

    fn partition_meta(&self, topic: &str, partition: i32) -> PartitionMeta {
        let g = self.cache.read().unwrap();
        g.partitions
            .get(&MetaStateData::part_key(topic, partition))
            .cloned()
            .unwrap_or_default()
    }
}

/// `openraft` TCP network factory using bounded JSON frames + shared-secret auth.
#[derive(Clone)]
pub struct TcpRaftNetworkFactory {
    auth_token: String,
    pool: RpcConnPool,
}

impl TcpRaftNetworkFactory {
    pub fn new(auth_token: impl Into<String>) -> Self {
        Self {
            auth_token: auth_token.into(),
            pool: RpcConnPool::default(),
        }
    }
}

pub struct TcpRaftNetwork {
    addr: String,
    auth_token: String,
    pool: RpcConnPool,
}

impl TcpRaftNetwork {
    async fn call(&self, req: &RaftRpcReq, timeout: Duration) -> Result<RaftRpcResp> {
        self.pool.call(&self.addr, req, timeout).await
    }
}

impl RaftNetworkFactory<TypeConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetwork;

    async fn new_client(&mut self, _target: NodeId, node: &BasicNode) -> Self::Network {
        TcpRaftNetwork {
            addr: node.addr.clone(),
            auth_token: self.auth_token.clone(),
            pool: self.pool.clone(),
        }
    }
}

impl RaftNetwork<TypeConfig> for TcpRaftNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        AppendEntriesResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId>>,
    > {
        let req = RaftRpcReq::AppendEntries {
            token: self.auth_token.clone(),
            req: rpc,
        };
        match self.call(&req, Duration::from_secs(2)).await {
            Ok(RaftRpcResp::AppendEntries(Ok(r))) => Ok(r),
            Ok(RaftRpcResp::AppendEntries(Err(e))) => Err(RPCError::RemoteError(
                openraft::error::RemoteError::new(0, e),
            )),
            Ok(_) => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unauthorized or unexpected raft response"),
            ))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(e.to_string()),
            ))),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        let req = RaftRpcReq::InstallSnapshot {
            token: self.auth_token.clone(),
            req: rpc,
        };
        match self.call(&req, Duration::from_secs(15)).await {
            Ok(RaftRpcResp::InstallSnapshot(Ok(r))) => Ok(r),
            Ok(RaftRpcResp::InstallSnapshot(Err(e))) => Err(RPCError::RemoteError(
                openraft::error::RemoteError::new(0, e),
            )),
            Ok(_) => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unauthorized or unexpected snapshot response"),
            ))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(e.to_string()),
            ))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> std::result::Result<VoteResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>>
    {
        let req = RaftRpcReq::Vote {
            token: self.auth_token.clone(),
            req: rpc,
        };
        match self.call(&req, Duration::from_secs(2)).await {
            Ok(RaftRpcResp::Vote(Ok(r))) => Ok(r),
            Ok(RaftRpcResp::Vote(Err(e))) => Err(RPCError::RemoteError(
                openraft::error::RemoteError::new(0, e),
            )),
            Ok(_) => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unauthorized or unexpected vote response"),
            ))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(e.to_string()),
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::SegmentEntry;
    use crate::raft_meta::{MetaCommand, RaftSegmentCommit};
    use openraft::Config;
    use std::collections::BTreeMap;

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
}
