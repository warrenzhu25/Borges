//! Partition log, in-memory tail cache, and shared object-storage tiering.
//!
//! Each partition is owned by an independent lock-free actor task (`PartitionHandle`),
//! preserving shared-nothing semantics on top of Tokio. Hot reads hit the in-memory
//! tail cache; cold reads (and freshly taken-over stateless brokers) perform byte-range
//! reads directly from `ObjectStore` using `MetaStore` segment pointers.

#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

#[cfg(test)]
#[deny(clippy::disallowed_types, clippy::disallowed_methods)]
mod bmc;
pub mod chaos;
#[cfg(test)]
mod dst;
pub mod meta;
#[deny(clippy::disallowed_types, clippy::disallowed_methods)]
pub mod raft_meta;
pub mod raft_persistent;
pub mod raft_rpc;
pub mod stateless_meta;
pub mod streamset;
#[cfg(test)]
#[deny(clippy::disallowed_types, clippy::disallowed_methods)]
mod sync_dst;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use borges_proto::{inspect_record_batch_meta, patch_record_batch_offsets};
use borges_wal::{WalAppendResult, WalBackend};
use bytes::{BufMut, Bytes, BytesMut};
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use tokio::sync::{RwLock, Semaphore, mpsc, oneshot, watch};

pub use meta::{
    MetaError, MetaStore, PartitionMeta, ProducerSeqState, PruneSegmentEntry, RedbMetaStore,
    SegmentCommit, SegmentEntry, TopicConfig,
};
pub use raft_meta::{BrokerInfo, NodeId, TypeConfig};
pub use raft_persistent::{
    ClusterMeta, HeartbeatTracker, NetworkRaftMetaStore, RedbRaftLogStore, RedbRaftStateMachine,
    StatelessClusterMetaStore, TcpRaftNetworkFactory, raft_add_learner_rpc,
    raft_change_membership_rpc, raft_replace_controller_rpc, serve_raft_rpc_full,
    serve_raft_rpc_with_heartbeats,
};
pub use raft_rpc::{
    RaftMtlsConfig, load_raft_mtls, raft_replace_controller_rpc_with_mtls,
    serve_raft_rpc_full_with_mtls,
};
pub use streamset::{
    FlushStats, GcStats, OrphanSweepStats, PendingBatch, StreamsetConfig, StreamsetFlusher,
    run_orphan_s3_sweeper_once, run_streamset_gc_once,
};

/// Controls the durability boundary at which `Produce` acknowledges clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AckMode {
    /// **S3 (`--ack s3`)**: zero local WAL I/O; ACKs only after S3 PUT +
    /// Raft/MetaStore commit (RPO=0, truly stateless broker).
    #[default]
    S3,
    /// **WAL (`--ack wal`)**: ACKs immediately after local WAL sync and
    /// uploads to S3 asynchronously (2–5ms latency; single-node disk loss
    /// before S3 flush can lose unflushed tail).
    Wal,
}

/// Pluggable cold-tier reader (implemented by `borges-lakehouse`) so a Kafka `Fetch`
/// can transparently replay historical records from Parquet after raw Streamset
/// log objects are garbage-collected.
pub trait ColdReader: Send + Sync {
    fn cold_fetch<'a>(
        &'a self,
        topic: &'a str,
        partition: i32,
        fetch_offset: i64,
        max_bytes: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>>;
}

/// Default per-partition in-memory `TailCache` budget (4 MiB) when shared
/// object storage is enabled.
pub const DEFAULT_TAIL_CACHE_BYTES: usize = 4 * 1024 * 1024;

/// Per-partition `TailCache` cap when running in WAL-only mode without object
/// storage tiering (32 MiB per partition, further bounded by `MAX_GLOBAL_TAIL_CACHE_BYTES`).
const WAL_ONLY_TAIL_CACHE_BYTES: usize = 32 * 1024 * 1024;

/// Process-wide cap on hot `TailCache` across all partitions (512 MiB) so
/// sustained WAL-only workloads or 10,000+ partitions never grow RSS unboundedly.
const MAX_GLOBAL_TAIL_CACHE_BYTES: usize = 512 * 1024 * 1024;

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

/// Magic header identifying a self-describing storage WAL envelope:
/// `[magic:4][topic_len:2][partition:4][base_offset:8][end_offset:8][topic][payload]`
const STORAGE_WAL_ENVELOPE_MAGIC: u32 = 0xB06E_5E01;
const STORAGE_WAL_ENVELOPE_FIXED_LEN: usize = 26;

#[derive(Debug, Clone)]
pub struct RecoveredWalBatch {
    pub topic: String,
    pub partition: i32,
    pub base_offset: i64,
    pub end_offset: i64,
    pub payload: Bytes,
}

type PreparedProduce = (
    i64,
    i64,
    Bytes,
    Option<(i64, ProducerSeqState)>,
    oneshot::Sender<Result<ProduceResult>>,
);

fn encode_wal_envelope(
    topic: &str,
    partition: i32,
    base_offset: i64,
    end_offset: i64,
    payloads: &[PreparedProduce],
    total_payload_bytes: usize,
) -> Bytes {
    let tbytes = topic.as_bytes();
    let mut buf = BytesMut::with_capacity(
        STORAGE_WAL_ENVELOPE_FIXED_LEN + tbytes.len() + total_payload_bytes,
    );
    buf.put_u32_le(STORAGE_WAL_ENVELOPE_MAGIC);
    buf.put_u16_le(tbytes.len() as u16);
    buf.put_i32_le(partition);
    buf.put_i64_le(base_offset);
    buf.put_i64_le(end_offset);
    buf.put_slice(tbytes);
    for (_, _, patched, _, _) in payloads {
        buf.put_slice(patched);
    }
    buf.freeze()
}

/// Decodes a self-describing storage WAL envelope written by `partition_actor_loop`.
pub fn decode_wal_envelope(frame: &Bytes) -> Option<RecoveredWalBatch> {
    if frame.len() < STORAGE_WAL_ENVELOPE_FIXED_LEN {
        return None;
    }
    let magic = u32::from_le_bytes(frame[0..4].try_into().ok()?);
    if magic != STORAGE_WAL_ENVELOPE_MAGIC {
        return None;
    }
    let topic_len = u16::from_le_bytes(frame[4..6].try_into().ok()?) as usize;
    let partition = i32::from_le_bytes(frame[6..10].try_into().ok()?);
    let base_offset = i64::from_le_bytes(frame[10..18].try_into().ok()?);
    let end_offset = i64::from_le_bytes(frame[18..26].try_into().ok()?);
    let header_end = STORAGE_WAL_ENVELOPE_FIXED_LEN + topic_len;
    if frame.len() < header_end || end_offset <= base_offset {
        return None;
    }
    let topic = std::str::from_utf8(&frame[STORAGE_WAL_ENVELOPE_FIXED_LEN..header_end])
        .ok()?
        .to_string();
    let payload = frame.slice(header_end..);
    Some(RecoveredWalBatch {
        topic,
        partition,
        base_offset,
        end_offset,
        payload,
    })
}

enum PartitionCmd {
    Produce {
        raw_records: Bytes,
        reply: oneshot::Sender<Result<ProduceResult>>,
    },
    RecoverBatch {
        base_offset: i64,
        end_offset: i64,
        payload: Bytes,
        reply: oneshot::Sender<()>,
    },
    PlanFetch {
        fetch_offset: i64,
        max_bytes: usize,
        reply: oneshot::Sender<FetchPlan>,
    },
}

enum FetchPlan {
    /// Request satisfied entirely from in-memory `TailCache` (or empty) without S3 I/O.
    Hot(FetchResult),
    /// Request precedes `tail_start`; execute warm S3 / cold Parquet I/O OUTSIDE `PartitionActor`
    /// so cold reads NEVER head-of-line block concurrent `Produce` or hot `Fetch` requests.
    Cold {
        high_watermark: i64,
        tail_start: i64,
        tail_batches: Vec<StoredBatch>,
    },
}

#[derive(Clone, Debug)]
enum SingleflightErr {
    NotFound,
    Other(String),
}

type SingleflightRx = watch::Receiver<Option<std::result::Result<Bytes, SingleflightErr>>>;

/// Broker-wide singleflight deduplicator + concurrency limiter for S3 `get_range` calls.
/// Prevents thundering-herd S3 GET storms when multiple consumer groups simultaneously
/// hit cold segments on a freshly scaled-out stateless broker.
struct S3Singleflight {
    in_flight: std::sync::Mutex<HashMap<WarmCacheKey, SingleflightRx>>,
    sem: Arc<Semaphore>,
}

impl S3Singleflight {
    fn new(max_concurrent_gets: usize) -> Self {
        Self {
            in_flight: std::sync::Mutex::new(HashMap::new()),
            sem: Arc::new(Semaphore::new(max_concurrent_gets.max(1))),
        }
    }

    async fn get_range_dedup(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: WarmCacheKey,
    ) -> std::result::Result<Bytes, SingleflightErr> {
        enum Role {
            Leader(watch::Sender<Option<std::result::Result<Bytes, SingleflightErr>>>),
            Follower(SingleflightRx),
        }
        let role = {
            let mut g = self.in_flight.lock().unwrap();
            if let Some(rx) = g.get(&key) {
                Role::Follower(rx.clone())
            } else {
                let (tx, rx) = watch::channel(None);
                g.insert(key.clone(), rx);
                Role::Leader(tx)
            }
        };
        match role {
            Role::Follower(mut rx) => {
                let _ = rx.wait_for(|v| v.is_some()).await;
                rx.borrow()
                    .clone()
                    .unwrap_or(Err(SingleflightErr::Other("singleflight dropped".into())))
            }
            Role::Leader(tx) => {
                // RAII guard ensures `key` is ALWAYS removed from `in_flight` even if this
                // leader future is cancelled/dropped mid-await (e.g. client disconnect) or panics,
                // preventing permanent singleflight poisoning.
                struct InFlightGuard<'a> {
                    map: &'a std::sync::Mutex<HashMap<WarmCacheKey, SingleflightRx>>,
                    key: Option<WarmCacheKey>,
                }
                impl Drop for InFlightGuard<'_> {
                    fn drop(&mut self) {
                        if let Some(k) = self.key.take()
                            && let Ok(mut g) = self.map.lock()
                        {
                            g.remove(&k);
                        }
                    }
                }
                let mut guard = InFlightGuard {
                    map: &self.in_flight,
                    key: Some(key.clone()),
                };
                let res = {
                    let _permit =
                        self.sem.acquire().await.map_err(|_| {
                            SingleflightErr::Other("s3 get semaphore closed".into())
                        })?;
                    let path = ObjectPath::from(key.0.as_str());
                    let range = key.1..(key.1 + key.2);
                    match store.get_range(&path, range).await {
                        Ok(b) => Ok(b),
                        Err(object_store::Error::NotFound { .. }) => Err(SingleflightErr::NotFound),
                        Err(e) => Err(SingleflightErr::Other(e.to_string())),
                    }
                };
                if let Some(k) = guard.key.take() {
                    let mut g = self.in_flight.lock().unwrap();
                    g.remove(&k);
                }
                let _ = tx.send(Some(res.clone()));
                res
            }
        }
    }
}

/// Lock-free handle to a single partition actor.
#[derive(Clone)]
pub struct PartitionHandle {
    topic: Arc<str>,
    partition: i32,
    tx: mpsc::Sender<PartitionCmd>,
    /// Live high-watermark watch channel for zero-lost-wakeup Fetch long-polling.
    hwm_rx: watch::Receiver<i64>,
    /// Earliest offset still retained in this partition's in-memory `TailCache`.
    tail_start_offset: Arc<std::sync::atomic::AtomicI64>,
    /// Partition `lease_epoch` at the time this handle was spawned; used to detect
    /// ownership bounce-back (`B1 -> B4 -> B1`) and invalidate stale local handles.
    lease_epoch: u64,
    object_store: Option<Arc<dyn ObjectStore>>,
    meta_store: Option<Arc<dyn MetaStore>>,
    cold_reader: Option<Arc<dyn ColdReader>>,
    warm_cache: Arc<std::sync::Mutex<WarmSegmentCache>>,
    singleflight: Arc<S3Singleflight>,
}

impl PartitionHandle {
    #[allow(clippy::too_many_arguments)]
    fn spawn(
        topic: String,
        partition: i32,
        initial_meta: PartitionMeta,
        wal: WalBackend,
        object_store: Option<Arc<dyn ObjectStore>>,
        meta_store: Option<Arc<dyn MetaStore>>,
        flusher: Option<StreamsetFlusher>,
        cold_reader: Option<Arc<dyn ColdReader>>,
        max_tail_cache_bytes: usize,
        tail_cache_global_bytes: Arc<AtomicUsize>,
        warm_cache: Arc<std::sync::Mutex<WarmSegmentCache>>,
        singleflight: Arc<S3Singleflight>,
        ack_mode: AckMode,
    ) -> Self {
        let (tx, rx) = mpsc::channel(1024);
        let (hwm_tx, hwm_rx) = watch::channel(initial_meta.next_offset);
        let tail_start_offset = Arc::new(std::sync::atomic::AtomicI64::new(
            initial_meta.log_start_offset,
        ));
        let lease_epoch = initial_meta.lease_epoch;
        let topic_arc: Arc<str> = Arc::from(topic.as_str());
        tokio::spawn(partition_actor_loop(
            topic,
            partition,
            initial_meta,
            wal,
            meta_store.clone(),
            flusher,
            max_tail_cache_bytes,
            tail_cache_global_bytes,
            ack_mode,
            hwm_tx,
            Arc::clone(&tail_start_offset),
            rx,
        ));
        Self {
            topic: topic_arc,
            partition,
            tx,
            hwm_rx,
            tail_start_offset,
            lease_epoch,
            object_store,
            meta_store,
            cold_reader,
            warm_cache,
            singleflight,
        }
    }

    /// Returns the partition's current high-watermark without touching the actor mailbox.
    #[inline]
    pub fn high_watermark(&self) -> i64 {
        *self.hwm_rx.borrow()
    }

    /// Returns this handle's acquired partition lease epoch.
    #[inline]
    pub fn lease_epoch(&self) -> u64 {
        self.lease_epoch
    }

    /// Returns the monotonic logical lower offset boundary (`log_start_offset`)
    /// advanced by retention expiry (or `TailCache` eviction in WAL-only mode).
    pub fn log_start_offset(&self) -> i64 {
        match &self.meta_store {
            Some(m) => m
                .get_partition_meta(&self.topic, self.partition)
                .map_or(0, |pm| pm.log_start_offset),
            None => self.tail_start_offset.load(Ordering::Relaxed),
        }
    }

    /// Subscribes to high-watermark updates for race-free Fetch long-polling.
    #[inline]
    pub fn subscribe_hwm(&self) -> watch::Receiver<i64> {
        self.hwm_rx.clone()
    }

    /// Enqueues a Produce batch into this partition's FIFO actor mailbox without waiting
    /// for WAL durability. Callers that invoke `enqueue_produce` in connection arrival order
    /// preserve strict per-partition ordering while allowing WAL/S3 group-commit coalescing
    /// across pipelined in-flight requests.
    pub async fn enqueue_produce(
        &self,
        raw_records: Bytes,
    ) -> Result<oneshot::Receiver<Result<ProduceResult>>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(PartitionCmd::Produce { raw_records, reply })
            .await
            .map_err(|_| anyhow::anyhow!("partition actor closed"))?;
        Ok(rx)
    }

    pub async fn produce(&self, raw_records: Bytes) -> Result<ProduceResult> {
        let rx = self.enqueue_produce(raw_records).await?;
        rx.await
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))?
    }

    pub async fn fetch(&self, fetch_offset: i64, max_bytes: usize) -> Result<FetchResult> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(PartitionCmd::PlanFetch {
                fetch_offset,
                max_bytes,
                reply,
            })
            .await
            .map_err(|_| anyhow::anyhow!("partition actor closed"))?;
        let plan = rx
            .await
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))?;
        match plan {
            FetchPlan::Hot(res) => Ok(res),
            FetchPlan::Cold {
                high_watermark,
                tail_start,
                tail_batches,
            } => {
                fetch_cold_and_merge(
                    &self.topic,
                    self.partition,
                    fetch_offset,
                    max_bytes,
                    high_watermark,
                    tail_start,
                    &tail_batches,
                    &self.warm_cache,
                    &self.singleflight,
                    self.object_store.as_ref(),
                    self.meta_store.as_ref(),
                    self.cold_reader.as_ref(),
                )
                .await
            }
        }
    }

    pub async fn list_offsets(&self, timestamp: i64) -> Result<i64> {
        self.list_offsets_detailed(timestamp)
            .await
            .map(|(off, _)| off)
    }

    /// Kafka `ListOffsets` returning `(offset, timestamp)` for:
    /// - `-2` (EARLIEST): `(log_start_offset, -1)`
    /// - `-1` (LATEST): `(high_watermark, -1)`
    /// - `-3` (MAX_TIMESTAMP, KIP-734): `(offset, max_timestamp)` of the highest-timestamp record
    /// - `>= 0` (`offsetsForTimes`): first record with `record.timestamp >= timestamp`, skipping
    ///   cold segments whose `max_timestamp_ms < timestamp` and paginating cleanly past 64 MiB.
    pub async fn list_offsets_detailed(&self, timestamp: i64) -> Result<(i64, i64)> {
        let log_start = self.log_start_offset();
        let hwm = self.high_watermark();
        if timestamp == -2 {
            return Ok((log_start, -1));
        }
        if timestamp == -1 {
            return Ok((hwm, -1));
        }
        if hwm <= log_start {
            return Ok((-1, -1));
        }

        const SCAN_CHUNK_BYTES: usize = 4 * 1024 * 1024;

        if timestamp == -3 {
            // MAX_TIMESTAMP: find the segment with the largest recorded max_timestamp_ms
            // (if any) plus the hot TailCache / trailing unflushed range.
            let mut best: Option<(i64, i64)> = None;
            let mut scan_ranges: Vec<(i64, i64)> = Vec::new();
            if let Some(pm) = self
                .meta_store
                .as_ref()
                .and_then(|m| m.get_partition_meta(&self.topic, self.partition).ok())
            {
                let mut best_seg: Option<(i64, i64, i64)> = None; // (max_ts, base, next)
                let mut last_seg_end = log_start;
                for seg in &pm.segments {
                    if seg.next_offset <= log_start {
                        continue;
                    }
                    last_seg_end = last_seg_end.max(seg.next_offset);
                    let seg_max_ts = pm
                        .segment_max_timestamps
                        .get(&seg.base_offset)
                        .copied()
                        .unwrap_or(seg.max_timestamp_ms);
                    if seg_max_ts > 0 {
                        let replace = best_seg.is_none_or(|(cur_ts, cur_base, _)| {
                            seg_max_ts > cur_ts
                                || (seg_max_ts == cur_ts && seg.base_offset < cur_base)
                        });
                        if replace {
                            best_seg = Some((seg_max_ts, seg.base_offset.max(log_start), seg.next_offset));
                        }
                    }
                }
                if let Some((_, b, e)) = best_seg {
                    scan_ranges.push((b, e.min(hwm)));
                }
                if last_seg_end < hwm {
                    scan_ranges.push((last_seg_end.max(log_start), hwm));
                }
            }
            if scan_ranges.is_empty() {
                scan_ranges.push((log_start, hwm));
            }
            for (start, end) in scan_ranges {
                let mut cursor = start;
                while cursor < end {
                    let fetched = self.fetch(cursor, SCAN_CHUNK_BYTES).await?;
                    if fetched.records.is_empty() {
                        break;
                    }
                    let decoded = borges_proto::decode_record_batches(&fetched.records)
                        .map_err(|e| anyhow::anyhow!("decoding records for ListOffsets(-3): {e}"))?;
                    if decoded.is_empty() {
                        break;
                    }
                    let mut next_cursor = cursor;
                    for rec in decoded {
                        next_cursor = next_cursor.max(rec.offset + 1);
                        if rec.offset >= start && rec.offset < end {
                            let replace = best.is_none_or(|(bo, bts)| {
                                rec.timestamp > bts || (rec.timestamp == bts && rec.offset < bo)
                            });
                            if replace {
                                best = Some((rec.offset, rec.timestamp));
                            }
                        }
                    }
                    if next_cursor <= cursor {
                        break;
                    }
                    cursor = next_cursor;
                }
            }
            return Ok(best.unwrap_or((-1, -1)));
        }

        if timestamp >= 0 {
            // Skip cold segments whose recorded max_timestamp_ms is strictly below `timestamp`.
            let mut cursor = log_start;
            if let Some(pm) = self
                .meta_store
                .as_ref()
                .and_then(|m| m.get_partition_meta(&self.topic, self.partition).ok())
            {
                for seg in &pm.segments {
                    if seg.next_offset <= cursor {
                        continue;
                    }
                    let seg_max_ts = pm
                        .segment_max_timestamps
                        .get(&seg.base_offset)
                        .copied()
                        .unwrap_or(seg.max_timestamp_ms);
                    if seg_max_ts > 0 && seg_max_ts < timestamp {
                        cursor = seg.next_offset;
                    } else {
                        break;
                    }
                }
            }
            while cursor < hwm {
                let fetched = self.fetch(cursor, SCAN_CHUNK_BYTES).await?;
                if fetched.records.is_empty() {
                    break;
                }
                let decoded = borges_proto::decode_record_batches(&fetched.records)
                    .map_err(|e| anyhow::anyhow!("decoding records for ListOffsets: {e}"))?;
                if decoded.is_empty() {
                    break;
                }
                let mut next_cursor = cursor;
                for rec in decoded {
                    next_cursor = next_cursor.max(rec.offset + 1);
                    if rec.offset >= cursor && rec.timestamp >= timestamp {
                        return Ok((rec.offset, rec.timestamp));
                    }
                }
                if next_cursor <= cursor {
                    break;
                }
                cursor = next_cursor;
            }
            return Ok((-1, -1));
        }

        Ok((hwm, -1))
    }

    async fn recover_batch(&self, base_offset: i64, end_offset: i64, payload: Bytes) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(PartitionCmd::RecoverBatch {
                base_offset,
                end_offset,
                payload,
                reply,
            })
            .await
            .map_err(|_| anyhow::anyhow!("partition actor closed"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("partition actor dropped reply"))
    }
}

/// Process-wide cap on warm-segment read-through cache across all partitions (256 MiB)
/// so 10,000+ partitions cold-reading concurrently never OOM the broker.
const MAX_GLOBAL_WARM_CACHE_BYTES: usize = 256 * 1024 * 1024;

type WarmCacheKey = (String, u64, u64);

/// Process-wide bounded FIFO warm-segment read-through cache, physically isolated from
/// hot `TailCache`. Sharing a single bounded cache across partitions avoids global
/// budget starvation (new segments evict the oldest global entry cleanly).
struct WarmSegmentCache {
    map: HashMap<WarmCacheKey, Bytes>,
    order: VecDeque<WarmCacheKey>,
    total_bytes: usize,
    max_bytes: usize,
}

impl WarmSegmentCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            total_bytes: 0,
            max_bytes,
        }
    }

    #[inline]
    fn get(&self, key: &WarmCacheKey) -> Option<Bytes> {
        self.map.get(key).cloned()
    }

    fn insert(&mut self, key: WarmCacheKey, value: Bytes) {
        if self.map.contains_key(&key) {
            return;
        }
        let len = value.len();
        if len > self.max_bytes {
            return;
        }
        while self.total_bytes + len > self.max_bytes {
            let Some(old_key) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.map.remove(&old_key) {
                self.total_bytes = self.total_bytes.saturating_sub(evicted.len());
            }
        }
        self.total_bytes += len;
        self.order.push_back(key.clone());
        self.map.insert(key, value);
    }
}

/// Concatenates byte chunks, returning the single `Bytes` zero-copy when `chunks.len() == 1`.
fn collect_chunks(mut chunks: Vec<Bytes>) -> Bytes {
    match chunks.len() {
        0 => Bytes::new(),
        1 => chunks.pop().unwrap(),
        _ => {
            let total: usize = chunks.iter().map(Bytes::len).sum();
            let mut out = BytesMut::with_capacity(total);
            for c in chunks {
                out.extend_from_slice(&c);
            }
            out.freeze()
        }
    }
}

fn evict_tail_cache(
    tail_cache: &mut VecDeque<StoredBatch>,
    tail_bytes: &mut GlobalBytesGuard,
    effective_tail_cap: usize,
    min_protected_offset: Option<i64>,
    tail_start_offset: &std::sync::atomic::AtomicI64,
) {
    while (tail_bytes.local > effective_tail_cap
        || tail_bytes.global_load() > MAX_GLOBAL_TAIL_CACHE_BYTES)
        && tail_cache.len() > 1
    {
        if let Some(flushed_wm) = min_protected_offset
            && tail_cache
                .front()
                .is_some_and(|b| b.next_offset > flushed_wm)
        {
            break;
        }
        if let Some(evicted) = tail_cache.pop_front() {
            tail_bytes.sub(evicted.payload.len());
        }
    }
    if let Some(front) = tail_cache.front() {
        tail_start_offset.store(front.base_offset, Ordering::Relaxed);
    }
}

/// Tracks a partition's contribution to the process-wide `TailCache` byte
/// counter and releases it on actor exit.
struct GlobalBytesGuard {
    global: Arc<AtomicUsize>,
    local: usize,
}

impl GlobalBytesGuard {
    fn new(global: Arc<AtomicUsize>) -> Self {
        Self { global, local: 0 }
    }

    #[inline]
    fn add(&mut self, n: usize) {
        self.local += n;
        self.global.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    fn sub(&mut self, n: usize) {
        let dec = n.min(self.local);
        self.local -= dec;
        self.global.fetch_sub(dec, Ordering::Relaxed);
    }

    #[inline]
    fn global_load(&self) -> usize {
        self.global.load(Ordering::Relaxed)
    }
}

impl Drop for GlobalBytesGuard {
    fn drop(&mut self) {
        if self.local > 0 {
            self.global.fetch_sub(self.local, Ordering::Relaxed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn partition_actor_loop(
    topic: String,
    partition: i32,
    initial_meta: PartitionMeta,
    wal: WalBackend,
    meta_store: Option<Arc<dyn MetaStore>>,
    flusher: Option<StreamsetFlusher>,
    max_tail_cache_bytes: usize,
    tail_cache_global_bytes: Arc<AtomicUsize>,
    ack_mode: AckMode,
    hwm_tx: watch::Sender<i64>,
    tail_start_offset: Arc<std::sync::atomic::AtomicI64>,
    mut rx: mpsc::Receiver<PartitionCmd>,
) {
    // Partition-local state: zero Mutex/RwLock needed.
    let lease_epoch = initial_meta.lease_epoch;
    let mut next_offset: i64 = initial_meta.next_offset;
    let mut producer_states: HashMap<i64, ProducerSeqState> =
        initial_meta.producer_states.into_iter().collect();
    let flushed_s3_offset = Arc::new(AtomicI64::new(initial_meta.next_offset));
    let mut tail_cache: VecDeque<StoredBatch> = VecDeque::new();
    let mut tail_bytes = GlobalBytesGuard::new(tail_cache_global_bytes);
    let effective_tail_cap = if flusher.is_some() {
        max_tail_cache_bytes
    } else {
        max_tail_cache_bytes.max(WAL_ONLY_TAIL_CACHE_BYTES)
    };
    let mut deferred_cmds: VecDeque<PartitionCmd> = VecDeque::new();
    // Reusable scratch vectors across Produce iterations to avoid per-batch heap allocs.
    let mut batch_cmds: Vec<(Bytes, oneshot::Sender<Result<ProduceResult>>)> =
        Vec::with_capacity(32);
    let mut prepared: Vec<PreparedProduce> = Vec::with_capacity(32);

    loop {
        let cmd = if let Some(c) = deferred_cmds.pop_front() {
            c
        } else {
            match rx.recv().await {
                Some(c) => c,
                None => break,
            }
        };
        match cmd {
            PartitionCmd::Produce { raw_records, reply } => {
                // Coalesce pipelined in-flight Produce requests queued for this partition
                // into a single WAL append while preserving strict per-partition FIFO order.
                const MAX_PART_COALESCE: usize = 32;
                batch_cmds.clear();
                batch_cmds.push((raw_records, reply));
                let mut saw_non_produce = false;
                while batch_cmds.len() < MAX_PART_COALESCE {
                    match rx.try_recv() {
                        Ok(PartitionCmd::Produce { raw_records, reply }) => {
                            batch_cmds.push((raw_records, reply));
                        }
                        Ok(other) => {
                            deferred_cmds.push_back(other);
                            saw_non_produce = true;
                            break;
                        }
                        Err(_) => break,
                    }
                }
                // In `AckMode::S3`, allow a brief 1ms micro-coalesce window so
                // concurrent clients on the same partition share a single S3 PUT instead
                // of suffering lock-step phase-slip (2x S3 RTT + 2x PUTs).
                let use_s3_ack = ack_mode == AckMode::S3 && flusher.is_some();
                if use_s3_ack && !saw_non_produce && batch_cmds.len() < MAX_PART_COALESCE {
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
                    while batch_cmds.len() < MAX_PART_COALESCE {
                        match tokio::time::timeout_at(deadline, rx.recv()).await {
                            Ok(Some(PartitionCmd::Produce { raw_records, reply })) => {
                                batch_cmds.push((raw_records, reply));
                            }
                            Ok(Some(other)) => {
                                deferred_cmds.push_back(other);
                                break;
                            }
                            Ok(None) | Err(_) => break,
                        }
                    }
                }

                prepared.clear();
                let mut cur_offset = next_offset;
                let mut total_bytes = 0usize;
                let mut pending_pstates: HashMap<i64, ProducerSeqState> = HashMap::new();
                // Duplicates matching an unflushed batch in `pending_pstates` must wait
                // until this coalesced group actually finishes WAL/S3 commit before ACKing.
                let mut deferred_dup_replies: Vec<(
                    i64,
                    i64,
                    oneshot::Sender<Result<ProduceResult>>,
                )> = Vec::new();
                for (raw, reply) in batch_cmds.drain(..) {
                    // Check idempotent producer sequence deduplication (`producer_id >= 0`).
                    let batch_meta = inspect_record_batch_meta(&raw).ok();
                    if let Some(bm) = batch_meta
                        && bm.producer_id >= 0
                        && bm.base_sequence >= 0
                    {
                        let (existing, is_pending) =
                            if let Some(st) = pending_pstates.get(&bm.producer_id) {
                                (Some(st), true)
                            } else {
                                (producer_states.get(&bm.producer_id), false)
                            };
                        if let Some(st) = existing {
                            if bm.producer_epoch < st.producer_epoch {
                                let _ = reply.send(Err(anyhow::anyhow!(
                                    "INVALID_PRODUCER_EPOCH: pid={} epoch={} < {}",
                                    bm.producer_id,
                                    bm.producer_epoch,
                                    st.producer_epoch
                                )));
                                continue;
                            }
                            if bm.producer_epoch == st.producer_epoch {
                                let expected =
                                    ((st.last_sequence as i64 + 1) & (i32::MAX as i64)) as i32;
                                if bm.base_sequence != expected {
                                    // 31-bit modular backward distance from `expected`: values in
                                    // `1..=2^30` are strictly behind `expected` (including across
                                    // the `i32::MAX -> 0` wrap boundary) and represent duplicates.
                                    let backward = ((expected as i64 - bm.base_sequence as i64)
                                        & (i32::MAX as i64))
                                        as i32;
                                    if backward > 0 && backward <= (1 << 30) {
                                        if is_pending {
                                            deferred_dup_replies.push((
                                                st.last_base_offset,
                                                cur_offset,
                                                reply,
                                            ));
                                        } else {
                                            let _ = reply.send(Ok(ProduceResult {
                                                base_offset: st.last_base_offset,
                                                next_offset: cur_offset,
                                                lease_epoch,
                                                wal: WalAppendResult {
                                                    wal_offset: 0,
                                                    handoff_ns: 0,
                                                    io_ns: 0,
                                                    group_batch_size: 0,
                                                },
                                            }));
                                        }
                                        continue;
                                    }
                                    let _ = reply.send(Err(anyhow::anyhow!(
                                        "OUT_OF_ORDER_SEQUENCE_NUMBER: pid={} got={} expected={}",
                                        bm.producer_id,
                                        bm.base_sequence,
                                        expected
                                    )));
                                    continue;
                                }
                            }
                        }
                    }

                    match patch_record_batch_offsets(raw, cur_offset) {
                        Ok((patched, count)) => {
                            let base_offset = cur_offset;
                            cur_offset += count;
                            total_bytes += patched.len();
                            let p_update = if let Some(bm) = batch_meta
                                && bm.producer_id >= 0
                                && bm.base_sequence >= 0
                                && count > 0
                            {
                                let last_seq = ((bm.base_sequence as i64 + count - 1)
                                    & (i32::MAX as i64))
                                    as i32;
                                let st = ProducerSeqState {
                                    producer_epoch: bm.producer_epoch,
                                    last_sequence: last_seq,
                                    last_base_offset: base_offset,
                                };
                                pending_pstates.insert(bm.producer_id, st.clone());
                                Some((bm.producer_id, st))
                            } else {
                                None
                            };
                            prepared.push((base_offset, cur_offset, patched, p_update, reply));
                        }
                        Err(e) => {
                            let _ = reply.send(Err(e.into()));
                        }
                    }
                }
                if prepared.is_empty() {
                    continue;
                }

                // In `AckMode::S3`, bypass local WAL completely (zero local disk I/O):
                // S3 PUT + Raft/MetaStore commit is the sole durability boundary.
                let wal_outcome = if use_s3_ack {
                    Ok(WalAppendResult {
                        wal_offset: 0,
                        handoff_ns: 0,
                        io_ns: 0,
                        group_batch_size: prepared.len(),
                    })
                } else {
                    let first_base_offset = prepared[0].0;
                    let wal_payload = encode_wal_envelope(
                        &topic,
                        partition,
                        first_base_offset,
                        cur_offset,
                        &prepared,
                        total_bytes,
                    );
                    wal.append_sharded(Some(partition as usize), wal_payload)
                        .await
                };

                match wal_outcome {
                    Ok(wal_res) => {
                        if use_s3_ack {
                            // `AckMode::S3` (RPO=0, zero local WAL): enqueue all coalesced
                            // batches into StreamsetFlusher and wait for S3 PUT + Raft/MetaStore
                            // commit BEFORE exposing them to TailCache/HWM or ACKing clients.
                            let flusher = flusher.as_ref().unwrap();
                            let mut staged = Vec::with_capacity(prepared.len());
                            let mut ack_rx = None;
                            let mut enqueue_err: Option<anyhow::Error> = None;
                            let last_idx = prepared.len() - 1;
                            for (idx, (base_offset, end_offset, patched, p_update, reply)) in
                                prepared.drain(..).enumerate()
                            {
                                if enqueue_err.is_some() {
                                    staged.push((
                                        base_offset,
                                        end_offset,
                                        patched,
                                        p_update,
                                        reply,
                                    ));
                                    continue;
                                }
                                let ack = if idx == last_idx {
                                    let (tx, rx) = oneshot::channel();
                                    ack_rx = Some(rx);
                                    Some(tx)
                                } else {
                                    None
                                };
                                if let Err(e) = flusher
                                    .enqueue(PendingBatch {
                                        topic: topic.clone(),
                                        partition,
                                        lease_epoch,
                                        base_offset,
                                        next_offset: end_offset,
                                        payload: patched.clone(),
                                        producer_update: p_update.clone(),
                                        flushed_watermark: Some(Arc::clone(&flushed_s3_offset)),
                                        ack,
                                    })
                                    .await
                                {
                                    enqueue_err = Some(e);
                                }
                                staged.push((base_offset, end_offset, patched, p_update, reply));
                            }
                            let commit_ok = match enqueue_err {
                                Some(e) => Err(e),
                                None => match ack_rx {
                                    Some(rx) => rx
                                        .await
                                        .unwrap_or_else(|_| Err(anyhow::anyhow!("flusher closed"))),
                                    None => Ok(()),
                                },
                            };
                            match commit_ok {
                                Ok(()) => {
                                    next_offset = cur_offset;
                                    let flushed_wm = flushed_s3_offset.load(Ordering::Acquire);
                                    for (base_offset, end_offset, patched, p_update, reply) in
                                        staged
                                    {
                                        if let Some((pid, st)) = p_update {
                                            producer_states.insert(pid, st);
                                        }
                                        tail_bytes.add(patched.len());
                                        tail_cache.push_back(StoredBatch {
                                            base_offset,
                                            next_offset: end_offset,
                                            payload: patched,
                                        });
                                        evict_tail_cache(
                                            &mut tail_cache,
                                            &mut tail_bytes,
                                            effective_tail_cap,
                                            Some(flushed_wm),
                                            &tail_start_offset,
                                        );
                                        let _ = reply.send(Ok(ProduceResult {
                                            base_offset,
                                            next_offset: end_offset,
                                            lease_epoch,
                                            wal: wal_res,
                                        }));
                                    }
                                    for (dup_base, dup_next, reply) in
                                        deferred_dup_replies.drain(..)
                                    {
                                        let _ = reply.send(Ok(ProduceResult {
                                            base_offset: dup_base,
                                            next_offset: dup_next,
                                            lease_epoch,
                                            wal: WalAppendResult {
                                                wal_offset: 0,
                                                handoff_ns: 0,
                                                io_ns: 0,
                                                group_batch_size: 0,
                                            },
                                        }));
                                    }
                                    let _ = hwm_tx.send(next_offset);
                                }
                                Err(e) => {
                                    // Uncertain Mode-A commit outcome (e.g., Raft leader killed
                                    // after quorum commit but before TCP reply): resync local
                                    // `next_offset` and `producer_states` from MetaStore so the
                                    // producer's retry is deduplicated cleanly instead of duplicating.
                                    if let Some(ref ms) = meta_store
                                        && let Ok(fresh) = ms.get_partition_meta(&topic, partition)
                                    {
                                        next_offset = next_offset.max(fresh.next_offset);
                                        flushed_s3_offset
                                            .fetch_max(fresh.next_offset, Ordering::Release);
                                        for (pid, st) in fresh.producer_states {
                                            producer_states.insert(pid, st);
                                        }
                                    }
                                    let msg = e.to_string();
                                    for (_, _, _, _, reply) in staged {
                                        let _ = reply.send(Err(anyhow::anyhow!("{msg}")));
                                    }
                                    for (_, _, reply) in deferred_dup_replies.drain(..) {
                                        let _ = reply.send(Err(anyhow::anyhow!("{msg}")));
                                    }
                                }
                            }
                        } else {
                            // Mode B (Local-WAL Fast): ACK immediately after DirectSync WAL,
                            // enqueue asynchronously to S3, and protect TailCache from evicting
                            // unflushed batches (`next_offset > flushed_s3_offset`) to prevent
                            // read-after-write holes between TailCache and S3.
                            next_offset = cur_offset;
                            let flushed_wm = flushed_s3_offset.load(Ordering::Acquire);
                            for (base_offset, end_offset, patched, p_update, reply) in
                                prepared.drain(..)
                            {
                                if let Some((pid, st)) = &p_update {
                                    producer_states.insert(*pid, st.clone());
                                }
                                tail_bytes.add(patched.len());
                                tail_cache.push_back(StoredBatch {
                                    base_offset,
                                    next_offset: end_offset,
                                    payload: patched.clone(),
                                });
                                evict_tail_cache(
                                    &mut tail_cache,
                                    &mut tail_bytes,
                                    effective_tail_cap,
                                    flusher.is_some().then_some(flushed_wm),
                                    &tail_start_offset,
                                );
                                // Enqueue into StreamsetFlusher BEFORE replying to the caller so
                                // any subsequent `flush_streamsets()` (e.g. graceful SIGTERM drain)
                                // is guaranteed to observe every previously ACKed Mode-B batch.
                                if let Some(flusher) = &flusher
                                    && let Err(e) = flusher
                                        .enqueue(PendingBatch {
                                            topic: topic.clone(),
                                            partition,
                                            lease_epoch,
                                            base_offset,
                                            next_offset: end_offset,
                                            payload: patched,
                                            producer_update: p_update,
                                            flushed_watermark: Some(Arc::clone(&flushed_s3_offset)),
                                            ack: None,
                                        })
                                        .await
                                {
                                    tracing::warn!(
                                        topic = %topic,
                                        partition,
                                        base_offset,
                                        error = %e,
                                        "Mode-B async StreamsetFlusher enqueue failed"
                                    );
                                }
                                let _ = reply.send(Ok(ProduceResult {
                                    base_offset,
                                    next_offset: end_offset,
                                    lease_epoch,
                                    wal: wal_res,
                                }));
                            }
                            for (dup_base, dup_next, reply) in deferred_dup_replies.drain(..) {
                                let _ = reply.send(Ok(ProduceResult {
                                    base_offset: dup_base,
                                    next_offset: dup_next,
                                    lease_epoch,
                                    wal: WalAppendResult {
                                        wal_offset: 0,
                                        handoff_ns: 0,
                                        io_ns: 0,
                                        group_batch_size: 0,
                                    },
                                }));
                            }
                            let _ = hwm_tx.send(next_offset);
                        }
                        #[cfg(debug_assertions)]
                        {
                            let actual_tail_bytes: usize =
                                tail_cache.iter().map(|b| b.payload.len()).sum();
                            debug_assert_eq!(
                                tail_bytes.local, actual_tail_bytes,
                                "TailCache byte accounting drift: tracked={} actual={}",
                                tail_bytes.local, actual_tail_bytes
                            );
                            debug_assert!(
                                flushed_s3_offset.load(Ordering::Acquire) <= next_offset,
                                "flushed_s3_offset exceeded next_offset"
                            );
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for (_, _, _, _, reply) in prepared.drain(..) {
                            let _ = reply.send(Err(anyhow::anyhow!("{msg}")));
                        }
                        for (_, _, reply) in deferred_dup_replies.drain(..) {
                            let _ = reply.send(Err(anyhow::anyhow!("{msg}")));
                        }
                    }
                }
            }
            PartitionCmd::RecoverBatch {
                base_offset,
                end_offset,
                payload,
                reply,
            } => {
                // Deduplicate against already-committed offsets (e.g. crash after S3 commit).
                if end_offset > next_offset {
                    tail_bytes.add(payload.len());
                    tail_cache.push_back(StoredBatch {
                        base_offset,
                        next_offset: end_offset,
                        payload: payload.clone(),
                    });
                    next_offset = end_offset;
                    let _ = hwm_tx.send(next_offset);
                    if let Some(flusher) = &flusher
                        && let Err(e) = flusher
                            .enqueue(PendingBatch {
                                topic: topic.clone(),
                                partition,
                                lease_epoch,
                                base_offset,
                                next_offset: end_offset,
                                payload,
                                producer_update: None,
                                flushed_watermark: Some(Arc::clone(&flushed_s3_offset)),
                                ack: None,
                            })
                            .await
                    {
                        tracing::warn!(
                            topic = %topic,
                            partition,
                            base_offset,
                            error = %e,
                            "WAL recovery StreamsetFlusher enqueue failed"
                        );
                    }
                    evict_tail_cache(
                        &mut tail_cache,
                        &mut tail_bytes,
                        effective_tail_cap,
                        None,
                        &tail_start_offset,
                    );
                }
                let _ = reply.send(());
            }
            PartitionCmd::PlanFetch {
                fetch_offset,
                max_bytes,
                reply,
            } => {
                // Pure in-memory planning: NEVER await S3 or Parquet I/O inside `PartitionActor`
                // so cold reads never HOL-block `Produce`. Short-circuit when `fetch_offset >= next_offset`
                // so empty-tail HWM polls do not needlessly touch `MetaStore` or `WarmSegmentCache`.
                let tail_start = tail_cache.front().map_or(i64::MAX, |b| b.base_offset);
                let plan = if fetch_offset >= tail_start
                    || fetch_offset >= next_offset
                    || meta_store.is_none()
                {
                    let mut chunks = Vec::new();
                    if !tail_cache.is_empty() && fetch_offset >= tail_start {
                        let start_idx =
                            tail_cache.partition_point(|b| b.next_offset <= fetch_offset);
                        let mut add_bytes = 0usize;
                        for batch in tail_cache.iter().skip(start_idx) {
                            if add_bytes > 0 && add_bytes + batch.payload.len() > max_bytes {
                                break;
                            }
                            add_bytes += batch.payload.len();
                            chunks.push(batch.payload.clone());
                        }
                    }
                    FetchPlan::Hot(FetchResult {
                        high_watermark: next_offset,
                        records: collect_chunks(chunks),
                    })
                } else {
                    // Snapshot any hot tail batches (cloning cheap Arc-backed Bytes) so
                    // the cold path can merge warm/cold + hot outside the actor.
                    let mut snap = Vec::new();
                    let mut snap_bytes = 0usize;
                    for b in &tail_cache {
                        if snap_bytes > 0 && snap_bytes + b.payload.len() > max_bytes {
                            break;
                        }
                        snap_bytes += b.payload.len();
                        snap.push(b.clone());
                    }
                    FetchPlan::Cold {
                        high_watermark: next_offset,
                        tail_start,
                        tail_batches: snap,
                    }
                };
                let _ = reply.send(plan);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn fetch_cold_and_merge(
    topic: &str,
    partition: i32,
    fetch_offset: i64,
    max_bytes: usize,
    high_watermark: i64,
    tail_start: i64,
    tail_batches: &[StoredBatch],
    warm_cache: &Arc<std::sync::Mutex<WarmSegmentCache>>,
    singleflight: &Arc<S3Singleflight>,
    object_store: Option<&Arc<dyn ObjectStore>>,
    meta_store: Option<&Arc<dyn MetaStore>>,
    cold_reader: Option<&Arc<dyn ColdReader>>,
) -> Result<FetchResult> {
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut out_bytes = 0usize;
    let mut cursor = fetch_offset;
    let mut need_cold_fallback = false;
    let warm_upper_bound = tail_start.min(high_watermark);

    if cursor < warm_upper_bound
        && let (Some(store), Some(meta)) = (object_store, meta_store)
    {
        let pmeta = meta.get_partition_meta(topic, partition)?;
        let start_idx = pmeta.segments.partition_point(|s| s.next_offset <= cursor);

        let mut planned_bytes = 0usize;
        let mut expected_next = cursor;
        let mut selected: Vec<(&SegmentEntry, WarmCacheKey, Option<Bytes>)> = Vec::new();
        {
            let wc = warm_cache.lock().unwrap();
            for seg in &pmeta.segments[start_idx..] {
                if seg.base_offset >= warm_upper_bound {
                    break;
                }
                if !selected.is_empty() && seg.base_offset > expected_next {
                    break;
                }
                if !selected.is_empty() && seg.next_offset <= expected_next {
                    continue;
                }
                if planned_bytes > 0 && planned_bytes + seg.byte_len as usize > max_bytes {
                    break;
                }
                let cache_key = (seg.object_key.clone(), seg.byte_offset, seg.byte_len);
                let cached = wc.get(&cache_key);
                planned_bytes += seg.byte_len as usize;
                expected_next = seg.next_offset;
                selected.push((seg, cache_key, cached));
            }
        }

        if selected.is_empty() {
            if cursor < high_watermark {
                need_cold_fallback = true;
            }
        } else if selected[0].0.base_offset > cursor {
            need_cold_fallback = true;
        } else {
            let miss_futs: Vec<_> = selected
                .iter()
                .enumerate()
                .filter_map(|(idx, (_, cache_key, cached))| {
                    if cached.is_some() {
                        return None;
                    }
                    let store = Arc::clone(store);
                    let sf = Arc::clone(singleflight);
                    let key = cache_key.clone();
                    Some(async move { (idx, sf.get_range_dedup(&store, key).await) })
                })
                .collect();

            let mut fetched_misses: HashMap<usize, std::result::Result<Bytes, SingleflightErr>> =
                if miss_futs.is_empty() {
                    HashMap::new()
                } else {
                    futures::future::join_all(miss_futs)
                        .await
                        .into_iter()
                        .collect()
                };

            for (idx, (seg, cache_key, cached)) in selected.into_iter().enumerate() {
                let bytes = match cached {
                    Some(b) => b,
                    None => match fetched_misses.remove(&idx).unwrap() {
                        Ok(b) => {
                            warm_cache.lock().unwrap().insert(cache_key, b.clone());
                            b
                        }
                        Err(SingleflightErr::NotFound) => {
                            need_cold_fallback = true;
                            break;
                        }
                        Err(SingleflightErr::Other(e)) => {
                            return Err(anyhow::anyhow!("S3 get_range failed: {e}"));
                        }
                    },
                };
                out_bytes += bytes.len();
                chunks.push(bytes);
                cursor = seg.next_offset;
            }
        }
    }

    if need_cold_fallback {
        if !chunks.is_empty() {
            return Ok(FetchResult {
                high_watermark,
                records: collect_chunks(chunks),
            });
        }
        if let Some(cold) = cold_reader {
            let cold_bytes = cold.cold_fetch(topic, partition, cursor, max_bytes).await?;
            return Ok(FetchResult {
                high_watermark,
                records: cold_bytes,
            });
        }
    }

    if !tail_batches.is_empty() && cursor >= tail_start {
        let start_idx = tail_batches.partition_point(|b| b.next_offset <= cursor);
        for batch in tail_batches.iter().skip(start_idx) {
            if out_bytes > 0 && out_bytes + batch.payload.len() > max_bytes {
                break;
            }
            out_bytes += batch.payload.len();
            chunks.push(batch.payload.clone());
        }
    }

    Ok(FetchResult {
        high_watermark,
        records: collect_chunks(chunks),
    })
}

type OffsetMap = Arc<RwLock<HashMap<(String, String, i32), i64>>>;

/// Manages topics and their partition actors, optionally backed by shared
/// `ObjectStore` + `MetaStore` + `ColdReader` for stateless failover & 3-tier reads.
#[derive(Clone)]
pub struct StorageManager {
    wal: WalBackend,
    object_store: Option<Arc<dyn ObjectStore>>,
    meta_store: Option<Arc<dyn MetaStore>>,
    flusher: Option<StreamsetFlusher>,
    cold_reader: Option<Arc<dyn ColdReader>>,
    max_tail_cache_bytes: usize,
    tail_cache_global_bytes: Arc<AtomicUsize>,
    warm_cache: Arc<std::sync::Mutex<WarmSegmentCache>>,
    singleflight: Arc<S3Singleflight>,
    ack_mode: AckMode,
    topics: Arc<RwLock<HashMap<String, Vec<Option<PartitionHandle>>>>>,
    /// Fallback in-memory consumer offsets when running without a `MetaStore`.
    mem_consumer_offsets: OffsetMap,
    /// Cached KIP-730 monotonic ProducerId block `(next_pid, block_end)`.
    pid_block: Arc<std::sync::Mutex<(i64, i64)>>,
}

impl StorageManager {
    /// Local-only storage manager (no object-store tiering).
    pub fn new(wal: WalBackend) -> Self {
        Self {
            wal,
            object_store: None,
            meta_store: None,
            flusher: None,
            cold_reader: None,
            max_tail_cache_bytes: DEFAULT_TAIL_CACHE_BYTES,
            tail_cache_global_bytes: Arc::new(AtomicUsize::new(0)),
            warm_cache: Arc::new(std::sync::Mutex::new(WarmSegmentCache::new(
                MAX_GLOBAL_WARM_CACHE_BYTES,
            ))),
            singleflight: Arc::new(S3Singleflight::new(32)),
            ack_mode: AckMode::Wal,
            topics: Arc::new(RwLock::new(HashMap::new())),
            mem_consumer_offsets: Arc::new(RwLock::new(HashMap::new())),
            pid_block: Arc::new(std::sync::Mutex::new((1, 1))),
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
        Self::with_shared_storage_config(
            wal,
            object_store,
            meta_store,
            StreamsetConfig::new(max_streamset_bytes, flush_interval),
        )
    }

    pub fn with_shared_storage_config(
        wal: WalBackend,
        object_store: Arc<dyn ObjectStore>,
        meta_store: Arc<dyn MetaStore>,
        config: StreamsetConfig,
    ) -> Self {
        let flusher = StreamsetFlusher::spawn_with_config(
            Arc::clone(&object_store),
            Arc::clone(&meta_store),
            config,
        );
        Self {
            wal,
            object_store: Some(object_store),
            meta_store: Some(meta_store),
            flusher: Some(flusher),
            cold_reader: None,
            max_tail_cache_bytes: DEFAULT_TAIL_CACHE_BYTES,
            tail_cache_global_bytes: Arc::new(AtomicUsize::new(0)),
            warm_cache: Arc::new(std::sync::Mutex::new(WarmSegmentCache::new(
                MAX_GLOBAL_WARM_CACHE_BYTES,
            ))),
            singleflight: Arc::new(S3Singleflight::new(32)),
            ack_mode: AckMode::Wal,
            topics: Arc::new(RwLock::new(HashMap::new())),
            mem_consumer_offsets: Arc::new(RwLock::new(HashMap::new())),
            pid_block: Arc::new(std::sync::Mutex::new((1, 1))),
        }
    }

    /// Allocates a globally unique, strictly monotonic 63-bit ProducerId without
    /// 20-bit wraparound. Backed by Raft-persisted 1,000-ID blocks when `MetaStore`
    /// is enabled (1 Raft write per 1,000 `InitProducerId` calls).
    pub fn allocate_producer_id(&self) -> Result<i64> {
        const PID_BLOCK_SIZE: i64 = 1_000;
        let mut g = self.pid_block.lock().unwrap();
        if self.meta_store.is_none() {
            let id = g.0;
            g.0 = g
                .0
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("producer_id space exhausted"))?;
            return Ok(id);
        }
        if g.0 < g.1 {
            let id = g.0;
            g.0 += 1;
            return Ok(id);
        }
        let meta = self.meta_store.as_ref().unwrap();
        let (base, end) = meta.allocate_producer_id_block(PID_BLOCK_SIZE)?;
        g.0 = base + 1;
        g.1 = end;
        Ok(base)
    }

    /// Sets the `Produce` durability boundary (`AckMode::S3` vs `AckMode::Wal`).
    pub fn with_ack_mode(mut self, mode: AckMode) -> Self {
        self.ack_mode = mode;
        self
    }

    /// Alias for [`Self::with_ack_mode`] (`true` -> `AckMode::S3`, `false` -> `AckMode::Wal`).
    pub fn with_sync_s3_durability(mut self, enabled: bool) -> Self {
        self.ack_mode = if enabled { AckMode::S3 } else { AckMode::Wal };
        self
    }

    /// Configures the per-partition in-memory `TailCache` byte budget.
    pub fn with_max_tail_cache_bytes(mut self, bytes: usize) -> Self {
        self.max_tail_cache_bytes = bytes;
        self
    }

    /// Attaches a cold-tier Parquet reader for transparent 3-tier Kafka `Fetch`.
    pub fn with_cold_reader(mut self, cold_reader: Arc<dyn ColdReader>) -> Self {
        self.cold_reader = Some(cold_reader);
        self
    }

    pub async fn commit_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        if let Some(meta) = &self.meta_store {
            meta.commit_consumer_offset(group_id, topic, partition, offset)?;
        } else {
            self.mem_consumer_offsets
                .write()
                .await
                .insert((group_id.to_string(), topic.to_string(), partition), offset);
        }
        Ok(())
    }

    pub async fn fetch_consumer_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<i64>> {
        if let Some(meta) = &self.meta_store {
            meta.fetch_consumer_offset(group_id, topic, partition)
        } else {
            Ok(self
                .mem_consumer_offsets
                .read()
                .await
                .get(&(group_id.to_string(), topic.to_string(), partition))
                .copied())
        }
    }

    pub async fn list_consumer_offsets(&self, group_id: &str) -> Result<Vec<(String, i32, i64)>> {
        if let Some(meta) = &self.meta_store {
            meta.list_consumer_offsets(group_id)
        } else {
            let g = self.mem_consumer_offsets.read().await;
            Ok(g.iter()
                .filter(|((gid, _, _), _)| gid == group_id)
                .map(|((_, topic, pid), &off)| (topic.clone(), *pid, off))
                .collect())
        }
    }

    pub fn wal_backend_name(&self) -> &'static str {
        self.wal.backend_name()
    }

    /// Returns the underlying `MetaStore` if shared metadata storage is configured.
    pub fn meta_store(&self) -> Option<&Arc<dyn MetaStore>> {
        self.meta_store.as_ref()
    }

    /// Current bytes held across the `StreamsetFlusher` queue, pending buffer, and in-flight PUTs.
    pub fn flusher_buffered_bytes(&self) -> u64 {
        self.flusher
            .as_ref()
            .map_or(0, StreamsetFlusher::buffered_bytes)
    }

    /// Total `StreamsetFlusher::enqueue` rejections caused by byte-budget backpressure.
    pub fn flusher_backpressure_rejects_total(&self) -> u64 {
        self.flusher
            .as_ref()
            .map_or(0, StreamsetFlusher::backpressure_rejects_total)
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

    /// Expands an existing topic's partition count to `new_count`.
    /// Returns `Ok(())` on success, or Kafka error code `3` (UNKNOWN_TOPIC_OR_PARTITION)
    /// / `37` (INVALID_PARTITIONS) if absent or `new_count <= current`.
    pub async fn expand_topic_partitions(
        &self,
        name: &str,
        new_count: i32,
    ) -> std::result::Result<(), i16> {
        let cur = self
            .list_topics()
            .await
            .into_iter()
            .find(|(t, _)| t == name)
            .map(|(_, c)| c as i32)
            .ok_or(3i16)?; // UNKNOWN_TOPIC_OR_PARTITION
        if new_count <= cur {
            return Err(37); // INVALID_PARTITIONS
        }
        if let Some(meta) = &self.meta_store {
            let _ = meta.expand_topic_partitions(name, new_count);
        }
        let mut topics = self.topics.write().await;
        let entry = topics
            .entry(name.to_string())
            .or_insert_with(|| vec![None; cur as usize]);
        if (new_count as usize) > entry.len() {
            entry.resize(new_count as usize, None);
        }
        Ok(())
    }

    /// Deletes a topic from both `MetaStore` (tombstoning unreferenced Streamsets for GC)
    /// and local in-memory partition actor handles. Returns `true` if the topic existed.
    pub async fn delete_topic(&self, name: &str, gc_grace: Duration) -> bool {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u64, |d| d.as_millis() as u64);
        let delete_after_ms = now_ms.saturating_add(gc_grace.as_millis() as u64);
        let meta_removed = self
            .meta_store
            .as_ref()
            .and_then(|m| m.delete_topic(name, delete_after_ms).ok())
            .unwrap_or(false);
        let local_removed = self.topics.write().await.remove(name).is_some();
        meta_removed || local_removed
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
        let meta_epoch = self
            .meta_store
            .as_ref()
            .and_then(|m| m.get_partition_meta(topic, partition).ok())
            .map(|m| m.lease_epoch);
        {
            let topics = self.topics.read().await;
            if let Some(parts) = topics.get(topic)
                && let Some(Some(handle)) = parts.get(pid)
                // Only stale when MetaStore has advanced PAST our handle's epoch;
                // a Raft follower's local SM may briefly lag behind our own just-committed
                // AcquirePartitionLease (`e < handle.lease_epoch`) and must NOT self-fence.
                && meta_epoch.is_none_or(|e| e <= handle.lease_epoch)
            {
                return Some(handle.clone());
            }
        }

        let mut topics = self.topics.write().await;
        let parts = topics
            .entry(topic.to_string())
            .or_insert_with(|| vec![None; pid + 1]);
        if pid >= parts.len() {
            parts.resize(pid + 1, None);
        }
        let meta_epoch = self
            .meta_store
            .as_ref()
            .and_then(|m| m.get_partition_meta(topic, partition).ok())
            .map(|m| m.lease_epoch);
        if let Some(existing) = &parts[pid]
            && meta_epoch.is_none_or(|e| e <= existing.lease_epoch)
        {
            return Some(existing.clone());
        }

        // Acquire partition lease from MetaStore under the write lock so concurrent
        // first-touch requests never race and self-fence `lease_epoch`.
        let initial_meta = match &self.meta_store {
            Some(meta) => meta.acquire_partition_lease(topic, partition).ok()?,
            None => PartitionMeta::default(),
        };

        let handle = PartitionHandle::spawn(
            topic.to_string(),
            partition,
            initial_meta,
            self.wal.clone(),
            self.object_store.clone(),
            self.meta_store.clone(),
            self.flusher.clone(),
            self.cold_reader.clone(),
            self.max_tail_cache_bytes,
            Arc::clone(&self.tail_cache_global_bytes),
            Arc::clone(&self.warm_cache),
            Arc::clone(&self.singleflight),
            self.ack_mode,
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

    /// Replays CRC32C-verified WAL frames recovered on startup into partition actors,
    /// deduplicating against `MetaStore` committed watermarks and flushing any
    /// recovered unflushed batches to S3 (when shared storage is enabled) before
    /// the broker accepts client traffic.
    pub async fn replay_recovered_frames(&self, raw_frames: Vec<Bytes>) -> Result<usize> {
        let mut by_partition: BTreeMap<(String, i32), Vec<RecoveredWalBatch>> = BTreeMap::new();
        for frame in &raw_frames {
            if let Some(rec) = decode_wal_envelope(frame) {
                by_partition
                    .entry((rec.topic.clone(), rec.partition))
                    .or_default()
                    .push(rec);
            }
        }
        let mut replayed = 0usize;
        for ((topic, partition), mut batches) in by_partition {
            batches.sort_by_key(|b| b.base_offset);
            let committed_watermark = self
                .meta_store
                .as_ref()
                .and_then(|m| m.get_partition_meta(&topic, partition).ok())
                .map_or(0, |m| m.next_offset);
            if let Some(handle) = self.get_or_create_partition(&topic, partition).await {
                for b in batches {
                    if b.end_offset <= committed_watermark {
                        continue;
                    }
                    handle
                        .recover_batch(b.base_offset, b.end_offset, b.payload)
                        .await?;
                    replayed += 1;
                }
            }
        }
        if replayed > 0 && self.flusher.is_some() {
            let _ = self.flush_streamsets().await?;
        }
        Ok(replayed)
    }
}

#[cfg(test)]
mod singleflight_tests {
    use super::*;
    use crate::chaos::{ChaosConfig, ChaosObjectStore};
    use object_store::PutPayload;
    use object_store::memory::InMemory;

    /// Regression test for the Leader-Cancellation Poisoning bug:
    /// When a `S3Singleflight` leader future is cancelled/dropped mid-await (e.g. client
    /// TCP disconnect during a slow S3 GET), waiting followers MUST wake up cleanly (never
    /// hang) and the `in_flight` map MUST NOT remain permanently poisoned for subsequent reads.
    #[tokio::test]
    async fn s3_singleflight_leader_cancellation_never_poisons_map_or_hangs_followers() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("streamsets/sf-cancel.bst");
        mem.put(&path, PutPayload::from_static(b"0123456789abcdef"))
            .await
            .unwrap();

        let chaos = Arc::new(ChaosObjectStore::new(
            mem,
            ChaosConfig {
                seed: 1,
                put_fail_pct: 0,
                get_fail_pct: 0,
                max_delay_ms: 0,
            },
        ));
        // Hold GETs for 500ms so Leader stays suspended while Followers attach.
        chaos.set_hung_delay_ms(500);
        let store: Arc<dyn ObjectStore> = chaos.clone();
        let sf = Arc::new(S3Singleflight::new(8));
        let key: WarmCacheKey = ("streamsets/sf-cancel.bst".into(), 0, 16);

        // 1. Spawn Leader and let it enter `store.get_range(...)`.
        let sf_l = Arc::clone(&sf);
        let st_l = Arc::clone(&store);
        let k_l = key.clone();
        let leader = tokio::spawn(async move { sf_l.get_range_dedup(&st_l, k_l).await });
        tokio::time::sleep(Duration::from_millis(30)).await;

        // 2. Spawn 3 Followers attaching to the in-flight watch channel.
        let mut followers = Vec::new();
        for _ in 0..3 {
            let sf_f = Arc::clone(&sf);
            let st_f = Arc::clone(&store);
            let k_f = key.clone();
            followers.push(tokio::spawn(async move {
                sf_f.get_range_dedup(&st_f, k_f).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        // 3. Cancel/abort the Leader mid-await!
        leader.abort();
        let _ = leader.await;

        // 4. All 3 Followers MUST wake up promptly (well before 500ms) instead of hanging.
        for f in followers {
            let res = tokio::time::timeout(Duration::from_millis(200), f)
                .await
                .expect("follower hung after singleflight leader cancellation")
                .unwrap();
            assert!(
                res.is_err(),
                "cancelled leader should propagate error to followers"
            );
        }

        // 5. Clear delay and retry: map MUST NOT be poisoned; fresh read MUST succeed!
        chaos.set_hung_delay_ms(0);
        let recovered = sf
            .get_range_dedup(&store, key)
            .await
            .expect("singleflight key was permanently poisoned after leader cancellation!");
        assert_eq!(recovered, Bytes::from_static(b"0123456789abcdef"));
    }

    /// Verifies transient S3 GET errors propagate to coalesced callers without leaving
    /// stale entries in `S3Singleflight`.
    #[tokio::test]
    async fn s3_singleflight_transient_error_does_not_poison_future_reads() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("streamsets/sf-err.bst");
        mem.put(&path, PutPayload::from_static(b"healthy-payload!"))
            .await
            .unwrap();

        let chaos = Arc::new(ChaosObjectStore::new(
            mem,
            ChaosConfig {
                seed: 2,
                put_fail_pct: 0,
                get_fail_pct: 0,
                max_delay_ms: 0,
            },
        ));
        chaos.set_partitioned(true);
        let store: Arc<dyn ObjectStore> = chaos.clone();
        let sf = Arc::new(S3Singleflight::new(4));
        let key: WarmCacheKey = ("streamsets/sf-err.bst".into(), 0, 16);

        let err = sf.get_range_dedup(&store, key.clone()).await;
        assert!(err.is_err());

        chaos.set_partitioned(false);
        let ok = sf
            .get_range_dedup(&store, key)
            .await
            .expect("transient error must not poison singleflight");
        assert_eq!(ok, Bytes::from_static(b"healthy-payload!"));
    }

    #[tokio::test]
    async fn idempotent_sequence_31bit_wraparound_accepts_zero_and_dedups_max() {
        let dir = std::env::temp_dir().join(format!(
            "borges-wrap-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let wal = WalBackend::open(dir.join("wal.log"), borges_wal::WalMode::Null).unwrap();
        let storage = StorageManager::new(wal);
        let part = storage
            .get_or_create_partition("wrap-topic", 0)
            .await
            .unwrap();

        let make_batch = |pid: i64, epoch: i16, base_seq: i32| -> Bytes {
            borges_proto::build_idempotent_record_batch(0, b"k", b"v", pid, epoch, base_seq, 0)
        };

        // 1. Batch at base_sequence = i32::MAX (1 record -> last_sequence = i32::MAX).
        let r1 = part.produce(make_batch(7, 0, i32::MAX)).await.unwrap();
        assert_eq!(r1.base_offset, 0);
        assert_eq!(r1.next_offset, 1);

        // 2. Legal wrap-around to base_sequence = 0 MUST be accepted (not treated as dup!).
        let r2 = part.produce(make_batch(7, 0, 0)).await.unwrap();
        assert_eq!(r2.base_offset, 1);
        assert_eq!(r2.next_offset, 2);

        // 3. Duplicate retry of pre-wrap i32::MAX MUST be deduplicated cleanly.
        let r_dup = part.produce(make_batch(7, 0, i32::MAX)).await.unwrap();
        assert_eq!(r_dup.next_offset, 2);

        // 4. Out-of-order jump to seq=5 MUST be rejected.
        let err = part.produce(make_batch(7, 0, 5)).await.unwrap_err();
        assert!(err.to_string().contains("OUT_OF_ORDER_SEQUENCE_NUMBER"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cold_fetch_truncation_never_jumps_cursor_to_tail_batches() {
        struct StubColdReader(Bytes);
        impl ColdReader for StubColdReader {
            fn cold_fetch<'a>(
                &'a self,
                _topic: &'a str,
                _partition: i32,
                _fetch_offset: i64,
                _max_bytes: usize,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>> {
                let data = self.0.clone();
                Box::pin(async move { Ok(data) })
            }
        }

        let cold_batch = borges_proto::build_single_record_batch(0, b"k0", b"cold-0");
        let tail_batch = borges_proto::build_single_record_batch(10, b"k10", b"tail-10");
        let cold: Arc<dyn ColdReader> = Arc::new(StubColdReader(cold_batch.clone()));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = std::env::temp_dir().join(format!(
            "borges-cold-cursor-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());
        meta.create_topic("t", 1).unwrap();
        let wc = Arc::new(std::sync::Mutex::new(WarmSegmentCache::new(1024 * 1024)));
        let sf = Arc::new(S3Singleflight::new(4));

        // Tail starts at offset 10, max_bytes has plenty of room for both batches, yet cold_reader
        // only returns offset 0. Response MUST contain ONLY offset 0 (never jump over 1..10!).
        let res = fetch_cold_and_merge(
            "t",
            0,
            0,
            64 * 1024,
            11,
            10,
            &[StoredBatch {
                base_offset: 10,
                next_offset: 11,
                payload: tail_batch,
            }],
            &wc,
            &sf,
            Some(&store),
            Some(&meta),
            Some(&cold),
        )
        .await
        .unwrap();
        assert_eq!(res.records, cold_batch);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn follower_lagging_meta_epoch_does_not_self_fence_partition_handle() {
        use std::sync::atomic::AtomicU64;

        struct LaggingMetaStore {
            inner: RedbMetaStore,
            reported_epoch: AtomicU64,
            acquire_calls: AtomicUsize,
        }

        impl MetaStore for LaggingMetaStore {
            fn create_topic(&self, topic: &str, num_partitions: i32) -> Result<bool> {
                self.inner.create_topic(topic, num_partitions)
            }
            fn delete_topic(&self, topic: &str, delete_after_ms: u64) -> Result<bool> {
                self.inner.delete_topic(topic, delete_after_ms)
            }
            fn expand_topic_partitions(&self, topic: &str, new_count: i32) -> Result<bool> {
                self.inner.expand_topic_partitions(topic, new_count)
            }
            fn list_topics(&self) -> Result<Vec<(String, i32)>> {
                self.inner.list_topics()
            }
            fn acquire_partition_lease(
                &self,
                topic: &str,
                partition: i32,
            ) -> Result<PartitionMeta> {
                self.acquire_calls.fetch_add(1, Ordering::Relaxed);
                self.inner.acquire_partition_lease(topic, partition)
            }
            fn get_partition_meta(&self, topic: &str, partition: i32) -> Result<PartitionMeta> {
                let mut pm = self.inner.get_partition_meta(topic, partition)?;
                pm.lease_epoch = self.reported_epoch.load(Ordering::Relaxed);
                Ok(pm)
            }
            fn commit_streamset(
                &self,
                commits: &[SegmentCommit],
            ) -> std::result::Result<(), MetaError> {
                self.inner.commit_streamset(commits)
            }
            fn next_streamset_id(&self) -> Result<u64> {
                self.inner.next_streamset_id()
            }
            fn commit_consumer_offset(&self, g: &str, t: &str, p: i32, o: i64) -> Result<()> {
                self.inner.commit_consumer_offset(g, t, p, o)
            }
            fn fetch_consumer_offset(&self, g: &str, t: &str, p: i32) -> Result<Option<i64>> {
                self.inner.fetch_consumer_offset(g, t, p)
            }
            fn list_consumer_offsets(&self, g: &str) -> Result<Vec<(String, i32, i64)>> {
                self.inner.list_consumer_offsets(g)
            }
            fn prune_segments(&self, e: &[PruneSegmentEntry], d: u64) -> Result<usize> {
                self.inner.prune_segments(e, d)
            }
            fn list_gc_eligible_objects(&self, now_ms: u64) -> Result<Vec<String>> {
                self.inner.list_gc_eligible_objects(now_ms)
            }
            fn is_object_referenced(&self, key: &str) -> Result<bool> {
                self.inner.is_object_referenced(key)
            }
            fn is_object_pending_gc(&self, key: &str) -> Result<bool> {
                self.inner.is_object_pending_gc(key)
            }
            fn get_topic_config(&self, topic: &str) -> Result<TopicConfig> {
                self.inner.get_topic_config(topic)
            }
            fn alter_topic_config(&self, topic: &str, config: TopicConfig) -> Result<bool> {
                self.inner.alter_topic_config(topic, config)
            }
            fn enforce_retention(&self, now_ms: u64, delete_after_ms: u64) -> Result<u64> {
                self.inner.enforce_retention(now_ms, delete_after_ms)
            }
            fn complete_gc_objects(&self, keys: &[String]) -> Result<()> {
                self.inner.complete_gc_objects(keys)
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "borges-follower-lag-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let inner = RedbMetaStore::open(dir.join("meta.redb")).unwrap();
        inner.create_topic("lag", 1).unwrap();
        let lagging = Arc::new(LaggingMetaStore {
            inner,
            reported_epoch: AtomicU64::new(0),
            acquire_calls: AtomicUsize::new(0),
        });
        let meta: Arc<dyn MetaStore> = lagging.clone();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wal = WalBackend::open(dir.join("wal"), borges_wal::WalMode::Null).unwrap();
        let storage = StorageManager::with_shared_storage(
            wal,
            store,
            meta,
            4 * 1024 * 1024,
            Duration::from_millis(50),
        );

        // 1. First touch acquires lease_epoch = 1 while follower SM still reports 0.
        let h1 = storage.get_or_create_partition("lag", 0).await.unwrap();
        assert_eq!(h1.lease_epoch, 1);
        assert_eq!(lagging.acquire_calls.load(Ordering::Relaxed), 1);

        // 2. Second touch while follower SM still lags at 0 MUST reuse h1 (no self-fencing!).
        let h2 = storage.get_or_create_partition("lag", 0).await.unwrap();
        assert_eq!(h2.lease_epoch, 1);
        assert_eq!(lagging.acquire_calls.load(Ordering::Relaxed), 1);

        // 3. Once MetaStore advances PAST our handle (epoch 2 > 1), MUST re-acquire lease!
        lagging.reported_epoch.store(2, Ordering::Relaxed);
        let h3 = storage.get_or_create_partition("lag", 0).await.unwrap();
        assert_eq!(h3.lease_epoch, 2);
        assert_eq!(lagging.acquire_calls.load(Ordering::Relaxed), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn list_offsets_detailed_handles_max_timestamp_and_timestamp_lookup() {
        let dir = std::env::temp_dir().join(format!(
            "borges-list-offsets-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let wal = WalBackend::open(dir.join("wal"), borges_wal::WalMode::Null).unwrap();
        let storage = StorageManager::new(wal);
        let part = storage.get_or_create_partition("ts-topic", 0).await.unwrap();

        // Empty partition: earliest=0, latest=0, MAX_TIMESTAMP=-1, ts>=0 -> -1.
        assert_eq!(part.list_offsets_detailed(-2).await.unwrap(), (0, -1));
        assert_eq!(part.list_offsets_detailed(-1).await.unwrap(), (0, -1));
        assert_eq!(part.list_offsets_detailed(-3).await.unwrap(), (-1, -1));
        assert_eq!(part.list_offsets_detailed(1000).await.unwrap(), (-1, -1));

        // Produce 3 batches with non-monotonic timestamps (1000, 5000, 3000) to verify -3 MAX_TIMESTAMP.
        let make_ts_batch = |ts: i64, val: &[u8]| -> Bytes {
            borges_proto::build_single_record_batch_full(0, ts, Some(b"k"), Some(val))
        };
        part.produce(make_ts_batch(1_000, b"v0")).await.unwrap();
        part.produce(make_ts_batch(5_000, b"v1")).await.unwrap();
        part.produce(make_ts_batch(3_000, b"v2")).await.unwrap();

        assert_eq!(part.list_offsets_detailed(-2).await.unwrap(), (0, -1));
        assert_eq!(part.list_offsets_detailed(-1).await.unwrap(), (3, -1));
        // MAX_TIMESTAMP (-3) MUST return offset 1 with timestamp 5000 (NOT HWM 3!).
        assert_eq!(part.list_offsets_detailed(-3).await.unwrap(), (1, 5_000));
        // offsetsForTimes: >= 2000 hits offset 1 (ts=5000); >= 6000 returns (-1, -1).
        assert_eq!(part.list_offsets_detailed(2_000).await.unwrap(), (1, 5_000));
        assert_eq!(part.list_offsets_detailed(6_000).await.unwrap(), (-1, -1));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
