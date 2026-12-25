//! Multi-partition Streamset flusher.
//!
//! Coalesces committed Kafka `RecordBatch`es from multiple partitions into a single
//! immutable object in `ObjectStore` (`streamsets/seg-{id:016x}.bst`), minimizing
//! S3 PUT calls and enabling zero-data-movement broker failover.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tracing::{debug, warn};

use crate::meta::{MetaStore, ProducerSeqState, SegmentCommit, SegmentEntry};

#[derive(Debug)]
pub struct PendingBatch {
    pub topic: String,
    pub partition: i32,
    pub lease_epoch: u64,
    pub base_offset: i64,
    pub next_offset: i64,
    pub payload: Bytes,
    /// Optional idempotent producer sequence update persisted atomically with this batch.
    pub producer_update: Option<(i64, ProducerSeqState)>,
    /// Optional per-partition atomic flushed watermark updated strictly AFTER both
    /// S3 PUT and `MetaStore::commit_streamset` succeed (prevents `TailCache` read holes).
    pub flushed_watermark: Option<Arc<AtomicI64>>,
    /// Optional Mode-A sync durability ack fired strictly AFTER S3 PUT + MetaStore commit.
    pub ack: Option<oneshot::Sender<Result<()>>>,
}

#[derive(Debug, Clone)]
pub struct FlushStats {
    pub object_key: Option<String>,
    pub partitions_flushed: usize,
    pub bytes_flushed: usize,
}

enum FlusherCmd {
    Enqueue(PendingBatch),
    FlushNow(oneshot::Sender<Result<FlushStats>>),
}

/// Tuning parameters for [`StreamsetFlusher`] batching, Mode-A sync coalescing,
/// and concurrent S3 PUT pipelining.
#[derive(Debug, Clone, Copy)]
pub struct StreamsetConfig {
    /// Target object size for async (Mode B) Streamset flushes.
    pub max_bytes: usize,
    /// Periodic flush interval for async (Mode B) Streamset flushes.
    pub flush_interval: Duration,
    /// Max coalescing wait window for Mode A (`--sync-s3-acks`) writes before firing an S3 PUT.
    /// Raising this (e.g., 15–50ms on 50ms cloud S3) dramatically reduces S3 PUT API costs.
    pub sync_coalesce_window: Duration,
    /// Target byte threshold that triggers an immediate Mode A Streamset PUT without waiting
    /// for `sync_coalesce_window` to expire.
    pub sync_flush_bytes: usize,
    /// Maximum concurrent in-flight `ObjectStore::put` calls.
    pub max_in_flight: usize,
}

impl StreamsetConfig {
    pub fn new(max_bytes: usize, flush_interval: Duration) -> Self {
        Self {
            max_bytes,
            flush_interval,
            sync_coalesce_window: flush_interval.min(Duration::from_millis(15)),
            sync_flush_bytes: max_bytes,
            max_in_flight: 16,
        }
    }
}

/// Handle to the shared multi-partition `StreamsetFlusher` task.
#[derive(Clone)]
pub struct StreamsetFlusher {
    tx: mpsc::Sender<FlusherCmd>,
}

impl StreamsetFlusher {
    pub fn spawn(
        store: Arc<dyn ObjectStore>,
        meta: Arc<dyn MetaStore>,
        max_bytes: usize,
        flush_interval: Duration,
    ) -> Self {
        Self::spawn_with_config(store, meta, StreamsetConfig::new(max_bytes, flush_interval))
    }

    /// Spawns a `StreamsetFlusher` allowing up to `max_in_flight` concurrent
    /// `ObjectStore::put` uploads so high S3 RTT does not serialize flush throughput.
    pub fn spawn_with_concurrency(
        store: Arc<dyn ObjectStore>,
        meta: Arc<dyn MetaStore>,
        max_bytes: usize,
        flush_interval: Duration,
        max_in_flight: usize,
    ) -> Self {
        let mut cfg = StreamsetConfig::new(max_bytes, flush_interval);
        cfg.max_in_flight = max_in_flight.max(1);
        Self::spawn_with_config(store, meta, cfg)
    }

    /// Spawns a `StreamsetFlusher` with explicit [`StreamsetConfig`] tuning.
    pub fn spawn_with_config(
        store: Arc<dyn ObjectStore>,
        meta: Arc<dyn MetaStore>,
        cfg: StreamsetConfig,
    ) -> Self {
        let (tx, rx) = mpsc::channel(32_768);
        tokio::spawn(flusher_loop(store, meta, cfg, rx));
        Self { tx }
    }

    pub async fn enqueue(&self, batch: PendingBatch) -> Result<()> {
        self.tx
            .send(FlusherCmd::Enqueue(batch))
            .await
            .map_err(|_| anyhow::anyhow!("StreamsetFlusher task stopped"))
    }

    pub async fn flush_now(&self) -> Result<FlushStats> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(FlusherCmd::FlushNow(reply))
            .await
            .map_err(|_| anyhow::anyhow!("StreamsetFlusher task stopped"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("StreamsetFlusher dropped flush reply"))?
    }
}

async fn flusher_loop(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    cfg: StreamsetConfig,
    mut rx: mpsc::Receiver<FlusherCmd>,
) {
    let max_bytes = cfg.max_bytes.max(1);
    let max_in_flight = cfg.max_in_flight.max(1);
    let sync_coalesce_window = cfg.sync_coalesce_window;
    let sync_flush_bytes = cfg.sync_flush_bytes.max(1);
    let hard_cap = max_bytes.saturating_mul(8).max(max_bytes);

    let mut pending: Vec<PendingBatch> = Vec::new();
    let mut pending_bytes = 0usize;
    let mut has_sync_waiter = false;
    let mut flush_wanted = false;
    let sem = Arc::new(Semaphore::new(max_in_flight));
    let mut ticker = tokio::time::interval(cfg.flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sync_deadline: Option<tokio::time::Instant> = None;

    loop {
        let sync_sleep = async {
            match sync_deadline {
                Some(dl) if !flush_wanted => tokio::time::sleep_until(dl).await,
                _ => std::future::pending::<()>().await,
            }
        };
        // Non-blocking permit-aware adaptive coalescing: when S3 is saturated
        // (`flush_wanted == true` and all permits are busy), wait for a permit
        // concurrently with `rx.recv()` so incoming batches keep coalescing into
        // the next PUT instead of stalling `flusher_loop`.
        let wait_permit = async {
            if flush_wanted && !pending.is_empty() {
                Arc::clone(&sem).acquire_owned().await.ok()
            } else {
                std::future::pending::<Option<tokio::sync::OwnedSemaphorePermit>>().await
            }
        };
        let can_recv = pending_bytes < hard_cap;

        tokio::select! {
            Some(permit) = wait_permit => {
                if !pending.is_empty() {
                    let batches = std::mem::take(&mut pending);
                    pending_bytes = 0;
                    has_sync_waiter = false;
                    flush_wanted = false;
                    sync_deadline = None;
                    spawn_upload_with_permit(
                        Arc::clone(&store),
                        Arc::clone(&meta),
                        permit,
                        batches,
                    );
                } else {
                    flush_wanted = false;
                    drop(permit);
                }
            }
            maybe_cmd = rx.recv(), if can_recv => {
                match maybe_cmd {
                    Some(FlusherCmd::Enqueue(batch)) => {
                        if batch.ack.is_some() {
                            has_sync_waiter = true;
                            if sync_deadline.is_none() && !flush_wanted {
                                if sync_coalesce_window.is_zero() {
                                    flush_wanted = true;
                                } else {
                                    sync_deadline =
                                        Some(tokio::time::Instant::now() + sync_coalesce_window);
                                }
                            }
                        }
                        pending_bytes += batch.payload.len();
                        pending.push(batch);
                        let trigger_bytes = if has_sync_waiter {
                            sync_flush_bytes
                        } else {
                            max_bytes
                        };
                        if pending_bytes >= trigger_bytes || flush_wanted {
                            if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                                let batches = std::mem::take(&mut pending);
                                pending_bytes = 0;
                                has_sync_waiter = false;
                                flush_wanted = false;
                                sync_deadline = None;
                                spawn_upload_with_permit(
                                    Arc::clone(&store),
                                    Arc::clone(&meta),
                                    permit,
                                    batches,
                                );
                            } else {
                                flush_wanted = true;
                                sync_deadline = None;
                            }
                        }
                    }
                    Some(FlusherCmd::FlushNow(reply)) => {
                        let batches = std::mem::take(&mut pending);
                        pending_bytes = 0;
                        has_sync_waiter = false;
                        flush_wanted = false;
                        sync_deadline = None;
                        let res = if !batches.is_empty() {
                            flush_batches(&store, &meta, batches).await
                        } else {
                            Ok(FlushStats {
                                object_key: None,
                                partitions_flushed: 0,
                                bytes_flushed: 0,
                            })
                        };
                        let _ = sem.acquire_many(max_in_flight as u32).await;
                        let _ = reply.send(res);
                    }
                    None => {
                        if !pending.is_empty() {
                            let batches = std::mem::take(&mut pending);
                            let _ = flush_batches(&store, &meta, batches).await;
                        }
                        let _ = sem.acquire_many(max_in_flight as u32).await;
                        break;
                    }
                }
            }
            _ = sync_sleep => {
                sync_deadline = None;
                if !pending.is_empty() {
                    if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                        let batches = std::mem::take(&mut pending);
                        pending_bytes = 0;
                        has_sync_waiter = false;
                        flush_wanted = false;
                        spawn_upload_with_permit(
                            Arc::clone(&store),
                            Arc::clone(&meta),
                            permit,
                            batches,
                        );
                    } else {
                        flush_wanted = true;
                    }
                }
            }
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                        let batches = std::mem::take(&mut pending);
                        pending_bytes = 0;
                        has_sync_waiter = false;
                        flush_wanted = false;
                        sync_deadline = None;
                        spawn_upload_with_permit(
                            Arc::clone(&store),
                            Arc::clone(&meta),
                            permit,
                            batches,
                        );
                    } else {
                        flush_wanted = true;
                        sync_deadline = None;
                    }
                }
            }
        }
    }
}

fn spawn_upload_with_permit(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    permit: tokio::sync::OwnedSemaphorePermit,
    batches: Vec<PendingBatch>,
) {
    tokio::spawn(async move {
        let _permit = permit;
        if let Err(e) = flush_batches(&store, &meta, batches).await {
            warn!(error = %e, "concurrent Streamset flush failed");
        }
    });
}

fn next_local_streamset_key() -> String {
    static PROCESS_NONCE: OnceLock<u64> = OnceLock::new();
    static LOCAL_SEQ: AtomicU64 = AtomicU64::new(1);
    let proc_id = *PROCESS_NONCE.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u64, |d| d.as_nanos() as u64);
        let pid = std::process::id() as u64;
        nanos ^ (pid.rotate_left(32))
    });
    let seq = LOCAL_SEQ.fetch_add(1, Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u128, |d| d.as_nanos());
    format!("streamsets/seg-{proc_id:016x}-{seq:016x}-{ts:032x}.bst")
}

/// Groups pending batches by `(topic, partition)` so each partition's records
/// are contiguous inside the immutable Streamset object, writes ONE object to
/// `ObjectStore`, and commits all segment entries atomically to `MetaStore`.
async fn flush_batches(
    store: &Arc<dyn ObjectStore>,
    meta: &Arc<dyn MetaStore>,
    batches: Vec<PendingBatch>,
) -> Result<FlushStats> {
    if batches.is_empty() {
        return Ok(FlushStats {
            object_key: None,
            partitions_flushed: 0,
            bytes_flushed: 0,
        });
    }

    let total_expected_bytes: usize = batches.iter().map(|b| b.payload.len()).sum();
    let mut grouped: BTreeMap<(String, i32), Vec<PendingBatch>> = BTreeMap::new();
    for b in batches {
        grouped
            .entry((b.topic.clone(), b.partition))
            .or_default()
            .push(b);
    }

    // Globally unique locally generated object key eliminates an entire Raft consensus
    // round-trip (`NextStreamsetId`) on every flush while preventing zombie overwrites.
    let object_key = next_local_streamset_key();
    let mut buf = BytesMut::with_capacity(total_expected_bytes);
    let mut commits = Vec::with_capacity(grouped.len());
    let mut acks: Vec<oneshot::Sender<Result<()>>> = Vec::new();
    let mut watermarks: Vec<(Arc<AtomicI64>, i64)> = Vec::new();

    for ((topic, partition), mut part_batches) in grouped {
        part_batches.sort_by_key(|b| b.base_offset);
        let lease_epoch = part_batches.last().unwrap().lease_epoch;
        let base_offset = part_batches.first().unwrap().base_offset;
        let next_offset = part_batches.last().unwrap().next_offset;
        let byte_offset = buf.len() as u64;
        let mut producer_updates = Vec::new();
        for b in part_batches {
            buf.extend_from_slice(&b.payload);
            if let Some(pu) = b.producer_update {
                producer_updates.push(pu);
            }
            if let Some(wm) = b.flushed_watermark {
                watermarks.push((wm, next_offset));
            }
            if let Some(tx) = b.ack {
                acks.push(tx);
            }
        }
        let byte_len = buf.len() as u64 - byte_offset;
        commits.push(SegmentCommit {
            topic,
            partition,
            expected_epoch: lease_epoch,
            entry: SegmentEntry {
                base_offset,
                next_offset,
                object_key: object_key.clone(),
                byte_offset,
                byte_len,
            },
            producer_updates,
        });
    }

    let total_bytes = buf.len();
    let partitions_flushed = commits.len();
    let path = ObjectPath::from(object_key.as_str());
    let payload_bytes = buf.freeze();

    // Retry transient ObjectStore PUT failures with bounded exponential backoff
    // so brief S3 503/timeout brownouts never drop committed WAL batches.
    const MAX_PUT_ATTEMPTS: u32 = 6;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match store
            .put(&path, PutPayload::from_bytes(payload_bytes.clone()))
            .await
        {
            Ok(_) => break,
            Err(e) if attempt < MAX_PUT_ATTEMPTS => {
                let backoff_ms = 10u64 << (attempt - 1).min(4);
                warn!(
                    attempt,
                    backoff_ms,
                    object_key = %object_key,
                    error = %e,
                    "transient ObjectStore PUT failure; retrying"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(e) => {
                let msg = format!("S3 PUT failed after {MAX_PUT_ATTEMPTS} attempts: {e}");
                for tx in acks {
                    let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                }
                return Err(e.into());
            }
        }
    }
    let meta_commit = Arc::clone(meta);
    let commit_res = tokio::task::spawn_blocking(move || meta_commit.commit_streamset(&commits))
        .await
        .map_err(|e| anyhow::anyhow!("commit_streamset blocking task panicked: {e}"))?;
    if let Err(e) = commit_res {
        let msg = e.to_string();
        for tx in acks {
            let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
        }
        return Err(e.into());
    }

    // Advance per-partition flushed watermarks and wake Mode-A sync waiters strictly
    // AFTER both S3 persistence and MetaStore commit have succeeded.
    for (wm, next_off) in watermarks {
        wm.fetch_max(next_off, Ordering::Release);
    }
    for tx in acks {
        let _ = tx.send(Ok(()));
    }

    debug!(
        object_key = %object_key,
        partitions = partitions_flushed,
        bytes = total_bytes,
        "flushed multi-partition Streamset"
    );

    Ok(FlushStats {
        object_key: Some(object_key),
        partitions_flushed,
        bytes_flushed: total_bytes,
    })
}

/// Summary of a single Phase-2 S3 Streamset garbage-collection pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcStats {
    pub eligible: usize,
    pub deleted: usize,
    pub skipped_live_ref: usize,
    pub dry_run: bool,
}

/// Phase 2 of two-phase S3 Streamset GC: lists tombstoned `.bst` objects whose
/// Raft-committed `delete_after_ms <= now_ms` grace window has elapsed, verifies
/// fail-closed in Release mode that no live partition still references each key,
/// deletes them idempotently from `ObjectStore` (treating `NotFound` as success),
/// and clears them from `MetaStore::complete_gc_objects`.
///
/// Safe against Mode A in-flight uploads (only Raft-tombstoned objects are ever touched)
/// and active cold Fetchers (grace window exceeds max metadata staleness + S3 fetch RTT).
pub async fn run_streamset_gc_once(
    store: &Arc<dyn ObjectStore>,
    meta: &Arc<dyn MetaStore>,
    now_ms: u64,
    dry_run: bool,
) -> Result<GcStats> {
    let meta_list = Arc::clone(meta);
    let eligible = tokio::task::spawn_blocking(move || meta_list.list_gc_eligible_objects(now_ms))
        .await
        .map_err(|e| anyhow::anyhow!("list_gc_eligible_objects task panicked: {e}"))??;

    if eligible.is_empty() || dry_run {
        return Ok(GcStats {
            eligible: eligible.len(),
            deleted: 0,
            skipped_live_ref: 0,
            dry_run,
        });
    }

    let mut deleted = Vec::with_capacity(eligible.len());
    let mut skipped_live_ref = 0usize;
    for key in &eligible {
        // Release-mode fail-closed guard: NEVER physically delete an object if any
        // live partition still references it in metadata (even if tombstoned).
        let meta_chk = Arc::clone(meta);
        let key_chk = key.clone();
        let still_referenced =
            tokio::task::spawn_blocking(move || meta_chk.is_object_referenced(&key_chk))
                .await
                .map_err(|e| anyhow::anyhow!("is_object_referenced task panicked: {e}"))??;
        if still_referenced {
            warn!(
                object_key = %key,
                "GC FAIL-CLOSED: refusing to delete Streamset object still referenced by a live partition"
            );
            skipped_live_ref += 1;
            continue;
        }
        let path = ObjectPath::from(key.as_str());
        match store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                deleted.push(key.clone());
            }
            Err(e) => {
                warn!(object_key = %key, error = %e, "failed to delete GC-eligible Streamset; will retry next pass");
            }
        }
    }

    if !deleted.is_empty() {
        let meta_done = Arc::clone(meta);
        let completed = deleted.clone();
        tokio::task::spawn_blocking(move || meta_done.complete_gc_objects(&completed))
            .await
            .map_err(|e| anyhow::anyhow!("complete_gc_objects task panicked: {e}"))??;
    }

    Ok(GcStats {
        eligible: eligible.len(),
        deleted: deleted.len(),
        skipped_live_ref,
        dry_run: false,
    })
}
