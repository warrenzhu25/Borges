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
        Self::spawn_with_concurrency(store, meta, max_bytes, flush_interval, 8)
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
        let (tx, rx) = mpsc::channel(32_768);
        tokio::spawn(flusher_loop(
            store,
            meta,
            max_bytes,
            flush_interval,
            max_in_flight.max(1),
            rx,
        ));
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
    max_bytes: usize,
    flush_interval: Duration,
    max_in_flight: usize,
    mut rx: mpsc::Receiver<FlusherCmd>,
) {
    let mut pending: Vec<PendingBatch> = Vec::new();
    let mut pending_bytes = 0usize;
    let mut has_sync_waiter = false;
    let sem = Arc::new(Semaphore::new(max_in_flight));
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Short group-commit coalescing deadline for Mode A (`--sync-s3-acks`) callers so
    // latency-sensitive writes don't sit idle waiting for the full 25ms/250ms ticker.
    let mut sync_deadline: Option<tokio::time::Instant> = None;
    let sync_coalesce_window = flush_interval.min(Duration::from_millis(2));
    let sync_flush_bytes = max_bytes.min(256 * 1024);

    loop {
        let sync_sleep = async {
            match sync_deadline {
                Some(dl) => tokio::time::sleep_until(dl).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            maybe_cmd = rx.recv() => {
                match maybe_cmd {
                    Some(FlusherCmd::Enqueue(batch)) => {
                        if batch.ack.is_some() {
                            has_sync_waiter = true;
                            if sync_deadline.is_none() {
                                sync_deadline = Some(tokio::time::Instant::now() + sync_coalesce_window);
                            }
                        }
                        pending_bytes += batch.payload.len();
                        pending.push(batch);
                        // Adaptive Streamset coalescing: if an upload permit is free at
                        // threshold, flush immediately; if S3 is momentarily saturated,
                        // keep coalescing up to `8 * max_bytes` into a larger object instead
                        // of stalling `rx` and backpressuring PartitionActors.
                        let hard_cap = max_bytes.saturating_mul(8).max(max_bytes);
                        let trigger_bytes = if has_sync_waiter {
                            sync_flush_bytes
                        } else {
                            max_bytes
                        };
                        if pending_bytes >= trigger_bytes || (has_sync_waiter && pending.len() >= 16) {
                            if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                                let batches = std::mem::take(&mut pending);
                                pending_bytes = 0;
                                has_sync_waiter = false;
                                sync_deadline = None;
                                spawn_upload_with_permit(
                                    Arc::clone(&store),
                                    Arc::clone(&meta),
                                    permit,
                                    batches,
                                );
                            } else if pending_bytes >= hard_cap {
                                let batches = std::mem::take(&mut pending);
                                pending_bytes = 0;
                                has_sync_waiter = false;
                                sync_deadline = None;
                                spawn_upload(
                                    Arc::clone(&store),
                                    Arc::clone(&meta),
                                    Arc::clone(&sem),
                                    batches,
                                )
                                .await;
                            }
                        }
                    }
                    Some(FlusherCmd::FlushNow(reply)) => {
                        let batches = std::mem::take(&mut pending);
                        pending_bytes = 0;
                        has_sync_waiter = false;
                        sync_deadline = None;
                        // Wait for any in-flight background uploads to finish first, then flush remaining.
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
                    let batches = std::mem::take(&mut pending);
                    pending_bytes = 0;
                    has_sync_waiter = false;
                    spawn_upload(Arc::clone(&store), Arc::clone(&meta), Arc::clone(&sem), batches).await;
                }
            }
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    let batches = std::mem::take(&mut pending);
                    pending_bytes = 0;
                    has_sync_waiter = false;
                    sync_deadline = None;
                    spawn_upload(Arc::clone(&store), Arc::clone(&meta), Arc::clone(&sem), batches).await;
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

async fn spawn_upload(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    sem: Arc<Semaphore>,
    batches: Vec<PendingBatch>,
) {
    // Acquire permit BEFORE spawning to provide natural backpressure when S3 stalls.
    let Ok(permit) = sem.acquire_owned().await else {
        return;
    };
    spawn_upload_with_permit(store, meta, permit, batches);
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
    pub dry_run: bool,
}

/// Phase 2 of two-phase S3 Streamset GC: lists tombstoned `.bst` objects whose
/// Raft-committed `delete_after_ms <= now_ms` grace window has elapsed, deletes them
/// idempotently from `ObjectStore` (treating `NotFound` as success), and clears them
/// from `MetaStore::complete_gc_objects`.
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
            dry_run,
        });
    }

    let mut deleted = Vec::with_capacity(eligible.len());
    for key in &eligible {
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
        dry_run: false,
    })
}
