//! Multi-partition Streamset flusher.
//!
//! Coalesces committed Kafka `RecordBatch`es from multiple partitions into a single
//! immutable object in `ObjectStore` (`streamsets/seg-{id:016x}.bst`), minimizing
//! S3 PUT calls and enabling zero-data-movement broker failover.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tracing::{debug, warn};

use crate::meta::{MetaStore, SegmentCommit, SegmentEntry};

#[derive(Debug)]
pub struct PendingBatch {
    pub topic: String,
    pub partition: i32,
    pub lease_epoch: u64,
    pub base_offset: i64,
    pub next_offset: i64,
    pub payload: Bytes,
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
    let sem = Arc::new(Semaphore::new(max_in_flight));
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            maybe_cmd = rx.recv() => {
                match maybe_cmd {
                    Some(FlusherCmd::Enqueue(batch)) => {
                        pending_bytes += batch.payload.len();
                        pending.push(batch);
                        // Adaptive Streamset coalescing: if an upload permit is free at
                        // `max_bytes`, flush immediately; if S3 is momentarily saturated,
                        // keep coalescing up to `8 * max_bytes` into a larger object instead
                        // of stalling `rx` and backpressuring PartitionActors.
                        let hard_cap = max_bytes.saturating_mul(8).max(max_bytes);
                        if pending_bytes >= max_bytes {
                            if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                                let batches = std::mem::take(&mut pending);
                                pending_bytes = 0;
                                spawn_upload_with_permit(
                                    Arc::clone(&store),
                                    Arc::clone(&meta),
                                    permit,
                                    batches,
                                );
                            } else if pending_bytes >= hard_cap {
                                let batches = std::mem::take(&mut pending);
                                pending_bytes = 0;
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
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    let batches = std::mem::take(&mut pending);
                    pending_bytes = 0;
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

    let seg_id = meta.next_streamset_id()?;
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u128, |d| d.as_nanos());
    // Globally unique immutable key prevents zombie brokers from overwriting committed objects.
    let object_key = format!("streamsets/seg-{seg_id:016x}-{nonce:032x}.bst");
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
        for b in part_batches {
            buf.extend_from_slice(&b.payload);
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
