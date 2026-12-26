//! Multi-partition Streamset flusher.
//!
//! Coalesces committed Kafka `RecordBatch`es from multiple partitions into a single
//! immutable object in `ObjectStore`
//! (`streamsets/{shard:02x}/seg-{proc_id:016x}-{seq:016x}-{ts:032x}.bst`), minimizing
//! S3 PUT calls and enabling zero-data-movement broker failover.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tracing::{debug, error, warn};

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
    Enqueue(PendingBatch, ByteBudgetPermit),
    FlushNow(oneshot::Sender<Result<FlushStats>>),
}

/// RAII byte-budget permit held from `StreamsetFlusher::enqueue` through coalescing,
/// S3 upload, and Raft commit. Dropping it releases the byte permits and decrements
/// `buffered_bytes`, guaranteeing zero permit leaks on errors or cancellation.
struct ByteBudgetPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    bytes: u64,
    buffered_bytes: Arc<AtomicU64>,
}

impl Drop for ByteBudgetPermit {
    fn drop(&mut self) {
        self.buffered_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Tuning parameters for [`StreamsetFlusher`] batching, Mode-A sync coalescing,
/// byte-bounded backpressure, and concurrent S3 PUT pipelining.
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
    /// Hard broker-wide byte budget across queued, pending-coalesce, and in-flight S3 PUT
    /// payloads. Prevents OOM during prolonged S3 outages or `503 SlowDown` brownouts.
    pub max_buffered_bytes: usize,
    /// Maximum time `enqueue()` waits for byte budget before returning a retriable
    /// backpressure timeout error.
    pub enqueue_timeout: Duration,
    /// Per-attempt timeout for each `ObjectStore::put` call so hung TCP sockets never
    /// permanently pin an in-flight upload permit.
    pub put_attempt_timeout: Duration,
}

impl StreamsetConfig {
    pub fn new(max_bytes: usize, flush_interval: Duration) -> Self {
        Self {
            max_bytes,
            flush_interval,
            sync_coalesce_window: flush_interval.min(Duration::from_millis(15)),
            sync_flush_bytes: max_bytes,
            max_in_flight: 16,
            max_buffered_bytes: 128 * 1024 * 1024,
            enqueue_timeout: Duration::from_secs(10),
            put_attempt_timeout: Duration::from_secs(15),
        }
    }
}

/// Handle to the shared multi-partition `StreamsetFlusher` task.
#[derive(Clone)]
pub struct StreamsetFlusher {
    tx: mpsc::Sender<FlusherCmd>,
    byte_budget: Arc<Semaphore>,
    max_buffered_bytes: usize,
    enqueue_timeout: Duration,
    buffered_bytes: Arc<AtomicU64>,
    backpressure_rejects: Arc<AtomicU64>,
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
        let max_buffered_bytes = cfg
            .max_buffered_bytes
            .clamp(1, Semaphore::MAX_PERMITS.min(u32::MAX as usize));
        let byte_budget = Arc::new(Semaphore::new(max_buffered_bytes));
        let buffered_bytes = Arc::new(AtomicU64::new(0));
        let backpressure_rejects = Arc::new(AtomicU64::new(0));
        tokio::spawn(flusher_loop(store, meta, cfg, rx));
        Self {
            tx,
            byte_budget,
            max_buffered_bytes,
            enqueue_timeout: cfg.enqueue_timeout,
            buffered_bytes,
            backpressure_rejects,
        }
    }

    /// Current bytes held across flusher queue, pending coalesce buffer, and in-flight S3 PUTs.
    pub fn buffered_bytes(&self) -> u64 {
        self.buffered_bytes.load(Ordering::Relaxed)
    }

    /// Total `enqueue()` calls rejected because the global byte budget remained exhausted
    /// past `enqueue_timeout`.
    pub fn backpressure_rejects_total(&self) -> u64 {
        self.backpressure_rejects.load(Ordering::Relaxed)
    }

    pub async fn enqueue(&self, batch: PendingBatch) -> Result<()> {
        if batch.payload.len() > self.max_buffered_bytes {
            self.backpressure_rejects.fetch_add(1, Ordering::Relaxed);
            return Err(anyhow::anyhow!(
                "batch payload ({} bytes) exceeds flusher max_buffered_bytes ({})",
                batch.payload.len(),
                self.max_buffered_bytes
            ));
        }
        let charge = batch.payload.len().max(1);
        let charge_u32 = u32::try_from(charge).unwrap_or(u32::MAX);
        let deadline = tokio::time::Instant::now() + self.enqueue_timeout;
        let permit = match tokio::time::timeout_at(
            deadline,
            Arc::clone(&self.byte_budget).acquire_many_owned(charge_u32),
        )
        .await
        {
            Ok(Ok(p)) => p,
            Ok(Err(_)) => return Err(anyhow::anyhow!("StreamsetFlusher byte budget closed")),
            Err(_) => {
                self.backpressure_rejects.fetch_add(1, Ordering::Relaxed);
                return Err(anyhow::anyhow!(
                    "flusher byte budget exhausted ({} / {} bytes); backpressure timeout after {:?}",
                    self.buffered_bytes.load(Ordering::Relaxed),
                    self.max_buffered_bytes,
                    self.enqueue_timeout
                ));
            }
        };
        let bytes_u64 = charge as u64;
        self.buffered_bytes.fetch_add(bytes_u64, Ordering::Relaxed);
        let guard = ByteBudgetPermit {
            _permit: permit,
            bytes: bytes_u64,
            buffered_bytes: Arc::clone(&self.buffered_bytes),
        };
        match tokio::time::timeout_at(deadline, self.tx.send(FlusherCmd::Enqueue(batch, guard)))
            .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(anyhow::anyhow!("StreamsetFlusher task stopped")),
            Err(_) => {
                self.backpressure_rejects.fetch_add(1, Ordering::Relaxed);
                Err(anyhow::anyhow!(
                    "flusher command queue saturated; enqueue timed out after {:?}",
                    self.enqueue_timeout
                ))
            }
        }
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
    let flush_interval = cfg.flush_interval.max(Duration::from_millis(1));
    let sync_coalesce_window = cfg.sync_coalesce_window;
    let sync_flush_bytes = cfg.sync_flush_bytes.max(1).min(max_bytes);
    let put_attempt_timeout = cfg.put_attempt_timeout;
    let hard_cap = max_bytes.saturating_mul(8).max(max_bytes);

    let mut pending: Vec<PendingBatch> = Vec::new();
    let mut pending_guards: Vec<ByteBudgetPermit> = Vec::new();
    let mut pending_bytes = 0usize;
    let mut has_sync_waiter = false;
    let mut flush_wanted = false;
    let sem = Arc::new(Semaphore::new(max_in_flight));
    // Records the first background flush error since the last `FlushNow` so `flush_now()`
    // never reports a false `Ok` after a drained background upload failed.
    let last_async_err: Arc<std::sync::Mutex<Option<String>>> =
        Arc::new(std::sync::Mutex::new(None));
    // Chained commit barrier: S3 PUTs run concurrently up to `max_in_flight`, while
    // `MetaStore::commit_streamset` and watermark updates execute strictly in submission order.
    let mut prev_commit_done: Option<oneshot::Receiver<()>> = None;
    let mut ticker =
        tokio::time::interval_at(tokio::time::Instant::now() + flush_interval, flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sync_deadline: Option<tokio::time::Instant> = None;

    macro_rules! dispatch_pending {
        ($permit:expr) => {{
            let batches = std::mem::take(&mut pending);
            let guards = std::mem::take(&mut pending_guards);
            pending_bytes = 0;
            has_sync_waiter = false;
            flush_wanted = false;
            sync_deadline = None;
            let (done_tx, done_rx) = oneshot::channel();
            let prev = prev_commit_done.replace(done_rx);
            spawn_upload_with_permit(
                Arc::clone(&store),
                Arc::clone(&meta),
                $permit,
                batches,
                guards,
                put_attempt_timeout,
                prev,
                done_tx,
                Arc::clone(&last_async_err),
            );
        }};
    }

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
                    dispatch_pending!(permit);
                } else {
                    flush_wanted = false;
                    drop(permit);
                }
            }
            maybe_cmd = rx.recv(), if can_recv => {
                match maybe_cmd {
                    Some(FlusherCmd::Enqueue(batch, guard)) => {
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
                        pending_guards.push(guard);
                        let trigger_bytes = if has_sync_waiter {
                            sync_flush_bytes
                        } else {
                            max_bytes
                        };
                        if pending_bytes >= trigger_bytes || flush_wanted {
                            if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                                dispatch_pending!(permit);
                            } else {
                                flush_wanted = true;
                                sync_deadline = None;
                            }
                        }
                    }
                    Some(FlusherCmd::FlushNow(reply)) => {
                        // Drain all earlier in-flight uploads FIRST so newer pending batches
                        // never overtake and commit ahead of older offsets.
                        let _in_flight_drain = sem.acquire_many(max_in_flight as u32).await;
                        prev_commit_done = None;
                        let prior_err = last_async_err
                            .lock()
                            .ok()
                            .and_then(|mut g| g.take());
                        let batches = std::mem::take(&mut pending);
                        let _guards = std::mem::take(&mut pending_guards);
                        pending_bytes = 0;
                        has_sync_waiter = false;
                        flush_wanted = false;
                        sync_deadline = None;
                        let res = if !batches.is_empty() {
                            match flush_batches(&store, &meta, batches, put_attempt_timeout, None)
                                .await
                            {
                                Ok(stats) => match prior_err {
                                    Some(msg) => Err(anyhow::anyhow!(
                                        "prior background Streamset flush failed: {msg}"
                                    )),
                                    None => Ok(stats),
                                },
                                Err(e) => Err(e),
                            }
                        } else if let Some(msg) = prior_err {
                            Err(anyhow::anyhow!(
                                "prior background Streamset flush failed: {msg}"
                            ))
                        } else {
                            Ok(FlushStats {
                                object_key: None,
                                partitions_flushed: 0,
                                bytes_flushed: 0,
                            })
                        };
                        let _ = reply.send(res);
                    }
                    None => {
                        // Drain earlier in-flight uploads BEFORE flushing final pending batches
                        // to preserve strict per-partition offset commit order on shutdown.
                        let _in_flight_drain = sem.acquire_many(max_in_flight as u32).await;
                        if !pending.is_empty() {
                            let batches = std::mem::take(&mut pending);
                            let _guards = std::mem::take(&mut pending_guards);
                            if let Err(e) =
                                flush_batches(&store, &meta, batches, put_attempt_timeout, None)
                                    .await
                            {
                                error!(error = %e, "final Streamset flush on shutdown failed");
                            }
                        }
                        break;
                    }
                }
            }
            _ = sync_sleep => {
                sync_deadline = None;
                if !pending.is_empty() {
                    if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                        dispatch_pending!(permit);
                    } else {
                        flush_wanted = true;
                    }
                }
            }
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                        dispatch_pending!(permit);
                    } else {
                        flush_wanted = true;
                        sync_deadline = None;
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_upload_with_permit(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    permit: tokio::sync::OwnedSemaphorePermit,
    batches: Vec<PendingBatch>,
    _byte_guards: Vec<ByteBudgetPermit>,
    put_attempt_timeout: Duration,
    prev_commit_done: Option<oneshot::Receiver<()>>,
    commit_done_tx: oneshot::Sender<()>,
    last_async_err: Arc<std::sync::Mutex<Option<String>>>,
) {
    tokio::spawn(async move {
        let _permit = permit;
        let _guards = _byte_guards;
        if let Err(e) = flush_batches(
            &store,
            &meta,
            batches,
            put_attempt_timeout,
            prev_commit_done,
        )
        .await
        {
            warn!(error = %e, "concurrent Streamset flush failed");
            if let Ok(mut g) = last_async_err.lock()
                && g.is_none()
            {
                *g = Some(e.to_string());
            }
        }
        let _ = commit_done_tx.send(());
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
    // 256-way high-entropy hex shard prefix distributes S3 PUT load evenly across
    // S3 prefix partitions (avoiding the 3,500 PUT/s single-prefix throttle).
    let mix = proc_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ seq.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let shard = ((mix >> 56) ^ (mix & 0xff)) as u8;
    format!("streamsets/{shard:02x}/seg-{proc_id:016x}-{seq:016x}-{ts:032x}.bst")
}

/// Extracts the maximum Kafka v2 RecordBatch `maxTimestamp` (bytes 35..43) across all
/// concatenated RecordBatches in `payload`. Returns `0` if `payload` is not a valid v2 batch.
fn extract_max_timestamp_ms(payload: &[u8]) -> i64 {
    let mut pos = 0usize;
    let mut max_ts = 0i64;
    while pos + 61 <= payload.len() {
        let batch_len = i32::from_be_bytes(payload[pos + 8..pos + 12].try_into().unwrap());
        if batch_len < 49 {
            break;
        }
        let frame_len = 12usize.saturating_add(batch_len as usize);
        if pos.saturating_add(frame_len) > payload.len() {
            break;
        }
        let magic = payload[pos + 16];
        if magic == 2 {
            let ts = i64::from_be_bytes(payload[pos + 35..pos + 43].try_into().unwrap());
            max_ts = max_ts.max(ts);
        }
        pos += frame_len;
    }
    max_ts
}

/// Groups pending batches by `(topic, partition, lease_epoch)` and contiguous offset runs
/// so each segment preserves exact lease fencing and offset contiguity inside the immutable
/// Streamset object, writes ONE zero-copy object to `ObjectStore`, and commits all segment
/// entries atomically to `MetaStore` in submission order.
async fn flush_batches(
    store: &Arc<dyn ObjectStore>,
    meta: &Arc<dyn MetaStore>,
    batches: Vec<PendingBatch>,
    put_attempt_timeout: Duration,
    prev_commit_done: Option<oneshot::Receiver<()>>,
) -> Result<FlushStats> {
    if batches.is_empty() {
        return Ok(FlushStats {
            object_key: None,
            partitions_flushed: 0,
            bytes_flushed: 0,
        });
    }

    let mut grouped: BTreeMap<(String, i32, u64), Vec<PendingBatch>> = BTreeMap::new();
    for b in batches {
        grouped
            .entry((b.topic.clone(), b.partition, b.lease_epoch))
            .or_default()
            .push(b);
    }

    // Globally unique locally generated object key eliminates an entire Raft consensus
    // round-trip (`NextStreamsetId`) on every flush while preventing zombie overwrites.
    let object_key = next_local_streamset_key();
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut cursor_bytes = 0u64;
    let mut commits = Vec::with_capacity(grouped.len());
    let mut acks: Vec<oneshot::Sender<Result<()>>> = Vec::new();
    let mut watermarks: Vec<(Arc<AtomicI64>, i64)> = Vec::new();

    for ((topic, partition, lease_epoch), mut part_batches) in grouped {
        part_batches.sort_by_key(|b| b.base_offset);
        // Split into strictly contiguous offset runs so a gap never produces a single
        // misleading SegmentEntry spanning missing offsets.
        let mut runs: Vec<Vec<PendingBatch>> = Vec::new();
        for b in part_batches {
            let contiguous = runs
                .last()
                .and_then(|r| r.last())
                .is_some_and(|prev| prev.next_offset == b.base_offset);
            if contiguous {
                runs.last_mut().unwrap().push(b);
            } else {
                runs.push(vec![b]);
            }
        }
        for run in runs {
            let base_offset = run.first().unwrap().base_offset;
            let next_offset = run.last().unwrap().next_offset;
            let byte_offset = cursor_bytes;
            let mut producer_updates = Vec::new();
            let mut max_ts_ms = 0i64;
            for b in run {
                max_ts_ms = max_ts_ms.max(extract_max_timestamp_ms(&b.payload));
                cursor_bytes += b.payload.len() as u64;
                chunks.push(b.payload);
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
            if max_ts_ms <= 0 {
                max_ts_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as i64);
            }
            let byte_len = cursor_bytes - byte_offset;
            commits.push(SegmentCommit {
                topic: topic.clone(),
                partition,
                expected_epoch: lease_epoch,
                entry: SegmentEntry {
                    base_offset,
                    next_offset,
                    object_key: object_key.clone(),
                    byte_offset,
                    byte_len,
                    max_timestamp_ms: max_ts_ms,
                },
                producer_updates,
            });
        }
    }

    let total_bytes = cursor_bytes as usize;
    let partitions_flushed = commits.len();
    let path = ObjectPath::from(object_key.as_str());
    // Zero-copy PutPayload built directly from existing `Bytes` chunks avoids duplicating
    // the entire Streamset payload in RAM.
    let payload = PutPayload::from_iter(chunks);

    // Retry transient ObjectStore PUT failures with per-attempt timeout and full-jitter
    // exponential backoff (extra backoff on S3 `503 SlowDown`) so brief brownouts never
    // drop committed batches and hung sockets never permanently pin upload permits.
    const MAX_PUT_ATTEMPTS: u32 = 6;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let put_res =
            tokio::time::timeout(put_attempt_timeout, store.put(&path, payload.clone())).await;
        match put_res {
            Ok(Ok(_)) => break,
            Ok(Err(e)) if attempt < MAX_PUT_ATTEMPTS => {
                let err_str = e.to_string();
                let is_slowdown = err_str.contains("503") || err_str.contains("SlowDown");
                let cap_ms = (10u64 << (attempt - 1).min(5)) * if is_slowdown { 3 } else { 1 };
                let jitter_seed = (total_bytes as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    ^ u64::from(attempt).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                let backoff_ms = 1 + (jitter_seed % cap_ms.max(1));
                warn!(
                    attempt,
                    backoff_ms,
                    is_slowdown,
                    object_key = %object_key,
                    error = %err_str,
                    "transient ObjectStore PUT failure; retrying with full-jitter backoff"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(_) if attempt < MAX_PUT_ATTEMPTS => {
                let cap_ms = 20u64 << (attempt - 1).min(5);
                let backoff_ms = 1 + ((attempt as u64 * 17) % cap_ms.max(1));
                warn!(
                    attempt,
                    backoff_ms,
                    timeout = ?put_attempt_timeout,
                    object_key = %object_key,
                    "ObjectStore PUT attempt timed out; retrying"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Ok(Err(e)) => {
                // Preserve chained commit barrier transitivity: NEVER signal `commit_done_tx`
                // before `prev_commit_done` completes, otherwise task C can overtake slow task A.
                if let Some(prev) = prev_commit_done {
                    let _ = prev.await;
                }
                let msg = format!("S3 PUT failed after {MAX_PUT_ATTEMPTS} attempts: {e}");
                for tx in acks {
                    let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                }
                return Err(e.into());
            }
            Err(_) => {
                if let Some(prev) = prev_commit_done {
                    let _ = prev.await;
                }
                let msg = format!(
                    "S3 PUT timed out after {MAX_PUT_ATTEMPTS} attempts ({put_attempt_timeout:?}/attempt)"
                );
                for tx in acks {
                    let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                }
                return Err(anyhow::anyhow!("{msg}"));
            }
        }
    }
    // Wait for any earlier upload's metadata commit to finish before committing ours,
    // guaranteeing strictly monotonic per-partition segment commits and watermark updates.
    if let Some(prev) = prev_commit_done {
        let _ = prev.await;
    }
    let meta_commit = Arc::clone(meta);
    let commit_res =
        match tokio::task::spawn_blocking(move || meta_commit.commit_streamset(&commits)).await {
            Ok(res) => res,
            Err(e) => {
                let msg = format!("commit_streamset blocking task panicked: {e}");
                for tx in acks {
                    let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                }
                return Err(anyhow::anyhow!("{msg}"));
            }
        };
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

/// Summary of a single fail-closed orphan S3 Streamset sweep pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanSweepStats {
    pub scanned: usize,
    pub skipped_too_young: usize,
    pub orphans_found: usize,
    pub deleted: usize,
    pub deleted_bytes: u64,
    pub dry_run: bool,
}

/// Safe fail-closed orphan S3 object sweeper:
///
/// Reclaims S3 objects under `streamsets/` that were uploaded by a broker which crashed
/// or was fenced BEFORE committing to Raft (`MetaStateData`).
///
/// Safety guarantees:
///   1. **Age guard**: skips any object younger than `min_age` (set strictly above
///      `2 * commit_deadline + max_clock_skew`) so in-flight Mode A uploads are NEVER touched.
///   2. **Fail-closed metadata guard**: skips any object referenced by any live partition
///      (`is_object_referenced`) OR currently tracked in `pending_gc_objects` (`is_object_pending_gc`).
pub async fn run_orphan_s3_sweeper_once(
    store: &Arc<dyn ObjectStore>,
    meta: &Arc<dyn MetaStore>,
    min_age: Duration,
    now_ms: u64,
    dry_run: bool,
) -> Result<OrphanSweepStats> {
    use futures::TryStreamExt;

    let prefix = ObjectPath::from("streamsets");
    let mut list_stream = store.list(Some(&prefix));
    let mut stats = OrphanSweepStats {
        dry_run,
        ..Default::default()
    };

    let min_age_ms = u64::try_from(min_age.as_millis()).unwrap_or(u64::MAX);
    if min_age_ms == 0 {
        anyhow::bail!("orphan S3 sweeper refuses to run with min_age < 1ms");
    }
    while let Some(obj) = list_stream.try_next().await? {
        let key = obj.location.to_string();
        if !key.ends_with(".bst") {
            continue;
        }
        stats.scanned += 1;
        let last_mod_ms = obj.last_modified.timestamp_millis().max(0) as u64;
        if last_mod_ms == 0 || now_ms.saturating_sub(last_mod_ms) < min_age_ms {
            stats.skipped_too_young += 1;
            continue;
        }
        let meta_chk = Arc::clone(meta);
        let key_chk = key.clone();
        let is_known = tokio::task::spawn_blocking(move || -> Result<bool> {
            Ok(meta_chk.is_object_referenced(&key_chk)?
                || meta_chk.is_object_pending_gc(&key_chk)?)
        })
        .await
        .map_err(|e| anyhow::anyhow!("orphan check blocking task panicked: {e}"))??;
        if is_known {
            continue;
        }
        stats.orphans_found += 1;
        if dry_run {
            continue;
        }
        match store.delete(&obj.location).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                stats.deleted += 1;
                stats.deleted_bytes += obj.size;
            }
            Err(e) => {
                warn!(object_key = %key, error = %e, "failed to delete orphan S3 object; will retry");
            }
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chaos::{ChaosConfig, ChaosObjectStore};
    use crate::meta::RedbMetaStore;
    use object_store::memory::InMemory;
    use std::collections::HashSet;

    #[test]
    fn streamset_key_has_high_entropy_shard_prefix() {
        let mut shards = HashSet::new();
        for _ in 0..64 {
            let key = next_local_streamset_key();
            assert!(
                key.starts_with("streamsets/"),
                "unexpected key prefix: {key}"
            );
            let parts: Vec<&str> = key.split('/').collect();
            assert_eq!(
                parts.len(),
                3,
                "expected streamsets/<shard>/seg-..., got {key}"
            );
            assert_eq!(
                parts[1].len(),
                2,
                "expected 2-hex-digit shard, got {}",
                parts[1]
            );
            assert!(u8::from_str_radix(parts[1], 16).is_ok());
            shards.insert(parts[1].to_string());
        }
        assert!(
            shards.len() >= 16,
            "expected high-entropy distribution across hex shards, got only {} distinct shards",
            shards.len()
        );
    }

    #[tokio::test]
    async fn streamset_byte_budget_bounds_memory_and_recovers_after_s3_blackout() {
        let dir = std::env::temp_dir().join(format!(
            "borges-budget-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let chaos = Arc::new(ChaosObjectStore::new(
            mem,
            ChaosConfig {
                seed: 7,
                put_fail_pct: 0,
                get_fail_pct: 0,
                max_delay_ms: 0,
            },
        ));
        // Simulate a severe S3 blackout (5s hung PUTs).
        chaos.set_hung_delay_ms(5_000);
        let store: Arc<dyn ObjectStore> = chaos.clone();
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());
        meta.create_topic("bp", 1).unwrap();
        let pm = meta.acquire_partition_lease("bp", 0).unwrap();

        let mut cfg = StreamsetConfig::new(16 * 1024, Duration::from_millis(20));
        cfg.max_in_flight = 1;
        cfg.max_buffered_bytes = 64 * 1024;
        cfg.enqueue_timeout = Duration::from_millis(60);
        cfg.put_attempt_timeout = Duration::from_millis(120);

        let flusher = StreamsetFlusher::spawn_with_config(store, meta, cfg);

        // Fire 12 × 16 KiB = 192 KiB (3× the 64 KiB byte budget) during S3 blackout.
        let payload = Bytes::from(vec![0xABu8; 16 * 1024]);
        let mut rejected = 0usize;
        for i in 0..12i64 {
            let res = flusher
                .enqueue(PendingBatch {
                    topic: "bp".into(),
                    partition: 0,
                    lease_epoch: pm.lease_epoch,
                    base_offset: i,
                    next_offset: i + 1,
                    payload: payload.clone(),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                })
                .await;
            assert!(
                flusher.buffered_bytes() <= cfg.max_buffered_bytes as u64,
                "buffered_bytes {} exceeded hard budget {}",
                flusher.buffered_bytes(),
                cfg.max_buffered_bytes
            );
            if res.is_err() {
                rejected += 1;
            }
        }
        assert!(
            rejected > 0 && flusher.backpressure_rejects_total() > 0,
            "byte budget MUST reject excess batches during S3 blackout instead of OOMing"
        );

        // Clear S3 blackout; all in-flight permits must drain back to 0 and fresh writes succeed!
        chaos.set_hung_delay_ms(0);
        let _ = flusher.flush_now().await;
        // Wait briefly for any timed-out background tasks to drop their permits.
        for _ in 0..20 {
            if flusher.buffered_bytes() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            flusher.buffered_bytes(),
            0,
            "all byte-budget permits must be released after S3 recovery"
        );

        let (ack_tx, ack_rx) = oneshot::channel();
        flusher
            .enqueue(PendingBatch {
                topic: "bp".into(),
                partition: 0,
                lease_epoch: pm.lease_epoch,
                base_offset: 100,
                next_offset: 101,
                payload: Bytes::from_static(b"post-recovery"),
                producer_update: None,
                flushed_watermark: None,
                ack: Some(ack_tx),
            })
            .await
            .unwrap();
        ack_rx.await.unwrap().unwrap();
        assert_eq!(flusher.buffered_bytes(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn orphan_s3_sweeper_deletes_aged_orphans_and_preserves_inflight_and_live() {
        let dir = std::env::temp_dir().join(format!(
            "borges-orphan-sweep-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());
        meta.create_topic("orp", 1).unwrap();
        let pm = meta.acquire_partition_lease("orp", 0).unwrap();

        let live_key = "streamsets/aa/seg-live.bst";
        let orphan_key = "streamsets/bb/seg-orphan.bst";
        store
            .put(
                &ObjectPath::from(live_key),
                PutPayload::from_static(b"live"),
            )
            .await
            .unwrap();
        store
            .put(
                &ObjectPath::from(orphan_key),
                PutPayload::from_static(b"orphan-leaked"),
            )
            .await
            .unwrap();
        meta.commit_streamset(&[SegmentCommit {
            topic: "orp".into(),
            partition: 0,
            expected_epoch: pm.lease_epoch,
            entry: SegmentEntry {
                base_offset: 0,
                next_offset: 1,
                object_key: live_key.into(),
                byte_offset: 0,
                byte_len: 4,
                max_timestamp_ms: 0,
            },
            producer_updates: vec![],
        }])
        .unwrap();

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        // 1. With min_age = 60s at `now_ms`, orphan is too young (models in-flight Mode A PUT):
        // sweeper MUST skip it!
        let young =
            run_orphan_s3_sweeper_once(&store, &meta, Duration::from_secs(60), now_ms, false)
                .await
                .unwrap();
        assert_eq!(young.deleted, 0);
        assert_eq!(young.skipped_too_young, 2);
        assert!(store.head(&ObjectPath::from(orphan_key)).await.is_ok());

        // 2. After 120s elapse (`now_ms + 120_000`), sweeper deletes ONLY `orphan_key` and
        // preserves `live_key`!
        let aged = run_orphan_s3_sweeper_once(
            &store,
            &meta,
            Duration::from_secs(60),
            now_ms + 120_000,
            false,
        )
        .await
        .unwrap();
        assert_eq!(aged.orphans_found, 1);
        assert_eq!(aged.deleted, 1);
        assert_eq!(aged.deleted_bytes, 13);
        assert!(store.head(&ObjectPath::from(orphan_key)).await.is_err());
        assert!(store.head(&ObjectPath::from(live_key)).await.is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn orphan_s3_sweeper_fails_closed_on_metadata_error() {
        struct FailingRefCheckMeta(Arc<dyn MetaStore>);

        impl MetaStore for FailingRefCheckMeta {
            fn create_topic(&self, topic: &str, num_partitions: i32) -> anyhow::Result<bool> {
                self.0.create_topic(topic, num_partitions)
            }
            fn list_topics(&self) -> anyhow::Result<Vec<(String, i32)>> {
                self.0.list_topics()
            }
            fn acquire_partition_lease(
                &self,
                topic: &str,
                partition: i32,
            ) -> anyhow::Result<crate::meta::PartitionMeta> {
                self.0.acquire_partition_lease(topic, partition)
            }
            fn get_partition_meta(
                &self,
                topic: &str,
                partition: i32,
            ) -> anyhow::Result<crate::meta::PartitionMeta> {
                self.0.get_partition_meta(topic, partition)
            }
            fn commit_streamset(
                &self,
                commits: &[SegmentCommit],
            ) -> std::result::Result<(), crate::meta::MetaError> {
                self.0.commit_streamset(commits)
            }
            fn next_streamset_id(&self) -> anyhow::Result<u64> {
                self.0.next_streamset_id()
            }
            fn commit_consumer_offset(
                &self,
                group_id: &str,
                topic: &str,
                partition: i32,
                offset: i64,
            ) -> anyhow::Result<()> {
                self.0
                    .commit_consumer_offset(group_id, topic, partition, offset)
            }
            fn fetch_consumer_offset(
                &self,
                group_id: &str,
                topic: &str,
                partition: i32,
            ) -> anyhow::Result<Option<i64>> {
                self.0.fetch_consumer_offset(group_id, topic, partition)
            }
            fn is_object_referenced(&self, _object_key: &str) -> anyhow::Result<bool> {
                anyhow::bail!("injected metadata lookup failure")
            }
        }

        let dir =
            std::env::temp_dir().join(format!("borges-orphan-fail-closed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let inner: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());
        let meta: Arc<dyn MetaStore> = Arc::new(FailingRefCheckMeta(inner));

        let key = "streamsets/cc/seg-must-survive.bst";
        store
            .put(
                &ObjectPath::from(key),
                PutPayload::from_static(b"important"),
            )
            .await
            .unwrap();

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let res = run_orphan_s3_sweeper_once(
            &store,
            &meta,
            Duration::from_secs(60),
            now_ms + 3_600_000,
            false,
        )
        .await;
        assert!(
            res.is_err(),
            "GC sweeper MUST propagate error and fail closed when metadata lookup returns Err"
        );
        assert!(
            store.head(&ObjectPath::from(key)).await.is_ok(),
            "S3 object MUST survive metadata error during orphan sweep"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn streamset_flush_rejects_cross_epoch_bypass_and_splits_gaps() {
        let dir =
            std::env::temp_dir().join(format!("borges-streamset-epoch-gap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());
        meta.create_topic("ep", 1).unwrap();
        let _ = meta.acquire_partition_lease("ep", 0).unwrap();
        let pm = meta.acquire_partition_lease("ep", 0).unwrap();
        assert_eq!(pm.lease_epoch, 2);

        // 1. Stale-epoch (1) + current-epoch (2) batch MUST NOT coalesce under epoch 2;
        // MetaStore MUST fence the stale batch!
        let cross_epoch_res = flush_batches(
            &store,
            &meta,
            vec![
                PendingBatch {
                    topic: "ep".into(),
                    partition: 0,
                    lease_epoch: 1,
                    base_offset: 0,
                    next_offset: 1,
                    payload: Bytes::from_static(b"stale"),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                },
                PendingBatch {
                    topic: "ep".into(),
                    partition: 0,
                    lease_epoch: 2,
                    base_offset: 1,
                    next_offset: 2,
                    payload: Bytes::from_static(b"fresh"),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                },
            ],
            Duration::from_secs(5),
            None,
        )
        .await;
        assert!(
            cross_epoch_res.is_err(),
            "stale epoch=1 batch must be fenced instead of coalesced under epoch=2"
        );

        // 2. Non-contiguous offsets [0..1) and [5..6) on the same epoch MUST split into
        // two distinct SegmentEntries instead of one misleading [0..6) entry.
        let stats = flush_batches(
            &store,
            &meta,
            vec![
                PendingBatch {
                    topic: "ep".into(),
                    partition: 0,
                    lease_epoch: 2,
                    base_offset: 0,
                    next_offset: 1,
                    payload: Bytes::from_static(b"aaaa"),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                },
                PendingBatch {
                    topic: "ep".into(),
                    partition: 0,
                    lease_epoch: 2,
                    base_offset: 5,
                    next_offset: 6,
                    payload: Bytes::from_static(b"bbbb"),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                },
            ],
            Duration::from_secs(5),
            None,
        )
        .await
        .unwrap();
        assert_eq!(stats.partitions_flushed, 2);
        let updated = meta.get_partition_meta("ep", 0).unwrap();
        assert_eq!(updated.segments.len(), 2);
        assert_eq!(
            (
                updated.segments[0].base_offset,
                updated.segments[0].next_offset
            ),
            (0, 1)
        );
        assert_eq!(
            (
                updated.segments[1].base_offset,
                updated.segments[1].next_offset
            ),
            (5, 6)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn orphan_s3_sweeper_ignores_non_bst_objects() {
        let dir =
            std::env::temp_dir().join(format!("borges-orphan-non-bst-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());

        let non_bst = "streamsets/README.txt";
        store
            .put(&ObjectPath::from(non_bst), PutPayload::from_static(b"keep"))
            .await
            .unwrap();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let stats = run_orphan_s3_sweeper_once(
            &store,
            &meta,
            Duration::from_secs(60),
            now_ms + 3_600_000,
            false,
        )
        .await
        .unwrap();
        assert_eq!(stats.scanned, 0);
        assert_eq!(stats.deleted, 0);
        assert!(store.head(&ObjectPath::from(non_bst)).await.is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Verifies that if middle task B fails all S3 PUT attempts while earlier task A is still
    /// uploading, task B still waits for A's barrier before releasing task C so C never overtakes A.
    #[tokio::test]
    async fn streamset_chained_barrier_survives_middle_put_failure() {
        let dir = std::env::temp_dir().join(format!(
            "borges-barrier-transitivity-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let chaos = Arc::new(ChaosObjectStore::new(
            mem,
            ChaosConfig {
                seed: 1,
                put_fail_pct: 0,
                get_fail_pct: 0,
                max_delay_ms: 0,
            },
        ));
        let store: Arc<dyn ObjectStore> = chaos.clone();
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());
        meta.create_topic("bar", 2).unwrap();
        let pm0 = meta.acquire_partition_lease("bar", 0).unwrap();
        let pm1 = meta.acquire_partition_lease("bar", 1).unwrap();

        let (a_done_tx, a_done_rx) = oneshot::channel::<()>();
        let (b_done_tx, b_done_rx) = oneshot::channel::<()>();
        let (c_ack_tx, c_ack_rx) = oneshot::channel::<Result<()>>();

        // Task B runs with partitioned S3 so all 6 PUT attempts fail immediately, while Task A
        // has NOT yet signaled `a_done_tx`.
        chaos.set_partitioned(true);
        let st_b = Arc::clone(&store);
        let mt_b = Arc::clone(&meta);
        let task_b = tokio::spawn(async move {
            let _ = flush_batches(
                &st_b,
                &mt_b,
                vec![PendingBatch {
                    topic: "bar".into(),
                    partition: 1,
                    lease_epoch: pm1.lease_epoch,
                    base_offset: 0,
                    next_offset: 1,
                    payload: Bytes::from_static(b"b-fails"),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                }],
                Duration::from_millis(50),
                Some(a_done_rx),
            )
            .await;
            let _ = b_done_tx.send(());
        });

        // Wait briefly for B to exhaust PUT retries, then unpartition S3 and launch Task C.
        tokio::time::sleep(Duration::from_millis(200)).await;
        chaos.set_partitioned(false);

        let st_c = Arc::clone(&store);
        let mt_c = Arc::clone(&meta);
        let task_c = tokio::spawn(async move {
            flush_batches(
                &st_c,
                &mt_c,
                vec![PendingBatch {
                    topic: "bar".into(),
                    partition: 0,
                    lease_epoch: pm0.lease_epoch,
                    base_offset: 0,
                    next_offset: 1,
                    payload: Bytes::from_static(b"c-succeeds"),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: Some(c_ack_tx),
                }],
                Duration::from_millis(200),
                Some(b_done_rx),
            )
            .await
        });

        // While Task A is still in flight, Task C MUST NOT commit!
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            meta.get_partition_meta("bar", 0)
                .unwrap()
                .segments
                .is_empty(),
            "Task C overtook slow Task A when middle Task B failed PUT!"
        );

        // Once Task A finishes, B releases C, and C commits cleanly.
        let _ = a_done_tx.send(());
        let _ = task_b.await;
        task_c.await.unwrap().unwrap();
        c_ack_rx.await.unwrap().unwrap();
        assert_eq!(meta.get_partition_meta("bar", 0).unwrap().segments.len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
