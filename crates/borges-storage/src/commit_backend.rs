//! Write-path durability cage (`CommitBackend`).
//!
//! Isolates all write persistence details (`S3Native` vs `LocalWal`, plus future
//! shared cloud-disk WAL backends) behind a single narrow interface so
//! `PartitionActor`, `ChunkCache`, `GroupCoordinator`, metadata, and Lakehouse
//! never depend on disk or WAL mechanics directly.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use borges_wal::{WalAppendResult, WalBackend};
use bytes::{BufMut, Bytes, BytesMut};
use tokio::sync::oneshot;

use crate::meta::ProducerSeqState;
use crate::streamset::{PendingBatch, StreamsetFlusher};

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

/// Decodes a self-describing storage WAL envelope written by `CommitBackend::LocalWal`.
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

/// A single offset-patched batch passed into [`CommitBackend::commit_group`].
pub(crate) struct CommitItem<'a> {
    pub base_offset: i64,
    pub next_offset: i64,
    pub payload: &'a Bytes,
    pub producer_update: Option<(i64, ProducerSeqState)>,
}

/// Error returned by [`CommitBackend::commit_group`].
pub(crate) struct CommitError {
    pub err: anyhow::Error,
    /// `true` when the remote durability quorum (S3 + Raft) may have committed
    /// the write despite the error (e.g. lost reply / leader failover), requiring
    /// the partition actor to resync `(next_offset, producer_states)` from `MetaStore`.
    pub uncertain_remote: bool,
}

fn encode_wal_envelope(
    topic: &str,
    partition: i32,
    base_offset: i64,
    end_offset: i64,
    items: &[CommitItem<'_>],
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
    for item in items {
        buf.put_slice(item.payload);
    }
    buf.freeze()
}

/// Thin write-path durability cage isolating persistence mechanics from the rest of Borges.
///
/// - [`CommitBackend::S3Native`]: zero local WAL I/O; ACKs only after S3 PUT + Raft/MetaStore
///   commit (RPO=0, stateless). Works identically on standard S3 and S3 Express One Zone / GCS Rapid.
/// - [`CommitBackend::LocalWal`]: ACKs immediately after local WAL sync (`durability=local`,
///   1–5ms) and uploads to S3 asynchronously via `StreamsetFlusher` (if configured).
#[derive(Clone)]
pub(crate) enum CommitBackend {
    S3Native {
        flusher: StreamsetFlusher,
    },
    LocalWal {
        wal: WalBackend,
        flusher: Option<StreamsetFlusher>,
    },
}

impl CommitBackend {
    /// Human-readable backend name (`"s3"` or underlying WAL backend name).
    #[inline]
    pub(crate) fn backend_name(&self) -> &'static str {
        match self {
            Self::S3Native { .. } => "s3",
            Self::LocalWal { wal, .. } => wal.backend_name(),
        }
    }

    /// Returns `true` when the backend benefits from a brief 1ms micro-coalesce window
    /// to share a single remote PUT across concurrent producers on the same partition.
    #[inline]
    pub(crate) fn wants_micro_coalesce(&self) -> bool {
        matches!(self, Self::S3Native { .. })
    }

    /// Returns `true` when segments are asynchronously or synchronously tiered to object storage.
    #[inline]
    pub(crate) fn has_object_tiering(&self) -> bool {
        match self {
            Self::S3Native { .. } => true,
            Self::LocalWal { flusher, .. } => flusher.is_some(),
        }
    }

    /// Returns the lower-bound uploaded offset that `TailCache` eviction must respect
    /// so unflushed batches are never evicted before reaching S3.
    #[inline]
    pub(crate) fn eviction_watermark(&self, flushed_s3_offset: &AtomicI64) -> Option<i64> {
        if self.has_object_tiering() {
            Some(flushed_s3_offset.load(Ordering::Acquire))
        } else {
            None
        }
    }

    /// Commits a coalesced group of batches according to this backend's durability contract.
    pub(crate) async fn commit_group(
        &self,
        topic: &str,
        partition: i32,
        lease_epoch: u64,
        items: &[CommitItem<'_>],
        total_payload_bytes: usize,
        flushed_s3_offset: &Arc<AtomicI64>,
    ) -> std::result::Result<WalAppendResult, CommitError> {
        debug_assert!(!items.is_empty());
        match self {
            Self::S3Native { flusher } => {
                let mut ack_rx = None;
                let last_idx = items.len() - 1;
                for (idx, item) in items.iter().enumerate() {
                    let ack = if idx == last_idx {
                        let (tx, rx) = oneshot::channel();
                        ack_rx = Some(rx);
                        Some(tx)
                    } else {
                        None
                    };
                    flusher
                        .enqueue(PendingBatch {
                            topic: topic.to_string(),
                            partition,
                            lease_epoch,
                            base_offset: item.base_offset,
                            next_offset: item.next_offset,
                            payload: item.payload.clone(),
                            producer_update: item.producer_update.clone(),
                            flushed_watermark: Some(Arc::clone(flushed_s3_offset)),
                            ack,
                        })
                        .await
                        .map_err(|err| CommitError {
                            err,
                            uncertain_remote: true,
                        })?;
                }
                if let Some(rx) = ack_rx {
                    rx.await
                        .unwrap_or_else(|_| Err(anyhow::anyhow!("flusher closed")))
                        .map_err(|err| CommitError {
                            err,
                            uncertain_remote: true,
                        })?;
                }
                Ok(WalAppendResult {
                    wal_offset: 0,
                    handoff_ns: 0,
                    io_ns: 0,
                    group_batch_size: items.len(),
                })
            }
            Self::LocalWal { wal, flusher } => {
                let first_base_offset = items[0].base_offset;
                let end_offset = items[items.len() - 1].next_offset;
                let wal_payload = encode_wal_envelope(
                    topic,
                    partition,
                    first_base_offset,
                    end_offset,
                    items,
                    total_payload_bytes,
                );
                let wal_res = wal
                    .append_sharded(Some(partition as usize), wal_payload)
                    .await
                    .map_err(|err| CommitError {
                        err,
                        uncertain_remote: false,
                    })?;

                // Enqueue into StreamsetFlusher BEFORE returning so any subsequent
                // `flush_streamsets()` (e.g. graceful SIGTERM drain) observes every ACKed batch.
                if let Some(flusher) = flusher {
                    for item in items {
                        if let Err(e) = flusher
                            .enqueue(PendingBatch {
                                topic: topic.to_string(),
                                partition,
                                lease_epoch,
                                base_offset: item.base_offset,
                                next_offset: item.next_offset,
                                payload: item.payload.clone(),
                                producer_update: item.producer_update.clone(),
                                flushed_watermark: Some(Arc::clone(flushed_s3_offset)),
                                ack: None,
                            })
                            .await
                        {
                            tracing::warn!(
                                topic = %topic,
                                partition,
                                base_offset = item.base_offset,
                                error = %e,
                                "LocalWal async StreamsetFlusher enqueue failed"
                            );
                        }
                    }
                }
                Ok(wal_res)
            }
        }
    }

    /// Re-enqueues a recovered unflushed WAL batch into S3 tiering (if enabled).
    pub(crate) async fn enqueue_recovered(
        &self,
        lease_epoch: u64,
        batch: RecoveredWalBatch,
        flushed_s3_offset: &Arc<AtomicI64>,
    ) {
        let flusher = match self {
            Self::S3Native { flusher } => Some(flusher),
            Self::LocalWal { flusher, .. } => flusher.as_ref(),
        };
        if let Some(flusher) = flusher {
            let topic = batch.topic.clone();
            let partition = batch.partition;
            let base_offset = batch.base_offset;
            if let Err(e) = flusher
                .enqueue(PendingBatch {
                    topic: batch.topic,
                    partition,
                    lease_epoch,
                    base_offset,
                    next_offset: batch.end_offset,
                    payload: batch.payload,
                    producer_update: None,
                    flushed_watermark: Some(Arc::clone(flushed_s3_offset)),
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
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_envelope_round_trip_preserves_topic_offsets_and_payload() {
        let p1 = Bytes::from_static(b"batch-1");
        let p2 = Bytes::from_static(b"-batch-2");
        let items = vec![
            CommitItem {
                base_offset: 10,
                next_offset: 15,
                payload: &p1,
                producer_update: None,
            },
            CommitItem {
                base_offset: 15,
                next_offset: 20,
                payload: &p2,
                producer_update: None,
            },
        ];
        let env = encode_wal_envelope("orders", 3, 10, 20, &items, p1.len() + p2.len());
        let decoded = decode_wal_envelope(&env).expect("valid WAL envelope");
        assert_eq!(decoded.topic, "orders");
        assert_eq!(decoded.partition, 3);
        assert_eq!(decoded.base_offset, 10);
        assert_eq!(decoded.end_offset, 20);
        assert_eq!(decoded.payload, Bytes::from_static(b"batch-1-batch-2"));
    }
}
