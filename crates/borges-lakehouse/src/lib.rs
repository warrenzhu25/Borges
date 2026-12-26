//! Zero-ETL Lakehouse Compactor & Cold Parquet Replay for Borges.
//!
//! - Decodes committed Kafka `RecordBatch` v2 segments from `ObjectStore` and
//!   encodes Zstd-compressed Parquet files on a **dedicated `rayon` CPU pool**
//!   so CPU-heavy columnar encoding never starves Tokio network tasks.
//! - Commits an Iceberg-style table metadata snapshot recording
//!   `committed_kafka_offsets` for Exactly-Once idempotency and per-file
//!   `(partition, min_offset, max_offset)` bounds for manifest pruning.
//! - Supports cold Kafka `Fetch` replay directly from Parquet after raw
//!   Streamset log objects have been garbage-collected.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use arrow::array::{
    Array, BinaryArray, BinaryBuilder, Int32Array, Int32Builder, Int64Array, Int64Builder,
    RecordBatch,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use borges_proto::{DecodedRecord, build_single_record_batch_full, decode_record_batches};
use borges_storage::{ColdReader, GcStats, MetaStore, PruneSegmentEntry, run_streamset_gc_once};
use bytes::{Bytes, BytesMut};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

/// Fixed wide-table schema for schema-less Kafka topics in Lakehouse Parquet.
pub fn topic_table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("_partition", DataType::Int32, false),
        Field::new("_offset", DataType::Int64, false),
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("_key", DataType::Binary, true),
        Field::new("_value", DataType::Binary, true),
    ]))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionOffsetBounds {
    pub partition: i32,
    pub min_offset: i64,
    pub max_offset: i64,
    pub row_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetFileMeta {
    pub object_key: String,
    pub byte_len: usize,
    pub total_rows: usize,
    pub partitions: Vec<PartitionOffsetBounds>,
}

/// Iceberg-style table snapshot metadata with Exactly-Once Kafka offset watermarks.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableSnapshot {
    pub snapshot_id: u64,
    pub topic: String,
    /// Per-partition next uncommitted offset (acts as Exactly-Once watermark).
    pub committed_kafka_offsets: HashMap<i32, i64>,
    pub data_files: Vec<ParquetFileMeta>,
}

/// Maximum raw Streamset bytes loaded in a single compaction cycle (128 MiB)
/// to bound compactor peak RAM on large backlogs while guaranteeing forward progress.
const MAX_COMPACTION_RAW_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct CompactionReport {
    pub snapshot_id: u64,
    pub rows_compacted: usize,
    pub parquet_bytes: usize,
    pub object_key: Option<String>,
}

impl CompactionReport {
    fn empty(snapshot_id: u64) -> Self {
        Self {
            snapshot_id,
            rows_compacted: 0,
            parquet_bytes: 0,
            object_key: None,
        }
    }
}

/// Summary of one automatic Lakehouse compaction + two-phase Streamset GC cycle.
#[derive(Debug, Clone, Default)]
pub struct CompactionGcCycleReport {
    pub topics_scanned: usize,
    pub rows_compacted: usize,
    pub segments_pruned: usize,
    pub gc: GcStats,
}

/// Runs Parquet compaction on a dedicated `rayon` CPU pool isolated from Tokio.
pub struct LakehouseCompactor {
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    cpu_pool: Arc<rayon::ThreadPool>,
}

impl LakehouseCompactor {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        meta: Arc<dyn MetaStore>,
        cpu_threads: usize,
    ) -> Result<Self> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(cpu_threads.max(1))
            .thread_name(|i| format!("borges-lakehouse-cpu-{i}"))
            .build()
            .context("building lakehouse rayon CPU pool")?;
        Ok(Self {
            store,
            meta,
            cpu_pool: Arc::new(pool),
        })
    }

    fn snapshot_path(topic: &str) -> ObjectPath {
        ObjectPath::from(format!("lakehouse/{topic}/metadata/current.snapshot.json"))
    }

    async fn run_cpu<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.cpu_pool.spawn(move || {
            let _ = tx.send(f());
        });
        rx.await
            .map_err(|_| anyhow::anyhow!("lakehouse CPU worker dropped reply"))?
    }

    async fn load_snapshot_with_version(
        &self,
        topic: &str,
    ) -> Result<(TableSnapshot, Option<UpdateVersion>)> {
        let path = Self::snapshot_path(topic);
        match self.store.get(&path).await {
            Ok(resp) => {
                let ver = UpdateVersion {
                    e_tag: resp.meta.e_tag.clone(),
                    version: resp.meta.version.clone(),
                };
                let bytes = resp.bytes().await?;
                let snap: TableSnapshot = serde_json::from_slice(&bytes)?;
                Ok((snap, Some(ver)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok((
                TableSnapshot {
                    snapshot_id: 0,
                    topic: topic.to_string(),
                    committed_kafka_offsets: HashMap::new(),
                    data_files: Vec::new(),
                },
                None,
            )),
            Err(e) => Err(e.into()),
        }
    }

    /// Loads the latest committed `TableSnapshot` for `topic`, or a fresh empty one.
    pub async fn load_snapshot(&self, topic: &str) -> Result<TableSnapshot> {
        Ok(self.load_snapshot_with_version(topic).await?.0)
    }

    /// Compacts uncommitted Streamset segments for `topic` (bounded to
    /// `MAX_COMPACTION_RAW_BYTES` per cycle) into a Zstd-compressed Parquet file and
    /// CAS-advances the Iceberg-style `TableSnapshot` (Exactly-Once via `committed_kafka_offsets`).
    pub async fn compact_topic(&self, topic: &str) -> Result<CompactionReport> {
        let topics = self.meta.list_topics()?;
        let Some((_, num_partitions)) = topics.into_iter().find(|(t, _)| t == topic) else {
            let snap = self.load_snapshot(topic).await?;
            return Ok(CompactionReport::empty(snap.snapshot_id));
        };
        Ok(self.compact_topic_inner(topic, num_partitions).await?.0)
    }

    async fn compact_topic_inner(
        &self,
        topic: &str,
        num_partitions: i32,
    ) -> Result<(CompactionReport, TableSnapshot)> {
        let (mut snap, prev_version) = self.load_snapshot_with_version(topic).await?;

        // 1. Collect uncommitted raw segment bytes from ObjectStore (bounded per cycle).
        let mut raw_chunks: Vec<(i32, i64, Bytes)> = Vec::new();
        let mut collected_bytes = 0usize;
        'collect: for pid in 0..num_partitions {
            let watermark = snap.committed_kafka_offsets.get(&pid).copied().unwrap_or(0);
            let pmeta = self.meta.get_partition_meta(topic, pid)?;
            for seg in &pmeta.segments {
                if seg.next_offset <= watermark {
                    continue;
                }
                let seg_len = seg.byte_len as usize;
                if !raw_chunks.is_empty()
                    && collected_bytes.saturating_add(seg_len) > MAX_COMPACTION_RAW_BYTES
                {
                    break 'collect;
                }
                let path = ObjectPath::from(seg.object_key.as_str());
                let range = seg.byte_offset..(seg.byte_offset + seg.byte_len);
                let bytes = self.store.get_range(&path, range).await?;
                collected_bytes = collected_bytes.saturating_add(bytes.len());
                raw_chunks.push((pid, watermark, bytes));
            }
        }

        if raw_chunks.is_empty() {
            let report = CompactionReport::empty(snap.snapshot_id);
            return Ok((report, snap));
        }

        // 2. Offload decoding + Arrow conversion + Zstd Parquet encoding to dedicated rayon CPU pool.
        let (parquet_bytes, bounds, new_watermarks, total_rows) = self
            .run_cpu(move || encode_chunks_to_parquet(raw_chunks))
            .await?;

        if total_rows == 0 {
            let report = CompactionReport::empty(snap.snapshot_id);
            return Ok((report, snap));
        }

        // 3. Write immutable Parquet file with a unique nonce suffix so concurrent compactors
        //    never overwrite the same data object, then CAS-commit updated snapshot.
        let next_snap_id = snap.snapshot_id + 1;
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u64, |d| d.as_nanos() as u64)
            ^ (std::process::id() as u64).rotate_left(32);
        let object_key =
            format!("lakehouse/{topic}/data/part-{next_snap_id:016x}-{nonce:016x}.parquet");
        let parquet_len = parquet_bytes.len();
        self.store
            .put(
                &ObjectPath::from(object_key.as_str()),
                PutPayload::from_bytes(parquet_bytes),
            )
            .await?;

        snap.snapshot_id = next_snap_id;
        for (pid, next_off) in new_watermarks {
            snap.committed_kafka_offsets.insert(pid, next_off);
        }
        snap.data_files.push(ParquetFileMeta {
            object_key: object_key.clone(),
            byte_len: parquet_len,
            total_rows,
            partitions: bounds,
        });

        let snap_json = serde_json::to_vec(&snap)?;
        let put_mode = match prev_version {
            Some(ver) if ver.e_tag.is_some() || ver.version.is_some() => PutMode::Update(ver),
            Some(_) => PutMode::Overwrite,
            None => PutMode::Create,
        };
        self.store
            .put_opts(
                &Self::snapshot_path(topic),
                PutPayload::from_bytes(Bytes::from(snap_json)),
                PutOptions::from(put_mode),
            )
            .await
            .context("CAS committing Lakehouse TableSnapshot")?;

        debug!(
            topic,
            snapshot_id = next_snap_id,
            rows = total_rows,
            parquet_bytes = parquet_len,
            "committed Lakehouse Parquet snapshot"
        );

        let report = CompactionReport {
            snapshot_id: next_snap_id,
            rows_compacted: total_rows,
            parquet_bytes: parquet_len,
            object_key: Some(object_key),
        };
        Ok((report, snap))
    }

    /// Runs one end-to-end Lakehouse compaction + two-phase safe S3 Streamset GC cycle:
    /// 1. Compacts all topics with uncommitted Streamsets into Parquet snapshots.
    /// 2. Phase 1 GC: prunes compacted segment pointers in `MetaStore` (tombstoning only
    ///    Streamset objects with zero remaining cross-partition references for `now + grace`).
    /// 3. Phase 2 GC: deletes tombstoned S3 objects whose grace window has elapsed.
    pub async fn compact_and_gc_cycle(
        &self,
        grace_window: Duration,
        dry_run: bool,
    ) -> Result<CompactionGcCycleReport> {
        let topics = self.meta.list_topics()?;
        let mut total_rows = 0usize;
        let mut prune_entries = Vec::new();

        for (topic, num_partitions) in &topics {
            match self.compact_topic_inner(topic, *num_partitions).await {
                Ok((report, snap)) => {
                    total_rows += report.rows_compacted;
                    for (partition, up_to_offset) in snap.committed_kafka_offsets {
                        if up_to_offset > 0 {
                            prune_entries.push(PruneSegmentEntry {
                                topic: topic.clone(),
                                partition,
                                up_to_offset,
                            });
                        }
                    }
                }
                Err(e) => {
                    warn!(topic = %topic, error = %e, "background Lakehouse compaction failed");
                }
            }
        }

        // Compute `now_ms` and `delete_after_ms` AFTER compaction finishes so slow compaction
        // never eats into the two-phase GC grace window. Respect `dry_run` by skipping Phase 1
        // destructive metadata pruning when `dry_run == true`.
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u64, |d| d.as_millis() as u64);
        let grace_ms = u64::try_from(grace_window.as_millis()).unwrap_or(u64::MAX);
        let delete_after_ms = now_ms.saturating_add(grace_ms);

        let segments_pruned = if !dry_run && !prune_entries.is_empty() {
            let meta = Arc::clone(&self.meta);
            tokio::task::spawn_blocking(move || {
                meta.prune_segments(&prune_entries, delete_after_ms)
            })
            .await
            .map_err(|e| anyhow::anyhow!("prune_segments task panicked: {e}"))??
        } else {
            0
        };

        let gc = run_streamset_gc_once(&self.store, &self.meta, now_ms, dry_run).await?;

        Ok(CompactionGcCycleReport {
            topics_scanned: topics.len(),
            rows_compacted: total_rows,
            segments_pruned,
            gc,
        })
    }

    /// Spawns a single-owner background loop that periodically compacts topics to Parquet
    /// and executes two-phase S3 Streamset GC whenever `should_run()` returns `true`
    /// (e.g. only on the active Raft leader in a multi-broker cluster).
    pub fn spawn_background_gc_loop(
        self: Arc<Self>,
        interval: Duration,
        grace_window: Duration,
        dry_run: bool,
        should_run: Arc<dyn Fn() -> bool + Send + Sync>,
    ) {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval.max(Duration::from_secs(1)));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate t=0 tick so startup completes cleanly before first cycle.
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if !should_run() {
                    continue;
                }
                match self.compact_and_gc_cycle(grace_window, dry_run).await {
                    Ok(r) => {
                        if r.rows_compacted > 0
                            || r.segments_pruned > 0
                            || r.gc.eligible > 0
                            || r.gc.deleted > 0
                        {
                            info!(
                                topics = r.topics_scanned,
                                rows_compacted = r.rows_compacted,
                                segments_pruned = r.segments_pruned,
                                gc_eligible = r.gc.eligible,
                                gc_deleted = r.gc.deleted,
                                dry_run = r.gc.dry_run,
                                "Lakehouse compaction + two-phase Streamset GC cycle completed"
                            );
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "background Lakehouse compaction/GC cycle failed");
                    }
                }
            }
        });
    }

    /// Cold Kafka replay: prunes Parquet files by `(partition, min_offset, max_offset)`,
    /// reads matching rows, and reconstructs valid Kafka `RecordBatch` v2 bytes.
    pub async fn cold_fetch_from_parquet(
        &self,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        max_bytes: usize,
    ) -> Result<Bytes> {
        let snap = self.load_snapshot(topic).await?;
        let mut candidates: Vec<(i64, String)> = snap
            .data_files
            .iter()
            .filter_map(|f| {
                f.partitions
                    .iter()
                    .find(|p| p.partition == partition && p.max_offset >= fetch_offset)
                    .map(|p| (p.min_offset, f.object_key.clone()))
            })
            .collect();
        candidates.sort_by_key(|(min_off, _)| *min_off);
        let candidate_keys: Vec<String> = candidates.into_iter().map(|(_, k)| k).collect();

        if candidate_keys.is_empty() {
            return Ok(Bytes::new());
        }

        let mut out = BytesMut::new();
        for key in candidate_keys {
            if !out.is_empty() && out.len() >= max_bytes {
                break;
            }
            let file_bytes = self
                .store
                .get(&ObjectPath::from(key.as_str()))
                .await?
                .bytes()
                .await?;
            let records = self
                .run_cpu(move || {
                    read_parquet_partition_records(file_bytes, partition, fetch_offset)
                })
                .await?;
            for rec in records {
                let batch = build_single_record_batch_full(
                    rec.offset,
                    rec.timestamp,
                    rec.key.as_deref(),
                    rec.value.as_deref(),
                );
                if !out.is_empty() && out.len() + batch.len() > max_bytes {
                    return Ok(out.freeze());
                }
                out.extend_from_slice(&batch);
            }
        }
        Ok(out.freeze())
    }
}

impl ColdReader for LakehouseCompactor {
    fn cold_fetch<'a>(
        &'a self,
        topic: &'a str,
        partition: i32,
        fetch_offset: i64,
        max_bytes: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>> {
        Box::pin(self.cold_fetch_from_parquet(topic, partition, fetch_offset, max_bytes))
    }
}

type EncodedParquet = (Bytes, Vec<PartitionOffsetBounds>, HashMap<i32, i64>, usize);

fn encode_chunks_to_parquet(raw_chunks: Vec<(i32, i64, Bytes)>) -> Result<EncodedParquet> {
    let mut part_builder = Int32Builder::new();
    let mut off_builder = Int64Builder::new();
    let mut ts_builder = Int64Builder::new();
    let mut key_builder = BinaryBuilder::new();
    let mut val_builder = BinaryBuilder::new();

    let mut per_part: HashMap<i32, (i64, i64, usize)> = HashMap::new();
    let mut total_rows = 0usize;

    for (pid, watermark, raw) in raw_chunks {
        let records = decode_record_batches(&raw)?;
        for rec in records {
            if rec.offset < watermark {
                continue;
            }
            part_builder.append_value(pid);
            off_builder.append_value(rec.offset);
            ts_builder.append_value(rec.timestamp);
            match &rec.key {
                Some(k) => key_builder.append_value(k),
                None => key_builder.append_null(),
            }
            match &rec.value {
                Some(v) => val_builder.append_value(v),
                None => val_builder.append_null(),
            }
            per_part
                .entry(pid)
                .and_modify(|(min_o, max_o, cnt)| {
                    *min_o = (*min_o).min(rec.offset);
                    *max_o = (*max_o).max(rec.offset);
                    *cnt += 1;
                })
                .or_insert((rec.offset, rec.offset, 1));
            total_rows += 1;
        }
    }

    if total_rows == 0 {
        return Ok((Bytes::new(), Vec::new(), HashMap::new(), 0));
    }

    let schema = topic_table_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(part_builder.finish()),
            Arc::new(off_builder.finish()),
            Arc::new(ts_builder.finish()),
            Arc::new(key_builder.finish()),
            Arc::new(val_builder.finish()),
        ],
    )?;

    let mut buf = Vec::new();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
    }

    let mut bounds = Vec::with_capacity(per_part.len());
    let mut watermarks = HashMap::with_capacity(per_part.len());
    for (pid, (min_offset, max_offset, row_count)) in per_part {
        bounds.push(PartitionOffsetBounds {
            partition: pid,
            min_offset,
            max_offset,
            row_count,
        });
        watermarks.insert(pid, max_offset + 1);
    }

    Ok((Bytes::from(buf), bounds, watermarks, total_rows))
}

fn read_parquet_partition_records(
    file_bytes: Bytes,
    partition: i32,
    fetch_offset: i64,
) -> Result<Vec<DecodedRecord>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file_bytes)?.build()?;
    let mut records = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        let parts = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .context("Parquet column 0 (_partition) is not Int32")?;
        let offs = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("Parquet column 1 (_offset) is not Int64")?;
        let tss = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("Parquet column 2 (_timestamp) is not Int64")?;
        let keys = batch
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .context("Parquet column 3 (_key) is not Binary")?;
        let vals = batch
            .column(4)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .context("Parquet column 4 (_value) is not Binary")?;

        for row in 0..batch.num_rows() {
            if parts.value(row) == partition && offs.value(row) >= fetch_offset {
                let key = (!keys.is_null(row)).then(|| Bytes::copy_from_slice(keys.value(row)));
                let value = (!vals.is_null(row)).then(|| Bytes::copy_from_slice(vals.value(row)));
                records.push(DecodedRecord {
                    offset: offs.value(row),
                    timestamp: tss.value(row),
                    key,
                    value,
                });
            }
        }
    }
    records.sort_by_key(|r| r.offset);
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use borges_proto::build_single_record_batch;
    use std::time::Duration;

    use borges_storage::{RedbMetaStore, StorageManager};
    use borges_wal::{WalBackend, WalMode};
    use object_store::local::LocalFileSystem;

    #[tokio::test]
    async fn zero_etl_parquet_compaction_and_cold_replay_after_streamset_gc() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("borges-lakehouse-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let obj_dir = root.join("obj");
        std::fs::create_dir_all(&obj_dir)?;

        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let meta: Arc<dyn MetaStore> = Arc::new(RedbMetaStore::open(root.join("meta.redb"))?);
        let wal = WalBackend::open(root.join("broker.wal"), WalMode::Null)?;
        let storage = StorageManager::with_shared_storage(
            wal,
            Arc::clone(&store),
            Arc::clone(&meta),
            8 * 1024 * 1024,
            Duration::from_secs(60),
        );

        // Produce 20 records across 2 partitions.
        for pid in 0..2i32 {
            let handle = storage
                .get_or_create_partition("clicks", pid)
                .await
                .unwrap();
            for i in 0..10i64 {
                let payload = format!("p{pid}-event-{i:02}");
                let batch = build_single_record_batch(0, b"k", payload.as_bytes());
                handle.produce(batch).await?;
            }
        }

        let flush = storage.flush_streamsets().await?;
        let streamset_key = flush.object_key.expect("expected flushed Streamset");

        // Compact Streamset into Zstd Parquet + Iceberg-style snapshot on rayon pool.
        let compactor = LakehouseCompactor::new(Arc::clone(&store), Arc::clone(&meta), 2)?;
        let report = compactor.compact_topic("clicks").await?;
        assert_eq!(report.snapshot_id, 1);
        assert_eq!(report.rows_compacted, 20);
        assert!(report.parquet_bytes > 0);

        // Idempotency check: re-running compaction must be a no-op (Exactly-Once).
        let report2 = compactor.compact_topic("clicks").await?;
        assert_eq!(report2.rows_compacted, 0);
        assert_eq!(report2.snapshot_id, 1);

        // GC (delete) the raw Streamset object from ObjectStore!
        store
            .delete(&ObjectPath::from(streamset_key.as_str()))
            .await?;

        // Cold Kafka replay directly from Parquet must recover every record intact!
        let replayed = compactor
            .cold_fetch_from_parquet("clicks", 1, 5, 1024 * 1024)
            .await?;
        let decoded = decode_record_batches(&replayed)?;
        assert_eq!(decoded.len(), 5);
        assert_eq!(decoded[0].offset, 5);
        assert_eq!(decoded[0].value.as_deref(), Some(b"p1-event-05".as_slice()));
        assert_eq!(decoded[4].offset, 9);
        assert_eq!(decoded[4].value.as_deref(), Some(b"p1-event-09".as_slice()));

        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }
}
