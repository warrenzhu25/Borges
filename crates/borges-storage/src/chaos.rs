//! Deterministic chaos & fault-injection wrappers for `ObjectStore` testing.
//!
//! Uses a seeded xorshift64 PRNG so any failure triggered in CI can be reproduced
//! byte-for-byte with the same seed.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path as ObjectPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

#[derive(Debug, Clone)]
pub struct ChaosConfig {
    pub seed: u64,
    /// Probability (0..=100) of injecting a transient error on `put_opts`.
    pub put_fail_pct: u8,
    /// Probability (0..=100) of injecting a transient error on `get_range`.
    pub get_fail_pct: u8,
    /// Optional upper bound (ms) for deterministic artificial latency injection.
    pub max_delay_ms: u64,
}

/// Fault-injecting `ObjectStore` decorator with deterministic PRNG and counters.
#[derive(Debug)]
pub struct ChaosObjectStore {
    inner: Arc<dyn ObjectStore>,
    cfg: ChaosConfig,
    rng_state: AtomicU64,
    partitioned: AtomicBool,
    hung_delay_ms: AtomicU64,
    pub total_puts: AtomicU64,
    pub total_put_bytes: AtomicU64,
    pub injected_put_failures: AtomicU64,
    pub total_get_ranges: AtomicU64,
    pub injected_get_failures: AtomicU64,
}

impl ChaosObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, cfg: ChaosConfig) -> Self {
        let seed = if cfg.seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            cfg.seed
        };
        Self {
            inner,
            cfg,
            rng_state: AtomicU64::new(seed),
            partitioned: AtomicBool::new(false),
            hung_delay_ms: AtomicU64::new(0),
            total_puts: AtomicU64::new(0),
            total_put_bytes: AtomicU64::new(0),
            injected_put_failures: AtomicU64::new(0),
            total_get_ranges: AtomicU64::new(0),
            injected_get_failures: AtomicU64::new(0),
        }
    }

    pub fn set_partitioned(&self, partitioned: bool) {
        self.partitioned.store(partitioned, Ordering::SeqCst);
    }

    pub fn set_hung_delay_ms(&self, ms: u64) {
        self.hung_delay_ms.store(ms, Ordering::SeqCst);
    }

    fn next_rand(&self) -> u64 {
        loop {
            let cur = self.rng_state.load(Ordering::Relaxed);
            let mut x = cur;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            if self
                .rng_state
                .compare_exchange_weak(cur, x, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return x;
            }
        }
    }

    async fn maybe_delay(&self) {
        let hung = self.hung_delay_ms.load(Ordering::SeqCst);
        if hung > 0 {
            tokio::time::sleep(Duration::from_millis(hung)).await;
        }
        if self.cfg.max_delay_ms > 0 {
            let ms = self.next_rand() % (self.cfg.max_delay_ms + 1);
            if ms > 0 {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
        }
    }
}

impl fmt::Display for ChaosObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ChaosObjectStore(seed={})", self.cfg.seed)
    }
}

#[async_trait]
impl ObjectStore for ChaosObjectStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.total_puts.fetch_add(1, Ordering::Relaxed);
        self.total_put_bytes
            .fetch_add(payload.content_length() as u64, Ordering::Relaxed);
        self.maybe_delay().await;
        if self.partitioned.load(Ordering::SeqCst)
            || (self.cfg.put_fail_pct > 0
                && (self.next_rand() % 100) < u64::from(self.cfg.put_fail_pct))
        {
            self.injected_put_failures.fetch_add(1, Ordering::Relaxed);
            return Err(object_store::Error::Generic {
                store: "ChaosObjectStore",
                source: anyhow::anyhow!("injected transient S3 PUT failure").into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_range(
        &self,
        location: &ObjectPath,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        self.total_get_ranges.fetch_add(1, Ordering::Relaxed);
        self.maybe_delay().await;
        if self.partitioned.load(Ordering::SeqCst)
            || (self.cfg.get_fail_pct > 0
                && (self.next_rand() % 100) < u64::from(self.cfg.get_fail_pct))
        {
            self.injected_get_failures.fetch_add(1, Ordering::Relaxed);
            return Err(object_store::Error::Generic {
                store: "ChaosObjectStore",
                source: anyhow::anyhow!("injected transient S3 GET Range failure").into(),
            });
        }
        self.inner.get_range(location, range).await
    }

    async fn delete(&self, location: &ObjectPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
    ) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft_meta::{LocalRaftRouter, RaftMetaStore};
    use crate::{MetaError, MetaStore, RedbMetaStore, SegmentCommit, SegmentEntry, StorageManager};
    use borges_proto::{build_single_record_batch, decode_record_batches};
    use borges_wal::{WalBackend, WalMode};
    use object_store::local::LocalFileSystem;
    use std::collections::BTreeMap;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn chaos_transient_s3_put_failures_recover_with_zero_data_loss() {
        let dir = std::env::temp_dir().join(format!("borges-chaos-s3-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let obj_dir = dir.join("obj");
        std::fs::create_dir_all(&obj_dir).unwrap();

        let base_store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
        // Inject 35% transient S3 PUT failure rate + up to 5ms latency jitter (deterministic seed).
        let chaos_store = Arc::new(ChaosObjectStore::new(
            Arc::clone(&base_store),
            ChaosConfig {
                seed: 20261224,
                put_fail_pct: 35,
                get_fail_pct: 0,
                max_delay_ms: 5,
            },
        ));
        let meta: Arc<dyn MetaStore> =
            Arc::new(RedbMetaStore::open(dir.join("meta.redb")).unwrap());

        let wal_a = WalBackend::open(dir.join("wal-a/broker.wal"), WalMode::Null).unwrap();
        let broker_a = StorageManager::with_shared_storage(
            wal_a,
            Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
            Arc::clone(&meta),
            2 * 1024, // force multiple Streamset flushes to exercise fault injection
            Duration::from_millis(50),
        );
        broker_a.create_topic("chaos-orders".into(), 4).await;

        let batches_per_part = 50i64;
        for p in 0..4 {
            let h = broker_a
                .get_or_create_partition("chaos-orders", p)
                .await
                .unwrap();
            for seq in 0..batches_per_part {
                let val = format!("p{p}-seq{seq:04}");
                let batch = build_single_record_batch(0, b"k", val.as_bytes());
                let res = h.produce(batch).await.unwrap();
                assert_eq!(res.base_offset, seq);
            }
        }
        broker_a.flush_streamsets().await.unwrap();
        // Verify chaos faults ACTUALLY fired and were transparently retried!
        assert!(
            chaos_store.injected_put_failures.load(Ordering::Relaxed) > 0,
            "expected at least one injected S3 PUT failure"
        );
        drop(broker_a);

        // Start stateless Broker B with empty WAL and verify 100% contiguous, exact records.
        let wal_b = WalBackend::open(dir.join("wal-b/broker.wal"), WalMode::Null).unwrap();
        let broker_b = StorageManager::with_shared_storage(
            wal_b,
            base_store,
            meta,
            1024 * 1024,
            Duration::from_secs(60),
        );
        for p in 0..4 {
            let h = broker_b
                .get_or_create_partition("chaos-orders", p)
                .await
                .unwrap();
            let fetched = h.fetch(0, 4 * 1024 * 1024).await.unwrap();
            let records = decode_record_batches(&fetched.records).unwrap();
            assert_eq!(records.len(), batches_per_part as usize);
            for (idx, rec) in records.iter().enumerate() {
                assert_eq!(rec.offset, idx as i64);
                let expected = format!("p{p}-seq{idx:04}");
                assert_eq!(rec.value.as_deref(), Some(expected.as_bytes()));
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn chaos_zombie_broker_fenced_under_raft_failover_and_warm_cache_coalesces() {
        let dir = std::env::temp_dir().join(format!("borges-chaos-raft-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let obj_dir = dir.join("obj");
        std::fs::create_dir_all(&obj_dir).unwrap();

        let base_store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
        let counting_store = Arc::new(ChaosObjectStore::new(
            Arc::clone(&base_store),
            ChaosConfig {
                seed: 7,
                put_fail_pct: 0,
                get_fail_pct: 0,
                max_delay_ms: 0,
            },
        ));

        // Boot a real 3-node openraft MetaStore cluster.
        let router = LocalRaftRouter::default();
        let n1 = RaftMetaStore::start_node(1, router.clone()).await.unwrap();
        let n2 = RaftMetaStore::start_node(2, router.clone()).await.unwrap();
        let n3 = RaftMetaStore::start_node(3, router.clone()).await.unwrap();
        let mut members = BTreeMap::new();
        members.insert(1, openraft::BasicNode::default());
        members.insert(2, openraft::BasicNode::default());
        members.insert(3, openraft::BasicNode::default());
        n1.raft().initialize(members).await.unwrap();

        let leader = loop {
            if let Some(lid) = n1.raft().metrics().borrow().current_leader {
                break match lid {
                    1 => n1.clone(),
                    2 => n2.clone(),
                    _ => n3.clone(),
                };
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let meta: Arc<dyn MetaStore> = Arc::new(leader);

        // Broker A produces 20 batches and flushes under lease_epoch=1.
        let wal_a = WalBackend::open(dir.join("wal-a/broker.wal"), WalMode::Null).unwrap();
        let broker_a = StorageManager::with_shared_storage(
            wal_a,
            Arc::clone(&base_store),
            Arc::clone(&meta),
            1024 * 1024,
            Duration::from_secs(60),
        );
        let h_a = broker_a.get_or_create_partition("events", 0).await.unwrap();
        for seq in 0..20i64 {
            let batch = build_single_record_batch(0, b"k", format!("v{seq}").as_bytes());
            assert_eq!(h_a.produce(batch).await.unwrap().base_offset, seq);
        }
        broker_a.flush_streamsets().await.unwrap();

        // Broker B takes over partition 0 -> bumps lease_epoch from 1 to 2.
        let wal_b = WalBackend::open(dir.join("wal-b/broker.wal"), WalMode::Null).unwrap();
        let broker_b = StorageManager::with_shared_storage(
            wal_b,
            Arc::clone(&counting_store) as Arc<dyn ObjectStore>,
            Arc::clone(&meta),
            1024 * 1024,
            Duration::from_secs(60),
        );
        let h_b = broker_b.get_or_create_partition("events", 0).await.unwrap();

        // Zombie Broker A wakes up and tries to commit under stale lease_epoch=1 -> MUST BE FENCED!
        let zombie_err = meta.commit_streamset(&[SegmentCommit {
            topic: "events".into(),
            partition: 0,
            expected_epoch: 1,
            entry: SegmentEntry {
                base_offset: 20,
                next_offset: 25,
                object_key: "streamsets/zombie.bst".into(),
                byte_offset: 0,
                byte_len: 512,
                max_timestamp_ms: 0,
            },
            producer_updates: vec![],
        }]);
        assert!(matches!(zombie_err, Err(MetaError::StaleLeaseEpoch { .. })));

        // Broker B appends 10 more batches (offsets 20..30) cleanly.
        for seq in 20..30i64 {
            let batch = build_single_record_batch(0, b"k", format!("v{seq}").as_bytes());
            assert_eq!(h_b.produce(batch).await.unwrap().base_offset, seq);
        }

        // Issue 10 cold fetches for offsets 0..30 on Broker B:
        // WarmSegmentCache MUST coalesce the warm S3 segment into ONLY 1 get_range call!
        for _ in 0..10 {
            let fetched = h_b.fetch(0, 4 * 1024 * 1024).await.unwrap();
            let records = decode_record_batches(&fetched.records).unwrap();
            assert_eq!(records.len(), 30);
            for (i, r) in records.iter().enumerate() {
                assert_eq!(r.offset, i as i64);
                assert_eq!(r.value.as_deref(), Some(format!("v{i}").as_bytes()));
            }
        }
        let seg_count = meta.get_partition_meta("events", 0).unwrap().segments.len() as u64;
        assert!(seg_count >= 1);
        let get_ranges = counting_store.total_get_ranges.load(Ordering::Relaxed);
        assert!(
            get_ranges >= 1 && get_ranges <= seg_count,
            "WarmSegmentCache must fetch each cold S3 segment at most once across 10 fetches (got {get_ranges}, segs={seg_count})"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
