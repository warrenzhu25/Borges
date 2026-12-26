//! Scan-resistant, broker-wide `ChunkCache` with built-in Detached Singleflight.
//!
//! Unifies object-store byte-range caching and concurrent S3 GET deduplication:
//! - **2-Queue (Probation 25% + Protected 75%) eviction**: sequential cold scans
//!   churn strictly inside the probation tier and cannot evict hot/reused segments
//!   from the protected tier.
//! - **Detached Singleflight**: cache misses spawn a detached fetch task bounded
//!   by a concurrency semaphore. If the initiating caller disconnects mid-await,
//!   the fetch still completes cleanly, populates the cache, and wakes all
//!   coalesced followers without cascading failures or map poisoning.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use tokio::sync::{Semaphore, watch};

/// Cache key identifying an immutable byte range within an object-store segment.
pub type ChunkKey = (String, u64, u64);

#[derive(Clone, Debug)]
pub enum ChunkFetchErr {
    NotFound,
    Other(String),
}

type SingleflightRx = watch::Receiver<Option<std::result::Result<Bytes, ChunkFetchErr>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tier {
    Probation,
    Protected,
}

struct CacheEntry {
    bytes: Bytes,
    tier: Tier,
    seq: u64,
}

struct TwoQueueCache {
    entries: HashMap<ChunkKey, CacheEntry>,
    probation: VecDeque<(ChunkKey, u64)>,
    protected: VecDeque<(ChunkKey, u64)>,
    probation_bytes: usize,
    protected_bytes: usize,
    max_bytes: usize,
    protected_cap: usize,
    next_gen: u64,
}

impl TwoQueueCache {
    fn new(max_bytes: usize) -> Self {
        let protected_cap = (max_bytes * 3) / 4;
        Self {
            entries: HashMap::new(),
            probation: VecDeque::new(),
            protected: VecDeque::new(),
            probation_bytes: 0,
            protected_bytes: 0,
            max_bytes,
            protected_cap,
            next_gen: 1,
        }
    }

    #[inline]
    fn total_bytes(&self) -> usize {
        self.probation_bytes + self.protected_bytes
    }

    #[inline]
    fn alloc_gen(&mut self) -> u64 {
        let g = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        g
    }

    fn get(&mut self, key: &ChunkKey) -> Option<Bytes> {
        let (bytes, tier, len) = {
            let entry = self.entries.get(key)?;
            (entry.bytes.clone(), entry.tier, entry.bytes.len())
        };
        let new_gen = self.alloc_gen();
        match tier {
            Tier::Probation => {
                if len <= self.protected_cap {
                    if let Some(entry) = self.entries.get_mut(key) {
                        entry.tier = Tier::Protected;
                        entry.seq = new_gen;
                    }
                    self.probation_bytes = self.probation_bytes.saturating_sub(len);
                    self.protected_bytes += len;
                    self.protected.push_back((key.clone(), new_gen));
                    self.demote_protected_overflow();
                } else {
                    if let Some(entry) = self.entries.get_mut(key) {
                        entry.seq = new_gen;
                    }
                    self.probation.push_back((key.clone(), new_gen));
                }
            }
            Tier::Protected => {
                if let Some(entry) = self.entries.get_mut(key) {
                    entry.seq = new_gen;
                }
                self.protected.push_back((key.clone(), new_gen));
            }
        }
        self.maybe_compact_queues();
        Some(bytes)
    }

    fn insert(&mut self, key: ChunkKey, value: Bytes) {
        if self.entries.contains_key(&key) {
            return;
        }
        let len = value.len();
        if len == 0 || len > self.max_bytes {
            return;
        }
        while self.total_bytes() + len > self.max_bytes {
            if !self.evict_one_from_probation() && !self.evict_one_from_protected() {
                break;
            }
        }
        if self.total_bytes() + len > self.max_bytes {
            return;
        }
        let g = self.alloc_gen();
        self.probation_bytes += len;
        self.probation.push_back((key.clone(), g));
        self.entries.insert(
            key,
            CacheEntry {
                bytes: value,
                tier: Tier::Probation,
                seq: g,
            },
        );
        self.maybe_compact_queues();
    }

    fn demote_protected_overflow(&mut self) {
        while self.protected_bytes > self.protected_cap {
            let Some((old_key, old_gen)) = self.protected.pop_front() else {
                break;
            };
            let new_gen = self.next_gen;
            self.next_gen = self.next_gen.wrapping_add(1).max(1);
            let Some(entry) = self.entries.get_mut(&old_key) else {
                continue;
            };
            if entry.tier != Tier::Protected || entry.seq != old_gen {
                continue;
            }
            let len = entry.bytes.len();
            entry.tier = Tier::Probation;
            entry.seq = new_gen;
            self.protected_bytes = self.protected_bytes.saturating_sub(len);
            self.probation_bytes += len;
            self.probation.push_back((old_key, new_gen));
        }
        while self.total_bytes() > self.max_bytes {
            if !self.evict_one_from_probation() {
                break;
            }
        }
    }

    fn evict_one_from_probation(&mut self) -> bool {
        while let Some((old_key, old_gen)) = self.probation.pop_front() {
            let is_live = self
                .entries
                .get(&old_key)
                .is_some_and(|e| e.tier == Tier::Probation && e.seq == old_gen);
            if is_live && let Some(evicted) = self.entries.remove(&old_key) {
                self.probation_bytes = self.probation_bytes.saturating_sub(evicted.bytes.len());
                return true;
            }
        }
        false
    }

    fn evict_one_from_protected(&mut self) -> bool {
        while let Some((old_key, old_gen)) = self.protected.pop_front() {
            let is_live = self
                .entries
                .get(&old_key)
                .is_some_and(|e| e.tier == Tier::Protected && e.seq == old_gen);
            if is_live && let Some(evicted) = self.entries.remove(&old_key) {
                self.protected_bytes = self.protected_bytes.saturating_sub(evicted.bytes.len());
                return true;
            }
        }
        false
    }

    fn maybe_compact_queues(&mut self) {
        let limit = self.entries.len().saturating_mul(4).max(64);
        if self.protected.len() > limit {
            self.protected.retain(|(k, g)| {
                self.entries
                    .get(k)
                    .is_some_and(|e| e.tier == Tier::Protected && e.seq == *g)
            });
        }
        if self.probation.len() > limit {
            self.probation.retain(|(k, g)| {
                self.entries
                    .get(k)
                    .is_some_and(|e| e.tier == Tier::Probation && e.seq == *g)
            });
        }
    }
}

/// Process-wide scan-resistant chunk cache with built-in Detached Singleflight.
pub struct ChunkCache {
    cache: Arc<Mutex<TwoQueueCache>>,
    in_flight: Arc<Mutex<HashMap<ChunkKey, SingleflightRx>>>,
    sem: Arc<Semaphore>,
}

impl ChunkCache {
    pub fn new(max_bytes: usize, max_concurrent_gets: usize) -> Self {
        Self {
            cache: Arc::new(Mutex::new(TwoQueueCache::new(max_bytes))),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            sem: Arc::new(Semaphore::new(max_concurrent_gets.max(1))),
        }
    }

    /// Fast synchronous lookup (promotes hits from Probation -> Protected).
    #[inline]
    pub fn get(&self, key: &ChunkKey) -> Option<Bytes> {
        self.cache.lock().unwrap().get(key)
    }

    /// Inserts an immutable chunk directly (for write-through warm-up).
    #[inline]
    pub fn insert(&self, key: ChunkKey, value: Bytes) {
        self.cache.lock().unwrap().insert(key, value);
    }

    /// Returns the cached chunk if present, or coalesces onto a detached S3 `get_range`
    /// task that populates the cache and notifies all waiting callers.
    pub async fn get_or_fetch(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: ChunkKey,
    ) -> std::result::Result<Bytes, ChunkFetchErr> {
        if let Some(hit) = self.get(&key) {
            return Ok(hit);
        }

        let mut rx = {
            let mut g = self.in_flight.lock().unwrap();
            if let Some(existing) = g.get(&key) {
                existing.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                g.insert(key.clone(), rx.clone());
                let cache = Arc::clone(&self.cache);
                let in_flight = Arc::clone(&self.in_flight);
                let sem = Arc::clone(&self.sem);
                let store = Arc::clone(store);
                let task_key = key.clone();
                tokio::spawn(async move {
                    struct InFlightGuard {
                        map: Arc<Mutex<HashMap<ChunkKey, SingleflightRx>>>,
                        key: Option<ChunkKey>,
                    }
                    impl Drop for InFlightGuard {
                        fn drop(&mut self) {
                            if let Some(k) = self.key.take()
                                && let Ok(mut g) = self.map.lock()
                            {
                                g.remove(&k);
                            }
                        }
                    }
                    let mut guard = InFlightGuard {
                        map: Arc::clone(&in_flight),
                        key: Some(task_key.clone()),
                    };
                    let res = match sem.acquire().await {
                        Err(_) => Err(ChunkFetchErr::Other("s3 get semaphore closed".into())),
                        Ok(_permit) => {
                            let path = ObjectPath::from(task_key.0.as_str());
                            let range = task_key.1..(task_key.1 + task_key.2);
                            match store.get_range(&path, range).await {
                                Ok(b) => {
                                    cache.lock().unwrap().insert(task_key.clone(), b.clone());
                                    Ok(b)
                                }
                                Err(object_store::Error::NotFound { .. }) => {
                                    Err(ChunkFetchErr::NotFound)
                                }
                                Err(e) => Err(ChunkFetchErr::Other(e.to_string())),
                            }
                        }
                    };
                    if let Some(k) = guard.key.take()
                        && let Ok(mut g) = in_flight.lock()
                    {
                        g.remove(&k);
                    }
                    let _ = tx.send(Some(res));
                });
                rx
            }
        };

        let _ = rx.wait_for(|v| v.is_some()).await;
        rx.borrow().clone().unwrap_or(Err(ChunkFetchErr::Other(
            "singleflight task dropped".into(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::chaos::{ChaosConfig, ChaosObjectStore};
    use object_store::PutPayload;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn detached_singleflight_caller_cancellation_completes_for_followers_and_caches() {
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
        chaos.set_hung_delay_ms(120);
        let store: Arc<dyn ObjectStore> = chaos.clone();
        let cache = Arc::new(ChunkCache::new(1024 * 1024, 8));
        let key: ChunkKey = ("streamsets/sf-cancel.bst".into(), 0, 16);

        // 1. Spawn initiating caller and attach 3 followers.
        let c1 = Arc::clone(&cache);
        let s1 = Arc::clone(&store);
        let k1 = key.clone();
        let caller = tokio::spawn(async move { c1.get_or_fetch(&s1, k1).await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut followers = Vec::new();
        for _ in 0..3 {
            let cf = Arc::clone(&cache);
            let sf = Arc::clone(&store);
            let kf = key.clone();
            followers.push(tokio::spawn(async move { cf.get_or_fetch(&sf, kf).await }));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 2. Abort the initiating caller mid-await (simulating client TCP disconnect).
        caller.abort();
        let _ = caller.await;

        // 3. Detached singleflight MUST still finish cleanly, wake all 3 followers with Ok,
        //    and populate the cache so future lookups hit memory with 0 S3 GETs!
        for f in followers {
            let bytes = tokio::time::timeout(Duration::from_millis(500), f)
                .await
                .expect("follower hung")
                .unwrap()
                .expect("detached singleflight must succeed despite initiating caller abort");
            assert_eq!(bytes, Bytes::from_static(b"0123456789abcdef"));
        }
        assert_eq!(
            cache.get(&key),
            Some(Bytes::from_static(b"0123456789abcdef"))
        );
    }

    #[tokio::test]
    async fn transient_error_never_poisons_chunk_cache_singleflight() {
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
        let cache = Arc::new(ChunkCache::new(1024 * 1024, 4));
        let key: ChunkKey = ("streamsets/sf-err.bst".into(), 0, 16);

        assert!(cache.get_or_fetch(&store, key.clone()).await.is_err());

        chaos.set_partitioned(false);
        let ok = cache
            .get_or_fetch(&store, key)
            .await
            .expect("transient error must not poison chunk cache singleflight");
        assert_eq!(ok, Bytes::from_static(b"healthy-payload!"));
    }

    #[test]
    fn scan_resistant_two_queue_protects_hot_entries_from_cold_scan() {
        // Total budget = 400 bytes -> Protected cap = 300 bytes, Probation = 100 bytes.
        let cache = ChunkCache::new(400, 4);
        let hot_a: ChunkKey = ("hot-a".into(), 0, 100);
        let hot_b: ChunkKey = ("hot-b".into(), 0, 100);

        // Insert and touch hot_a & hot_b twice to promote both into Protected (200 / 300 bytes).
        cache.insert(hot_a.clone(), Bytes::from(vec![1u8; 100]));
        cache.insert(hot_b.clone(), Bytes::from(vec![2u8; 100]));
        assert!(cache.get(&hot_a).is_some());
        assert!(cache.get(&hot_b).is_some());

        // Now run a huge cold sequential scan (20 unique chunks x 100 bytes = 2,000 bytes, 5x cache).
        for i in 0..20u64 {
            let scan_key: ChunkKey = (format!("cold-{i}"), 0, 100);
            cache.insert(scan_key, Bytes::from(vec![9u8; 100]));
        }

        // Both hot entries MUST survive the cold scan untouched!
        assert!(
            cache.get(&hot_a).is_some(),
            "hot_a was evicted by a sequential cold scan!"
        );
        assert!(
            cache.get(&hot_b).is_some(),
            "hot_b was evicted by a sequential cold scan!"
        );
    }
}
