//! Pure stateless Data Broker `ClusterMeta` client that talks to a fixed 3-node
//! Raft Metadata Controller over authenticated TCP without running Raft or
//! holding any local `redb` state.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::Result;
use tokio::time::Instant;
use tracing::debug;

use crate::meta::{MetaError, MetaStore, PartitionMeta, SegmentCommit, TopicConfig};
use crate::raft_meta::{BrokerInfo, MetaCommand, MetaResponse, MetaStateData, RaftSegmentCommit};
use crate::raft_persistent::ClusterMeta;
use crate::raft_rpc::{RaftMtlsConfig, RaftRpcReq, RaftRpcResp, RpcConnPool};

#[derive(Debug, Clone, Copy)]
struct LeaseState {
    draining: bool,
    until: Instant,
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
    lease: Arc<RwLock<LeaseState>>,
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
            lease: Arc::new(RwLock::new(LeaseState {
                draining: false,
                until: Instant::now(),
            })),
            local_lease_ttl,
            pool: RpcConnPool::default(),
        })
    }

    /// Configures mutual TLS (`mTLS`) for all controller RPCs made by this stateless client.
    pub fn with_mtls(mut self, mtls: Option<RaftMtlsConfig>) -> Self {
        self.pool = RpcConnPool::with_mtls(mtls);
        self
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
                    let mut cur = self.cache.write().unwrap();
                    // Guard against stale follower or out-of-order refresh rolling back cache.
                    if state.last_applied >= cur.last_applied {
                        *cur = state;
                    }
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
        let t_send = Instant::now();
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
        {
            let mut g = self.lease.write().unwrap();
            if !g.draining {
                g.until = g.until.max(t_send + self.local_lease_ttl);
            }
        }
        Ok(())
    }

    /// Marks this stateless broker as draining immediately and irreversibly so `/readyz`
    /// returns `503`, new `Produce` requests are rejected with retriable `NOT_LEADER_OR_FOLLOWER`,
    /// and any in-flight or periodic heartbeat can NEVER reactivate the lease.
    pub fn begin_drain(&self) {
        let mut g = self.lease.write().unwrap();
        g.draining = true;
        g.until = Instant::now();
    }

    /// Gracefully drains this stateless broker on shutdown, immediately handing off
    /// its partitions to the least-loaded surviving brokers and fencing local writes.
    pub async fn drain_self(&self) -> Result<()> {
        self.begin_drain();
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
        if self.lease.read().unwrap().draining {
            return Ok(());
        }
        let n = self.controllers.len();
        let start = self.leader_idx.load(Ordering::Relaxed) % n;
        let mut last_err = anyhow::anyhow!("no Raft leader for stateless heartbeat");
        let mut renewed_at: Option<Instant> = None;
        for offset in 0..n {
            let idx = (start + offset) % n;
            let addr = &self.controllers[idx];
            let req = RaftRpcReq::Heartbeat {
                token: self.auth_token.clone(),
                broker_id: self.broker_id,
                incarnation_id: self.incarnation_id,
            };
            let t_send = Instant::now();
            match self.rpc_call(addr, &req, Duration::from_secs(2)).await {
                Ok(RaftRpcResp::Heartbeat(Ok(()))) => {
                    self.leader_idx.store(idx, Ordering::Relaxed);
                    renewed_at = Some(t_send);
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
        let Some(t_send) = renewed_at else {
            return Err(last_err);
        };
        {
            let mut g = self.lease.write().unwrap();
            if g.draining {
                return Ok(());
            }
            g.until = g.until.max(t_send + self.local_lease_ttl);
        }
        let _ = self.refresh_state_async().await;
        Ok(())
    }

    /// Spawns background heartbeat + metadata-cache sync loop (every 500ms).
    /// Exits cleanly once `begin_drain()` is invoked.
    pub fn spawn_background_loops(&self) {
        let store = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if store.lease.read().unwrap().draining {
                    break;
                }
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

    fn expand_topic_partitions(&self, topic: &str, new_count: i32) -> Result<bool> {
        let res = match self.write_blocking(MetaCommand::ExpandTopicPartitions {
            topic: topic.to_string(),
            new_count,
        })? {
            MetaResponse::Bool(b) => b,
            _ => anyhow::bail!("unexpected controller response for expand_topic_partitions"),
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
        let cmd = MetaCommand::CommitStreamset {
            commit_id,
            commits: raft_commits,
        };
        let out = match self.write_blocking(cmd.clone()).map_err(MetaError::Io)? {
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
            // Apply the already-committed command locally in O(1) RAM instead of fetching
            // the entire cluster MetaStateData JSON over RPC on every Streamset flush.
            self.cache.write().unwrap().apply(cmd);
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
        let cmd = MetaCommand::CommitConsumerOffset {
            group_id: group_id.to_string(),
            topic: topic.to_string(),
            partition,
            offset,
        };
        self.write_blocking(cmd.clone())?;
        self.cache.write().unwrap().apply(cmd);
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

    fn list_consumer_offsets(&self, group_id: &str) -> Result<Vec<(String, i32, i64)>> {
        let g = self.cache.read().unwrap();
        let prefix = format!("{group_id}:");
        Ok(g.consumer_offsets
            .iter()
            .filter_map(|(k, &off)| {
                let rest = k.strip_prefix(&prefix)?;
                let (topic, pid_s) = rest.rsplit_once(':')?;
                let pid = pid_s.parse::<i32>().ok()?;
                Some((topic.to_string(), pid, off))
            })
            .collect())
    }

    fn prune_segments(
        &self,
        entries: &[crate::meta::PruneSegmentEntry],
        delete_after_ms: u64,
    ) -> Result<usize> {
        let res = match self.write_blocking(MetaCommand::PruneSegments {
            entries: entries.to_vec(),
            delete_after_ms,
        })? {
            MetaResponse::StreamsetId(n) => n as usize,
            _ => anyhow::bail!("unexpected controller response for prune_segments"),
        };
        self.refresh_state_blocking();
        Ok(res)
    }

    fn list_gc_eligible_objects(&self, now_ms: u64) -> Result<Vec<String>> {
        self.refresh_state_blocking();
        let g = self.cache.read().unwrap();
        Ok(g.pending_gc_objects
            .iter()
            .filter(|(_, deadline)| **deadline <= now_ms)
            .map(|(k, _)| k.clone())
            .collect())
    }

    fn is_object_referenced(&self, object_key: &str) -> Result<bool> {
        let g = self.cache.read().unwrap();
        Ok(g.partitions
            .values()
            .any(|pm| pm.segments.iter().any(|s| s.object_key == object_key)))
    }

    fn is_object_pending_gc(&self, object_key: &str) -> Result<bool> {
        let g = self.cache.read().unwrap();
        Ok(g.pending_gc_objects.contains_key(object_key))
    }

    fn get_topic_config(&self, topic: &str) -> Result<TopicConfig> {
        let g = self.cache.read().unwrap();
        Ok(g.topic_configs.get(topic).cloned().unwrap_or_default())
    }

    fn alter_topic_config(&self, topic: &str, config: TopicConfig) -> Result<bool> {
        config.validate()?;
        let resp = self.write_blocking(MetaCommand::AlterTopicConfig {
            topic: topic.to_string(),
            config,
        })?;
        self.refresh_state_blocking();
        match resp {
            MetaResponse::Bool(ok) => Ok(ok),
            _ => anyhow::bail!("unexpected raft response for alter_topic_config"),
        }
    }

    fn enforce_retention(&self, now_ms: u64, delete_after_ms: u64) -> Result<u64> {
        let resp = self.write_blocking(MetaCommand::EnforceRetention {
            now_ms,
            delete_after_ms,
        })?;
        self.refresh_state_blocking();
        match resp {
            MetaResponse::StreamsetId(n) => Ok(n),
            _ => anyhow::bail!("unexpected raft response for enforce_retention"),
        }
    }

    fn complete_gc_objects(&self, object_keys: &[String]) -> Result<()> {
        self.write_blocking(MetaCommand::CompleteGcObjects {
            object_keys: object_keys.to_vec(),
        })?;
        self.refresh_state_blocking();
        Ok(())
    }
}

impl ClusterMeta for StatelessClusterMetaStore {
    fn broker_id(&self) -> i32 {
        self.broker_id
    }

    fn is_local_lease_valid(&self) -> bool {
        let g = self.lease.read().unwrap();
        !g.draining && Instant::now() < g.until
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
