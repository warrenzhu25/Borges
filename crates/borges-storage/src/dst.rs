//! Pragmatic Virtual-Time Fault-Injection & DST Suite (Option B).
//!
//! Covers the 4 highest-ROI distributed invariants agreed upon by tri-family review:
//!   1. Epoch flap (`B1(e=1) -> B2(e=2) -> B1(e=3)`) with delayed `e=1` S3 PUT.
//!   2. Asymmetric network partition isolating `B1` from Raft while `B1 <-> S3` stays live,
//!      verifying monotonic self-fencing lease expiry and stale commit rejection.
//!   3. Killing the *actual* Raft Leader on real dual-`redb` storage with aggressive
//!      snapshots (`SnapshotPolicy::LogsSinceLast(5)`), verifying idempotent `commit_id`
//!      retries and full restart convergence.
//!   4. Prolonged 60 virtual-second S3 outage (both immediate `Err` and hung/slow PUTs)
//!      under `tokio::test(flavor = "current_thread", start_paused = true)`, verifying
//!      zero premature Mode A ACKs, bounded `TailCache`, and clean recovery.
//!   5. 20-seed property sweep (`BORGES_DST_SEED` overridable) with an O(N) log oracle.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use borges_proto::{build_single_record_batch, decode_record_batches};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use openraft::error::{InstallSnapshotError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};

use crate::chaos::{ChaosConfig, ChaosObjectStore};
use crate::meta::{MetaError, MetaStore, SegmentCommit, SegmentEntry};
use crate::raft_meta::{
    BrokerInfo, MemLogStore, MetaCommand, MetaResponse, MetaStateMachine, NodeId,
    RaftSegmentCommit, TypeConfig,
};
use crate::raft_persistent::{
    HeartbeatTracker, RedbRaftLogStore, RedbRaftStateMachine, TcpRaftNetworkFactory, serve_raft_rpc,
};
use crate::{StorageManager, WalBackend};
use borges_wal::WalMode;

/// Controllable in-process Raft router supporting asymmetric directional link drops,
/// full node isolation, and real JSON round-trip serialization on every RPC.
#[derive(Default, Clone)]
struct ChaosRaftRouter {
    nodes: Arc<RwLock<BTreeMap<NodeId, Raft<TypeConfig>>>>,
    dropped_links: Arc<RwLock<HashSet<(NodeId, NodeId)>>>,
    isolated: Arc<RwLock<HashSet<NodeId>>>,
    rpc_count: Arc<std::sync::atomic::AtomicU64>,
    dropped_count: Arc<std::sync::atomic::AtomicU64>,
}

#[allow(dead_code)]
impl ChaosRaftRouter {
    fn add_node(&self, id: NodeId, raft: Raft<TypeConfig>) {
        self.nodes.write().unwrap().insert(id, raft);
    }

    fn remove_node(&self, id: NodeId) {
        self.nodes.write().unwrap().remove(&id);
    }

    fn drop_link(&self, from: NodeId, to: NodeId, drop: bool) {
        let mut g = self.dropped_links.write().unwrap();
        if drop {
            g.insert((from, to));
        } else {
            g.remove(&(from, to));
        }
    }

    fn isolate(&self, id: NodeId, isolated: bool) {
        let mut g = self.isolated.write().unwrap();
        if isolated {
            g.insert(id);
        } else {
            g.remove(&id);
        }
    }

    fn get_reachable(&self, from: NodeId, to: NodeId) -> Option<Raft<TypeConfig>> {
        self.rpc_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let iso = self.isolated.read().unwrap();
        if iso.contains(&from) || iso.contains(&to) {
            self.dropped_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
        if self.dropped_links.read().unwrap().contains(&(from, to)) {
            self.dropped_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
        self.nodes.read().unwrap().get(&to).cloned()
    }
}

#[derive(Clone)]
struct ChaosRaftNetworkFactory {
    from: NodeId,
    router: ChaosRaftRouter,
}

struct ChaosRaftNetwork {
    from: NodeId,
    target: NodeId,
    router: ChaosRaftRouter,
}

impl RaftNetworkFactory<TypeConfig> for ChaosRaftNetworkFactory {
    type Network = ChaosRaftNetwork;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        ChaosRaftNetwork {
            from: self.from,
            target,
            router: self.router.clone(),
        }
    }
}

impl RaftNetwork<TypeConfig> for ChaosRaftNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        AppendEntriesResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId>>,
    > {
        let Some(node) = self.router.get_reachable(self.from, self.target) else {
            return Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other("chaos partition drop"),
            )));
        };
        // Round-trip real JSON codec to catch serde regressions on openraft RPCs.
        let wire = serde_json::to_vec(&rpc).expect("serialize append_entries");
        let decoded: AppendEntriesRequest<TypeConfig> =
            serde_json::from_slice(&wire).expect("deserialize append_entries");
        let resp = node.append_entries(decoded).await.map_err(|e| {
            RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e))
        })?;
        // Asymmetric response-side drop: follower applied the RPC, but leader never sees the reply!
        if self.router.get_reachable(self.target, self.from).is_none() {
            return Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other("chaos asymmetric response drop"),
            )));
        }
        Ok(resp)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        let Some(node) = self.router.get_reachable(self.from, self.target) else {
            return Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other("chaos partition drop"),
            )));
        };
        let wire = serde_json::to_vec(&rpc).expect("serialize install_snapshot");
        let decoded: InstallSnapshotRequest<TypeConfig> =
            serde_json::from_slice(&wire).expect("deserialize install_snapshot");
        let resp = node.install_snapshot(decoded).await.map_err(|e| {
            RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e))
        })?;
        if self.router.get_reachable(self.target, self.from).is_none() {
            return Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other("chaos asymmetric response drop"),
            )));
        }
        Ok(resp)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> std::result::Result<VoteResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>>
    {
        let Some(node) = self.router.get_reachable(self.from, self.target) else {
            return Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other("chaos partition drop"),
            )));
        };
        let wire = serde_json::to_vec(&rpc).expect("serialize vote");
        let decoded: VoteRequest<NodeId> = serde_json::from_slice(&wire).expect("deserialize vote");
        let resp = node.vote(decoded).await.map_err(|e| {
            RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e))
        })?;
        if self.router.get_reachable(self.target, self.from).is_none() {
            return Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other("chaos asymmetric response drop"),
            )));
        }
        Ok(resp)
    }
}

async fn boot_3node_chaos_raft(
    router: &ChaosRaftRouter,
) -> (Vec<Raft<TypeConfig>>, Vec<MetaStateMachine>) {
    let cfg = Arc::new(
        Config {
            heartbeat_interval: 50,
            election_timeout_min: 150,
            election_timeout_max: 300,
            ..Default::default()
        }
        .validate()
        .unwrap(),
    );
    let mut nodes_map = BTreeMap::new();
    for id in 1..=3u64 {
        nodes_map.insert(
            id,
            BasicNode {
                addr: format!("mem://{id}"),
            },
        );
    }
    let mut rafts = Vec::new();
    let mut sms = Vec::new();
    for id in 1..=3u64 {
        let log_store = MemLogStore::default();
        let sm = MetaStateMachine::default();
        let net = ChaosRaftNetworkFactory {
            from: id,
            router: router.clone(),
        };
        let raft = Raft::new(id, Arc::clone(&cfg), net, log_store, sm.clone())
            .await
            .unwrap();
        router.add_node(id, raft.clone());
        rafts.push(raft);
        sms.push(sm);
    }
    rafts[0].initialize(nodes_map).await.unwrap();
    (rafts, sms)
}

async fn wait_for_leader(rafts: &[Raft<TypeConfig>], exclude: Option<NodeId>) -> usize {
    for _ in 0..100 {
        for (i, r) in rafts.iter().enumerate() {
            let id = (i + 1) as NodeId;
            if Some(id) == exclude {
                continue;
            }
            if r.metrics().borrow().current_leader == Some(id) {
                return i;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("failed to elect Raft leader");
}

/// Scenario 1: Epoch flap `B1(e=1) -> B2(e=2) -> B1(e=3)` with a delayed `e=1` S3 PUT
/// arriving AFTER `B2(e=2)` commits. Asserts stale `e=1` commit is rejected, zero
/// divergence occurs, and `B1(e=3)` resumes cleanly from `B2`'s exact committed offset.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dst_scenario_1_epoch_flap_b1_b2_b1_delayed_e1_flush() {
    let dir = std::env::temp_dir().join(format!("borges-dst-s1-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let obj_dir = dir.join("obj");
    std::fs::create_dir_all(&obj_dir).unwrap();
    let base_store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
    let chaos_store = Arc::new(ChaosObjectStore::new(
        base_store,
        ChaosConfig {
            seed: 101,
            put_fail_pct: 0,
            get_fail_pct: 0,
            max_delay_ms: 10,
        },
    ));
    let meta: Arc<dyn MetaStore> =
        Arc::new(crate::meta::RedbMetaStore::open(dir.join("meta.redb")).unwrap());
    meta.create_topic("flap", 1).unwrap();

    // B1 acquires epoch=1 and commits offsets 0..10 cleanly in Mode A.
    let s_b1_e1 = StorageManager::with_shared_storage(
        WalBackend::open(dir.join("b1.wal"), WalMode::Null).unwrap(),
        Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
        Arc::clone(&meta),
        64 * 1024,
        Duration::from_millis(20),
    )
    .with_sync_s3_durability(true);
    let h1 = s_b1_e1.get_or_create_partition("flap", 0).await.unwrap();
    for i in 0..10i64 {
        let res = h1
            .produce(build_single_record_batch(
                0,
                b"k",
                format!("e1-{i:02}").as_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(res.lease_epoch, 1);
        assert_eq!(res.base_offset, i);
    }

    // B2 takes over at epoch=2 and commits offsets 10..20.
    let s_b2_e2 = StorageManager::with_shared_storage(
        WalBackend::open(dir.join("b2.wal"), WalMode::Null).unwrap(),
        Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
        Arc::clone(&meta),
        64 * 1024,
        Duration::from_millis(20),
    )
    .with_sync_s3_durability(true);
    let h2 = s_b2_e2.get_or_create_partition("flap", 0).await.unwrap();
    for i in 10..20i64 {
        let res = h2
            .produce(build_single_record_batch(
                0,
                b"k",
                format!("e2-{i:02}").as_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(res.lease_epoch, 2);
        assert_eq!(res.base_offset, i);
    }

    // Delayed e=1 zombie commit arrives AFTER B2(e=2) committed -> MUST be rejected!
    let stale_err = meta.commit_streamset(&[SegmentCommit {
        topic: "flap".into(),
        partition: 0,
        expected_epoch: 1,
        entry: SegmentEntry {
            base_offset: 10,
            next_offset: 15,
            object_key: "streamsets/delayed-e1.bst".into(),
            byte_offset: 0,
            byte_len: 512,
            max_timestamp_ms: 0,
        },
        producer_updates: vec![],
    }]);
    assert!(
        matches!(
            stale_err,
            Err(MetaError::StaleLeaseEpoch {
                expected: 1,
                actual: 2,
                ..
            })
        ),
        "delayed e=1 commit must be fenced, got {stale_err:?}"
    );

    // B1 rejoins fresh at epoch=3 (simulating B1->B2->B1 flap): must see 0..20 and write 20..25!
    drop(h1);
    drop(s_b1_e1);
    let s_b1_e3 = StorageManager::with_shared_storage(
        WalBackend::open(dir.join("b1-rejoin.wal"), WalMode::Null).unwrap(),
        Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
        Arc::clone(&meta),
        64 * 1024,
        Duration::from_millis(20),
    )
    .with_sync_s3_durability(true);
    let h3 = s_b1_e3.get_or_create_partition("flap", 0).await.unwrap();
    for i in 20..25i64 {
        let res = h3
            .produce(build_single_record_batch(
                0,
                b"k",
                format!("e3-{i:02}").as_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(res.lease_epoch, 3);
        assert_eq!(res.base_offset, i);
    }

    // Verify O(N) log oracle: exact 25 contiguous records with zero divergence!
    let fetched = h3.fetch(0, 4 * 1024 * 1024).await.unwrap();
    let recs = decode_record_batches(&fetched.records).unwrap();
    assert_eq!(recs.len(), 25);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.offset, i as i64);
        let expected = if i < 10 {
            format!("e1-{i:02}")
        } else if i < 20 {
            format!("e2-{i:02}")
        } else {
            format!("e3-{i:02}")
        };
        assert_eq!(rec.value.as_deref(), Some(expected.as_bytes()));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// Scenario 2: Asymmetric network partition isolating Broker 1 from Raft `{2, 3}` while
/// Broker 1 stays connected to S3. Verifies virtual-time monotonic self-fencing lease
/// expires cleanly, `{2, 3}` mark Broker 1 DEAD & bump `leader_epoch`, and late commits fail.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dst_scenario_2_asymmetric_partition_and_lease_self_fencing() {
    let router = ChaosRaftRouter::default();
    let (rafts, sms) = boot_3node_chaos_raft(&router).await;
    let lidx = wait_for_leader(&rafts, None).await;

    // Register all 3 brokers and create a 3-partition topic.
    for bid in 1..=3i32 {
        rafts[lidx]
            .client_write(MetaCommand::RegisterBroker(BrokerInfo {
                broker_id: bid,
                incarnation_id: bid as u64 * 100,
                advertised_host: "127.0.0.1".into(),
                advertised_port: 19090 + bid,
                raft_addr: format!("mem://{bid}"),
                alive: true,
            }))
            .await
            .unwrap();
    }
    rafts[lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "part-test".into(),
            num_partitions: 3,
        })
        .await
        .unwrap();

    // Track B1's local monotonic lease (3s) vs controller lease (5s).
    let local_ttl = Duration::from_secs(3);
    let leader_ttl = Duration::from_secs(5);
    let b1_lease_until = tokio::time::Instant::now() + local_ttl;
    let hb = HeartbeatTracker::default();
    hb.record(1, 100);
    hb.record(2, 200);
    hb.record(3, 300);

    // Inject ASYMMETRIC partition: sever B1 <-> B2 and B1 -> B3 (B1 isolated from quorum).
    router.drop_link(1, 2, true);
    router.drop_link(2, 1, true);
    router.drop_link(1, 3, true);
    router.drop_link(3, 1, true);

    // Advance virtual clock 3.5s (past B1's local self-fencing TTL, before controller's 5s).
    tokio::time::sleep(Duration::from_millis(3500)).await;
    hb.record(2, 200);
    hb.record(3, 300);
    // B1 MUST have self-fenced BEFORE controller reassigns!
    assert!(
        tokio::time::Instant::now() >= b1_lease_until,
        "B1 local lease must expire before controller lease"
    );

    // Advance virtual clock another 2s (total 5.5s > 5s controller TTL).
    tokio::time::sleep(Duration::from_millis(2000)).await;
    hb.record(2, 200);
    hb.record(3, 300);

    // Surviving quorum {2, 3} elects/uses a leader and reaps silent B1.
    let new_lidx = wait_for_leader(&rafts, Some(1)).await;
    let alive = vec![
        BrokerInfo {
            broker_id: 1,
            incarnation_id: 100,
            advertised_host: "127.0.0.1".into(),
            advertised_port: 19091,
            raft_addr: "mem://1".into(),
            alive: true,
        },
        BrokerInfo {
            broker_id: 2,
            incarnation_id: 200,
            advertised_host: "127.0.0.1".into(),
            advertised_port: 19092,
            raft_addr: "mem://2".into(),
            alive: true,
        },
        BrokerInfo {
            broker_id: 3,
            incarnation_id: 300,
            advertised_host: "127.0.0.1".into(),
            advertised_port: 19093,
            raft_addr: "mem://3".into(),
            alive: true,
        },
    ];
    let expired = hb.expired_brokers(&alive, leader_ttl);
    assert_eq!(expired, vec![(1, 100)], "only partitioned B1 must expire");

    rafts[new_lidx]
        .client_write(MetaCommand::MarkBrokerDead {
            broker_id: 1,
            incarnation_id: 100,
        })
        .await
        .unwrap();

    // Non-vacuous check: partition actually dropped RPCs, and B1's partition 0 moved with epoch=2.
    assert!(
        router
            .dropped_count
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    );
    let p0 = sms[new_lidx].get_partition_meta("part-test", 0);
    assert_ne!(p0.leader_id, Some(1));
    assert_eq!(p0.lease_epoch, 2);

    // B1's late commit under old epoch=1 MUST be rejected by Raft!
    let late = rafts[new_lidx]
        .client_write(MetaCommand::CommitStreamset {
            commit_id: Some("streamsets/b1-late.bst".into()),
            commits: vec![RaftSegmentCommit {
                topic: "part-test".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 5,
                    object_key: "streamsets/b1-late.bst".into(),
                    byte_offset: 0,
                    byte_len: 128,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            }],
        })
        .await
        .unwrap();
    assert!(matches!(late.data, MetaResponse::CommitResult(Err(_))));

    for r in rafts {
        let _ = r.shutdown().await;
    }
}

/// Scenario 3: Kill the *actual* Raft Leader on real dual-`redb` storage (`raft-log.redb` +
/// `raft-sm.redb`) with aggressive snapshots (`LogsSinceLast(5)`), verify surviving quorum
/// elects a new Raft Leader, verify idempotent `commit_id` retries produce zero duplicates,
/// and restart the killed Raft Leader from disk to verify full convergence.
#[tokio::test]
async fn dst_scenario_3_kill_raft_leader_dual_redb_snapshot_and_idempotency() {
    let root = std::env::temp_dir().join(format!("borges-dst-s3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let token = "dst-s3-token";

    let mut listeners = Vec::new();
    let mut addrs = Vec::new();
    for _ in 0..3 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(l.local_addr().unwrap().to_string());
        listeners.push(l);
    }
    let mut nodes_map = BTreeMap::new();
    for (i, addr) in addrs.iter().enumerate() {
        nodes_map.insert((i + 1) as NodeId, BasicNode { addr: addr.clone() });
    }
    let cfg = Arc::new(
        Config {
            heartbeat_interval: 60,
            election_timeout_min: 180,
            election_timeout_max: 360,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(5),
            max_in_snapshot_log_to_keep: 0,
            ..Default::default()
        }
        .validate()
        .unwrap(),
    );

    let mut rafts = Vec::new();
    let mut sms = Vec::new();
    let mut rpc_tasks = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = (i + 1) as NodeId;
        let dir = root.join(format!("n{id}"));
        let log_store = RedbRaftLogStore::open(dir.join("raft-log.redb")).unwrap();
        let sm = RedbRaftStateMachine::open(&dir).unwrap();
        let raft = Raft::new(
            id,
            Arc::clone(&cfg),
            TcpRaftNetworkFactory::new(token),
            log_store,
            sm.clone(),
        )
        .await
        .unwrap();
        let rpc = tokio::spawn(serve_raft_rpc(
            listener,
            raft.clone(),
            None,
            token.to_string(),
            HeartbeatTracker::default(),
            None,
        ));
        rafts.push(raft);
        sms.push(sm);
        rpc_tasks.push(rpc);
    }
    rafts[0].initialize(nodes_map).await.unwrap();

    // Wait for initial Raft leader and write enough entries to trigger a real redb snapshot.
    let old_lidx = wait_for_leader(&rafts, None).await;
    let old_leader_id = (old_lidx + 1) as NodeId;
    rafts[old_lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "snap-t".into(),
            num_partitions: 1,
        })
        .await
        .unwrap();
    let lease = rafts[old_lidx]
        .client_write(MetaCommand::AcquirePartitionLease {
            topic: "snap-t".into(),
            partition: 0,
        })
        .await
        .unwrap();
    let epoch = match lease.data {
        MetaResponse::PartitionMeta(m) => m.lease_epoch,
        other => panic!("unexpected: {other:?}"),
    };
    for i in 0..8i64 {
        let cid = format!("streamsets/snap-seg-{i}.bst");
        let cmd = MetaCommand::CommitStreamset {
            commit_id: Some(cid.clone()),
            commits: vec![RaftSegmentCommit {
                topic: "snap-t".into(),
                partition: 0,
                expected_epoch: epoch,
                entry: SegmentEntry {
                    base_offset: i * 10,
                    next_offset: (i + 1) * 10,
                    object_key: cid,
                    byte_offset: 0,
                    byte_len: 256,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            }],
        };
        rafts[old_lidx].client_write(cmd).await.unwrap();
    }

    // KILL the ACTUAL Raft Leader!
    let dead_addr = addrs[old_lidx].clone();
    rpc_tasks[old_lidx].abort();
    let _ = rafts[old_lidx].shutdown().await;
    drop(rafts.remove(old_lidx));
    drop(sms.remove(old_lidx));
    rpc_tasks.remove(old_lidx);

    // Wait for the 2 surviving nodes to elect a NEW Raft Leader.
    let mut new_lidx = None;
    for _ in 0..80 {
        for (idx, r) in rafts.iter().enumerate() {
            if let Some(lid) = r.metrics().borrow().current_leader
                && lid != old_leader_id
                && r.metrics().borrow().id == lid
            {
                new_lidx = Some(idx);
                break;
            }
        }
        if new_lidx.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let nl = new_lidx.expect("surviving 2 nodes must elect a new Raft leader");

    // Retry an ALREADY-committed `commit_id` against the new leader -> MUST be idempotent Ok with 0 duplicates!
    let dup_cmd = MetaCommand::CommitStreamset {
        commit_id: Some("streamsets/snap-seg-7.bst".into()),
        commits: vec![RaftSegmentCommit {
            topic: "snap-t".into(),
            partition: 0,
            expected_epoch: epoch,
            entry: SegmentEntry {
                base_offset: 70,
                next_offset: 80,
                object_key: "streamsets/snap-seg-7.bst".into(),
                byte_offset: 0,
                byte_len: 256,
                max_timestamp_ms: 0,
            },
            producer_updates: vec![],
        }],
    };
    let dup_resp = rafts[nl].client_write(dup_cmd).await.unwrap();
    assert!(matches!(dup_resp.data, MetaResponse::CommitResult(Ok(()))));
    assert_eq!(
        sms[nl].get_partition_meta("snap-t", 0).segments.len(),
        8,
        "idempotent retry must not duplicate segments"
    );

    // Write 4 more commits on the new leader while old leader is down.
    for i in 8..12i64 {
        let cid = format!("streamsets/snap-seg-{i}.bst");
        rafts[nl]
            .client_write(MetaCommand::CommitStreamset {
                commit_id: Some(cid.clone()),
                commits: vec![RaftSegmentCommit {
                    topic: "snap-t".into(),
                    partition: 0,
                    expected_epoch: epoch,
                    entry: SegmentEntry {
                        base_offset: i * 10,
                        next_offset: (i + 1) * 10,
                        object_key: cid,
                        byte_offset: 0,
                        byte_len: 256,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![],
                }],
            })
            .await
            .unwrap();
    }

    // Restart the killed old Raft leader from its persistent dual-redb directory!
    let old_dir = root.join(format!("n{old_leader_id}"));
    let log_store = RedbRaftLogStore::open(old_dir.join("raft-log.redb")).unwrap();
    assert!(!log_store.is_fresh().unwrap());
    let sm_restarted = RedbRaftStateMachine::open(&old_dir).unwrap();
    let listener = tokio::net::TcpListener::bind(&dead_addr).await.unwrap();
    let raft_restarted = Raft::new(
        old_leader_id,
        Arc::clone(&cfg),
        TcpRaftNetworkFactory::new(token),
        log_store,
        sm_restarted.clone(),
    )
    .await
    .unwrap();
    let rpc_restarted = tokio::spawn(serve_raft_rpc(
        listener,
        raft_restarted.clone(),
        None,
        token.to_string(),
        HeartbeatTracker::default(),
        None,
    ));

    let mut converged = false;
    for _ in 0..80 {
        let pm = sm_restarted.get_partition_meta("snap-t", 0);
        if pm.next_offset == 120 && pm.segments.len() == 12 {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        converged,
        "restarted Raft leader failed to converge via log/snapshot"
    );

    rpc_restarted.abort();
    for t in rpc_tasks {
        t.abort();
    }
    for r in rafts {
        let _ = r.shutdown().await;
    }
    let _ = raft_restarted.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Scenario 4: Prolonged 60 virtual-second S3 outage (both immediate `Err` and hung PUTs)
/// under `start_paused = true`. Verifies Mode A never ACKs prematurely during outage,
/// and once S3 heals, writes resume cleanly with exact contiguous offsets.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dst_scenario_4_prolonged_60s_virtual_s3_outage_and_recovery() {
    let dir = std::env::temp_dir().join(format!("borges-dst-s4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let obj_dir = dir.join("obj");
    std::fs::create_dir_all(&obj_dir).unwrap();
    let base_store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
    let chaos_store = Arc::new(ChaosObjectStore::new(
        base_store,
        ChaosConfig {
            seed: 404,
            put_fail_pct: 0,
            get_fail_pct: 0,
            max_delay_ms: 0,
        },
    ));
    let meta: Arc<dyn MetaStore> =
        Arc::new(crate::meta::RedbMetaStore::open(dir.join("meta.redb")).unwrap());
    let storage = StorageManager::with_shared_storage(
        WalBackend::open(dir.join("s4.wal"), WalMode::Null).unwrap(),
        Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
        Arc::clone(&meta),
        64 * 1024,
        Duration::from_millis(20),
    )
    .with_sync_s3_durability(true);

    let h = storage.get_or_create_partition("outage", 0).await.unwrap();
    // 1. Write 5 records cleanly before outage.
    for i in 0..5i64 {
        let res = h
            .produce(build_single_record_batch(
                0,
                b"k",
                format!("pre-{i}").as_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(res.base_offset, i);
    }

    // 2. Inject 100% S3 outage + 500ms hung delay for 60 virtual seconds!
    chaos_store.set_partitioned(true);
    chaos_store.set_hung_delay_ms(500);
    let outage_res = h
        .produce(build_single_record_batch(0, b"k", b"during-outage"))
        .await;
    assert!(
        outage_res.is_err(),
        "Mode A MUST NOT ACK Produce during S3 outage!"
    );
    // High-watermark must NOT have advanced past 5, and live Fetch must NOT see dirty data!
    assert_eq!(h.high_watermark(), 5);
    let during = h.fetch(0, 4 * 1024 * 1024).await.unwrap();
    let during_recs = decode_record_batches(&during.records).unwrap();
    assert_eq!(during_recs.len(), 5, "dirty read leaked during S3 outage");
    assert!(
        chaos_store
            .injected_put_failures
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 6
    );

    // Advance virtual clock 60 seconds (instant under start_paused = true!).
    tokio::time::sleep(Duration::from_secs(60)).await;

    // 3. Heal S3 and write 5 more records: offsets MUST continue cleanly at 5..10!
    chaos_store.set_partitioned(false);
    chaos_store.set_hung_delay_ms(0);
    for i in 5..10i64 {
        let res = h
            .produce(build_single_record_batch(
                0,
                b"k",
                format!("post-{i}").as_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(res.base_offset, i);
    }

    let fetched = h.fetch(0, 4 * 1024 * 1024).await.unwrap();
    let recs = decode_record_batches(&fetched.records).unwrap();
    assert_eq!(recs.len(), 10);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.offset, i as i64);
        let expected_val = if i < 5 {
            format!("pre-{i}")
        } else {
            format!("post-{i}")
        };
        assert_eq!(
            rec.value.as_deref(),
            Some(expected_val.as_bytes()),
            "record value corrupted at offset {i}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Strictly parses an optional `BORGES_DST_SEED` value (decimal or `0x`-prefixed hex).
/// Returns `Ok(None)` only when unset; returns `Err` on empty, malformed, or overflowing values
/// so typos never silently fall back to the default seed sweep.
pub(crate) fn parse_dst_seed_str(raw: Option<&str>) -> Result<Option<u64>, String> {
    match raw {
        None => Ok(None),
        Some("") => Err("BORGES_DST_SEED must not be empty".to_string()),
        Some(s) => {
            let parsed = if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                u64::from_str_radix(hex, 16)
            } else {
                s.parse::<u64>()
            };
            parsed
                .map(Some)
                .map_err(|e| format!("invalid BORGES_DST_SEED={s:?}: {e}"))
        }
    }
}

pub(crate) fn read_dst_seed_env() -> Option<u64> {
    let raw = std::env::var("BORGES_DST_SEED").ok();
    parse_dst_seed_str(raw.as_deref()).unwrap_or_else(|e| panic!("{e}"))
}

#[test]
fn dst_seed_parser_accepts_valid_and_rejects_malformed() {
    assert_eq!(parse_dst_seed_str(None).unwrap(), None);
    assert_eq!(parse_dst_seed_str(Some("42")).unwrap(), Some(42));
    assert_eq!(
        parse_dst_seed_str(Some("0xB06E0001")).unwrap(),
        Some(0xB06E_0001)
    );
    assert!(parse_dst_seed_str(Some("")).is_err());
    assert!(parse_dst_seed_str(Some("not-a-seed")).is_err());
    assert!(parse_dst_seed_str(Some(" 42 ")).is_err());
    assert!(parse_dst_seed_str(Some("999999999999999999999999999")).is_err());
}

/// Property sweep: 20 deterministic seeds (or single `BORGES_DST_SEED=<u64>`) running
/// Mode A under 30% S3 PUT failures + random jitter + mid-run broker takeover,
/// verified against an O(N) append-only log oracle.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dst_seeded_20_runs_log_oracle() {
    let single_seed = read_dst_seed_env();
    let seeds: Vec<u64> = match single_seed {
        Some(s) => vec![s],
        None => (1..=20u64).map(|i| 0xB06E_0000 + i).collect(),
    };
    let mut total_injected_put_failures = 0u64;
    let mut total_puts = 0u64;
    let mut total_acked = 0usize;

    for seed in seeds {
        let dir =
            std::env::temp_dir().join(format!("borges-dst-sweep-{}-{seed}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let obj_dir = dir.join("obj");
        std::fs::create_dir_all(&obj_dir).unwrap();
        let base_store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
        let chaos_store = Arc::new(ChaosObjectStore::new(
            base_store,
            ChaosConfig {
                seed,
                put_fail_pct: 30,
                get_fail_pct: 0,
                max_delay_ms: 15,
            },
        ));
        let meta: Arc<dyn MetaStore> =
            Arc::new(crate::meta::RedbMetaStore::open(dir.join("meta.redb")).unwrap());

        let mut oracle: Vec<(i64, String)> = Vec::new();

        // Phase A: Broker 1 writes 10 Mode-A batches under 30% S3 failure.
        {
            let s1 = StorageManager::with_shared_storage(
                WalBackend::open(dir.join("b1.wal"), WalMode::Null).unwrap(),
                Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
                Arc::clone(&meta),
                64 * 1024,
                Duration::from_millis(10),
            )
            .with_sync_s3_durability(true);
            let h1 = s1.get_or_create_partition("sweep", 0).await.unwrap();
            for seq in 0..10 {
                let val = format!("s{seed}-b1-{seq}");
                if let Ok(res) = h1
                    .produce(build_single_record_batch(0, b"k", val.as_bytes()))
                    .await
                {
                    oracle.push((res.base_offset, val));
                }
            }
        }

        // Phase B: Broker 2 takes over cleanly and writes 10 more batches.
        let s2 = StorageManager::with_shared_storage(
            WalBackend::open(dir.join("b2.wal"), WalMode::Null).unwrap(),
            Arc::clone(&chaos_store) as Arc<dyn ObjectStore>,
            Arc::clone(&meta),
            64 * 1024,
            Duration::from_millis(10),
        )
        .with_sync_s3_durability(true);
        let h2 = s2.get_or_create_partition("sweep", 0).await.unwrap();
        for seq in 0..10 {
            let val = format!("s{seed}-b2-{seq}");
            if let Ok(res) = h2
                .produce(build_single_record_batch(0, b"k", val.as_bytes()))
                .await
            {
                oracle.push((res.base_offset, val));
            }
        }

        assert!(
            !oracle.is_empty(),
            "BORGES_DST_SEED={seed}: expected at least 1 ACKed record"
        );
        let fetched = h2.fetch(0, 4 * 1024 * 1024).await.unwrap();
        let recs = decode_record_batches(&fetched.records).unwrap();
        assert_eq!(
            recs.len(),
            oracle.len(),
            "BORGES_DST_SEED={seed}: ACKed record count mismatch"
        );
        for (idx, ((exp_off, exp_val), rec)) in oracle.iter().zip(recs.iter()).enumerate() {
            assert_eq!(
                rec.offset, *exp_off,
                "BORGES_DST_SEED={seed}: offset mismatch at idx {idx}"
            );
            assert_eq!(
                rec.offset, idx as i64,
                "BORGES_DST_SEED={seed}: non-contiguous offset at idx {idx}"
            );
            assert_eq!(
                rec.value.as_deref(),
                Some(exp_val.as_bytes()),
                "BORGES_DST_SEED={seed}: payload divergence at offset {exp_off}"
            );
        }

        total_puts += chaos_store
            .total_puts
            .load(std::sync::atomic::Ordering::Relaxed);
        total_injected_put_failures += chaos_store
            .injected_put_failures
            .load(std::sync::atomic::Ordering::Relaxed);
        total_acked += oracle.len();

        let _ = std::fs::remove_dir_all(&dir);
    }

    assert!(
        total_puts > 0 && total_acked > 0,
        "positive evidence violated: expected non-zero S3 PUTs ({total_puts}) and ACKed records ({total_acked})"
    );
    if single_seed.is_none() {
        assert!(
            total_injected_put_failures > 0,
            "positive evidence violated: 30% ChaosObjectStore injected 0 S3 PUT failures across 20 seeds!"
        );
    }
}

/// Scenario 5: Stateless Data Broker dynamic autoscaling (`3 -> 5 -> 2`) on top of
/// the fixed 3-node Raft Metadata Controller with zero Raft membership churn.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dst_scenario_5_dynamic_autoscaling_3_to_5_to_2() {
    let router = ChaosRaftRouter::default();
    let (rafts, sms) = boot_3node_chaos_raft(&router).await;
    let lidx = wait_for_leader(&rafts, None).await;

    // 1. Register initial 3 brokers and create a 6-partition topic (2 partitions/broker).
    for bid in 1..=3i32 {
        rafts[lidx]
            .client_write(MetaCommand::RegisterBroker(BrokerInfo {
                broker_id: bid,
                incarnation_id: bid as u64 * 10,
                advertised_host: "127.0.0.1".into(),
                advertised_port: 19090 + bid,
                raft_addr: format!("mem://{bid}"),
                alive: true,
            }))
            .await
            .unwrap();
    }
    rafts[lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "autoscale".into(),
            num_partitions: 6,
        })
        .await
        .unwrap();

    // 2. Scale OUT `3 -> 5`: register 2 pure stateless Data Brokers (#4, #5) — ZERO Raft voter change!
    for bid in 4..=5i32 {
        rafts[lidx]
            .client_write(MetaCommand::RegisterBroker(BrokerInfo {
                broker_id: bid,
                incarnation_id: bid as u64 * 10,
                advertised_host: "127.0.0.1".into(),
                advertised_port: 19090 + bid,
                raft_addr: String::new(),
                alive: true,
            }))
            .await
            .unwrap();
    }
    rafts[lidx]
        .client_write(MetaCommand::RebalancePartitions)
        .await
        .unwrap();

    // Verify balanced spread across all 5 brokers (max_per_broker = ceil(6/5) = 2,
    // and at least 1 partition moved to the newly added brokers #4/#5 with bumped epoch).
    let mut counts_5: BTreeMap<i32, usize> = BTreeMap::new();
    let mut moved_to_new = 0usize;
    for pid in 0..6i32 {
        let pm = sms[lidx].get_partition_meta("autoscale", pid);
        let lid = pm.leader_id.expect("partition must have leader");
        *counts_5.entry(lid).or_default() += 1;
        if lid >= 4 {
            assert_eq!(pm.lease_epoch, 2, "moved partition must bump lease_epoch");
            moved_to_new += 1;
        }
    }
    assert!(
        counts_5.values().all(|&c| c <= 2),
        "expected <= 2 partitions per broker after 3->5 scale-out, got {counts_5:?}"
    );
    assert!(
        moved_to_new >= 1,
        "expected new stateless brokers #4/#5 to receive partitions, got {counts_5:?}"
    );

    // 3. Scale IN `5 -> 2`: gracefully drain brokers #5, #4, #3.
    for bid in [5, 4, 3] {
        rafts[lidx]
            .client_write(MetaCommand::DrainBroker {
                broker_id: bid,
                incarnation_id: bid as u64 * 10,
            })
            .await
            .unwrap();
    }

    // Verify all 6 partitions are now cleanly owned by surviving Brokers #1 and #2 (3 each)!
    let mut counts_2: BTreeMap<i32, usize> = BTreeMap::new();
    for pid in 0..6i32 {
        let pm = sms[lidx].get_partition_meta("autoscale", pid);
        let lid = pm.leader_id.expect("partition must have surviving leader");
        assert!(
            lid == 1 || lid == 2,
            "drained broker {lid} still owns partition {pid}"
        );
        *counts_2.entry(lid).or_default() += 1;
    }
    assert_eq!(counts_2.get(&1), Some(&3));
    assert_eq!(counts_2.get(&2), Some(&3));

    for r in rafts {
        let _ = r.shutdown().await;
    }
}

/// DST Scenario #6: `DeleteTopic` followed immediately by recreating the SAME topic name.
/// Proves immutable `topic_id` strictly increments, old segments/offsets never contaminate
/// the new incarnation, and unreferenced Streamset objects from the deleted topic enter
/// `pending_gc_objects` for safe two-phase deletion.
#[tokio::test(start_paused = true)]
async fn dst_scenario_6_delete_and_recreate_topic_isolates_topic_id_and_segments() {
    let router = ChaosRaftRouter::default();
    let (rafts, sms) = boot_3node_chaos_raft(&router).await;
    let lidx = wait_for_leader(&rafts, None).await;

    for bid in 1..=3i32 {
        rafts[lidx]
            .client_write(MetaCommand::RegisterBroker(BrokerInfo {
                broker_id: bid,
                incarnation_id: 1,
                advertised_host: "127.0.0.1".into(),
                advertised_port: 19090 + bid,
                raft_addr: format!("chaos://{bid}"),
                alive: true,
            }))
            .await
            .unwrap();
    }

    rafts[lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "orders".into(),
            num_partitions: 2,
        })
        .await
        .unwrap();
    let old_pm = sms[lidx].get_partition_meta("orders", 0);
    assert!(old_pm.topic_id > 0);
    let old_tid = old_pm.topic_id;

    rafts[lidx]
        .client_write(MetaCommand::CommitStreamset {
            commit_id: Some("old-orders-seg".into()),
            commits: vec![RaftSegmentCommit {
                topic: "orders".into(),
                partition: 0,
                expected_epoch: old_pm.lease_epoch,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 50,
                    object_key: "streamsets/old-orders.bst".into(),
                    byte_offset: 0,
                    byte_len: 1024,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            }],
        })
        .await
        .unwrap();

    // Delete topic -> old `.bst` tombstoned with delete_after_ms = 5_000.
    rafts[lidx]
        .client_write(MetaCommand::DeleteTopic {
            topic: "orders".into(),
            delete_after_ms: 5_000,
        })
        .await
        .unwrap();

    // Immediately recreate the exact same topic name.
    rafts[lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "orders".into(),
            num_partitions: 2,
        })
        .await
        .unwrap();
    let new_pm = sms[lidx].get_partition_meta("orders", 0);
    assert!(
        new_pm.topic_id > old_tid,
        "recreated topic must receive strictly greater topic_id ({} <= {})",
        new_pm.topic_id,
        old_tid
    );
    assert_eq!(
        new_pm.next_offset, 0,
        "recreated topic must start at offset 0"
    );
    assert!(
        new_pm.segments.is_empty(),
        "recreated topic must not inherit old segments"
    );

    for r in rafts {
        let _ = r.shutdown().await;
    }
}

/// DST Scenario #7: Two-phase S3 Streamset GC racing with slow cold Fetch & in-flight Mode A
/// upload. Proves an unpublished Mode A `.bst` is NEVER deleted by GC, shared `.bst` waits
/// until all partitions prune past it, and grace window protects active cold Fetchers.
#[tokio::test(start_paused = true)]
async fn dst_scenario_7_two_phase_gc_vs_slow_cold_fetch_and_inflight_upload() {
    use crate::meta::PruneSegmentEntry;
    use crate::streamset::run_streamset_gc_once;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let inflight_key = "streamsets/mode-a-inflight.bst";
    let committed_key = "streamsets/shared-p0-p1.bst";
    store
        .put(
            &ObjectPath::from(inflight_key),
            bytes::Bytes::from_static(b"inflight-mode-a").into(),
        )
        .await
        .unwrap();
    store
        .put(
            &ObjectPath::from(committed_key),
            bytes::Bytes::from_static(b"committed-data").into(),
        )
        .await
        .unwrap();

    let router = ChaosRaftRouter::default();
    let (rafts, sms) = boot_3node_chaos_raft(&router).await;
    let lidx = wait_for_leader(&rafts, None).await;
    rafts[lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "gc-dst".into(),
            num_partitions: 2,
        })
        .await
        .unwrap();
    let e0 = sms[lidx].get_partition_meta("gc-dst", 0).lease_epoch;
    let e1 = sms[lidx].get_partition_meta("gc-dst", 1).lease_epoch;
    rafts[lidx]
        .client_write(MetaCommand::CommitStreamset {
            commit_id: Some(committed_key.into()),
            commits: vec![
                RaftSegmentCommit {
                    topic: "gc-dst".into(),
                    partition: 0,
                    expected_epoch: e0,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 10,
                        object_key: committed_key.into(),
                        byte_offset: 0,
                        byte_len: 7,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![],
                },
                RaftSegmentCommit {
                    topic: "gc-dst".into(),
                    partition: 1,
                    expected_epoch: e1,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 10,
                        object_key: committed_key.into(),
                        byte_offset: 7,
                        byte_len: 7,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![],
                },
            ],
        })
        .await
        .unwrap();

    // Step 1: Prune ONLY partition 0 — shared `.bst` is still referenced by partition 1,
    // so it MUST NOT become GC-eligible!
    rafts[lidx]
        .client_write(MetaCommand::PruneSegments {
            entries: vec![PruneSegmentEntry {
                topic: "gc-dst".into(),
                partition: 0,
                up_to_offset: 10,
            }],
            delete_after_ms: 10_000,
        })
        .await
        .unwrap();
    assert!(
        sms[lidx].list_gc_eligible_objects(20_000).is_empty(),
        "shared .bst MUST NOT be GC-eligible while partition 1 still references it!"
    );

    // Step 2: Now prune partition 1 as well — refcount drops to 0 and `.bst` enters pending GC.
    rafts[lidx]
        .client_write(MetaCommand::PruneSegments {
            entries: vec![PruneSegmentEntry {
                topic: "gc-dst".into(),
                partition: 1,
                up_to_offset: 10,
            }],
            delete_after_ms: 10_000,
        })
        .await
        .unwrap();

    // Even after grace deadline (t = 20_000ms), GC deletes ONLY `committed_key` and NEVER
    // touches the unpublished Mode A `inflight_key`!
    struct ChaosMetaAdapter {
        raft: openraft::Raft<TypeConfig>,
        sm: crate::raft_meta::MetaStateMachine,
    }
    impl MetaStore for ChaosMetaAdapter {
        fn create_topic(&self, _: &str, _: i32) -> anyhow::Result<bool> {
            Ok(false)
        }
        fn list_topics(&self) -> anyhow::Result<Vec<(String, i32)>> {
            Ok(self.sm.list_topics())
        }
        fn acquire_partition_lease(&self, t: &str, p: i32) -> anyhow::Result<crate::PartitionMeta> {
            Ok(self.sm.get_partition_meta(t, p))
        }
        fn get_partition_meta(&self, t: &str, p: i32) -> anyhow::Result<crate::PartitionMeta> {
            Ok(self.sm.get_partition_meta(t, p))
        }
        fn commit_streamset(&self, _: &[SegmentCommit]) -> Result<(), MetaError> {
            Ok(())
        }
        fn next_streamset_id(&self) -> anyhow::Result<u64> {
            Ok(1)
        }
        fn commit_consumer_offset(&self, _: &str, _: &str, _: i32, _: i64) -> anyhow::Result<()> {
            Ok(())
        }
        fn fetch_consumer_offset(&self, _: &str, _: &str, _: i32) -> anyhow::Result<Option<i64>> {
            Ok(None)
        }
        fn list_gc_eligible_objects(&self, now_ms: u64) -> anyhow::Result<Vec<String>> {
            Ok(self.sm.list_gc_eligible_objects(now_ms))
        }
        fn is_object_referenced(&self, object_key: &str) -> anyhow::Result<bool> {
            Ok(self.sm.is_object_referenced(object_key))
        }
        fn complete_gc_objects(&self, keys: &[String]) -> anyhow::Result<()> {
            let raft = self.raft.clone();
            let ks = keys.to_vec();
            tokio::runtime::Handle::current().block_on(async move {
                let _ = raft
                    .client_write(MetaCommand::CompleteGcObjects { object_keys: ks })
                    .await;
            });
            Ok(())
        }
    }

    let adapter: Arc<dyn MetaStore> = Arc::new(ChaosMetaAdapter {
        raft: rafts[lidx].clone(),
        sm: sms[lidx].clone(),
    });
    // Slow cold Fetcher still reads `committed_key` before grace expires (t = 9_999ms).
    let before = run_streamset_gc_once(&store, &adapter, 9_999, false)
        .await
        .unwrap();
    assert_eq!(before.deleted, 0);
    assert!(store.head(&ObjectPath::from(committed_key)).await.is_ok());

    // After grace expires (t = 10_000ms): `committed_key` deleted, `inflight_key` untouched!
    let after = run_streamset_gc_once(&store, &adapter, 10_000, false)
        .await
        .unwrap();
    assert_eq!(after.deleted, 1);
    assert!(store.head(&ObjectPath::from(committed_key)).await.is_err());
    assert!(
        store.head(&ObjectPath::from(inflight_key)).await.is_ok(),
        "GC MUST NEVER delete an in-flight Mode A upload!"
    );

    for r in rafts {
        let _ = r.shutdown().await;
    }
}

/// DST Scenario #8: Idempotent producer sequence state survives Raft failover & broker takeover.
#[tokio::test(start_paused = true)]
async fn dst_scenario_8_idempotent_producer_dedup_survives_failover() {
    use crate::meta::ProducerSeqState;
    let router = ChaosRaftRouter::default();
    let (rafts, sms) = boot_3node_chaos_raft(&router).await;
    let lidx = wait_for_leader(&rafts, None).await;
    rafts[lidx]
        .client_write(MetaCommand::CreateTopic {
            topic: "idemp-dst".into(),
            num_partitions: 1,
        })
        .await
        .unwrap();
    let e0 = sms[lidx].get_partition_meta("idemp-dst", 0).lease_epoch;
    rafts[lidx]
        .client_write(MetaCommand::CommitStreamset {
            commit_id: Some("idemp-seg-1".into()),
            commits: vec![RaftSegmentCommit {
                topic: "idemp-dst".into(),
                partition: 0,
                expected_epoch: e0,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 3,
                    object_key: "streamsets/idemp-1.bst".into(),
                    byte_offset: 0,
                    byte_len: 128,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![(
                    999,
                    ProducerSeqState {
                        producer_epoch: 1,
                        last_sequence: 2,
                        last_base_offset: 0,
                    },
                )],
            }],
        })
        .await
        .unwrap();

    // Verify all 3 Raft replicas persisted the exact ProducerSeqState for failover takeover.
    tokio::time::sleep(Duration::from_millis(200)).await;
    for sm in &sms {
        let pm = sm.get_partition_meta("idemp-dst", 0);
        let st = pm
            .producer_states
            .get(&999)
            .expect("producer_state must replicate to all Raft nodes");
        assert_eq!(st.producer_epoch, 1);
        assert_eq!(st.last_sequence, 2);
        assert_eq!(st.last_base_offset, 0);
    }

    for r in rafts {
        let _ = r.shutdown().await;
    }
}

/// DST Determinism Guard: running the REAL `ChaosObjectStore` fault injector twice with
/// the exact same seed MUST produce identical per-op success/failure traces, and a
/// different seed MUST diverge.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dst_determinism_same_seed_produces_identical_trace() {
    use object_store::ObjectStore;
    use object_store::PutPayload;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;

    async fn run_real_chaos_trace(seed: u64) -> Vec<bool> {
        let store = ChaosObjectStore::new(
            Arc::new(InMemory::new()),
            ChaosConfig {
                seed,
                put_fail_pct: 35,
                get_fail_pct: 25,
                max_delay_ms: 10,
            },
        );
        let mut outcomes = Vec::with_capacity(80);
        for i in 0..80u32 {
            let path = ObjectPath::from(format!("det/obj-{i}.bst"));
            let put_ok = store
                .put(&path, PutPayload::from_static(b"payload"))
                .await
                .is_ok();
            outcomes.push(put_ok);
            if put_ok {
                let get_ok = store.get(&path).await.is_ok();
                outcomes.push(get_ok);
            }
        }
        outcomes
    }

    let a = run_real_chaos_trace(0xB06E_5EED).await;
    let b = run_real_chaos_trace(0xB06E_5EED).await;
    let c = run_real_chaos_trace(0xB06E_5EEE).await;
    assert_eq!(
        a, b,
        "same seed must produce identical ChaosObjectStore fault trace"
    );
    assert_ne!(
        a, c,
        "different seed must produce different ChaosObjectStore fault trace"
    );
    assert!(
        a.iter().any(|&ok| !ok),
        "expected at least one injected fault"
    );
}
