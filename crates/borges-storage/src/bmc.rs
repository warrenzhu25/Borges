//! Layer 1: Bounded Model Checker (BFS) driving the REAL `MetaStateData::apply()` FSM.
//!
//! Designed per tri-family red-team consensus:
//!   - Zero model-to-code drift: drives production `MetaStateData::apply()` directly
//!     instead of a duplicate toy model.
//!   - Collision-free BFS visited set (`HashSet<CanonicalState>`).
//!   - Split into focused, deep explorations (depth 10–14) with an independent spec oracle:
//!       1. Uncertain Commit × Lease Epoch Fencing × `recent_commit_ids` Eviction × Incarnation ABA.
//!       2. Multi-Partition Shared Streamset × Two-Phase GC × Sweeper TOCTOU × Orphan PUT.
//!       3. Replica Determinism & Snapshot / `redb` Restart Equivalence.
//!   - Validated by a 5-defect Mutation Self-Test ensuring every injected protocol bug
//!     is caught with a concrete minimal counterexample trace.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::meta::{ProducerSeqState, PruneSegmentEntry, SegmentEntry};
use crate::raft_meta::{
    BrokerInfo, CanonicalMetaState, MetaCommand, MetaResponse, MetaStateData, RaftSegmentCommit,
};

/// Test-only defect injection modes used by the 5-bug Mutation Self-Test to prove
/// that our BMC + Spec Oracle actually catch real protocol regressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InjectedDefect {
    None,
    /// Simulates a broken epoch fence (stale leader commit mutates partition).
    SkipEpochFence,
    /// Simulates a broken shared-object refcount (tombstoning while another partition
    /// still references the same Streamset object).
    PrematureSharedGc,
    /// Simulates broken deduplication when an uncertain commit is retried after
    /// `recent_commit_ids` eviction.
    SkipPostEvictionDedup,
    /// Simulates a Raft snapshot serializer forgetting to persist `pending_gc_objects`.
    DropPendingGcOnSnapshot,
    /// Simulates `MarkBrokerDead` ignoring `incarnation_id` (ABA kill of restarted broker).
    IgnoreIncarnationCheck,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PendingProposal {
    broker_id: i32,
    expected_epoch: u64,
    base_offset: i64,
    next_offset: i64,
    object_key: String,
    commit_id: String,
    seq: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct CommitBmcState {
    meta_key: CanonicalMetaState,
    s3_objects: BTreeSet<String>,
    pending_commits: BTreeSet<PendingProposal>,
    uncertain_retries: BTreeSet<PendingProposal>,
    acked_offsets: BTreeSet<i64>,
    broker_incarnations: BTreeMap<i32, u64>,
    next_seq: i32,
    next_obj_seq: u32,
    /// Independent oracle log: maps `base_offset -> (next_offset, object_key)` for
    /// every committed segment seen by the spec.
    oracle_committed: BTreeMap<i64, (i64, String)>,
}

#[derive(Debug, Clone)]
struct CommitBmcNode {
    meta: MetaStateData,
    s3_objects: BTreeSet<String>,
    pending_commits: BTreeSet<PendingProposal>,
    uncertain_retries: BTreeSet<PendingProposal>,
    acked_offsets: BTreeSet<i64>,
    broker_incarnations: BTreeMap<i32, u64>,
    next_seq: i32,
    next_obj_seq: u32,
    oracle_committed: BTreeMap<i64, (i64, String)>,
}

impl CommitBmcNode {
    fn key(&self) -> CommitBmcState {
        CommitBmcState {
            meta_key: self.meta.canonical_semantic_state(),
            s3_objects: self.s3_objects.clone(),
            pending_commits: self.pending_commits.clone(),
            uncertain_retries: self.uncertain_retries.clone(),
            acked_offsets: self.acked_offsets.clone(),
            broker_incarnations: self.broker_incarnations.clone(),
            next_seq: self.next_seq,
            next_obj_seq: self.next_obj_seq,
            oracle_committed: self.oracle_committed.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct BmcStats {
    states_explored: usize,
    max_depth_reached: usize,
    uncertain_commits_applied: usize,
    post_eviction_retries_hit: usize,
    stale_fences_rejected: usize,
    stale_incarnations_rejected: usize,
    snapshots_verified: usize,
    gc_objects_reclaimed: usize,
    gc_toctou_deferred: usize,
}

fn broker_info(id: i32, incarnation: u64) -> BrokerInfo {
    BrokerInfo {
        broker_id: id,
        incarnation_id: incarnation,
        advertised_host: "127.0.0.1".into(),
        advertised_port: 9090 + id,
        raft_addr: format!("127.0.0.1:{}", 19090 + id),
        alive: true,
    }
}

fn apply_commit_with_defect(
    meta: &mut MetaStateData,
    prop: &PendingProposal,
    defect: InjectedDefect,
    is_uncertain_retry: bool,
) -> MetaResponse {
    let commit = RaftSegmentCommit {
        topic: "t".into(),
        partition: 0,
        expected_epoch: prop.expected_epoch,
        entry: SegmentEntry {
            base_offset: prop.base_offset,
            next_offset: prop.next_offset,
            object_key: prop.object_key.clone(),
            byte_offset: 0,
            byte_len: 16,
            max_timestamp_ms: 0,
        },
        producer_updates: vec![(
            1,
            ProducerSeqState {
                producer_epoch: 0,
                last_sequence: prop.seq,
                last_base_offset: prop.base_offset,
            },
        )],
    };

    match defect {
        InjectedDefect::SkipEpochFence => {
            // Only bypass fencing when the proposal actually carries a stale epoch;
            // keep dedup and contiguity checks intact so we test the real epoch fence.
            let pk = MetaStateData::part_key("t", 0);
            let actual_epoch = meta.partitions.get(&pk).map_or(0, |pm| pm.lease_epoch);
            if prop.expected_epoch != actual_epoch {
                let mut bypassed = commit;
                bypassed.expected_epoch = actual_epoch;
                let pm = meta.partitions.entry(pk).or_default();
                pm.next_offset = pm.next_offset.max(bypassed.entry.next_offset);
                pm.segments.push(bypassed.entry);
                return MetaResponse::CommitResult(Ok(()));
            }
            meta.apply(MetaCommand::CommitStreamset {
                commit_id: Some(prop.commit_id.clone()),
                commits: vec![commit],
            })
        }
        InjectedDefect::SkipPostEvictionDedup => {
            // Only trigger on a genuine post-eviction RetryUncertain of an already-committed
            // segment whose commit_id has been evicted from `recent_commit_ids`.
            let evicted = !meta.recent_commit_ids.iter().any(|x| x == &prop.commit_id);
            let pk = MetaStateData::part_key("t", 0);
            let already_exists = meta.partitions.get(&pk).is_some_and(|pm| {
                pm.segments
                    .iter()
                    .any(|s| s.base_offset == prop.base_offset && s.object_key == prop.object_key)
            });
            if is_uncertain_retry && evicted && already_exists {
                let pm = meta.partitions.get_mut(&pk).unwrap();
                pm.segments.push(commit.entry);
                return MetaResponse::CommitResult(Ok(()));
            }
            meta.apply(MetaCommand::CommitStreamset {
                commit_id: Some(prop.commit_id.clone()),
                commits: vec![commit],
            })
        }
        _ => meta.apply(MetaCommand::CommitStreamset {
            commit_id: Some(prop.commit_id.clone()),
            commits: vec![commit],
        }),
    }
}

fn check_commit_invariants(node: &CommitBmcNode) -> Result<(), String> {
    let pk = MetaStateData::part_key("t", 0);
    let pm = node
        .meta
        .partitions
        .get(&pk)
        .ok_or_else(|| "partition t:0 missing".to_string())?;

    // 1. Strict monotonicity, contiguity, and zero duplicate segments (independent of debug_assert).
    let mut prev_end = 0i64;
    let mut seen_bases = BTreeSet::new();
    for seg in &pm.segments {
        if seg.base_offset >= seg.next_offset {
            return Err(format!(
                "invalid segment range [{}, {})",
                seg.base_offset, seg.next_offset
            ));
        }
        if !seen_bases.insert(seg.base_offset) {
            return Err(format!(
                "duplicate segment at base_offset={}",
                seg.base_offset
            ));
        }
        if seg.base_offset != prev_end {
            return Err(format!(
                "non-contiguous segment: expected base={prev_end}, got {}",
                seg.base_offset
            ));
        }
        if !node.s3_objects.contains(&seg.object_key) {
            return Err(format!(
                "committed segment references missing S3 object {}",
                seg.object_key
            ));
        }
        prev_end = seg.next_offset;
    }
    if pm.next_offset != prev_end {
        return Err(format!(
            "next_offset {} != committed tail {prev_end}",
            pm.next_offset
        ));
    }

    // 2. Durability contract: every segment committed to the Raft state machine
    // (whether Acked or Uncertain/lost-reply) must remain durable with its immutable object_key.
    for (&committed_base, (oracle_end, oracle_key)) in &node.oracle_committed {
        let found = pm.segments.iter().any(|s| {
            s.base_offset == committed_base
                && s.next_offset == *oracle_end
                && &s.object_key == oracle_key
        });
        if !found {
            return Err(format!(
                "DURABILITY VIOLATION: committed offset {committed_base} missing or altered in MetaStateData"
            ));
        }
    }
    for &acked_base in &node.acked_offsets {
        if !node.oracle_committed.contains_key(&acked_base) {
            return Err(format!("acked offset {acked_base} missing from oracle"));
        }
    }
    Ok(())
}

/// Exploration 1: Exhaustive BFS over real `MetaStateData::apply()` covering
/// Uncertain Commit, Lease Epoch Fencing, `recent_commit_ids` Eviction (`cap = 2`),
/// Incarnation ABA, and Snapshot Round-Trip.
fn run_commit_fencing_eviction_bmc(
    defect: InjectedDefect,
    max_states: usize,
) -> Result<BmcStats, (String, Vec<String>)> {
    let mut meta = MetaStateData {
        max_recent_commit_ids: 2, // Tiny cap so eviction-window retries are reachable!
        ..Default::default()
    };
    meta.apply(MetaCommand::RegisterBroker(broker_info(1, 1)));
    meta.apply(MetaCommand::RegisterBroker(broker_info(2, 1)));
    meta.apply(MetaCommand::CreateTopic {
        topic: "t".into(),
        num_partitions: 1,
    });

    let init = CommitBmcNode {
        meta,
        s3_objects: BTreeSet::new(),
        pending_commits: BTreeSet::new(),
        uncertain_retries: BTreeSet::new(),
        acked_offsets: BTreeSet::new(),
        broker_incarnations: BTreeMap::from([(1, 1), (2, 1)]),
        next_seq: 0,
        next_obj_seq: 0,
        oracle_committed: BTreeMap::new(),
    };

    let mut visited: BTreeSet<CommitBmcState> = BTreeSet::new();
    let mut queue: VecDeque<(CommitBmcNode, Vec<String>)> = VecDeque::new();
    visited.insert(init.key());
    queue.push_back((init, Vec::new()));

    let mut stats = BmcStats::default();
    let max_depth = 12usize;
    let max_objs = 3u32;

    while let Some((cur, trace)) = queue.pop_front() {
        stats.states_explored += 1;
        stats.max_depth_reached = stats.max_depth_reached.max(trace.len());
        if let Err(e) = check_commit_invariants(&cur) {
            return Err((e, trace));
        }
        if trace.len() >= max_depth || stats.states_explored >= max_states {
            continue;
        }

        let pk = MetaStateData::part_key("t", 0);
        let pm = cur.meta.partitions[&pk].clone();

        // Action 1: Current leader starts a new S3 PUT + queues a commit proposal (bounded to 3 objs).
        if cur.next_obj_seq < max_objs
            && cur.pending_commits.len() < 2
            && let Some(leader_id) = pm.leader_id
        {
            let mut next = cur.clone();
            let obj_key = format!("streamsets/seg-{}.bst", next.next_obj_seq);
            let prop = PendingProposal {
                broker_id: leader_id,
                expected_epoch: pm.lease_epoch,
                base_offset: pm.next_offset,
                next_offset: pm.next_offset + 1,
                object_key: obj_key.clone(),
                commit_id: format!("cid-{}", next.next_obj_seq),
                seq: next.next_seq,
            };
            next.s3_objects.insert(obj_key);
            next.pending_commits.insert(prop.clone());
            next.next_obj_seq += 1;
            next.next_seq += 1;
            let k = next.key();
            if visited.insert(k) {
                let mut t = trace.clone();
                t.push(format!(
                    "PutAndPropose(B{}, e={}, off={}, {})",
                    leader_id, prop.expected_epoch, prop.base_offset, prop.commit_id
                ));
                queue.push_back((next, t));
            }
        }

        // Action 2: Deliver each pending commit (both normal reply AND lost reply / uncertain commit).
        for prop in &cur.pending_commits {
            let actual_epoch_before = pm.lease_epoch;
            let segs_before = pm.segments.clone();

            // 2a. Normal delivery.
            {
                let mut next = cur.clone();
                next.pending_commits.remove(prop);
                let resp = apply_commit_with_defect(&mut next.meta, prop, defect, false);
                let mut t = trace.clone();
                t.push(format!(
                    "CommitNormal({}, e={}, actual_e={})",
                    prop.commit_id, prop.expected_epoch, actual_epoch_before
                ));
                // Transition property: stale epoch MUST be rejected and MUST NOT mutate segments!
                if prop.expected_epoch != actual_epoch_before {
                    if matches!(resp, MetaResponse::CommitResult(Ok(()))) {
                        return Err((
                            format!(
                                "STALE EPOCH ACCEPTED: prop.e={} != actual.e={actual_epoch_before}",
                                prop.expected_epoch
                            ),
                            t,
                        ));
                    }
                    if next.meta.partitions[&pk].segments != segs_before {
                        return Err(("stale commit mutated segments".into(), t));
                    }
                    stats.stale_fences_rejected += 1;
                } else if matches!(resp, MetaResponse::CommitResult(Ok(()))) {
                    next.acked_offsets.insert(prop.base_offset);
                    next.oracle_committed
                        .entry(prop.base_offset)
                        .or_insert((prop.next_offset, prop.object_key.clone()));
                }
                if let Err(e) = check_commit_invariants(&next) {
                    return Err((e, t));
                }
                if visited.insert(next.key()) {
                    queue.push_back((next, t));
                }
            }

            // 2b. Uncertain commit (applied in Raft, reply dropped -> broker will retry!).
            if prop.expected_epoch == actual_epoch_before && cur.uncertain_retries.len() < 2 {
                let mut next = cur.clone();
                next.pending_commits.remove(prop);
                let resp = apply_commit_with_defect(&mut next.meta, prop, defect, false);
                let mut t = trace.clone();
                t.push(format!(
                    "CommitLostReply({}, e={})",
                    prop.commit_id, prop.expected_epoch
                ));
                if matches!(resp, MetaResponse::CommitResult(Ok(()))) {
                    stats.uncertain_commits_applied += 1;
                    next.oracle_committed
                        .entry(prop.base_offset)
                        .or_insert((prop.next_offset, prop.object_key.clone()));
                    next.uncertain_retries.insert(prop.clone());
                }
                if let Err(e) = check_commit_invariants(&next) {
                    return Err((e, t));
                }
                if visited.insert(next.key()) {
                    queue.push_back((next, t));
                }
            }
        }

        // Action 3: Retry an uncertain commit (may happen BEFORE or AFTER `recent_commit_ids` eviction!).
        for prop in &cur.uncertain_retries {
            let was_evicted = !cur
                .meta
                .recent_commit_ids
                .iter()
                .any(|x| x == &prop.commit_id);
            let mut next = cur.clone();
            next.uncertain_retries.remove(prop);
            let _ = apply_commit_with_defect(&mut next.meta, prop, defect, true);
            let mut t = trace.clone();
            t.push(format!(
                "RetryUncertain({}, evicted={was_evicted})",
                prop.commit_id
            ));
            if was_evicted {
                stats.post_eviction_retries_hit += 1;
            }
            if let Err(e) = check_commit_invariants(&next) {
                return Err((e, t));
            }
            if visited.insert(next.key()) {
                queue.push_back((next, t));
            }
        }

        // Action 4: Drain alive leader (hands off partition & bumps lease_epoch, capped at epoch <= 3).
        if pm.lease_epoch < 3
            && let Some(lid) = pm.leader_id
        {
            let inc = cur.broker_incarnations[&lid];
            let alive_count = cur.meta.brokers.values().filter(|b| b.alive).count();
            if alive_count >= 2 {
                let mut next = cur.clone();
                next.meta.apply(MetaCommand::DrainBroker {
                    broker_id: lid,
                    incarnation_id: inc,
                });
                let mut t = trace.clone();
                t.push(format!("DrainBroker(B{lid}, inc={inc})"));
                if visited.insert(next.key()) {
                    queue.push_back((next, t));
                }
            }
        }

        // Action 5: Re-register dead broker with bumped incarnation_id (tests ABA!).
        for (&bid, binfo) in &cur.meta.brokers {
            if !binfo.alive && cur.broker_incarnations[&bid] < 2 {
                let new_inc = cur.broker_incarnations[&bid] + 1;
                let mut next = cur.clone();
                next.broker_incarnations.insert(bid, new_inc);
                next.meta
                    .apply(MetaCommand::RegisterBroker(broker_info(bid, new_inc)));
                let mut t = trace.clone();
                t.push(format!("ReRegister(B{bid}, inc={new_inc})"));
                if visited.insert(next.key()) {
                    queue.push_back((next, t));
                }
            }
        }

        // Action 6: Stale `MarkBrokerDead` using old incarnation_id = 1 against a restarted broker (inc = 2).
        for (&bid, &inc) in &cur.broker_incarnations {
            if inc > 1 && cur.meta.brokers.get(&bid).is_some_and(|b| b.alive) {
                let mut next = cur.clone();
                let resp = if defect == InjectedDefect::IgnoreIncarnationCheck {
                    next.meta.brokers.get_mut(&bid).unwrap().alive = false;
                    MetaResponse::Bool(true)
                } else {
                    next.meta.apply(MetaCommand::MarkBrokerDead {
                        broker_id: bid,
                        incarnation_id: inc - 1,
                    })
                };
                let mut t = trace.clone();
                t.push(format!("StaleMarkDead(B{bid}, stale_inc={})", inc - 1));
                if !matches!(resp, MetaResponse::Bool(false)) || !next.meta.brokers[&bid].alive {
                    return Err((
                        format!(
                            "ABA VIOLATION: stale MarkBrokerDead(inc={}) killed B{bid}(inc={inc})",
                            inc - 1
                        ),
                        t,
                    ));
                }
                stats.stale_incarnations_rejected += 1;
            }
        }

        // Action 7: Raft Snapshot Round-Trip invariant check on every reachable state.
        let digest_before = cur.meta.state_digest();
        let bytes = serde_json::to_vec(&cur.meta).unwrap();
        let restored: MetaStateData = serde_json::from_slice(&bytes).unwrap();
        if restored.state_digest() != digest_before {
            return Err((
                "SNAPSHOT VIOLATION: MetaStateData digest diverged across JSON snapshot round-trip"
                    .into(),
                trace,
            ));
        }
        stats.snapshots_verified += 1;
    }

    Ok(stats)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct GcBmcState {
    meta_key: CanonicalMetaState,
    s3_objects: BTreeSet<String>,
    inflight_orphan: Option<String>,
    sweeper_snapshot: BTreeSet<String>,
    clock_ms: u64,
}

#[derive(Debug, Clone)]
struct GcBmcNode {
    meta: MetaStateData,
    s3_objects: BTreeSet<String>,
    inflight_orphan: Option<String>,
    sweeper_snapshot: BTreeSet<String>,
    clock_ms: u64,
}

impl GcBmcNode {
    fn key(&self) -> GcBmcState {
        GcBmcState {
            meta_key: self.meta.canonical_semantic_state(),
            s3_objects: self.s3_objects.clone(),
            inflight_orphan: self.inflight_orphan.clone(),
            sweeper_snapshot: self.sweeper_snapshot.clone(),
            clock_ms: self.clock_ms,
        }
    }
}

fn check_gc_invariants(node: &GcBmcNode) -> Result<(), String> {
    // 1. Zero premature GC deletion: every live segment's S3 object MUST exist in s3_objects.
    for (pk, pm) in &node.meta.partitions {
        for seg in &pm.segments {
            if !node.s3_objects.contains(&seg.object_key) {
                return Err(format!(
                    "GC DATA LOSS: live partition {pk} references deleted S3 object {}",
                    seg.object_key
                ));
            }
            if node.meta.pending_gc_objects.contains_key(&seg.object_key) {
                return Err(format!(
                    "GC REFCOUNT VIOLATION: {} is in pending_gc_objects while referenced by {pk}",
                    seg.object_key
                ));
            }
        }
    }
    // 2. Zero orphan deletion: an in-flight Mode A PUT must never be deleted by GC.
    if let Some(ref orphan) = node.inflight_orphan
        && !node.s3_objects.contains(orphan)
    {
        return Err(format!(
            "ORPHAN DATA LOSS: in-flight unpublished object {orphan} was deleted by GC"
        ));
    }
    Ok(())
}

/// Exploration 2: Exhaustive BFS over real `MetaStateData::apply()` covering
/// 2-Partition Shared Streamset Refcounting, Two-Phase GC Grace Window,
/// Sweeper TOCTOU (snapshot at t1 -> delete at t2), Orphan PUT, and Snapshot Round-Trip.
fn run_shared_streamset_gc_bmc(
    defect: InjectedDefect,
    max_states: usize,
) -> Result<BmcStats, (String, Vec<String>)> {
    let mut meta = MetaStateData::default();
    meta.apply(MetaCommand::RegisterBroker(broker_info(1, 1)));
    meta.apply(MetaCommand::CreateTopic {
        topic: "t".into(),
        num_partitions: 2,
    });
    let e0 = meta.partitions[&MetaStateData::part_key("t", 0)].lease_epoch;
    let e1 = meta.partitions[&MetaStateData::part_key("t", 1)].lease_epoch;
    let shared_key = "streamsets/shared-0.bst".to_string();
    meta.apply(MetaCommand::CommitStreamset {
        commit_id: Some("shared-0".into()),
        commits: vec![
            RaftSegmentCommit {
                topic: "t".into(),
                partition: 0,
                expected_epoch: e0,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 10,
                    object_key: shared_key.clone(),
                    byte_offset: 0,
                    byte_len: 10,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            },
            RaftSegmentCommit {
                topic: "t".into(),
                partition: 1,
                expected_epoch: e1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 10,
                    object_key: shared_key.clone(),
                    byte_offset: 10,
                    byte_len: 10,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            },
        ],
    });

    let init = GcBmcNode {
        meta,
        s3_objects: BTreeSet::from([shared_key.clone()]),
        inflight_orphan: None,
        sweeper_snapshot: BTreeSet::new(),
        clock_ms: 0,
    };

    let mut visited: BTreeSet<GcBmcState> = BTreeSet::new();
    let mut queue: VecDeque<(GcBmcNode, Vec<String>)> = VecDeque::new();
    visited.insert(init.key());
    queue.push_back((init, Vec::new()));

    let mut stats = BmcStats::default();
    let max_depth = 12usize;

    while let Some((cur, trace)) = queue.pop_front() {
        stats.states_explored += 1;
        stats.max_depth_reached = stats.max_depth_reached.max(trace.len());
        if let Err(e) = check_gc_invariants(&cur) {
            return Err((e, trace));
        }
        if trace.len() >= max_depth || stats.states_explored >= max_states {
            continue;
        }

        // Action 1: Prune p0 or p1 independently (tests shared-object refcount 2 -> 1 -> 0).
        for p in [0i32, 1i32] {
            let pk = MetaStateData::part_key("t", p);
            if cur
                .meta
                .partitions
                .get(&pk)
                .is_some_and(|pm| !pm.segments.is_empty())
            {
                let mut next = cur.clone();
                if defect == InjectedDefect::PrematureSharedGc {
                    // Simulate broken refcount that tombstones immediately on first prune.
                    next.meta.partitions.get_mut(&pk).unwrap().segments.clear();
                    next.meta
                        .pending_gc_objects
                        .entry(shared_key.clone())
                        .or_insert(10);
                } else {
                    next.meta.apply(MetaCommand::PruneSegments {
                        entries: vec![PruneSegmentEntry {
                            topic: "t".into(),
                            partition: p,
                            up_to_offset: 10,
                        }],
                        delete_after_ms: 10,
                    });
                }
                let mut t = trace.clone();
                t.push(format!("Prune(p{p})"));
                if let Err(e) = check_gc_invariants(&next) {
                    return Err((e, t));
                }
                if visited.insert(next.key()) {
                    queue.push_back((next, t));
                }
            }
        }

        // Action 2: Advance logical clock (0 -> 5 -> 10).
        if cur.clock_ms < 10 {
            let mut next = cur.clone();
            next.clock_ms += 5;
            let mut t = trace.clone();
            t.push(format!("ClockTick({})", next.clock_ms));
            if visited.insert(next.key()) {
                queue.push_back((next, t));
            }
        }

        // Action 3: GC Sweeper Phase A — Snapshot eligible keys (split from physical DELETE for TOCTOU!).
        let eligible: Vec<String> = cur
            .meta
            .pending_gc_objects
            .iter()
            .filter(|(_, deadline)| **deadline <= cur.clock_ms)
            .map(|(k, _)| k.clone())
            .collect();
        if !eligible.is_empty() && cur.sweeper_snapshot.is_empty() {
            let mut next = cur.clone();
            next.sweeper_snapshot.extend(eligible);
            let mut t = trace.clone();
            t.push(format!("SweeperSnapshot(t={})", cur.clock_ms));
            if visited.insert(next.key()) {
                queue.push_back((next, t));
            }
        }

        // Action 4: Tombstone resurrection between SweeperSnapshot and PhysicalDelete (TOCTOU!).
        if cur.sweeper_snapshot.contains(&shared_key)
            && cur.s3_objects.contains(&shared_key)
            && let Some(pm) = cur.meta.partitions.get(&MetaStateData::part_key("t", 0))
            && pm.segments.is_empty()
        {
            let mut next = cur.clone();
            next.meta.apply(MetaCommand::CommitStreamset {
                commit_id: Some("resurrect-shared".into()),
                commits: vec![RaftSegmentCommit {
                    topic: "t".into(),
                    partition: 0,
                    expected_epoch: pm.lease_epoch,
                    entry: SegmentEntry {
                        base_offset: pm.next_offset,
                        next_offset: pm.next_offset + 1,
                        object_key: shared_key.clone(),
                        byte_offset: 0,
                        byte_len: 10,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![],
                }],
            });
            let mut t = trace.clone();
            t.push("ResurrectSharedKeyBeforeDelete".into());
            if let Err(e) = check_gc_invariants(&next) {
                return Err((e, t));
            }
            if visited.insert(next.key()) {
                queue.push_back((next, t));
            }
        }

        // Action 5: GC Sweeper Phase B — Physical S3 DELETE with fail-closed `is_object_referenced` guard.
        for key in &cur.sweeper_snapshot {
            let mut next = cur.clone();
            next.sweeper_snapshot.remove(key);
            let mut t = trace.clone();
            if next.meta.is_object_referenced(key) {
                stats.gc_toctou_deferred += 1;
                t.push(format!("SweeperDeleteDeferred({key})"));
            } else {
                next.s3_objects.remove(key);
                next.meta.apply(MetaCommand::CompleteGcObjects {
                    object_keys: vec![key.clone()],
                });
                stats.gc_objects_reclaimed += 1;
                t.push(format!("SweeperDeleteExecuted({key})"));
            }
            if let Err(e) = check_gc_invariants(&next) {
                return Err((e, t));
            }
            if visited.insert(next.key()) {
                queue.push_back((next, t));
            }
        }

        // Action 6: Start an unpublished Mode A orphan PUT.
        if cur.inflight_orphan.is_none() {
            let mut next = cur.clone();
            let orphan_key = "streamsets/orphan-inflight.bst".to_string();
            next.s3_objects.insert(orphan_key.clone());
            next.inflight_orphan = Some(orphan_key);
            let mut t = trace.clone();
            t.push("StartOrphanPut".into());
            if visited.insert(next.key()) {
                queue.push_back((next, t));
            }
        }

        // Action 7: Snapshot round-trip check (catches dropped `pending_gc_objects`).
        let digest_before = cur.meta.state_digest();
        let bytes = serde_json::to_vec(&cur.meta).unwrap();
        let mut restored: MetaStateData = serde_json::from_slice(&bytes).unwrap();
        if defect == InjectedDefect::DropPendingGcOnSnapshot {
            restored.pending_gc_objects.clear();
        }
        if restored.state_digest() != digest_before {
            return Err((
                "SNAPSHOT VIOLATION: pending_gc_objects or metadata lost across snapshot round-trip"
                    .into(),
                trace,
            ));
        }
        stats.snapshots_verified += 1;
    }

    Ok(stats)
}

#[test]
fn bmc_layer1_uncertain_commit_fencing_and_eviction() {
    let stats = run_commit_fencing_eviction_bmc(InjectedDefect::None, 25_000)
        .expect("Layer 1 Commit/Fencing/Eviction BMC must find zero violations");
    assert!(
        stats.states_explored > 50,
        "BMC must explore non-trivial state space"
    );
    assert!(
        stats.uncertain_commits_applied > 0,
        "sometimes!() violated: UncertainCommit never reached"
    );
    assert!(
        stats.post_eviction_retries_hit > 0,
        "sometimes!() violated: RetryAfterDedupEviction never reached"
    );
    assert!(
        stats.stale_fences_rejected > 0,
        "sometimes!() violated: StaleLeaseCommitRejected never reached"
    );
    assert!(
        stats.stale_incarnations_rejected > 0,
        "sometimes!() violated: OldIncarnationRejected never reached"
    );
    assert!(stats.snapshots_verified > 0);
}

#[test]
fn bmc_layer1_shared_streamset_gc_toctou_and_orphan() {
    let stats = run_shared_streamset_gc_bmc(InjectedDefect::None, 10_000)
        .expect("Layer 1 Shared-Streamset GC/TOCTOU BMC must find zero violations");
    assert!(stats.states_explored > 20);
    assert!(
        stats.gc_objects_reclaimed > 0,
        "sometimes!() violated: GC never reclaimed shared streamset after both partitions pruned"
    );
    assert!(
        stats.gc_toctou_deferred > 0,
        "sometimes!() violated: GC TOCTOU fail-closed deferral never exercised"
    );
}

/// 5-Bug Mutation Self-Test (tri-family acceptance criterion):
/// Deliberately injects 5 representative protocol defects and proves that our Layer 1
/// BMC + Spec Oracle catches 5/5 with a concrete counterexample trace.
#[test]
fn bmc_mutation_test_catches_all_five_injected_defects() {
    let commit_defects = [
        (
            InjectedDefect::SkipEpochFence,
            "STALE EPOCH ACCEPTED",
            "DrainBroker",
        ),
        (
            InjectedDefect::SkipPostEvictionDedup,
            "duplicate segment",
            "RetryUncertain",
        ),
        (
            InjectedDefect::IgnoreIncarnationCheck,
            "ABA VIOLATION",
            "ReRegister",
        ),
    ];
    for (defect, expected_substr, expected_trace_step) in commit_defects {
        let (err_msg, trace) = run_commit_fencing_eviction_bmc(defect, 25_000).expect_err(
            &format!("MUTATION TEST FAILED: Layer 1 Commit BMC failed to catch {defect:?}"),
        );
        assert!(
            err_msg.contains(expected_substr),
            "defect {defect:?}: expected error containing {expected_substr:?}, got: {err_msg} (trace={trace:?})"
        );
        assert!(
            trace.iter().any(|s| s.contains(expected_trace_step)),
            "defect {defect:?}: counterexample trace missing {expected_trace_step:?}: {trace:?}"
        );
    }

    let gc_defects = [
        (InjectedDefect::PrematureSharedGc, "GC REFCOUNT VIOLATION"),
        (
            InjectedDefect::DropPendingGcOnSnapshot,
            "SNAPSHOT VIOLATION",
        ),
    ];
    for (defect, expected_substr) in gc_defects {
        let (err_msg, trace) = run_shared_streamset_gc_bmc(defect, 10_000).expect_err(&format!(
            "MUTATION TEST FAILED: Layer 1 GC BMC failed to catch {defect:?}"
        ));
        assert!(
            err_msg.contains(expected_substr),
            "defect {defect:?}: expected error containing {expected_substr:?}, got: {err_msg} (trace={trace:?})"
        );
    }
}

/// Replica Determinism & `RedbRaftStateMachine` Persistence Round-Trip Test:
/// Proves two independent `MetaStateData` replicas applying the same command log
/// (including orphaned-partition assignment on `RegisterBroker`, `ExpandTopicPartitions`,
/// `PruneSegments`, `DrainBroker`, `RebalancePartitions`) produce identical `state_digest()`,
/// and that persisting & reopening `RedbRaftStateMachine` preserves `state_digest()` bit-for-bit.
#[tokio::test]
async fn meta_state_replica_determinism_and_redb_restart_equivalence() {
    use crate::raft_persistent::RedbRaftStateMachine;
    use openraft::RaftSnapshotBuilder;
    use openraft::storage::RaftStateMachine;
    use openraft::{Entry, EntryPayload, LeaderId, LogId};

    let cmds = vec![
        MetaCommand::CreateTopic {
            topic: "alpha".into(),
            num_partitions: 3,
        },
        MetaCommand::CreateTopic {
            topic: "beta".into(),
            num_partitions: 2,
        },
        // Registering 2 brokers after topics exist assigns all 5 orphaned partitions.
        // Previously non-deterministic due to HashMap iteration order!
        MetaCommand::RegisterBroker(broker_info(1, 1)),
        MetaCommand::RegisterBroker(broker_info(2, 1)),
        MetaCommand::ExpandTopicPartitions {
            topic: "beta".into(),
            new_count: 4,
        },
        MetaCommand::RebalancePartitions,
        MetaCommand::CommitStreamset {
            commit_id: Some("det-1".into()),
            commits: vec![RaftSegmentCommit {
                topic: "alpha".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 5,
                    object_key: "streamsets/det-1.bst".into(),
                    byte_offset: 0,
                    byte_len: 50,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![(
                    42,
                    ProducerSeqState {
                        producer_epoch: 1,
                        last_sequence: 4,
                        last_base_offset: 0,
                    },
                )],
            }],
        },
        MetaCommand::PruneSegments {
            entries: vec![PruneSegmentEntry {
                topic: "alpha".into(),
                partition: 0,
                up_to_offset: 5,
            }],
            delete_after_ms: 99_999,
        },
        MetaCommand::DrainBroker {
            broker_id: 1,
            incarnation_id: 1,
        },
    ];

    let mut r1 = MetaStateData::default();
    let mut r2 = MetaStateData::default();
    for cmd in &cmds {
        r1.apply(cmd.clone());
        r2.apply(cmd.clone());
        assert_eq!(
            r1.state_digest(),
            r2.state_digest(),
            "two replicas diverged after applying {cmd:?}"
        );
    }

    // Also verify `RedbRaftStateMachine` persist -> close -> reopen preserves exact `state_digest()`.
    let db_path = std::env::temp_dir().join(format!(
        "borges-bmc-sm-determinism-{}-{}.redb",
        std::process::id(),
        r1.state_digest()
    ));
    let _ = std::fs::remove_file(&db_path);
    {
        let mut sm = RedbRaftStateMachine::open(&db_path).unwrap();
        let entries: Vec<Entry<crate::raft_meta::TypeConfig>> = cmds
            .iter()
            .enumerate()
            .map(|(i, cmd)| Entry {
                log_id: LogId::new(LeaderId::new(1, 1), (i + 1) as u64),
                payload: EntryPayload::Normal(cmd.clone()),
            })
            .collect();
        sm.apply(entries).await.unwrap();
        assert_eq!(sm.snapshot_data().state_digest(), r1.state_digest());
        sm.build_snapshot().await.unwrap();
    }
    let reopened = RedbRaftStateMachine::open(&db_path).unwrap();
    let _ = std::fs::remove_dir_all(&db_path);
    assert_eq!(
        reopened.snapshot_data().state_digest(),
        r1.state_digest(),
        "RedbRaftStateMachine lost semantic state across restart (e.g. next_topic_id / topic_ids / pending_gc)"
    );
}

/// Wave C.1 — Rolling-Upgrade N-1 / N+1 Golden Snapshot Compatibility Test:
///   1. Deserializes a frozen legacy `v0` JSON snapshot (omitting `schema_version`,
///      `topic_configs`, `log_start_offset`, `segment_max_timestamps`) AND tolerates
///      extra unknown future `vN+1` fields without panicking.
///   2. Verifies semantic fields survive untouched and `apply()` continues working cleanly.
#[test]
fn meta_state_golden_v0_snapshot_backward_compatibility_and_unknown_field_tolerance() {
    let golden_v0_with_future_fields = r#"{
        "last_applied": null,
        "last_membership": { "log_id": null, "membership": { "configs": [], "nodes": {} } },
        "next_streamset_id": 42,
        "next_topic_id": 3,
        "brokers": {
            "1": {
                "broker_id": 1,
                "incarnation_id": 99,
                "advertised_host": "10.0.0.1",
                "advertised_port": 9092,
                "raft_addr": "10.0.0.1:19101",
                "alive": true
            }
        },
        "topics": { "orders": 1 },
        "topic_ids": { "orders": 1 },
        "partitions": {
            "orders:0": {
                "topic_id": 1,
                "lease_epoch": 5,
                "next_offset": 100,
                "leader_id": 1,
                "segments": [
                    {
                        "base_offset": 0,
                        "next_offset": 100,
                        "object_key": "streamsets/aa/seg-legacy.bst",
                        "byte_offset": 0,
                        "byte_len": 1024
                    }
                ],
                "producer_states": {
                    "777": { "producer_epoch": 1, "last_sequence": 9, "last_base_offset": 90 }
                }
            }
        },
        "consumer_offsets": { "grp1:orders:0": 50 },
        "recent_commit_ids": ["legacy-cid-1"],
        "pending_gc_objects": { "streamsets/bb/old.bst": 123456 },
        "future_v2_experimental_field": { "enabled": true, "version": 2 }
    }"#;

    let mut state: MetaStateData = serde_json::from_str(golden_v0_with_future_fields)
        .expect("v0 golden snapshot with future unknown fields MUST deserialize cleanly");
    assert_eq!(state.schema_version, 0);
    assert_eq!(state.next_streamset_id, 42);
    assert_eq!(state.topics.get("orders"), Some(&1));
    assert_eq!(state.partitions["orders:0"].lease_epoch, 5);
    assert_eq!(state.partitions["orders:0"].log_start_offset, 0);
    assert!(state.topic_configs.is_empty());
    assert_eq!(
        state.pending_gc_objects.get("streamsets/bb/old.bst"),
        Some(&123456)
    );

    // State machine MUST continue applying new commands cleanly after upgrading from v0.
    let resp = state.apply(MetaCommand::AlterTopicConfig {
        topic: "orders".into(),
        config: crate::meta::TopicConfig::default(),
    });
    assert!(matches!(resp, MetaResponse::Bool(true)));
}

/// Wave C.2 — Controller S3 Backup & Full-Wipe Disaster Recovery Test:
/// Populates a `RedbRaftStateMachine`, backs up to S3, wipes the entire local `redb` file,
/// restores into a brand-new `RedbRaftStateMachine`, and verifies bit-identical `state_digest()`.
#[tokio::test]
async fn controller_s3_backup_and_full_wipe_restore_preserves_state_digest() {
    use crate::raft_persistent::RedbRaftStateMachine;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use openraft::storage::RaftStateMachine;
    use openraft::{Entry, EntryPayload, LeaderId, LogId};
    use std::sync::Arc;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = std::env::temp_dir().join(format!("borges-dr-backup-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let orig_db = dir.join("controller-orig.redb");
    let backup_key = "backups/meta-snap-001.json";

    let expected_digest = {
        let mut sm = RedbRaftStateMachine::open(&orig_db).unwrap();
        let cmds = vec![
            MetaCommand::RegisterBroker(broker_info(1, 1)),
            MetaCommand::CreateTopic {
                topic: "payments".into(),
                num_partitions: 2,
            },
            MetaCommand::AlterTopicConfig {
                topic: "payments".into(),
                config: crate::meta::TopicConfig {
                    retention_ms: 86_400_000,
                    retention_bytes: 10_000_000,
                    max_message_bytes: 1_048_576,
                    cleanup_policy: "delete".into(),
                },
            },
            MetaCommand::CommitStreamset {
                commit_id: Some("dr-1".into()),
                commits: vec![RaftSegmentCommit {
                    topic: "payments".into(),
                    partition: 0,
                    expected_epoch: 1,
                    entry: SegmentEntry {
                        base_offset: 0,
                        next_offset: 10,
                        object_key: "streamsets/aa/seg-dr.bst".into(),
                        byte_offset: 0,
                        byte_len: 512,
                        max_timestamp_ms: 0,
                    },
                    producer_updates: vec![(
                        55,
                        ProducerSeqState {
                            producer_epoch: 0,
                            last_sequence: 9,
                            last_base_offset: 0,
                        },
                    )],
                }],
            },
        ];
        let entries: Vec<Entry<crate::raft_meta::TypeConfig>> = cmds
            .into_iter()
            .enumerate()
            .map(|(i, c)| Entry {
                log_id: LogId::new(LeaderId::new(1, 1), (i + 1) as u64),
                payload: EntryPayload::Normal(c),
            })
            .collect();
        sm.apply(entries).await.unwrap();
        let bytes_written = sm.backup_to_object_store(&store, backup_key).await.unwrap();
        assert!(bytes_written > 100);
        sm.snapshot_data().state_digest()
    };

    // Simulate total loss of all controller local disks!
    let _ = std::fs::remove_dir_all(&orig_db);
    let _ = std::fs::remove_file(&orig_db);

    // Restore from S3 into a brand-new `redb` database and verify bit-identical state + reopen!
    let restored_db = dir.join("controller-restored.redb");
    let restored =
        RedbRaftStateMachine::restore_from_object_store(&store, backup_key, &restored_db)
            .await
            .unwrap();
    assert_eq!(restored.snapshot_data().state_digest(), expected_digest);
    drop(restored);

    let reopened = RedbRaftStateMachine::open(&restored_db).unwrap();
    assert_eq!(reopened.snapshot_data().state_digest(), expected_digest);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn raft_meta_deep_review_invariants_and_fencing() {
    let mut s = MetaStateData::default();
    s.apply(MetaCommand::RegisterBroker(BrokerInfo {
        broker_id: 1,
        advertised_host: "127.0.0.1".into(),
        advertised_port: 9092,
        raft_addr: String::new(),
        incarnation_id: 10,
        alive: true,
    }));

    // 1. CreateTopic with num_partitions <= 0 MUST be rejected.
    assert!(matches!(
        s.apply(MetaCommand::CreateTopic {
            topic: "bad".into(),
            num_partitions: 0,
        }),
        MetaResponse::Bool(false)
    ));
    assert!(!s.topics.contains_key("bad"));

    assert!(matches!(
        s.apply(MetaCommand::CreateTopic {
            topic: "t1".into(),
            num_partitions: 1,
        }),
        MetaResponse::Bool(true)
    ));

    // 2. Intra-batch overlapping commits on the same partition MUST be rejected atomically.
    let resp = s.apply(MetaCommand::CommitStreamset {
        commit_id: Some("intra-overlap".into()),
        commits: vec![
            RaftSegmentCommit {
                topic: "t1".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 10,
                    object_key: "streamsets/00/seg-1.bst".into(),
                    byte_offset: 0,
                    byte_len: 100,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            },
            RaftSegmentCommit {
                topic: "t1".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 5,
                    next_offset: 15,
                    object_key: "streamsets/00/seg-2.bst".into(),
                    byte_offset: 0,
                    byte_len: 100,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            },
        ],
    });
    assert!(
        matches!(resp, MetaResponse::CommitResult(Err(ref e)) if e.starts_with("intra_batch_overlap:")),
        "expected intra_batch_overlap error, got {resp:?}"
    );
    assert!(
        s.partitions[&MetaStateData::part_key("t1", 0)]
            .segments
            .is_empty()
    );

    // 3. Valid commit with producer_epoch=2 followed by stale producer_epoch=1 MUST NOT regress.
    assert!(matches!(
        s.apply(MetaCommand::CommitStreamset {
            commit_id: Some("c1".into()),
            commits: vec![RaftSegmentCommit {
                topic: "t1".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 5,
                    object_key: "streamsets/01/seg-1.bst".into(),
                    byte_offset: 0,
                    byte_len: 50,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![(
                    7,
                    crate::meta::ProducerSeqState {
                        producer_epoch: 2,
                        last_sequence: 4,
                        last_base_offset: 0,
                    }
                )],
            }],
        }),
        MetaResponse::CommitResult(Ok(()))
    ));
    assert!(matches!(
        s.apply(MetaCommand::CommitStreamset {
            commit_id: Some("c2".into()),
            commits: vec![RaftSegmentCommit {
                topic: "t1".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 5,
                    next_offset: 10,
                    object_key: "streamsets/02/seg-2.bst".into(),
                    byte_offset: 0,
                    byte_len: 50,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![(
                    7,
                    crate::meta::ProducerSeqState {
                        producer_epoch: 1,
                        last_sequence: 99,
                        last_base_offset: 5,
                    }
                )],
            }],
        }),
        MetaResponse::CommitResult(Ok(()))
    ));
    assert_eq!(
        s.partitions[&MetaStateData::part_key("t1", 0)].producer_states[&7].producer_epoch,
        2,
        "producer_epoch must never regress from 2 to 1"
    );

    // 4. Broker reincarnation (higher incarnation_id) MUST bump lease_epoch on led partitions;
    // stale registration replay (lower incarnation_id) MUST be ignored.
    s.apply(MetaCommand::RegisterBroker(BrokerInfo {
        broker_id: 1,
        advertised_host: "127.0.0.1".into(),
        advertised_port: 9092,
        raft_addr: String::new(),
        incarnation_id: 20,
        alive: true,
    }));
    assert_eq!(
        s.partitions[&MetaStateData::part_key("t1", 0)].lease_epoch,
        2,
        "broker reincarnation must bump lease_epoch to fence zombie incarnation"
    );
    s.apply(MetaCommand::RegisterBroker(BrokerInfo {
        broker_id: 1,
        advertised_host: "127.0.0.1".into(),
        advertised_port: 9092,
        raft_addr: String::new(),
        incarnation_id: 5,
        alive: true,
    }));
    assert_eq!(s.brokers[&1].incarnation_id, 20);

    // 5. Pruned/expired segment retry after commit_id eviction MUST NOT resurrect below log_start_offset.
    s.partitions
        .get_mut(&MetaStateData::part_key("t1", 0))
        .unwrap()
        .log_start_offset = 5;
    s.apply(MetaCommand::PruneSegments {
        entries: vec![crate::meta::PruneSegmentEntry {
            topic: "t1".into(),
            partition: 0,
            up_to_offset: 5,
        }],
        delete_after_ms: 1000,
    });
    assert!(matches!(
        s.apply(MetaCommand::CommitStreamset {
            commit_id: Some("evicted-retry".into()),
            commits: vec![RaftSegmentCommit {
                topic: "t1".into(),
                partition: 0,
                expected_epoch: 2,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 5,
                    object_key: "streamsets/01/seg-1.bst".into(),
                    byte_offset: 0,
                    byte_len: 50,
                    max_timestamp_ms: 0,
                },
                producer_updates: vec![],
            }],
        }),
        MetaResponse::CommitResult(Ok(()))
    ));
    assert_eq!(
        s.partitions[&MetaStateData::part_key("t1", 0)]
            .segments
            .len(),
        1,
        "expired segment [0..5) must NOT be resurrected below log_start_offset=5"
    );

    // 6. DeleteTopic MUST purge consumer_offsets for the deleted topic (leaving other topics intact).
    s.apply(MetaCommand::CommitConsumerOffset {
        group_id: "g1".into(),
        topic: "t1".into(),
        partition: 0,
        offset: 7,
    });
    s.apply(MetaCommand::CommitConsumerOffset {
        group_id: "g1".into(),
        topic: "other".into(),
        partition: 0,
        offset: 3,
    });
    assert!(matches!(
        s.apply(MetaCommand::DeleteTopic {
            topic: "t1".into(),
            delete_after_ms: 2000,
        }),
        MetaResponse::Bool(true)
    ));
    assert!(
        !s.consumer_offsets
            .contains_key(&MetaStateData::offset_key("g1", "t1", 0))
    );
    assert_eq!(
        s.consumer_offsets
            .get(&MetaStateData::offset_key("g1", "other", 0)),
        Some(&3)
    );
}

#[test]
fn p0_3_commit_streamset_populates_max_timestamp_and_retention_expires() {
    let mut s = MetaStateData::default();
    s.apply(MetaCommand::RegisterBroker(BrokerInfo {
        broker_id: 1,
        advertised_host: "127.0.0.1".into(),
        advertised_port: 9092,
        raft_addr: String::new(),
        incarnation_id: 1,
        alive: true,
    }));
    s.apply(MetaCommand::CreateTopic {
        topic: "ret-ts".into(),
        num_partitions: 1,
    });
    s.apply(MetaCommand::AlterTopicConfig {
        topic: "ret-ts".into(),
        config: crate::meta::TopicConfig {
            retention_ms: 10_000,
            retention_bytes: -1,
            max_message_bytes: 1_048_576,
            cleanup_policy: "delete".into(),
        },
    });
    assert!(matches!(
        s.apply(MetaCommand::CommitStreamset {
            commit_id: Some("ts-1".into()),
            commits: vec![RaftSegmentCommit {
                topic: "ret-ts".into(),
                partition: 0,
                expected_epoch: 1,
                entry: SegmentEntry {
                    base_offset: 0,
                    next_offset: 5,
                    object_key: "streamsets/01/seg-old.bst".into(),
                    byte_offset: 0,
                    byte_len: 100,
                    max_timestamp_ms: 100_000,
                },
                producer_updates: vec![],
            }],
        }),
        MetaResponse::CommitResult(Ok(()))
    ));
    let pk = MetaStateData::part_key("ret-ts", 0);
    assert_eq!(
        s.partitions[&pk].segment_max_timestamps.get(&0),
        Some(&100_000)
    );

    // At now=105_000 (cutoff=95_000 < 100_000): segment must NOT expire yet.
    assert!(matches!(
        s.apply(MetaCommand::EnforceRetention {
            now_ms: 105_000,
            delete_after_ms: 200_000,
        }),
        MetaResponse::StreamsetId(0)
    ));
    assert_eq!(s.partitions[&pk].segments.len(), 1);

    // At now=115_000 (cutoff=105_000 >= 100_000): segment MUST expire and schedule GC!
    assert!(matches!(
        s.apply(MetaCommand::EnforceRetention {
            now_ms: 115_000,
            delete_after_ms: 200_000,
        }),
        MetaResponse::StreamsetId(1)
    ));
    assert!(s.partitions[&pk].segments.is_empty());
    assert_eq!(s.partitions[&pk].log_start_offset, 5);
    assert!(
        s.pending_gc_objects
            .contains_key("streamsets/01/seg-old.bst")
    );
}
