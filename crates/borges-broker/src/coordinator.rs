//! Classic Kafka Consumer Group Coordinator (JoinGroup / SyncGroup / Heartbeat / LeaveGroup).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use borges_storage::BrokerInfo;
use bytes::Bytes;
use tokio::sync::watch;

/// Fixed-seed 64-bit FNV-1a hash (deterministic across processes, OSes, and Rust versions).
#[inline]
fn fnv1a_64_pair(broker_id: i32, group_id: &str) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut h = OFFSET_BASIS;
    for b in broker_id.to_le_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(PRIME);
    }
    h ^= 0xff;
    h = h.wrapping_mul(PRIME);
    for b in group_id.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(PRIME);
    }
    // Final avalanche mix (SplitMix64) for uniform Rendezvous weight distribution.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^ (h >> 31)
}

/// Deterministic Rendezvous (Highest Random Weight) coordinator selection over alive
/// brokers. Unlike `hash % N` (which remaps ~75% of groups on 3->4 scale-out), HRW
/// remaps only `~1/(N+1)` groups and uses immutable `broker_id`s with deterministic
/// tie-breaking so every broker agrees without extra Raft traffic.
pub fn select_group_coordinator<'a>(
    group_id: &str,
    alive: &'a [BrokerInfo],
) -> Option<&'a BrokerInfo> {
    alive
        .iter()
        .max_by_key(|b| (fnv1a_64_pair(b.broker_id, group_id), b.broker_id))
}

#[derive(Debug, Clone)]
pub struct MemberState {
    pub member_id: String,
    pub protocol_metadata: Bytes,
    pub assignment: Bytes,
}

#[derive(Debug)]
struct GroupState {
    generation_id: i32,
    assigned_gen: i32,
    assign_tx: watch::Sender<i32>,
    protocol_name: String,
    leader_id: Option<String>,
    members: HashMap<String, MemberState>,
}

impl Default for GroupState {
    fn default() -> Self {
        let (assign_tx, _) = watch::channel(0);
        Self {
            generation_id: 0,
            assigned_gen: 0,
            assign_tx,
            protocol_name: String::new(),
            leader_id: None,
            members: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct JoinResult {
    pub generation_id: i32,
    pub protocol_name: String,
    pub leader_id: String,
    pub member_id: String,
    pub members: Vec<(String, Bytes)>,
}

fn next_unique_member_id(seq: u64) -> String {
    static BOOT_NONCE: OnceLock<u64> = OnceLock::new();
    let nonce = *BOOT_NONCE.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u64, |d| d.as_nanos() as u64);
        let pid = std::process::id() as u64;
        nanos.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ pid.rotate_left(32)
    });
    format!("borges-m-{nonce:016x}-{seq}")
}

fn verify_member<'a>(
    groups: &'a HashMap<String, GroupState>,
    group_id: &str,
    generation_id: i32,
    member_id: &str,
) -> Result<&'a GroupState, i16> {
    let Some(group) = groups.get(group_id) else {
        return Err(25); // UNKNOWN_MEMBER_ID
    };
    if !group.members.contains_key(member_id) {
        return Err(25); // UNKNOWN_MEMBER_ID
    }
    if group.generation_id != generation_id {
        return Err(22); // ILLEGAL_GENERATION
    }
    Ok(group)
}

/// Thread-safe Consumer Group Coordinator shared across connections on a broker.
#[derive(Clone, Default)]
pub struct GroupCoordinator {
    groups: Arc<RwLock<HashMap<String, GroupState>>>,
    next_member_seq: Arc<AtomicU64>,
}

impl GroupCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn join_group(
        &self,
        group_id: &str,
        requested_member_id: &str,
        protocol_name: String,
        protocol_metadata: Bytes,
    ) -> JoinResult {
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        let group = groups.entry(group_id.to_string()).or_default();

        let member_id = if requested_member_id.is_empty() {
            let seq = self.next_member_seq.fetch_add(1, Ordering::Relaxed) + 1;
            next_unique_member_id(seq)
        } else {
            requested_member_id.to_string()
        };

        group.generation_id = group.generation_id.checked_add(1).unwrap_or(1);
        if !protocol_name.is_empty() {
            group.protocol_name = protocol_name;
        }
        // Clear stale assignments across all members for the new generation.
        for m in group.members.values_mut() {
            m.assignment = Bytes::new();
        }
        group.members.insert(
            member_id.clone(),
            MemberState {
                member_id: member_id.clone(),
                protocol_metadata,
                assignment: Bytes::new(),
            },
        );
        if group.leader_id.is_none()
            || !group
                .members
                .contains_key(group.leader_id.as_deref().unwrap_or(""))
        {
            group.leader_id = Some(member_id.clone());
        }

        let leader_id = group.leader_id.clone().unwrap();
        let members = if leader_id == member_id {
            group
                .members
                .values()
                .map(|m| (m.member_id.clone(), m.protocol_metadata.clone()))
                .collect()
        } else {
            Vec::new()
        };

        JoinResult {
            generation_id: group.generation_id,
            protocol_name: group.protocol_name.clone(),
            leader_id,
            member_id,
            members,
        }
    }

    pub async fn sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        assignments: Vec<(String, Bytes)>,
    ) -> Result<Bytes, i16> {
        let wait_rx = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            verify_member(&groups, group_id, generation_id, member_id)?;
            let group = groups.get_mut(group_id).unwrap();
            let is_leader = group.leader_id.as_deref() == Some(member_id);
            if is_leader {
                // Only the elected group leader may publish assignments for this generation.
                for m in group.members.values_mut() {
                    m.assignment = Bytes::new();
                }
                for (target_member, bytes) in assignments {
                    if let Some(m) = group.members.get_mut(&target_member) {
                        m.assignment = bytes;
                    }
                }
                group.assigned_gen = generation_id;
                let _ = group.assign_tx.send(generation_id);
                return Ok(group
                    .members
                    .get(member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default());
            }
            if group.assigned_gen == generation_id {
                return Ok(group
                    .members
                    .get(member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default());
            }
            group.assign_tx.subscribe()
        };

        // Follower arrived before leader published assignments: wait outside the lock.
        let mut rx = wait_rx;
        let ready = matches!(
            tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|&g| g >= generation_id))
                .await,
            Ok(Ok(_))
        );
        if !ready {
            return Err(27); // REBALANCE_IN_PROGRESS
        }

        let groups = self.groups.read().unwrap_or_else(|e| e.into_inner());
        let group = verify_member(&groups, group_id, generation_id, member_id)?;
        Ok(group.members[member_id].assignment.clone())
    }

    /// Validates `OffsetCommit` generation and membership fencing.
    /// Standalone/Admin commits (`generation_id == -1 && member_id.is_empty()`) are permitted
    /// when no active managed members hold the group; any managed commit MUST match the current
    /// generation and an active member (otherwise `22 ILLEGAL_GENERATION` or `25 UNKNOWN_MEMBER_ID`).
    pub async fn validate_offset_commit(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
    ) -> Result<(), i16> {
        let groups = self.groups.read().unwrap_or_else(|e| e.into_inner());
        if generation_id == -1 && member_id.is_empty() {
            // Standalone assign() consumer or AdminClient offset alter (allowed on unknown/empty groups).
            return match groups.get(group_id) {
                Some(g) if !g.members.is_empty() => Err(22), // ILLEGAL_GENERATION
                _ => Ok(()),
            };
        }
        verify_member(&groups, group_id, generation_id, member_id)?;
        Ok(())
    }

    pub async fn heartbeat(&self, group_id: &str, generation_id: i32, member_id: &str) -> i16 {
        let groups = self.groups.read().unwrap_or_else(|e| e.into_inner());
        match verify_member(&groups, group_id, generation_id, member_id) {
            Ok(_) => 0,
            Err(code) => code,
        }
    }

    /// Removes the specified members from `group_id`, returning per-member error codes
    /// (`0` if removed, `25 UNKNOWN_MEMBER_ID` if absent). Bumps `generation_id` when at
    /// least one member was removed and remaining members must rebalance.
    pub async fn leave_group(&self, group_id: &str, member_ids: &[String]) -> Vec<(String, i16)> {
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        let Some(group) = groups.get_mut(group_id) else {
            return member_ids.iter().map(|id| (id.clone(), 25)).collect();
        };
        let mut any_removed = false;
        let mut results = Vec::with_capacity(member_ids.len());
        for id in member_ids {
            if group.members.remove(id).is_some() {
                any_removed = true;
                if group.leader_id.as_deref() == Some(id.as_str()) {
                    group.leader_id = group.members.keys().min().cloned();
                }
                results.push((id.clone(), 0));
            } else {
                results.push((id.clone(), 25)); // UNKNOWN_MEMBER_ID
            }
        }
        if any_removed && !group.members.is_empty() {
            group.generation_id = group.generation_id.checked_add(1).unwrap_or(1);
        }
        results
    }

    /// Evicts any cached in-memory group state when this broker is no longer the
    /// Rendezvous coordinator for `group_id`.
    pub async fn evict_group(&self, group_id: &str) {
        if !self
            .groups
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(group_id)
        {
            return;
        }
        self.groups
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(group_id);
    }

    /// Lists all active consumer groups currently coordinated by this broker.
    pub async fn list_groups(&self) -> Vec<(String, String)> {
        let groups = self.groups.read().unwrap_or_else(|e| e.into_inner());
        groups
            .iter()
            .map(|(gid, g)| {
                let state = if g.members.is_empty() {
                    "Empty"
                } else {
                    "Stable"
                };
                (gid.clone(), state.to_string())
            })
            .collect()
    }

    /// Returns a snapshot of a consumer group's state and members for `DescribeGroups`.
    pub async fn describe_group(
        &self,
        group_id: &str,
    ) -> Option<(String, String, Vec<MemberState>)> {
        let groups = self.groups.read().unwrap_or_else(|e| e.into_inner());
        let g = groups.get(group_id)?;
        let state = if g.members.is_empty() {
            "Empty"
        } else {
            "Stable"
        };
        Some((
            state.to_string(),
            g.protocol_name.clone(),
            g.members.values().cloned().collect(),
        ))
    }

    /// Deletes an empty consumer group (`DeleteGroups`).
    /// Returns Kafka error code: `0` (NONE), `68` (NON_EMPTY_GROUP), or `69` (GROUP_ID_NOT_FOUND).
    pub async fn delete_group(&self, group_id: &str) -> i16 {
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        match groups.get(group_id) {
            None => 69,                             // GROUP_ID_NOT_FOUND
            Some(g) if !g.members.is_empty() => 68, // NON_EMPTY_GROUP
            Some(_) => {
                groups.remove(group_id);
                0
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broker(id: i32) -> BrokerInfo {
        BrokerInfo {
            broker_id: id,
            incarnation_id: 1,
            advertised_host: "127.0.0.1".into(),
            advertised_port: 19090 + id,
            raft_addr: String::new(),
            alive: true,
        }
    }

    #[test]
    fn rendezvous_coordinator_is_deterministic_and_minimal_disruption() {
        assert!(select_group_coordinator("g1", &[]).is_none());

        let b3 = vec![broker(1), broker(2), broker(3)];
        let b4 = vec![broker(1), broker(2), broker(3), broker(4)];

        // Order-independent across different broker slice orderings.
        let b3_rev = vec![broker(3), broker(1), broker(2)];
        for i in 0..100 {
            let gid = format!("consumer-group-{i}");
            assert_eq!(
                select_group_coordinator(&gid, &b3).unwrap().broker_id,
                select_group_coordinator(&gid, &b3_rev).unwrap().broker_id
            );
        }

        // Scaling 3 -> 4 should only move groups TO Broker #4 (~25%), NEVER between 1, 2, 3.
        let mut moved = 0usize;
        for i in 0..400 {
            let gid = format!("svc-group-{i}");
            let before = select_group_coordinator(&gid, &b3).unwrap().broker_id;
            let after = select_group_coordinator(&gid, &b4).unwrap().broker_id;
            if before != after {
                assert_eq!(
                    after, 4,
                    "HRW must only move groups to newly added broker 4"
                );
                moved += 1;
            }
        }
        assert!(
            (60..=150).contains(&moved),
            "expected ~25% (100/400) groups moved on 3->4, got {moved}"
        );
    }

    #[tokio::test]
    async fn coordinator_fencing_heartbeat_leave_evict_mutant_killers() {
        let coord = GroupCoordinator::new();

        // 1. Standalone offset commit (gen=-1, member="") allowed on unknown/empty group.
        assert_eq!(coord.validate_offset_commit("g1", -1, "").await, Ok(()));
        // Managed commit (gen=0, member="") rejected on unknown group.
        assert_eq!(coord.validate_offset_commit("g1", 0, "").await, Err(25));
        // Heartbeat on unknown group -> 25 (UNKNOWN_MEMBER_ID).
        assert_eq!(coord.heartbeat("g1", 1, "m1").await, 25);

        // 2. First member joins -> becomes leader, receives non-empty members list, gen=1.
        let j1 = coord
            .join_group("g1", "", "range".into(), Bytes::from_static(b"meta1"))
            .await;
        assert_eq!(j1.generation_id, 1);
        assert_eq!(j1.leader_id, j1.member_id);
        assert_eq!(j1.members.len(), 1);
        assert_eq!(j1.protocol_name, "range");

        // 3. Second member joins with empty protocol -> preserves "range", follower gets empty members list!
        let j2 = coord
            .join_group("g1", "", String::new(), Bytes::from_static(b"meta2"))
            .await;
        assert_eq!(j2.generation_id, 2);
        assert_eq!(j2.leader_id, j1.member_id);
        assert_ne!(j2.member_id, j1.member_id);
        assert!(
            j2.members.is_empty(),
            "non-leader must receive empty members list"
        );
        assert_eq!(j2.protocol_name, "range");

        // 4. Standalone offset commit (gen=-1, member="") REJECTED while group has active members!
        assert_eq!(coord.validate_offset_commit("g1", -1, "").await, Err(22));
        // Valid gen=2 commit accepted; stale gen=1 rejected with 22; unknown member with 25.
        assert_eq!(
            coord.validate_offset_commit("g1", 2, &j1.member_id).await,
            Ok(())
        );
        assert_eq!(
            coord.validate_offset_commit("g1", 1, &j1.member_id).await,
            Err(22)
        );
        assert_eq!(
            coord.validate_offset_commit("g1", 2, "ghost").await,
            Err(25)
        );

        // 5. Heartbeat checks: valid -> 0, stale gen -> 22, unknown member -> 25.
        assert_eq!(coord.heartbeat("g1", 2, &j1.member_id).await, 0);
        assert_eq!(coord.heartbeat("g1", 1, &j1.member_id).await, 22);
        assert_eq!(coord.heartbeat("g1", 2, "ghost").await, 25);

        // 6. Leader leaves -> member 2 becomes leader; if all leave -> standalone commit allowed again.
        coord
            .leave_group("g1", std::slice::from_ref(&j1.member_id))
            .await;
        assert_eq!(coord.heartbeat("g1", 2, &j1.member_id).await, 25);
        let j2_rejoin = coord
            .join_group(
                "g1",
                &j2.member_id,
                "range".into(),
                Bytes::from_static(b"m2"),
            )
            .await;
        assert_eq!(j2_rejoin.leader_id, j2.member_id);
        assert_eq!(j2_rejoin.members.len(), 1);

        coord
            .leave_group("g1", std::slice::from_ref(&j2.member_id))
            .await;
        assert_eq!(coord.validate_offset_commit("g1", -1, "").await, Ok(()));

        // 7. Evict group removes all cached state.
        assert!(coord.describe_group("g1").await.is_some());
        coord.evict_group("g1").await;
        assert!(coord.describe_group("g1").await.is_none());

        // 8. SyncGroup barrier: follower calling SyncGroup BEFORE leader waits and gets
        //    leader's published assignment; non-leader cannot overwrite assignments.
        let l = coord
            .join_group("sync-g", "", "range".into(), Bytes::from_static(b"l"))
            .await;
        let f = coord
            .join_group("sync-g", "", "range".into(), Bytes::from_static(b"f"))
            .await;
        assert_eq!(f.generation_id, 2);
        let c_f = coord.clone();
        let f_mid = f.member_id.clone();
        let follower_sync = tokio::spawn(async move {
            // Follower tries to inject bogus assignments; coordinator MUST ignore them and wait.
            c_f.sync_group(
                "sync-g",
                2,
                &f_mid,
                vec![(f_mid.clone(), Bytes::from_static(b"rogue"))],
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let leader_out = coord
            .sync_group(
                "sync-g",
                2,
                &l.member_id,
                vec![
                    (l.member_id.clone(), Bytes::from_static(b"part-0")),
                    (f.member_id.clone(), Bytes::from_static(b"part-1")),
                ],
            )
            .await
            .unwrap();
        assert_eq!(leader_out, Bytes::from_static(b"part-0"));
        let follower_out = follower_sync.await.unwrap().unwrap();
        assert_eq!(follower_out, Bytes::from_static(b"part-1"));

        // 9. LeaveGroup bumps generation when remaining members exist, and returns 25 for unknown.
        let leave_res = coord
            .leave_group("sync-g", &[l.member_id.clone(), "unknown-m".into()])
            .await;
        assert_eq!(leave_res, vec![(l.member_id, 0), ("unknown-m".into(), 25)]);
        // Remaining follower's old gen=2 heartbeat now sees ILLEGAL_GENERATION (22) to trigger rejoin.
        assert_eq!(coord.heartbeat("sync-g", 2, &f.member_id).await, 22);
    }
}
