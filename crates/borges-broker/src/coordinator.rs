//! Classic Kafka Consumer Group Coordinator (JoinGroup / SyncGroup / Heartbeat / LeaveGroup).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use borges_storage::BrokerInfo;
use bytes::Bytes;
use tokio::sync::RwLock;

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

#[derive(Debug, Default)]
struct GroupState {
    generation_id: i32,
    protocol_name: String,
    leader_id: Option<String>,
    members: HashMap<String, MemberState>,
}

#[derive(Debug, Clone)]
pub struct JoinResult {
    pub generation_id: i32,
    pub protocol_name: String,
    pub leader_id: String,
    pub member_id: String,
    pub members: Vec<(String, Bytes)>,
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
        let mut groups = self.groups.write().await;
        let group = groups.entry(group_id.to_string()).or_default();

        let member_id = if requested_member_id.is_empty() {
            let seq = self.next_member_seq.fetch_add(1, Ordering::Relaxed) + 1;
            format!("borges-member-{seq}")
        } else {
            requested_member_id.to_string()
        };

        group.generation_id += 1;
        if !protocol_name.is_empty() {
            group.protocol_name = protocol_name;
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
        let mut groups = self.groups.write().await;
        let Some(group) = groups.get_mut(group_id) else {
            return Err(25); // UNKNOWN_MEMBER_ID
        };
        if !group.members.contains_key(member_id) {
            return Err(25); // UNKNOWN_MEMBER_ID
        }
        if group.generation_id != generation_id {
            return Err(22); // ILLEGAL_GENERATION
        }
        if !assignments.is_empty() {
            for (target_member, bytes) in assignments {
                if let Some(m) = group.members.get_mut(&target_member) {
                    m.assignment = bytes;
                }
            }
        }
        match group.members.get(member_id) {
            Some(m) => Ok(m.assignment.clone()),
            None => Err(25), // UNKNOWN_MEMBER_ID
        }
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
        let groups = self.groups.read().await;
        if generation_id < 0 && member_id.is_empty() {
            // Standalone assign() consumer or AdminClient offset alter (allowed on unknown/empty groups).
            return match groups.get(group_id) {
                Some(g) if !g.members.is_empty() => Err(22), // ILLEGAL_GENERATION
                _ => Ok(()),
            };
        }
        let Some(group) = groups.get(group_id) else {
            return Err(25); // UNKNOWN_MEMBER_ID
        };
        if !group.members.contains_key(member_id) {
            return Err(25); // UNKNOWN_MEMBER_ID
        }
        if group.generation_id != generation_id {
            return Err(22); // ILLEGAL_GENERATION
        }
        Ok(())
    }

    pub async fn heartbeat(&self, group_id: &str, generation_id: i32, member_id: &str) -> i16 {
        let groups = self.groups.read().await;
        let Some(group) = groups.get(group_id) else {
            return 25; // UNKNOWN_MEMBER_ID
        };
        if !group.members.contains_key(member_id) {
            return 25; // UNKNOWN_MEMBER_ID
        }
        if group.generation_id != generation_id {
            return 22; // ILLEGAL_GENERATION
        }
        0
    }

    pub async fn leave_group(&self, group_id: &str, member_ids: &[String]) -> i16 {
        let mut groups = self.groups.write().await;
        if let Some(group) = groups.get_mut(group_id) {
            for id in member_ids {
                group.members.remove(id);
                if group.leader_id.as_deref() == Some(id.as_str()) {
                    group.leader_id = group.members.keys().next().cloned();
                }
            }
        }
        0
    }

    /// Evicts any cached in-memory group state when this broker is no longer the
    /// Rendezvous coordinator for `group_id`.
    pub async fn evict_group(&self, group_id: &str) {
        self.groups.write().await.remove(group_id);
    }

    /// Lists all active consumer groups currently coordinated by this broker.
    pub async fn list_groups(&self) -> Vec<(String, String)> {
        let groups = self.groups.read().await;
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
        let groups = self.groups.read().await;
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
        let mut groups = self.groups.write().await;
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
    }
}
