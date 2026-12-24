//! Classic Kafka Consumer Group Coordinator (JoinGroup / SyncGroup / Heartbeat / LeaveGroup).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::sync::RwLock;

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
        member_id: &str,
        assignments: Vec<(String, Bytes)>,
    ) -> Result<Bytes, i16> {
        let mut groups = self.groups.write().await;
        let Some(group) = groups.get_mut(group_id) else {
            return Err(25); // UNKNOWN_MEMBER_ID
        };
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
}
