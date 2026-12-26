//! Classic Kafka Consumer Group Coordinator (JoinGroup / SyncGroup / Heartbeat / LeaveGroup).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};

use borges_storage::{BrokerInfo, MetaStore, PersistedGroupMember, PersistedGroupState};
use bytes::Bytes;
use tokio::sync::watch;

const DEFAULT_SESSION_TIMEOUT: Duration = Duration::from_secs(10);
const MIN_SESSION_TIMEOUT: Duration = Duration::from_millis(50);
const MAX_SESSION_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_REBALANCE_WAIT: Duration = Duration::from_secs(30);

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
    pub session_timeout: Duration,
    pub last_heartbeat: Instant,
}

#[derive(Debug)]
struct GroupState {
    generation_id: i32,
    assigned_gen: i32,
    assign_tx: watch::Sender<i32>,
    /// Monotonic rebalance round counter (`> 0` while `PreparingRebalance`).
    preparing_round: Option<u64>,
    next_round: u64,
    joined_in_round: HashSet<String>,
    rebalance_tx: watch::Sender<u64>,
    protocol_name: String,
    leader_id: Option<String>,
    members: HashMap<String, MemberState>,
    /// KIP-345 static membership mapping (`group_instance_id -> active member_id`).
    static_members: HashMap<String, String>,
}

impl Default for GroupState {
    fn default() -> Self {
        let (assign_tx, _) = watch::channel(0);
        let (rebalance_tx, _) = watch::channel(0);
        Self {
            generation_id: 0,
            assigned_gen: 0,
            assign_tx,
            preparing_round: None,
            next_round: 0,
            joined_in_round: HashSet::new(),
            rebalance_tx,
            protocol_name: String::new(),
            leader_id: None,
            members: HashMap::new(),
            static_members: HashMap::new(),
        }
    }
}

impl GroupState {
    fn to_persisted(&self) -> PersistedGroupState {
        let members: BTreeMap<String, PersistedGroupMember> = self
            .members
            .iter()
            .map(|(id, m)| {
                (
                    id.clone(),
                    PersistedGroupMember {
                        member_id: m.member_id.clone(),
                        protocol_metadata: m.protocol_metadata.to_vec(),
                        assignment: m.assignment.to_vec(),
                        session_timeout_ms: m.session_timeout.as_millis() as u64,
                    },
                )
            })
            .collect();
        let static_members: BTreeMap<String, String> = self
            .static_members
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        PersistedGroupState {
            generation_id: self.generation_id,
            assigned_gen: self.assigned_gen,
            protocol_name: self.protocol_name.clone(),
            leader_id: self.leader_id.clone(),
            members,
            static_members,
        }
    }

    fn from_persisted(p: PersistedGroupState, now: Instant) -> Self {
        let (assign_tx, _) = watch::channel(p.assigned_gen);
        let (rebalance_tx, _) = watch::channel(0);
        let members: HashMap<String, MemberState> = p
            .members
            .into_iter()
            .map(|(id, m)| {
                (
                    id,
                    MemberState {
                        member_id: m.member_id,
                        protocol_metadata: Bytes::from(m.protocol_metadata),
                        assignment: Bytes::from(m.assignment),
                        session_timeout: clamp_session_timeout(m.session_timeout_ms as i32),
                        last_heartbeat: now,
                    },
                )
            })
            .collect();
        let static_members: HashMap<String, String> = p.static_members.into_iter().collect();
        Self {
            generation_id: p.generation_id,
            assigned_gen: p.assigned_gen,
            assign_tx,
            preparing_round: None,
            next_round: 0,
            joined_in_round: HashSet::new(),
            rebalance_tx,
            protocol_name: p.protocol_name,
            leader_id: p.leader_id,
            members,
            static_members,
        }
    }

    fn state_str(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else if self.preparing_round.is_some() {
            "PreparingRebalance"
        } else {
            "Stable"
        }
    }

    fn ensure_valid_leader(&mut self) {
        let valid = self
            .leader_id
            .as_deref()
            .is_some_and(|id| self.members.contains_key(id));
        if !valid {
            self.leader_id = self.members.keys().min().cloned();
        }
    }

    /// Finalizes an active `PreparingRebalance` round: optionally evicts non-joining members,
    /// bumps `generation_id` once for all joined members, and broadcasts completion.
    fn finalize_rebalance(&mut self, evict_missing: bool, now: Instant) {
        let Some(round) = self.preparing_round.take() else {
            return;
        };
        if evict_missing {
            let joined = &self.joined_in_round;
            self.members.retain(|id, _| joined.contains(id));
        }
        self.joined_in_round.clear();
        for m in self.members.values_mut() {
            m.assignment = Bytes::new();
            m.last_heartbeat = now;
        }
        self.ensure_valid_leader();
        if !self.members.is_empty() {
            self.generation_id = self.generation_id.checked_add(1).unwrap_or(1);
        }
        let _ = self.rebalance_tx.send(round);
    }

    /// Removes members whose `session_timeout` has elapsed since `last_heartbeat`.
    /// Returns the number of evicted members.
    fn evict_expired(&mut self, now: Instant) -> usize {
        let before = self.members.len();
        self.members
            .retain(|_, m| now.saturating_duration_since(m.last_heartbeat) <= m.session_timeout);
        let removed = before - self.members.len();
        if removed == 0 {
            return 0;
        }
        self.joined_in_round
            .retain(|id| self.members.contains_key(id));
        self.static_members
            .retain(|_, mid| self.members.contains_key(mid));
        self.ensure_valid_leader();
        if self.preparing_round.is_some() {
            if self.members.is_empty()
                || self
                    .members
                    .keys()
                    .all(|id| self.joined_in_round.contains(id))
            {
                self.finalize_rebalance(false, now);
            }
        } else if !self.members.is_empty() {
            self.generation_id = self.generation_id.checked_add(1).unwrap_or(1);
        }
        removed
    }

    fn build_join_result(&self, member_id: String) -> JoinResult {
        let leader_id = self.leader_id.clone().unwrap_or_default();
        let members = if leader_id == member_id {
            let mut list: Vec<(String, Bytes)> = self
                .members
                .values()
                .map(|m| (m.member_id.clone(), m.protocol_metadata.clone()))
                .collect();
            list.sort_by(|a, b| a.0.cmp(&b.0));
            list
        } else {
            Vec::new()
        };
        JoinResult {
            generation_id: self.generation_id,
            protocol_name: self.protocol_name.clone(),
            leader_id,
            member_id,
            members,
        }
    }
}

fn clamp_session_timeout(ms: i32) -> Duration {
    if ms <= 0 {
        DEFAULT_SESSION_TIMEOUT
    } else {
        Duration::from_millis(ms as u64).clamp(MIN_SESSION_TIMEOUT, MAX_SESSION_TIMEOUT)
    }
}

fn clamp_rebalance_wait(rebalance_timeout_ms: i32, session_timeout_ms: i32) -> Duration {
    let raw = if rebalance_timeout_ms > 0 {
        rebalance_timeout_ms
    } else if session_timeout_ms > 0 {
        session_timeout_ms
    } else {
        return Duration::ZERO;
    };
    Duration::from_millis(raw as u64).min(MAX_REBALANCE_WAIT)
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
/// When backed by a `MetaStore` (3-node OpenRaft), authoritative group state is
/// persisted on mutations and lazily hydrated on broker autoscale/failover for
/// zero-rebalance handoffs.
#[derive(Clone, Default)]
pub struct GroupCoordinator {
    groups: Arc<RwLock<HashMap<String, GroupState>>>,
    next_member_seq: Arc<AtomicU64>,
    meta_store: Option<Arc<dyn MetaStore>>,
}

impl GroupCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_meta_store(meta_store: Option<Arc<dyn MetaStore>>) -> Self {
        Self {
            groups: Arc::new(RwLock::new(HashMap::new())),
            next_member_seq: Arc::new(AtomicU64::new(0)),
            meta_store,
        }
    }

    /// Lazily hydrates `group_id` from replicated Raft/MetaStore if absent from local RAM.
    fn hydrate_if_missing(&self, group_id: &str) {
        let Some(ref meta) = self.meta_store else {
            return;
        };
        if self
            .groups
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(group_id)
        {
            return;
        }
        if let Ok(Some(persisted)) = meta.get_consumer_group(group_id) {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            groups
                .entry(group_id.to_string())
                .or_insert_with(|| GroupState::from_persisted(persisted, Instant::now()));
        }
    }

    /// Persists an authoritative group snapshot into Raft/MetaStore outside the groups lock.
    fn persist_group(&self, group_id: &str, snap: PersistedGroupState) {
        if let Some(ref meta) = self.meta_store
            && let Err(e) = meta.upsert_consumer_group(group_id, snap)
        {
            tracing::warn!(group_id, error = %e, "failed to persist consumer group state");
        }
    }

    /// Spawns a background reaper task that evicts expired consumer group members every second.
    pub fn spawn_reaper(&self) -> tokio::task::JoinHandle<()> {
        let coord = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                coord.evict_expired_members();
            }
        })
    }

    /// Evicts expired members across all groups based on each member's `session_timeout`.
    pub fn evict_expired_members(&self) -> usize {
        let now = Instant::now();
        let (evicted, dirty) = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            let mut evicted = 0;
            let mut dirty = Vec::new();
            for (gid, group) in groups.iter_mut() {
                let n = group.evict_expired(now);
                if n > 0 {
                    evicted += n;
                    dirty.push((gid.clone(), group.to_persisted()));
                }
            }
            (evicted, dirty)
        };
        for (gid, snap) in dirty {
            self.persist_group(&gid, snap);
        }
        evicted
    }

    /// Convenience wrapper using default session timeout and immediate rebalance (for unit tests).
    pub async fn join_group(
        &self,
        group_id: &str,
        requested_member_id: &str,
        protocol_name: String,
        protocol_metadata: Bytes,
    ) -> JoinResult {
        self.join_group_with_timeouts(
            group_id,
            requested_member_id,
            protocol_name,
            protocol_metadata,
            0,
            0,
        )
        .await
    }

    /// Joins a consumer group with Kafka `session_timeout_ms` liveness tracking and a
    /// multi-member `PreparingRebalance` synchronization barrier (`rebalance_timeout_ms`).
    ///
    /// When a new or existing member joins a non-empty group with `rebalance_timeout_ms > 0`,
    /// the group transitions to `PreparingRebalance` (causing existing members' `Heartbeat`
    /// calls to return `27 REBALANCE_IN_PROGRESS`). Once all known members have called
    /// `JoinGroup`—or `rebalance_timeout` elapses (evicting non-rejoining members)—the
    /// coordinator bumps `generation_id` ONCE and releases all waiting members together.
    pub async fn join_group_with_timeouts(
        &self,
        group_id: &str,
        requested_member_id: &str,
        protocol_name: String,
        protocol_metadata: Bytes,
        session_timeout_ms: i32,
        rebalance_timeout_ms: i32,
    ) -> JoinResult {
        self.join_group_full(
            group_id,
            requested_member_id,
            None,
            protocol_name,
            protocol_metadata,
            session_timeout_ms,
            rebalance_timeout_ms,
        )
        .await
    }

    /// Joins a consumer group with KIP-345 static membership (`group_instance_id`),
    /// Kafka `session_timeout_ms` liveness tracking, and a multi-member
    /// `PreparingRebalance` synchronization barrier (`rebalance_timeout_ms`).
    #[allow(clippy::too_many_arguments)]
    pub async fn join_group_full(
        &self,
        group_id: &str,
        requested_member_id: &str,
        group_instance_id: Option<&str>,
        protocol_name: String,
        protocol_metadata: Bytes,
        session_timeout_ms: i32,
        rebalance_timeout_ms: i32,
    ) -> JoinResult {
        let session_timeout = clamp_session_timeout(session_timeout_ms);
        let rebalance_wait = clamp_rebalance_wait(rebalance_timeout_ms, session_timeout_ms);
        let now = Instant::now();
        let static_inst = group_instance_id.filter(|s| !s.is_empty());
        self.hydrate_if_missing(group_id);

        enum JoinPhase {
            Done(JoinResult, PersistedGroupState),
            Wait(String, u64, watch::Receiver<u64>),
        }

        let phase = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            let group = groups.entry(group_id.to_string()).or_default();
            group.evict_expired(now);

            let member_id = if requested_member_id.is_empty() {
                let seq = self.next_member_seq.fetch_add(1, Ordering::Relaxed) + 1;
                next_unique_member_id(seq)
            } else {
                requested_member_id.to_string()
            };

            // KIP-345 Static Membership: if a known `group_instance_id` rejoins a Stable group
            // with unchanged subscription metadata, replace the old member_id in-place without
            // bumping `generation_id` or triggering a stop-the-world rebalance!
            let mut static_done = None;
            if let Some(inst) = static_inst
                && let Some(old_mid) = group.static_members.get(inst).cloned()
                && let Some(old_state) = group.members.remove(&old_mid)
            {
                let same_meta = old_state.protocol_metadata == protocol_metadata;
                let was_leader = group.leader_id.as_deref() == Some(old_mid.as_str());
                group.joined_in_round.remove(&old_mid);
                if same_meta && group.preparing_round.is_none() && group.generation_id > 0 {
                    group.members.insert(
                        member_id.clone(),
                        MemberState {
                            member_id: member_id.clone(),
                            protocol_metadata: protocol_metadata.clone(),
                            assignment: old_state.assignment,
                            session_timeout,
                            last_heartbeat: now,
                        },
                    );
                    group
                        .static_members
                        .insert(inst.to_string(), member_id.clone());
                    if was_leader {
                        group.leader_id = Some(member_id.clone());
                    }
                    static_done = Some((
                        group.build_join_result(member_id.clone()),
                        group.to_persisted(),
                    ));
                } else if was_leader {
                    group.leader_id = Some(member_id.clone());
                }
            }

            if let Some((res, snap)) = static_done {
                JoinPhase::Done(res, snap)
            } else {
                if !protocol_name.is_empty() {
                    group.protocol_name = protocol_name;
                }
                group.members.insert(
                    member_id.clone(),
                    MemberState {
                        member_id: member_id.clone(),
                        protocol_metadata,
                        assignment: Bytes::new(),
                        session_timeout,
                        last_heartbeat: now,
                    },
                );
                if let Some(inst) = static_inst {
                    group
                        .static_members
                        .insert(inst.to_string(), member_id.clone());
                }

                let round = match group.preparing_round {
                    Some(r) => r,
                    None => {
                        group.next_round += 1;
                        let r = group.next_round;
                        group.preparing_round = Some(r);
                        group.joined_in_round.clear();
                        r
                    }
                };
                group.joined_in_round.insert(member_id.clone());

                let all_joined = group
                    .members
                    .keys()
                    .all(|id| group.joined_in_round.contains(id));
                if all_joined || rebalance_wait.is_zero() {
                    group.finalize_rebalance(false, now);
                    JoinPhase::Done(group.build_join_result(member_id), group.to_persisted())
                } else {
                    JoinPhase::Wait(member_id, round, group.rebalance_tx.subscribe())
                }
            }
        };

        let (member_id, my_round, mut rx) = match phase {
            JoinPhase::Done(res, snap) => {
                self.persist_group(group_id, snap);
                return res;
            }
            JoinPhase::Wait(mid, round, rx) => (mid, round, rx),
        };
        let completed_in_time = matches!(
            tokio::time::timeout(rebalance_wait, rx.wait_for(|&done| done >= my_round)).await,
            Ok(Ok(_))
        );

        let (res, snap) = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            let Some(group) = groups.get_mut(group_id) else {
                return JoinResult {
                    generation_id: 0,
                    protocol_name: String::new(),
                    leader_id: String::new(),
                    member_id,
                    members: Vec::new(),
                };
            };
            let persisted = if !completed_in_time && group.preparing_round == Some(my_round) {
                // Rebalance timeout elapsed: evict unresponsive members that failed to rejoin.
                group.finalize_rebalance(true, Instant::now());
                Some(group.to_persisted())
            } else {
                None
            };
            (group.build_join_result(member_id), persisted)
        };
        if let Some(s) = snap {
            self.persist_group(group_id, s);
        }
        res
    }

    pub async fn sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        assignments: Vec<(String, Bytes)>,
    ) -> Result<Bytes, i16> {
        self.hydrate_if_missing(group_id);
        enum SyncPhase {
            Done(Bytes, Option<PersistedGroupState>),
            Wait(watch::Receiver<i32>),
        }
        let phase = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            if let Some(g) = groups.get_mut(group_id) {
                g.evict_expired(Instant::now());
            }
            verify_member(&groups, group_id, generation_id, member_id)?;
            let group = groups.get_mut(group_id).unwrap();
            if group.preparing_round.is_some() {
                return Err(27); // REBALANCE_IN_PROGRESS
            }
            if let Some(m) = group.members.get_mut(member_id) {
                m.last_heartbeat = Instant::now();
            }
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
                let out = group
                    .members
                    .get(member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default();
                SyncPhase::Done(out, Some(group.to_persisted()))
            } else if group.assigned_gen == generation_id {
                let out = group
                    .members
                    .get(member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default();
                SyncPhase::Done(out, None)
            } else {
                SyncPhase::Wait(group.assign_tx.subscribe())
            }
        };

        let mut rx = match phase {
            SyncPhase::Done(out, snap) => {
                if let Some(s) = snap {
                    self.persist_group(group_id, s);
                }
                return Ok(out);
            }
            SyncPhase::Wait(rx) => rx,
        };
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
        self.hydrate_if_missing(group_id);
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        if let Some(g) = groups.get_mut(group_id) {
            g.evict_expired(Instant::now());
        }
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
        self.hydrate_if_missing(group_id);
        let now = Instant::now();
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        if let Some(g) = groups.get_mut(group_id) {
            g.evict_expired(now);
        }
        if let Err(code) = verify_member(&groups, group_id, generation_id, member_id) {
            return code;
        }
        let group = groups.get_mut(group_id).unwrap();
        if let Some(m) = group.members.get_mut(member_id) {
            m.last_heartbeat = now;
        }
        if group.preparing_round.is_some() {
            27 // REBALANCE_IN_PROGRESS: tells member to immediately call JoinGroup
        } else {
            0
        }
    }

    /// Removes the specified members from `group_id`, returning per-member error codes
    /// (`0` if removed, `25 UNKNOWN_MEMBER_ID` if absent). Bumps `generation_id` when at
    /// least one member was removed and remaining members must rebalance.
    pub async fn leave_group(&self, group_id: &str, member_ids: &[String]) -> Vec<(String, i16)> {
        self.hydrate_if_missing(group_id);
        let now = Instant::now();
        let (results, snap) = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            let Some(group) = groups.get_mut(group_id) else {
                return member_ids.iter().map(|id| (id.clone(), 25)).collect();
            };
            let mut any_removed = false;
            let mut results = Vec::with_capacity(member_ids.len());
            for id in member_ids {
                if group.members.remove(id).is_some() {
                    any_removed = true;
                    group.joined_in_round.remove(id);
                    results.push((id.clone(), 0));
                } else {
                    results.push((id.clone(), 25)); // UNKNOWN_MEMBER_ID
                }
            }
            let persisted = if any_removed {
                group
                    .static_members
                    .retain(|_, mid| group.members.contains_key(mid));
                group.ensure_valid_leader();
                if group.preparing_round.is_some() {
                    if group.members.is_empty()
                        || group
                            .members
                            .keys()
                            .all(|id| group.joined_in_round.contains(id))
                    {
                        group.finalize_rebalance(false, now);
                    }
                } else if !group.members.is_empty() {
                    group.generation_id = group.generation_id.checked_add(1).unwrap_or(1);
                }
                Some(group.to_persisted())
            } else {
                None
            };
            (results, persisted)
        };
        if let Some(s) = snap {
            self.persist_group(group_id, s);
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

    /// Lists all active consumer groups (hydrating any Raft-persisted groups first).
    pub async fn list_groups(&self) -> Vec<(String, String)> {
        if let Some(ref meta) = self.meta_store
            && let Ok(persisted) = meta.list_consumer_groups()
        {
            let now = Instant::now();
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            for (gid, st) in persisted {
                groups
                    .entry(gid)
                    .or_insert_with(|| GroupState::from_persisted(st, now));
            }
        }
        let now = Instant::now();
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        groups
            .iter_mut()
            .map(|(gid, g)| {
                g.evict_expired(now);
                (gid.clone(), g.state_str().to_string())
            })
            .collect()
    }

    /// Returns a snapshot of a consumer group's state and members for `DescribeGroups`.
    pub async fn describe_group(
        &self,
        group_id: &str,
    ) -> Option<(String, String, Vec<MemberState>)> {
        self.hydrate_if_missing(group_id);
        let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
        let g = groups.get_mut(group_id)?;
        g.evict_expired(Instant::now());
        Some((
            g.state_str().to_string(),
            g.protocol_name.clone(),
            g.members.values().cloned().collect(),
        ))
    }

    /// Deletes an empty consumer group (`DeleteGroups`).
    /// Returns Kafka error code: `0` (NONE), `68` (NON_EMPTY_GROUP), or `69` (GROUP_ID_NOT_FOUND).
    pub async fn delete_group(&self, group_id: &str) -> i16 {
        self.hydrate_if_missing(group_id);
        let code = {
            let mut groups = self.groups.write().unwrap_or_else(|e| e.into_inner());
            if let Some(g) = groups.get_mut(group_id) {
                g.evict_expired(Instant::now());
            }
            match groups.get(group_id) {
                None => 69,                             // GROUP_ID_NOT_FOUND
                Some(g) if !g.members.is_empty() => 68, // NON_EMPTY_GROUP
                Some(_) => {
                    groups.remove(group_id);
                    0
                }
            }
        };
        if code == 0
            && let Some(ref meta) = self.meta_store
            && let Err(e) = meta.delete_consumer_group(group_id)
        {
            tracing::warn!(group_id, error = %e, "failed to delete consumer group from MetaStore");
        }
        code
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

    #[tokio::test]
    async fn join_group_barrier_synchronizes_members_and_evicts_non_rejoiners() {
        let coord = GroupCoordinator::new();

        // 1. Member A joins empty group -> immediately becomes gen=1 leader.
        let a1 = coord
            .join_group_with_timeouts(
                "bar-g",
                "",
                "range".into(),
                Bytes::from_static(b"sub-a"),
                5000,
                2000,
            )
            .await;
        assert_eq!(a1.generation_id, 1);
        assert_eq!(a1.leader_id, a1.member_id);
        assert_eq!(a1.members.len(), 1);

        // 2. Member B joins with rebalance_timeout=2000ms -> enters PreparingRebalance and waits for A.
        let c_b = coord.clone();
        let b_task = tokio::spawn(async move {
            c_b.join_group_with_timeouts(
                "bar-g",
                "",
                "range".into(),
                Bytes::from_static(b"sub-b"),
                5000,
                2000,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(25)).await;

        // While B is waiting at the barrier, A's heartbeat MUST get 27 (REBALANCE_IN_PROGRESS).
        assert_eq!(coord.heartbeat("bar-g", 1, &a1.member_id).await, 27);
        assert_eq!(
            coord.describe_group("bar-g").await.unwrap().0,
            "PreparingRebalance"
        );

        // 3. A responds by calling JoinGroup -> barrier releases BOTH A and B on gen=2!
        let a2 = coord
            .join_group_with_timeouts(
                "bar-g",
                &a1.member_id,
                "range".into(),
                Bytes::from_static(b"sub-a"),
                5000,
                2000,
            )
            .await;
        let b2 = b_task.await.unwrap();
        assert_eq!(a2.generation_id, 2);
        assert_eq!(b2.generation_id, 2);
        assert_eq!(a2.leader_id, b2.leader_id);
        // Exactly one leader sees both members; follower sees empty list.
        if a2.leader_id == a2.member_id {
            assert_eq!(a2.members.len(), 2);
            assert!(b2.members.is_empty());
        } else {
            assert_eq!(b2.members.len(), 2);
            assert!(a2.members.is_empty());
        }
        assert_eq!(coord.describe_group("bar-g").await.unwrap().0, "Stable");

        // 4. Rebalance timeout eviction: C joins with 80ms rebalance timeout, A & B never rejoin ->
        //    after 80ms A & B are evicted and C becomes sole gen=3 leader!
        let c3 = coord
            .join_group_with_timeouts(
                "bar-g",
                "",
                "range".into(),
                Bytes::from_static(b"sub-c"),
                5000,
                80,
            )
            .await;
        assert_eq!(c3.generation_id, 3);
        assert_eq!(c3.leader_id, c3.member_id);
        assert_eq!(c3.members.len(), 1);
        assert_eq!(coord.heartbeat("bar-g", 2, &a1.member_id).await, 25);
        assert_eq!(coord.heartbeat("bar-g", 2, &b2.member_id).await, 25);
    }

    #[tokio::test]
    async fn session_timeout_evicts_silent_member_and_notifies_survivor() {
        let coord = GroupCoordinator::new();

        // A has short 80ms session timeout; B joins and A rejoins through the barrier into gen=2.
        let a1 = coord
            .join_group_with_timeouts(
                "ttl-g",
                "",
                "range".into(),
                Bytes::from_static(b"a"),
                80,
                500,
            )
            .await;
        let c_b = coord.clone();
        let b_task = tokio::spawn(async move {
            c_b.join_group_with_timeouts(
                "ttl-g",
                "",
                "range".into(),
                Bytes::from_static(b"b"),
                5000,
                500,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(15)).await;
        let a = coord
            .join_group_with_timeouts(
                "ttl-g",
                &a1.member_id,
                "range".into(),
                Bytes::from_static(b"a"),
                80,
                500,
            )
            .await;
        let b = b_task.await.unwrap();
        assert_eq!(a.generation_id, 2);
        assert_eq!(b.generation_id, 2);

        // Wait past A's 80ms session timeout while B stays alive.
        tokio::time::sleep(Duration::from_millis(110)).await;
        let evicted = coord.evict_expired_members();
        assert_eq!(evicted, 1);

        // A is gone (25 UNKNOWN_MEMBER_ID); B sees bumped generation (22 ILLEGAL_GENERATION).
        assert_eq!(coord.heartbeat("ttl-g", 2, &a.member_id).await, 25);
        assert_eq!(coord.heartbeat("ttl-g", 2, &b.member_id).await, 22);
        assert_eq!(coord.heartbeat("ttl-g", 3, &b.member_id).await, 0);
    }

    #[tokio::test]
    async fn static_member_rolling_restart_reclaims_slot_without_rebalance() {
        let coord = GroupCoordinator::new();

        // Pod-1 joins with group_instance_id="pod-1" -> gen=1 leader.
        let p1 = coord
            .join_group_full(
                "static-g",
                "",
                Some("pod-1"),
                "range".into(),
                Bytes::from_static(b"sub-v1"),
                5000,
                500,
            )
            .await;
        assert_eq!(p1.generation_id, 1);
        let assigned = coord
            .sync_group(
                "static-g",
                1,
                &p1.member_id,
                vec![(p1.member_id.clone(), Bytes::from_static(b"p0-p1"))],
            )
            .await
            .unwrap();
        assert_eq!(assigned, Bytes::from_static(b"p0-p1"));

        // Pod-1 restarts (new empty member_id, same group_instance_id & subscription) ->
        // reclaims slot on the EXACT SAME generation_id=1 without triggering rebalance!
        let p1_new = coord
            .join_group_full(
                "static-g",
                "",
                Some("pod-1"),
                "range".into(),
                Bytes::from_static(b"sub-v1"),
                5000,
                500,
            )
            .await;
        assert_eq!(p1_new.generation_id, 1);
        assert_ne!(p1_new.member_id, p1.member_id);
        // Old pod's member_id is immediately fenced (25 UNKNOWN_MEMBER_ID).
        assert_eq!(coord.heartbeat("static-g", 1, &p1.member_id).await, 25);
        assert_eq!(coord.heartbeat("static-g", 1, &p1_new.member_id).await, 0);
    }

    #[tokio::test]
    async fn persisted_cg_survives_broker_autoscale_and_failover_with_zero_rebalance() {
        let dir = std::env::temp_dir().join(format!(
            "borges-cg-raft-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let meta: Arc<dyn MetaStore> =
            Arc::new(borges_storage::RedbMetaStore::open(dir.join("meta.redb")).unwrap());

        // Broker A coordinates `orders-cg`: JoinGroup + SyncGroup persisted to MetaStore.
        let broker_a = GroupCoordinator::with_meta_store(Some(Arc::clone(&meta)));
        let j1 = broker_a
            .join_group_full(
                "orders-cg",
                "",
                Some("static-pod-0"),
                "cooperative-sticky".into(),
                Bytes::from_static(b"orders-sub"),
                5000,
                500,
            )
            .await;
        assert_eq!(j1.generation_id, 1);
        let assigned = broker_a
            .sync_group(
                "orders-cg",
                1,
                &j1.member_id,
                vec![(j1.member_id.clone(), Bytes::from_static(b"assign-p0-p3"))],
            )
            .await
            .unwrap();
        assert_eq!(assigned, Bytes::from_static(b"assign-p0-p3"));

        // Broker B starts completely empty (simulating stateless autoscale or Broker A crash).
        let broker_b = GroupCoordinator::with_meta_store(Some(Arc::clone(&meta)));
        // Heartbeat & OffsetCommit succeed on Broker B with 0 Rebalance (exact same generation)!
        assert_eq!(broker_b.heartbeat("orders-cg", 1, &j1.member_id).await, 0);
        assert_eq!(
            broker_b
                .validate_offset_commit("orders-cg", 1, &j1.member_id)
                .await,
            Ok(())
        );
        let (state, proto, members) = broker_b.describe_group("orders-cg").await.unwrap();
        assert_eq!(state, "Stable");
        assert_eq!(proto, "cooperative-sticky");
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].assignment, Bytes::from_static(b"assign-p0-p3"));

        // Static member rolling restart on Broker B also stays on generation 1!
        let j1_rejoin = broker_b
            .join_group_full(
                "orders-cg",
                "",
                Some("static-pod-0"),
                "cooperative-sticky".into(),
                Bytes::from_static(b"orders-sub"),
                5000,
                500,
            )
            .await;
        assert_eq!(j1_rejoin.generation_id, 1);

        // Leave + DeleteGroup removes the persisted group from MetaStore cleanly.
        let left = broker_b
            .leave_group("orders-cg", std::slice::from_ref(&j1_rejoin.member_id))
            .await;
        assert_eq!(left, vec![(j1_rejoin.member_id, 0)]);
        assert_eq!(broker_b.delete_group("orders-cg").await, 0);
        assert!(meta.get_consumer_group("orders-cg").unwrap().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
