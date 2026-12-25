#![allow(clippy::result_large_err)]

//! Bounded length-prefixed JSON-over-TCP RPC transport, persistent keep-alive
//! connection pool, and `openraft::RaftNetwork` implementation with shared-secret auth.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Raft};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::debug;

use crate::raft_meta::{MetaCommand, MetaResponse, MetaStateData, NodeId, TypeConfig};
use crate::raft_persistent::{HeartbeatTracker, RedbRaftStateMachine};

/// Hard cap on any single internal Raft RPC frame (16 MiB) to prevent OOM on bogus prefixes.
pub const MAX_RAFT_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Constant-time token comparison to prevent timing side-channels on internal Raft RPCs.
fn token_matches(provided: &str, expected: &str) -> bool {
    let a = provided.as_bytes();
    let b = expected.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Authenticated JSON-over-TCP wire envelope for internal Raft RPCs & 1-hop leader forwarding.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftRpcReq {
    AppendEntries {
        token: String,
        req: AppendEntriesRequest<TypeConfig>,
    },
    Vote {
        token: String,
        req: VoteRequest<NodeId>,
    },
    InstallSnapshot {
        token: String,
        req: InstallSnapshotRequest<TypeConfig>,
    },
    ClientWrite {
        token: String,
        cmd: MetaCommand,
    },
    Heartbeat {
        token: String,
        broker_id: i32,
        incarnation_id: u64,
    },
    GetState {
        token: String,
    },
    AddLearner {
        token: String,
        node_id: NodeId,
        addr: String,
    },
    ChangeMembership {
        token: String,
        voters: BTreeSet<NodeId>,
        retain: bool,
    },
    GetMembership {
        token: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftRpcResp {
    AppendEntries(std::result::Result<AppendEntriesResponse<NodeId>, RaftError<NodeId>>),
    Vote(std::result::Result<VoteResponse<NodeId>, RaftError<NodeId>>),
    InstallSnapshot(
        std::result::Result<
            InstallSnapshotResponse<NodeId>,
            RaftError<NodeId, InstallSnapshotError>,
        >,
    ),
    ClientWrite(std::result::Result<MetaResponse, String>),
    Heartbeat(std::result::Result<(), String>),
    State(std::result::Result<MetaStateData, String>),
    AdminOk(std::result::Result<(), String>),
    Membership(std::result::Result<BTreeSet<NodeId>, String>),
    Unauthorized,
}

async fn write_framed_json<T: Serialize>(stream: &mut TcpStream, msg: &T) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    if payload.len() > MAX_RAFT_FRAME_BYTES {
        anyhow::bail!("raft RPC frame {} exceeds 16 MiB cap", payload.len());
    }
    let len = payload.len() as u32;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    Ok(())
}

async fn read_framed_json<T: for<'de> Deserialize<'de>>(stream: &mut TcpStream) -> Result<T> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_RAFT_FRAME_BYTES {
        anyhow::bail!("invalid raft RPC frame length {len}");
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    Ok(serde_json::from_slice(&buf)?)
}

/// Serves incoming `openraft` TCP RPCs + 1-hop metadata write forwarding + linearizable heartbeats.
pub async fn serve_raft_rpc(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    auth_token: String,
) -> Result<()> {
    serve_raft_rpc_with_heartbeats(listener, raft, auth_token, HeartbeatTracker::default()).await
}

pub async fn serve_raft_rpc_with_heartbeats(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    serve_raft_rpc_inner(listener, raft, None, auth_token, heartbeats).await
}

/// Serves full internal Raft RPCs including read-only state snapshots for stateless Data Brokers.
pub async fn serve_raft_rpc_full(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    sm: RedbRaftStateMachine,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    serve_raft_rpc_inner(listener, raft, Some(sm), auth_token, heartbeats).await
}

/// Lightweight persistent TCP keep-alive pool for internal Raft & controller RPCs.
/// Eliminates per-RPC TCP 3-way handshake overhead while transparently reconnecting
/// on stale/reset sockets.
#[derive(Clone, Default)]
pub(crate) struct RpcConnPool {
    idle: Arc<std::sync::Mutex<HashMap<String, Vec<TcpStream>>>>,
}

impl RpcConnPool {
    pub(crate) async fn call(
        &self,
        addr: &str,
        req: &RaftRpcReq,
        timeout: Duration,
    ) -> Result<RaftRpcResp> {
        let pooled = {
            let mut g = self.idle.lock().unwrap();
            g.get_mut(addr).and_then(Vec::pop)
        };
        if let Some(mut stream) = pooled {
            let attempt = tokio::time::timeout(timeout, async {
                write_framed_json(&mut stream, req).await?;
                read_framed_json(&mut stream).await
            })
            .await;
            if let Ok(Ok(resp)) = attempt
                && !matches!(
                    resp,
                    RaftRpcResp::AppendEntries(Err(_))
                        | RaftRpcResp::Vote(Err(_))
                        | RaftRpcResp::InstallSnapshot(Err(_))
                )
            {
                self.return_conn(addr, stream);
                return Ok(resp);
            }
            // Pooled socket closed or stale peer returned a Raft error; reconnect below.
        }
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow::anyhow!("RPC connect timeout to {addr}"))??;
        let _ = stream.set_nodelay(true);
        let resp = tokio::time::timeout(timeout, async {
            write_framed_json(&mut stream, req).await?;
            read_framed_json(&mut stream).await
        })
        .await
        .map_err(|_| anyhow::anyhow!("RPC timeout to {addr}"))??;
        if !matches!(
            resp,
            RaftRpcResp::AppendEntries(Err(_))
                | RaftRpcResp::Vote(Err(_))
                | RaftRpcResp::InstallSnapshot(Err(_))
        ) {
            self.return_conn(addr, stream);
        }
        Ok(resp)
    }

    fn return_conn(&self, addr: &str, stream: TcpStream) {
        let mut g = self.idle.lock().unwrap();
        let vec = g.entry(addr.to_string()).or_default();
        if vec.len() < 4 {
            vec.push(stream);
        }
    }
}

async fn serve_raft_rpc_inner(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    sm: Option<RedbRaftStateMachine>,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    loop {
        let (mut stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let raft = raft.clone();
        let sm = sm.clone();
        let expected_token = auth_token.clone();
        let hb = heartbeats.clone();
        tokio::spawn(async move {
            let res: Result<()> = async {
                // Persistent keep-alive loop: serves multiple framed RPCs per TCP connection
                // and exits cleanly on peer EOF or 60s idle timeout.
                loop {
                    let req: RaftRpcReq = match tokio::time::timeout(
                        Duration::from_secs(60),
                        read_framed_json(&mut stream),
                    )
                    .await
                    {
                        Ok(Ok(r)) => r,
                        Ok(Err(_)) | Err(_) => break,
                    };
                    let resp = match req {
                        RaftRpcReq::AppendEntries { token, req } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                RaftRpcResp::AppendEntries(raft.append_entries(req).await)
                            }
                        }
                        RaftRpcReq::Vote { token, req } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                RaftRpcResp::Vote(raft.vote(req).await)
                            }
                        }
                        RaftRpcReq::InstallSnapshot { token, req } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                RaftRpcResp::InstallSnapshot(raft.install_snapshot(req).await)
                            }
                        }
                        RaftRpcReq::ClientWrite { token, cmd } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                match raft.client_write(cmd).await {
                                    Ok(r) => RaftRpcResp::ClientWrite(Ok(r.data)),
                                    Err(e) => RaftRpcResp::ClientWrite(Err(e.to_string())),
                                }
                            }
                        }
                        RaftRpcReq::Heartbeat {
                            token,
                            broker_id,
                            incarnation_id,
                        } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                // Verify Raft leader still holds quorum before renewing broker lease.
                                match raft.ensure_linearizable().await {
                                    Ok(_) => {
                                        hb.record(broker_id, incarnation_id);
                                        RaftRpcResp::Heartbeat(Ok(()))
                                    }
                                    Err(e) => RaftRpcResp::Heartbeat(Err(e.to_string())),
                                }
                            }
                        }
                        RaftRpcReq::GetState { token } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else if let Some(ref sm) = sm {
                                RaftRpcResp::State(Ok(sm.snapshot_data()))
                            } else {
                                RaftRpcResp::State(Err(
                                    "state snapshots disabled on this Raft RPC listener"
                                        .to_string(),
                                ))
                            }
                        }
                        RaftRpcReq::AddLearner {
                            token,
                            node_id,
                            addr,
                        } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                match raft.add_learner(node_id, BasicNode { addr }, true).await {
                                    Ok(_) => RaftRpcResp::AdminOk(Ok(())),
                                    Err(e) => RaftRpcResp::AdminOk(Err(e.to_string())),
                                }
                            }
                        }
                        RaftRpcReq::ChangeMembership {
                            token,
                            voters,
                            retain,
                        } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                match raft.change_membership(voters, retain).await {
                                    Ok(_) => RaftRpcResp::AdminOk(Ok(())),
                                    Err(e) => RaftRpcResp::AdminOk(Err(e.to_string())),
                                }
                            }
                        }
                        RaftRpcReq::GetMembership { token } => {
                            if !token_matches(&token, &expected_token) {
                                RaftRpcResp::Unauthorized
                            } else {
                                let voters: BTreeSet<NodeId> = raft
                                    .metrics()
                                    .borrow()
                                    .membership_config
                                    .membership()
                                    .voter_ids()
                                    .collect();
                                RaftRpcResp::Membership(Ok(voters))
                            }
                        }
                    };
                    let is_fatal = matches!(
                        resp,
                        RaftRpcResp::AppendEntries(Err(RaftError::Fatal(_)))
                            | RaftRpcResp::Vote(Err(RaftError::Fatal(_)))
                            | RaftRpcResp::InstallSnapshot(Err(RaftError::Fatal(_)))
                    );
                    write_framed_json(&mut stream, &resp).await?;
                    if is_fatal {
                        break;
                    }
                }
                Ok(())
            }
            .await;
            if let Err(e) = res {
                debug!(%peer, error = %e, "raft RPC connection error");
            }
        });
    }
}

/// `openraft` TCP network factory using bounded JSON frames + shared-secret auth.
#[derive(Clone)]
pub struct TcpRaftNetworkFactory {
    auth_token: String,
    pool: RpcConnPool,
}

impl TcpRaftNetworkFactory {
    pub fn new(auth_token: impl Into<String>) -> Self {
        Self {
            auth_token: auth_token.into(),
            pool: RpcConnPool::default(),
        }
    }
}

pub struct TcpRaftNetwork {
    addr: String,
    auth_token: String,
    pool: RpcConnPool,
}

impl TcpRaftNetwork {
    async fn call(&self, req: &RaftRpcReq, timeout: Duration) -> Result<RaftRpcResp> {
        self.pool.call(&self.addr, req, timeout).await
    }
}

impl RaftNetworkFactory<TypeConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetwork;

    async fn new_client(&mut self, _target: NodeId, node: &BasicNode) -> Self::Network {
        TcpRaftNetwork {
            addr: node.addr.clone(),
            auth_token: self.auth_token.clone(),
            pool: self.pool.clone(),
        }
    }
}

impl RaftNetwork<TypeConfig> for TcpRaftNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        AppendEntriesResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId>>,
    > {
        let req = RaftRpcReq::AppendEntries {
            token: self.auth_token.clone(),
            req: rpc,
        };
        match self.call(&req, Duration::from_secs(2)).await {
            Ok(RaftRpcResp::AppendEntries(Ok(r))) => Ok(r),
            Ok(RaftRpcResp::AppendEntries(Err(e))) => Err(RPCError::RemoteError(
                openraft::error::RemoteError::new(0, e),
            )),
            Ok(_) => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unauthorized or unexpected raft response"),
            ))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(e.to_string()),
            ))),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        let req = RaftRpcReq::InstallSnapshot {
            token: self.auth_token.clone(),
            req: rpc,
        };
        match self.call(&req, Duration::from_secs(15)).await {
            Ok(RaftRpcResp::InstallSnapshot(Ok(r))) => Ok(r),
            Ok(RaftRpcResp::InstallSnapshot(Err(e))) => Err(RPCError::RemoteError(
                openraft::error::RemoteError::new(0, e),
            )),
            Ok(_) => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unauthorized or unexpected snapshot response"),
            ))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(e.to_string()),
            ))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> std::result::Result<VoteResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>>
    {
        let req = RaftRpcReq::Vote {
            token: self.auth_token.clone(),
            req: rpc,
        };
        match self.call(&req, Duration::from_secs(2)).await {
            Ok(RaftRpcResp::Vote(Ok(r))) => Ok(r),
            Ok(RaftRpcResp::Vote(Err(e))) => Err(RPCError::RemoteError(
                openraft::error::RemoteError::new(0, e),
            )),
            Ok(_) => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unauthorized or unexpected vote response"),
            ))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(e.to_string()),
            ))),
        }
    }
}

/// Calls `openraft::Raft::add_learner` (blocking until the learner catches up via
/// log/snapshot replication) against the current Raft leader among `controller_addrs`.
pub async fn raft_add_learner_rpc(
    controller_addrs: &[String],
    auth_token: &str,
    node_id: NodeId,
    addr: String,
) -> Result<()> {
    let pool = RpcConnPool::default();
    let req = RaftRpcReq::AddLearner {
        token: auth_token.to_string(),
        node_id,
        addr,
    };
    let mut last_err = anyhow::anyhow!("no Raft leader accepted add_learner");
    for caddr in controller_addrs {
        match pool.call(caddr, &req, Duration::from_secs(30)).await {
            Ok(RaftRpcResp::AdminOk(Ok(()))) => return Ok(()),
            Ok(RaftRpcResp::AdminOk(Err(e))) => {
                last_err = anyhow::anyhow!("controller {caddr} add_learner error: {e}");
            }
            Ok(RaftRpcResp::Unauthorized) => {
                anyhow::bail!("controller {caddr} rejected auth token (Unauthorized)");
            }
            Ok(_) => {
                last_err = anyhow::anyhow!("unexpected response from {caddr}");
            }
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// Calls `openraft::Raft::change_membership` against the current Raft leader among `controller_addrs`.
pub async fn raft_change_membership_rpc(
    controller_addrs: &[String],
    auth_token: &str,
    voters: BTreeSet<NodeId>,
    retain: bool,
) -> Result<()> {
    let pool = RpcConnPool::default();
    let req = RaftRpcReq::ChangeMembership {
        token: auth_token.to_string(),
        voters,
        retain,
    };
    let mut last_err = anyhow::anyhow!("no Raft leader accepted change_membership");
    for caddr in controller_addrs {
        match pool.call(caddr, &req, Duration::from_secs(30)).await {
            Ok(RaftRpcResp::AdminOk(Ok(()))) => return Ok(()),
            Ok(RaftRpcResp::AdminOk(Err(e))) => {
                last_err = anyhow::anyhow!("controller {caddr} change_membership error: {e}");
            }
            Ok(RaftRpcResp::Unauthorized) => {
                anyhow::bail!("controller {caddr} rejected auth token (Unauthorized)");
            }
            Ok(_) => {
                last_err = anyhow::anyhow!("unexpected response from {caddr}");
            }
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// Safely replaces a dead Raft controller online:
/// 1. Queries the current voter set from a healthy controller;
/// 2. Adds `add_id` (`add_addr`) as a learner and waits for log/snapshot catch-up;
/// 3. Atomically updates Raft voting membership to `(voters - {remove_id}) U {add_id}` with `retain=false`.
pub async fn raft_replace_controller_rpc(
    controller_addrs: &[String],
    auth_token: &str,
    add_id: NodeId,
    add_addr: String,
    remove_id: Option<NodeId>,
) -> Result<BTreeSet<NodeId>> {
    let pool = RpcConnPool::default();
    let mut voters: Option<BTreeSet<NodeId>> = None;
    let mut last_err = anyhow::anyhow!("no Raft controller reachable for GetMembership");
    for caddr in controller_addrs {
        let req = RaftRpcReq::GetMembership {
            token: auth_token.to_string(),
        };
        match pool.call(caddr, &req, Duration::from_secs(5)).await {
            Ok(RaftRpcResp::Membership(Ok(v))) => {
                voters = Some(v);
                break;
            }
            Ok(RaftRpcResp::Unauthorized) => {
                anyhow::bail!("controller {caddr} rejected auth token (Unauthorized)");
            }
            Ok(RaftRpcResp::Membership(Err(e))) => last_err = anyhow::anyhow!("{e}"),
            Ok(_) => last_err = anyhow::anyhow!("unexpected membership response from {caddr}"),
            Err(e) => last_err = e,
        }
    }
    let mut new_voters = voters.ok_or(last_err)?;
    raft_add_learner_rpc(controller_addrs, auth_token, add_id, add_addr).await?;
    new_voters.insert(add_id);
    if let Some(rem) = remove_id {
        new_voters.remove(&rem);
    }
    raft_change_membership_rpc(controller_addrs, auth_token, new_voters.clone(), false).await?;
    Ok(new_voters)
}
