#![allow(clippy::result_large_err)]

//! Bounded length-prefixed JSON-over-TCP RPC transport, persistent keep-alive
//! connection pool, and `openraft::RaftNetwork` implementation with shared-secret auth.

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, LogId, Raft};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::debug;

use crate::raft_meta::{MetaCommand, MetaResponse, MetaStateData, NodeId, TypeConfig};
use crate::raft_persistent::{HeartbeatTracker, RedbRaftStateMachine};

/// Mutual TLS (mTLS) configuration for internal Raft & controller RPC traffic.
/// Both peers verify each other's certificates against the trusted cluster CA.
#[derive(Clone)]
pub struct RaftMtlsConfig {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
    pub server_name: String,
}

impl std::fmt::Debug for RaftMtlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftMtlsConfig")
            .field("server_name", &self.server_name)
            .finish()
    }
}

/// Loads a mutual-TLS (`mTLS`) server acceptor + client connector from PEM files.
pub fn load_raft_mtls(
    cert_path: impl AsRef<Path>,
    key_path: impl AsRef<Path>,
    ca_path: impl AsRef<Path>,
    server_name: impl Into<String>,
) -> Result<RaftMtlsConfig> {
    let cert_p = cert_path.as_ref();
    let key_p = key_path.as_ref();
    let ca_p = ca_path.as_ref();

    let mut cert_reader = BufReader::new(
        File::open(cert_p)
            .with_context(|| format!("opening Raft TLS cert {}", cert_p.display()))?,
    );
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<std::result::Result<_, _>>()
        .context("parsing Raft TLS PEM certs")?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {}", cert_p.display());
    }

    let mut key_reader = BufReader::new(
        File::open(key_p).with_context(|| format!("opening Raft TLS key {}", key_p.display()))?,
    );
    let key = rustls_pemfile::private_key(&mut key_reader)
        .context("parsing Raft TLS private key")?
        .ok_or_else(|| anyhow::anyhow!("no private key found in {}", key_p.display()))?;

    let mut ca_reader = BufReader::new(
        File::open(ca_p).with_context(|| format!("opening Raft TLS CA {}", ca_p.display()))?,
    );
    let mut roots = RootCertStore::empty();
    for ca_cert in rustls_pemfile::certs(&mut ca_reader) {
        roots.add(ca_cert.context("parsing Raft CA cert")?)?;
    }
    if roots.is_empty() {
        anyhow::bail!("no CA certificates found in {}", ca_p.display());
    }

    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let client_verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), Arc::clone(&provider))
            .build()
            .context("building mTLS client verifier")?;

    let server_cfg = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs.clone(), key.clone_key())
        .context("building Raft mTLS ServerConfig")?;

    let client_cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_client_auth_cert(certs, key)
        .context("building Raft mTLS ClientConfig")?;

    let server_name = server_name.into();
    let _ = ServerName::try_from(server_name.clone())
        .map_err(|_| anyhow::anyhow!("invalid --raft-tls-server-name '{server_name}'"))?;

    Ok(RaftMtlsConfig {
        acceptor: TlsAcceptor::from(Arc::new(server_cfg)),
        connector: TlsConnector::from(Arc::new(client_cfg)),
        server_name,
    })
}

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
        #[serde(default)]
        known_last_applied: Option<LogId<NodeId>>,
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
    StateUnchanged,
    AdminOk(std::result::Result<(), String>),
    Membership(std::result::Result<BTreeSet<NodeId>, String>),
    Unauthorized,
}

async fn write_framed_json<S: AsyncWrite + Unpin, T: Serialize>(
    stream: &mut S,
    msg: &T,
) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    if payload.len() > MAX_RAFT_FRAME_BYTES {
        anyhow::bail!("raft RPC frame {} exceeds 16 MiB cap", payload.len());
    }
    let len = payload.len() as u32;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    Ok(())
}

async fn read_framed_json<S: AsyncRead + Unpin, T: for<'de> Deserialize<'de>>(
    stream: &mut S,
) -> Result<T> {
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
    serve_raft_rpc_inner(listener, raft, None, auth_token, heartbeats, None).await
}

/// Serves full internal Raft RPCs including read-only state snapshots for stateless Data Brokers.
pub async fn serve_raft_rpc_full(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    sm: RedbRaftStateMachine,
    auth_token: String,
    heartbeats: HeartbeatTracker,
) -> Result<()> {
    serve_raft_rpc_inner(listener, raft, Some(sm), auth_token, heartbeats, None).await
}

/// Serves full internal Raft RPCs over optional mutual TLS (`mTLS`).
pub async fn serve_raft_rpc_full_with_mtls(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    sm: RedbRaftStateMachine,
    auth_token: String,
    heartbeats: HeartbeatTracker,
    mtls: Option<RaftMtlsConfig>,
) -> Result<()> {
    serve_raft_rpc_inner(listener, raft, Some(sm), auth_token, heartbeats, mtls).await
}

enum RpcStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl RpcStream {
    async fn call(&mut self, req: &RaftRpcReq) -> Result<RaftRpcResp> {
        match self {
            RpcStream::Plain(s) => {
                write_framed_json(s, req).await?;
                read_framed_json(s).await
            }
            RpcStream::Tls(s) => {
                write_framed_json(s.as_mut(), req).await?;
                read_framed_json(s.as_mut()).await
            }
        }
    }
}

/// Lightweight persistent TCP/mTLS keep-alive pool for internal Raft & controller RPCs.
#[derive(Clone, Default)]
pub(crate) struct RpcConnPool {
    idle: Arc<std::sync::Mutex<HashMap<String, Vec<RpcStream>>>>,
    mtls: Option<RaftMtlsConfig>,
}

impl RpcConnPool {
    pub(crate) fn with_mtls(mtls: Option<RaftMtlsConfig>) -> Self {
        Self {
            idle: Arc::new(std::sync::Mutex::new(HashMap::new())),
            mtls,
        }
    }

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
            let attempt = tokio::time::timeout(timeout, stream.call(req)).await;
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
        }
        let tcp = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow::anyhow!("RPC connect timeout to {addr}"))??;
        let _ = tcp.set_nodelay(true);
        let mut stream = if let Some(ref mtls) = self.mtls {
            let sni = ServerName::try_from(mtls.server_name.clone())
                .map_err(|_| anyhow::anyhow!("invalid mTLS server name"))?;
            let tls = tokio::time::timeout(timeout, mtls.connector.connect(sni, tcp))
                .await
                .map_err(|_| anyhow::anyhow!("mTLS handshake timeout to {addr}"))??;
            RpcStream::Tls(Box::new(tls))
        } else {
            RpcStream::Plain(tcp)
        };
        let resp = tokio::time::timeout(timeout, stream.call(req))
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

    fn return_conn(&self, addr: &str, stream: RpcStream) {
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
    mtls: Option<RaftMtlsConfig>,
) -> Result<()> {
    loop {
        let (stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let raft = raft.clone();
        let sm = sm.clone();
        let expected_token = auth_token.clone();
        let hb = heartbeats.clone();
        let acceptor = mtls.as_ref().map(|m| m.acceptor.clone());
        tokio::spawn(async move {
            let res: Result<()> = if let Some(acceptor) = acceptor {
                match tokio::time::timeout(Duration::from_secs(5), acceptor.accept(stream)).await {
                    Ok(Ok(mut tls_stream)) => {
                        handle_raft_rpc_stream(&mut tls_stream, raft, sm, expected_token, hb).await
                    }
                    Ok(Err(e)) => Err(anyhow::anyhow!("mTLS handshake failed: {e}")),
                    Err(_) => Err(anyhow::anyhow!("mTLS handshake timed out")),
                }
            } else {
                let mut plain_stream = stream;
                handle_raft_rpc_stream(&mut plain_stream, raft, sm, expected_token, hb).await
            };
            if let Err(e) = res {
                debug!(%peer, error = %e, "raft RPC connection error");
            }
        });
    }
}

async fn handle_raft_rpc_stream<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    raft: Raft<TypeConfig>,
    sm: Option<RedbRaftStateMachine>,
    expected_token: String,
    hb: HeartbeatTracker,
) -> Result<()> {
    // Persistent keep-alive loop: serves multiple framed RPCs per connection
    // and exits cleanly on peer EOF or 60s idle timeout.
    loop {
        let req: RaftRpcReq =
            match tokio::time::timeout(Duration::from_secs(60), read_framed_json(stream)).await {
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
            RaftRpcReq::GetState {
                token,
                known_last_applied,
            } => {
                if !token_matches(&token, &expected_token) {
                    RaftRpcResp::Unauthorized
                } else if let Some(ref sm) = sm {
                    match sm.snapshot_data_if_changed(known_last_applied) {
                        Some(data) => RaftRpcResp::State(Ok(data)),
                        None => RaftRpcResp::StateUnchanged,
                    }
                } else {
                    RaftRpcResp::State(Err(
                        "state snapshots disabled on this Raft RPC listener".to_string()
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
        write_framed_json(stream, &resp).await?;
        if is_fatal {
            break;
        }
    }
    Ok(())
}

/// `openraft` TCP/mTLS network factory using bounded JSON frames + shared-secret auth.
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

    pub fn with_mtls(auth_token: impl Into<String>, mtls: Option<RaftMtlsConfig>) -> Self {
        Self {
            auth_token: auth_token.into(),
            pool: RpcConnPool::with_mtls(mtls),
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

/// Safely replaces a dead Raft controller online over plaintext TCP.
pub async fn raft_replace_controller_rpc(
    controller_addrs: &[String],
    auth_token: &str,
    add_id: NodeId,
    add_addr: String,
    remove_id: Option<NodeId>,
) -> Result<BTreeSet<NodeId>> {
    raft_replace_controller_rpc_with_mtls(
        controller_addrs,
        auth_token,
        add_id,
        add_addr,
        remove_id,
        None,
    )
    .await
}

/// Safely replaces a dead Raft controller online over optional mutual TLS (`mTLS`):
/// 1. Queries the current voter set from a healthy controller;
/// 2. Adds `add_id` (`add_addr`) as a learner and waits for log/snapshot catch-up;
/// 3. Atomically updates Raft voting membership to `(voters - {remove_id}) U {add_id}` with `retain=false`.
pub async fn raft_replace_controller_rpc_with_mtls(
    controller_addrs: &[String],
    auth_token: &str,
    add_id: NodeId,
    add_addr: String,
    remove_id: Option<NodeId>,
    mtls: Option<RaftMtlsConfig>,
) -> Result<BTreeSet<NodeId>> {
    let pool = RpcConnPool::with_mtls(mtls);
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

    let add_req = RaftRpcReq::AddLearner {
        token: auth_token.to_string(),
        node_id: add_id,
        addr: add_addr,
    };
    let mut added = false;
    let mut add_err = anyhow::anyhow!("no Raft leader accepted add_learner");
    for caddr in controller_addrs {
        match pool.call(caddr, &add_req, Duration::from_secs(30)).await {
            Ok(RaftRpcResp::AdminOk(Ok(()))) => {
                added = true;
                break;
            }
            Ok(RaftRpcResp::AdminOk(Err(e))) => {
                add_err = anyhow::anyhow!("controller {caddr} add_learner error: {e}");
            }
            Ok(RaftRpcResp::Unauthorized) => {
                anyhow::bail!("controller {caddr} rejected auth token (Unauthorized)");
            }
            Ok(_) => add_err = anyhow::anyhow!("unexpected response from {caddr}"),
            Err(e) => add_err = e,
        }
    }
    if !added {
        return Err(add_err);
    }

    new_voters.insert(add_id);
    if let Some(rem) = remove_id {
        new_voters.remove(&rem);
    }
    let cm_req = RaftRpcReq::ChangeMembership {
        token: auth_token.to_string(),
        voters: new_voters.clone(),
        retain: false,
    };
    let mut changed = false;
    let mut cm_err = anyhow::anyhow!("no Raft leader accepted change_membership");
    for caddr in controller_addrs {
        match pool.call(caddr, &cm_req, Duration::from_secs(30)).await {
            Ok(RaftRpcResp::AdminOk(Ok(()))) => {
                changed = true;
                break;
            }
            Ok(RaftRpcResp::AdminOk(Err(e))) => {
                cm_err = anyhow::anyhow!("controller {caddr} change_membership error: {e}");
            }
            Ok(RaftRpcResp::Unauthorized) => {
                anyhow::bail!("controller {caddr} rejected auth token (Unauthorized)");
            }
            Ok(_) => cm_err = anyhow::anyhow!("unexpected response from {caddr}"),
            Err(e) => cm_err = e,
        }
    }
    if !changed {
        return Err(cm_err);
    }
    Ok(new_voters)
}

#[cfg(test)]
mod mtls_tests {
    use super::*;
    use crate::raft_persistent::{RedbRaftLogStore, RedbRaftStateMachine};
    use openraft::Config;
    use std::process::Command;

    fn run_openssl(args: &[&str]) {
        let st = Command::new("openssl")
            .args(args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("openssl must be installed");
        assert!(st.success(), "openssl failed: {args:?}");
    }

    /// Proves internal Raft/Controller RPC mTLS enforces mutual certificate verification:
    ///   1. Plaintext client connecting to mTLS Raft port is rejected.
    ///   2. Rogue client with a certificate signed by an untrusted CA is rejected.
    ///   3. Valid mTLS client signed by the cluster CA succeeds on `GetMembership`.
    #[tokio::test]
    async fn raft_rpc_mtls_enforces_mutual_auth_and_rejects_rogue_ca() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "borges-raft-mtls-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir)?;

        // Generate Cluster CA + Node cert signed by Cluster CA.
        let ca_key = dir.join("ca.key");
        let ca_crt = dir.join("ca.crt");
        let node_key = dir.join("node.key");
        let node_csr = dir.join("node.csr");
        let node_crt = dir.join("node.crt");
        let ext = dir.join("ext.cnf");
        std::fs::write(
            &ext,
            "basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
        )?;
        run_openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_crt.to_str().unwrap(),
            "-subj",
            "/CN=borges-ca",
            "-days",
            "1",
        ]);
        run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            node_key.to_str().unwrap(),
            "-out",
            node_csr.to_str().unwrap(),
            "-subj",
            "/CN=localhost",
        ]);
        run_openssl(&[
            "x509",
            "-req",
            "-in",
            node_csr.to_str().unwrap(),
            "-CA",
            ca_crt.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            node_crt.to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            ext.to_str().unwrap(),
        ]);

        // Generate a Rogue CA + Rogue Client cert (NOT trusted by Cluster CA).
        let rogue_ca_key = dir.join("rogue-ca.key");
        let rogue_ca_crt = dir.join("rogue-ca.crt");
        let rogue_key = dir.join("rogue.key");
        let rogue_csr = dir.join("rogue.csr");
        let rogue_crt = dir.join("rogue.crt");
        run_openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            rogue_ca_key.to_str().unwrap(),
            "-out",
            rogue_ca_crt.to_str().unwrap(),
            "-subj",
            "/CN=rogue-ca",
            "-days",
            "1",
        ]);
        run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            rogue_key.to_str().unwrap(),
            "-out",
            rogue_csr.to_str().unwrap(),
            "-subj",
            "/CN=localhost",
        ]);
        run_openssl(&[
            "x509",
            "-req",
            "-in",
            rogue_csr.to_str().unwrap(),
            "-CA",
            rogue_ca_crt.to_str().unwrap(),
            "-CAkey",
            rogue_ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            rogue_crt.to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            ext.to_str().unwrap(),
        ]);

        let valid_mtls = load_raft_mtls(&node_crt, &node_key, &ca_crt, "localhost")?;
        // Rogue client trusts Cluster CA (so server handshake passes) but presents a rogue client cert!
        let rogue_mtls = load_raft_mtls(&rogue_crt, &rogue_key, &ca_crt, "localhost")?;

        let log_store = RedbRaftLogStore::open(dir.join("log.redb"))?;
        let sm = RedbRaftStateMachine::open(dir.join("sm.redb"))?;
        let cfg = Arc::new(Config::default().validate()?);
        let net = TcpRaftNetworkFactory::with_mtls("secret-tok", Some(valid_mtls.clone()));
        let raft = Raft::new(1, cfg, net, log_store, sm.clone()).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        raft.initialize(std::collections::BTreeMap::from([(
            1,
            BasicNode { addr: addr.clone() },
        )]))
        .await?;
        for _ in 0..50 {
            if raft
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .voter_ids()
                .any(|id| id == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let srv = tokio::spawn(serve_raft_rpc_full_with_mtls(
            listener,
            raft.clone(),
            sm,
            "secret-tok".into(),
            HeartbeatTracker::default(),
            Some(valid_mtls.clone()),
        ));

        let req = RaftRpcReq::GetMembership {
            token: "secret-tok".into(),
        };

        // 1. Plaintext RPC to mTLS port MUST fail.
        let plain_pool = RpcConnPool::default();
        assert!(
            plain_pool
                .call(&addr, &req, Duration::from_secs(2))
                .await
                .is_err(),
            "plaintext client must be rejected by mTLS Raft RPC server"
        );

        // 2. Rogue client cert (wrong CA) MUST fail mTLS verification.
        let rogue_pool = RpcConnPool::with_mtls(Some(rogue_mtls));
        assert!(
            rogue_pool
                .call(&addr, &req, Duration::from_secs(2))
                .await
                .is_err(),
            "rogue-CA client certificate must be rejected by mTLS Raft RPC server"
        );

        // 3. Valid mTLS client MUST succeed and return voter {1}!
        let valid_pool = RpcConnPool::with_mtls(Some(valid_mtls));
        let resp = valid_pool.call(&addr, &req, Duration::from_secs(2)).await?;
        match resp {
            RaftRpcResp::Membership(Ok(voters)) => assert!(voters.contains(&1)),
            other => panic!("expected Membership(Ok({{1}})), got {other:?}"),
        }

        srv.abort();
        let _ = raft.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
