//! Borges Kafka-compatible TCP broker server built on Tokio.

pub mod coordinator;
pub mod metrics;
pub mod security;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use anyhow::Result;
use borges_proto::{
    decode_request_header, encode_response, encode_response_with_capacity, try_split_frame_bounded,
};
use borges_storage::{ClusterMeta, StorageManager};
use bytes::{Bytes, BytesMut};
use coordinator::{GroupCoordinator, select_group_coordinator};
use futures::{FutureExt, StreamExt, stream::FuturesOrdered};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, BrokerId, CreatePartitionsRequest,
    CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse, DeleteGroupsRequest,
    DeleteGroupsResponse, DeleteTopicsRequest, DeleteTopicsResponse, DescribeClusterRequest,
    DescribeClusterResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    DescribeGroupsRequest, DescribeGroupsResponse, FetchRequest, FetchResponse,
    FindCoordinatorRequest, FindCoordinatorResponse, GroupId, HeartbeatRequest, HeartbeatResponse,
    IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse, InitProducerIdRequest,
    InitProducerIdResponse, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest,
    LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, OffsetCommitRequest,
    OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse, OffsetForLeaderEpochRequest,
    OffsetForLeaderEpochResponse, ProduceRequest, ProduceResponse, ProducerId,
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
    SyncGroupRequest, SyncGroupResponse, TopicName,
    api_versions_response::ApiVersion,
    create_partitions_response::CreatePartitionsTopicResult,
    create_topics_response::CreatableTopicResult,
    delete_groups_response::DeletableGroupResult,
    delete_topics_response::DeletableTopicResult,
    describe_cluster_response::DescribeClusterBroker,
    describe_configs_response::DescribeConfigsResult,
    describe_groups_response::{DescribedGroup, DescribedGroupMember},
    fetch_response::{FetchableTopicResponse, PartitionData as FetchPartitionData},
    find_coordinator_response::Coordinator,
    incremental_alter_configs_response::AlterConfigsResourceResponse,
    join_group_response::JoinGroupResponseMember,
    leave_group_response::MemberResponse,
    list_groups_response::ListedGroup,
    list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse},
    metadata_response::{MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic},
    offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic},
    offset_fetch_response::{
        OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
        OffsetFetchResponseTopic, OffsetFetchResponseTopics,
    },
    offset_for_leader_epoch_response::{EpochEndOffset, OffsetForLeaderTopicResult},
    produce_response::{PartitionProduceResponse, TopicProduceResponse},
};
use kafka_protocol::protocol::{Decodable, StrBytes};
use metrics::BrokerMetrics;
use security::SaslPlainAuth;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info};

/// Default maximum Kafka request frame size (64 MiB) to guard against length-prefix OOM.
pub const DEFAULT_MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum concurrent client TCP connections per broker.
pub const DEFAULT_MAX_CONNECTIONS: usize = 4096;

#[derive(Clone)]
pub struct BrokerConfig {
    pub listen_addr: SocketAddr,
    pub advertised_host: String,
    pub advertised_port: i32,
}

pub struct BorgesBroker {
    config: Arc<BrokerConfig>,
    storage: StorageManager,
    coordinator: GroupCoordinator,
    cluster: Option<Arc<dyn ClusterMeta>>,
    metrics: Arc<BrokerMetrics>,
    tls_acceptor: Option<TlsAcceptor>,
    sasl_auth: Option<SaslPlainAuth>,
    max_connections: usize,
    max_request_bytes: usize,
}

impl BorgesBroker {
    pub fn new(config: BrokerConfig, storage: StorageManager) -> Self {
        Self {
            config: Arc::new(config),
            storage,
            coordinator: GroupCoordinator::new(),
            cluster: None,
            metrics: Arc::new(BrokerMetrics::default()),
            tls_acceptor: None,
            sasl_auth: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
        }
    }

    pub fn with_cluster(mut self, cluster: Arc<dyn ClusterMeta>) -> Self {
        self.cluster = Some(cluster);
        self
    }

    pub fn with_tls(mut self, acceptor: TlsAcceptor) -> Self {
        self.tls_acceptor = Some(acceptor);
        self
    }

    pub fn with_sasl_plain(mut self, auth: SaslPlainAuth) -> Self {
        self.sasl_auth = Some(auth);
        self
    }

    pub fn with_limits(mut self, max_connections: usize, max_request_bytes: usize) -> Self {
        self.max_connections = max_connections.max(1);
        self.max_request_bytes = max_request_bytes.max(1024);
        self
    }

    pub fn metrics(&self) -> Arc<BrokerMetrics> {
        Arc::clone(&self.metrics)
    }

    pub async fn serve(self, listener: TcpListener) -> Result<()> {
        info!(
            addr = %listener.local_addr()?,
            wal = self.storage.wal_backend_name(),
            tls = self.tls_acceptor.is_some(),
            sasl = self.sasl_auth.is_some(),
            max_connections = self.max_connections,
            max_request_bytes = self.max_request_bytes,
            "Borges broker listening"
        );
        let conn_sem = Arc::new(Semaphore::new(self.max_connections));
        loop {
            let (socket, peer) = listener.accept().await?;
            let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                debug!(%peer, max = self.max_connections, "rejecting connection: max_connections reached");
                drop(socket);
                continue;
            };
            let _ = socket.set_nodelay(true);
            let storage = self.storage.clone();
            let config = Arc::clone(&self.config);
            let coordinator = self.coordinator.clone();
            let cluster = self.cluster.clone();
            let metrics = Arc::clone(&self.metrics);
            let tls_acceptor = self.tls_acceptor.clone();
            let sasl_auth = self.sasl_auth.clone();
            let max_request_bytes = self.max_request_bytes;
            tokio::spawn(async move {
                let _permit = permit;
                let res = if let Some(acceptor) = tls_acceptor {
                    match acceptor.accept(socket).await {
                        Ok(tls_stream) => {
                            handle_connection(
                                tls_stream,
                                config,
                                storage,
                                coordinator,
                                cluster,
                                metrics,
                                sasl_auth,
                                max_request_bytes,
                            )
                            .await
                        }
                        Err(e) => Err(anyhow::anyhow!("TLS handshake failed: {e}")),
                    }
                } else {
                    handle_connection(
                        socket,
                        config,
                        storage,
                        coordinator,
                        cluster,
                        metrics,
                        sasl_auth,
                        max_request_bytes,
                    )
                    .await
                };
                if let Err(e) = res {
                    debug!(%peer, error = %e, "connection closed");
                }
            });
        }
    }
}

struct ActiveConnGuard(Arc<BrokerMetrics>);
impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        self.0.active_connections.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Handles a single Kafka connection (plain TCP or TLS) with zero-spawn in-connection
/// pipelining, bounded frame size protection, and optional SASL/PLAIN authentication.
#[allow(clippy::too_many_arguments)]
async fn handle_connection<S>(
    socket: S,
    config: Arc<BrokerConfig>,
    storage: StorageManager,
    coordinator: GroupCoordinator,
    cluster: Option<Arc<dyn ClusterMeta>>,
    metrics: Arc<BrokerMetrics>,
    sasl_auth: Option<SaslPlainAuth>,
    max_request_bytes: usize,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    metrics.active_connections.fetch_add(1, Ordering::Relaxed);
    let _conn_guard = ActiveConnGuard(Arc::clone(&metrics));
    const MAX_IN_FLIGHT: usize = 16;
    let (mut reader, mut writer) = tokio::io::split(socket);
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut coalesced = BytesMut::with_capacity(64 * 1024);
    let mut in_flight = FuturesOrdered::new();
    let mut eof = false;
    let mut authenticated = sasl_auth.is_none();
    let mut is_admin = sasl_auth.is_none();

    loop {
        while in_flight.len() < MAX_IN_FLIGHT
            && let Some(mut frame) = try_split_frame_bounded(&mut read_buf, max_request_bytes)?
        {
            let (api_key, header) = decode_request_header(&mut frame)?;
            if !authenticated {
                match api_key {
                    ApiKey::ApiVersions => {}
                    ApiKey::SaslHandshake => {
                        let req =
                            SaslHandshakeRequest::decode(&mut frame, header.request_api_version)?;
                        let code = if req.mechanism.as_str() == "PLAIN" {
                            0
                        } else {
                            33 // UNSUPPORTED_SASL_MECHANISM
                        };
                        let resp = SaslHandshakeResponse::default()
                            .with_error_code(code)
                            .with_mechanisms(vec![StrBytes::from_static_str("PLAIN")]);
                        let wire = encode_response(
                            header.correlation_id,
                            header.request_api_version,
                            &resp,
                        )?;
                        writer.write_all(&wire).await?;
                        continue;
                    }
                    ApiKey::SaslAuthenticate => {
                        let req = SaslAuthenticateRequest::decode(
                            &mut frame,
                            header.request_api_version,
                        )?;
                        let verified_user = sasl_auth
                            .as_ref()
                            .and_then(|a| a.verify_plain(&req.auth_bytes));
                        let ok = verified_user.is_some();
                        let (code, err_msg) = if let Some(ref user) = verified_user {
                            authenticated = true;
                            is_admin = sasl_auth
                                .as_ref()
                                .is_none_or(|a| a.is_admin(Some(user.as_str())));
                            (0, None)
                        } else {
                            (
                                58, // SASL_AUTHENTICATION_FAILED
                                Some(StrBytes::from_static_str(
                                    "SASL/PLAIN authentication failed",
                                )),
                            )
                        };
                        let resp = SaslAuthenticateResponse::default()
                            .with_error_code(code)
                            .with_error_message(err_msg);
                        let wire = encode_response(
                            header.correlation_id,
                            header.request_api_version,
                            &resp,
                        )?;
                        writer.write_all(&wire).await?;
                        if !ok {
                            anyhow::bail!("SASL/PLAIN authentication failed");
                        }
                        continue;
                    }
                    other => {
                        anyhow::bail!("rejecting unauthenticated Kafka request {other:?}");
                    }
                }
            }
            in_flight.push_back(dispatch_request_owned(
                api_key,
                header.request_api_version,
                header.correlation_id,
                frame,
                Arc::clone(&config),
                storage.clone(),
                coordinator.clone(),
                cluster.clone(),
                Arc::clone(&metrics),
                is_admin,
            ));
        }

        if eof && in_flight.is_empty() {
            break;
        }

        tokio::select! {
            biased;

            Some(res) = in_flight.next(), if !in_flight.is_empty() => {
                let first = res?;
                // Coalesce any additional already-completed FIFO responses into a single
                // TCP write syscall; zero copy when only one response is ready.
                if let Some(Some(second_res)) = in_flight.next().now_or_never() {
                    coalesced.clear();
                    coalesced.extend_from_slice(&first);
                    coalesced.extend_from_slice(&second_res?);
                    while let Some(Some(next_res)) = in_flight.next().now_or_never() {
                        coalesced.extend_from_slice(&next_res?);
                    }
                    writer.write_all(&coalesced).await?;
                } else {
                    writer.write_all(&first).await?;
                }
            }

            read_res = reader.read_buf(&mut read_buf), if !eof && in_flight.len() < MAX_IN_FLIGHT => {
                if read_res? == 0 {
                    eof = true;
                }
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_request_owned(
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    mut body: Bytes,
    config: Arc<BrokerConfig>,
    storage: StorageManager,
    coordinator: GroupCoordinator,
    cluster: Option<Arc<dyn ClusterMeta>>,
    metrics: Arc<BrokerMetrics>,
    is_admin: bool,
) -> Result<Bytes> {
    let body_len = body.len() as u64;
    let started = std::time::Instant::now();
    let res = dispatch_request(
        api_key,
        api_version,
        correlation_id,
        &mut body,
        &config,
        &storage,
        &coordinator,
        cluster.as_deref(),
        is_admin,
    )
    .await;
    let elapsed = started.elapsed();
    match api_key {
        ApiKey::Produce => {
            metrics.produce_latency.observe(elapsed);
            metrics
                .produce_requests_total
                .fetch_add(1, Ordering::Relaxed);
            metrics
                .produce_bytes_total
                .fetch_add(body_len, Ordering::Relaxed);
            if res.is_err() {
                metrics.produce_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        ApiKey::Fetch => {
            metrics.fetch_latency.observe(elapsed);
            metrics.fetch_requests_total.fetch_add(1, Ordering::Relaxed);
            match &res {
                Ok(out) => {
                    metrics
                        .fetch_bytes_total
                        .fetch_add(out.len() as u64, Ordering::Relaxed);
                }
                Err(_) => {
                    metrics.fetch_errors_total.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        _ => {}
    }
    res
}

/// Checks whether this broker is currently the valid leased leader for `(topic, partition)`.
fn is_partition_leader(cluster: Option<&dyn ClusterMeta>, topic: &str, pid: i32) -> bool {
    let Some(c) = cluster else {
        return true;
    };
    if !c.is_local_lease_valid() {
        return false;
    }
    let meta = c.partition_meta(topic, pid);
    meta.leader_id.is_none() || meta.leader_id == Some(c.broker_id())
}

/// Maps internal storage/protocol Produce errors to standard Kafka protocol error codes.
fn produce_error_code(e: &anyhow::Error) -> i16 {
    let msg = e.to_string();
    if msg.contains("OUT_OF_ORDER_SEQUENCE_NUMBER") {
        45 // OUT_OF_ORDER_SEQUENCE_NUMBER
    } else if msg.contains("INVALID_PRODUCER_EPOCH") {
        47 // INVALID_PRODUCER_EPOCH
    } else if msg.contains("unsupported compression codec") {
        76 // UNSUPPORTED_COMPRESSION_TYPE
    } else if msg.contains("decompressed payload exceeds")
        || msg.contains("MESSAGE_TOO_LARGE")
        || msg.contains("RECORD_TOO_LARGE")
    {
        10 // MESSAGE_TOO_LARGE (non-retriable; prevents infinite retry storms)
    } else if msg.contains("stale lease epoch")
        || msg.contains("StaleLeaseEpoch")
        || msg.contains("not leader")
    {
        6 // NOT_LEADER_OR_FOLLOWER (retriable + triggers Metadata refresh)
    } else if msg.contains("S3 PUT failed")
        || msg.contains("ForwardToLeader")
        || msg.contains("no Raft")
        || msg.contains("timeout")
        || msg.contains("RPC")
        || msg.contains("raft")
        || msg.contains("closed")
    {
        7 // REQUEST_TIMED_OUT (retriable across transient S3/Raft faults)
    } else {
        -1 // UNKNOWN_SERVER_ERROR
    }
}

/// Checks whether this broker is currently the valid Rendezvous coordinator for `group_id`.
fn is_group_coordinator(cluster: Option<&dyn ClusterMeta>, group_id: &str) -> bool {
    let Some(c) = cluster else {
        return true;
    };
    if !c.is_local_lease_valid() {
        return false;
    }
    let alive = c.list_alive_brokers();
    select_group_coordinator(group_id, &alive).is_some_and(|b| b.broker_id == c.broker_id())
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_request(
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    body: &mut Bytes,
    config: &BrokerConfig,
    storage: &StorageManager,
    coordinator: &GroupCoordinator,
    cluster: Option<&dyn ClusterMeta>,
    is_admin: bool,
) -> Result<Bytes> {
    match api_key {
        ApiKey::ApiVersions => {
            // Per KIP-511, if a client probes with an unsupported ApiVersions version (e.g. v4+),
            // reply with v0 + UNSUPPORTED_VERSION (35) and our supported api_keys so the client
            // immediately negotiates down to v3 without closing the connection.
            let unsupported = !(0..=3).contains(&api_version);
            if !unsupported {
                let _req = ApiVersionsRequest::decode(body, api_version)?;
            }
            let resp_version = if unsupported { 0 } else { api_version };
            let mut resp =
                ApiVersionsResponse::default().with_error_code(if unsupported { 35 } else { 0 });
            resp.api_keys = vec![
                ApiVersion::default()
                    .with_api_key(ApiKey::Produce as i16)
                    .with_min_version(0)
                    .with_max_version(9),
                ApiVersion::default()
                    .with_api_key(ApiKey::Fetch as i16)
                    .with_min_version(0)
                    .with_max_version(12),
                ApiVersion::default()
                    .with_api_key(ApiKey::ListOffsets as i16)
                    .with_min_version(0)
                    .with_max_version(7),
                ApiVersion::default()
                    .with_api_key(ApiKey::Metadata as i16)
                    .with_min_version(0)
                    .with_max_version(12),
                ApiVersion::default()
                    .with_api_key(ApiKey::ApiVersions as i16)
                    .with_min_version(0)
                    .with_max_version(3),
                ApiVersion::default()
                    .with_api_key(ApiKey::CreateTopics as i16)
                    .with_min_version(0)
                    .with_max_version(7),
                ApiVersion::default()
                    .with_api_key(ApiKey::DeleteTopics as i16)
                    .with_min_version(0)
                    .with_max_version(6),
                ApiVersion::default()
                    .with_api_key(ApiKey::DescribeGroups as i16)
                    .with_min_version(0)
                    .with_max_version(5),
                ApiVersion::default()
                    .with_api_key(ApiKey::ListGroups as i16)
                    .with_min_version(0)
                    .with_max_version(5),
                ApiVersion::default()
                    .with_api_key(ApiKey::DeleteGroups as i16)
                    .with_min_version(0)
                    .with_max_version(2),
                ApiVersion::default()
                    .with_api_key(ApiKey::OffsetForLeaderEpoch as i16)
                    .with_min_version(2)
                    .with_max_version(4),
                ApiVersion::default()
                    .with_api_key(ApiKey::DescribeCluster as i16)
                    .with_min_version(0)
                    .with_max_version(1),
                ApiVersion::default()
                    .with_api_key(ApiKey::CreatePartitions as i16)
                    .with_min_version(0)
                    .with_max_version(3),
                ApiVersion::default()
                    .with_api_key(ApiKey::IncrementalAlterConfigs as i16)
                    .with_min_version(0)
                    .with_max_version(1),
                ApiVersion::default()
                    .with_api_key(ApiKey::SaslHandshake as i16)
                    .with_min_version(0)
                    .with_max_version(1),
                ApiVersion::default()
                    .with_api_key(ApiKey::SaslAuthenticate as i16)
                    .with_min_version(0)
                    .with_max_version(2),
                ApiVersion::default()
                    .with_api_key(ApiKey::OffsetCommit as i16)
                    .with_min_version(0)
                    .with_max_version(8),
                ApiVersion::default()
                    .with_api_key(ApiKey::OffsetFetch as i16)
                    .with_min_version(0)
                    .with_max_version(8),
                ApiVersion::default()
                    .with_api_key(ApiKey::FindCoordinator as i16)
                    .with_min_version(0)
                    .with_max_version(4),
                ApiVersion::default()
                    .with_api_key(ApiKey::JoinGroup as i16)
                    .with_min_version(0)
                    .with_max_version(9),
                ApiVersion::default()
                    .with_api_key(ApiKey::Heartbeat as i16)
                    .with_min_version(0)
                    .with_max_version(4),
                ApiVersion::default()
                    .with_api_key(ApiKey::LeaveGroup as i16)
                    .with_min_version(0)
                    .with_max_version(5),
                ApiVersion::default()
                    .with_api_key(ApiKey::SyncGroup as i16)
                    .with_min_version(0)
                    .with_max_version(5),
                ApiVersion::default()
                    .with_api_key(ApiKey::InitProducerId as i16)
                    .with_min_version(0)
                    .with_max_version(5),
                ApiVersion::default()
                    .with_api_key(ApiKey::DescribeConfigs as i16)
                    .with_min_version(0)
                    .with_max_version(4),
            ];
            Ok(encode_response(correlation_id, resp_version, &resp)?)
        }
        ApiKey::InitProducerId => {
            static BOOT_NONCE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
            static NEXT_PRODUCER_SEQ: AtomicI64 = AtomicI64::new(1);
            let req = InitProducerIdRequest::decode(body, api_version)?;
            let pid = if req.producer_id.0 >= 0 {
                req.producer_id.0
            } else {
                // Globally unique positive 63-bit ProducerId across all brokers & restarts:
                // [broker_id:11b][boot_nonce:32b][local_seq:20b] — zero Raft RPC overhead
                // and prevents cross-broker/post-restart `producer_id=1` collisions in dedup.
                let broker_bits = (cluster.map_or(0, |c| c.broker_id()) as u64) & 0x7FF;
                let nonce_bits = *BOOT_NONCE.get_or_init(|| {
                    let nanos = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0u64, |d| d.as_nanos() as u64);
                    let pid_u = std::process::id() as u64;
                    (nanos ^ pid_u.rotate_left(17)) & 0xFFFF_FFFF
                });
                let seq_bits =
                    (NEXT_PRODUCER_SEQ.fetch_add(1, Ordering::Relaxed) as u64) & 0xF_FFFF;
                let id =
                    ((broker_bits << 52) | (nonce_bits << 20) | seq_bits) & 0x7FFF_FFFF_FFFF_FFFF;
                id.max(1) as i64
            };
            let epoch = if req.producer_epoch >= 0 {
                req.producer_epoch.saturating_add(1)
            } else {
                0
            };
            let resp = InitProducerIdResponse::default()
                .with_error_code(0)
                .with_producer_id(ProducerId(pid))
                .with_producer_epoch(epoch);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::DescribeConfigs => {
            let req = DescribeConfigsRequest::decode(body, api_version)?;
            let results = req
                .resources
                .into_iter()
                .map(|r| {
                    let mut configs = Vec::new();
                    if r.resource_type == 2 {
                        let tname = r.resource_name.to_string();
                        let cfg = storage
                            .meta_store()
                            .and_then(|m| m.get_topic_config(&tname).ok())
                            .unwrap_or_default();
                        let pairs = [
                            ("retention.ms", cfg.retention_ms.to_string()),
                            ("retention.bytes", cfg.retention_bytes.to_string()),
                            ("max.message.bytes", cfg.max_message_bytes.to_string()),
                            ("cleanup.policy", cfg.cleanup_policy),
                        ];
                        for (k, v) in pairs {
                            let requested = r.configuration_keys.as_ref().is_none_or(|keys| {
                                keys.is_empty() || keys.iter().any(|rk| rk.as_str() == k)
                            });
                            if requested {
                                configs.push(
                                    kafka_protocol::messages::describe_configs_response::DescribeConfigsResourceResult::default()
                                        .with_name(StrBytes::from_static_str(k))
                                        .with_value(Some(StrBytes::from_string(v))),
                                );
                            }
                        }
                    }
                    DescribeConfigsResult::default()
                        .with_error_code(0)
                        .with_resource_type(r.resource_type)
                        .with_resource_name(r.resource_name)
                        .with_configs(configs)
                })
                .collect();
            let resp = DescribeConfigsResponse::default().with_results(results);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::Metadata => {
            let req = MetadataRequest::decode(body, api_version)?;
            let brokers = if let Some(c) = cluster {
                let alive = c.list_alive_brokers();
                if alive.is_empty() {
                    vec![
                        MetadataResponseBroker::default()
                            .with_node_id(BrokerId(c.broker_id()))
                            .with_host(StrBytes::from_string(config.advertised_host.clone()))
                            .with_port(config.advertised_port),
                    ]
                } else {
                    alive
                        .into_iter()
                        .map(|b| {
                            MetadataResponseBroker::default()
                                .with_node_id(BrokerId(b.broker_id))
                                .with_host(StrBytes::from_string(b.advertised_host))
                                .with_port(b.advertised_port)
                        })
                        .collect()
                }
            } else {
                vec![
                    MetadataResponseBroker::default()
                        .with_node_id(BrokerId(0))
                        .with_host(StrBytes::from_string(config.advertised_host.clone()))
                        .with_port(config.advertised_port),
                ]
            };
            let controller_id = brokers.first().map_or(BrokerId(0), |b| b.node_id);
            let mut resp = MetadataResponse::default()
                .with_controller_id(controller_id)
                .with_brokers(brokers);

            let requested_topics: Vec<String> = match req.topics {
                Some(topics) if !topics.is_empty() => topics
                    .into_iter()
                    .filter_map(|t| t.name.map(|n| n.to_string()))
                    .collect(),
                _ => {
                    let mut all: Vec<String> = storage
                        .list_topics()
                        .await
                        .into_iter()
                        .map(|(n, _)| n)
                        .collect();
                    if !all.iter().any(|n| n == "__consumer_offsets") {
                        all.push("__consumer_offsets".to_string());
                    }
                    all
                }
            };

            let mut topic_resps = Vec::with_capacity(requested_topics.len());
            let existing_topics: std::collections::HashMap<String, usize> =
                storage.list_topics().await.into_iter().collect();
            for name in requested_topics {
                let is_internal = name == "__consumer_offsets" || name == "__transaction_state";
                let part_count = match existing_topics.get(&name).copied() {
                    Some(c) => c,
                    None if name == "__consumer_offsets" => 1,
                    None if req.allow_auto_topic_creation && cluster.is_none() => {
                        let _ = storage.get_or_create_partition(&name, 0).await;
                        1
                    }
                    None => {
                        topic_resps.push(
                            MetadataResponseTopic::default()
                                .with_error_code(3) // UNKNOWN_TOPIC_OR_PARTITION
                                .with_name(Some(TopicName(StrBytes::from_string(name))))
                                .with_is_internal(is_internal),
                        );
                        continue;
                    }
                };
                let partitions = (0..part_count as i32)
                    .map(|pid| {
                        if let Some(c) = cluster {
                            if !c.is_local_lease_valid() {
                                return MetadataResponsePartition::default()
                                    .with_error_code(5) // LEADER_NOT_AVAILABLE
                                    .with_partition_index(pid)
                                    .with_leader_id(BrokerId(-1));
                            }
                            let pm = c.partition_meta(&name, pid);
                            match pm.leader_id {
                                Some(lid) => MetadataResponsePartition::default()
                                    .with_error_code(0)
                                    .with_partition_index(pid)
                                    .with_leader_id(BrokerId(lid))
                                    .with_leader_epoch(pm.lease_epoch as i32)
                                    .with_replica_nodes(vec![BrokerId(lid)])
                                    .with_isr_nodes(vec![BrokerId(lid)]),
                                None => MetadataResponsePartition::default()
                                    .with_error_code(5) // LEADER_NOT_AVAILABLE
                                    .with_partition_index(pid)
                                    .with_leader_id(BrokerId(-1)),
                            }
                        } else {
                            MetadataResponsePartition::default()
                                .with_error_code(0)
                                .with_partition_index(pid)
                                .with_leader_id(BrokerId(0))
                                .with_replica_nodes(vec![BrokerId(0)])
                                .with_isr_nodes(vec![BrokerId(0)])
                        }
                    })
                    .collect();
                topic_resps.push(
                    MetadataResponseTopic::default()
                        .with_error_code(0)
                        .with_name(Some(TopicName(StrBytes::from_string(name))))
                        .with_is_internal(is_internal)
                        .with_partitions(partitions),
                );
            }
            resp.topics = topic_resps;
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::CreateTopics => {
            let req = CreateTopicsRequest::decode(body, api_version)?;
            let mut results = Vec::with_capacity(req.topics.len());
            for t in req.topics {
                let name = t.name.to_string();
                if !is_admin {
                    results.push(
                        CreatableTopicResult::default()
                            .with_name(TopicName(StrBytes::from_string(name)))
                            .with_error_code(31), // CLUSTER_AUTHORIZATION_FAILED
                    );
                    continue;
                }
                let num_parts = if t.num_partitions > 0 {
                    t.num_partitions
                } else {
                    1
                };
                storage.create_topic(name.clone(), num_parts).await;
                results.push(
                    CreatableTopicResult::default()
                        .with_name(TopicName(StrBytes::from_string(name)))
                        .with_error_code(0)
                        .with_num_partitions(num_parts)
                        .with_replication_factor(1),
                );
            }
            let resp = CreateTopicsResponse::default().with_topics(results);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::DeleteTopics => {
            let req = DeleteTopicsRequest::decode(body, api_version)?;
            let mut names: Vec<String> =
                req.topic_names.into_iter().map(|t| t.to_string()).collect();
            for state in req.topics {
                if let Some(n) = state.name {
                    names.push(n.to_string());
                }
            }
            let mut results = Vec::with_capacity(names.len());
            for name in names {
                if !is_admin {
                    results.push(
                        DeletableTopicResult::default()
                            .with_name(Some(TopicName(StrBytes::from_string(name))))
                            .with_error_code(31), // CLUSTER_AUTHORIZATION_FAILED
                    );
                    continue;
                }
                let existed = storage
                    .delete_topic(&name, std::time::Duration::from_secs(300))
                    .await;
                results.push(
                    DeletableTopicResult::default()
                        .with_name(Some(TopicName(StrBytes::from_string(name))))
                        .with_error_code(if existed { 0 } else { 3 }), // UNKNOWN_TOPIC_OR_PARTITION
                );
            }
            let resp = DeleteTopicsResponse::default().with_responses(results);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::ListGroups => {
            let _req = ListGroupsRequest::decode(body, api_version)?;
            let groups = coordinator.list_groups().await;
            let listed = groups
                .into_iter()
                .map(|(gid, state)| {
                    ListedGroup::default()
                        .with_group_id(GroupId(StrBytes::from_string(gid)))
                        .with_protocol_type(StrBytes::from_static_str("consumer"))
                        .with_group_state(StrBytes::from_string(state))
                })
                .collect();
            let resp = ListGroupsResponse::default()
                .with_error_code(0)
                .with_groups(listed);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::DescribeGroups => {
            let req = DescribeGroupsRequest::decode(body, api_version)?;
            let mut described = Vec::with_capacity(req.groups.len());
            for gid in req.groups {
                let gid_str = gid.as_str();
                if !is_group_coordinator(cluster, gid_str) {
                    coordinator.evict_group(gid_str).await;
                    described.push(
                        DescribedGroup::default()
                            .with_group_id(gid)
                            .with_error_code(16), // NOT_COORDINATOR
                    );
                    continue;
                }
                match coordinator.describe_group(gid_str).await {
                    Some((state, proto, members)) => {
                        let out_members = members
                            .into_iter()
                            .map(|m| {
                                DescribedGroupMember::default()
                                    .with_member_id(StrBytes::from_string(m.member_id))
                                    .with_member_metadata(m.protocol_metadata)
                                    .with_member_assignment(m.assignment)
                            })
                            .collect();
                        described.push(
                            DescribedGroup::default()
                                .with_group_id(gid)
                                .with_error_code(0)
                                .with_group_state(StrBytes::from_string(state))
                                .with_protocol_type(StrBytes::from_static_str("consumer"))
                                .with_protocol_data(StrBytes::from_string(proto))
                                .with_members(out_members),
                        );
                    }
                    None => {
                        described.push(
                            DescribedGroup::default()
                                .with_group_id(gid)
                                .with_error_code(0)
                                .with_group_state(StrBytes::from_static_str("Dead")),
                        );
                    }
                }
            }
            let resp = DescribeGroupsResponse::default().with_groups(described);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::DeleteGroups => {
            let req = DeleteGroupsRequest::decode(body, api_version)?;
            let mut results = Vec::with_capacity(req.groups_names.len());
            for gid in req.groups_names {
                if !is_admin {
                    results.push(
                        DeletableGroupResult::default()
                            .with_group_id(gid)
                            .with_error_code(31), // CLUSTER_AUTHORIZATION_FAILED
                    );
                    continue;
                }
                let gid_str = gid.as_str();
                if !is_group_coordinator(cluster, gid_str) {
                    coordinator.evict_group(gid_str).await;
                    results.push(
                        DeletableGroupResult::default()
                            .with_group_id(gid)
                            .with_error_code(16), // NOT_COORDINATOR
                    );
                    continue;
                }
                let error_code = coordinator.delete_group(gid_str).await;
                results.push(
                    DeletableGroupResult::default()
                        .with_group_id(gid)
                        .with_error_code(error_code),
                );
            }
            let resp = DeleteGroupsResponse::default().with_results(results);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::Produce => {
            let req = ProduceRequest::decode(body, api_version)?;
            let single_partition =
                req.topic_data.len() == 1 && req.topic_data[0].partition_data.len() == 1;
            let mut topic_resps = Vec::with_capacity(req.topic_data.len());
            if single_partition {
                let topic = req.topic_data.into_iter().next().unwrap();
                let topic_name = topic.name.to_string();
                let part = topic.partition_data.into_iter().next().unwrap();
                let pid = part.index;
                let raw = part.records.unwrap_or_default();
                let part_resp = if !is_partition_leader(cluster, &topic_name, pid) {
                    PartitionProduceResponse::default()
                        .with_index(pid)
                        .with_error_code(6) // NOT_LEADER_OR_FOLLOWER
                } else {
                    match storage.get_or_create_partition(&topic_name, pid).await {
                        Some(handle) => match handle.produce(raw).await {
                            Ok(res) => PartitionProduceResponse::default()
                                .with_index(pid)
                                .with_error_code(0)
                                .with_base_offset(res.base_offset),
                            Err(e) => {
                                let code = produce_error_code(&e);
                                error!(topic = %topic_name, partition = pid, error = %e, code, "produce failed");
                                PartitionProduceResponse::default()
                                    .with_index(pid)
                                    .with_error_code(code)
                            }
                        },
                        None => PartitionProduceResponse::default()
                            .with_index(pid)
                            .with_error_code(3), // UNKNOWN_TOPIC_OR_PARTITION
                    }
                };
                topic_resps.push(
                    TopicProduceResponse::default()
                        .with_name(TopicName(StrBytes::from_string(topic_name)))
                        .with_partition_responses(vec![part_resp]),
                );
            } else {
                // Multi-partition fan-out: execute all partition produces concurrently
                // across WAL shards instead of serializing 1 partition at a time.
                let topic_futs = req.topic_data.into_iter().map(|topic| async move {
                    let topic_name = topic.name.to_string();
                    let part_futs = topic.partition_data.into_iter().map(|part| {
                        let tname = topic_name.as_str();
                        async move {
                            let pid = part.index;
                            let raw = part.records.unwrap_or_default();
                            if !is_partition_leader(cluster, tname, pid) {
                                return PartitionProduceResponse::default()
                                    .with_index(pid)
                                    .with_error_code(6); // NOT_LEADER_OR_FOLLOWER
                            }
                            match storage.get_or_create_partition(tname, pid).await {
                                Some(handle) => match handle.produce(raw).await {
                                    Ok(res) => PartitionProduceResponse::default()
                                        .with_index(pid)
                                        .with_error_code(0)
                                        .with_base_offset(res.base_offset),
                                    Err(e) => {
                                        error!(topic = %tname, partition = pid, error = %e, "produce failed");
                                        PartitionProduceResponse::default()
                                            .with_index(pid)
                                            .with_error_code(-1)
                                    }
                                },
                                None => PartitionProduceResponse::default()
                                    .with_index(pid)
                                    .with_error_code(3),
                            }
                        }
                    });
                    let part_resps = futures::future::join_all(part_futs).await;
                    TopicProduceResponse::default()
                        .with_name(TopicName(StrBytes::from_string(topic_name)))
                        .with_partition_responses(part_resps)
                });
                topic_resps = futures::future::join_all(topic_futs).await;
            }
            let resp = ProduceResponse::default().with_responses(topic_resps);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::Fetch => {
            let req = FetchRequest::decode(body, api_version)?;
            let max_bytes = if req.max_bytes > 0 {
                req.max_bytes as usize
            } else {
                1024 * 1024
            };
            // Clamp long-poll wait to [0, 30_000] ms; `min_bytes <= 0` returns immediately.
            let max_wait_ms = req.max_wait_ms.clamp(0, 30_000) as u64;
            let want_long_poll = max_wait_ms > 0 && req.min_bytes > 0;
            let single_partition = req.topics.len() == 1 && req.topics[0].partitions.len() == 1;
            let mut total_records_bytes = 0usize;
            let topic_resps = if single_partition {
                let topic = req.topics.into_iter().next().unwrap();
                let topic_name = topic.topic.to_string();
                let part = topic.partitions.into_iter().next().unwrap();
                let pid = part.partition;
                let p_max = if part.partition_max_bytes > 0 {
                    (part.partition_max_bytes as usize).min(max_bytes)
                } else {
                    max_bytes
                };
                let part_resp = if !is_partition_leader(cluster, &topic_name, pid) {
                    FetchPartitionData::default()
                        .with_partition_index(pid)
                        .with_error_code(6) // NOT_LEADER_OR_FOLLOWER
                } else {
                    match storage.get_or_create_partition(&topic_name, pid).await {
                        Some(handle) => {
                            let cur_hwm = handle.high_watermark();
                            if part.fetch_offset > cur_hwm {
                                FetchPartitionData::default()
                                    .with_partition_index(pid)
                                    .with_error_code(1) // OFFSET_OUT_OF_RANGE
                                    .with_high_watermark(cur_hwm)
                                    .with_last_stable_offset(cur_hwm)
                            } else {
                                // Race-free long-poll via watch::Receiver: only park when caught up.
                                if want_long_poll && part.fetch_offset == cur_hwm {
                                    let mut hwm_rx = handle.subscribe_hwm();
                                    let deadline = tokio::time::Instant::now()
                                        + std::time::Duration::from_millis(max_wait_ms);
                                    while *hwm_rx.borrow_and_update() <= part.fetch_offset {
                                        match tokio::time::timeout_at(deadline, hwm_rx.changed())
                                            .await
                                        {
                                            Ok(Ok(())) => {}
                                            Ok(Err(_)) | Err(_) => break,
                                        }
                                    }
                                }
                                match handle.fetch(part.fetch_offset, p_max).await {
                                    Ok(res) => {
                                        total_records_bytes += res.records.len();
                                        FetchPartitionData::default()
                                            .with_partition_index(pid)
                                            .with_error_code(0)
                                            .with_high_watermark(res.high_watermark)
                                            .with_last_stable_offset(res.high_watermark)
                                            .with_records(Some(res.records))
                                    }
                                    Err(_) => FetchPartitionData::default()
                                        .with_partition_index(pid)
                                        .with_error_code(-1),
                                }
                            }
                        }
                        None => FetchPartitionData::default()
                            .with_partition_index(pid)
                            .with_error_code(3),
                    }
                };
                vec![
                    FetchableTopicResponse::default()
                        .with_topic(TopicName(StrBytes::from_string(topic_name)))
                        .with_partitions(vec![part_resp]),
                ]
            } else {
                // Resolve handles first so multi-partition Fetch can long-poll across all
                // requested partitions and wake as soon as ANY partition receives new data.
                let mut resolved = Vec::with_capacity(req.topics.len());
                let mut any_ready = false;
                let mut waiters = Vec::new();
                for topic in req.topics {
                    let topic_name = topic.topic.to_string();
                    let mut parts = Vec::with_capacity(topic.partitions.len());
                    for part in topic.partitions {
                        let pid = part.partition;
                        let p_max = if part.partition_max_bytes > 0 {
                            (part.partition_max_bytes as usize).min(max_bytes)
                        } else {
                            max_bytes
                        };
                        if !is_partition_leader(cluster, &topic_name, pid) {
                            any_ready = true;
                            parts.push((pid, part.fetch_offset, p_max, None, true));
                            continue;
                        }
                        let handle = storage.get_or_create_partition(&topic_name, pid).await;
                        if let Some(ref h) = handle {
                            let hwm = h.high_watermark();
                            if part.fetch_offset != hwm {
                                any_ready = true;
                            } else if want_long_poll {
                                waiters.push((h.subscribe_hwm(), part.fetch_offset));
                            }
                        } else {
                            any_ready = true;
                        }
                        parts.push((pid, part.fetch_offset, p_max, handle, false));
                    }
                    resolved.push((topic_name, parts));
                }

                if want_long_poll && !any_ready && !waiters.is_empty() {
                    let deadline =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(max_wait_ms);
                    let wait_futs = waiters.into_iter().map(|(mut rx, target_off)| {
                        Box::pin(async move {
                            while *rx.borrow_and_update() <= target_off {
                                if rx.changed().await.is_err() {
                                    break;
                                }
                            }
                        })
                    });
                    let _ =
                        tokio::time::timeout_at(deadline, futures::future::select_all(wait_futs))
                            .await;
                }

                let topic_futs = resolved.into_iter().map(|(topic_name, parts)| async move {
                    let part_futs = parts.into_iter().map(
                        |(pid, fetch_offset, p_max, handle, not_leader)| async move {
                            if not_leader {
                                return (
                                    0,
                                    FetchPartitionData::default()
                                        .with_partition_index(pid)
                                        .with_error_code(6), // NOT_LEADER_OR_FOLLOWER
                                );
                            }
                            match handle {
                                Some(handle) => {
                                    let hwm = handle.high_watermark();
                                    let log_start = handle.log_start_offset();
                                    if fetch_offset < log_start || fetch_offset > hwm {
                                        return (
                                            0,
                                            FetchPartitionData::default()
                                                .with_partition_index(pid)
                                                .with_error_code(1) // OFFSET_OUT_OF_RANGE
                                                .with_high_watermark(hwm)
                                                .with_last_stable_offset(hwm)
                                                .with_log_start_offset(log_start),
                                        );
                                    }
                                    match handle.fetch(fetch_offset, p_max).await {
                                        Ok(res) => {
                                            let len = res.records.len();
                                            (
                                                len,
                                                FetchPartitionData::default()
                                                    .with_partition_index(pid)
                                                    .with_error_code(0)
                                                    .with_high_watermark(res.high_watermark)
                                                    .with_last_stable_offset(res.high_watermark)
                                                    .with_log_start_offset(log_start)
                                                    .with_records(Some(res.records)),
                                            )
                                        }
                                        Err(_) => (
                                            0,
                                            FetchPartitionData::default()
                                                .with_partition_index(pid)
                                                .with_error_code(-1),
                                        ),
                                    }
                                }
                                None => (
                                    0,
                                    FetchPartitionData::default()
                                        .with_partition_index(pid)
                                        .with_error_code(3),
                                ),
                            }
                        },
                    );
                    let results = futures::future::join_all(part_futs).await;
                    let mut topic_bytes = 0usize;
                    let mut part_resps = Vec::with_capacity(results.len());
                    for (len, p) in results {
                        topic_bytes += len;
                        part_resps.push(p);
                    }
                    (
                        topic_bytes,
                        FetchableTopicResponse::default()
                            .with_topic(TopicName(StrBytes::from_string(topic_name)))
                            .with_partitions(part_resps),
                    )
                });
                let results = futures::future::join_all(topic_futs).await;
                let mut resps = Vec::with_capacity(results.len());
                for (b, t) in results {
                    total_records_bytes += b;
                    resps.push(t);
                }
                resps
            };
            let resp = FetchResponse::default().with_responses(topic_resps);
            Ok(encode_response_with_capacity(
                correlation_id,
                api_version,
                &resp,
                total_records_bytes + 256,
            )?)
        }
        ApiKey::ListOffsets => {
            let req = ListOffsetsRequest::decode(body, api_version)?;
            let mut topic_resps = Vec::with_capacity(req.topics.len());
            for topic in req.topics {
                let topic_name = topic.name.to_string();
                let mut part_resps = Vec::with_capacity(topic.partitions.len());
                for part in topic.partitions {
                    let pid = part.partition_index;
                    let offset = match storage.get_or_create_partition(&topic_name, pid).await {
                        Some(handle) => handle.list_offsets(part.timestamp).await.unwrap_or(0),
                        None => 0,
                    };
                    part_resps.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(pid)
                            .with_error_code(0)
                            .with_offset(offset),
                    );
                }
                topic_resps.push(
                    ListOffsetsTopicResponse::default()
                        .with_name(TopicName(StrBytes::from_string(topic_name)))
                        .with_partitions(part_resps),
                );
            }
            let resp = ListOffsetsResponse::default().with_topics(topic_resps);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::FindCoordinator => {
            let req = FindCoordinatorRequest::decode(body, api_version)?;
            // Only Consumer Group coordinators (`key_type == 0`) are supported.
            let unsupported_type = req.key_type != 0;
            let resolve_coord = |group_key: &str| -> (i16, i32, String, i32) {
                if unsupported_type {
                    return (15, -1, String::new(), -1); // COORDINATOR_NOT_AVAILABLE
                }
                if let Some(c) = cluster {
                    if !c.is_local_lease_valid() {
                        return (15, -1, String::new(), -1);
                    }
                    let alive = c.list_alive_brokers();
                    match select_group_coordinator(group_key, &alive) {
                        Some(b) => (0, b.broker_id, b.advertised_host.clone(), b.advertised_port),
                        None => (15, -1, String::new(), -1),
                    }
                } else {
                    (0, 0, config.advertised_host.clone(), config.advertised_port)
                }
            };
            let resp = if api_version >= 4 {
                let keys = if req.coordinator_keys.is_empty() {
                    vec![req.key]
                } else {
                    req.coordinator_keys
                };
                FindCoordinatorResponse::default().with_coordinators(
                    keys.into_iter()
                        .map(|k| {
                            let (err, nid, host, port) = resolve_coord(k.as_str());
                            Coordinator::default()
                                .with_key(k)
                                .with_node_id(BrokerId(nid))
                                .with_host(StrBytes::from_string(host))
                                .with_port(port)
                                .with_error_code(err)
                        })
                        .collect(),
                )
            } else {
                let (err, nid, host, port) = resolve_coord(req.key.as_str());
                FindCoordinatorResponse::default()
                    .with_error_code(err)
                    .with_node_id(BrokerId(nid))
                    .with_host(StrBytes::from_string(host))
                    .with_port(port)
            };
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::JoinGroup => {
            let req = JoinGroupRequest::decode(body, api_version)?;
            if !is_group_coordinator(cluster, req.group_id.as_str()) {
                coordinator.evict_group(req.group_id.as_str()).await;
                let resp = JoinGroupResponse::default()
                    .with_error_code(16) // NOT_COORDINATOR
                    .with_generation_id(-1);
                return Ok(encode_response(correlation_id, api_version, &resp)?);
            }
            let (proto_name, proto_meta) = req
                .protocols
                .first()
                .map(|p| (p.name.to_string(), p.metadata.clone()))
                .unwrap_or_default();
            let joined = coordinator
                .join_group(
                    req.group_id.as_str(),
                    req.member_id.as_str(),
                    proto_name,
                    proto_meta,
                )
                .await;
            let resp = JoinGroupResponse::default()
                .with_error_code(0)
                .with_generation_id(joined.generation_id)
                .with_protocol_type(Some(req.protocol_type))
                .with_protocol_name(Some(StrBytes::from_string(joined.protocol_name)))
                .with_leader(StrBytes::from_string(joined.leader_id))
                .with_member_id(StrBytes::from_string(joined.member_id))
                .with_members(
                    joined
                        .members
                        .into_iter()
                        .map(|(mid, meta)| {
                            JoinGroupResponseMember::default()
                                .with_member_id(StrBytes::from_string(mid))
                                .with_metadata(meta)
                        })
                        .collect(),
                );
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::SyncGroup => {
            let req = SyncGroupRequest::decode(body, api_version)?;
            if !is_group_coordinator(cluster, req.group_id.as_str()) {
                coordinator.evict_group(req.group_id.as_str()).await;
                let resp = SyncGroupResponse::default().with_error_code(16); // NOT_COORDINATOR
                return Ok(encode_response(correlation_id, api_version, &resp)?);
            }
            let assignments = req
                .assignments
                .into_iter()
                .map(|a| (a.member_id.to_string(), a.assignment))
                .collect();
            let resp = match coordinator
                .sync_group(req.group_id.as_str(), req.member_id.as_str(), assignments)
                .await
            {
                Ok(assignment) => SyncGroupResponse::default()
                    .with_error_code(0)
                    .with_assignment(assignment),
                Err(code) => SyncGroupResponse::default().with_error_code(code),
            };
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::Heartbeat => {
            let req = HeartbeatRequest::decode(body, api_version)?;
            if !is_group_coordinator(cluster, req.group_id.as_str()) {
                coordinator.evict_group(req.group_id.as_str()).await;
                let resp = HeartbeatResponse::default().with_error_code(16); // NOT_COORDINATOR
                return Ok(encode_response(correlation_id, api_version, &resp)?);
            }
            let code = coordinator
                .heartbeat(
                    req.group_id.as_str(),
                    req.generation_id,
                    req.member_id.as_str(),
                )
                .await;
            let resp = HeartbeatResponse::default().with_error_code(code);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::LeaveGroup => {
            let req = LeaveGroupRequest::decode(body, api_version)?;
            if !is_group_coordinator(cluster, req.group_id.as_str()) {
                coordinator.evict_group(req.group_id.as_str()).await;
                let resp = LeaveGroupResponse::default().with_error_code(16); // NOT_COORDINATOR
                return Ok(encode_response(correlation_id, api_version, &resp)?);
            }
            let member_ids: Vec<String> = if req.members.is_empty() {
                vec![req.member_id.to_string()]
            } else {
                req.members
                    .iter()
                    .map(|m| m.member_id.to_string())
                    .collect()
            };
            let code = coordinator
                .leave_group(req.group_id.as_str(), &member_ids)
                .await;
            let mut resp = LeaveGroupResponse::default().with_error_code(code);
            if api_version >= 3 {
                resp = resp.with_members(
                    member_ids
                        .into_iter()
                        .map(|m| {
                            MemberResponse::default()
                                .with_member_id(StrBytes::from_string(m))
                                .with_error_code(0)
                        })
                        .collect(),
                );
            }
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::OffsetCommit => {
            let req = OffsetCommitRequest::decode(body, api_version)?;
            let group_id = req.group_id.to_string();
            let is_coord = is_group_coordinator(cluster, &group_id);
            if !is_coord {
                coordinator.evict_group(&group_id).await;
            }
            let mut topic_resps = Vec::with_capacity(req.topics.len());
            for t in req.topics {
                let topic_name = t.name.to_string();
                let mut part_resps = Vec::with_capacity(t.partitions.len());
                for p in t.partitions {
                    let code = if !is_coord {
                        16 // NOT_COORDINATOR
                    } else {
                        match storage
                            .commit_consumer_offset(
                                &group_id,
                                &topic_name,
                                p.partition_index,
                                p.committed_offset,
                            )
                            .await
                        {
                            Ok(()) => 0,
                            Err(_) => -1,
                        }
                    };
                    part_resps.push(
                        OffsetCommitResponsePartition::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(code),
                    );
                }
                topic_resps.push(
                    OffsetCommitResponseTopic::default()
                        .with_name(TopicName(StrBytes::from_string(topic_name)))
                        .with_partitions(part_resps),
                );
            }
            let resp = OffsetCommitResponse::default().with_topics(topic_resps);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::OffsetFetch => {
            let req = OffsetFetchRequest::decode(body, api_version)?;
            let resp = if api_version >= 8 {
                let mut group_resps = Vec::with_capacity(req.groups.len());
                for g in req.groups {
                    let gid = g.group_id.to_string();
                    if !is_group_coordinator(cluster, &gid) {
                        coordinator.evict_group(&gid).await;
                        group_resps.push(
                            OffsetFetchResponseGroup::default()
                                .with_group_id(g.group_id)
                                .with_error_code(16), // NOT_COORDINATOR
                        );
                        continue;
                    }
                    let mut topics_out = Vec::new();
                    for t in g.topics.unwrap_or_default() {
                        let tname = t.name.to_string();
                        let mut parts_out = Vec::with_capacity(t.partition_indexes.len());
                        for pid in t.partition_indexes {
                            let committed = storage
                                .fetch_consumer_offset(&gid, &tname, pid)
                                .await
                                .ok()
                                .flatten()
                                .unwrap_or(-1);
                            parts_out.push(
                                OffsetFetchResponsePartitions::default()
                                    .with_partition_index(pid)
                                    .with_committed_offset(committed)
                                    .with_error_code(0),
                            );
                        }
                        topics_out.push(
                            OffsetFetchResponseTopics::default()
                                .with_name(TopicName(StrBytes::from_string(tname)))
                                .with_partitions(parts_out),
                        );
                    }
                    group_resps.push(
                        OffsetFetchResponseGroup::default()
                            .with_group_id(g.group_id)
                            .with_topics(topics_out)
                            .with_error_code(0),
                    );
                }
                OffsetFetchResponse::default().with_groups(group_resps)
            } else {
                let gid = req.group_id.to_string();
                if !is_group_coordinator(cluster, &gid) {
                    coordinator.evict_group(&gid).await;
                    let resp = OffsetFetchResponse::default().with_error_code(16); // NOT_COORDINATOR
                    return Ok(encode_response(correlation_id, api_version, &resp)?);
                }
                let mut topics_out = Vec::new();
                for t in req.topics.unwrap_or_default() {
                    let tname = t.name.to_string();
                    let mut parts_out = Vec::with_capacity(t.partition_indexes.len());
                    for pid in t.partition_indexes {
                        let committed = storage
                            .fetch_consumer_offset(&gid, &tname, pid)
                            .await
                            .ok()
                            .flatten()
                            .unwrap_or(-1);
                        parts_out.push(
                            OffsetFetchResponsePartition::default()
                                .with_partition_index(pid)
                                .with_committed_offset(committed)
                                .with_error_code(0),
                        );
                    }
                    topics_out.push(
                        OffsetFetchResponseTopic::default()
                            .with_name(TopicName(StrBytes::from_string(tname)))
                            .with_partitions(parts_out),
                    );
                }
                OffsetFetchResponse::default()
                    .with_topics(topics_out)
                    .with_error_code(0)
            };
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::OffsetForLeaderEpoch => {
            let req = OffsetForLeaderEpochRequest::decode(body, api_version)?;
            let mut topics_out = Vec::with_capacity(req.topics.len());
            for t in req.topics {
                let tname = t.topic.to_string();
                let mut parts_out = Vec::with_capacity(t.partitions.len());
                for p in t.partitions {
                    if !is_partition_leader(cluster, &tname, p.partition) {
                        parts_out.push(
                            EpochEndOffset::default()
                                .with_error_code(6) // NOT_LEADER_OR_FOLLOWER
                                .with_partition(p.partition)
                                .with_leader_epoch(-1)
                                .with_end_offset(-1),
                        );
                        continue;
                    }
                    match storage.get_or_create_partition(&tname, p.partition).await {
                        Some(handle) => {
                            let end_offset = handle.high_watermark();
                            let epoch = cluster
                                .map(|c| c.partition_meta(&tname, p.partition).lease_epoch as i32)
                                .unwrap_or(0)
                                .max(p.leader_epoch.max(0));
                            parts_out.push(
                                EpochEndOffset::default()
                                    .with_error_code(0)
                                    .with_partition(p.partition)
                                    .with_leader_epoch(epoch)
                                    .with_end_offset(end_offset),
                            );
                        }
                        None => {
                            parts_out.push(
                                EpochEndOffset::default()
                                    .with_error_code(3) // UNKNOWN_TOPIC_OR_PARTITION
                                    .with_partition(p.partition)
                                    .with_leader_epoch(-1)
                                    .with_end_offset(-1),
                            );
                        }
                    }
                }
                topics_out.push(
                    OffsetForLeaderTopicResult::default()
                        .with_topic(t.topic)
                        .with_partitions(parts_out),
                );
            }
            let resp = OffsetForLeaderEpochResponse::default().with_topics(topics_out);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::DescribeCluster => {
            let _req = DescribeClusterRequest::decode(body, api_version)?;
            let (brokers, controller_id) = if let Some(c) = cluster {
                let alive = c.list_alive_brokers();
                let cid = alive.first().map_or(c.broker_id(), |b| b.broker_id);
                let out = alive
                    .into_iter()
                    .map(|b| {
                        DescribeClusterBroker::default()
                            .with_broker_id(BrokerId(b.broker_id))
                            .with_host(StrBytes::from_string(b.advertised_host))
                            .with_port(b.advertised_port)
                    })
                    .collect();
                (out, cid)
            } else {
                (
                    vec![
                        DescribeClusterBroker::default()
                            .with_broker_id(BrokerId(0))
                            .with_host(StrBytes::from_string(config.advertised_host.clone()))
                            .with_port(config.advertised_port),
                    ],
                    0,
                )
            };
            let resp = DescribeClusterResponse::default()
                .with_error_code(0)
                .with_cluster_id(StrBytes::from_static_str("borges-cluster"))
                .with_controller_id(BrokerId(controller_id))
                .with_brokers(brokers);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::CreatePartitions => {
            let req = CreatePartitionsRequest::decode(body, api_version)?;
            let mut results = Vec::with_capacity(req.topics.len());
            for t in req.topics {
                if !is_admin {
                    results.push(
                        CreatePartitionsTopicResult::default()
                            .with_name(t.name)
                            .with_error_code(31), // CLUSTER_AUTHORIZATION_FAILED
                    );
                    continue;
                }
                let tname = t.name.to_string();
                let code = if req.validate_only {
                    match storage
                        .list_topics()
                        .await
                        .into_iter()
                        .find(|(n, _)| n == &tname)
                    {
                        None => 3,                                     // UNKNOWN_TOPIC_OR_PARTITION
                        Some((_, cur)) if t.count <= cur as i32 => 37, // INVALID_PARTITIONS
                        Some(_) => 0,
                    }
                } else {
                    match storage.expand_topic_partitions(&tname, t.count).await {
                        Ok(()) => 0,
                        Err(c) => c,
                    }
                };
                results.push(
                    CreatePartitionsTopicResult::default()
                        .with_name(t.name)
                        .with_error_code(code),
                );
            }
            let resp = CreatePartitionsResponse::default().with_results(results);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::IncrementalAlterConfigs => {
            let req = IncrementalAlterConfigsRequest::decode(body, api_version)?;
            let mut responses = Vec::with_capacity(req.resources.len());
            for r in req.resources {
                if !is_admin {
                    responses.push(
                        AlterConfigsResourceResponse::default()
                            .with_error_code(31) // CLUSTER_AUTHORIZATION_FAILED
                            .with_resource_type(r.resource_type)
                            .with_resource_name(r.resource_name),
                    );
                    continue;
                }
                let mut code: i16 = 0;
                if r.resource_type == 2 && !r.configs.is_empty() {
                    let tname = r.resource_name.to_string();
                    let mut cfg = storage
                        .meta_store()
                        .and_then(|m| m.get_topic_config(&tname).ok())
                        .unwrap_or_default();
                    for entry in &r.configs {
                        let key = entry.name.as_str();
                        let val = entry.value.as_ref().map(|v| v.as_str()).unwrap_or("");
                        match key {
                            "retention.ms" => match val.parse::<i64>() {
                                Ok(v) => cfg.retention_ms = v,
                                Err(_) => code = 40, // INVALID_CONFIG
                            },
                            "retention.bytes" => match val.parse::<i64>() {
                                Ok(v) => cfg.retention_bytes = v,
                                Err(_) => code = 40,
                            },
                            "max.message.bytes" => match val.parse::<i64>() {
                                Ok(v) => cfg.max_message_bytes = v,
                                Err(_) => code = 40,
                            },
                            "cleanup.policy" => {
                                cfg.cleanup_policy = val.to_string();
                            }
                            _ => {
                                // Honest config API: reject unsupported keys loudly instead of fake OK!
                                code = 40; // INVALID_CONFIG
                            }
                        }
                    }
                    if code == 0 && cfg.validate().is_err() {
                        code = 40; // INVALID_CONFIG
                    }
                    if code == 0
                        && !req.validate_only
                        && let Some(meta) = storage.meta_store()
                        && meta.alter_topic_config(&tname, cfg).is_err()
                    {
                        code = 40;
                    }
                }
                responses.push(
                    AlterConfigsResourceResponse::default()
                        .with_error_code(code)
                        .with_resource_type(r.resource_type)
                        .with_resource_name(r.resource_name),
                );
            }
            let resp = IncrementalAlterConfigsResponse::default().with_responses(responses);
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        other => anyhow::bail!("unsupported Kafka API key: {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use borges_proto::{build_single_record_batch, record_batch_base_offset};
    use borges_wal::{WalBackend, WalMode};
    use bytes::BufMut;
    use kafka_protocol::messages::{
        RequestHeader, ResponseHeader,
        fetch_request::{FetchPartition, FetchTopic},
        produce_request::{PartitionProduceData, TopicProduceData},
    };
    use kafka_protocol::protocol::{Encodable, HeaderVersion};
    use tokio::net::TcpStream;

    async fn round_trip<Req, Resp>(
        stream: &mut TcpStream,
        api_key: ApiKey,
        api_version: i16,
        correlation_id: i32,
        req: &Req,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable + HeaderVersion,
    {
        let header = RequestHeader::default()
            .with_request_api_key(api_key as i16)
            .with_request_api_version(api_version)
            .with_correlation_id(correlation_id);
        let mut buf = BytesMut::new();
        buf.put_i32(0);
        header.encode(&mut buf, api_key.request_header_version(api_version))?;
        req.encode(&mut buf, api_version)?;
        let len = (buf.len() - 4) as i32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());
        stream.write_all(&buf).await?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; resp_len];
        stream.read_exact(&mut resp_buf).await?;
        let mut bytes = Bytes::from(resp_buf);
        let resp_header = ResponseHeader::decode(&mut bytes, Resp::header_version(api_version))?;
        assert_eq!(resp_header.correlation_id, correlation_id);
        Resp::decode(&mut bytes, api_version)
    }

    #[tokio::test]
    async fn end_to_end_kafka_produce_and_fetch_over_tcp() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let wal = WalBackend::open(dir.join("broker.wal"), WalMode::Auto)?;
        let storage = StorageManager::new(wal);

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        );
        let server_task = tokio::spawn(async move { broker.serve(listener).await });

        let mut client = TcpStream::connect(addr).await?;
        let _ = client.set_nodelay(true);

        // 1. ApiVersions
        let api_resp: ApiVersionsResponse = round_trip(
            &mut client,
            ApiKey::ApiVersions,
            3,
            1,
            &ApiVersionsRequest::default(),
        )
        .await?;
        assert_eq!(api_resp.error_code, 0);
        assert!(
            api_resp
                .api_keys
                .iter()
                .any(|k| k.api_key == ApiKey::Produce as i16)
        );

        // 2. Produce two batches
        for (corr, payload) in [(2, b"msg-zero".as_slice()), (3, b"msg-one".as_slice())] {
            let batch = build_single_record_batch(0, b"k", payload);
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("events")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let resp: ProduceResponse =
                round_trip(&mut client, ApiKey::Produce, 9, corr, &req).await?;
            let p = &resp.responses[0].partition_responses[0];
            assert_eq!(p.error_code, 0);
            assert_eq!(p.base_offset, (corr - 2) as i64);
        }

        // 3. Fetch from offset 0
        let fetch_req = FetchRequest::default()
            .with_max_wait_ms(100)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("events")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let fetch_resp: FetchResponse =
            round_trip(&mut client, ApiKey::Fetch, 12, 4, &fetch_req).await?;
        let p = &fetch_resp.responses[0].partitions[0];
        assert_eq!(p.error_code, 0);
        assert_eq!(p.high_watermark, 2);
        let raw = p.records.as_ref().unwrap();
        assert_eq!(record_batch_base_offset(raw), Some(0));

        server_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Validates Technical Bet #2 (zero-data-movement stateless broker takeover):
    /// 1. Broker A accepts Kafka Produces across 4 partitions and flushes them into
    ///    ONE immutable multi-partition Streamset object in shared ObjectStore.
    /// 2. Broker A is killed and its entire local WAL directory is deleted.
    /// 3. Brand-new Broker B starts with an empty local disk, takes over all 4
    ///    partitions in milliseconds, serves every historical RecordBatch from offset 0
    ///    via ObjectStore byte-range reads, accepts new Produces seamlessly, and
    ///    fences out Broker A's stale `lease_epoch`.
    #[tokio::test]
    async fn stateless_broker_takeover_without_data_migration() -> Result<()> {
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        use borges_storage::{FileMetaStore, MetaError, MetaStore, SegmentCommit, SegmentEntry};
        use object_store::local::LocalFileSystem;

        let root = std::env::temp_dir().join(format!("borges-takeover-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let obj_dir = root.join("object_store");
        let meta_path = root.join("meta.json");
        let wal_a_dir = root.join("broker_a");
        let wal_b_dir = root.join("broker_b");
        std::fs::create_dir_all(&obj_dir)?;

        let store_a = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let meta_a = Arc::new(FileMetaStore::open(&meta_path)?);
        let wal_a = WalBackend::open(wal_a_dir.join("broker.wal"), WalMode::Auto)?;
        let storage_a = StorageManager::with_shared_storage(
            wal_a,
            store_a,
            Arc::clone(&meta_a) as Arc<dyn MetaStore>,
            8 * 1024 * 1024,
            Duration::from_secs(60), // manual flush for deterministic single-object test
        );

        let listener_a = TcpListener::bind("127.0.0.1:0").await?;
        let addr_a = listener_a.local_addr()?;
        let broker_a = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr_a,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr_a.port() as i32,
            },
            storage_a.clone(),
        );
        let task_a = tokio::spawn(async move { broker_a.serve(listener_a).await });

        // Produce 50 batches to each of 4 partitions (200 batches total) over Kafka TCP.
        let mut client_a = TcpStream::connect(addr_a).await?;
        let _ = client_a.set_nodelay(true);
        let mut corr = 1i32;
        for pid in 0..4i32 {
            for seq in 0..50i64 {
                let payload = format!("p{pid}-msg-{seq:03}");
                let batch = build_single_record_batch(0, b"k", payload.as_bytes());
                let req = ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("orders")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(pid)
                                    .with_records(Some(batch)),
                            ]),
                    ]);
                let resp: ProduceResponse =
                    round_trip(&mut client_a, ApiKey::Produce, 9, corr, &req).await?;
                corr += 1;
                let p = &resp.responses[0].partition_responses[0];
                assert_eq!(p.error_code, 0);
                assert_eq!(p.base_offset, seq);
            }
        }

        // Flush all 4 partitions into ONE immutable Streamset object.
        let flush_stats = storage_a.flush_streamsets().await?;
        assert!(flush_stats.object_key.is_some());
        assert_eq!(flush_stats.partitions_flushed, 4);
        let stale_epoch_p0 = meta_a.get_partition_meta("orders", 0)?.lease_epoch;
        assert_eq!(stale_epoch_p0, 1);

        // Simulate catastrophic Broker A crash + complete local disk loss.
        drop(client_a);
        task_a.abort();
        drop(storage_a);
        std::fs::remove_dir_all(&wal_a_dir)?;

        // Start brand-new stateless Broker B with an empty local WAL directory.
        let takeover_start = Instant::now();
        let store_b = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let meta_b = Arc::new(FileMetaStore::open(&meta_path)?);
        let wal_b = WalBackend::open(wal_b_dir.join("broker.wal"), WalMode::Auto)?;
        let storage_b = StorageManager::with_shared_storage(
            wal_b,
            store_b,
            Arc::clone(&meta_b) as Arc<dyn MetaStore>,
            8 * 1024 * 1024,
            Duration::from_secs(60),
        );
        let listener_b = TcpListener::bind("127.0.0.1:0").await?;
        let addr_b = listener_b.local_addr()?;
        let broker_b = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr_b,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr_b.port() as i32,
            },
            storage_b.clone(),
        );
        let task_b = tokio::spawn(async move { broker_b.serve(listener_b).await });

        let mut client_b = TcpStream::connect(addr_b).await?;
        let _ = client_b.set_nodelay(true);

        // Fetch from offset 0 on all 4 partitions via Broker B (cold byte-range ObjectStore read).
        for pid in 0..4i32 {
            let fetch_req = FetchRequest::default()
                .with_max_wait_ms(100)
                .with_min_bytes(1)
                .with_max_bytes(4 * 1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("orders")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(pid)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(4 * 1024 * 1024),
                        ]),
                ]);
            let fetch_resp: FetchResponse =
                round_trip(&mut client_b, ApiKey::Fetch, 12, corr, &fetch_req).await?;
            corr += 1;
            let p = &fetch_resp.responses[0].partitions[0];
            assert_eq!(p.error_code, 0);
            assert_eq!(p.high_watermark, 50);
            let raw = p.records.as_ref().unwrap();
            assert!(!raw.is_empty());
            assert_eq!(record_batch_base_offset(raw), Some(0));
            // Verify expected payload bytes are intact inside the fetched RecordBatches.
            let expected_last = format!("p{pid}-msg-049");
            assert!(
                raw.windows(expected_last.len())
                    .any(|w| w == expected_last.as_bytes()),
                "missing last payload for partition {pid}"
            );
        }

        // Produce a new batch on Broker B: offset must continue seamlessly at 50!
        let new_batch = build_single_record_batch(0, b"k", b"after-takeover");
        let prod_req = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("orders")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(new_batch)),
                    ]),
            ]);
        let prod_resp: ProduceResponse =
            round_trip(&mut client_b, ApiKey::Produce, 9, corr, &prod_req).await?;
        let p0 = &prod_resp.responses[0].partition_responses[0];
        assert_eq!(p0.error_code, 0);
        assert_eq!(p0.base_offset, 50);

        let takeover_ms = takeover_start.elapsed().as_millis();
        assert!(
            takeover_ms < 2000,
            "expected fast stateless takeover (<2s), took {takeover_ms}ms"
        );

        // Verify fencing: Broker B bumped lease_epoch to 2, so stale Broker A (epoch 1) is rejected.
        let new_epoch_p0 = meta_b.get_partition_meta("orders", 0)?.lease_epoch;
        assert_eq!(new_epoch_p0, 2);
        let stale_commit = meta_b.commit_streamset(&[SegmentCommit {
            topic: "orders".into(),
            partition: 0,
            expected_epoch: stale_epoch_p0,
            entry: SegmentEntry {
                base_offset: 50,
                next_offset: 51,
                object_key: "streamsets/stale.bst".into(),
                byte_offset: 0,
                byte_len: 10,
            },
            producer_updates: vec![],
        }]);
        assert!(matches!(
            stale_commit,
            Err(MetaError::StaleLeaseEpoch { .. })
        ));

        task_b.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn consumer_group_lifecycle_and_offset_persistence_across_restart() -> Result<()> {
        use std::sync::Arc;
        use std::time::Duration;

        use borges_storage::{FileMetaStore, MetaStore};
        use kafka_protocol::messages::{
            GroupId,
            join_group_request::JoinGroupRequestProtocol,
            offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
            offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopics},
            sync_group_request::SyncGroupRequestAssignment,
        };
        use object_store::local::LocalFileSystem;

        let root = std::env::temp_dir().join(format!("borges-cg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let obj_dir = root.join("obj");
        let meta_path = root.join("meta.json");
        std::fs::create_dir_all(&obj_dir)?;

        let store_a = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let meta_a: Arc<dyn MetaStore> = Arc::new(FileMetaStore::open(&meta_path)?);
        let wal_a = WalBackend::open(root.join("a.wal"), WalMode::Null)?;
        let storage_a = StorageManager::with_shared_storage(
            wal_a,
            store_a,
            meta_a,
            1024 * 1024,
            Duration::from_secs(60),
        );
        let listener_a = TcpListener::bind("127.0.0.1:0").await?;
        let addr_a = listener_a.local_addr()?;
        let broker_a = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr_a,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr_a.port() as i32,
            },
            storage_a,
        );
        let task_a = tokio::spawn(async move { broker_a.serve(listener_a).await });

        let mut client = TcpStream::connect(addr_a).await?;
        let _ = client.set_nodelay(true);

        // 1. FindCoordinator
        let fc_req = FindCoordinatorRequest::default()
            .with_key_type(0)
            .with_coordinator_keys(vec![StrBytes::from_static_str("analytics-cg")]);
        let fc_resp: FindCoordinatorResponse =
            round_trip(&mut client, ApiKey::FindCoordinator, 4, 1, &fc_req).await?;
        assert_eq!(fc_resp.coordinators.len(), 1);
        assert_eq!(fc_resp.coordinators[0].error_code, 0);

        // 2. JoinGroup
        let jg_req = JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"sub-meta")),
            ]);
        let jg_resp: JoinGroupResponse =
            round_trip(&mut client, ApiKey::JoinGroup, 9, 2, &jg_req).await?;
        assert_eq!(jg_resp.error_code, 0);
        assert_eq!(jg_resp.generation_id, 1);
        assert_eq!(jg_resp.leader, jg_resp.member_id);
        let member_id = jg_resp.member_id.clone();

        // 3. SyncGroup
        let sg_req = SyncGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
            .with_generation_id(1)
            .with_member_id(member_id.clone())
            .with_assignments(vec![
                SyncGroupRequestAssignment::default()
                    .with_member_id(member_id.clone())
                    .with_assignment(Bytes::from_static(b"assigned-p0")),
            ]);
        let sg_resp: SyncGroupResponse =
            round_trip(&mut client, ApiKey::SyncGroup, 5, 3, &sg_req).await?;
        assert_eq!(sg_resp.error_code, 0);
        assert_eq!(sg_resp.assignment, Bytes::from_static(b"assigned-p0"));

        // 4. Heartbeat
        let hb_req = HeartbeatRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
            .with_generation_id(1)
            .with_member_id(member_id.clone());
        let hb_resp: HeartbeatResponse =
            round_trip(&mut client, ApiKey::Heartbeat, 4, 4, &hb_req).await?;
        assert_eq!(hb_resp.error_code, 0);

        // 5. OffsetCommit (persisted to shared MetaStore)
        let oc_req = OffsetCommitRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
            .with_generation_id_or_member_epoch(1)
            .with_member_id(member_id.clone())
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("events")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(42),
                    ]),
            ]);
        let oc_resp: OffsetCommitResponse =
            round_trip(&mut client, ApiKey::OffsetCommit, 8, 5, &oc_req).await?;
        assert_eq!(oc_resp.topics[0].partitions[0].error_code, 0);

        // 6. Kill Broker A and start brand-new Broker B against the same MetaStore
        drop(client);
        task_a.abort();

        let store_b = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let meta_b: Arc<dyn MetaStore> = Arc::new(FileMetaStore::open(&meta_path)?);
        let wal_b = WalBackend::open(root.join("b.wal"), WalMode::Null)?;
        let storage_b = StorageManager::with_shared_storage(
            wal_b,
            store_b,
            meta_b,
            1024 * 1024,
            Duration::from_secs(60),
        );
        let listener_b = TcpListener::bind("127.0.0.1:0").await?;
        let addr_b = listener_b.local_addr()?;
        let broker_b = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr_b,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr_b.port() as i32,
            },
            storage_b,
        );
        let task_b = tokio::spawn(async move { broker_b.serve(listener_b).await });

        let mut client_b = TcpStream::connect(addr_b).await?;
        let of_req = OffsetFetchRequest::default().with_groups(vec![
            OffsetFetchRequestGroup::default()
                .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
                .with_topics(Some(vec![
                    OffsetFetchRequestTopics::default()
                        .with_name(TopicName(StrBytes::from_static_str("events")))
                        .with_partition_indexes(vec![0, 1]),
                ])),
        ]);
        let of_resp: OffsetFetchResponse =
            round_trip(&mut client_b, ApiKey::OffsetFetch, 8, 6, &of_req).await?;
        let parts = &of_resp.groups[0].topics[0].partitions;
        assert_eq!(parts[0].committed_offset, 42);
        assert_eq!(parts[1].committed_offset, -1);

        task_b.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn unified_fetch_falls_back_to_parquet_after_streamset_gc() -> Result<()> {
        use std::sync::Arc;
        use std::time::Duration;

        use borges_lakehouse::LakehouseCompactor;
        use borges_storage::{FileMetaStore, MetaStore};
        use object_store::ObjectStore;
        use object_store::local::LocalFileSystem;
        use object_store::path::Path as ObjectPath;

        let root = std::env::temp_dir().join(format!("borges-3tier-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let obj_dir = root.join("obj");
        let meta_path = root.join("meta.json");
        std::fs::create_dir_all(&obj_dir)?;

        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let meta: Arc<dyn MetaStore> = Arc::new(FileMetaStore::open(&meta_path)?);
        let compactor = Arc::new(LakehouseCompactor::new(
            Arc::clone(&store),
            Arc::clone(&meta),
            2,
        )?);

        // Broker A writes 10 batches, flushes Streamset, compacts to Parquet, then GCs Streamset.
        let wal_a = WalBackend::open(root.join("a.wal"), WalMode::Null)?;
        let storage_a = StorageManager::with_shared_storage(
            wal_a,
            Arc::clone(&store),
            Arc::clone(&meta),
            1024 * 1024,
            Duration::from_secs(60),
        );
        let handle = storage_a
            .get_or_create_partition("metrics", 0)
            .await
            .unwrap();
        for i in 0..10i64 {
            let b = build_single_record_batch(0, b"k", format!("cold-{i:02}").as_bytes());
            handle.produce(b).await?;
        }
        let flush = storage_a.flush_streamsets().await?;
        let seg_key = flush.object_key.unwrap();
        let report = compactor.compact_topic("metrics").await?;
        assert_eq!(report.rows_compacted, 10);

        // Delete raw Streamset object (simulate log retention GC).
        store.delete(&ObjectPath::from(seg_key.as_str())).await?;
        drop(storage_a);

        // Broker B starts empty with `ColdReader` attached; standard Kafka TCP Fetch(0)
        // must seamlessly fall back to Lakehouse Parquet and return all 10 records!
        let wal_b = WalBackend::open(root.join("b.wal"), WalMode::Null)?;
        let storage_b = StorageManager::with_shared_storage(
            wal_b,
            Arc::clone(&store),
            Arc::clone(&meta),
            1024 * 1024,
            Duration::from_secs(60),
        )
        .with_cold_reader(compactor);

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker_b = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage_b,
        );
        let task_b = tokio::spawn(async move { broker_b.serve(listener).await });

        let mut client = TcpStream::connect(addr).await?;
        let fetch_req = FetchRequest::default()
            .with_max_wait_ms(100)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("metrics")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let fetch_resp: FetchResponse =
            round_trip(&mut client, ApiKey::Fetch, 12, 1, &fetch_req).await?;
        let p = &fetch_resp.responses[0].partitions[0];
        assert_eq!(p.error_code, 0);
        assert_eq!(p.high_watermark, 10);
        let decoded = borges_proto::decode_record_batches(p.records.as_ref().unwrap())?;
        assert_eq!(decoded.len(), 10);
        assert_eq!(decoded[0].value.as_deref(), Some(b"cold-00".as_slice()));
        assert_eq!(decoded[9].value.as_deref(), Some(b"cold-09".as_slice()));

        task_b.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn fetch_long_poll_wakes_immediately_on_produce_and_rejects_out_of_range() -> Result<()> {
        let wal = WalBackend::open(std::env::temp_dir().join("borges-lp.wal"), WalMode::Null)?;
        let storage = StorageManager::new(wal);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        );
        let server = tokio::spawn(async move { broker.serve(listener).await });

        let mut consumer = TcpStream::connect(addr).await?;
        let mut producer = TcpStream::connect(addr).await?;

        // 1. Out-of-range offset (> HWM=0) must immediately return OFFSET_OUT_OF_RANGE (1).
        let oor_req = FetchRequest::default()
            .with_max_wait_ms(500)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("lp-topic")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(42)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let t_oor = std::time::Instant::now();
        let oor_resp: FetchResponse =
            round_trip(&mut consumer, ApiKey::Fetch, 12, 1, &oor_req).await?;
        assert_eq!(oor_resp.responses[0].partitions[0].error_code, 1);
        assert!(t_oor.elapsed() < std::time::Duration::from_millis(100));

        // 2. Idle Fetch with max_wait_ms=60 must wait (not busy-spin at 0ms).
        let idle_req = FetchRequest::default()
            .with_max_wait_ms(60)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("lp-topic")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let t_idle = std::time::Instant::now();
        let idle_resp: FetchResponse =
            round_trip(&mut consumer, ApiKey::Fetch, 12, 2, &idle_req).await?;
        assert_eq!(idle_resp.responses[0].partitions[0].error_code, 0);
        assert!(t_idle.elapsed() >= std::time::Duration::from_millis(45));

        // 3. Long-poll Fetch (max_wait_ms=2000) must wake immediately when Produce arrives.
        let lp_req = FetchRequest::default()
            .with_max_wait_ms(2000)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("lp-topic")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let prod_task = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            let batch = build_single_record_batch(0, b"k", b"wake-up!");
            let prod_req = ProduceRequest::default()
                .with_acks(1)
                .with_timeout_ms(1000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("lp-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let _: ProduceResponse =
                round_trip(&mut producer, ApiKey::Produce, 9, 3, &prod_req).await?;
            Ok::<(), anyhow::Error>(())
        });
        let t_wake = std::time::Instant::now();
        let wake_resp: FetchResponse =
            round_trip(&mut consumer, ApiKey::Fetch, 12, 4, &lp_req).await?;
        let wake_elapsed = t_wake.elapsed();
        prod_task.await??;
        let p = &wake_resp.responses[0].partitions[0];
        assert_eq!(p.error_code, 0);
        assert_eq!(p.high_watermark, 1);
        let decoded = borges_proto::decode_record_batches(p.records.as_ref().unwrap())?;
        assert_eq!(decoded[0].value.as_deref(), Some(b"wake-up!".as_slice()));
        assert!(
            wake_elapsed < std::time::Duration::from_millis(500),
            "long-poll took too long to wake: {wake_elapsed:?}"
        );

        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn wal_crash_recovery_replays_unflushed_records_without_duplicates() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("borges-wal-recovery-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let wal_path = root.join("broker.wal");

        // 1. Start Broker #1 with durable on-disk WAL, produce 10 batches across 2 partitions,
        //    then abruptly abort it (simulating SIGKILL crash with zero S3 flush).
        {
            let wal = WalBackend::open_with_options(
                &wal_path,
                WalMode::Pwritev,
                borges_wal::SyncPolicy::EveryBatch,
                2,
            )?;
            let storage = StorageManager::new(wal);
            storage.create_topic("orders".into(), 2).await;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let broker = BorgesBroker::new(
                BrokerConfig {
                    listen_addr: addr,
                    advertised_host: "127.0.0.1".into(),
                    advertised_port: addr.port() as i32,
                },
                storage,
            );
            let task = tokio::spawn(async move { broker.serve(listener).await });
            let mut client = TcpStream::connect(addr).await?;

            for i in 0..5i64 {
                for pid in 0..2i32 {
                    let payload = format!("order-p{pid}-{i:02}");
                    let batch = build_single_record_batch(0, b"k", payload.as_bytes());
                    let prod = ProduceRequest::default()
                        .with_acks(1)
                        .with_timeout_ms(1000)
                        .with_topic_data(vec![
                            TopicProduceData::default()
                                .with_name(TopicName(StrBytes::from_static_str("orders")))
                                .with_partition_data(vec![
                                    PartitionProduceData::default()
                                        .with_index(pid)
                                        .with_records(Some(batch)),
                                ]),
                        ]);
                    let resp: ProduceResponse = round_trip(
                        &mut client,
                        ApiKey::Produce,
                        9,
                        (i * 2 + pid as i64) as i32,
                        &prod,
                    )
                    .await?;
                    assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
                    assert_eq!(resp.responses[0].partition_responses[0].base_offset, i);
                }
            }
            task.abort();
        }

        // 2. Restart Broker #2 on the same WAL path: recover frames BEFORE opening fresh WAL.
        let recovered = borges_wal::recover_all_shard_frames(&wal_path, 2)?;
        assert!(
            !recovered.is_empty(),
            "expected persisted WAL frames on disk"
        );
        let wal2 = WalBackend::open_with_options(
            &wal_path,
            WalMode::Pwritev,
            borges_wal::SyncPolicy::EveryBatch,
            2,
        )?;
        let storage2 = StorageManager::new(wal2);
        let replayed = storage2.replay_recovered_frames(recovered).await?;
        assert!(
            replayed >= 10,
            "expected >= 10 recovered batches, got {replayed}"
        );

        let listener2 = TcpListener::bind("127.0.0.1:0").await?;
        let addr2 = listener2.local_addr()?;
        let broker2 = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr2,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr2.port() as i32,
            },
            storage2,
        );
        let task2 = tokio::spawn(async move { broker2.serve(listener2).await });
        let mut client2 = TcpStream::connect(addr2).await?;

        // Verify all 10 records across both partitions are intact with exact offsets 0..5.
        for pid in 0..2i32 {
            let fetch_req = FetchRequest::default()
                .with_max_wait_ms(100)
                .with_min_bytes(1)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("orders")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(pid)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]);
            let resp: FetchResponse =
                round_trip(&mut client2, ApiKey::Fetch, 12, pid + 1, &fetch_req).await?;
            let p = &resp.responses[0].partitions[0];
            assert_eq!(p.error_code, 0);
            assert_eq!(p.high_watermark, 5);
            let decoded = borges_proto::decode_record_batches(p.records.as_ref().unwrap())?;
            assert_eq!(decoded.len(), 5);
            for (idx, rec) in decoded.iter().enumerate() {
                assert_eq!(rec.offset, idx as i64);
                assert_eq!(
                    rec.value.as_deref(),
                    Some(format!("order-p{pid}-{idx:02}").as_bytes())
                );
            }
        }

        // Verify new Produces continue cleanly at offset 5 with zero offset collision.
        let batch = build_single_record_batch(0, b"k", b"post-crash-05");
        let prod = ProduceRequest::default()
            .with_acks(1)
            .with_timeout_ms(1000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("orders")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]);
        let resp: ProduceResponse = round_trip(&mut client2, ApiKey::Produce, 9, 99, &prod).await?;
        assert_eq!(resp.responses[0].partition_responses[0].base_offset, 5);

        task2.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn mode_a_sync_s3_group_commit_zero_dirty_reads_and_rpo_zero() -> Result<()> {
        let root = std::env::temp_dir().join(format!("borges-mode-a-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let obj_dir = root.join("obj");
        std::fs::create_dir_all(&obj_dir)?;
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(&obj_dir)?,
        );
        let meta: Arc<dyn borges_storage::MetaStore> =
            Arc::new(borges_storage::RedbMetaStore::open(root.join("meta.redb"))?);

        // Broker #1 runs Mode A (`with_sync_s3_durability(true)`) with Null local WAL:
        // every ACKed Produce MUST already be durable in ObjectStore + MetaStore (RPO=0).
        let wal1 = WalBackend::open(root.join("b1.wal"), WalMode::Null)?;
        let storage1 = StorageManager::with_shared_storage(
            wal1,
            Arc::clone(&store),
            Arc::clone(&meta),
            1024 * 1024,
            std::time::Duration::from_millis(20),
        )
        .with_sync_s3_durability(true);

        let h1 = storage1
            .get_or_create_partition("rpo0", 0)
            .await
            .expect("partition 0");
        for i in 0..8i64 {
            let batch = build_single_record_batch(0, b"k", format!("sync-{i:02}").as_bytes());
            let res = h1.produce(batch).await?;
            assert_eq!(res.base_offset, i);
            // Immediately after ACK, MetaStore must already reflect the committed offset!
            assert!(
                meta.get_partition_meta("rpo0", 0)?.next_offset > i,
                "Mode A ACK returned before MetaStore commit!"
            );
        }
        // Drop Broker #1 abruptly WITHOUT calling flush_streamsets().
        drop(h1);
        drop(storage1);

        // Stateless Broker #2 takes over with empty local WAL and reads all 8 records from S3.
        let wal2 = WalBackend::open(root.join("b2.wal"), WalMode::Null)?;
        let storage2 = StorageManager::with_shared_storage(
            wal2,
            store,
            meta,
            1024 * 1024,
            std::time::Duration::from_millis(20),
        );
        let h2 = storage2
            .get_or_create_partition("rpo0", 0)
            .await
            .expect("partition 0 takeover");
        let fetched = h2.fetch(0, 1024 * 1024).await?;
        let decoded = borges_proto::decode_record_batches(&fetched.records)?;
        assert_eq!(decoded.len(), 8);
        for (i, rec) in decoded.iter().enumerate() {
            assert_eq!(rec.offset, i as i64);
            assert_eq!(
                rec.value.as_deref(),
                Some(format!("sync-{i:02}").as_bytes())
            );
        }

        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn multi_broker_find_coordinator_and_not_coordinator_fencing() -> Result<()> {
        use borges_storage::{
            BrokerInfo, ClusterMeta, MetaError, MetaStore, PartitionMeta, SegmentCommit,
        };

        struct StaticClusterMeta {
            id: i32,
            brokers: Vec<BrokerInfo>,
        }
        impl MetaStore for StaticClusterMeta {
            fn create_topic(&self, _: &str, _: i32) -> Result<bool> {
                Ok(true)
            }
            fn list_topics(&self) -> Result<Vec<(String, i32)>> {
                Ok(vec![])
            }
            fn acquire_partition_lease(&self, _: &str, _: i32) -> Result<PartitionMeta> {
                Ok(PartitionMeta::default())
            }
            fn get_partition_meta(&self, _: &str, _: i32) -> Result<PartitionMeta> {
                Ok(PartitionMeta::default())
            }
            fn commit_streamset(&self, _: &[SegmentCommit]) -> std::result::Result<(), MetaError> {
                Ok(())
            }
            fn next_streamset_id(&self) -> Result<u64> {
                Ok(1)
            }
            fn commit_consumer_offset(&self, _: &str, _: &str, _: i32, _: i64) -> Result<()> {
                Ok(())
            }
            fn fetch_consumer_offset(&self, _: &str, _: &str, _: i32) -> Result<Option<i64>> {
                Ok(Some(42))
            }
        }
        impl ClusterMeta for StaticClusterMeta {
            fn broker_id(&self) -> i32 {
                self.id
            }
            fn is_local_lease_valid(&self) -> bool {
                true
            }
            fn is_raft_leader(&self) -> bool {
                self.id == 1
            }
            fn list_alive_brokers(&self) -> Vec<BrokerInfo> {
                self.brokers.clone()
            }
            fn partition_meta(&self, _: &str, _: i32) -> PartitionMeta {
                PartitionMeta::default()
            }
        }

        let l1 = TcpListener::bind("127.0.0.1:0").await?;
        let l2 = TcpListener::bind("127.0.0.1:0").await?;
        let a1 = l1.local_addr()?;
        let a2 = l2.local_addr()?;

        let alive = vec![
            BrokerInfo {
                broker_id: 1,
                incarnation_id: 1,
                advertised_host: "127.0.0.1".into(),
                advertised_port: a1.port() as i32,
                raft_addr: String::new(),
                alive: true,
            },
            BrokerInfo {
                broker_id: 2,
                incarnation_id: 1,
                advertised_host: "127.0.0.1".into(),
                advertised_port: a2.port() as i32,
                raft_addr: String::new(),
                alive: true,
            },
        ];

        let root = std::env::temp_dir().join(format!(
            "borges-cg-fence-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;

        let c1: Arc<dyn ClusterMeta> = Arc::new(StaticClusterMeta {
            id: 1,
            brokers: alive.clone(),
        });
        let c2: Arc<dyn ClusterMeta> = Arc::new(StaticClusterMeta {
            id: 2,
            brokers: alive,
        });

        let b1 = BorgesBroker::new(
            BrokerConfig {
                listen_addr: a1,
                advertised_host: "127.0.0.1".into(),
                advertised_port: a1.port() as i32,
            },
            StorageManager::new(WalBackend::open(root.join("b1.wal"), WalMode::Null)?),
        )
        .with_cluster(c1);
        let b2 = BorgesBroker::new(
            BrokerConfig {
                listen_addr: a2,
                advertised_host: "127.0.0.1".into(),
                advertised_port: a2.port() as i32,
            },
            StorageManager::new(WalBackend::open(root.join("b2.wal"), WalMode::Null)?),
        )
        .with_cluster(c2);

        let t1 = tokio::spawn(b1.serve(l1));
        let t2 = tokio::spawn(b2.serve(l2));

        let mut s1 = TcpStream::connect(a1).await?;
        let mut s2 = TcpStream::connect(a2).await?;

        // Both brokers MUST agree on the exact same Rendezvous coordinator for "orders-group".
        let fc_req = FindCoordinatorRequest::default()
            .with_key(StrBytes::from_static_str("orders-group"))
            .with_key_type(0);
        let r1: FindCoordinatorResponse =
            round_trip(&mut s1, ApiKey::FindCoordinator, 3, 1, &fc_req).await?;
        let r2: FindCoordinatorResponse =
            round_trip(&mut s2, ApiKey::FindCoordinator, 3, 2, &fc_req).await?;
        assert_eq!(r1.error_code, 0);
        assert_eq!(r2.error_code, 0);
        assert_eq!(r1.node_id, r2.node_id);
        assert_eq!(r1.port, r2.port);

        let (owner_stream, non_owner_stream) = if r1.node_id.0 == 1 {
            (&mut s1, &mut s2)
        } else {
            (&mut s2, &mut s1)
        };

        // Non-owner MUST reject JoinGroup with NOT_COORDINATOR (16).
        let join_req = JoinGroupRequest::default()
            .with_group_id(kafka_protocol::messages::GroupId(
                StrBytes::from_static_str("orders-group"),
            ))
            .with_protocol_type(StrBytes::from_static_str("consumer"));
        let j_non: JoinGroupResponse =
            round_trip(non_owner_stream, ApiKey::JoinGroup, 5, 3, &join_req).await?;
        assert_eq!(
            j_non.error_code, 16,
            "non-owner must return NOT_COORDINATOR"
        );

        // Owner MUST accept JoinGroup with error_code == 0.
        let j_own: JoinGroupResponse =
            round_trip(owner_stream, ApiKey::JoinGroup, 5, 4, &join_req).await?;
        assert_eq!(j_own.error_code, 0, "owner must accept JoinGroup");

        t1.abort();
        t2.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn delete_topics_list_and_describe_groups_over_tcp() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-admin-apis-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?),
        );
        let srv = tokio::spawn(broker.serve(listener));
        let mut s = TcpStream::connect(addr).await?;

        // Create topic -> DeleteTopics returns 0 -> second DeleteTopics returns 3 (UNKNOWN_TOPIC).
        let create_req = CreateTopicsRequest::default().with_topics(vec![
            kafka_protocol::messages::create_topics_request::CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("ephemeral")))
                .with_num_partitions(2)
                .with_replication_factor(1),
        ]);
        let cr: CreateTopicsResponse =
            round_trip(&mut s, ApiKey::CreateTopics, 5, 1, &create_req).await?;
        assert_eq!(cr.topics[0].error_code, 0);

        let del_req = DeleteTopicsRequest::default()
            .with_topic_names(vec![TopicName(StrBytes::from_static_str("ephemeral"))]);
        let dr1: DeleteTopicsResponse =
            round_trip(&mut s, ApiKey::DeleteTopics, 5, 2, &del_req).await?;
        assert_eq!(dr1.responses[0].error_code, 0);

        let dr2: DeleteTopicsResponse =
            round_trip(&mut s, ApiKey::DeleteTopics, 5, 3, &del_req).await?;
        assert_eq!(dr2.responses[0].error_code, 3);

        // JoinGroup -> ListGroups & DescribeGroups report the active Stable group.
        let join_req = JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
            .with_protocol_type(StrBytes::from_static_str("consumer"));
        let jr: JoinGroupResponse = round_trip(&mut s, ApiKey::JoinGroup, 5, 4, &join_req).await?;
        assert_eq!(jr.error_code, 0);

        let lg: ListGroupsResponse = round_trip(
            &mut s,
            ApiKey::ListGroups,
            4,
            5,
            &ListGroupsRequest::default(),
        )
        .await?;
        assert_eq!(lg.error_code, 0);
        assert!(
            lg.groups
                .iter()
                .any(|g| g.group_id.as_str() == "analytics-cg")
        );

        let dg_req = DescribeGroupsRequest::default()
            .with_groups(vec![GroupId(StrBytes::from_static_str("analytics-cg"))]);
        let dg: DescribeGroupsResponse =
            round_trip(&mut s, ApiKey::DescribeGroups, 5, 6, &dg_req).await?;
        assert_eq!(dg.groups[0].error_code, 0);
        assert_eq!(dg.groups[0].group_state.as_str(), "Stable");
        assert_eq!(dg.groups[0].members.len(), 1);

        // DeleteGroups while member is active -> NON_EMPTY_GROUP (68).
        let del_g_req = DeleteGroupsRequest::default()
            .with_groups_names(vec![GroupId(StrBytes::from_static_str("analytics-cg"))]);
        let del_g_busy: DeleteGroupsResponse =
            round_trip(&mut s, ApiKey::DeleteGroups, 2, 7, &del_g_req).await?;
        assert_eq!(del_g_busy.results[0].error_code, 68);

        // LeaveGroup -> DeleteGroups succeeds (0), second delete -> GROUP_ID_NOT_FOUND (69).
        let leave_req = LeaveGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("analytics-cg")))
            .with_member_id(dg.groups[0].members[0].member_id.clone());
        let leave_resp: LeaveGroupResponse =
            round_trip(&mut s, ApiKey::LeaveGroup, 2, 8, &leave_req).await?;
        assert_eq!(leave_resp.error_code, 0);

        let del_g_ok: DeleteGroupsResponse =
            round_trip(&mut s, ApiKey::DeleteGroups, 2, 9, &del_g_req).await?;
        assert_eq!(del_g_ok.results[0].error_code, 0);

        let del_g_missing: DeleteGroupsResponse =
            round_trip(&mut s, ApiKey::DeleteGroups, 2, 10, &del_g_req).await?;
        assert_eq!(del_g_missing.results[0].error_code, 69);

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn idempotent_producer_dedup_and_codec_rejection_over_tcp() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-idemp-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?),
        );
        let srv = tokio::spawn(broker.serve(listener));
        let mut s = TcpStream::connect(addr).await?;

        // Build a valid idempotent RecordBatch v2 (pid=77, epoch=1, base_seq=0) with valid CRC32C.
        let make_batch = |pid: i64, epoch: i16, seq: i32, codec: i16| -> Bytes {
            borges_proto::build_idempotent_record_batch(0, b"k", b"v", pid, epoch, seq, codec)
        };

        let send_produce = |records: Bytes| {
            ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    kafka_protocol::messages::produce_request::TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("idemp")))
                        .with_partition_data(vec![
                            kafka_protocol::messages::produce_request::PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(records)),
                        ]),
                ])
        };

        // 1. First write (pid=77, epoch=1, seq=0) -> base_offset=0, error_code=0.
        let b0 = make_batch(77, 1, 0, 0);
        let r1: ProduceResponse =
            round_trip(&mut s, ApiKey::Produce, 8, 1, &send_produce(b0.clone())).await?;
        assert_eq!(r1.responses[0].partition_responses[0].error_code, 0);
        assert_eq!(r1.responses[0].partition_responses[0].base_offset, 0);

        // 2. Exact idempotent retry (pid=77, epoch=1, seq=0) -> deduped! Same base_offset=0!
        let r2: ProduceResponse =
            round_trip(&mut s, ApiKey::Produce, 8, 2, &send_produce(b0)).await?;
        assert_eq!(r2.responses[0].partition_responses[0].error_code, 0);
        assert_eq!(r2.responses[0].partition_responses[0].base_offset, 0);

        // 3. Next valid sequence (seq=1) -> base_offset=1 (proving retry wrote 0 duplicates!).
        let r3: ProduceResponse = round_trip(
            &mut s,
            ApiKey::Produce,
            8,
            3,
            &send_produce(make_batch(77, 1, 1, 0)),
        )
        .await?;
        assert_eq!(r3.responses[0].partition_responses[0].error_code, 0);
        assert_eq!(r3.responses[0].partition_responses[0].base_offset, 1);

        // 4. Out-of-order sequence gap (seq=5) -> OUT_OF_ORDER_SEQUENCE_NUMBER (45).
        let r4: ProduceResponse = round_trip(
            &mut s,
            ApiKey::Produce,
            8,
            4,
            &send_produce(make_batch(77, 1, 5, 0)),
        )
        .await?;
        assert_eq!(r4.responses[0].partition_responses[0].error_code, 45);

        // 5. Stale producer epoch (epoch=0 < 1) -> INVALID_PRODUCER_EPOCH (47).
        let r5: ProduceResponse = round_trip(
            &mut s,
            ApiKey::Produce,
            8,
            5,
            &send_produce(make_batch(77, 0, 0, 0)),
        )
        .await?;
        assert_eq!(r5.responses[0].partition_responses[0].error_code, 47);

        // 6. Unsupported compression codec (codec=5) -> UNSUPPORTED_COMPRESSION_TYPE (76).
        let r6: ProduceResponse = round_trip(
            &mut s,
            ApiKey::Produce,
            8,
            6,
            &send_produce(make_batch(-1, -1, -1, 5)),
        )
        .await?;
        assert_eq!(r6.responses[0].partition_responses[0].error_code, 76);

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn high_frequency_admin_and_epoch_protocols_over_tcp() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-p3-proto-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        storage.create_topic("events".into(), 2).await;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        );
        let srv = tokio::spawn(broker.serve(listener));
        let mut s = TcpStream::connect(addr).await?;

        // 1. DescribeCluster v0
        let dc: DescribeClusterResponse = round_trip(
            &mut s,
            ApiKey::DescribeCluster,
            0,
            1,
            &DescribeClusterRequest::default(),
        )
        .await?;
        assert_eq!(dc.error_code, 0);
        assert_eq!(dc.cluster_id.as_str(), "borges-cluster");
        assert_eq!(dc.brokers.len(), 1);

        // 2. CreatePartitions v3 (expand 2 -> 4, then invalid shrink 4 -> 2 -> error 37)
        let cp_ok_req = CreatePartitionsRequest::default().with_topics(vec![
            kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("events")))
                .with_count(4),
        ]);
        let cp_ok: CreatePartitionsResponse =
            round_trip(&mut s, ApiKey::CreatePartitions, 3, 2, &cp_ok_req).await?;
        assert_eq!(cp_ok.results[0].error_code, 0);

        let cp_bad_req = CreatePartitionsRequest::default().with_topics(vec![
            kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("events")))
                .with_count(2),
        ]);
        let cp_bad: CreatePartitionsResponse =
            round_trip(&mut s, ApiKey::CreatePartitions, 3, 3, &cp_bad_req).await?;
        assert_eq!(cp_bad.results[0].error_code, 37);

        // 3. Produce to newly created partition 3, then query OffsetForLeaderEpoch v4
        let batch = borges_proto::build_single_record_batch(0, b"k", b"v");
        let prod_req = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                kafka_protocol::messages::produce_request::TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("events")))
                    .with_partition_data(vec![
                        kafka_protocol::messages::produce_request::PartitionProduceData::default()
                            .with_index(3)
                            .with_records(Some(batch)),
                    ]),
            ]);
        let prod_resp: ProduceResponse =
            round_trip(&mut s, ApiKey::Produce, 8, 4, &prod_req).await?;
        assert_eq!(prod_resp.responses[0].partition_responses[0].error_code, 0);

        let ofle_req = OffsetForLeaderEpochRequest::default().with_topics(vec![
            kafka_protocol::messages::offset_for_leader_epoch_request::OffsetForLeaderTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("events")))
                .with_partitions(vec![
                    kafka_protocol::messages::offset_for_leader_epoch_request::OffsetForLeaderPartition::default()
                        .with_partition(3)
                        .with_leader_epoch(0),
                ]),
        ]);
        let ofle_resp: OffsetForLeaderEpochResponse =
            round_trip(&mut s, ApiKey::OffsetForLeaderEpoch, 4, 5, &ofle_req).await?;
        assert_eq!(ofle_resp.topics[0].partitions[0].error_code, 0);
        assert_eq!(ofle_resp.topics[0].partitions[0].end_offset, 1);

        // 4. IncrementalAlterConfigs v1
        let iac_req = IncrementalAlterConfigsRequest::default().with_resources(vec![
            kafka_protocol::messages::incremental_alter_configs_request::AlterConfigsResource::default()
                .with_resource_type(2) // TOPIC
                .with_resource_name(StrBytes::from_static_str("events")),
        ]);
        let iac_resp: IncrementalAlterConfigsResponse =
            round_trip(&mut s, ApiKey::IncrementalAlterConfigs, 1, 6, &iac_req).await?;
        assert_eq!(iac_resp.responses[0].error_code, 0);

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn sasl_plain_auth_and_max_frame_guard_over_tcp() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-sasl-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        let auth = SaslPlainAuth::parse_users("alice:s3cr3t,bob:pw2")?.with_admins("alice")?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        )
        .with_sasl_plain(auth)
        .with_limits(64, 4096);
        let srv = tokio::spawn(broker.serve(listener));

        // 1. Unauthenticated Metadata MUST be rejected (connection closed).
        let mut s_unauth = tokio::net::TcpStream::connect(addr).await?;
        let unauth_res: Result<MetadataResponse> = round_trip(
            &mut s_unauth,
            ApiKey::Metadata,
            9,
            1,
            &MetadataRequest::default(),
        )
        .await;
        assert!(unauth_res.is_err());

        // 2. Wrong password -> SASL_AUTHENTICATION_FAILED (58).
        let mut s_bad = tokio::net::TcpStream::connect(addr).await?;
        let hs: SaslHandshakeResponse = round_trip(
            &mut s_bad,
            ApiKey::SaslHandshake,
            1,
            1,
            &SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
        )
        .await?;
        assert_eq!(hs.error_code, 0);
        let auth_bad: SaslAuthenticateResponse = round_trip(
            &mut s_bad,
            ApiKey::SaslAuthenticate,
            2,
            2,
            &SaslAuthenticateRequest::default()
                .with_auth_bytes(Bytes::from_static(b"\0alice\0wrong")),
        )
        .await?;
        assert_eq!(auth_bad.error_code, 58);

        // 3. Valid SASL/PLAIN -> succeeds (0), subsequent Metadata succeeds.
        let mut s_ok = tokio::net::TcpStream::connect(addr).await?;
        let hs2: SaslHandshakeResponse = round_trip(
            &mut s_ok,
            ApiKey::SaslHandshake,
            1,
            1,
            &SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
        )
        .await?;
        assert_eq!(hs2.error_code, 0);
        let auth_ok: SaslAuthenticateResponse = round_trip(
            &mut s_ok,
            ApiKey::SaslAuthenticate,
            2,
            2,
            &SaslAuthenticateRequest::default()
                .with_auth_bytes(Bytes::from_static(b"\0alice\0s3cr3t")),
        )
        .await?;
        assert_eq!(auth_ok.error_code, 0);
        let md: MetadataResponse = round_trip(
            &mut s_ok,
            ApiKey::Metadata,
            9,
            3,
            &MetadataRequest::default(),
        )
        .await?;
        assert_eq!(md.brokers.len(), 1);

        // 3b. Admin user `alice` can CreateTopics (0); non-admin `bob` gets CLUSTER_AUTHORIZATION_FAILED (31).
        let ct_req = CreateTopicsRequest::default().with_topics(vec![
            kafka_protocol::messages::create_topics_request::CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("acl-topic")))
                .with_num_partitions(2)
                .with_replication_factor(1),
        ]);
        let ct_admin: CreateTopicsResponse =
            round_trip(&mut s_ok, ApiKey::CreateTopics, 7, 4, &ct_req).await?;
        assert_eq!(ct_admin.topics[0].error_code, 0);

        let mut s_bob = tokio::net::TcpStream::connect(addr).await?;
        let _: SaslHandshakeResponse = round_trip(
            &mut s_bob,
            ApiKey::SaslHandshake,
            1,
            1,
            &SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
        )
        .await?;
        let bob_auth: SaslAuthenticateResponse = round_trip(
            &mut s_bob,
            ApiKey::SaslAuthenticate,
            2,
            2,
            &SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0bob\0pw2")),
        )
        .await?;
        assert_eq!(bob_auth.error_code, 0);
        // Non-admin bob can read Metadata, but Admin APIs return 31 (CLUSTER_AUTHORIZATION_FAILED).
        let md_bob: MetadataResponse = round_trip(
            &mut s_bob,
            ApiKey::Metadata,
            9,
            3,
            &MetadataRequest::default(),
        )
        .await?;
        assert_eq!(md_bob.brokers.len(), 1);
        let ct_bob: CreateTopicsResponse =
            round_trip(&mut s_bob, ApiKey::CreateTopics, 7, 4, &ct_req).await?;
        assert_eq!(ct_bob.topics[0].error_code, 31);
        let dt_bob: DeleteTopicsResponse = round_trip(
            &mut s_bob,
            ApiKey::DeleteTopics,
            5,
            5,
            &DeleteTopicsRequest::default()
                .with_topic_names(vec![TopicName(StrBytes::from_static_str("acl-topic"))]),
        )
        .await?;
        assert_eq!(dt_bob.responses[0].error_code, 31);

        // 4. Oversized frame length prefix (> 4096B) -> immediately closes connection without OOM.
        let mut s_oom = tokio::net::TcpStream::connect(addr).await?;
        s_oom.write_all(&(10_000_000i32).to_be_bytes()).await?;
        let mut probe = [0u8; 1];
        let n = s_oom.read(&mut probe).await?;
        assert_eq!(n, 0, "oversized frame prefix must close connection");

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn self_differential_four_read_paths_and_two_write_paths_match_byte_for_byte()
    -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-self-diff-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        let obj_dir = root.join("obj");
        std::fs::create_dir_all(&obj_dir)?;
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(&obj_dir)?,
        );
        let meta: Arc<dyn borges_storage::MetaStore> =
            Arc::new(borges_storage::RedbMetaStore::open(root.join("meta.redb"))?);
        meta.create_topic("diff-t", 2)?;

        // Broker 1: writes via BOTH single-partition fast path and multi-partition path.
        let s1 = StorageManager::with_shared_storage(
            WalBackend::open(root.join("b1.wal"), WalMode::Null)?,
            Arc::clone(&store),
            Arc::clone(&meta),
            1024 * 1024,
            std::time::Duration::from_secs(60),
        );
        let l1 = TcpListener::bind("127.0.0.1:0").await?;
        let a1 = l1.local_addr()?;
        let srv1 = tokio::spawn(
            BorgesBroker::new(
                BrokerConfig {
                    listen_addr: a1,
                    advertised_host: "127.0.0.1".into(),
                    advertised_port: a1.port() as i32,
                },
                s1.clone(),
            )
            .serve(l1),
        );
        let mut c1 = TcpStream::connect(a1).await?;

        // Single-partition fast path: 5 batches to p0, 5 batches to p1
        // (including custom non-zero timestamps, empty bytes Some(b""), and null/tombstone None).
        for i in 0..5i64 {
            for pid in 0..2i32 {
                let ts = 1_700_000_000_000 + i * 1000 + i64::from(pid);
                let key_bytes = format!("k-{pid}-{i}");
                let val_bytes = format!("fast-{pid}-{i}");
                let (k_opt, v_opt): (Option<&[u8]>, Option<&[u8]>) = match i {
                    0 => (None, Some(val_bytes.as_bytes())), // null key
                    1 => (Some(key_bytes.as_bytes()), None), // tombstone null value
                    2 => (Some(b""), Some(b"")),             // empty bytes != null
                    _ => (Some(key_bytes.as_bytes()), Some(val_bytes.as_bytes())),
                };
                let batch = borges_proto::build_single_record_batch_full(0, ts, k_opt, v_opt);
                let req = ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("diff-t")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(pid)
                                    .with_records(Some(batch)),
                            ]),
                    ]);
                let resp: ProduceResponse = round_trip(
                    &mut c1,
                    ApiKey::Produce,
                    8,
                    (i * 2 + pid as i64) as i32,
                    &req,
                )
                .await?;
                assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
            }
        }
        // Multi-partition path: 5 combined requests writing p0 + p1 together.
        for i in 5..10i64 {
            let b0 = build_single_record_batch(
                0,
                format!("k-0-{i}").as_bytes(),
                format!("multi-0-{i}").as_bytes(),
            );
            let b1 = build_single_record_batch(
                0,
                format!("k-1-{i}").as_bytes(),
                format!("multi-1-{i}").as_bytes(),
            );
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("diff-t")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(b0)),
                            PartitionProduceData::default()
                                .with_index(1)
                                .with_records(Some(b1)),
                        ]),
                ]);
            let resp: ProduceResponse =
                round_trip(&mut c1, ApiKey::Produce, 8, 100 + i as i32, &req).await?;
            assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
            assert_eq!(resp.responses[0].partition_responses[1].error_code, 0);
        }

        let fetch_all = |h: borges_storage::PartitionHandle| async move {
            let f = h.fetch(0, 4 * 1024 * 1024).await.unwrap();
            borges_proto::decode_record_batches(&f.records)
                .unwrap()
                .into_iter()
                .map(|r| (r.offset, r.timestamp, r.key, r.value))
                .collect::<Vec<_>>()
        };

        // Read Path 1: Hot TailCache on Broker 1.
        let hot_p0 = fetch_all(s1.get_or_create_partition("diff-t", 0).await.unwrap()).await;
        let hot_p1 = fetch_all(s1.get_or_create_partition("diff-t", 1).await.unwrap()).await;
        assert_eq!(hot_p0.len(), 10);
        assert_eq!(hot_p1.len(), 10);

        // Flush to S3 + MetaStore, then compact to Parquet.
        s1.flush_streamsets().await?;
        let compactor = Arc::new(borges_lakehouse::LakehouseCompactor::new(
            Arc::clone(&store),
            Arc::clone(&meta),
            2,
        )?);
        let report = compactor.compact_topic("diff-t").await?;
        assert_eq!(report.rows_compacted, 20);

        // Broker 2 (fresh, empty TailCache): Read Path 2 (Cold S3 get_range) & Path 3 (WarmSegmentCache).
        let s2 = StorageManager::with_shared_storage(
            WalBackend::open(root.join("b2.wal"), WalMode::Null)?,
            Arc::clone(&store),
            Arc::clone(&meta),
            1024 * 1024,
            std::time::Duration::from_secs(60),
        )
        .with_cold_reader(Arc::clone(&compactor) as Arc<dyn borges_storage::ColdReader>);
        let h2_p0 = s2.get_or_create_partition("diff-t", 0).await.unwrap();
        let h2_p1 = s2.get_or_create_partition("diff-t", 1).await.unwrap();
        let cold_s3_p0 = fetch_all(h2_p0.clone()).await;
        let cold_s3_p1 = fetch_all(h2_p1.clone()).await;
        let warm_p0 = fetch_all(h2_p0).await;
        let warm_p1 = fetch_all(h2_p1).await;

        assert_eq!(
            cold_s3_p0, hot_p0,
            "Cold S3 p0 must match Hot TailCache byte-for-byte"
        );
        assert_eq!(
            cold_s3_p1, hot_p1,
            "Cold S3 p1 must match Hot TailCache byte-for-byte"
        );
        assert_eq!(
            warm_p0, hot_p0,
            "WarmSegmentCache p0 must match Hot TailCache byte-for-byte"
        );
        assert_eq!(
            warm_p1, hot_p1,
            "WarmSegmentCache p1 must match Hot TailCache byte-for-byte"
        );

        // Delete raw S3 Streamsets so Broker 3 MUST replay via Read Path 4 (Parquet cold fallback).
        let segs0 = meta.get_partition_meta("diff-t", 0)?.segments;
        for seg in segs0 {
            let _ = store
                .delete(&object_store::path::Path::from(seg.object_key))
                .await;
        }
        let s3 = StorageManager::with_shared_storage(
            WalBackend::open(root.join("b3.wal"), WalMode::Null)?,
            Arc::clone(&store),
            Arc::clone(&meta),
            1024 * 1024,
            std::time::Duration::from_secs(60),
        )
        .with_cold_reader(compactor);
        let parquet_p0 = fetch_all(s3.get_or_create_partition("diff-t", 0).await.unwrap()).await;
        let parquet_p1 = fetch_all(s3.get_or_create_partition("diff-t", 1).await.unwrap()).await;
        assert_eq!(
            parquet_p0, hot_p0,
            "Parquet fallback p0 must match Hot TailCache byte-for-byte"
        );
        assert_eq!(
            parquet_p1, hot_p1,
            "Parquet fallback p1 must match Hot TailCache byte-for-byte"
        );

        srv1.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn max_connections_permit_release_metrics_probes_and_pipelined_idempotent_produce()
    -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-limits-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let mlistener = TcpListener::bind("127.0.0.1:0").await?;
        let maddr = mlistener.local_addr()?;

        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        storage.create_topic("pipe".into(), 1).await;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        )
        .with_limits(2, 1024 * 1024);
        let metrics = broker.metrics();
        let msrv = tokio::spawn(crate::metrics::serve_metrics_http(mlistener, metrics, None));
        let srv = tokio::spawn(broker.serve(listener));

        // 1. Verify /healthz, /readyz, and /metrics HTTP responses.
        async fn http_get(addr: SocketAddr, path: &str) -> Result<String> {
            let mut s = TcpStream::connect(addr).await?;
            s.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
                .await?;
            let mut out = String::new();
            s.read_to_string(&mut out).await?;
            Ok(out)
        }
        assert!(http_get(maddr, "/healthz").await?.contains("200 OK"));
        assert!(http_get(maddr, "/readyz").await?.contains("200 OK"));

        // 2. Verify max_connections=2 rejects 3rd concurrent connection AND releases permits
        // cleanly across 10 cycles (20 total connections > limit).
        for _ in 0..10 {
            let mut c1 = TcpStream::connect(addr).await?;
            let mut c2 = TcpStream::connect(addr).await?;
            let _: MetadataResponse =
                round_trip(&mut c1, ApiKey::Metadata, 9, 1, &MetadataRequest::default()).await?;
            let _: MetadataResponse =
                round_trip(&mut c2, ApiKey::Metadata, 9, 1, &MetadataRequest::default()).await?;
            // 3rd connection while 2 are active must be dropped immediately.
            let mut c3 = TcpStream::connect(addr).await?;
            let r3: Result<MetadataResponse> =
                round_trip(&mut c3, ApiKey::Metadata, 9, 1, &MetadataRequest::default()).await;
            assert!(
                r3.is_err(),
                "3rd concurrent connection must be rejected when max_connections=2"
            );
            drop(c1);
            drop(c2);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // 3. Single-connection pipelined `in_flight=8` idempotent Produce to the SAME partition.
        let mut s = TcpStream::connect(addr).await?;
        let mut wire = BytesMut::new();
        for seq in 0..8i32 {
            let batch = borges_proto::build_idempotent_record_batch(
                0,
                b"k",
                format!("v-{seq}").as_bytes(),
                55,
                1,
                seq,
                0,
            );
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("pipe")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(8)
                .with_correlation_id(seq + 1);
            let mut frame = BytesMut::new();
            frame.put_i32(0);
            hdr.encode(&mut frame, ApiKey::Produce.request_header_version(8))?;
            req.encode(&mut frame, 8)?;
            let flen = (frame.len() - 4) as i32;
            frame[0..4].copy_from_slice(&flen.to_be_bytes());
            wire.extend_from_slice(&frame);
        }
        s.write_all(&wire).await?;
        for seq in 0..8i32 {
            let mut lbuf = [0u8; 4];
            s.read_exact(&mut lbuf).await?;
            let rlen = i32::from_be_bytes(lbuf) as usize;
            let mut rbuf = vec![0u8; rlen];
            s.read_exact(&mut rbuf).await?;
            let mut b = Bytes::from(rbuf);
            let rh = ResponseHeader::decode(&mut b, ProduceResponse::header_version(8))?;
            assert_eq!(rh.correlation_id, seq + 1);
            let resp = ProduceResponse::decode(&mut b, 8)?;
            let pr = &resp.responses[0].partition_responses[0];
            assert_eq!(pr.error_code, 0, "pipelined seq={seq} failed");
            assert_eq!(pr.base_offset, i64::from(seq));
        }

        let metrics_body = http_get(maddr, "/metrics").await?;
        assert!(metrics_body.contains("borges_produce_requests_total 8"));

        srv.abort();
        msrv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn tls_handshake_and_plaintext_rejection_over_tcp() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-tls-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let cert_path = root.join("cert.pem");
        let key_path = root.join("key.pem");
        let status = std::process::Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-subj",
                "/CN=localhost",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-addext",
                "subjectAltName=DNS:localhost,IP:127.0.0.1",
                "-days",
                "1",
                "-keyout",
                key_path.to_str().unwrap(),
                "-out",
                cert_path.to_str().unwrap(),
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()?;
        assert!(
            status.success(),
            "openssl self-signed cert generation failed"
        );

        let acceptor = crate::security::load_tls_acceptor(&cert_path, &key_path)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        )
        .with_tls(acceptor);
        let srv = tokio::spawn(broker.serve(listener));

        // 1. Plaintext Kafka request sent to TLS port MUST be rejected.
        let mut plain = TcpStream::connect(addr).await?;
        let plain_res: Result<MetadataResponse> = round_trip(
            &mut plain,
            ApiKey::Metadata,
            9,
            1,
            &MetadataRequest::default(),
        )
        .await;
        assert!(
            plain_res.is_err(),
            "plaintext traffic to TLS port must fail"
        );

        // 2. Real TLS handshake + Kafka Metadata round-trip MUST succeed.
        let mut root_store = tokio_rustls::rustls::RootCertStore::empty();
        let mut cert_reader = std::io::BufReader::new(std::fs::File::open(&cert_path)?);
        for cert in rustls_pemfile::certs(&mut cert_reader) {
            root_store.add(cert?)?;
        }
        let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
        let client_cfg = tokio_rustls::rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(root_store)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
        let tcp = TcpStream::connect(addr).await?;
        let domain = tokio_rustls::rustls::pki_types::ServerName::try_from("localhost")?;
        let mut tls = connector.connect(domain, tcp).await?;

        let hdr = RequestHeader::default()
            .with_request_api_key(ApiKey::Metadata as i16)
            .with_request_api_version(9)
            .with_correlation_id(7);
        let req = MetadataRequest::default();
        let mut buf = BytesMut::new();
        buf.put_i32(0);
        hdr.encode(&mut buf, ApiKey::Metadata.request_header_version(9))?;
        req.encode(&mut buf, 9)?;
        let len = (buf.len() - 4) as i32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());
        tls.write_all(&buf).await?;

        let mut lbuf = [0u8; 4];
        tls.read_exact(&mut lbuf).await?;
        let rlen = i32::from_be_bytes(lbuf) as usize;
        let mut rbuf = vec![0u8; rlen];
        tls.read_exact(&mut rbuf).await?;
        let mut bytes = Bytes::from(rbuf);
        let rh = ResponseHeader::decode(&mut bytes, MetadataResponse::header_version(9))?;
        assert_eq!(rh.correlation_id, 7);
        let md = MetadataResponse::decode(&mut bytes, 9)?;
        assert_eq!(md.brokers.len(), 1);

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    /// Layer 2A: Exhaustive Storage Cross-Tier & 5-Codec Logical-Record Matrix.
    ///
    /// Covers `write_mode(2: Mode A Sync S3, Mode B Async WAL) × codec(5: None, Gzip, Snappy,
    /// Lz4, Zstd) × fetch_position(InTail, ColdS3Streamset, WarmCacheHit, CrossTierStraddle,
    /// AtHwm, BeyondHwm)` using logical record-stream equivalence (`offset, timestamp, key,
    /// value` — including `None` tombstone vs `Some(b"")` empty value).
    #[tokio::test]
    async fn layer2a_storage_write_mode_codec_and_cross_tier_fetch_position_matrix() -> Result<()> {
        let codecs: [(&str, i16); 5] = [
            ("none", 0),
            ("gzip", 1),
            ("snappy", 2),
            ("lz4", 3),
            ("zstd", 4),
        ];

        for sync_s3_acks in [false, true] {
            let root = std::env::temp_dir().join(format!(
                "borges-l2a-{sync_s3_acks}-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_nanos()
            ));
            let obj_dir = root.join("obj");
            std::fs::create_dir_all(&obj_dir)?;
            let store: Arc<dyn object_store::ObjectStore> = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(&obj_dir)?,
            );
            let meta: Arc<dyn borges_storage::MetaStore> =
                Arc::new(borges_storage::RedbMetaStore::open(root.join("meta.redb"))?);
            let wal_mode = if sync_s3_acks {
                WalMode::Null
            } else {
                WalMode::Pwritev
            };
            let storage = StorageManager::with_shared_storage(
                WalBackend::open(root.join("b.wal"), wal_mode)?,
                Arc::clone(&store),
                Arc::clone(&meta),
                1024 * 1024,
                std::time::Duration::from_secs(60),
            )
            .with_sync_s3_durability(sync_s3_acks);

            for (cname, codec_attr) in codecs {
                let topic = format!("l2a-{cname}");
                meta.create_topic(&topic, 1)?;
                let h = storage.get_or_create_partition(&topic, 0).await.unwrap();

                // Write 4 batches covering normal, null key, tombstone (None), and empty (Some("")).
                let mut expected = Vec::new();
                for i in 0..4i64 {
                    let ts = 1_710_000_000_000 + i * 100;
                    let k_str = format!("k-{cname}-{i}");
                    let v_str = format!("v-{cname}-{i}");
                    let (k_opt, v_opt): (Option<&[u8]>, Option<&[u8]>) = match i {
                        0 => (None, Some(v_str.as_bytes())),
                        1 => (Some(k_str.as_bytes()), None),
                        2 => (Some(b""), Some(b"")),
                        _ => (Some(k_str.as_bytes()), Some(v_str.as_bytes())),
                    };
                    let raw = borges_proto::build_single_record_batch_full(0, ts, k_opt, v_opt);
                    let batch = borges_proto::recompress_record_batch(&raw, codec_attr)?;
                    let res = h.produce(batch).await?;
                    assert_eq!(res.base_offset, i);
                    expected.push((
                        i,
                        ts,
                        k_opt.map(Bytes::copy_from_slice),
                        v_opt.map(Bytes::copy_from_slice),
                    ));
                }

                // 1. InTail read.
                let tail_res = h.fetch(0, 4 * 1024 * 1024).await?;
                let tail_decoded: Vec<_> = borges_proto::decode_record_batches(&tail_res.records)?
                    .into_iter()
                    .map(|r| (r.offset, r.timestamp, r.key, r.value))
                    .collect();
                assert_eq!(
                    tail_decoded, expected,
                    "InTail mismatch (sync_s3={sync_s3_acks}, codec={cname})"
                );

                // Flush first 4 records to S3, then write 2 more hot records so offsets 0..4 are
                // in S3 and offsets 4..6 are hot — enabling a CrossTierStraddle fetch!
                storage.flush_streamsets().await?;

                // Fresh cold broker (empty TailCache) reads offsets 0..4 from Cold S3 Streamset,
                // then again from WarmSegmentCache!
                let cold_storage = StorageManager::with_shared_storage(
                    WalBackend::open(root.join(format!("cold-{cname}.wal")), WalMode::Null)?,
                    Arc::clone(&store),
                    Arc::clone(&meta),
                    1024 * 1024,
                    std::time::Duration::from_secs(60),
                );
                let cold_h = cold_storage
                    .get_or_create_partition(&topic, 0)
                    .await
                    .unwrap();

                // 2. Cold S3 Streamset read.
                let cold_res = cold_h.fetch(0, 4 * 1024 * 1024).await?;
                let cold_decoded: Vec<_> = borges_proto::decode_record_batches(&cold_res.records)?
                    .into_iter()
                    .map(|r| (r.offset, r.timestamp, r.key, r.value))
                    .collect();
                assert_eq!(
                    cold_decoded, expected,
                    "ColdS3 mismatch (sync_s3={sync_s3_acks}, codec={cname})"
                );

                // 3. WarmSegmentCache hit (second read on same handle).
                let warm_res = cold_h.fetch(0, 4 * 1024 * 1024).await?;
                let warm_decoded: Vec<_> = borges_proto::decode_record_batches(&warm_res.records)?
                    .into_iter()
                    .map(|r| (r.offset, r.timestamp, r.key, r.value))
                    .collect();
                assert_eq!(
                    warm_decoded, expected,
                    "WarmCache mismatch (sync_s3={sync_s3_acks}, codec={cname})"
                );

                // 4. CrossTierStraddle: write 2 fresh hot batches onto `cold_h` (offsets 4..6)
                // and fetch from offset 2 (straddling S3/Warm 2..4 + TailCache 4..6)!
                for i in 4..6i64 {
                    let ts = 1_710_000_000_000 + i * 100;
                    let k = format!("k-{cname}-{i}");
                    let v = format!("v-{cname}-{i}");
                    let raw = borges_proto::build_single_record_batch_full(
                        0,
                        ts,
                        Some(k.as_bytes()),
                        Some(v.as_bytes()),
                    );
                    let batch = borges_proto::recompress_record_batch(&raw, codec_attr)?;
                    let res = cold_h.produce(batch).await?;
                    assert_eq!(res.base_offset, i);
                    expected.push((
                        i,
                        ts,
                        Some(Bytes::from(k.into_bytes())),
                        Some(Bytes::from(v.into_bytes())),
                    ));
                }
                let straddle_res = cold_h.fetch(2, 4 * 1024 * 1024).await?;
                let straddle_all: Vec<_> =
                    borges_proto::decode_record_batches(&straddle_res.records)?
                        .into_iter()
                        .map(|r| (r.offset, r.timestamp, r.key, r.value))
                        .collect();
                // Per Kafka Fetch contract, cold segment reads may include earlier batches from
                // the same Streamset segment (`< fetch_offset`); clients filter `offset >= 2`.
                let straddle_filtered: Vec<_> = straddle_all
                    .into_iter()
                    .filter(|(off, _, _, _)| *off >= 2)
                    .collect();
                assert_eq!(
                    straddle_filtered,
                    expected[2..],
                    "CrossTierStraddle mismatch (sync_s3={sync_s3_acks}, codec={cname})"
                );

                // 5. AtHwm (offset == 6 -> empty records, no error).
                let at_hwm = cold_h.fetch(6, 4 * 1024 * 1024).await?;
                assert!(at_hwm.records.is_empty());
                assert_eq!(at_hwm.high_watermark, 6);

                // 6. BeyondHwm (offset == 99 > high_watermark == 6 -> empty records).
                let beyond = cold_h.fetch(99, 4 * 1024 * 1024).await?;
                assert!(beyond.records.is_empty());
                assert_eq!(beyond.high_watermark, 6);
            }

            let _ = std::fs::remove_dir_all(&root);
        }
        Ok(())
    }

    /// Layer 2B: Protocol Security & Admin ACL Matrix (`SaslUser` vs `SaslAdmin` across
    /// `CreateTopics`, `CreatePartitions`, `DeleteTopics`).
    #[tokio::test]
    async fn layer2b_protocol_admin_acl_matrix_enforces_cluster_authorization() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-l2b-acl-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        let auth = SaslPlainAuth::parse_users("admin:adm_pw,user:usr_pw")?.with_admins("admin")?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        )
        .with_sasl_plain(auth);
        let srv = tokio::spawn(broker.serve(listener));

        async fn connect_and_auth(addr: SocketAddr, user: &str, pw: &str) -> Result<TcpStream> {
            let mut s = TcpStream::connect(addr).await?;
            let hs: SaslHandshakeResponse = round_trip(
                &mut s,
                ApiKey::SaslHandshake,
                1,
                1,
                &SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
            )
            .await?;
            assert_eq!(hs.error_code, 0);
            let auth_bytes = Bytes::from(format!("\0{user}\0{pw}").into_bytes());
            let ar: SaslAuthenticateResponse = round_trip(
                &mut s,
                ApiKey::SaslAuthenticate,
                2,
                2,
                &SaslAuthenticateRequest::default().with_auth_bytes(auth_bytes),
            )
            .await?;
            assert_eq!(ar.error_code, 0);
            Ok(s)
        }

        // 1. Non-admin `user` MUST get `31 CLUSTER_AUTHORIZATION_FAILED` on Admin APIs.
        let mut s_user = connect_and_auth(addr, "user", "usr_pw").await?;
        let ct_req = CreateTopicsRequest::default().with_topics(vec![
            kafka_protocol::messages::create_topics_request::CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("acl-topic")))
                .with_num_partitions(1)
                .with_replication_factor(1),
        ]);
        let ct_denied: CreateTopicsResponse =
            round_trip(&mut s_user, ApiKey::CreateTopics, 5, 3, &ct_req).await?;
        assert_eq!(ct_denied.topics[0].error_code, 31);

        let cp_req = CreatePartitionsRequest::default().with_topics(vec![
            kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("acl-topic")))
                .with_count(2),
        ]);
        let cp_denied: CreatePartitionsResponse =
            round_trip(&mut s_user, ApiKey::CreatePartitions, 3, 4, &cp_req).await?;
        assert_eq!(cp_denied.results[0].error_code, 31);

        let dt_req = DeleteTopicsRequest::default()
            .with_topic_names(vec![TopicName(StrBytes::from_static_str("acl-topic"))]);
        let dt_denied: DeleteTopicsResponse =
            round_trip(&mut s_user, ApiKey::DeleteTopics, 5, 5, &dt_req).await?;
        assert_eq!(dt_denied.responses[0].error_code, 31);

        // 2. Admin `admin` MUST succeed (`error_code == 0`) on all 3 Admin APIs!
        let mut s_admin = connect_and_auth(addr, "admin", "adm_pw").await?;
        let ct_ok: CreateTopicsResponse =
            round_trip(&mut s_admin, ApiKey::CreateTopics, 5, 3, &ct_req).await?;
        assert_eq!(ct_ok.topics[0].error_code, 0);

        let cp_ok: CreatePartitionsResponse =
            round_trip(&mut s_admin, ApiKey::CreatePartitions, 3, 4, &cp_req).await?;
        assert_eq!(cp_ok.results[0].error_code, 0);

        let dt_ok: DeleteTopicsResponse =
            round_trip(&mut s_admin, ApiKey::DeleteTopics, 5, 5, &dt_req).await?;
        assert_eq!(dt_ok.responses[0].error_code, 0);

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    /// Wave A.2 + A.3 verification:
    ///   1. `SaslPlainAuth::from_file` loads secret file, ignores `#` comments, and redacts passwords in `Debug`.
    ///   2. `/metrics` exposes P50/P99/P999 latency histograms (`borges_produce_duration_seconds`,
    ///      `borges_fetch_duration_seconds`) and flusher backpressure gauges.
    ///   3. Flipping `metrics.set_draining(true)` immediately flips `/readyz` from `200 OK` to `503`.
    #[tokio::test]
    async fn wave_a_metrics_histograms_draining_readyz_and_sasl_secret_file() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-wave-a-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;

        // 1. SASL secret file + redacted Debug.
        let secret_file = root.join("users.secret");
        std::fs::write(
            &secret_file,
            "# mounted K8s secret\nalice:super_secret_pw_123\n\nbob:other_pw\n",
        )?;
        let auth = SaslPlainAuth::from_file(&secret_file)?.with_admins("alice")?;
        let dbg = format!("{auth:?}");
        assert!(!dbg.contains("super_secret_pw_123"));
        assert!(!dbg.contains("other_pw"));
        assert_eq!(
            auth.verify_plain(b"\0alice\0super_secret_pw_123")
                .as_deref(),
            Some("alice")
        );
        assert!(auth.is_admin(Some("alice")));
        assert!(!auth.is_admin(Some("bob")));

        // 2. Metrics histograms + /readyz draining flip.
        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage.clone(),
        );
        let metrics = broker.metrics();
        let mlistener = TcpListener::bind("127.0.0.1:0").await?;
        let maddr = mlistener.local_addr()?;
        let msrv = tokio::spawn(crate::metrics::serve_metrics_http_with_storage(
            mlistener,
            Arc::clone(&metrics),
            None,
            Some(storage),
        ));
        let srv = tokio::spawn(broker.serve(listener));

        // Drive 1 Produce + 1 Fetch so both latency histograms record observations.
        let mut s = TcpStream::connect(addr).await?;
        let prod_req = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("hist-t")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(build_single_record_batch(0, b"k", b"v"))),
                    ]),
            ]);
        let _: ProduceResponse = round_trip(&mut s, ApiKey::Produce, 8, 1, &prod_req).await?;

        async fn http_get(addr: SocketAddr, path: &str) -> Result<String> {
            let mut c = TcpStream::connect(addr).await?;
            c.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
                .await?;
            let mut out = String::new();
            c.read_to_string(&mut out).await?;
            Ok(out)
        }

        let ready_before = http_get(maddr, "/readyz").await?;
        assert!(ready_before.starts_with("HTTP/1.1 200 OK"));

        let prom = http_get(maddr, "/metrics").await?;
        assert!(prom.contains("borges_produce_duration_seconds_bucket{le=\"+Inf\"} 1"));
        assert!(prom.contains("borges_produce_duration_seconds_count 1"));
        assert!(prom.contains("borges_fetch_duration_seconds_count 0"));
        assert!(prom.contains("borges_flusher_buffered_bytes 0"));
        assert!(prom.contains("borges_flusher_backpressure_rejects_total 0"));
        assert!(prom.contains("borges_draining 0"));

        // Flip draining -> /readyz MUST immediately return 503 Service Unavailable!
        metrics.set_draining(true);
        let ready_draining = http_get(maddr, "/readyz").await?;
        assert!(ready_draining.starts_with("HTTP/1.1 503 Service Unavailable"));
        assert!(ready_draining.contains("draining"));

        srv.abort();
        msrv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    /// Wave B verification over real Kafka TCP:
    ///   1. `IncrementalAlterConfigs` rejects `cleanup.policy=compact` with `40 INVALID_CONFIG`
    ///      (honest config API, never silent fake success) and accepts valid `retention.ms`.
    ///   2. `DescribeConfigs` returns authoritative config entries (`retention.ms`, `cleanup.policy`, etc.).
    ///   3. `ListOffsets(timestamp > 0)` returns the exact first offset with `record.timestamp >= target`,
    ///      or `-1` if target exceeds all timestamps.
    #[tokio::test]
    async fn wave_b_honest_configs_and_timestamp_list_offsets_over_tcp() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "borges-wave-b-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&root)?;
        let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let broker = BorgesBroker::new(
            BrokerConfig {
                listen_addr: addr,
                advertised_host: "127.0.0.1".into(),
                advertised_port: addr.port() as i32,
            },
            storage,
        );
        let srv = tokio::spawn(broker.serve(listener));
        let mut s = TcpStream::connect(addr).await?;

        // 1. Reject unsupported cleanup.policy=compact with 40 (INVALID_CONFIG).
        use kafka_protocol::messages::incremental_alter_configs_request::{
            AlterConfigsResource, AlterableConfig,
        };
        let bad_iac = IncrementalAlterConfigsRequest::default().with_resources(vec![
            AlterConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("ts-topic"))
                .with_configs(vec![
                    AlterableConfig::default()
                        .with_name(StrBytes::from_static_str("cleanup.policy"))
                        .with_config_operation(0)
                        .with_value(Some(StrBytes::from_static_str("compact"))),
                ]),
        ]);
        let bad_resp: IncrementalAlterConfigsResponse =
            round_trip(&mut s, ApiKey::IncrementalAlterConfigs, 1, 1, &bad_iac).await?;
        assert_eq!(bad_resp.responses[0].error_code, 40);

        // 2. Accept valid retention.ms and verify DescribeConfigs returns real entries.
        let ok_iac = IncrementalAlterConfigsRequest::default().with_resources(vec![
            AlterConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("ts-topic"))
                .with_configs(vec![
                    AlterableConfig::default()
                        .with_name(StrBytes::from_static_str("retention.ms"))
                        .with_config_operation(0)
                        .with_value(Some(StrBytes::from_static_str("3600000"))),
                ]),
        ]);
        let ok_resp: IncrementalAlterConfigsResponse =
            round_trip(&mut s, ApiKey::IncrementalAlterConfigs, 1, 2, &ok_iac).await?;
        assert_eq!(ok_resp.responses[0].error_code, 0);

        let desc_req = DescribeConfigsRequest::default().with_resources(vec![
            kafka_protocol::messages::describe_configs_request::DescribeConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("ts-topic")),
        ]);
        let desc_resp: DescribeConfigsResponse =
            round_trip(&mut s, ApiKey::DescribeConfigs, 4, 3, &desc_req).await?;
        assert_eq!(desc_resp.results[0].error_code, 0);
        assert!(
            desc_resp.results[0]
                .configs
                .iter()
                .any(|c| c.name.as_str() == "cleanup.policy"
                    && c.value.as_ref().map(|v| v.as_str()) == Some("delete"))
        );

        // 3. Produce 3 records with timestamps 10_000, 20_000, 30_000 and verify ListOffsets(ts > 0).
        for (i, ts) in [(0, 10_000i64), (1, 20_000), (2, 30_000)] {
            let batch = borges_proto::build_single_record_batch_full(
                0,
                ts,
                Some(b"k"),
                Some(format!("v-{i}").as_bytes()),
            );
            let preq = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("ts-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let presp: ProduceResponse =
                round_trip(&mut s, ApiKey::Produce, 8, 10 + i, &preq).await?;
            assert_eq!(presp.responses[0].partition_responses[0].error_code, 0);
        }

        let query_ts = |ts: i64| {
            ListOffsetsRequest::default().with_topics(vec![
                kafka_protocol::messages::list_offsets_request::ListOffsetsTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("ts-topic")))
                    .with_partitions(vec![
                        kafka_protocol::messages::list_offsets_request::ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(ts),
                    ]),
            ])
        };

        let r_15k: ListOffsetsResponse =
            round_trip(&mut s, ApiKey::ListOffsets, 5, 20, &query_ts(15_000)).await?;
        assert_eq!(r_15k.topics[0].partitions[0].offset, 1);

        let r_25k: ListOffsetsResponse =
            round_trip(&mut s, ApiKey::ListOffsets, 5, 21, &query_ts(25_000)).await?;
        assert_eq!(r_25k.topics[0].partitions[0].offset, 2);

        let r_99k: ListOffsetsResponse =
            round_trip(&mut s, ApiKey::ListOffsets, 5, 22, &query_ts(99_000)).await?;
        assert_eq!(r_99k.topics[0].partitions[0].offset, -1);

        srv.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }
}
