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
use tracing::{debug, error, info, warn};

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
        if self.sasl_auth.is_some() && self.tls_acceptor.is_none() {
            warn!(
                "SASL/PLAIN enabled without TLS (--tls-cert/--tls-key); credentials will traverse the network in plaintext!"
            );
        }
        let conn_sem = Arc::new(Semaphore::new(self.max_connections));
        loop {
            let (socket, peer) = match listener.accept().await {
                Ok(pair) => pair,
                Err(e) => {
                    warn!(error = %e, "transient TCP accept error; backing off briefly");
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue;
                }
            };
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
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        acceptor.accept(socket),
                    )
                    .await
                    {
                        Ok(Ok(tls_stream)) => {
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
                        Ok(Err(e)) => Err(anyhow::anyhow!("TLS handshake failed: {e}")),
                        Err(_) => Err(anyhow::anyhow!("TLS handshake timed out after 10s")),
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
async fn drain_in_flight<F, W>(
    in_flight: &mut FuturesOrdered<F>,
    writer: &mut W,
    in_flight_produces: &mut usize,
    prev_stateful_done: &mut Option<tokio::sync::oneshot::Receiver<()>>,
) -> Result<()>
where
    F: std::future::Future<Output = Result<(Bytes, bool)>>,
    W: AsyncWrite + Unpin,
{
    while let Some(res) = in_flight.next().await {
        let (bytes, _) = res?;
        if !bytes.is_empty() {
            writer.write_all(&bytes).await?;
        }
    }
    *in_flight_produces = 0;
    *prev_stateful_done = None;
    Ok(())
}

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
    // Tracks whether `in_flight` currently holds pipelined Produce completions or
    // non-Produce stateful requests so cross-API causal order (CreateTopics->Produce,
    // Produce->Fetch/OffsetCommit/DeleteTopics) is preserved without blocking
    // consecutive pipelined Produce batches from coalescing into WAL group commits.
    let mut in_flight_produces: usize = 0;
    let mut prev_stateful_done: Option<tokio::sync::oneshot::Receiver<()>> = None;
    let mut eof = false;
    let mut authenticated = sasl_auth.is_none();
    let mut is_admin = sasl_auth.is_none();
    let mut principal: Option<String> = None;

    const PRE_AUTH_MAX_FRAME_BYTES: usize = 512 * 1024;
    loop {
        let frame_limit = if authenticated {
            max_request_bytes
        } else {
            max_request_bytes.min(PRE_AUTH_MAX_FRAME_BYTES)
        };
        while in_flight.len() < MAX_IN_FLIGHT
            && let Some(mut frame) = try_split_frame_bounded(&mut read_buf, frame_limit)?
        {
            let (api_key, header) = decode_request_header(&mut frame)?;
            if !authenticated {
                match api_key {
                    ApiKey::ApiVersions => {}
                    ApiKey::SaslHandshake => {
                        // Drain any earlier pipelined pre-auth responses (e.g. ApiVersions)
                        // before writing the SASL response to preserve strict FIFO order.
                        drain_in_flight(
                            &mut in_flight,
                            &mut writer,
                            &mut in_flight_produces,
                            &mut prev_stateful_done,
                        )
                        .await?;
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
                        drain_in_flight(
                            &mut in_flight,
                            &mut writer,
                            &mut in_flight_produces,
                            &mut prev_stateful_done,
                        )
                        .await?;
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
                            principal = Some(user.clone());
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
                        // Break inner frame loop so `frame_limit` immediately upgrades from
                        // PRE_AUTH_MAX_FRAME_BYTES to `max_request_bytes` for pipelined frames.
                        break;
                    }
                    other => {
                        anyhow::bail!("rejecting unauthenticated Kafka request {other:?}");
                    }
                }
            }
            if api_key == ApiKey::Produce {
                // If an earlier non-Produce stateful request (e.g. CreateTopics) is queued
                // in `in_flight`, we MUST drive `in_flight` to completion via `drain_in_flight`
                // rather than awaiting `prev_stateful_done` directly (since `FuturesOrdered`
                // only makes progress when polled!).
                if prev_stateful_done.is_some() {
                    drain_in_flight(
                        &mut in_flight,
                        &mut writer,
                        &mut in_flight_produces,
                        &mut prev_stateful_done,
                    )
                    .await?;
                }
                let started = std::time::Instant::now();
                let body_len = frame.len() as u64;
                let pending = enqueue_produce_request(
                    header.request_api_version,
                    header.correlation_id,
                    &mut frame,
                    &storage,
                    cluster.as_deref(),
                    sasl_auth.as_ref(),
                    principal.as_deref(),
                )
                .await?;
                let met = Arc::clone(&metrics);
                in_flight_produces += 1;
                in_flight.push_back(futures::future::Either::Left(async move {
                    let res = finish_produce_request(pending).await;
                    met.produce_latency.observe(started.elapsed());
                    met.produce_requests_total.fetch_add(1, Ordering::Relaxed);
                    met.produce_bytes_total
                        .fetch_add(body_len, Ordering::Relaxed);
                    if res.is_err() {
                        met.produce_errors_total.fetch_add(1, Ordering::Relaxed);
                    }
                    res.map(|b| (b, true))
                }));
                continue;
            }
            // If pipelined Produce requests are in flight and a non-Produce request arrives
            // on the same connection (e.g. Fetch/ListOffsets/OffsetCommit/DeleteTopics),
            // drain those Produce completions first to preserve read-your-own-writes and
            // cross-API causal order with zero overhead on pure Producer/Consumer sockets.
            if in_flight_produces > 0 {
                drain_in_flight(
                    &mut in_flight,
                    &mut writer,
                    &mut in_flight_produces,
                    &mut prev_stateful_done,
                )
                .await?;
            }
            let is_stateful = matches!(
                api_key,
                ApiKey::OffsetCommit
                    | ApiKey::JoinGroup
                    | ApiKey::SyncGroup
                    | ApiKey::LeaveGroup
                    | ApiKey::CreateTopics
                    | ApiKey::DeleteTopics
                    | ApiKey::CreatePartitions
                    | ApiKey::IncrementalAlterConfigs
                    | ApiKey::DeleteGroups
                    | ApiKey::InitProducerId
            );
            let (wait_prev, signal_done) = if is_stateful {
                let (tx, rx) = tokio::sync::oneshot::channel();
                (prev_stateful_done.replace(rx), Some(tx))
            } else {
                (None, None)
            };
            let cfg = Arc::clone(&config);
            let st = storage.clone();
            let coord = coordinator.clone();
            let cl = cluster.clone();
            let met = Arc::clone(&metrics);
            let sa = sasl_auth.clone();
            let pr = principal.clone();
            in_flight.push_back(futures::future::Either::Right(async move {
                if let Some(prev) = wait_prev {
                    let _ = prev.await;
                }
                let res = dispatch_request_owned(
                    api_key,
                    header.request_api_version,
                    header.correlation_id,
                    frame,
                    cfg,
                    st,
                    coord,
                    cl,
                    met,
                    is_admin,
                    sa,
                    pr,
                )
                .await;
                if let Some(tx) = signal_done {
                    let _ = tx.send(());
                }
                res.map(|b| (b, false))
            }));
        }

        if eof && in_flight.is_empty() {
            break;
        }

        tokio::select! {
            biased;

            Some(res) = in_flight.next(), if !in_flight.is_empty() => {
                let (first, first_is_produce) = res?;
                if first_is_produce {
                    in_flight_produces -= 1;
                }
                // Coalesce any additional already-completed FIFO responses into a single
                // TCP write syscall; skip empty responses (e.g. `Produce(acks=0)`).
                if let Some(Some(second_res)) = in_flight.next().now_or_never() {
                    let (second, second_is_produce) = second_res?;
                    if second_is_produce {
                        in_flight_produces -= 1;
                    }
                    coalesced.clear();
                    coalesced.extend_from_slice(&first);
                    coalesced.extend_from_slice(&second);
                    while let Some(Some(next_res)) = in_flight.next().now_or_never() {
                        let (next_bytes, next_is_produce) = next_res?;
                        if next_is_produce {
                            in_flight_produces -= 1;
                        }
                        coalesced.extend_from_slice(&next_bytes);
                    }
                    if !coalesced.is_empty() {
                        writer.write_all(&coalesced).await?;
                    }
                } else if !first.is_empty() {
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
    sasl_auth: Option<SaslPlainAuth>,
    principal: Option<String>,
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
        sasl_auth.as_ref(),
        principal.as_deref(),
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

/// Validates a Kafka topic name (`[a-zA-Z0-9._-]{1,249}`, excluding `.` and `..`).
fn is_valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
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
    meta.leader_id == Some(c.broker_id())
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

enum PendingPartProduce {
    Immediate(PartitionProduceResponse),
    Queued {
        topic: String,
        partition: i32,
        rx: tokio::sync::oneshot::Receiver<Result<borges_storage::ProduceResult>>,
    },
}

struct PendingProduce {
    api_version: i16,
    correlation_id: i32,
    acks: i16,
    topics: Vec<(String, Vec<PendingPartProduce>)>,
}

async fn enqueue_produce_request(
    api_version: i16,
    correlation_id: i32,
    body: &mut Bytes,
    storage: &StorageManager,
    cluster: Option<&dyn ClusterMeta>,
    sasl_auth: Option<&SaslPlainAuth>,
    principal: Option<&str>,
) -> Result<PendingProduce> {
    let req = ProduceRequest::decode(body, api_version)?;
    let mut topics = Vec::with_capacity(req.topic_data.len());
    for topic in req.topic_data {
        let topic_name = topic.name.to_string();
        let can_write = sasl_auth.is_none_or(|a| a.can_write(principal, &topic_name));
        let mut parts = Vec::with_capacity(topic.partition_data.len());
        for part in topic.partition_data {
            let pid = part.index;
            let raw = part.records.unwrap_or_default();
            if !can_write {
                parts.push(PendingPartProduce::Immediate(
                    PartitionProduceResponse::default()
                        .with_index(pid)
                        .with_error_code(29), // TOPIC_AUTHORIZATION_FAILED
                ));
            } else if !is_partition_leader(cluster, &topic_name, pid) {
                parts.push(PendingPartProduce::Immediate(
                    PartitionProduceResponse::default()
                        .with_index(pid)
                        .with_error_code(6), // NOT_LEADER_OR_FOLLOWER
                ));
            } else {
                match storage.get_or_create_partition(&topic_name, pid).await {
                    Some(handle) => match handle.enqueue_produce(raw).await {
                        Ok(rx) => parts.push(PendingPartProduce::Queued {
                            topic: topic_name.clone(),
                            partition: pid,
                            rx,
                        }),
                        Err(e) => {
                            let code = produce_error_code(&e);
                            error!(topic = %topic_name, partition = pid, code, error = %e, "produce enqueue failed");
                            parts.push(PendingPartProduce::Immediate(
                                PartitionProduceResponse::default()
                                    .with_index(pid)
                                    .with_error_code(code),
                            ));
                        }
                    },
                    None => parts.push(PendingPartProduce::Immediate(
                        PartitionProduceResponse::default()
                            .with_index(pid)
                            .with_error_code(3), // UNKNOWN_TOPIC_OR_PARTITION
                    )),
                }
            }
        }
        topics.push((topic_name, parts));
    }
    Ok(PendingProduce {
        api_version,
        correlation_id,
        acks: req.acks,
        topics,
    })
}

async fn finish_produce_request(pending: PendingProduce) -> Result<Bytes> {
    let mut topic_resps = Vec::with_capacity(pending.topics.len());
    for (topic_name, parts) in pending.topics {
        let mut part_resps = Vec::with_capacity(parts.len());
        for part in parts {
            let resp = match part {
                PendingPartProduce::Immediate(r) => r,
                PendingPartProduce::Queued {
                    topic,
                    partition,
                    rx,
                } => match rx.await {
                    Ok(Ok(res)) => PartitionProduceResponse::default()
                        .with_index(partition)
                        .with_error_code(0)
                        .with_base_offset(res.base_offset),
                    Ok(Err(e)) => {
                        let code = produce_error_code(&e);
                        error!(topic = %topic, partition, code, error = %e, "produce failed");
                        PartitionProduceResponse::default()
                            .with_index(partition)
                            .with_error_code(code)
                    }
                    Err(_) => PartitionProduceResponse::default()
                        .with_index(partition)
                        .with_error_code(-1),
                },
            };
            part_resps.push(resp);
        }
        topic_resps.push(
            TopicProduceResponse::default()
                .with_name(TopicName(StrBytes::from_string(topic_name)))
                .with_partition_responses(part_resps),
        );
    }
    if pending.acks == 0 {
        // Kafka wire protocol: `acks=0` MUST NOT emit a response frame on the wire.
        return Ok(Bytes::new());
    }
    let resp = ProduceResponse::default().with_responses(topic_resps);
    Ok(encode_response(
        pending.correlation_id,
        pending.api_version,
        &resp,
    )?)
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
    sasl_auth: Option<&SaslPlainAuth>,
    principal: Option<&str>,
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
                        let default_cfg = borges_storage::TopicConfig::default();
                        let pairs = [
                            (
                                "retention.ms",
                                cfg.retention_ms.to_string(),
                                cfg.retention_ms != default_cfg.retention_ms,
                            ),
                            (
                                "retention.bytes",
                                cfg.retention_bytes.to_string(),
                                cfg.retention_bytes != default_cfg.retention_bytes,
                            ),
                            (
                                "max.message.bytes",
                                cfg.max_message_bytes.to_string(),
                                cfg.max_message_bytes != default_cfg.max_message_bytes,
                            ),
                            (
                                "cleanup.policy",
                                cfg.cleanup_policy.clone(),
                                cfg.cleanup_policy != default_cfg.cleanup_policy,
                            ),
                        ];
                        for (k, v, is_dynamic) in pairs {
                            let requested = r.configuration_keys.as_ref().is_none_or(|keys| {
                                keys.is_empty() || keys.iter().any(|rk| rk.as_str() == k)
                            });
                            if requested {
                                // Kafka ConfigSource: 1 = DYNAMIC_TOPIC_CONFIG, 5 = DEFAULT_CONFIG.
                                let src: i8 = if is_dynamic { 1 } else { 5 };
                                configs.push(
                                    kafka_protocol::messages::describe_configs_response::DescribeConfigsResourceResult::default()
                                        .with_name(StrBytes::from_static_str(k))
                                        .with_value(Some(StrBytes::from_string(v)))
                                        .with_config_source(src),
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
                    None if !is_valid_topic_name(&name) => {
                        topic_resps.push(
                            MetadataResponseTopic::default()
                                .with_error_code(17) // INVALID_TOPIC_EXCEPTION
                                .with_name(Some(TopicName(StrBytes::from_string(name))))
                                .with_is_internal(is_internal),
                        );
                        continue;
                    }
                    None if req.allow_auto_topic_creation && cluster.is_none() && is_admin => {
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
                if !is_valid_topic_name(&name) {
                    results.push(
                        CreatableTopicResult::default()
                            .with_name(TopicName(StrBytes::from_string(name)))
                            .with_error_code(17), // INVALID_TOPIC_EXCEPTION
                    );
                    continue;
                }
                let num_parts = if t.num_partitions == -1 {
                    1
                } else if t.num_partitions <= 0 || t.num_partitions > 10_000 {
                    results.push(
                        CreatableTopicResult::default()
                            .with_name(TopicName(StrBytes::from_string(name)))
                            .with_error_code(37), // INVALID_PARTITIONS
                    );
                    continue;
                } else {
                    t.num_partitions
                };
                if !req.validate_only {
                    storage.create_topic(name.clone(), num_parts).await;
                }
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
            let pending = enqueue_produce_request(
                api_version,
                correlation_id,
                body,
                storage,
                cluster,
                sasl_auth,
                principal,
            )
            .await?;
            finish_produce_request(pending).await
        }
        ApiKey::Fetch => {
            const MAX_SERVER_FETCH_BYTES: usize = 64 * 1024 * 1024;
            let req = FetchRequest::decode(body, api_version)?;
            let max_bytes = if req.max_bytes > 0 {
                (req.max_bytes as usize).min(MAX_SERVER_FETCH_BYTES)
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
                let part_resp = if !sasl_auth.is_none_or(|a| a.can_read(principal, &topic_name)) {
                    FetchPartitionData::default()
                        .with_partition_index(pid)
                        .with_error_code(29) // TOPIC_AUTHORIZATION_FAILED
                } else if !is_partition_leader(cluster, &topic_name, pid) {
                    FetchPartitionData::default()
                        .with_partition_index(pid)
                        .with_error_code(6) // NOT_LEADER_OR_FOLLOWER
                } else {
                    match storage.get_or_create_partition(&topic_name, pid).await {
                        Some(handle) => {
                            let cur_hwm = handle.high_watermark();
                            let log_start = storage
                                .meta_store()
                                .and_then(|m| m.get_partition_meta(&topic_name, pid).ok())
                                .map_or(0, |pm| pm.log_start_offset);
                            if part.fetch_offset > cur_hwm || part.fetch_offset < log_start {
                                FetchPartitionData::default()
                                    .with_partition_index(pid)
                                    .with_error_code(1) // OFFSET_OUT_OF_RANGE
                                    .with_high_watermark(cur_hwm)
                                    .with_last_stable_offset(cur_hwm)
                                    .with_log_start_offset(log_start)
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
                                            .with_log_start_offset(log_start)
                                            .with_records(Some(res.records))
                                    }
                                    Err(e) => {
                                        warn!(topic = %topic_name, partition = pid, error = %e, "fetch failed");
                                        FetchPartitionData::default()
                                            .with_partition_index(pid)
                                            .with_error_code(-1)
                                    }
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
                    let (error_code, offset) = if !sasl_auth
                        .is_none_or(|a| a.can_read(principal, &topic_name))
                    {
                        (29, -1) // TOPIC_AUTHORIZATION_FAILED
                    } else if !is_partition_leader(cluster, &topic_name, pid) {
                        (6, -1) // NOT_LEADER_OR_FOLLOWER
                    } else {
                        match storage.get_or_create_partition(&topic_name, pid).await {
                            Some(handle) => match handle.list_offsets(part.timestamp).await {
                                Ok(off) => (0, off),
                                Err(e) => {
                                    warn!(topic = %topic_name, partition = pid, error = %e, "list_offsets failed");
                                    (-1, -1)
                                }
                            },
                            None => (3, -1), // UNKNOWN_TOPIC_OR_PARTITION
                        }
                    };
                    part_resps.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(pid)
                            .with_error_code(error_code)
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
                .sync_group(
                    req.group_id.as_str(),
                    req.generation_id,
                    req.member_id.as_str(),
                    assignments,
                )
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
            let fence_err = if is_coord {
                coordinator
                    .validate_offset_commit(
                        &group_id,
                        req.generation_id_or_member_epoch,
                        req.member_id.as_str(),
                    )
                    .await
                    .err()
            } else {
                Some(16) // NOT_COORDINATOR
            };
            let mut topic_resps = Vec::with_capacity(req.topics.len());
            for t in req.topics {
                let topic_name = t.name.to_string();
                let mut part_resps = Vec::with_capacity(t.partitions.len());
                for p in t.partitions {
                    let code = if let Some(err_code) = fence_err {
                        err_code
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
                    let mut group_err: i16 = 0;
                    match g.topics {
                        None => match storage.list_consumer_offsets(&gid).await {
                            Ok(all) => {
                                let mut by_topic: std::collections::BTreeMap<
                                    String,
                                    Vec<(i32, i64)>,
                                > = std::collections::BTreeMap::new();
                                for (tname, pid, off) in all {
                                    by_topic.entry(tname).or_default().push((pid, off));
                                }
                                for (tname, mut parts) in by_topic {
                                    parts.sort_by_key(|&(pid, _)| pid);
                                    let parts_out = parts
                                        .into_iter()
                                        .map(|(pid, off)| {
                                            OffsetFetchResponsePartitions::default()
                                                .with_partition_index(pid)
                                                .with_committed_offset(off)
                                                .with_error_code(0)
                                        })
                                        .collect();
                                    topics_out.push(
                                        OffsetFetchResponseTopics::default()
                                            .with_name(TopicName(StrBytes::from_string(tname)))
                                            .with_partitions(parts_out),
                                    );
                                }
                            }
                            Err(e) => {
                                warn!(group = %gid, error = %e, "list_consumer_offsets failed");
                                group_err = -1;
                            }
                        },
                        Some(req_topics) => {
                            for t in req_topics {
                                let tname = t.name.to_string();
                                let mut parts_out = Vec::with_capacity(t.partition_indexes.len());
                                for pid in t.partition_indexes {
                                    let (committed, err_code) = match storage
                                        .fetch_consumer_offset(&gid, &tname, pid)
                                        .await
                                    {
                                        Ok(Some(off)) => (off, 0),
                                        Ok(None) => (-1, 0),
                                        Err(e) => {
                                            warn!(group = %gid, topic = %tname, partition = pid, error = %e, "offset fetch failed");
                                            (-1, -1)
                                        }
                                    };
                                    parts_out.push(
                                        OffsetFetchResponsePartitions::default()
                                            .with_partition_index(pid)
                                            .with_committed_offset(committed)
                                            .with_error_code(err_code),
                                    );
                                }
                                topics_out.push(
                                    OffsetFetchResponseTopics::default()
                                        .with_name(TopicName(StrBytes::from_string(tname)))
                                        .with_partitions(parts_out),
                                );
                            }
                        }
                    }
                    group_resps.push(
                        OffsetFetchResponseGroup::default()
                            .with_group_id(g.group_id)
                            .with_topics(topics_out)
                            .with_error_code(group_err),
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
                let mut top_err: i16 = 0;
                match req.topics {
                    None => match storage.list_consumer_offsets(&gid).await {
                        Ok(all) => {
                            let mut by_topic: std::collections::BTreeMap<String, Vec<(i32, i64)>> =
                                std::collections::BTreeMap::new();
                            for (tname, pid, off) in all {
                                by_topic.entry(tname).or_default().push((pid, off));
                            }
                            for (tname, mut parts) in by_topic {
                                parts.sort_by_key(|&(pid, _)| pid);
                                let parts_out = parts
                                    .into_iter()
                                    .map(|(pid, off)| {
                                        OffsetFetchResponsePartition::default()
                                            .with_partition_index(pid)
                                            .with_committed_offset(off)
                                            .with_error_code(0)
                                    })
                                    .collect();
                                topics_out.push(
                                    OffsetFetchResponseTopic::default()
                                        .with_name(TopicName(StrBytes::from_string(tname)))
                                        .with_partitions(parts_out),
                                );
                            }
                        }
                        Err(e) => {
                            warn!(group = %gid, error = %e, "list_consumer_offsets failed");
                            top_err = -1;
                        }
                    },
                    Some(req_topics) => {
                        for t in req_topics {
                            let tname = t.name.to_string();
                            let mut parts_out = Vec::with_capacity(t.partition_indexes.len());
                            for pid in t.partition_indexes {
                                let (committed, err_code) = match storage
                                    .fetch_consumer_offset(&gid, &tname, pid)
                                    .await
                                {
                                    Ok(Some(off)) => (off, 0),
                                    Ok(None) => (-1, 0),
                                    Err(e) => {
                                        warn!(group = %gid, topic = %tname, partition = pid, error = %e, "offset fetch failed");
                                        (-1, -1)
                                    }
                                };
                                parts_out.push(
                                    OffsetFetchResponsePartition::default()
                                        .with_partition_index(pid)
                                        .with_committed_offset(committed)
                                        .with_error_code(err_code),
                                );
                            }
                            topics_out.push(
                                OffsetFetchResponseTopic::default()
                                    .with_name(TopicName(StrBytes::from_string(tname)))
                                    .with_partitions(parts_out),
                            );
                        }
                    }
                }
                OffsetFetchResponse::default()
                    .with_topics(topics_out)
                    .with_error_code(top_err)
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
                if r.resource_type != 2 {
                    // Honest config API: reject unsupported non-topic resource types.
                    code = 40; // INVALID_CONFIG
                } else if !r.configs.is_empty() {
                    let tname = r.resource_name.to_string();
                    let mut cfg = match storage.meta_store() {
                        Some(meta) => match meta.get_topic_config(&tname) {
                            Ok(c) => c,
                            Err(_) => {
                                responses.push(
                                    AlterConfigsResourceResponse::default()
                                        .with_error_code(-1)
                                        .with_resource_type(r.resource_type)
                                        .with_resource_name(r.resource_name),
                                );
                                continue;
                            }
                        },
                        None => borges_storage::TopicConfig::default(),
                    };
                    let defaults = borges_storage::TopicConfig::default();
                    for entry in &r.configs {
                        let key = entry.name.as_str();
                        let op = entry.config_operation; // 0=SET, 1=DELETE, 2=APPEND, 3=SUBTRACT
                        if op != 0 && op != 1 {
                            code = 40; // INVALID_CONFIG
                            continue;
                        }
                        let val = entry.value.as_ref().map(|v| v.as_str()).unwrap_or("");
                        match (key, op) {
                            ("retention.ms", 1) => cfg.retention_ms = defaults.retention_ms,
                            ("retention.bytes", 1) => {
                                cfg.retention_bytes = defaults.retention_bytes
                            }
                            ("max.message.bytes", 1) => {
                                cfg.max_message_bytes = defaults.max_message_bytes
                            }
                            ("cleanup.policy", 1) => {
                                cfg.cleanup_policy = defaults.cleanup_policy.clone()
                            }
                            ("retention.ms", 0) => match val.parse::<i64>() {
                                Ok(v) => cfg.retention_ms = v,
                                Err(_) => code = 40, // INVALID_CONFIG
                            },
                            ("retention.bytes", 0) => match val.parse::<i64>() {
                                Ok(v) => cfg.retention_bytes = v,
                                Err(_) => code = 40,
                            },
                            ("max.message.bytes", 0) => match val.parse::<i64>() {
                                Ok(v) => cfg.max_message_bytes = v,
                                Err(_) => code = 40,
                            },
                            ("cleanup.policy", 0) => {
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
mod tests;
