//! Borges Kafka-compatible TCP broker server built on Tokio.

use std::net::SocketAddr;

use anyhow::Result;
use borges_proto::{decode_request_header, encode_response, try_split_frame};
use borges_storage::StorageManager;
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, BrokerId, CreateTopicsRequest,
    CreateTopicsResponse, FetchRequest, FetchResponse, ListOffsetsRequest, ListOffsetsResponse,
    MetadataRequest, MetadataResponse, ProduceRequest, ProduceResponse, TopicName,
    api_versions_response::ApiVersion,
    create_topics_response::CreatableTopicResult,
    fetch_response::{FetchableTopicResponse, PartitionData as FetchPartitionData},
    list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse},
    metadata_response::{MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic},
    produce_response::{PartitionProduceResponse, TopicProduceResponse},
};
use kafka_protocol::protocol::{Decodable, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info};

#[derive(Clone)]
pub struct BrokerConfig {
    pub listen_addr: SocketAddr,
    pub advertised_host: String,
    pub advertised_port: i32,
}

pub struct BorgesBroker {
    config: BrokerConfig,
    storage: StorageManager,
}

impl BorgesBroker {
    pub fn new(config: BrokerConfig, storage: StorageManager) -> Self {
        Self { config, storage }
    }

    pub async fn serve(self, listener: TcpListener) -> Result<()> {
        info!(
            addr = %listener.local_addr()?,
            wal = self.storage.wal_backend_name(),
            "Borges broker listening"
        );
        loop {
            let (socket, peer) = listener.accept().await?;
            let _ = socket.set_nodelay(true);
            let storage = self.storage.clone();
            let config = self.config.clone();
            tokio::spawn(async move {
                if let Err(e) = handle_connection(socket, config, storage).await {
                    debug!(%peer, error = %e, "connection closed");
                }
            });
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    config: BrokerConfig,
    storage: StorageManager,
) -> Result<()> {
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    loop {
        while let Some(mut frame) = try_split_frame(&mut read_buf) {
            let (api_key, header) = decode_request_header(&mut frame)?;
            let api_version = header.request_api_version;
            let correlation_id = header.correlation_id;

            let resp_bytes = dispatch_request(
                api_key,
                api_version,
                correlation_id,
                &mut frame,
                &config,
                &storage,
            )
            .await?;
            socket.write_all(&resp_bytes).await?;
        }

        let n = socket.read_buf(&mut read_buf).await?;
        if n == 0 {
            return Ok(());
        }
    }
}

async fn dispatch_request(
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    body: &mut Bytes,
    config: &BrokerConfig,
    storage: &StorageManager,
) -> Result<Bytes> {
    match api_key {
        ApiKey::ApiVersions => {
            let _req = ApiVersionsRequest::decode(body, api_version)?;
            let mut resp = ApiVersionsResponse::default().with_error_code(0);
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
            ];
            Ok(encode_response(correlation_id, api_version, &resp)?)
        }
        ApiKey::Metadata => {
            let req = MetadataRequest::decode(body, api_version)?;
            let mut resp = MetadataResponse::default()
                .with_controller_id(BrokerId(0))
                .with_brokers(vec![
                    MetadataResponseBroker::default()
                        .with_node_id(BrokerId(0))
                        .with_host(StrBytes::from_string(config.advertised_host.clone()))
                        .with_port(config.advertised_port),
                ]);

            let requested_topics: Vec<String> = match req.topics {
                Some(topics) if !topics.is_empty() => topics
                    .into_iter()
                    .filter_map(|t| t.name.map(|n| n.to_string()))
                    .collect(),
                _ => storage
                    .list_topics()
                    .await
                    .into_iter()
                    .map(|(n, _)| n)
                    .collect(),
            };

            let mut topic_resps = Vec::with_capacity(requested_topics.len());
            for name in requested_topics {
                let _ = storage.get_or_create_partition(&name, 0).await;
                let part_count = storage
                    .list_topics()
                    .await
                    .into_iter()
                    .find(|(n, _)| n == &name)
                    .map_or(1, |(_, c)| c);
                let partitions = (0..part_count as i32)
                    .map(|pid| {
                        MetadataResponsePartition::default()
                            .with_error_code(0)
                            .with_partition_index(pid)
                            .with_leader_id(BrokerId(0))
                            .with_replica_nodes(vec![BrokerId(0)])
                            .with_isr_nodes(vec![BrokerId(0)])
                    })
                    .collect();
                topic_resps.push(
                    MetadataResponseTopic::default()
                        .with_error_code(0)
                        .with_name(Some(TopicName(StrBytes::from_string(name))))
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
        ApiKey::Produce => {
            let req = ProduceRequest::decode(body, api_version)?;
            let mut topic_resps = Vec::with_capacity(req.topic_data.len());
            for topic in req.topic_data {
                let topic_name = topic.name.to_string();
                let mut part_resps = Vec::with_capacity(topic.partition_data.len());
                for part in topic.partition_data {
                    let pid = part.index;
                    let raw = part.records.unwrap_or_default();
                    let part_resp = match storage.get_or_create_partition(&topic_name, pid).await {
                        Some(handle) => match handle.produce(raw).await {
                            Ok(res) => PartitionProduceResponse::default()
                                .with_index(pid)
                                .with_error_code(0)
                                .with_base_offset(res.base_offset),
                            Err(e) => {
                                error!(topic = %topic_name, partition = pid, error = %e, "produce failed");
                                PartitionProduceResponse::default()
                                    .with_index(pid)
                                    .with_error_code(-1)
                            }
                        },
                        None => PartitionProduceResponse::default()
                            .with_index(pid)
                            .with_error_code(3), // UNKNOWN_TOPIC_OR_PARTITION
                    };
                    part_resps.push(part_resp);
                }
                topic_resps.push(
                    TopicProduceResponse::default()
                        .with_name(TopicName(StrBytes::from_string(topic_name)))
                        .with_partition_responses(part_resps),
                );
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
            let mut topic_resps = Vec::with_capacity(req.topics.len());
            for topic in req.topics {
                let topic_name = topic.topic.to_string();
                let mut part_resps = Vec::with_capacity(topic.partitions.len());
                for part in topic.partitions {
                    let pid = part.partition;
                    let p_max = if part.partition_max_bytes > 0 {
                        (part.partition_max_bytes as usize).min(max_bytes)
                    } else {
                        max_bytes
                    };
                    let part_resp = match storage.get_or_create_partition(&topic_name, pid).await {
                        Some(handle) => match handle.fetch(part.fetch_offset, p_max).await {
                            Ok(res) => FetchPartitionData::default()
                                .with_partition_index(pid)
                                .with_error_code(0)
                                .with_high_watermark(res.high_watermark)
                                .with_records(Some(res.records)),
                            Err(_) => FetchPartitionData::default()
                                .with_partition_index(pid)
                                .with_error_code(-1),
                        },
                        None => FetchPartitionData::default()
                            .with_partition_index(pid)
                            .with_error_code(3),
                    };
                    part_resps.push(part_resp);
                }
                topic_resps.push(
                    FetchableTopicResponse::default()
                        .with_topic(TopicName(StrBytes::from_string(topic_name)))
                        .with_partitions(part_resps),
                );
            }
            let resp = FetchResponse::default().with_responses(topic_resps);
            Ok(encode_response(correlation_id, api_version, &resp)?)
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
        }]);
        assert!(matches!(
            stale_commit,
            Err(MetaError::StaleLeaseEpoch { .. })
        ));

        task_b.abort();
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }
}
