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
        let resp: ProduceResponse = round_trip(&mut client, ApiKey::Produce, 9, corr, &req).await?;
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

    use borges_storage::{MetaError, MetaStore, RedbMetaStore, SegmentCommit, SegmentEntry};
    use object_store::local::LocalFileSystem;

    let root = std::env::temp_dir().join(format!("borges-takeover-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let obj_dir = root.join("object_store");
    let meta_path = root.join("meta.json");
    let wal_a_dir = root.join("broker_a");
    let wal_b_dir = root.join("broker_b");
    std::fs::create_dir_all(&obj_dir)?;

    let store_a = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
    let meta_a = Arc::new(RedbMetaStore::open(&meta_path)?);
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
    let meta_b = Arc::clone(&meta_a);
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
            max_timestamp_ms: 0,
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

    use borges_storage::{MetaStore, RedbMetaStore};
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
    let meta_a: Arc<dyn MetaStore> = Arc::new(RedbMetaStore::open(&meta_path)?);
    let wal_a = WalBackend::open(root.join("a.wal"), WalMode::Null)?;
    let storage_a = StorageManager::with_shared_storage(
        wal_a,
        store_a,
        Arc::clone(&meta_a),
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
    let meta_b: Arc<dyn MetaStore> = Arc::clone(&meta_a);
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
    use borges_storage::{MetaStore, RedbMetaStore};
    use object_store::ObjectStore;
    use object_store::local::LocalFileSystem;
    use object_store::path::Path as ObjectPath;

    let root = std::env::temp_dir().join(format!("borges-3tier-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let obj_dir = root.join("obj");
    let meta_path = root.join("meta.json");
    std::fs::create_dir_all(&obj_dir)?;

    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
    let meta: Arc<dyn MetaStore> = Arc::new(RedbMetaStore::open(&meta_path)?);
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
    let oor_resp: FetchResponse = round_trip(&mut consumer, ApiKey::Fetch, 12, 1, &oor_req).await?;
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
    let wake_resp: FetchResponse = round_trip(&mut consumer, ApiKey::Fetch, 12, 4, &lp_req).await?;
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
    let r2: ProduceResponse = round_trip(&mut s, ApiKey::Produce, 8, 2, &send_produce(b0)).await?;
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
    let prod_resp: ProduceResponse = round_trip(&mut s, ApiKey::Produce, 8, 4, &prod_req).await?;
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
        kafka_protocol::messages::incremental_alter_configs_request::AlterConfigsResource::default(
        )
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
        &SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0wrong")),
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
        &SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0s3cr3t")),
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
async fn self_differential_four_read_paths_and_two_write_paths_match_byte_for_byte() -> Result<()> {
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
            let straddle_all: Vec<_> = borges_proto::decode_record_batches(&straddle_res.records)?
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
        let presp: ProduceResponse = round_trip(&mut s, ApiKey::Produce, 8, 10 + i, &preq).await?;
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

#[tokio::test]
async fn p0_1_acks_zero_no_wire_response_and_pipelined_fifo_order() -> Result<()> {
    let root = std::env::temp_dir().join(format!("borges-p0-1-acks0-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root)?;
    let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
    let broker = BorgesBroker::new(
        BrokerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_host: "127.0.0.1".into(),
            advertised_port: 0,
        },
        storage,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let srv = tokio::spawn(async move {
        let _ = broker.serve(listener).await;
    });

    let mut s = TcpStream::connect(addr).await?;

    // 1. Send `Produce(acks=0)` followed IMMEDIATELY by `ApiVersions` (correlation_id=999)
    //    without reading in between. If `acks=0` erroneously emitted a response, the first
    //    frame we read back would have correlation_id=1 instead of 999!
    let acks0_req = ProduceRequest::default()
        .with_acks(0)
        .with_timeout_ms(1000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("acks0-t")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(build_single_record_batch(0, b"k", b"fire-and-forget"))),
                ]),
        ]);
    let mut wire = BytesMut::new();
    let mut h1 = RequestHeader::default();
    h1.request_api_key = ApiKey::Produce as i16;
    h1.request_api_version = 8;
    h1.correlation_id = 1;
    let mut b1 = BytesMut::new();
    h1.encode(&mut b1, ProduceRequest::header_version(8))?;
    acks0_req.encode(&mut b1, 8)?;
    wire.put_i32(b1.len() as i32);
    wire.put_slice(&b1);

    let av_req = ApiVersionsRequest::default();
    let mut h2 = RequestHeader::default();
    h2.request_api_key = ApiKey::ApiVersions as i16;
    h2.request_api_version = 3;
    h2.correlation_id = 999;
    let mut b2 = BytesMut::new();
    h2.encode(&mut b2, ApiVersionsRequest::header_version(3))?;
    av_req.encode(&mut b2, 3)?;
    wire.put_i32(b2.len() as i32);
    wire.put_slice(&b2);

    s.write_all(&wire).await?;
    let mut len_buf = [0u8; 4];
    s.read_exact(&mut len_buf).await?;
    let frame_len = i32::from_be_bytes(len_buf) as usize;
    let mut resp_buf = vec![0u8; frame_len];
    s.read_exact(&mut resp_buf).await?;
    let got_corr_id = i32::from_be_bytes(resp_buf[0..4].try_into().unwrap());
    assert_eq!(
        got_corr_id, 999,
        "Produce(acks=0) MUST NOT emit a response frame; next response must be correlation_id=999"
    );

    // 2. Pipeline 5 sequential `Produce(acks=1)` requests in a single TCP burst and assert
    //    strictly increasing FIFO base_offsets 1, 2, 3, 4, 5.
    let mut burst = BytesMut::new();
    for seq in 0..5i32 {
        let preq = ProduceRequest::default()
            .with_acks(1)
            .with_timeout_ms(1000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("acks0-t")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(build_single_record_batch(
                                0,
                                b"k",
                                format!("msg-{seq}").as_bytes(),
                            ))),
                    ]),
            ]);
        let mut hdr = RequestHeader::default();
        hdr.request_api_key = ApiKey::Produce as i16;
        hdr.request_api_version = 8;
        hdr.correlation_id = 100 + seq;
        let mut frame = BytesMut::new();
        hdr.encode(&mut frame, ProduceRequest::header_version(8))?;
        preq.encode(&mut frame, 8)?;
        burst.put_i32(frame.len() as i32);
        burst.put_slice(&frame);
    }
    s.write_all(&burst).await?;

    for seq in 0..5i32 {
        let mut lb = [0u8; 4];
        s.read_exact(&mut lb).await?;
        let mut rb = vec![0u8; i32::from_be_bytes(lb) as usize];
        s.read_exact(&mut rb).await?;
        let mut b = Bytes::from(rb);
        let rhdr = ResponseHeader::decode(&mut b, ProduceResponse::header_version(8))?;
        assert_eq!(rhdr.correlation_id, 100 + seq);
        let presp = ProduceResponse::decode(&mut b, 8)?;
        let pr = &presp.responses[0].partition_responses[0];
        assert_eq!(pr.error_code, 0);
        assert_eq!(
            pr.base_offset,
            (seq + 1) as i64,
            "pipelined Produce requests MUST execute in strict FIFO order"
        );
    }

    srv.abort();
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::test]
async fn p0_2_cg_generation_fencing_and_offset_fetch_null_topics() -> Result<()> {
    let root = std::env::temp_dir().join(format!("borges-p0-2-cg-fence-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root)?;
    let storage = StorageManager::new(WalBackend::open(root.join("b.wal"), WalMode::Null)?);
    let broker = BorgesBroker::new(
        BrokerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_host: "127.0.0.1".into(),
            advertised_port: 0,
        },
        storage,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let srv = tokio::spawn(async move {
        let _ = broker.serve(listener).await;
    });

    let mut s = TcpStream::connect(addr).await?;

    // 1. Member 1 joins -> generation 1.
    let join1 = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str("grp-fence")))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range")),
        ]);
    let jr1: JoinGroupResponse = round_trip(&mut s, ApiKey::JoinGroup, 5, 1, &join1).await?;
    assert_eq!(jr1.error_code, 0);
    assert_eq!(jr1.generation_id, 1);
    let m1 = jr1.member_id.clone();

    // 2. Member 2 joins -> generation bumps to 2 (rebalance!).
    let jr2: JoinGroupResponse = round_trip(&mut s, ApiKey::JoinGroup, 5, 2, &join1).await?;
    assert_eq!(jr2.error_code, 0);
    assert_eq!(jr2.generation_id, 2);

    // 3. Stale SyncGroup from Member 1 with generation=1 MUST fail with 22 (ILLEGAL_GENERATION).
    let stale_sync = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str("grp-fence")))
        .with_generation_id(1)
        .with_member_id(m1.clone());
    let sr: SyncGroupResponse = round_trip(&mut s, ApiKey::SyncGroup, 4, 3, &stale_sync).await?;
    assert_eq!(
        sr.error_code, 22,
        "stale generation SyncGroup MUST return ILLEGAL_GENERATION (22)"
    );

    // 4. Stale OffsetCommit from Member 1 with generation=1 MUST fail with 22 (ILLEGAL_GENERATION);
    //    Unknown member MUST fail with 25 (UNKNOWN_MEMBER_ID).
    let make_commit = |gen_id: i32, mid: StrBytes, topic: &'static str, off: i64| {
        OffsetCommitRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("grp-fence")))
            .with_generation_id_or_member_epoch(gen_id)
            .with_member_id(mid)
            .with_topics(vec![
                kafka_protocol::messages::offset_commit_request::OffsetCommitRequestTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str(topic)))
                    .with_partitions(vec![
                        kafka_protocol::messages::offset_commit_request::OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(off),
                    ]),
            ])
    };
    let stale_oc: OffsetCommitResponse = round_trip(
        &mut s,
        ApiKey::OffsetCommit,
        8,
        4,
        &make_commit(1, m1.clone(), "t-a", 10),
    )
    .await?;
    assert_eq!(stale_oc.topics[0].partitions[0].error_code, 22);

    let unknown_oc: OffsetCommitResponse = round_trip(
        &mut s,
        ApiKey::OffsetCommit,
        8,
        5,
        &make_commit(2, StrBytes::from_static_str("ghost-member"), "t-a", 10),
    )
    .await?;
    assert_eq!(unknown_oc.topics[0].partitions[0].error_code, 25);

    // 5. Valid generation=2 OffsetCommits across 2 topics MUST succeed.
    let ok_a: OffsetCommitResponse = round_trip(
        &mut s,
        ApiKey::OffsetCommit,
        8,
        6,
        &make_commit(2, m1.clone(), "t-a", 42),
    )
    .await?;
    assert_eq!(ok_a.topics[0].partitions[0].error_code, 0);
    let ok_b: OffsetCommitResponse = round_trip(
        &mut s,
        ApiKey::OffsetCommit,
        8,
        7,
        &make_commit(2, m1.clone(), "t-b", 99),
    )
    .await?;
    assert_eq!(ok_b.topics[0].partitions[0].error_code, 0);

    // 6. OffsetFetch(v8, topics=None) MUST return ALL committed offsets for `grp-fence` (t-a=42, t-b=99),
    //    whereas topics=Some(vec![]) MUST return empty!
    let fetch_all = OffsetFetchRequest::default().with_groups(vec![
        kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup::default()
            .with_group_id(GroupId(StrBytes::from_static_str("grp-fence")))
            .with_topics(None),
    ]);
    let of_all: OffsetFetchResponse =
        round_trip(&mut s, ApiKey::OffsetFetch, 8, 8, &fetch_all).await?;
    assert_eq!(of_all.groups[0].error_code, 0);
    assert_eq!(of_all.groups[0].topics.len(), 2);
    assert_eq!(of_all.groups[0].topics[0].name.as_str(), "t-a");
    assert_eq!(
        of_all.groups[0].topics[0].partitions[0].committed_offset,
        42
    );
    assert_eq!(of_all.groups[0].topics[1].name.as_str(), "t-b");
    assert_eq!(
        of_all.groups[0].topics[1].partitions[0].committed_offset,
        99
    );

    let fetch_empty = OffsetFetchRequest::default().with_groups(vec![
        kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup::default()
            .with_group_id(GroupId(StrBytes::from_static_str("grp-fence")))
            .with_topics(Some(vec![])),
    ]);
    let of_empty: OffsetFetchResponse =
        round_trip(&mut s, ApiKey::OffsetFetch, 8, 9, &fetch_empty).await?;
    assert_eq!(of_empty.groups[0].error_code, 0);
    assert!(of_empty.groups[0].topics.is_empty());

    srv.abort();
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}
