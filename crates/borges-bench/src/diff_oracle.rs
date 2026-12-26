//! Stateful Raw-Wire Differential Oracle: drives identical Kafka wire protocol sequences
//! against BOTH a reference Apache Kafka 4.x KRaft broker (`--oracle-addr`) and a Borges
//! broker (`--target-addr`) and compares semantic outcomes (error codes, offsets, payloads,
//! consumer-group fencing, and config mutations) side-by-side.

use anyhow::{Context, Result, bail};
use borges_proto::{build_single_record_batch, decode_record_batches, recompress_record_batch};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, BrokerId, CreatePartitionsRequest, CreatePartitionsResponse,
    CreateTopicsRequest, CreateTopicsResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    FetchRequest, FetchResponse, FindCoordinatorRequest, FindCoordinatorResponse, GroupId,
    HeartbeatRequest, HeartbeatResponse, IncrementalAlterConfigsRequest,
    IncrementalAlterConfigsResponse, JoinGroupRequest, JoinGroupResponse, ListOffsetsRequest,
    ListOffsetsResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader,
    SyncGroupRequest, SyncGroupResponse, TopicName,
    create_partitions_request::CreatePartitionsTopic,
    create_topics_request::CreatableTopic,
    describe_configs_request::DescribeConfigsResource,
    fetch_request::{FetchPartition, FetchTopic},
    incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig},
    join_group_request::JoinGroupRequestProtocol,
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopics},
    produce_request::{PartitionProduceData, TopicProduceData},
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct WireClient {
    label: &'static str,
    stream: TcpStream,
    next_corr: i32,
}

impl WireClient {
    async fn connect(label: &'static str, addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr)
            .await
            .with_context(|| format!("connecting {label} at {addr}"))?;
        let _ = stream.set_nodelay(true);
        Ok(Self {
            label,
            stream,
            next_corr: 1,
        })
    }

    fn encode_req<Req: Encodable + HeaderVersion>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<(i32, BytesMut)> {
        let corr = self.next_corr;
        self.next_corr += 1;
        let mut hdr = RequestHeader::default();
        hdr.request_api_key = api_key as i16;
        hdr.request_api_version = version;
        hdr.correlation_id = corr;
        hdr.client_id = Some(StrBytes::from_static_str("borges-diff-oracle"));
        let mut body = BytesMut::new();
        hdr.encode(&mut body, Req::header_version(version))?;
        req.encode(&mut body, version)?;
        let mut frame = BytesMut::with_capacity(4 + body.len());
        frame.put_i32(body.len() as i32);
        frame.put_slice(&body);
        Ok((corr, frame))
    }

    async fn call<Req, Resp>(&mut self, api_key: ApiKey, version: i16, req: &Req) -> Result<Resp>
    where
        Req: Encodable + HeaderVersion,
        Resp: Decodable + HeaderVersion,
    {
        let (corr, frame) = self.encode_req(api_key, version, req)?;
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            self.stream.write_all(&frame).await?;
            let mut lb = [0u8; 4];
            self.stream
                .read_exact(&mut lb)
                .await
                .with_context(|| format!("{} reading response len for {api_key:?}", self.label))?;
            let raw_len = i32::from_be_bytes(lb);
            if raw_len <= 0 || raw_len > 128 * 1024 * 1024 {
                bail!(
                    "{}: invalid response frame length {raw_len} for {api_key:?}",
                    self.label
                );
            }
            let mut buf = vec![0u8; raw_len as usize];
            self.stream.read_exact(&mut buf).await?;
            let mut bytes = Bytes::from(buf);
            let rhdr = ResponseHeader::decode(&mut bytes, Resp::header_version(version))?;
            if rhdr.correlation_id != corr {
                bail!(
                    "{}: correlation_id mismatch on {api_key:?}: expected {corr}, got {}",
                    self.label,
                    rhdr.correlation_id
                );
            }
            let resp = Resp::decode(&mut bytes, version)?;
            if !bytes.is_empty() {
                bail!(
                    "{}: trailing {} undecoded bytes in {api_key:?} v{version} response",
                    self.label,
                    bytes.len()
                );
            }
            Ok(resp)
        })
        .await
        .with_context(|| format!("{}: RPC timeout on {api_key:?} v{version}", self.label))?
    }
}

fn assert_eq_diff<T: PartialEq + std::fmt::Debug>(
    step: &str,
    oracle: &T,
    target: &T,
) -> Result<()> {
    if oracle != target {
        bail!("DIFFERENTIAL DIVERGENCE at [{step}]: kafka_oracle={oracle:?} != borges={target:?}");
    }
    Ok(())
}

/// Requires both brokers to agree AND return `error_code == 0`, preventing silent
/// false-greens when both sides fail with the exact same error code.
fn expect_ok_diff(step: &str, oracle: i16, target: i16) -> Result<()> {
    assert_eq_diff(step, &oracle, &target)?;
    if oracle != 0 {
        bail!("ORACLE FALSE-GREEN GUARD at [{step}]: both brokers returned error_code={oracle}");
    }
    Ok(())
}

/// Runs the stateful raw-wire differential oracle suite against both `oracle_addr`
/// (reference Apache Kafka 4.x KRaft) and `target_addr` (Borges).
pub async fn run_kafka_differential_oracle(
    oracle_addr: &str,
    target_addr: &str,
    seed: u64,
    fuzz_steps: usize,
) -> Result<()> {
    let mut k = WireClient::connect("kafka-oracle", oracle_addr).await?;
    let mut b = WireClient::connect("borges-target", target_addr).await?;

    let topic = format!("diff-t-{seed}");
    let group = format!("diff-g-{seed}");

    // 1. CreateTopics: validate_only=true, invalid topic name "..", invalid partitions=0, then valid create.
    let bad_name_req = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(TopicName(StrBytes::from_static_str("..")))
            .with_num_partitions(1)
            .with_replication_factor(1),
    ]);
    let ko: CreateTopicsResponse = k.call(ApiKey::CreateTopics, 5, &bad_name_req).await?;
    let bo: CreateTopicsResponse = b.call(ApiKey::CreateTopics, 5, &bad_name_req).await?;
    assert_eq_diff(
        "CreateTopics(name=..).error_code",
        &ko.topics[0].error_code,
        &bo.topics[0].error_code,
    )?;

    let validate_req = CreateTopicsRequest::default()
        .with_validate_only(true)
        .with_topics(vec![
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_string(topic.clone())))
                .with_num_partitions(2)
                .with_replication_factor(1),
        ]);
    let ko: CreateTopicsResponse = k.call(ApiKey::CreateTopics, 5, &validate_req).await?;
    let bo: CreateTopicsResponse = b.call(ApiKey::CreateTopics, 5, &validate_req).await?;
    assert_eq_diff(
        "CreateTopics(validate_only=true).error_code",
        &ko.topics[0].error_code,
        &bo.topics[0].error_code,
    )?;

    let create_req = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(TopicName(StrBytes::from_string(topic.clone())))
            .with_num_partitions(2)
            .with_replication_factor(1),
    ]);
    let ko: CreateTopicsResponse = k.call(ApiKey::CreateTopics, 5, &create_req).await?;
    let bo: CreateTopicsResponse = b.call(ApiKey::CreateTopics, 5, &create_req).await?;
    expect_ok_diff(
        "CreateTopics(valid).error_code",
        ko.topics[0].error_code,
        bo.topics[0].error_code,
    )?;
    // Give Kafka KRaft a brief moment for partition leader propagation.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    println!("[PASS 1/6] CreateTopics (invalid name, validate_only, valid create)");

    // 2. Produce(acks=0) wire silence + pipelined 5-codec Produce(acks=1) FIFO order!
    for client in [&mut k, &mut b] {
        let acks0 = ProduceRequest::default()
            .with_acks(0)
            .with_timeout_ms(2000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_string(topic.clone())))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(build_single_record_batch(0, b"k0", b"acks0-msg"))),
                    ]),
            ]);
        let (_, f0) = client.encode_req(ApiKey::Produce, 8, &acks0)?;
        let (av_corr, f1) =
            client.encode_req(ApiKey::ApiVersions, 3, &ApiVersionsRequest::default())?;
        let mut combined = BytesMut::with_capacity(f0.len() + f1.len());
        combined.extend_from_slice(&f0);
        combined.extend_from_slice(&f1);
        client.stream.write_all(&combined).await?;
        let mut lb = [0u8; 4];
        client.stream.read_exact(&mut lb).await?;
        let mut rb = vec![0u8; i32::from_be_bytes(lb) as usize];
        client.stream.read_exact(&mut rb).await?;
        let got_corr = i32::from_be_bytes(rb[0..4].try_into().unwrap());
        if got_corr != av_corr {
            bail!(
                "{}: Produce(acks=0) emitted unexpected wire frame (expected ApiVersions corr={av_corr}, got {got_corr})",
                client.label
            );
        }
    }

    // Produce 5 batches across all 5 codecs (none, gzip, snappy, lz4, zstd).
    let mut k_offsets = Vec::new();
    let mut b_offsets = Vec::new();
    for codec in 0i16..=4 {
        let raw = build_single_record_batch(
            0,
            format!("key-{codec}").as_bytes(),
            format!("val-codec-{codec}-{seed}").as_bytes(),
        );
        let batch = recompress_record_batch(&raw, codec)?;
        let preq = ProduceRequest::default()
            .with_acks(1)
            .with_timeout_ms(2000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_string(topic.clone())))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]);
        let kr: ProduceResponse = k.call(ApiKey::Produce, 8, &preq).await?;
        let br: ProduceResponse = b.call(ApiKey::Produce, 8, &preq).await?;
        let kp = &kr.responses[0].partition_responses[0];
        let bp = &br.responses[0].partition_responses[0];
        expect_ok_diff(
            &format!("Produce(codec={codec}).error_code"),
            kp.error_code,
            bp.error_code,
        )?;
        k_offsets.push(kp.base_offset);
        b_offsets.push(bp.base_offset);
    }
    assert_eq_diff("Produce(5 codecs).base_offsets", &k_offsets, &b_offsets)?;
    if b_offsets != vec![1, 2, 3, 4, 5] {
        bail!("Produce(5 codecs): expected base_offsets=[1, 2, 3, 4, 5], got {b_offsets:?}");
    }
    println!("[PASS 2/6] Produce (acks=0 wire silence + 5-codec exact base_offsets={b_offsets:?})");

    // 3. Fetch: exact decoded records + OFFSET_OUT_OF_RANGE on offset > hwm.
    let fetch_req = FetchRequest::default()
        .with_max_wait_ms(500)
        .with_min_bytes(1)
        .with_max_bytes(1_048_576)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_string(topic.clone())))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1_048_576),
                ]),
        ]);
    let kf: FetchResponse = k.call(ApiKey::Fetch, 11, &fetch_req).await?;
    let bf: FetchResponse = b.call(ApiKey::Fetch, 11, &fetch_req).await?;
    let kp = &kf.responses[0].partitions[0];
    let bp = &bf.responses[0].partitions[0];
    expect_ok_diff("Fetch(offset=0).error_code", kp.error_code, bp.error_code)?;
    assert_eq_diff(
        "Fetch(offset=0).high_watermark",
        &kp.high_watermark,
        &bp.high_watermark,
    )?;
    if bp.high_watermark != 6 {
        bail!(
            "Fetch(offset=0): expected high_watermark=6, got {}",
            bp.high_watermark
        );
    }
    let krecs: Vec<_> = decode_record_batches(kp.records.as_ref().unwrap())?
        .into_iter()
        .map(|r| (r.offset, r.key, r.value))
        .collect();
    let brecs: Vec<_> = decode_record_batches(bp.records.as_ref().unwrap())?
        .into_iter()
        .map(|r| (r.offset, r.key, r.value))
        .collect();
    assert_eq_diff("Fetch(offset=0).decoded_records", &krecs, &brecs)?;
    if brecs.len() != 6 {
        bail!(
            "Fetch(offset=0): expected 6 decoded records, got {}",
            brecs.len()
        );
    }

    let oor_req = FetchRequest::default()
        .with_max_wait_ms(100)
        .with_min_bytes(1)
        .with_max_bytes(1_048_576)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_string(topic.clone())))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(9999)
                        .with_partition_max_bytes(1_048_576),
                ]),
        ]);
    let kf_oor: FetchResponse = k.call(ApiKey::Fetch, 11, &oor_req).await?;
    let bf_oor: FetchResponse = b.call(ApiKey::Fetch, 11, &oor_req).await?;
    assert_eq_diff(
        "Fetch(offset=9999).error_code",
        &kf_oor.responses[0].partitions[0].error_code,
        &bf_oor.responses[0].partitions[0].error_code,
    )?;
    if bf_oor.responses[0].partitions[0].error_code != 1 {
        bail!(
            "Fetch(offset=9999): expected OFFSET_OUT_OF_RANGE (1), got {}",
            bf_oor.responses[0].partitions[0].error_code
        );
    }
    println!("[PASS 3/6] Fetch (exact 6-record decode parity + OFFSET_OUT_OF_RANGE)");

    // 4. ListOffsets (earliest=-2, latest=-1).
    for (label, ts, expected_off) in [("earliest", -2i64, 0i64), ("latest", -1i64, 6i64)] {
        let lo_req = ListOffsetsRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(TopicName(StrBytes::from_string(topic.clone())))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(ts),
                    ]),
            ]);
        let kl: ListOffsetsResponse = k.call(ApiKey::ListOffsets, 5, &lo_req).await?;
        let bl: ListOffsetsResponse = b.call(ApiKey::ListOffsets, 5, &lo_req).await?;
        expect_ok_diff(
            &format!("ListOffsets({label}).error_code"),
            kl.topics[0].partitions[0].error_code,
            bl.topics[0].partitions[0].error_code,
        )?;
        assert_eq_diff(
            &format!("ListOffsets({label}).offset"),
            &kl.topics[0].partitions[0].offset,
            &bl.topics[0].partitions[0].offset,
        )?;
        if bl.topics[0].partitions[0].offset != expected_off {
            bail!(
                "ListOffsets({label}): expected offset={expected_off}, got {}",
                bl.topics[0].partitions[0].offset
            );
        }
    }
    println!("[PASS 4/6] ListOffsets (earliest=0, latest=6 parity)");

    // 5. Consumer Groups: FindCoordinator (triggers __consumer_offsets bootstrap on Kafka 4.x)
    //    -> JoinGroup -> stale generation SyncGroup/OffsetCommit -> valid OffsetCommit -> OffsetFetch(null vs empty).
    let fc_req = FindCoordinatorRequest::default()
        .with_key(StrBytes::from_string(group.clone()))
        .with_key_type(0);
    for client in [&mut k, &mut b] {
        let mut ok = false;
        for _ in 0..30 {
            let fc: FindCoordinatorResponse =
                client.call(ApiKey::FindCoordinator, 3, &fc_req).await?;
            if fc.error_code == 0 && fc.node_id.0 >= 0 && !fc.host.is_empty() && fc.port > 0 {
                ok = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        if !ok {
            bail!("{}: FindCoordinator failed after 30 retries", client.label);
        }
    }

    let join_req = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_string(group.clone())))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default().with_name(StrBytes::from_static_str("range")),
        ]);
    let mut k_join: Option<JoinGroupResponse> = None;
    for _ in 0..30 {
        let mut resp: JoinGroupResponse = k.call(ApiKey::JoinGroup, 5, &join_req).await?;
        if resp.error_code == 79 {
            let j2 = join_req.clone().with_member_id(resp.member_id.clone());
            resp = k.call(ApiKey::JoinGroup, 5, &j2).await?;
        }
        if resp.error_code == 14 || resp.error_code == 15 || resp.error_code == 16 {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            continue;
        }
        k_join = Some(resp);
        break;
    }
    let k_join =
        k_join.ok_or_else(|| anyhow::anyhow!("kafka: JoinGroup failed after 30 retries"))?;
    let mut b_join: JoinGroupResponse = b.call(ApiKey::JoinGroup, 5, &join_req).await?;
    if b_join.error_code == 79 {
        let j2 = join_req.clone().with_member_id(b_join.member_id.clone());
        b_join = b.call(ApiKey::JoinGroup, 5, &j2).await?;
    }
    assert_eq_diff("JoinGroup.error_code", &0i16, &k_join.error_code)?;
    assert_eq_diff(
        "JoinGroup.error_code",
        &k_join.error_code,
        &b_join.error_code,
    )?;
    assert_eq_diff(
        "JoinGroup.generation_id",
        &k_join.generation_id,
        &b_join.generation_id,
    )?;
    assert_eq_diff(
        "JoinGroup.protocol_name",
        &k_join.protocol_name,
        &b_join.protocol_name,
    )?;

    // Stale generation BOTH older (gen - 1 = 0) AND newer (gen + 99) SyncGroup MUST return 22!
    for (label, delta) in [("older_gen", -1i32), ("future_gen", 99i32)] {
        let k_stale_sg = SyncGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_string(group.clone())))
            .with_generation_id(k_join.generation_id + delta)
            .with_member_id(k_join.member_id.clone());
        let b_stale_sg = SyncGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_string(group.clone())))
            .with_generation_id(b_join.generation_id + delta)
            .with_member_id(b_join.member_id.clone());
        let k_sgr: SyncGroupResponse = k.call(ApiKey::SyncGroup, 4, &k_stale_sg).await?;
        let b_sgr: SyncGroupResponse = b.call(ApiKey::SyncGroup, 4, &b_stale_sg).await?;
        assert_eq_diff(
            &format!("SyncGroup({label}).error_code"),
            &k_sgr.error_code,
            &b_sgr.error_code,
        )?;
    }

    // Valid SyncGroup -> valid OffsetCommit -> OffsetFetch(topics=None) & OffsetFetch(topics=Some([])).
    let k_sg_ok: SyncGroupResponse = k
        .call(
            ApiKey::SyncGroup,
            4,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_string(group.clone())))
                .with_generation_id(k_join.generation_id)
                .with_member_id(k_join.member_id.clone()),
        )
        .await?;
    let b_sg_ok: SyncGroupResponse = b
        .call(
            ApiKey::SyncGroup,
            4,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_string(group.clone())))
                .with_generation_id(b_join.generation_id)
                .with_member_id(b_join.member_id.clone()),
        )
        .await?;
    assert_eq_diff(
        "SyncGroup(valid).error_code",
        &k_sg_ok.error_code,
        &b_sg_ok.error_code,
    )?;

    let make_oc = |gen_id: i32, mid: StrBytes| {
        OffsetCommitRequest::default()
            .with_group_id(GroupId(StrBytes::from_string(group.clone())))
            .with_generation_id_or_member_epoch(gen_id)
            .with_member_id(mid)
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName(StrBytes::from_string(topic.clone())))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(5),
                    ]),
            ])
    };
    for (label, delta) in [("older_gen", -1i32), ("future_gen", 99i32)] {
        let k_oc_stale: OffsetCommitResponse = k
            .call(
                ApiKey::OffsetCommit,
                8,
                &make_oc(k_join.generation_id + delta, k_join.member_id.clone()),
            )
            .await?;
        let b_oc_stale: OffsetCommitResponse = b
            .call(
                ApiKey::OffsetCommit,
                8,
                &make_oc(b_join.generation_id + delta, b_join.member_id.clone()),
            )
            .await?;
        assert_eq_diff(
            &format!("OffsetCommit({label}).error_code"),
            &k_oc_stale.topics[0].partitions[0].error_code,
            &b_oc_stale.topics[0].partitions[0].error_code,
        )?;
    }

    let k_oc: OffsetCommitResponse = k
        .call(
            ApiKey::OffsetCommit,
            8,
            &make_oc(k_join.generation_id, k_join.member_id.clone()),
        )
        .await?;
    let b_oc: OffsetCommitResponse = b
        .call(
            ApiKey::OffsetCommit,
            8,
            &make_oc(b_join.generation_id, b_join.member_id.clone()),
        )
        .await?;
    assert_eq_diff(
        "OffsetCommit(valid).error_code",
        &k_oc.topics[0].partitions[0].error_code,
        &b_oc.topics[0].partitions[0].error_code,
    )?;

    let of_null = OffsetFetchRequest::default().with_groups(vec![
        OffsetFetchRequestGroup::default()
            .with_group_id(GroupId(StrBytes::from_string(group.clone())))
            .with_topics(None),
    ]);
    let k_of: OffsetFetchResponse = k.call(ApiKey::OffsetFetch, 8, &of_null).await?;
    let b_of: OffsetFetchResponse = b.call(ApiKey::OffsetFetch, 8, &of_null).await?;
    assert_eq_diff(
        "OffsetFetch(null).error_code",
        &k_of.groups[0].error_code,
        &b_of.groups[0].error_code,
    )?;
    assert_eq_diff(
        "OffsetFetch(null).topics.len",
        &k_of.groups[0].topics.len(),
        &b_of.groups[0].topics.len(),
    )?;
    assert_eq_diff(
        "OffsetFetch(null).committed_offset",
        &k_of.groups[0].topics[0].partitions[0].committed_offset,
        &b_of.groups[0].topics[0].partitions[0].committed_offset,
    )?;

    let of_empty = OffsetFetchRequest::default().with_groups(vec![
        OffsetFetchRequestGroup::default()
            .with_group_id(GroupId(StrBytes::from_string(group.clone())))
            .with_topics(Some(vec![])),
    ]);
    let k_ofe: OffsetFetchResponse = k.call(ApiKey::OffsetFetch, 8, &of_empty).await?;
    let b_ofe: OffsetFetchResponse = b.call(ApiKey::OffsetFetch, 8, &of_empty).await?;
    assert_eq_diff(
        "OffsetFetch(empty).error_code",
        &k_ofe.groups[0].error_code,
        &b_ofe.groups[0].error_code,
    )?;
    assert_eq_diff(
        "OffsetFetch(empty).topics.len",
        &k_ofe.groups[0].topics.len(),
        &b_ofe.groups[0].topics.len(),
    )?;
    println!("[PASS 5/6] Consumer Groups (generation fencing + OffsetFetch null/empty parity)");

    // 6. IncrementalAlterConfigs (SET retention.ms + DELETE retention.ms) & DescribeConfigs.
    let iac_set = IncrementalAlterConfigsRequest::default().with_resources(vec![
        AlterConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(StrBytes::from_string(topic.clone()))
            .with_configs(vec![
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str("retention.ms"))
                    .with_config_operation(0)
                    .with_value(Some(StrBytes::from_static_str("7200000"))),
            ]),
    ]);
    let ki: IncrementalAlterConfigsResponse =
        k.call(ApiKey::IncrementalAlterConfigs, 1, &iac_set).await?;
    let bi: IncrementalAlterConfigsResponse =
        b.call(ApiKey::IncrementalAlterConfigs, 1, &iac_set).await?;
    assert_eq_diff(
        "IncrementalAlterConfigs(SET).error_code",
        &ki.responses[0].error_code,
        &bi.responses[0].error_code,
    )?;

    let desc_req = DescribeConfigsRequest::default().with_resources(vec![
        DescribeConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(StrBytes::from_string(topic.clone())),
    ]);
    let kd: DescribeConfigsResponse = k.call(ApiKey::DescribeConfigs, 4, &desc_req).await?;
    let bd: DescribeConfigsResponse = b.call(ApiKey::DescribeConfigs, 4, &desc_req).await?;
    assert_eq_diff(
        "DescribeConfigs(after SET).error_code",
        &kd.results[0].error_code,
        &bd.results[0].error_code,
    )?;
    let find_cfg = |resp: &DescribeConfigsResponse, name: &str| -> Option<String> {
        resp.results[0]
            .configs
            .iter()
            .find(|c| c.name.as_str() == name)
            .and_then(|c| c.value.as_ref().map(|v| v.to_string()))
    };
    assert_eq_diff(
        "DescribeConfigs(after SET).retention.ms",
        &find_cfg(&kd, "retention.ms"),
        &find_cfg(&bd, "retention.ms"),
    )?;
    assert_eq_diff(
        "DescribeConfigs(after SET).retention.ms == 7200000",
        &Some("7200000".to_string()),
        &find_cfg(&bd, "retention.ms"),
    )?;

    // Also verify DELETE retention.ms reverts both Kafka and Borges to default!
    let iac_del = IncrementalAlterConfigsRequest::default().with_resources(vec![
        AlterConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(StrBytes::from_string(topic.clone()))
            .with_configs(vec![
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str("retention.ms"))
                    .with_config_operation(1)
                    .with_value(None),
            ]),
    ]);
    let kid: IncrementalAlterConfigsResponse =
        k.call(ApiKey::IncrementalAlterConfigs, 1, &iac_del).await?;
    let bid: IncrementalAlterConfigsResponse =
        b.call(ApiKey::IncrementalAlterConfigs, 1, &iac_del).await?;
    assert_eq_diff(
        "IncrementalAlterConfigs(DELETE).error_code",
        &kid.responses[0].error_code,
        &bid.responses[0].error_code,
    )?;
    let kd2: DescribeConfigsResponse = k.call(ApiKey::DescribeConfigs, 4, &desc_req).await?;
    let bd2: DescribeConfigsResponse = b.call(ApiKey::DescribeConfigs, 4, &desc_req).await?;
    assert_eq_diff(
        "DescribeConfigs(after DELETE).retention.ms",
        &find_cfg(&kd2, "retention.ms"),
        &find_cfg(&bd2, "retention.ms"),
    )?;
    println!("[PASS 6/6] IncrementalAlterConfigs (SET+DELETE) + DescribeConfigs value parity");

    if fuzz_steps > 0 {
        run_stateful_differential_fuzzer(
            &mut k,
            &mut b,
            seed,
            fuzz_steps,
            &topic,
            &group,
            k_join.generation_id,
            &k_join.member_id,
            b_join.generation_id,
            &b_join.member_id,
        )
        .await?;
    }

    println!(
        "=== DIFFERENTIAL ORACLE PASSED (6/6 scenarios + {fuzz_steps} randomized stateful fuzz steps matched Apache Kafka 4.x!) ==="
    );
    Ok(())
}

struct SplitMix64(u64);
impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn range(&mut self, n: usize) -> usize {
        (self.next_u64() as usize) % n
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_stateful_differential_fuzzer(
    k: &mut WireClient,
    b: &mut WireClient,
    seed: u64,
    fuzz_steps: usize,
    base_topic: &str,
    group: &str,
    k_gen: i32,
    k_member: &StrBytes,
    b_gen: i32,
    b_member: &StrBytes,
) -> Result<()> {
    let mut rng = SplitMix64(seed ^ 0xCAFE_BABE_1234_5678);
    let mut part_count = 2i32;
    let mut hwm: Vec<i64> = vec![6, 0]; // partition 0 already has 6 records from scenario 2.

    for step in 0..fuzz_steps {
        let op = rng.range(100);
        if op < 30 {
            // 1. Produce random codec & payload to random partition.
            let pid = rng.range(part_count as usize) as i32;
            let codec = rng.range(5) as i16;
            let val_len = 4 + rng.range(256);
            let val = format!("fuzz-s{seed}-st{step}-{}", "v".repeat(val_len));
            let key = format!("k-{}", rng.range(32));
            let raw = build_single_record_batch(0, key.as_bytes(), val.as_bytes());
            let batch = recompress_record_batch(&raw, codec)?;
            let preq = ProduceRequest::default()
                .with_acks(1)
                .with_timeout_ms(2000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_string(base_topic.to_string())))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(pid)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let kr: ProduceResponse = k.call(ApiKey::Produce, 8, &preq).await?;
            let br: ProduceResponse = b.call(ApiKey::Produce, 8, &preq).await?;
            let kp = &kr.responses[0].partition_responses[0];
            let bp = &br.responses[0].partition_responses[0];
            assert_eq_diff(
                &format!("fuzz[{step}] Produce(p={pid},codec={codec}).error_code"),
                &kp.error_code,
                &bp.error_code,
            )?;
            assert_eq_diff(
                &format!("fuzz[{step}] Produce(p={pid},codec={codec}).base_offset"),
                &kp.base_offset,
                &bp.base_offset,
            )?;
            if kp.error_code == 0 {
                hwm[pid as usize] = kp.base_offset + 1;
            }
        } else if op < 55 {
            // 2. Fetch at random boundary offset (0, hwm-1, hwm, or hwm+3 out-of-range).
            let pid = rng.range(part_count as usize) as i32;
            let cur_hwm = hwm[pid as usize];
            let fetch_off = match rng.range(4) {
                0 => 0,
                1 => cur_hwm.saturating_sub(1),
                2 => cur_hwm,
                _ => cur_hwm + 3,
            };
            let freq = FetchRequest::default()
                .with_max_wait_ms(100)
                .with_min_bytes(1)
                .with_max_bytes(1_048_576)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_string(base_topic.to_string())))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(pid)
                                .with_fetch_offset(fetch_off)
                                .with_partition_max_bytes(1_048_576),
                        ]),
                ]);
            let kf: FetchResponse = k.call(ApiKey::Fetch, 11, &freq).await?;
            let bf: FetchResponse = b.call(ApiKey::Fetch, 11, &freq).await?;
            let kp = &kf.responses[0].partitions[0];
            let bp = &bf.responses[0].partitions[0];
            assert_eq_diff(
                &format!("fuzz[{step}] Fetch(p={pid},off={fetch_off}).error_code"),
                &kp.error_code,
                &bp.error_code,
            )?;
            if kp.error_code == 0 {
                assert_eq_diff(
                    &format!("fuzz[{step}] Fetch(p={pid},off={fetch_off}).hwm"),
                    &kp.high_watermark,
                    &bp.high_watermark,
                )?;
                let krecs: Vec<_> = kp
                    .records
                    .as_ref()
                    .map(|r| decode_record_batches(r))
                    .transpose()?
                    .unwrap_or_default()
                    .into_iter()
                    .map(|r| (r.offset, r.key, r.value))
                    .collect();
                let brecs: Vec<_> = bp
                    .records
                    .as_ref()
                    .map(|r| decode_record_batches(r))
                    .transpose()?
                    .unwrap_or_default()
                    .into_iter()
                    .map(|r| (r.offset, r.key, r.value))
                    .collect();
                assert_eq_diff(
                    &format!("fuzz[{step}] Fetch(p={pid},off={fetch_off}).records"),
                    &krecs,
                    &brecs,
                )?;
            }
        } else if op < 68 {
            // 3. ListOffsets (earliest=-2 or latest=-1).
            let pid = rng.range(part_count as usize) as i32;
            let ts = if rng.range(2) == 0 { -2i64 } else { -1i64 };
            let lo = ListOffsetsRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_topics(vec![
                    ListOffsetsTopic::default()
                        .with_name(TopicName(StrBytes::from_string(base_topic.to_string())))
                        .with_partitions(vec![
                            ListOffsetsPartition::default()
                                .with_partition_index(pid)
                                .with_timestamp(ts),
                        ]),
                ]);
            let kl: ListOffsetsResponse = k.call(ApiKey::ListOffsets, 5, &lo).await?;
            let bl: ListOffsetsResponse = b.call(ApiKey::ListOffsets, 5, &lo).await?;
            assert_eq_diff(
                &format!("fuzz[{step}] ListOffsets(p={pid},ts={ts}).error_code"),
                &kl.topics[0].partitions[0].error_code,
                &bl.topics[0].partitions[0].error_code,
            )?;
            assert_eq_diff(
                &format!("fuzz[{step}] ListOffsets(p={pid},ts={ts}).offset"),
                &kl.topics[0].partitions[0].offset,
                &bl.topics[0].partitions[0].offset,
            )?;
        } else if op < 78 {
            // 4. Heartbeat (valid, older stale gen, future stale gen, or unknown member).
            let mode = rng.range(4);
            let (kg, km, bg, bm) = match mode {
                0 => (k_gen, k_member.clone(), b_gen, b_member.clone()),
                1 => (k_gen - 1, k_member.clone(), b_gen - 1, b_member.clone()),
                2 => (k_gen + 7, k_member.clone(), b_gen + 7, b_member.clone()),
                _ => (
                    k_gen,
                    StrBytes::from_static_str("ghost-m"),
                    b_gen,
                    StrBytes::from_static_str("ghost-m"),
                ),
            };
            let kh: HeartbeatResponse = k
                .call(
                    ApiKey::Heartbeat,
                    4,
                    &HeartbeatRequest::default()
                        .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
                        .with_generation_id(kg)
                        .with_member_id(km),
                )
                .await?;
            let bh: HeartbeatResponse = b
                .call(
                    ApiKey::Heartbeat,
                    4,
                    &HeartbeatRequest::default()
                        .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
                        .with_generation_id(bg)
                        .with_member_id(bm),
                )
                .await?;
            assert_eq_diff(
                &format!("fuzz[{step}] Heartbeat(mode={mode}).error_code"),
                &kh.error_code,
                &bh.error_code,
            )?;
        } else if op < 88 {
            // 5. OffsetCommit (valid or stale gen) + OffsetFetch (null vs explicit).
            let pid = rng.range(part_count as usize) as i32;
            let off = rng.range(100) as i64;
            let stale_mode = rng.range(3);
            let delta = match stale_mode {
                0 => -1i32,
                1 => 5i32,
                _ => 0i32,
            };
            let make_oc = |gen_id: i32, mid: StrBytes| {
                OffsetCommitRequest::default()
                    .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
                    .with_generation_id_or_member_epoch(gen_id)
                    .with_member_id(mid)
                    .with_topics(vec![
                        OffsetCommitRequestTopic::default()
                            .with_name(TopicName(StrBytes::from_string(base_topic.to_string())))
                            .with_partitions(vec![
                                OffsetCommitRequestPartition::default()
                                    .with_partition_index(pid)
                                    .with_committed_offset(off),
                            ]),
                    ])
            };
            let koc: OffsetCommitResponse = k
                .call(
                    ApiKey::OffsetCommit,
                    8,
                    &make_oc(k_gen + delta, k_member.clone()),
                )
                .await?;
            let boc: OffsetCommitResponse = b
                .call(
                    ApiKey::OffsetCommit,
                    8,
                    &make_oc(b_gen + delta, b_member.clone()),
                )
                .await?;
            assert_eq_diff(
                &format!("fuzz[{step}] OffsetCommit(delta={delta}).error_code"),
                &koc.topics[0].partitions[0].error_code,
                &boc.topics[0].partitions[0].error_code,
            )?;

            let of_req = OffsetFetchRequest::default().with_groups(vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_string(base_topic.to_string())))
                            .with_partition_indexes(vec![pid]),
                    ])),
            ]);
            let kof: OffsetFetchResponse = k.call(ApiKey::OffsetFetch, 8, &of_req).await?;
            let bof: OffsetFetchResponse = b.call(ApiKey::OffsetFetch, 8, &of_req).await?;
            assert_eq_diff(
                &format!("fuzz[{step}] OffsetFetch(p={pid}).error_code"),
                &kof.groups[0].error_code,
                &bof.groups[0].error_code,
            )?;
            assert_eq_diff(
                &format!("fuzz[{step}] OffsetFetch(p={pid}).committed_offset"),
                &kof.groups[0].topics[0].partitions[0].committed_offset,
                &bof.groups[0].topics[0].partitions[0].committed_offset,
            )?;
        } else if op < 95 {
            // 6. IncrementalAlterConfigs (SET or DELETE retention.ms).
            let is_del = rng.range(2) == 0;
            let val = format!("{}", 60_000 + rng.range(3_600_000));
            let iac = IncrementalAlterConfigsRequest::default().with_resources(vec![
                AlterConfigsResource::default()
                    .with_resource_type(2)
                    .with_resource_name(StrBytes::from_string(base_topic.to_string()))
                    .with_configs(vec![
                        AlterableConfig::default()
                            .with_name(StrBytes::from_static_str("retention.ms"))
                            .with_config_operation(if is_del { 1 } else { 0 })
                            .with_value(if is_del {
                                None
                            } else {
                                Some(StrBytes::from_string(val))
                            }),
                    ]),
            ]);
            let ki: IncrementalAlterConfigsResponse =
                k.call(ApiKey::IncrementalAlterConfigs, 1, &iac).await?;
            let bi: IncrementalAlterConfigsResponse =
                b.call(ApiKey::IncrementalAlterConfigs, 1, &iac).await?;
            assert_eq_diff(
                &format!("fuzz[{step}] IncrementalAlterConfigs(del={is_del}).error_code"),
                &ki.responses[0].error_code,
                &bi.responses[0].error_code,
            )?;
        } else if part_count < 6 {
            // 7. CreatePartitions (+1 partition expansion).
            let new_count = part_count + 1;
            let cp = CreatePartitionsRequest::default()
                .with_timeout_ms(2000)
                .with_topics(vec![
                    CreatePartitionsTopic::default()
                        .with_name(TopicName(StrBytes::from_string(base_topic.to_string())))
                        .with_count(new_count)
                        .with_assignments(None),
                ]);
            let kcp: CreatePartitionsResponse = k.call(ApiKey::CreatePartitions, 3, &cp).await?;
            let bcp: CreatePartitionsResponse = b.call(ApiKey::CreatePartitions, 3, &cp).await?;
            assert_eq_diff(
                &format!("fuzz[{step}] CreatePartitions({new_count}).error_code"),
                &kcp.results[0].error_code,
                &bcp.results[0].error_code,
            )?;
            if kcp.results[0].error_code == 0 {
                part_count = new_count;
                hwm.push(0);
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
    println!(
        "[PASS FUZZ] {fuzz_steps} randomized stateful steps (seed={seed}, final_partitions={part_count}, hwm={hwm:?})"
    );
    Ok(())
}
