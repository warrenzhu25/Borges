# 11. 幂等生产者去重、全套 Kafka 压缩编码、DST 加固与 `franz-go` 协议合规实测

> **背景**：在完成三方高强度中盘复盘后，本轮严格按三方 3/3 共识推进 Phase 1：① 补齐幂等生产者序列号去重、不可变 `topic_id` 与全套 5 种 Kafka 压缩编码；② 扩充 DST 确定性仿真至 8 个场景 + 同种子轨迹校验；③ 直接引入业界通用的 `twmb/franz-go` Kafka 客户端测试套件对 Borges 做黑盒协议合规验证，并当场修复扫出的 KIP-511 `ApiVersions v4+` 协商 bug。

---

## 1. Phase 1 P0 正确性修复

1. **幂等生产者序列号严格去重（[lib.rs](../crates/borges-storage/src/lib.rs)、[raft_meta.rs](../crates/borges-storage/src/raft_meta.rs)）**：
   - `PartitionActor` 按 `(producer_id, producer_epoch, partition)` 维护最新序列号状态 `ProducerSeqState`。
   - 重试重复批次（`base_sequence <= last_sequence`）零写入直接返回原 `base_offset`；乱序返回 `OUT_OF_ORDER_SEQUENCE_NUMBER (45)`；旧 epoch 返回 `INVALID_PRODUCER_EPOCH (47)`；状态随 `CommitStreamset` 原子写入 Raft，支持切主继承。
2. **全套 5 种标准 Kafka 压缩编码支持（[lib.rs](../crates/borges-proto/src/lib.rs)）**：
   - `Produce` 入口与 `LakehouseCompactor` 统一支持 `0=None`、`1=Gzip`（`flate2`）、`2=Snappy`（兼容 Kafka Java/`franz-go` xerial 分帧）、`3=LZ4`（`lz4_flex`）、`4=Zstd`（`zstd`），非法编解码返回 `UNSUPPORTED_COMPRESSION_TYPE (76)`。
3. **不可变 `topic_id` 隔离（[raft_meta.rs](../crates/borges-storage/src/raft_meta.rs)）**：
   - 每次 `CreateTopic` 分配严格递增的 `topic_id`，`DeleteTopic` 清理元数据并将无引用 `.bst` 写入两阶段 GC 墓碑队列，彻底消除删建同名 Topic 的旧段/旧位点污染。

---

## 2. DST 确定性仿真扩充（32/32 全仓测试通过）

在 [dst.rs](../crates/borges-storage/src/dst.rs) 中新增：
- `dst_scenario_6_delete_and_recreate_topic_isolates_topic_id_and_segments`
- `dst_scenario_7_two_phase_gc_vs_slow_cold_fetch_and_inflight_upload`（证明 GC 绝不误删在途 Mode A 上传且严守宽限期）
- `dst_scenario_8_idempotent_producer_dedup_survives_failover`（证明幂等状态跨 3 节点 Raft 切主完整保留）
- `dst_determinism_same_seed_produces_identical_trace`（同种子故障调度轨迹字节级确定性校验）

---

## 3. 引入 `twmb/franz-go` Kafka 协议合规套件实测

脚本：[run_franz_go_conformance.sh](../benchmarks/run_franz_go_conformance.sh)

- **首跑立刻扫出的真实协议 bug**：`franz-go` 连接后按 Kafka 4.x 探测 `ApiVersions v4`，原先仅解 `0..=3` 直接断连；按 **KIP-511** 修复为对 `v4+` 回复 `ApiVersionsResponse v0` + `UNSUPPORTED_VERSION (35)` + 支持的 `api_keys` 列表，客户端立即无感降级协商。
- **修复后 7/7 核心合规测试全部通过（耗时 3.04s）**：
  - `TestPing` — **PASS**
  - `TestUnknownGroupOffsetFetchPinned` — **PASS**
  - `TestConsumeTopicRetrieval` — **PASS**
  - `TestGroupSimple/classic`（完整 JoinGroup / SyncGroup / Produce / Consume / OffsetCommit / DeleteTopic）— **PASS**
  - `TestPooling`（含 Snappy 压缩批次生产与消费）— **PASS**
  - `TestAddRemovePartitions` — **PASS**
  - `TestDirectPartitionPurge` — **PASS**
