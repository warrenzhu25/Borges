# 07. 多 Broker 真实网络集群、持久化 Raft 与 `acks=all` 耐久契约设计（P1）

> **目标读者**：Borges 核心开发者与架构评审者。
> **文档状态**：v1（提交三方模型 High 强度交叉评审前初稿）。
> **核心目标**：将 Borges 从单机高吞吐 Broker 演进为真实的 **3 节点共享对象存储集群**——实现基于持久化 `openraft v0.9` 的控制面共识、真实 Kafka `Metadata` 分区 Leader 路由与 `NOT_LEADER_OR_FOLLOWER (6)` 重定向、严格的 `leader_epoch` 僵尸防脑裂，以及清晰诚实的 **`acks=all` 数据面耐久语义**。

---

## 1. 核心架构前置问题：控制面 Raft ≠ 数据面复制！

在多模型前置评审中，三方一致指出一个绝对不能含糊的分布式系统底线：
> **仅仅把 `openraft` 通过 TCP 连起来，复制的只是 `RaftMetaStore`（元数据），而不是 Broker 本地 NVMe 上的 WAL 数据！**

如果 Broker #1 收到 `Produce(acks=all)` 后只写了本地单盘 WAL 就回 ACK，接着 Broker #1 整机物理损毁（本地盘永久丢失），那么就算 `RaftMetaStore` 完成了切主、Broker #2 接管了分区，**Broker #1 尚未刷上 S3 的那最后 200 ms 数据依然永久丢失**！

### 决策：两条清晰的耐久模式（诚实语义，绝不虚假宣传）

Borges 在多 Broker 集群中明确提供两种配置模式，并在协议层严格兑现承诺：

| 模式 | 写入 ACK 路径 | 延迟特征 | 单机物理损毁数据丢失（RPO） | 适用场景 |
|---|---|---|---|---|
| **Mode A：Shared-S3 Sync (`acks=all` 强一致)** | `Produce` 仅在数据写入共享对象存储（S3/R2/MinIO 多副本）**并**提交 `RaftMetaStore` 后回 ACK | ~50–150 ms（受 S3 PUT RTT 制约，依赖批量合并） | **RPO = 0（零丢失）** | 金融/审计/绝对零丢失要求，且无跨 AZ 复制块存储 |
| **Mode B：Local-WAL Fast (`acks=1` 或跨 AZ 复制卷如 EBS/PD-Regional)** | `Produce` 落盘本地 `DirectSync WAL` 后立刻回 ACK，后台异步 `StreamsetFlusher` 刷 S3 | **2–4 ms P50**（`110+ MiB/s`） | 本地盘损毁：丢失未刷 S3 窗口（< 250 ms）；**挂载跨 AZ 复制块盘（如 GCP Regional PD / Multi-Attach NVMe）：RPO = 0** | 低延迟高吞吐主路径（与 WarpStream/AutoMQ 的云盘 WAL 路线一致） |

> **决策理由（为什么不自己从零写一套 Kafka ISR 数据面多副本复制？）**
> - **放弃方案（自研 Kafka ISR / Raft 数据面 3 副本）**：会把 Borges 退化成传统存算一体架构——跨 AZ 带宽费翻 3 倍、Broker 变重型有状态节点、扩缩容必须全量数据搬迁，直接丧失云原生无状态接管的核心优势。
> - **最终选择**：控制面由 `openraft` 做 3 节点强一致元数据共识；数据面依托 **共享 S3（Mode A，RPO=0）** 或 **本地/云盘 WAL + 异步 S3（Mode B，低延迟）**，在 `Produce(acks=-1)` 时若配置为普通单机本地盘模式，明确记录/按配置决定是同步等 S3 还是按云盘 WAL 语义放行，绝不隐瞒。

---

## 2. 控制面：持久化 `openraft v0.9` + 真实 TCP/HTTP 网络传输

当前 `crates/borges-storage/src/raft_meta.rs` 已经跑通了 3 节点内存 `openraft v0.9` 选主、日志复制与 `lease_epoch` Fencing，但存在两个生产硬缺口：

1. **持久化 Vote / Log / Snapshot 存储（严禁内存 Raft）**：
   - **问题**：内存 Raft 节点重启后丢失 `vote` 和已提交日志，可能在同一 term 投出两票，直接破坏 Raft 安全性。
   - **设计**：将 `RaftLogStorage` 与 `RaftStateMachine` 持久化到底层 **`redb`（ACID B-Tree）**（文件 `raft.redb`），包含 `vote`、`log_entries`、`last_purged_log_id` 与定期快照（`install_snapshot`），确保任意节点 `kill -9` 重启后严格遵守 Raft 持久性不变量。
2. **轻量级内部 RPC 网络层（`--raft-listen` + `--peers`）**：
   - 使用 `tokio` + 简洁 length-prefixed JSON/bincode over TCP（或复用 `axum`/HTTP）实现 `openraft::RaftNetwork` 的三个 RPC：`append_entries`、`vote`、`install_snapshot`，无需引入重型 `tonic`/protobuf 编译税；
   - 新增内部元数据转发：当 Follower Broker 收到 `CreateTopics`、`acquire_partition_lease`、`commit_streamset` 等写请求时，透明转发给当前 Raft Leader（或返回 Leader 地址供客户端直连）。

---

## 3. 分区 Leader 路由、心跳租约与 `leader_epoch` 防脑裂

### 3.1 分区所有权与心跳租约（Lease）
- `RaftMetaStore` 状态机维护两张核心表：
  1. `brokers: BTreeMap<BrokerId, BrokerInfo { advertised_host, advertised_port, raft_addr, last_heartbeat_ms }>`；
  2. `partitions: BTreeMap<(Topic, Partition), PartitionAssignment { leader_id, leader_epoch, next_offset, segments }>`。
- 每个 Broker 每 `1s` 向 Raft Leader 上报一次心跳；若某 Broker 超过 `lease_ttl = 5s` 未续期，Raft Leader 将其标记为 `DEAD`，并将其名下分区重新均衡分配给存活 Broker，同时**原子递增 `leader_epoch += 1`**。

### 3.2 真实 Kafka 客户端路由与 `NOT_LEADER_OR_FOLLOWER (6)`
- **`ApiKey::Metadata`**：不再硬编码 `BrokerId(0)`，而是从 `RaftMetaStore` 读取全部存活 Broker 列表与每个分区的真实 `leader_id`，返回给 Kafka 客户端；
- **`ApiKey::Produce` / `ApiKey::Fetch` / `ApiKey::ListOffsets`**：
  - 入口校验本机 `broker_id == assignment.leader_id`；若不是 Leader，立即返回 Kafka 标准错误码 **`NOT_LEADER_OR_FOLLOWER (6)`**（触发 Java `KafkaProducer` / `KafkaConsumer` 自动刷新 Metadata 并重连正确 Leader）；
  - 当本机失去某分区领导权时，立即关闭本地 `PartitionActor` 并通过 `hwm_tx` 唤醒所有正在 Long-Poll 挂起的 `Fetch` 请求返回错误码 `6`。

### 3.3 僵尸 Broker 写入防脑裂（CAS + `leader_epoch`）
- 即使旧 Broker #1 发生网络分区/长时间停顿后苏醒，试图把旧批次刷进 S3 并调用 `commit_streamset`：
  - `RaftMetaStore::commit_streamset` 在 Raft 状态机内执行原子 CAS：**严格校验 `req.expected_epoch == current.leader_epoch` 且 `req.base_offset == current.next_offset`**；
  - 校验失败直接拒绝并返还 `StaleLease { expected, actual }`，旧 Broker 立刻自我卸任该分区；
  - 孤立上传到 S3 但未被 `RaftMetaStore` 接受的 Streamset 对象，由后台 GC 在安全宽限期后清理，绝不污染消费视图。

---

## 4. `RollingSegmentPool` 安全回收与 `TailCache` 读后写保护

针对三方前置评审指出的两项单机/集群共用存储安全隐患，在本阶段一并封堵：
1. **防止 `TailCache` 淘汰未刷上 S3 的批次导致读空洞**：
   - 记录每个分区的 `flushed_s3_offset`（由 `StreamsetFlusher` 提交成功后原子更新）；
   - `TailCache` 淘汰时，**仅允许淘汰 `next_offset <= flushed_s3_offset` 的批次**（或当未刷盘数据超过上限时对 `Produce` 施加有界背压，绝不制造 `TailCache` 与 S3 之间的可读空洞）。
2. **防止 `RollingSegmentPool` 覆写未刷盘 WAL 段**：
   - 每个 WAL 段记录其包含的最大逻辑序列号；若 S3 长时间不可用导致最老的 WAL 段尚未刷上 S3，环形池拒绝复用该段并对新 `Produce` 返回背压/超时错误，宁可限流也绝不静默覆盖已 ACK 数据。

---

## 5. 分阶段落地与验收标准

- **Step 1**：`RedbRaftStorage`（持久化 `openraft` vote/log/snapshot）+ TCP `RaftNetwork` + 3 节点本地集群启动 CLI（`--broker-id`、`--raft-listen`、`--peers`）。
- **Step 2**：心跳租约 + 自动分区重平衡 + `Metadata` 多节点路由 + `NOT_LEADER_OR_FOLLOWER (6)` + `leader_epoch` CAS Fencing + `TailCache` 未刷盘防空洞保护。
- **Step 3（验收红线）**：
  1. 本地起 3 个 `borges-broker` 进程 + SeaweedFS S3，用官方 **Apache Kafka 4.x Java Producer / Consumer** 向 12 分区 Topic 持续读写；
  2. 写入中途 `kill -9` 杀掉其中 1 个 Broker -> 验证 5 秒内自动切主、客户端自动重定向无报错、**总消费条数 100% 一致**；
  3. 网络分区模拟僵尸旧 Leader 延迟提交 -> 验证 `StaleLease` 100% 拦截，0 数据覆盖、0 重复 Offset。
