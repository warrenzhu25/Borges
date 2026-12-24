# 08. 真实 3 节点持久化 Raft 集群、Mode A 同步落 S3（RPO=0）与防读空洞实践

> 本文记录 Borges 从单机高吞吐引擎迈向 **真实多节点高可用集群** 的 P1 落地全过程：双 `redb` 持久化 `openraft` 控制面、软状态单调时钟心跳租约、Kafka 真实多节点路由与 `kill -9` 自动切主实测、以及 Mode A 同步 Group-Commit（`RPO = 0`）与 `TailCache` 未刷盘防空洞保护。

---

## 1. 拓扑落地：为什么采用“固定 3 节点轻量 Controller + 无状态弹性 Broker”？

与 Redpanda 在每个数据分片上跑 3 副本 Raft 不同，Borges 将**元数据共识**与**数据持久化**彻底解耦：
- **固定 3 节点持久化 `openraft v0.9`**（[raft_persistent.rs](https://github.com/warrenzhu25/Borges/blob/main/crates/borges-storage/src/raft_persistent.rs)）：只存 Topic、分区归属、Streamset 对象指针和 Consumer Group Offset；
- **数据面完全无状态**：所有数据落盘到共享对象存储（S3 / SeaweedFS），横向扩容新 Broker 时无需加入 Raft 投票组、无需搬迁历史数据，实现秒级弹性伸缩。

### 关键实现细节（均经三方红队评审定稿）
1. **双 `redb` 分离持久化**：拆分为 `raft-log.redb`（`RaftLogStorage`，强制 `Durability::Immediate` 真 `fsync`，`purge` 与 `last_purged_log_id` 同事务提交）和 `raft-sm.redb`（`RaftStateMachine`，状态机数据与 `last_applied`、`last_membership` 同事务提交；快照独立 `fsync + rename`），所有写事务跑在 `spawn_blocking`，确保大型快照绝不卡住高频 `vote` / `append_entries`；
2. **有界 JSON-over-TCP + 共享密钥鉴权**：单帧硬上限 `16 MiB`，写请求自动 1 跳透明转发给 Raft Leader；
3. **软状态单调时钟心跳 + 双侧自隔离租约**：心跳绝不写进 Raft 日志，由 Raft Leader 内存 `Instant` 追踪（续期前做 `ensure_linearizable()` 校验仲裁权）；Broker 侧维护 `local_lease_until = t_send + 3s`（严格短于服务端 `lease_ttl = 5s`），过期立刻自我退位并返回 `NOT_LEADER_OR_FOLLOWER (6)`；
4. **不可变唯一 S3 Key + 幂等 `commit_id`**：Streamset 对象名引入纳秒级唯一后缀（`streamsets/seg-{id}-{nonce}.bst`），防止僵尸 Broker 覆盖已提交对象；`MetaStateData` 保留最近 4,096 个 `commit_id`，超时重试幂等返回 `Ok` 不误杀健康 Leader。

---

## 2. Mode A 同步 Group-Commit（`--sync-s3-acks`，真 `RPO = 0`）与 `TailCache` 防读空洞

针对多节点切主时“本地盘 WAL 尚未刷 S3 导致丢尾或 Offset 复用”的根本矛盾，我们在 `crates/borges-storage/src/{streamset,lib}.rs` 中实现了两条清晰诚实的路径：

- **Mode A（`--sync-s3-acks`）**：
  - `PendingBatch` 携带可选 `ack: oneshot::Sender<Result<()>>`，`partition_actor_loop` 将合并批次送入 `StreamsetFlusher`（`25 ms` linger 合并窗口），**严格等到 S3 PUT 与 `RaftMetaStore::commit_streamset` 双双成功之后**，才将记录暴露给 `TailCache` / `HWM` 并回 ACK 给客户端；
  - 彻底消灭未提交脏读与切主 Offset 复用，任意时刻 `kill -9` 均可达到 **真 `RPO = 0`**。
- **Mode B（默认本地 `DirectSync` WAL 低延迟路径）**：
  - `PendingBatch` 携带每分区共享的 `flushed_watermark: Arc<AtomicI64>`，仅在 S3 PUT + `MetaStore` 提交成功后原子推进；
  - `TailCache` 淘汰时严格禁止淘汰 `next_offset > flushed_watermark` 的未刷盘批次，彻底封堵 `TailCache` 与 S3 之间的读后写空洞。

---

## 3. 真实 3 节点进程集群 + SeaweedFS S3 + 官方 Kafka 4.x `kill -9` 验收

通过一键复现脚本 [`benchmarks/run_3node_cluster_failover.sh`](../benchmarks/run_3node_cluster_failover.sh)，我们在本地拉起 **3 个独立 `borges-broker` 进程**（Kafka `19091/19092/19093`，Raft `19101/19102/19103`）+ **SeaweedFS S3**，并用官方 Apache Kafka 4.x Java 工具链验证完整故障切换：

1. **初始 6 分区自动均匀分布**（`kafka-topics.sh --describe`）：
   - `P0, P3 → Leader 1` | `P1, P4 → Leader 2` | `P2, P5 → Leader 3`
2. **官方 Kafka 4.x Java Producer**（`acks=all`、`enable.idempotence=true`、`compression.type=zstd`）写入 **30,000 条**：
   - `53,571 records/sec`，P50 `13 ms`，P99 `36 ms`，P99.9 `39 ms`，0 报错；
3. **直接 `kill -9` 杀掉 Broker #3**：
   - 心跳收割器自动将 Broker #3 标为 `DEAD` 并重分配其名下分区（递增 `leader_epoch`）：
   - 切主后实测：`P2 → Leader 1`、`P5 → Leader 2`，Broker #3 彻底摘除；
4. **官方 Kafka 4.x Java Consumer** 仅连接存活的 2 个节点（`19091,19092`）消费：
   - **`data.consumed.in.nMsg = 30000`（30,000 / 30,000 零丢失）**，Fetch 阶段仅 **330 ms**（`90,909 msgs/sec`）。
